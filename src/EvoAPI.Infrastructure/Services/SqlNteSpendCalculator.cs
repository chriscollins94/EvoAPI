using System.Data.SqlClient;
using Dapper;
using EvoAPI.Core.Interfaces;
using EvoAPI.Shared.DTOs;
using Microsoft.Extensions.Configuration;

namespace EvoAPI.Infrastructure.Services;

// Live spend-to-date per open service request, mirroring what the invoice will
// eventually bill (legacy EvoData.GetInvoice / GetTimeTrackingSummary /
// UpdateServiceRequestTripChargeBilledToDefault, and the EvoUI getBillToCustomer
// service-item formula). Differences from the invoice are deliberate and listed
// in NTE_NOTIFICATION_PLAN.md:
//   D3 - trip charges need time on their own leg (changed 2026-12-06). Check-ins split the way the
//        legacy schedule page splits them: tt_begin > sr_quotedtimestart is quoted time, everything
//        else (or no quoted start) is worked time. Worked trip counts once a worked check-in exists;
//        quoted trip counts once a quoted check-in exists. Open check-ins count, stale ones do not.
//   D7 - quoted service items (xwosi_forquote = 1) count only once sr_quotedtimestart has passed
//        (changed 2026-12-06; they never counted between 2026-11-09 and then). Before that, or with no
//        quoted start, they are left out and returned as QuotedItemsExcluded. The legacy
//        sr_nteexcludequotedsi flag is not consulted.
//        Labor is unchanged: every check-in counts at actual time; TimeQuoted hours never count.
//        sr_quotedtimestart is compared with GETUTCDATE() / tt_begin, i.e. treated as UTC like tt_begin.
//   D8 - open check-ins are measured up to now (GETUTCDATE(); tt_begin is UTC on both the EvoWS and EvoAPI
//        paths) unless older than NteConfig/MaxOpenCheckInHours, in which case they are ignored as a
//        forgotten check-out and reported in StaleCheckIns
// sql/diagnostics/nte_spend_validation.sql runs the same arithmetic against closed SRs.
public class SqlNteSpendCalculator : INteSpendCalculator
{
    private readonly string _connectionString;

    public SqlNteSpendCalculator(IConfiguration configuration)
    {
        _connectionString = configuration.GetConnectionString("DefaultConnection")
            ?? throw new ArgumentNullException(nameof(configuration), "Connection string not found");
    }

    public const string ActiveSpendSql = @"
        WITH ActiveSr AS (
            SELECT sr.sr_id, sr.sr_nte,
                   LOWER(ISNULL(NULLIF(sr.sr_flatorhourly, ''), 'hourly'))  AS flatorhourly,
                   ISNULL(sr.sr_rateflat, 0)                                AS sr_rateflat,
                   ISNULL(sr.sr_tripcharge_worked, 0)                       AS tc_worked_pct,
                   ISNULL(sr.sr_tripcharge_quote, 0)                        AS tc_quote_pct,
                   sr.sr_tripcharge_quote_billed,
                   sr.sr_quotedtimestart,
                   CASE WHEN sr.sr_quotedtimestart IS NOT NULL AND sr.sr_quotedtimestart <= GETUTCDATE()
                        THEN 1 ELSE 0 END                                   AS quote_active,
                   ISNULL(xccc.xccc_minimumlaborchargeinminutes, 0)         AS min_minutes,
                   ISNULL(br.br_roundtominute, 0)                           AS round_minutes,
                   ISNULL(lr.lr_tripcharge, 0)                              AS lr_tripcharge,
                   CASE lrt.lrt_fieldname
                        WHEN 'lr_rateregular'             THEN lr.lr_rateregular
                        WHEN 'lr_rateovertime'            THEN lr.lr_rateovertime
                        WHEN 'lr_rateholiday'             THEN lr.lr_rateholiday
                        WHEN 'lr_ratespecial'             THEN lr.lr_ratespecial
                        WHEN 'lr_ratescheduledafterhours' THEN lr.lr_ratescheduledafterhours
                        WHEN 'lr_rateregulardiscount'     THEN lr.lr_rateregulardiscount
                        WHEN 'lr_ratehelper'              THEN lr.lr_ratehelper
                        WHEN 'lr_ratehelperovertime'      THEN lr.lr_ratehelperovertime
                        ELSE NULL END                                       AS sr_rate
            FROM dbo.ServiceRequest sr WITH (NOLOCK)
            LEFT JOIN dbo.xrefCompanyCallCenter xccc WITH (NOLOCK) ON xccc.xccc_id = sr.xccc_id
            LEFT JOIN dbo.BillableRule br WITH (NOLOCK)            ON br.br_id = xccc.br_id
            -- TOP 1: LaborRate has duplicate (xccc_id, t_id) rows until migration
            -- 2026-09-16_add_laborrate_unique_customer_trade.sql has run; a join would double-count.
            OUTER APPLY (SELECT TOP 1 lr.lr_tripcharge, lr.lr_rateregular, lr.lr_rateovertime, lr.lr_rateholiday,
                                      lr.lr_ratespecial, lr.lr_ratescheduledafterhours, lr.lr_rateregulardiscount,
                                      lr.lr_ratehelper, lr.lr_ratehelperovertime
                         FROM dbo.LaborRate lr WITH (NOLOCK)
                         WHERE lr.xccc_id = sr.xccc_id AND lr.t_id = sr.t_id
                         ORDER BY lr.lr_id) lr
            LEFT JOIN dbo.LaborRateType lrt WITH (NOLOCK)          ON lrt.lrt_id = sr.lrt_id
            WHERE sr.s_id NOT IN (6, 9)
              AND sr.sr_nte IS NOT NULL
              AND sr.sr_nte > 0
        ),
        -- Check-in rows on service work orders. Open rows run to now, unless they are older than
        -- @MaxOpenCheckInHours: those are treated as a forgotten check-out and ignored (D8).
        Tt AS (
            SELECT wo.sr_id, tt.tt_id, tt.tt_begin,
                   ISNULL(tt.tt_invoicedrate, 0) AS rate,
                   CASE WHEN tt.tt_end IS NULL THEN 1 ELSE 0 END AS is_open,
                   CASE WHEN tt.tt_end IS NULL AND tt.tt_begin < DATEADD(HOUR, -@MaxOpenCheckInHours, GETUTCDATE()) THEN 1 ELSE 0 END AS is_stale,
                   DATEDIFF(MINUTE, tt.tt_begin, ISNULL(tt.tt_end, GETUTCDATE())) AS minutes_raw
            FROM dbo.TimeTracking tt WITH (NOLOCK)
            INNER JOIN dbo.WorkOrder wo WITH (NOLOCK) ON wo.wo_id = tt.wo_id
            INNER JOIN ActiveSr a ON a.sr_id = wo.sr_id
            WHERE tt.ttt_id = 3
              AND wo.wot_id = 1
              AND tt.tt_begin IS NOT NULL
        ),
        -- Round each row up to the billable rule; apply the company minimum once, to the first row.
        -- is_quoted: the check-in began after the quoted start (legacy schedule page split).
        TtBilled AS (
            SELECT t.sr_id, t.rate, t.is_open, q.is_quoted,
                   ROW_NUMBER() OVER (PARTITION BY t.sr_id ORDER BY t.tt_begin, t.tt_id) AS rn,
                   ROW_NUMBER() OVER (PARTITION BY t.sr_id, q.is_quoted ORDER BY t.tt_begin, t.tt_id) AS rn_leg,
                   CASE WHEN a.round_minutes > 0
                        THEN CEILING(t.minutes_raw * 1.0 / a.round_minutes) * a.round_minutes
                        ELSE t.minutes_raw END AS minutes_rounded,
                   a.min_minutes
            FROM Tt t
            INNER JOIN ActiveSr a ON a.sr_id = t.sr_id
            CROSS APPLY (SELECT CASE WHEN a.sr_quotedtimestart IS NOT NULL AND t.tt_begin > a.sr_quotedtimestart
                                     THEN 1 ELSE 0 END AS is_quoted) q
            WHERE t.is_stale = 0
        ),
        Labor AS (
            SELECT sr_id,
                   COUNT(*)                                              AS tt_rows,
                   SUM(1 - is_quoted)                                    AS worked_rows,
                   SUM(is_quoted)                                        AS quoted_rows,
                   SUM(is_open)                                          AS open_checkins,
                   SUM(rate * ROUND((CASE WHEN rn = 1 AND minutes_rounded < min_minutes THEN min_minutes ELSE minutes_rounded END) / 60.0, 2)) AS labor_hourly,
                   MAX(CASE WHEN rn = 1 THEN NULLIF(rate, 0) END)        AS first_rate,
                   MAX(CASE WHEN is_quoted = 1 AND rn_leg = 1 THEN NULLIF(rate, 0) END) AS first_quoted_rate
            FROM TtBilled
            GROUP BY sr_id
        ),
        Stale AS (
            SELECT sr_id, COUNT(*) AS stale_checkins FROM Tt WHERE is_stale = 1 GROUP BY sr_id
        ),
        -- ((base * qty) + tax) * (1 + markup%) per item, rounded like CreateInvoice.
        -- xwosi_percentagemarkup already includes the supplier markup.
        -- Incurred rows (xwosi_forquote = 0) always count; quoted rows are summed separately and only
        -- added once the quoted start has passed (D7).
        Items AS (
            SELECT wo.sr_id,
                   SUM(CASE WHEN ISNULL(x.xwosi_forquote, 0) = 0 THEN x.amt ELSE 0 END) AS items_incurred,
                   SUM(CASE WHEN ISNULL(x.xwosi_forquote, 0) = 1 THEN x.amt ELSE 0 END) AS items_quoted
            FROM (
                SELECT x.wo_id, x.xwosi_forquote,
                       ROUND((ISNULL(x.xwosi_basecost, 0) * ISNULL(x.xwosi_quantity, 0))
                             * (1 + ISNULL(x.xwosi_percentagetax, 0) / 100.0)
                             * (1 + ISNULL(x.xwosi_percentagemarkup, 0) / 100.0), 2) AS amt
                FROM dbo.xrefWorkOrderServiceItem x WITH (NOLOCK)
            ) x
            INNER JOIN dbo.WorkOrder wo WITH (NOLOCK) ON wo.wo_id = x.wo_id
            INNER JOIN ActiveSr a ON a.sr_id = wo.sr_id
            WHERE wo.wot_id = 1
            GROUP BY wo.sr_id
        )
        SELECT
            a.sr_id  AS SrId,
            a.sr_nte AS Nte,
            CAST(CASE WHEN a.flatorhourly = 'flat'
                      THEN CASE WHEN ISNULL(l.tt_rows, 0) > 0 THEN a.sr_rateflat ELSE 0 END
                      ELSE ISNULL(l.labor_hourly, 0) END AS decimal(18, 2))                       AS Labor,
            CAST(ISNULL(i.items_incurred, 0)
                 + CASE WHEN a.quote_active = 1 THEN ISNULL(i.items_quoted, 0) ELSE 0 END
                 AS decimal(18, 2))                                                               AS ServiceItems,
            CAST(CASE WHEN a.quote_active = 1 THEN ISNULL(i.items_quoted, 0) ELSE 0 END
                 AS decimal(18, 2))                                                               AS QuotedItemsCounted,
            CAST(CASE WHEN a.quote_active = 1 THEN 0 ELSE ISNULL(i.items_quoted, 0) END
                 AS decimal(18, 2))                                                               AS QuotedItemsExcluded,
            CAST(tc.trip_worked + tc.trip_quoted AS decimal(18, 2))                               AS TripCharge,
            CAST(tc.trip_quoted AS decimal(18, 2))                                                AS TripChargeQuoted,
            ISNULL(l.open_checkins, 0)                                                            AS OpenCheckIns,
            ISNULL(s.stale_checkins, 0)                                                           AS StaleCheckIns
        FROM ActiveSr a
        LEFT JOIN Labor l ON l.sr_id = a.sr_id
        LEFT JOIN Stale s ON s.sr_id = a.sr_id
        LEFT JOIN Items i ON i.sr_id = a.sr_id
        -- Trip charges (D3): each leg needs time on that leg. Trade flat $ wins, else % of the hourly
        -- rate (that leg's first check-in rate, else the SR rate type). The quoted leg uses what
        -- invoicing already billed (sr_tripcharge_quote_billed) when that is set.
        CROSS APPLY (SELECT
            CASE WHEN ISNULL(l.worked_rows, 0) = 0 THEN 0
                 WHEN a.lr_tripcharge > 0 THEN a.lr_tripcharge
                 ELSE ROUND(COALESCE(l.first_rate, a.sr_rate, 0) * a.tc_worked_pct / 100.0, 2) END AS trip_worked,
            CASE WHEN ISNULL(l.quoted_rows, 0) = 0 THEN 0
                 WHEN a.sr_tripcharge_quote_billed IS NOT NULL THEN a.sr_tripcharge_quote_billed
                 WHEN a.lr_tripcharge > 0 THEN a.lr_tripcharge
                 ELSE ROUND(COALESCE(l.first_quoted_rate, a.sr_rate, 0) * a.tc_quote_pct / 100.0, 2) END AS trip_quoted
        ) tc;";

    public async Task<Dictionary<int, NteSpendResult>> CalculateActiveAsync(int maxOpenCheckInHours, CancellationToken ct)
    {
        using var connection = new SqlConnection(_connectionString);
        var rows = await connection.QueryAsync<NteSpendResult>(
            new CommandDefinition(ActiveSpendSql, new { MaxOpenCheckInHours = maxOpenCheckInHours }, cancellationToken: ct));
        return rows.ToDictionary(r => r.SrId);
    }
}
