-- Trade.t_ntenotification: per-trade NTE notification flag, edited on evotech /office/settings/trades.
-- The NTE scan only notifies for trades with the flag on (NteQueryRepository.ActiveServiceRequestsSql).
-- Ships with: EvoAPI + evotech. TEST already has the column (added by hand 2026-11-25); run on PROD
-- BEFORE the EvoAPI deploy - the Trades settings page and the NTE scan both select the column and
-- fail without it.
-- Idempotent. Existing trades start checked (1); the admin unchecks the ones that should stay quiet.

IF COL_LENGTH('dbo.Trade', 't_ntenotification') IS NULL
    ALTER TABLE dbo.Trade
        ADD t_ntenotification bit NOT NULL
            CONSTRAINT DF_Trade_t_ntenotification DEFAULT (1);
