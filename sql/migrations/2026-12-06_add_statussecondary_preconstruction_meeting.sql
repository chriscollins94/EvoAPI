-- StatusSecondary: "Unassigned - Pre-Construction Meeting" (ss_id 46, ss_code Unassigned-2).
-- Ships with: EvoUI (schedule.js hardcodes ss_id 46 and ss_code 'Unassigned-2' in its status lists).
-- Run on PROD BEFORE the EvoUI deploy; picking the status without this row fails the status change.
-- TEST: the row was added by hand; this script is a no-op there as long as the id and code match.
-- Idempotent. The id is forced to 46 because the schedule page refers to it by number; the script
-- stops with an error instead of guessing if 46 or the code is already taken by something else.

SET NOCOUNT ON;

IF EXISTS (SELECT 1 FROM dbo.StatusSecondary WHERE ss_id = 46 AND ss_code = 'Unassigned-2')
BEGIN
    PRINT 'StatusSecondary 46 / Unassigned-2 already present - nothing to do.';
    RETURN;
END;

IF EXISTS (SELECT 1 FROM dbo.StatusSecondary WHERE ss_id = 46)
BEGIN
    RAISERROR('StatusSecondary ss_id 46 exists with a different ss_code. Do not deploy schedule.js until its ids are reconciled.', 16, 1);
    RETURN;
END;

IF EXISTS (SELECT 1 FROM dbo.StatusSecondary WHERE ss_code = 'Unassigned-2')
BEGIN
    RAISERROR('ss_code Unassigned-2 exists under a different ss_id. schedule.js expects ss_id 46; reconcile before deploying.', 16, 1);
    RETURN;
END;

DECLARE @isIdentity bit = CAST(COLUMNPROPERTY(OBJECT_ID('dbo.StatusSecondary'), 'ss_id', 'IsIdentity') AS bit);

BEGIN TRANSACTION;

IF @isIdentity = 1 SET IDENTITY_INSERT dbo.StatusSecondary ON;

-- Same parent status (Unassigned) and colour as "Unassigned - Accepted".
INSERT INTO dbo.StatusSecondary (ss_id, ss_insertdatetime, s_id, ss_statussecondary, ss_color, ss_code)
SELECT 46, GETDATE(), a.s_id, 'Pre-Construction Meeting', a.ss_color, 'Unassigned-2'
FROM dbo.StatusSecondary a
WHERE a.ss_code = 'Unassigned-1';

DECLARE @rows int = @@ROWCOUNT;

IF @isIdentity = 1 SET IDENTITY_INSERT dbo.StatusSecondary OFF;

IF @rows <> 1
BEGIN
    ROLLBACK TRANSACTION;
    RAISERROR('Expected to insert exactly one row (is the Unassigned-1 row missing?). Nothing was changed.', 16, 1);
    RETURN;
END;

COMMIT TRANSACTION;

SELECT ss_id, s_id, ss_statussecondary, ss_color, ss_code FROM dbo.StatusSecondary WHERE ss_id IN (1, 46);
