-- High Volume: "House - Connector Type" (clq_order 320) and "Street - Connector Type" (clq_order 360).
-- Ships with: evotech (highvolume page). Run on PROD right before / with the evotech deploy.
--   Without these rows the new page still works (it only asks for questions that exist), but the
--   connector drop-downs do not appear. With the rows but the OLD page, techs would not see them either,
--   so order does not matter much; keep the gap short so every stop is asked the same questions.
-- Supersedes the TEST copy at evotech/docs/highvolume-connector-type-test.sql (same inserts).
-- Difference from the TEST copy: only checklists that already have the House/Street pipe type questions
-- (clq_order 300 and 350) are touched, so no other active checklist for the same customer is changed.
-- Idempotent: a checklist that already has a question at 320 / 360 is skipped.
--
-- Known gaps (not changed by this script): the legacy High Volume export still lists House / Street
-- pipe type only; stops completed before this ran have no connector answer.

SET NOCOUNT ON;

DECLARE @DropDownTypeId int = (SELECT TOP 1 clat_id FROM dbo.checklistanswertype WHERE clat_type = 'Drop Down');

IF @DropDownTypeId IS NULL
BEGIN
    RAISERROR('Drop Down answer type was not found in checklistanswertype.', 16, 1);
    RETURN;
END;

DECLARE @Targets TABLE (cl_id int PRIMARY KEY);

INSERT INTO @Targets (cl_id)
SELECT cl.cl_id
FROM dbo.checklist cl
WHERE cl.cl_active = 1
  AND cl.xccc_id IN (SELECT DISTINCT xccc_id FROM dbo.highvolumebatch)
  AND EXISTS (SELECT 1 FROM dbo.checklistquestion q WHERE q.cl_id = cl.cl_id AND q.clq_order = 300)
  AND EXISTS (SELECT 1 FROM dbo.checklistquestion q WHERE q.cl_id = cl.cl_id AND q.clq_order = 350);

IF NOT EXISTS (SELECT 1 FROM @Targets)
BEGIN
    RAISERROR('No active High Volume checklist with pipe type questions (300 / 350) was found. Nothing inserted.', 16, 1);
    RETURN;
END;

INSERT INTO dbo.checklistquestion (cl_id, clq_order, clq_question, clat_id, clq_answervalues)
SELECT t.cl_id, v.clq_order, v.clq_question, @DropDownTypeId, 'Lead, Non-Lead, Unknown, No Connector Present'
FROM @Targets t
CROSS JOIN (VALUES
    (320, 'House - Connector Type'),
    (360, 'Street - Connector Type')
) v(clq_order, clq_question)
WHERE NOT EXISTS (SELECT 1 FROM dbo.checklistquestion q WHERE q.cl_id = t.cl_id AND q.clq_order = v.clq_order);

PRINT CAST(@@ROWCOUNT AS varchar(10)) + ' connector type question(s) inserted.';

-- What the High Volume page will now load for these checklists.
SELECT q.cl_id, q.clq_id, q.clq_order, q.clq_question, q.clq_answervalues
FROM dbo.checklistquestion q
WHERE q.cl_id IN (SELECT cl_id FROM @Targets)
ORDER BY q.cl_id, q.clq_order;
