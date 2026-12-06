-- Schema snapshot for comparing TEST against PROD before a release. Read-only; safe on either.
--
-- How to use:
--   1. In SSMS choose Query > Results To > Results to Text (Ctrl+T).
--   2. Run on TEST, save the output as schema_test.txt. Run on PROD, save as schema_prod.txt.
--   3. Diff the two files (VS Code: select both > Compare Selected).
--   Every line that is only in the TEST file is something that was added to TEST and has not reached
--   PROD: either a pending migration has not run, or it was added by hand and needs a migration written.
--
-- What is listed (one line each, sorted, no row data except lookup keys):
--   COL   table.column  type  null/not null  default
--   IDX   table.index   unique?  key columns
--   CHK   table.constraint  definition
--   FK    table.constraint -> referenced table
--   TRG   table.trigger
--   CFG   ConfigSetting cs_type / cs_identifier   (keys only, never values)
--   SS    StatusSecondary id / code / name        (the legacy schedule page hardcodes these ids)
--   SVT   ServiceType rows, if the table exists   (PM ticket entry)

SET NOCOUNT ON;

DECLARE @out TABLE (line nvarchar(1000) NOT NULL);

INSERT INTO @out (line)
SELECT 'COL   ' + t.name + '.' + c.name + '  ' + ty.name
       + CASE WHEN ty.name IN ('varchar', 'nvarchar', 'char', 'nchar', 'varbinary')
              THEN '(' + CASE WHEN c.max_length = -1 THEN 'max'
                              WHEN ty.name LIKE 'n%' THEN CAST(c.max_length / 2 AS varchar(10))
                              ELSE CAST(c.max_length AS varchar(10)) END + ')'
              WHEN ty.name IN ('decimal', 'numeric')
              THEN '(' + CAST(c.precision AS varchar(10)) + ',' + CAST(c.scale AS varchar(10)) + ')'
              ELSE '' END
       + CASE WHEN c.is_nullable = 1 THEN '  null' ELSE '  not null' END
       + CASE WHEN c.is_identity = 1 THEN '  identity' ELSE '' END
       + ISNULL('  default ' + dc.definition, '')
FROM sys.tables t
INNER JOIN sys.columns c ON c.object_id = t.object_id
INNER JOIN sys.types ty ON ty.user_type_id = c.user_type_id
LEFT JOIN sys.default_constraints dc ON dc.object_id = c.default_object_id
WHERE t.is_ms_shipped = 0;

INSERT INTO @out (line)
SELECT 'IDX   ' + t.name + '.' + i.name + CASE WHEN i.is_unique = 1 THEN '  unique' ELSE '' END + '  ('
       + STUFF((SELECT ', ' + c.name
                FROM sys.index_columns ic
                INNER JOIN sys.columns c ON c.object_id = ic.object_id AND c.column_id = ic.column_id
                WHERE ic.object_id = i.object_id AND ic.index_id = i.index_id AND ic.is_included_column = 0
                ORDER BY ic.key_ordinal
                FOR XML PATH('')), 1, 2, '') + ')'
       + ISNULL('  where ' + i.filter_definition, '')
FROM sys.indexes i
INNER JOIN sys.tables t ON t.object_id = i.object_id
WHERE t.is_ms_shipped = 0 AND i.name IS NOT NULL AND i.is_primary_key = 0;

INSERT INTO @out (line)
SELECT 'CHK   ' + t.name + '.' + cc.name + '  ' + cc.definition
FROM sys.check_constraints cc
INNER JOIN sys.tables t ON t.object_id = cc.parent_object_id;

INSERT INTO @out (line)
SELECT 'FK    ' + t.name + '.' + fk.name + ' -> ' + rt.name
FROM sys.foreign_keys fk
INNER JOIN sys.tables t ON t.object_id = fk.parent_object_id
INNER JOIN sys.tables rt ON rt.object_id = fk.referenced_object_id;

INSERT INTO @out (line)
SELECT 'TRG   ' + t.name + '.' + tr.name + CASE WHEN tr.is_disabled = 1 THEN '  DISABLED' ELSE '' END
FROM sys.triggers tr
INNER JOIN sys.tables t ON t.object_id = tr.parent_id;

INSERT INTO @out (line)
SELECT DISTINCT 'CFG   ' + ISNULL(cs_type, '') + ' / ' + ISNULL(cs_identifier, '')
FROM dbo.ConfigSetting;

INSERT INTO @out (line)
SELECT 'SS    ' + CAST(ss_id AS varchar(10)) + '  ' + ISNULL(ss_code, '') + '  ' + ISNULL(ss_statussecondary, '')
FROM dbo.StatusSecondary;

IF OBJECT_ID('dbo.ServiceType') IS NOT NULL
    INSERT INTO @out (line)
    EXEC('SELECT ''SVT   '' + CAST(svt_id AS varchar(10)) + ''  '' + svt_code + ''  '' + svt_servicetype FROM dbo.ServiceType');

SELECT line FROM @out ORDER BY line;
