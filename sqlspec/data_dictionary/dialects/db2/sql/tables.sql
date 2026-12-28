-- name: by_schema
-- dialect: db2
WITH dependency_tree (schema_name, table_name, level, path) AS (
    SELECT
        RTRIM(t.TABSCHEMA) AS schema_name,
        RTRIM(t.TABNAME) AS table_name,
        0 AS level,
        VARCHAR('/' || RTRIM(t.TABSCHEMA) || '.' || RTRIM(t.TABNAME) || '/', 2000) AS path
    FROM SYSCAT.TABLES t
    WHERE t.TYPE = 'T'
      AND RTRIM(t.TABSCHEMA) NOT LIKE 'SYS%'
      AND RTRIM(t.TABSCHEMA) NOT IN ('NULLID', 'SQLJ')
      AND t.TABSCHEMA = COALESCE(CAST(:schema_name AS VARCHAR(128)), CURRENT SCHEMA)
      AND (CAST(:table_name AS VARCHAR(128)) IS NULL OR t.TABNAME = :table_name)
      AND NOT EXISTS (
          SELECT 1
          FROM SYSCAT.REFERENCES r
          WHERE r.TABSCHEMA = t.TABSCHEMA
            AND r.TABNAME = t.TABNAME
            AND (r.REFTABSCHEMA <> t.TABSCHEMA OR r.REFTABNAME <> t.TABNAME)
      )

    UNION ALL

    SELECT
        RTRIM(child.TABSCHEMA) AS schema_name,
        RTRIM(child.TABNAME) AS table_name,
        dt.level + 1 AS level,
        VARCHAR(dt.path || RTRIM(child.TABSCHEMA) || '.' || RTRIM(child.TABNAME) || '/', 2000) AS path
    FROM SYSCAT.REFERENCES r, SYSCAT.TABLES child, dependency_tree dt
    WHERE r.TABSCHEMA = child.TABSCHEMA
      AND r.TABNAME = child.TABNAME
      AND r.REFTABSCHEMA = dt.schema_name
      AND r.REFTABNAME = dt.table_name
      AND (r.REFTABSCHEMA <> child.TABSCHEMA OR r.REFTABNAME <> child.TABNAME)
      AND child.TYPE = 'T'
      AND RTRIM(child.TABSCHEMA) NOT LIKE 'SYS%'
      AND RTRIM(child.TABSCHEMA) NOT IN ('NULLID', 'SQLJ')
      AND child.TABSCHEMA = COALESCE(CAST(:schema_name AS VARCHAR(128)), CURRENT SCHEMA)
      AND (CAST(:table_name AS VARCHAR(128)) IS NULL OR child.TABNAME = :table_name)
      AND LOCATE('/' || RTRIM(child.TABSCHEMA) || '.' || RTRIM(child.TABNAME) || '/', dt.path) = 0
),
dependency_levels (schema_name, table_name, dependency_level) AS (
    SELECT
        dt.schema_name,
        dt.table_name,
        MAX(dt.level) AS dependency_level
    FROM dependency_tree dt
    GROUP BY dt.schema_name, dt.table_name
)
SELECT
    RTRIM(t.TABSCHEMA) AS schema_name,
    RTRIM(t.TABNAME) AS table_name,
    'BASE TABLE' AS table_type,
    COALESCE(dl.dependency_level, 0) AS dependency_level,
    COALESCE(dl.dependency_level, 0) AS level
FROM SYSCAT.TABLES t
LEFT JOIN dependency_levels dl
  ON dl.schema_name = RTRIM(t.TABSCHEMA)
 AND dl.table_name = RTRIM(t.TABNAME)
WHERE t.TYPE = 'T'
  AND RTRIM(t.TABSCHEMA) NOT LIKE 'SYS%'
  AND RTRIM(t.TABSCHEMA) NOT IN ('NULLID', 'SQLJ')
  AND t.TABSCHEMA = COALESCE(CAST(:schema_name AS VARCHAR(128)), CURRENT SCHEMA)
  AND (CAST(:table_name AS VARCHAR(128)) IS NULL OR t.TABNAME = :table_name)
ORDER BY dependency_level, RTRIM(t.TABSCHEMA), RTRIM(t.TABNAME);

-- name: all_by_schema
-- dialect: db2
SELECT
    RTRIM(t.TABSCHEMA) AS schema_name,
    RTRIM(t.TABNAME) AS table_name,
    CASE t.TYPE
        WHEN 'T' THEN 'BASE TABLE'
        WHEN 'V' THEN 'VIEW'
        WHEN 'A' THEN 'ALIAS'
        WHEN 'N' THEN 'NICKNAME'
        ELSE 'TABLE'
    END AS table_type,
    0 AS dependency_level,
    0 AS level,
    t.CARD AS estimated_row_count,
    t.REMARKS AS table_comment
FROM SYSCAT.TABLES t
WHERE RTRIM(t.TABSCHEMA) NOT LIKE 'SYS%'
  AND RTRIM(t.TABSCHEMA) NOT IN ('NULLID', 'SQLJ')
  AND t.TABSCHEMA = COALESCE(CAST(:schema_name AS VARCHAR(128)), CURRENT SCHEMA)
  AND (CAST(:table_name AS VARCHAR(128)) IS NULL OR t.TABNAME = :table_name)
ORDER BY t.TABSCHEMA, t.TABNAME;
