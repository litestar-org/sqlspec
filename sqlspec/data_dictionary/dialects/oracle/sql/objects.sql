-- name: by_schema
-- dialect: oracle
SELECT
    owner AS schema_name,
    object_name,
    object_type,
    status,
    created,
    last_ddl_time,
    temporary,
    generated,
    secondary,
    editionable,
    oracle_maintained
FROM all_objects
WHERE owner = COALESCE(:schema_name, USER)
  AND object_name NOT LIKE 'BIN$%'
  AND object_name NOT LIKE 'SYS_PLSQL_%'
  AND (:object_name IS NULL OR object_name = :object_name)
ORDER BY owner, object_type, object_name;

-- name: cloud_ai_available
-- dialect: oracle
SELECT
    COUNT(*) AS "cnt"
FROM all_objects
WHERE object_name = 'DBMS_CLOUD_AI'
  AND object_type = 'PACKAGE';
