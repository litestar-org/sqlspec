-- name: by_schema
-- dialect: mysql
SELECT
    grantee AS grantee,
    table_catalog AS table_catalog,
    table_schema AS schema_name,
    table_name AS table_name,
    privilege_type AS privilege_type,
    is_grantable AS is_grantable,
    NULL AS column_name
FROM information_schema.table_privileges
WHERE table_schema = COALESCE(:schema_name, DATABASE())
  AND (:object_name IS NULL OR table_name = :object_name)
UNION ALL
SELECT
    grantee AS grantee,
    table_catalog AS table_catalog,
    table_schema AS schema_name,
    table_name AS table_name,
    privilege_type AS privilege_type,
    is_grantable AS is_grantable,
    column_name AS column_name
FROM information_schema.column_privileges
WHERE table_schema = COALESCE(:schema_name, DATABASE())
  AND (:object_name IS NULL OR table_name = :object_name)
ORDER BY schema_name, table_name, column_name, grantee, privilege_type;
