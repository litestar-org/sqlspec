-- name: by_schema
-- dialect: databricks
SELECT
    table_catalog AS catalog_name,
    table_schema AS schema_name,
    table_name AS object_name,
    table_type AS object_type,
    table_owner AS owner_name,
    comment
FROM system.information_schema.tables
WHERE LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY table_type, table_name;
