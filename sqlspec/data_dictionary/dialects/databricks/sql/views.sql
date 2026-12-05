-- name: by_schema
-- dialect: databricks
SELECT
    table_catalog AS catalog_name,
    table_schema AS schema_name,
    table_name AS view_name,
    view_definition,
    view_definition AS definition,
    check_option,
    is_updatable
FROM system.information_schema.views
WHERE LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY table_schema, table_name;

-- name: by_name
-- dialect: databricks
SELECT
    table_catalog AS catalog_name,
    table_schema AS schema_name,
    table_name AS view_name,
    view_definition,
    view_definition AS definition,
    check_option,
    is_updatable
FROM system.information_schema.views
WHERE LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(table_name) = LOWER(:view_name)
ORDER BY table_schema, table_name;
