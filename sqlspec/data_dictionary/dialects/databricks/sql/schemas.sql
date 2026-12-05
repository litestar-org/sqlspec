-- name: list
-- dialect: databricks
SELECT
    catalog_name,
    schema_name,
    schema_owner AS owner_name,
    comment
FROM system.information_schema.schemata
WHERE LOWER(catalog_name) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(catalog_name) <> '__databricks_internal'
  AND LOWER(schema_name) <> 'information_schema'
ORDER BY schema_name;

-- name: current
-- dialect: databricks
SELECT current_catalog() AS catalog_name, current_schema() AS schema_name;
