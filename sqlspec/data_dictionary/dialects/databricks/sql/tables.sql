-- name: by_schema
-- dialect: databricks
SELECT
    table_catalog,
    table_schema AS schema_name,
    table_schema,
    table_name,
    table_type,
    0 AS dependency_level,
    0 AS level
FROM system.information_schema.tables
WHERE UPPER(table_type) IN (
    'MANAGED',
    'EXTERNAL',
    'STREAMING_TABLE',
    'FOREIGN',
    'MANAGED_SHALLOW_CLONE',
    'EXTERNAL_SHALLOW_CLONE',
    'BASE TABLE',
    'TABLE'
)
  AND LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY table_schema, table_name;

-- name: by_table
-- dialect: databricks
SELECT
    table_catalog,
    table_schema AS schema_name,
    table_schema,
    table_name,
    table_type,
    0 AS dependency_level,
    0 AS level
FROM system.information_schema.tables
WHERE UPPER(table_type) IN (
    'MANAGED',
    'EXTERNAL',
    'STREAMING_TABLE',
    'FOREIGN',
    'MANAGED_SHALLOW_CLONE',
    'EXTERNAL_SHALLOW_CLONE',
    'BASE TABLE',
    'TABLE'
)
  AND LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(table_name) = LOWER(:table_name)
ORDER BY table_schema, table_name;
