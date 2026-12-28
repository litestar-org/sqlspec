-- name: list
-- dialect: duckdb
SELECT
    database_name,
    schema_name,
    internal,
    sql AS native_sql
FROM duckdb_schemas()
WHERE NOT internal
  AND database_name = current_database()
ORDER BY database_name, schema_name;
