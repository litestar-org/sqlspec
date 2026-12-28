-- name: by_schema
-- dialect: duckdb
SELECT
    database_name,
    schema_name,
    view_name,
    comment,
    tags,
    internal,
    temporary,
    sql AS native_sql
FROM duckdb_views()
WHERE database_name = current_database()
  AND schema_name = COALESCE(:schema_name, current_schema())
  AND NOT internal
ORDER BY view_name;
