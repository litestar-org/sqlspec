-- name: by_table
-- dialect: spanner
SELECT
    i.index_name,
    i.table_name,
    i.is_unique AS is_unique,
    i.index_type = 'PRIMARY_KEY' AS is_primary,
    ARRAY_AGG(ic.column_name IGNORE NULLS ORDER BY ic.ordinal_position) AS columns
FROM information_schema.indexes i
JOIN information_schema.index_columns ic
  ON i.index_name = ic.index_name
  AND i.table_name = ic.table_name
  AND ic.ordinal_position IS NOT NULL
WHERE i.table_name = :table_name
  AND (CAST(:schema_name AS STRING) IS NULL OR i.table_schema = :schema_name)
GROUP BY i.index_name, i.table_name, i.is_unique, i.index_type;

-- name: by_schema
-- dialect: spanner
SELECT
    i.index_name,
    i.table_name,
    i.is_unique AS is_unique,
    i.index_type = 'PRIMARY_KEY' AS is_primary,
    ARRAY_AGG(ic.column_name IGNORE NULLS ORDER BY ic.ordinal_position) AS columns
FROM information_schema.indexes i
JOIN information_schema.index_columns ic
  ON i.index_name = ic.index_name
  AND i.table_name = ic.table_name
  AND ic.ordinal_position IS NOT NULL
WHERE (CAST(:schema_name AS STRING) IS NULL OR i.table_schema = :schema_name)
GROUP BY i.index_name, i.table_name, i.is_unique, i.index_type;
