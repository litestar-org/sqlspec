-- name: by_schema
-- dialect: databricks
WITH pk_cols AS (
    SELECT
        kcu.table_catalog,
        kcu.table_schema,
        kcu.table_name,
        kcu.column_name
    FROM system.information_schema.table_constraints tc
    INNER JOIN system.information_schema.key_column_usage kcu
        ON tc.constraint_catalog = kcu.constraint_catalog
       AND tc.constraint_schema = kcu.constraint_schema
       AND tc.constraint_name = kcu.constraint_name
       AND tc.table_catalog = kcu.table_catalog
       AND tc.table_schema = kcu.table_schema
       AND tc.table_name = kcu.table_name
    WHERE tc.constraint_type = 'PRIMARY KEY'
      AND LOWER(tc.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
      AND LOWER(tc.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
    GROUP BY kcu.table_catalog, kcu.table_schema, kcu.table_name, kcu.column_name
)
SELECT
    c.table_catalog,
    c.table_schema AS schema_name,
    c.table_name,
    c.column_name,
    c.ordinal_position,
    COALESCE(c.full_data_type, c.data_type) AS data_type,
    c.is_nullable,
    c.column_default,
    c.character_maximum_length AS max_length,
    c.character_maximum_length,
    c.numeric_precision,
    c.numeric_scale,
    c.datetime_precision,
    CASE WHEN pk.column_name IS NOT NULL THEN TRUE ELSE FALSE END AS is_primary,
    CASE WHEN UPPER(COALESCE(c.is_identity, 'NO')) = 'YES' THEN TRUE ELSE FALSE END AS is_identity,
    CASE WHEN UPPER(COALESCE(c.is_generated, 'NEVER')) <> 'NEVER' THEN TRUE ELSE FALSE END AS is_generated,
    c.partition_index,
    c.identity_start,
    c.identity_increment,
    c.comment AS column_comment
FROM system.information_schema.columns c
LEFT JOIN pk_cols pk
    ON c.table_catalog = pk.table_catalog
   AND c.table_schema = pk.table_schema
   AND c.table_name = pk.table_name
   AND c.column_name = pk.column_name
WHERE LOWER(c.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(c.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY c.table_name, c.ordinal_position;

-- name: by_table
-- dialect: databricks
WITH pk_cols AS (
    SELECT
        kcu.table_catalog,
        kcu.table_schema,
        kcu.table_name,
        kcu.column_name
    FROM system.information_schema.table_constraints tc
    INNER JOIN system.information_schema.key_column_usage kcu
        ON tc.constraint_catalog = kcu.constraint_catalog
       AND tc.constraint_schema = kcu.constraint_schema
       AND tc.constraint_name = kcu.constraint_name
       AND tc.table_catalog = kcu.table_catalog
       AND tc.table_schema = kcu.table_schema
       AND tc.table_name = kcu.table_name
    WHERE tc.constraint_type = 'PRIMARY KEY'
      AND LOWER(tc.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
      AND LOWER(tc.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
      AND LOWER(tc.table_name) = LOWER(:table_name)
    GROUP BY kcu.table_catalog, kcu.table_schema, kcu.table_name, kcu.column_name
)
SELECT
    c.table_catalog,
    c.table_schema AS schema_name,
    c.table_name,
    c.column_name,
    c.ordinal_position,
    COALESCE(c.full_data_type, c.data_type) AS data_type,
    c.is_nullable,
    c.column_default,
    c.character_maximum_length AS max_length,
    c.character_maximum_length,
    c.numeric_precision,
    c.numeric_scale,
    c.datetime_precision,
    CASE WHEN pk.column_name IS NOT NULL THEN TRUE ELSE FALSE END AS is_primary,
    CASE WHEN UPPER(COALESCE(c.is_identity, 'NO')) = 'YES' THEN TRUE ELSE FALSE END AS is_identity,
    CASE WHEN UPPER(COALESCE(c.is_generated, 'NEVER')) <> 'NEVER' THEN TRUE ELSE FALSE END AS is_generated,
    c.partition_index,
    c.identity_start,
    c.identity_increment,
    c.comment AS column_comment
FROM system.information_schema.columns c
LEFT JOIN pk_cols pk
    ON c.table_catalog = pk.table_catalog
   AND c.table_schema = pk.table_schema
   AND c.table_name = pk.table_name
   AND c.column_name = pk.column_name
WHERE LOWER(c.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(c.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(c.table_name) = LOWER(:table_name)
ORDER BY c.ordinal_position;
