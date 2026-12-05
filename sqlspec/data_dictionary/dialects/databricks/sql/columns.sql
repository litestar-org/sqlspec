-- name: by_schema
-- dialect: databricks
SELECT
    table_catalog,
    table_schema AS schema_name,
    table_name,
    column_name,
    ordinal_position,
    COALESCE(full_data_type, data_type) AS data_type,
    is_nullable,
    column_default,
    character_maximum_length AS max_length,
    character_maximum_length,
    numeric_precision,
    numeric_scale,
    datetime_precision,
    CASE WHEN UPPER(COALESCE(is_identity, 'NO')) = 'YES' THEN TRUE ELSE FALSE END AS is_identity,
    CASE WHEN UPPER(COALESCE(is_generated, 'NEVER')) <> 'NEVER' THEN TRUE ELSE FALSE END AS is_generated,
    partition_index,
    identity_start,
    identity_increment,
    comment AS column_comment
FROM system.information_schema.columns
WHERE LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY table_name, ordinal_position;

-- name: by_table
-- dialect: databricks
SELECT
    table_catalog,
    table_schema AS schema_name,
    table_name,
    column_name,
    ordinal_position,
    COALESCE(full_data_type, data_type) AS data_type,
    is_nullable,
    column_default,
    character_maximum_length AS max_length,
    character_maximum_length,
    numeric_precision,
    numeric_scale,
    datetime_precision,
    CASE WHEN UPPER(COALESCE(is_identity, 'NO')) = 'YES' THEN TRUE ELSE FALSE END AS is_identity,
    CASE WHEN UPPER(COALESCE(is_generated, 'NEVER')) <> 'NEVER' THEN TRUE ELSE FALSE END AS is_generated,
    partition_index,
    identity_start,
    identity_increment,
    comment AS column_comment
FROM system.information_schema.columns
WHERE LOWER(table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(table_name) = LOWER(:table_name)
ORDER BY ordinal_position;
