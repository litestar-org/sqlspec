-- name: by_schema
-- dialect: databricks
SELECT
    routine_catalog AS catalog_name,
    routine_schema AS schema_name,
    routine_name,
    routine_type,
    routine_body,
    external_language,
    data_type,
    is_deterministic,
    security_type,
    routine_definition,
    created_by AS owner_name,
    comment
FROM system.information_schema.routines
WHERE LOWER(routine_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(routine_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY routine_schema, routine_name;

-- name: by_name
-- dialect: databricks
SELECT
    routine_catalog AS catalog_name,
    routine_schema AS schema_name,
    routine_name,
    routine_type,
    routine_body,
    external_language,
    data_type,
    is_deterministic,
    security_type,
    routine_definition,
    created_by AS owner_name,
    comment
FROM system.information_schema.routines
WHERE LOWER(routine_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(routine_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(routine_name) = LOWER(:routine_name)
ORDER BY routine_schema, routine_name;
