-- name: by_schema
-- dialect: mysql
SELECT
    routine_schema AS schema_name,
    routine_name AS routine_name,
    routine_type AS routine_type,
    data_type AS data_type,
    routine_definition AS routine_definition,
    external_language AS external_language,
    is_deterministic AS is_deterministic,
    sql_data_access AS sql_data_access,
    security_type AS security_type,
    created AS created,
    last_altered AS last_altered,
    definer AS definer,
    character_set_client AS character_set_client,
    collation_connection AS collation_connection,
    database_collation AS database_collation
FROM information_schema.routines
WHERE routine_schema = COALESCE(:schema_name, DATABASE())
ORDER BY routine_schema, routine_name;
