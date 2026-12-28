-- name: by_schema
-- dialect: mysql
SELECT
    table_schema AS schema_name,
    table_name AS view_name,
    view_definition AS view_definition,
    check_option AS check_option,
    is_updatable AS is_updatable,
    definer AS definer,
    security_type AS security_type,
    character_set_client AS character_set_client,
    collation_connection AS collation_connection
FROM information_schema.views
WHERE table_schema = COALESCE(:schema_name, DATABASE())
ORDER BY table_schema, table_name;
