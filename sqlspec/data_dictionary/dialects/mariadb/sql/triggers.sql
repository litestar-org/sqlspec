-- name: by_schema
-- dialect: mysql
SELECT
    trigger_schema AS schema_name,
    trigger_name AS trigger_name,
    event_manipulation AS event_manipulation,
    event_object_schema AS event_object_schema,
    event_object_table AS event_object_table,
    action_order AS action_order,
    action_condition AS action_condition,
    action_statement AS action_statement,
    action_orientation AS action_orientation,
    action_timing AS action_timing,
    sql_mode AS sql_mode,
    definer AS definer,
    character_set_client AS character_set_client,
    collation_connection AS collation_connection,
    database_collation AS database_collation
FROM information_schema.triggers
WHERE trigger_schema = COALESCE(:schema_name, DATABASE())
ORDER BY trigger_schema, event_object_table, action_timing, event_manipulation, action_order;
