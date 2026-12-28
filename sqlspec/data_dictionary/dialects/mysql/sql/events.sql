-- name: by_schema
-- dialect: mysql
SELECT
    event_schema AS schema_name,
    event_name AS event_name,
    definer AS definer,
    time_zone AS time_zone,
    event_body AS event_body,
    event_definition AS event_definition,
    event_type AS event_type,
    execute_at AS execute_at,
    interval_value AS interval_value,
    interval_field AS interval_field,
    sql_mode AS sql_mode,
    starts AS starts,
    ends AS ends,
    status AS status,
    on_completion AS on_completion,
    created AS created,
    last_altered AS last_altered,
    last_executed AS last_executed,
    event_comment AS event_comment,
    originator AS originator,
    character_set_client AS character_set_client,
    collation_connection AS collation_connection,
    database_collation AS database_collation
FROM information_schema.events
WHERE event_schema = COALESCE(:schema_name, DATABASE())
ORDER BY event_schema, event_name;
