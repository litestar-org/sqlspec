-- name: list
-- dialect: mysql
SELECT
    schema_name,
    default_character_set_name,
    default_collation_name,
    sql_path
FROM information_schema.schemata
WHERE (:schema_name IS NOT NULL AND schema_name = :schema_name)
   OR (
       :schema_name IS NULL
       AND LOWER(schema_name) NOT IN ('mysql', 'information_schema', 'performance_schema', 'sys')
   )
ORDER BY schema_name;
