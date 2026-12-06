-- name: by_schema
-- dialect: databricks
SELECT
    tc.constraint_catalog AS catalog_name,
    tc.table_schema AS schema_name,
    tc.table_name,
    tc.constraint_name,
    tc.constraint_type,
    kcu.column_name,
    kcu.ordinal_position,
    tc.is_deferrable,
    tc.initially_deferred,
    tc.enforced,
    rc.unique_constraint_catalog AS referenced_catalog,
    rc.unique_constraint_schema AS referenced_schema,
    rc.unique_constraint_name AS referenced_constraint_name,
    rc.update_rule,
    rc.delete_rule
FROM system.information_schema.table_constraints tc
LEFT JOIN system.information_schema.key_column_usage kcu
    ON tc.constraint_catalog = kcu.constraint_catalog
   AND tc.constraint_schema = kcu.constraint_schema
   AND tc.constraint_name = kcu.constraint_name
   AND tc.table_catalog = kcu.table_catalog
   AND tc.table_schema = kcu.table_schema
   AND tc.table_name = kcu.table_name
LEFT JOIN system.information_schema.referential_constraints rc
    ON tc.constraint_catalog = rc.constraint_catalog
   AND tc.constraint_schema = rc.constraint_schema
   AND tc.constraint_name = rc.constraint_name
WHERE LOWER(tc.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(tc.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position;

-- name: by_table
-- dialect: databricks
SELECT
    tc.constraint_catalog AS catalog_name,
    tc.table_schema AS schema_name,
    tc.table_name,
    tc.constraint_name,
    tc.constraint_type,
    kcu.column_name,
    kcu.ordinal_position,
    tc.is_deferrable,
    tc.initially_deferred,
    tc.enforced,
    rc.unique_constraint_catalog AS referenced_catalog,
    rc.unique_constraint_schema AS referenced_schema,
    rc.unique_constraint_name AS referenced_constraint_name,
    rc.update_rule,
    rc.delete_rule
FROM system.information_schema.table_constraints tc
LEFT JOIN system.information_schema.key_column_usage kcu
    ON tc.constraint_catalog = kcu.constraint_catalog
   AND tc.constraint_schema = kcu.constraint_schema
   AND tc.constraint_name = kcu.constraint_name
   AND tc.table_catalog = kcu.table_catalog
   AND tc.table_schema = kcu.table_schema
   AND tc.table_name = kcu.table_name
LEFT JOIN system.information_schema.referential_constraints rc
    ON tc.constraint_catalog = rc.constraint_catalog
   AND tc.constraint_schema = rc.constraint_schema
   AND tc.constraint_name = rc.constraint_name
WHERE LOWER(tc.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(tc.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(tc.table_name) = LOWER(:table_name)
ORDER BY tc.table_name, tc.constraint_name, kcu.ordinal_position;
