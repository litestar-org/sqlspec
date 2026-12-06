-- name: by_schema
-- dialect: databricks
SELECT
    fk.table_catalog AS catalog_name,
    fk.table_schema AS schema_name,
    fk.table_name,
    fk.column_name,
    pk.table_catalog AS referenced_catalog,
    pk.table_schema AS referenced_schema,
    pk.table_name AS referenced_table,
    pk.column_name AS referenced_column,
    rc.constraint_name,
    fk.ordinal_position,
    rc.update_rule,
    rc.delete_rule
FROM system.information_schema.referential_constraints rc
JOIN system.information_schema.key_column_usage fk
    ON rc.constraint_catalog = fk.constraint_catalog
   AND rc.constraint_schema = fk.constraint_schema
   AND rc.constraint_name = fk.constraint_name
JOIN system.information_schema.key_column_usage pk
    ON rc.unique_constraint_catalog = pk.constraint_catalog
   AND rc.unique_constraint_schema = pk.constraint_schema
   AND rc.unique_constraint_name = pk.constraint_name
   AND COALESCE(fk.position_in_unique_constraint, fk.ordinal_position) = pk.ordinal_position
WHERE LOWER(fk.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(fk.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
ORDER BY fk.table_name, rc.constraint_name, fk.ordinal_position;

-- name: by_table
-- dialect: databricks
SELECT
    fk.table_catalog AS catalog_name,
    fk.table_schema AS schema_name,
    fk.table_name,
    fk.column_name,
    pk.table_catalog AS referenced_catalog,
    pk.table_schema AS referenced_schema,
    pk.table_name AS referenced_table,
    pk.column_name AS referenced_column,
    rc.constraint_name,
    fk.ordinal_position,
    rc.update_rule,
    rc.delete_rule
FROM system.information_schema.referential_constraints rc
JOIN system.information_schema.key_column_usage fk
    ON rc.constraint_catalog = fk.constraint_catalog
   AND rc.constraint_schema = fk.constraint_schema
   AND rc.constraint_name = fk.constraint_name
JOIN system.information_schema.key_column_usage pk
    ON rc.unique_constraint_catalog = pk.constraint_catalog
   AND rc.unique_constraint_schema = pk.constraint_schema
   AND rc.unique_constraint_name = pk.constraint_name
   AND COALESCE(fk.position_in_unique_constraint, fk.ordinal_position) = pk.ordinal_position
WHERE LOWER(fk.table_catalog) = LOWER(COALESCE(:catalog_name, current_catalog()))
  AND LOWER(fk.table_schema) = LOWER(COALESCE(:schema_name, current_schema()))
  AND LOWER(fk.table_name) = LOWER(:table_name)
ORDER BY fk.table_name, rc.constraint_name, fk.ordinal_position;
