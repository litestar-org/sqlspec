-- name: by_table
-- dialect: cockroachdb
SELECT
    con.conname::text AS constraint_name,
    att.attname::text AS column_name,
    ref.relname::text AS referenced_table,
    ref_att.attname::text AS referenced_column,
    c.relname::text AS table_name,
    n.nspname::text AS table_schema,
    ref_ns.nspname::text AS referenced_schema,
    ref_ns.nspname::text AS referenced_table_schema,
    CASE con.confdeltype
        WHEN 'a' THEN 'NO ACTION'
        WHEN 'r' THEN 'RESTRICT'
        WHEN 'c' THEN 'CASCADE'
        WHEN 'n' THEN 'SET NULL'
        WHEN 'd' THEN 'SET DEFAULT'
    END AS on_delete,
    CASE con.confupdtype
        WHEN 'a' THEN 'NO ACTION'
        WHEN 'r' THEN 'RESTRICT'
        WHEN 'c' THEN 'CASCADE'
        WHEN 'n' THEN 'SET NULL'
        WHEN 'd' THEN 'SET DEFAULT'
    END AS on_update
FROM pg_catalog.pg_constraint AS con
JOIN pg_catalog.pg_class AS c ON c.oid = con.conrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_class AS ref ON ref.oid = con.confrelid
JOIN pg_catalog.pg_namespace AS ref_ns ON ref_ns.oid = ref.relnamespace
CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS keys(attnum, ord)
JOIN pg_catalog.pg_attribute AS att ON att.attrelid = c.oid AND att.attnum = keys.attnum
JOIN pg_catalog.pg_attribute AS ref_att ON ref_att.attrelid = ref.oid AND ref_att.attnum = con.confkey[keys.ord]
WHERE con.contype = 'f'
  AND n.nspname = :schema_name
  AND c.relname = :table_name
ORDER BY con.conname, keys.ord;

-- name: by_schema
-- dialect: cockroachdb
SELECT
    con.conname::text AS constraint_name,
    att.attname::text AS column_name,
    ref.relname::text AS referenced_table,
    ref_att.attname::text AS referenced_column,
    c.relname::text AS table_name,
    n.nspname::text AS table_schema,
    ref_ns.nspname::text AS referenced_schema,
    ref_ns.nspname::text AS referenced_table_schema,
    CASE con.confdeltype
        WHEN 'a' THEN 'NO ACTION'
        WHEN 'r' THEN 'RESTRICT'
        WHEN 'c' THEN 'CASCADE'
        WHEN 'n' THEN 'SET NULL'
        WHEN 'd' THEN 'SET DEFAULT'
    END AS on_delete,
    CASE con.confupdtype
        WHEN 'a' THEN 'NO ACTION'
        WHEN 'r' THEN 'RESTRICT'
        WHEN 'c' THEN 'CASCADE'
        WHEN 'n' THEN 'SET NULL'
        WHEN 'd' THEN 'SET DEFAULT'
    END AS on_update
FROM pg_catalog.pg_constraint AS con
JOIN pg_catalog.pg_class AS c ON c.oid = con.conrelid
JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
JOIN pg_catalog.pg_class AS ref ON ref.oid = con.confrelid
JOIN pg_catalog.pg_namespace AS ref_ns ON ref_ns.oid = ref.relnamespace
CROSS JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS keys(attnum, ord)
JOIN pg_catalog.pg_attribute AS att ON att.attrelid = c.oid AND att.attnum = keys.attnum
JOIN pg_catalog.pg_attribute AS ref_att ON ref_att.attrelid = ref.oid AND ref_att.attnum = con.confkey[keys.ord]
WHERE con.contype = 'f'
  AND n.nspname = :schema_name
ORDER BY c.relname, con.conname, keys.ord;
