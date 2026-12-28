-- name: by_schema
-- dialect: cockroachdb
SELECT
    table_schema::text AS schema_name,
    table_name::text AS table_name,
    index_name::text AS index_name,
    array_agg(column_name::text ORDER BY seq_in_index::int) AS columns,
    (non_unique = false OR non_unique::text IN ('0', 'f', 'false', 'NO')) AS is_unique,
    index_name = 'primary' AS is_primary
FROM information_schema.statistics
WHERE table_schema = :schema_name
  AND (:table_name::text IS NULL OR table_name = :table_name)
GROUP BY table_schema, table_name, index_name, non_unique
ORDER BY table_schema, table_name, index_name;

-- name: by_table
-- dialect: cockroachdb
WITH resolved_table_schema AS (
    SELECT rn.nspname::text AS schema_name
    FROM pg_catalog.pg_class rc
    JOIN pg_catalog.pg_namespace rn ON rn.oid = rc.relnamespace
    WHERE rc.oid = pg_catalog.to_regclass(pg_catalog.quote_ident(:table_name::text))
    LIMIT 1
),
target_schema AS (
    SELECT COALESCE(
        :schema_name::text,
        rts.schema_name,
        current_schema()
    ) AS schema_name
    FROM (SELECT 1) AS _one
    LEFT JOIN resolved_table_schema AS rts ON TRUE
)
SELECT
    n.nspname::text AS schema_name,
    i.relname::text AS index_name,
    t.relname::text AS table_name,
    ix.indisunique AS is_unique,
    ix.indisprimary AS is_primary,
    array_agg(a.attname::text ORDER BY key_ord.ord) AS columns
FROM target_schema ts
JOIN pg_catalog.pg_namespace n ON n.nspname = ts.schema_name
JOIN pg_catalog.pg_class t ON t.relnamespace = n.oid
JOIN pg_catalog.pg_index ix ON t.oid = ix.indrelid
JOIN pg_catalog.pg_class i ON i.oid = ix.indexrelid
CROSS JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS key_ord(attnum, ord)
JOIN pg_catalog.pg_attribute a ON a.attrelid = t.oid AND a.attnum = key_ord.attnum
WHERE t.relname = :table_name
  AND key_ord.ord <= ix.indnkeyatts
GROUP BY n.nspname, t.relname, i.relname, ix.indisunique, ix.indisprimary
ORDER BY i.relname;
