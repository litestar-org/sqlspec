-- name: by_schema
-- dialect: postgres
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
),
ext_deps AS (
    SELECT DISTINCT
        objid
    FROM pg_catalog.pg_depend
    WHERE classid = 'pg_catalog.pg_class'::regclass
      AND deptype = 'e'
)
SELECT
    tn.nspname::text AS schema_name,
    tbl.relname::text AS table_name,
    idx.relname::text AS index_name,
    am.amname::text AS access_method,
    ix.indisunique AS is_unique,
    ix.indisprimary AS is_primary,
    ix.indisexclusion AS is_exclusion,
    ix.indisvalid AS is_valid,
    pg_catalog.pg_get_expr(ix.indpred, ix.indrelid)::text IS NOT NULL AS is_partial,
    pg_catalog.pg_get_expr(ix.indpred, ix.indrelid)::text AS predicate,
    pg_catalog.pg_get_indexdef(idx.oid)::text AS definition,
    COALESCE(key_cols.columns, ARRAY[]::text[]) AS columns,
    COALESCE(inc_cols.included_columns, ARRAY[]::text[]) AS included_columns,
    COALESCE(opcls.opclasses, ARRAY[]::text[]) AS opclasses,
    dep.objid IS NOT NULL AS is_extension_owned
FROM pg_catalog.pg_index ix
JOIN pg_catalog.pg_class tbl ON tbl.oid = ix.indrelid
JOIN pg_catalog.pg_namespace tn ON tn.oid = tbl.relnamespace
JOIN target_schema ts ON ts.schema_name = tn.nspname
JOIN pg_catalog.pg_class idx ON idx.oid = ix.indexrelid
JOIN pg_catalog.pg_am am ON am.oid = idx.relam
LEFT JOIN ext_deps dep ON dep.objid = idx.oid
LEFT JOIN LATERAL (
    SELECT array_agg(
        COALESCE(att.attname::text, pg_catalog.pg_get_indexdef(idx.oid, keys.ord::integer, true)::text)
        ORDER BY keys.ord
    ) AS columns
    FROM unnest(ix.indkey) WITH ORDINALITY AS keys(attnum, ord)
    LEFT JOIN pg_catalog.pg_attribute att ON att.attrelid = tbl.oid AND att.attnum = keys.attnum
    WHERE keys.ord <= ix.indnkeyatts
) AS key_cols ON TRUE
LEFT JOIN LATERAL (
    SELECT array_agg(
        pg_catalog.pg_get_indexdef(idx.oid, keys.ord::integer, true)::text
        ORDER BY keys.ord
    ) AS included_columns
    FROM unnest(ix.indkey) WITH ORDINALITY AS keys(attnum, ord)
    WHERE keys.ord > ix.indnkeyatts
) AS inc_cols ON TRUE
LEFT JOIN LATERAL (
    SELECT array_agg(opc.opcname::text ORDER BY classes.ord) AS opclasses
    FROM unnest(ix.indclass) WITH ORDINALITY AS classes(opclass_oid, ord)
    JOIN pg_catalog.pg_opclass opc ON opc.oid = classes.opclass_oid
) AS opcls ON TRUE
WHERE (:table_name::text IS NULL OR tbl.relname = :table_name)
ORDER BY tn.nspname, tbl.relname, idx.relname;

-- name: by_table
-- dialect: postgres
SELECT
    i.relname as index_name,
    t.relname as table_name,
    ix.indisunique as is_unique,
    ix.indisprimary as is_primary,
    array_agg(a.attname::text ORDER BY array_position(ix.indkey, a.attnum)) as columns
FROM
    pg_class t,
    pg_class i,
    pg_index ix,
    pg_attribute a,
    pg_namespace n
WHERE
    t.oid = ix.indrelid
    AND i.oid = ix.indexrelid
    AND a.attrelid = t.oid
    AND a.attnum = ANY(ix.indkey)
    AND t.relkind IN ('r', 'p')
    AND t.relnamespace = n.oid
    AND n.nspname = :schema_name
    AND t.relname = :table_name
GROUP BY
    t.relname,
    i.relname,
    ix.indisunique,
    ix.indisprimary;
