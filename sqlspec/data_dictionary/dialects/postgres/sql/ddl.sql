-- name: by_object
-- dialect: postgres
WITH extension_deps AS (
    SELECT DISTINCT
        classid,
        objid
    FROM pg_catalog.pg_depend
    WHERE deptype = 'e'
)
SELECT
    n.nspname::text AS schema_name,
    c.relname::text AS object_name,
    CASE c.relkind
        WHEN 'v' THEN 'CREATE VIEW ' || pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(c.relname) || ' AS ' || pg_catalog.pg_get_viewdef(c.oid, true)::text
        WHEN 'm' THEN 'CREATE MATERIALIZED VIEW ' || pg_catalog.quote_ident(n.nspname) || '.' || pg_catalog.quote_ident(c.relname) || ' AS ' || pg_catalog.pg_get_viewdef(c.oid, true)::text
    END AS ddl,
    'native'::text AS fidelity,
    dep.objid IS NOT NULL AS is_extension_owned
FROM pg_catalog.pg_class c
JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN extension_deps dep
    ON dep.classid = 'pg_catalog.pg_class'::regclass
   AND dep.objid = c.oid
WHERE n.nspname = :schema_name
  AND c.relname = :object_name
  AND c.relkind IN ('v', 'm')
  AND (:object_type::text IS NULL OR c.relkind = CASE :object_type
      WHEN 'view' THEN 'v'
      WHEN 'materialized_view' THEN 'm'
      ELSE ''
  END)
UNION ALL
SELECT
    n.nspname::text AS schema_name,
    p.proname::text AS object_name,
    pg_catalog.pg_get_functiondef(p.oid)::text AS ddl,
    'native'::text AS fidelity,
    dep.objid IS NOT NULL AS is_extension_owned
FROM pg_catalog.pg_proc p
JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
LEFT JOIN extension_deps dep
    ON dep.classid = 'pg_catalog.pg_proc'::regclass
   AND dep.objid = p.oid
WHERE n.nspname = :schema_name
  AND p.proname = :object_name
  AND p.prokind <> 'a'
  AND (:object_type::text IS NULL OR :object_type IN ('routine', 'function', 'procedure'))
ORDER BY schema_name, object_name;
