-- name: by_schema
-- dialect: oracle
SELECT
    i.table_owner AS schema_name,
    i.table_name,
    i.index_name,
    i.index_type,
    i.uniqueness,
    i.compression,
    i.prefix_length,
    i.tablespace_name,
    i.status,
    i.partitioned,
    i.temporary,
    i.generated,
    i.visibility,
    i.blevel,
    i.leaf_blocks,
    i.distinct_keys,
    i.avg_leaf_blocks_per_key,
    i.avg_data_blocks_per_key,
    i.clustering_factor,
    CASE WHEN i.uniqueness = 'UNIQUE' THEN 1 ELSE 0 END AS is_unique,
    CASE
        WHEN MAX(CASE WHEN c.constraint_type = 'P' THEN 1 ELSE 0 END) = 1 THEN 1
        ELSE 0
    END AS is_primary,
    LISTAGG(ic.column_name, ',') WITHIN GROUP (ORDER BY ic.column_position) AS columns
FROM all_indexes i
LEFT JOIN all_ind_columns ic
  ON ic.index_owner = i.owner
  AND ic.index_name = i.index_name
  AND ic.table_owner = i.table_owner
  AND ic.table_name = i.table_name
LEFT JOIN all_constraints c
  ON c.owner = i.table_owner
  AND c.table_name = i.table_name
  AND c.index_owner = i.owner
  AND c.index_name = i.index_name
  AND c.constraint_type = 'P'
WHERE i.table_owner = COALESCE(:schema_name, USER)
  AND (:table_name IS NULL OR i.table_name = :table_name)
GROUP BY
    i.table_owner,
    i.owner,
    i.table_name,
    i.index_name,
    i.index_type,
    i.uniqueness,
    i.compression,
    i.prefix_length,
    i.tablespace_name,
    i.status,
    i.partitioned,
    i.temporary,
    i.generated,
    i.visibility,
    i.blevel,
    i.leaf_blocks,
    i.distinct_keys,
    i.avg_leaf_blocks_per_key,
    i.avg_data_blocks_per_key,
    i.clustering_factor
ORDER BY i.table_owner, i.table_name, i.index_name;

-- name: by_table
-- dialect: oracle
SELECT
    i.table_owner AS schema_name,
    i.index_name,
    i.table_name AS table_name,
    CASE WHEN i.uniqueness = 'UNIQUE' THEN 1 ELSE 0 END AS is_unique,
    CASE
        WHEN MAX(CASE WHEN c.constraint_type = 'P' THEN 1 ELSE 0 END) = 1 THEN 1
        ELSE 0
    END AS is_primary,
    LISTAGG(ic.column_name, ',') WITHIN GROUP (ORDER BY ic.column_position) AS columns
FROM all_indexes i
JOIN all_ind_columns ic
  ON i.owner = ic.index_owner
  AND i.index_name = ic.index_name
  AND i.table_owner = ic.table_owner
  AND i.table_name = ic.table_name
LEFT JOIN all_constraints c
  ON c.owner = i.table_owner
  AND c.table_name = i.table_name
  AND c.index_owner = i.owner
  AND c.index_name = i.index_name
  AND c.constraint_type = 'P'
WHERE i.table_name = :table_name
  AND i.table_owner = COALESCE(:schema_name, USER)
GROUP BY i.table_owner, i.owner, i.index_name, i.table_name, i.uniqueness;

-- name: expressions
-- dialect: oracle
SELECT
    ie.table_owner AS schema_name,
    ie.table_name,
    ie.index_name,
    ie.column_position,
    ie.column_expression
FROM all_ind_expressions ie
WHERE ie.table_owner = COALESCE(:schema_name, USER)
  AND (:table_name IS NULL OR ie.table_name = :table_name)
ORDER BY ie.table_owner, ie.table_name, ie.index_name, ie.column_position;
