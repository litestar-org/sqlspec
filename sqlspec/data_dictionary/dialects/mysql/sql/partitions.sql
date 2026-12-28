-- name: by_schema
-- dialect: mysql
SELECT
    table_schema AS schema_name,
    table_name AS table_name,
    partition_name AS partition_name,
    subpartition_name AS subpartition_name,
    partition_ordinal_position AS partition_ordinal_position,
    subpartition_ordinal_position AS subpartition_ordinal_position,
    partition_method AS partition_method,
    subpartition_method AS subpartition_method,
    partition_expression AS partition_expression,
    subpartition_expression AS subpartition_expression,
    partition_description AS partition_description,
    table_rows AS table_rows,
    avg_row_length AS avg_row_length,
    data_length AS data_length,
    index_length AS index_length,
    create_time AS create_time,
    update_time AS update_time,
    check_time AS check_time,
    check_sum AS check_sum,
    partition_comment AS partition_comment
FROM information_schema.partitions
WHERE table_schema = COALESCE(:schema_name, DATABASE())
  AND partition_name IS NOT NULL
ORDER BY table_schema, table_name, partition_ordinal_position, subpartition_ordinal_position;
