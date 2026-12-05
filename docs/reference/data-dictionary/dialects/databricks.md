# Databricks SQL Data Dictionary & SQL Catalog

```python
from sqlspec.data_dictionary import get_data_dictionary_loader, get_dialect_config

config = get_dialect_config("databricks")
```

Queries Unity Catalog `system.information_schema` views (`tables`, `columns`, `table_constraints`, `key_column_usage`, `views`, `routines`, `schemata`) with 3-part `catalog.schema.table` qualification and `SHOW TABLES`/`DESCRIBE TABLE` fallback. See the [Databricks SQL Guide](../../../databases/databricks.md) and [Data Dictionary Guide](../../../learn/data-dictionary.md) for usage examples.

## Dialect Configuration

| Setting | Value |
| --- | --- |
| **Dialect Name** | `databricks` |
| **Default Schema** | `None` |
| **Version Pattern** | `(\d+)\.(\d+)(?:\.(\d+))?` |
| **DDL Strategy** | Native `SHOW CREATE TABLE` and `system.information_schema` with `SHOW`/`DESCRIBE` fallback |
| **Catalog `.sql` Files** | `9` files (16 named queries) |

### Capabilities & Type Mappings

| Capability | Status / Minimum Version | Logical Type | Target Physical Type |
| --- | --- | --- | --- |
| `supports_arrays` | `True` | `array` | `ARRAY` |
| `supports_clustering` | `True` | `bigint` | `BIGINT` |
| `supports_cte` | `True` | `binary` | `BINARY` |
| `supports_for_update` | `False` | `blob` | `BINARY` |
| `supports_generated_columns` | `True` | `boolean` | `BOOLEAN` |
| `supports_geography` | `False` | `date` | `DATE` |
| `supports_json` | `True` | `datetime` | `TIMESTAMP` |
| `supports_maps` | `True` | `decimal` | `DECIMAL` |
| `supports_merge` | `True` | `double` | `DOUBLE` |
| `supports_on_conflict` | `False` | `float` | `DOUBLE` |
| `supports_partitioning` | `True` | `integer` | `INT` |
| `supports_prepared_statements` | `True` | `json` | `STRING` |
| `supports_returning` | `False` | `map` | `MAP` |
| `supports_roles` | `True` | `numeric` | `DECIMAL` |
| `supports_schemas` | `True` | `smallint` | `SMALLINT` |
| `supports_sequences` | `False` | `struct` | `STRUCT` |
| `supports_skip_locked` | `False` | `text` | `STRING` |
| `supports_structs` | `True` | `time` | `STRING` |
| `supports_time_travel` | `True` | `timestamp` | `TIMESTAMP_NTZ` |
| `supports_transactional_ddl` | `False` | `timestamptz` | `TIMESTAMP` |
| `supports_transactions` | `False` | `uuid` | `STRING` |
| `supports_update_from` | `False` | `varchar` | `STRING` |
| `supports_upsert` | `True` | - | - |
| `supports_uuid` | `False` | - | - |
| `supports_vectors` | `False` | - | - |
| `supports_window_functions` | `True` | - | - |

## Adapter Data Dictionary Classes

- [`DatabricksSyncDataDictionary`](../../adapters/databricks.md)

## Catalog SQL Queries

The `databricks` dialect pack defines 16 named queries across `9` domain `.sql` files loaded via `DataDictionaryLoader` (`sqlspec/data_dictionary/dialects/databricks/`):

| Domain Pack | Source File | Named Queries | Bind Parameters |
| --- | --- | --- | --- |
| `columns.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/columns.sql` | `by_schema`, `by_table` (2 named queries) | `:catalog_name`, `:schema_name`, `:table_name` |
| `constraints.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/constraints.sql` | `by_schema`, `by_table` (2 named queries) | `:catalog_name`, `:schema_name`, `:table_name` |
| `foreign_keys.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/foreign_keys.sql` | `by_schema`, `by_table` (2 named queries) | `:catalog_name`, `:schema_name`, `:table_name` |
| `objects.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/objects.sql` | `by_schema` (1 named query) | `:catalog_name`, `:schema_name` |
| `routines.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/routines.sql` | `by_schema`, `by_name` (2 named queries) | `:catalog_name`, `:routine_name`, `:schema_name` |
| `schemas.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/schemas.sql` | `list`, `current` (2 named queries) | `:catalog_name` |
| `tables.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/tables.sql` | `by_schema`, `by_table` (2 named queries) | `:catalog_name`, `:schema_name`, `:table_name` |
| `version.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/version.sql` | `current` (1 named query) | *none* |
| `views.sql` | `sqlspec/data_dictionary/dialects/databricks/sql/views.sql` | `by_schema`, `by_name` (2 named queries) | `:catalog_name`, `:schema_name`, `:view_name` |
