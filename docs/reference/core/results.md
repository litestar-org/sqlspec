# Results & Pagination

```python
from sqlspec.core import (
    ArrowResult,
    CursorPagination,
    DMLResult,
    OffsetPagination,
    Pagination,
    SQLResult,
    StackResult,
    StatementResult,
    create_arrow_result,
    create_sql_result,
)
```

Result containers for row dictionaries, hydrated schema models, scalar values, Apache Arrow tables/batches, statement stacks, and offset/cursor pagination envelopes. See [Querying](../../learn/querying.md), [Arrow Analytics](../../learn/arrow-analytics.md), and [Storage Pipelines](../../learn/storage-pipelines.md).

## Statement Results

::: sqlspec.core.result.StatementResult
    options:
      heading_level: 3
      members:
        - is_success
        - get_data
        - get_metadata
        - set_metadata

::: sqlspec.core.result.SQLResult
    options:
      heading_level: 3
      members:
        - all
        - create_cached_select
        - one
        - one_or_none
        - scalar
        - scalar_or_none
        - to_arrow
        - to_pandas
        - to_polars
        - write_to_storage_sync
        - write_to_storage_async

::: sqlspec.core.result.ArrowResult
    options:
      heading_level: 3
      members:
        - to_pandas
        - to_polars
        - to_dict
        - write_to_storage_sync
        - write_to_storage_async

::: sqlspec.core.result.DMLResult
    options:
      heading_level: 3
      members: false

::: sqlspec.core.result.StackResult
    options:
      heading_level: 3
      members:
        - get_result
        - is_sql_result
        - is_arrow_result
        - is_error

## Pagination Envelopes

::: sqlspec.core._pagination.Pagination
    options:
      heading_level: 3
      members: false

::: sqlspec.core._pagination.OffsetPagination
    options:
      heading_level: 3
      members: false

::: sqlspec.core._pagination.CursorPagination
    options:
      heading_level: 3
      members: false

## Result Factory Helpers

::: sqlspec.core.result.create_sql_result
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false

::: sqlspec.core.result.create_arrow_result
    options:
      heading_level: 4
      separate_signature: false
      show_docstring_parameters: false
