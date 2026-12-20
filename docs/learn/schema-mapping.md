# Schema Mapping

By default, `select`, `select_one`, `select_one_or_none`, and their `fetch*` aliases return `dict[str, Any]` rows. Passing `schema_type=` hydrates rows directly into typed Python structures while preserving static type inference in `mypy` and `pyright`.

## Mapping Rows to msgspec.Struct

Use `msgspec.Struct` for typed row objects. Install the `msgspec` extra before
running this example:

```bash
uv add "sqlspec[msgspec]"
```

```{ .python title="docs/examples/querying/schema_mapping.py" }
--8<-- "docs/examples/querying/schema_mapping.py:example"
```

Notice how `schema_type=User` narrows each method's static return type automatically:

- `session.select(..., schema_type=User)` returns `list[User]`.
- `session.select_one(..., schema_type=User)` returns `User`.
- `session.select_one_or_none(..., schema_type=User)` returns `User | None`.

## Supported Schema Libraries

SQLSpec's schema dispatcher supports five model families out of the box without requiring adapter-specific glue code:

| Model Family | Install Extra | Best When |
| --- | --- | --- |
| `msgspec.Struct` | `sqlspec[msgspec]` | High-throughput APIs, Litestar `MsgspecDTO` endpoints, low GC pressure, strict C-speed decoding |
| `typing.TypedDict` | *(built-in)* | Lightweight static typing over plain `dict` rows at zero runtime conversion cost |
| `dataclasses.dataclass` | *(built-in)* | Standard-library domain value objects with zero external dependencies |
| `pydantic.BaseModel` | `sqlspec[pydantic]` | FastAPI applications or rich field validators (`EmailStr`, custom `@field_validator`) |
| `attrs` (`@define`) | `sqlspec[attrs]` | Codebases standardized on `attrs` and `cattrs` converters |

Choose the extra matching your model library; they can be combined with a driver
extra in the same requirement. The `pydantic` extra includes `pydantic-extra-types`;
the `attrs` extra includes `cattrs`. `TypedDict` and dataclasses need no model-library extra.
Flat `msgspec.Struct` (including `rename=` aliases, `kw_only=True`, and parameterized generic `Struct[T]` targets), Pydantic v2 `BaseModel`, `dataclass`, and `attrs` schemas hydrate directly from cursor tuples on `SQLResult` and warm `select*`/`fetch*` calls without intermediate dictionary allocation. Constrained fields (`Annotated[..., msgspec.Meta(...)]`), `__post_init__`, `tag`/`tag_field`, and `array_like=True` route through `msgspec.convert()` so validation rules always execute.

## Comparing Schema Definitions

All supported schema types plug into the exact same `schema_type=` keyword argument:

=== "msgspec"

    ```python
    import msgspec


    class AccountRow(msgspec.Struct):
        id: int
        email: str
        is_active: bool = True
    ```

=== "TypedDict"

    ```python
    from typing import TypedDict


    class AccountRow(TypedDict):
        id: int
        email: str
        is_active: bool
    ```

=== "Pydantic"

    ```python
    from pydantic import BaseModel


    class AccountRow(BaseModel):
        id: int
        email: str
        is_active: bool = True
    ```

=== "dataclass"

    ```python
    from dataclasses import dataclass


    @dataclass(frozen=True, slots=True)
    class AccountRow:
        id: int
        email: str
        is_active: bool = True
    ```

## Column Naming and Case Normalization

Schema mapping matches SQL result column names to schema field names:

- Alias computed expressions explicitly in SQL (`SELECT COUNT(*) AS total_orders`) so column names match your struct or model attributes.
- Enterprise engines that return unquoted column identifiers in uppercase (`Oracle`, `IBM Db2`, and `ADBC` over Oracle/Db2/Snowflake/Teradata) enable `driver_features={"enable_lowercase_column_names": True}` in SQLSpec (`SybaseConfig` provides the same option with default `False` to preserve existing ASE casing) so `SELECT id, email FROM accounts` maps cleanly onto lowercase `id` and `email` Python fields without quoting every alias.
- For camelCase JSON APIs backed by `snake_case` SQL columns, configure `rename="camel"` on your `msgspec.Struct` or an alias generator on `BaseModel` while keeping SQL column projections in `snake_case`. By default, msgspec requires encoded field names inside nested values.

For trusted SQL projections with nested values that use Python field names, use
`driver.to_schema()` (which normalizes nested `msgspec.Struct` fields by
default; pass `normalize_nested=False` to require encoded names) or pass
`normalize_nested=True` to `sqlspec.utils.schema.to_schema()`. For example,
DuckDB returns `item_name` inside the struct in this query.

```python
import msgspec


class Item(msgspec.Struct, rename="camel"):
    item_name: str


class InventoryRow(msgspec.Struct):
    item: Item


rows = session.select("SELECT struct_pack(item_name := ?) AS item", "Pencil")
inventory = session.to_schema(rows, schema_type=InventoryRow)
```

`schema_type=` on `select()`, `select_one()`, `select_one_or_none()`,
`select_stream()`, and on result methods such as `get_data()`, `all()`, and
`one()` reads nested values by their encoded names only. Fetch plain rows and
call `session.to_schema()` when nested values use Python field names, as in the
example above. `select_with_total(..., count_with_window=True)` and cursor
pagination on a service map rows through `session.to_schema()`, so they accept
Python field names in nested values.

The option follows declared Struct fields through optional fields, lists, tuples,
and mapping values. Use encoded names inside tagged unions. When the Python and
encoded names both appear, the encoded name wins.

## Single-Pass JSON Decoding, Rename and Keyword-Only Structs, Generics, and Tagged Unions

When converting JSON columns or wire payloads with `sqlspec.utils.schema.to_value_type()`, `msgspec.Struct` targets decode `str`, `bytes`, `bytearray`, and `memoryview` values in a single C-level `msgspec.json.Decoder.decode()` pass without materializing an intermediate dictionary. When a `rename=` Struct receives Python field names in JSON, `to_value_type()` falls back cleanly to alias normalization.

Flat `msgspec.Struct` schemas also support direct cursor-tuple hydration for:

- **`rename=` and explicit field aliases**: Columns match both Python field names and encoded aliases (`rename="camel"`, `rename="kebab"`, `msgspec.field(name=...)`), preserving encoded-name precedence when both columns appear and honoring `forbid_unknown_fields=True`.
- **`kw_only=True` Structs**: Cached `(schema_type, column_names)` layout plans validate leaf types and construct instances via keyword arguments, automatically applying defaults and `default_factory` for omitted columns.
- **Parameterized generic Structs**: Targets such as `Box[int]` resolve their concrete field types for both `to_schema()` and direct tuple hydration.

`to_schema()` and `to_value_type()` also accept `Annotated[MyStruct, ...]` and tagged unions (`StructA | StructB` or `Union[StructA, StructB]`), routing them through `msgspec.convert()` and `msgspec.json.Decoder` while disabling direct tuple-construction bypass so `Meta` constraints and discriminators always run:

```python
from typing import Generic, TypeVar

import msgspec

from sqlspec.utils.schema import to_schema, to_value_type

T = TypeVar("T")


class Box(msgspec.Struct, Generic[T]):
    value: T


class CreatedEvent(msgspec.Struct, tag="created"):
    id: int


class DeletedEvent(msgspec.Struct, tag="deleted"):
    id: int
    reason: str


box = to_value_type(b'{"value": 42}', Box[int])
events = to_schema(
    [
        {"type": "created", "id": 1},
        {"type": "deleted", "id": 2, "reason": "expired"},
    ],
    schema_type=CreatedEvent | DeletedEvent,
)
```

## Recap

- Start with `msgspec.Struct` for fast, typed row objects, or `TypedDict` when you want static types with zero runtime allocation beyond the driver dictionary.
- Pass `schema_type=` directly to `select`, `select_one`, `select_one_or_none`, `select_with_total`, or `SQLResult.all(schema_type=...)`.
- Use explicit `AS field_name` SQL aliases for calculated columns so projections remain decoupled from underlying expression text.
