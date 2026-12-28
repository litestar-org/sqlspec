"""Type guard functions for runtime type checking in SQLSpec.

This module provides type-safe runtime checks that help the type checker
understand type narrowing, replacing defensive hasattr() and duck typing patterns.
"""

import inspect
import sys
import typing
from collections.abc import Sequence
from collections.abc import Set as AbstractSet
from dataclasses import Field
from dataclasses import fields as dataclasses_fields
from types import GenericAlias
from typing import TYPE_CHECKING, Any, Final, Literal, cast, final, get_origin

from mypy_extensions import mypyc_attr
from typing_extensions import is_typeddict

from sqlspec._typing import Empty
from sqlspec.protocols import (
    DictProtocol,
    HasExpressionAndParametersProtocol,
    HasExpressionAndSQLProtocol,
    HasExpressionProtocol,
    HasMigrationConfigProtocol,
    HasParameterBuilderProtocol,
    HasSQLGlotExpressionProtocol,
    HasStatementConfigFactoryProtocol,
    HasValueProtocol,
    SupportsArrowResults,
    WithMethodProtocol,
)
from sqlspec.typing import ATTRS_INSTALLED, LITESTAR_INSTALLED, MSGSPEC_INSTALLED, PYDANTIC_INSTALLED
from sqlspec.utils.text import camelize, kebabize, pascalize

if TYPE_CHECKING:
    from typing import TypeGuard

    from msgspec import Struct
    from sqlglot import exp

    from sqlspec._typing import AttrsInstanceStub, BaseModelStub, DTODataStub
    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.parameters._types import TypedParameter
    from sqlspec.protocols import (
        ArrowTableStatsProtocol,
        AsyncDeleteProtocol,
        AsyncReadableProtocol,
        AsyncReadBytesProtocol,
        AsyncWriteBytesProtocol,
        CursorMetadataProtocol,
        DirectStreamWriteProtocol,
        HasAddListenerProtocol,
        HasAsDictProtocol,
        HasConfigProtocol,
        HasConnectionConfigProtocol,
        HasDatabaseUrlAndBindKeyProtocol,
        HasErrorsProtocol,
        HasExtensionConfigProtocol,
        HasFieldNameProtocol,
        HasFilterAttributesProtocol,
        HasGetDataProtocol,
        HasLastRowIdProtocol,
        HasNameProtocol,
        HasNotifiesProtocol,
        HasRowcountProtocol,
        HasSqliteErrorProtocol,
        HasSqlStateProtocol,
        HasStatementTypeProtocol,
        HasTracerProviderProtocol,
        HasTypeCodeProtocol,
        HasTypecodeProtocol,
        HasTypecodeSizedProtocol,
        HasWhereProtocol,
        MappingLikeProtocol,
        NotificationProtocol,
        PipelineCapableProtocol,
        QueryResultProtocol,
        ReadableProtocol,
        SpanAttributeProtocol,
        SupportsArrayProtocol,
        SupportsCloseProtocol,
        SupportsDtypeStrProtocol,
        SupportsJsonTypeProtocol,
    )
    from sqlspec.typing import DataclassProtocol, SupportedSchemaModel

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "_reset_msgspec_rename_caches",
    "dataclass_to_dict",
    "expression_has_limit",
    "extract_dataclass_fields",
    "extract_dataclass_items",
    "get_initial_expression",
    "get_literal_parent",
    "get_msgspec_rename_config",
    "get_node_expressions",
    "get_node_this",
    "get_param_style_and_name",
    "get_value_attribute",
    "has_add_listener",
    "has_array_interface",
    "has_arrow_table_stats",
    "has_asdict_method",
    "has_config_attribute",
    "has_connection_config",
    "has_cursor_metadata",
    "has_database_url_and_bind_key",
    "has_dict_attribute",
    "has_dtype_str",
    "has_errors",
    "has_expression_and_parameters",
    "has_expression_and_sql",
    "has_expression_attr",
    "has_expressions_attribute",
    "has_extension_config",
    "has_field_name",
    "has_filter_attributes",
    "has_get_data",
    "has_lastrowid",
    "has_migration_config",
    "has_name",
    "has_notifies",
    "has_parameter_builder",
    "has_parent_attribute",
    "has_pipeline_capability",
    "has_query_result_metadata",
    "has_rowcount",
    "has_span_attribute",
    "has_sqlglot_expression",
    "has_sqlite_error",
    "has_sqlstate",
    "has_statement_config_factory",
    "has_statement_type",
    "has_this_attribute",
    "has_tracer_provider",
    "has_type_code",
    "has_typecode",
    "has_typecode_and_len",
    "has_with_method",
    "is_async_readable",
    "is_attrs_instance",
    "is_attrs_instance_with_field",
    "is_attrs_instance_without_field",
    "is_attrs_schema",
    "is_copy_statement",
    "is_dataclass",
    "is_dataclass_instance",
    "is_dataclass_with_field",
    "is_dataclass_without_field",
    "is_dict",
    "is_dict_row",
    "is_dict_with_field",
    "is_dict_without_field",
    "is_dto_data",
    "is_expression",
    "is_iterable_parameters",
    "is_local_path",
    "is_mapping_like",
    "is_msgspec_struct",
    "is_msgspec_struct_with_field",
    "is_msgspec_struct_without_field",
    "is_notification",
    "is_number_literal",
    "is_pydantic_model",
    "is_pydantic_model_with_field",
    "is_pydantic_model_without_field",
    "is_readable",
    "is_schema",
    "is_schema_or_dict",
    "is_schema_or_dict_with_field",
    "is_schema_or_dict_without_field",
    "is_schema_with_field",
    "is_schema_without_field",
    "is_statement_filter",
    "is_string_literal",
    "is_typed_dict",
    "is_typed_parameter",
    "resolve_row_format",
    "supports_arrow_results",
    "supports_async_delete",
    "supports_async_read_bytes",
    "supports_async_write_bytes",
    "supports_close",
    "supports_direct_stream_write",
    "supports_json_type",
    "supports_where",
)

_CACHE_MISS: Final = object()
_MSGSPEC_RENAME_CACHE_MAX_SIZE: Final[int] = 1024
WINDOWS_DRIVE_PATTERN_LENGTH: Final[int] = 3
_BASE_GENERIC_ALIAS: Final[Any] = getattr(typing, "_BaseGenericAlias", None)
_GENERIC_ALIAS_TYPES: Final[tuple[type[Any], ...]] = (
    (GenericAlias, _BASE_GENERIC_ALIAS) if isinstance(_BASE_GENERIC_ALIAS, type) else (GenericAlias,)
)

_MSGSPEC_STRUCT_CLS: "type[Any] | None" = None
_MSGSPEC_STRUCT_META: "type[Any] | None" = None


def is_readable(obj: Any) -> "TypeGuard[ReadableProtocol]":
    """Check if an object is readable (has a read method)."""
    try:
        return callable(obj.read)
    except AttributeError:
        return False


def is_async_readable(obj: Any) -> "TypeGuard[AsyncReadableProtocol]":
    """Check if an object exposes an async read method."""
    try:
        return callable(obj.read) and inspect.iscoroutinefunction(obj.read)
    except AttributeError:
        return False


def is_notification(obj: Any) -> "TypeGuard[NotificationProtocol]":
    """Check if an object is a database notification with channel and payload."""
    return hasattr(obj, "channel") and hasattr(obj, "payload")


def has_pipeline_capability(obj: Any) -> "TypeGuard[PipelineCapableProtocol]":
    """Check if a connection supports pipeline execution."""
    try:
        return callable(obj.run_pipeline)
    except AttributeError:
        return False


def has_query_result_metadata(obj: Any) -> "TypeGuard[QueryResultProtocol]":
    """Check if an object has query result metadata (tag/status)."""
    return hasattr(obj, "tag") or hasattr(obj, "status")


def has_array_interface(obj: Any) -> "TypeGuard[SupportsArrayProtocol]":
    """Check if an object supports the array interface (like NumPy arrays).

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.
    """
    _warn_deprecated_type_guard("has_array_interface")
    return hasattr(obj, "__array__")


def has_cursor_metadata(obj: Any) -> "TypeGuard[CursorMetadataProtocol]":
    """Check if an object has cursor metadata (description)."""
    return hasattr(obj, "description")


def has_add_listener(obj: Any) -> "TypeGuard[HasAddListenerProtocol]":
    """Check if an object exposes add_listener()."""
    try:
        return callable(obj.add_listener)
    except AttributeError:
        return False


def has_notifies(obj: Any) -> "TypeGuard[HasNotifiesProtocol]":
    """Check if an object exposes notifies."""
    return hasattr(obj, "notifies")


def has_extension_config(obj: Any) -> "TypeGuard[HasExtensionConfigProtocol]":
    """Check if an object exposes extension_config mapping."""
    return hasattr(obj, "extension_config")


def has_config_attribute(obj: Any) -> "TypeGuard[HasConfigProtocol]":
    """Check if an object exposes config attribute."""
    return hasattr(obj, "config")


def has_connection_config(obj: Any) -> "TypeGuard[HasConnectionConfigProtocol]":
    """Check if an object exposes connection_config mapping."""
    return hasattr(obj, "connection_config")


def has_database_url_and_bind_key(obj: Any) -> "TypeGuard[HasDatabaseUrlAndBindKeyProtocol]":
    """Check if an object exposes database_url and bind_key."""
    return hasattr(obj, "database_url") and hasattr(obj, "bind_key")


def has_name(obj: Any) -> "TypeGuard[HasNameProtocol]":
    """Check if an object exposes __name__."""
    return hasattr(obj, "__name__")


def has_field_name(obj: Any) -> "TypeGuard[HasFieldNameProtocol]":
    """Check if an object exposes field_name attribute."""
    return hasattr(obj, "field_name")


def has_filter_attributes(obj: Any) -> "TypeGuard[HasFilterAttributesProtocol]":
    """Check if an object exposes filter attribute set."""
    return hasattr(obj, "field_name") and hasattr(obj, "operation") and hasattr(obj, "value")


def has_get_data(obj: Any) -> "TypeGuard[HasGetDataProtocol]":
    """Check if an object exposes get_data()."""
    try:
        return callable(obj.get_data)
    except AttributeError:
        return False


def has_arrow_table_stats(obj: Any) -> "TypeGuard[ArrowTableStatsProtocol]":
    """Check if an object exposes Arrow row/byte stats."""
    return hasattr(obj, "num_rows") and hasattr(obj, "nbytes")


def has_rowcount(obj: Any) -> "TypeGuard[HasRowcountProtocol]":
    """Check if a cursor exposes rowcount metadata."""
    return hasattr(obj, "rowcount")


def has_lastrowid(obj: Any) -> "TypeGuard[HasLastRowIdProtocol]":
    """Check if a cursor exposes lastrowid metadata."""
    return hasattr(obj, "lastrowid")


def has_dtype_str(obj: Any) -> "TypeGuard[SupportsDtypeStrProtocol]":
    """Check if a dtype exposes string descriptor.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.
    """
    _warn_deprecated_type_guard("has_dtype_str")
    return hasattr(obj, "str")


def has_statement_type(obj: Any) -> "TypeGuard[HasStatementTypeProtocol]":
    """Check if a cursor exposes statement_type metadata."""
    return hasattr(obj, "statement_type")


def has_typecode(obj: Any) -> "TypeGuard[HasTypecodeProtocol]":
    """Check if an array-like object exposes typecode.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.
    """
    _warn_deprecated_type_guard("has_typecode")
    return hasattr(obj, "typecode")


def has_typecode_and_len(obj: Any) -> "TypeGuard[HasTypecodeSizedProtocol]":
    """Check if an array-like object exposes typecode and length.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.
    """
    _warn_deprecated_type_guard("has_typecode_and_len")
    return hasattr(obj, "typecode") and hasattr(obj, "__len__")


def has_type_code(obj: Any) -> "TypeGuard[HasTypeCodeProtocol]":
    """Check if an object exposes type_code."""
    return hasattr(obj, "type_code")


def has_sqlstate(obj: Any) -> "TypeGuard[HasSqlStateProtocol]":
    """Check if an exception exposes sqlstate."""
    return hasattr(obj, "sqlstate")


def has_sqlite_error(obj: Any) -> "TypeGuard[HasSqliteErrorProtocol]":
    """Check if an exception exposes sqlite error details."""
    return hasattr(obj, "sqlite_errorcode")


def has_errors(obj: Any) -> "TypeGuard[HasErrorsProtocol]":
    """Check if an exception exposes errors."""
    return hasattr(obj, "errors")


def has_span_attribute(obj: Any) -> "TypeGuard[SpanAttributeProtocol]":
    """Check if a span exposes set_attribute."""
    try:
        return callable(obj.set_attribute)
    except AttributeError:
        return False


def has_tracer_provider(obj: Any) -> "TypeGuard[HasTracerProviderProtocol]":
    """Check if an object exposes get_tracer."""
    try:
        return callable(obj.get_tracer)
    except AttributeError:
        return False


def supports_async_read_bytes(obj: Any) -> "TypeGuard[AsyncReadBytesProtocol]":
    """Check if backend supports async read_bytes."""
    try:
        return callable(obj.read_bytes_async)
    except AttributeError:
        return False


def supports_async_write_bytes(obj: Any) -> "TypeGuard[AsyncWriteBytesProtocol]":
    """Check if backend supports async write_bytes."""
    try:
        return callable(obj.write_bytes_async)
    except AttributeError:
        return False


def supports_direct_stream_write(obj: Any) -> "TypeGuard[DirectStreamWriteProtocol]":
    """Return whether a storage backend instance implements DirectStreamWriteProtocol.

    Args:
        obj: Candidate storage backend object to inspect.

    Returns:
        True if obj is an instance exposing direct synchronous and asynchronous write streams.
    """
    if isinstance(obj, type):
        return False
    try:
        return (
            callable(obj.supports_direct_arrow_write)
            and callable(obj.open_write_stream_sync)
            and callable(obj.open_write_stream_async)
        )
    except AttributeError:
        return False


def supports_json_type(obj: Any) -> "TypeGuard[SupportsJsonTypeProtocol]":
    """Check if an object exposes JSON type support."""
    return hasattr(obj, "JSON")


def supports_close(obj: Any) -> "TypeGuard[SupportsCloseProtocol]":
    """Check if an object exposes close()."""
    try:
        return callable(obj.close)
    except AttributeError:
        return False


def supports_async_delete(obj: Any) -> "TypeGuard[AsyncDeleteProtocol]":
    """Check if backend supports async delete.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.
    """
    _warn_deprecated_type_guard("supports_async_delete")
    try:
        return callable(obj.delete_async)
    except AttributeError:
        return False


def supports_where(obj: Any) -> "TypeGuard[HasWhereProtocol]":
    """Check if an SQL expression supports WHERE clauses."""
    try:
        return callable(obj.where)
    except AttributeError:
        return False


def is_typed_dict(obj: Any) -> "TypeGuard[type]":
    """Check if an object is a TypedDict class.

    Args:
        obj: The object to check

    Returns:
        True if the object is a TypedDict class, False otherwise
    """
    return is_typeddict(obj)


def is_statement_filter(obj: Any) -> "TypeGuard[StatementFilter]":
    """Check if an object implements the StatementFilter protocol.

    Args:
        obj: The object to check

    Returns:
        True if the object is a StatementFilter, False otherwise
    """
    return getattr(obj, "_is_statement_filter", False) is True


def is_dict_row(row: Any) -> "TypeGuard[dict[str, Any]]":
    """Check if a row is a dictionary.

    Args:
        row: The row to check

    Returns:
        True if the row is a dictionary, False otherwise
    """
    return type(row) is dict


def is_mapping_like(obj: Any) -> "TypeGuard[MappingLikeProtocol]":
    """Check if an object can be converted to dict via dict() constructor.

    This matches database row types like sqlite3.Row, asyncpg.Record, psycopg.Row
    that have keys() method and support __getitem__ access.

    Args:
        obj: The object to check

    Returns:
        True if the object has keys() method and __getitem__, False otherwise
    """
    try:
        return callable(obj.keys)
    except AttributeError:
        return False


def resolve_row_format(
    rows: "Sequence[Any] | None", *, default: "Literal['dict', 'tuple', 'record']" = "tuple"
) -> "Literal['dict', 'tuple', 'record']":
    """Resolve the raw row format from the first row in a result set."""
    if not rows:
        return default

    first_row = rows[0]
    if type(first_row) is tuple:
        return default
    if is_dict_row(first_row):
        return "dict"
    if is_mapping_like(first_row):
        return "record"
    return default


def has_asdict_method(obj: Any) -> "TypeGuard[HasAsDictProtocol]":
    """Check if an object has _asdict() method.

    Args:
        obj: The object to check

    Returns:
        True if the object has _asdict() method, False otherwise
    """
    try:
        return callable(obj._asdict)
    except AttributeError:
        return False


def is_iterable_parameters(parameters: Any) -> "TypeGuard[Sequence[Any]]":
    """Check if parameters are iterable (but not string or dict).

    Args:
        parameters: The parameters to check

    Returns:
        True if the parameters are iterable, False otherwise
    """
    return isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, dict))


def has_with_method(obj: Any) -> "TypeGuard[WithMethodProtocol]":
    """Check if an object has a callable ``with_`` method.

    This is a more specific check than hasattr for SQLGlot expressions.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: The object to check

    Returns:
        True if the object has a callable ``with_`` method, False otherwise
    """
    _warn_deprecated_type_guard("has_with_method")
    return isinstance(obj, WithMethodProtocol)


def is_dataclass_instance(obj: Any) -> "TypeGuard[DataclassProtocol]":
    """Check if an object is a dataclass instance.

    Args:
        obj: An object to check.

    Returns:
        True if the object is a dataclass instance.
    """
    return not isinstance(obj, type) and hasattr(type(obj), "__dataclass_fields__")


def is_dataclass(obj: Any) -> "TypeGuard[DataclassProtocol]":
    """Check if an object is a dataclass.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    cls = obj if isinstance(obj, type) else type(obj)
    return hasattr(cls, "__dataclass_fields__")


def is_dataclass_with_field(obj: Any, field_name: str) -> "TypeGuard[DataclassProtocol]":
    """Check if an object is a dataclass and has a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_dataclass_with_field")
    return _is_dataclass_with_field(obj, field_name)


def is_dataclass_without_field(obj: Any, field_name: str) -> "TypeGuard[DataclassProtocol]":
    """Check if an object is a dataclass and does not have a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_dataclass_without_field")
    if not is_dataclass(obj):
        return False
    return all(field.name != field_name for field in dataclasses_fields(obj))


def is_pydantic_model(obj: Any) -> "TypeGuard[BaseModelStub]":
    """Check if a value is a pydantic model class or instance.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    if not PYDANTIC_INSTALLED:
        return False
    pydantic = sys.modules.get("pydantic")
    if pydantic is None:
        return False
    base_model = pydantic.BaseModel
    if isinstance(obj, type):
        try:
            return issubclass(obj, base_model)
        except TypeError:
            return False
    return isinstance(obj, base_model)


def is_pydantic_model_with_field(obj: Any, field_name: str) -> "TypeGuard[BaseModelStub]":
    """Check if a pydantic model has a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_pydantic_model_with_field")
    return _is_pydantic_model_with_field(obj, field_name)


def is_pydantic_model_without_field(obj: Any, field_name: str) -> "TypeGuard[BaseModelStub]":
    """Check if a pydantic model does not have a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_pydantic_model_without_field")
    if not is_pydantic_model(obj):
        return False
    target_cls: Any = obj if isinstance(obj, type) else type(obj)
    fields = getattr(target_cls, "__pydantic_fields__", None)
    if fields is None:
        fields = getattr(target_cls, "model_fields", None)
        if fields is None:
            return True
    return field_name not in fields


def is_msgspec_struct(obj: Any) -> "TypeGuard[Struct]":
    """Check if a value is a msgspec struct class, parameterized generic alias, or instance.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    global _MSGSPEC_STRUCT_CLS, _MSGSPEC_STRUCT_META
    obj_type = type(obj)
    if obj_type is dict or obj_type is list or obj_type is tuple or obj_type is str or obj_type is int:
        return False
    if not MSGSPEC_INSTALLED:
        return False
    struct_cls = _MSGSPEC_STRUCT_CLS
    struct_meta = _MSGSPEC_STRUCT_META
    if struct_cls is None or struct_meta is None:
        msgspec_mod = sys.modules.get("msgspec")
        if msgspec_mod is None:
            return False
        struct_cls = msgspec_mod.Struct
        struct_meta = type(struct_cls)
        _MSGSPEC_STRUCT_CLS = struct_cls
        _MSGSPEC_STRUCT_META = struct_meta
    if type(obj_type) is struct_meta or obj_type is struct_meta:
        return True
    if isinstance(obj, type):
        return isinstance(obj, struct_meta)
    if isinstance(obj, struct_cls):
        return True
    if not isinstance(obj, _GENERIC_ALIAS_TYPES):
        return False
    origin = get_origin(obj)
    return isinstance(origin, type) and (type(origin) is struct_meta or isinstance(origin, struct_meta))


def is_msgspec_struct_with_field(obj: Any, field_name: str) -> "TypeGuard[Struct]":
    """Check if a msgspec struct has a specific field.

    Reads the C-level ``__struct_fields__`` tuple directly from the unwrapped
    origin class so forward-referenced ``TYPE_CHECKING`` annotations never
    trigger runtime evaluation errors.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_msgspec_struct_with_field")
    return _is_msgspec_struct_with_field(obj, field_name)


def is_msgspec_struct_without_field(obj: Any, field_name: str) -> "TypeGuard[Struct]":
    """Check if a msgspec struct does not have a specific field.

    Reads the C-level ``__struct_fields__`` tuple directly from the unwrapped
    origin class so forward-referenced ``TYPE_CHECKING`` annotations never
    trigger runtime evaluation errors.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_msgspec_struct_without_field")
    if not is_msgspec_struct(obj):
        return False
    origin = get_origin(obj)
    struct_type = origin if isinstance(origin, type) else (obj if isinstance(obj, type) else type(obj))
    return field_name not in getattr(struct_type, "__struct_fields__", ())


def get_msgspec_rename_config(schema_type: Any) -> "str | None":
    """Extract msgspec rename configuration from a struct type.

    Analyzes field name transformations to detect the msgspec rename pattern.
    Since msgspec doesn't store the original rename parameter directly, we infer it
    by comparing field names with their encode_name values.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        schema_type: The msgspec struct type to inspect.

    Returns:
        The rename configuration value ("camel", "kebab", "pascal", etc.) if detected,
        None if no rename configuration exists or if not a msgspec struct.
    """
    _warn_deprecated_type_guard("get_msgspec_rename_config")
    return _MSGSPEC_RENAME_CACHE.get_config(schema_type)


def is_attrs_instance(obj: Any) -> "TypeGuard[AttrsInstanceStub]":
    """Check if a value is an attrs class instance.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    if not ATTRS_INSTALLED or isinstance(obj, type):
        return False
    return isinstance(getattr(type(obj), "__attrs_attrs__", None), tuple)


def is_attrs_schema(cls: Any) -> "TypeGuard[type[AttrsInstanceStub]]":
    """Check if a class type is an attrs schema.

    Args:
        cls: Class to check.

    Returns:
        bool
    """
    if not ATTRS_INSTALLED:
        return False
    if isinstance(cls, type):
        return isinstance(getattr(cls, "__attrs_attrs__", None), tuple)
    origin = getattr(cls, "__origin__", None)
    return isinstance(origin, type) and isinstance(getattr(origin, "__attrs_attrs__", None), tuple)


def is_attrs_instance_with_field(obj: Any, field_name: str) -> "TypeGuard[AttrsInstanceStub]":
    """Check if an attrs instance has a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_attrs_instance_with_field")
    return _is_attrs_instance_with_field(obj, field_name)


def is_attrs_instance_without_field(obj: Any, field_name: str) -> "TypeGuard[AttrsInstanceStub]":
    """Check if an attrs instance does not have a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_attrs_instance_without_field")
    if not is_attrs_instance(obj):
        return False
    return all(field.name != field_name for field in getattr(type(obj), "__attrs_attrs__", ()))


def is_dict(obj: Any) -> "TypeGuard[dict[str, Any]]":
    """Check if a value is a dictionary.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    return type(obj) is dict


def is_dict_with_field(obj: Any, field_name: str) -> "TypeGuard[dict[str, Any]]":
    """Check if a dictionary has a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_dict_with_field")
    return _is_dict_with_field(obj, field_name)


def is_dict_without_field(obj: Any, field_name: str) -> "TypeGuard[dict[str, Any]]":
    """Check if a dictionary does not have a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_dict_without_field")
    return is_dict(obj) and field_name not in obj


def is_schema(obj: Any) -> "TypeGuard[SupportedSchemaModel]":
    """Check if a value is a msgspec Struct, Pydantic model, attrs instance, or schema class.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_schema")
    return _is_schema(obj)


def is_schema_or_dict(obj: Any) -> "TypeGuard[SupportedSchemaModel | dict[str, Any]]":
    """Check if a value is a msgspec Struct, Pydantic model, or dict.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_schema_or_dict")
    return _is_schema(obj) or is_dict(obj)


def is_schema_with_field(obj: Any, field_name: str) -> "TypeGuard[SupportedSchemaModel]":
    """Check if a value is a supported schema model with a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_schema_with_field")
    return _is_schema_with_field(obj, field_name)


def is_schema_without_field(obj: Any, field_name: str) -> "TypeGuard[SupportedSchemaModel]":
    """Check if a value is a supported schema model without a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_schema_without_field")
    return _is_schema(obj) and not _is_schema_with_field(obj, field_name)


def is_schema_or_dict_with_field(obj: Any, field_name: str) -> "TypeGuard[SupportedSchemaModel | dict[str, Any]]":
    """Check if a value is a supported schema model or dict with a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_schema_or_dict_with_field")
    return _is_schema_or_dict_with_field(obj, field_name)


def is_schema_or_dict_without_field(obj: Any, field_name: str) -> "TypeGuard[SupportedSchemaModel | dict[str, Any]]":
    """Check if a value is a supported schema model or dict without a specific field.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Value to check.
        field_name: Field name to check for.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_schema_or_dict_without_field")
    return (_is_schema(obj) or is_dict(obj)) and not _is_schema_or_dict_with_field(obj, field_name)


def is_dto_data(v: Any) -> "TypeGuard[DTODataStub[Any]]":
    """Check if a value is a Litestar DTOData object.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        v: Value to check.

    Returns:
        bool
    """
    _warn_deprecated_type_guard("is_dto_data")
    if not LITESTAR_INSTALLED:
        return False
    data_structures = sys.modules.get("litestar.dto.data_structures")
    return data_structures is not None and isinstance(v, data_structures.DTOData)


def is_expression(obj: Any) -> "TypeGuard[exp.Expr]":
    """Check if a value is a sqlglot Expression.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    sqlglot_expressions = sys.modules.get("sqlglot.expressions")
    return sqlglot_expressions is not None and isinstance(obj, sqlglot_expressions.Expr)


def has_dict_attribute(obj: Any) -> "TypeGuard[DictProtocol]":
    """Check if an object has a __dict__ attribute.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    return isinstance(obj, DictProtocol)


def extract_dataclass_fields(
    obj: "DataclassProtocol",
    exclude_none: bool = False,
    exclude_empty: bool = False,
    include: "AbstractSet[str] | None" = None,
    exclude: "AbstractSet[str] | None" = None,
) -> "tuple[Field[Any], ...]":
    """Extract dataclass fields.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: A dataclass instance.
        exclude_none: Whether to exclude None values.
        exclude_empty: Whether to exclude Empty values.
        include: An iterable of fields to include.
        exclude: An iterable of fields to exclude.

    Raises:
        ValueError: If there are fields that are both included and excluded.

    Returns:
        A tuple of dataclass fields.
    """
    _warn_deprecated_type_guard("extract_dataclass_fields")
    return _extract_dataclass_fields(obj, exclude_none, exclude_empty, include, exclude)


def extract_dataclass_items(
    obj: "DataclassProtocol",
    exclude_none: bool = False,
    exclude_empty: bool = False,
    include: "AbstractSet[str] | None" = None,
    exclude: "AbstractSet[str] | None" = None,
) -> "tuple[tuple[str, Any], ...]":
    """Extract name-value pairs from a dataclass instance.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: A dataclass instance.
        exclude_none: Whether to exclude None values.
        exclude_empty: Whether to exclude Empty values.
        include: An iterable of fields to include.
        exclude: An iterable of fields to exclude.

    Returns:
        A tuple of key/value pairs.
    """
    _warn_deprecated_type_guard("extract_dataclass_items")
    dataclass_fields = _extract_dataclass_fields(obj, exclude_none, exclude_empty, include, exclude)
    return tuple((field.name, object.__getattribute__(obj, field.name)) for field in dataclass_fields)


def dataclass_to_dict(
    obj: "DataclassProtocol",
    exclude_none: bool = False,
    exclude_empty: bool = False,
    convert_nested: bool = True,
    exclude: "AbstractSet[str] | None" = None,
) -> "dict[str, Any]":
    """Convert a dataclass instance to a dictionary.

    Args:
        obj: A dataclass instance.
        exclude_none: Whether to exclude None values.
        exclude_empty: Whether to exclude Empty values.
        convert_nested: Whether to recursively convert nested dataclasses.
        exclude: An iterable of fields to exclude.

    Returns:
        A dictionary of key/value pairs.
    """
    ret: dict[str, Any] = {}
    for field in _extract_dataclass_fields(obj, exclude_none, exclude_empty, exclude=exclude):
        value = object.__getattribute__(obj, field.name)
        ret[field.name] = _convert_dataclass_value(value, exclude_none, exclude_empty) if convert_nested else value
    return ret


def get_node_this(node: "exp.Expr", default: Any | None = None) -> Any:
    """Safely get the 'this' attribute from a SQLGlot node.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        node: The SQLGlot expression node
        default: Default value if 'this' attribute doesn't exist

    Returns:
        The value of node.this or the default value
    """
    _warn_deprecated_type_guard("get_node_this")
    try:
        return node.this
    except AttributeError:
        return default


def has_this_attribute(node: "exp.Expr") -> bool:
    """Check if a node has the 'this' attribute without using hasattr().

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        node: The SQLGlot expression node

    Returns:
        True if the node has a 'this' attribute, False otherwise
    """
    _warn_deprecated_type_guard("has_this_attribute")
    try:
        _ = node.this
    except AttributeError:
        return False
    return True


def get_node_expressions(node: "exp.Expression", default: Any | None = None) -> Any:
    """Safely get the 'expressions' attribute from a SQLGlot node.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        node: The SQLGlot expression node
        default: Default value if 'expressions' attribute doesn't exist

    Returns:
        The value of node.expressions or the default value
    """
    _warn_deprecated_type_guard("get_node_expressions")
    try:
        return node.expressions
    except AttributeError:
        return default


def has_expressions_attribute(node: "exp.Expression") -> bool:
    """Check if a node has the 'expressions' attribute without using hasattr().

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        node: The SQLGlot expression node

    Returns:
        True if the node has an 'expressions' attribute, False otherwise
    """
    _warn_deprecated_type_guard("has_expressions_attribute")
    try:
        _ = node.expressions
    except AttributeError:
        return False
    return True


def get_literal_parent(literal: "exp.Expression", default: Any | None = None) -> Any:
    """Safely get the 'parent' attribute from a SQLGlot literal.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        literal: The SQLGlot expression
        default: Default value if 'parent' attribute doesn't exist

    Returns:
        The value of literal.parent or the default value
    """
    _warn_deprecated_type_guard("get_literal_parent")
    try:
        return literal.parent
    except AttributeError:
        return default


def has_parent_attribute(literal: "exp.Expression") -> bool:
    """Check if a literal has the 'parent' attribute without using hasattr().

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        literal: The SQLGlot expression

    Returns:
        True if the literal has a 'parent' attribute, False otherwise
    """
    _warn_deprecated_type_guard("has_parent_attribute")
    try:
        _ = literal.parent
    except AttributeError:
        return False
    return True


def is_string_literal(literal: "exp.Literal") -> bool:
    """Check if a literal is a string literal without using hasattr().

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        literal: The SQLGlot Literal expression

    Returns:
        True if the literal is a string, False otherwise
    """
    _warn_deprecated_type_guard("is_string_literal")
    try:
        return bool(literal.is_string)
    except AttributeError:
        try:
            return isinstance(literal.this, str)
        except AttributeError:
            return False


def is_number_literal(literal: "exp.Literal") -> bool:
    """Check if a literal is a number literal without using hasattr().

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        literal: The SQLGlot Literal expression

    Returns:
        True if the literal is a number, False otherwise
    """
    _warn_deprecated_type_guard("is_number_literal")
    try:
        return bool(literal.is_number)
    except AttributeError:
        try:
            if literal.this is not None:
                float(str(literal.this))
                return True
        except (AttributeError, ValueError, TypeError):
            pass
        return False


def get_initial_expression(context: Any) -> "exp.Expr | None":
    """Safely get initial_expression from context.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        context: SQL processing context

    Returns:
        The initial expression or None if not available
    """
    _warn_deprecated_type_guard("get_initial_expression")
    try:
        return context.initial_expression  # type: ignore[no-any-return]
    except AttributeError:
        return None


def expression_has_limit(expr: "exp.Expression | None") -> bool:
    """Check if an expression has a limit clause.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        expr: SQLGlot expression to check

    Returns:
        True if expression has limit in args, False otherwise
    """
    _warn_deprecated_type_guard("expression_has_limit")
    if expr is None:
        return False
    try:
        return "limit" in expr.args
    except AttributeError:
        return False


def get_value_attribute(obj: Any) -> Any:
    """Safely get the 'value' attribute from an object.

    Args:
        obj: Object to get value from

    Returns:
        The value attribute or the object itself if no value attribute
    """
    if isinstance(obj, HasValueProtocol):
        return obj.value
    return obj


def get_param_style_and_name(param: Any) -> "tuple[str | None, str | None]":
    """Safely get style and name attributes from a parameter.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        param: Parameter object

    Returns:
        Tuple of (style, name) or (None, None) if attributes don't exist
    """
    _warn_deprecated_type_guard("get_param_style_and_name")
    try:
        style = param.style
        name = param.name
    except AttributeError:
        return None, None
    return style, name


def is_copy_statement(expression: Any) -> "TypeGuard[exp.Expr]":
    """Check if the SQL expression is a PostgreSQL COPY statement.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        expression: The SQL expression to check

    Returns:
        True if this is a COPY statement, False otherwise
    """
    _warn_deprecated_type_guard("is_copy_statement")
    if expression is None:
        return False

    sqlglot_expressions = sys.modules.get("sqlglot.expressions")
    if sqlglot_expressions is None:
        return False

    try:
        copy_expr = sqlglot_expressions.Copy
    except AttributeError:
        copy_expr = None
    if copy_expr is not None and isinstance(expression, copy_expr):
        return True

    if isinstance(expression, (sqlglot_expressions.Command, sqlglot_expressions.Anonymous)):
        sql_text = str(expression).strip().upper()
        return sql_text.startswith("COPY ")

    return False


def is_typed_parameter(obj: Any) -> "TypeGuard[TypedParameter]":
    """Check if an object is a typed parameter.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: The object to check

    Returns:
        True if the object is a TypedParameter, False otherwise
    """
    _warn_deprecated_type_guard("is_typed_parameter")
    from sqlspec.core.parameters._types import TypedParameter

    return isinstance(obj, TypedParameter)


def has_expression_and_sql(obj: Any) -> "TypeGuard[HasExpressionAndSQLProtocol]":
    """Check if an object is a SQL carrier exposing 'expression' and 'sql' attributes.

    SQLGlot nodes return False: their 'expression' attribute holds the node's right operand.

    Args:
        obj: The object to check

    Returns:
        True if the object carries SQL through both attributes, False otherwise
    """
    sqlglot_expressions = sys.modules.get("sqlglot.expressions")
    if sqlglot_expressions is not None and isinstance(obj, sqlglot_expressions.Expr):
        return False
    if not hasattr(obj, "expression"):
        return False
    if hasattr(obj, "raw_sql"):
        return True
    return hasattr(obj, "sql")


def has_expression_and_parameters(obj: Any) -> "TypeGuard[HasExpressionAndParametersProtocol]":
    """Check if an object has both 'expression' and 'parameters' attributes.

    This is used to identify objects that contain both SQL expressions
    and parameter mappings.

    Args:
        obj: The object to check

    Returns:
        True if the object has both attributes, False otherwise
    """
    return isinstance(obj, HasExpressionAndParametersProtocol)


def is_local_path(uri: str) -> bool:
    r"""Check if URI represents a local filesystem path.

    Detects local paths including:
        - file:// URIs
        - Absolute paths (Unix: /, Windows: C:\)
        - Relative paths (., .., ~)

    Args:
        uri: URI or path string to check.

    Returns:
        True if uri is a local path, False for remote URIs.
    """
    if not uri:
        return False

    if "://" in uri and not uri.startswith("file://"):
        return False

    if uri.startswith("file://"):
        return True

    if uri.startswith("/"):
        return True

    if uri.startswith((".", "~")):
        return True

    if len(uri) >= WINDOWS_DRIVE_PATTERN_LENGTH and uri[1:3] == ":\\":
        return True

    return "/" in uri or "\\" in uri


def supports_arrow_results(obj: Any) -> "TypeGuard[SupportsArrowResults]":
    """Check if object supports Arrow result format.

    Use this type guard to check if a driver or adapter supports returning
    query results in Apache Arrow format via select_to_arrow() method.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        obj: Object to check for Arrow results support.

    Returns:
        True if object implements SupportsArrowResults protocol.
    """
    _warn_deprecated_type_guard("supports_arrow_results")
    return isinstance(obj, SupportsArrowResults)


def has_parameter_builder(obj: Any) -> "TypeGuard[HasParameterBuilderProtocol]":
    """Check if an object has an add_parameter method."""
    return isinstance(obj, HasParameterBuilderProtocol)


def has_expression_attr(obj: Any) -> "TypeGuard[HasExpressionProtocol]":
    """Check if an object has an _expression attribute."""
    return isinstance(obj, HasExpressionProtocol)


def has_sqlglot_expression(obj: Any) -> "TypeGuard[HasSQLGlotExpressionProtocol]":
    """Check if an object has a sqlglot_expression property."""
    return isinstance(obj, HasSQLGlotExpressionProtocol)


def has_statement_config_factory(obj: Any) -> "TypeGuard[HasStatementConfigFactoryProtocol]":
    """Check if an object has a _create_statement_config method.

    Used to check if a config object can create statement configs dynamically.

    Args:
        obj: The object to check.

    Returns:
        True if the object has a _create_statement_config method.
    """
    return isinstance(obj, HasStatementConfigFactoryProtocol)


def has_migration_config(obj: Any) -> "TypeGuard[HasMigrationConfigProtocol]":
    """Check if an object has a migration_config attribute.

    Used to check if a database config supports migrations.

    Args:
        obj: The object to check.

    Returns:
        True if the object has a migration_config attribute.
    """
    return isinstance(obj, HasMigrationConfigProtocol)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _MsgspecRenameCache:
    """Thread-safe copy-on-write cache for msgspec struct rename metadata."""

    __slots__ = ("_config_cache", "_lock", "_max_size", "_pattern_cache")

    def __init__(self, max_size: int = _MSGSPEC_RENAME_CACHE_MAX_SIZE) -> None:
        self._max_size = max_size
        self._lock = _Lock()
        self._config_cache: dict[object, str | None] = {}
        self._pattern_cache: dict[tuple[str, str], str | None] = {}

    def get_config(self, schema_type: Any) -> "str | None":
        """Extract and cache rename configuration for a msgspec struct type.

        Reads C-level ``__struct_fields__`` and ``__struct_encode_fields__`` from
        the unwrapped origin class so parameterized generic aliases and
        ``TYPE_CHECKING`` forward references resolve without invoking
        ``msgspec.structs.fields``.
        """
        cached = self._config_cache.get(schema_type, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("str | None", cached)

        if not MSGSPEC_INSTALLED or not is_msgspec_struct(schema_type):
            return self._store_config(schema_type, None)

        origin = get_origin(schema_type)
        struct_type = (
            origin
            if isinstance(origin, type)
            else (schema_type if isinstance(schema_type, type) else type(schema_type))
        )
        field_names: tuple[str, ...] = getattr(struct_type, "__struct_fields__", ())
        encode_names: tuple[str, ...] = getattr(struct_type, "__struct_encode_fields__", ())
        if not field_names or not encode_names:
            return self._store_config(schema_type, None)

        for field_name, encode_name in zip(field_names, encode_names, strict=False):
            if field_name != encode_name:
                rename_config = self.detect_pattern(field_name, encode_name)
                return self._store_config(schema_type, rename_config)

        return self._store_config(schema_type, None)

    def detect_pattern(self, field_name: str, encode_name: str) -> "str | None":
        """Detect the rename pattern by comparing field name transformations.

        Args:
            field_name: Original field name.
            encode_name: Encoded field name.

        Returns:
            The detected rename pattern ("camel", "kebab", "pascal") or None.
        """
        key = (field_name, encode_name)
        cached = self._pattern_cache.get(key, _CACHE_MISS)
        if cached is not _CACHE_MISS:
            return cast("str | None", cached)

        result: str | None
        if encode_name == camelize(field_name) and encode_name != field_name:
            result = "camel"
        elif encode_name == kebabize(field_name) and encode_name != field_name:
            result = "kebab"
        elif encode_name == pascalize(field_name) and encode_name != field_name:
            result = "pascal"
        else:
            result = None

        with self._lock:
            current = self._pattern_cache
            existing = current.get(key, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("str | None", existing)
            from sqlspec.utils.schema._coercers import partial_evict_dict

            new_cache: dict[tuple[str, str], str | None] = partial_evict_dict(current, self._max_size)
            new_cache[key] = result
            self._pattern_cache = new_cache
        return result

    def reset(self) -> None:
        """Clear internal msgspec rename configuration and pattern caches."""
        with self._lock:
            self._config_cache = {}
            self._pattern_cache = {}

    def _store_config(self, schema_type: object, value: "str | None") -> "str | None":
        with self._lock:
            current = self._config_cache
            existing = current.get(schema_type, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("str | None", existing)
            from sqlspec.utils.schema._coercers import partial_evict_dict

            new_cache: dict[object, str | None] = partial_evict_dict(current, self._max_size)
            new_cache[schema_type] = value
            self._config_cache = new_cache
        return value


_MSGSPEC_RENAME_CACHE: Final[_MsgspecRenameCache] = _MsgspecRenameCache()


def _is_dataclass_with_field(obj: Any, field_name: str) -> bool:
    if not is_dataclass(obj):
        return False
    return any(field.name == field_name for field in dataclasses_fields(obj))


def _is_pydantic_model_with_field(obj: Any, field_name: str) -> bool:
    if not is_pydantic_model(obj):
        return False
    target_cls: Any = obj if isinstance(obj, type) else type(obj)
    fields = getattr(target_cls, "__pydantic_fields__", None)
    if fields is None:
        fields = getattr(target_cls, "model_fields", None)
        if fields is None:
            return False
    return field_name in fields


def _is_msgspec_struct_with_field(obj: Any, field_name: str) -> bool:
    if not is_msgspec_struct(obj):
        return False
    origin = get_origin(obj)
    struct_type = origin if isinstance(origin, type) else (obj if isinstance(obj, type) else type(obj))
    return field_name in getattr(struct_type, "__struct_fields__", ())


def _is_attrs_instance_with_field(obj: Any, field_name: str) -> bool:
    if not is_attrs_instance(obj):
        return False
    return any(field.name == field_name for field in getattr(type(obj), "__attrs_attrs__", ()))


def _is_dict_with_field(obj: Any, field_name: str) -> bool:
    return is_dict(obj) and field_name in obj


def _is_schema(obj: Any) -> bool:
    return (
        is_msgspec_struct(obj)
        or is_pydantic_model(obj)
        or is_attrs_instance(obj)
        or is_attrs_schema(obj)
        or is_dataclass(obj)
    )


def _is_schema_with_field(obj: Any, field_name: str) -> bool:
    return (
        _is_msgspec_struct_with_field(obj, field_name)
        or _is_pydantic_model_with_field(obj, field_name)
        or _is_dataclass_with_field(obj, field_name)
        or _is_attrs_instance_with_field(obj, field_name)
    )


def _is_schema_or_dict_with_field(obj: Any, field_name: str) -> bool:
    return _is_schema_with_field(obj, field_name) or _is_dict_with_field(obj, field_name)


def _extract_dataclass_fields(
    obj: "DataclassProtocol",
    exclude_none: bool = False,
    exclude_empty: bool = False,
    include: "AbstractSet[str] | None" = None,
    exclude: "AbstractSet[str] | None" = None,
) -> "tuple[Field[Any], ...]":
    include = include or set()
    exclude = exclude or set()

    if common := (include & exclude):
        msg = f"Fields {common} are both included and excluded."
        raise ValueError(msg)

    dataclass_fields: list[Field[Any]] = list(dataclasses_fields(obj))
    if exclude_none:
        dataclass_fields = [field for field in dataclass_fields if object.__getattribute__(obj, field.name) is not None]
    if exclude_empty:
        dataclass_fields = [
            field for field in dataclass_fields if object.__getattribute__(obj, field.name) is not Empty
        ]
    if include:
        dataclass_fields = [field for field in dataclass_fields if field.name in include]
    if exclude:
        dataclass_fields = [field for field in dataclass_fields if field.name not in exclude]

    return tuple(dataclass_fields)


def _convert_dataclass_value(value: Any, exclude_none: bool, exclude_empty: bool) -> Any:
    """Recursively convert dataclass instances inside exact ``list``, ``tuple``, and ``dict`` containers."""
    if is_dataclass_instance(value):
        return dataclass_to_dict(value, exclude_none, exclude_empty)
    val_type = type(value)
    if val_type is list:
        changed = False
        out_list: list[Any] | None = None
        for idx, item in enumerate(value):
            converted = _convert_dataclass_value(item, exclude_none, exclude_empty)
            if converted is not item:
                if not changed:
                    changed = True
                    out_list = list(value)
                if out_list is not None:
                    out_list[idx] = converted
        return out_list if changed else value
    if val_type is tuple:
        changed = False
        out_items: list[Any] = []
        for item in value:
            converted = _convert_dataclass_value(item, exclude_none, exclude_empty)
            if converted is not item:
                changed = True
            out_items.append(converted)
        return tuple(out_items) if changed else value
    if val_type is dict:
        changed = False
        out_dict: dict[Any, Any] | None = None
        for key, item in value.items():
            converted = _convert_dataclass_value(item, exclude_none, exclude_empty)
            if converted is not item:
                if not changed:
                    changed = True
                    out_dict = dict(value)
                if out_dict is not None:
                    out_dict[key] = converted
        return out_dict if changed else value
    return value


def _warn_deprecated_type_guard(deprecated_name: str, *, alternative: "str | None" = None) -> None:
    from sqlspec.utils.deprecation import warn_deprecation

    warn_deprecation(
        version="0.77.0", deprecated_name=deprecated_name, kind="function", removal_in="0.80.0", alternative=alternative
    )


def _reset_msgspec_rename_caches() -> None:
    """Clear internal msgspec rename configuration caches."""
    _MSGSPEC_RENAME_CACHE.reset()
