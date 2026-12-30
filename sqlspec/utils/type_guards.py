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
)
from sqlspec.typing import ATTRS_INSTALLED, MSGSPEC_INSTALLED, PYDANTIC_INSTALLED
from sqlspec.utils.text import camelize, kebabize, pascalize

if TYPE_CHECKING:
    from typing import TypeGuard

    from msgspec import Struct
    from sqlglot import exp

    from sqlspec._typing import AttrsInstanceStub, BaseModelStub
    from sqlspec.core.filters import StatementFilter
    from sqlspec.protocols import (
        ArrowTableStatsProtocol,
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
        HasWhereProtocol,
        MappingLikeProtocol,
        NotificationProtocol,
        PipelineCapableProtocol,
        QueryResultProtocol,
        ReadableProtocol,
        SpanAttributeProtocol,
        SupportsCloseProtocol,
        SupportsJsonTypeProtocol,
    )
    from sqlspec.typing import DataclassProtocol

from sqlspec.utils._lock import Lock as _Lock

__all__ = (
    "_reset_msgspec_rename_caches",
    "dataclass_to_dict",
    "get_value_attribute",
    "has_add_listener",
    "has_arrow_table_stats",
    "has_asdict_method",
    "has_config_attribute",
    "has_connection_config",
    "has_cursor_metadata",
    "has_database_url_and_bind_key",
    "has_dict_attribute",
    "has_errors",
    "has_expression_and_parameters",
    "has_expression_and_sql",
    "has_expression_attr",
    "has_extension_config",
    "has_field_name",
    "has_filter_attributes",
    "has_get_data",
    "has_lastrowid",
    "has_migration_config",
    "has_name",
    "has_notifies",
    "has_parameter_builder",
    "has_pipeline_capability",
    "has_query_result_metadata",
    "has_rowcount",
    "has_span_attribute",
    "has_sqlglot_expression",
    "has_sqlite_error",
    "has_sqlstate",
    "has_statement_config_factory",
    "has_statement_type",
    "has_tracer_provider",
    "has_type_code",
    "is_async_readable",
    "is_attrs_instance",
    "is_attrs_schema",
    "is_dataclass",
    "is_dataclass_instance",
    "is_dict",
    "is_dict_row",
    "is_expression",
    "is_iterable_parameters",
    "is_local_path",
    "is_mapping_like",
    "is_msgspec_struct",
    "is_notification",
    "is_pydantic_model",
    "is_readable",
    "is_statement_filter",
    "is_typed_dict",
    "resolve_row_format",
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


def has_statement_type(obj: Any) -> "TypeGuard[HasStatementTypeProtocol]":
    """Check if a cursor exposes statement_type metadata."""
    return hasattr(obj, "statement_type")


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


def is_dict(obj: Any) -> "TypeGuard[dict[str, Any]]":
    """Check if a value is a dictionary.

    Args:
        obj: Value to check.

    Returns:
        bool
    """
    return type(obj) is dict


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


def _reset_msgspec_rename_caches() -> None:
    """Clear internal msgspec rename configuration caches."""
    _MSGSPEC_RENAME_CACHE.reset()
