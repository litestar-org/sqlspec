"""SQLite custom type handlers for optional JSON and type conversion support.

Provides registration functions for SQLite's adapter/converter system to enable
custom type handling. All handlers are optional and must be explicitly enabled
via SqliteDriverFeatures configuration.

All functions are designed for mypyc compilation using functools.partial
instead of lambdas for adapter registration.
"""

from functools import partial
from typing import TYPE_CHECKING, Any, Final

from sqlspec.adapters.aiosqlite._typing import aiosqlite_sqlite_module as sqlite3
from sqlspec.utils.serializers._json import from_json, to_json

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ("json_adapter", "json_converter", "register_type_handlers", "unregister_type_handlers")

DEFAULT_JSON_TYPE: Final = "JSON"


def json_adapter(value: Any, serializer: "Callable[[Any], str] | None" = None) -> str:
    """Convert Python dict/list to JSON string for SQLite storage.

    Args:
        value: Python dict or list to serialize.
        serializer: Optional JSON serializer callable. Defaults to :func:`to_json`.

    Returns:
        JSON string representation.
    """
    if serializer is None:
        return to_json(value)
    return serializer(value)


def json_converter(value: bytes, deserializer: "Callable[[str], Any] | None" = None) -> Any:
    """Convert JSON bytes from SQLite to Python dict/list.

    Args:
        value: UTF-8 encoded JSON bytes from SQLite.
        deserializer: Optional JSON deserializer callable. Defaults to :func:`from_json`.

    Returns:
        Deserialized Python object (dict or list).
    """
    if deserializer is None or deserializer is from_json:
        return from_json(value)
    return deserializer(value.decode("utf-8"))


def register_type_handlers(
    json_serializer: "Callable[[Any], str] | None" = None, json_deserializer: "Callable[[str], Any] | None" = None
) -> None:
    """Register custom type adapters and converters with sqlite3 module.

    This function registers handlers globally for the sqlite3 module. It should be
    called once during application initialization if custom type handling is needed.

    Args:
        json_serializer: Optional custom JSON serializer.
        json_deserializer: Optional custom JSON deserializer.
    """
    sqlite3.register_adapter(dict, partial(json_adapter, serializer=json_serializer))
    sqlite3.register_adapter(list, partial(json_adapter, serializer=json_serializer))
    sqlite3.register_converter(DEFAULT_JSON_TYPE, partial(json_converter, deserializer=json_deserializer))


def unregister_type_handlers() -> None:
    """Unregister custom type handlers from sqlite3 module."""
    adapters = getattr(sqlite3, "adapters", None)
    if isinstance(adapters, dict):
        adapters.pop((dict, sqlite3.PrepareProtocol), None)
        adapters.pop((list, sqlite3.PrepareProtocol), None)
    converters = getattr(sqlite3, "converters", None)
    if isinstance(converters, dict):
        converters.pop(DEFAULT_JSON_TYPE, None)
