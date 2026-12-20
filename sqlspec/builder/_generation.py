"""SQLGlot generator registration helpers."""

from typing import TYPE_CHECKING, Final, cast

from sqlglot import Dialect
from sqlglot.generator import Generator

if TYPE_CHECKING:
    from sqlglot.dialects.dialect import DialectType

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("GENERATOR_TRANSFORMS_LOCK", "generator_class_for_dialect", "invalidate_generator_dispatch")

GENERATOR_TRANSFORMS_LOCK: Final = _Lock()
_GENERATOR_CLASS_CACHE_LOCK: Final = _Lock()
_DISPATCH_CACHE_LOCK: Final = _Lock()
_GENERATOR_CLASS_CACHE: dict[str, type[Generator]] = {}


def generator_class_for_dialect(dialect: "DialectType | str | None") -> "type[Generator]":
    """Resolve the SQLGlot generator class that renders a dialect.

    Args:
        dialect: Dialect name, class, or instance; ``None`` selects the base generator.

    Returns:
        The dialect's generator class.
    """
    global _GENERATOR_CLASS_CACHE

    if dialect is None:
        return Generator

    if isinstance(dialect, str):
        cached = _GENERATOR_CLASS_CACHE.get(dialect)
        if cached is not None:
            return cached
        generator_class = type(Dialect.get_or_raise(dialect)).generator_class
        with _GENERATOR_CLASS_CACHE_LOCK:
            cached = _GENERATOR_CLASS_CACHE.get(dialect)
            if cached is not None:
                return cached
            updated = dict(_GENERATOR_CLASS_CACHE)
            updated[dialect] = generator_class
            _GENERATOR_CLASS_CACHE = updated
        return generator_class

    dialect_class: type[Dialect]
    if isinstance(dialect, type) and issubclass(dialect, Dialect):
        dialect_class = dialect
    elif isinstance(dialect, Dialect):
        dialect_class = type(dialect)
    else:
        dialect_key = str(dialect)
        cached = _GENERATOR_CLASS_CACHE.get(dialect_key)
        if cached is not None:
            return cached
        generator_class = type(Dialect.get_or_raise(dialect_key)).generator_class
        with _GENERATOR_CLASS_CACHE_LOCK:
            cached = _GENERATOR_CLASS_CACHE.get(dialect_key)
            if cached is not None:
                return cached
            updated = dict(_GENERATOR_CLASS_CACHE)
            updated[dialect_key] = generator_class
            _GENERATOR_CLASS_CACHE = updated
        return generator_class

    return dialect_class.generator_class


def invalidate_generator_dispatch(*generator_classes: "type[object]") -> None:
    """Clear SQLGlot generator dispatch entries after transform registration.

    SQLGlot caches generator dispatch lookups. SQLSpec mutates ``TRANSFORMS``
    on existing generator classes for compiled sqlglot compatibility, so those
    cache entries need to be invalidated after registration.

    Args:
        *generator_classes: SQLGlot generator classes whose dispatch caches should be cleared.
    """
    try:
        from sqlglot.generator import _DISPATCH_CACHE  # pyright: ignore[reportPrivateUsage,reportPrivateImportUsage]
    except ImportError:
        return

    with _DISPATCH_CACHE_LOCK:
        for generator_class in generator_classes:
            _DISPATCH_CACHE.pop(cast("type[Generator]", generator_class), None)
