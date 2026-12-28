"""Declared parameter metadata for SQL-file ``-- param:`` annotations.

Carries the name, declared type string, and description parsed from
``-- param: <name> <type> [description]`` directives, plus an extensible registry
that resolves declared type strings to Python types for validation. Resolution is a
pure lookup; declared type strings are never evaluated.
"""

import sys
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Final, TypeAlias, final
from uuid import UUID

from mypy_extensions import mypyc_attr

from sqlspec.core.parameters._types import TypedParameter
from sqlspec.utils.serializers._json import to_json

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "ParamTypeMatcher",
    "ParameterDeclaration",
    "is_registered_json_wrapper",
    "matches_param_type",
    "register_param_type",
    "register_param_wrapper",
    "resolve_param_type",
)

ParamTypeMatcher: TypeAlias = type | tuple[type, ...] | Callable[[object], bool]
_WrapperEntry: TypeAlias = tuple[type[Any], Callable[[Any], Any] | None]

_JSON_VALUE_TYPES: Final[tuple[type, ...]] = (dict, list, tuple, str, int, float, bool)
_JSON_VALUE_TYPES_SET: Final[frozenset[type]] = frozenset(_JSON_VALUE_TYPES)
_FAST_BUILTIN_TYPES: Final[frozenset[type]] = frozenset((str, int, float, bool, bytes, dict, list, tuple))
_JSON_TYPE_NAMES: Final[frozenset[str]] = frozenset({"json", "jsonb"})
_REGISTRY_LOCK: Final = _Lock()
_WRAPPER_REGISTRY: dict[str, tuple[_WrapperEntry, ...]] = {}
_JSON_WRAPPER_TYPES: tuple[_WrapperEntry, ...] = ()
_JSON_WRAPPER_CLASSES: tuple[type[Any], ...] = ()
_has_builtin_wrapper: bool = False
_has_wrapper_type_collision: bool = False


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class ParameterDeclaration:
    """A single parameter declared in a SQL file header."""

    __slots__ = ("_json_type", "_normalized_type", "description", "name", "required", "type_str")

    def __init__(self, name: str, type_str: str, description: "str | None" = None, *, required: bool = True) -> None:
        self.name = name
        self.type_str = type_str
        self.description = description
        self.required = required
        normalized = type_str if type_str in _TYPE_REGISTRY else _normalize_type_key(type_str)
        self._normalized_type = normalized
        self._json_type: str | None = normalized if normalized in _JSON_TYPE_NAMES else None

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, ParameterDeclaration):
            return NotImplemented
        return (
            self.name == other.name
            and self.type_str == other.type_str
            and self.description == other.description
            and self.required == other.required
        )

    def __hash__(self) -> int:
        return hash((self.name, self.type_str, self.description, self.required))

    def __repr__(self) -> str:
        return (
            f"ParameterDeclaration(name={self.name!r}, type_str={self.type_str!r}, "
            f"description={self.description!r}, required={self.required!r})"
        )

    def __reduce__(self) -> "tuple[Callable[..., ParameterDeclaration], tuple[str, str, str | None, bool]]":
        """Preserve declaration metadata through constructor-based reconstruction."""
        return (_rebuild_parameter_declaration, (self.name, self.type_str, self.description, self.required))


def register_param_type(name: str, py_type: ParamTypeMatcher) -> None:
    """Register or override a declared-type-string matcher.

    Args:
        name: The declared type string as written in ``-- param:`` (case-insensitive).
        py_type: The Python type, tuple of types, or predicate used for validation.
    """
    global _has_wrapper_type_collision
    key = _normalize_type_key(name)
    with _REGISTRY_LOCK:
        _TYPE_REGISTRY[key] = py_type
        if not _has_wrapper_type_collision and isinstance(py_type, type):
            for entries in _WRAPPER_REGISTRY.values():
                for wrapper_type, _ in entries:
                    if wrapper_type is py_type:
                        _has_wrapper_type_collision = True
                        break


def register_param_wrapper(
    type_names: "str | tuple[str, ...]", wrapper_type: type[Any], *, unwrap: "Callable[[Any], Any] | None" = None
) -> None:
    """Register a driver parameter wrapper for one or more declared type names.

    Args:
        type_names: Declared type name or tuple of names (case-insensitive).
        wrapper_type: Wrapper class matched via ``isinstance``.
        unwrap: Optional callable returning the wrapped payload, or ``None`` for
            opaque wrappers accepted directly without inner validation.
    """
    global \
        _JSON_WRAPPER_CLASSES, \
        _JSON_WRAPPER_TYPES, \
        _WRAPPER_REGISTRY, \
        _has_builtin_wrapper, \
        _has_wrapper_type_collision
    names = (type_names,) if isinstance(type_names, str) else type_names
    normalized_names = tuple(_normalize_type_key(name) for name in names)
    with _REGISTRY_LOCK:
        updated = dict(_WRAPPER_REGISTRY)
        for key in normalized_names:
            existing = updated.get(key, ())
            filtered = [entry for entry in existing if entry[0] is not wrapper_type]
            filtered.append((wrapper_type, unwrap))
            updated[key] = tuple(filtered)
        _WRAPPER_REGISTRY = updated
        if wrapper_type in _FAST_BUILTIN_TYPES:
            _has_builtin_wrapper = True
            _has_wrapper_type_collision = True
        elif not _has_wrapper_type_collision:
            for matcher in _TYPE_REGISTRY.values():
                if matcher is wrapper_type:
                    _has_wrapper_type_collision = True
                    break
        json_entries_map: dict[type[Any], Callable[[Any], Any] | None] = {}
        for json_key in _JSON_TYPE_NAMES:
            json_entries_map.update(updated.get(json_key, ()))
        _JSON_WRAPPER_TYPES = tuple(json_entries_map.items())
        _JSON_WRAPPER_CLASSES = tuple(json_entries_map)


def is_registered_json_wrapper(value: object) -> bool:
    """Return whether ``value`` is an instance of a registered JSON wrapper type.

    Also recognizes loaded ``psycopg.types.json`` wrapper instances without
    importing ``psycopg`` when it is not already present in ``sys.modules``.
    """
    if type(value) in _JSON_VALUE_TYPES_SET and not _has_builtin_wrapper:
        return False
    wrapper_classes = _JSON_WRAPPER_CLASSES
    if wrapper_classes and isinstance(value, wrapper_classes):
        return True
    psycopg_json = sys.modules.get("psycopg.types.json")
    if psycopg_json is not None:
        wrapper_base = getattr(psycopg_json, "_JsonWrapper", None)
        if isinstance(wrapper_base, type) and isinstance(value, wrapper_base):
            return True
    return False


def resolve_param_type(type_str: str) -> "ParamTypeMatcher | None":
    """Resolve a declared type string to a matcher, or ``None`` if unknown.

    Unknown type strings are documentation-only and skipped during validation.
    The declared string is looked up, never evaluated. Parameterized containers
    (``list[int]``) resolve to their origin type (``list``).

    Args:
        type_str: The declared type string from a ``-- param:`` directive.

    Returns:
        The resolved matcher, or ``None`` when not in the registry.
    """
    resolved = _TYPE_REGISTRY.get(type_str)
    if resolved is not None:
        return resolved
    return _TYPE_REGISTRY.get(_normalize_type_key(type_str))


def matches_param_type(type_str: str, value: object) -> bool:
    """Return whether a value satisfies a declared type string.

    Unknown type strings are documentation-only and always match. ``None`` is
    handled by the driver as SQL ``NULL`` before this helper is called.
    ``TypedParameter`` wrappers and registered driver wrappers are unwrapped
    before matching unless registered as opaque.
    """
    resolved = _TYPE_REGISTRY.get(type_str)
    if resolved is None:
        key = _normalize_type_key(type_str)
        resolved = _TYPE_REGISTRY.get(key)
        if resolved is None:
            return True
    else:
        key = type_str
    if type(value) is resolved and not _has_wrapper_type_collision:
        return True
    if type(value) is TypedParameter:
        value = value.value
        if value is None:
            return True
        if type(value) is resolved and not _has_wrapper_type_collision:
            return True
    value_type = type(value)
    if value_type in _FAST_BUILTIN_TYPES and not _has_builtin_wrapper:
        if resolved is _is_json_value:
            return _is_json_value(value)
        if isinstance(resolved, (type, tuple)):
            return isinstance(value, resolved)
        return resolved(value)
    if _WRAPPER_REGISTRY:
        wrappers = _WRAPPER_REGISTRY.get(key)
        if wrappers is not None:
            for wrapper_type, unwrap in wrappers:
                if isinstance(value, wrapper_type):
                    if unwrap is None:
                        return True
                    inner = unwrap(value)
                    if inner is None:
                        return True
                    return matches_param_type(key, inner)
    if isinstance(resolved, (type, tuple)):
        return isinstance(value, resolved)
    return resolved(value)


def _rebuild_parameter_declaration(
    name: str, type_str: str, description: str | None, required: bool
) -> ParameterDeclaration:
    """Restore metadata while retaining the constructor's keyword-only required flag."""
    return ParameterDeclaration(name, type_str, description, required=required)


def _is_json_value(value: object) -> bool:
    """Return whether a value can be encoded by SQLSpec's JSON serializer."""
    if not isinstance(value, _JSON_VALUE_TYPES):
        for wrapper_type, unwrap in _JSON_WRAPPER_TYPES:
            if isinstance(value, wrapper_type):
                if unwrap is None:
                    return True
                inner = unwrap(value)
                return True if inner is None else _is_json_value(inner)
        psycopg_json = sys.modules.get("psycopg.types.json")
        if psycopg_json is not None:
            wrapper_base = getattr(psycopg_json, "_JsonWrapper", None)
            if isinstance(wrapper_base, type) and isinstance(value, wrapper_base):
                inner = getattr(value, "obj", None)
                return True if inner is None else _is_json_value(inner)
        return False
    try:
        to_json(value)
    except (TypeError, ValueError):
        return False
    return True


_TYPE_REGISTRY: Final[dict[str, ParamTypeMatcher]] = {
    "str": str,
    "int": int,
    "float": float,
    "bool": bool,
    "bytes": bytes,
    "date": date,
    "datetime": datetime,
    "time": time,
    "decimal": Decimal,
    "uuid": UUID,
    "uuid.uuid": UUID,
    "dict": dict,
    "dict[str,any]": dict,
    "dict[str,object]": dict,
    "json": _is_json_value,
    "jsonb": _is_json_value,
    "list[int]": list,
    "list[str]": list,
    "list[float]": list,
    "list[bool]": list,
    "list": list,
    "tuple": tuple,
}


def _normalize_type_key(type_str: str) -> str:
    """Normalize a declared type string to its registry lookup key."""
    return "".join(type_str.split()).lower()
