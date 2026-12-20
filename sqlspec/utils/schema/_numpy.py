"""Lazy NumPy ndarray detection and recursive list conversion helpers."""

import sys
from typing import Any, Final, TypeGuard, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.typing import NUMPY_INSTALLED
from sqlspec.utils.module_loader import import_optional_attr

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "NUMPY_CONVERTER",
    "NumpyConverter",
    "_convert_numpy_recursive",
    "_convert_numpy_to_list",
    "_is_list_type_target",
)

_NONE_TYPE: Final[type[None]] = type(None)
_PLAIN_SCALAR_TYPES: Final[frozenset[type[Any]]] = frozenset({int, str, float, bool, bytes, bytearray, _NONE_TYPE})


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class NumpyConverter:
    """Lazy NumPy ndarray detection and recursive list conversion codec."""

    __slots__ = ("_lock", "_ndarray_type")

    def __init__(self) -> None:
        self._lock = _Lock()
        self._ndarray_type: type[Any] | None = None

    def ndarray_type(self) -> "type[Any] | None":
        """Return cached ``numpy.ndarray`` class when NumPy is imported, otherwise None."""
        cached = self._ndarray_type
        if cached is not None:
            return cached
        if not NUMPY_INSTALLED or "numpy" not in sys.modules:
            return None
        ndarray = cast("type[Any] | None", import_optional_attr("numpy", "ndarray"))
        if ndarray is not None:
            with self._lock:
                cached = self._ndarray_type
                if cached is not None:
                    return cached
                self._ndarray_type = ndarray
        return ndarray

    def contains_ndarray(self, obj: Any, ndarray_type: "type[Any]") -> bool:
        """Return whether ``obj`` contains any NumPy ndarray instance."""
        obj_type = type(obj)
        if obj_type in _PLAIN_SCALAR_TYPES:
            return False
        if obj_type is ndarray_type or isinstance(obj, ndarray_type):
            return True
        if obj_type is dict or isinstance(obj, dict):
            for val in obj.values():
                if type(val) in _PLAIN_SCALAR_TYPES:
                    continue
                if self.contains_ndarray(val, ndarray_type):
                    return True
            return False
        if obj_type is list or obj_type is tuple or isinstance(obj, (list, tuple)):
            for item in obj:
                if type(item) in _PLAIN_SCALAR_TYPES:
                    continue
                if self.contains_ndarray(item, ndarray_type):
                    return True
            return False
        return False

    def is_list_type_target(self, target_type: Any) -> "TypeGuard[list[object]]":
        """Check if target type is a list type."""
        try:
            origin = target_type.__origin__
        except (AttributeError, TypeError):
            return False
        return origin is list

    def convert_to_list(self, target_type: Any, value: Any) -> Any:
        """Convert numpy array to list if target is a list type."""
        if type(value) in _PLAIN_SCALAR_TYPES:
            return value
        ndarray_type = self.ndarray_type()
        if ndarray_type is not None and isinstance(value, ndarray_type) and self.is_list_type_target(target_type):
            return value.tolist()
        return value

    def convert_recursive(self, obj: Any) -> Any:
        """Recursively convert numpy arrays to lists without copying unchanged containers.

        Plain Python scalar leaves short-circuit before probing ``ndarray_type()``.
        Dictionaries, lists, and tuples containing no ``ndarray`` elements are
        returned unmodified by identity.
        """
        if type(obj) in _PLAIN_SCALAR_TYPES:
            return obj
        ndarray_type = self.ndarray_type()
        if ndarray_type is None:
            return obj
        return self._convert_recursive_with_type(obj, ndarray_type)

    def _convert_recursive_with_type(self, obj: Any, ndarray_type: "type[Any]") -> Any:
        obj_type = type(obj)
        if obj_type in _PLAIN_SCALAR_TYPES:
            return obj
        if obj_type is ndarray_type:
            return obj.tolist()
        if obj_type is dict:
            return self._convert_dict(obj, ndarray_type)
        if obj_type is list:
            return self._convert_list(obj, ndarray_type)
        if obj_type is tuple:
            return self._convert_tuple(obj, ndarray_type)
        if isinstance(obj, ndarray_type):
            return obj.tolist()
        if isinstance(obj, dict):
            return self._convert_dict(obj, ndarray_type)
        if isinstance(obj, (list, tuple)):
            return self._convert_sequence_subclass(obj, ndarray_type)
        return obj

    def _convert_dict(self, obj: "dict[Any, Any]", ndarray_type: "type[Any]") -> "dict[Any, Any]":
        result: dict[Any, Any] | None = None
        for key, value in obj.items():
            converted = self._convert_recursive_with_type(value, ndarray_type)
            if result is not None:
                result[key] = converted
            elif converted is not value:
                result = dict(obj)
                result[key] = converted
        return obj if result is None else result

    def _convert_list(self, obj: "list[Any]", ndarray_type: "type[Any]") -> "list[Any]":
        result: list[Any] | None = None
        for idx, item in enumerate(obj):
            converted = self._convert_recursive_with_type(item, ndarray_type)
            if result is not None:
                result[idx] = converted
            elif converted is not item:
                result = list(obj)
                result[idx] = converted
        return obj if result is None else result

    def _convert_tuple(self, obj: "tuple[Any, ...]", ndarray_type: "type[Any]") -> "tuple[Any, ...]":
        result: list[Any] | None = None
        for idx, item in enumerate(obj):
            converted = self._convert_recursive_with_type(item, ndarray_type)
            if result is not None:
                result[idx] = converted
            elif converted is not item:
                result = list(obj)
                result[idx] = converted
        return obj if result is None else tuple(result)

    def _convert_sequence_subclass(self, obj: Any, ndarray_type: "type[Any]") -> Any:
        result: list[Any] | None = None
        for idx, item in enumerate(obj):
            converted = self._convert_recursive_with_type(item, ndarray_type)
            if result is not None:
                result[idx] = converted
            elif converted is not item:
                result = list(obj)
                result[idx] = converted
        return obj if result is None else type(obj)(result)


NUMPY_CONVERTER: Final[NumpyConverter] = NumpyConverter()


def _is_list_type_target(target_type: Any) -> "TypeGuard[list[object]]":
    """Check if target type is a list type."""
    return NUMPY_CONVERTER.is_list_type_target(target_type)


def _convert_numpy_to_list(target_type: Any, value: Any) -> Any:
    """Convert numpy array to list if target is a list type."""
    return NUMPY_CONVERTER.convert_to_list(target_type, value)


def _convert_numpy_recursive(obj: Any) -> Any:
    """Recursively convert numpy arrays to lists."""
    return NUMPY_CONVERTER.convert_recursive(obj)
