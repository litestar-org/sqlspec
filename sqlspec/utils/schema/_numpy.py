"""Lazy NumPy ndarray detection and recursive list conversion helpers."""

import sys
from typing import TYPE_CHECKING, Any, Final, TypeGuard, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.typing import NUMPY_INSTALLED
from sqlspec.utils.dispatch import TypeDispatcher
from sqlspec.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "NUMPY_CONVERTER",
    "NumpyConverter",
    "_convert_numpy_recursive",
    "_convert_numpy_to_list",
    "_is_list_type_target",
)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class NumpyConverter:
    """Lazy NumPy ndarray detection and recursive list conversion codec."""

    __slots__ = ("_ndarray_type", "_recursive_dispatcher")

    def __init__(self) -> None:
        self._ndarray_type: type[Any] | None = None
        self._recursive_dispatcher: TypeDispatcher[Callable[[Any], Any]] | None = None

    def ndarray_type(self) -> "type[Any] | None":
        """Return cached ``numpy.ndarray`` class when NumPy is imported, otherwise None."""
        cached = self._ndarray_type
        if cached is not None:
            return cached
        if not NUMPY_INSTALLED or "numpy" not in sys.modules:
            return None
        ndarray = cast("type[Any] | None", import_optional_attr("numpy", "ndarray"))
        if ndarray is not None:
            self._ndarray_type = ndarray
        return ndarray

    def contains_ndarray(self, obj: Any, ndarray_type: "type[Any]") -> bool:
        """Return whether ``obj`` contains any NumPy ndarray instance."""
        if isinstance(obj, ndarray_type):
            return True
        obj_type = type(obj)
        if obj_type is dict or isinstance(obj, dict):
            return any(self.contains_ndarray(val, ndarray_type) for val in obj.values())
        if obj_type is list or obj_type is tuple or isinstance(obj, (list, tuple)):
            return any(self.contains_ndarray(item, ndarray_type) for item in obj)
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
        ndarray_type = self.ndarray_type()
        if ndarray_type is not None and isinstance(value, ndarray_type) and self.is_list_type_target(target_type):
            return value.tolist()
        return value

    def convert_recursive(self, obj: Any) -> Any:
        """Recursively convert numpy arrays to lists."""
        ndarray_type = self.ndarray_type()
        if ndarray_type is None:
            return obj
        handler = self._get_recursive_dispatcher(ndarray_type).get(obj)
        if handler is not None:
            return handler(obj)
        return obj

    def _convert_mapping(self, obj: Any) -> Any:
        return {key: self.convert_recursive(value) for key, value in obj.items()}

    def _convert_sequence(self, obj: Any) -> Any:
        converted = [self.convert_recursive(item) for item in obj]
        return type(obj)(converted)

    def _get_recursive_dispatcher(self, ndarray_type: "type[Any]") -> "TypeDispatcher[Callable[[Any], Any]]":
        dispatcher = self._recursive_dispatcher
        if dispatcher is None:
            dispatcher = TypeDispatcher["Callable[[Any], Any]"]()
            dispatcher.register(ndarray_type, _convert_numpy_array)
            dispatcher.register(dict, self._convert_mapping)
            dispatcher.register(list, self._convert_sequence)
            dispatcher.register(tuple, self._convert_sequence)
            self._recursive_dispatcher = dispatcher
        return dispatcher


NUMPY_CONVERTER: Final[NumpyConverter] = NumpyConverter()


def _convert_numpy_array(obj: Any) -> Any:
    return obj.tolist()


def _is_list_type_target(target_type: Any) -> "TypeGuard[list[object]]":
    """Check if target type is a list type."""
    return NUMPY_CONVERTER.is_list_type_target(target_type)


def _convert_numpy_to_list(target_type: Any, value: Any) -> Any:
    """Convert numpy array to list if target is a list type."""
    return NUMPY_CONVERTER.convert_to_list(target_type, value)


def _convert_numpy_recursive(obj: Any) -> Any:
    """Recursively convert numpy arrays to lists."""
    return NUMPY_CONVERTER.convert_recursive(obj)
