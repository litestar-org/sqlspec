"""Oracle-specific type conversion with LOB optimization.

Provides specialized type handling for Oracle databases, including
efficient LOB (Large Object) processing and vector helpers.
"""

import array
from typing import Any, final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.oracledb._vector_handlers import numpy_converter_in, numpy_converter_out
from sqlspec.typing import NUMPY_INSTALLED
from sqlspec.utils.module_loader import import_optional
from sqlspec.utils.sync_tools import ensure_async_
from sqlspec.utils.type_guards import is_async_readable, is_readable

__all__ = ("OracleOutputConverter",)


def _numpy_module() -> Any:
    """Return the ``numpy`` module when installed, otherwise ``None``."""
    return import_optional("numpy")


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class OracleOutputConverter:
    """Oracle-specific output conversion with LOB optimization.

    Provides streaming LOB support and NumPy vector helpers.
    """

    __slots__ = ()

    async def process_lob(self, value: Any) -> Any:
        """Process Oracle LOB objects efficiently.

        Args:
            value: Potential LOB object or regular value.

        Returns:
            LOB content if value is a LOB, original value otherwise.
        """
        if is_async_readable(value):
            return await value.read()
        if not is_readable(value):
            return value

        read_func = ensure_async_(value.read)
        return await read_func()

    def convert_vector_to_numpy(self, value: Any) -> Any:
        """Convert Oracle VECTOR to NumPy array.

        Provides manual conversion API for users who need explicit control
        over vector transformations or have disabled automatic handlers.

        Args:
            value: Oracle VECTOR value (array.array) or other value.

        Returns:
            NumPy ndarray if value is array.array and NumPy is installed,
            otherwise original value.
        """
        if not NUMPY_INSTALLED:
            return value

        if isinstance(value, array.array):
            return numpy_converter_out(value)

        return value

    def convert_numpy_to_vector(self, value: Any) -> Any:
        """Convert NumPy array to Oracle VECTOR format.

        Provides manual conversion API for users who need explicit control
        over vector transformations or have disabled automatic handlers.

        Args:
            value: NumPy ndarray or other value.

        Returns:
            array.array compatible with Oracle VECTOR if value is ndarray,
            otherwise original value.
        """
        if not NUMPY_INSTALLED:
            return value

        np = _numpy_module()
        if np is None:
            return value

        if isinstance(value, np.ndarray):
            return numpy_converter_in(value)

        return value
