"""Databricks scalar and semi-structured output conversion."""

from collections.abc import Callable
from typing import Any, Final, final

from mypy_extensions import mypyc_attr

from sqlspec.utils.serializers._json import from_json

__all__ = ("DATABRICKS_SEMI_STRUCTURED_TYPE_CODES", "DatabricksOutputConverter")

DATABRICKS_SEMI_STRUCTURED_TYPE_CODES: Final[frozenset[str]] = frozenset({"VARIANT", "STRUCT", "ARRAY", "MAP", "JSON"})


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DatabricksOutputConverter:
    """Decode Databricks semi-structured values while preserving native scalars."""

    __slots__ = ("_json_deserializer",)

    def __init__(self, json_deserializer: Callable[[str], Any] | None = None) -> None:
        self._json_deserializer: Callable[[str], Any] = json_deserializer or from_json

    def convert_variant(self, value: Any) -> Any:
        """Decode JSON text or UTF-8 bytes, preserving already-decoded objects and invalid payloads."""
        if isinstance(value, (str, bytes, bytearray)):
            try:
                text = value if isinstance(value, str) else value.decode("utf-8")
                return self._json_deserializer(text.strip())
            except (ValueError, TypeError):
                return value
        return value

    def convert_value(self, value: Any, *, type_code: str | int | None = None) -> Any:
        """Convert a value according to its normalized Databricks result type code."""
        if isinstance(type_code, str):
            normalized = type_code.split("<", 1)[0].strip().upper()
            if normalized in DATABRICKS_SEMI_STRUCTURED_TYPE_CODES:
                return self.convert_variant(value)
        return value
