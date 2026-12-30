"""SQL result classes and helpers."""

from typing import TYPE_CHECKING

from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.core.result._base import (
        ArrowResult,
        DMLResult,
        EmptyResult,
        SQLResult,
        StackResult,
        StatementResult,
        build_arrow_result_from_reader,
        build_arrow_result_from_table,
        create_arrow_result,
        create_sql_result,
    )

__all__ = (
    "ArrowResult",
    "DMLResult",
    "EmptyResult",
    "SQLResult",
    "StackResult",
    "StatementResult",
    "build_arrow_result_from_reader",
    "build_arrow_result_from_table",
    "create_arrow_result",
    "create_sql_result",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "ArrowResult": ("sqlspec.core.result._base", "ArrowResult"),
    "DMLResult": ("sqlspec.core.result._base", "DMLResult"),
    "EmptyResult": ("sqlspec.core.result._base", "EmptyResult"),
    "SQLResult": ("sqlspec.core.result._base", "SQLResult"),
    "StackResult": ("sqlspec.core.result._base", "StackResult"),
    "StatementResult": ("sqlspec.core.result._base", "StatementResult"),
    "build_arrow_result_from_reader": ("sqlspec.core.result._base", "build_arrow_result_from_reader"),
    "build_arrow_result_from_table": ("sqlspec.core.result._base", "build_arrow_result_from_table"),
    "create_arrow_result": ("sqlspec.core.result._base", "create_arrow_result"),
    "create_sql_result": ("sqlspec.core.result._base", "create_sql_result"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
