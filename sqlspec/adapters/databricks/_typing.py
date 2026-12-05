"""Databricks cursor and session context types."""

import contextlib
import importlib
from typing import TYPE_CHECKING, Any, TypeAlias, cast

from mypy_extensions import mypyc_attr

from sqlspec.driver._session import SyncDriverSessionContext

if TYPE_CHECKING:
    from databricks.sql.client import Connection as _DatabricksConnection  # pyright: ignore[reportMissingImports]
    from databricks.sql.client import Cursor as _DatabricksRawCursor  # pyright: ignore[reportMissingImports]

    from sqlspec.adapters.databricks.driver import DatabricksDriver

    DatabricksConnection: TypeAlias = _DatabricksConnection
    DatabricksRawCursor: TypeAlias = _DatabricksRawCursor
else:
    DatabricksConnection = Any
    DatabricksRawCursor = Any

__all__ = ("DatabricksConnection", "DatabricksCursor", "DatabricksRawCursor", "DatabricksSessionContext")


class DatabricksCursor:
    """Context manager closing a Databricks cursor after use."""

    __slots__ = ("connection", "cursor")

    def __init__(self, connection: "DatabricksConnection") -> None:
        self.connection = connection
        self.cursor: DatabricksRawCursor | None = None

    def __enter__(self) -> "DatabricksRawCursor":
        self.cursor = self.connection.cursor()
        return self.cursor

    def __exit__(self, *_: Any) -> None:
        cursor, self.cursor = self.cursor, None
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()


@mypyc_attr(allow_interpreted_subclasses=True)
class DatabricksSessionContext(SyncDriverSessionContext):
    """Acquire, prepare, and release a synchronous Databricks driver session."""

    __slots__ = ()

    if TYPE_CHECKING:

        def __enter__(self) -> "DatabricksDriver": ...

    def _resolve_driver_class(self) -> "type[DatabricksDriver]":
        module = importlib.import_module("sqlspec.adapters.databricks.driver")
        return cast("type[DatabricksDriver]", module.DatabricksDriver)

    def _cleanup_driver(self, driver: Any, *, error: bool) -> None:
        driver._close_open_streams(error=error)
        driver.close()
