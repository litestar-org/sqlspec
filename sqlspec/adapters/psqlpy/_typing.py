"""Psqlpy adapter type definitions.

This module contains type aliases and classes that are excluded from mypyc
compilation to avoid ABI boundary issues.
"""

import contextlib
import importlib
from typing import TYPE_CHECKING, Any

from psqlpy import Connection as PsqlpyConnection
from psqlpy import ConnectionPool as PsqlpyConnectionPool
from psqlpy import ConnRecyclingMethod, LoadBalanceHosts, SslMode, TargetSessionAttrs
from psqlpy import Listener as PsqlpyListener
from psqlpy.exceptions import BaseConnectionError as PsqlpyBaseConnectionError
from psqlpy.exceptions import BaseConnectionPoolError as PsqlpyBaseConnectionPoolError
from psqlpy.exceptions import ConnectionExecuteError as PsqlpyConnectionExecuteError
from psqlpy.exceptions import DatabaseError as PsqlpyDatabaseError
from psqlpy.exceptions import DataError as PsqlpyDataError
from psqlpy.exceptions import Error as PsqlpyError
from psqlpy.exceptions import IntegrityError as PsqlpyIntegrityError
from psqlpy.exceptions import NotSupportedError as _PsqlpyNotSupportedError
from psqlpy.exceptions import OperationalError as PsqlpyOperationalError
from psqlpy.extra_types import JSONB as PSQLPY_JSONB

from sqlspec.driver._session import AsyncDriverSessionContext
from sqlspec.utils.deprecation import warn_deprecation

if TYPE_CHECKING:
    from collections.abc import Callable

    from psqlpy.exceptions import NotSupportedError as PsqlpyNotSupportedError

    from sqlspec.adapters.psqlpy.driver import PsqlpyDriver
    from sqlspec.core import StatementConfig

    RustPSQLDriverPyBaseError = PsqlpyError

__all__ = (
    "PSQLPY_JSONB",
    "ConnRecyclingMethod",
    "LoadBalanceHosts",
    "PsqlpyBaseConnectionError",
    "PsqlpyBaseConnectionPoolError",
    "PsqlpyConnection",
    "PsqlpyConnectionExecuteError",
    "PsqlpyConnectionPool",
    "PsqlpyCursor",
    "PsqlpyDataError",
    "PsqlpyDatabaseError",
    "PsqlpyError",
    "PsqlpyIntegrityError",
    "PsqlpyListener",
    "PsqlpyNotSupportedError",
    "PsqlpyOperationalError",
    "PsqlpySessionContext",
    "RustPSQLDriverPyBaseError",
    "SslMode",
    "TargetSessionAttrs",
)


class PsqlpyCursor:
    """Context manager for psqlpy cursor management."""

    __slots__ = ("_in_use", "connection")

    def __init__(self, connection: "PsqlpyConnection") -> None:
        self.connection = connection
        self._in_use = False

    async def __aenter__(self) -> "PsqlpyConnection":
        """Enter cursor context.

        Returns:
            Psqlpy connection object
        """
        self._in_use = True
        return self.connection

    async def __aexit__(self, *_: Any) -> None:
        """Exit cursor context.

        Args:
            exc_type: Exception type
            exc_val: Exception value
            exc_tb: Exception traceback
        """
        self._in_use = False


class PsqlpySessionContext(AsyncDriverSessionContext):
    """Async context manager for psqlpy sessions.

    This class is intentionally excluded from mypyc compilation to avoid ABI
    boundary issues. It receives callables from uncompiled config classes and
    instantiates compiled Driver objects, acting as a bridge between compiled
    and uncompiled code.

    Uses callable-based connection management to decouple from config implementation.
    """

    __slots__ = ("_entering",)

    def __init__(
        self,
        acquire_connection: "Callable[[], Any]",
        release_connection: "Callable[..., Any]",
        statement_config: "StatementConfig | Callable[[], StatementConfig]",
        driver_features: "dict[str, Any]",
        prepare_driver: "Callable[[PsqlpyDriver], PsqlpyDriver]",
        driver_class: "type[Any] | None" = None,
    ) -> None:
        super().__init__(
            acquire_connection, release_connection, statement_config, driver_features, prepare_driver, driver_class
        )
        self._entering = False

    async def __aenter__(self) -> "PsqlpyDriver":
        self._entering = True
        try:
            return await super().__aenter__()  # type: ignore[no-any-return]
        finally:
            self._entering = False

    def _resolve_driver_class(self) -> "type[PsqlpyDriver]":
        return _resolve_psqlpy_driver()

    async def _cleanup_driver(self, driver: Any, *, error: bool) -> None:
        if self._entering:
            return
        await driver._close_open_streams(error=error)
        if getattr(driver, "_transaction_active", False):
            with contextlib.suppress(Exception):
                await driver.rollback()


def __getattr__(name: str) -> Any:
    """Resolve deprecated psqlpy typing exports with a deprecation warning."""
    if name == "RustPSQLDriverPyBaseError":
        warn_deprecation("0.80.0", name, "import", removal_in="0.81.0", alternative="PsqlpyError")
        return PsqlpyError
    if name == "PsqlpyNotSupportedError":
        warn_deprecation("0.80.0", name, "import", removal_in="0.81.0")
        return _PsqlpyNotSupportedError
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


_CACHED_PSQLPY_DRIVER_CLS: "type[PsqlpyDriver] | None" = None


def _resolve_psqlpy_driver() -> "type[PsqlpyDriver]":
    global _CACHED_PSQLPY_DRIVER_CLS
    if _CACHED_PSQLPY_DRIVER_CLS is None:
        module = importlib.import_module("sqlspec.adapters.psqlpy.driver")
        _CACHED_PSQLPY_DRIVER_CLS = module.PsqlpyDriver
    if _CACHED_PSQLPY_DRIVER_CLS is None:
        msg = "Failed to resolve PsqlpyDriver"
        raise RuntimeError(msg)
    return _CACHED_PSQLPY_DRIVER_CLS
