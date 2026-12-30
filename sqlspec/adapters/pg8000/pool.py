"""Thread-local and asyncio-task-keyed connection pool for pg8000."""

import contextlib
import getpass
import math
import os
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pg8000._typing import Pg8000Connection, pg8000_dbapi
from sqlspec.driver._pool import SyncTaskConnectionPool, ping_sync_connection
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.driver._pool import _TaskConnectionHolder

__all__ = ("Pg8000ConnectionPool",)

logger: Final = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "pg8000"
_POOL_ONLY_KEYS: Final[frozenset[str]] = frozenset({
    "pool_recycle_seconds",
    "health_check_interval",
    "max_size",
    "acquire_timeout",
    "auth_token_provider",
    "connection_creator",
    "autocommit",
})


@mypyc_attr(allow_interpreted_subclasses=False)
class Pg8000ConnectionPool(SyncTaskConnectionPool):
    """Thread-local and asyncio-task-keyed connection manager for pg8000.

    Inside a running event loop each asyncio task owns its own connection, and
    connections from finished tasks are parked for reuse. Optional concurrency
    bounds cap active checkouts via a bounded semaphore without blocking nested
    acquires on the same thread or task.
    """

    __slots__ = ("_auth_token_provider", "_autocommit", "_connection_factory", "_connection_initializer", "_read_only")

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        max_size: int | None = None,
        acquire_timeout: float = 30.0,
        on_connection_create: "Callable[[Pg8000Connection], None] | None" = None,
        connection_factory: "Callable[[], Pg8000Connection] | None" = None,
        auth_token_provider: "Callable[[], str] | None" = None,
        read_only: bool = False,
        reset_session_on_release: bool = False,
        connection_initializer: "Callable[[Pg8000Connection], None] | None" = None,
    ) -> None:
        """Initialize the pg8000 connection manager.

        Args:
            connection_parameters: Normalized pg8000 connection parameters.
            recycle_seconds: Maximum connection age in seconds before recycling (default 24h).
            health_check_interval: Idle seconds before issuing a ``SELECT 1`` liveness check.
            max_size: Optional maximum number of concurrent checkouts across threads and tasks.
            acquire_timeout: Maximum seconds to wait for a checkout permit when ``max_size`` is set.
            on_connection_create: Optional callback executed when a connection is initialized.
            connection_factory: Optional callable producing raw connections instead of ``pg8000.dbapi.connect``.
            auth_token_provider: Optional callable returning a fresh password token before each direct connect.
            read_only: Configure newly created connections with read-only session transaction characteristics.
            reset_session_on_release: Execute ``DISCARD ALL`` and re-initialize on outermost release.
            connection_initializer: Optional callback replacing default read-only and hook initialization.

        Raises:
            ImproperConfigurationError: If ``max_size`` or ``acquire_timeout`` is invalid.
        """
        if max_size is not None and (isinstance(max_size, bool) or not isinstance(max_size, int) or max_size < 1):
            msg = "max_size must be a positive integer or None"
            raise ImproperConfigurationError(msg)

        if isinstance(acquire_timeout, bool) or not isinstance(acquire_timeout, (int, float)):
            msg = "acquire_timeout must be a finite non-negative number"
            raise ImproperConfigurationError(msg)
        acquire_timeout_value = float(acquire_timeout)
        if not math.isfinite(acquire_timeout_value) or acquire_timeout_value < 0.0:
            msg = "acquire_timeout must be a finite non-negative number"
            raise ImproperConfigurationError(msg)

        params = dict(connection_parameters)
        self._autocommit: bool = bool(params.get("autocommit", False))
        self._connection_factory = (
            connection_factory if connection_factory is not None else params.get("connection_creator")
        )
        self._auth_token_provider = (
            auth_token_provider if auth_token_provider is not None else params.get("auth_token_provider")
        )
        self._connection_initializer = connection_initializer
        self._read_only = read_only
        super().__init__(
            params,
            adapter_name=_ADAPTER_NAME,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            max_size=max_size,
            acquire_timeout=acquire_timeout_value,
            on_connection_create=on_connection_create,
            prune_dead_threads=True,
            close_on_context_error=False,
            reset_on_fork=True,
            reset_session_on_release=reset_session_on_release,
            skip_checks_when_nested=True,
            reentrant_short_circuit=True,
            use_permit_limiter=True,
        )

    def _open_connection(self) -> Pg8000Connection:
        if self._connection_factory is not None:
            connection = self._connection_factory()
        else:
            connect_params = {
                key: value for key, value in self._connection_parameters.items() if key not in _POOL_ONLY_KEYS
            }
            if self._auth_token_provider is not None:
                connect_params["password"] = str(self._auth_token_provider())
            if connect_params.get("user") is None:
                env_user = os.environ.get("PGUSER")
                if env_user:
                    connect_params["user"] = env_user
                else:
                    try:
                        connect_params["user"] = getpass.getuser()
                    except (OSError, KeyError):
                        msg = "pg8000 connection requires 'user' (or PGUSER environment variable)."
                        raise ImproperConfigurationError(msg) from None
            connection = cast("Pg8000Connection", pg8000_dbapi.connect(**connect_params))
        try:
            if hasattr(connection, "autocommit"):
                connection.autocommit = self._autocommit
        except BaseException:
            _safe_close(connection)
            raise
        return connection

    def _initialize_connection(self, connection: Pg8000Connection) -> None:
        if self._connection_initializer is not None:
            self._connection_initializer(connection)
            return
        if self._read_only:
            cursor = connection.cursor()
            try:
                cursor.execute("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY")
            finally:
                with contextlib.suppress(Exception):
                    cursor.close()
            if not _is_autocommit_enabled(connection):
                connection.commit()
        if self._on_connection_create is not None:
            self._on_connection_create(connection)

    def _reset_connection(self, connection: Pg8000Connection) -> bool:
        """Reset server session state via DISCARD ALL and restore the configured autocommit mode."""
        if not hasattr(connection, "autocommit"):
            return False
        try:
            connection.autocommit = True
            cursor = connection.cursor()
            try:
                cursor.execute("DISCARD ALL")
            finally:
                with contextlib.suppress(Exception):
                    cursor.close()
        finally:
            with contextlib.suppress(Exception):
                connection.autocommit = self._autocommit
        self._initialize_connection(connection)
        return True

    def _rollback_on_checkin(self, connection: Pg8000Connection, holder: "_TaskConnectionHolder") -> None:
        """Roll back pending work and restore the configured autocommit mode on outermost checkin."""
        super()._rollback_on_checkin(connection, holder)
        if (
            holder.depth == 0
            and holder.connection is connection
            and hasattr(connection, "autocommit")
            and bool(connection.autocommit) != self._autocommit
        ):
            try:
                connection.autocommit = self._autocommit
            except AttributeError:
                pass
            except BaseException:
                self._close_holder_connection(holder)
                raise

    def _is_connection_alive(self, connection: Pg8000Connection) -> bool:
        if _is_connection_closed(connection):
            return False
        return ping_sync_connection(connection, fetch=False, rollback=not _is_autocommit_enabled(connection))

    def _is_task_connection_closed(self, connection: Pg8000Connection) -> bool:
        return _is_connection_closed(connection)

    def _is_connection_in_transaction(self, connection: Pg8000Connection) -> bool:
        return _is_in_transaction(connection)

    def _should_rollback_on_checkin(self, connection: Pg8000Connection) -> bool:
        return not _is_autocommit_enabled(connection)

    def _close_task_connection(self, connection: Pg8000Connection, *, raise_on_error: bool = False) -> None:
        _safe_close(connection, raise_on_error=raise_on_error)


def _is_autocommit_enabled(connection: Any) -> bool:
    """Return whether autocommit is active on a pg8000 connection or compatible test double."""
    if hasattr(connection, "autocommit"):
        return bool(connection.autocommit)
    get_autocommit = getattr(connection, "get_autocommit", None)
    if callable(get_autocommit):
        return bool(get_autocommit())
    return False


def _is_connection_closed(connection: Any) -> bool:
    """Return whether a pg8000 connection socket or compatible test double is already closed."""
    if hasattr(connection, "_usock") and connection._usock is None:
        return True
    return getattr(connection, "closed", False) is True


def _is_in_transaction(connection: Any) -> bool:
    """Return whether a pg8000 connection currently has an open transaction."""
    return bool(getattr(connection, "_in_transaction", getattr(connection, "in_transaction", False)))


def _safe_close(connection: Any, *, raise_on_error: bool = False) -> None:
    """Close a connection at most once, suppressing close errors unless requested."""
    if _is_connection_closed(connection):
        return
    if raise_on_error:
        connection.close()
        return
    with contextlib.suppress(Exception):
        connection.close()
