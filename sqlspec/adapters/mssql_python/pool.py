"""mssql-python pool facade."""

import contextlib
import warnings
import weakref
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.mssql_python._typing import (
    MSSQL_PYTHON_MODULE,
    MssqlPythonConnection,
    MssqlPythonError,
    MssqlPythonPoolingManager,
)
from sqlspec.adapters.mssql_python.core import create_mapped_exception
from sqlspec.driver._pool import SyncBoundedConnectionPool, _Lock
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
    ReadOnlyTransactionError,
    SQLSpecError,
)

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ("MssqlPythonConnectionPool",)

_POOLING_PARAMS: "tuple[int, int, bool] | None" = None
_POOL_LOCK: Final = _Lock()
_ACTIVE_ENABLED_POOLS: Final["weakref.WeakSet[MssqlPythonConnectionPool]"] = weakref.WeakSet()
_ACTIVE_DISABLED_POOLS: Final["weakref.WeakSet[MssqlPythonConnectionPool]"] = weakref.WeakSet()


@mypyc_attr(allow_interpreted_subclasses=True, weakrefs=True)
class MssqlPythonConnectionPool(SyncBoundedConnectionPool):
    """Small SQLSpec pool facade over mssql-python's driver-level pooling."""

    __slots__ = (
        "command_timeout",
        "connect_kwargs",
        "connection_string",
        "enabled",
        "idle_timeout",
        "max_size",
        "on_connection_create",
        "require_unpooled",
    )

    def __init__(
        self,
        *,
        connection_string: str,
        connect_kwargs: "dict[str, Any] | None" = None,
        max_size: int = 100,
        idle_timeout: int = 600,
        enabled: bool = True,
        require_unpooled: bool = False,
        command_timeout: int | None = None,
        on_connection_create: "Callable[[MssqlPythonConnection], None] | None" = None,
    ) -> None:
        """Initialize the pool facade and synchronize process-global mssql-python pooling state.

        All instance attributes and inherited container slots are assigned before publishing
        the pool instance to process-global weak sets.

        Raises:
            ImproperConfigurationError: Native pooling conflicts with an unpooled tenant pool.
        """
        super().__init__(
            min_size=0,
            max_size=max_size,
            timeout=0.0,
            recycle_seconds=0,
            health_check_interval=0.0,
            enforce_fork_guard=False,
            validate_bounds=False,
        )
        self.connection_string = connection_string
        self.connect_kwargs = connect_kwargs or {}
        self.max_size = max_size
        self.idle_timeout = idle_timeout
        self.enabled = enabled
        self.require_unpooled = require_unpooled
        self.command_timeout = command_timeout
        self.on_connection_create = on_connection_create
        global _POOLING_PARAMS
        new_params = (max_size, idle_timeout, True) if enabled else (0, 0, False)
        with _POOL_LOCK:
            if require_unpooled and (enabled or _ACTIVE_ENABLED_POOLS or MssqlPythonPoolingManager.is_enabled()):
                msg = "Tenant mode requires pool_enabled=False on every configuration; disable SDK pooling before the first connection"
                raise ImproperConfigurationError(msg)
            if enabled and any(pool.require_unpooled for pool in _ACTIVE_DISABLED_POOLS):
                msg = "Tenant mode requires pool_enabled=False on every configuration"
                raise ImproperConfigurationError(msg)
            active_pools_exist = bool(_ACTIVE_ENABLED_POOLS or _ACTIVE_DISABLED_POOLS)
            manager_enabled = MssqlPythonPoolingManager.is_enabled()
            if enabled and manager_enabled:
                active_cfg = getattr(MssqlPythonPoolingManager, "_config", None)
                active_params = (
                    (int(active_cfg["max_size"]), int(active_cfg["idle_timeout"]), True)
                    if isinstance(active_cfg, Mapping)
                    else new_params
                )
                if new_params != active_params:
                    warnings.warn(
                        f"mssql-python pooling is already enabled with {active_params}; "
                        f"requested {new_params} was ignored because PoolingManager.enable() is a no-op while enabled. "
                        "Existing settings remain active.",
                        stacklevel=2,
                    )
                _POOLING_PARAMS = active_params
                _ACTIVE_DISABLED_POOLS.clear()
            elif _POOLING_PARAMS is None or new_params != _POOLING_PARAMS:
                if active_pools_exist and _POOLING_PARAMS is not None and new_params != _POOLING_PARAMS:
                    action = (
                        f"disabling process-wide pooling (was {_POOLING_PARAMS})"
                        if not enabled
                        else f"reconfiguring from {_POOLING_PARAMS} to {new_params}"
                    )
                    warnings.warn(
                        f"mssql-python pooling config change: {action}. Only one pool config per process is supported.",
                        stacklevel=2,
                    )
                if enabled:
                    MSSQL_PYTHON_MODULE.pooling(max_size=max_size, idle_timeout=idle_timeout, enabled=True)
                    _ACTIVE_DISABLED_POOLS.clear()
                    active_cfg = getattr(MssqlPythonPoolingManager, "_config", None)
                    if MssqlPythonPoolingManager.is_enabled() and isinstance(active_cfg, Mapping):
                        _POOLING_PARAMS = (int(active_cfg["max_size"]), int(active_cfg["idle_timeout"]), True)
                    else:
                        _POOLING_PARAMS = new_params
                else:
                    MSSQL_PYTHON_MODULE.pooling(enabled=False)
                    _ACTIVE_ENABLED_POOLS.clear()
                    _POOLING_PARAMS = new_params
            if enabled:
                _ACTIVE_ENABLED_POOLS.add(self)
            else:
                _ACTIVE_DISABLED_POOLS.add(self)

    def acquire(self) -> "MssqlPythonConnection":
        if self._closed:
            msg = "Cannot acquire a connection from a closed mssql-python pool."
            raise RuntimeError(msg)
        try:
            connection = cast(
                "MssqlPythonConnection", MSSQL_PYTHON_MODULE.connect(self.connection_string, **self.connect_kwargs)
            )
        except Exception as error:
            _raise_mapped_connection_error(error)
            raise
        if self.command_timeout is not None:
            try:
                connection.timeout = self.command_timeout
            except BaseException:
                with contextlib.suppress(Exception):
                    connection.close()
                raise
        if self.on_connection_create is not None and not getattr(connection, "_sqlspec_initialized", False):
            try:
                self.on_connection_create(connection)
            except BaseException:
                with contextlib.suppress(Exception):
                    connection.close()
                raise
            with contextlib.suppress(AttributeError):
                setattr(connection, "_sqlspec_initialized", True)
        return connection

    def release(self, connection: "MssqlPythonConnection", *, discard: bool = False) -> None:
        connection.close()

    def close(self) -> None:
        """Mark the pool closed and shut down native DDBC pools once no enabled pool remains."""
        global _POOLING_PARAMS
        with _POOL_LOCK:
            if self._closed:
                return
            self._closed = True
            was_enabled_owner = self in _ACTIVE_ENABLED_POOLS
            _ACTIVE_ENABLED_POOLS.discard(self)
            _ACTIVE_DISABLED_POOLS.discard(self)
            if was_enabled_owner and not _ACTIVE_ENABLED_POOLS:
                MSSQL_PYTHON_MODULE.pooling(enabled=False)
                _POOLING_PARAMS = None
            elif not _ACTIVE_ENABLED_POOLS and not _ACTIVE_DISABLED_POOLS:
                _POOLING_PARAMS = None


def _raise_mapped_connection_error(exc: Exception) -> None:
    """Map driver connection and pool errors so replica failover can trigger."""
    if isinstance(exc, (SQLSpecError, OSError, TimeoutError)):
        return
    mapped = create_mapped_exception(exc)
    if isinstance(exc, MssqlPythonError) or isinstance(
        mapped, (DatabaseConnectionError, OperationalError, ReadOnlyTransactionError)
    ):
        if mapped.__cause__ is None:
            mapped.__cause__ = exc
        raise mapped from exc
