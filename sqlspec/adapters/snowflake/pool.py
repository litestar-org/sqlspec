"""Bounded exclusive Snowflake connection pooling."""

import contextlib
import os
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.snowflake.core import create_mapped_exception, is_snowflake_error, normalize_connection_params
from sqlspec.driver._pool import SyncBoundedConnectionPool, _PooledEntry
from sqlspec.exceptions import MissingDependencyError, with_cause
from sqlspec.typing import import_optional

if TYPE_CHECKING:
    from sqlspec.adapters.snowflake._typing import SnowflakeConnection
    from sqlspec.observability._runtime import ObservabilityRuntime

__all__ = ("SnowflakeConnectionPool",)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class SnowflakeConnectionPool(SyncBoundedConnectionPool):
    """Own bounded exclusive sessions and reuse healthy handles between leases."""

    __slots__ = ("_connection_parameters", "_on_connection_create")

    def __init__(
        self,
        connection_parameters: Mapping[str, Any],
        *,
        min_size: object = 0,
        max_size: object = 5,
        timeout: object = 30.0,
        recycle_seconds: object = 3600,
        health_check_interval: object = 60.0,
        on_connection_create: "Callable[[SnowflakeConnection], None] | None" = None,
        observability_runtime: "ObservabilityRuntime | None" = None,
    ) -> None:
        """Configure capacity, idle health checks, recycling, and connection observability."""
        self._connection_parameters = dict(connection_parameters)
        self._on_connection_create = on_connection_create
        super().__init__(
            min_size=min_size,
            max_size=max_size,
            timeout=timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            observability_runtime=observability_runtime,
            pool_label="Snowflake",
            eager_warmup=True,
            allow_zero_timeout=False,
            enforce_fork_guard=True,
            expire_on_release=True,
            zero_disables_health_check=False,
            nested_error_discards=True,
        )

    def new_connection(self) -> "SnowflakeConnection":
        """Open a standalone connection configured like a pooled one."""
        return cast("SnowflakeConnection", self._acquire_standalone())

    def discard_connection(self, connection: "SnowflakeConnection") -> None:
        """Close a standalone connection and free its slot."""
        self._discard_standalone(connection)

    def _current_pid(self) -> int:
        return os.getpid()

    def _monotonic_time(self) -> float:
        return time.monotonic()

    def _create_connection(self) -> "SnowflakeConnection":
        connector = import_optional("snowflake.connector")
        if connector is None:
            raise MissingDependencyError(package="snowflake-connector-python", install_package="snowflake")
        try:
            connection = cast(
                "SnowflakeConnection", connector.connect(**normalize_connection_params(self._connection_parameters))
            )
        except Exception as exc:
            if is_snowflake_error(exc):
                raise with_cause(create_mapped_exception(exc), exc) from exc
            raise
        if self._on_connection_create is not None:
            try:
                self._on_connection_create(connection)
            except BaseException:
                with contextlib.suppress(Exception):
                    connection.close()
                raise
        return connection

    def _is_connection_alive(self, connection: "SnowflakeConnection") -> bool:
        try:
            return not connection.is_closed()
        except Exception:
            return False

    def _prepare_for_reuse(self, entry: _PooledEntry, release_token: Any = None) -> bool:
        try:
            entry.connection.rollback()
            return not entry.connection.is_closed()
        except Exception:
            return False
