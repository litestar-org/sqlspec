"""Bounded exclusive Databricks connection pooling."""

import contextlib
import os
import time
from collections.abc import Callable, Mapping
from typing import TYPE_CHECKING, Any, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.databricks.core import create_mapped_exception, is_databricks_error, normalize_connection_params
from sqlspec.driver._pool import SyncBoundedConnectionPool, _PooledEntry, ping_sync_connection
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError
from sqlspec.typing import import_optional
from sqlspec.utils._config_aliases import parse_bool_option

if TYPE_CHECKING:
    from sqlspec.adapters.databricks._typing import DatabricksConnection
    from sqlspec.observability._runtime import ObservabilityRuntime

__all__ = ("DatabricksConnectionPool",)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DatabricksConnectionPool(SyncBoundedConnectionPool):
    """Own bounded exclusive sessions and reuse healthy handles between leases."""

    __slots__ = ("_connection_parameters", "_ignore_transactions", "_on_connection_create")

    def __init__(
        self,
        connection_parameters: Mapping[str, Any],
        *,
        min_size: object = 0,
        max_size: object = 5,
        timeout: object = 30.0,
        recycle_seconds: object = 3600,
        health_check_interval: object = 60.0,
        on_connection_create: "Callable[[DatabricksConnection], None] | None" = None,
        observability_runtime: "ObservabilityRuntime | None" = None,
    ) -> None:
        """Configure capacity, idle health checks, recycling, and connection observability."""
        self._connection_parameters = dict(connection_parameters)
        self._ignore_transactions = _resolve_ignore_transactions(self._connection_parameters)
        self._on_connection_create = on_connection_create
        super().__init__(
            min_size=min_size,
            max_size=max_size,
            timeout=timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            observability_runtime=observability_runtime,
            pool_label="Databricks",
            eager_warmup=True,
            allow_zero_timeout=False,
            enforce_fork_guard=True,
            expire_on_release=True,
            zero_disables_health_check=False,
            nested_error_discards=True,
        )

    def new_connection(self) -> "DatabricksConnection":
        """Open a standalone connection configured like a pooled one."""
        return cast("DatabricksConnection", self._acquire_standalone())

    def discard_connection(self, connection: "DatabricksConnection") -> None:
        """Close a standalone connection and free its slot."""
        self._discard_standalone(connection)

    def _current_pid(self) -> int:
        return os.getpid()

    def _monotonic_time(self) -> float:
        return time.monotonic()

    def _create_connection(self) -> "DatabricksConnection":
        connector = import_optional("databricks.sql")
        if connector is None:
            raise MissingDependencyError(package="databricks-sql-connector", install_package="databricks")
        params = normalize_connection_params(self._connection_parameters, require_endpoint=True)
        self._ignore_transactions = bool(params.get("ignore_transactions", True))
        try:
            connection = cast("DatabricksConnection", connector.connect(**params))
        except Exception as exc:
            if is_databricks_error(exc):
                raise create_mapped_exception(exc) from exc
            raise
        if self._on_connection_create is not None:
            try:
                self._on_connection_create(connection)
            except BaseException:
                with contextlib.suppress(Exception):
                    connection.close()
                raise
        return connection

    def _is_connection_closed(self, entry: _PooledEntry) -> bool:
        if super()._is_connection_closed(entry):
            return True
        try:
            is_open = getattr(entry.connection, "open", True)
        except Exception:
            return True
        if is_open is False:
            self._mark_connection_closed(entry.connection, entry)
            return True
        return False

    def _is_connection_alive(self, connection: "DatabricksConnection") -> bool:
        return ping_sync_connection(connection, fetch=False)

    def _prepare_for_reuse(self, entry: _PooledEntry, release_token: Any = None) -> bool:
        connection = entry.connection
        rollback = getattr(connection, "rollback", None)
        if callable(rollback):
            try:
                rollback()
            except Exception as exc:
                if self._ignore_transactions and _is_not_supported_error(exc):
                    return not self._is_connection_closed(entry)
                if _is_session_already_closed_error(exc):
                    self._mark_connection_closed(connection, entry)
                return False
        return not self._is_connection_closed(entry)


def _resolve_ignore_transactions(connection_parameters: Mapping[str, Any]) -> bool:
    try:
        normalized = normalize_connection_params(connection_parameters, require_endpoint=False)
    except (ImproperConfigurationError, MissingDependencyError):
        raw = connection_parameters.get("ignore_transactions")
        if raw is None:
            extra = connection_parameters.get("extra")
            if type(extra) is dict or isinstance(extra, Mapping):
                raw = extra.get("ignore_transactions")
        if raw is None:
            return True
        if isinstance(raw, str):
            return parse_bool_option("ignore_transactions", raw)
        return bool(raw)
    return bool(normalized.get("ignore_transactions", True))


def _is_session_already_closed_error(error: BaseException) -> bool:
    exc_mod = import_optional("databricks.sql.exc")
    closed_type = getattr(exc_mod, "SessionAlreadyClosedError", None)
    if isinstance(closed_type, type) and isinstance(error, closed_type):
        return True
    return any(cls.__name__ == "SessionAlreadyClosedError" for cls in type(error).__mro__)


def _is_not_supported_error(error: BaseException) -> bool:
    exc_mod = import_optional("databricks.sql.exc")
    not_supported_type = getattr(exc_mod, "NotSupportedError", None)
    if isinstance(not_supported_type, type) and isinstance(error, not_supported_type):
        return True
    return any(cls.__name__ == "NotSupportedError" for cls in type(error).__mro__)
