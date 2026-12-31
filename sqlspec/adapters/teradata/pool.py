"""Exclusive, bounded Teradata DB-API connection pooling."""

from collections.abc import Callable, Mapping
from typing import Any

from mypy_extensions import mypyc_attr

from sqlspec.adapters.teradata.core import (
    build_connection_config,
    create_mapped_exception,
    format_query_band,
    render_query_band_sql,
    resolve_sconnect_autocommit,
)
from sqlspec.driver._pool import SyncBoundedConnectionPool, _PooledEntry, ping_sync_connection
from sqlspec.exceptions import (
    ConnectionTimeoutError,
    DatabaseConnectionError,
    ImproperConfigurationError,
    MissingDependencyError,
    with_cause,
)
from sqlspec.utils.module_loader import import_optional

__all__ = ("TeradataConnectionPool",)


@mypyc_attr(allow_interpreted_subclasses=False)
class TeradataConnectionPool(SyncBoundedConnectionPool):
    """Lazily allocate exclusive leases with bounded capacity and fork refusal."""

    __slots__ = (
        "_autocommit_baseline",
        "_clean_release_ids",
        "_connection_config",
        "_dirty_query_band_ids",
        "_on_connection_create",
        "_session_query_band",
    )

    def __init__(
        self,
        connection_config: Mapping[str, Any],
        *,
        min_size: object = 1,
        max_size: object = 4,
        timeout: object = 30.0,
        recycle_seconds: object = 1800,
        health_check_interval: object = 60.0,
        on_connection_create: Callable[[Any], None] | None = None,
        session_query_band: Mapping[str, str] | str | None = None,
    ) -> None:
        """Configure a lazy bounded pool before compiled integer argument coercion."""
        super().__init__(
            min_size=min_size,
            max_size=max_size,
            timeout=timeout,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            eager_warmup=False,
            allow_zero_timeout=True,
            enforce_fork_guard=True,
            expire_on_release=False,
            zero_disables_health_check=True,
            nested_error_discards=False,
            retire_nested_on_close=True,
        )
        self._connection_config = build_connection_config(connection_config)
        explicit_autocommit = self._connection_config.pop("autocommit", None)
        if explicit_autocommit is not None:
            self._autocommit_baseline = bool(explicit_autocommit)
        else:
            self._autocommit_baseline = resolve_sconnect_autocommit(self._connection_config.get("sConnectParams"))
        self._clean_release_ids: set[int] = set()
        self._dirty_query_band_ids: set[int] = set()
        self._on_connection_create = on_connection_create
        self._session_query_band = format_query_band(session_query_band) if session_query_band is not None else None

    @property
    def is_closed(self) -> bool:
        self.check_pid()
        return self._closed

    def new_connection(self) -> Any:
        """Open and initialize a caller-owned connection."""
        self.check_pid()
        module = import_optional("teradatasql")
        if module is None:
            raise MissingDependencyError(package="teradatasql", install_package="teradata")
        try:
            params = dict(self._connection_config)
            connect_params = params.pop("sConnectParams", None)
            if connect_params is not None:
                connection = module.connect(sConnectParams=connect_params, **params)
            else:
                connection = module.connect(**params)
        except Exception as exc:
            error_base = getattr(module, "Error", None)
            if (isinstance(error_base, type) and isinstance(exc, error_base)) or type(exc).__name__ in {
                "OperationalError",
                "DatabaseError",
                "InterfaceError",
            }:
                raise with_cause(create_mapped_exception(exc), exc) from exc
            raise
        try:
            connection.autocommit = self._autocommit_baseline
            if self._session_query_band is not None:
                cursor = connection.cursor()
                try:
                    cursor.execute(render_query_band_sql(self._session_query_band))
                    if connection.autocommit is False:
                        connection.commit()
                finally:
                    cursor.close()
            if self._on_connection_create:
                self._on_connection_create(connection)
        except BaseException:
            connection.close()
            raise
        return connection

    def mark_query_band_clean(self, connection: Any) -> None:
        """Mark a checked-out connection clean for release unless a nested lease dirtied it."""
        conn_id = id(connection)
        with self._condition:
            if conn_id not in self._checked_out_entries or conn_id in self._dirty_query_band_ids:
                return
            state = self._lease_state()
            if state.connection is connection and state.depth > 1:
                return
            self._clean_release_ids.add(conn_id)

    def mark_query_band_dirty(self, connection: Any) -> None:
        """Record that a checked-out connection modified its session query band."""
        conn_id = id(connection)
        with self._condition:
            if conn_id in self._checked_out_entries:
                self._dirty_query_band_ids.add(conn_id)
                self._clean_release_ids.discard(conn_id)

    def _create_connection(self) -> Any:
        return self.new_connection()

    def _is_connection_alive(self, connection: Any) -> bool:
        return ping_sync_connection(connection)

    def _on_entry_acquired(self, entry: _PooledEntry) -> None:
        conn_id = id(entry.connection)
        self._clean_release_ids.discard(conn_id)
        self._dirty_query_band_ids.discard(conn_id)

    def _on_release_popped(self, entry: _PooledEntry) -> bool:
        conn_id = id(entry.connection)
        clean_release = conn_id in self._clean_release_ids and conn_id not in self._dirty_query_band_ids
        self._clean_release_ids.discard(conn_id)
        self._dirty_query_band_ids.discard(conn_id)
        return clean_release

    def _prepare_for_reuse(self, entry: _PooledEntry, release_token: Any = None) -> bool:
        connection = entry.connection
        try:
            if connection.autocommit is False:
                connection.rollback()
            connection.autocommit = self._autocommit_baseline
            if not bool(release_token):
                self._reset_session_query_band(connection)
        except Exception:
            return False
        return True

    def _reset_session_query_band(self, connection: Any) -> None:
        """Reset the session query band to the configured baseline or NONE."""
        cursor = connection.cursor()
        try:
            cursor.execute(render_query_band_sql(self._session_query_band or ""))
        finally:
            cursor.close()
        if connection.autocommit is False:
            connection.commit()

    def _build_config_error(self, field: str) -> ImproperConfigurationError:
        msg = "Invalid Teradata pool bounds or timeout"
        return ImproperConfigurationError(msg)

    def _build_timeout_error(self) -> Exception:
        msg = "Timed out acquiring Teradata connection"
        return ConnectionTimeoutError(msg)

    def _build_closed_error(self, *, during_acquire: bool = False) -> Exception:
        msg = "Teradata pool closed during checkout" if during_acquire else "Teradata pool is closed"
        return DatabaseConnectionError(msg)

    def _build_fork_error(self) -> Exception:
        msg = "Teradata pools cannot be shared across forked processes"
        return DatabaseConnectionError(msg)

    def _build_retired_lease_error(self) -> Exception:
        msg = "Teradata pool lease has been retired"
        return DatabaseConnectionError(msg)
