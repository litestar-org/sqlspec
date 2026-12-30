"""Sybase ASE thread-local connection pool with TDS 5.0 configuration validation."""

import os
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.sybase._typing import PYMSSQL_MODULE, SybaseConnection
from sqlspec.adapters.sybase.core import DEFAULT_SYBASE_TDS_VERSION, build_connection_config
from sqlspec.driver._pool import SyncTaskConnectionPool, ping_sync_connection
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.logging import POOL_LOGGER_NAME, get_logger

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = ("SybaseConnectionPool",)

logger: Final = get_logger(POOL_LOGGER_NAME)
_ADAPTER_NAME: Final[str] = "sybase"


@mypyc_attr(allow_interpreted_subclasses=False)
class SybaseConnectionPool(SyncTaskConnectionPool):
    """Thread-local connection manager for Sybase ASE over pymssql (FreeTDS TDS 5.0)."""

    __slots__ = ("_tds_version",)

    def __init__(
        self,
        connection_parameters: "dict[str, Any]",
        recycle_seconds: int = 86400,
        health_check_interval: float = 30.0,
        on_connection_create: "Callable[[SybaseConnection], None] | None" = None,
    ) -> None:
        """Initialize the thread-local Sybase ASE connection manager.

        Args:
            connection_parameters: Raw or normalized Sybase connection parameters.
            recycle_seconds: Connection recycle time in seconds (default 24h).
            health_check_interval: Seconds of idle time before running health check.
            on_connection_create: Callback executed when a connection is created.
        """
        params = build_connection_config(connection_parameters)
        freetds_alias = params.pop("_sybase_server_alias", False)
        if freetds_alias and params.get("port") in (None, "", 0, "0"):
            msg = (
                "FreeTDS server aliases require an explicit nonzero port: "
                "pymssql overrides the port configured in freetds.conf."
            )
            raise ImproperConfigurationError(msg)
        tdsver = os.environ.get("TDSVER")
        if not freetds_alias and tdsver != "5.0":
            msg = (
                "Sybase ASE requires FreeTDS TDS 5.0 protocol negotiation. "
                "Either configure a FreeTDS server section alias via 'server_alias' (or 'freetds_server'), "
                "or set the environment variable TDSVER=5.0 before process startup."
            )
            raise ImproperConfigurationError(msg)
        tds_version = str(params.pop("_sybase_tds_version", params.pop("tds_version", DEFAULT_SYBASE_TDS_VERSION)))
        if tds_version != DEFAULT_SYBASE_TDS_VERSION:
            msg = f"Sybase ASE only supports TDS version '5.0', got {tds_version!r}."
            raise ImproperConfigurationError(msg)
        self._tds_version = tds_version
        super().__init__(
            params,
            adapter_name=_ADAPTER_NAME,
            recycle_seconds=recycle_seconds,
            health_check_interval=health_check_interval,
            on_connection_create=on_connection_create,
            prune_dead_threads=True,
            close_on_context_error=True,
            zero_disables_health_check=True,
        )

    def new_connection(self) -> SybaseConnection:
        """Open a standalone Sybase ASE connection owned by the caller."""
        return cast("SybaseConnection", super().new_connection())

    def _open_connection(self) -> SybaseConnection:
        return cast("SybaseConnection", PYMSSQL_MODULE.connect(**self._connection_parameters))

    def _is_connection_alive(self, connection: SybaseConnection) -> bool:
        return ping_sync_connection(connection)

    def _should_rollback_on_checkin(self, connection: SybaseConnection) -> bool:
        return not bool(getattr(connection, "autocommit_state", True))
