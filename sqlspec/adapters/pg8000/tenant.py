"""Session RLS identity for synchronous pg8000 pools."""

import re
from collections.abc import Mapping, Sequence
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.pg8000._typing import Pg8000Cursor
from sqlspec.core.tenant._postgres import PostgresTenantSettings
from sqlspec.core.tenant.base import TenantLeaseState, require_session_pooler, with_cause
from sqlspec.driver._tenant import SyncTenantLease
from sqlspec.exceptions import TenantCleanupError, TenantContextError

if TYPE_CHECKING:
    from sqlspec.adapters.pg8000._typing import Pg8000Connection
    from sqlspec.core.tenant.base import SyncTenantStrategy
    from sqlspec.utils.tenant._context import TenantContextPayload

__all__ = ("Pg8000RLSStrategy", "Pg8000TenantLease", "validate_pg8000_tenant_config")

_NUMERIC_PLACEHOLDER: Final = re.compile(r"\$(\d+)")


@mypyc_attr(allow_interpreted_subclasses=True)
class Pg8000RLSStrategy(PostgresTenantSettings):
    """Capture, apply, and verify synchronous PostgreSQL session settings for pg8000."""

    __slots__ = ()

    def checkout(self, connection: "Pg8000Connection", payload: "TenantContextPayload") -> TenantLeaseState:
        """Apply tenant session settings and commit only the management transaction."""
        if getattr(connection, "_in_transaction", False):
            msg = "Tenant checkout requires an idle connection"
            raise TenantContextError(msg)
        sql, params = self.prepare_checkout(payload)
        formatted_sql, bound_params = _format_setting_query(sql, params)
        with Pg8000Cursor(connection) as cursor:
            cursor.execute(formatted_sql, bound_params)
            state = self.capture(payload, params, cursor.fetchone())
        if not getattr(connection, "autocommit", False):
            connection.commit()
        return state

    def checkin(self, connection: "Pg8000Connection", state: TenantLeaseState) -> None:
        """Restore captured session settings after the lease finishes application work."""
        if not state.baseline:
            return
        try:
            if getattr(connection, "_in_transaction", False):
                connection.rollback()
            sql, params = self.prepare_checkin(state)
            formatted_sql, bound_params = _format_setting_query(sql, params)
            with Pg8000Cursor(connection) as cursor:
                cursor.execute(formatted_sql, bound_params)
                self.verify_checkin(params, cursor.fetchone())
            if not getattr(connection, "autocommit", False):
                connection.commit()
        except TenantCleanupError:
            raise
        except Exception as exc:
            msg = "Tenant session restoration failed"
            raise with_cause(TenantCleanupError(msg), exc)


@mypyc_attr(allow_interpreted_subclasses=True)
class Pg8000TenantLease(SyncTenantLease):
    """Fail-closed synchronous tenant lease backed by a pg8000 connection pool."""

    __slots__ = ("_config", "_pool")

    def __init__(self, config: Any, strategy: "SyncTenantStrategy") -> None:
        super().__init__(strategy)
        self._config = config
        self._pool: Any = None

    def _acquire(self) -> Any:
        self._pool = self._config.provide_pool()
        return self._pool.acquire()

    def _release(self, connection: Any) -> None:
        pool = self._pool
        if pool is not None:
            pool.release(connection)
            self._pool = None

    def _invalidate(self, connection: Any) -> None:
        pool, self._pool = self._pool, None
        if pool is None:
            return
        try:
            pool.discard(connection, raise_on_close_error=True)
        except BaseException as close_error:
            try:
                pool.close()
            except BaseException as quarantine_error:
                raise _quarantine_error(close_error, quarantine_error)
            raise

    def _finish_transaction(self, connection: Any, exc_type: type[BaseException] | None) -> None:
        """Roll back any uncommitted transaction before tenant session restoration."""
        _ = exc_type
        if getattr(connection, "autocommit", False):
            return
        if getattr(connection, "_in_transaction", False):
            connection.rollback()


def validate_pg8000_tenant_config(driver_features: Mapping[str, Any], adapter: str) -> str:
    """Require session pooler affinity for pg8000 tenant configurations."""
    return require_session_pooler(driver_features.get("pooler_mode"), adapter)


@lru_cache(maxsize=64)
def _compile_format_template(sql: str) -> tuple[str, tuple[int, ...]]:
    indices = tuple(int(match.group(1)) - 1 for match in _NUMERIC_PLACEHOLDER.finditer(sql))
    formatted_sql = _NUMERIC_PLACEHOLDER.sub("%s", sql)
    return formatted_sql, indices


def _format_setting_query(sql: str, params: Sequence[str]) -> tuple[str, tuple[str, ...]]:
    formatted_sql, indices = _compile_format_template(sql)
    return formatted_sql, tuple(params[index] for index in indices)


def _quarantine_error(close_error: BaseException, quarantine_error: BaseException) -> TenantCleanupError:
    msg = f"Physical close failed: {close_error!r}; pool quarantine failed: {quarantine_error!r}"
    error = TenantCleanupError(msg)
    error.__cause__ = close_error
    return error
