"""Verified Databricks Unity Catalog and schema tenant isolation."""

import re
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from mypy_extensions import mypyc_attr

from sqlspec.adapters.databricks.core import normalize_connection_params
from sqlspec.core.tenant.base import TenantLeaseState, with_cause
from sqlspec.driver._tenant import SyncTenantLease
from sqlspec.exceptions import (
    ImproperConfigurationError,
    MissingDependencyError,
    TenantCleanupError,
    TenantContextError,
)
from sqlspec.utils._config_aliases import parse_bool_option
from sqlspec.utils.text import quote_backtick_identifier

if TYPE_CHECKING:
    from sqlspec.core.tenant.base import SyncTenantStrategy
    from sqlspec.utils.tenant._context import TenantContextPayload

__all__ = (
    "DEFAULT_DATABRICKS_TENANT_MODE",
    "DatabricksCatalogSchemaStrategy",
    "DatabricksTenantLease",
    "validate_databricks_tenant_identifier",
)

DEFAULT_DATABRICKS_TENANT_MODE: Final = "schema"
_VALID_MODES: Final = frozenset({"schema", "catalog", "catalog_schema"})
_ORDINARY_IDENTIFIER: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]{0,254}")
_PREFIX_PATTERN: Final = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
_SCOPE_QUERY: Final = "SELECT current_catalog(), current_schema()"
_SCOPE_PART_COUNT: Final = 2


def validate_databricks_tenant_identifier(name: object, *, label: str = "identifier") -> str:
    """Return a validated Databricks ordinary identifier folded to lowercase.

    Args:
        name: Candidate Databricks catalog or schema identifier.
        label: Descriptive label included in validation errors.

    Returns:
        The validated identifier folded to lowercase.

    Raises:
        ImproperConfigurationError: The name is not an ordinary identifier of at most 255 characters.
    """
    if not isinstance(name, str) or _ORDINARY_IDENTIFIER.fullmatch(name) is None:
        msg = f"Databricks tenant {label} must match [A-Za-z_][A-Za-z0-9_]* and contain at most 255 characters"
        raise ImproperConfigurationError(msg)
    return name.lower()


@mypyc_attr(allow_interpreted_subclasses=True)
class DatabricksCatalogSchemaStrategy:
    """Switch, verify, and restore Databricks session catalog and schema per tenant lease.

    Checkout captures ``current_catalog()`` and ``current_schema()``, issues backtick-quoted
    ``USE CATALOG`` and ``USE SCHEMA`` statements for validated ordinary identifiers, and
    verifies the active session scope. Checkin restores the captured baseline and verifies
    that the original scope is active before the connection returns to the pool.
    """

    __slots__ = ("_catalog", "_catalog_prefix", "_catalog_variable", "_mode", "_schema_prefix", "_schema_variable")

    def __init__(
        self,
        *,
        mode: Literal["schema", "catalog", "catalog_schema"] = DEFAULT_DATABRICKS_TENANT_MODE,
        catalog: str | None = None,
        catalog_variable: str | None = None,
        schema_variable: str | None = None,
        catalog_prefix: str = "",
        schema_prefix: str = "",
    ) -> None:
        """Configure catalog and schema tenant target resolution.

        Args:
            mode: Target switching mode: ``"schema"``, ``"catalog"``, or ``"catalog_schema"``.
            catalog: Optional fixed Unity Catalog name used alongside schema switching.
            catalog_variable: Optional payload variable key providing the target catalog name.
            schema_variable: Optional payload variable key providing the target schema name.
            catalog_prefix: Optional ordinary identifier prefix prepended to dynamic catalog targets.
            schema_prefix: Optional ordinary identifier prefix prepended to dynamic schema targets.

        Raises:
            ImproperConfigurationError: Any strategy option is invalid.
        """
        raw_mode = cast("object", mode)
        if not isinstance(raw_mode, str) or raw_mode not in _VALID_MODES:
            msg = "Databricks tenant mode must be one of 'schema', 'catalog', or 'catalog_schema'"
            raise ImproperConfigurationError(msg)
        self._mode: str = raw_mode
        self._catalog: str | None = (
            validate_databricks_tenant_identifier(catalog, label="catalog") if catalog is not None else None
        )
        self._catalog_variable: str | None = _validate_variable_name(catalog_variable, label="catalog_variable")
        self._schema_variable: str | None = _validate_variable_name(schema_variable, label="schema_variable")
        self._catalog_prefix: str = _validate_prefix(catalog_prefix, label="catalog_prefix")
        self._schema_prefix: str = _validate_prefix(schema_prefix, label="schema_prefix")

    def checkout(self, connection: Any, payload: "TenantContextPayload") -> TenantLeaseState:
        """Capture baseline scope, switch catalog/schema, and verify the active session.

        Args:
            connection: Active Databricks DB-API connection handle.
            payload: Immutable tenant identity and variable snapshot.

        Returns:
            Lease state recording the captured baseline catalog and schema.

        Raises:
            TenantContextError: Target resolution, scope switching, or verification failed.
        """
        target_catalog, target_schema = self._resolve_target(payload)
        try:
            cursor = connection.cursor()
            try:
                prior_catalog, prior_schema = _read_current_scope(cursor)
                if target_catalog is not None:
                    cursor.execute(f"USE CATALOG {quote_backtick_identifier(target_catalog)}")
                if target_schema is not None:
                    cursor.execute(f"USE SCHEMA {quote_backtick_identifier(target_schema)}")
                active_catalog, active_schema = _read_current_scope(cursor)
            finally:
                cursor.close()
        except TenantContextError:
            raise
        except Exception as exc:
            msg = "Databricks tenant catalog/schema could not be set"
            raise with_cause(TenantContextError(msg), exc)
        expected_catalog = (target_catalog if target_catalog is not None else prior_catalog).lower()
        if active_catalog.lower() != expected_catalog:
            msg = "Databricks tenant catalog verification failed"
            raise TenantContextError(msg)
        if target_schema is not None and active_schema.lower() != target_schema.lower():
            msg = "Databricks tenant schema verification failed"
            raise TenantContextError(msg)
        return TenantLeaseState(payload, {"catalog": prior_catalog, "schema": prior_schema})

    def checkin(self, connection: Any, state: TenantLeaseState) -> None:
        """Restore the captured baseline catalog and schema and verify the session.

        Args:
            connection: Active Databricks DB-API connection handle.
            state: Lease state captured during checkout.

        Raises:
            TenantCleanupError: Baseline values are invalid, or restore or verification failed.
        """
        if not state.baseline:
            return
        prior_catalog, quoted_catalog = _prepare_baseline_identifier(state.baseline.get("catalog"), "catalog")
        prior_schema, quoted_schema = _prepare_baseline_identifier(state.baseline.get("schema"), "schema")
        try:
            cursor = connection.cursor()
            try:
                cursor.execute(f"USE CATALOG {quoted_catalog}")
                cursor.execute(f"USE SCHEMA {quoted_schema}")
                restored_catalog, restored_schema = _read_current_scope(cursor)
            finally:
                cursor.close()
        except TenantCleanupError:
            raise
        except Exception as exc:
            msg = "Databricks tenant catalog/schema could not be restored"
            raise with_cause(TenantCleanupError(msg), exc)
        if restored_catalog.lower() != prior_catalog.lower() or restored_schema.lower() != prior_schema.lower():
            msg = "Databricks tenant catalog/schema restore verification failed"
            raise TenantCleanupError(msg)

    def _resolve_target(self, payload: "TenantContextPayload") -> tuple[str | None, str | None]:
        allowed_keys: set[str] = set()
        if self._catalog_variable is not None:
            allowed_keys.add(self._catalog_variable)
        elif self._mode in {"schema", "catalog_schema"}:
            allowed_keys.add("catalog")
        if self._schema_variable is not None:
            allowed_keys.add(self._schema_variable)
        if payload.variables.keys() - allowed_keys:
            msg = "Tenant payload contains a variable without a Databricks catalog/schema mapping"
            raise TenantContextError(msg)

        explicit_catalog = self._resolve_explicit_catalog(payload)
        explicit_schema = self._resolve_explicit_schema(payload)
        raw_catalog: str | None
        raw_schema: str | None

        if self._mode == "catalog":
            raw_catalog = (
                explicit_catalog
                if explicit_catalog is not None
                else _apply_prefix(self._catalog_prefix, payload.tenant_id, "catalog")
            )
            raw_schema = explicit_schema
        elif self._mode == "schema":
            if explicit_catalog is None and self._schema_prefix == "" and "." in payload.tenant_id:
                split_catalog, split_schema = _split_catalog_schema(payload.tenant_id)
                raw_catalog = _apply_prefix(self._catalog_prefix, split_catalog, "catalog")
                raw_schema = explicit_schema if explicit_schema is not None else split_schema
            else:
                raw_catalog = explicit_catalog
                raw_schema = (
                    explicit_schema
                    if explicit_schema is not None
                    else _apply_prefix(self._schema_prefix, payload.tenant_id, "schema")
                )
        else:
            if explicit_catalog is None:
                if "." not in payload.tenant_id:
                    msg = "Databricks catalog_schema tenant mode requires both catalog and schema"
                    raise TenantContextError(msg)
                split_catalog, split_schema = _split_catalog_schema(payload.tenant_id)
                raw_catalog = _apply_prefix(self._catalog_prefix, split_catalog, "catalog")
                raw_schema = (
                    explicit_schema
                    if explicit_schema is not None
                    else _apply_prefix(self._schema_prefix, split_schema, "schema")
                )
            else:
                raw_catalog = explicit_catalog
                raw_schema = (
                    explicit_schema
                    if explicit_schema is not None
                    else _apply_prefix(self._schema_prefix, payload.tenant_id, "schema")
                )
            if raw_catalog is None or raw_schema is None:
                msg = "Databricks catalog_schema tenant mode requires both catalog and schema"
                raise TenantContextError(msg)

        try:
            target_catalog = (
                validate_databricks_tenant_identifier(raw_catalog, label="catalog") if raw_catalog is not None else None
            )
            target_schema = (
                validate_databricks_tenant_identifier(raw_schema, label="schema") if raw_schema is not None else None
            )
        except ImproperConfigurationError as exc:
            raise with_cause(TenantContextError(str(exc)), exc)
        return target_catalog, target_schema

    def _resolve_explicit_catalog(self, payload: "TenantContextPayload") -> str | None:
        if self._catalog_variable is not None:
            if self._catalog_variable in payload.variables:
                return _apply_prefix(self._catalog_prefix, payload.variables[self._catalog_variable], "catalog")
            return self._catalog if self._mode != "catalog" else None
        if self._mode in {"schema", "catalog_schema"} and "catalog" in payload.variables:
            return _apply_prefix(self._catalog_prefix, payload.variables["catalog"], "catalog")
        if self._mode != "catalog":
            return self._catalog
        return None

    def _resolve_explicit_schema(self, payload: "TenantContextPayload") -> str | None:
        if self._schema_variable is not None and self._schema_variable in payload.variables:
            return _apply_prefix(self._schema_prefix, payload.variables[self._schema_variable], "schema")
        return None


@mypyc_attr(allow_interpreted_subclasses=True)
class DatabricksTenantLease(SyncTenantLease):
    """Fail-closed tenant lease over the bounded Databricks connection pool.

    Verified connections return to the pool via ``release(connection, discard=False)``;
    any checkout, transaction finish, or checkin failure discards the session via
    ``release(connection, discard=True)``.
    """

    __slots__ = ("_config", "_pool")

    def __init__(self, config: Any, strategy: "SyncTenantStrategy") -> None:
        """Bind the lease to a Databricks configuration and tenant strategy.

        Args:
            config: Databricks configuration exposing ``provide_pool()`` and ``connection_config``.
            strategy: Synchronous tenant strategy applied on checkout and checkin.
        """
        super().__init__(strategy)
        self._config = config
        self._pool: Any = None

    def _acquire(self) -> Any:
        pool = self._config.provide_pool()
        connection = pool.acquire()
        self._pool = pool
        return connection

    def _release(self, connection: Any) -> None:
        self._pool.release(connection, discard=False)

    def _invalidate(self, connection: Any) -> None:
        self._pool.release(connection, discard=True)

    def _finish_transaction(self, connection: Any, exc_type: type[BaseException] | None) -> None:
        _ = exc_type
        if not _resolve_lease_ignore_transactions(connection, self._config):
            rollback = getattr(connection, "rollback", None)
            if callable(rollback):
                rollback()


def _validate_variable_name(value: object, *, label: str) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip() or "\x00" in value:
        msg = f"Databricks tenant {label} must be a non-empty, NUL-free string"
        raise ImproperConfigurationError(msg)
    return value


def _validate_prefix(value: object, *, label: str) -> str:
    if not isinstance(value, str):
        msg = f"Databricks tenant {label} must be a string"
        raise ImproperConfigurationError(msg)
    if value and _PREFIX_PATTERN.fullmatch(value) is None:
        msg = f"Databricks tenant {label} must match [A-Za-z_][A-Za-z0-9_]*"
        raise ImproperConfigurationError(msg)
    return value


def _apply_prefix(prefix: str, value: str, label: str) -> str:
    if not value:
        msg = f"Databricks tenant {label} must be non-empty"
        raise TenantContextError(msg)
    return f"{prefix}{value}" if prefix else value


def _split_catalog_schema(tenant_id: str) -> tuple[str, str]:
    parts = tenant_id.split(".")
    if len(parts) != _SCOPE_PART_COUNT or not parts[0] or not parts[1]:
        msg = "Databricks tenant identifier must use '<catalog>.<schema>' format"
        raise TenantContextError(msg)
    return parts[0], parts[1]


def _resolve_lease_ignore_transactions(connection: Any, config: Any) -> bool:
    flag = getattr(connection, "_ignore_transactions", None)
    if flag is not None:
        return bool(flag)
    flag = getattr(connection, "ignore_transactions", None)
    if flag is not None:
        return bool(flag)
    connection_config = getattr(config, "connection_config", None)
    if type(connection_config) is dict or isinstance(connection_config, Mapping):
        try:
            normalized = normalize_connection_params(connection_config, require_endpoint=False)
        except (ImproperConfigurationError, MissingDependencyError):
            raw = connection_config.get("ignore_transactions")
            if raw is None:
                extra = connection_config.get("extra")
                if type(extra) is dict or isinstance(extra, Mapping):
                    raw = extra.get("ignore_transactions")
            if raw is None:
                return True
            if isinstance(raw, str):
                return parse_bool_option("ignore_transactions", raw)
            return bool(raw)
        return bool(normalized.get("ignore_transactions", True))
    return True


def _prepare_baseline_identifier(name: object, label: str) -> tuple[str, str]:
    if not isinstance(name, str) or not name.strip() or "\x00" in name:
        msg = f"Databricks baseline {label} must be a nonblank, NUL-free string"
        raise TenantCleanupError(msg)
    return name, quote_backtick_identifier(name)


def _read_current_scope(cursor: Any) -> tuple[str, str]:
    cursor.execute(_SCOPE_QUERY)
    row = cursor.fetchone()
    values = (
        tuple(row.values())
        if (type(row) is dict or isinstance(row, Mapping))
        else tuple(row)
        if row is not None
        else ()
    )
    if len(values) != _SCOPE_PART_COUNT:
        msg = "Databricks current_catalog()/current_schema() returned an unexpected row"
        raise ValueError(msg)
    catalog, schema = values[0], values[1]
    if (
        not isinstance(catalog, str)
        or not catalog.strip()
        or "\x00" in catalog
        or not isinstance(schema, str)
        or not schema.strip()
        or "\x00" in schema
    ):
        msg = "Databricks current_catalog()/current_schema() returned invalid scope values"
        raise ValueError(msg)
    return catalog, schema
