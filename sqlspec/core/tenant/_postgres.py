"""Pure SQL and ownership rules for PostgreSQL tenant session settings."""

import re
from collections.abc import Callable, Mapping, Sequence
from functools import lru_cache
from typing import Final, cast

from mypy_extensions import mypyc_attr

from sqlspec.core.tenant.base import TenantLeaseState, validate_session_setting_name
from sqlspec.exceptions import ImproperConfigurationError, TenantCleanupError, TenantContextError
from sqlspec.utils.tenant._context import TenantContextPayload
from sqlspec.utils.text import quote_identifier

__all__ = ("PostgresTenantSettings", "pyformat_binds", "pyformat_query")


DEFAULT_TENANT_KEY: Final = "app.current_tenant_id"
DEFAULT_SEARCH_PATH_RESTORE: Final = '"$user", public'
_SCHEMA_NAME: Final = re.compile(r"[a-z_][a-z0-9_]*")
_NUMERIC_PLACEHOLDER: Final = re.compile(r"\$(\d+)")
_PYFORMAT_PARAM_NAMES: Final[tuple[str, ...]] = tuple(f"p{i}" for i in range(1, 33))


@mypyc_attr(allow_interpreted_subclasses=True)
class PostgresTenantSettings:
    """Validate owned settings and prepare bound management statements."""

    __slots__ = ("_default_checkout_sql", "_schema_resolver", "_sorted_variable_keys", "_tenant_key", "_variable_keys")

    _schema_resolver: Callable[[TenantContextPayload], object] | None

    def __init__(
        self,
        *,
        tenant_key: object = DEFAULT_TENANT_KEY,
        variable_keys: Mapping[str, str] | None = None,
        schema_resolver: Callable[[TenantContextPayload], str] | None = None,
    ) -> None:
        self._tenant_key = validate_session_setting_name(tenant_key)
        self._variable_keys = dict(variable_keys or {})
        unvalidated = cast("Mapping[object, object]", self._variable_keys)
        if any(not isinstance(key, str) or not key for key in unvalidated):
            msg = "Tenant variable names must be non-empty strings"
            raise ImproperConfigurationError(msg)
        targets = {self._tenant_key.casefold()}
        if schema_resolver is not None:
            targets.add("search_path")
            if self._tenant_key.casefold() == "search_path":
                msg = "Tenant key conflicts with strategy-owned search_path"
                raise ImproperConfigurationError(msg)
        for target in unvalidated.values():
            normalized = validate_session_setting_name(target).casefold()
            if normalized in targets:
                msg = "Tenant session setting targets must be distinct"
                raise ImproperConfigurationError(msg)
            targets.add(normalized)
        self._sorted_variable_keys = tuple(sorted(self._variable_keys))
        self._schema_resolver = schema_resolver
        self._default_checkout_sql = _build_setting_query(
            1 + len(self._variable_keys) + int(schema_resolver is not None)
        )

    def prepare_checkout(self, payload: TenantContextPayload) -> tuple[str, tuple[str, ...]]:
        """Validate a payload and return the management SQL with bound values."""
        variables = payload.variables
        if not variables:
            if self._schema_resolver is None:
                sql = self._default_checkout_sql if not self._variable_keys else _build_setting_query(1)
                return sql, (self._tenant_key, payload.tenant_id)
            schema = self._schema_resolver(payload)
            if not isinstance(schema, str) or _SCHEMA_NAME.fullmatch(schema) is None:
                msg = "Tenant schema must match [a-z_][a-z0-9_]*"
                raise TenantContextError(msg)
            sql = self._default_checkout_sql if not self._variable_keys else _build_setting_query(2)
            return sql, (self._tenant_key, payload.tenant_id, "search_path", quote_identifier(schema))
        if variables.keys() - self._variable_keys.keys():
            msg = "Tenant payload contains an unmapped session variable"
            raise TenantContextError(msg)
        params: list[str] = [self._tenant_key, payload.tenant_id]
        for key in self._sorted_variable_keys:
            if key in variables:
                params.append(self._variable_keys[key])
                params.append(variables[key])
        if self._schema_resolver is not None:
            schema = self._schema_resolver(payload)
            if not isinstance(schema, str) or _SCHEMA_NAME.fullmatch(schema) is None:
                msg = "Tenant schema must match [a-z_][a-z0-9_]*"
                raise TenantContextError(msg)
            params.append("search_path")
            params.append(quote_identifier(schema))
        sql = (
            self._default_checkout_sql
            if len(variables) == len(self._variable_keys)
            else _build_setting_query(len(params) // 2)
        )
        return sql, tuple(params)

    def capture(
        self, payload: TenantContextPayload, params: Sequence[str], row: Sequence[str | None] | None
    ) -> TenantLeaseState:
        """Verify all applied values and capture the immutable previous settings."""
        if row is None or len(row) != len(params) or any(row[i + 1] != params[i + 1] for i in range(0, len(params), 2)):
            msg = "Tenant session checkout could not be verified"
            raise TenantContextError(msg)
        return TenantLeaseState(payload, {params[i]: row[i] for i in range(0, len(params), 2)})

    def prepare_checkin(self, state: TenantLeaseState) -> tuple[str, tuple[str, ...]]:
        """Prepare restoration of only the settings captured by this lease."""
        pairs = [
            (
                key,
                value
                if value is not None
                else (DEFAULT_SEARCH_PATH_RESTORE if key.casefold() == "search_path" else ""),
            )
            for key, value in state.baseline.items()
        ]
        return _build_setting_query(len(pairs), restore=True), tuple(part for pair in pairs for part in pair)

    def verify_checkin(self, params: Sequence[str], row: Sequence[str | None] | None) -> None:
        """Require actual session read-back after the materialized restoration."""
        if (
            row is None
            or len(row) != len(params)
            or any((row[i + 1] or "") != params[i + 1] for i in range(0, len(params), 2))
        ):
            msg = "Tenant session restoration could not be verified"
            raise TenantCleanupError(msg)


@lru_cache(maxsize=64)
def pyformat_query(sql: str) -> bytes:
    """Translate numeric management placeholders to named pyformat placeholders."""
    return _NUMERIC_PLACEHOLDER.sub(r"%(p\1)s", sql).encode("ascii")


def pyformat_binds(params: Sequence[str]) -> dict[str, str]:
    """Name positional management values for a pyformat statement."""
    count = len(params)
    if count <= len(_PYFORMAT_PARAM_NAMES):
        return {_PYFORMAT_PARAM_NAMES[i]: params[i] for i in range(count)}
    return {f"p{i}": value for i, value in enumerate(params, 1)}


@lru_cache(maxsize=64)
def _build_setting_query(count: int, *, restore: bool = False) -> str:
    if restore:
        applied = ", ".join(f"set_config(${2 * i + 1}, ${2 * i + 2}, false) AS v{i}" for i in range(count))
        output = ", ".join(
            f"applied.v{i}, current_setting(${2 * i + 1} || substring(applied.v{i}, 1, 0), true)" for i in range(count)
        )
        return f"WITH applied AS MATERIALIZED (SELECT {applied}) SELECT {output} FROM applied"
    captured = ", ".join(f"current_setting(${2 * i + 1}, true) AS b{i}" for i in range(count))
    output = ", ".join(f"captured.b{i}, set_config(${2 * i + 1}, ${2 * i + 2}, false)" for i in range(count))
    return f"WITH captured AS MATERIALIZED (SELECT {captured}) SELECT {output} FROM captured"
