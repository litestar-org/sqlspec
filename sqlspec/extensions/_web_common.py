"""Framework-free helpers shared across Starlette, FastAPI, Litestar, Flask, and Sanic extensions."""

from collections.abc import Callable, Iterable, Mapping, Sequence
from typing import Any, Final, Literal

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.config_tools import resolve_extension_commit_mode
from sqlspec.utils.tenant._context import TenantContextPayload

__all__ = (
    "LAZY_BEGIN_ADAPTERS",
    "TENANT_RECEIPT_KEY",
    "build_tenant_receipt_keys",
    "build_tenant_receipt_payload",
    "derive_replica_keys",
    "ensure_unique_state_keys",
    "extract_extension_settings",
    "has_tenant_strategy",
    "lookup_tenant_receipt",
    "merge_tenant_payload",
    "prepare_config_state_metadata",
    "resolve_plugin_config",
    "resolve_plugin_state",
    "select_teardown_exception",
    "should_auto_begin_on_write",
    "should_commit_status",
    "tenant_receipt_key",
    "uses_request_routing",
    "validate_commit_rollback_overlap",
    "validate_tenant_extractor",
)

HTTP_200_OK: Final[int] = 200
HTTP_300_MULTIPLE_CHOICES: Final[int] = 300
HTTP_400_BAD_REQUEST: Final[int] = 400
TENANT_RECEIPT_KEY: Final[str] = "_sqlspec_tenant_context"
LAZY_BEGIN_ADAPTERS: Final[frozenset[str]] = frozenset({
    "adbc",
    "arrow_odbc",
    "asyncpg",
    "cockroach_asyncpg",
    "db2",
    "duckdb",
    "pg8000",
    "psqlpy",
    "pydrda",
    "snowflake",
    "sybase",
    "teradata",
})
_VALID_COMMIT_MODES: Final[frozenset[str]] = frozenset({"manual", "autocommit", "autocommit_include_redirect"})


def tenant_receipt_key(key: str | None) -> str:
    """Return the request state key holding a tenant receipt for ``key``, or the shared receipt."""
    return TENANT_RECEIPT_KEY if key is None else f"{TENANT_RECEIPT_KEY}_{key}"


def build_tenant_receipt_keys(
    connection_keys: Iterable[str], *, include_shared_fallback: bool = True
) -> tuple[str, ...]:
    """Build ordered tenant receipt lookup keys, optionally ending with the shared fallback key."""
    keys: list[str] = []
    seen: set[str] = set()
    for raw_key in connection_keys:
        if not raw_key:
            continue
        receipt_key = tenant_receipt_key(raw_key)
        if receipt_key not in seen:
            seen.add(receipt_key)
            keys.append(receipt_key)
    if include_shared_fallback and TENANT_RECEIPT_KEY not in seen:
        keys.append(TENANT_RECEIPT_KEY)
    return tuple(keys)


def build_tenant_receipt_payload(tenant_id: Any, variables: Mapping[str, str] | None = None) -> TenantContextPayload:
    """Normalize a tenant identifier or payload with optional merged session variables."""
    payload = tenant_id if isinstance(tenant_id, TenantContextPayload) else TenantContextPayload(tenant_id)
    if variables is not None:
        return TenantContextPayload(
            payload.tenant_id,
            variables=merge_tenant_payload(dict(payload.variables), dict(variables)),
            is_bypass=payload.is_bypass,
        )
    return payload


def lookup_tenant_receipt(candidate_keys: Sequence[str], getter: Callable[[str], Any]) -> Any:
    """Return the first non-``None`` tenant receipt found across ``candidate_keys``."""
    for receipt_key in candidate_keys:
        stored = getter(receipt_key)
        if stored is not None:
            return stored
    return None


def validate_tenant_extractor(config: Any, tenant_extractor: Any) -> None:
    """Validate that a configured ``tenant_extractor`` has an active ``tenant_strategy``."""
    if tenant_extractor is not None and not has_tenant_strategy(config):
        msg = "tenant_extractor requires driver_features['tenant_strategy'] on the same configuration"
        raise ImproperConfigurationError(msg)


def validate_commit_rollback_overlap(
    extra_commit_statuses: set[int] | None, extra_rollback_statuses: set[int] | None
) -> None:
    """Validate that extra commit and rollback status sets do not share any status codes.

    Raises:
        ImproperConfigurationError: If the status sets overlap.
    """
    if (
        extra_commit_statuses
        and extra_rollback_statuses
        and not extra_commit_statuses.isdisjoint(extra_rollback_statuses)
    ):
        msg = "Extra rollback statuses and commit statuses must not share any status codes"
        raise ImproperConfigurationError(msg)


def select_teardown_exception(current: BaseException | None, candidate: BaseException) -> BaseException:
    """Select the primary teardown exception, preferring ``BaseException`` subclasses over ``Exception``."""
    if current is None:
        return candidate
    if isinstance(current, Exception) and not isinstance(candidate, Exception):
        return candidate
    return current


def should_commit_status(
    status_code: int, commit_mode: str, extra_commit_statuses: set[int] | None, extra_rollback_statuses: set[int] | None
) -> bool:
    """Return whether an HTTP status code should trigger transaction commit."""
    if commit_mode == "manual":
        return False
    if extra_commit_statuses and status_code in extra_commit_statuses:
        return True
    if extra_rollback_statuses and status_code in extra_rollback_statuses:
        return False
    if commit_mode == "autocommit":
        return HTTP_200_OK <= status_code < HTTP_300_MULTIPLE_CHOICES
    if commit_mode == "autocommit_include_redirect":
        return HTTP_200_OK <= status_code < HTTP_400_BAD_REQUEST
    return False


def should_auto_begin_on_write(config: Any, commit_mode: str) -> bool:
    """Return whether sessions for ``config`` should lazily begin transactions on writes."""
    if commit_mode not in _VALID_COMMIT_MODES:
        return False
    return resolve_adapter_name(config) in LAZY_BEGIN_ADAPTERS


def has_tenant_strategy(config: Any) -> bool:
    """Return whether a database configuration enables an active tenant strategy."""
    features = getattr(config, "driver_features", None)
    return (type(features) is dict or isinstance(features, Mapping)) and features.get("tenant_strategy") not in (
        None,
        False,
    )


def merge_tenant_payload(base: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of ``base`` merged with overrides from ``incoming``."""
    merged = dict(base)
    merged.update(incoming)
    return merged


def derive_replica_keys(
    framework_config: Mapping[str, Any],
    *,
    connection_key: str,
    pool_key: str | None,
    session_key: str,
    default_connection_key: str,
    default_pool_key: str | None,
    default_session_key: str,
) -> tuple[str, str | None, str]:
    """Derive replica connection, optional pool, and session state keys from framework settings."""
    replica_connection_key = framework_config.get(
        "replica_connection_key",
        "db_replica_connection" if connection_key == default_connection_key else f"{connection_key}_replica",
    )
    replica_pool_key = (
        framework_config.get(
            "replica_pool_key", "db_replica_pool" if pool_key == default_pool_key else f"{pool_key}_replica"
        )
        if pool_key is not None
        else None
    )
    replica_session_key = framework_config.get(
        "replica_session_key", "db_replica_session" if session_key == default_session_key else f"{session_key}_replica"
    )
    return replica_connection_key, replica_pool_key, replica_session_key


def extract_extension_settings(
    config: Any,
    framework_config: Mapping[str, Any],
    *,
    default_connection_key: str,
    default_pool_key: str,
    default_session_key: str,
    default_commit_mode: Literal["manual", "autocommit", "autocommit_include_redirect"],
    default_sqlcommenter_framework: str,
    include_cursor_settings: bool = False,
) -> dict[str, Any]:
    """Normalize shared web extension settings from a framework config mapping."""
    pool_key = framework_config.get("pool_key", default_pool_key)
    if not config.supports_connection_pooling and pool_key == default_pool_key:
        pool_key = f"_{default_pool_key}_{id(config)}"
    connection_key = framework_config.get("connection_key", default_connection_key)
    session_key = framework_config.get("session_key", default_session_key)
    replica_connection_key, replica_pool_key, replica_session_key = derive_replica_keys(
        framework_config,
        connection_key=connection_key,
        pool_key=pool_key,
        session_key=session_key,
        default_connection_key=default_connection_key,
        default_pool_key=default_pool_key,
        default_session_key=default_session_key,
    )
    correlation_headers = framework_config.get("correlation_headers")
    settings: dict[str, Any] = {
        "connection_key": connection_key,
        "pool_key": pool_key,
        "session_key": session_key,
        "replica_connection_key": replica_connection_key,
        "replica_pool_key": replica_pool_key,
        "replica_session_key": replica_session_key,
        "routing_session_key": framework_config.get("routing_session_key"),
        "default_routing_mode": framework_config.get("default_routing_mode", "auto"),
        "enable_routing_middleware": framework_config.get("enable_routing_middleware", True),
        "routing_header": framework_config.get("routing_header"),
        "primary_pin_cookie": framework_config.get("primary_pin_cookie"),
        "primary_pin_secret": framework_config.get("primary_pin_secret"),
        "commit_mode": resolve_extension_commit_mode(config, framework_config, default_commit_mode),
        "extra_commit_statuses": framework_config.get("extra_commit_statuses"),
        "extra_rollback_statuses": framework_config.get("extra_rollback_statuses"),
        "disable_di": framework_config.get("disable_di", False),
        "enable_correlation_middleware": framework_config.get("enable_correlation_middleware", True),
        "correlation_header": framework_config.get("correlation_header", "x-request-id"),
        "correlation_headers": tuple(correlation_headers) if correlation_headers is not None else None,
        "auto_trace_headers": framework_config.get("auto_trace_headers", True),
        "enable_sqlcommenter_middleware": framework_config.get("enable_sqlcommenter_middleware", True),
        "tenant_extractor": framework_config.get("tenant_extractor"),
        "sqlcommenter_framework": framework_config.get("sqlcommenter_framework", default_sqlcommenter_framework),
    }
    if include_cursor_settings:
        settings["pagination_cursor_secret"] = framework_config.get("pagination_cursor_secret")
        settings["pagination_cursor_ttl"] = framework_config.get("pagination_cursor_ttl")
        settings["pagination_cursor_encrypted"] = framework_config.get("pagination_cursor_encrypted")
    return settings


def prepare_config_state_metadata(
    config: Any,
    *,
    session_key: str,
    connection_key: str,
    commit_mode: str,
    extra_commit_statuses: set[int] | None,
    extra_rollback_statuses: set[int] | None,
    include_shared_fallback: bool = True,
) -> tuple[tuple[str, ...], bool, bool, bool]:
    """Validate status overlap and compute derived config-state flags and tenant receipt keys."""
    validate_commit_rollback_overlap(extra_commit_statuses, extra_rollback_statuses)
    bind_key = getattr(config, "bind_key", None)
    receipt_inputs = (
        (session_key, connection_key, bind_key)
        if isinstance(bind_key, str) and bind_key
        else (session_key, connection_key)
    )
    return (
        build_tenant_receipt_keys(receipt_inputs, include_shared_fallback=include_shared_fallback),
        bool(getattr(config, "is_async", False)),
        should_auto_begin_on_write(config, commit_mode),
        has_tenant_strategy(config),
    )


def ensure_unique_state_keys(
    states: Sequence[Any], *, include_pool_keys: bool = True, error_formatter: Callable[[set[str], list[str]], str]
) -> None:
    """Validate that state keys do not collide within or across registered configurations."""
    all_keys: set[str] = set()
    for state in states:
        candidates = (
            (
                state.connection_key,
                state.pool_key,
                state.session_key,
                state.replica_connection_key,
                state.replica_pool_key,
                state.replica_session_key,
                state.routing_session_key,
            )
            if include_pool_keys
            else (
                state.connection_key,
                state.session_key,
                state.replica_connection_key,
                state.replica_session_key,
                state.routing_session_key,
            )
        )
        keys = [key for key in candidates if key is not None]
        duplicates = all_keys.intersection(keys)
        if duplicates or len(keys) != len(set(keys)):
            raise ImproperConfigurationError(error_formatter(duplicates, keys))
        all_keys.update(keys)


def resolve_plugin_config(states: Sequence[Any], name: Any = None) -> Any:
    """Resolve a registered database configuration by key, unique type, instance, or sole registration.

    Args:
        states: Registered plugin config-state sequence exposing ``config`` and state key attributes.
        name: Optional ``bind_key``, ``session_key``, ``connection_key``, ``pool_key``,
            replica/routing key, unique config class, or config instance.

    Returns:
        The matching database configuration instance.

    Raises:
        KeyError: If no matching configuration exists or ``name`` is ambiguous.
    """
    if name is None:
        if len(states) == 1:
            return states[0].config
        if not states:
            msg = "No database configurations are registered on SQLSpecPlugin."
            raise KeyError(msg)
        msg = "Multiple database configurations are registered on SQLSpecPlugin; specify a key, type, or instance."
        raise KeyError(msg)
    if isinstance(name, str):
        for state in states:
            if getattr(state.config, "bind_key", None) == name:
                return state.config
        for state in states:
            if name in (
                state.session_key,
                state.connection_key,
                getattr(state, "pool_key", None),
                state.replica_session_key,
                state.replica_connection_key,
                getattr(state, "replica_pool_key", None),
                state.routing_session_key,
            ):
                return state.config
        msg = f"No configuration found for key '{name}'."
        raise KeyError(msg)
    if isinstance(name, type):
        matches = [state.config for state in states if type(state.config) is name]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            msg = f"Multiple configurations share type '{name.__name__}'; look up by session_key or bind_key."
            raise KeyError(msg)
        msg = f"No configuration found for type '{name.__name__}'."
        raise KeyError(msg)
    for state in states:
        if state.config is name:
            return state.config
    msg = f"No configuration found for '{name!r}'."
    raise KeyError(msg)


def resolve_plugin_state(
    states: Sequence[Any],
    key: Any,
    *,
    error_type: type[Exception] = ValueError,
    missing_key_template: str = "No configuration found with session_key: {key}",
    missing_type_template: str = "No configuration found with type: {type_name}",
    missing_object_template: str = "No configuration found for: {key!r}",
) -> Any:
    """Resolve a plugin config-state object by session key, secondary key, unique type, or instance.

    Args:
        states: Registered plugin configuration state objects.
        key: Identifier matching ``session_key``, a secondary key, ``bind_key``, a unique
            config type, or a config instance.
        error_type: Exception class raised when lookup fails or is ambiguous.
        missing_key_template: Message format used when a string key does not match.
        missing_type_template: Message format used when a config class does not match.
        missing_object_template: Message format used when a config instance does not match.

    Returns:
        The matching plugin configuration state object.

    Raises:
        error_type: If no unique configuration state matches ``key``.
    """
    if isinstance(key, str):
        for state in states:
            if state.session_key == key:
                return state
        for state in states:
            if key in {
                state.connection_key,
                getattr(state, "pool_key", None),
                state.replica_session_key,
                state.replica_connection_key,
                getattr(state, "replica_pool_key", None),
                state.routing_session_key,
                getattr(state.config, "bind_key", None),
            }:
                return state
        raise error_type(missing_key_template.format(key=key))
    if isinstance(key, type):
        matches = [state for state in states if type(state.config) is key]
        if len(matches) == 1:
            return matches[0]
        if len(matches) > 1:
            msg = f"Multiple configurations share type '{key.__name__}'; specify a session_key or bind_key."
            raise error_type(msg)
        raise error_type(missing_type_template.format(type_name=key.__name__))
    for state in states:
        if state.config is key:
            return state
    raise error_type(missing_object_template.format(key=key))


def uses_request_routing(config: Any) -> bool:
    """Return whether a configuration or state object requires request routing middleware."""
    if not getattr(config, "enable_routing_middleware", True):
        return False
    inner_config = getattr(config, "config", None)
    target_config = inner_config if inner_config is not None else config
    return bool(
        getattr(target_config, "has_replicas", False)
        or getattr(target_config, "supports_read_routing", False)
        or getattr(config, "routing_header", None) is not None
        or getattr(config, "primary_pin_cookie", None) is not None
        or getattr(config, "default_routing_mode", "auto") != "auto"
    )
