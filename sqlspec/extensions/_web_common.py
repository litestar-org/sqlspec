"""Framework-free helpers shared across Starlette, Litestar, Flask, and Sanic extensions."""

from collections.abc import Iterable, Mapping
from typing import Any, Final

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.adapters import resolve_adapter_name

__all__ = (
    "LAZY_BEGIN_ADAPTERS",
    "TENANT_RECEIPT_KEY",
    "build_tenant_receipt_keys",
    "has_tenant_strategy",
    "merge_tenant_payload",
    "should_auto_begin_on_write",
    "should_commit_status",
    "tenant_receipt_key",
    "uses_request_routing",
    "validate_commit_rollback_overlap",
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


def build_tenant_receipt_keys(connection_keys: Iterable[str]) -> tuple[str, ...]:
    """Build ordered tenant receipt lookup keys ending with the shared fallback key."""
    keys: list[str] = []
    seen: set[str] = set()
    for raw_key in connection_keys:
        if not raw_key:
            continue
        receipt_key = tenant_receipt_key(raw_key)
        if receipt_key not in seen:
            seen.add(receipt_key)
            keys.append(receipt_key)
    if TENANT_RECEIPT_KEY not in seen:
        keys.append(TENANT_RECEIPT_KEY)
    return tuple(keys)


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
    return isinstance(features, Mapping) and features.get("tenant_strategy") not in (None, False)


def merge_tenant_payload(base: dict[str, Any], incoming: dict[str, Any]) -> dict[str, Any]:
    """Return a shallow copy of ``base`` merged with overrides from ``incoming``."""
    merged = dict(base)
    merged.update(incoming)
    return merged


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
