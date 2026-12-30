"""Tenant strategy contracts and shared session validation."""

from typing import TYPE_CHECKING

from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.core.tenant.base import (
        AsyncTenantStrategy,
        SyncTenantStrategy,
        TenantLeaseState,
        TenantStrategy,
        TenantStrategyShorthand,
        require_session_pooler,
        validate_session_setting_name,
        validate_tenant_session_baseline,
        with_cause,
    )

__all__ = (
    "AsyncTenantStrategy",
    "SyncTenantStrategy",
    "TenantLeaseState",
    "TenantStrategy",
    "TenantStrategyShorthand",
    "require_session_pooler",
    "validate_session_setting_name",
    "validate_tenant_session_baseline",
    "with_cause",
)

_EXPORTS: dict[str, tuple[str, str]] = {
    "AsyncTenantStrategy": ("sqlspec.core.tenant.base", "AsyncTenantStrategy"),
    "SyncTenantStrategy": ("sqlspec.core.tenant.base", "SyncTenantStrategy"),
    "TenantLeaseState": ("sqlspec.core.tenant.base", "TenantLeaseState"),
    "TenantStrategy": ("sqlspec.core.tenant.base", "TenantStrategy"),
    "TenantStrategyShorthand": ("sqlspec.core.tenant.base", "TenantStrategyShorthand"),
    "require_session_pooler": ("sqlspec.core.tenant.base", "require_session_pooler"),
    "validate_session_setting_name": ("sqlspec.core.tenant.base", "validate_session_setting_name"),
    "validate_tenant_session_baseline": ("sqlspec.core.tenant.base", "validate_tenant_session_baseline"),
    "with_cause": ("sqlspec.core.tenant.base", "with_cause"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
