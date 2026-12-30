"""Tenant identities, context scopes, and request extraction helpers."""

from typing import TYPE_CHECKING

from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.utils.tenant._context import (
        MAX_TENANT_ID_BYTES,
        SQLSpecTenantMiddleware,
        TenantBinding,
        TenantContext,
        TenantContextPayload,
        TenantExtractor,
        TenantExtractorValue,
        TenantRequestBinding,
        TenantScope,
        coerce_tenant_payload,
        is_tenant_bypass_route,
        single_membership_tenant_extractor,
        tenant_bypass,
        tenant_context_var,
    )
    from sqlspec.utils.tenant._cursor import resolve_cursor_tenant_identity, tenant_identity_of

__all__ = (
    "MAX_TENANT_ID_BYTES",
    "SQLSpecTenantMiddleware",
    "TenantBinding",
    "TenantContext",
    "TenantContextPayload",
    "TenantExtractor",
    "TenantExtractorValue",
    "TenantRequestBinding",
    "TenantScope",
    "coerce_tenant_payload",
    "is_tenant_bypass_route",
    "resolve_cursor_tenant_identity",
    "single_membership_tenant_extractor",
    "tenant_bypass",
    "tenant_context_var",
    "tenant_identity_of",
)

_CURSOR_EXPORTS = frozenset({"resolve_cursor_tenant_identity", "tenant_identity_of"})
_EXPORTS: dict[str, tuple[str, str]] = {
    name: ("sqlspec.utils.tenant._cursor" if name in _CURSOR_EXPORTS else "sqlspec.utils.tenant._context", name)
    for name in __all__
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
