"""Shared tenant-isolation contract behavior helpers."""

from collections.abc import Awaitable, Callable
from typing import Any

from sqlspec.utils.tenant import TenantContext


def assert_sync_tenant_context_isolation_contract(
    read_visible_values: Callable[[], list[Any]], tenant_a: str, tenant_b: str
) -> None:
    """Assert sync tenant context scopes isolate reads across tenant boundaries and restore cleanly."""
    prior = TenantContext.get_tenant_id()
    with TenantContext.scope(tenant_a):
        assert TenantContext.get_tenant_id() == tenant_a
        values_a = read_visible_values()
    with TenantContext.scope(tenant_b):
        assert TenantContext.get_tenant_id() == tenant_b
        values_b = read_visible_values()
    assert TenantContext.get_tenant_id() == prior
    assert values_a != values_b


async def assert_async_tenant_context_isolation_contract(
    read_visible_values: Callable[[], Awaitable[list[Any]]], tenant_a: str, tenant_b: str
) -> None:
    """Assert async tenant context scopes isolate reads across tenant boundaries and restore cleanly."""
    prior = TenantContext.get_tenant_id()
    async with TenantContext.scope(tenant_a):
        assert TenantContext.get_tenant_id() == tenant_a
        values_a = await read_visible_values()
    async with TenantContext.scope(tenant_b):
        assert TenantContext.get_tenant_id() == tenant_b
        values_b = await read_visible_values()
    assert TenantContext.get_tenant_id() == prior
    assert values_a != values_b


__all__ = ("assert_async_tenant_context_isolation_contract", "assert_sync_tenant_context_isolation_contract")
