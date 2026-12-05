"""PostgreSQL container integration tests for pg8000 RLS tenant isolation."""

from typing import TYPE_CHECKING
from uuid import uuid4

import pytest

from sqlspec.adapters.pg8000 import Pg8000Config, Pg8000ConnectionParams
from sqlspec.exceptions import ImproperConfigurationError, TenantContextError
from sqlspec.utils.tenant import TenantContext

if TYPE_CHECKING:
    from collections.abc import Generator

pytestmark = [pytest.mark.postgres, pytest.mark.pg8000, pytest.mark.integration]


@pytest.fixture
def pg8000_rls_env(
    pg8000_connection_config: Pg8000ConnectionParams,
) -> "Generator[tuple[Pg8000Config, Pg8000Config, str], None, None]":
    """Provision a non-superuser role and RLS-protected table using pg8000."""
    suffix = uuid4().hex[:12]
    role = f"pg8000_tenant_{suffix}"
    table = f"pg8000_rls_rows_{suffix}"
    password = str(pg8000_connection_config.get("password", ""))
    escaped_password = password.replace("'", "''")

    admin_config = Pg8000Config(connection_config={**dict(pg8000_connection_config), "autocommit": True})
    tenant_conn_params = dict(pg8000_connection_config)
    tenant_conn_params["user"] = role
    tenant_conn_params["max_size"] = 1
    tenant_config = Pg8000Config(connection_config=tenant_conn_params, driver_features={"tenant_strategy": "rls"})
    plain_role_config = Pg8000Config(connection_config=tenant_conn_params)

    with admin_config.provide_session() as admin:
        admin.execute(f"CREATE ROLE {role} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD '{escaped_password}'")
    try:
        with admin_config.provide_session() as admin:
            admin.execute(f"CREATE TABLE {table} (tenant_id TEXT NOT NULL, value INTEGER NOT NULL)")
            admin.execute(f"INSERT INTO {table} VALUES ('tenant_a', 10), ('tenant_b', 20)")
            admin.execute(f"ALTER TABLE {table} ENABLE ROW LEVEL SECURITY")
            admin.execute(f"ALTER TABLE {table} FORCE ROW LEVEL SECURITY")
            admin.execute(
                f"CREATE POLICY {role}_policy ON {table} "
                "USING (tenant_id = current_setting('app.current_tenant_id', true)) "
                "WITH CHECK (tenant_id = current_setting('app.current_tenant_id', true))"
            )
            admin.execute(f"GRANT SELECT, INSERT ON {table} TO {role}")
        yield tenant_config, plain_role_config, table
    finally:
        tenant_config.close_pool()
        plain_role_config.close_pool()
        with admin_config.provide_session() as admin:
            admin.execute(f"DROP TABLE IF EXISTS {table}")
            admin.execute(f"DROP ROLE IF EXISTS {role}")
        admin_config.close_pool()


def test_rls_isolates_tenants_across_reused_pooled_connection(
    pg8000_rls_env: "tuple[Pg8000Config, Pg8000Config, str]",
) -> None:
    """Verify tenant A and tenant B see only their own rows on the same pooled connection."""
    tenant_config, _, table = pg8000_rls_env

    with TenantContext.scope("tenant_a"), tenant_config.provide_session() as session:
        rows_a = session.select(f"SELECT tenant_id, value FROM {table} ORDER BY value")

    with TenantContext.scope("tenant_b"), tenant_config.provide_session() as session:
        rows_b = session.select(f"SELECT tenant_id, value FROM {table} ORDER BY value")

    assert rows_a == [{"tenant_id": "tenant_a", "value": 10}]
    assert rows_b == [{"tenant_id": "tenant_b", "value": 20}]


def test_missing_tenant_scope_raises_before_query(pg8000_rls_env: "tuple[Pg8000Config, Pg8000Config, str]") -> None:
    """Verify provide_session raises TenantContextError when no TenantContext is active."""
    tenant_config, _, _ = pg8000_rls_env

    with pytest.raises(TenantContextError):
        with tenant_config.provide_session():
            pass


def test_guc_restores_baseline_on_session_exit(pg8000_rls_env: "tuple[Pg8000Config, Pg8000Config, str]") -> None:
    """Verify app.current_tenant_id resets after lease release without leaking to subsequent reads."""
    tenant_config, _, _ = pg8000_rls_env

    with TenantContext.scope("tenant_a"), tenant_config.provide_session() as session:
        active_value = session.select_value("SELECT current_setting('app.current_tenant_id', true)")
        assert active_value == "tenant_a"

    with TenantContext.scope("tenant_b"), tenant_config.provide_session() as session:
        next_value = session.select_value("SELECT current_setting('app.current_tenant_id', true)")
        assert next_value == "tenant_b"


def test_standalone_create_connection_rejected_with_tenant_strategy(
    pg8000_rls_env: "tuple[Pg8000Config, Pg8000Config, str]",
) -> None:
    """Verify create_connection raises ImproperConfigurationError when tenant isolation is active."""
    tenant_config, _, _ = pg8000_rls_env

    with pytest.raises(ImproperConfigurationError):
        tenant_config.create_connection()
