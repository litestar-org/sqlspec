"""Non-bypass PostgreSQL role and policies for framework tenant acceptance."""

from collections.abc import Iterator
from typing import TYPE_CHECKING, Any
from uuid import uuid4

import psycopg
import pytest
from psycopg.sql import SQL, Identifier, Literal

if TYPE_CHECKING:
    from pytest_databases.types import PostgresServiceProtocol


@pytest.fixture
def tenant_policy_database(postgres_any_service: "PostgresServiceProtocol") -> Iterator[tuple[dict[str, Any], str]]:
    """Provision a unique table protected from the application role by RLS."""
    role_password = postgres_any_service.password or "tenant-test-password"
    credentials: dict[str, Any] = {
        "host": postgres_any_service.host,
        "port": postgres_any_service.port,
        "user": postgres_any_service.user,
        "password": role_password,
        "dbname": postgres_any_service.database,
    }
    suffix = uuid4().hex[:12]
    role, table = "tenant_framework_" + suffix, "tenant_rows_" + suffix
    connect_kwargs: dict[str, Any] = {
        "host": postgres_any_service.host,
        "port": postgres_any_service.port,
        "user": postgres_any_service.user,
        "dbname": postgres_any_service.database,
        "autocommit": True,
    }
    if postgres_any_service.password:
        connect_kwargs["password"] = postgres_any_service.password
    with psycopg.connect(**connect_kwargs) as admin:
        admin.execute(
            SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD {}").format(
                Identifier(role), Literal(role_password)
            )
        )
        try:
            admin.execute(
                SQL("CREATE TABLE {} (tenant_id text NOT NULL, value integer NOT NULL)").format(Identifier(table))
            )
            admin.execute(SQL("INSERT INTO {} VALUES ('a', 1), ('b', 2)").format(Identifier(table)))
            admin.execute(SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(Identifier(table)))
            admin.execute(SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(Identifier(table)))
            admin.execute(
                SQL(
                    "CREATE POLICY tenant_policy ON {} USING (tenant_id = current_setting('app.current_tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.current_tenant_id', true))"
                ).format(Identifier(table))
            )
            admin.execute(SQL("GRANT SELECT, INSERT ON {} TO {}").format(Identifier(table), Identifier(role)))
            yield {**credentials, "user": role}, table
        finally:
            admin.execute(SQL("DROP TABLE IF EXISTS {}").format(Identifier(table)))
            admin.execute(SQL("DROP ROLE {}").format(Identifier(role)))
