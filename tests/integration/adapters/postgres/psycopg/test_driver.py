"""Integration tests for psycopg driver implementation."""

from collections.abc import AsyncGenerator, Generator
from pathlib import Path
from typing import Any, cast

import pytest
from psycopg.types.json import Json, Jsonb
from pytest_databases.docker.postgres import PostgresService

from sqlspec import SQLFileLoader, SQLResult, StatementStack
from sqlspec.adapters.psycopg import PsycopgAsyncConfig, PsycopgSyncConfig, PsycopgSyncDriver

pytestmark = pytest.mark.xdist_group("postgres")


@pytest.fixture
def psycopg_session(psycopg_sync_config: "PsycopgSyncConfig") -> "Generator[PsycopgSyncDriver, None, None]":
    """Create a psycopg session with test table."""

    with psycopg_sync_config.provide_session() as session:
        session.execute_script("DROP TABLE IF EXISTS test_table_psycopg_sync")
        session.execute_script(
            """
                CREATE TABLE IF NOT EXISTS test_table_psycopg_sync (
                    id SERIAL PRIMARY KEY,
                    name TEXT NOT NULL,
                    value INTEGER DEFAULT 0,
                    created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
                )
            """
        )

        session.commit()
        session.begin()
        yield session

        try:
            session.rollback()
        except Exception:
            pass

        try:
            session.execute_script("DROP TABLE IF EXISTS test_table_psycopg_sync")
        except Exception:
            try:
                session.connection.rollback()
            except Exception:
                pass

        try:
            session.execute_script("DROP TABLE IF EXISTS test_table_psycopg_sync")
        except Exception:
            pass


async def test_psycopg_async_connection(psycopg_async_config: "PsycopgAsyncConfig") -> None:
    """Test async connection components."""
    standalone = await psycopg_async_config.create_connection()
    async with standalone as conn:
        assert conn is not None
        async with conn.cursor() as cur:
            await cur.execute("SELECT 1 AS id")
            result = cast("tuple[Any, ...]", await cur.fetchone())
            assert result[0] == 1
    assert standalone.closed

    async with psycopg_async_config.provide_connection() as conn:
        assert conn is not None
        async with conn.cursor() as cur:
            await cur.execute("SELECT 1 AS value")
            result = cast("tuple[Any, ...]", await cur.fetchone())
            assert result[0] == 1


def test_psycopg_sync_connection(postgres_service: "PostgresService") -> None:
    """Test sync connection components."""
    conninfo = (
        f"host={postgres_service.host} port={postgres_service.port} user={postgres_service.user} "
        f"password={postgres_service.password} dbname={postgres_service.database}"
    )
    sync_config = PsycopgSyncConfig(connection_config={"conninfo": conninfo})
    try:
        standalone = sync_config.create_connection()
        with standalone as conn:
            assert conn is not None
            with conn.cursor() as cur:
                cur.execute("SELECT 1 as id")
                result = cast("tuple[Any, ...]", cur.fetchone())
                assert result[0] == 1
        assert standalone.closed
    finally:
        sync_config.close_pool()

    another_config = PsycopgSyncConfig(
        connection_config={
            "conninfo": f"postgres://{postgres_service.user}:{postgres_service.password}@"
            f"{postgres_service.host}:{postgres_service.port}/{postgres_service.database}",
            "min_size": 1,
            "max_size": 5,
        }
    )
    try:
        with another_config.provide_connection() as conn:
            assert conn is not None
            with conn.cursor() as cur:
                cur.execute("SELECT 1 AS id")
                result = cast("tuple[Any, ...]", cur.fetchone())
                assert result[0] == 1
    finally:
        another_config.close_pool()


def test_psycopg_prepare_threshold_routes_to_pooled_connection(postgres_service: "PostgresService") -> None:
    """Connection prepare_threshold should control server-side prepared statements."""
    conninfo = (
        f"postgres://{postgres_service.user}:{postgres_service.password}@"
        f"{postgres_service.host}:{postgres_service.port}/{postgres_service.database}"
    )
    query = "SELECT %s::int AS value"

    def prepared_statement_count(prepare_threshold: int | None) -> int:
        config = PsycopgSyncConfig(
            connection_config={
                "conninfo": conninfo,
                "min_size": 1,
                "max_size": 1,
                "prepare_threshold": prepare_threshold,
            }
        )
        try:
            with config.provide_connection() as conn:
                with conn.cursor() as cur:
                    cur.execute("DEALLOCATE ALL", prepare=False)
                    cur.execute(query, (1,))
                    cur.fetchone()
                    cur.execute("SELECT COUNT(*) FROM pg_prepared_statements", prepare=False)
                    row = cast("tuple[int]", cur.fetchone())
                    return row[0]
        finally:
            config.close_pool()

    assert prepared_statement_count(0) >= 1
    assert prepared_statement_count(None) == 0


def test_psycopg_statement_stack_continue_on_error(psycopg_session: "PsycopgSyncDriver") -> None:
    """Pipeline execution should continue when instructed to handle errors."""

    psycopg_session.execute("DELETE FROM test_table_psycopg_sync")
    psycopg_session.commit()

    stack = (
        StatementStack()
        .push_execute(
            "INSERT INTO test_table_psycopg_sync (id, name, value) VALUES (%s, %s, %s)", (1, "sync-initial", 10)
        )
        .push_execute(  # duplicate PK triggers error
            "INSERT INTO test_table_psycopg_sync (id, name, value) VALUES (%s, %s, %s)", (1, "sync-duplicate", 20)
        )
        .push_execute(
            "INSERT INTO test_table_psycopg_sync (id, name, value) VALUES (%s, %s, %s)", (2, "sync-success-final", 30)
        )
    )

    results = psycopg_session.execute_stack(stack, continue_on_error=True)

    assert len(results) == 3
    assert results[1].error is not None
    assert results[0].error is None
    assert results[2].error is None

    verify = psycopg_session.execute("SELECT COUNT(*) AS total FROM test_table_psycopg_sync")
    assert verify.data is not None
    assert verify.get_data()[0]["total"] == 2


def test_psycopg_statement_stack_fail_fast_reports_operation_index(psycopg_session: "PsycopgSyncDriver") -> None:
    """Native pipeline fail-fast must surface StackExecutionError carrying the failing op index."""
    from sqlspec.exceptions import StackExecutionError

    psycopg_session.execute("DELETE FROM test_table_psycopg_sync")

    stack = (
        StatementStack()
        .push_execute("INSERT INTO test_table_psycopg_sync (id, name, value) VALUES (%s, %s, %s)", (1, "first", 10))
        .push_execute("INSERT INTO test_table_psycopg_sync (id, name, value) VALUES (%s, %s, %s)", (1, "dup", 20))
        .push_execute("INSERT INTO test_table_psycopg_sync (id, name, value) VALUES (%s, %s, %s)", (2, "third", 30))
    )

    with pytest.raises(StackExecutionError) as excinfo:
        psycopg_session.execute_stack(stack)

    assert excinfo.value.operation_index == 1


def test_psycopg_postgresql_specific_features(psycopg_session: "PsycopgSyncDriver") -> None:
    """Test PostgreSQL-specific features with psycopg."""

    returning_result = psycopg_session.execute(
        "INSERT INTO test_table_psycopg_sync (name, value) VALUES (%s, %s) RETURNING id, name", "returning_test", 999
    )
    assert isinstance(returning_result, SQLResult)
    assert returning_result.data is not None
    assert len(returning_result.data) == 1
    assert returning_result.get_data()[0]["name"] == "returning_test"

    psycopg_session.execute_many(
        "INSERT INTO test_table_psycopg_sync (name, value) VALUES (%s, %s)",
        [("window1", 10), ("window2", 20), ("window3", 30)],
    )

    window_result = psycopg_session.execute("""
        SELECT
            name,
            value,
            ROW_NUMBER() OVER (ORDER BY value) as row_num,
            LAG(value) OVER (ORDER BY value) as prev_value
        FROM test_table_psycopg_sync
        WHERE name LIKE 'window%'
        ORDER BY value
    """)
    assert isinstance(window_result, SQLResult)
    assert window_result.data is not None
    assert len(window_result.data) == 3
    assert window_result.get_data()[0]["row_num"] == 1
    assert window_result.get_data()[0]["prev_value"] is None


def test_psycopg_json_operations(psycopg_session: "PsycopgSyncDriver") -> None:
    """Test PostgreSQL JSON operations with psycopg."""

    psycopg_session.execute_script("""
        CREATE TABLE IF NOT EXISTS json_test_psycopg_sync (
            id SERIAL PRIMARY KEY,
            data JSONB
        );
        DELETE FROM json_test_psycopg_sync;
    """)

    json_data = {"name": "test", "age": 30, "tags": ["postgres", "json"]}
    psycopg_session.execute("INSERT INTO json_test_psycopg_sync (data) VALUES (%s)", (json_data,))

    json_result = psycopg_session.execute(
        "SELECT data->>'name' as name, data->>'age' as age FROM json_test_psycopg_sync"
    )
    assert isinstance(json_result, SQLResult)
    assert json_result.data is not None
    assert json_result.get_data()[0]["name"] == "test"
    assert json_result.get_data()[0]["age"] == "30"

    psycopg_session.execute_script("DROP TABLE json_test_psycopg_sync")


@pytest.mark.integration
def test_extensions_not_enabled_on_standard_postgres(psycopg_sync_config: "PsycopgSyncConfig") -> None:
    """Verify pgvector and paradedb extensions are not detected on standard postgres.

    Standard PostgreSQL does not have the 'vector' or 'pg_search' extensions installed,
    so the driver should detect this and keep the default 'postgres' dialect.
    """
    with psycopg_sync_config.provide_session() as session:
        session.execute("SELECT 1")

    assert psycopg_sync_config._pgvector_available is False  # pyright: ignore[reportPrivateUsage]
    assert psycopg_sync_config._paradedb_available is False  # pyright: ignore[reportPrivateUsage]
    assert psycopg_sync_config.statement_config.dialect == "postgres"


def test_percent_escapes_and_modulo_with_bound_values(psycopg_session: PsycopgSyncDriver) -> None:
    for value in range(3):
        assert psycopg_session.select_one("SELECT '50%%' AS label, 5 %% 2 AS remainder, %s AS value", value) == {
            "label": "50%",
            "remainder": 1,
            "value": value,
        }
        assert psycopg_session.select_one(
            "SELECT '50%' AS label, 5 % 2 AS remainder, :value AS value", value=value
        ) == {"label": "50%", "remainder": 1, "value": value}


async def test_async_percent_escapes_with_bound_values(psycopg_async_config: PsycopgAsyncConfig) -> None:
    async with psycopg_async_config.provide_session() as session:
        for value in range(3):
            assert await session.select_one("SELECT '50%%' AS label, 5 %% 2 AS remainder, %s AS value", value) == {
                "label": "50%",
                "remainder": 1,
                "value": value,
            }


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("autocommit", [False, True])
async def test_tenant_rls_reuse_and_transaction_ownership(
    postgres_service: "PostgresService", asynchronous: bool, autocommit: bool
) -> None:
    """Both psycopg modes preserve tenant identity across native transactions."""
    import inspect
    from contextlib import asynccontextmanager
    from uuid import uuid4

    import psycopg
    from psycopg.rows import dict_row
    from psycopg.sql import SQL, Identifier, Literal

    from sqlspec.exceptions import SQLSpecError, TenantCleanupError, TenantContextError
    from sqlspec.utils.tenant import TenantContext

    credentials = {
        "host": postgres_service.host,
        "port": postgres_service.port,
        "user": postgres_service.user,
        "password": postgres_service.password,
        "dbname": postgres_service.database,
    }
    role = "sqlspec_tenant_" + uuid4().hex[:12]
    table = "sqlspec_tenant_rows_" + uuid4().hex[:12]
    admin = psycopg.connect(
        host=postgres_service.host,
        port=postgres_service.port,
        user=postgres_service.user,
        password=postgres_service.password,
        dbname=postgres_service.database,
        autocommit=True,
    )
    admin.execute(
        SQL("CREATE ROLE {} LOGIN NOSUPERUSER NOBYPASSRLS PASSWORD {}").format(
            Identifier(role), Literal("sqlspec-tenant-test")
        )
    )
    admin.execute(SQL("CREATE TABLE {} (tenant_id text NOT NULL, value integer NOT NULL)").format(Identifier(table)))
    admin.execute(SQL("ALTER TABLE {} ENABLE ROW LEVEL SECURITY").format(Identifier(table)))
    admin.execute(SQL("ALTER TABLE {} FORCE ROW LEVEL SECURITY").format(Identifier(table)))
    admin.execute(
        SQL(
            "CREATE POLICY tenant_policy ON {} USING (tenant_id = current_setting('app.current_tenant_id', true)) WITH CHECK (tenant_id = current_setting('app.current_tenant_id', true))"
        ).format(Identifier(table))
    )
    admin.execute(SQL("GRANT SELECT, INSERT ON {} TO {}").format(Identifier(table), Identifier(role)))
    config_type = PsycopgAsyncConfig if asynchronous else PsycopgSyncConfig
    config = config_type(
        connection_config={
            **credentials,
            "user": role,
            "password": "sqlspec-tenant-test",
            "min_size": 1,
            "max_size": 1,
            "autocommit": autocommit,
            "row_factory": dict_row,
        },
        driver_features={"tenant_strategy": "rls"},
    )

    async def invoke(call: Any, *args: Any) -> Any:
        value = call(*args)
        return await value if inspect.isawaitable(value) else value

    @asynccontextmanager
    async def session_scope() -> AsyncGenerator[Any, None]:
        if asynchronous:
            async with cast("PsycopgAsyncConfig", config).provide_session() as session:
                yield session
        else:
            with cast("PsycopgSyncConfig", config).provide_session() as session:
                yield session

    quoted_table = Identifier(table).as_string(admin)
    try:
        first_pid = 0
        for tenant, value in [("a", 1), ("b", 2)]:
            with TenantContext.scope(tenant):
                async with session_scope() as session:
                    pid = await invoke(session.select_value, "SELECT pg_backend_pid()")
                    assert pid == first_pid if first_pid else pid > 0
                    first_pid = pid
                    await invoke(session.execute, f"INSERT INTO {quoted_table} VALUES (%s, %s)", (tenant, value))
                    await invoke(session.commit)
                    assert (
                        await invoke(session.select_value, "SELECT current_setting('app.current_tenant_id', true)")
                        == tenant
                    )
                    assert await invoke(session.select_value, f"SELECT value FROM {quoted_table}") == value
        with TenantContext.scope("a"):
            async with session_scope() as session:
                with pytest.raises(SQLSpecError):
                    await invoke(session.execute, f"INSERT INTO {quoted_table} VALUES (%s, %s)", ("b", 3))
                await invoke(session.rollback)
                assert await invoke(session.select_value, f"SELECT value FROM {quoted_table}") == 1
        with pytest.raises(TenantContextError):
            async with session_scope():
                pass
        with TenantContext.scope("a"):
            async with session_scope() as session:
                await invoke(session.begin)
                await invoke(session.execute, f"INSERT INTO {quoted_table} VALUES (%s, %s)", ("a", 99))
        with TenantContext.scope("a"):
            async with session_scope() as session:
                assert await invoke(session.select_value, f"SELECT count(*) FROM {quoted_table}") == 1
                assert await invoke(session.select_value, "SELECT pg_backend_pid()") == first_pid
        strategy = config.driver_features["tenant_strategy"]

        class FailingSyncStrategy:
            def checkout(self, connection: Any, payload: Any) -> Any:
                return strategy.checkout(connection, payload)

            def checkin(self, connection: Any, state: Any) -> None:
                raise TenantCleanupError("injected restore failure")

        class FailingAsyncStrategy:
            async def checkout(self, connection: Any, payload: Any) -> Any:
                return await strategy.checkout(connection, payload)

            async def checkin(self, connection: Any, state: Any) -> None:
                raise TenantCleanupError("injected restore failure")

        config.driver_features["tenant_strategy"] = FailingAsyncStrategy() if asynchronous else FailingSyncStrategy()
        with TenantContext.scope("a"), pytest.raises(TenantCleanupError):
            async with session_scope():
                pass
        config.driver_features["tenant_strategy"] = strategy
        with TenantContext.scope("b"):
            async with session_scope() as session:
                assert await invoke(session.select_value, "SELECT pg_backend_pid()") != first_pid
                assert await invoke(session.select_value, f"SELECT value FROM {quoted_table}") == 2
    finally:
        await invoke(config.close_pool)
        admin.execute(SQL("DROP TABLE IF EXISTS {}").format(Identifier(table)))
        admin.execute(SQL("DROP ROLE {}").format(Identifier(role)))
        admin.close()


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ([], []),
        ((), []),
        ([1, 2], [1, 2]),
        ({"a": 1}, {"a": 1}),
        (True, True),
        ('{"raw": 1}', {"raw": 1}),
        (None, None),
    ],
    ids=["empty_list", "empty_tuple", "int_list", "dict", "bool", "raw_json_str", "none"],
)
def test_psycopg_declared_jsonb_parameter_and_recordset(
    psycopg_sync_config: "PsycopgSyncConfig", tmp_path: Path, value: Any, expected: Any
) -> None:
    """Declared jsonb parameters bind empty lists, tuples, wrappers, and raw JSON strings against Postgres."""
    sql_file = tmp_path / "jsonb_probe.sql"
    sql_file.write_text(
        "-- name: echo-jsonb\n"
        "-- param: arg jsonb?\n"
        "SELECT :arg::jsonb AS val;\n\n"
        "-- name: echo-json\n"
        "-- param: arg json?\n"
        "SELECT :arg::json AS val;\n\n"
        "-- name: recordset-jsonb\n"
        "-- param: arg jsonb\n"
        "SELECT count(*) AS n FROM jsonb_to_recordset(:arg) AS x(id int);\n",
        encoding="utf-8",
    )
    loader = SQLFileLoader()
    loader.load_sql(sql_file)
    with psycopg_sync_config.provide_session() as session:
        assert session.select_value(loader.get_sql("echo-jsonb"), arg=value) == expected
        if value == []:
            assert session.select_value(loader.get_sql("echo-jsonb"), arg=Jsonb([])) == []
            assert session.select_value(loader.get_sql("echo-jsonb"), arg=Jsonb(())) == []
            assert session.select_value(loader.get_sql("echo-jsonb"), arg=Jsonb(None)) is None
            assert session.select_value(loader.get_sql("echo-json"), arg=Json([])) == []
            assert session.select_value(loader.get_sql("recordset-jsonb"), arg=[]) == 0
            assert session.select_value(loader.get_sql("recordset-jsonb"), arg=[{"id": 1}, {"id": 2}]) == 2
