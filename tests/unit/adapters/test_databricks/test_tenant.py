"""Databricks catalog/schema tenant isolation and fail-closed pool lease tests."""

import re
from typing import Any, Literal, get_args

import pytest

from sqlspec.adapters.databricks.tenant import (
    DEFAULT_DATABRICKS_TENANT_MODE,
    DatabricksCatalogSchemaStrategy,
    DatabricksTenantLease,
    validate_databricks_tenant_identifier,
)
from sqlspec.core.tenant import TenantLeaseState, TenantStrategyShorthand
from sqlspec.exceptions import ImproperConfigurationError, TenantCleanupError, TenantContextError
from sqlspec.utils.tenant import TenantContext, TenantContextPayload

_USE_CATALOG_PATTERN = re.compile(r"^USE CATALOG `((?:[^`]|``)+)`$")
_USE_SCHEMA_PATTERN = re.compile(r"^USE SCHEMA `((?:[^`]|``)+)`$")


class _ScopeCursor:
    """Fake Databricks cursor modeling current_catalog(), current_schema(), and USE statements."""

    def __init__(self, connection: "_ScopeConnection") -> None:
        self.connection = connection
        self._row: Any = None

    def execute(self, sql: str) -> None:
        connection = self.connection
        connection.statements.append(sql)
        if connection.fail_on_statement is not None and sql.startswith(connection.fail_on_statement):
            msg = f"driver error on {sql}"
            raise RuntimeError(msg)
        if sql == "SELECT current_catalog(), current_schema()":
            if connection.override_scope_row is not None:
                self._row = connection.override_scope_row
            else:
                self._row = (connection.reported_catalog, connection.reported_schema)
            return
        catalog_match = _USE_CATALOG_PATTERN.fullmatch(sql)
        if catalog_match is not None:
            new_catalog = catalog_match.group(1).replace("``", "`")
            connection.catalog = new_catalog
            if not connection.corrupt_catalog:
                connection.reported_catalog = new_catalog
            return
        schema_match = _USE_SCHEMA_PATTERN.fullmatch(sql)
        if schema_match is not None:
            new_schema = schema_match.group(1).replace("``", "`")
            connection.schema = new_schema
            if not connection.corrupt_schema:
                connection.reported_schema = new_schema
            return
        msg = f"Unexpected SQL statement: {sql}"
        raise AssertionError(msg)

    def fetchone(self) -> Any:
        row, self._row = self._row, None
        return row

    def close(self) -> None:
        self.connection.cursor_closes += 1


class _ScopeConnection:
    """Fake Databricks connection tracking catalog/schema state and rollbacks."""

    def __init__(self, catalog: str = "hive_metastore", schema: str = "default") -> None:
        self.catalog = catalog
        self.schema = schema
        self.reported_catalog = catalog
        self.reported_schema = schema
        self.statements: list[str] = []
        self.events: list[str] = []
        self.cursor_closes = 0
        self.fail_on_statement: str | None = None
        self.corrupt_catalog = False
        self.corrupt_schema = False
        self.override_scope_row: Any = None
        self.fail_rollback = False

    def cursor(self) -> _ScopeCursor:
        return _ScopeCursor(self)

    def rollback(self) -> None:
        self.events.append("rollback")
        if self.fail_rollback:
            msg = "rollback failed"
            raise RuntimeError(msg)


class _FakePool:
    """Fake bounded pool recording acquire and release(connection, discard=...) calls."""

    def __init__(self, connection: _ScopeConnection) -> None:
        self.connection = connection
        self.acquires = 0
        self.releases: list[tuple[_ScopeConnection, bool]] = []

    def acquire(self) -> _ScopeConnection:
        self.acquires += 1
        return self.connection

    def release(self, connection: _ScopeConnection, *, discard: bool = False) -> None:
        self.releases.append((connection, discard))


class _FakeConfig:
    """Minimal config stub exposing provide_pool() and connection_config."""

    def __init__(self, pool: _FakePool, connection_config: dict[str, Any] | None = None) -> None:
        self._pool = pool
        self.connection_config = {} if connection_config is None else connection_config

    def provide_pool(self) -> _FakePool:
        return self._pool


def test_catalog_schema_registered_in_tenant_strategy_shorthand() -> None:
    literal_union = get_args(TenantStrategyShorthand)[0]
    assert "catalog_schema" in get_args(literal_union)
    assert DEFAULT_DATABRICKS_TENANT_MODE == "schema"


@pytest.mark.parametrize(
    "name",
    [
        "",
        "   ",
        "1bad",
        "tenant-a",
        "a`b",
        "main.a",
        "main.a.b",
        "a\x00b",
        "acme; DROP TABLE x",
        "x" * 256,
        None,
        7,
        True,
    ],
)
def test_validate_databricks_tenant_identifier_rejects_invalid_values(name: Any) -> None:
    with pytest.raises(ImproperConfigurationError):
        validate_databricks_tenant_identifier(name)


@pytest.mark.parametrize(("raw", "expected"), [("Tenant_A", "tenant_a"), ("_A1", "_a1"), ("A" * 255, "a" * 255)])
def test_validate_databricks_tenant_identifier_folds_case(raw: str, expected: str) -> None:
    assert validate_databricks_tenant_identifier(raw) == expected


@pytest.mark.parametrize(
    "kwargs",
    [
        {"mode": "invalid"},
        {"mode": 123},
        {"catalog": "1bad"},
        {"catalog": "bad-cat"},
        {"catalog_variable": ""},
        {"catalog_variable": "   "},
        {"catalog_variable": 5},
        {"schema_variable": ""},
        {"schema_variable": "a\x00b"},
        {"catalog_prefix": "1bad_"},
        {"catalog_prefix": "bad-prefix_"},
        {"catalog_prefix": 42},
        {"schema_prefix": "bad.prefix_"},
        {"schema_prefix": "a`b"},
    ],
)
def test_strategy_init_rejects_invalid_configuration(kwargs: dict[str, Any]) -> None:
    with pytest.raises(ImproperConfigurationError):
        DatabricksCatalogSchemaStrategy(**kwargs)


@pytest.mark.parametrize(
    ("strategy_kwargs", "payload", "expected_statements", "expected_catalog", "expected_schema"),
    [
        (
            {},
            TenantContextPayload("Tenant_A"),
            [
                "SELECT current_catalog(), current_schema()",
                "USE SCHEMA `tenant_a`",
                "SELECT current_catalog(), current_schema()",
            ],
            "hive_metastore",
            "tenant_a",
        ),
        (
            {"mode": "schema", "catalog": "Main_Cat", "schema_prefix": "tenant_"},
            TenantContextPayload("Acme"),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `main_cat`",
                "USE SCHEMA `tenant_acme`",
                "SELECT current_catalog(), current_schema()",
            ],
            "main_cat",
            "tenant_acme",
        ),
        (
            {"mode": "schema"},
            TenantContextPayload("main.tenant_a"),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `main`",
                "USE SCHEMA `tenant_a`",
                "SELECT current_catalog(), current_schema()",
            ],
            "main",
            "tenant_a",
        ),
        (
            {"mode": "schema"},
            TenantContextPayload("tenant_a", {"catalog": "analytics"}),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `analytics`",
                "USE SCHEMA `tenant_a`",
                "SELECT current_catalog(), current_schema()",
            ],
            "analytics",
            "tenant_a",
        ),
        (
            {"mode": "schema", "catalog_variable": "org_cat", "schema_variable": "org_sch"},
            TenantContextPayload("ignored", {"org_cat": "Prod", "org_sch": "Sales"}),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `prod`",
                "USE SCHEMA `sales`",
                "SELECT current_catalog(), current_schema()",
            ],
            "prod",
            "sales",
        ),
        (
            {"mode": "catalog", "catalog_prefix": "cat_"},
            TenantContextPayload("Acme"),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `cat_acme`",
                "SELECT current_catalog(), current_schema()",
            ],
            "cat_acme",
            "default",
        ),
        (
            {"mode": "catalog", "catalog_variable": "tenant_cat", "schema_variable": "tenant_sch"},
            TenantContextPayload("ignored", {"tenant_cat": "Prod_Cat", "tenant_sch": "Reporting"}),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `prod_cat`",
                "USE SCHEMA `reporting`",
                "SELECT current_catalog(), current_schema()",
            ],
            "prod_cat",
            "reporting",
        ),
        (
            {"mode": "catalog_schema"},
            TenantContextPayload("Main.Tenant_A"),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `main`",
                "USE SCHEMA `tenant_a`",
                "SELECT current_catalog(), current_schema()",
            ],
            "main",
            "tenant_a",
        ),
        (
            {"mode": "catalog_schema", "catalog": "Main", "schema_prefix": "t_"},
            TenantContextPayload("12345"),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `main`",
                "USE SCHEMA `t_12345`",
                "SELECT current_catalog(), current_schema()",
            ],
            "main",
            "t_12345",
        ),
        (
            {"mode": "catalog_schema"},
            TenantContextPayload("tenant_b", {"catalog": "warehouse"}),
            [
                "SELECT current_catalog(), current_schema()",
                "USE CATALOG `warehouse`",
                "USE SCHEMA `tenant_b`",
                "SELECT current_catalog(), current_schema()",
            ],
            "warehouse",
            "tenant_b",
        ),
    ],
)
def test_checkout_switches_scope_and_captures_baseline(
    strategy_kwargs: dict[str, Any],
    payload: TenantContextPayload,
    expected_statements: list[str],
    expected_catalog: str,
    expected_schema: str,
) -> None:
    connection = _ScopeConnection(catalog="hive_metastore", schema="default")
    strategy = DatabricksCatalogSchemaStrategy(**strategy_kwargs)

    state = strategy.checkout(connection, payload)

    assert state.payload is payload
    assert dict(state.baseline) == {"catalog": "hive_metastore", "schema": "default"}
    assert connection.statements == expected_statements
    assert connection.catalog == expected_catalog
    assert connection.schema == expected_schema
    assert connection.cursor_closes == 1


@pytest.mark.parametrize(
    ("strategy_kwargs", "payload"),
    [
        ({}, TenantContextPayload("acme", {"region": "west"})),
        ({"mode": "schema", "catalog_variable": "org_cat"}, TenantContextPayload("acme", {"catalog": "main"})),
        ({"mode": "catalog"}, TenantContextPayload("acme", {"catalog": "main"})),
        ({"mode": "catalog_schema"}, TenantContextPayload("acme")),
        ({"mode": "catalog_schema"}, TenantContextPayload("main.")),
        ({"mode": "catalog_schema"}, TenantContextPayload(".tenant_a")),
        ({"mode": "catalog_schema", "catalog_prefix": "cat_"}, TenantContextPayload(".tenant_a")),
        ({"mode": "catalog_schema", "catalog_prefix": "cat_"}, TenantContextPayload("tenant_a", {"catalog": ""})),
        ({"mode": "schema", "schema_prefix": "t_"}, TenantContextPayload("main.tenant_a")),
        ({"mode": "schema"}, TenantContextPayload("acme; DROP TABLE x")),
        ({"mode": "schema"}, TenantContextPayload("a`b")),
        ({"mode": "schema"}, TenantContextPayload("main.a.b")),
        ({"mode": "schema"}, TenantContextPayload("1bad")),
        ({"mode": "catalog"}, TenantContextPayload("acme; DROP TABLE x")),
        ({"mode": "catalog_schema"}, TenantContextPayload("main.a.b")),
        ({"mode": "schema"}, TenantContextPayload("acme", {"catalog": "bad;cat"})),
    ],
)
def test_checkout_rejects_invalid_payloads_before_executing_sql(
    strategy_kwargs: dict[str, Any], payload: TenantContextPayload
) -> None:
    connection = _ScopeConnection()
    strategy = DatabricksCatalogSchemaStrategy(**strategy_kwargs)

    with pytest.raises(TenantContextError):
        strategy.checkout(connection, payload)

    assert connection.statements == []
    assert connection.cursor_closes == 0


@pytest.mark.parametrize(
    ("mode", "failure_kind"),
    [
        ("catalog_schema", "corrupt_catalog"),
        ("catalog_schema", "corrupt_schema"),
        ("schema", "fail_use_schema"),
        ("catalog_schema", "fail_use_catalog"),
        ("schema", "bad_baseline_row"),
    ],
)
def test_checkout_fails_closed_on_sql_or_verification_errors(
    mode: Literal["schema", "catalog", "catalog_schema"], failure_kind: str
) -> None:
    connection = _ScopeConnection(catalog="main", schema="default")
    if failure_kind == "corrupt_catalog":
        connection.corrupt_catalog = True
    elif failure_kind == "corrupt_schema":
        connection.corrupt_schema = True
    elif failure_kind == "fail_use_schema":
        connection.fail_on_statement = "USE SCHEMA"
    elif failure_kind == "fail_use_catalog":
        connection.fail_on_statement = "USE CATALOG"
    elif failure_kind == "bad_baseline_row":
        connection.override_scope_row = ("", "default")

    payload = (
        TenantContextPayload("analytics.tenant_a") if mode == "catalog_schema" else TenantContextPayload("tenant_a")
    )
    strategy = DatabricksCatalogSchemaStrategy(mode=mode)

    with pytest.raises(TenantContextError) as caught:
        strategy.checkout(connection, payload)

    if failure_kind in {"fail_use_schema", "fail_use_catalog"}:
        assert isinstance(caught.value.__cause__, RuntimeError)
    assert connection.cursor_closes == 1


def test_checkin_is_noop_when_baseline_empty() -> None:
    connection = _ScopeConnection()
    strategy = DatabricksCatalogSchemaStrategy()

    strategy.checkin(connection, TenantLeaseState(TenantContextPayload("tenant_a"), {}))

    assert connection.statements == []
    assert connection.cursor_closes == 0


@pytest.mark.parametrize(
    ("prior_catalog", "prior_schema", "expected_cat_sql", "expected_sch_sql"),
    [
        ("adb-12345", "prod-analytics", "USE CATALOG `adb-12345`", "USE SCHEMA `prod-analytics`"),
        ("Main", "Default", "USE CATALOG `Main`", "USE SCHEMA `Default`"),
        ("cat`1", "sch`2", "USE CATALOG `cat``1`", "USE SCHEMA `sch``2`"),
    ],
)
def test_checkin_restores_and_verifies_escaped_baseline(
    prior_catalog: str, prior_schema: str, expected_cat_sql: str, expected_sch_sql: str
) -> None:
    connection = _ScopeConnection(catalog=prior_catalog, schema=prior_schema)
    strategy = DatabricksCatalogSchemaStrategy(mode="catalog_schema")
    state = strategy.checkout(connection, TenantContextPayload("tenant_cat.tenant_sch"))
    connection.statements.clear()

    strategy.checkin(connection, state)

    assert connection.statements == [expected_cat_sql, expected_sch_sql, "SELECT current_catalog(), current_schema()"]
    assert connection.catalog == prior_catalog
    assert connection.schema == prior_schema
    assert connection.cursor_closes == 2


@pytest.mark.parametrize(
    "baseline",
    [
        {"catalog": "", "schema": "default"},
        {"catalog": "main", "schema": "   "},
        {"catalog": "bad\x00cat", "schema": "default"},
        {"catalog": "main", "schema": "bad\x00sch"},
        {"catalog": "main"},
        {"schema": "default"},
    ],
)
def test_checkin_rejects_invalid_baseline_before_sql(baseline: dict[str, str | None]) -> None:
    connection = _ScopeConnection()
    strategy = DatabricksCatalogSchemaStrategy()

    with pytest.raises(TenantCleanupError):
        strategy.checkin(connection, TenantLeaseState(TenantContextPayload("tenant_a"), baseline))

    assert connection.statements == []
    assert connection.cursor_closes == 0


@pytest.mark.parametrize("failure_kind", ["corrupt_catalog", "corrupt_schema", "sql_error"])
def test_checkin_raises_cleanup_error_on_restore_failure(failure_kind: str) -> None:
    connection = _ScopeConnection(catalog="adb-12345", schema="default")
    strategy = DatabricksCatalogSchemaStrategy(mode="catalog_schema")
    state = strategy.checkout(connection, TenantContextPayload("main.tenant_a"))
    if failure_kind == "corrupt_catalog":
        connection.corrupt_catalog = True
    elif failure_kind == "corrupt_schema":
        connection.corrupt_schema = True
    else:
        connection.fail_on_statement = "USE SCHEMA"

    with pytest.raises(TenantCleanupError) as caught:
        strategy.checkin(connection, state)

    if failure_kind == "sql_error":
        assert isinstance(caught.value.__cause__, RuntimeError)
    assert connection.cursor_closes == 2


def test_tenant_lease_clean_acquire_and_release_returns_connection_to_pool() -> None:
    connection = _ScopeConnection(catalog="adb-12345", schema="default")
    pool = _FakePool(connection)
    config = _FakeConfig(pool)
    strategy = DatabricksCatalogSchemaStrategy(mode="catalog_schema")
    lease = DatabricksTenantLease(config, strategy)

    with TenantContext.scope("main.tenant_a"):
        acquired = lease.acquire()
        assert acquired is connection
        assert connection.catalog == "main"
        assert connection.schema == "tenant_a"
        lease.release()

    assert pool.acquires == 1
    assert pool.releases == [(connection, False)]
    assert connection.catalog == "adb-12345"
    assert connection.schema == "default"
    assert connection.events == []


@pytest.mark.parametrize("failure_kind", ["corrupt_schema", "sql_error"])
def test_tenant_lease_discards_connection_on_checkout_failure(failure_kind: str) -> None:
    connection = _ScopeConnection(catalog="main", schema="default")
    if failure_kind == "corrupt_schema":
        connection.corrupt_schema = True
    else:
        connection.fail_on_statement = "USE SCHEMA"
    pool = _FakePool(connection)
    config = _FakeConfig(pool)
    lease = DatabricksTenantLease(config, DatabricksCatalogSchemaStrategy(mode="catalog_schema"))

    with TenantContext.scope("analytics.tenant_a"), pytest.raises(TenantContextError):
        lease.acquire()

    assert pool.acquires == 1
    assert pool.releases == [(connection, True)]


@pytest.mark.parametrize("failure_kind", ["corrupt_catalog", "sql_error"])
def test_tenant_lease_discards_connection_on_checkin_failure(failure_kind: str) -> None:
    connection = _ScopeConnection(catalog="adb-12345", schema="default")
    pool = _FakePool(connection)
    config = _FakeConfig(pool)
    lease = DatabricksTenantLease(config, DatabricksCatalogSchemaStrategy(mode="catalog_schema"))

    with TenantContext.scope("main.tenant_a"):
        lease.acquire()
        if failure_kind == "corrupt_catalog":
            connection.corrupt_catalog = True
        else:
            connection.fail_on_statement = "USE CATALOG"
        with pytest.raises(TenantCleanupError):
            lease.release()

    assert pool.releases == [(connection, True)]


def test_tenant_lease_bypass_skips_scope_switching_and_releases_cleanly() -> None:
    connection = _ScopeConnection(catalog="adb-12345", schema="default")
    pool = _FakePool(connection)
    config = _FakeConfig(pool)
    lease = DatabricksTenantLease(config, DatabricksCatalogSchemaStrategy(mode="catalog_schema"))

    with TenantContext.bypass():
        acquired = lease.acquire()
        assert acquired is connection
        lease.release()

    assert connection.statements == []
    assert pool.releases == [(connection, False)]


@pytest.mark.parametrize(
    ("connection_config", "expected_events"),
    [
        ({}, []),
        ({"ignore_transactions": True}, []),
        ({"ignore_transactions": False}, ["rollback"]),
        ({"extra": {"ignore_transactions": False}}, ["rollback"]),
        ({"dsn": "databricks://workspace.example.com?ignore_transactions=false"}, ["rollback"]),
        ({"dsn": "databricks://workspace.example.com?ignore_transactions=true"}, []),
    ],
)
def test_tenant_lease_finish_transaction_respects_ignore_transactions(
    connection_config: dict[str, Any], expected_events: list[str]
) -> None:
    connection = _ScopeConnection(catalog="main", schema="default")
    pool = _FakePool(connection)
    config = _FakeConfig(pool, connection_config=connection_config)
    lease = DatabricksTenantLease(config, DatabricksCatalogSchemaStrategy(mode="schema"))

    with TenantContext.scope("tenant_a"):
        lease.acquire()
        lease.release()

    assert connection.events == expected_events
    assert pool.releases == [(connection, False)]


def test_tenant_lease_discards_connection_when_rollback_fails() -> None:
    connection = _ScopeConnection(catalog="main", schema="default")
    connection.fail_rollback = True
    pool = _FakePool(connection)
    config = _FakeConfig(pool, connection_config={"ignore_transactions": False})
    lease = DatabricksTenantLease(config, DatabricksCatalogSchemaStrategy(mode="schema"))

    with TenantContext.scope("tenant_a"):
        lease.acquire()
        with pytest.raises(TenantCleanupError):
            lease.release()

    assert connection.events == ["rollback"]
    assert pool.releases == [(connection, True)]
