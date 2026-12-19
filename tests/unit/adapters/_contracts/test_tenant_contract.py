"""Registry-driven tenant strategy, lease, and validation contracts across all 13 tenant-capable adapters."""

from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.core.tenant import TenantLeaseState
from sqlspec.driver._tenant import AsyncTenantLease, SyncTenantLease
from sqlspec.exceptions import ImproperConfigurationError, TenantCleanupError, TenantContextError
from sqlspec.utils.tenant import TenantContextPayload
from tests.unit.adapters._contracts._registry import (
    ADAPTER_SPECS,
    AdapterSpec,
    AdapterVariantSpec,
    load_adapter_attr,
    load_adapter_module,
    tenant_variants,
)

__all__ = ()

_TENANT_VARIANTS = tenant_variants()
_TENANT_VALIDATOR_SPECS = tuple(spec for spec in ADAPTER_SPECS if spec.tenant_validator is not None)


class _MssqlBatchConnection:
    """Recording native cursor seam verifying SQL Server SESSION_CONTEXT batches."""

    def __init__(self, *, malformed: str = "", autocommit: bool = False) -> None:
        self.values: dict[str, str | None] = {"tenant_id": "prior"}
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.closed = 0
        self.autocommit = autocommit
        self.malformed = malformed

    def cursor(self, **kwargs: Any) -> "_MssqlBatchCursor":
        return _MssqlBatchCursor(self)

    def commit(self) -> None:
        msg = "strategy committed"
        raise AssertionError(msg)

    def rollback(self) -> None:
        msg = "strategy rolled back"
        raise AssertionError(msg)


class _MssqlBatchCursor:
    def __init__(self, conn: _MssqlBatchConnection) -> None:
        self.conn = conn
        self.description: Any = None
        self.rows: list[tuple[Any, ...]] = []
        self.result = 0
        self.expected_description: tuple[tuple[str], ...] = ()

    def execute(self, sql: str, params: tuple[Any, ...]) -> None:
        self.conn.calls.append((sql, params))
        checkout = "@sqlspec_prior_raw_0" in sql
        count = len(params) // (4 if checkout else 3)
        keys = params[:count] if checkout else params[-count:]
        prior = tuple(self.conn.values.get(key) for key in keys)
        assignments = params[count : count * 3] if checkout else params[: count * 2]
        for key, value in zip(assignments[::2], assignments[1::2], strict=True):
            if self.conn.malformed != "mismatch":
                self.conn.values[key] = value
        self.rows = [(prior if checkout else ()) + tuple(self.conn.values.get(key) for key in keys)]
        aliases = ([f"sqlspec_prior_{i}" for i in range(count)] if checkout else []) + [
            f"sqlspec_current_{i}" for i in range(count)
        ]
        self.expected_description = tuple((name,) for name in aliases)
        if self.conn.malformed == "aliases":
            self.expected_description = (("wrong",),)
        if self.conn.malformed == "width":
            self.rows = [()]
        if self.conn.malformed == "no_row":
            self.rows = []
        if self.conn.malformed == "extra_row":
            self.rows *= 2

    def nextset(self) -> bool | None:
        self.result += 1
        if self.result == 1:
            return True
        if self.result == 2 and self.conn.malformed != "no_set":
            self.description = self.expected_description
            return True
        if self.result == 3:
            self.description = (("extra",),) if self.conn.malformed == "extra_set" else None
            return True
        return None

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.rows.pop(0) if self.rows else None

    def close(self) -> None:
        self.conn.closed += 1


@pytest.mark.parametrize("variant", _TENANT_VARIANTS, ids=lambda v: v.id)
def test_tenant_strategies_and_leases_exported_with_matching_mode(variant: AdapterVariantSpec) -> None:
    """Every tenant-capable adapter exports its strategy classes and matching sync/async TenantLease subclass."""
    assert variant.tenant_lease_class is not None
    tenant_module = load_adapter_module(variant.adapter, "tenant")
    exports = getattr(tenant_module, "__all__", ())

    for strategy_name in variant.tenant_strategy_classes:
        strategy_cls = getattr(tenant_module, strategy_name)
        assert strategy_name in exports
        assert hasattr(strategy_cls, "checkout")
        assert hasattr(strategy_cls, "checkin")

    lease_cls = getattr(tenant_module, variant.tenant_lease_class)
    assert variant.tenant_lease_class in exports
    expected_base = AsyncTenantLease if variant.is_async else SyncTenantLease
    assert issubclass(lease_cls, expected_base)


@pytest.mark.parametrize("spec", _TENANT_VALIDATOR_SPECS, ids=lambda s: s.name)
def test_tenant_validator_symbol_is_callable(spec: AdapterSpec) -> None:
    """Every tenant adapter declaring a config/identifier validator exports it cleanly."""
    assert spec.tenant_validator is not None
    validator = load_adapter_attr(spec.name, "tenant", spec.tenant_validator)
    assert callable(validator)


@pytest.mark.parametrize(
    ("adapter_name", "strategy_name", "placeholder"),
    [("mssql_python", "MssqlPythonSessionContextStrategy", "?"), ("pymssql", "PymssqlSessionContextStrategy", "%s")],
    ids=["mssql_python", "pymssql"],
)
@pytest.mark.parametrize("autocommit", [False, True])
def test_mssql_session_context_batches_capture_restore_and_binds(
    adapter_name: str, strategy_name: str, placeholder: str, autocommit: bool
) -> None:
    """MSSQL session-context strategies batch capture, bind, verify, and restore without committing or rolling back."""
    strategy_type = load_adapter_attr(adapter_name, "tenant", strategy_name)
    connection = _MssqlBatchConnection(autocommit=autocommit)
    strategy = strategy_type(variable_keys={"z": "zone", "a": "area"})
    payload = TenantContextPayload("a'; DROP TABLE x;--", variables={"z": "1", "a": "2"})

    state = strategy.checkout(connection, payload)
    assert state.baseline == {"tenant_id": "prior", "area": None, "zone": None}
    assert connection.values == {"tenant_id": payload.tenant_id, "area": "2", "zone": "1"}
    assert len(connection.calls) == 1
    sql, params = connection.calls[0]
    assert sql.count(placeholder) == 12
    assert payload.tenant_id not in sql
    assert params == (
        "tenant_id",
        "area",
        "zone",
        "tenant_id",
        payload.tenant_id,
        "area",
        "2",
        "zone",
        "1",
        "tenant_id",
        "area",
        "zone",
    )

    strategy.checkin(connection, state)
    assert len(connection.calls) == 2
    assert connection.calls[1][0].count(placeholder) == 9
    assert connection.values == {"tenant_id": "prior", "area": None, "zone": None}
    assert connection.closed == 2
    assert connection.autocommit is autocommit


@pytest.mark.parametrize(
    ("adapter_name", "strategy_name"),
    [("mssql_python", "MssqlPythonSessionContextStrategy"), ("pymssql", "PymssqlSessionContextStrategy")],
    ids=["mssql_python", "pymssql"],
)
@pytest.mark.parametrize("malformed", ["aliases", "width", "no_row", "extra_row", "extra_set", "no_set", "mismatch"])
@pytest.mark.parametrize("cleanup", [False, True])
def test_mssql_session_context_rejects_malformed_batch(
    adapter_name: str, strategy_name: str, malformed: str, cleanup: bool
) -> None:
    """MSSQL session-context strategies fail closed on malformed or mismatched result batches."""
    strategy_type = load_adapter_attr(adapter_name, "tenant", strategy_name)
    conn = _MssqlBatchConnection(malformed=malformed)
    strategy = strategy_type()
    expected = TenantCleanupError if cleanup else TenantContextError
    with pytest.raises(expected) as raised:
        if cleanup:
            strategy.checkin(conn, TenantLeaseState(TenantContextPayload("a"), baseline={"tenant_id": "baseline"}))
        else:
            strategy.checkout(conn, TenantContextPayload("a"))
    if malformed != "mismatch":
        assert isinstance(raised.value.__cause__, ValueError)
    assert len(conn.calls) == 1
    assert conn.closed == 1


@pytest.mark.parametrize(
    ("adapter_name", "strategy_name"),
    [("mssql_python", "MssqlPythonSessionContextStrategy"), ("pymssql", "PymssqlSessionContextStrategy")],
    ids=["mssql_python", "pymssql"],
)
@pytest.mark.parametrize(
    "kwargs",
    [
        {"tenant_key": 1},
        {"tenant_key": "a;b"},
        {"tenant_key": "a.b"},
        {"tenant_key": "a" * 129},
        {"variable_keys": {"x": "tenant_id"}},
        {"variable_keys": {"x": 1}},
        {"variable_keys": {"x": "same", "y": "same"}},
    ],
)
def test_mssql_session_context_rejects_owned_key_collision(
    adapter_name: str, strategy_name: str, kwargs: dict[str, Any]
) -> None:
    """MSSQL session-context strategies reject invalid or colliding tenant/variable keys."""
    strategy_type = load_adapter_attr(adapter_name, "tenant", strategy_name)
    with pytest.raises(ImproperConfigurationError):
        strategy_type(**kwargs)


@pytest.mark.parametrize(
    ("adapter_name", "strategy_name"),
    [("mssql_python", "MssqlPythonSessionContextStrategy"), ("pymssql", "PymssqlSessionContextStrategy")],
    ids=["mssql_python", "pymssql"],
)
def test_mssql_session_context_unmapped_variable_and_empty_cleanup(adapter_name: str, strategy_name: str) -> None:
    """MSSQL session-context rejects unmapped payload variables and skips SQL on empty baseline cleanup."""
    strategy_type = load_adapter_attr(adapter_name, "tenant", strategy_name)
    conn = _MssqlBatchConnection()
    strategy = strategy_type()
    with pytest.raises(TenantContextError):
        strategy.checkout(conn, TenantContextPayload("a", variables={"region": "eu"}))
    strategy.checkin(conn, TenantLeaseState(TenantContextPayload("a"), baseline={}))
    assert conn.calls == []
    assert conn.closed == 0


@pytest.mark.anyio
async def test_cockroach_asyncpg_rls_strategy_and_validation() -> None:
    """CockroachAsyncpgRLSStrategy enforces idle checkout, verified checkin, and config validation."""
    tenant_mod = load_adapter_module("cockroach_asyncpg", "tenant")
    strategy = tenant_mod.CockroachAsyncpgRLSStrategy()

    busy_conn = SimpleNamespace(is_in_transaction=lambda: True)
    with pytest.raises(TenantContextError, match="idle connection"):
        await strategy.checkout(busy_conn, TenantContextPayload("tenant-a"))

    idle_conn = MagicMock()
    idle_conn.is_in_transaction.return_value = False
    idle_conn.fetchrow = AsyncMock(side_effect=[("prior-tenant", "tenant-a"), ("prior-tenant", "prior-tenant")])
    state = await strategy.checkout(idle_conn, TenantContextPayload("tenant-a"))
    assert state.baseline == {"app.current_tenant_id": "prior-tenant"}

    await strategy.checkin(idle_conn, state)
    assert idle_conn.fetchrow.await_count == 2

    bad_conn = MagicMock()
    bad_conn.fetchrow = AsyncMock(return_value=("wrong-tenant",))
    with pytest.raises(TenantCleanupError):
        await strategy.checkin(bad_conn, state)

    await strategy.checkin(bad_conn, TenantLeaseState(TenantContextPayload("tenant-a"), baseline={}))

    baseline_conn = MagicMock()
    baseline_conn.fetchrow = AsyncMock(return_value=("v1",))
    await tenant_mod.apply_session_baseline(baseline_conn, {"app.region": "us"})
    baseline_conn.fetchrow.assert_awaited_once()

    with pytest.raises(ImproperConfigurationError):
        tenant_mod.validate_cockroach_asyncpg_tenant_config({"pooler_mode": "transaction"}, {})
    with pytest.raises(ImproperConfigurationError, match="tenant_session_baseline"):
        tenant_mod.validate_cockroach_asyncpg_tenant_config({}, {"init": lambda _c: None})


@pytest.mark.anyio
async def test_cockroach_psycopg_sync_and_async_rls_strategies_and_validation() -> None:
    """CockroachPsycopg sync/async RLS strategies enforce idle checkout, verified restore, and close_returns=False."""
    pq = pytest.importorskip("psycopg.pq")
    tenant_mod = load_adapter_module("cockroach_psycopg", "tenant")

    sync_strategy = tenant_mod.CockroachPsycopgSyncRLSStrategy()
    busy_sync = SimpleNamespace(info=SimpleNamespace(transaction_status=pq.TransactionStatus.INTRANS))
    with pytest.raises(TenantContextError, match="idle connection"):
        sync_strategy.checkout(busy_sync, TenantContextPayload("tenant-a"))

    sync_cursor = MagicMock()
    sync_cursor.__enter__.return_value = sync_cursor
    sync_cursor.__exit__.return_value = None
    sync_cursor.fetchone.side_effect = [("prior", "tenant-a"), ("prior", "prior")]
    sync_conn = MagicMock()
    sync_conn.info = SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE)
    sync_conn.autocommit = False
    sync_conn.cursor.return_value = sync_cursor

    sync_state = sync_strategy.checkout(sync_conn, TenantContextPayload("tenant-a"))
    assert sync_state.baseline == {"app.current_tenant_id": "prior"}
    assert sync_conn.commit.call_count == 1
    sync_strategy.checkin(sync_conn, sync_state)
    assert sync_conn.commit.call_count == 2

    async_strategy = tenant_mod.CockroachPsycopgAsyncRLSStrategy()
    busy_async = SimpleNamespace(info=SimpleNamespace(transaction_status=pq.TransactionStatus.INTRANS))
    with pytest.raises(TenantContextError, match="idle connection"):
        await async_strategy.checkout(busy_async, TenantContextPayload("tenant-b"))

    async_cursor = MagicMock()
    async_cursor.__aenter__ = AsyncMock(return_value=async_cursor)
    async_cursor.__aexit__ = AsyncMock(return_value=None)
    async_cursor.execute = AsyncMock(return_value=None)
    async_cursor.fetchone = AsyncMock(side_effect=[("prior", "tenant-b"), ("prior", "prior")])
    async_conn = MagicMock()
    async_conn.info = SimpleNamespace(transaction_status=pq.TransactionStatus.IDLE)
    async_conn.autocommit = False
    async_conn.cursor.return_value = async_cursor
    async_conn.commit = AsyncMock(return_value=None)
    async_conn.rollback = AsyncMock(return_value=None)

    async_state = await async_strategy.checkout(async_conn, TenantContextPayload("tenant-b"))
    assert async_state.baseline == {"app.current_tenant_id": "prior"}
    await async_strategy.checkin(async_conn, async_state)
    assert async_conn.commit.await_count == 2

    with pytest.raises(ImproperConfigurationError):
        tenant_mod.validate_cockroach_psycopg_tenant_config({"pooler_mode": "transaction"}, {}, None, "test")
    with pytest.raises(ImproperConfigurationError, match="close_returns"):
        tenant_mod.validate_cockroach_psycopg_tenant_config({}, {"close_returns": True}, None, "test")
