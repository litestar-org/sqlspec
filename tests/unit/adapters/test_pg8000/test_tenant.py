"""Unit tests for pg8000 session-level RLS tenant strategy and fail-closed lease."""

import threading
from typing import Any, cast

import pytest

from sqlspec.adapters.pg8000._typing import Pg8000Connection
from sqlspec.adapters.pg8000.pool import Pg8000ConnectionPool
from sqlspec.adapters.pg8000.tenant import Pg8000RLSStrategy, Pg8000TenantLease, validate_pg8000_tenant_config
from sqlspec.core.tenant import TenantLeaseState
from sqlspec.exceptions import ImproperConfigurationError, TenantCleanupError, TenantContextError
from sqlspec.utils.tenant import TenantContext, TenantContextPayload
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, make_pg_database_error


class GucSimulator:
    """Simulate PostgreSQL session GUC evaluation for pg8000 format (%s) queries."""

    def __init__(self, initial_settings: dict[str, str | None] | None = None) -> None:
        self.settings: dict[str, str | None] = (
            dict(initial_settings) if initial_settings is not None else {"app.current_tenant_id": "before"}
        )
        self.corrupt_checkout: bool = False
        self.corrupt_checkin: bool = False
        self.error_on_next: BaseException | None = None

    def __call__(self, operation: str, args: Any, _stream: Any) -> tuple[list[tuple[str | None, ...]], None, int]:
        if self.error_on_next is not None:
            error, self.error_on_next = self.error_on_next, None
            raise error

        assert isinstance(operation, str)
        assert "$" not in operation
        assert "%(" not in operation
        assert isinstance(args, tuple)
        assert operation.count("%s") == len(args)
        assert len(args) % 3 == 0

        count = len(args) // 3
        row: list[str | None] = []
        if "captured AS MATERIALIZED" in operation:
            capture_keys = args[:count]
            applied_pairs = args[count:]
            assert capture_keys == applied_pairs[::2]
            for index in range(count):
                key = applied_pairs[2 * index]
                value = applied_pairs[2 * index + 1]
                previous = self.settings.get(key)
                self.settings[key] = value
                row.extend((previous, "corrupt" if self.corrupt_checkout else value))
        elif "applied AS MATERIALIZED" in operation:
            applied_pairs = args[: 2 * count]
            verify_keys = args[2 * count :]
            assert verify_keys == applied_pairs[::2]
            for index in range(count):
                key = applied_pairs[2 * index]
                value = applied_pairs[2 * index + 1]
                self.settings[key] = value
                row.extend((value, "wrong" if self.corrupt_checkin else value))
        else:
            msg = f"Unexpected tenant management SQL: {operation}"
            raise AssertionError(msg)

        return [tuple(row)], None, 1


class FakePg8000Pool:
    """Minimal pool double recording acquire, release, discard, and close calls."""

    def __init__(self, connection: FakePg8000Connection) -> None:
        self.connection = connection
        self.acquired: list[FakePg8000Connection] = []
        self.released: list[FakePg8000Connection] = []
        self.discarded: list[FakePg8000Connection] = []
        self.close_calls: int = 0
        self.raise_on_release: BaseException | None = None
        self.raise_on_discard: BaseException | None = None
        self.raise_on_close: BaseException | None = None

    def acquire(self) -> FakePg8000Connection:
        self.acquired.append(self.connection)
        return self.connection

    def release(self, connection: FakePg8000Connection) -> None:
        if self.raise_on_release is not None:
            raise self.raise_on_release
        self.released.append(connection)

    def discard(self, connection: FakePg8000Connection, *, raise_on_close_error: bool = False) -> None:
        _ = raise_on_close_error
        if self.raise_on_discard is not None:
            raise self.raise_on_discard
        self.discarded.append(connection)
        if not connection.closed:
            connection.close()

    def close(self) -> None:
        self.close_calls += 1
        if self.raise_on_close is not None:
            raise self.raise_on_close


class FakePg8000Config:
    """Minimal config double supplying a FakePg8000Pool to Pg8000TenantLease."""

    def __init__(self, pool: FakePg8000Pool) -> None:
        self._pool = pool

    def provide_pool(self) -> FakePg8000Pool:
        return self._pool


@pytest.mark.parametrize(
    ("variable_keys", "use_schema", "payload", "expected_checkout_args", "expected_checkin_args"),
    [
        pytest.param(
            None,
            False,
            TenantContextPayload("tenant-a"),
            ("app.current_tenant_id", "app.current_tenant_id", "tenant-a"),
            ("app.current_tenant_id", "before", "app.current_tenant_id"),
            id="tenant-only",
        ),
        pytest.param(
            {"region": "app.region"},
            False,
            TenantContextPayload("tenant-a", {"region": "us-west"}),
            ("app.current_tenant_id", "app.region", "app.current_tenant_id", "tenant-a", "app.region", "us-west"),
            ("app.current_tenant_id", "before", "app.region", "", "app.current_tenant_id", "app.region"),
            id="tenant-and-variable",
        ),
        pytest.param(
            {"region": "app.region"},
            True,
            TenantContextPayload("tenant_a", {"region": "eu-central"}),
            (
                "app.current_tenant_id",
                "app.region",
                "search_path",
                "app.current_tenant_id",
                "tenant_a",
                "app.region",
                "eu-central",
                "search_path",
                '"tenant_a"',
            ),
            (
                "app.current_tenant_id",
                "before",
                "app.region",
                "",
                "search_path",
                '"$user", public',
                "app.current_tenant_id",
                "app.region",
                "search_path",
            ),
            id="tenant-variable-and-schema",
        ),
    ],
)
def test_rls_strategy_formats_numeric_placeholders_to_positional_format(
    variable_keys: dict[str, str] | None,
    use_schema: bool,
    payload: TenantContextPayload,
    expected_checkout_args: tuple[str, ...],
    expected_checkin_args: tuple[str, ...],
) -> None:
    connection, simulator = _make_guc_connection()
    strategy = Pg8000RLSStrategy(
        variable_keys=variable_keys, schema_resolver=(lambda item: item.tenant_id) if use_schema else None
    )

    state = strategy.checkout(cast("Pg8000Connection", connection), payload)
    checkout_sql, checkout_args, _ = connection.executed[0]
    assert isinstance(checkout_sql, str)
    assert "$" not in checkout_sql
    assert "%(" not in checkout_sql
    assert checkout_args == expected_checkout_args
    assert simulator.settings["app.current_tenant_id"] == payload.tenant_id

    strategy.checkin(cast("Pg8000Connection", connection), state)
    checkin_sql, checkin_args, _ = connection.executed[1]
    assert isinstance(checkin_sql, str)
    assert "$" not in checkin_sql
    assert "%(" not in checkin_sql
    assert checkin_args == expected_checkin_args
    assert simulator.settings["app.current_tenant_id"] == "before"


@pytest.mark.parametrize("autocommit", [False, True])
def test_rls_strategy_rejects_active_transaction_on_checkout(autocommit: bool) -> None:
    connection, _ = _make_guc_connection(autocommit=autocommit)
    connection._in_transaction = True
    strategy = Pg8000RLSStrategy()

    with pytest.raises(TenantContextError, match="Tenant checkout requires an idle connection"):
        strategy.checkout(cast("Pg8000Connection", connection), TenantContextPayload("tenant-a"))

    assert connection.executed == []
    assert connection.cursor_calls == 0
    assert connection.commit_calls == 0


@pytest.mark.parametrize("autocommit", [False, True])
@pytest.mark.parametrize("tenant_id", ["tenant-a", "a'; DROP TABLE users; --", "%s %d $1 $2"])
def test_rls_strategy_checkout_and_checkin_commit_and_rollback_semantics(autocommit: bool, tenant_id: str) -> None:
    connection, simulator = _make_guc_connection(autocommit=autocommit)
    strategy = Pg8000RLSStrategy()
    payload = TenantContextPayload(tenant_id)

    state = strategy.checkout(cast("Pg8000Connection", connection), payload)
    assert state.baseline["app.current_tenant_id"] == "before"
    assert simulator.settings["app.current_tenant_id"] == tenant_id
    assert tenant_id not in connection.executed[0][0]
    assert connection.commit_calls == int(not autocommit)
    assert connection.cursor_close_calls == 1
    assert connection._in_transaction is False

    connection._in_transaction = True
    strategy.checkin(cast("Pg8000Connection", connection), state)

    assert simulator.settings["app.current_tenant_id"] == "before"
    assert connection.rollback_calls == 1
    assert connection.commit_calls == 2 * int(not autocommit)
    assert connection.cursor_close_calls == 2
    assert len(connection.executed) == 2


def test_rls_strategy_checkin_noops_when_baseline_is_empty() -> None:
    connection, _ = _make_guc_connection()
    strategy = Pg8000RLSStrategy()
    empty_state = TenantLeaseState(TenantContextPayload("tenant-a"))

    strategy.checkin(cast("Pg8000Connection", connection), empty_state)

    assert connection.executed == []
    assert connection.commit_calls == 0
    assert connection.rollback_calls == 0


def test_rls_strategy_checkin_raises_cleanup_error_on_verification_mismatch() -> None:
    connection, simulator = _make_guc_connection()
    strategy = Pg8000RLSStrategy()
    state = strategy.checkout(cast("Pg8000Connection", connection), TenantContextPayload("tenant-a"))
    simulator.corrupt_checkin = True

    with pytest.raises(TenantCleanupError, match="Tenant session restoration could not be verified") as caught:
        strategy.checkin(cast("Pg8000Connection", connection), state)

    assert caught.value.__cause__ is None


@pytest.mark.parametrize(
    "failure",
    [
        pytest.param(make_pg_database_error("08006", "connection failure"), id="pg8000-database-error"),
        pytest.param(RuntimeError("socket broken"), id="runtime-error"),
    ],
)
def test_rls_strategy_checkin_wraps_non_cleanup_errors_with_cause(failure: Exception) -> None:
    connection, simulator = _make_guc_connection()
    strategy = Pg8000RLSStrategy()
    state = strategy.checkout(cast("Pg8000Connection", connection), TenantContextPayload("tenant-a"))
    simulator.error_on_next = failure

    with pytest.raises(TenantCleanupError, match="Tenant session restoration failed") as caught:
        strategy.checkin(cast("Pg8000Connection", connection), state)

    assert caught.value.__cause__ is failure
    assert caught.value.__suppress_context__ is True


@pytest.mark.parametrize("driver_features", [{}, {"pooler_mode": None}, {"pooler_mode": "session"}])
def test_validate_pg8000_tenant_config_accepts_session_modes(driver_features: dict[str, Any]) -> None:
    assert validate_pg8000_tenant_config(driver_features, "Pg8000Config") == "session"


@pytest.mark.parametrize("pooler_mode", ["transaction", "statement", "auto", "", 123])
def test_validate_pg8000_tenant_config_rejects_incompatible_modes(pooler_mode: object) -> None:
    with pytest.raises(ImproperConfigurationError, match="Pg8000Config"):
        validate_pg8000_tenant_config({"pooler_mode": pooler_mode}, "Pg8000Config")


@pytest.mark.parametrize("autocommit", [False, True])
@pytest.mark.parametrize("with_body_error", [False, True])
def test_tenant_lease_acquire_and_release_lifecycle(autocommit: bool, with_body_error: bool) -> None:
    connection, simulator = _make_guc_connection(autocommit=autocommit)
    pool = FakePg8000Pool(connection)
    config = FakePg8000Config(pool)
    strategy = Pg8000RLSStrategy()
    lease = Pg8000TenantLease(config, strategy)
    payload = TenantContextPayload("tenant-lease")

    with TenantContext.scope(payload):
        acquired = lease.acquire()

    assert acquired is connection
    assert simulator.settings["app.current_tenant_id"] == "tenant-lease"

    connection._in_transaction = not autocommit
    body_error = ValueError("application boom")
    if with_body_error:
        lease.release(exc_type=ValueError, exc_val=body_error)
    else:
        lease.release()

    assert simulator.settings["app.current_tenant_id"] == "before"
    assert pool.released == [connection]
    assert pool.discarded == []
    if autocommit:
        assert connection.commit_calls == 0
        assert connection.rollback_calls == 0
    else:
        assert connection.rollback_calls == 1
        assert connection.commit_calls == 2


def test_tenant_lease_skips_rollback_when_non_autocommit_connection_is_idle() -> None:
    """Idle non-autocommit connections skip redundant rollback on tenant lease exit."""
    connection, _ = _make_guc_connection(autocommit=False)
    pool = FakePg8000Pool(connection)
    lease = Pg8000TenantLease(FakePg8000Config(pool), Pg8000RLSStrategy())

    with TenantContext.scope(TenantContextPayload("tenant-idle")):
        lease.acquire()

    connection._in_transaction = False
    lease.release()

    assert connection.rollback_calls == 0
    assert connection.commit_calls == 2
    assert pool.released == [connection]


def test_tenant_lease_discards_connection_when_checkout_fails() -> None:
    connection, _ = _make_guc_connection()
    connection._in_transaction = True
    pool = FakePg8000Pool(connection)
    lease = Pg8000TenantLease(FakePg8000Config(pool), Pg8000RLSStrategy())

    with TenantContext.scope("tenant-a"), pytest.raises(TenantContextError):
        lease.acquire()

    assert pool.discarded == [connection]
    assert pool.released == []
    assert connection.closed is True


@pytest.mark.parametrize(
    "failure_mode",
    [
        pytest.param("verify_mismatch", id="verify-mismatch"),
        pytest.param("db_error", id="db-error"),
        pytest.param("release_error", id="pool-release-error"),
    ],
)
def test_tenant_lease_discards_poisoned_connection_on_cleanup_failure(failure_mode: str) -> None:
    connection, simulator = _make_guc_connection()
    pool = FakePg8000Pool(connection)
    lease = Pg8000TenantLease(FakePg8000Config(pool), Pg8000RLSStrategy())

    with TenantContext.scope("tenant-a"):
        lease.acquire()

    if failure_mode == "verify_mismatch":
        simulator.corrupt_checkin = True
    elif failure_mode == "db_error":
        simulator.error_on_next = make_pg_database_error("57014", "statement timeout")
    else:
        pool.raise_on_release = RuntimeError("pool release failed")

    with pytest.raises(TenantCleanupError):
        lease.release()

    assert pool.discarded == [connection]
    assert pool.released == []
    assert connection.closed is True


@pytest.mark.parametrize("close_also_fails", [False, True])
def test_tenant_lease_quarantines_pool_when_discard_fails(close_also_fails: bool) -> None:
    connection, simulator = _make_guc_connection()
    pool = FakePg8000Pool(connection)
    discard_error = OSError("broken pipe during discard")
    pool.raise_on_discard = discard_error
    if close_also_fails:
        pool.raise_on_close = RuntimeError("pool close failed")
    lease = Pg8000TenantLease(FakePg8000Config(pool), Pg8000RLSStrategy())

    with TenantContext.scope("tenant-a"):
        lease.acquire()

    simulator.corrupt_checkin = True
    with pytest.raises(TenantCleanupError) as caught:
        lease.release()

    assert pool.close_calls == 1
    assert pool.released == []
    assert pool.discarded == []
    assert any("broken pipe during discard" in note for note in caught.value.__notes__)
    if close_also_fails:
        assert any("pool quarantine failed" in note for note in caught.value.__notes__)


@pytest.mark.parametrize("close_also_fails", [False, True])
def test_tenant_lease_invalidate_direct_quarantine_behavior(close_also_fails: bool) -> None:
    connection, _ = _make_guc_connection()
    pool = FakePg8000Pool(connection)
    discard_error = OSError("socket reset")
    pool.raise_on_discard = discard_error
    if close_also_fails:
        pool.raise_on_close = RuntimeError("quarantine boom")
    lease = Pg8000TenantLease(FakePg8000Config(pool), Pg8000RLSStrategy())

    with TenantContext.scope("tenant-a"):
        lease.acquire()

    if close_also_fails:
        with pytest.raises(TenantCleanupError, match="pool quarantine failed") as caught:
            lease._invalidate(connection)
        assert caught.value.__cause__ is discard_error
    else:
        with pytest.raises(OSError, match="socket reset") as caught_os:
            lease._invalidate(connection)
        assert caught_os.value is discard_error

    assert pool.close_calls == 1


def test_rls_strategy_checkout_raises_on_verification_mismatch() -> None:
    connection, simulator = _make_guc_connection()
    simulator.corrupt_checkout = True
    strategy = Pg8000RLSStrategy()

    with pytest.raises(TenantContextError, match="Tenant session checkout could not be verified"):
        strategy.checkout(cast("Pg8000Connection", connection), TenantContextPayload("tenant-a"))


def test_tenant_lease_bypass_skips_rls_queries() -> None:
    connection, simulator = _make_guc_connection()
    pool = FakePg8000Pool(connection)
    lease = Pg8000TenantLease(FakePg8000Config(pool), Pg8000RLSStrategy())

    with TenantContext.bypass():
        acquired = lease.acquire()

    assert acquired is connection
    assert connection.executed == []
    assert simulator.settings["app.current_tenant_id"] == "before"

    lease.release()

    assert connection.executed == []
    assert pool.released == [connection]
    assert pool.discarded == []


def test_tenant_lease_quarantines_real_pool_when_connection_close_fails() -> None:
    """Real Pg8000ConnectionPool propagates close error on invalidate, triggers pool.close() quarantine, and raises TenantCleanupError."""
    connection, simulator = _make_guc_connection()
    connection.raise_on_close = OSError("physical close failed")
    bystander, _ = _make_guc_connection()

    pool = Pg8000ConnectionPool(
        {"host": "localhost"},
        max_size=2,
        health_check_interval=3600.0,
        connection_factory=cast("Any", lambda: connection),
    )

    bystander_ready = threading.Event()
    bystander_release = threading.Event()

    def hold_bystander() -> None:
        with pool._registry_lock:
            pool._connection_registry.add(cast("Pg8000Connection", bystander))
        bystander_ready.set()
        bystander_release.wait(timeout=5.0)

    thread = threading.Thread(target=hold_bystander)
    thread.start()
    bystander_ready.wait(timeout=5.0)

    class _PoolConfig:
        def provide_pool(self) -> Pg8000ConnectionPool:
            return pool

    generation_before = pool._generation

    lease = Pg8000TenantLease(_PoolConfig(), Pg8000RLSStrategy())
    try:
        with TenantContext.scope("tenant-a"):
            acquired = lease.acquire()
        assert acquired is connection
        assert pool.checked_out() == 1

        simulator.corrupt_checkin = True
        with pytest.raises(TenantCleanupError) as caught:
            lease.release()

        assert pool._generation == generation_before + 1
        assert pool.checked_out() == 0
        assert pool.size() == 0
        assert bystander.closed is True
        assert any("physical close failed" in note for note in caught.value.__notes__)
    finally:
        bystander_release.set()
        thread.join(timeout=5.0)


def _make_guc_connection(
    *, autocommit: bool = False, initial_settings: dict[str, str | None] | None = None
) -> tuple[FakePg8000Connection, GucSimulator]:
    simulator = GucSimulator(initial_settings=initial_settings)
    connection = FakePg8000Connection(autocommit=autocommit, execute_handler=simulator)
    return connection, simulator
