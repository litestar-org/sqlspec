"""Unit tests for the pg8000 Litestar session store."""

import datetime as dt
import logging
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, cast

import pytest

pytest.importorskip("pg8000")

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000 import litestar as pg8000_litestar
from sqlspec.adapters.pg8000._typing import Pg8000DatabaseError, Pg8000ProgrammingError
from sqlspec.adapters.pg8000.litestar import Pg8000LitestarConfig, Pg8000Store
from sqlspec.adapters.pg8000.litestar import store as pg8000_litestar_store
from sqlspec.adapters.pg8000.litestar.store import _is_undefined_table_error
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import store as litestar_base_store
from sqlspec.extensions.litestar._utils import publish_request_session, request_session_scope
from sqlspec.migrations.schema import DropStatement
from sqlspec.utils.adapters import resolve_extension_store_class
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, make_pg_database_error

if TYPE_CHECKING:
    from collections.abc import Generator

__all__ = ()


class _BorrowedSyncSession:
    def __init__(self, connection: FakePg8000Connection) -> None:
        self.connection = connection
        self.begin_calls = 0
        self.commit_calls = 0
        self.rollback_calls = 0

    def begin(self) -> None:
        self.begin_calls += 1

    def commit(self) -> None:
        self.commit_calls += 1

    def rollback(self) -> None:
        self.rollback_calls += 1

    def _connection_in_transaction(self) -> bool:
        return True


class _RecordingDataDictionary:
    def __init__(self, indexes: list[dict[str, Any]] | None = None) -> None:
        self._indexes = indexes or []
        self.calls: list[tuple[str | None, str | None]] = []

    def get_indexes(self, _driver: Any, *, table: str | None = None, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append((schema, table))
        return list(self._indexes)


class _RecordingSyncDriver:
    def __init__(self, indexes: list[dict[str, Any]] | None = None) -> None:
        self.data_dictionary = _RecordingDataDictionary(indexes=indexes)
        self.executed_scripts: list[str] = []
        self.commit_calls = 0

    def execute_script(self, script: str) -> None:
        self.executed_scripts.append(script)

    def commit(self) -> None:
        self.commit_calls += 1


class _SqlStateError(Pg8000DatabaseError):  # type: ignore[misc]
    def __init__(self, message: str, sqlstate: str | None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


def test_litestar_module_exports_and_store_metadata() -> None:
    """Verify litestar package exports, TypedDict fields, slots, and adapter_name metadata."""
    expected_exports = ("Pg8000LitestarConfig", "Pg8000Store")
    assert pg8000_litestar.__all__ == expected_exports
    assert pg8000_litestar_store.__all__ == expected_exports
    assert Pg8000Store.__slots__ == ()
    assert Pg8000Store.adapter_name == "pg8000"
    assert {"fillfactor", "autovacuum_vacuum_scale_factor", "autovacuum_analyze_scale_factor"} <= set(
        Pg8000LitestarConfig.__annotations__
    )
    assert {"fillfactor", "autovacuum_vacuum_scale_factor", "autovacuum_analyze_scale_factor"} <= (
        Pg8000Store.extension_config_options
    )


def test_unsupported_litestar_option_raises_improper_configuration() -> None:
    """Verify unknown Litestar extension options fail validation during store init."""
    config = Pg8000Config(extension_config={"litestar": cast("Any", {"unknown_pg8000_option": True})})

    with pytest.raises(ImproperConfigurationError, match="Unsupported Litestar configuration key"):
        Pg8000Store(config)


@pytest.mark.parametrize("target", [Pg8000Config(), Pg8000Config])
def test_resolve_extension_store_class_finds_pg8000_store(target: object) -> None:
    """Verify resolve_extension_store_class resolves Pg8000Store for Pg8000Config."""
    resolved = resolve_extension_store_class(
        target, extension="litestar", store_attr="litestar_store_class", store_suffix="Store"
    )
    assert resolved is Pg8000Store


@pytest.mark.parametrize(
    ("litestar_settings", "expected_table", "expected_with_clause"),
    [
        (
            {},
            "litestar_session",
            "WITH (fillfactor = 80, autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02)",
        ),
        (
            {
                "session_table": "custom_sessions",
                "fillfactor": 70,
                "autovacuum_vacuum_scale_factor": 0.1,
                "autovacuum_analyze_scale_factor": 0.04,
            },
            "custom_sessions",
            "WITH (fillfactor = 70, autovacuum_vacuum_scale_factor = 0.1, autovacuum_analyze_scale_factor = 0.04)",
        ),
    ],
)
def test_ddl_drop_sql_and_companion_indexes(
    litestar_settings: dict[str, Any], expected_table: str, expected_with_clause: str
) -> None:
    """Verify _table_ddl, _drop_table_sql, downgrade_drops, and get_companion_indexes."""
    config = Pg8000Config(extension_config={"litestar": cast("Any", litestar_settings)})
    store = Pg8000Store(config)

    ddl = store._table_ddl()
    assert f"CREATE TABLE IF NOT EXISTS {expected_table} (" in ddl
    assert "session_id TEXT PRIMARY KEY," in ddl
    assert "data BYTEA NOT NULL," in ddl
    assert "expires_at TIMESTAMPTZ," in ddl
    assert "created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP," in ddl
    assert "updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP" in ddl
    assert f") {expected_with_clause};" in ddl
    assert (
        f"CREATE INDEX IF NOT EXISTS idx_{expected_table}_expires_at\n"
        f"        ON {expected_table}(expires_at) WHERE expires_at IS NOT NULL;"
    ) in ddl

    expected_drops = [f"DROP INDEX IF EXISTS idx_{expected_table}_expires_at", f"DROP TABLE IF EXISTS {expected_table}"]
    assert store._drop_table_sql() == expected_drops
    assert store.downgrade_drops() == [DropStatement(stmt) for stmt in expected_drops]

    companion_indexes = store.get_companion_indexes()
    assert len(companion_indexes) == 1
    assert companion_indexes[0].name == f"idx_{expected_table}_expires_at"
    assert companion_indexes[0].table == expected_table
    assert companion_indexes[0].schema is None
    assert "WHERE expires_at IS NOT NULL;" in companion_indexes[0].ddl


@pytest.mark.parametrize(
    ("bad_settings", "expected_error"),
    [
        ({"fillfactor": 5}, "fillfactor"),
        ({"fillfactor": 101}, "fillfactor"),
        ({"fillfactor": True}, "fillfactor"),
        ({"autovacuum_vacuum_scale_factor": -0.05}, "autovacuum_vacuum_scale_factor"),
        ({"autovacuum_analyze_scale_factor": 1.5}, "autovacuum_analyze_scale_factor"),
    ],
)
def test_invalid_storage_tuning_raises_value_error(bad_settings: dict[str, Any], expected_error: str) -> None:
    """Verify invalid PostgreSQL storage tuning options fail during DDL generation."""
    config = Pg8000Config(extension_config={"litestar": cast("Any", bad_settings)})
    store = Pg8000Store(config)

    with pytest.raises(ValueError, match=expected_error):
        store._table_ddl()


@pytest.mark.anyio
async def test_create_table_executes_ddl_and_reconciles(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify create_table creates the session table and reconciles schema with assume_existing=True."""
    driver = _RecordingSyncDriver()
    config = Pg8000Config()

    @contextmanager
    def _provide_session(*_args: Any, **_kwargs: Any) -> "Generator[_RecordingSyncDriver, None, None]":
        yield driver

    config.provide_session = _provide_session  # type: ignore[method-assign]
    store = Pg8000Store(config)
    reconcile_calls: list[tuple[list[str], bool, bool]] = []

    def _fake_ensure_schema_sync(
        _driver: Any, targets: Any, *, manage_schema: bool, create_schema: bool, assume_existing: bool
    ) -> None:
        assert manage_schema is True
        reconcile_calls.append(([target.table_name for target in targets], create_schema, assume_existing))

    monkeypatch.setattr(litestar_base_store, "ensure_schema_sync", _fake_ensure_schema_sync)

    await store.create_table()

    assert len(driver.executed_scripts) == 1
    assert "CREATE TABLE IF NOT EXISTS litestar_session" in driver.executed_scripts[0]
    assert driver.commit_calls == 1
    assert reconcile_calls == [(["litestar_session"], True, True)]


@pytest.mark.anyio
async def test_create_table_skips_ddl_when_create_schema_disabled(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify create_table skips DDL and runs reconcile_schema with create_schema=False when disabled."""
    driver = _RecordingSyncDriver()
    config = Pg8000Config(extension_config={"litestar": {"create_schema": False}})

    @contextmanager
    def _provide_session(*_args: Any, **_kwargs: Any) -> "Generator[_RecordingSyncDriver, None, None]":
        yield driver

    config.provide_session = _provide_session  # type: ignore[method-assign]
    store = Pg8000Store(config)
    reconcile_calls: list[tuple[list[str], bool, bool]] = []

    def _fake_ensure_schema_sync(
        _driver: Any, targets: Any, *, manage_schema: bool, create_schema: bool, assume_existing: bool
    ) -> None:
        assert manage_schema is True
        reconcile_calls.append(([target.table_name for target in targets], create_schema, assume_existing))

    monkeypatch.setattr(litestar_base_store, "ensure_schema_sync", _fake_ensure_schema_sync)

    await store.create_table()

    assert driver.executed_scripts == []
    assert driver.commit_calls == 0
    assert reconcile_calls == [(["litestar_session"], False, False)]


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("value", "expected_bytes", "expires_in", "expect_none_expiry", "expect_past_expiry"),
    [
        pytest.param("hello-session", b"hello-session", None, True, False, id="str-no-expiry"),
        pytest.param(b"\x00\x01payload", b"\x00\x01payload", 60, False, False, id="bytes-int-expiry"),
        pytest.param("delta-session", b"delta-session", dt.timedelta(seconds=90), False, False, id="timedelta-expiry"),
        pytest.param("expired-zero", b"expired-zero", 0, False, True, id="zero-expires-immediately"),
        pytest.param("expired-neg", b"expired-neg", -5, False, True, id="negative-expires-immediately"),
    ],
)
async def test_set_executes_on_conflict_upsert(
    value: "str | bytes",
    expected_bytes: bytes,
    expires_in: "int | dt.timedelta | None",
    expect_none_expiry: bool,
    expect_past_expiry: bool,
) -> None:
    """Verify set upserts session payloads via ON CONFLICT with expected parameter types and commit."""
    store, conn = _make_store_and_connection()
    before = dt.datetime.now(dt.UTC)

    await store.set("sess-1", value, expires_in=expires_in)

    assert len(conn.executed) == 1
    sql, params, _stream = conn.executed[0]
    assert "INSERT INTO litestar_session (session_id, data, expires_at)" in sql
    assert "ON CONFLICT (session_id)" in sql
    assert "DO UPDATE SET" in sql
    assert params[0] == "sess-1"
    assert params[1] == expected_bytes
    if expect_none_expiry:
        assert params[2] is None
    elif expect_past_expiry:
        assert isinstance(params[2], dt.datetime)
        assert params[2] <= before
    else:
        assert isinstance(params[2], dt.datetime)
        assert params[2] > before
    assert conn.commit_calls == 1
    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("renew_for", "expect_update"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero"),
        pytest.param(dt.timedelta(0), False, id="zero-timedelta"),
        pytest.param(-10, False, id="negative-int"),
        pytest.param(dt.timedelta(seconds=-5), False, id="negative-timedelta"),
        pytest.param(dt.timedelta(milliseconds=500), True, id="subsecond-timedelta"),
        pytest.param(30, True, id="positive-int"),
    ],
)
async def test_get_renewal_boundary(renew_for: "int | dt.timedelta | None", expect_update: bool) -> None:
    """Verify get executes a renewal UPDATE and commit only for positive durations on expiring rows."""
    store, conn = _make_store_and_connection()
    future = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=5)
    conn.queue_result(rows=[(bytearray(b"session-bytes"), future)])

    result = await store.get("sess-1", renew_for=renew_for)

    assert result == b"session-bytes"
    assert isinstance(result, bytes)
    assert len(conn.executed) == (2 if expect_update else 1)
    assert "SELECT data, expires_at FROM litestar_session" in conn.executed[0][0]
    assert conn.executed[0][1] == ("sess-1",)
    if expect_update:
        update_sql, update_params, _ = conn.executed[1]
        assert "UPDATE litestar_session" in update_sql
        assert isinstance(update_params[0], dt.datetime)
        assert update_params[1] == "sess-1"
        assert conn.commit_calls == 1
    else:
        assert conn.commit_calls == 0
    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1


@pytest.mark.anyio
async def test_get_permanent_session_does_not_renew_and_missing_returns_none() -> None:
    """Verify permanent sessions skip renewal UPDATEs and missing keys return None."""
    store, conn = _make_store_and_connection()
    conn.queue_result(rows=[(memoryview(b"permanent-data"), None)])

    permanent = await store.get("sess-perm", renew_for=60)
    assert permanent == b"permanent-data"
    assert len(conn.executed) == 1
    assert conn.commit_calls == 0

    conn.queue_result(rows=[])
    missing = await store.get("sess-missing", renew_for=60)
    assert missing is None
    assert len(conn.executed) == 2
    assert conn.commit_calls == 0
    assert conn.cursor_calls == conn.cursor_close_calls == 2


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("rows", "expected"), [pytest.param([(1,)], True, id="present"), pytest.param([], False, id="missing")]
)
async def test_exists(rows: list[tuple[Any, ...]], expected: bool) -> None:
    """Verify exists returns True when a non-expired row is fetched and False otherwise."""
    store, conn = _make_store_and_connection()
    conn.queue_result(rows=rows)

    assert await store.exists("sess-1") is expected
    assert "SELECT 1 FROM litestar_session" in conn.executed[0][0]
    assert conn.executed[0][1] == ("sess-1",)
    assert conn.commit_calls == 0
    assert conn.cursor_calls == conn.cursor_close_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("row_factory", "expected_kind"),
    [
        pytest.param(lambda now: [(now + dt.timedelta(seconds=120),)], "positive", id="future-aware-utc"),
        pytest.param(
            lambda now: [((now + dt.timedelta(seconds=120)).replace(tzinfo=None),)], "positive", id="future-naive-utc"
        ),
        pytest.param(lambda now: [(now - dt.timedelta(seconds=10),)], "zero", id="expired-aware-utc"),
        pytest.param(
            lambda now: [((now - dt.timedelta(seconds=10)).replace(tzinfo=None),)], "zero", id="expired-naive-utc"
        ),
        pytest.param(lambda _now: [(None,)], "none", id="permanent"),
        pytest.param(lambda _now: [], "none", id="missing"),
    ],
)
async def test_expires_in_scenarios(row_factory: Any, expected_kind: str) -> None:
    """Verify expires_in handles future, naive UTC, expired, permanent, and missing rows."""
    store, conn = _make_store_and_connection()
    now = dt.datetime.now(dt.UTC)
    conn.queue_result(rows=row_factory(now))

    remaining = await store.expires_in("sess-1")

    if expected_kind == "positive":
        assert isinstance(remaining, int)
        assert 100 <= remaining <= 125
    elif expected_kind == "zero":
        assert remaining == 0
    else:
        assert remaining is None
    assert conn.cursor_calls == conn.cursor_close_calls == 1


@pytest.mark.anyio
async def test_delete_and_delete_all() -> None:
    """Verify delete and delete_all execute DELETE statements, commit owned connections, and close cursors."""
    store, conn = _make_store_and_connection()

    await store.delete("sess-1")
    await store.delete_all()

    assert conn.executed[0][0] == "DELETE FROM litestar_session WHERE session_id = %s"
    assert conn.executed[0][1] == ("sess-1",)
    assert conn.executed[1][0] == "DELETE FROM litestar_session"
    assert conn.executed[1][1] == ()
    assert conn.commit_calls == 2
    assert conn.cursor_calls == conn.cursor_close_calls == 2


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("rowcount", "expected_count", "expect_log"),
    [
        pytest.param(3, 3, True, id="positive-rowcount"),
        pytest.param(0, 0, False, id="zero-rowcount"),
        pytest.param(-1, 0, False, id="negative-rowcount"),
        pytest.param(None, 0, False, id="none-rowcount"),
    ],
)
async def test_delete_expired_rowcount_and_logging(
    caplog: pytest.LogCaptureFixture, rowcount: int | None, expected_count: int, expect_log: bool
) -> None:
    """Verify delete_expired normalizes non-positive rowcounts and logs only when rows are deleted."""
    store, conn = _make_store_and_connection()
    conn._queued_results.append(([], None, rowcount))

    with caplog.at_level(logging.DEBUG, logger="sqlspec.extensions.litestar.store"):
        deleted = await store.delete_expired()

    assert deleted == expected_count
    assert conn.executed[0][0] == "DELETE FROM litestar_session WHERE expires_at <= CURRENT_TIMESTAMP"
    assert conn.commit_calls == 1
    assert conn.cursor_calls == conn.cursor_close_calls == 1
    cleanup_records = [rec for rec in caplog.records if rec.message == "Litestar sessions expired cleanup"]
    assert len(cleanup_records) == (1 if expect_log else 0)


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["set", "get_renew", "delete", "delete_all", "delete_expired"])
@pytest.mark.parametrize("is_borrowed", [pytest.param(False, id="owned"), pytest.param(True, id="borrowed")])
async def test_owned_vs_borrowed_connection_commit_gating(operation: str, is_borrowed: bool) -> None:
    """Verify mutations commit on owned connections and defer commits on borrowed request sessions."""
    target_store, owned_conn = _make_store_and_connection()
    target_conn = FakePg8000Connection() if is_borrowed else owned_conn
    borrowed_session = _BorrowedSyncSession(target_conn)
    future = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=5)

    if operation == "get_renew":
        target_conn.queue_result(rows=[(b"payload", future)])
    elif operation == "delete_expired":
        target_conn.queue_result(rows=[], rowcount=2)

    async def _invoke(store_obj: Pg8000Store) -> None:
        if operation == "set":
            await store_obj.set("sess-1", b"val", expires_in=60)
        elif operation == "get_renew":
            assert await store_obj.get("sess-1", renew_for=60) == b"payload"
        elif operation == "delete":
            await store_obj.delete("sess-1")
        elif operation == "delete_all":
            await store_obj.delete_all()
        elif operation == "delete_expired":
            assert await store_obj.delete_expired() == 2

    if is_borrowed:
        with request_session_scope():
            publish_request_session(target_store.config, borrowed_session)
            await _invoke(target_store)
    else:
        await _invoke(target_store)

    assert target_conn.commit_calls == (0 if is_borrowed else 1)
    assert target_conn.cursor_calls == target_conn.cursor_close_calls


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["set", "get_renew", "delete", "delete_all", "delete_expired"])
async def test_owned_autocommit_connection_skips_commit(operation: str) -> None:
    """Verify owned connections with autocommit=True do not send redundant COMMIT."""
    store, conn = _make_store_and_connection(autocommit=True)
    future = dt.datetime.now(dt.UTC) + dt.timedelta(minutes=5)

    if operation == "get_renew":
        conn.queue_result(rows=[(b"payload", future)])
    elif operation == "delete_expired":
        conn.queue_result(rows=[], rowcount=2)

    if operation == "set":
        await store.set("sess-1", b"val", expires_in=60)
    elif operation == "get_renew":
        assert await store.get("sess-1", renew_for=60) == b"payload"
    elif operation == "delete":
        await store.delete("sess-1")
    elif operation == "delete_all":
        await store.delete_all()
    elif operation == "delete_expired":
        assert await store.delete_expired() == 2

    assert conn.commit_calls == 0
    assert conn.autocommit is True
    assert conn.cursor_calls == conn.cursor_close_calls


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("operation", "expected_result"),
    [
        pytest.param("get", None, id="get"),
        pytest.param("delete", None, id="delete"),
        pytest.param("delete_all", None, id="delete_all"),
        pytest.param("exists", False, id="exists"),
        pytest.param("expires_in", None, id="expires_in"),
        pytest.param("delete_expired", 0, id="delete_expired"),
    ],
)
async def test_borrowed_in_transaction_42p01_uses_savepoint_and_rollback_to_savepoint(
    operation: str, expected_result: Any
) -> None:
    """Verify borrowed active transactions wrap 42P01-guarded queries in SAVEPOINT and roll back on 42P01."""
    store, _unused = _make_store_and_connection()
    err = make_pg_database_error(
        "42P01", 'relation "litestar_session" does not exist', error_cls=Pg8000ProgrammingError
    )

    def _handler(sql: str, _args: Any, _stream: Any) -> Any:
        if sql.startswith(("SAVEPOINT ", "ROLLBACK TO SAVEPOINT ", "RELEASE SAVEPOINT ")):
            return None
        return err

    active_conn = FakePg8000Connection(autocommit=False, execute_handler=_handler)
    active_conn._in_transaction = True
    borrowed_session = _BorrowedSyncSession(active_conn)

    with request_session_scope():
        publish_request_session(store.config, borrowed_session)
        result: Any = None
        if operation == "get":
            result = await store.get("sess-1", renew_for=30)
        elif operation == "delete":
            await store.delete("sess-1")
        elif operation == "delete_all":
            await store.delete_all()
        elif operation == "exists":
            result = await store.exists("sess-1")
        elif operation == "expires_in":
            result = await store.expires_in("sess-1")
        else:
            result = await store.delete_expired()

    assert result == expected_result
    executed_sql = [sql for sql, _, _ in active_conn.executed]
    assert executed_sql[0] == "SAVEPOINT sqlspec_litestar_store"
    assert executed_sql[-2:] == [
        "ROLLBACK TO SAVEPOINT sqlspec_litestar_store",
        "RELEASE SAVEPOINT sqlspec_litestar_store",
    ]
    assert active_conn.rollback_calls == 0
    assert active_conn.commit_calls == 0
    assert active_conn.cursor_calls == active_conn.cursor_close_calls == 1


@pytest.mark.anyio
async def test_borrowed_in_transaction_success_releases_savepoint() -> None:
    """Verify borrowed active transactions release the savepoint cleanly when no 42P01 occurs."""
    store, _unused = _make_store_and_connection()

    def _handler(sql: str, _args: Any, _stream: Any) -> Any:
        if sql.startswith(("SAVEPOINT ", "RELEASE SAVEPOINT ")):
            return None
        return ([(1,)], None, 1)

    active_conn = FakePg8000Connection(autocommit=False, execute_handler=_handler)
    active_conn._in_transaction = True
    borrowed_session = _BorrowedSyncSession(active_conn)

    with request_session_scope():
        publish_request_session(store.config, borrowed_session)
        assert await store.exists("sess-1") is True

    executed_sql = [sql for sql, _, _ in active_conn.executed]
    assert executed_sql[0] == "SAVEPOINT sqlspec_litestar_store"
    assert executed_sql[-1] == "RELEASE SAVEPOINT sqlspec_litestar_store"
    assert not any(sql.startswith("ROLLBACK TO SAVEPOINT") for sql in executed_sql)


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("operation", "expected_result"),
    [
        pytest.param("get", None, id="get"),
        pytest.param("delete", None, id="delete"),
        pytest.param("delete_all", None, id="delete_all"),
        pytest.param("exists", False, id="exists"),
        pytest.param("expires_in", None, id="expires_in"),
        pytest.param("delete_expired", 0, id="delete_expired"),
    ],
)
@pytest.mark.parametrize(
    ("owned", "autocommit", "expected_rollbacks"),
    [
        pytest.param(True, False, 1, id="owned-transactional"),
        pytest.param(True, True, 0, id="owned-autocommit"),
        pytest.param(False, False, 0, id="borrowed-transactional"),
    ],
)
async def test_undefined_table_42p01_recovery_and_rollback(
    operation: str, expected_result: Any, owned: bool, autocommit: bool, expected_rollbacks: int
) -> None:
    """Verify 42P01 recovers safely and rolls back only owned non-autocommit connections."""
    store, owned_conn = _make_store_and_connection(autocommit=autocommit)
    active_conn = owned_conn if owned else FakePg8000Connection(autocommit=autocommit)
    err = make_pg_database_error(
        "42P01", 'relation "litestar_session" does not exist', error_cls=Pg8000ProgrammingError
    )
    active_conn.queue_error(err)

    async def _run() -> Any:
        if operation == "get":
            return await store.get("sess-1", renew_for=30)
        if operation == "delete":
            return await store.delete("sess-1")
        if operation == "delete_all":
            return await store.delete_all()
        if operation == "exists":
            return await store.exists("sess-1")
        if operation == "expires_in":
            return await store.expires_in("sess-1")
        return await store.delete_expired()

    if owned:
        result = await _run()
    else:
        borrowed_session = _BorrowedSyncSession(active_conn)
        with request_session_scope():
            publish_request_session(store.config, borrowed_session)
            result = await _run()

    assert result == expected_result
    assert active_conn.rollback_calls == expected_rollbacks
    assert active_conn.commit_calls == 0
    assert active_conn.cursor_calls == active_conn.cursor_close_calls == 1


@pytest.mark.anyio
@pytest.mark.parametrize("operation", ["get", "delete", "delete_all", "exists", "expires_in", "delete_expired"])
@pytest.mark.parametrize(
    ("sqlstate", "message"),
    [
        pytest.param("42703", 'column "missing" does not exist', id="undefined-column"),
        pytest.param("23505", "duplicate key value violates unique constraint", id="unique-violation"),
    ],
)
async def test_non_42p01_errors_propagate(operation: str, sqlstate: str, message: str) -> None:
    """Verify database errors other than 42P01 propagate instead of being swallowed."""
    store, conn = _make_store_and_connection()
    conn.queue_error(make_pg_database_error(sqlstate, message, error_cls=Pg8000ProgrammingError))

    with pytest.raises(Pg8000ProgrammingError):
        if operation == "get":
            await store.get("sess-1")
        elif operation == "delete":
            await store.delete("sess-1")
        elif operation == "delete_all":
            await store.delete_all()
        elif operation == "exists":
            await store.exists("sess-1")
        elif operation == "expires_in":
            await store.expires_in("sess-1")
        else:
            await store.delete_expired()

    assert conn.rollback_calls == 0
    assert conn.cursor_calls == conn.cursor_close_calls == 1


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        pytest.param(
            Pg8000ProgrammingError({"C": "42P01", "M": 'relation "litestar_session" does not exist'}),
            True,
            id="error-response-mapping",
        ),
        pytest.param(_SqlStateError("missing relation", "42P01"), True, id="sqlstate-attr"),
        pytest.param(
            Pg8000ProgrammingError('ERROR 42P01: relation "litestar_session" does not exist'),
            True,
            id="string-42p01-with-missing-relation",
        ),
        pytest.param(
            Pg8000ProgrammingError({"C": "42703", "M": 'column "x" does not exist'}), False, id="wrong-sqlstate-mapping"
        ),
        pytest.param(_SqlStateError("duplicate key", "23505"), False, id="wrong-sqlstate-attr"),
        pytest.param(Pg8000ProgrammingError("42P01 without relation phrase"), False, id="string-42p01-only"),
        pytest.param(
            Pg8000ProgrammingError('relation "litestar_session" does not exist'),
            False,
            id="string-relation-without-code",
        ),
    ],
)
def test_is_undefined_table_error_detection(exc: BaseException, expected: bool) -> None:
    """Verify _is_undefined_table_error matches 42P01 mappings, sqlstate attributes, and formatted strings."""
    assert _is_undefined_table_error(exc) is expected


def _make_store_and_connection(
    *, litestar_settings: dict[str, Any] | None = None, autocommit: bool = False
) -> tuple[Pg8000Store, FakePg8000Connection]:
    conn = FakePg8000Connection(autocommit=autocommit)
    extension_config: dict[str, Any] = {"litestar": litestar_settings} if litestar_settings is not None else {}
    config = Pg8000Config(extension_config=cast("Any", extension_config))

    @contextmanager
    def _provide_connection(*_args: Any, **_kwargs: Any) -> "Generator[FakePg8000Connection, None, None]":
        yield conn

    config.provide_connection = _provide_connection  # type: ignore[method-assign]
    return Pg8000Store(config), conn
