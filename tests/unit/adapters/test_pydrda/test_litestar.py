"""Unit tests for the pyDRDA Litestar session stores.

Store behaviors run against ``PydrdaSyncStore`` and ``PydrdaAsyncStore`` through ``pydrda_mode``.
"""

import datetime as dt
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace
from typing import Any

import pytest
import sqlglot

import sqlspec.dialects.db2  # noqa: F401  # pyright: ignore[reportUnusedImport]
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL
from sqlspec.adapters.pydrda.litestar import PydrdaAsyncStore, PydrdaSyncStore
from sqlspec.adapters.pydrda.litestar.store import count_expired_sql, session_index_ddl
from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.adapters import resolve_extension_store_class
from tests.unit.adapters.test_pydrda._fakes import (
    FakeDrdaAioModule,
    FakeDrdaModule,
    FakePydrdaAsyncConnection,
    FakePydrdaConnection,
    FakePydrdaError,
    db2_description,
)
from tests.unit.adapters.test_pydrda.conftest import PydrdaDriverMode

pytestmark = pytest.mark.anyio


def _make_store(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    *cursors: Any,
    extension_config: dict[str, Any] | None = None,
    autocommit: bool = False,
    rollback_error: BaseException | None = None,
) -> tuple[
    PydrdaSyncStore | PydrdaAsyncStore,
    PydrdaSyncConfig | PydrdaAsyncConfig,
    FakePydrdaConnection | FakePydrdaAsyncConnection,
]:
    """Build a sync or async pyDRDA Litestar store backed by a scripted fake connection."""
    drda_module, aio_module = fake_drda
    connection = pydrda_mode.make_connection(cursors=cursors, rollback_error=rollback_error)
    connection_config: dict[str, Any] = {"host": "localhost", "database": "TESTDB", "autocommit": autocommit}
    if isinstance(connection, FakePydrdaAsyncConnection):
        aio_module._scripted.append(connection)
        async_config = PydrdaAsyncConfig(connection_config=connection_config, extension_config=extension_config)
        return PydrdaAsyncStore(async_config), async_config, connection
    drda_module._scripted.append(connection)
    sync_config = PydrdaSyncConfig(connection_config=connection_config, extension_config=extension_config)
    return PydrdaSyncStore(sync_config), sync_config, connection


def _utc_naive_now() -> dt.datetime:
    """Return the current naive-UTC timestamp."""
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def _assert_naive_utc_near(value: Any, expected: dt.datetime) -> None:
    """Assert that ``value`` is a naive datetime within one second of ``expected``."""
    assert isinstance(value, dt.datetime)
    assert value.tzinfo is None
    assert abs((value - expected).total_seconds()) < 1


def _session_cursor(pydrda_mode: PydrdaDriverMode, data: Any, expires_at: dt.datetime | None) -> Any:
    """Create a scripted cursor returning one session row."""
    return pydrda_mode.make_cursor(rows=[(data, expires_at)], description=db2_description("data", "expires_at"))


@pytest.mark.parametrize(
    ("raw_payload", "expected"),
    [(b"payload", b"payload"), (memoryview(b"view-bytes"), b"view-bytes"), (bytearray(b"array-bytes"), b"array-bytes")],
)
async def test_get_compares_expiry_with_bound_utc_now_and_coerces_bytes(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    raw_payload: Any,
    expected: bytes,
) -> None:
    """Reads compare expiry with a bound naive-UTC time and coerce binary buffers to bytes."""
    store, _, connection = _make_store(pydrda_mode, fake_drda, _session_cursor(pydrda_mode, raw_payload, None))

    result = await store.get("session-1")

    assert result == expected
    assert isinstance(result, bytes)
    [(sql, params)] = connection.executed
    assert "CURRENT TIMESTAMP" not in sql.upper()
    assert params[0] == "session-1"
    _assert_naive_utc_near(params[1], _utc_naive_now())
    assert connection.commits == 0


async def test_get_renews_with_bound_utc_times(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Renewing a session binds naive-UTC expiry and update times and commits."""
    stored_expiry = _utc_naive_now() + dt.timedelta(minutes=5)
    store, _, connection = _make_store(pydrda_mode, fake_drda, _session_cursor(pydrda_mode, b"payload", stored_expiry))

    assert await store.get("session-1", renew_for=120) == b"payload"

    (_, _), (renew_sql, renew_params) = connection.executed
    assert renew_sql.lstrip().upper().startswith("UPDATE")
    assert "CURRENT TIMESTAMP" not in renew_sql.upper()
    _assert_naive_utc_near(renew_params[0], _utc_naive_now() + dt.timedelta(seconds=120))
    _assert_naive_utc_near(renew_params[1], _utc_naive_now())
    assert renew_params[2] == "session-1"
    assert connection.commits == 1


@pytest.mark.parametrize(
    ("renew_for", "has_expiry", "expect_renew"),
    [
        pytest.param(None, True, False, id="none"),
        pytest.param(0, True, False, id="zero"),
        pytest.param(-1, True, False, id="negative"),
        pytest.param(dt.timedelta(0), True, False, id="zero-timedelta"),
        pytest.param(120, False, False, id="null-stored-expiry"),
        pytest.param(dt.timedelta(milliseconds=500), True, True, id="subsecond-timedelta"),
        pytest.param(30, True, True, id="positive-int"),
    ],
)
async def test_get_renews_only_for_positive_duration_with_expiry(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    renew_for: int | dt.timedelta | None,
    has_expiry: bool,
    expect_renew: bool,
) -> None:
    """Reads issue renewal UPDATE only when renew_for is positive and stored expiry is non-NULL."""
    stored_expiry = _utc_naive_now() + dt.timedelta(minutes=5) if has_expiry else None
    store, _, connection = _make_store(pydrda_mode, fake_drda, _session_cursor(pydrda_mode, b"payload", stored_expiry))

    assert await store.get("session-1", renew_for=renew_for) == b"payload"
    if expect_renew:
        assert len(connection.executed) == 2
        assert connection.executed[1][0].lstrip().upper().startswith("UPDATE")
        assert connection.commits == 1
    else:
        assert len(connection.executed) == 1
        assert connection.commits == 0


async def test_get_returns_none_for_missing_session(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """A missing or expired session reads as None without a renewal write."""
    store, _, connection = _make_store(pydrda_mode, fake_drda)

    assert await store.get("missing", renew_for=60) is None
    assert len(connection.executed) == 1
    assert connection.commits == 0


@pytest.mark.parametrize(
    ("value", "expires_in", "expected_bytes", "expected_seconds"),
    [
        ("value", dt.timedelta(seconds=60), b"value", 60),
        (b"raw-bytes", 120, b"raw-bytes", 120),
        ("forever", None, b"forever", None),
    ],
)
async def test_set_upserts_with_merge_blob_and_naive_utc(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    value: str | bytes,
    expires_in: int | dt.timedelta | None,
    expected_bytes: bytes,
    expected_seconds: int | None,
) -> None:
    """Upserts issue MERGE INTO from SYSIBM.SYSDUMMY1 with BLOB(10M) cast and naive-UTC timestamps."""
    store, _, connection = _make_store(pydrda_mode, fake_drda)

    await store.set("session-1", value, expires_in=expires_in)

    [(sql, params)] = connection.executed
    normalized = sql.upper()
    assert sql.lstrip().upper().startswith("MERGE INTO")
    assert "FROM SYSIBM.SYSDUMMY1" in normalized
    assert "CAST(? AS BLOB(10M))" in normalized
    assert "CURRENT TIMESTAMP" not in normalized
    assert params[0] == "session-1"
    assert params[1] == expected_bytes
    if expected_seconds is None:
        assert params[2] is None
    else:
        _assert_naive_utc_near(params[2], _utc_naive_now() + dt.timedelta(seconds=expected_seconds))
    _assert_naive_utc_near(params[3], _utc_naive_now())
    assert connection.commits == 1


@pytest.mark.parametrize("autocommit", [False, True])
async def test_delete_expired_uses_count_when_rowcount_negative(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], autocommit: bool
) -> None:
    """Negative pyDRDA rowcount falls back to the pre-delete count inside one transaction."""
    count_cursor = pydrda_mode.make_cursor(rows=[(3,)], description=db2_description("expired_count"))
    delete_cursor = pydrda_mode.make_cursor(rowcount=-1)
    store, _, connection = _make_store(pydrda_mode, fake_drda, count_cursor, delete_cursor, autocommit=autocommit)

    deleted = await store.delete_expired()

    assert deleted == 3
    (count_sql, count_params), (delete_sql, delete_params) = connection.executed
    assert count_sql == count_expired_sql("litestar_session")
    assert "CURRENT TIMESTAMP" not in count_sql.upper()
    assert "CURRENT TIMESTAMP" not in delete_sql.upper()
    assert "EXPIRES_AT <= ?" in delete_sql.upper()
    assert count_params[0] == delete_params[0]
    _assert_naive_utc_near(count_params[0], _utc_naive_now())
    assert connection.commits == 1


@pytest.mark.parametrize(("counted", "rowcount", "expected"), [(3, 2, 2), (3, 0, 0), (0, -1, 0)])
async def test_delete_expired_prefers_non_negative_rowcount(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    counted: int,
    rowcount: int,
    expected: int,
) -> None:
    """Non-negative driver rowcount takes precedence over the pre-delete count."""
    count_cursor = pydrda_mode.make_cursor(rows=[(counted,)], description=db2_description("expired_count"))
    delete_cursor = pydrda_mode.make_cursor(rowcount=rowcount)
    store, _, connection = _make_store(pydrda_mode, fake_drda, count_cursor, delete_cursor)

    assert await store.delete_expired() == expected
    assert connection.commits == 1


async def test_delete_expired_rolls_back_owned_session_on_error(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Owned sessions roll back on delete failure without committing."""
    count_cursor = pydrda_mode.make_cursor(rows=[(2,)], description=db2_description("expired_count"))
    failing_delete = pydrda_mode.make_cursor(error=FakePydrdaError("delete failed"))
    store, _, connection = _make_store(pydrda_mode, fake_drda, count_cursor, failing_delete)

    with pytest.raises(SQLSpecError, match="delete failed"):
        await store.delete_expired()

    assert connection.commits == 0
    assert connection.rollbacks >= 1


async def test_delete_expired_suppresses_rollback_error_on_owned_session(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Errors raised by rollback during owned cleanup failure are suppressed."""
    events: list[str] = []

    class _SyncFailingDriver:
        def begin(self) -> None:
            events.append("begin")

        def commit(self) -> None:
            events.append("commit")

        def rollback(self) -> None:
            events.append("rollback")
            raise RuntimeError("rollback boom")

        def select_value(self, _sql: str, _params: Any) -> int:
            events.append("count")
            return 2

        def execute(self, _sql: str, _params: Any) -> Any:
            events.append("delete")
            raise RuntimeError("delete boom")

    class _AsyncFailingDriver:
        async def begin(self) -> None:
            events.append("begin")

        async def commit(self) -> None:
            events.append("commit")

        async def rollback(self) -> None:
            events.append("rollback")
            raise RuntimeError("rollback boom")

        async def select_value(self, _sql: str, _params: Any) -> int:
            events.append("count")
            return 2

        async def execute(self, _sql: str, _params: Any) -> Any:
            events.append("delete")
            raise RuntimeError("delete boom")

    store, _, _ = _make_store(pydrda_mode, fake_drda)
    if pydrda_mode.is_async:

        @asynccontextmanager
        async def _owned_async(_self: Any) -> AsyncIterator[Any]:
            yield SimpleNamespace(session=_AsyncFailingDriver(), owned=True)

        monkeypatch.setattr(type(store), "_store_session", _owned_async)
    else:

        @contextmanager
        def _owned_sync(_self: Any) -> Any:
            yield SimpleNamespace(session=_SyncFailingDriver(), owned=True)

        monkeypatch.setattr(type(store), "_store_session_sync", _owned_sync)

    with pytest.raises(RuntimeError, match="delete boom"):
        await store.delete_expired()

    assert events == ["begin", "count", "delete", "rollback"]


async def test_delete_expired_borrowed_session_skips_transaction_control(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Borrowed sessions do not call begin, commit, or rollback during expired cleanup."""
    events: list[str] = []

    class _SyncBorrowedDriver:
        def begin(self) -> None:
            events.append("begin")

        def commit(self) -> None:
            events.append("commit")

        def rollback(self) -> None:
            events.append("rollback")

        def select_value(self, _sql: str, _params: Any) -> int:
            events.append("count")
            return 4

        def execute(self, _sql: str, _params: Any) -> Any:
            events.append("delete")
            return SimpleNamespace(rows_affected=-1)

    class _AsyncBorrowedDriver:
        async def begin(self) -> None:
            events.append("begin")

        async def commit(self) -> None:
            events.append("commit")

        async def rollback(self) -> None:
            events.append("rollback")

        async def select_value(self, _sql: str, _params: Any) -> int:
            events.append("count")
            return 4

        async def execute(self, _sql: str, _params: Any) -> Any:
            events.append("delete")
            return SimpleNamespace(rows_affected=-1)

    store, _, _ = _make_store(pydrda_mode, fake_drda)
    if pydrda_mode.is_async:

        @asynccontextmanager
        async def _borrowed_async(_self: Any) -> AsyncIterator[Any]:
            yield SimpleNamespace(session=_AsyncBorrowedDriver(), owned=False)

        monkeypatch.setattr(type(store), "_store_session", _borrowed_async)
    else:

        @contextmanager
        def _borrowed_sync(_self: Any) -> Any:
            yield SimpleNamespace(session=_SyncBorrowedDriver(), owned=False)

        monkeypatch.setattr(type(store), "_store_session_sync", _borrowed_sync)

    assert await store.delete_expired() == 4
    assert events == ["count", "delete"]


async def test_delete_and_delete_all_commit(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Deletes bind the session key and commit their unit of work."""
    store, _, connection = _make_store(pydrda_mode, fake_drda)

    await store.delete("session-1")
    await store.delete_all()

    (delete_sql, delete_params), (delete_all_sql, delete_all_params) = connection.executed
    assert delete_sql == "DELETE FROM litestar_session WHERE session_id = ?"
    assert delete_params == ("session-1",)
    assert delete_all_sql == "DELETE FROM litestar_session"
    assert not delete_all_params
    assert connection.commits == 2


@pytest.mark.parametrize(("rows", "expected"), [([(1,)], True), ([], False)])
async def test_exists_binds_utc_now(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    rows: list[tuple[int]],
    expected: bool,
) -> None:
    """Existence checks compare expiry with a bound naive-UTC time."""
    cursor = pydrda_mode.make_cursor(rows=rows, description=db2_description("present"))
    store, _, connection = _make_store(pydrda_mode, fake_drda, cursor)

    assert await store.exists("session-1") is expected

    [(sql, params)] = connection.executed
    assert "CURRENT TIMESTAMP" not in sql.upper()
    assert params[0] == "session-1"
    _assert_naive_utc_near(params[1], _utc_naive_now())


@pytest.mark.parametrize(
    ("offset_seconds", "aware", "expected_range"),
    [(90, False, (88, 90)), (90, True, (88, 90)), (-30, False, (0, 0)), (None, False, None)],
)
async def test_expires_in_reads_stored_expiry(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    offset_seconds: int | None,
    aware: bool,
    expected_range: tuple[int, int] | None,
) -> None:
    """Remaining lifetime computes non-negative seconds from stored expiry or None."""
    stored_expiry: dt.datetime | None
    if offset_seconds is None:
        stored_expiry = None
    elif aware:
        stored_expiry = dt.datetime.now(dt.UTC) + dt.timedelta(seconds=offset_seconds)
    else:
        stored_expiry = _utc_naive_now() + dt.timedelta(seconds=offset_seconds)
    cursor = pydrda_mode.make_cursor(rows=[(stored_expiry,)], description=db2_description("expires_at"))
    store, _, _ = _make_store(pydrda_mode, fake_drda, cursor)

    remaining = await store.expires_in("session-1")

    if expected_range is None:
        assert remaining is None
    else:
        assert remaining is not None
        assert expected_range[0] <= remaining <= expected_range[1]


async def test_create_table_creates_missing_table_and_index(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Missing table and index emit CREATE TABLE and CREATE INDEX after catalog probes."""
    store, _, connection = _make_store(pydrda_mode, fake_drda)

    if isinstance(store, PydrdaAsyncStore):
        await store._create_table()
    else:
        store._create_table()

    assert [sql.split()[0].upper() for sql, _ in connection.executed] == ["SELECT", "CREATE", "SELECT", "CREATE"]
    assert connection.executed[0] == (TABLE_EXISTS_SQL, (None, "LITESTAR_SESSION"))
    assert connection.executed[2] == (INDEX_EXISTS_SQL, (None, "IX_LITESTAR_SESSION_EXP"))
    assert connection.commits == 1


@pytest.mark.parametrize(
    ("table_name", "expected_schema", "expected_table", "expected_index"),
    [
        ("litestar_session", None, "LITESTAR_SESSION", "IX_LITESTAR_SESSION_EXP"),
        ("AppSessions", None, "APPSESSIONS", "IX_APPSESSIONS_EXP"),
        ("app.litestar_session", "APP", "LITESTAR_SESSION", "IX_LITESTAR_SESSION_EXP"),
    ],
)
async def test_create_table_skips_existing_and_folds_catalog_names(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    table_name: str,
    expected_schema: str | None,
    expected_table: str,
    expected_index: str,
) -> None:
    """Catalog probes fold unquoted names to uppercase and skip DDL when objects exist."""
    present_table = pydrda_mode.make_cursor(rows=[(1,)], description=db2_description("1"))
    present_index = pydrda_mode.make_cursor(rows=[(1,)], description=db2_description("1"))
    store, _, connection = _make_store(
        pydrda_mode,
        fake_drda,
        present_table,
        present_index,
        extension_config={"litestar": {"session_table": table_name}},
    )

    if isinstance(store, PydrdaAsyncStore):
        await store._create_table()
    else:
        store._create_table()

    assert [sql.split()[0].upper() for sql, _ in connection.executed] == ["SELECT", "SELECT"]
    assert connection.executed[0] == (TABLE_EXISTS_SQL, (expected_schema, expected_table))
    assert connection.executed[1] == (INDEX_EXISTS_SQL, (expected_schema, expected_index))
    assert connection.commits == 1


@pytest.mark.parametrize("create_schema_enabled", [False, True])
async def test_create_table_respects_create_schema_enabled(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    monkeypatch: pytest.MonkeyPatch,
    create_schema_enabled: bool,
) -> None:
    """create_table honors create_schema_enabled and passes assume_existing to reconcile_schema."""
    reconcile_calls: list[bool] = []
    present_table = pydrda_mode.make_cursor(rows=[(1,)], description=db2_description("1"))
    present_index = pydrda_mode.make_cursor(rows=[(1,)], description=db2_description("1"))
    store, _, connection = _make_store(pydrda_mode, fake_drda, present_table, present_index)

    async def _fake_reconcile(_self: Any, *, assume_existing: bool = False) -> None:
        reconcile_calls.append(assume_existing)

    monkeypatch.setattr(type(store), "create_schema_enabled", property(lambda _self: create_schema_enabled))
    monkeypatch.setattr(type(store), "reconcile_schema", _fake_reconcile)

    await store.create_table()

    if create_schema_enabled:
        assert reconcile_calls == [True]
        assert len(connection.executed) == 2
    else:
        assert reconcile_calls == [False]
        assert connection.executed == []


@pytest.mark.parametrize(
    ("table_name", "expected_schema", "expected_table", "expected_index_ddl"),
    [
        (
            "litestar_session",
            None,
            "LITESTAR_SESSION",
            "CREATE INDEX IX_LITESTAR_SESSION_EXP ON litestar_session(expires_at)",
        ),
        (
            "app.litestar_session",
            "APP",
            "LITESTAR_SESSION",
            'CREATE INDEX "APP"."IX_LITESTAR_SESSION_EXP" ON app.litestar_session(expires_at)',
        ),
    ],
)
async def test_companion_indexes_and_downgrade_drops(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    table_name: str,
    expected_schema: str | None,
    expected_table: str,
    expected_index_ddl: str,
) -> None:
    """Companion indexes and downgrade drops emit catalog-folded Db2 metadata."""
    store, _, _ = _make_store(pydrda_mode, fake_drda, extension_config={"litestar": {"session_table": table_name}})

    [companion] = store.get_companion_indexes()
    assert companion.name == "IX_LITESTAR_SESSION_EXP"
    assert companion.table == expected_table
    assert companion.schema == expected_schema
    assert companion.ddl == expected_index_ddl
    assert session_index_ddl(table_name) == expected_index_ddl

    [drop] = store.downgrade_drops()
    assert drop.statement == f"DROP TABLE {table_name}"
    assert drop.exists_sql == TABLE_EXISTS_SQL
    assert drop.exists_parameters == (expected_schema, expected_table)


@pytest.mark.parametrize("bad_table_name", ["", "a.b.c", "app.", ".litestar_session", "bad;drop"])
def test_invalid_table_names_rejected(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], bad_table_name: str
) -> None:
    """Malformed or multi-dot session table names raise ValueError."""
    with pytest.raises(ValueError, match=r"(Invalid table name|Table name cannot be empty)"):
        _make_store(pydrda_mode, fake_drda, extension_config={"litestar": {"session_table": bad_table_name}})


async def test_table_ddl_round_trips_through_db2_dialect(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """The session DDL parses and renders cleanly through the Db2 SQLGlot dialect."""
    store, _, _ = _make_store(pydrda_mode, fake_drda)

    rendered = sqlglot.parse_one(store._table_ddl(), read="db2").sql(dialect="db2")

    assert "BLOB(10M)" in rendered
    assert "DEFAULT CURRENT TIMESTAMP" in rendered
    assert store._drop_table_sql() == ["DROP TABLE litestar_session"]


@pytest.mark.parametrize(
    ("config_cls", "expected_store_cls"), [(PydrdaSyncConfig, PydrdaSyncStore), (PydrdaAsyncConfig, PydrdaAsyncStore)]
)
def test_resolve_extension_store_class(
    config_cls: type[PydrdaSyncConfig] | type[PydrdaAsyncConfig],
    expected_store_cls: type[PydrdaSyncStore] | type[PydrdaAsyncStore],
) -> None:
    """Extension store resolution maps pyDRDA configs to their matching Litestar store classes."""
    cfg = config_cls(connection_config={"host": "localhost", "database": "TESTDB"})

    resolved = resolve_extension_store_class(
        cfg, extension="litestar", store_attr="litestar_store_class", store_suffix="Store"
    )

    assert resolved is expected_store_cls
    assert expected_store_cls.adapter_name == "pydrda"
    assert expected_store_cls.__slots__ == ()
