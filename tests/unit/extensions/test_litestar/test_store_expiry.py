"""Expiry and renewal unit tests for Litestar SQLSpec stores."""

from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest
from litestar import Litestar, get
from litestar.config.response_cache import ResponseCacheConfig
from litestar.testing import AsyncTestClient

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.aiosqlite.litestar import AiosqliteStore
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.litestar import SqliteStore
from sqlspec.extensions.litestar.store import BaseSQLSpecStore

pytest.importorskip("litestar")


class _DummyStore(BaseSQLSpecStore[Any]):
    """Minimal BaseSQLSpecStore concrete stub for base helper testing."""

    async def get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
        return None

    async def set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
        return None

    async def delete(self, key: str) -> None:
        return None

    async def delete_all(self) -> None:
        return None

    async def exists(self, key: str) -> bool:
        return False

    async def expires_in(self, key: str) -> int | None:
        return None

    async def delete_expired(self) -> int:
        return 0

    async def create_table(self) -> None:
        return None

    def _table_ddl(self) -> str:
        return ""

    def _drop_table_sql(self) -> list[str]:
        return []


@pytest.fixture(params=["sqlite", "aiosqlite"])
async def live_store(request: pytest.FixtureRequest, tmp_path: Path) -> AsyncIterator[SqliteStore | AiosqliteStore]:
    """Create a real SQLite or Aiosqlite Litestar store backed by a temporary database file."""
    database = str(tmp_path / f"{request.param}_expiry.db")
    if request.param == "sqlite":
        config = SqliteConfig(connection_config={"database": database})
        store: SqliteStore | AiosqliteStore = SqliteStore(config)
        await store.create_table()
        try:
            yield store
        finally:
            config.close_pool()
    else:
        async_config = AiosqliteConfig(connection_config={"database": database})
        store = AiosqliteStore(async_config)
        await store.create_table()
        try:
            yield store
        finally:
            await async_config.close_pool()


@pytest.mark.parametrize(
    ("expires_in", "expectation"),
    [
        pytest.param(None, "none", id="none"),
        pytest.param(0, "past", id="zero-int"),
        pytest.param(timedelta(0), "past", id="zero-timedelta"),
        pytest.param(-1, "past", id="negative-int"),
        pytest.param(timedelta(seconds=-5), "past", id="negative-timedelta"),
        pytest.param(timedelta(milliseconds=250), "subsecond-future", id="subsecond-timedelta"),
        pytest.param(30, "future", id="positive-int"),
    ],
)
def test_base_store_calculate_expires_at(expires_in: int | timedelta | None, expectation: str) -> None:
    """BaseSQLSpecStore._calculate_expires_at maps non-positive TTLs to a past UTC timestamp and None to None."""
    store = _DummyStore(object())

    before = datetime.now(UTC)
    result = store._calculate_expires_at(expires_in)
    after = datetime.now(UTC)

    if expectation == "none":
        assert result is None
    elif expectation == "past":
        assert result is not None
        assert result.tzinfo == UTC
        assert before - timedelta(seconds=1) <= result <= after - timedelta(seconds=1)
    elif expectation == "subsecond-future":
        assert result is not None
        assert result.tzinfo == UTC
        assert before + timedelta(milliseconds=200) <= result <= after + timedelta(milliseconds=300)
    else:
        assert result is not None
        assert result.tzinfo == UTC
        assert before + timedelta(seconds=29) <= result <= after + timedelta(seconds=31)


@pytest.mark.parametrize(
    ("renew_for", "expected"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero-int"),
        pytest.param(timedelta(0), False, id="zero-timedelta"),
        pytest.param(-1, False, id="negative-int"),
        pytest.param(timedelta(seconds=-1), False, id="negative-timedelta"),
        pytest.param(timedelta(milliseconds=250), True, id="subsecond-timedelta"),
        pytest.param(30, True, id="positive-int"),
    ],
)
def test_base_store_is_renewal_requested(renew_for: int | timedelta | None, expected: bool) -> None:
    """BaseSQLSpecStore._is_renewal_requested returns True strictly for positive durations."""
    store = _DummyStore(object())

    assert store._is_renewal_requested(renew_for) is expected


@pytest.mark.parametrize(
    "expires_in",
    [
        pytest.param(0, id="zero-int"),
        pytest.param(timedelta(0), id="zero-timedelta"),
        pytest.param(-1, id="negative-int"),
        pytest.param(timedelta(seconds=-5), id="negative-timedelta"),
    ],
)
async def test_live_store_non_positive_expires_in_expires_immediately(
    live_store: SqliteStore | AiosqliteStore, expires_in: int | timedelta
) -> None:
    """Setting a key with zero or negative expires_in makes it immediately expired and cleanable."""
    await live_store.set("ephemeral", b"payload", expires_in=expires_in)

    assert not await live_store.exists("ephemeral")
    assert await live_store.expires_in("ephemeral") == 0
    assert await live_store.get("ephemeral") is None
    assert await live_store.delete_expired() == 1
    assert await live_store.expires_in("ephemeral") is None


@pytest.mark.parametrize("initial_expires_in", [pytest.param(None, id="permanent"), pytest.param(60, id="active")])
@pytest.mark.parametrize(
    "zero_expires_in", [pytest.param(0, id="zero-int"), pytest.param(timedelta(0), id="zero-timedelta")]
)
async def test_live_store_overwrite_with_zero_ttl_expires_immediately(
    live_store: SqliteStore | AiosqliteStore, initial_expires_in: int | None, zero_expires_in: int | timedelta
) -> None:
    """Overwriting an active or permanent key with expires_in=0 or timedelta(0) expires it immediately."""
    await live_store.set("existing", b"initial", expires_in=initial_expires_in)
    assert await live_store.get("existing") == b"initial"

    await live_store.set("existing", b"replaced", expires_in=zero_expires_in)

    assert not await live_store.exists("existing")
    assert await live_store.expires_in("existing") == 0
    assert await live_store.get("existing") is None


@pytest.mark.parametrize(
    "renew_for",
    [
        pytest.param(0, id="zero-int"),
        pytest.param(timedelta(0), id="zero-timedelta"),
        pytest.param(-5, id="negative-int"),
    ],
)
async def test_live_store_non_positive_renew_for_preserves_expiry(
    live_store: SqliteStore | AiosqliteStore, renew_for: int | timedelta
) -> None:
    """Reading with zero or negative renew_for returns the value without altering its expiry window."""
    await live_store.set("renewable", b"payload", expires_in=20)
    before = await live_store.expires_in("renewable")
    assert before is not None

    assert await live_store.get("renewable", renew_for=renew_for) == b"payload"
    after = await live_store.expires_in("renewable")
    assert after is not None
    assert 0 < after <= before


@pytest.mark.parametrize(
    ("default_expiration", "expected_calls"),
    [pytest.param(0, 2, id="zero-does-not-cache"), pytest.param(None, 1, id="none-caches-indefinitely")],
)
async def test_response_cache_config_expiration_parity(
    live_store: SqliteStore | AiosqliteStore, default_expiration: int | None, expected_calls: int
) -> None:
    """ResponseCacheConfig(default_expiration=0) does not cache indefinitely while None caches across requests."""
    calls = 0

    @get("/cached", cache=True)
    async def cached_route() -> dict[str, int]:
        nonlocal calls
        calls += 1
        return {"calls": calls}

    app = Litestar(
        route_handlers=[cached_route],
        response_cache_config=ResponseCacheConfig(default_expiration=default_expiration, store="cache"),
        stores={"cache": live_store},
        openapi_config=None,
    )
    async with AsyncTestClient(app=app) as client:
        first = await client.get("/cached")
        second = await client.get("/cached")

    assert first.status_code == 200
    assert second.status_code == 200
    assert calls == expected_calls


@pytest.mark.parametrize(
    "table_name", ["sess\n", "sess;drop table x", "sess\x00", "se\u017f\u017f", "", "1sess", "a b"]
)
def test_invalid_table_name_rejected(table_name: str) -> None:
    with pytest.raises(ValueError, match=r"Table name|Invalid table name"):
        BaseSQLSpecStore._ensure_table_name(table_name)


@pytest.mark.parametrize("table_name", ["sess", "litestar_session", "_x1"])
def test_valid_table_name_accepted(table_name: str) -> None:
    BaseSQLSpecStore._ensure_table_name(table_name)


def test_row_value_supports_subscriptable_record_rows() -> None:
    """_row_value extracts values from C-style subscriptable records not inheriting Mapping or tuple."""

    class _RecordLike:
        def __init__(self, values: dict[str, object]) -> None:
            self._values = values
            self._ordered = tuple(values.values())

        def __getitem__(self, key: str | int) -> object:
            if isinstance(key, int):
                return self._ordered[key]
            return self._values[key]

    record = _RecordLike({"data": b"payload", "expires_at": 42})
    assert BaseSQLSpecStore._row_value(record, "data", 0) == b"payload"
    assert BaseSQLSpecStore._row_value(record, "expires_at", 1) == 42

    upper_record = _RecordLike({"DATA": b"upper-payload"})
    assert BaseSQLSpecStore._row_value(upper_record, "data", 0) == b"upper-payload"

    class _IndexOnlyRow:
        def __init__(self, values: tuple[object, ...]) -> None:
            self._values = values

        def __getitem__(self, key: int) -> object:
            return self._values[key]

    index_row = _IndexOnlyRow((b"indexed", 99))
    assert BaseSQLSpecStore._row_value(index_row, "data", 0) == b"indexed"
    assert BaseSQLSpecStore._row_value(index_row, "expires_at", 1) == 99


@pytest.mark.parametrize(
    "store_cls",
    [
        "MySQLSyncStoreBase",
        "MySQLAsyncStoreBase",
        "PostgresSyncStoreBase",
        "PostgresAsyncStoreBase",
        "SqliteSyncStoreBase",
        "SqliteAsyncStoreBase",
        "TsqlSyncStoreBase",
    ],
)
def test_renew_sql_templates_guard_unexpired_non_null_rows(store_cls: str) -> None:
    """Every base store renew template requires a non-null, unexpired expires_at value."""
    from sqlspec.extensions.litestar import store as store_mod

    template: str = getattr(store_mod, store_cls)._renew_sql_template
    upper = template.upper()
    assert "EXPIRES_AT IS NOT NULL" in upper
    assert "EXPIRES_AT >" in upper


def test_base_sync_store_create_table_calls_prepare_schema_sync() -> None:
    """BaseSyncSQLSpecStore._create_table invokes prepare_schema_sync(driver) before executing DDL."""
    from contextlib import contextmanager
    from types import SimpleNamespace

    from sqlspec.extensions.litestar.store import BaseSyncSQLSpecStore

    events: list[str] = []

    class _FakeDriver:
        def execute_script(self, _sql: str) -> None:
            events.append("execute")

        def commit(self) -> None:
            events.append("commit")

    class _FakeConfig:
        @contextmanager
        def provide_session(self) -> Any:
            yield _FakeDriver()

    class _PreparingSyncStore(BaseSyncSQLSpecStore[Any]):
        def prepare_schema_sync(self, driver: Any) -> None:
            assert driver is not None
            events.append("prepare")

        def _table_ddl(self) -> str:
            return "CREATE TABLE litestar_session (session_id TEXT PRIMARY KEY)"

        def _drop_table_sql(self) -> list[str]:
            return []

        def _get(self, key: str, renew_for: int | timedelta | None = None) -> bytes | None:
            return None

        def _set(self, key: str, value: str | bytes, expires_in: int | timedelta | None = None) -> None:
            return None

        def _delete(self, key: str) -> None:
            return None

        def _delete_all(self) -> None:
            return None

        def _exists(self, key: str) -> bool:
            return False

        def _expires_in(self, key: str) -> int | None:
            return None

        def _delete_expired(self) -> int:
            return 0

    _PreparingSyncStore(SimpleNamespace(provide_session=_FakeConfig().provide_session))._create_table()
    assert events == ["prepare", "execute", "commit"]


@pytest.mark.parametrize(
    ("owned", "has_commit", "row", "expected_commits", "expected_result"),
    [
        pytest.param(True, True, {"data": b"renewed"}, 1, b"renewed", id="owned-transactional"),
        pytest.param(False, True, {"data": b"renewed"}, 0, b"renewed", id="borrowed-transactional"),
        pytest.param(True, False, {"data": b"renewed"}, 0, b"renewed", id="owned-no-commit"),
        pytest.param(True, True, None, 0, None, id="missing-row"),
    ],
)
async def test_async_cursor_store_renew_returning_commit_contract(
    owned: bool, has_commit: bool, row: dict[str, bytes] | None, expected_commits: int, expected_result: bytes | None
) -> None:
    """AsyncCursorSQLSpecStore.get commits owned transactional connections on renew-returning updates."""
    from contextlib import asynccontextmanager
    from types import SimpleNamespace

    from sqlspec.extensions.litestar.store import AsyncCursorSQLSpecStore, _StoreConnection

    commits = 0

    class _ConnWithCommit:
        async def commit(self) -> None:
            nonlocal commits
            commits += 1

    class _ConnWithoutCommit:
        pass

    class _RenewReturningStore(AsyncCursorSQLSpecStore[Any]):
        _renew_returning_sql_template = "UPDATE {table} SET expires_at = $1 WHERE session_id = $2 RETURNING data"

        def _table_ddl(self) -> str:
            return "CREATE TABLE litestar_session (session_id TEXT PRIMARY KEY, data BLOB, expires_at TEXT)"

        def _drop_table_sql(self) -> list[str]:
            return []

        @asynccontextmanager
        async def _store_connection(self, *, read_only: bool = False) -> AsyncIterator[Any]:
            _ = read_only
            yield _StoreConnection(_ConnWithCommit() if has_commit else _ConnWithoutCommit(), owned)

        async def _fetch_one_async(
            self, conn: Any, sql: Any, params: tuple[Any, ...] = (), *, dict_cursor: bool = False
        ) -> Any:
            _ = conn, sql, params, dict_cursor
            return row

    store = _RenewReturningStore(SimpleNamespace(extension_config={}))

    result = await store.get("session-1", renew_for=60)

    assert result == expected_result
    assert commits == expected_commits
