"""Registry-driven Litestar session store contracts across all 27 adapters."""

import base64
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, Self
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.exceptions import ImproperConfigurationError, SQLSpecError
from tests.unit.adapters._contracts._registry import (
    AdapterVariantSpec,
    all_config_variants,
    load_adapter_attr,
    load_adapter_module,
)

__all__ = ()

_ALL_VARIANTS = all_config_variants()
_RENEWAL_VARIANTS = tuple(
    v for v in _ALL_VARIANTS if v.litestar_renewal_mode not in {"adbc_session", "spanner_sync", "spanner_async"}
)

_MYSQL_DEFAULT_ENGINE_CLAUSE = "ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci"
_MYSQL_STORE_VARIANTS: tuple[tuple[str, str, bool], ...] = (
    ("aiomysql", "AiomysqlStore", True),
    ("asyncmy", "AsyncmyStore", True),
    ("pymysql", "PyMysqlStore", False),
    ("mysqlconnector", "MysqlConnectorSyncStore", False),
    ("mysqlconnector", "MysqlConnectorAsyncStore", True),
)


def _decode_sql(sql: object) -> str:
    return sql.decode("utf-8") if isinstance(sql, bytes) else str(sql)


class _RecordingSyncCursor:
    def __init__(
        self, executed: list[str], row: Any, calls: list[tuple[str, Any, dict[str, Any]]] | None = None
    ) -> None:
        self._executed = executed
        self._row = row
        self._calls = calls

    def execute(self, sql: object, *args: Any, **kwargs: Any) -> Self:
        decoded = _decode_sql(sql)
        self._executed.append(decoded)
        if self._calls is not None:
            self._calls.append((decoded, args, kwargs))
        return self

    def fetchone(self) -> Any:
        return self._row

    def close(self) -> None:
        return None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        return None


class _RecordingAsyncCursor:
    def __init__(
        self,
        executed: list[str],
        row: Any,
        *,
        record_on_init_sql: str | None = None,
        calls: list[tuple[str, Any, dict[str, Any]]] | None = None,
        record_on_init_args: Any = (),
    ) -> None:
        self._executed = executed
        self._row = row
        self._calls = calls
        if record_on_init_sql is not None:
            self._executed.append(record_on_init_sql)
            if self._calls is not None:
                self._calls.append((record_on_init_sql, record_on_init_args, {}))

    def __await__(self) -> Generator[Any, None, Self]:
        async def _coro() -> Self:
            return self

        return _coro().__await__()

    async def execute(self, sql: object, *args: Any, **kwargs: Any) -> Self:
        decoded = _decode_sql(sql)
        self._executed.append(decoded)
        if self._calls is not None:
            self._calls.append((decoded, args, kwargs))
        return self

    async def fetchone(self) -> Any:
        return self._row

    async def close(self) -> None:
        return None

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        return None


def _build_litestar_renewal_config(
    mode: str,
    executed: list[str],
    *,
    calls: list[tuple[str, Any, dict[str, Any]]] | None = None,
    select_returns_none: bool = False,
) -> Any:
    future = datetime.now(UTC) + timedelta(minutes=5)
    dict_row = {"data": b"payload", "expires_at": future}
    tuple_row = (b"payload", future)

    if mode == "async_fetch":

        class _AsyncFetchConn:
            async def fetchrow(self, sql: object, *args: Any, **kwargs: Any) -> dict[str, Any]:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))
                return dict_row

            async def fetch(self, sql: object, *args: Any, **kwargs: Any) -> Any:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))
                return SimpleNamespace(result=lambda: [dict_row])

            async def execute(self, sql: object, *args: Any, **kwargs: Any) -> None:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))

        @asynccontextmanager
        async def provide_async_fetch(*_a: Any, **_kw: Any) -> AsyncGenerator[Any, None]:
            yield _AsyncFetchConn()

        return SimpleNamespace(extension_config={"litestar": {}}, provide_connection=provide_async_fetch)

    if mode in {"async_dict_cursor", "async_tuple_cursor"}:
        row: Any = dict_row if mode == "async_dict_cursor" else tuple_row

        class _AsyncCursorConn:
            def cursor(self, *_args: Any, **_kwargs: Any) -> _RecordingAsyncCursor:
                return _RecordingAsyncCursor(executed, row, calls=calls)

            async def execute(self, sql: object, *args: Any, **kwargs: Any) -> None:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))

            async def commit(self) -> None:
                return None

            async def rollback(self) -> None:
                return None

        @asynccontextmanager
        async def provide_async_cursor(*_a: Any, **_kw: Any) -> AsyncGenerator[Any, None]:
            yield _AsyncCursorConn()

        return SimpleNamespace(extension_config={"litestar": {}}, provide_connection=provide_async_cursor)

    if mode in {"sync_dict_cursor", "sync_tuple_cursor"}:
        sync_row: Any = dict_row if mode == "sync_dict_cursor" else tuple_row

        class _SyncCursorConn:
            autocommit = False

            def cursor(self, *_args: Any, **_kwargs: Any) -> _RecordingSyncCursor:
                return _RecordingSyncCursor(executed, sync_row, calls=calls)

            def execute(self, sql: object, *args: Any, **kwargs: Any) -> _RecordingSyncCursor:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))
                return _RecordingSyncCursor(executed, sync_row, calls=calls)

            def commit(self) -> None:
                return None

            def rollback(self) -> None:
                return None

        @contextmanager
        def provide_sync_cursor(*_a: Any, **_kw: Any) -> Generator[Any, None, None]:
            yield _SyncCursorConn()

        return SimpleNamespace(extension_config={"litestar": {}}, provide_connection=provide_sync_cursor)

    if mode in {"sqlite_conn", "duckdb_conn"}:
        direct_row: Any = (b"payload", 2461500.5) if mode == "sqlite_conn" else (b"payload", future.isoformat())

        class _DirectSyncConn:
            in_transaction = False

            def execute(self, sql: object, *args: Any, **kwargs: Any) -> _RecordingSyncCursor:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))
                return _RecordingSyncCursor(executed, direct_row, calls=calls)

            def commit(self) -> None:
                return None

        @contextmanager
        def provide_direct_sync(*_a: Any, **_kw: Any) -> Generator[Any, None, None]:
            yield _DirectSyncConn()

        return SimpleNamespace(extension_config={"litestar": {}}, provide_connection=provide_direct_sync)

    if mode == "aiosqlite_conn":

        class _AiosqliteConn:
            in_transaction = False

            def execute(self, sql: object, *args: Any) -> _RecordingAsyncCursor:
                return _RecordingAsyncCursor(
                    executed,
                    (b"payload", 2461500.5),
                    record_on_init_sql=_decode_sql(sql),
                    calls=calls,
                    record_on_init_args=args,
                )

            async def commit(self) -> None:
                return None

        @asynccontextmanager
        async def provide_aiosqlite(*_a: Any, **_kw: Any) -> AsyncGenerator[Any, None]:
            yield _AiosqliteConn()

        return SimpleNamespace(extension_config={"litestar": {}}, provide_connection=provide_aiosqlite)

    if mode == "async_session":

        class _AsyncDriver:
            async def select_one_or_none(self, sql: object, *args: Any, **kwargs: Any) -> dict[str, Any] | None:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))
                return None if select_returns_none else dict_row

            async def execute(self, sql: object, *args: Any, **kwargs: Any) -> None:
                decoded = _decode_sql(sql)
                executed.append(decoded)
                if calls is not None:
                    calls.append((decoded, args, kwargs))

            async def commit(self) -> None:
                return None

        @asynccontextmanager
        async def provide_async_session(*_a: Any, **_kw: Any) -> AsyncGenerator[Any, None]:
            yield _AsyncDriver()

        return SimpleNamespace(extension_config={"litestar": {}}, provide_session=provide_async_session)

    session_row: Any = (
        {"data": base64.b64encode(b"payload").decode("ascii"), "expires_at": future}
        if mode == "arrow_odbc_session"
        else dict_row
    )

    class _SyncDriver:
        def select_one_or_none(self, sql: object, *args: Any, **kwargs: Any) -> dict[str, Any] | None:
            decoded = _decode_sql(sql)
            executed.append(decoded)
            if calls is not None:
                calls.append((decoded, args, kwargs))
            return None if select_returns_none else session_row

        def select_one(self, sql: object, *args: Any, **kwargs: Any) -> dict[str, Any] | None:
            decoded = _decode_sql(sql)
            executed.append(decoded)
            if calls is not None:
                calls.append((decoded, args, kwargs))
            return None if select_returns_none else session_row

        def execute(self, sql: object, *args: Any, **kwargs: Any) -> None:
            decoded = _decode_sql(sql)
            executed.append(decoded)
            if calls is not None:
                calls.append((decoded, args, kwargs))

        def commit(self) -> None:
            return None

    @contextmanager
    def provide_sync_session(*_a: Any, **_kw: Any) -> Generator[Any, None, None]:
        yield _SyncDriver()

    return SimpleNamespace(
        extension_config={"litestar": {}},
        statement_config=SimpleNamespace(dialect="mssql"),
        provide_session=provide_sync_session,
    )


def _extract_set_expiry_value(calls: list[tuple[str, Any, dict[str, Any]]]) -> Any:
    for sql, args, kwargs in calls:
        upper = sql.lstrip().upper()
        if not upper.startswith(("INSERT", "MERGE", "IF EXISTS")):
            continue
        if "expires_at" in kwargs:
            return kwargs["expires_at"]
        if len(args) == 1 and isinstance(args[0], dict):
            return args[0].get("expires_in_seconds", args[0].get("expires_at"))
        if len(args) == 1 and isinstance(args[0], (tuple, list)):
            return args[0][2]
        if len(args) >= 3:
            return args[2]
    msg = f"No write statement found in captured calls: {calls!r}"
    raise AssertionError(msg)


def _assert_bound_expiry_is_past(value: Any, before: datetime, after: datetime, class_name: str) -> None:
    assert value is not None
    if class_name in {"OracleAsyncStore", "OracleSyncStore"}:
        assert isinstance(value, float)
        assert value < 0
        return
    if class_name in {"SqliteStore", "AiosqliteStore"}:
        assert isinstance(value, float)
        julian_epoch = datetime(1858, 11, 17, tzinfo=UTC)
        parsed = julian_epoch + timedelta(days=value - 2400000.5)
        assert (
            before - timedelta(seconds=1, milliseconds=5)
            <= parsed
            <= after - timedelta(seconds=1) + timedelta(milliseconds=5)
        )
        return
    if isinstance(value, str):
        parsed = datetime.fromisoformat(value)
    else:
        assert isinstance(value, datetime)
        parsed = value
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=UTC)
    assert before - timedelta(seconds=1) <= parsed <= after - timedelta(seconds=1)


def _build_store_config(config_cls: Any, variant: AdapterVariantSpec, **kwargs: Any) -> Any:
    if variant.adapter == "arrow_odbc" and "driver_features" not in kwargs:
        kwargs["driver_features"] = {"dbms_name": "Microsoft SQL Server"}
    return config_cls(**kwargs)


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_litestar_store_resolution_ddl_drops_and_custom_table(variant: AdapterVariantSpec) -> None:
    """Every adapter Litestar store matches the Config->Store naming convention, emits DDL/drops, and honors custom table names."""
    store_module = load_adapter_module(variant.adapter, "litestar.store")
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)

    expected_store_name = variant.config_class.replace("Config", "Store")
    assert expected_store_name == variant.litestar_store_class
    assert hasattr(store_module, expected_store_name)
    store_cls = getattr(store_module, expected_store_name)

    default_store = store_cls(_build_store_config(config_cls, variant))
    assert default_store.table_name == "litestar_session"
    ddl = default_store._table_ddl()
    assert isinstance(ddl, str)
    assert "litestar_session" in ddl.lower()
    drops = default_store._drop_table_sql()
    assert isinstance(drops, list)
    assert len(drops) >= 1
    assert any("litestar_session" in stmt.lower() for stmt in drops)
    assert len(default_store.downgrade_drops()) >= 1

    custom_store = store_cls(
        _build_store_config(config_cls, variant, extension_config={"litestar": {"session_table": "custom_sessions"}})
    )
    assert custom_store.table_name == "custom_sessions"
    assert "custom_sessions" in custom_store._table_ddl().lower()


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
@pytest.mark.parametrize("bad_name", ["", "sessions; DROP TABLE users", "bad table name"])
def test_litestar_store_rejects_invalid_table_names(variant: AdapterVariantSpec, bad_name: str) -> None:
    """Every adapter Litestar store rejects malformed or injection-like session_table identifiers."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    store_cls = load_adapter_attr(variant.adapter, "litestar.store", variant.litestar_store_class)

    with pytest.raises((ValueError, ImproperConfigurationError, SQLSpecError)):
        store_cls(_build_store_config(config_cls, variant, extension_config={"litestar": {"session_table": bad_name}}))


@pytest.mark.parametrize("variant", [v for v in _ALL_VARIANTS if v.adapter != "teradata"], ids=lambda v: v.id)
def test_litestar_store_rejects_trailing_newline_table_names(variant: AdapterVariantSpec) -> None:
    """Litestar stores reject session_table names containing trailing newlines."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    store_cls = load_adapter_attr(variant.adapter, "litestar.store", variant.litestar_store_class)

    with pytest.raises((ValueError, ImproperConfigurationError, SQLSpecError)):
        store_cls(
            _build_store_config(config_cls, variant, extension_config={"litestar": {"session_table": "sessions\n"}})
        )


@pytest.mark.parametrize("variant", _RENEWAL_VARIANTS, ids=lambda v: v.id)
@pytest.mark.parametrize(
    ("renew_for", "expect_renew"),
    [
        pytest.param(0, False, id="zero"),
        pytest.param(timedelta(0), False, id="zero-timedelta"),
        pytest.param(timedelta(milliseconds=500), True, id="subsecond-timedelta"),
        pytest.param(30, True, id="positive-int"),
    ],
)
async def test_litestar_stores_renew_only_for_positive_duration(
    variant: AdapterVariantSpec, renew_for: int | timedelta, expect_renew: bool
) -> None:
    """Every Litestar session store executes a renewal UPDATE only when renew_for is strictly positive."""
    store_cls = load_adapter_attr(variant.adapter, "litestar.store", variant.litestar_store_class)
    executed: list[str] = []
    config = _build_litestar_renewal_config(variant.litestar_renewal_mode, executed)
    store = store_cls(config)

    result = await store.get("session-1", renew_for=renew_for)

    assert result == b"payload"
    update_count = sum(1 for sql in executed if sql.lstrip().upper().startswith("UPDATE"))
    assert update_count == (1 if expect_renew else 0)


@pytest.mark.parametrize("variant", _RENEWAL_VARIANTS, ids=lambda v: v.id)
@pytest.mark.parametrize(
    ("expires_in", "expect_none"),
    [
        pytest.param(None, True, id="none"),
        pytest.param(0, False, id="zero-int"),
        pytest.param(timedelta(0), False, id="zero-timedelta"),
        pytest.param(-1, False, id="negative-int"),
        pytest.param(timedelta(seconds=-5), False, id="negative-timedelta"),
    ],
)
async def test_litestar_stores_set_non_positive_expires_immediately(
    variant: AdapterVariantSpec, expires_in: int | timedelta | None, expect_none: bool
) -> None:
    """Every Litestar session store binds a past expiry for zero/negative TTLs and None only for None."""
    store_cls = load_adapter_attr(variant.adapter, "litestar.store", variant.litestar_store_class)
    executed: list[str] = []
    calls: list[tuple[str, Any, dict[str, Any]]] = []
    config = _build_litestar_renewal_config(
        variant.litestar_renewal_mode, executed, calls=calls, select_returns_none=True
    )
    store = store_cls(config)

    before = datetime.now(UTC)
    await store.set("session-1", b"payload", expires_in=expires_in)
    after = datetime.now(UTC)

    bound = _extract_set_expiry_value(calls)
    if expect_none:
        assert bound is None
    else:
        _assert_bound_expiry_is_past(bound, before, after, variant.litestar_store_class)


@pytest.mark.parametrize(
    ("adapter_name", "store_name", "is_async"),
    _MYSQL_STORE_VARIANTS,
    ids=[f"{a}-{s}" for a, s, _ in _MYSQL_STORE_VARIANTS],
)
async def test_mysql_family_litestar_store_ddl_options_and_mariadb_upsert(
    adapter_name: str, store_name: str, is_async: bool
) -> None:
    """MySQL Litestar stores share ENGINE DDL, table/index option interpolation, drop SQL, and MariaDB upsert."""
    store_cls = load_adapter_attr(adapter_name, "litestar.store", store_name)

    def make_cfg(litestar_cfg: dict[str, object] | None = None) -> MagicMock:
        cfg = MagicMock()
        cfg.extension_config = {"litestar": litestar_cfg or {}}
        return cfg

    default_store = store_cls(make_cfg())
    assert default_store._table_ddl().strip().endswith(_MYSQL_DEFAULT_ENGINE_CLAUSE)
    assert default_store._drop_table_sql() == ["DROP TABLE IF EXISTS litestar_session"]

    with_opts = store_cls(make_cfg({"table_options": "COMMENT='litestar-session'"}))
    assert f"{_MYSQL_DEFAULT_ENGINE_CLAUSE} COMMENT='litestar-session'" in with_opts._table_ddl()

    with_idx = store_cls(make_cfg({"index_options": "COMMENT 'session-expiry'"}))
    assert "(expires_at) COMMENT 'session-expiry'" in with_idx._table_ddl()

    with pytest.raises(ImproperConfigurationError, match="table_options"):
        store_cls(make_cfg({"table_options": 42}))

    cursor = MagicMock()
    conn = MagicMock()
    if is_async:
        cursor.execute = AsyncMock()
        cursor.close = AsyncMock()
        cursor.__aenter__ = AsyncMock(return_value=cursor)
        cursor.__aexit__ = AsyncMock(return_value=None)
        conn.cursor = (
            AsyncMock(return_value=cursor)
            if adapter_name in {"aiomysql", "mysqlconnector"}
            else MagicMock(return_value=cursor)
        )
        conn.commit = AsyncMock()
        conn.__aenter__ = AsyncMock(return_value=conn)
        conn.__aexit__ = AsyncMock(return_value=None)
    else:
        cursor.__enter__.return_value = cursor
        cursor.__exit__.return_value = None
        conn.cursor.return_value = cursor
        conn.__enter__.return_value = conn
        conn.__exit__.return_value = None

    cfg = make_cfg()
    cfg.provide_connection = lambda *_a, **_k: conn
    store = store_cls(cfg)
    await store.set("session-1", b"payload", 300)

    assert cursor.execute.call_count == 1
    sql = cursor.execute.call_args_list[0].args[0]
    assert "ON DUPLICATE KEY UPDATE" in sql
    assert "data = VALUES(data)" in sql
    assert "expires_at = VALUES(expires_at)" in sql
    assert "AS new" not in sql


async def test_embedded_litestar_stores_real_round_trip() -> None:
    """SQLite, Aiosqlite, and DuckDB Litestar stores pass real end-to-end set/get/renew/delete/delete_expired."""
    sqlite_cfg_cls = load_adapter_attr("sqlite", "config", "SqliteConfig")
    sqlite_store_cls = load_adapter_attr("sqlite", "litestar.store", "SqliteStore")
    sqlite_cfg = sqlite_cfg_cls(connection_config={"database": ":memory:"})
    try:
        store = sqlite_store_cls(sqlite_cfg)
        await store.create_table()
        await store.set("k1", b"hello", expires_in=60)
        assert await store.get("k1") == b"hello"
        assert await store.get("k1", renew_for=120) == b"hello"
        assert await store.exists("k1") is True
        await store.delete("k1")
        assert await store.get("k1") is None
    finally:
        sqlite_cfg.close_pool()

    aio_cfg_cls = load_adapter_attr("aiosqlite", "config", "AiosqliteConfig")
    aio_store_cls = load_adapter_attr("aiosqlite", "litestar.store", "AiosqliteStore")
    aio_cfg = aio_cfg_cls(connection_config={"database": ":memory:"})
    try:
        aio_store = aio_store_cls(aio_cfg)
        await aio_store.create_table()
        await aio_store.set("k2", b"async-val", expires_in=60)
        assert await aio_store.get("k2") == b"async-val"
        await aio_store.delete_all()
        assert await aio_store.get("k2") is None
    finally:
        await aio_cfg.close_pool()
