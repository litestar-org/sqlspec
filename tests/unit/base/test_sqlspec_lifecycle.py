"""Unit tests for SQLSpec registry lifecycle, async sessions, replicas, pools, and coercion."""

from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec import SQLSpec
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.base import (
    _RuntimeAsyncContext,
    _RuntimeReadAsyncContext,
    _RuntimeReadSyncContext,
    _RuntimeSyncContext,
    coerce_sqlspec,
)
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import AsyncEventChannel, SyncEventChannel
from sqlspec.loader import SQLFileLoader
from sqlspec.observability import ObservabilityConfig


async def test_sqlspec_async_context_manager_get_session_and_close_all_pools(tmp_path: Path) -> None:
    """SQLSpec supports async with, async get_session, get_pool, close_pool, and close_all_pools."""
    sync_cfg = SqliteConfig(connection_config={"database": str(tmp_path / "sync.db")})
    async_cfg = AiosqliteConfig(connection_config={"database": str(tmp_path / "async.db")})

    async with SQLSpec() as spec:
        spec.add_config(sync_cfg)
        spec.add_config(async_cfg)

        async_session = await spec.get_session(async_cfg)
        try:
            assert await async_session.select_value("SELECT 42") == 42
        finally:
            await async_session.connection.close()

        sync_pool = spec.get_pool(sync_cfg)
        assert sync_pool is not None
        spec.close_pool(sync_cfg)

        async_pool = await spec.get_pool(async_cfg)
        assert async_pool is not None
        close_res = spec.close_pool(async_cfg)
        if close_res is not None:
            await close_res

    class _NoPoolConfig(SqliteConfig):
        supports_connection_pooling = False

    no_pool_cfg = _NoPoolConfig(connection_config={"database": ":memory:"})
    spec_no_pool = SQLSpec()
    spec_no_pool.add_config(no_pool_cfg)
    assert spec_no_pool.get_pool(no_pool_cfg) is None
    assert spec_no_pool.close_pool(no_pool_cfg) is None


async def test_sqlspec_close_all_pools_handles_prepare_and_sync_cleanup_failures() -> None:
    """close_all_pools and _cleanup_sync_pools tolerate pool close errors cleanly."""
    spec = SQLSpec()
    sync_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    async_cfg = AiosqliteConfig(connection_config={"database": ":memory:"})
    spec.add_config(sync_cfg)
    spec.add_config(async_cfg)

    class _FailingPrepareAsync(AiosqliteConfig):
        def close_pool(self) -> Any:
            msg = "prepare close error"
            raise RuntimeError(msg)

    failing_async = _FailingPrepareAsync(connection_config={"database": ":memory:"})
    spec.add_config(failing_async)
    await spec.close_all_pools()

    class _FailingSyncClose(SqliteConfig):
        def close_pool(self) -> None:
            msg = "sync close error"
            raise RuntimeError(msg)

    failing_sync = _FailingSyncClose(connection_config={"database": ":memory:"})
    spec.add_config(failing_sync)
    spec._cleanup_sync_pools()
    SQLSpec._cleanup_all_sync_pools()


async def test_sqlspec_provide_connection_and_session_with_lifecycle_hooks_and_overrides(tmp_path: Path) -> None:
    """provide_connection and provide_session honor lifecycle hooks, kwargs, statement_config, and tenant flags."""
    events: list[str] = []
    obs = ObservabilityConfig(
        lifecycle={
            "on_connection_create": [lambda _c: events.append("conn_create")],
            "on_connection_destroy": [lambda _c: events.append("conn_destroy")],
            "on_session_start": [lambda _s: events.append("sess_start")],
            "on_session_end": [lambda _s: events.append("sess_end")],
        }
    )
    spec = SQLSpec(observability_config=obs)
    sync_cfg = spec.add_config(SqliteConfig(connection_config={"database": str(tmp_path / "life_sync.db")}))
    async_cfg = spec.add_config(AiosqliteConfig(connection_config={"database": str(tmp_path / "life_async.db")}))
    try:
        with spec.provide_connection(sync_cfg) as conn:
            assert conn.execute("SELECT 1").fetchone() == (1,)

        with spec.provide_session(sync_cfg, statement_config=sync_cfg.statement_config) as session:
            assert session.select_value("SELECT 2") == 2

        with pytest.raises(ImproperConfigurationError, match="cannot combine tenant with bypass_tenant"):
            with spec.provide_session(sync_cfg, tenant="t1", bypass_tenant=True):
                pass

        async with spec.provide_connection(async_cfg) as aconn:
            async with aconn.execute("SELECT 3") as cur:
                assert await cur.fetchone() == (3,)

        async with spec.provide_session(async_cfg, statement_config=async_cfg.statement_config) as asession:
            assert await asession.select_value("SELECT 4") == 4

        assert events.count("conn_create") == 4
        assert events.count("conn_destroy") == 4
        assert events.count("sess_start") == 2
        assert events.count("sess_end") == 2
    finally:
        await spec.close_all_pools()


async def test_sqlspec_replica_connection_session_routing_and_telemetry_snapshot(tmp_path: Path) -> None:
    """SQLSpec provides sync and async replica connections, sessions, routing sessions, and replica telemetry."""
    primary_sync_db = str(tmp_path / "primary_sync.db")
    replica_sync_db = str(tmp_path / "replica_sync.db")
    analytics_sync_db = str(tmp_path / "analytics_sync.db")
    primary_async_db = str(tmp_path / "primary_async.db")
    replica_async_db = str(tmp_path / "replica_async.db")

    lifecycle_events: list[str] = []
    obs = ObservabilityConfig(
        lifecycle={
            "on_connection_create": [lambda _c: lifecycle_events.append("create")],
            "on_connection_destroy": [lambda _c: lifecycle_events.append("destroy")],
            "on_session_start": [lambda _s: lifecycle_events.append("start")],
            "on_session_end": [lambda _s: lifecycle_events.append("end")],
        }
    )
    spec = SQLSpec(observability_config=obs)
    sync_cfg = spec.add_config(
        SqliteConfig(
            connection_config={"database": primary_sync_db},
            replicas={
                "default": [SqliteConfig(connection_config={"database": replica_sync_db})],
                "analytics": [SqliteConfig(connection_config={"database": analytics_sync_db})],
            },
        )
    )
    async_cfg = spec.add_config(
        AiosqliteConfig(
            connection_config={"database": primary_async_db},
            replicas=[AiosqliteConfig(connection_config={"database": replica_async_db})],
        )
    )
    try:
        with spec.provide_replica_connection(sync_cfg) as rconn:
            assert rconn.execute("SELECT 10").fetchone() == (10,)

        with spec.provide_replica_session(sync_cfg, replica_group="analytics") as rsess:
            assert rsess.select_value("SELECT 11") == 11

        with spec.provide_routing_session(sync_cfg) as routing_sync:
            assert routing_sync.select_value("SELECT 12") == 12

        async with spec.provide_replica_connection(async_cfg) as arconn:
            async with arconn.execute("SELECT 20") as cur:
                assert await cur.fetchone() == (20,)

        async with spec.provide_replica_session(async_cfg) as arsess:
            assert await arsess.select_value("SELECT 21") == 21

        async with spec.provide_routing_session(async_cfg) as routing_async:
            assert await routing_async.select_value("SELECT 22") == 22

        sql_file = tmp_path / "queries.sql"
        sql_file.write_text("-- name: get_user\n-- param: user_id int\nSELECT :user_id AS id;\n", encoding="utf-8")
        spec.load_sql_files(sql_file)
        declared = spec.get_query_parameters("get_user")
        assert isinstance(declared, tuple)

        snapshot = spec.telemetry_snapshot()
        assert isinstance(snapshot, dict)
        assert any(":replica:" in key for key in snapshot)
        assert len(lifecycle_events) >= 8
    finally:
        await spec.close_all_pools()


def test_sqlspec_event_channel_lookup_by_type_and_coerce_sqlspec() -> None:
    """event_channel supports lookup by config class and coerce_sqlspec normalizes all valid inputs."""
    spec = SQLSpec()
    sync_cfg = spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))
    async_cfg = spec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    try:
        assert isinstance(spec.event_channel(SqliteConfig), SyncEventChannel)
        assert isinstance(spec.event_channel(AiosqliteConfig), AsyncEventChannel)

        with pytest.raises(ImproperConfigurationError, match="not registered"):
            spec.event_channel(DuckDBConfig)

        loader = SQLFileLoader()
        single_reg = coerce_sqlspec(sync_cfg, loader=loader)
        assert single_reg.loader is loader
        assert id(sync_cfg) in single_reg.configs

        seq_reg = coerce_sqlspec([sync_cfg, async_cfg])
        assert id(sync_cfg) in seq_reg.configs
        assert id(async_cfg) in seq_reg.configs

        with pytest.raises(ImproperConfigurationError, match="SQLSpecPlugin expects"):
            coerce_sqlspec(cast("Any", "not-a-config"))

        with pytest.raises(ImproperConfigurationError, match="SQLSpecPlugin expects"):
            coerce_sqlspec(cast("Any", [sync_cfg, "invalid-item"]))
    finally:
        sync_cfg.close_pool()


async def test_runtime_sync_and_async_context_error_cleanup_paths() -> None:
    """_RuntimeSyncContext, _RuntimeAsyncContext, and read wrappers clean up on enter and exit hook failures."""
    sync_cfg = SqliteConfig(connection_config={"database": ":memory:"})
    async_cfg = AiosqliteConfig(connection_config={"database": ":memory:"})

    class _ErrorRuntime:
        def __init__(
            self,
            *,
            fail_conn_create: bool = False,
            fail_sess_start: bool = False,
            fail_sess_end: bool = False,
            fail_conn_destroy: bool = False,
        ) -> None:
            self.fail_conn_create = fail_conn_create
            self.fail_sess_start = fail_sess_start
            self.fail_sess_end = fail_sess_end
            self.fail_conn_destroy = fail_conn_destroy
            self.events: list[str] = []

        def emit_connection_create_sync(self, _conn: Any) -> None:
            self.events.append("create")
            if self.fail_conn_create:
                msg = "conn create boom"
                raise RuntimeError(msg)

        def emit_connection_destroy_sync(self, _conn: Any) -> None:
            self.events.append("destroy")
            if self.fail_conn_destroy:
                msg = "conn destroy boom"
                raise RuntimeError(msg)

        def emit_session_start_sync(self, _session: Any) -> None:
            self.events.append("start")
            if self.fail_sess_start:
                msg = "sess start boom"
                raise RuntimeError(msg)

        def emit_session_end_sync(self, _session: Any) -> None:
            self.events.append("end")
            if self.fail_sess_end:
                msg = "sess end boom"
                raise RuntimeError(msg)

        async def emit_connection_create_async(self, _conn: Any) -> None:
            self.emit_connection_create_sync(_conn)

        async def emit_connection_destroy_async(self, _conn: Any) -> None:
            self.emit_connection_destroy_sync(_conn)

        async def emit_session_start_async(self, _session: Any) -> None:
            self.emit_session_start_sync(_session)

        async def emit_session_end_async(self, _session: Any) -> None:
            self.emit_session_end_sync(_session)

    try:
        rt_conn_fail = _ErrorRuntime(fail_conn_create=True)
        with pytest.raises(RuntimeError, match="conn create boom"):
            with _RuntimeSyncContext(sync_cfg.provide_connection(), cast("Any", rt_conn_fail)):
                pass

        rt_sess_fail = _ErrorRuntime(fail_sess_start=True)
        with pytest.raises(RuntimeError, match="sess start boom"):
            with _RuntimeSyncContext(sync_cfg.provide_session(), cast("Any", rt_sess_fail), sync_cfg):
                pass
        assert rt_sess_fail.events == ["create", "start", "destroy"]

        rt_async_conn_fail = _ErrorRuntime(fail_conn_create=True)
        with pytest.raises(RuntimeError, match="conn create boom"):
            async with _RuntimeAsyncContext(async_cfg.provide_connection(), cast("Any", rt_async_conn_fail)):
                pass

        rt_async_sess_fail = _ErrorRuntime(fail_sess_start=True, fail_conn_destroy=True)
        with pytest.raises(RuntimeError, match="conn destroy boom"):
            async with _RuntimeAsyncContext(async_cfg.provide_session(), cast("Any", rt_async_sess_fail), async_cfg):
                pass

        rt_async_exit_fail = _ErrorRuntime(fail_sess_end=True, fail_conn_destroy=True)
        exit_fail_ctx: _RuntimeAsyncContext[Any] = _RuntimeAsyncContext(
            async_cfg.provide_session(), cast("Any", rt_async_exit_fail), async_cfg
        )
        with pytest.raises(RuntimeError, match="conn destroy boom"):
            async with exit_fail_ctx as driver:
                assert await driver.select_value("SELECT 1") == 1

        @contextmanager
        def _missing_receipt_sync() -> Iterator[object]:
            yield object()

        with pytest.raises(ImproperConfigurationError, match="selected configuration"):
            with _RuntimeReadSyncContext(_missing_receipt_sync(), session=False):
                pass

        @asynccontextmanager
        async def _missing_receipt_async() -> AsyncIterator[object]:
            yield object()

        with pytest.raises(ImproperConfigurationError, match="selected configuration"):
            async with _RuntimeReadAsyncContext(_missing_receipt_async(), session=False):
                pass

        class _ReceiptOwner:
            def __init__(self, runtime: _ErrorRuntime) -> None:
                self._runtime = runtime

            def get_observability_runtime(self) -> _ErrorRuntime:
                return self._runtime

        class _ReceiptSyncCtx:
            def __init__(self, inner: Any, runtime: _ErrorRuntime) -> None:
                self._inner = inner
                self._selection_receipt = type("Receipt", (), {"config": _ReceiptOwner(runtime)})()

            def __enter__(self) -> Any:
                return self._inner.__enter__()

            def __exit__(self, *args: Any) -> Any:
                return self._inner.__exit__(*args)

        rt_read_sync = _ErrorRuntime(fail_sess_start=True)
        with pytest.raises(RuntimeError, match="sess start boom"):
            with _RuntimeReadSyncContext(_ReceiptSyncCtx(sync_cfg.provide_session(), rt_read_sync), session=True):
                pass
        assert rt_read_sync.events == ["create", "start", "destroy"]

        class _ReceiptAsyncCtx:
            def __init__(self, inner: Any, runtime: _ErrorRuntime) -> None:
                self._inner = inner
                self._selection_receipt = type("Receipt", (), {"config": _ReceiptOwner(runtime)})()

            async def __aenter__(self) -> Any:
                return await self._inner.__aenter__()

            async def __aexit__(self, *args: Any) -> Any:
                return await self._inner.__aexit__(*args)

        rt_read_async_enter = _ErrorRuntime(fail_sess_start=True, fail_conn_destroy=True)
        with pytest.raises(RuntimeError, match="conn destroy boom"):
            async with _RuntimeReadAsyncContext(
                _ReceiptAsyncCtx(async_cfg.provide_session(), rt_read_async_enter), session=True
            ):
                pass

        rt_read_async_exit = _ErrorRuntime(fail_sess_end=True, fail_conn_destroy=True)
        read_exit_ctx: _RuntimeReadAsyncContext[Any] = _RuntimeReadAsyncContext(
            _ReceiptAsyncCtx(async_cfg.provide_session(), rt_read_async_exit), session=True
        )
        with pytest.raises(RuntimeError, match="conn destroy boom"):
            async with read_exit_ctx as rdriver:
                assert await rdriver.select_value("SELECT 5") == 5
    finally:
        sync_cfg.close_pool()
        await async_cfg.close_pool()
