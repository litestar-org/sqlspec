from contextlib import AbstractContextManager, asynccontextmanager, contextmanager
from typing import TYPE_CHECKING, Any, cast

import pytest

from sqlspec import config as config_module
from sqlspec.adapters.aiosqlite.config import AiosqliteConfig, AiosqliteConnectionContext
from sqlspec.adapters.aiosqlite.driver import AiosqliteDriver, AiosqliteSessionContext
from sqlspec.adapters.asyncmy.config import AsyncmyConfig
from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgConfig
from sqlspec.adapters.cockroach_psycopg import CockroachPsycopgAsyncConfig, CockroachPsycopgSyncConfig
from sqlspec.adapters.duckdb.config import DuckDBConfig
from sqlspec.adapters.mysqlconnector.config import MysqlConnectorSyncConfig
from sqlspec.adapters.oracledb import _typing as oracledb_typing
from sqlspec.adapters.oracledb.config import OracleAsyncConfig, OracleSyncConfig
from sqlspec.adapters.oracledb.driver import OracleAsyncDriver, OracleSyncDriver
from sqlspec.adapters.psqlpy import PsqlpyConfig
from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig
from sqlspec.adapters.pymysql.config import PyMysqlConfig
from sqlspec.adapters.spanner.config import SpannerAsyncConfig, SpannerSyncConfig
from sqlspec.adapters.sqlite.config import SqliteConfig, SqliteConnectionContext
from sqlspec.adapters.sqlite.driver import SqliteDriver, SqliteSessionContext
from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
from sqlspec.core import StatementConfig
from sqlspec.driver import (
    AsyncDataDictionaryBase,
    AsyncDriverAdapterBase,
    SyncDataDictionaryBase,
    SyncDriverAdapterBase,
)
from sqlspec.driver._session import AsyncDriverSessionContext, SyncDriverSessionContext
from sqlspec.loader import SQLFileLoader
from sqlspec.observability import ObservabilityConfig
from tests.conftest import requires_interpreted

if TYPE_CHECKING:
    _SyncPoolConfigBase = SyncDatabaseConfig[Any, object, "_DummySyncDriver"]
    _AsyncPoolConfigBase = AsyncDatabaseConfig[Any, object, "_DummyAsyncDriver"]
else:
    _SyncPoolConfigBase = SyncDatabaseConfig
    _AsyncPoolConfigBase = AsyncDatabaseConfig


class _DummySyncDriver(SyncDriverAdapterBase):
    __slots__ = ()

    @property
    def data_dictionary(self) -> SyncDataDictionaryBase:  # type: ignore[override]
        raise NotImplementedError

    def with_cursor(self, connection: Any) -> AbstractContextManager[Any]:  # type: ignore[override]
        @contextmanager
        def _cursor_ctx():
            yield object()

        return _cursor_ctx()

    def handle_database_exceptions(self) -> AbstractContextManager[None]:  # type: ignore[override]
        @contextmanager
        def _handler_ctx():
            yield None

        return _handler_ctx()

    def begin(self) -> None:  # type: ignore[override]
        raise NotImplementedError

    def rollback(self) -> None:  # type: ignore[override]
        raise NotImplementedError

    def commit(self) -> None:  # type: ignore[override]
        raise NotImplementedError

    def dispatch_special_handling(self, cursor: Any, statement: Any):  # type: ignore[override]
        return None

    def dispatch_execute_script(self, cursor: Any, statement: Any):  # type: ignore[override]
        raise NotImplementedError

    def dispatch_execute_many(self, cursor: Any, statement: Any):  # type: ignore[override]
        raise NotImplementedError

    def dispatch_execute(self, cursor: Any, statement: Any):  # type: ignore[override]
        raise NotImplementedError


class _DummyAsyncDriver(AsyncDriverAdapterBase):
    __slots__ = ()

    @property
    def data_dictionary(self) -> AsyncDataDictionaryBase:  # type: ignore[override]
        raise NotImplementedError

    @asynccontextmanager
    async def with_cursor(self, connection: Any):  # type: ignore[override]
        yield object()

    @asynccontextmanager
    async def handle_database_exceptions(self):  # type: ignore[override]
        yield None

    async def begin(self) -> None:  # type: ignore[override]
        raise NotImplementedError

    async def rollback(self) -> None:  # type: ignore[override]
        raise NotImplementedError

    async def commit(self) -> None:  # type: ignore[override]
        raise NotImplementedError

    async def dispatch_special_handling(self, cursor: Any, statement: Any):  # type: ignore[override]
        return None

    async def dispatch_execute_script(self, cursor: Any, statement: Any):  # type: ignore[override]
        raise NotImplementedError

    async def dispatch_execute_many(self, cursor: Any, statement: Any):  # type: ignore[override]
        raise NotImplementedError

    async def dispatch_execute(self, cursor: Any, statement: Any):  # type: ignore[override]
        raise NotImplementedError


class _SyncConnectionContext:
    __slots__ = ("config",)

    def __init__(self, config: "_SyncTemplateConfig") -> None:
        self.config = config


class _SyncSessionHandler:
    __slots__ = ("config",)

    def __init__(self, config: "_SyncTemplateConfig") -> None:
        self.config = config

    def acquire_connection(self) -> object:
        return object()

    def release_connection(self, _connection: object) -> None:
        return None


class _SyncSessionContext:
    __slots__ = ("acquire_connection", "driver_features", "prepare_driver", "release_connection", "statement_config")

    def __init__(
        self,
        *,
        acquire_connection: Any,
        release_connection: Any,
        statement_config: StatementConfig,
        driver_features: dict[str, Any],
        prepare_driver: Any,
    ) -> None:
        self.acquire_connection = acquire_connection
        self.release_connection = release_connection
        self.statement_config = statement_config
        self.driver_features = driver_features
        self.prepare_driver = prepare_driver


class _AsyncConnectionContext:
    __slots__ = ("config",)

    def __init__(self, config: "_AsyncTemplateConfig") -> None:
        self.config = config


class _AsyncSessionHandler:
    __slots__ = ("config",)

    def __init__(self, config: "_AsyncTemplateConfig") -> None:
        self.config = config

    async def acquire_connection(self) -> object:
        return object()

    async def release_connection(self, _connection: object) -> None:
        return None


class _AsyncSessionContext:
    __slots__ = ("acquire_connection", "driver_features", "prepare_driver", "release_connection", "statement_config")

    def __init__(
        self,
        *,
        acquire_connection: Any,
        release_connection: Any,
        statement_config: StatementConfig,
        driver_features: dict[str, Any],
        prepare_driver: Any,
    ) -> None:
        self.acquire_connection = acquire_connection
        self.release_connection = release_connection
        self.statement_config = statement_config
        self.driver_features = driver_features
        self.prepare_driver = prepare_driver


class _SyncTemplateConfig(_SyncPoolConfigBase):
    driver_type = _DummySyncDriver
    connection_type = object
    _connection_context_class = _SyncConnectionContext
    _session_factory_class = _SyncSessionHandler
    _session_context_class = _SyncSessionContext
    _default_statement_config = StatementConfig(dialect="sqlite")

    def create_connection(self) -> object:
        return object()

    def _create_pool(self) -> object:
        return object()

    def _close_pool(self) -> None:
        return None


class _AsyncTemplateConfig(_AsyncPoolConfigBase):
    driver_type = _DummyAsyncDriver
    connection_type = object
    _connection_context_class = _AsyncConnectionContext
    _session_factory_class = _AsyncSessionHandler
    _session_context_class = _AsyncSessionContext
    _default_statement_config = StatementConfig(dialect="sqlite")

    async def create_connection(self) -> object:
        return object()

    async def _create_pool(self) -> object:
        return object()

    async def _close_pool(self) -> None:
        return None


@requires_interpreted
def test_sync_database_config_template_provides_connection_and_session() -> None:
    config = _SyncTemplateConfig(
        statement_config=StatementConfig(dialect="postgres"), driver_features={"enable_events": True}
    )

    connection_context = config.provide_connection()
    session_context = cast(_SyncSessionContext, config.provide_session())

    assert isinstance(connection_context, _SyncConnectionContext)
    assert connection_context.config is config
    assert isinstance(session_context, _SyncSessionContext)
    assert session_context.statement_config.dialect == "postgres"
    assert session_context.driver_features["enable_events"] is True
    assert session_context.prepare_driver.__self__ is config


@requires_interpreted
def test_sync_database_config_template_uses_default_statement_config_when_unset() -> None:
    config = _SyncTemplateConfig(statement_config=None)
    cast(Any, config).statement_config = None

    session_context = cast(_SyncSessionContext, config.provide_session())

    assert session_context.statement_config.dialect == "sqlite"


@pytest.mark.anyio
@requires_interpreted
async def test_async_database_config_template_provides_connection_and_session() -> None:
    config = _AsyncTemplateConfig(
        statement_config=StatementConfig(dialect="postgres"), driver_features={"enable_events": True}
    )

    connection_context = config.provide_connection()
    session_context = cast(_AsyncSessionContext, config.provide_session())

    assert isinstance(connection_context, _AsyncConnectionContext)
    assert connection_context.config is config
    assert isinstance(session_context, _AsyncSessionContext)
    assert session_context.statement_config.dialect == "postgres"
    assert session_context.driver_features["enable_events"] is True
    assert session_context.prepare_driver.__self__ is config


@pytest.mark.anyio
@requires_interpreted
async def test_async_database_config_template_uses_explicit_statement_override() -> None:
    config = _AsyncTemplateConfig(statement_config=None)
    explicit_config = StatementConfig(dialect="mysql")

    session_context = cast(_AsyncSessionContext, config.provide_session(statement_config=explicit_config))

    assert session_context.statement_config is explicit_config


def test_sqlite_config_inherited_base_methods_build_expected_contexts() -> None:
    config = SqliteConfig()
    config.statement_config = config.statement_config.replace(dialect="sqlite")

    connection_context = config.provide_connection()
    session_context = config.provide_session()

    assert isinstance(connection_context, SqliteConnectionContext)
    assert isinstance(session_context, SqliteSessionContext)
    assert session_context._statement_config is config.statement_config  # pyright: ignore[reportPrivateUsage]


@pytest.mark.anyio
async def test_aiosqlite_config_inherited_base_methods_build_expected_contexts() -> None:
    config = AiosqliteConfig()
    config.statement_config = config.statement_config.replace(dialect="sqlite")

    connection_context = config.provide_connection()
    session_context = config.provide_session()

    assert isinstance(connection_context, AiosqliteConnectionContext)
    assert isinstance(session_context, AiosqliteSessionContext)
    assert session_context._statement_config is config.statement_config  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize(
    ("config_type", "base_method"),
    [
        (SqliteConfig, SyncDatabaseConfig.provide_connection),
        (PyMysqlConfig, SyncDatabaseConfig.provide_connection),
        (DuckDBConfig, SyncDatabaseConfig.provide_connection),
        (OracleSyncConfig, SyncDatabaseConfig.provide_connection),
        (MysqlConnectorSyncConfig, SyncDatabaseConfig.provide_connection),
        (AiosqliteConfig, AsyncDatabaseConfig.provide_connection),
        (AsyncmyConfig, AsyncDatabaseConfig.provide_connection),
        (AsyncpgConfig, AsyncDatabaseConfig.provide_connection),
        (PsqlpyConfig, AsyncDatabaseConfig.provide_connection),
        (PsycopgSyncConfig, SyncDatabaseConfig.provide_connection),
        (PsycopgAsyncConfig, AsyncDatabaseConfig.provide_connection),
        (OracleAsyncConfig, AsyncDatabaseConfig.provide_connection),
        (CockroachAsyncpgConfig, AsyncDatabaseConfig.provide_connection),
        (CockroachPsycopgSyncConfig, SyncDatabaseConfig.provide_connection),
        (CockroachPsycopgAsyncConfig, AsyncDatabaseConfig.provide_connection),
    ],
)
def test_pooled_adapters_inherit_base_provide_connection(config_type: type[Any], base_method: Any) -> None:
    assert config_type.provide_connection is base_method


@pytest.mark.parametrize(
    "config_type",
    [
        SqliteConfig,
        PyMysqlConfig,
        DuckDBConfig,
        AiosqliteConfig,
        AsyncmyConfig,
        OracleSyncConfig,
        OracleAsyncConfig,
        MysqlConnectorSyncConfig,
    ],
)
def test_template_only_adapters_inherit_base_provide_session(config_type: type[Any]) -> None:
    base_method = (
        SyncDatabaseConfig.provide_session
        if issubclass(config_type, SyncDatabaseConfig)
        else AsyncDatabaseConfig.provide_session
    )
    assert config_type.provide_session is base_method


@pytest.mark.parametrize(
    "config_type",
    [
        AsyncpgConfig,
        PsqlpyConfig,
        PsycopgSyncConfig,
        PsycopgAsyncConfig,
        CockroachAsyncpgConfig,
        CockroachPsycopgSyncConfig,
        CockroachPsycopgAsyncConfig,
        SpannerSyncConfig,
        SpannerAsyncConfig,
    ],
)
def test_specialized_adapters_keep_provide_session_override(config_type: type[Any]) -> None:
    base_method = (
        SyncDatabaseConfig.provide_session
        if issubclass(config_type, SyncDatabaseConfig)
        else AsyncDatabaseConfig.provide_session
    )
    assert config_type.provide_session is not base_method


@pytest.mark.parametrize("asynchronous", [False, True])
def test_prepare_driver_skips_redundant_attach_observability_until_generation_advances(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    config: Any = AiosqliteConfig() if asynchronous else SqliteConfig()
    driver: Any = (
        _DummyAsyncDriver(connection=object(), statement_config=config.statement_config)
        if asynchronous
        else _DummySyncDriver(connection=object(), statement_config=config.statement_config)
    )
    attach_calls = 0
    original_attach = type(driver).attach_observability

    def tracked_attach(driver_self: Any, runtime: Any) -> None:
        nonlocal attach_calls
        if driver_self is driver:
            attach_calls += 1
        original_attach(driver_self, runtime)

    monkeypatch.setattr(type(driver), "attach_observability", tracked_attach)

    runtime = config.get_observability_runtime()
    config._prepare_driver(driver)
    assert attach_calls == 1
    assert driver._observability is runtime
    assert driver._observability_generation == runtime.hook_generation

    config._prepare_driver(driver)
    assert attach_calls == 1

    runtime.register_lifecycle_hook("on_query_start", lambda _ctx: None)
    config._prepare_driver(driver)
    assert attach_calls == 2
    assert driver._observability_generation == runtime.hook_generation

    config.attach_observability(ObservabilityConfig())
    new_runtime = config.get_observability_runtime()
    assert new_runtime is not runtime
    config._prepare_driver(driver)
    assert attach_calls == 3
    assert driver._observability is new_runtime


def test_config_defers_sql_file_loader_import_until_migration_loader_is_requested() -> None:
    assert "SQLFileLoader" not in vars(config_module)
    config = SqliteConfig()
    loader = config.get_migration_loader()
    assert isinstance(loader, SQLFileLoader)


def test_sqlite_provide_session_passes_driver_class_and_skips_resolve_driver_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pooled sync session checkout passes driver_class and avoids per-entry _resolve_driver_class lookups."""
    resolve_calls = 0

    def fail_resolve(self: Any) -> type[Any]:
        nonlocal resolve_calls
        resolve_calls += 1
        msg = "_resolve_driver_class should not be called when driver_class is passed"
        raise AssertionError(msg)

    monkeypatch.setattr(SqliteSessionContext, "_resolve_driver_class", fail_resolve)
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        for _ in range(3):
            ctx = config.provide_session()
            assert isinstance(ctx, SqliteSessionContext)
            assert ctx._driver_class is SqliteDriver
            with ctx as session:
                assert session.select_value("SELECT 1") == 1
        assert resolve_calls == 0
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_aiosqlite_provide_session_passes_driver_class_and_skips_resolve_driver_class(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Pooled async session checkout passes driver_class and avoids per-entry _resolve_driver_class lookups."""
    resolve_calls = 0

    def fail_resolve(self: Any) -> type[Any]:
        nonlocal resolve_calls
        resolve_calls += 1
        msg = "_resolve_driver_class should not be called when driver_class is passed"
        raise AssertionError(msg)

    monkeypatch.setattr(AiosqliteSessionContext, "_resolve_driver_class", fail_resolve)
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    try:
        for _ in range(3):
            ctx = config.provide_session()
            assert isinstance(ctx, AiosqliteSessionContext)
            assert ctx._driver_class is AiosqliteDriver
            async with ctx as session:
                assert await session.select_value("SELECT 1") == 1
        assert resolve_calls == 0
    finally:
        await config.close_pool()


def test_duckdb_provide_session_handles_five_arg_session_context_without_driver_class() -> None:
    """Configs with session contexts that omit driver_class build and execute cleanly."""
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as session:
            assert session.select_value("SELECT 1") == 1
    finally:
        config.close_pool()


def test_driver_session_context_skips_resolver_when_driver_class_passed() -> None:
    """Passing driver_class explicitly bypasses _resolve_driver_class while omitting it resolves dynamically."""
    resolve_calls = 0

    class _CountingSyncSessionContext(SyncDriverSessionContext):
        __slots__ = ()

        def _resolve_driver_class(self) -> type[Any]:
            nonlocal resolve_calls
            resolve_calls += 1
            return _DummySyncDriver

    config = StatementConfig(dialect="sqlite")
    for _ in range(3):
        ctx = _CountingSyncSessionContext(
            acquire_connection=object,
            release_connection=lambda _conn, **_kw: None,
            statement_config=config,
            driver_features={},
            prepare_driver=lambda drv: drv,
            driver_class=_DummySyncDriver,
        )
        with ctx as driver:
            assert isinstance(driver, _DummySyncDriver)
    assert resolve_calls == 0

    fallback_ctx = _CountingSyncSessionContext(
        acquire_connection=object,
        release_connection=lambda _conn, **_kw: None,
        statement_config=config,
        driver_features={},
        prepare_driver=lambda drv: drv,
    )
    with fallback_ctx as driver:
        assert isinstance(driver, _DummySyncDriver)
    assert resolve_calls == 1


@pytest.mark.anyio
async def test_async_driver_session_context_skips_resolver_when_driver_class_passed() -> None:
    """Passing driver_class explicitly bypasses async _resolve_driver_class while omitting it resolves dynamically."""
    resolve_calls = 0

    class _CountingAsyncSessionContext(AsyncDriverSessionContext):
        __slots__ = ()

        def _resolve_driver_class(self) -> type[Any]:
            nonlocal resolve_calls
            resolve_calls += 1
            return _DummyAsyncDriver

    async def _acquire() -> object:
        return object()

    async def _release(_conn: object, **_kw: Any) -> None:
        return None

    config = StatementConfig(dialect="sqlite")
    for _ in range(3):
        ctx = _CountingAsyncSessionContext(
            acquire_connection=_acquire,
            release_connection=_release,
            statement_config=config,
            driver_features={},
            prepare_driver=lambda drv: drv,
            driver_class=_DummyAsyncDriver,
        )
        async with ctx as driver:
            assert isinstance(driver, _DummyAsyncDriver)
    assert resolve_calls == 0

    fallback_ctx = _CountingAsyncSessionContext(
        acquire_connection=_acquire,
        release_connection=_release,
        statement_config=config,
        driver_features={},
        prepare_driver=lambda drv: drv,
    )
    async with fallback_ctx as driver:
        assert isinstance(driver, _DummyAsyncDriver)
    assert resolve_calls == 1


@requires_interpreted
def test_stateless_session_handler_reused_per_config_instance() -> None:
    """Stateless session handlers are cached per config while stateful pool handlers stay isolated."""
    config = _SyncTemplateConfig(statement_config=StatementConfig(dialect="sqlite"))
    first_ctx = cast(_SyncSessionContext, config.provide_session())
    second_ctx = cast(_SyncSessionContext, config.provide_session())
    assert first_ctx.acquire_connection.__self__ is second_ctx.acquire_connection.__self__
    assert first_ctx.release_connection.__self__ is second_ctx.release_connection.__self__

    sqlite_config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        outer_ctx = sqlite_config.provide_session()
        inner_ctx = sqlite_config.provide_session()
        assert outer_ctx._acquire_connection.__self__ is not inner_ctx._acquire_connection.__self__
        with outer_ctx as outer_session, inner_ctx as inner_session:
            assert outer_session.select_value("SELECT 1") == 1
            assert inner_session.select_value("SELECT 2") == 2
    finally:
        sqlite_config.close_pool()


def test_oracle_sync_provide_session_passes_driver_class_and_skips_import(monkeypatch: pytest.MonkeyPatch) -> None:
    """OracleSyncConfig passes driver_class so repeated entries never call _resolve_sync_driver_type."""
    import importlib

    def fail_resolve() -> Any:
        msg = "_resolve_sync_driver_type should not be called when driver_class is passed"
        raise AssertionError(msg)

    monkeypatch.setattr(oracledb_typing, "_resolve_sync_driver_type", fail_resolve)
    config = OracleSyncConfig()
    ctx = config.provide_session()
    assert isinstance(ctx, oracledb_typing.OracleSyncSessionContext)
    assert ctx._driver_class is OracleSyncDriver

    for _ in range(3):
        session_ctx = oracledb_typing.OracleSyncSessionContext(
            acquire_connection=object,
            release_connection=lambda _conn, **_kw: None,
            statement_config=config.statement_config,
            driver_features={},
            prepare_driver=lambda drv: drv,
            driver_class=_DummySyncDriver,
        )
        with session_ctx as driver:
            assert isinstance(driver, _DummySyncDriver)

    monkeypatch.undo()
    monkeypatch.setattr(oracledb_typing, "_SYNC_DRIVER_CLS", None)
    import_calls = 0
    original_import_module = importlib.import_module

    def counted_import(name: str, package: str | None = None) -> Any:
        nonlocal import_calls
        if name == "sqlspec.adapters.oracledb.driver":
            import_calls += 1
        return original_import_module(name, package)

    monkeypatch.setattr(oracledb_typing.importlib, "import_module", counted_import)
    assert oracledb_typing._resolve_sync_driver_type() is OracleSyncDriver
    assert oracledb_typing._resolve_sync_driver_type() is OracleSyncDriver
    assert import_calls == 1


@pytest.mark.anyio
async def test_oracle_async_provide_session_passes_driver_class_and_skips_import(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """OracleAsyncConfig passes driver_class so repeated entries never call _resolve_async_driver_type."""
    import importlib

    def fail_resolve() -> Any:
        msg = "_resolve_async_driver_type should not be called when driver_class is passed"
        raise AssertionError(msg)

    monkeypatch.setattr(oracledb_typing, "_resolve_async_driver_type", fail_resolve)
    config = OracleAsyncConfig()
    ctx = config.provide_session()
    assert isinstance(ctx, oracledb_typing.OracleAsyncSessionContext)
    assert ctx._driver_class is OracleAsyncDriver

    async def _acquire() -> object:
        return object()

    async def _release(_conn: object, **_kw: Any) -> None:
        return None

    for _ in range(3):
        session_ctx = oracledb_typing.OracleAsyncSessionContext(
            acquire_connection=_acquire,
            release_connection=_release,
            statement_config=config.statement_config,
            driver_features={},
            prepare_driver=lambda drv: drv,
            driver_class=_DummyAsyncDriver,
        )
        async with session_ctx as driver:
            assert isinstance(driver, _DummyAsyncDriver)

    monkeypatch.undo()
    monkeypatch.setattr(oracledb_typing, "_ASYNC_DRIVER_CLS", None)
    import_calls = 0
    original_import_module = importlib.import_module

    def counted_import(name: str, package: str | None = None) -> Any:
        nonlocal import_calls
        if name == "sqlspec.adapters.oracledb.driver":
            import_calls += 1
        return original_import_module(name, package)

    monkeypatch.setattr(oracledb_typing.importlib, "import_module", counted_import)
    assert oracledb_typing._resolve_async_driver_type() is OracleAsyncDriver
    assert oracledb_typing._resolve_async_driver_type() is OracleAsyncDriver
    assert import_calls == 1
