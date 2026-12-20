"""Explicit tenant sessions preserve context across the complete session lifetime."""

import asyncio
from collections.abc import AsyncGenerator, Generator
from contextlib import asynccontextmanager, contextmanager
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from uuid import UUID

import pytest

from sqlspec import SQLSpec
from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.bigquery import BigQueryConfig
from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgConfig
from sqlspec.adapters.cockroach_psycopg import CockroachPsycopgAsyncConfig, CockroachPsycopgSyncConfig
from sqlspec.adapters.db2.config import Db2AsyncConfig, Db2SyncConfig
from sqlspec.adapters.mssql_python import MssqlPythonConfig
from sqlspec.adapters.oracledb import OracleAsyncConfig, OracleSyncConfig
from sqlspec.adapters.psqlpy import PsqlpyConfig
from sqlspec.adapters.psycopg import PsycopgAsyncConfig, PsycopgSyncConfig
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pymssql import PymssqlConfig
from sqlspec.adapters.spanner import SpannerAsyncConfig, SpannerSyncConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.base import coerce_sqlspec
from sqlspec.config import AsyncDatabaseConfig, DatabaseConfigProtocol, SyncDatabaseConfig
from sqlspec.core import StatementConfig
from sqlspec.core.config_runtime import AsyncTenantSessionContext, SyncTenantSessionContext
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.loader import SQLFileLoader
from sqlspec.utils.tenant import TenantContext, TenantContextPayload

_ArrowOdbcConfig: type[Any] | None = None
try:
    from sqlspec.adapters.arrow_odbc import ArrowOdbcConfig

    _ArrowOdbcConfig = ArrowOdbcConfig
except (ImportError, OSError):
    pass

_NON_TENANT_CONFIG_TYPES: list[Any] = [
    SqliteConfig,
    AiosqliteConfig,
    AdbcConfig,
    pytest.param(
        _ArrowOdbcConfig,
        marks=pytest.mark.skipif(_ArrowOdbcConfig is None, reason="arrow_odbc native library unavailable"),
    ),
    BigQueryConfig,
    SpannerSyncConfig,
    SpannerAsyncConfig,
]


@pytest.fixture(
    params=[
        AsyncpgConfig,
        CockroachAsyncpgConfig,
        CockroachPsycopgAsyncConfig,
        CockroachPsycopgSyncConfig,
        MssqlPythonConfig,
        OracleAsyncConfig,
        OracleSyncConfig,
        PsqlpyConfig,
        PsycopgAsyncConfig,
        PsycopgSyncConfig,
        PymssqlConfig,
    ],
    ids=lambda cls: cls.__name__,
)
def tenant_config(request: pytest.FixtureRequest) -> Any:
    return request.param(
        connection_config={"pool_enabled": False} if request.param is MssqlPythonConfig else {},
        driver_features={"tenant_strategy": True},
    )


@pytest.mark.parametrize("failure", [None, "acquire", "prepare", "body", "release"])
async def test_explicit_tenant_covers_session_lifetime(
    tenant_config: Any, failure: str | None, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[tuple[str, TenantContextPayload | None]] = []
    payload = TenantContextPayload("tenant-a", {"region": "west"})
    error = RuntimeError("session failed")
    connection = MagicMock()
    connection.info.transaction_status = 0
    statement_config = StatementConfig(dialect="postgres")

    def record(stage: str) -> None:
        events.append((stage, TenantContext.get()))
        if stage == failure:
            raise error

    def acquire() -> Any:
        record("acquire")
        return connection

    def release(*args: Any, **kwargs: Any) -> None:
        record("release")

    def prepare(driver: Any) -> Any:
        record("prepare")
        assert driver.connection is connection
        assert driver.statement_config is statement_config
        return driver

    async def async_acquire() -> Any:
        return acquire()

    async def async_release(*args: Any, **kwargs: Any) -> None:
        release(*args, **kwargs)

    lease = SimpleNamespace(
        acquire=async_acquire if tenant_config.is_async else acquire,
        release=async_release if tenant_config.is_async else release,
    )
    monkeypatch.setattr(type(tenant_config), "_create_tenant_lease", lambda self, **kwargs: lease)
    monkeypatch.setattr(type(tenant_config), "_prepare_driver", lambda self, driver: prepare(driver))
    context = tenant_config.provide_session(tenant=payload, statement_config=statement_config)
    assert TenantContext.get() is None
    with TenantContext.scope("outer") as outer:
        try:
            if tenant_config.is_async:
                async with context:
                    record("body")
            else:
                with context:
                    record("body")
        except RuntimeError as caught:
            assert failure is not None
            assert caught is error
        else:
            assert failure is None
        assert TenantContext.get() is outer
    expected = ["acquire"]
    if failure != "acquire":
        expected.append("prepare")
        if failure != "prepare":
            expected.append("body")
        expected.append("release")
    assert events == [(stage, payload) for stage in expected]


@pytest.mark.parametrize("tenant", ["tenant-a", UUID(int=1), TenantContextPayload.bypass()])
@pytest.mark.parametrize("registry", [False, True])
async def test_explicit_tenant_normalizes_identity_and_supports_registry(
    tenant: str | UUID | TenantContextPayload, registry: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = AsyncpgConfig(driver_features={"tenant_strategy": True})
    seen: list[TenantContextPayload | None] = []

    async def acquire() -> Any:
        seen.append(TenantContext.get())
        return MagicMock()

    async def release(*args: Any, **kwargs: Any) -> None:
        seen.append(TenantContext.get())

    monkeypatch.setattr(
        config, "_create_tenant_lease", lambda **kwargs: SimpleNamespace(acquire=acquire, release=release)
    )
    context = SQLSpec().provide_session(config, tenant=tenant) if registry else config.provide_session(tenant=tenant)
    async with context:
        payload = TenantContext.get()
        assert payload == (tenant if isinstance(tenant, TenantContextPayload) else TenantContextPayload(tenant))
    assert seen == [payload, payload]
    assert TenantContext.get() is None


@pytest.mark.parametrize("phase", ["acquire", "body", "release"])
async def test_explicit_tenant_restores_after_cancellation(phase: str, monkeypatch: pytest.MonkeyPatch) -> None:
    config = AsyncpgConfig(driver_features={"tenant_strategy": True})
    entered = asyncio.Event()

    async def block(stage: str) -> None:
        assert TenantContext.get_tenant_id() == "tenant-a"
        if stage == phase:
            entered.set()
            await asyncio.Event().wait()

    async def acquire() -> Any:
        await block("acquire")
        return MagicMock()

    async def release(*args: Any, **kwargs: Any) -> None:
        await block("release")

    monkeypatch.setattr(
        config, "_create_tenant_lease", lambda **kwargs: SimpleNamespace(acquire=acquire, release=release)
    )

    async def run() -> None:
        with TenantContext.scope("outer") as outer:
            try:
                async with config.provide_session(tenant="tenant-a"):
                    await block("body")
            finally:
                assert TenantContext.get() is outer

    owner = asyncio.create_task(run())
    await entered.wait()
    owner.cancel()
    with pytest.raises(asyncio.CancelledError):
        await owner


@pytest.mark.parametrize("config_type", _NON_TENANT_CONFIG_TYPES)
@pytest.mark.parametrize("use_bypass", [False, True])
async def test_explicit_tenant_or_bypass_requires_strategy(config_type: type[Any], use_bypass: bool) -> None:
    config = config_type()
    kwargs = {"bypass_tenant": True} if use_bypass else {"tenant": "tenant-a"}
    with TenantContext.scope("outer") as outer:
        with pytest.raises(ImproperConfigurationError, match="tenant_strategy"):
            if config.is_async:
                async with config.provide_session(**kwargs):
                    pytest.fail("session acquired without a tenant strategy")
            else:
                with config.provide_session(**kwargs):
                    pytest.fail("session acquired without a tenant strategy")
        assert TenantContext.get() is outer


@pytest.mark.parametrize("registry", [False, True])
async def test_bypass_tenant_parameter_binds_bypass_across_session_lifetime(
    tenant_config: Any, registry: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    seen: list[TenantContextPayload | None] = []
    connection = MagicMock()
    connection.info.transaction_status = 0

    def acquire() -> Any:
        seen.append(TenantContext.get())
        return connection

    def release(*args: Any, **kwargs: Any) -> None:
        seen.append(TenantContext.get())

    async def async_acquire() -> Any:
        return acquire()

    async def async_release(*args: Any, **kwargs: Any) -> None:
        release(*args, **kwargs)

    lease = SimpleNamespace(
        acquire=async_acquire if tenant_config.is_async else acquire,
        release=async_release if tenant_config.is_async else release,
    )
    monkeypatch.setattr(type(tenant_config), "_create_tenant_lease", lambda self, **kwargs: lease)
    monkeypatch.setattr(type(tenant_config), "_prepare_driver", lambda self, driver: driver)
    with TenantContext.scope("outer") as outer:
        context = (
            SQLSpec().provide_session(tenant_config, bypass_tenant=True)
            if registry
            else tenant_config.provide_session(bypass_tenant=True)
        )
        if tenant_config.is_async:
            async with context:
                assert TenantContext.is_bypassed() is True
                seen.append(TenantContext.get())
        else:
            with context:
                assert TenantContext.is_bypassed() is True
                seen.append(TenantContext.get())
        assert TenantContext.get() is outer
    bypass = TenantContextPayload.bypass()
    assert seen == [bypass, bypass, bypass]


async def test_bypass_tenant_rejects_simultaneous_tenant_or_missing_strategy(tenant_config: Any) -> None:
    with pytest.raises(ImproperConfigurationError, match="cannot combine tenant with bypass_tenant=True"):
        if tenant_config.is_async:
            async with tenant_config.provide_session(tenant="acme", bypass_tenant=True):
                pytest.fail("accepted conflicting tenant and bypass_tenant")
        else:
            with tenant_config.provide_session(tenant="acme", bypass_tenant=True):
                pytest.fail("accepted conflicting tenant and bypass_tenant")

    plain = AsyncpgConfig()
    with pytest.raises(ImproperConfigurationError, match="tenant_strategy"):
        async with plain.provide_session(bypass_tenant=True):
            pytest.fail("accepted bypass_tenant without tenant_strategy")


def test_coerce_sqlspec_normalizes_registry_single_config_and_sequence() -> None:
    c1 = SqliteConfig(connection_config={"database": ":memory:one"})
    c2 = SqliteConfig(connection_config={"database": ":memory:two"})
    loader = SQLFileLoader()

    existing = SQLSpec()
    existing.add_config(c1)
    assert coerce_sqlspec(existing, loader=loader) is existing
    assert existing.loader is loader

    single = coerce_sqlspec(c1, loader=loader)
    assert list(single.configs.values()) == [c1]
    assert single.loader is loader

    multi = coerce_sqlspec([c1, c2])
    assert list(multi.configs.values()) == [c1, c2]


@pytest.mark.parametrize("invalid", ["not-a-config", b"bytes", 42, None, [SqliteConfig(), "bad"]])
def test_coerce_sqlspec_rejects_invalid_inputs(invalid: Any) -> None:
    with pytest.raises(ImproperConfigurationError, match="SQLSpecPlugin expects"):
        coerce_sqlspec(invalid)


class _SyncTenantStubConfig(SyncDatabaseConfig[Any, Any, Any]):
    __slots__ = ("events", "failure_stage")
    supports_tenant_strategy = True

    def __init__(self, *, failure_stage: str | None = None, **kwargs: Any) -> None:
        self.events: list[tuple[str, str | None]] = []
        self.failure_stage = failure_stage
        super().__init__(**kwargs)

    def _create_pool(self) -> Any:
        return object()

    def _close_pool(self) -> None:
        return None

    def _resolve_tenant_strategy(self, strategy: Any) -> Any:
        if strategy is True:
            return SimpleNamespace(checkout=lambda *_a, **_kw: None, checkin=lambda *_a, **_kw: None)
        return strategy

    def _build_session_context(self, *args: Any, **kwargs: Any) -> Any:
        self.events.append(("provide_session", TenantContext.get_tenant_id()))
        if self.failure_stage == "provide_session":
            raise RuntimeError("provide_session failed")

        @contextmanager
        def _session() -> Generator[str]:
            self.events.append(("enter", TenantContext.get_tenant_id()))
            if self.failure_stage == "enter":
                raise RuntimeError("enter failed")
            try:
                yield "sync-session"
            finally:
                self.events.append(("exit", TenantContext.get_tenant_id()))

        return _session()


class _AsyncTenantStubConfig(AsyncDatabaseConfig[Any, Any, Any]):
    __slots__ = ("events", "failure_stage")
    supports_tenant_strategy = True

    def __init__(self, *, failure_stage: str | None = None, **kwargs: Any) -> None:
        self.events: list[tuple[str, str | None]] = []
        self.failure_stage = failure_stage
        super().__init__(**kwargs)

    async def _create_pool(self) -> Any:
        return object()

    async def _close_pool(self) -> None:
        return None

    def _resolve_tenant_strategy(self, strategy: Any) -> Any:
        if strategy is True:

            async def _noop(*_a: Any, **_kw: Any) -> None:
                return None

            return SimpleNamespace(checkout=_noop, checkin=_noop)
        return strategy

    def _build_session_context(self, *args: Any, **kwargs: Any) -> Any:
        self.events.append(("provide_session", TenantContext.get_tenant_id()))
        if self.failure_stage == "provide_session":
            raise RuntimeError("provide_session failed")

        @asynccontextmanager
        async def _session() -> AsyncGenerator[str]:
            self.events.append(("enter", TenantContext.get_tenant_id()))
            if self.failure_stage == "enter":
                raise RuntimeError("enter failed")
            try:
                yield "async-session"
            finally:
                self.events.append(("exit", TenantContext.get_tenant_id()))

        return _session()


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("failure_stage", [None, "provide_session", "enter"])
async def test_compiled_tenant_session_context_binds_and_cleans_up(
    asynchronous: bool, failure_stage: str | None
) -> None:
    config: Any = (
        _AsyncTenantStubConfig(failure_stage=failure_stage, driver_features={"tenant_strategy": True})
        if asynchronous
        else _SyncTenantStubConfig(failure_stage=failure_stage, driver_features={"tenant_strategy": True})
    )
    context: Any = config.provide_session(tenant="tenant-a")

    with TenantContext.scope("outer") as outer:
        if asynchronous:
            assert isinstance(context, AsyncTenantSessionContext)
            if failure_stage is None:
                async with context as session:
                    assert session == "async-session"
                    assert TenantContext.get_tenant_id() == "tenant-a"
                assert config.events == [("provide_session", "tenant-a"), ("enter", "tenant-a"), ("exit", "tenant-a")]
            else:
                with pytest.raises(RuntimeError, match=f"{failure_stage} failed"):
                    async with context:
                        pytest.fail("failing enter must not yield")
                expected_events = (
                    [("provide_session", "tenant-a")]
                    if failure_stage == "provide_session"
                    else [("provide_session", "tenant-a"), ("enter", "tenant-a")]
                )
                assert config.events == expected_events
        else:
            assert isinstance(context, SyncTenantSessionContext)
            if failure_stage is None:
                with context as session:
                    assert session == "sync-session"
                    assert TenantContext.get_tenant_id() == "tenant-a"
                assert config.events == [("provide_session", "tenant-a"), ("enter", "tenant-a"), ("exit", "tenant-a")]
            else:
                with pytest.raises(RuntimeError, match=f"{failure_stage} failed"):
                    with context:
                        pytest.fail("failing enter must not yield")
                expected_events = (
                    [("provide_session", "tenant-a")]
                    if failure_stage == "provide_session"
                    else [("provide_session", "tenant-a"), ("enter", "tenant-a")]
                )
                assert config.events == expected_events
        assert TenantContext.get() is outer


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_compiled_tenant_session_context_rejects_missing_strategy_on_enter(asynchronous: bool) -> None:
    config: Any = _AsyncTenantStubConfig() if asynchronous else _SyncTenantStubConfig()
    context: Any = config.provide_session(tenant="tenant-a")

    with TenantContext.scope("outer") as outer:
        if asynchronous:
            assert isinstance(context, AsyncTenantSessionContext)
            with pytest.raises(ImproperConfigurationError, match="tenant_strategy"):
                async with context:
                    pytest.fail("missing tenant_strategy must fail on enter")
        else:
            assert isinstance(context, SyncTenantSessionContext)
            with pytest.raises(ImproperConfigurationError, match="tenant_strategy"):
                with context:
                    pytest.fail("missing tenant_strategy must fail on enter")
        assert TenantContext.get() is outer
        assert config.events == []


@pytest.mark.parametrize(
    "config_type",
    [
        DatabaseConfigProtocol,
        SyncDatabaseConfig,
        AsyncDatabaseConfig,
        Db2SyncConfig,
        Db2AsyncConfig,
        OracleSyncConfig,
        OracleAsyncConfig,
        PydrdaSyncConfig,
        PydrdaAsyncConfig,
        _SyncTenantStubConfig,
        _AsyncTenantStubConfig,
    ],
)
def test_configs_use_build_context_hooks_without_legacy_impl_names(config_type: type[Any]) -> None:
    """Config classes expose _build_session_context and _build_connection_context without legacy suffix hooks."""
    assert hasattr(config_type, "_build_session_context")
    assert hasattr(config_type, "_build_connection_context")
    legacy_suffix = "impl"
    assert not hasattr(config_type, f"_provide_session_{legacy_suffix}")
    assert not hasattr(config_type, f"_provide_connection_{legacy_suffix}")
