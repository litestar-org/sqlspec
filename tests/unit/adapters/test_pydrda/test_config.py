"""Unit tests for pyDRDA sync/async configs, TypedDicts, capability flags, and package exports."""

import importlib
from typing import Any

import pytest
from drda.aio.connection import AsyncConnection as DrdaAsyncConnection
from drda.aio.cursor import AsyncCursor as DrdaAsyncCursor
from drda.connection import Connection as DrdaSyncConnection
from drda.cursor import Cursor as DrdaSyncCursor

import sqlspec.adapters.pydrda as pydrda_pkg
from sqlspec.adapters.pydrda._typing import (
    PydrdaAsyncConnection,
    PydrdaAsyncCursor,
    PydrdaAsyncSessionContext,
    PydrdaSyncConnection,
    PydrdaSyncCursor,
    PydrdaSyncSessionContext,
)
from sqlspec.adapters.pydrda.config import (
    PydrdaAsyncConfig,
    PydrdaAsyncConnectionContext,
    PydrdaAsyncPoolParams,
    PydrdaConnectionParams,
    PydrdaDriverFeatures,
    PydrdaPoolParams,
    PydrdaSyncConfig,
    PydrdaSyncConnectionContext,
    build_connection_config,
)
from sqlspec.adapters.pydrda.core import default_statement_config
from sqlspec.adapters.pydrda.data_dictionary import Db2VersionInfo, PydrdaAsyncDataDictionary, PydrdaSyncDataDictionary
from sqlspec.adapters.pydrda.driver import (
    PydrdaAsyncDriver,
    PydrdaAsyncExceptionHandler,
    PydrdaSyncDriver,
    PydrdaSyncExceptionHandler,
)
from sqlspec.adapters.pydrda.pool import PydrdaAsyncConnectionPool, PydrdaSyncConnectionPool
from sqlspec.adapters.pydrda.tenant import (
    PydrdaAsyncGlobalVariableStrategy,
    PydrdaAsyncTenantLease,
    PydrdaSyncGlobalVariableStrategy,
    PydrdaSyncTenantLease,
)
from sqlspec.base import SQLSpec
from sqlspec.core import TypeCoercionCapabilities
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import EventRuntimeHints
from sqlspec.utils.adapters import resolve_adapter_name
from tests.unit.adapters.test_pydrda._fakes import FakeDrdaAioModule, FakeDrdaModule

EXPECTED_EXPORTS: tuple[str, ...] = (
    "Db2VersionInfo",
    "PydrdaAsyncConfig",
    "PydrdaAsyncDataDictionary",
    "PydrdaAsyncDriver",
    "PydrdaAsyncExceptionHandler",
    "PydrdaAsyncGlobalVariableStrategy",
    "PydrdaAsyncPoolParams",
    "PydrdaConnectionParams",
    "PydrdaDriverFeatures",
    "PydrdaPoolParams",
    "PydrdaSyncConfig",
    "PydrdaSyncDataDictionary",
    "PydrdaSyncDriver",
    "PydrdaSyncExceptionHandler",
    "PydrdaSyncGlobalVariableStrategy",
    "build_connection_config",
    "default_statement_config",
)


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
def test_default_config_populates_localhost_and_sample(config_cls: type[Any]) -> None:
    """Parameterless config construction defaults to localhost/SAMPLE with standard DRDA defaults."""
    config = config_cls()
    assert config.connection_config == {
        "host": "localhost",
        "database": "SAMPLE",
        "port": 50000,
        "use_ssl": False,
        "autocommit": True,
    }


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
@pytest.mark.parametrize(
    ("raw_config", "expected_subset"),
    [
        (
            {
                "host": "db2.internal",
                "database": "PRODDB",
                "port": 50001,
                "user": "appuser",
                "password": "test-token-placeholder",
                "use_ssl": True,
                "ssl_client_cert_path": "/etc/ssl/ca.pem",
                "timeout": 15.0,
                "current_schema": "app",
                "autocommit": False,
                "pool_recycle_seconds": 3600,
                "health_check_interval": 10.0,
            },
            {
                "host": "db2.internal",
                "database": "PRODDB",
                "port": 50001,
                "user": "appuser",
                "password": "test-token-placeholder",
                "use_ssl": True,
                "ssl_client_cert_path": "/etc/ssl/ca.pem",
                "timeout": 15.0,
                "current_schema": "app",
                "autocommit": False,
                "pool_recycle_seconds": 3600,
                "health_check_interval": 10.0,
            },
        ),
        (
            {
                "dsn": "db2://u1:test-token-placeholder@db2-a:50002/SALES?use_ssl=true&ssl_client_cert_path=/etc/ssl/ca.pem",
                "port": 50009,
            },
            {
                "host": "db2-a",
                "database": "SALES",
                "port": 50009,
                "user": "u1",
                "password": "test-token-placeholder",
                "use_ssl": True,
                "ssl_client_cert_path": "/etc/ssl/ca.pem",
                "autocommit": True,
            },
        ),
        (
            {"dsn": "pydrda://db2-b/ANALYTICS?autocommit=false&current_schema=DW", "database": "OVERRIDE"},
            {
                "host": "db2-b",
                "database": "OVERRIDE",
                "port": 50000,
                "use_ssl": False,
                "autocommit": False,
                "current_schema": "DW",
            },
        ),
    ],
)
def test_explicit_and_dsn_configs_normalize(
    config_cls: type[Any], raw_config: dict[str, Any], expected_subset: dict[str, Any]
) -> None:
    """Explicit connection fields and db2:// / pydrda:// DSN overrides normalize consistently."""
    config = config_cls(connection_config=raw_config)
    assert config.connection_config == expected_subset


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
@pytest.mark.parametrize(
    "bad_config",
    [
        {},
        {"host": "db2.internal"},
        {"database": "SAMPLE"},
        {"host": "db2.internal", "database": "SAMPLE", "hostname": "cli.host"},
        {"host": "db2.internal", "database": "SAMPLE", "protocol": "TCPIP"},
        {"host": "db2.internal", "database": "SAMPLE", "read_only": True},
        {"host": "db2.internal", "database": "SAMPLE", "unknown_option": 123},
    ],
)
def test_invalid_or_unknown_connection_config_raises(config_cls: type[Any], bad_config: dict[str, Any]) -> None:
    """Explicit configs missing required keys or passing unknown/IBM-CLI keys raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        config_cls(connection_config=bad_config)


def test_async_config_preserves_async_pool_options_and_strips_none() -> None:
    """PydrdaAsyncConfig retains non-None max_size and acquire_timeout while omitting None keys."""
    config = PydrdaAsyncConfig(
        connection_config={
            "host": "db2.async",
            "database": "SAMPLE",
            "max_size": 7,
            "acquire_timeout": 12.5,
            "timeout": None,
        }
    )
    assert config.connection_config["max_size"] == 7
    assert config.connection_config["acquire_timeout"] == 12.5
    assert "timeout" not in config.connection_config


@pytest.mark.parametrize(
    ("config_cls", "driver_cls", "connection_cls", "strategy_cls", "lease_cls"),
    [
        (
            PydrdaSyncConfig,
            PydrdaSyncDriver,
            PydrdaSyncConnection,
            PydrdaSyncGlobalVariableStrategy,
            PydrdaSyncTenantLease,
        ),
        (
            PydrdaAsyncConfig,
            PydrdaAsyncDriver,
            PydrdaAsyncConnection,
            PydrdaAsyncGlobalVariableStrategy,
            PydrdaAsyncTenantLease,
        ),
    ],
)
def test_capabilities_and_adapter_resolution(
    config_cls: type[Any],
    driver_cls: type[Any],
    connection_cls: type[Any],
    strategy_cls: type[Any],
    lease_cls: type[Any],
) -> None:
    """Sync and async configs expose identical capability flags and resolve adapter_name to pydrda."""
    config = config_cls()
    assert config_cls.adapter_name == "pydrda"
    assert resolve_adapter_name(config_cls) == "pydrda"
    assert resolve_adapter_name(config) == "pydrda"
    assert config_cls.driver_type is driver_cls
    assert config_cls.connection_type is connection_cls
    assert config_cls.supports_tenant_strategy is True
    assert config_cls.tenant_strategy_shorthands == frozenset({"default", "rcac", "global_variable"})
    assert config_cls.tenant_strategy_type is strategy_cls
    assert config_cls.tenant_lease_type is lease_cls
    assert config_cls.supports_transactional_ddl is True
    assert config_cls.supports_migration_schemas is True
    assert config_cls.supports_native_arrow_export is True
    assert config_cls.supports_native_arrow_import is False
    assert config_cls.supports_native_parquet_export is False
    assert config_cls.supports_native_parquet_import is False
    assert config_cls.supports_native_row_streaming is True
    assert config_cls.type_coercion_capabilities == TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=False, uuid_binding="text"
    )
    assert config.get_event_runtime_hints() == EventRuntimeHints(poll_interval=0.25, lease_seconds=5)


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
@pytest.mark.parametrize(
    ("driver_features", "extension_config", "expected_events"),
    [
        (None, None, None),
        ({"enable_events": True}, None, {"backend": "poll_queue"}),
        ({"enable_events": True, "events_backend": "poll_queue"}, None, {"backend": "poll_queue"}),
        ({"events_backend": "poll_queue"}, None, {"backend": "poll_queue"}),
        ({"enable_events": False}, {"events": {"backend": "poll_queue"}}, None),
        (None, {"events": {"queue_table": "APP_EVENTS"}}, {"queue_table": "APP_EVENTS", "backend": "poll_queue"}),
    ],
)
def test_events_extension_config_propagation(
    config_cls: type[Any],
    driver_features: dict[str, Any] | None,
    extension_config: dict[str, Any] | None,
    expected_events: dict[str, Any] | None,
) -> None:
    """Driver features enable_events and events_backend propagate cleanly into extension_config."""
    config = config_cls(driver_features=driver_features, extension_config=extension_config)
    if expected_events is None:
        assert "events" not in config.extension_config
    else:
        assert config.extension_config.get("events") == expected_events


def test_sync_signature_namespace_preserves_native_drda_types() -> None:
    """PydrdaSyncConfig.get_signature_namespace exposes native drda sync types and config symbols."""
    namespace = PydrdaSyncConfig().get_signature_namespace()
    assert namespace["PydrdaSyncConnection"] is DrdaSyncConnection
    assert namespace["PydrdaRawCursor"] is DrdaSyncCursor
    assert namespace["PydrdaSyncConfig"] is PydrdaSyncConfig
    assert namespace["PydrdaSyncConnectionContext"] is PydrdaSyncConnectionContext
    assert namespace["PydrdaSyncConnectionPool"] is PydrdaSyncConnectionPool
    assert namespace["PydrdaSyncCursor"] is PydrdaSyncCursor
    assert namespace["PydrdaSyncDriver"] is PydrdaSyncDriver
    assert namespace["PydrdaSyncExceptionHandler"] is PydrdaSyncExceptionHandler
    assert namespace["PydrdaSyncSessionContext"] is PydrdaSyncSessionContext
    assert namespace["PydrdaConnectionParams"] is PydrdaConnectionParams
    assert namespace["PydrdaPoolParams"] is PydrdaPoolParams
    assert namespace["PydrdaDriverFeatures"] is PydrdaDriverFeatures


def test_async_signature_namespace_preserves_native_drda_types() -> None:
    """PydrdaAsyncConfig.get_signature_namespace exposes native drda async types and config symbols."""
    namespace = PydrdaAsyncConfig().get_signature_namespace()
    assert namespace["PydrdaAsyncConnection"] is DrdaAsyncConnection
    assert namespace["PydrdaAsyncRawCursor"] is DrdaAsyncCursor
    assert namespace["PydrdaAsyncConfig"] is PydrdaAsyncConfig
    assert namespace["PydrdaAsyncConnectionContext"] is PydrdaAsyncConnectionContext
    assert namespace["PydrdaAsyncConnectionPool"] is PydrdaAsyncConnectionPool
    assert namespace["PydrdaAsyncCursor"] is PydrdaAsyncCursor
    assert namespace["PydrdaAsyncDriver"] is PydrdaAsyncDriver
    assert namespace["PydrdaAsyncExceptionHandler"] is PydrdaAsyncExceptionHandler
    assert namespace["PydrdaAsyncSessionContext"] is PydrdaAsyncSessionContext
    assert namespace["PydrdaConnectionParams"] is PydrdaConnectionParams
    assert namespace["PydrdaPoolParams"] is PydrdaPoolParams
    assert namespace["PydrdaAsyncPoolParams"] is PydrdaAsyncPoolParams
    assert namespace["PydrdaDriverFeatures"] is PydrdaDriverFeatures


def test_package_all_matches_exact_sorted_17_exports() -> None:
    """sqlspec.adapters.pydrda.__all__ exports exactly the 17 contract symbols in sorted order."""
    assert pydrda_pkg.__all__ == EXPECTED_EXPORTS
    assert len(pydrda_pkg.__all__) == 17


@pytest.mark.parametrize(
    ("export_name", "expected_obj"),
    [
        ("Db2VersionInfo", Db2VersionInfo),
        ("PydrdaAsyncConfig", PydrdaAsyncConfig),
        ("PydrdaAsyncDataDictionary", PydrdaAsyncDataDictionary),
        ("PydrdaAsyncDriver", PydrdaAsyncDriver),
        ("PydrdaAsyncExceptionHandler", PydrdaAsyncExceptionHandler),
        ("PydrdaAsyncGlobalVariableStrategy", PydrdaAsyncGlobalVariableStrategy),
        ("PydrdaAsyncPoolParams", PydrdaAsyncPoolParams),
        ("PydrdaConnectionParams", PydrdaConnectionParams),
        ("PydrdaDriverFeatures", PydrdaDriverFeatures),
        ("PydrdaPoolParams", PydrdaPoolParams),
        ("PydrdaSyncConfig", PydrdaSyncConfig),
        ("PydrdaSyncDataDictionary", PydrdaSyncDataDictionary),
        ("PydrdaSyncDriver", PydrdaSyncDriver),
        ("PydrdaSyncExceptionHandler", PydrdaSyncExceptionHandler),
        ("PydrdaSyncGlobalVariableStrategy", PydrdaSyncGlobalVariableStrategy),
        ("build_connection_config", build_connection_config),
        ("default_statement_config", default_statement_config),
    ],
)
def test_package_exports_resolve_to_expected_objects(export_name: str, expected_obj: Any) -> None:
    """Every exported symbol in sqlspec.adapters.pydrda resolves to its defining object."""
    module = importlib.import_module("sqlspec.adapters.pydrda")
    assert getattr(module, export_name) is expected_obj


def test_sync_tenant_create_connection_rejected_before_opening_connection(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
) -> None:
    """PydrdaSyncConfig with tenant_strategy rejects standalone create_connection() without opening a socket."""
    drda_module, _ = fake_drda
    config = PydrdaSyncConfig(driver_features={"tenant_strategy": "rcac"})
    with pytest.raises(ImproperConfigurationError, match="tenant configurations require"):
        config.create_connection()
    assert drda_module.connect_calls == []


async def test_async_tenant_create_connection_rejected_before_opening_connection(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
) -> None:
    """PydrdaAsyncConfig with tenant_strategy rejects standalone create_connection() without opening a socket."""
    _, aio_module = fake_drda
    config = PydrdaAsyncConfig(driver_features={"tenant_strategy": "rcac"})
    with pytest.raises(ImproperConfigurationError, match="tenant configurations require"):
        await config.create_connection()
    assert aio_module.connect_calls == []


def test_sync_create_connection_and_hook(fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]) -> None:
    """Non-tenant sync create_connection opens a standalone connection and fires on_connection_create."""
    drda_module, _ = fake_drda
    hooked: list[Any] = []
    config = PydrdaSyncConfig(
        connection_config={"host": "db2.sync", "database": "SAMPLE"},
        driver_features={"on_connection_create": hooked.append},
    )
    conn = config.create_connection()
    assert len(drda_module.connect_calls) == 1
    assert hooked == [conn]
    config.close_pool()
    assert config.connection_instance is None


async def test_async_create_connection_and_hook(fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]) -> None:
    """Non-tenant async create_connection opens a standalone connection and awaits async on_connection_create."""
    _, aio_module = fake_drda
    hooked: list[Any] = []

    async def on_create(conn: Any) -> None:
        hooked.append(conn)

    config = PydrdaAsyncConfig(
        connection_config={"host": "db2.async", "database": "SAMPLE", "max_size": 3, "acquire_timeout": 5.0},
        driver_features={"on_connection_create": on_create},
    )
    conn = await config.create_connection()
    assert len(aio_module.connect_calls) == 1
    assert hooked == [conn]
    await config.close_pool()
    assert config.connection_instance is None


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
@pytest.mark.parametrize(
    ("replica_input", "expected_host", "expected_port", "expected_database"),
    [
        ("replica.local", "replica.local", 50000, "PRIMARYDB"),
        ("replica.local:50001", "replica.local", 50001, "PRIMARYDB"),
        ("[::1]:50002", "::1", 50002, "PRIMARYDB"),
        ("db2://replica-dsn:50003/REPLDB", "replica-dsn", 50003, "REPLDB"),
        ("pydrda://replica-pydrda:50004/REPLDB2", "replica-pydrda", 50004, "REPLDB2"),
        ({"host": "replica-map", "port": 50005}, "replica-map", 50005, "PRIMARYDB"),
        (
            {"connection_config_overrides": {"host": "replica-nested", "port": 50006}},
            "replica-nested",
            50006,
            "PRIMARYDB",
        ),
    ],
)
def test_replica_spec_overrides_normalize_without_cli_read_only(
    config_cls: type[Any],
    replica_input: str | dict[str, Any],
    expected_host: str,
    expected_port: int,
    expected_database: str,
) -> None:
    """Replica specifications normalize DRDA endpoints without injecting unsupported IBM CLI read_only."""
    config = config_cls(
        connection_config={"host": "primary.local", "port": 50000, "database": "PRIMARYDB"}, replicas=[replica_input]
    )
    replica_cfg = config.replica_groups["default"].configs[0]
    assert replica_cfg.connection_config["host"] == expected_host
    assert replica_cfg.connection_config["port"] == expected_port
    assert replica_cfg.connection_config["database"] == expected_database
    assert "read_only" not in replica_cfg.connection_config


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
@pytest.mark.parametrize("bad_replica", [True, "", "   ", "replica.local:notaport"])
def test_invalid_replica_specs_raise(config_cls: type[Any], bad_replica: Any) -> None:
    """Unsupported boolean shorthand, blank endpoints, and non-integer ports raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        config_cls(connection_config={"host": "primary.local", "database": "PRIMARYDB"}, replicas=[bad_replica])


@pytest.mark.parametrize(
    (
        "autocommit",
        "transaction",
        "explicit_commit",
        "expected_mid_commits",
        "expected_mid_uncommitted",
        "expected_commits",
        "expected_rollbacks",
    ),
    [
        (True, False, False, 1, 0, 1, 1),
        (False, False, False, 0, 1, 0, 2),
        (True, True, False, 0, 1, 0, 2),
        (True, True, True, 1, 0, 1, 1),
    ],
)
def test_sync_provide_session_autocommit_transaction_and_close_lifecycle(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    autocommit: bool,
    transaction: bool,
    explicit_commit: bool,
    expected_mid_commits: int,
    expected_mid_uncommitted: int,
    expected_commits: int,
    expected_rollbacks: int,
) -> None:
    """Sync provide_session enforces autocommit baseline, transaction rollback on exit, and driver detachment."""
    drda_module, _ = fake_drda
    config = PydrdaSyncConfig(connection_config={"host": "db2.local", "database": "SAMPLE", "autocommit": autocommit})

    with config.provide_session(transaction=transaction) as driver:
        driver.execute("INSERT INTO ITEMS (ID) VALUES (?)", (1,))
        if explicit_commit:
            driver.commit()
        conn = drda_module.connections[0]
        assert conn.commits == expected_mid_commits
        assert conn.uncommitted_writes == expected_mid_uncommitted

    conn = drda_module.connections[0]
    assert conn.commits == expected_commits
    assert conn.rollbacks == expected_rollbacks
    assert conn.uncommitted_writes == 0
    assert driver.connection is _CLOSED_CONNECTION
    config.close_pool()


@pytest.mark.parametrize(
    (
        "autocommit",
        "transaction",
        "explicit_commit",
        "expected_mid_commits",
        "expected_mid_uncommitted",
        "expected_commits",
        "expected_rollbacks",
    ),
    [
        (True, False, False, 1, 0, 1, 1),
        (False, False, False, 0, 1, 0, 2),
        (True, True, False, 0, 1, 0, 2),
        (True, True, True, 1, 0, 1, 1),
    ],
)
async def test_async_provide_session_autocommit_transaction_and_close_lifecycle(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    autocommit: bool,
    transaction: bool,
    explicit_commit: bool,
    expected_mid_commits: int,
    expected_mid_uncommitted: int,
    expected_commits: int,
    expected_rollbacks: int,
) -> None:
    """Async provide_session enforces autocommit baseline, transaction rollback on exit, and driver detachment."""
    _, aio_module = fake_drda
    config = PydrdaAsyncConfig(connection_config={"host": "db2.local", "database": "SAMPLE", "autocommit": autocommit})

    async with config.provide_session(transaction=transaction) as driver:
        await driver.execute("INSERT INTO ITEMS (ID) VALUES (?)", (1,))
        if explicit_commit:
            await driver.commit()
        conn = aio_module.connections[0]
        assert conn.commits == expected_mid_commits
        assert conn.uncommitted_writes == expected_mid_uncommitted

    conn = aio_module.connections[0]
    assert conn.commits == expected_commits
    assert conn.rollbacks == expected_rollbacks
    assert conn.uncommitted_writes == 0
    assert driver.connection is _CLOSED_CONNECTION
    await config.close_pool()


def test_sqlspec_get_session_sync_honors_autocommit_false(fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]) -> None:
    """SQLSpec.get_session() applies autocommit=False via _prepare_driver even without driver_type autocommit kwarg."""
    drda_module, _ = fake_drda
    spec = SQLSpec()
    config = spec.add_config(
        PydrdaSyncConfig(connection_config={"host": "db2.local", "database": "SAMPLE", "autocommit": False})
    )
    driver = spec.get_session(config)
    driver.execute("INSERT INTO ITEMS (ID) VALUES (?)", (1,))
    conn = drda_module.connections[0]
    assert conn.commits == 0
    assert conn.uncommitted_writes == 1
    config.close_pool()


async def test_sqlspec_get_session_async_honors_autocommit_false(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
) -> None:
    """Async SQLSpec.get_session() applies autocommit=False via _prepare_driver."""
    _, aio_module = fake_drda
    spec = SQLSpec()
    config = spec.add_config(
        PydrdaAsyncConfig(connection_config={"host": "db2.local", "database": "SAMPLE", "autocommit": False})
    )
    driver = await spec.get_session(config)
    await driver.execute("INSERT INTO ITEMS (ID) VALUES (?)", (1,))
    conn = aio_module.connections[0]
    assert conn.commits == 0
    assert conn.uncommitted_writes == 1
    await config.close_pool()


@pytest.mark.parametrize(
    "invalid_pool_opts",
    [
        {"max_size": 0},
        {"max_size": -1},
        {"max_size": True},
        {"max_size": "4"},
        {"acquire_timeout": 0},
        {"acquire_timeout": -1.0},
        {"acquire_timeout": float("nan")},
        {"acquire_timeout": float("inf")},
        {"acquire_timeout": False},
    ],
)
def test_async_config_rejects_invalid_max_size_and_acquire_timeout(invalid_pool_opts: dict[str, Any]) -> None:
    """``PydrdaAsyncConfig`` validates ``max_size`` and ``acquire_timeout`` at construction time."""
    with pytest.raises(ImproperConfigurationError):
        PydrdaAsyncConfig(connection_config={"host": "db2.async", "database": "SAMPLE", **invalid_pool_opts})


async def test_async_provide_connection_does_not_mask_body_exception_on_rollback_failure(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
) -> None:
    """A body exception inside ``provide_connection()`` propagates even when checkin ``rollback()`` raises."""
    _, aio_module = fake_drda
    config = PydrdaAsyncConfig(
        connection_config={"host": "db2.local", "database": "SAMPLE", "max_size": 1, "acquire_timeout": 1.0}
    )

    try:
        with pytest.raises(RuntimeError, match="body boom"):
            async with config.provide_connection():
                aio_module.connections[0].rollback_error = OSError("broken socket on checkin")
                msg = "body boom"
                raise RuntimeError(msg)

        pool = await config.provide_pool()
        assert pool.size() == 0
        assert pool.checked_out() == 0
        assert aio_module.connections[0].closed is True

        with pytest.raises(OSError, match="normal exit rollback failure"):
            async with config.provide_connection():
                aio_module.connections[1].rollback_error = OSError("normal exit rollback failure")

        assert pool.size() == 0
        assert pool.checked_out() == 0
    finally:
        await config.close_pool()


async def test_async_provide_session_does_not_mask_body_exception_on_rollback_failure(
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
) -> None:
    """A body exception inside ``provide_session()`` propagates even when checkin ``rollback()`` raises."""
    _, aio_module = fake_drda
    config = PydrdaAsyncConfig(
        connection_config={"host": "db2.local", "database": "SAMPLE", "max_size": 1, "acquire_timeout": 1.0}
    )

    try:
        with pytest.raises(RuntimeError, match="session boom"):
            async with config.provide_session() as driver:
                driver.connection.rollback_error = OSError("broken socket on session checkin")
                msg = "session boom"
                raise RuntimeError(msg)

        pool = await config.provide_pool()
        assert pool.size() == 0
        assert pool.checked_out() == 0
        assert aio_module.connections[0].closed is True

        with pytest.raises(OSError, match="normal exit session rollback failure"):
            async with config.provide_session() as driver2:
                driver2.connection.rollback_error = OSError("normal exit session rollback failure")

        assert pool.size() == 0
        assert pool.checked_out() == 0
    finally:
        await config.close_pool()


@pytest.mark.parametrize("config_cls", [PydrdaSyncConfig, PydrdaAsyncConfig])
def test_pydrda_rejects_unknown_key_even_when_none(config_cls: type[Any]) -> None:
    """Unknown keys are validated before stripping None values."""
    with pytest.raises(ImproperConfigurationError, match="bogus"):
        build_connection_config({"host": "h", "database": "d", "bogus": None})
    with pytest.raises(ImproperConfigurationError, match="bogus"):
        config_cls(connection_config={"host": "h", "database": "d", "bogus": None})


@pytest.mark.parametrize("async_key", ["max_size", "acquire_timeout"])
@pytest.mark.parametrize("value", [5, None])
def test_pydrda_sync_config_rejects_async_pool_keys(async_key: str, value: Any) -> None:
    """PydrdaSyncConfig rejects async-only pool parameters even when set to None."""
    with pytest.raises(ImproperConfigurationError, match="Async-only"):
        PydrdaSyncConfig(connection_config={"host": "h", "database": "d", async_key: value})


@pytest.mark.parametrize(
    "bad_tls_config",
    [
        {"host": "h", "database": "d", "use_ssl": True},
        {"host": "h", "database": "d", "use_ssl": True, "ssl_client_cert_path": ""},
        {"host": "h", "database": "d", "use_ssl": True, "ssl_client_cert_path": "   "},
        {"host": "h", "database": "d", "use_ssl": False, "ssl_client_cert_path": ""},
        {"host": "h", "database": "d", "use_ssl": False, "ssl_client_cert_path": "/etc/ssl/ca.pem"},
        {"host": "h", "database": "d", "ssl_client_cert_path": "/etc/ssl/ca.pem"},
        {
            "dsn": "db2://h/d?use_ssl=true&ssl_client_cert_path=/etc/ssl/ca.pem",
            "use_ssl": False,
            "ssl_client_cert_path": "/etc/ssl/other.pem",
        },
        {"dsn": "db2://h/d?use_ssl=true&use_ssl=false"},
        {"dsn": "db2://h/d?timeout=5&TIMEOUT=10"},
    ],
)
def test_pydrda_rejects_invalid_coupled_tls_and_duplicate_dsn_query_keys(bad_tls_config: dict[str, Any]) -> None:
    """Coupled TLS invariants and duplicate DSN query parameters raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_tls_config)


def test_pydrda_use_ssl_false_override_strips_dsn_cert_path() -> None:
    """Overriding a TLS DSN with top-level use_ssl=False strips the inherited DSN cert path."""
    cfg = build_connection_config({
        "dsn": "db2://h/d?use_ssl=true&ssl_client_cert_path=/etc/ssl/ca.pem",
        "use_ssl": False,
    })
    assert cfg["use_ssl"] is False
    assert "ssl_client_cert_path" not in cfg
