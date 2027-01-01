"""Unit tests for ADBC config normalization helpers."""

import gc
import importlib.metadata
import json
import os
import sys
import threading
import weakref
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from importlib import import_module
from importlib.machinery import ModuleSpec
from pathlib import Path
from types import MappingProxyType, ModuleType
from typing import Any, cast, get_type_hints
from unittest.mock import MagicMock

import adbc_driver_manager.dbapi
import adbc_driver_sqlite.dbapi
import pytest
from adbc_driver_bigquery import DatabaseOptions
from adbc_driver_manager import AdbcStatusCode
from adbc_driver_manager import OperationalError as AdbcOperationalError

from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver
from sqlspec.adapters.adbc._typing import AdbcSessionContext
from sqlspec.adapters.adbc.config import AdbcConnectionParams
from sqlspec.adapters.adbc.core import (
    build_connection_config,
    get_statement_config,
    resolve_driver_connect_func,
    resolve_driver_name_from_config,
)
from sqlspec.adapters.adbc.pool import AdbcConnectionPool
from sqlspec.adapters.adbc.type_converter import get_adbc_type_converter
from sqlspec.core import SQL, ParameterStyle
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, SQLSpecError
from sqlspec.utils.module_loader import reset_dependency_cache


@pytest.fixture
def optional_driver_imports(monkeypatch: pytest.MonkeyPatch) -> Iterator[Callable[[str, bool], None]]:
    """Control optional SDK package imports through Python's module registry."""
    configured: set[str] = set()

    def configure(package: str, installed: bool) -> None:
        module = ModuleType(package) if installed else None
        if module is not None:
            module.__spec__ = ModuleSpec(package, loader=None, is_package=True)
        monkeypatch.setitem(sys.modules, package, module)
        reset_dependency_cache(package)
        configured.add(package)

    yield configure
    for package in configured:
        reset_dependency_cache(package)


def test_adbc_config_runs_connection_create_callback(monkeypatch: Any) -> None:
    """ADBC should run the connection hook when it creates a physical connection."""
    connection = MagicMock()
    seen: list[Any] = []

    def fake_connect(**_kwargs: Any) -> Any:
        return connection

    monkeypatch.setattr("sqlspec.adapters.adbc.config.resolve_driver_connect_func", lambda *_args: fake_connect)

    config = AdbcConfig(
        connection_config={"driver_name": "sqlite"}, driver_features={"on_connection_create": seen.append}
    )

    assert config.create_connection() is connection
    assert seen == [connection]
    assert "on_connection_create" not in config.driver_features


def test_adbc_session_json_bind_accepts_unhashable_callable_serializer() -> None:
    """A stateful callable serializer remains valid for public named parameter binding."""

    @dataclass
    class Serializer:
        marker: str

        def __call__(self, value: Any) -> str:
            return json.dumps({self.marker: value}, separators=(",", ":"))

    config = AdbcConfig(
        connection_config={"driver_name": "sqlite"},
        statement_config=get_statement_config("postgres"),
        driver_features={
            "json_serializer": Serializer("custom"),
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )
    with config.provide_session() as session:
        assert session.select_value("SELECT :payload", payload={"answer": 42}) == '{"custom":{"answer":42}}'


def test_adbc_converter_cache_preserves_distinct_equal_callable_identity() -> None:
    """Equal hashable serializer objects retain their distinct conversion behavior."""

    @dataclass(frozen=True)
    class Serializer:
        marker: str = field(compare=False)

        def __call__(self, value: Any) -> str:
            return json.dumps({self.marker: value}, separators=(",", ":"))

    first_serializer = Serializer("first")
    second_serializer = Serializer("second")
    first = get_adbc_type_converter("postgres", json_serializer=first_serializer)
    second = get_adbc_type_converter("postgres", json_serializer=second_serializer)
    assert first.convert_dict({"answer": 42}) == '{"first":{"answer":42}}'
    assert second.convert_dict({"answer": 42}) == '{"second":{"answer":42}}'


def test_adbc_converter_cache_releases_unused_serializer_after_turnover() -> None:
    """Live cache entries reuse converters without retaining discarded serializers indefinitely."""

    @dataclass
    class Serializer:
        marker: str

        def __call__(self, value: Any) -> str:
            return json.dumps({self.marker: value}, separators=(",", ":"))

    serializer = Serializer("original")
    reference = weakref.ref(serializer)
    retained = get_adbc_type_converter("postgres", json_serializer=serializer)
    assert get_adbc_type_converter("postgres", json_serializer=serializer) is retained
    del retained, serializer
    gc.collect()
    assert reference() is not None
    for index in range(512):
        get_adbc_type_converter("postgres", json_serializer=Serializer(str(index)))
    gc.collect()
    assert reference() is None


def test_adbc_pool_option_enables_exclusive_reuse_without_changing_standalone_connections(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Only explicit pool settings enable reuse, while direct connections stay caller-owned."""
    seed, lease, standalone = MagicMock(), MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    create = MagicMock(side_effect=[seed, standalone])
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", create)
    config = AdbcConfig(
        connection_config={"driver_name": "postgres"},
        pool_config={},
        driver_features={"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": False},
    )
    pool = config.provide_pool()
    create.assert_not_called()
    with config.provide_session() as first:
        assert first.connection is lease
    with config.provide_session() as second:
        assert second.connection is lease
    assert config.create_pool() is pool
    assert config.create_connection() is standalone
    standalone.close.assert_not_called()
    config.close_pool()
    seed.close.assert_called_once_with()
    lease.close.assert_called_once_with()


def test_adbc_disabled_pool_methods_preserve_borrowed_connection() -> None:
    """All disabled pool hooks are inert even when a legacy raw connection is supplied."""
    borrowed = MagicMock()
    events: list[Any] = []
    config = AdbcConfig(
        connection_config={"driver_name": "sqlite"},
        connection_instance=borrowed,
        pool_config=None,
        driver_features={"on_pool_create": events.append, "on_pool_destroy": events.append},
    )
    assert config.create_pool() is None
    assert config.provide_pool() is None
    assert config._create_pool() is None
    config._close_pool()
    config.close_pool()
    assert config.create_connection() is borrowed
    borrowed.close.assert_not_called()
    assert events == []


@pytest.mark.parametrize(
    "invalid",
    [
        "driver",
        "gizmosql_driver",
        "autocommit",
        "native_autocommit",
        "unknown_pool_key",
        "injected",
        "hook",
        "size_zero",
        "size_bool",
        "size_float",
        "timeout",
    ],
)
def test_adbc_pool_rejects_unsupported_settings_before_native_io(monkeypatch: pytest.MonkeyPatch, invalid: str) -> None:
    """Unsupported pooling settings fail before opening a native resource."""
    create = MagicMock()
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", create)
    options: dict[str, Any] = {"connection_config": {"driver_name": "postgres"}, "pool_config": {}}
    if invalid == "driver":
        options["connection_config"]["driver_name"] = "bigquery"
    elif invalid == "gizmosql_driver":
        options["connection_config"] = {"driver": "gizmosql", "uri": "gizmosql://localhost:31337"}
    elif invalid == "autocommit":
        options["connection_config"]["autocommit"] = True
    elif invalid == "native_autocommit":
        options["connection_config"]["conn_kwargs"] = {"adbc.connection.autocommit": "true"}
    elif invalid == "unknown_pool_key":
        options["pool_config"]["reset_mode"] = "rollback"
    elif invalid == "injected":
        options["connection_instance"] = MagicMock()
    elif invalid == "hook":
        options["driver_features"] = {"on_connection_create": lambda _connection: None}
    elif invalid.startswith("size"):
        options["pool_config"]["max_size"] = {"size_zero": 0, "size_bool": True, "size_float": 1.5}[invalid]
    else:
        options["pool_config"]["timeout"] = float("nan")
    with pytest.raises(ImproperConfigurationError):
        AdbcConfig(**options)
    create.assert_not_called()


@pytest.mark.parametrize("distribution", ["adbc-driver-manager", "adbc-driver-postgresql"])
@pytest.mark.parametrize("installed", ["1.11.0", "1.12.0rc1", "1.12.0.dev0", None])
def test_adbc_pool_requires_supported_native_versions_only_when_enabled(
    monkeypatch: pytest.MonkeyPatch, distribution: str, installed: str | None
) -> None:
    """Unsupported or absent optional packages do not affect the unpooled default."""
    original_version = importlib.metadata.version

    def version(name: str) -> str:
        if name != distribution:
            return original_version(name)
        if installed is None:
            raise importlib.metadata.PackageNotFoundError(name)
        return installed

    monkeypatch.setattr(importlib.metadata, "version", version)
    assert AdbcConfig(connection_config={"driver_name": "postgres"}).create_pool() is None
    with pytest.raises(ImproperConfigurationError, match=r"1\.12\.0"):
        _postgres_pool_config()


def test_adbc_pool_requires_public_native_clone_capability(monkeypatch: pytest.MonkeyPatch) -> None:
    """A sufficient package version without public cloning fails before opening a connection."""
    monkeypatch.setattr(adbc_driver_manager.dbapi.Connection, "adbc_clone", None)
    with pytest.raises(ImproperConfigurationError, match="adbc_clone"):
        _postgres_pool_config()


def test_adbc_pool_atomic_first_publication_and_callbacks_outside_config_lock() -> None:
    """Concurrent first requests observe one generation and one outside-lock create callback."""
    events: list[Any] = []
    start = threading.Barrier(5, timeout=3)

    def created(pool: Any) -> None:
        with ThreadPoolExecutor(max_workers=1) as executor:
            assert executor.submit(config.provide_pool).result(timeout=2) is pool
        events.append(pool)

    config = _postgres_pool_config(driver_features={"on_pool_create": created})

    def acquire_pool() -> Any:
        start.wait()
        return config.provide_pool()

    with ThreadPoolExecutor(max_workers=4) as executor:
        futures = [executor.submit(acquire_pool) for _ in range(4)]
        start.wait()
        pools = [future.result(timeout=3) for future in futures]
    assert all(pool is pools[0] for pool in pools)
    assert events == [pools[0]]
    config.close_pool()


def test_adbc_pool_drain_retains_origin_and_restarts_after_final_release(monkeypatch: pytest.MonkeyPatch) -> None:
    """A pending drain keeps ownership and retires exactly once before a new generation."""
    seed, lease = MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", lambda **_kwargs: seed)
    events: list[tuple[str, Any]] = []
    config = _postgres_pool_config(
        driver_features={
            "on_pool_create": lambda pool: events.append(("create", pool)),
            "on_pool_destroying": lambda pool: events.append(("destroying", pool)),
            "on_pool_destroy": lambda pool: events.append(("destroy", pool)),
        }
    )
    context = config.provide_session()
    context.__enter__()
    origin = config.provide_pool()
    config.close_pool()
    assert config.connection_instance is origin
    with pytest.raises(SQLSpecError, match="drain"):
        config.provide_session()
    seed.close.assert_not_called()
    context.__exit__(None, None, None)
    replacement = config.provide_pool()
    assert replacement is not origin
    assert events == [("create", origin), ("destroying", origin), ("destroy", origin), ("create", replacement)]
    lease.close.assert_called_once_with()
    seed.close.assert_called_once_with()
    config.close_pool()
    config.close_pool()
    assert events[-2:] == [("destroying", replacement), ("destroy", replacement)]


def test_adbc_pool_cleanup_failure_retains_generation_for_retry(monkeypatch: pytest.MonkeyPatch) -> None:
    """A native-close failure never permits a new generation before cleanup succeeds."""
    seed, lease = MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    lease.close.side_effect = [RuntimeError("native close failed"), None]
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", lambda **_kwargs: seed)
    config = _postgres_pool_config()
    with config.provide_session():
        pass
    origin = config.provide_pool()
    with pytest.raises(RuntimeError, match="native close failed"):
        config.close_pool()
    assert config.connection_instance is origin
    with pytest.raises(SQLSpecError, match="drain"):
        config.create_pool()
    seed.close.assert_not_called()
    config.close_pool()
    assert config.connection_instance is None
    assert lease.close.call_count == 2
    seed.close.assert_called_once_with()


@pytest.mark.parametrize("close_fails", [False, True])
def test_adbc_pool_body_error_evicts_and_preserves_primary(monkeypatch: pytest.MonkeyPatch, close_fails: bool) -> None:
    """Failed session bodies discard their exact lease without masking the application error."""
    seed, lease = MagicMock(), MagicMock()
    primary = ValueError("application failed")
    seed.adbc_clone.return_value = lease
    if close_fails:
        lease.close.side_effect = [KeyboardInterrupt("native close interrupted"), None]
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", lambda **_kwargs: seed)
    config = _postgres_pool_config(pool_config={"max_size": 1, "timeout": 0})
    with pytest.raises(ValueError) as caught, config.provide_session() as session:
        assert session.connection is lease
        raise primary
    assert caught.value is primary
    lease.rollback.assert_called_once_with()
    lease.adbc_connection.set_autocommit.assert_not_called()
    if close_fails:
        with pytest.raises(SQLSpecError, match="Timed out"):
            with config.provide_session():
                pass
    config.close_pool()
    assert lease.close.call_count == (2 if close_fails else 1)
    seed.close.assert_called_once_with()


def test_adbc_pool_destroying_reentry_cannot_close_replacement_generation() -> None:
    """Reentrant callbacks cannot redirect a shutdown onto a newly published generation."""
    replacements: list[Any] = []
    events: list[tuple[str, Any]] = []

    def destroying(pool: Any) -> None:
        events.append(("destroying", pool))
        if not replacements:
            pool.close()
            replacements.append(config.provide_pool())

    config = _postgres_pool_config(
        driver_features={
            "on_pool_create": lambda pool: events.append(("create", pool)),
            "on_pool_destroying": destroying,
            "on_pool_destroy": lambda pool: events.append(("destroy", pool)),
        }
    )
    origin = config.provide_pool()
    config.close_pool()
    replacement = replacements[0]
    assert config.provide_pool() is replacement
    assert events == [("create", origin), ("destroying", origin), ("destroy", origin), ("create", replacement)]
    config.close_pool()


def test_adbc_pool_session_releases_exact_acquired_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """A handler returns its lease to the captured generation even if the config reference changes."""
    seed, lease = MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", lambda **_kwargs: seed)
    config = _postgres_pool_config()
    context = config.provide_session()
    context.__enter__()
    origin = cast("AdbcConnectionPool", config.provide_pool())
    replacement = AdbcConnectionPool(MagicMock())
    config.connection_instance = replacement
    context.__exit__(None, None, None)
    lease.rollback.assert_called_once_with()
    lease.cursor.return_value.execute.assert_called_once_with("DISCARD ALL")
    assert origin.close() is True
    seed.close.assert_called_once_with()
    config.close_pool()


@pytest.mark.parametrize("event", ["create", "destroying"])
def test_adbc_pool_callback_failure_retains_owned_generation(monkeypatch: pytest.MonkeyPatch, event: str) -> None:
    """Lifecycle failures retain ownership and emit each lifecycle callback at most once."""
    seed, lease = MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    create = MagicMock(return_value=seed)
    monkeypatch.setattr(import_module("adbc_driver_postgresql.dbapi"), "connect", create)
    seen: list[Any] = []

    def failure(pool: Any) -> None:
        seen.append(pool)
        raise KeyboardInterrupt("lifecycle callback failed")

    config = _postgres_pool_config(driver_features={f"on_pool_{event}": failure})
    if event == "create":
        with pytest.raises(KeyboardInterrupt, match="lifecycle callback failed"):
            config.create_pool()
        assert config.provide_pool() is seen[0]
        create.assert_not_called()
    with config.provide_session():
        pass
    if event == "destroying":
        with pytest.raises(KeyboardInterrupt, match="lifecycle callback failed"):
            config.close_pool()
        assert config.connection_instance is seen[0]
        seed.close.assert_not_called()
        with pytest.raises(SQLSpecError, match="drain"):
            config.create_pool()
    config.close_pool()
    assert len(seen) == 1
    assert config.connection_instance is None
    seed.close.assert_called_once_with()


def test_adbc_pool_rejects_inherited_generation_before_config_lock_and_callbacks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """All pool entrypoints reject inherited ownership before a poisoned config lock."""

    class _LockProbeConfig(AdbcConfig):
        def replace_lock(self, lock: Any) -> None:
            self._pool_lock = lock

        def close_protected(self) -> None:
            self._close_pool()

    events: list[Any] = []
    config = _LockProbeConfig(
        connection_config={"driver_name": "postgres"},
        pool_config={},
        driver_features={"on_pool_create": events.append, "on_pool_destroying": events.append},
    )
    config.provide_pool()
    events.clear()
    poison = MagicMock()
    poison.__enter__.side_effect = AssertionError("inherited config lock acquired")
    config.replace_lock(poison)
    child_pid = os.getpid() + 1
    monkeypatch.setattr(os, "getpid", lambda: child_pid)
    for operation in (
        config.create_pool,
        config.provide_pool,
        config.provide_session,
        config.close_pool,
        config.close_protected,
    ):
        with pytest.raises(SQLSpecError, match="fork"):
            operation()
    poison.__enter__.assert_not_called()
    assert events == []


def test_adbc_pool_derive_preserves_settings_and_validates_overrides() -> None:
    """Derivation retains opt-in bounds and starts independent native ownership."""
    config = _postgres_pool_config(pool_config={"max_size": 1, "timeout": 0})
    derived = config.derive_pool()
    assert derived.provide_pool() is not config.provide_pool()
    assert derived.derive_pool(pool_config=None).provide_pool() is None
    with pytest.raises(ImproperConfigurationError, match="PostgreSQL"):
        config.derive_pool(connection_config_overrides={"driver_name": "bigquery"})
    derived.close_pool()
    config.close_pool()


@pytest.mark.parametrize(
    "connection_config",
    [
        {"driver_name": "snowflake", "account": "acme"},
        {"driver": "snowflake", "account": "acme"},
        {"driver_name": "sf", "account": "acme"},
        {"uri": "snowflake://user:pass@acme/db/schema"},
        {"driver_name": "adbc_driver_snowflake.dbapi.connect", "account": "acme"},
    ],
)
def test_adbc_snowflake_pool_reuses_clones_and_skips_postgres_discard(
    monkeypatch: pytest.MonkeyPatch, connection_config: dict[str, Any]
) -> None:
    """Snowflake ADBC pooling reuses clones lazily with rollback-only reset across all driver forms."""
    seed, lease, standalone = MagicMock(), MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    create = MagicMock(side_effect=[seed, standalone])
    monkeypatch.setattr(import_module("adbc_driver_snowflake.dbapi"), "connect", create)
    config = AdbcConfig(connection_config=connection_config, pool_config={})
    pool = config.provide_pool()
    assert isinstance(pool, AdbcConnectionPool)
    create.assert_not_called()
    with config.provide_session() as first:
        assert first.connection is lease
    with config.provide_session() as second:
        assert second.connection is lease
    with config.provide_connection() as raw_conn:
        assert raw_conn is lease
    create.assert_called_once()
    seed.adbc_clone.assert_called_once_with()
    assert lease.rollback.call_count == 3
    lease.cursor.assert_not_called()
    lease.adbc_connection.set_autocommit.assert_not_called()
    assert config.create_connection() is standalone
    standalone.close.assert_not_called()
    config.close_pool()
    seed.close.assert_called_once_with()
    lease.close.assert_called_once_with()


def test_adbc_snowflake_pool_allows_explicit_false_native_autocommit() -> None:
    """Explicit false adbc.connection.autocommit in conn_kwargs remains valid for non-forwarding drivers."""
    config = AdbcConfig(
        connection_config={
            "driver_name": "snowflake",
            "account": "acme",
            "conn_kwargs": {"adbc.connection.autocommit": "false"},
        },
        pool_config={},
    )
    assert isinstance(config.provide_pool(), AdbcConnectionPool)
    config.close_pool()


def test_adbc_snowflake_pool_derive_and_body_error_eviction(monkeypatch: pytest.MonkeyPatch) -> None:
    """Derived Snowflake pools stay independent and failing session bodies evict their clone."""
    seed, first_lease, second_lease = MagicMock(), MagicMock(), MagicMock()
    seed.adbc_clone.side_effect = [first_lease, second_lease]
    monkeypatch.setattr(import_module("adbc_driver_snowflake.dbapi"), "connect", lambda **_kwargs: seed)
    config = AdbcConfig(
        connection_config={"driver_name": "snowflake", "account": "acme"}, pool_config={"max_size": 1, "timeout": 0}
    )
    derived = config.derive_pool(warehouse="COMPUTE_WH")
    assert derived.provide_pool() is not config.provide_pool()
    assert derived.derive_pool(pool_config=None).provide_pool() is None
    primary = ValueError("snowflake query failed")
    with pytest.raises(ValueError) as caught, config.provide_session() as session:
        assert session.connection is first_lease
        raise primary
    assert caught.value is primary
    first_lease.rollback.assert_called_once_with()
    first_lease.close.assert_called_once_with()
    with config.provide_session() as next_session:
        assert next_session.connection is second_lease
    derived.close_pool()
    config.close_pool()
    second_lease.close.assert_called_once_with()
    seed.close.assert_called_once_with()


@pytest.mark.parametrize(
    ("module_name", "connection_config"),
    [
        ("adbc_driver_flightsql.dbapi", {"driver": "flightsql", "uri": "grpc://localhost:31337"}),
        ("adbc_driver_oracle.dbapi", {"driver": "oracle", "uri": "oracle://scott:tiger@localhost:1521/FREEPDB1"}),
        ("adbc_driver_db2.dbapi", {"driver": "db2", "uri": "db2://db2inst1:secret@localhost:50000/SAMPLE"}),
    ],
)
def test_adbc_rollback_pool_reuses_clones_across_remote_drivers(
    monkeypatch: pytest.MonkeyPatch, module_name: str, connection_config: dict[str, Any]
) -> None:
    """FlightSQL, Oracle, and Db2 ADBC pooling reuse clones with rollback-only resets."""
    seed, lease = MagicMock(), MagicMock()
    seed.adbc_clone.return_value = lease
    create = MagicMock(return_value=seed)
    monkeypatch.setattr(import_module(module_name), "connect", create)
    config = AdbcConfig(connection_config=connection_config, pool_config={})
    pool = config.provide_pool()
    assert isinstance(pool, AdbcConnectionPool)
    create.assert_not_called()
    with config.provide_session() as first:
        assert first.connection is lease
    with config.provide_connection() as raw_conn:
        assert raw_conn is lease
    create.assert_called_once()
    seed.adbc_clone.assert_called_once_with()
    assert lease.rollback.call_count == 2
    lease.cursor.assert_not_called()
    lease.adbc_connection.set_autocommit.assert_not_called()
    config.close_pool()
    seed.close.assert_called_once_with()
    lease.close.assert_called_once_with()


@pytest.mark.parametrize(
    ("connection_config", "distribution", "bad_version", "expected_floor"),
    [
        ({"driver": "snowflake", "account": "acme"}, "adbc-driver-snowflake", "1.10.0", r"1\.11\.0"),
        ({"driver": "snowflake", "account": "acme"}, "adbc-driver-snowflake", "1.11.0rc1", r"1\.11\.0"),
        ({"driver": "snowflake", "account": "acme"}, "adbc-driver-snowflake", "1.11.0.dev0", r"1\.11\.0"),
        ({"driver": "snowflake", "account": "acme"}, "adbc-driver-snowflake", None, r"1\.11\.0"),
        (
            {"driver": "sqlite", "uri": "file:test_ver?mode=memory&cache=shared"},
            "adbc-driver-sqlite",
            "1.11.0",
            r"1\.12\.0",
        ),
        ({"driver": "duckdb", "path": ":memory:"}, "duckdb", "0.10.3", r"1\.0\.0"),
        ({"driver": "flightsql", "uri": "grpc://localhost:31337"}, "adbc-driver-flightsql", "1.11.0", r"1\.12\.0"),
        ({"driver": "oracle", "uri": "oracle://u:p@localhost:1521/s"}, "adbc-driver-oracle", "0.9.0", r"1\.0\.0"),
        ({"driver": "db2", "uri": "db2://u:p@localhost:50000/s"}, "adbc-driver-db2", "0.2.9", r"0\.3\.0"),
    ],
)
def test_adbc_pool_enforces_per_driver_version_floors(
    monkeypatch: pytest.MonkeyPatch,
    connection_config: dict[str, Any],
    distribution: str,
    bad_version: str | None,
    expected_floor: str,
) -> None:
    """Each pooled ADBC driver enforces its minimum supported package version when pooling is enabled."""
    original_version = importlib.metadata.version

    def version(name: str) -> str:
        if name != distribution:
            return original_version(name)
        if bad_version is None:
            raise importlib.metadata.PackageNotFoundError(name)
        return bad_version

    monkeypatch.setattr(importlib.metadata, "version", version)
    assert AdbcConfig(connection_config=connection_config).create_pool() is None
    with pytest.raises(ImproperConfigurationError, match=expected_floor):
        AdbcConfig(connection_config=connection_config, pool_config={})


@pytest.mark.parametrize(
    "connection_config",
    [
        {"driver": "sqlite"},
        {"driver": "sqlite", "uri": ""},
        {"driver": "sqlite", "uri": ":memory:"},
        {"driver": "sqlite", "uri": "sqlite://:memory:"},
        {"driver": "sqlite", "uri": "file:"},
        {"driver": "sqlite", "uri": "file:?cache=shared"},
        {"driver": "sqlite", "uri": "file::memory:"},
        {"driver": "sqlite", "uri": "file:ephemeral?mode=memory"},
        {"driver": "sqlite", "uri": "file:cache=shared?mode=memory"},
        {"driver": "sqlite", "uri": "file:mem?mode=memory&notcache=shared"},
        {"driver": "sqlite", "uri": "file:mem?mode=memory#cache=shared"},
        {"driver": "sqlite", "uri": "file:mem?mode=memory&cache=shared&cache=private"},
        {"driver": "sqlite", "uri": "file:mem?mode=memory&CACHE=SHARED"},
    ],
)
def test_adbc_sqlite_pool_rejects_unshared_in_memory_databases(connection_config: dict[str, Any]) -> None:
    """SQLite ADBC pooling fails closed for private per-connection in-memory databases."""
    with pytest.raises(ImproperConfigurationError, match="cache=shared"):
        AdbcConfig(connection_config=connection_config, pool_config={})


@pytest.mark.parametrize(
    "uri",
    [
        "/tmp/mode=memory/app.db",
        "file:/tmp/app.db",
        "file::memory:?cache=shared",
        "file:shared_mem?mode=memory&cache=shared",
    ],
)
def test_adbc_sqlite_pool_accepts_file_and_shared_cache_uris(uri: str) -> None:
    """SQLite ADBC pooling accepts file paths (including literal 'mode=memory' directories) and valid shared-cache URIs."""
    config = AdbcConfig(connection_config={"driver": "sqlite", "uri": uri}, pool_config={})
    assert isinstance(config.provide_pool(), AdbcConnectionPool)
    config.close_pool()


@pytest.mark.parametrize(
    "connection_config",
    [
        {"driver": "snowflake", "account": "acme", "conn_kwargs": {"adbc.snowflake.sql.db": "ANALYTICS"}},
        {"driver": "flightsql", "uri": "grpc://localhost:31337", "conn_kwargs": {"x": "1"}},
        {"driver": "oracle", "uri": "oracle://u:p@localhost:1521/s", "conn_kwargs": {"x": "1"}},
        {"driver": "db2", "uri": "db2://u:p@localhost:50000/s", "conn_kwargs": {"x": "1"}},
        {"driver": "duckdb", "path": ":memory:", "conn_kwargs": {"x": "1"}},
        {"driver": "sqlite", "uri": "file:shared_kw?mode=memory&cache=shared", "conn_kwargs": {"x": "1"}},
    ],
)
def test_adbc_non_forwarding_drivers_reject_custom_conn_kwargs_when_pooled(connection_config: dict[str, Any]) -> None:
    """Drivers whose dbapi.connect does not retain conn_kwargs reject custom conn_kwargs when pooled."""
    with pytest.raises(ImproperConfigurationError, match="custom conn_kwargs"):
        AdbcConfig(connection_config=connection_config, pool_config={})


@pytest.mark.parametrize("uri_kind", ["file", "shared_memory"])
def test_adbc_sqlite_live_clone_pool_shares_state_and_rolls_back(tmp_path: Any, uri_kind: str) -> None:
    """Real adbc-driver-sqlite clone pooling shares committed state and rolls back uncommitted work."""
    uri = (
        str(tmp_path / "pooled.db") if uri_kind == "file" else "file:sqlspec_adbc_sqlite_pool?mode=memory&cache=shared"
    )
    config = AdbcConfig(connection_config={"driver": "sqlite", "uri": uri}, pool_config={"max_size": 2, "timeout": 5.0})
    try:
        with config.provide_session() as s1:
            s1.execute("CREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT)")
            s1.execute("INSERT INTO items (id, label) VALUES (:id, :label)", {"id": 1, "label": "committed"})
            s1.commit()
        with config.provide_session() as s2:
            s2.execute("INSERT INTO items (id, label) VALUES (:id, :label)", {"id": 2, "label": "uncommitted"})
        with config.provide_session() as s3:
            rows = s3.select("SELECT id, label FROM items ORDER BY id")
        assert rows == [{"id": 1, "label": "committed"}]
    finally:
        config.close_pool()


def test_adbc_duckdb_live_clone_pool_shares_memory_and_resets_profiling() -> None:
    """Real DuckDB ADBC clone pooling shares :memory: state, rolls back, and disables profiling on release."""
    config = AdbcConfig(
        connection_config={"driver": "duckdb", "path": ":memory:"},
        pool_config={"max_size": 1, "timeout": 5.0},
        driver_features={"enable_statement_profiling": True},
    )
    try:
        with config.provide_session() as s1:
            s1.execute("CREATE TABLE metrics (id INTEGER, val INTEGER)")
            s1.execute("INSERT INTO metrics VALUES (:id, :val)", {"id": 1, "val": 10})
            s1.commit()
        with config.provide_connection() as raw_conn:
            cursor = raw_conn.cursor()
            try:
                cursor.execute("SELECT current_setting('enable_profiling')")
                assert cursor.fetchall() == [(None,)]
            finally:
                cursor.close()
        with config.provide_session() as s2:
            s2.execute("INSERT INTO metrics VALUES (:id, :val)", {"id": 2, "val": 20})
        with config.provide_session() as s3:
            rows = s3.select("SELECT id, val FROM metrics ORDER BY id")
        assert rows == [{"id": 1, "val": 10}]
    finally:
        config.close_pool()


@pytest.mark.parametrize("failure", [RuntimeError("disable failed"), KeyboardInterrupt("disable interrupted")])
def test_adbc_duckdb_pool_profiling_disable_failure_discards_clone_without_leak(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    """A failing profiling reset evicts the clone and releases its pool slot on both Exception and BaseException."""
    seed, first_lease, second_lease = MagicMock(), MagicMock(), MagicMock()
    seed.adbc_clone.side_effect = [first_lease, second_lease]
    monkeypatch.setattr(import_module("adbc_driver_duckdb.dbapi"), "connect", lambda **_kwargs: seed)
    monkeypatch.setattr("sqlspec.adapters.adbc.config.configure_adbc_duckdb_profiling", lambda _c, _p: None)
    monkeypatch.setattr("sqlspec.adapters.adbc.config.disable_adbc_duckdb_profiling", MagicMock(side_effect=failure))
    config = AdbcConfig(
        connection_config={"driver": "duckdb", "path": ":memory:"},
        pool_config={"max_size": 1, "timeout": 0},
        driver_features={"enable_statement_profiling": True},
    )
    try:
        if isinstance(failure, Exception):
            with config.provide_session() as session:
                assert session.connection is first_lease
        else:
            with pytest.raises(KeyboardInterrupt) as caught, config.provide_session() as session:
                assert session.connection is first_lease
            assert caught.value is failure
        first_lease.close.assert_called_once_with()
        with config.provide_connection() as next_conn:
            assert next_conn is second_lease
    finally:
        config.close_pool()
    second_lease.close.assert_called_once_with()
    seed.close.assert_called_once_with()


@pytest.mark.parametrize("primary", [ValueError("hook failed"), KeyboardInterrupt("hook interrupted")])
@pytest.mark.parametrize("cleanup_error", [None, RuntimeError("close failed"), SystemExit("close interrupted")])
def test_adbc_config_hook_failure_closes_owned_connection(
    monkeypatch: pytest.MonkeyPatch, primary: BaseException, cleanup_error: BaseException | None
) -> None:
    """A failing initialization hook preserves its error after closing its owned connection."""
    connection = MagicMock()
    connection.close.side_effect = cleanup_error
    monkeypatch.setattr(adbc_driver_sqlite.dbapi, "connect", lambda **_kwargs: connection)

    def fail_hook(_connection: Any) -> None:
        raise primary

    config = AdbcConfig(
        connection_config={"driver_name": "sqlite"}, driver_features={"on_connection_create": fail_hook}
    )
    expected = ImproperConfigurationError if isinstance(primary, Exception) else type(primary)
    with pytest.raises(expected) as caught:
        config.create_connection()
    if isinstance(primary, Exception):
        assert caught.value.__cause__ is primary
    else:
        assert caught.value is primary
    connection.close.assert_called_once_with()


def test_adbc_config_native_hook_error_closes_connection_and_maps_directly(monkeypatch: pytest.MonkeyPatch) -> None:
    """AdbcConfig.create_connection maps AdbcNativeError directly after closing an owned connection."""
    connection = MagicMock()
    monkeypatch.setattr(adbc_driver_sqlite.dbapi, "connect", lambda **_kwargs: connection)
    native = AdbcOperationalError("State: 08001, connection lost", status_code=AdbcStatusCode.IO)

    def fail_hook(_connection: Any) -> None:
        raise native

    config = AdbcConfig(
        connection_config={"driver_name": "sqlite"}, driver_features={"on_connection_create": fail_hook}
    )
    with pytest.raises(DatabaseConnectionError) as caught:
        config.create_connection()
    assert caught.value.__cause__ is native
    connection.close.assert_called_once_with()


@pytest.mark.parametrize("stage", ["constructor", "preparation"])
@pytest.mark.parametrize("primary", [RuntimeError("setup failed"), KeyboardInterrupt("setup interrupted")])
@pytest.mark.parametrize("cleanup_error", [None, SystemExit("release interrupted")])
def test_adbc_session_setup_failure_releases_once(
    stage: str, primary: BaseException, cleanup_error: BaseException | None
) -> None:
    """Failed session entry releases the acquisition with its original exception details."""
    connection = MagicMock()
    released: list[dict[str, Any]] = []

    class FailingDriver:
        def __init__(self, **kwargs: Any) -> None:
            raise primary

    def prepare(driver: AdbcDriver) -> AdbcDriver:
        raise primary

    def release(conn: Any, **kwargs: Any) -> None:
        assert conn is connection
        assert kwargs["exc_tb"] is primary.__traceback__
        released.append(kwargs)
        connection.close()
        if cleanup_error is not None:
            raise cleanup_error

    context = AdbcSessionContext(
        acquire_connection=lambda: connection,
        release_connection=release,
        statement_config=AdbcConfig(connection_config={"driver_name": "sqlite"}).statement_config,
        driver_features={},
        prepare_driver=prepare,
        driver_class=cast("type[AdbcDriver]", FailingDriver) if stage == "constructor" else AdbcDriver,
    )
    with pytest.raises(type(primary)) as caught:
        context.__enter__()
    assert caught.value is primary
    assert len(released) == 1
    assert released[0]["exc_type"] is type(primary)
    assert released[0]["exc_val"] is primary
    context.__exit__(None, None, None)
    connection.close.assert_called_once_with()


def test_adbc_session_release_once_after_cleanup_failure() -> None:
    """An exit failure cannot release an acquisition again on a later exit."""
    connection = MagicMock()
    cleanup_error = RuntimeError("close failed")
    connection.close.side_effect = cleanup_error
    context = AdbcSessionContext(
        acquire_connection=lambda: connection,
        release_connection=lambda conn, **_kwargs: conn.close(),
        statement_config=AdbcConfig(connection_config={"driver_name": "sqlite"}).statement_config,
        driver_features={},
        prepare_driver=lambda driver: driver,
    )
    context.__enter__()
    with pytest.raises(RuntimeError) as caught:
        context.__exit__(None, None, None)
    assert caught.value is cleanup_error
    context.__exit__(None, None, None)
    connection.close.assert_called_once_with()


def test_resolve_driver_name_alias_to_connect_path() -> None:
    """Resolve short driver aliases to concrete connect paths."""
    config = AdbcConfig(connection_config={"driver_name": "sqlite"})
    assert _resolve_driver_name(config) == "adbc_driver_sqlite.dbapi.connect"


def test_resolve_driver_name_module_name_appends_suffix() -> None:
    """Append .dbapi.connect for bare driver module names."""
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite"})
    assert _resolve_driver_name(config) == "adbc_driver_sqlite.dbapi.connect"


def test_resolve_driver_name_dbapi_suffix_appends_connect() -> None:
    """Append .connect when driver_name ends in .dbapi."""
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite.dbapi"})
    assert _resolve_driver_name(config) == "adbc_driver_sqlite.dbapi.connect"


def test_resolve_driver_name_custom_dotted_path_is_left_unchanged() -> None:
    """Treat dotted driver_name values as full import paths."""
    config = AdbcConfig(connection_config={"driver_name": "my.custom.connect"})
    assert _resolve_driver_name(config) == "my.custom.connect"


def test_resolve_driver_name_custom_bare_name_appends_suffix() -> None:
    """Preserve historical behavior for bare custom driver names."""
    config = AdbcConfig(connection_config={"driver_name": "my_custom_driver"})
    assert _resolve_driver_name(config) == "my_custom_driver.dbapi.connect"


def test_resolve_driver_name_from_uri() -> None:
    """Detect driver from URI scheme when driver_name is absent."""
    config = AdbcConfig(connection_config={"uri": "postgresql://example.invalid/db"})
    assert _resolve_driver_name(config) == "adbc_driver_postgresql.dbapi.connect"


def test_resolve_driver_name_gizmosql_alias(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """Resolve GizmoSQL aliases to the FlightSQL driver when native gizmosql driver is absent."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"driver_name": "gizmosql"})
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"


def test_resolve_driver_name_from_gizmosql_uri(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """Detect FlightSQL driver from GizmoSQL URI schemes when native gizmosql driver is absent."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"uri": "gizmosql://localhost:31337"})
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"
    config = AdbcConfig(connection_config={"uri": "gizmo://localhost:31337"})
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"


def test_connection_config_dict_strips_sqlite_scheme() -> None:
    """Strip sqlite:// from URI when using the sqlite driver."""
    config = AdbcConfig(connection_config={"driver_name": "sqlite", "uri": "sqlite:///tmp.db"})
    resolved = _get_connection_config_dict(config)
    assert resolved.get("uri") == "/tmp.db"
    assert "driver_name" not in resolved


def test_connection_config_dict_converts_duckdb_uri_to_path() -> None:
    """Convert duckdb:// URI to a path parameter for DuckDB."""
    config = AdbcConfig(connection_config={"driver_name": "duckdb", "uri": "duckdb:///tmp.db"})
    resolved = _get_connection_config_dict(config)
    assert resolved.get("path") == "/tmp.db"
    assert "uri" not in resolved
    assert "driver_name" not in resolved


def test_connection_config_dict_moves_bigquery_fields_into_db_kwargs() -> None:
    """Move BigQuery configuration fields into db_kwargs."""
    config = AdbcConfig(
        connection_config={
            "driver_name": "bigquery",
            "project_id": "test-project",
            "dataset_id": "test-dataset",
            "token": "token",
        }
    )
    resolved = _get_connection_config_dict(config)
    assert "driver_name" not in resolved
    assert "project_id" not in resolved
    assert "dataset_id" not in resolved
    assert "token" not in resolved
    assert resolved["db_kwargs"][DatabaseOptions.PROJECT_ID.value] == "test-project"
    assert resolved["db_kwargs"][DatabaseOptions.DATASET_ID.value] == "test-dataset"
    assert resolved["db_kwargs"][DatabaseOptions.AUTH_REFRESH_TOKEN.value] == "token"
    assert "adbc.bigquery.sql.token" not in resolved["db_kwargs"]


def test_connection_config_dict_moves_bigquery_fields_for_bq_alias() -> None:
    """Move BigQuery fields into db_kwargs when using the bq alias."""
    config = AdbcConfig(connection_config={"driver_name": "bq", "project_id": "p", "dataset_id": "d"})
    resolved = _get_connection_config_dict(config)
    assert resolved["db_kwargs"][DatabaseOptions.PROJECT_ID.value] == "p"
    assert resolved["db_kwargs"][DatabaseOptions.DATASET_ID.value] == "d"


def test_connection_config_dict_moves_bigquery_fields_for_bigquery_uri() -> None:
    """Move BigQuery fields into db_kwargs when the driver is inferred from the URI."""
    config = AdbcConfig(connection_config={"uri": "bigquery://", "project_id": "p", "dataset_id": "d"})
    resolved = _get_connection_config_dict(config)
    assert "project_id" not in resolved
    assert "dataset_id" not in resolved
    assert resolved["db_kwargs"][DatabaseOptions.PROJECT_ID.value] == "p"
    assert resolved["db_kwargs"][DatabaseOptions.DATASET_ID.value] == "d"


def test_connection_config_dict_preserves_db_kwargs_for_non_bigquery() -> None:
    """Preserve db_kwargs for drivers whose dbapi.connect accepts nested database kwargs."""
    config = AdbcConfig(connection_config={"driver_name": "postgres", "db_kwargs": {"foo": "bar"}})
    resolved = _get_connection_config_dict(config)
    assert resolved["db_kwargs"] == {"foo": "bar"}
    assert "foo" not in resolved


def test_flightsql_lifts_username_password_into_db_kwargs(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """Top-level username/password move into db_kwargs on the FlightSQL fallback route."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "username": "alice", "password": "secret"})
    resolved = _get_connection_config_dict(config)

    assert resolved["db_kwargs"] == {"username": "alice", "password": "secret"}
    assert "username" not in resolved
    assert "password" not in resolved


def test_flightsql_lifts_tls_skip_verify_true(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """tls_skip_verify=True maps to the FlightSQL ADBC option key on the FlightSQL fallback route."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "tls_skip_verify": True})
    resolved = _get_connection_config_dict(config)

    assert resolved["db_kwargs"]["adbc.flight.sql.client_option.tls_skip_verify"] == "true"


def test_flightsql_lifts_tls_skip_verify_false(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """tls_skip_verify=False maps to the FlightSQL ADBC option key on the FlightSQL fallback route."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "tls_skip_verify": False})
    resolved = _get_connection_config_dict(config)

    assert resolved["db_kwargs"]["adbc.flight.sql.client_option.tls_skip_verify"] == "false"


def test_flightsql_lifts_authorization_header(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """authorization_header maps to the FlightSQL ADBC option key."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "authorization_header": "Bearer token"})
    resolved = _get_connection_config_dict(config)

    assert resolved["db_kwargs"]["adbc.flight.sql.authorization_header"] == "Bearer token"


def test_flightsql_explicit_db_kwargs_wins_over_top_level_shortcuts(
    optional_driver_imports: Callable[[str, bool], None],
) -> None:
    """User-supplied db_kwargs entries take precedence over top-level shortcuts."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(
        connection_config={
            "driver_name": "gizmosql",
            "username": "alice",
            "tls_skip_verify": False,
            "db_kwargs": {"username": "override", "adbc.flight.sql.client_option.tls_skip_verify": "true"},
        }
    )
    resolved = _get_connection_config_dict(config)

    assert resolved["db_kwargs"]["username"] == "override"
    assert resolved["db_kwargs"]["adbc.flight.sql.client_option.tls_skip_verify"] == "true"


def test_flightsql_gizmosql_backend_is_stripped_from_outgoing_config() -> None:
    """gizmosql_backend drives dialect selection but does not leak to FlightSQL."""
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "gizmosql_backend": "sqlite"})
    resolved = _get_connection_config_dict(config)

    assert "gizmosql_backend" not in resolved
    assert config.statement_config.dialect == "sqlite"


def test_postgres_config_unchanged_by_flightsql_branch() -> None:
    """PostgreSQL lifts username into the URI while preserving nested db_kwargs."""
    config = AdbcConfig(
        connection_config={"driver_name": "postgres", "username": "alice", "db_kwargs": {"sslmode": "require"}}
    )
    resolved = _get_connection_config_dict(config)

    assert "username" not in resolved
    assert resolved["uri"] == "postgresql://alice@"
    assert resolved["db_kwargs"] == {"sslmode": "require"}


def test_duckdb_config_unchanged_by_flightsql_branch() -> None:
    """DuckDB configs are not affected by the FlightSQL branch."""
    config = AdbcConfig(connection_config={"driver_name": "duckdb", "path": "/tmp/sqlspec-test.duckdb"})
    resolved = _get_connection_config_dict(config)

    assert resolved["path"] == "/tmp/sqlspec-test.duckdb"
    assert "db_kwargs" not in resolved


def test_adbc_connection_params_include_current_driver_manager_keys() -> None:
    """Typed config should include current driver-manager keys and the legacy alias."""
    annotations = get_type_hints(AdbcConnectionParams, include_extras=True)

    assert "entrypoint" in annotations
    assert "profile" in annotations
    assert "adbc_driver_manager_entrypoint" in annotations


def test_legacy_entrypoint_alias_normalizes_to_entrypoint() -> None:
    """Legacy adbc_driver_manager_entrypoint should warn and normalize to current entrypoint."""
    config = AdbcConfig(
        connection_config={
            "driver_name": "/opt/lib/libadbc_driver_postgresql.so",
            "adbc_driver_manager_entrypoint": "PostgreSQL",
            "profile": "analytics",
        }
    )
    with pytest.warns(DeprecationWarning, match="adbc_driver_manager_entrypoint"):
        resolved = _get_connection_config_dict(config)

    assert resolved["entrypoint"] == "PostgreSQL"
    assert resolved["profile"] == "analytics"
    assert "adbc_driver_manager_entrypoint" not in resolved


def test_gizmosql_default_dialect_is_duckdb() -> None:
    """Default GizmoSQL connections to DuckDB dialect."""
    config = AdbcConfig(connection_config={"driver_name": "gizmosql"})
    assert config.statement_config.dialect == "duckdb"


def test_gizmosql_backend_override_to_sqlite() -> None:
    """Override GizmoSQL dialect to SQLite when requested."""
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "gizmosql_backend": "sqlite"})
    assert config.statement_config.dialect == "sqlite"


def test_grpc_tls_uri_defaults_to_duckdb() -> None:
    """Default grpc+tls URIs to DuckDB for GizmoSQL."""
    config = AdbcConfig(connection_config={"uri": "grpc+tls://localhost:31337"})
    assert config.statement_config.dialect == "duckdb"


def test_gizmosql_parameter_style_is_qmark() -> None:
    """GizmoSQL connections should use qmark parameter style like DuckDB."""
    config = AdbcConfig(connection_config={"driver_name": "gizmosql"})
    assert config.statement_config.parameter_config.default_parameter_style == ParameterStyle.QMARK


def test_gizmo_alias_resolves_to_flightsql(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """The short 'gizmo' alias resolves to FlightSQL driver when native gizmosql driver is absent."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(connection_config={"driver_name": "gizmo"})
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"
    assert config.statement_config.dialect == "duckdb"


def test_flightsql_alias_backward_compatibility() -> None:
    """Existing flightsql alias should still map to SQLite dialect."""
    config = AdbcConfig(connection_config={"driver_name": "flightsql"})
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"
    assert config.statement_config.dialect == "sqlite"


def test_grpc_alias_backward_compatibility() -> None:
    """Existing grpc alias should still map to SQLite dialect."""
    config = AdbcConfig(connection_config={"driver_name": "grpc"})
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"
    assert config.statement_config.dialect == "sqlite"


def test_gizmosql_tls_skip_verify_in_config() -> None:
    """TLS skip verify parameter should be accepted in connection config."""
    config = AdbcConfig(
        connection_config={"driver_name": "gizmosql", "uri": "grpc+tls://localhost:31337", "tls_skip_verify": True}
    )
    assert config.connection_config.get("tls_skip_verify") is True


def test_gizmosql_with_authentication() -> None:
    """GizmoSQL should accept username and password parameters."""
    config = AdbcConfig(
        connection_config={
            "driver_name": "gizmosql",
            "uri": "grpc+tls://localhost:31337",
            "username": "test_user",
            "password": "test_password",
        }
    )
    assert config.connection_config.get("username") == "test_user"
    assert config.connection_config.get("password") == "test_password"


def test_gizmosql_backend_duckdb_explicit() -> None:
    """Explicit DuckDB backend should work."""
    config = AdbcConfig(connection_config={"driver_name": "gizmosql", "gizmosql_backend": "duckdb"})
    assert config.statement_config.dialect == "duckdb"


def test_gizmosql_supported_parameter_styles() -> None:
    """GizmoSQL should support qmark and numeric parameter styles."""
    config = AdbcConfig(connection_config={"driver_name": "gizmosql"})
    supported = config.statement_config.parameter_config.supported_parameter_styles
    assert ParameterStyle.QMARK in supported


def test_bigquery_options_use_the_installed_driver_constants() -> None:
    """Every BigQuery option name must match the driver's own constant."""
    config = AdbcConfig(
        connection_config={"driver_name": "bigquery", "project_id": "p", "dataset_id": "d", "token": "t"}
    )

    db_kwargs = _get_connection_config_dict(config)["db_kwargs"]

    assert set(db_kwargs) <= {option.value for option in DatabaseOptions}


def test_shared_object_driver_routes_through_the_driver_manager() -> None:
    """A driver shared object is a filesystem path, not an importable module path."""
    config = AdbcConfig(connection_config={"driver_name": "/opt/lib/libadbc_driver_postgresql.so"})

    assert _resolve_driver_name(config) == "adbc_driver_manager.dbapi.connect"

    resolved = _get_connection_config_dict(config)

    assert resolved["driver"] == "/opt/lib/libadbc_driver_postgresql.so"
    assert "driver_name" not in resolved


def test_shared_object_driver_connect_func_is_the_driver_manager() -> None:
    """Resolving the connect function must not try to import the path as a module."""
    connect_func = resolve_driver_connect_func("/opt/lib/libadbc_driver_postgresql.dylib", None)

    assert connect_func is adbc_driver_manager.dbapi.connect


def test_entrypoint_is_stripped_for_dedicated_drivers() -> None:
    """Dedicated dbapi modules reject entrypoint, so it must not reach them."""
    config = AdbcConfig(connection_config={"driver_name": "sqlite", "uri": ":memory:", "entrypoint": "foo"})

    assert "entrypoint" not in _get_connection_config_dict(config)


def test_entrypoint_is_preserved_on_the_driver_manager_route() -> None:
    """The driver manager is the only consumer of entrypoint."""
    config = AdbcConfig(
        connection_config={"driver_name": "/opt/lib/libadbc_driver_postgresql.so", "entrypoint": "PostgreSQL"}
    )

    assert _get_connection_config_dict(config)["entrypoint"] == "PostgreSQL"


def test_shared_object_driver_keeps_its_dialect() -> None:
    """Routing through the driver manager must not erase the dialect the path names."""
    config = AdbcConfig(
        connection_config={"driver_name": "/opt/lib/libadbc_driver_postgresql.so", "uri": "postgresql://host/db"}
    )

    assert config.statement_config.dialect == "postgres"


def test_shared_object_driver_keeps_its_parameter_style() -> None:
    """A PostgreSQL shared object must not be given SQLite's qmark placeholders."""
    config = AdbcConfig(connection_config={"driver_name": "/opt/lib/libadbc_driver_postgresql.so"})

    assert config.statement_config.parameter_config.default_parameter_style == ParameterStyle.NUMERIC


def test_resolve_driver_name_from_url_and_dsn() -> None:
    """Detect driver from URL and DSN aliases when driver_name is absent."""
    url_config = AdbcConfig(connection_config={"url": "postgresql://example.invalid/db"})
    assert _resolve_driver_name(url_config) == "adbc_driver_postgresql.dbapi.connect"

    dsn_config = AdbcConfig(connection_config={"dsn": "postgresql://example.invalid/db"})
    assert _resolve_driver_name(dsn_config) == "adbc_driver_postgresql.dbapi.connect"

    conn_str_config = AdbcConfig(connection_config={"connection_string": "postgresql://example.invalid/db"})
    assert _resolve_driver_name(conn_str_config) == "adbc_driver_postgresql.dbapi.connect"


def test_connection_config_dict_resolves_aliases() -> None:
    """Normalize url, dsn, path, and database aliases into uri or path kwargs."""
    url_result = build_connection_config({"url": "postgresql://example.invalid/db"})
    assert url_result["uri"] == "postgresql://example.invalid/db"
    assert "url" not in url_result

    sqlite_db_result = build_connection_config({"driver_name": "sqlite", "database": "/tmp/app.db"})
    assert sqlite_db_result["uri"] == "/tmp/app.db"
    assert "database" not in sqlite_db_result

    sqlite_path_result = build_connection_config({"driver_name": "sqlite", "path": "/tmp/app.db"})
    assert sqlite_path_result["uri"] == "/tmp/app.db"
    assert "path" not in sqlite_path_result

    duckdb_db_result = build_connection_config({"driver_name": "duckdb", "database": "/tmp/app.duckdb"})
    assert duckdb_db_result["path"] == "/tmp/app.duckdb"
    assert "database" not in duckdb_db_result


def test_adbc_config_resolves_database_aliases() -> None:
    """AdbcConfig should normalize aliases in connection_config."""
    sqlite_config = AdbcConfig(connection_config={"driver_name": "sqlite", "database": "/tmp/app.db"})
    assert sqlite_config.connection_config["uri"] == "/tmp/app.db"
    assert "database" not in sqlite_config.connection_config

    pg_config = AdbcConfig(connection_config={"url": "postgresql://example.invalid/db"})
    assert pg_config.connection_config["uri"] == "postgresql://example.invalid/db"
    assert "url" not in pg_config.connection_config


def test_flightsql_native_shortcuts_preserve_explicit_options() -> None:
    explicit = {"adbc.flight.sql.rpc.call_header.x-token": "explicit", "adbc.flight.sql.rpc.timeout_seconds.query": "9"}
    resolved = build_connection_config({
        "driver_name": "flightsql",
        "grpc_max_message_size": 1048576,
        "query_timeout": 2.5,
        "fetch_timeout": 1.5,
        "tls_root_certs": "root",
        "mtls_cert_chain": "chain",
        "mtls_private_key": "key",
        "with_cookie_middleware": True,
        "headers": {"x-token": "shortcut", "x-trace": "trace"},
        "db_kwargs": explicit,
    })
    assert resolved["db_kwargs"] == {
        **explicit,
        "adbc.flight.sql.client_option.with_max_msg_size": "1048576",
        "adbc.flight.sql.rpc.timeout_seconds.fetch": "1.5",
        "adbc.flight.sql.client_option.tls_root_certs": "root",
        "adbc.flight.sql.client_option.mtls_cert_chain": "chain",
        "adbc.flight.sql.client_option.mtls_private_key": "key",
        "adbc.flight.sql.rpc.with_cookie_middleware": "true",
        "adbc.flight.sql.rpc.call_header.x-trace": "trace",
    }
    assert explicit == {
        "adbc.flight.sql.rpc.call_header.x-token": "explicit",
        "adbc.flight.sql.rpc.timeout_seconds.query": "9",
    }


def test_adbc_config_respects_connection_instance_without_closing() -> None:
    """connection_instance must be reused by create_connection and not closed on context exit."""
    conn = MagicMock()
    conn.adbc_get_info.return_value = {"vendor_name": "sqlite", "driver_name": "sqlite"}
    config = AdbcConfig(connection_config={"driver_name": "sqlite"}, connection_instance=conn)

    assert config.create_connection() is conn
    with config.provide_connection() as yielded:
        assert yielded is conn
    conn.close.assert_not_called()

    with config.provide_session() as session:
        assert session.connection is conn
    conn.close.assert_not_called()


def test_adbc_config_skips_extension_connection_when_all_probes_disabled(monkeypatch: Any) -> None:
    """When all PostgreSQL extension probes are disabled, _detect_extensions_if_needed must not connect."""
    config = AdbcConfig(
        connection_config={"driver_name": "postgres", "uri": "postgresql://localhost/test"},
        driver_features={"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": False},
    )

    def fail_connect(_self: AdbcConfig) -> None:
        raise AssertionError("create_connection should not be called when all probes are disabled")

    monkeypatch.setattr(AdbcConfig, "create_connection", fail_connect)
    config._detect_extensions_if_needed()  # pyright: ignore[reportPrivateUsage]
    assert config._pgvector_available is False  # pyright: ignore[reportPrivateUsage]
    assert config._paradedb_available is False  # pyright: ignore[reportPrivateUsage]
    assert config.pg_textsearch_available is False


def test_adbc_driver_standalone_applies_features_and_enforces_strict_coercion() -> None:
    """Standalone AdbcDriver populates default driver_features, aligns dialect, and honors enable_strict_type_coercion."""
    conn = MagicMock()
    conn.adbc_get_info.return_value = {"vendor_name": "duckdb", "driver_name": "duckdb"}

    driver = AdbcDriver(conn, driver_features={"enable_strict_type_coercion": True})
    assert driver.dialect == "duckdb"
    assert str(driver.statement_config.dialect) == "duckdb"
    assert "json_serializer" in driver.driver_features

    with pytest.raises(SQLSpecError):
        driver.prepare_driver_parameters([object()], driver.statement_config)


def test_oracle_driver_aliases_uri_and_parameter_profile() -> None:
    """Oracle aliases and oracle:// URI resolve to adbc_driver_oracle and POSITIONAL_COLON parameters."""
    for conn_cfg in (
        {"driver_name": "oracle", "uri": "oracle://scott:tiger@localhost:1521/FREEPDB1"},
        {"driver_name": "oracledb", "uri": "oracle://scott:tiger@localhost:1521/FREEPDB1"},
        {"uri": "oracle://scott:tiger@localhost:1521/FREEPDB1"},
    ):
        config = AdbcConfig(connection_config=conn_cfg)
        assert _resolve_driver_name(config) == "adbc_driver_oracle.dbapi.connect"
        assert config.statement_config.dialect == "oracle"
        assert config.statement_config.parameter_config.default_parameter_style == ParameterStyle.POSITIONAL_COLON
        assert set(config.statement_config.parameter_config.supported_execution_parameter_styles or ()) == {
            ParameterStyle.POSITIONAL_COLON
        }


def test_oracle_lifts_discrete_username_and_password_into_db_kwargs() -> None:
    """adbc_driver_oracle.dbapi.connect only accepts uri at top level; username/password move to db_kwargs."""
    config = AdbcConfig(
        connection_config={
            "driver_name": "oracle",
            "uri": "oracle://localhost:1521/FREEPDB1",
            "username": "scott",
            "password": "tiger",
        }
    )
    resolved = _get_connection_config_dict(config)
    assert resolved["uri"] == "oracle://localhost:1521/FREEPDB1"
    assert "username" not in resolved
    assert "password" not in resolved
    assert resolved["db_kwargs"] == {"username": "scott", "password": "tiger"}


def test_db2_driver_aliases_uri_and_parameter_profile() -> None:
    """Db2 aliases and db2:// URI resolve to adbc_driver_db2 and QMARK parameters."""
    for conn_cfg in (
        {"driver_name": "db2", "uri": "DATABASE=testdb;HOSTNAME=localhost;PORT=50000;UID=db2inst1;PWD=secret;"},
        {"driver_name": "ibmdb2", "uri": "db2://db2inst1:secret@localhost:50000/testdb"},
        {"driver_name": "ibm_db", "uri": "db2://db2inst1:secret@localhost:50000/testdb"},
        {"uri": "db2://db2inst1:secret@localhost:50000/testdb"},
    ):
        config = AdbcConfig(connection_config=conn_cfg)
        assert _resolve_driver_name(config) == "adbc_driver_db2.dbapi.connect"
        assert config.statement_config.dialect == "db2"
        assert config.statement_config.parameter_config.default_parameter_style == ParameterStyle.QMARK
        assert set(config.statement_config.parameter_config.supported_execution_parameter_styles or ()) == {
            ParameterStyle.QMARK
        }


def test_mssql_driver_manager_fallback_and_tsql_statement_config(
    optional_driver_imports: Callable[[str, bool], None],
) -> None:
    """When adbc_driver_mssql is absent, mssql routes through adbc_driver_manager with driver='mssql'."""
    optional_driver_imports("adbc_driver_mssql", False)

    for conn_cfg in (
        {"driver_name": "mssql", "uri": "sqlserver://sa:Pass@localhost:1433?database=master"},
        {"driver_name": "sqlserver", "uri": "mssql://sa:Pass@localhost:1433?database=master"},
        {"uri": "sqlserver://sa:Pass@localhost:1433?database=master"},
        {"driver": "mssql", "db_kwargs": {"uri": "sqlserver://sa:Pass@localhost:1433?database=master"}},
    ):
        config = AdbcConfig(connection_config=conn_cfg)
        assert _resolve_driver_name(config) == "adbc_driver_manager.dbapi.connect"
        assert config.statement_config.dialect == "tsql"
        assert config.statement_config.parameter_config.default_parameter_style == ParameterStyle.QMARK
        assert set(config.statement_config.parameter_config.supported_execution_parameter_styles or ()) == {
            ParameterStyle.QMARK
        }
        resolved = _get_connection_config_dict(config)
        assert resolved["driver"] == "mssql"
        assert "uri" not in resolved
        assert resolved["db_kwargs"]["uri"].startswith(("sqlserver://", "mssql://"))


def test_mssql_native_package_preferred_when_installed(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """When adbc_driver_mssql is installed, mssql resolves to adbc_driver_mssql.dbapi.connect."""
    optional_driver_imports("adbc_driver_mssql", True)
    config = AdbcConfig(connection_config={"driver_name": "mssql", "uri": "sqlserver://localhost:1433"})
    assert _resolve_driver_name(config) == "adbc_driver_mssql.dbapi.connect"
    assert config.statement_config.dialect == "tsql"


def test_gizmosql_prefers_native_driver_when_installed(optional_driver_imports: Callable[[str, bool], None]) -> None:
    """When adbc_driver_gizmosql is installed, gizmosql resolves to adbc_driver_gizmosql.dbapi.connect."""
    optional_driver_imports("adbc_driver_gizmosql", True)
    config = AdbcConfig(
        connection_config={
            "driver_name": "gizmosql",
            "uri": "grpc+tls://localhost:31337",
            "auth_type": "external",
            "tls_skip_verify": True,
        }
    )
    assert _resolve_driver_name(config) == "adbc_driver_gizmosql.dbapi.connect"
    resolved = _get_connection_config_dict(config)
    assert resolved["auth_type"] == "external"
    assert resolved["tls_skip_verify"] is True
    assert resolved["autocommit"] is False

    explicit_autocommit = AdbcConfig(
        connection_config={"driver_name": "gizmosql", "uri": "grpc+tls://localhost:31337", "autocommit": True}
    )
    assert _get_connection_config_dict(explicit_autocommit)["autocommit"] is True


def test_gizmosql_flightsql_fallback_lifts_auth_type_into_db_kwargs(
    optional_driver_imports: Callable[[str, bool], None],
) -> None:
    """When adbc_driver_gizmosql is absent, auth_type is rejected instead of emitting an unknown FlightSQL option."""
    optional_driver_imports("adbc_driver_gizmosql", False)
    config = AdbcConfig(
        connection_config={"driver_name": "gizmosql", "uri": "grpc+tls://localhost:31337", "auth_type": "external"}
    )
    assert _resolve_driver_name(config) == "adbc_driver_flightsql.dbapi.connect"
    with pytest.raises(ImproperConfigurationError, match="adbc-driver-gizmosql"):
        _get_connection_config_dict(config)


def test_quack_driver_aliases_uri_and_token_normalization() -> None:
    """Quack driver resolves to adbc_driver_quack, duckdb dialect, and lifts token into db_kwargs."""
    for conn_cfg in (
        {"driver_name": "quack", "uri": "quack+tls://quack.example.com:9999", "token": "secret-jwt"},
        {"uri": "quack://localhost:9999", "token": "secret-jwt"},
        {"uri": "quack+tls://localhost:9999", "token": "secret-jwt"},
    ):
        config = AdbcConfig(connection_config=conn_cfg)
        assert _resolve_driver_name(config) == "adbc_driver_quack.dbapi.connect"
        assert config.statement_config.dialect == "duckdb"
        resolved = _get_connection_config_dict(config)
        assert "token" not in resolved
        assert resolved["db_kwargs"]["adbc.quack.token"] == "secret-jwt"


def test_db2_cli_dsn_normalizes_to_db2_uri_and_credentials() -> None:
    """IBM Db2 CLI keyword DSNs normalize to db2:// URIs, top-level credentials, and ADBC db_kwargs."""
    explicit_driver_cfg = AdbcConfig(
        connection_config={
            "driver_name": "db2",
            "uri": "DATABASE=testdb;HOSTNAME=localhost;PORT=50000;PROTOCOL=TCPIP;UID=db2inst1;PWD=secret;",
        }
    )
    resolved_explicit = _get_connection_config_dict(explicit_driver_cfg)
    assert resolved_explicit == {"uri": "db2://localhost:50000/testdb", "username": "db2inst1", "password": "secret"}

    inferred_dsn_cfg = AdbcConfig(
        connection_config={
            "dsn": (
                "DATABASE=testdb;HOSTNAME=127.0.0.1;PORT=50000;UID=db2inst1;PWD=secret;"
                "SECURITY=SSL;SSLSERVERCERTIFICATE=/etc/ssl/ca.pem;CURRENTSCHEMA=APP;CONNECTTIMEOUT=10;"
            )
        }
    )
    assert _resolve_driver_name(inferred_dsn_cfg) == "adbc_driver_db2.dbapi.connect"
    assert inferred_dsn_cfg.statement_config.dialect == "db2"
    assert inferred_dsn_cfg.statement_config.parameter_config.default_parameter_style == ParameterStyle.QMARK
    resolved_inferred = _get_connection_config_dict(inferred_dsn_cfg)
    assert resolved_inferred["uri"] == "db2://127.0.0.1:50000/testdb"
    assert resolved_inferred["username"] == "db2inst1"
    assert resolved_inferred["password"] == "secret"
    assert resolved_inferred["db_kwargs"] == {
        "db2.tls": "true",
        "db2.tls.ca_cert": "/etc/ssl/ca.pem",
        "db2.session.current_schema": "APP",
        "db2.connect_timeout_seconds": "10",
    }

    override_resolved = build_connection_config({
        "dsn": "DATABASE=testdb;HOSTNAME=db2.internal;UID=dsn_user;PWD=dsn_pwd;CURRENTSCHEMA=DSN_SCHEMA;",
        "username": "explicit_user",
        "db_kwargs": {"db2.session.current_schema": "EXPLICIT_SCHEMA"},
    })
    assert override_resolved["uri"] == "db2://db2.internal/testdb"
    assert override_resolved["username"] == "explicit_user"
    assert override_resolved["password"] == "dsn_pwd"
    assert override_resolved["db_kwargs"] == {"db2.session.current_schema": "EXPLICIT_SCHEMA"}

    ipv6_resolved = build_connection_config({"dsn": "DATABASE=testdb;HOSTNAME=::1;PORT=50000;UID=db2inst1;"})
    assert ipv6_resolved["uri"] == "db2://[::1]:50000/testdb"

    odbc_cfg = AdbcConfig(
        connection_config={"dsn": "DRIVER={IBM DB2 ODBC DRIVER};DATABASE=testdb;HOSTNAME=localhost;PORT=50000;"}
    )
    assert _resolve_driver_name(odbc_cfg) != "adbc_driver_db2.dbapi.connect"
    assert odbc_cfg.statement_config.dialect != "db2"


def test_adbc_driver_db2_routes_parameterized_non_query_via_executemany() -> None:
    """Db2 ADBC routes parameterized non-queries through cursor.executemany across initial, cached, and script paths."""
    cursor = MagicMock()
    cursor.description = None
    cursor.rowcount = 1
    cursor.fetch_arrow_table.return_value = MagicMock(
        column_names=["ID"],
        to_pylist=lambda: [{"ID": 1}],
        rename_columns=lambda cols: MagicMock(column_names=cols, to_pylist=lambda: [{cols[0]: 1}]),
    )
    conn = MagicMock()
    conn.adbc_get_info.return_value = {"vendor_name": "IBM Db2", "driver_name": "adbc_driver_db2"}
    conn.cursor.return_value = cursor

    driver = AdbcDriver(conn, dialect="db2")

    driver.execute("CREATE TABLE items (id INT NOT NULL PRIMARY KEY, name VARCHAR(64))")
    assert cursor.execute.call_count == 1
    assert cursor.executemany.call_count == 0

    first_insert = driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", (1, "alpha"))
    assert first_insert.rows_affected == 1
    assert cursor.executemany.call_count == 1
    assert cursor.executemany.call_args_list[0].args == ("INSERT INTO items (id, name) VALUES (?, ?)", [[1, "alpha"]])

    cached_insert = driver.execute("INSERT INTO items (id, name) VALUES (?, ?)", (2, "beta"))
    assert cached_insert.rows_affected == 1
    assert cursor.executemany.call_count == 2
    assert cursor.executemany.call_args_list[1].args == ("INSERT INTO items (id, name) VALUES (?, ?)", [[2, "beta"]])

    script_update = driver.execute_script("UPDATE items SET name = ? WHERE id = ?", ("gamma", 1))
    assert script_update.rows_affected == 1
    assert cursor.execute.call_count == 1
    assert cursor.executemany.call_count == 3
    assert cursor.executemany.call_args_list[2].args == ("UPDATE items SET name = ? WHERE id = ?", [["gamma", 1]])

    direct_single_script = driver.dispatch_execute_script(
        cursor, SQL("UPDATE items SET name = ? WHERE id = ?", ("gamma", 1), statement_config=driver.statement_config)
    )
    assert direct_single_script.rowcount_override == 1
    assert cursor.executemany.call_count == 4
    assert cursor.executemany.call_args_list[3].args == ("UPDATE items SET name = ? WHERE id = ?", [["gamma", 1]])

    direct_multi_script = driver.dispatch_execute_script(
        cursor,
        SQL(
            "CREATE TABLE extra (id INT); INSERT INTO items (id, name) VALUES (?, ?)",
            (3, "delta"),
            statement_config=driver.statement_config,
        ),
    )
    assert direct_multi_script.rowcount_override == 1
    assert cursor.execute.call_count == 2
    assert cursor.executemany.call_count == 5
    assert cursor.executemany.call_args_list[4].args == ("INSERT INTO items (id, name) VALUES (?, ?)", [[3, "delta"]])

    named_delete = driver.execute("DELETE FROM items WHERE id = :item_id", {"item_id": 2})
    assert named_delete.rows_affected == 1
    assert cursor.executemany.call_count == 6
    assert cursor.executemany.call_args_list[5].args == ("DELETE FROM items WHERE id = ?", [[2]])

    driver.execute("SELECT id FROM items WHERE id = ?", (1,))
    assert cursor.execute.call_count == 3
    assert cursor.executemany.call_count == 6

    class _ArrowStreamStub:
        def __arrow_c_stream__(self, requested_schema: object = None) -> object:
            return requested_schema

    arrow_stream = _ArrowStreamStub()
    AdbcDriver._execute_db2_non_query(cursor, "INSERT INTO items (id, name) VALUES (?, ?)", arrow_stream)
    assert cursor.executemany.call_count == 7
    assert cursor.executemany.call_args_list[6].args == ("INSERT INTO items (id, name) VALUES (?, ?)", arrow_stream)


def _postgres_pool_config(**overrides: Any) -> AdbcConfig:
    """Construct a pooled config without unrelated native extension probes."""
    features: dict[str, Any] = {"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": False}
    features.update(overrides.pop("driver_features", {}))
    return AdbcConfig(
        connection_config=overrides.pop("connection_config", {"driver_name": "postgres"}),
        pool_config=overrides.pop("pool_config", {}),
        driver_features=features,
        **overrides,
    )


def _resolve_driver_name(config: AdbcConfig) -> str:
    """Resolve driver name from configuration."""
    return resolve_driver_name_from_config(config.connection_config)


def _get_connection_config_dict(config: AdbcConfig) -> dict[str, Any]:
    """Build the normalized connection configuration."""
    return build_connection_config(config.connection_config)


def test_snowflake_lowercase_default() -> None:
    """Snowflake dialect defaults enable_lowercase_column_names to True."""
    config = AdbcConfig(connection_config={"driver_name": "snowflake"})
    assert config.driver_features["enable_lowercase_column_names"] is True


def test_driver_features_have_no_legacy_aliases() -> None:
    """AdbcDriverFeatures declares only the enable_* keys, and legacy alias keys are not translated."""
    config = AdbcConfig(
        connection_config={"driver_name": "sqlite"},
        driver_features={"enable_strict_type_coercion": True, "enable_arrow_extension_types": False},
    )
    assert config.driver_features["enable_strict_type_coercion"] is True
    assert config.driver_features["enable_arrow_extension_types"] is False


@pytest.mark.parametrize("installed", [True, False])
def test_teradata_optional_driver_resolution(
    optional_driver_imports: Callable[[str, bool], None], installed: bool
) -> None:
    optional_driver_imports("adbc_driver_teradata", installed)
    config = AdbcConfig(
        connection_config={"driver": "vantage", "host": "td.corp", "username": "dbc", "password": "dbc"}
    )
    expected_connect = "adbc_driver_teradata.dbapi.connect" if installed else "adbc_driver_manager.dbapi.connect"
    assert _resolve_driver_name(config) == expected_connect
    expected = (
        {"uri": "teradata://dbc:dbc@td.corp:1025"}
        if installed
        else {"driver": "teradata", "db_kwargs": {"uri": "teradata://dbc:dbc@td.corp:1025"}}
    )
    assert _get_connection_config_dict(config) == expected
    assert config.driver_features["enable_lowercase_column_names"] is True


def test_teradata_shared_object_preserves_driver(optional_driver_imports: Callable[[str, bool], None]) -> None:
    optional_driver_imports("adbc_driver_teradata", False)
    config = AdbcConfig(
        connection_config={
            "driver": "/opt/postgresql/libadbc_driver_teradata.so",
            "uri": "teradata://dbc:dbc@td.corp:1025/prod",
            "entrypoint": "AdbcDriverTeradataInit",
        }
    )
    assert _resolve_driver_name(config) == "adbc_driver_manager.dbapi.connect"
    assert _get_connection_config_dict(config) == {
        "driver": "/opt/postgresql/libadbc_driver_teradata.so",
        "entrypoint": "AdbcDriverTeradataInit",
        "db_kwargs": {"uri": "teradata://dbc:dbc@td.corp:1025/prod"},
    }


def test_snowflake_lifts_endpoint_and_extra_without_mutating_input() -> None:
    """Public Snowflake options become independent string-valued database options."""
    nested = {"adbc.snowflake.sql.account": "explicit"}
    config = {
        "driver": "snowflake",
        "account": "ignored",
        "warehouse": "wh",
        "database": "analytics",
        "schema": "public",
        "role": "analyst",
        "region": "us-west-2",
        "host": "localhost",
        "port": 3000,
        "protocol": "http",
        "application": "sqlspec",
        "db_kwargs": nested,
        "extra": {"CLIENT_SESSION_KEEP_ALIVE_HEARTBEAT_FREQUENCY": 900},
    }
    normalized = build_connection_config(config)
    assert normalized == {
        "db_kwargs": {
            "adbc.snowflake.sql.account": "explicit",
            "adbc.snowflake.sql.warehouse": "wh",
            "adbc.snowflake.sql.db": "analytics",
            "adbc.snowflake.sql.schema": "public",
            "adbc.snowflake.sql.role": "analyst",
            "adbc.snowflake.sql.region": "us-west-2",
            "adbc.snowflake.sql.uri.host": "localhost",
            "adbc.snowflake.sql.uri.port": "3000",
            "adbc.snowflake.sql.uri.protocol": "http",
            "adbc.snowflake.sql.client_option.app_name": "sqlspec",
            "CLIENT_SESSION_KEEP_ALIVE_HEARTBEAT_FREQUENCY": "900",
        }
    }
    assert nested == {"adbc.snowflake.sql.account": "explicit"}
    assert config["account"] == "ignored"


@pytest.mark.parametrize("nested", [False, True])
def test_snowflake_uri_normalization(nested: bool) -> None:
    """Snowflake URI schemes are stripped before the Go driver parses credentials."""
    fields = {"uri": "SNOWFLAKE://svc:pw@org-acct/db/public"}
    config = {"driver": "snowflake", "db_kwargs": fields} if nested else {"driver": "snowflake", **fields}
    assert build_connection_config(config) == {"db_kwargs": {"uri": "svc:pw@org-acct/db/public"}}


@pytest.mark.parametrize(
    ("value", "expected"),
    [(30, "30s"), (0.5, "500ms"), (0, "0s"), ("1m30s", "1m30s"), ("0.25", "250ms"), (0.000001, "1000ns")],
)
def test_snowflake_duration_normalization(value: Any, expected: str) -> None:
    """Numeric timeouts carry the Go driver's required duration suffix."""
    normalized = build_connection_config({"driver": "snowflake", "login_timeout": value})
    assert normalized["db_kwargs"]["adbc.snowflake.sql.client_option.login_timeout"] == expected


@pytest.mark.parametrize(
    ("field", "option_key"),
    [
        ("connection_timeout", "adbc.snowflake.sql.client_option.login_timeout"),
        ("query_timeout", "adbc.snowflake.sql.client_option.request_timeout"),
    ],
)
def test_snowflake_timeout_aliases_lift_and_respect_canonical_precedence(field: str, option_key: str) -> None:
    """Generic ADBC timeout fields map to Snowflake Go durations and yield to canonical keys."""
    aliased = build_connection_config({"driver": "snowflake", field: 12.5})
    assert aliased == {"db_kwargs": {option_key: "12500ms"}}

    canonical_field = "login_timeout" if field == "connection_timeout" else "request_timeout"
    canonical_wins = build_connection_config({"driver": "snowflake", field: 12, canonical_field: 30})
    assert canonical_wins == {"db_kwargs": {option_key: "30s"}}


@pytest.mark.parametrize("field", ["login_timeout", "connection_timeout", "request_timeout", "query_timeout"])
@pytest.mark.parametrize("value", [True, -1, float("inf"), float("nan"), "later", "-1s"])
def test_snowflake_rejects_invalid_duration(field: str, value: Any) -> None:
    """Invalid durations fail before an external connection is attempted."""
    with pytest.raises(ImproperConfigurationError, match="duration"):
        build_connection_config({"driver": "snowflake", field: value})


@pytest.mark.parametrize(
    ("auth_type", "expected"),
    [
        ("snowflake", "auth_snowflake"),
        ("jwt", "auth_jwt"),
        ("keypair", "auth_jwt"),
        ("pat", "auth_pat"),
        ("programmatic_access_token", "auth_pat"),
        ("oauth", "auth_oauth"),
        ("workload_identity", "auth_wif"),
        ("wif", "auth_wif"),
        ("externalbrowser", "auth_ext_browser"),
        ("okta", "auth_okta"),
        ("mfa", "auth_mfa"),
        ("AUTH_JWT", "auth_jwt"),
    ],
)
def test_snowflake_authentication_aliases(auth_type: str, expected: str) -> None:
    """Snowflake authentication aliases normalize to the driver's declared values."""
    assert build_connection_config({"driver": "snowflake", "auth_type": auth_type}) == {
        "db_kwargs": {"adbc.snowflake.sql.auth_type": expected}
    }


def test_snowflake_rejects_unknown_authentication() -> None:
    """Unknown authentication modes fail with a configuration error."""
    with pytest.raises(ImproperConfigurationError, match="authentication"):
        build_connection_config({"driver": "snowflake", "auth_type": "invalid_mode"})


@pytest.mark.parametrize("auth_type", ["pat", "oauth", "wif"])
def test_snowflake_refreshes_token_for_every_connection(auth_type: str) -> None:
    """Refreshed bearer tokens replace stale nested tokens without becoming passwords."""
    tokens = iter(["tok_1", "tok_2"])
    config = {
        "driver": "snowflake",
        "auth_type": auth_type,
        "username": "svc",
        "auth_token_provider": lambda: next(tokens),
        "db_kwargs": {"adbc.snowflake.sql.client_option.auth_token": "expired"},
    }
    first = build_connection_config(config)
    second = build_connection_config(config)
    assert first["db_kwargs"]["adbc.snowflake.sql.client_option.auth_token"] == "tok_1"
    assert second["db_kwargs"]["adbc.snowflake.sql.client_option.auth_token"] == "tok_2"
    assert set(first["db_kwargs"]) == {
        "username",
        "adbc.snowflake.sql.auth_type",
        "adbc.snowflake.sql.client_option.auth_token",
    }
    assert config["db_kwargs"] == {"adbc.snowflake.sql.client_option.auth_token": "expired"}


def test_snowflake_token_provider_infers_oauth_or_refreshes_password() -> None:
    """Token-only credentials infer OAuth while explicit password auth stays password-based."""
    oauth = build_connection_config({"driver": "snowflake", "auth_token_provider": lambda: "oauth_tok"})
    assert oauth == {
        "db_kwargs": {
            "adbc.snowflake.sql.client_option.auth_token": "oauth_tok",
            "adbc.snowflake.sql.auth_type": "auth_oauth",
        }
    }
    password = build_connection_config({
        "driver": "snowflake",
        "auth_type": "snowflake",
        "username": "svc",
        "auth_token_provider": lambda: "pw_tok",
    })
    assert password == {
        "db_kwargs": {"username": "svc", "password": "pw_tok", "adbc.snowflake.sql.auth_type": "auth_snowflake"}
    }


def test_snowflake_session_parameters_and_driver_query_tag() -> None:
    """Session parameters use lowercase booleans and the tag reaches driver features."""
    config = AdbcConfig(
        connection_config={
            "driver": "snowflake",
            "query_tag": "etl",
            "session_parameters": {"TIMEZONE": "UTC", "AUTOCOMMIT": False},
            "keep_session_alive": True,
            "tls_skip_verify": False,
            "use_high_precision": False,
        }
    )
    normalized = build_connection_config(config.connection_config)
    assert config.driver_features["query_tag"] == "etl"
    assert normalized == {
        "db_kwargs": {
            "QUERY_TAG": "etl",
            "TIMEZONE": "UTC",
            "AUTOCOMMIT": "false",
            "adbc.snowflake.sql.client_option.keep_session_alive": "true",
            "adbc.snowflake.sql.client_option.tls_skip_verify": "false",
            "adbc.snowflake.sql.client_option.use_high_precision": "false",
        }
    }


def test_snowflake_private_key_path_and_pem() -> None:
    """File paths and in-memory PEM keys retain the driver's supported representations."""
    from pathlib import Path

    path = build_connection_config({"driver": "snowflake", "private_key": Path("/tmp/key.p8")})
    assert path == {
        "db_kwargs": {
            "adbc.snowflake.sql.client_option.jwt_private_key": "/tmp/key.p8",
            "adbc.snowflake.sql.auth_type": "auth_jwt",
        }
    }
    pem = "-----BEGIN ENCRYPTED PRIVATE KEY-----\ndata\n-----END ENCRYPTED PRIVATE KEY-----"
    normalized = build_connection_config({
        "driver": "snowflake",
        "private_key": pem,
        "private_key_passphrase": b"secret",
    })
    assert normalized == {
        "db_kwargs": {
            "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value": pem,
            "adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password": "secret",
            "adbc.snowflake.sql.auth_type": "auth_jwt",
        }
    }


@pytest.mark.parametrize("as_der", [False, True])
def test_snowflake_private_key_object_and_encrypted_der(as_der: bool) -> None:
    """Cryptographic key objects and encrypted DER normalize to decryptable PKCS8 PEM."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    value = (
        key.private_bytes(
            serialization.Encoding.DER,
            serialization.PrivateFormat.PKCS8,
            serialization.BestAvailableEncryption(b"secret"),
        )
        if as_der
        else key
    )
    normalized = build_connection_config({
        "driver": "snowflake",
        "private_key": value,
        "private_key_passphrase": "secret",
    })
    options = normalized["db_kwargs"]
    restored = serialization.load_pem_private_key(
        options["adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value"].encode(), password=b"secret"
    )
    assert isinstance(restored, rsa.RSAPrivateKey)
    assert restored.private_numbers() == key.private_numbers()
    assert options["adbc.snowflake.sql.auth_type"] == "auth_jwt"
    assert options["adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_password"] == "secret"


@pytest.mark.parametrize("value", [1, "yes"])
def test_snowflake_rejects_invalid_boolean_options(value: Any) -> None:
    """Boolean driver options reject ambiguous non-None values."""
    with pytest.raises(ImproperConfigurationError, match="boolean"):
        build_connection_config({"driver": "snowflake", "tls_skip_verify": value})


@pytest.mark.parametrize("value", [object(), b"not-a-private-key"])
def test_snowflake_rejects_invalid_private_key(value: Any) -> None:
    """Invalid in-memory keys fail before a connection is opened."""
    with pytest.raises(ImproperConfigurationError, match=r"private.key"):
        build_connection_config({"driver": "snowflake", "private_key": value})


def test_snowflake_encrypted_private_key_path(tmp_path: Any) -> None:
    """An encrypted private key file normalizes to decryptable in-memory PKCS8 PEM."""
    from cryptography.hazmat.primitives import serialization
    from cryptography.hazmat.primitives.asymmetric import rsa

    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    path = tmp_path / "key.p8"
    path.write_bytes(
        key.private_bytes(
            serialization.Encoding.DER,
            serialization.PrivateFormat.PKCS8,
            serialization.BestAvailableEncryption(b"secret"),
        )
    )
    options = build_connection_config({"driver": "snowflake", "private_key": path, "private_key_passphrase": "secret"})[
        "db_kwargs"
    ]
    restored = serialization.load_pem_private_key(
        options["adbc.snowflake.sql.client_option.jwt_private_key_pkcs8_value"].encode(), password=b"secret"
    )
    assert isinstance(restored, rsa.RSAPrivateKey)
    assert restored.private_numbers() == key.private_numbers()


def test_snowflake_private_key_missing_path(tmp_path: Any) -> None:
    """Missing encrypted private key files produce a configuration error with a cause."""
    with pytest.raises(ImproperConfigurationError, match="read Snowflake") as raised:
        build_connection_config({
            "driver": "snowflake",
            "private_key": tmp_path / "missing.p8",
            "private_key_passphrase": "secret",
        })
    assert isinstance(raised.value.__cause__, OSError)


def test_snowflake_private_key_rejects_invalid_passphrase() -> None:
    """Private key passphrases must be strings or bytes."""
    with pytest.raises(ImproperConfigurationError, match="passphrase"):
        build_connection_config({"driver": "snowflake", "private_key": b"der", "private_key_passphrase": 1})


@pytest.mark.parametrize(
    ("options", "expected"), [({"user": "alice"}, "alice"), ({"user": "alice", "username": "bob"}, "bob")]
)
def test_snowflake_user_alias_maps_to_username(options: dict[str, str], expected: str) -> None:
    """Snowflake accepts ``user`` as the native connector spelling; an explicit ``username`` wins."""
    config = build_connection_config({"driver": "snowflake", "account": "acct", "password": "secret", **options})

    assert "user" not in config
    assert config["db_kwargs"]["username"] == expected


@pytest.mark.parametrize("strategy", [True, "rls", "session_attributes"])
def test_snowflake_adbc_rejects_tenant_strategies(strategy: object) -> None:
    """ADBC Snowflake has no tenant lease; the native Snowflake adapter provides session-attribute tenancy."""
    from sqlspec.adapters.adbc import AdbcConfig
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError, match="tenant_strategy"):
        AdbcConfig(
            connection_config={"driver": "snowflake", "account": "acct"}, driver_features={"tenant_strategy": strategy}
        )


@pytest.mark.parametrize("alias", ("uri", "dsn", "url", "connection_string"))
def test_replica_derivation_uri_aliases_and_connection_hook(alias: str) -> None:
    def hook(connection: Any) -> None:
        return None

    primary = AdbcConfig(
        connection_config={"uri": "postgresql://writer/app"}, driver_features={"on_connection_create": hook}
    )
    replica = primary.derive_pool(connection_config_overrides={alias: "postgresql://reader/app"}, bind_key="reader")
    assert replica.connection_config["uri"] == "postgresql://reader/app"
    assert replica.bind_key == "reader"
    assert replica._user_connection_hook is hook
    assert replica.explicit_statement_dialect is None
    assert primary.connection_config["uri"] == "postgresql://writer/app"


@pytest.mark.parametrize(
    ("connection", "overrides", "expected"),
    (
        (
            {
                "driver_name": "adbc_driver_snowflake.dbapi.connect",
                "account": "acct",
                "warehouse": "WRITER",
                "role": "WRITER",
                "query_tag": "etl",
            },
            {"warehouse": "READER", "role": "ANALYST", "query_tag": "bi"},
            {"adbc.snowflake.sql.warehouse": "READER", "adbc.snowflake.sql.role": "ANALYST", "QUERY_TAG": "bi"},
        ),
        (
            {
                "driver_name": "adbc_driver_flightsql.dbapi.connect",
                "uri": "grpc+tls://writer:31337",
                "username": "writer",
            },
            {"uri": "grpc+tls://reader:31337", "username": "reader"},
            {"uri": "grpc+tls://reader:31337", "username": "reader"},
        ),
        (
            {"driver_name": "/opt/libadbc_pg.so", "uri": "postgresql://writer/app", "username": "writer"},
            {"uri": "postgresql://reader/app", "username": "reader"},
            {"uri": "postgresql://reader/app", "username": "reader"},
        ),
    ),
)
def test_replica_derivation_overrides_inherited_lifted_database_options(
    connection: dict[str, Any], overrides: dict[str, Any], expected: dict[str, Any]
) -> None:
    primary = AdbcConfig(
        connection_config={**build_connection_config(connection), "driver_name": connection["driver_name"]}
    )
    original = dict(primary.connection_config["db_kwargs"])
    replica = primary.derive_pool(**overrides)
    normalized = build_connection_config(replica.connection_config)
    effective = {**normalized, **normalized.get("db_kwargs", {})}
    assert expected.items() <= effective.items()
    assert primary.connection_config["db_kwargs"] == original


def test_replica_derivation_preserves_new_explicit_database_option_precedence() -> None:
    primary = AdbcConfig(
        connection_config={
            "driver_name": "adbc_driver_flightsql.dbapi.connect",
            **build_connection_config({
                "driver_name": "adbc_driver_flightsql.dbapi.connect",
                "uri": "grpc://writer:31337",
                "username": "writer",
            }),
        }
    )
    replica = primary.derive_pool(username="shortcut", db_kwargs={"username": "explicit", "custom": "preserved"})
    assert replica.connection_config["db_kwargs"]["username"] == "explicit"
    assert replica.connection_config["db_kwargs"]["custom"] == "preserved"
    assert primary.connection_config["db_kwargs"]["username"] == "writer"


def test_replica_uri_shorthand_derives_independent_adbc_configs() -> None:
    primary = AdbcConfig(
        connection_config={"uri": "postgresql://writer/app"},
        replicas=["postgresql://reader-a/app", "postgresql://reader-b/app"],
    )
    readers = primary.replica_groups["default"].configs
    assert [reader.connection_config["uri"] for reader in readers] == [
        "postgresql://reader-a/app",
        "postgresql://reader-b/app",
    ]
    assert all(reader.is_replica for reader in readers)
    with pytest.raises(ImproperConfigurationError):
        AdbcConfig(connection_config={"uri": "postgresql://writer/app"}, replicas=True)


def test_replica_derivation_re_resolves_implicit_dialect() -> None:
    primary = AdbcConfig(connection_config={"uri": "sqlite://:memory:"})
    replica = primary.derive_pool(uri="postgresql://reader/app")
    assert replica.explicit_statement_dialect is None
    assert replica.statement_config.dialect == "postgres"
    assert primary.statement_config.dialect == "sqlite"


def test_db2_cli_dsn_supports_braced_passwords_and_encodes_database_path() -> None:
    """Braced Db2 CLI passwords preserve semicolons, equals, and doubled braces while encoding database path."""
    resolved = build_connection_config({
        "dsn": "DATABASE=tenant/prod?x=1;HOSTNAME=db.internal;PORT=50000;UID=db2inst1;PWD={p;a=s}}s};"
    })
    assert resolved == {
        "uri": "db2://db.internal:50000/tenant%2Fprod%3Fx%3D1",
        "username": "db2inst1",
        "password": "p;a=s}s",
    }


@pytest.mark.parametrize(
    "bad_config",
    [
        {"dsn": "DATABASE=sample;HOSTNAME=db;PWD={unclosed;"},
        {"dsn": "DATABASE=sample;HOSTNAME=db;PORT=abc;"},
        {"dsn": "DATABASE=sample;HOSTNAME=db;PORT=70000;"},
        {"dsn": "DATABASE=sample;HOSTNAME=evil.host/path?param=1;PORT=50000;"},
        {"dsn": "DATABASE=sample;HOSTNAME=db;\nUID=x;"},
        {"driver_name": "flightsql", "headers": {"Bad Header": "1"}},
        {"driver_name": "flightsql", "headers": {"X-Trace": "val\r\nInjected: 1"}},
        {"driver_name": "flightsql", "authorization_header": "Bearer tok\r\nX-Evil: 1"},
    ],
)
def test_adbc_db2_and_flightsql_reject_malformed_dsn_ports_hosts_and_headers(bad_config: dict[str, Any]) -> None:
    """Malformed Db2 CLI DSN braces, ports, hosts, or FlightSQL RPC headers raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_config)


def test_adbc_postgres_lifts_ssl_timeouts_credentials_and_extra() -> None:
    """PostgreSQL lifts URI options cleanly and omits None values."""
    resolved = build_connection_config({
        "driver_name": "postgres",
        "uri": "postgresql://old:pw@pg.internal:5432/olddb?options=-c+work_mem%3D4MB",
        "username": "svc",
        "password": "p:w",
        "database": "analytics",
        "ssl_mode": "verify-full",
        "ssl_ca": "/ca.pem",
        "ssl_cert": "/client.pem",
        "ssl_key": "/client.key",
        "connection_timeout": 5,
        "query_timeout": 2.5,
        "extra": {"keepalives": "1", "ignored": None},
    })
    assert resolved["uri"] == (
        "postgresql://svc:p%3Aw@pg.internal:5432/analytics"
        "?options=-c+work_mem%3D4MB+-c+statement_timeout%3D2500"
        "&sslmode=verify-full&sslrootcert=%2Fca.pem&sslcert=%2Fclient.pem&sslkey=%2Fclient.key&connect_timeout=5"
    )
    assert resolved["db_kwargs"] == {"keepalives": "1"}
    assert set(resolved) == {"uri", "db_kwargs"}


def test_adbc_db2_and_oracle_lift_options_and_reject_unsupported_cli_keywords() -> None:
    """Db2 and Oracle lift documented fields into driver options and skip None values."""
    db2_resolved = build_connection_config({
        "driver_name": "db2",
        "uri": "db2://db.internal:50000/SAMPLE",
        "ssl_mode": "verify-full",
        "ssl_ca": "/ca.pem",
        "tls_skip_verify": False,
        "schema": "APP",
        "connection_timeout": 10,
        "host": "db.internal",
        "port": 50001,
        "database": "SAMPLE",
        "application": "sqlspec",
        "batch_size": 500,
        "extra": {"db2.trace": "1", "empty": None},
    })
    assert db2_resolved == {
        "uri": "db2://db.internal:50000/SAMPLE",
        "db_kwargs": {
            "db2.trace": "1",
            "db2.host": "db.internal",
            "db2.database": "SAMPLE",
            "db2.session.current_schema": "APP",
            "db2.session.application_name": "sqlspec",
            "db2.tls.ca_cert": "/ca.pem",
            "db2.port": "50001",
            "db2.connect_timeout_seconds": "10",
            "db2.query.batch_rows": "500",
            "db2.tls.skip_verify": "false",
            "db2.tls": "true",
        },
    }

    with pytest.raises(ImproperConfigurationError, match="sslclientkeystoredb"):
        build_connection_config({
            "dsn": "DATABASE=SAMPLE;HOSTNAME=db.internal;SSLClientKeystoreDB=/k.kdb;AUTHENTICATION=SERVER;"
        })

    oracle_resolved = build_connection_config({
        "driver_name": "oracle",
        "uri": "oracle://ora.internal:1521/FREEPDB1",
        "host": "ora.internal",
        "port": 1522,
        "schema": "APP",
        "ssl_mode": "require",
        "ssl_ca": "/ca.pem",
        "connection_timeout": 8,
        "token": "tok",
        "batch_size": 250,
        "extra": {"oracle.trace": "1", "ignored": None},
    })
    assert oracle_resolved["db_kwargs"] == {
        "oracle.trace": "1",
        "oracle.host": "ora.internal",
        "oracle.session.current_schema": "APP",
        "oracle.tls.ca_cert": "/ca.pem",
        "oracle.auth.token": "tok",
        "oracle.port": "1522",
        "oracle.connect_timeout_seconds": "8",
        "oracle.query.batch_size": "250",
        "oracle.tls": "true",
        "oracle.tls.skip_verify": "true",
    }


def test_adbc_bigquery_flightsql_snowflake_skip_none_and_pop_uri() -> None:
    """BigQuery pops uri and maps auth_type; FlightSQL and Snowflake never stringify None."""
    bq_resolved = build_connection_config({
        "uri": "bigquery://",
        "project_id": "proj",
        "dataset_id": None,
        "token": None,
        "auth_type": "adc",
        "extra": {"adbc.bigquery.sql.location": "US", "empty": None},
    })
    assert "uri" not in bq_resolved
    assert bq_resolved["db_kwargs"] == {
        "adbc.bigquery.sql.location": "US",
        "adbc.bigquery.sql.project_id": "proj",
        "adbc.bigquery.sql.auth_type": "adbc.bigquery.sql.auth_type.auth_bigquery",
    }

    fs_resolved = build_connection_config({
        "driver_name": "flightsql",
        "uri": "grpc://localhost:31337",
        "query_timeout": None,
        "fetch_timeout": None,
        "with_cookie_middleware": None,
        "tls_root_certs": None,
        "username": None,
    })
    assert "db_kwargs" not in fs_resolved

    sf_resolved = build_connection_config({
        "driver_name": "snowflake",
        "account": "acct",
        "warehouse": None,
        "query_timeout": None,
        "extra": {"CUSTOM": None, "REAL": "ok"},
    })
    assert sf_resolved == {"db_kwargs": {"REAL": "ok", "adbc.snowflake.sql.account": "acct"}}


@pytest.mark.parametrize(
    "bad_config",
    [
        {"driver_name": "sqlite", "db_kwargs": {"foo": "bar"}},
        {"driver_name": "sqlite", "extra": {"foo": "bar"}},
        {"driver_name": "sqlite", "conn_kwargs": {"custom": "1"}},
        {"driver_name": "duckdb", "db_kwargs": {"foo": "bar"}},
        {"driver_name": "duckdb", "extra": {"foo": "bar"}},
        {"driver_name": "duckdb", "conn_kwargs": {"custom": "1"}},
        {"driver_name": "postgres", "unknown_param": "x"},
    ],
)
def test_adbc_rejects_unsupported_kwargs_for_sqlite_duckdb_and_backends(bad_config: dict[str, Any]) -> None:
    """Unsupported db_kwargs, extra, unpooled conn_kwargs, and unknown kwargs fail before connect."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_config)


def test_adbc_rejects_unknown_uri_scheme_and_reports_resolved_driver_in_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unrecognized dialect+driver URI schemes fail closed; URI-inferred connect errors name the resolved driver."""
    from sqlspec.adapters.adbc.core import is_sqlite_reconcile_target

    assert is_sqlite_reconcile_target({"uri": "postgresql+psycopg://u:p@host:5432/db"}) is False
    with pytest.raises(ImproperConfigurationError, match="Unsupported ADBC URI scheme"):
        AdbcConfig(connection_config={"uri": "postgresql+psycopg://u:p@host:5432/db"})

    def boom(**_kwargs: Any) -> Any:
        raise RuntimeError("boom")

    monkeypatch.setattr("sqlspec.adapters.adbc.config.resolve_driver_connect_func", lambda *_args: boom)
    cfg = AdbcConfig(connection_config={"uri": "sqlite://:memory:"})
    with pytest.raises(ImproperConfigurationError, match=r"adbc_driver_sqlite\.dbapi\.connect"):
        cfg.create_connection()


def test_adbc_driver_implicit_transaction_and_flightsql_info_cache_isolation() -> None:
    """_has_implicit_transaction honors connection_config autocommit and _detect_flightsql_connection avoids class cache bleed."""

    class _CachedInfoConnection:
        _get_info_cache = {"driver_name": "Arrow Flight SQL"}

        def __init__(self) -> None:
            self.calls = 0

        def adbc_get_info(self) -> dict[str, str]:
            self.calls += 1
            return {"driver_name": "SQLite"}

    class _SubConnection(_CachedInfoConnection):
        _get_info_cache = {"driver_name": "Arrow Flight SQL"}

        def adbc_get_info(self) -> dict[str, str]:
            return dict(self._get_info_cache)

    cfg = AdbcConfig(connection_config={"driver_name": "sqlite", "autocommit": True})
    fake_conn = MagicMock()
    fake_conn._commit_supported = True
    fake_conn._autocommit = False
    driver = AdbcDriver(fake_conn, driver_features=dict(cfg.driver_features))
    assert driver._has_implicit_transaction() is False

    sub_conn = _SubConnection()
    assert AdbcDriver._detect_flightsql_connection(cast("Any", sub_conn)) is False


@pytest.mark.parametrize(
    ("field", "option_key"),
    [
        ("keep_session_alive", "adbc.snowflake.sql.client_option.keep_session_alive"),
        ("ocsp_fail_open_mode", "adbc.snowflake.sql.client_option.ocsp_fail_open_mode"),
        ("tls_skip_verify", "adbc.snowflake.sql.client_option.tls_skip_verify"),
        ("use_high_precision", "adbc.snowflake.sql.client_option.use_high_precision"),
    ],
)
def test_snowflake_boolean_options_treat_none_as_unset(field: str, option_key: str) -> None:
    """None on Snowflake boolean convenience options is treated as unset instead of raising."""
    normalized = build_connection_config({"driver": "snowflake", "account": "acct", field: None})
    assert option_key not in normalized["db_kwargs"]


@pytest.mark.parametrize(
    ("raw_config", "expected_key", "expected_value"),
    [
        pytest.param(
            {
                "driver": "snowflake",
                "account": "top_acct",
                "extra": {"adbc.snowflake.sql.account": "extra_acct", "QUERY_TAG": "extra_tag", "TIMEZONE": "PST"},
                "session_parameters": {"QUERY_TAG": "session_tag", "TIMEZONE": "UTC"},
                "query_tag": "top_tag",
            },
            "QUERY_TAG",
            "top_tag",
            id="snowflake-top-over-session-over-extra",
        ),
        pytest.param(
            {
                "driver": "snowflake",
                "account": "top_acct",
                "extra": {"adbc.snowflake.sql.account": "extra_acct"},
                "db_kwargs": {"adbc.snowflake.sql.account": "db_kw_acct"},
            },
            "adbc.snowflake.sql.account",
            "db_kw_acct",
            id="snowflake-db-kwargs-beats-top-and-extra",
        ),
        pytest.param(
            {"driver": "bigquery", "project_id": "top-proj", "extra": {"adbc.bigquery.sql.project_id": "extra-proj"}},
            "adbc.bigquery.sql.project_id",
            "top-proj",
            id="bigquery-top-beats-extra",
        ),
        pytest.param(
            {"driver": "oracle", "host": "top-ora", "extra": {"oracle.host": "extra-ora"}},
            "oracle.host",
            "top-ora",
            id="oracle-top-beats-extra",
        ),
        pytest.param(
            {"driver": "db2", "host": "top-db2", "extra": {"db2.host": "extra-db2"}},
            "db2.host",
            "top-db2",
            id="db2-top-beats-extra",
        ),
        pytest.param(
            {
                "driver": "flightsql",
                "uri": "grpc://localhost:31337",
                "username": "top_user",
                "extra": {"username": "extra_user"},
            },
            "username",
            "top_user",
            id="flightsql-top-beats-extra",
        ),
        pytest.param(
            {"driver": "quack", "token": "top_tok", "extra": {"adbc.quack.token": "extra_tok"}},
            "adbc.quack.token",
            "top_tok",
            id="quack-top-beats-extra",
        ),
    ],
)
def test_adbc_precedence_top_level_beats_extra(
    raw_config: dict[str, Any], expected_key: str, expected_value: str
) -> None:
    """Explicit top-level convenience fields beat extra (and session_parameters) across backends."""
    normalized = build_connection_config(raw_config)
    assert normalized["db_kwargs"][expected_key] == expected_value


def test_adbc_snowflake_session_parameters_beat_extra() -> None:
    """Snowflake session_parameters outrank extra while yielding to top-level query_tag."""
    normalized = build_connection_config({
        "driver": "snowflake",
        "extra": {"TIMEZONE": "PST", "QUERY_TAG": "extra"},
        "session_parameters": {"TIMEZONE": "UTC", "QUERY_TAG": "session"},
        "query_tag": "top",
    })
    assert normalized["db_kwargs"]["TIMEZONE"] == "UTC"
    assert normalized["db_kwargs"]["QUERY_TAG"] == "top"


def test_adbc_auth_token_provider_backend_fixes() -> None:
    """auth_token_provider rejects BigQuery, maps Oracle token, and overwrites stale Quack/FlightSQL tokens."""
    with pytest.raises(ImproperConfigurationError, match="BigQuery"):
        build_connection_config({"driver": "bigquery", "auth_token_provider": lambda: "tok"})

    quack_cfg = build_connection_config({
        "driver": "quack",
        "db_kwargs": {"adbc.quack.token": "stale"},
        "auth_token_provider": lambda: "fresh_quack_tok",
    })
    assert quack_cfg["db_kwargs"]["adbc.quack.token"] == "fresh_quack_tok"

    oracle_cfg = build_connection_config({
        "driver": "oracle",
        "uri": "oracle://localhost:1521/FREEPDB1",
        "db_kwargs": {"oracle.auth.token": "stale"},
        "auth_token_provider": lambda: "fresh_oracle_tok",
    })
    assert oracle_cfg["db_kwargs"]["oracle.auth.token"] == "fresh_oracle_tok"

    flightsql_cfg = build_connection_config({
        "driver": "flightsql",
        "uri": "grpc://localhost:31337",
        "db_kwargs": {"adbc.flight.sql.authorization_header": "Bearer stale"},
        "auth_token_provider": lambda: "fresh_tok",
    })
    assert flightsql_cfg["db_kwargs"]["adbc.flight.sql.authorization_header"] == "Bearer fresh_tok"


@pytest.mark.parametrize(
    ("raw_config", "expected"),
    [
        pytest.param(
            {"uri": "bigquery://uri-proj/uri-ds"},
            {"adbc.bigquery.sql.project_id": "uri-proj", "adbc.bigquery.sql.dataset_id": "uri-ds"},
            id="uri-only",
        ),
        pytest.param(
            {"uri": "bigquery://uri-proj/uri-ds", "project_id": "top-proj"},
            {"adbc.bigquery.sql.project_id": "top-proj", "adbc.bigquery.sql.dataset_id": "uri-ds"},
            id="top-level-overrides-uri-project",
        ),
        pytest.param(
            {"uri": "bigquery://uri-proj"}, {"adbc.bigquery.sql.project_id": "uri-proj"}, id="uri-without-dataset"
        ),
    ],
)
def test_adbc_bigquery_parses_uri_project_and_dataset(raw_config: dict[str, Any], expected: dict[str, str]) -> None:
    """BigQuery parses project_id and dataset_id from bigquery:// URIs before popping uri."""
    normalized = build_connection_config(raw_config)
    assert "uri" not in normalized
    assert normalized["db_kwargs"] == expected


def test_adbc_postgres_aliases_and_integer_connect_timeout() -> None:
    """PostgreSQL ADBC supports user/db aliases and rejects fractional connection_timeout."""
    resolved = build_connection_config({
        "driver": "postgres",
        "host": "pg.internal",
        "user": "alice",
        "db": "analytics",
        "connection_timeout": 5.0,
    })
    assert resolved["uri"] == "postgresql://alice@pg.internal/analytics?connect_timeout=5"

    with pytest.raises(ImproperConfigurationError, match="integer"):
        build_connection_config({"driver": "postgres", "host": "pg.internal", "connection_timeout": 1.5})


def test_adbc_teradata_string_port_and_orphan_database_error(
    optional_driver_imports: Callable[[str, bool], None],
) -> None:
    """Teradata ADBC parses string ports and rejects database without host or uri."""
    optional_driver_imports("adbc_driver_teradata", True)
    resolved = build_connection_config({"driver": "teradata", "host": "td.corp", "port": "1026", "database": "sales"})
    assert resolved["uri"] == "teradata://td.corp:1026/sales"

    with pytest.raises(ImproperConfigurationError, match="database requires host or uri"):
        build_connection_config({"driver": "teradata", "database": "sales"})


def test_adbc_db2_cli_dsn_validates_connect_timeout() -> None:
    """Db2 CLI DSN validates CONNECTTIMEOUT via _parse_adbc_timeout."""
    valid = build_connection_config({"dsn": "DATABASE=SAMPLE;HOSTNAME=db.internal;CONNECTTIMEOUT=10;"})
    assert valid["db_kwargs"]["db2.connect_timeout_seconds"] == "10"

    with pytest.raises(ImproperConfigurationError, match="CONNECTTIMEOUT"):
        build_connection_config({"dsn": "DATABASE=SAMPLE;HOSTNAME=db.internal;CONNECTTIMEOUT=abc;"})


def test_adbc_connection_params_autocommit_docstring_mentions_gizmosql() -> None:
    """AdbcConnectionParams documents GizmoSQL autocommit=False default."""
    source = Path(import_module("sqlspec.adapters.adbc.config").__file__ or "").read_text(encoding="utf-8")
    assert "GizmoSQL defaults to ``False``" in source


def test_adbc_snowflake_accepts_mapping_proxy_db_kwargs() -> None:
    """Snowflake preserves non-dict Mapping db_kwargs such as MappingProxyType."""
    resolved = build_connection_config({
        "driver": "snowflake",
        "account": "acct",
        "db_kwargs": MappingProxyType({"adbc.snowflake.sql.warehouse": "WH_RO", "ignored": None}),
    })
    assert resolved["db_kwargs"] == {"adbc.snowflake.sql.account": "acct", "adbc.snowflake.sql.warehouse": "WH_RO"}


@pytest.mark.parametrize(
    ("driver", "primary_uri", "override_dsn", "stale_extra", "expected_uri", "expected_db_kwargs_uri"),
    [
        (
            "postgresql",
            "postgresql://w@writer/rw",
            "postgresql://r@reader/ro",
            {"uri": "postgresql://stale@stale/s"},
            "postgresql://r@reader/ro",
            "postgresql://r@reader/ro",
        ),
        (
            "postgresql",
            "postgresql://w@writer/rw",
            "postgresql://r@reader/ro",
            {"host": "stale_host", "database": "stale_db", "ssl_mode": "require"},
            "postgresql://r@reader/ro",
            "postgresql://r@reader/ro?sslmode=require",
        ),
        (
            "oracle",
            "oracle://w@writer/rw",
            "oracle://r@reader/ro",
            {"uri": "oracle://stale@stale/s"},
            "oracle://r@reader/ro",
            "oracle://r@reader/ro",
        ),
        (
            "flightsql",
            "grpc://writer:31337",
            "grpc://reader:31337",
            {"uri": "grpc://stale:31337"},
            "grpc://reader:31337",
            "grpc://reader:31337",
        ),
        (
            "gizmosql",
            "grpc://writer:31337",
            "grpc://reader:31337",
            {"uri": "grpc://stale:31337"},
            "grpc://reader:31337",
            "grpc://reader:31337",
        ),
        (
            "snowflake",
            "snowflake://w@writer/rw",
            "snowflake://r@reader/ro",
            {"uri": "snowflake://stale"},
            "snowflake://r@reader/ro",
            "r@reader/ro",
        ),
    ],
)
def test_adbc_derive_pool_explicit_dsn_ignores_extra_endpoint_keys(
    driver: str,
    primary_uri: str,
    override_dsn: str,
    stale_extra: dict[str, Any],
    expected_uri: str,
    expected_db_kwargs_uri: str,
) -> None:
    """derive_pool keeps an explicit top-level dsn ahead of uri, host, and database keys in extra."""
    parent = AdbcConfig(connection_config={"driver": driver, "uri": primary_uri})
    derived = parent.derive_pool(dsn=override_dsn, extra=stale_extra)
    assert derived.connection_config["uri"] == expected_uri
    assert "stale" not in repr(derived.connection_config)
    db_kwargs = derived.connection_config.get("db_kwargs")
    if isinstance(db_kwargs, dict):
        assert db_kwargs.get("uri", expected_db_kwargs_uri) == expected_db_kwargs_uri
    resolved = build_connection_config(derived.connection_config)
    resolved_uri = resolved["db_kwargs"]["uri"] if driver == "snowflake" else resolved["uri"]
    expected_resolved_uri = (
        expected_db_kwargs_uri if driver == "snowflake" or "ssl_mode" in stale_extra else expected_uri
    )
    assert resolved_uri == expected_resolved_uri
    assert "stale" not in repr(resolved)
