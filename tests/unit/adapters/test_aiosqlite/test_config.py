import sqlite3
from pathlib import Path
from typing import get_args, get_type_hints

import pytest

from sqlspec.adapters.aiosqlite._typing import AiosqliteConnectionFactory
from sqlspec.adapters.aiosqlite.config import (
    AiosqliteConfig,
    AiosqliteConnectionParams,
    AiosqliteDriverFeatures,
    AiosqlitePoolParams,
)
from sqlspec.adapters.aiosqlite.core import build_connection_config, is_read_only_sqlite_config, render_pragmas
from sqlspec.adapters.aiosqlite.pool import AiosqliteConnectTimeoutError
from sqlspec.config import AsyncDatabaseConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, ImproperConfigurationError


class CustomConnection(sqlite3.Connection):
    """Connection subclass used to validate factory passthrough."""


def _annotation_contains(annotation: object, expected: object) -> bool:
    """Return whether an annotation tree contains the expected object."""
    if annotation is expected or annotation == expected:
        return True
    return any(_annotation_contains(arg, expected) for arg in get_args(annotation))


def test_connection_params_accept_pathlike_and_modern_connection_options(tmp_path: Path) -> None:
    db_path = tmp_path / "typed.db"

    params: AiosqliteConnectionParams = {
        "database": db_path,
        "factory": CustomConnection,
        "iter_chunk_size": 128,
        "autocommit": True,
        "isolation_level": None,
    }

    assert params["database"] == db_path


def test_connection_params_factory_uses_adapter_alias() -> None:
    annotations = get_type_hints(AiosqliteConnectionParams, include_extras=True)

    assert _annotation_contains(annotations["factory"], AiosqliteConnectionFactory)


def test_build_connection_config_filters_pool_keys_and_gates_autocommit(tmp_path: Path) -> None:
    db_path = tmp_path / "config.db"

    connection_config = build_connection_config({
        "database": db_path,
        "timeout": 1.5,
        "isolation_level": None,
        "factory": CustomConnection,
        "iter_chunk_size": 256,
        "autocommit": True,
        "min_size": 2,
        "health_check_interval": 0.25,
        "pool_size": 4,
        "connect_timeout": 0.5,
        "idle_timeout": 1.0,
        "operation_timeout": 1.5,
        "pool_recycle_seconds": 2.0,
        "enable_optimizations": False,
        "enable_foreign_keys": True,
        "extra": {"ignored": True},
    })

    assert connection_config["database"] == db_path
    assert connection_config["timeout"] == 1.5
    assert connection_config["isolation_level"] is None
    assert connection_config["factory"] is CustomConnection
    assert connection_config["iter_chunk_size"] == 256

    assert "min_size" not in connection_config
    assert "health_check_interval" not in connection_config
    assert "pool_size" not in connection_config
    assert "connect_timeout" not in connection_config
    assert "idle_timeout" not in connection_config
    assert "operation_timeout" not in connection_config
    assert "pool_recycle_seconds" not in connection_config
    assert "enable_optimizations" not in connection_config
    assert "enable_foreign_keys" not in connection_config
    assert "extra" not in connection_config

    if hasattr(sqlite3, "LEGACY_TRANSACTION_CONTROL"):
        assert connection_config["autocommit"] is True
    else:
        assert "autocommit" not in connection_config


def test_build_connection_config_resolves_database_aliases() -> None:
    """build_connection_config should resolve db, path, and file aliases to database without leaking them."""
    assert build_connection_config({"path": "app.db"}) == {"database": "app.db"}
    assert build_connection_config({"db": "app.db"}) == {"database": "app.db"}
    assert build_connection_config({"file": "app.db"}) == {"database": "app.db"}
    assert build_connection_config({"extra": {"path": "extra.db"}}) == {"database": "extra.db"}


def test_aiosqlite_config_resolves_database_aliases() -> None:
    """AiosqliteConfig should resolve path/db/file aliases and avoid generating memory UUID."""
    config = AiosqliteConfig(connection_config={"path": "app.db"})
    assert config.connection_config["database"] == "app.db"
    assert "path" not in config.connection_config

    config_db = AiosqliteConfig(connection_config={"db": "app2.db"})
    assert config_db.connection_config["database"] == "app2.db"
    assert "db" not in config_db.connection_config


async def test_create_pool_routes_pool_settings_without_leaking_to_connect_kwargs(tmp_path: Path) -> None:
    config = AiosqliteConfig(
        connection_config={
            "database": tmp_path / "pool.db",
            "pool_size": 4,
            "min_size": 2,
            "health_check_interval": 0.25,
            "iter_chunk_size": 512,
            "isolation_level": None,
            "enable_optimizations": False,
            "enable_foreign_keys": True,
        }
    )

    pool = await config._create_pool()
    try:
        assert pool._pool_size == 4
        assert pool._min_size == 2
        assert pool._health_check_interval == 0.25
        assert pool._enable_optimizations is False
        assert pool._enable_foreign_keys is True
        assert pool._connection_parameters["iter_chunk_size"] == 512
        assert pool._connection_parameters["isolation_level"] is None
        assert "min_size" not in pool._connection_parameters
        assert "health_check_interval" not in pool._connection_parameters
        assert "enable_optimizations" not in pool._connection_parameters
        assert "enable_foreign_keys" not in pool._connection_parameters
    finally:
        await pool.close()


def test_config_accepts_pathlike_database_without_coercing_connection_value(tmp_path: Path) -> None:
    db_path = tmp_path / "pathlike.db"

    config = AiosqliteConfig(connection_config={"database": db_path})

    assert config.connection_config["database"] == db_path
    assert isinstance(config.connection_config["database"], Path)


def test_pool_params_declare_pragma_flags() -> None:
    annotations = get_type_hints(AiosqlitePoolParams, include_extras=True)

    assert annotations["enable_optimizations"] is not None
    assert annotations["enable_foreign_keys"] is not None


def test_driver_features_runtime_keys_declared() -> None:
    annotations = AiosqliteDriverFeatures.__annotations__

    assert {
        "custom_functions",
        "custom_collations",
        "custom_aggregates",
        "authorizer_callback",
        "trace_callback",
        "progress_handler",
        "progress_handler_interval",
        "row_factory",
        "text_factory",
        "pragmas",
        "extensions",
    } <= set(annotations)
    assert "allow_extension_loading" not in annotations


def test_runtime_setup_exposes_extensions_without_gate() -> None:
    config = AiosqliteConfig(driver_features={"extensions": ["/tmp/ext.so"]})

    assert config._runtime_setup is not None
    assert config._runtime_setup["extensions"] == ["/tmp/ext.so"]


def test_pragma_name_rejects_injection() -> None:
    with pytest.raises(ImproperConfigurationError, match="PRAGMA name"):
        AiosqliteConfig(driver_features={"pragmas": {"journal_mode; DROP TABLE x": "WAL"}})


def test_pragma_value_rejects_injection() -> None:
    with pytest.raises(ImproperConfigurationError, match="PRAGMA value"):
        AiosqliteConfig(driver_features={"pragmas": {"journal_mode": "WAL; DROP TABLE x"}})


def test_pragma_values_rendered() -> None:
    config = AiosqliteConfig(
        driver_features={"pragmas": {"cache_size": -16000, "foreign_keys": True, "journal_mode": "WAL"}}
    )

    assert config._runtime_setup is not None
    assert config._runtime_setup["pragmas"] == [
        ("cache_size", "-16000"),
        ("foreign_keys", "1"),
        ("journal_mode", "WAL"),
    ]


def test_row_factory_literal_validated() -> None:
    with pytest.raises(ImproperConfigurationError, match="row_factory"):
        AiosqliteConfig(driver_features={"row_factory": "bogus"})


def test_row_factory_non_callable_rejected() -> None:
    with pytest.raises(ImproperConfigurationError, match="row_factory"):
        AiosqliteConfig(driver_features={"row_factory": 123})


def test_row_factory_dict_literal_accepted() -> None:
    config = AiosqliteConfig(driver_features={"row_factory": "dict"})

    assert config._runtime_setup is not None
    assert config._runtime_setup["row_factory"] == "dict"


def test_custom_function_entry_requires_keys() -> None:
    with pytest.raises(ImproperConfigurationError, match="custom_functions"):
        AiosqliteConfig(driver_features={"custom_functions": [{"name": "f"}]})


def test_custom_collation_entry_requires_keys() -> None:
    with pytest.raises(ImproperConfigurationError, match="custom_collations"):
        AiosqliteConfig(driver_features={"custom_collations": [{"name": "sort_name"}]})


def test_custom_aggregate_entry_requires_keys() -> None:
    with pytest.raises(ImproperConfigurationError, match="custom_aggregates"):
        AiosqliteConfig(driver_features={"custom_aggregates": [{"name": "agg", "narg": 1}]})


def test_custom_window_function_entry_requires_keys() -> None:
    with pytest.raises(ImproperConfigurationError, match="custom_window_functions"):
        AiosqliteConfig(driver_features={"custom_window_functions": [{"name": "win", "narg": 1}]})


def test_progress_handler_interval_must_be_positive() -> None:
    with pytest.raises(ImproperConfigurationError, match="progress_handler_interval"):
        AiosqliteConfig(driver_features={"progress_handler": lambda: None, "progress_handler_interval": 0})


def test_runtime_keys_preserved_in_driver_features_and_derive_pool() -> None:
    """Runtime feature keys stay in driver_features so derived pools and replicas inherit them."""
    config = AiosqliteConfig(
        driver_features={
            "custom_functions": [{"name": "double", "narg": 1, "func": lambda value: value}],
            "authorizer_callback": lambda *_args: 0,
            "row_factory": "tuple",
            "pragmas": {"foreign_keys": True},
            "extensions": ["/tmp/ext.so"],
        }
    )

    assert "custom_functions" in config.driver_features
    assert "authorizer_callback" in config.driver_features
    assert "row_factory" in config.driver_features
    assert "pragmas" in config.driver_features
    assert "extensions" in config.driver_features
    assert config.driver_features["enable_custom_adapters"] is False

    cloned = config.derive_pool()
    assert cloned.driver_features["authorizer_callback"] is config.driver_features["authorizer_callback"]
    assert cloned.driver_features["pragmas"] == {"foreign_keys": True}
    assert cloned._runtime_setup is not None
    assert cloned._runtime_setup["pragmas"] == [("foreign_keys", "1")]


async def test_create_connection_consumes_no_pool_slot(tmp_path: Path) -> None:
    """A standalone connection must leave the pool's full capacity available."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "slots.sqlite"), "pool_size": 1})
    try:
        standalone = await config.create_connection()
        try:
            pool = await config.provide_pool()

            assert pool.checked_out() == 0

            async with config.provide_connection() as pooled:
                assert pooled is not standalone
                await pooled.execute("SELECT 1")
        finally:
            await standalone.close()
    finally:
        await config.close_pool()


async def test_create_connection_is_not_tracked_by_the_pool(tmp_path: Path) -> None:
    """A caller-owned connection must not appear in the pool's registry."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "registry.sqlite"), "pool_size": 1})
    try:
        pool = await config.provide_pool()
        before = pool.size()
        standalone = await config.create_connection()
        try:
            assert pool.size() == before
        finally:
            await standalone.close()
    finally:
        await config.close_pool()


async def test_create_connection_applies_the_configured_row_factory(tmp_path: Path) -> None:
    """The standalone path must not skip the pool's runtime setup."""
    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "factory.sqlite")}, driver_features={"row_factory": "dict"}
    )
    try:
        connection = await config.create_connection()
        try:
            cursor = await connection.execute("SELECT 1 AS probe")
            rows = await cursor.fetchall()
            assert [dict(row) if not isinstance(row, dict) else row for row in rows] == [{"probe": 1}]
        finally:
            await connection.close()
    finally:
        await config.close_pool()


def test_filter_connection_params_with_hoisted_helper() -> None:
    from sqlspec.adapters.aiosqlite.core import _filter_connection_params

    raw = {"database": ":memory:", "extra": {}, "pool_size": 10, "timeout": 30.0, "isolation_level": None}
    filtered = _filter_connection_params(raw)
    assert filtered == {"database": ":memory:", "timeout": 30.0, "isolation_level": None}


async def test_create_pool_preserves_zero_timeouts(tmp_path: Path) -> None:
    config = AiosqliteConfig(
        connection_config={
            "database": tmp_path / "zero.db",
            "connect_timeout": 0.0,
            "idle_timeout": 0.0,
            "operation_timeout": 0.0,
        }
    )
    pool = await config._create_pool()
    try:
        assert pool._connect_timeout == 0.0
        assert pool._idle_timeout == 0.0
        assert pool._operation_timeout == 0.0
    finally:
        await pool.close()


async def test_aiosqlite_wal_read_replica_rejects_writes(tmp_path) -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError

    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "wal.db")}, replicas=True)
    async with config.provide_session() as session:
        await session.execute("CREATE TABLE entries (id INTEGER)")
        await session.execute("INSERT INTO entries VALUES (1)")
        await session.commit()
    async with config.provide_replica_session() as reader:
        assert await reader.select_value("SELECT COUNT(*) FROM entries") == 1
        assert await reader.select_value("PRAGMA query_only") == 1
        async with reader.transaction():
            assert await reader.select_value("SELECT COUNT(*) FROM entries") == 1
        with pytest.raises(ReadOnlyTransactionError):
            await reader.execute("INSERT INTO entries VALUES (2)")
    await config.close_pool()


def test_aiosqlite_readonly_clone_defaults_deferred_without_changing_writer(tmp_path) -> None:
    from sqlspec.exceptions import ImproperConfigurationError

    primary = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "writer.db")},
        driver_features={"default_transaction_mode": "IMMEDIATE"},
    )
    reader = primary.derive_pool(database=f"file:{tmp_path / 'writer.db'}?mode=ro", uri=True)
    assert reader.driver_features["default_transaction_mode"] == "DEFERRED"
    assert primary.driver_features["default_transaction_mode"] == "IMMEDIATE"
    with pytest.raises(ImproperConfigurationError, match="DEFERRED"):
        primary.derive_pool(
            database=f"file:{tmp_path / 'writer.db'}?mode=ro",
            uri=True,
            driver_features_overrides={"default_transaction_mode": "EXCLUSIVE"},
        )
    with pytest.raises(ImproperConfigurationError, match="file-backed"):
        AiosqliteConfig(replicas=True)


async def test_provide_session_detaches_driver_on_exit(tmp_path: Path) -> None:
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "detach.sqlite")})
    try:
        async with config.provide_session() as session:
            assert await session.select_value("SELECT 1") == 1
            assert session.connection is not _CLOSED_CONNECTION

        assert session.connection is _CLOSED_CONNECTION
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            await session.execute("SELECT 1")
    finally:
        await config.close_pool()


async def test_aiosqlite_read_replica_failover_on_timeout_and_cantopen(tmp_path: Path) -> None:
    """AiosqliteConnectTimeoutError and SQLITE_CANTOPEN trigger ReplicaGroup failover."""
    assert issubclass(AiosqliteConnectTimeoutError, ConnectionTimeoutError)
    assert issubclass(AiosqliteConnectTimeoutError, DatabaseConnectionError)

    db_path = tmp_path / "healthy_async.sqlite"
    config = AiosqliteConfig(
        connection_config={"database": str(db_path)},
        replicas=[
            {"database": str(tmp_path / "missing_dir" / "bad.sqlite"), "query_only": True},
            {"database": str(db_path), "query_only": True},
        ],
    )
    try:
        async with config.provide_session() as writer:
            await writer.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY)")
            await writer.commit()
        async with config.provide_replica_connection() as conn:
            cursor = await conn.execute("SELECT COUNT(*) FROM probe")
            assert await cursor.fetchone() == (0,)
            await cursor.close()
        async with config.provide_replica_session() as reader:
            assert await reader.select_value("SELECT COUNT(*) FROM probe") == 0
    finally:
        await config.close_pool()


async def test_aiosqlite_preserves_explicit_uri_false_on_file_prefix_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explicit uri=False prevents file: auto-URI upgrade and read-only URI inference."""
    monkeypatch.chdir(tmp_path)
    db_name = "file:literal_async.sqlite?mode=ro&cache=shared"
    config = AiosqliteConfig(connection_config={"database": db_name, "uri": False})
    assert config.connection_config["uri"] is False
    assert build_connection_config({"database": db_name, "uri": False})["uri"] is False
    assert is_read_only_sqlite_config({"database": db_name, "uri": False}) is False
    assert is_read_only_sqlite_config({"database": db_name, "extra": {"uri": False}}) is False
    assert is_read_only_sqlite_config({"database": ":memory:", "extra": {"query_only": True}}) is True
    assert (
        is_read_only_sqlite_config({"database": ":memory:", "query_only": False, "extra": {"query_only": True}})
        is False
    )

    try:
        async with config.provide_session() as session:
            await session.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY)")
            await session.commit()
        assert (tmp_path / db_name).exists()
    finally:
        await config.close_pool()


def test_aiosqlite_render_pragmas_rejects_trailing_newline() -> None:
    """PRAGMA name and string value validation reject trailing newlines."""
    with pytest.raises(ImproperConfigurationError, match="PRAGMA name"):
        render_pragmas({"busy_timeout\n": 5000})
    with pytest.raises(ImproperConfigurationError, match="PRAGMA value"):
        render_pragmas({"journal_mode": "WAL\n"})


def test_file_prefix_without_uri_flag_is_filename() -> None:
    config = AiosqliteConfig(connection_config={"database": "file:x.db"})
    assert "uri" not in config.connection_config


def test_file_prefix_with_uri_flag_kept() -> None:
    config = AiosqliteConfig(connection_config={"database": "file:x.db", "uri": True})
    assert config.connection_config["uri"] is True


def test_aiosqlite_config_normalizes_extra_database_and_derive_pool_query_only() -> None:
    """AiosqliteConfig accepts database/path/query_only via extra and defaults derived read-only pools to DEFERRED."""
    from_db = AiosqliteConfig(connection_config={"extra": {"database": "from_extra.db"}})
    assert from_db.connection_config["database"] == "from_extra.db"

    from_path = AiosqliteConfig(connection_config={"extra": {"path": "from_extra_path.db"}})
    assert from_path.connection_config["database"] == "from_extra_path.db"
    assert "path" not in from_path.connection_config
    assert "uri" not in from_path.connection_config
    assert "uri" not in from_db.connection_config

    derived_path = from_db.derive_pool(path="derived.db")
    assert derived_path.connection_config["database"] == "derived.db"
    assert "path" not in derived_path.connection_config

    parent = AiosqliteConfig(
        connection_config={"database": "app.db"}, driver_features={"default_transaction_mode": "IMMEDIATE"}
    )
    derived = parent.derive_pool(connection_config_overrides={"extra": {"query_only": True}})
    assert derived.connection_config["query_only"] is True
    assert derived.driver_features["default_transaction_mode"] == "DEFERRED"


async def test_create_connection_does_not_initialize_pool(tmp_path: Path) -> None:
    """create_connection opens a configured standalone connection without creating a pool."""
    seen: list[object] = []

    async def _on_create(conn: object) -> None:
        seen.append(conn)

    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "standalone.sqlite"), "enable_foreign_keys": True},
        driver_features={"on_connection_create": _on_create},
    )
    connection = await config.create_connection()
    try:
        assert config.connection_instance is None
        assert seen == [connection]
        async with connection.execute("PRAGMA foreign_keys") as cursor:
            assert await cursor.fetchone() == (1,)
    finally:
        await connection.close()


def test_aiosqlite_inherits_base_provide_pool() -> None:
    """AiosqliteConfig inherits the locked AsyncDatabaseConfig.provide_pool implementation."""
    assert AiosqliteConfig.provide_pool is AsyncDatabaseConfig.provide_pool


@pytest.mark.parametrize("alias", ["database", "db", "path", "file"])
def test_aiosqlite_derive_pool_drops_inherited_uri_for_plain_path(tmp_path: Path, alias: str) -> None:
    """Deriving a plain path from an in-memory or URI config drops inherited uri=True."""
    plain_path = str(tmp_path / "derived.sqlite")
    override: dict[str, str] = {alias: plain_path}
    mem_parent = AiosqliteConfig(connection_config={"database": ":memory:"})
    assert mem_parent.connection_config["uri"] is True
    derived_from_mem = mem_parent.derive_pool(connection_config_overrides=override)
    assert derived_from_mem.connection_config["database"] == plain_path
    assert "uri" not in derived_from_mem.connection_config

    uri_parent = AiosqliteConfig(connection_config={"database": f"file:{tmp_path / 'src.sqlite'}", "uri": True})
    derived_from_uri = uri_parent.derive_pool(connection_config_overrides=override)
    assert derived_from_uri.connection_config["database"] == plain_path
    assert "uri" not in derived_from_uri.connection_config


def test_aiosqlite_derive_pool_preserves_uri_for_file_target_or_explicit_flag(tmp_path: Path) -> None:
    """Deriving a file: URI or passing uri=True explicitly keeps uri=True."""
    mem_parent = AiosqliteConfig(connection_config={"database": ":memory:"})
    uri_target = f"file:{tmp_path / 'uri_derived.sqlite'}?mode=rwc"
    derived_file_uri = mem_parent.derive_pool(path=uri_target)
    assert derived_file_uri.connection_config["database"] == uri_target
    assert derived_file_uri.connection_config["uri"] is True

    plain_path = str(tmp_path / "explicit_uri.sqlite")
    derived_explicit = mem_parent.derive_pool(path=plain_path, uri=True)
    assert derived_explicit.connection_config["database"] == plain_path
    assert derived_explicit.connection_config["uri"] is True
