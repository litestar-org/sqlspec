"""SQLite configuration normalization tests."""

import sqlite3
import threading
from os import PathLike
from pathlib import Path
from typing import Literal, get_args, get_origin, get_type_hints

import pytest

import sqlspec.adapters.sqlite.core as sqlite_core
from sqlspec.adapters.sqlite._typing import SqliteConnectionFactory, SqliteSessionContext
from sqlspec.adapters.sqlite.config import SqliteConfig, SqliteConnectionParams, SqliteDriverFeatures
from sqlspec.adapters.sqlite.core import build_connection_config, create_mapped_exception
from sqlspec.core import StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError


def _annotation_contains(annotation: object, expected: object) -> bool:
    """Return whether an annotation tree contains the expected object."""
    if annotation is expected or annotation == expected:
        return True
    return any(_annotation_contains(arg, expected) for arg in get_args(annotation))


def _annotation_has_origin(annotation: object, expected: object) -> bool:
    """Return whether an annotation tree contains a node with the expected origin."""
    if get_origin(annotation) is expected:
        return True
    return any(_annotation_has_origin(arg, expected) for arg in get_args(annotation))


def test_build_connection_config_preserves_explicit_isolation_level_none() -> None:
    """isolation_level=None must reach sqlite3.connect() to disable implicit transactions."""
    connection_config = build_connection_config({"database": ":memory:", "isolation_level": None})

    assert connection_config["isolation_level"] is None


def test_build_connection_config_drops_other_none_values() -> None:
    """None-valued optional settings should still be omitted unless sqlite3 treats None as meaningful."""
    connection_config = build_connection_config({
        "database": ":memory:",
        "timeout": None,
        "factory": None,
        "isolation_level": None,
    })

    assert connection_config == {"database": ":memory:", "isolation_level": None}


def test_build_connection_config_resolves_database_aliases() -> None:
    """build_connection_config should resolve db, path, and file aliases to database without leaking them."""
    assert build_connection_config({"path": "app.db"}) == {"database": "app.db"}
    assert build_connection_config({"db": "app.db"}) == {"database": "app.db"}
    assert build_connection_config({"file": "app.db"}) == {"database": "app.db"}


def test_sqlite_config_resolves_database_aliases() -> None:
    """SqliteConfig should resolve path/db/file aliases and avoid generating memory UUID."""
    config = SqliteConfig(connection_config={"path": "app.db"})
    assert config.connection_config["database"] == "app.db"
    assert "path" not in config.connection_config

    config_db = SqliteConfig(connection_config={"db": "app2.db"})
    assert config_db.connection_config["database"] == "app2.db"
    assert "db" not in config_db.connection_config

    all_aliases = SqliteConfig(
        connection_config={"database": "primary.db", "db": "d.db", "path": "p.db", "file": "f.db"}
    )
    assert all_aliases.connection_config["database"] == "primary.db"
    assert not ({"db", "path", "file"} & set(all_aliases.connection_config))

    derived = config.derive_pool(path="derived.db")
    assert derived.connection_config["database"] == "derived.db"
    assert "path" not in derived.connection_config


def test_build_connection_config_filters_pragma_pool_flags() -> None:
    connection_config = build_connection_config({
        "database": ":memory:",
        "enable_optimizations": False,
        "enable_foreign_keys": True,
    })

    assert connection_config == {"database": ":memory:"}


def test_build_connection_config_merges_extra_as_driver_kwargs() -> None:
    """extra provides fallback kwargs without overriding explicit top-level keys."""
    connection_config = build_connection_config({
        "database": ":memory:",
        "timeout": 1.0,
        "extra": {"cached_statements": 32, "timeout": 2.0, "uri": None},
    })

    assert connection_config == {"database": ":memory:", "cached_statements": 32, "timeout": 1.0}


def test_sqlite_config_normalizes_extra_database_and_derive_pool_query_only() -> None:
    """SqliteConfig accepts database/path/query_only via extra and defaults derived read-only pools to DEFERRED."""
    from_db = SqliteConfig(connection_config={"extra": {"database": "from_extra.db"}})
    assert from_db.connection_config["database"] == "from_extra.db"

    from_path = SqliteConfig(connection_config={"extra": {"path": "from_extra_path.db"}})
    assert from_path.connection_config["database"] == "from_extra_path.db"
    assert "path" not in from_path.connection_config

    parent = SqliteConfig(
        connection_config={"database": "app.db"}, driver_features={"default_transaction_mode": "IMMEDIATE"}
    )
    derived = parent.derive_pool(connection_config_overrides={"extra": {"query_only": True}})
    assert derived.connection_config["query_only"] is True
    assert derived.driver_features["default_transaction_mode"] == "DEFERRED"


def test_build_connection_config_gates_autocommit_on_python_support(monkeypatch: pytest.MonkeyPatch) -> None:
    """autocommit should only be passed to sqlite3.connect() on Python versions that support it."""
    monkeypatch.setattr(sqlite_core, "SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", False, raising=False)

    connection_config = build_connection_config({"database": ":memory:", "autocommit": True})

    assert "autocommit" not in connection_config


@pytest.mark.skipif(
    not getattr(sqlite_core, "SQLITE_CONNECT_SUPPORTS_AUTOCOMMIT", True),
    reason="sqlite3.connect() autocommit is available on Python 3.12+",
)
def test_build_connection_config_keeps_autocommit_when_supported() -> None:
    """Supported runtimes should forward the modern sqlite3 autocommit argument."""
    connection_config = build_connection_config({"database": ":memory:", "autocommit": True})

    assert connection_config["autocommit"] is True


def test_sqlite_connection_params_describe_current_sync_config_surface() -> None:
    """TypedDict coverage should include current sqlite3 and SQLSpec sync pool settings."""
    annotations = get_type_hints(SqliteConnectionParams, include_extras=True)

    assert _annotation_has_origin(annotations["database"], PathLike)
    assert _annotation_contains(annotations["factory"], SqliteConnectionFactory)
    assert _annotation_contains(annotations["isolation_level"], type(None))
    assert _annotation_has_origin(annotations["isolation_level"], Literal)
    assert annotations["autocommit"] is not None
    assert annotations["pool_recycle_seconds"] is not None
    assert annotations["health_check_interval"] is not None
    assert annotations["enable_optimizations"] is not None
    assert annotations["enable_foreign_keys"] is not None
    assert annotations["extra"] is not None


def test_sqlite_config_accepts_pathlike_database(tmp_path: Path) -> None:
    """PathLike database values should be preserved for sqlite3.connect()."""
    database_path = tmp_path / "sqlspec.sqlite"
    config = SqliteConfig(connection_config={"database": database_path, "enable_optimizations": False})

    connection_config = build_connection_config(config.connection_config)

    assert connection_config["database"] is database_path
    with config.provide_session() as session:
        session.execute("CREATE TABLE pathlike_config_test (id INTEGER PRIMARY KEY)")
    config.close_pool()
    assert database_path.exists()


def test_sqlite_config_passes_pragma_flags_to_pool() -> None:
    config = SqliteConfig(connection_config={"enable_optimizations": False, "enable_foreign_keys": True})

    pool = config._create_pool()

    assert pool._enable_optimizations is False
    assert pool._enable_foreign_keys is True


def test_driver_features_runtime_keys_declared() -> None:
    """SqliteDriverFeatures should expose the runtime feature keys used by the worksheet."""
    annotations = SqliteDriverFeatures.__annotations__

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
    """Configured extensions should be retained in runtime setup for later pool application."""
    config = SqliteConfig(driver_features={"extensions": ["/tmp/ext.so"]})

    assert config._runtime_setup is not None
    assert config._runtime_setup["extensions"] == ["/tmp/ext.so"]


def test_pragma_name_rejects_injection() -> None:
    """PRAGMA names must reject SQL injection characters."""
    with pytest.raises(ImproperConfigurationError, match="PRAGMA name"):
        SqliteConfig(driver_features={"pragmas": {"journal_mode; DROP TABLE x": "WAL"}})


def test_pragma_value_rejects_injection() -> None:
    """PRAGMA values must reject SQL injection characters."""
    with pytest.raises(ImproperConfigurationError, match="PRAGMA value"):
        SqliteConfig(driver_features={"pragmas": {"journal_mode": "WAL; DROP TABLE x"}})


def test_pragma_values_rendered() -> None:
    """PRAGMA values should render to SQLite-safe string payloads."""
    config = SqliteConfig(
        driver_features={"pragmas": {"cache_size": -16000, "foreign_keys": True, "journal_mode": "WAL"}}
    )

    assert config._runtime_setup is not None
    assert config._runtime_setup["pragmas"] == [
        ("cache_size", "-16000"),
        ("foreign_keys", "1"),
        ("journal_mode", "WAL"),
    ]


def test_row_factory_literal_validated() -> None:
    """Unknown row_factory literals should be rejected."""
    with pytest.raises(ImproperConfigurationError, match="row_factory"):
        SqliteConfig(driver_features={"row_factory": "bogus"})


def test_row_factory_non_callable_rejected() -> None:
    """Non-callable row_factory values should be rejected."""
    with pytest.raises(ImproperConfigurationError, match="row_factory"):
        SqliteConfig(driver_features={"row_factory": 123})


def test_row_factory_dict_literal_accepted() -> None:
    """The dict row_factory literal should be accepted and preserved in runtime setup."""
    config = SqliteConfig(driver_features={"row_factory": "dict"})

    assert config._runtime_setup is not None
    assert config._runtime_setup["row_factory"] == "dict"


def test_custom_function_entry_requires_keys() -> None:
    """Custom function entries must include the required registration keys."""
    with pytest.raises(ImproperConfigurationError, match="custom_functions"):
        SqliteConfig(driver_features={"custom_functions": [{"name": "f"}]})


def test_custom_collation_entry_requires_keys() -> None:
    """Custom collation entries must include the required registration keys."""
    with pytest.raises(ImproperConfigurationError, match="custom_collations"):
        SqliteConfig(driver_features={"custom_collations": [{"name": "sort_name"}]})


def test_custom_aggregate_entry_requires_keys() -> None:
    """Custom aggregate entries must include the required registration keys."""
    with pytest.raises(ImproperConfigurationError, match="custom_aggregates"):
        SqliteConfig(driver_features={"custom_aggregates": [{"name": "agg", "narg": 1}]})


def test_progress_handler_interval_must_be_positive() -> None:
    """Progress handler intervals must be positive integers."""
    with pytest.raises(ImproperConfigurationError, match="progress_handler_interval"):
        SqliteConfig(driver_features={"progress_handler": lambda: None, "progress_handler_interval": 0})


def test_runtime_keys_preserved_in_driver_features_and_derive_pool() -> None:
    """Runtime feature keys stay in driver_features so derived pools and replicas inherit them."""
    config = SqliteConfig(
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


def test_create_connection_returns_a_caller_owned_connection(tmp_path: Path) -> None:
    """Closing the connection handed to a caller must leave the pool working."""
    config = SqliteConfig(connection_config={"database": str(tmp_path / "owned.sqlite")})
    try:
        with config.provide_connection() as pooled:
            standalone = config.create_connection()

            assert standalone is not pooled

            standalone.execute("CREATE TABLE owned (id INTEGER)")
            standalone.close()

            pooled.execute("SELECT 1")
    finally:
        config.close_pool()


def test_default_memory_database_uses_shared_cache() -> None:
    config = SqliteConfig()
    assert "cache=shared" in config.connection_config["database"]
    pool = config.provide_pool()
    try:
        with pool.get_connection() as conn:
            conn.execute("CREATE TABLE shared_probe (id INT)")
            conn.commit()

        results: list[int] = []

        def worker() -> None:
            with pool.get_connection() as conn:
                row = conn.execute("SELECT count(*) FROM shared_probe").fetchone()
                if row:
                    results.append(row[0])

        t = threading.Thread(target=worker)
        t.start()
        t.join()
        assert results == [0]
    finally:
        pool.close()


def test_filter_connection_params_with_hoisted_helper() -> None:
    from sqlspec.adapters.sqlite.core import _filter_connection_params

    raw = {"database": ":memory:", "extra": {}, "pool_min_size": 10, "timeout": 30.0, "isolation_level": None}
    filtered = _filter_connection_params(raw)
    assert filtered == {"database": ":memory:", "timeout": 30.0, "isolation_level": None}


def test_sqlite_wal_read_replica_rejects_writes(tmp_path) -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError

    config = SqliteConfig(connection_config={"database": str(tmp_path / "wal.db")}, replicas=True)
    with config.provide_session() as session:
        session.execute("CREATE TABLE entries (id INTEGER)")
        session.execute("INSERT INTO entries VALUES (1)")
    with config.provide_replica_session() as reader:
        assert reader.select_value("SELECT COUNT(*) FROM entries") == 1
        assert reader.select_value("PRAGMA query_only") == 1
        with pytest.raises(ReadOnlyTransactionError):
            reader.execute("INSERT INTO entries VALUES (2)")
    config.close_pool()


@pytest.mark.parametrize("database", [":memory:", "", "file::memory:?cache=shared", "file:x?mode=memory"])
def test_sqlite_memory_cannot_be_readonly_replica(database: str) -> None:
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError):
        SqliteConfig(connection_config={"database": database}, replicas=True)


def test_provide_session_detaches_driver_on_exit(tmp_path: Path) -> None:
    config = SqliteConfig(connection_config={"database": str(tmp_path / "detach.sqlite")})
    try:
        with config.provide_session() as session:
            assert session.select_value("SELECT 1") == 1
        assert session.connection is _CLOSED_CONNECTION
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            session.execute("SELECT 1")
    finally:
        config.close_pool()


def test_session_context_enter_failure_releases_pool_and_detaches_driver(tmp_path: Path) -> None:
    config = SqliteConfig(connection_config={"database": str(tmp_path / "enter_fail.sqlite")}, replicas=True)
    pool = config.provide_pool()
    captured: list[object] = []

    def fail_prepare(driver: object) -> object:
        captured.append(driver)
        raise RuntimeError("prepare boom")

    try:
        with pool.get_connection() as conn:
            release_events: list[tuple[bool, object]] = []

            def release_connection(released: object, **kwargs: object) -> None:
                release_events.append((released is conn, kwargs.get("exc_type")))

            ctx = SqliteSessionContext(
                acquire_connection=lambda: conn,
                release_connection=release_connection,
                statement_config=StatementConfig(dialect="sqlite"),
                driver_features={},
                prepare_driver=fail_prepare,  # type: ignore[arg-type]
            )
            with pytest.raises(RuntimeError, match="prepare boom"), ctx:
                pytest.fail("prepare failure must abort __enter__")
            assert release_events == [(True, RuntimeError)]
            assert getattr(captured[0], "connection", None) is _CLOSED_CONNECTION

        assert pool.checked_out() == 0
    finally:
        config.close_pool()


def test_sqlite_read_replica_enforces_deferred_transaction_mode(tmp_path: Path) -> None:
    """SQLite read-only replicas default to DEFERRED transactions even when primary uses IMMEDIATE."""
    db_path = tmp_path / "replica_deferred.sqlite"
    primary = SqliteConfig(
        connection_config={"database": str(db_path)},
        driver_features={"default_transaction_mode": "IMMEDIATE"},
        replicas=True,
    )
    try:
        with primary.provide_session() as writer:
            writer.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
            writer.execute("INSERT INTO items (id) VALUES (1)")
            writer.commit()

        with primary.provide_replica_session() as reader, reader.transaction():
            assert reader.driver_features["default_transaction_mode"] == "DEFERRED"
            row = reader.select_one("SELECT id FROM items")
            assert row["id"] == 1
    finally:
        primary.close_pool()

    with pytest.raises(ImproperConfigurationError, match="DEFERRED"):
        SqliteConfig(
            connection_config={"database": str(db_path), "query_only": True},
            driver_features={"default_transaction_mode": "IMMEDIATE"},
        )


def test_sqlite_create_mapped_exception_maps_notadb_and_replica_failover(tmp_path: Path) -> None:
    """SQLITE_NOTADB maps to DatabaseConnectionError and bad replicas fail over to healthy replicas."""

    class _NotADbError(sqlite3.DatabaseError):
        sqlite_errorcode = 26
        sqlite_errorname = "SQLITE_NOTADB"

    assert isinstance(create_mapped_exception(_NotADbError("file is not a database")), DatabaseConnectionError)

    db_path = tmp_path / "healthy.sqlite"
    config = SqliteConfig(
        connection_config={"database": str(db_path)},
        replicas=[
            {"database": str(tmp_path / "missing_dir" / "bad.sqlite"), "query_only": True},
            {"database": str(db_path), "query_only": True},
        ],
    )
    try:
        with config.provide_session() as writer:
            writer.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY)")
            writer.commit()
        with config.provide_replica_connection() as conn:
            assert conn.execute("SELECT COUNT(*) FROM probe").fetchone() == (0,)
        with config.provide_replica_session() as reader:
            assert reader.select_value("SELECT COUNT(*) FROM probe") == 0
    finally:
        config.close_pool()


def test_sqlite_preserves_explicit_uri_false_on_file_prefix_database(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Explicit uri=False prevents file: auto-URI upgrade and read-only URI inference."""
    monkeypatch.chdir(tmp_path)
    db_name = "file:literal.sqlite?mode=ro&cache=shared"
    config = SqliteConfig(connection_config={"database": db_name, "uri": False})
    assert config.connection_config["uri"] is False
    assert build_connection_config({"database": db_name, "uri": False})["uri"] is False
    assert sqlite_core.is_read_only_sqlite_config({"database": db_name, "uri": False}) is False
    assert sqlite_core.is_read_only_sqlite_config({"database": db_name, "extra": {"uri": False}}) is False
    assert sqlite_core.is_read_only_sqlite_config({"database": ":memory:", "extra": {"query_only": True}}) is True
    assert (
        sqlite_core.is_read_only_sqlite_config({
            "database": ":memory:",
            "query_only": False,
            "extra": {"query_only": True},
        })
        is False
    )

    try:
        with config.provide_session() as session:
            session.execute("CREATE TABLE probe (id INTEGER PRIMARY KEY)")
            session.commit()
        assert (tmp_path / db_name).exists()
    finally:
        config.close_pool()


def test_sqlite_render_pragmas_rejects_trailing_newline() -> None:
    """PRAGMA name and string value validation reject trailing newlines."""
    with pytest.raises(ImproperConfigurationError, match="PRAGMA name"):
        sqlite_core.render_pragmas({"busy_timeout\n": 5000})
    with pytest.raises(ImproperConfigurationError, match="PRAGMA value"):
        sqlite_core.render_pragmas({"journal_mode": "WAL\n"})


def test_file_prefix_without_uri_flag_is_filename() -> None:
    config = SqliteConfig(connection_config={"database": "file:x.db"})
    assert "uri" not in config.connection_config


def test_file_prefix_with_uri_flag_kept() -> None:
    config = SqliteConfig(connection_config={"database": "file:x.db", "uri": True})
    assert config.connection_config["uri"] is True


def test_encoded_file_path_stays_inside_directory(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    tenants = tmp_path / "tenants"
    secret = tmp_path / "secret"
    tenants.mkdir()
    secret.mkdir()
    secret_db = secret / "admin.sqlite"
    connection = sqlite3.connect(secret_db)
    connection.execute("CREATE TABLE k (v TEXT)")
    connection.execute("INSERT INTO k VALUES ('CANARY')")
    connection.commit()
    connection.close()
    monkeypatch.chdir(tenants)
    database = "file:" + str(secret_db).replace("/", "%2F") + "?x=.db"
    config = SqliteConfig(connection_config={"database": database})
    try:
        assert "uri" not in config.connection_config
        with config.provide_session() as session:
            tables = session.select("SELECT name FROM sqlite_master WHERE name = 'k'")
        assert tables == []
    finally:
        config.close_pool()


@pytest.mark.parametrize("alias", ["database", "db", "path", "file"])
def test_sqlite_derive_pool_drops_inherited_uri_for_plain_path(tmp_path: Path, alias: str) -> None:
    """Deriving a plain path from an in-memory or URI config drops inherited uri=True."""
    plain_path = str(tmp_path / "derived.sqlite")
    override: dict[str, str] = {alias: plain_path}
    mem_parent = SqliteConfig(connection_config={"database": ":memory:"})
    assert mem_parent.connection_config["uri"] is True
    derived_from_mem = mem_parent.derive_pool(connection_config_overrides=override)
    assert derived_from_mem.connection_config["database"] == plain_path
    assert "uri" not in derived_from_mem.connection_config

    uri_parent = SqliteConfig(connection_config={"database": f"file:{tmp_path / 'src.sqlite'}", "uri": True})
    derived_from_uri = uri_parent.derive_pool(connection_config_overrides=override)
    assert derived_from_uri.connection_config["database"] == plain_path
    assert "uri" not in derived_from_uri.connection_config


def test_sqlite_derive_pool_preserves_uri_for_file_target_or_explicit_flag(tmp_path: Path) -> None:
    """Deriving a file: URI or passing uri=True explicitly keeps uri=True."""
    mem_parent = SqliteConfig(connection_config={"database": ":memory:"})
    uri_target = f"file:{tmp_path / 'uri_derived.sqlite'}?mode=rwc"
    derived_file_uri = mem_parent.derive_pool(path=uri_target)
    assert derived_file_uri.connection_config["database"] == uri_target
    assert derived_file_uri.connection_config["uri"] is True

    plain_path = str(tmp_path / "explicit_uri.sqlite")
    derived_explicit = mem_parent.derive_pool(path=plain_path, uri=True)
    assert derived_explicit.connection_config["database"] == plain_path
    assert derived_explicit.connection_config["uri"] is True
