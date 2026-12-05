"""Unit tests for Pg8000Config, cloud connectors, extension probing, and public exports."""

import ssl
import subprocess
import sys
import textwrap
from typing import Any

import pytest

import sqlspec.adapters.pg8000 as pg8000_pkg
import sqlspec.adapters.pg8000.config as pg8000_config_module
import sqlspec.adapters.pg8000.pool as pg8000_pool_module
from sqlspec.adapters.pg8000 import (
    Pg8000Config,
    Pg8000Connection,
    Pg8000ConnectionParams,
    Pg8000ConnectionPool,
    Pg8000Cursor,
    Pg8000DataDictionary,
    Pg8000Driver,
    Pg8000DriverFeatures,
    Pg8000ExceptionHandler,
    Pg8000PoolParams,
    Pg8000RLSStrategy,
    Pg8000SessionContext,
    Pg8000TenantLease,
    build_connection_config,
    default_statement_config,
)
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    MissingDependencyError,
    OperationalError,
)
from sqlspec.extensions.events import EventRuntimeHints
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, FakePg8000Module, make_pg_database_error

_EXPECTED_EXPORTS: tuple[str, ...] = (
    "Pg8000Config",
    "Pg8000Connection",
    "Pg8000ConnectionParams",
    "Pg8000ConnectionPool",
    "Pg8000Cursor",
    "Pg8000DataDictionary",
    "Pg8000Driver",
    "Pg8000DriverFeatures",
    "Pg8000ExceptionHandler",
    "Pg8000PoolParams",
    "Pg8000RLSStrategy",
    "Pg8000SessionContext",
    "Pg8000TenantLease",
    "build_connection_config",
    "default_statement_config",
)
_VALID_CLOUD_SQL_INSTANCE = "my-proj:us-central1:pg-inst"
_VALID_ALLOYDB_URI = "projects/my-proj/locations/us-central1/clusters/my-cluster/instances/primary"


class _FakeCloudConnector:
    """Fake synchronous Google Cloud connector recording connect and close calls."""

    def __init__(self, outcomes: list[Any] | None = None) -> None:
        self.connect_calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
        self.close_calls: int = 0
        self._outcomes: list[Any] = list(outcomes) if outcomes is not None else []

    def connect(self, *args: Any, **kwargs: Any) -> FakePg8000Connection:
        self.connect_calls.append((args, dict(kwargs)))
        if self._outcomes:
            outcome = self._outcomes.pop(0)
            if isinstance(outcome, BaseException):
                raise outcome
            return outcome  # type: ignore[no-any-return]
        return FakePg8000Connection(connect_kwargs=kwargs)

    def close(self) -> None:
        self.close_calls += 1


def test_public_exports_and_config_capabilities() -> None:
    """Package root exports all 15 expected symbols and Pg8000Config exposes PostgreSQL capabilities."""
    assert pg8000_pkg.__all__ == _EXPECTED_EXPORTS
    assert tuple(sorted(pg8000_pkg.__all__, key=lambda name: (name[0].islower(), name))) == _EXPECTED_EXPORTS
    for name in _EXPECTED_EXPORTS:
        assert hasattr(pg8000_pkg, name)

    assert Pg8000Config.adapter_name == "pg8000"
    assert Pg8000Config.driver_type is Pg8000Driver
    assert Pg8000Config.connection_type is Pg8000Connection
    assert Pg8000Config.supports_tenant_strategy is True
    assert Pg8000Config.tenant_strategy_shorthands == frozenset({"default", "rls"})
    assert Pg8000Config.tenant_strategy_type is Pg8000RLSStrategy
    assert Pg8000Config.tenant_lease_type is Pg8000TenantLease
    assert Pg8000Config.supports_transactional_ddl is True
    assert Pg8000Config.supports_migration_schemas is True
    assert Pg8000Config.supports_native_arrow_export is True
    assert Pg8000Config.supports_native_arrow_import is False
    assert Pg8000Config.supports_native_parquet_export is False
    assert Pg8000Config.supports_native_parquet_import is False
    assert Pg8000Config.supports_native_row_streaming is True
    assert Pg8000Config.type_coercion_capabilities == TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="native"
    )
    assert build_connection_config is pg8000_pkg.build_connection_config
    assert default_statement_config is pg8000_pkg.default_statement_config

    config = Pg8000Config()
    hints = config.get_event_runtime_hints()
    assert hints == EventRuntimeHints(poll_interval=0.5, select_for_update=True, skip_locked=True)

    namespace = config.get_signature_namespace()
    for expected_key, expected_obj in (
        ("Pg8000Config", Pg8000Config),
        ("Pg8000Connection", Pg8000Connection),
        ("Pg8000ConnectionParams", Pg8000ConnectionParams),
        ("Pg8000ConnectionPool", Pg8000ConnectionPool),
        ("Pg8000Cursor", Pg8000Cursor),
        ("Pg8000DataDictionary", Pg8000DataDictionary),
        ("Pg8000Driver", Pg8000Driver),
        ("Pg8000DriverFeatures", Pg8000DriverFeatures),
        ("Pg8000ExceptionHandler", Pg8000ExceptionHandler),
        ("Pg8000PoolParams", Pg8000PoolParams),
        ("Pg8000RLSStrategy", Pg8000RLSStrategy),
        ("Pg8000SessionContext", Pg8000SessionContext),
        ("Pg8000TenantLease", Pg8000TenantLease),
    ):
        assert namespace[expected_key] is expected_obj


def test_import_pg8000_package_keeps_connectors_and_siblings_lazy() -> None:
    """Importing sqlspec.adapters.pg8000 does not load optional cloud connectors or sibling adapters."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(
                """
                import importlib.abc
                import sys

                BLOCKED = (
                    "google.cloud.sql.connector",
                    "google.cloud.alloydb.connector",
                    "sqlspec.adapters.psycopg",
                    "sqlspec.adapters.asyncpg",
                    "sqlspec.adapters.psqlpy",
                )

                class _Blocker(importlib.abc.MetaPathFinder):
                    def find_spec(self, fullname, path=None, target=None):
                        if any(fullname == prefix or fullname.startswith(prefix + ".") for prefix in BLOCKED):
                            raise ModuleNotFoundError(fullname)
                        return None

                sys.meta_path.insert(0, _Blocker())
                import sqlspec.adapters.pg8000 as pkg

                assert len(pkg.__all__) == 15
                for prefix in BLOCKED:
                    assert prefix not in sys.modules
                """
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize(
    ("features", "match"),
    [
        pytest.param({"connector_retry_count": -1}, "connector_retry_count", id="negative-retry-count"),
        pytest.param({"connector_retry_count": True}, "connector_retry_count", id="bool-retry-count"),
        pytest.param({"connector_retry_count": "2"}, "connector_retry_count", id="str-retry-count"),
        pytest.param({"connector_retry_delay": -0.1}, "connector_retry_delay", id="negative-delay"),
        pytest.param({"connector_retry_delay": float("nan")}, "connector_retry_delay", id="nan-delay"),
        pytest.param({"connector_retry_delay": True}, "connector_retry_delay", id="bool-delay"),
        pytest.param({"connector_retry_max_delay": float("inf")}, "connector_retry_max_delay", id="inf-max-delay"),
        pytest.param(
            {"connector_retry_delay": 2.0, "connector_retry_max_delay": 1.0},
            "connector_retry_max_delay must be greater than or equal",
            id="max-less-than-delay",
        ),
        pytest.param(
            {"enable_cloud_sql": True, "enable_alloydb": True},
            "Cannot enable both Cloud SQL and AlloyDB",
            id="mutually-exclusive-connectors",
        ),
    ],
)
def test_connector_validation_rejects_invalid_retry_and_mutual_exclusion(features: dict[str, Any], match: str) -> None:
    """Pg8000Config rejects invalid retry parameters and simultaneous Cloud SQL + AlloyDB."""
    with pytest.raises(ImproperConfigurationError, match=match):
        Pg8000Config(driver_features=features)


def test_cloud_sql_missing_dependency_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enabling Cloud SQL without cloud-sql-python-connector raises MissingDependencyError."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", False)

    with pytest.raises(MissingDependencyError, match=r"cloud-sql-python-connector\[pg8000\]"):
        Pg8000Config(driver_features={"enable_cloud_sql": True, "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE})


@pytest.mark.parametrize(
    "bad_instance", [None, "", "a:b", ":region:instance", "project::instance", "project:region: ", "a:b:c:d"]
)
def test_cloud_sql_malformed_instance_raises(monkeypatch: pytest.MonkeyPatch, bad_instance: str | None) -> None:
    """Enabling Cloud SQL with missing or malformed project:region:instance raises ImproperConfigurationError."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    features: dict[str, Any] = {"enable_cloud_sql": True}
    if bad_instance is not None:
        features["cloud_sql_instance"] = bad_instance

    with pytest.raises(ImproperConfigurationError, match="project:region:instance"):
        Pg8000Config(driver_features=features)


def test_cloud_sql_rejects_concurrent_connection_creator(monkeypatch: pytest.MonkeyPatch) -> None:
    """Combining enable_cloud_sql=True with connection_creator raises ImproperConfigurationError."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)

    with pytest.raises(ImproperConfigurationError, match="connection_creator"):
        Pg8000Config(
            connection_config={"connection_creator": FakePg8000Connection},  # type: ignore[typeddict-item]
            driver_features={"enable_cloud_sql": True, "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE},
        )


def test_cloud_sql_connector_strips_transport_keys_retries_and_closes(monkeypatch: pytest.MonkeyPatch) -> None:
    """Cloud SQL connector strips direct transport keys, retries transient failures, refreshes tokens, and closes."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    conn = FakePg8000Connection()
    fake_connector = _FakeCloudConnector(outcomes=[TimeoutError("transient blip"), conn])
    monkeypatch.setattr(pg8000_config_module, "CloudSqlConnector", lambda: fake_connector)

    sleep_delays: list[float] = []
    monkeypatch.setattr(pg8000_config_module.time, "sleep", sleep_delays.append)

    tokens = iter(["test-token-placeholder"])
    config = Pg8000Config(
        connection_config={
            "host": "10.0.0.1",
            "port": 5432,
            "unix_sock": "/tmp/pg.sock",
            "ssl_context": ssl.create_default_context(),
            "sock": object(),
            "source_address": ("127.0.0.1", 0),
            "user": "app_user",
            "password": "static-password",
            "database": "app_db",
            "application_name": "sqlspec-test",
            "timeout": 12.0,
            "auth_token_provider": lambda: next(tokens),
        },
        driver_features={
            "enable_cloud_sql": True,
            "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE,
            "cloud_sql_enable_iam_auth": False,
            "cloud_sql_ip_type": "PSC",
            "connector_retry_count": 2,
            "connector_retry_delay": 0.1,
            "connector_retry_max_delay": 0.5,
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with config.provide_connection() as acquired:
        assert acquired is conn

    assert len(fake_connector.connect_calls) == 2
    assert len(sleep_delays) == 1
    assert sleep_delays[0] > 0.0

    args, kwargs = fake_connector.connect_calls[0]
    assert args == (_VALID_CLOUD_SQL_INSTANCE, "pg8000")
    assert kwargs["enable_iam_auth"] is False
    assert kwargs["ip_type"] == "PSC"
    assert kwargs["user"] == "app_user"
    assert kwargs["password"] == "test-token-placeholder"
    assert kwargs["db"] == "app_db"
    assert kwargs["application_name"] == "sqlspec-test"
    assert kwargs["timeout"] == 12.0
    for forbidden in ("host", "port", "unix_sock", "ssl_context", "sock", "source_address", "autocommit"):
        assert forbidden not in kwargs

    config.close_pool()
    assert fake_connector.close_calls == 1
    assert config._cloud_sql_connector is None


def test_cloud_sql_iam_auth_skips_token_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    """When cloud_sql_enable_iam_auth is True, auth_token_provider is not invoked."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    conn = FakePg8000Connection()
    fake_connector = _FakeCloudConnector(outcomes=[conn])
    monkeypatch.setattr(pg8000_config_module, "CloudSqlConnector", lambda: fake_connector)

    token_calls = 0

    def _token_provider() -> str:
        nonlocal token_calls
        token_calls += 1
        return "test-token-placeholder"

    config = Pg8000Config(
        connection_config={"user": "iam@proj.iam", "database": "app_db", "auth_token_provider": _token_provider},
        driver_features={
            "enable_cloud_sql": True,
            "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE,
            "cloud_sql_enable_iam_auth": True,
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with config.provide_connection() as acquired:
        assert acquired is conn

    assert token_calls == 0
    _, kwargs = fake_connector.connect_calls[0]
    assert kwargs["enable_iam_auth"] is True
    assert "password" not in kwargs
    config.close_pool()


def test_cloud_sql_closes_connector_on_pool_init_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool initialization failure closes and clears the Cloud SQL connector."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    fake_connector = _FakeCloudConnector()
    monkeypatch.setattr(pg8000_config_module, "CloudSqlConnector", lambda: fake_connector)

    config = Pg8000Config(
        connection_config={"max_size": 0},
        driver_features={"enable_cloud_sql": True, "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE},
    )

    with pytest.raises(ImproperConfigurationError, match="max_size"):
        config.create_pool()

    assert fake_connector.close_calls == 1
    assert config._cloud_sql_connector is None


def test_alloydb_missing_dependency_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    """Enabling AlloyDB without google-cloud-alloydb-connector raises MissingDependencyError."""
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", False)

    with pytest.raises(MissingDependencyError, match="google-cloud-alloydb-connector"):
        Pg8000Config(driver_features={"enable_alloydb": True, "alloydb_instance_uri": _VALID_ALLOYDB_URI})


@pytest.mark.parametrize(
    "bad_uri",
    [
        None,
        "",
        "projects/p/locations/r",
        "wrong/p/locations/r/clusters/c/instances/i",
        "projects/p/region/r/clusters/c/instances/i",
        "projects/ /locations/r/clusters/c/instances/i",
        "projects/p/locations/r/clusters/c/instances/i/extra",
    ],
)
def test_alloydb_malformed_instance_uri_raises(monkeypatch: pytest.MonkeyPatch, bad_uri: str | None) -> None:
    """Enabling AlloyDB with missing or malformed resource URI raises ImproperConfigurationError."""
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", True)
    features: dict[str, Any] = {"enable_alloydb": True}
    if bad_uri is not None:
        features["alloydb_instance_uri"] = bad_uri

    with pytest.raises(ImproperConfigurationError, match=r"AlloyDB|alloydb_instance_uri"):
        Pg8000Config(driver_features=features)


def test_alloydb_rejects_concurrent_connection_creator(monkeypatch: pytest.MonkeyPatch) -> None:
    """Combining enable_alloydb=True with connection_creator raises ImproperConfigurationError."""
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", True)

    with pytest.raises(ImproperConfigurationError, match="connection_creator"):
        Pg8000Config(
            connection_config={"connection_creator": FakePg8000Connection},  # type: ignore[typeddict-item]
            driver_features={"enable_alloydb": True, "alloydb_instance_uri": _VALID_ALLOYDB_URI},
        )


def test_alloydb_connector_dispatch_retry_token_refresh_and_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """AlloyDB connector calls Connector.connect(uri, 'pg8000', ...), retries, refreshes tokens, and closes."""
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", True)
    conn = FakePg8000Connection()
    fake_connector = _FakeCloudConnector(outcomes=[ConnectionError("temporary outage"), conn])
    monkeypatch.setattr(pg8000_config_module, "_create_alloydb_connector", lambda: fake_connector)

    sleep_delays: list[float] = []
    monkeypatch.setattr(pg8000_config_module.time, "sleep", sleep_delays.append)

    config = Pg8000Config(
        connection_config={
            "host": "10.0.0.2",
            "port": 5432,
            "ssl_context": ssl.create_default_context(),
            "user": "alloy_user",
            "database": "analytics",
            "application_name": "alloy-app",
            "auth_token_provider": lambda: "test-token-placeholder",
        },
        driver_features={
            "enable_alloydb": True,
            "alloydb_instance_uri": _VALID_ALLOYDB_URI,
            "alloydb_ip_type": "PUBLIC",
            "enable_alloydb_iam_auth": False,
            "connector_retry_count": 2,
            "connector_retry_delay": 0.05,
            "connector_retry_max_delay": 0.2,
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with config.provide_connection() as acquired:
        assert acquired is conn

    assert len(fake_connector.connect_calls) == 2
    assert len(sleep_delays) == 1
    args, kwargs = fake_connector.connect_calls[0]
    assert args == (_VALID_ALLOYDB_URI, "pg8000")
    assert kwargs["enable_iam_auth"] is False
    assert kwargs["ip_type"] == "PUBLIC"
    assert kwargs["user"] == "alloy_user"
    assert kwargs["password"] == "test-token-placeholder"
    assert kwargs["db"] == "analytics"
    assert kwargs["application_name"] == "alloy-app"
    for forbidden in ("host", "port", "ssl_context", "autocommit"):
        assert forbidden not in kwargs

    config.close_pool()
    assert fake_connector.close_calls == 1
    assert config._alloydb_connector is None


def test_alloydb_closes_connector_on_pool_init_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool initialization failure closes and clears the AlloyDB connector."""
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", True)
    fake_connector = _FakeCloudConnector()
    monkeypatch.setattr(pg8000_config_module, "_create_alloydb_connector", lambda: fake_connector)

    config = Pg8000Config(
        connection_config={"max_size": 0},
        driver_features={"enable_alloydb": True, "alloydb_instance_uri": _VALID_ALLOYDB_URI},
    )

    with pytest.raises(ImproperConfigurationError, match="max_size"):
        config.create_pool()

    assert fake_connector.close_calls == 1
    assert config._alloydb_connector is None


@pytest.mark.parametrize(
    ("enable_columnar", "pooler_mode", "expect_columnar_set"),
    [
        pytest.param(True, "session", True, id="enabled-session-mode"),
        pytest.param(True, "auto", True, id="enabled-auto-mode"),
        pytest.param(True, "transaction", False, id="enabled-transaction-pooler-skipped"),
        pytest.param(True, "statement", False, id="enabled-statement-pooler-skipped"),
        pytest.param(False, "session", False, id="disabled-session-mode"),
    ],
)
def test_alloydb_columnar_engine_session_setting(
    enable_columnar: bool, pooler_mode: str, expect_columnar_set: bool
) -> None:
    """AlloyDB columnar setting executes SET google_columnar_engine.enable_columnar_scan = 'on' outside transaction pooler mode."""
    conn = FakePg8000Connection()
    config = Pg8000Config(
        connection_config={"connection_creator": lambda: conn},  # type: ignore[typeddict-item]
        driver_features={
            "enable_alloydb_columnar": enable_columnar,
            "pooler_mode": pooler_mode,  # type: ignore[typeddict-item]
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with config.provide_connection():
        pass

    executed_sql = [sql for sql, _, _ in conn.executed]
    if expect_columnar_set:
        assert "SET google_columnar_engine.enable_columnar_scan = 'on'" in executed_sql
        assert conn.commit_calls == 1
        assert conn._in_transaction is False
    else:
        assert "SET google_columnar_engine.enable_columnar_scan = 'on'" not in executed_sql


@pytest.mark.parametrize(
    ("detected_rows", "expected_dialect", "expect_pgvector_reg", "expect_textsearch"),
    [
        pytest.param([], "postgres", False, False, id="no-extensions"),
        pytest.param([("vector",)], "pgvector", True, False, id="vector-only"),
        pytest.param([("pg_textsearch",)], "pg_textsearch", False, True, id="textsearch-only"),
        pytest.param([("pg_search",)], "paradedb", False, False, id="paradedb-only"),
        pytest.param([("vector",), ("pg_textsearch",)], "pg_textsearch", True, True, id="textsearch-over-vector"),
        pytest.param(
            [("vector",), ("pg_search",), ("pg_textsearch",)], "paradedb", True, True, id="paradedb-highest-precedence"
        ),
    ],
)
def test_extension_probing_promotes_dialect_once_and_registers_pgvector(
    monkeypatch: pytest.MonkeyPatch,
    detected_rows: list[tuple[str]],
    expected_dialect: str,
    expect_pgvector_reg: bool,
    expect_textsearch: bool,
) -> None:
    """Lazy pg_extension probe runs once under lock, rolls back, promotes dialect, and registers pgvector."""
    pgvector_calls: list[Any] = []
    monkeypatch.setattr(pg8000_config_module, "register_pgvector", pgvector_calls.append)

    created_conns: list[FakePg8000Connection] = []

    def _creator() -> FakePg8000Connection:
        conn = FakePg8000Connection()
        conn.queue_result(rows=detected_rows, columns=[("extname", 19)])
        created_conns.append(conn)
        return conn

    config = Pg8000Config(
        connection_config={"connection_creator": _creator},  # type: ignore[typeddict-item]
        driver_features={"enable_pgvector": True, "enable_paradedb": True, "enable_pg_textsearch": True},
    )

    with config.provide_session() as first_session:
        assert first_session.statement_config.dialect == expected_dialect
    assert config.statement_config.dialect == expected_dialect
    assert config.pg_textsearch_available is expect_textsearch

    standalone = config.create_connection()
    standalone.close()

    probe_queries_first = [sql for sql, _, _ in created_conns[0].executed if "pg_extension" in sql]
    probe_queries_second = [sql for sql, _, _ in created_conns[1].executed if "pg_extension" in sql]
    assert len(probe_queries_first) == 1
    assert len(probe_queries_second) == 0
    assert created_conns[0].rollback_calls >= 1

    if expect_pgvector_reg:
        assert len(pgvector_calls) == 2
    else:
        assert len(pgvector_calls) == 0

    if expect_textsearch:
        config._ensure_pg_textsearch_available()
    else:
        with pytest.raises(ImproperConfigurationError, match="pg_textsearch"):
            config._ensure_pg_textsearch_available()


def test_extension_probe_error_rolls_back_and_chains_cause() -> None:
    """Failed pg_extension probe rolls back transaction and preserves probe error on _ensure_pg_textsearch_available."""
    probe_error = RuntimeError("pg_extension inaccessible")
    conn = FakePg8000Connection()
    conn.queue_error(probe_error)

    config = Pg8000Config(
        connection_config={"connection_creator": lambda: conn},  # type: ignore[typeddict-item]
        driver_features={"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": True},
    )

    with config.provide_connection():
        pass

    assert conn.rollback_calls >= 1
    assert config.pg_textsearch_available is False
    with pytest.raises(ImproperConfigurationError, match="pg_textsearch") as exc_info:
        config._ensure_pg_textsearch_available()
    assert exc_info.value.__cause__ is probe_error


def test_configure_connection_registers_codecs_read_only_and_user_hook() -> None:
    """Connection initializer registers JSON codecs, sets read-only mode for replicas, and runs user hook."""
    hook_calls: list[Any] = []
    conn = FakePg8000Connection()

    def custom_serializer(value: Any) -> str:
        return f"json:{value}"

    def custom_deserializer(value: str) -> Any:
        return f"deser:{value}"

    config = Pg8000Config(
        connection_config={"connection_creator": lambda: conn},  # type: ignore[typeddict-item]
        driver_features={
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
            "json_serializer": custom_serializer,
            "json_deserializer": custom_deserializer,
            "on_connection_create": hook_calls.append,
        },
        is_replica=True,
    )

    with config.provide_connection():
        pass

    assert conn.pg_types[114] is custom_deserializer
    assert conn.pg_types[3802] is custom_deserializer
    assert conn.py_types[dict] is custom_serializer
    assert any("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY" in sql for sql, _, _ in conn.executed)
    assert hook_calls == [conn]
    assert conn.commit_calls == 2


def test_user_connection_hook_error_rolls_back_and_closes_connection() -> None:
    """Exception in on_connection_create rolls back the transaction and closes the raw connection."""
    conn = FakePg8000Connection()

    def _failing_hook(_connection: Any) -> None:
        msg = "hook boom"
        raise ValueError(msg)

    config = Pg8000Config(
        connection_config={"connection_creator": lambda: conn},  # type: ignore[typeddict-item]
        driver_features={
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
            "on_connection_create": _failing_hook,
        },
    )

    with pytest.raises(ValueError, match="hook boom"):
        config.create_connection()

    assert conn.rollback_calls == 1
    assert conn.closed is True


def test_tenant_guard_and_pooler_mode_enforcement() -> None:
    """Tenant strategy blocks create_connection(), requires session pooler mode, and rejects tenant+bypass conflict."""
    with pytest.raises(ImproperConfigurationError, match="pooler_mode='session'"):
        Pg8000Config(driver_features={"tenant_strategy": "rls", "pooler_mode": "transaction"})

    config = Pg8000Config(driver_features={"tenant_strategy": "rls"})
    assert config.driver_features["pooler_mode"] == "session"

    with pytest.raises(ImproperConfigurationError, match="provide_connection\\(\\) or provide_session\\(\\)"):
        config.create_connection()

    with pytest.raises(ImproperConfigurationError, match="bypass_tenant=True"):
        config.provide_session(tenant="tenant-1", bypass_tenant=True)


@pytest.mark.parametrize(
    ("direct_dsn", "expected_host", "expected_port", "expected_database", "expected_user"),
    [
        pytest.param(
            "postgresql://direct_u:test-token-placeholder@direct.internal:5433/direct_db",
            "direct.internal",
            5433,
            "direct_db",
            "direct_u",
            id="string-direct-dsn",
        ),
        pytest.param(
            {"host": "direct-map.internal", "port": 5434, "database": "map_db"},
            "direct-map.internal",
            5434,
            "map_db",
            "pool_user",
            id="mapping-direct-dsn",
        ),
    ],
)
def test_derive_direct_config_switches_to_session_mode_and_preserves_hook(
    direct_dsn: str | dict[str, Any], expected_host: str, expected_port: int, expected_database: str, expected_user: str
) -> None:
    """derive_direct_config targets direct_dsn in session mode, clears direct_dsn, and keeps on_connection_create."""

    def hook(_conn: Any) -> None:
        return None

    config = Pg8000Config(
        connection_config={
            "host": "pooler.internal",
            "port": 6432,
            "user": "pool_user",
            "database": "pool_db",
            "timeout": 15.0,
        },
        driver_features={"pooler_mode": "transaction", "direct_dsn": direct_dsn, "on_connection_create": hook},
    )

    derived = config.derive_direct_config()
    assert derived is not config
    assert derived.connection_config["host"] == expected_host
    assert derived.connection_config["port"] == expected_port
    assert derived.connection_config["database"] == expected_database
    assert derived.connection_config["user"] == expected_user
    assert derived.connection_config["timeout"] == 15.0
    assert derived.driver_features["pooler_mode"] == "session"
    assert derived.driver_features["direct_dsn"] is None
    assert derived._user_connection_hook is hook

    assert derived.derive_direct_config() is derived


@pytest.mark.parametrize(
    ("connector_flag", "extra_features"),
    [
        pytest.param("enable_cloud_sql", {"cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE}, id="cloud-sql"),
        pytest.param("enable_alloydb", {"alloydb_instance_uri": _VALID_ALLOYDB_URI}, id="alloydb"),
    ],
)
def test_derive_direct_config_disables_cloud_connectors_and_preserves_tenant_key(
    monkeypatch: pytest.MonkeyPatch, connector_flag: str, extra_features: dict[str, Any]
) -> None:
    """derive_direct_config disables Cloud SQL/AlloyDB connectors and preserves _tenant_key."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", True)

    config = Pg8000Config(
        connection_config={"host": "pooler.internal", "database": "pool_db"},
        driver_features={
            connector_flag: True,
            **extra_features,
            "tenant_strategy": "rls",
            "direct_dsn": "postgresql://direct_u:test-token-placeholder@direct.internal:5432/direct_db",
        },
    )

    derived = config.derive_direct_config()
    assert derived.driver_features["enable_cloud_sql"] is False
    assert derived.driver_features["enable_alloydb"] is False
    assert derived._tenant_key is config._tenant_key


def test_alloydb_iam_auth_skips_token_provider_and_static_password(monkeypatch: pytest.MonkeyPatch) -> None:
    """When enable_alloydb_iam_auth is True, neither auth_token_provider nor static password is sent."""
    monkeypatch.setattr(pg8000_config_module, "ALLOYDB_CONNECTOR_INSTALLED", True)
    conn = FakePg8000Connection()
    fake_connector = _FakeCloudConnector(outcomes=[conn])
    monkeypatch.setattr(pg8000_config_module, "_create_alloydb_connector", lambda: fake_connector)

    token_calls = 0

    def _token_provider() -> str:
        nonlocal token_calls
        token_calls += 1
        return "test-token-placeholder"

    config = Pg8000Config(
        connection_config={
            "user": "iam@proj.iam",
            "password": "static-password",
            "database": "analytics",
            "auth_token_provider": _token_provider,
        },
        driver_features={
            "enable_alloydb": True,
            "alloydb_instance_uri": _VALID_ALLOYDB_URI,
            "enable_alloydb_iam_auth": True,
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with config.provide_connection() as acquired:
        assert acquired is conn

    assert token_calls == 0
    _, kwargs = fake_connector.connect_calls[0]
    assert kwargs["enable_iam_auth"] is True
    assert "password" not in kwargs
    config.close_pool()


def test_cloud_sql_iam_auth_skips_static_password(monkeypatch: pytest.MonkeyPatch) -> None:
    """When cloud_sql_enable_iam_auth is True, static password is omitted even without auth_token_provider."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    conn = FakePg8000Connection()
    fake_connector = _FakeCloudConnector(outcomes=[conn])
    monkeypatch.setattr(pg8000_config_module, "CloudSqlConnector", lambda: fake_connector)

    config = Pg8000Config(
        connection_config={"user": "iam@proj.iam", "password": "static-password", "database": "app_db"},
        driver_features={
            "enable_cloud_sql": True,
            "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE,
            "cloud_sql_enable_iam_auth": True,
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with config.provide_connection() as acquired:
        assert acquired is conn

    _, kwargs = fake_connector.connect_calls[0]
    assert kwargs["enable_iam_auth"] is True
    assert "password" not in kwargs
    config.close_pool()


@pytest.mark.parametrize(
    ("retry_count", "outcomes", "expected_exc", "expected_attempts", "expected_sleeps"),
    [
        pytest.param(
            2,
            [TimeoutError("blip 1"), TimeoutError("blip 2"), TimeoutError("blip 3")],
            TimeoutError,
            3,
            2,
            id="transient-retry-exhaustion",
        ),
        pytest.param(
            3,
            [ValueError("bad instance config"), TimeoutError("never reached")],
            ValueError,
            1,
            0,
            id="permanent-error-fail-fast",
        ),
        pytest.param(
            0, [TimeoutError("blip"), FakePg8000Connection()], TimeoutError, 1, 0, id="zero-retries-disables-retry"
        ),
    ],
)
def test_connector_retry_policies(
    monkeypatch: pytest.MonkeyPatch,
    retry_count: int,
    outcomes: list[Any],
    expected_exc: type[BaseException],
    expected_attempts: int,
    expected_sleeps: int,
) -> None:
    """Connector retries exhaust on transient errors, fail fast on permanent errors, and respect retry_count=0."""
    monkeypatch.setattr(pg8000_config_module, "CLOUD_SQL_CONNECTOR_INSTALLED", True)
    fake_connector = _FakeCloudConnector(outcomes=outcomes)
    monkeypatch.setattr(pg8000_config_module, "CloudSqlConnector", lambda: fake_connector)

    sleep_delays: list[float] = []
    monkeypatch.setattr(pg8000_config_module.time, "sleep", sleep_delays.append)

    config = Pg8000Config(
        connection_config={"user": "app_user", "database": "app_db"},
        driver_features={
            "enable_cloud_sql": True,
            "cloud_sql_instance": _VALID_CLOUD_SQL_INSTANCE,
            "connector_retry_count": retry_count,
            "connector_retry_delay": 0.05,
            "connector_retry_max_delay": 0.2,
            "enable_pgvector": False,
            "enable_paradedb": False,
            "enable_pg_textsearch": False,
        },
    )

    with pytest.raises(expected_exc), config.provide_connection():
        pass

    assert len(fake_connector.connect_calls) == expected_attempts
    assert len(sleep_delays) == expected_sleeps
    config.close_pool()


def test_session_end_to_end_with_fake_connection_and_driver_cleanup(monkeypatch: pytest.MonkeyPatch) -> None:
    """provide_session executes queries through pool -> driver and marks driver closed on exit."""
    fake_module = FakePg8000Module()
    monkeypatch.setattr(pg8000_pool_module, "pg8000_dbapi", fake_module)

    def _connect(**kwargs: Any) -> FakePg8000Connection:
        conn = FakePg8000Connection(connect_kwargs=kwargs)
        conn.queue_result(rows=[(1,)], columns=[("val", 23)])
        return conn

    fake_module.connect_factory = _connect

    config = Pg8000Config(
        connection_config={"host": "db.internal", "database": "app"},
        driver_features={"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": False},
    )

    with config.provide_session() as session:
        assert isinstance(session, Pg8000Driver)
        value = session.select_value("SELECT 1")
        assert value == 1
        assert config.provide_pool().checked_out() == 1

    assert config.provide_pool().checked_out() == 0
    with pytest.raises(ImproperConfigurationError, match="closed"):
        session.select_value("SELECT 1")

    config.close_pool()


def test_connection_and_session_map_pg8000_errors() -> None:
    """Connection context, session handler, and create_connection map pg8000 errors to SQLSpec errors."""
    pg_error = make_pg_database_error("08006", "connection failure")

    def _failing_creator() -> FakePg8000Connection:
        raise pg_error

    config = Pg8000Config(
        connection_config={"connection_creator": _failing_creator},  # type: ignore[typeddict-item]
        driver_features={"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": False},
    )

    with pytest.raises(DatabaseConnectionError) as conn_exc:
        config.create_connection()
    assert conn_exc.value.__cause__ is pg_error

    with pytest.raises(DatabaseConnectionError) as ctx_exc:
        with config.provide_connection():
            pass
    assert ctx_exc.value.__cause__ is pg_error

    with pytest.raises(DatabaseConnectionError) as sess_exc:
        with config.provide_session():
            pass
    assert sess_exc.value.__cause__ is pg_error


def test_replica_shorthand_sets_read_only_and_endpoint() -> None:
    """Replica shorthand overrides build read-only derived pg8000 configurations."""
    config = Pg8000Config(
        connection_config={"host": "primary.internal", "database": "app", "user": "writer"},
        replicas=["replica1.internal"],
        driver_features={"enable_pgvector": False, "enable_paradedb": False, "enable_pg_textsearch": False},
    )

    replica_group = config.replica_groups["default"]
    replica_cfg = replica_group.configs[0]
    assert isinstance(replica_cfg, Pg8000Config)
    assert replica_cfg.connection_config["host"] == "replica1.internal"
    assert replica_cfg.connection_config["database"] == "app"
    assert replica_cfg._read_only is True


def test_raise_mapped_connection_error_passes_through_sqlspec_and_maps_operational() -> None:
    """_raise_mapped_connection_error leaves SQLSpecError intact and maps pg8000 operational errors."""
    existing = ImproperConfigurationError("already mapped")
    pg8000_config_module._raise_mapped_connection_error(existing)

    op_error = make_pg_database_error("53300", "too many connections")
    with pytest.raises(OperationalError) as exc_info:
        pg8000_config_module._raise_mapped_connection_error(op_error)
    assert exc_info.value.__cause__ is op_error
