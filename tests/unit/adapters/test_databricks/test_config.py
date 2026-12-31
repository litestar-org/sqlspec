"""Unit tests for DatabricksConfig, TypedDicts, replicas, and package exports."""

import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from sqlspec.adapters.databricks import (
    DatabricksCatalogSchemaStrategy,
    DatabricksConfig,
    DatabricksConnection,
    DatabricksConnectionParams,
    DatabricksConnectionPool,
    DatabricksCursor,
    DatabricksDriver,
    DatabricksDriverFeatures,
    DatabricksExceptionHandler,
    DatabricksOutputConverter,
    DatabricksPoolConnectionContext,
    DatabricksPoolParams,
    DatabricksRawCursor,
    DatabricksSessionContext,
    DatabricksSyncDataDictionary,
    DatabricksSyncMigrationTracker,
)
from sqlspec.adapters.databricks.core import normalize_connection_params
from sqlspec.adapters.databricks.pool import _resolve_ignore_transactions
from sqlspec.adapters.databricks.tenant import DatabricksTenantLease, _resolve_lease_ignore_transactions
from sqlspec.core import ParameterStyle
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError, PermissionDeniedError
from sqlspec.extensions.events import EventRuntimeHints
from tests.unit.adapters.test_databricks.conftest import DatabricksConnectionFake, ServerOperationError


def test_parameterless_config_defaults_and_capabilities() -> None:
    """DatabricksConfig constructs with no arguments and exposes Chapter 2 capability flags."""
    config = DatabricksConfig()

    assert config.adapter_name == "databricks"
    assert config.connection_type is DatabricksConnection
    assert config.driver_type is DatabricksDriver
    assert config.migration_tracker_type is DatabricksSyncMigrationTracker
    assert config.supports_tenant_strategy is True
    assert config.tenant_strategy_shorthands == frozenset({"default", "catalog_schema"})
    assert config.tenant_strategy_type is DatabricksCatalogSchemaStrategy
    assert config.tenant_lease_type is DatabricksTenantLease
    assert config.supports_transactions is False
    assert config.supports_transactional_ddl is False
    assert config.supports_migration_schemas is True
    assert config.supports_native_arrow_export is True
    assert config.supports_native_arrow_import is True
    assert config.supports_arrow_streaming is True
    assert config.supports_native_parquet_export is True
    assert config.supports_native_parquet_import is True
    assert config.storage_partition_strategies == ("fixed", "rows_per_chunk")
    assert config.type_coercion_capabilities == TypeCoercionCapabilities(
        datetime_binding="native", timestamp_precision="microsecond", json_columns_decoded=True, uuid_binding="text"
    )
    assert config.statement_config.dialect == "databricks"
    assert config.statement_config.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK
    assert config.driver_features["enable_lowercase_column_names"] is True
    assert config.driver_features["enable_json_deserialization"] is True
    assert config.driver_features["enable_query_tag_correlation"] is False
    assert config.driver_features["enable_volume_staging"] is False
    assert config.driver_features["staging_volume_path"] is None
    assert config.driver_features["stage_parquet_threshold_rows"] == 1000
    assert config.driver_features["enable_events"] is True
    assert config.driver_features["events_backend"] == "poll_queue"


@pytest.mark.parametrize(
    ("connection_config", "expected_style"),
    [
        (None, ParameterStyle.QMARK),
        ({"paramstyle": "qmark"}, ParameterStyle.QMARK),
        ({"paramstyle": "named"}, ParameterStyle.NAMED_COLON),
        ({"dsn": "databricks://workspace.example.com?paramstyle=named"}, ParameterStyle.NAMED_COLON),
        ({"extra": {"paramstyle": "named"}}, ParameterStyle.NAMED_COLON),
    ],
)
def test_config_resolves_paramstyle(connection_config: dict[str, Any] | None, expected_style: ParameterStyle) -> None:
    """DatabricksConfig configures statement parameter style from explicit config, DSN, or extra."""
    config = DatabricksConfig(connection_config=connection_config)
    assert config.statement_config.parameter_config.default_execution_parameter_style == expected_style


@pytest.mark.parametrize(
    ("connection_config", "driver_features"),
    [
        ({"credentials_provider": "not-callable"}, None),
        ({"extra": {"credentials_provider": 123}}, None),
        ({"auth_type": "unsupported"}, None),
        ({"paramstyle": "pyformat"}, None),
        ({"dsn": "https://workspace.example.com"}, None),
        ({"dsn": "databricks://"}, None),
        ({"extra": "not-a-mapping"}, None),
        (None, {"staging_volume_path": "/tmp/not-a-volume"}),
        (None, {"stage_parquet_threshold_rows": 0}),
    ],
)
def test_config_rejects_invalid_options_at_init(
    connection_config: dict[str, Any] | None, driver_features: dict[str, Any] | None
) -> None:
    """Invalid connection options, DSNs, credentials providers, or features fail fast during init."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksConfig(connection_config=connection_config, driver_features=driver_features)


def test_config_accepts_azure_oauth_auth_types_and_user_agent_entry() -> None:
    """DatabricksConnectionParams accepts Azure OAuth modes and user_agent_entry without deprecated underscore key."""
    assert "user_agent_entry" in DatabricksConnectionParams.__annotations__
    assert "_user_agent_entry" not in DatabricksConnectionParams.__annotations__
    for auth_type in ("azure-oauth", "azure-sp-m2m"):
        config = DatabricksConfig(connection_config={"auth_type": auth_type})
        assert config.connection_config["auth_type"] == auth_type


def test_resolve_ignore_transactions_parses_bool_strings() -> None:
    """Databricks pool and tenant fallback ignore_transactions parsers handle string booleans."""
    invalid_dsn_cfg = {"dsn": "not-a-dsn", "ignore_transactions": "false"}
    assert _resolve_ignore_transactions(invalid_dsn_cfg) is False
    assert (
        _resolve_lease_ignore_transactions(object(), type("_Cfg", (), {"connection_config": invalid_dsn_cfg})())
        is False
    )
    assert _resolve_ignore_transactions({"dsn": "not-a-dsn", "ignore_transactions": "true"}) is True


def test_config_does_not_invoke_credentials_provider_during_init() -> None:
    """Callable credentials_provider is validated without being invoked at configuration time."""
    calls: list[str] = []

    def provider() -> str:
        calls.append("invoked")
        return "test-token-placeholder"

    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.example.com",
            "http_path": "/sql/1.0/warehouses/wh1",
            "credentials_provider": provider,
        }
    )

    assert calls == []
    assert config.connection_config["credentials_provider"] is provider


def test_create_connection_checks_sdk_before_endpoint_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_connection raises MissingDependencyError before rejecting an empty endpoint when SDK is absent."""
    monkeypatch.setattr("sqlspec.adapters.databricks.config.import_optional", lambda _name: None)
    config = DatabricksConfig()

    with pytest.raises(MissingDependencyError, match="databricks-sql-connector"):
        config.create_connection()


@pytest.mark.parametrize(
    "connection_config",
    [
        None,
        {},
        {"server_hostname": "workspace.example.com"},
        {"http_path": "/sql/1.0/warehouses/wh1"},
        {"server_hostname": "   ", "http_path": "/sql/1.0/warehouses/wh1"},
    ],
)
def test_create_connection_requires_endpoint_when_sdk_present(
    fake_databricks_sql: Any, connection_config: dict[str, Any] | None
) -> None:
    """With databricks.sql installed, create_connection rejects missing server_hostname or http_path."""
    _ = fake_databricks_sql
    config = DatabricksConfig(connection_config=connection_config)

    with pytest.raises(ImproperConfigurationError):
        config.create_connection()


def test_create_connection_opens_and_emits_hook(fake_databricks_sql: Any) -> None:
    """create_connection passes normalized parameters to databricks.sql.connect and invokes on_connection_create."""
    observed: list[Any] = []
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.example.com",
            "http_path": "/sql/1.0/warehouses/wh1",
            "access_token": "test-token-placeholder",
            "catalog": "main",
            "schema": "analytics",
            "pool_max_size": 3,
            "paramstyle": "named",
        },
        driver_features={"on_connection_create": observed.append},
    )

    conn = config.create_connection()

    assert conn is fake_databricks_sql.created_connections[0]
    assert observed == [conn]
    assert fake_databricks_sql.connect_calls == [
        {
            "server_hostname": "workspace.example.com",
            "http_path": "/sql/1.0/warehouses/wh1",
            "access_token": "test-token-placeholder",
            "catalog": "main",
            "schema": "analytics",
            "ignore_transactions": True,
            "_use_arrow_native_complex_types": True,
        }
    ]


def test_create_connection_maps_databricks_errors_and_preserves_other_errors(fake_databricks_sql: Any) -> None:
    """Databricks connector errors map to SQLSpec exceptions while unrelated errors propagate unchanged."""
    auth_error = ServerOperationError("Invalid token", http_status=401, query_id="q-auth")

    def fail_auth(**_kwargs: Any) -> Any:
        raise auth_error

    fake_databricks_sql.connect = fail_auth
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.example.com",
            "http_path": "/sql/1.0/warehouses/wh1",
            "access_token": "test-token-placeholder",
        }
    )

    with pytest.raises(PermissionDeniedError, match=r"\[query_id=q-auth\]") as exc_info:
        config.create_connection()
    assert exc_info.value.__cause__ is auth_error

    def fail_generic(**_kwargs: Any) -> Any:
        msg = "unexpected boom"
        raise RuntimeError(msg)

    fake_databricks_sql.connect = fail_generic
    with pytest.raises(RuntimeError, match="unexpected boom"):
        config.create_connection()


def test_create_connection_closes_handle_when_hook_fails(
    fake_databricks_sql: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When emit_connection_create_sync raises, create_connection closes the connection before re-raising."""
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.example.com",
            "http_path": "/sql/1.0/warehouses/wh1",
            "access_token": "test-token-placeholder",
        }
    )

    def broken_emit(_conn: Any) -> None:
        msg = "hook failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(
        config, "get_observability_runtime", lambda: SimpleNamespace(emit_connection_create_sync=broken_emit)
    )

    with pytest.raises(RuntimeError, match="hook failed"):
        config.create_connection()

    created: DatabricksConnectionFake = fake_databricks_sql.created_connections[0]
    assert created.close_count == 1
    assert created.open is False


def test_pool_and_session_lifecycle(fake_databricks_sql: Any) -> None:
    """DatabricksConfig builds a bounded pool, serves sessions, marks drivers closed, and closes pools."""
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "workspace.example.com",
            "http_path": "/sql/1.0/warehouses/wh1",
            "access_token": "test-token-placeholder",
            "pool_min_size": 1,
            "pool_max_size": 2,
            "pool_timeout": 15.0,
            "pool_recycle_seconds": 1800,
            "health_check_interval": 30.0,
        }
    )

    pool = config.provide_pool()
    assert isinstance(pool, DatabricksConnectionPool)
    assert pool.size() == 1
    assert len(fake_databricks_sql.created_connections) == 1

    try:
        with config.provide_session() as session:
            assert isinstance(session, DatabricksDriver)
            assert session.select_value("SELECT 1") == 1
        assert session.connection is _CLOSED_CONNECTION
        assert pool.checked_out() == 0
    finally:
        config.close_pool()

    assert fake_databricks_sql.created_connections[0].close_count == 1


def test_event_runtime_hints_and_signature_namespace() -> None:
    """Event hints are lock-free for warehouses and signature namespace registers all public types."""
    config = DatabricksConfig()

    hints = config.get_event_runtime_hints()
    assert hints == EventRuntimeHints(
        poll_interval=2.0, lease_seconds=60, retention_seconds=172_800, select_for_update=False, skip_locked=False
    )

    namespace = config.get_signature_namespace()
    expected_types = {
        "DatabricksCatalogSchemaStrategy": DatabricksCatalogSchemaStrategy,
        "DatabricksConfig": DatabricksConfig,
        "DatabricksConnection": DatabricksConnection,
        "DatabricksConnectionParams": DatabricksConnectionParams,
        "DatabricksConnectionPool": DatabricksConnectionPool,
        "DatabricksCursor": DatabricksCursor,
        "DatabricksDriver": DatabricksDriver,
        "DatabricksDriverFeatures": DatabricksDriverFeatures,
        "DatabricksExceptionHandler": DatabricksExceptionHandler,
        "DatabricksOutputConverter": DatabricksOutputConverter,
        "DatabricksPoolConnectionContext": DatabricksPoolConnectionContext,
        "DatabricksPoolParams": DatabricksPoolParams,
        "DatabricksRawCursor": DatabricksRawCursor,
        "DatabricksSessionContext": DatabricksSessionContext,
        "DatabricksSyncDataDictionary": DatabricksSyncDataDictionary,
        "DatabricksSyncMigrationTracker": DatabricksSyncMigrationTracker,
        "DatabricksTenantLease": DatabricksTenantLease,
    }
    assert {name: namespace[name] for name in expected_types} == expected_types
    assert "_DatabricksPoolSessionFactory" not in namespace
    assert "DatabricksPoolSessionFactory" not in namespace


def test_replica_http_path_and_url_shorthands() -> None:
    """Replica specs accept SQL Warehouse http_path strings and databricks:// URLs."""
    primary = DatabricksConfig(
        connection_config={
            "server_hostname": "primary.example.com",
            "http_path": "/sql/1.0/warehouses/primary",
            "access_token": "test-token-placeholder",
            "catalog": "prod",
        },
        replicas=[
            "/sql/1.0/warehouses/ro",
            "databricks://token:test-token-placeholder@ro.example.com/analytics/reporting?http_path=/sql/1.0/warehouses/bi&ignore_transactions=false&paramstyle=named",
        ],
    )

    first, second = primary.replica_groups["default"].configs
    assert first.connection_config["server_hostname"] == "primary.example.com"
    assert first.connection_config["http_path"] == "/sql/1.0/warehouses/ro"
    assert first.connection_config["catalog"] == "prod"
    assert first.statement_config.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK

    assert second.connection_config["server_hostname"] == "ro.example.com"
    assert second.connection_config["http_path"] == "/sql/1.0/warehouses/bi"
    assert second.connection_config["catalog"] == "analytics"
    assert second.connection_config["schema"] == "reporting"
    assert second.connection_config["access_token"] == "test-token-placeholder"
    assert second.connection_config["ignore_transactions"] is False
    assert second.connection_config["paramstyle"] == "named"
    assert second.statement_config.parameter_config.default_execution_parameter_style == ParameterStyle.NAMED_COLON


@pytest.mark.parametrize(
    "invalid_replica",
    [
        True,
        "",
        "   ",
        "/",
        "not-an-http-path",
        "/sql/1.0/warehouses/has space",
        "https://workspace.example.com/sql/1.0/warehouses/ro",
        "snowflake://acct/db/public",
        "databricks://",
        "databricks://workspace.example.com/cat/sch/extra",
        "databricks://workspace.example.com/cat//sch",
        "databricks://workspace.example.com?ignore_transactions=maybe",
    ],
)
def test_invalid_replica_specs_raise(invalid_replica: Any) -> None:
    """Invalid replica shorthand strings and booleans raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksConfig(
            connection_config={"server_hostname": "primary.example.com", "http_path": "/sql/1.0/warehouses/primary"},
            replicas=[invalid_replica],
        )


def test_derive_pool_clears_shadowed_auth_and_merges_mappings() -> None:
    """derive_pool clears shadowed auth keys, merges session/tag mappings, and leaves primary untouched."""
    primary = DatabricksConfig(
        connection_config={
            "server_hostname": "primary.example.com",
            "http_path": "/sql/1.0/warehouses/primary",
            "access_token": "test-token-placeholder",
            "session_configuration": {"ansi_mode": "true", "timezone": "UTC"},
            "query_tags": {"env": "prod", "team": "core"},
        },
        bind_key="primary",
    )

    derived = primary.derive_pool(
        http_path="/sql/1.0/warehouses/ro",
        auth_type="databricks-oauth",
        session_configuration={"timezone": "America/New_York", "statement_timeout": "30"},
        query_tags={"team": "analytics"},
        bind_key="readonly",
    )

    assert derived.bind_key == "readonly"
    assert derived.connection_instance is None
    assert derived.connection_config["http_path"] == "/sql/1.0/warehouses/ro"
    assert derived.connection_config["auth_type"] == "databricks-oauth"
    assert "access_token" not in derived.connection_config
    assert derived.connection_config["session_configuration"] == {
        "ansi_mode": "true",
        "timezone": "America/New_York",
        "statement_timeout": "30",
    }
    assert derived.connection_config["query_tags"] == {"env": "prod", "team": "analytics"}
    assert primary.connection_config["access_token"] == "test-token-placeholder"
    assert primary.connection_config["session_configuration"] == {"ansi_mode": "true", "timezone": "UTC"}
    assert primary.connection_config["query_tags"] == {"env": "prod", "team": "core"}


def test_derive_pool_expands_dsn_on_endpoint_override() -> None:
    """Overriding http_path on a DSN-backed config expands the DSN and drops the stale dsn key."""
    primary = DatabricksConfig(
        connection_config={
            "dsn": "databricks://token:test-token-placeholder@primary.example.com/main/default?http_path=/sql/1.0/warehouses/primary"
        }
    )

    derived = primary.derive_pool(http_path="/sql/1.0/warehouses/ro")

    assert "dsn" not in derived.connection_config
    assert derived.connection_config["server_hostname"] == "primary.example.com"
    assert derived.connection_config["http_path"] == "/sql/1.0/warehouses/ro"
    assert derived.connection_config["catalog"] == "main"
    assert derived.connection_config["schema"] == "default"
    assert derived.connection_config["access_token"] == "test-token-placeholder"


@pytest.mark.parametrize(
    ("primary_paramstyle", "override_paramstyle", "expected_style"),
    [("qmark", "named", ParameterStyle.NAMED_COLON), ("named", "qmark", ParameterStyle.QMARK)],
)
def test_derive_pool_paramstyle_updates_statement_config(
    primary_paramstyle: str, override_paramstyle: str, expected_style: ParameterStyle
) -> None:
    """derive_pool(paramstyle=...) rebuilds statement_config for the overridden paramstyle."""
    primary = DatabricksConfig(
        connection_config={
            "server_hostname": "primary.example.com",
            "http_path": "/sql/1.0/warehouses/primary",
            "paramstyle": primary_paramstyle,
        }
    )

    derived = primary.derive_pool(paramstyle=override_paramstyle)

    assert derived.connection_config["paramstyle"] == override_paramstyle
    assert derived.statement_config.parameter_config.default_execution_parameter_style == expected_style
    assert derived.statement_config.parameter_config.supported_execution_parameter_styles == frozenset({expected_style})


@pytest.mark.parametrize(
    ("primary_paramstyle", "replica_paramstyle", "expected_style"),
    [("qmark", "named", ParameterStyle.NAMED_COLON), ("named", "qmark", ParameterStyle.QMARK)],
)
def test_replica_url_paramstyle_updates_statement_config(
    primary_paramstyle: str, replica_paramstyle: str, expected_style: ParameterStyle
) -> None:
    """Replica databricks:// URL ?paramstyle=... updates derived statement_config parameter style."""
    primary = DatabricksConfig(
        connection_config={
            "server_hostname": "primary.example.com",
            "http_path": "/sql/1.0/warehouses/primary",
            "access_token": "test-token-placeholder",
            "paramstyle": primary_paramstyle,
        },
        replicas=[
            f"databricks://token:test-token-placeholder@ro.example.com/analytics?http_path=/sql/1.0/warehouses/ro&paramstyle={replica_paramstyle}"
        ],
    )

    replica = primary.replica_groups["default"].configs[0]
    assert replica.connection_config["paramstyle"] == replica_paramstyle
    assert replica.statement_config.parameter_config.default_execution_parameter_style == expected_style
    assert replica.statement_config.parameter_config.supported_execution_parameter_styles == frozenset({expected_style})


def test_typeddict_modeled_keys() -> None:
    """Databricks TypedDict definitions expose all modeled Chapter 1 keys."""
    expected_connection_keys = {
        "server_hostname",
        "http_path",
        "access_token",
        "auth_type",
        "client_id",
        "client_secret",
        "credentials_provider",
        "catalog",
        "schema",
        "http_headers",
        "session_configuration",
        "query_tags",
        "ignore_transactions",
        "_use_arrow_native_complex_types",
        "staging_allowed_local_path",
        "user_agent_entry",
        "paramstyle",
        "dsn",
        "extra",
    }
    expected_pool_keys = {
        "pool_min_size",
        "pool_max_size",
        "pool_timeout",
        "pool_recycle_seconds",
        "health_check_interval",
    }
    expected_feature_keys = {
        "json_serializer",
        "json_deserializer",
        "on_connection_create",
        "enable_lowercase_column_names",
        "enable_json_deserialization",
        "enable_query_tag_correlation",
        "enable_volume_staging",
        "staging_volume_path",
        "stage_parquet_threshold_rows",
        "enable_events",
        "events_backend",
        "tenant_strategy",
    }

    assert set(DatabricksConnectionParams.__annotations__) == expected_connection_keys
    assert set(DatabricksPoolParams.__annotations__) == expected_connection_keys | expected_pool_keys
    assert set(DatabricksDriverFeatures.__annotations__) == expected_feature_keys


def test_package_exports_and_subprocess_import_isolation() -> None:
    """Importing sqlspec.adapters.databricks resolves all __all__ exports without loading optional SDKs."""
    repo_root = Path(__file__).resolve().parents[4]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    expected_exports = (
        "DatabricksCatalogSchemaStrategy",
        "DatabricksConfig",
        "DatabricksConnection",
        "DatabricksConnectionParams",
        "DatabricksConnectionPool",
        "DatabricksCursor",
        "DatabricksDriver",
        "DatabricksDriverFeatures",
        "DatabricksExceptionHandler",
        "DatabricksOutputConverter",
        "DatabricksPoolConnectionContext",
        "DatabricksPoolParams",
        "DatabricksRawCursor",
        "DatabricksSessionContext",
        "DatabricksSyncDataDictionary",
        "DatabricksSyncMigrationTracker",
        "default_statement_config",
        "driver_profile",
        "normalize_connection_params",
    )
    script = f"""
import importlib
import sys

package = importlib.import_module("sqlspec.adapters.databricks")
expected = {expected_exports!r}
assert package.__all__ == expected, f"Unexpected __all__: {{package.__all__!r}}"
assert list(package.__all__) == sorted(package.__all__)
for name in expected:
    assert hasattr(package, name), f"Missing export: {{name}}"
    getattr(package, name)
config = package.DatabricksConfig()
assert config.adapter_name == "databricks"
forbidden = ("databricks", "databricks.sql", "pandas", "pyarrow")
leaked = [mod for mod in forbidden if mod in sys.modules]
assert not leaked, f"Leaked modules on import: {{leaked}}"
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize("shorthand", ["default", "catalog_schema", True])
def test_tenant_strategy_shorthands_resolve_to_catalog_schema_strategy(shorthand: str | bool) -> None:
    """Supported Databricks tenant shorthands resolve to DatabricksCatalogSchemaStrategy."""
    config = DatabricksConfig(driver_features={"tenant_strategy": shorthand})

    assert isinstance(config.driver_features["tenant_strategy"], DatabricksCatalogSchemaStrategy)


@pytest.mark.parametrize("invalid_shorthand", ["rls", "session_attributes", "unknown"])
def test_tenant_strategy_rejects_unsupported_shorthands(invalid_shorthand: str) -> None:
    """Unsupported tenant strategy shorthands raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        DatabricksConfig(driver_features={"tenant_strategy": invalid_shorthand})


@pytest.mark.parametrize("shorthand", ["default", "catalog_schema", True])
def test_create_connection_rejected_under_active_tenant_strategy(
    shorthand: str | bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Standalone create_connection fails before SDK import whenever tenant_strategy is active."""
    import_calls: list[str] = []

    def _forbidden_import(name: str) -> Any:
        import_calls.append(name)
        return None

    monkeypatch.setattr("sqlspec.adapters.databricks.config.import_optional", _forbidden_import)
    config = DatabricksConfig(driver_features={"tenant_strategy": shorthand})

    with pytest.raises(ImproperConfigurationError, match="leases"):
        config.create_connection()

    assert import_calls == []


class _TenantScopeCursorFake:
    """Minimal fake cursor tracking catalog/schema switches and SELECT 1 queries."""

    def __init__(self, connection: "_TenantScopeConnectionFake") -> None:
        self._connection = connection
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount: int = -1
        self._rows: list[tuple[Any, ...]] = []

    def execute(self, sql: str, _parameters: Any = None) -> "_TenantScopeCursorFake":
        self._connection.statements.append(sql)
        normalized = sql.strip().rstrip(";")
        if normalized == "SELECT current_catalog(), current_schema()":
            self.description = [("current_catalog", "STRING"), ("current_schema", "STRING")]
            self._rows = [(self._connection.catalog, self._connection.schema)]
            self.rowcount = 1
        elif normalized.startswith("USE CATALOG `") and normalized.endswith("`"):
            self._connection.catalog = normalized[len("USE CATALOG `") : -1].replace("``", "`")
            self.description = None
            self._rows = []
            self.rowcount = 0
        elif normalized.startswith("USE SCHEMA `") and normalized.endswith("`"):
            self._connection.schema = normalized[len("USE SCHEMA `") : -1].replace("``", "`")
            self.description = None
            self._rows = []
            self.rowcount = 0
        elif normalized.upper() == "SELECT 1":
            self.description = [("1", "INT", None, None, None, None, False)]
            self._rows = [(1,)]
            self.rowcount = 1
        else:
            msg = f"Unexpected SQL statement: {sql}"
            raise AssertionError(msg)
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        if not self._rows:
            return None
        return self._rows.pop(0)

    def fetchall(self) -> list[tuple[Any, ...]]:
        rows, self._rows = self._rows, []
        return rows

    def close(self) -> None:
        self._connection.cursor_closes += 1


class _TenantScopeConnectionFake:
    """Fake Databricks connection recording catalog/schema transitions."""

    def __init__(self, catalog: str = "main", schema: str = "default") -> None:
        self.catalog = catalog
        self.schema = schema
        self.statements: list[str] = []
        self.cursor_closes = 0

    def cursor(self) -> _TenantScopeCursorFake:
        return _TenantScopeCursorFake(self)


class _TenantScopePoolFake:
    """Fake bounded pool recording acquire and release calls for leased sessions."""

    def __init__(self, connection: _TenantScopeConnectionFake) -> None:
        self.connection = connection
        self.acquires = 0
        self.releases: list[tuple[_TenantScopeConnectionFake, bool]] = []

    def acquire(self) -> _TenantScopeConnectionFake:
        self.acquires += 1
        return self.connection

    def release(self, connection: _TenantScopeConnectionFake, *, discard: bool = False) -> None:
        self.releases.append((connection, discard))


def test_provide_session_with_tenant_switches_and_restores_schema() -> None:
    """provide_session(tenant=...) executes USE SCHEMA, serves queries, and restores baseline on exit."""
    fake_conn = _TenantScopeConnectionFake(catalog="main", schema="default")
    fake_pool = _TenantScopePoolFake(fake_conn)
    config = DatabricksConfig(
        connection_instance=fake_pool,  # type: ignore[arg-type]
        driver_features={"tenant_strategy": "catalog_schema"},
    )

    with config.provide_session(tenant="tenant_a") as session:
        assert isinstance(session, DatabricksDriver)
        assert fake_conn.catalog == "main"
        assert fake_conn.schema == "tenant_a"
        assert session.select_value("SELECT 1") == 1

    assert session.connection is _CLOSED_CONNECTION
    assert fake_conn.catalog == "main"
    assert fake_conn.schema == "default"
    assert fake_pool.acquires == 1
    assert fake_pool.releases == [(fake_conn, False)]
    assert fake_conn.statements == [
        "SELECT current_catalog(), current_schema()",
        "USE SCHEMA `tenant_a`",
        "SELECT current_catalog(), current_schema()",
        "SELECT 1",
        "USE CATALOG `main`",
        "USE SCHEMA `default`",
        "SELECT current_catalog(), current_schema()",
    ]


def test_databricks_azure_sp_m2m_maps_and_preserves_explicit_client_credentials() -> None:
    """azure-sp-m2m maps client_id/client_secret to azure_* keys without overriding explicit azure_* values."""
    from sqlspec.adapters.databricks.core import normalize_connection_params

    mapped = normalize_connection_params({"auth_type": "azure-sp-m2m", "client_id": "cid", "client_secret": "csec"})
    assert mapped["azure_client_id"] == "cid"
    assert mapped["azure_client_secret"] == "csec"
    assert "client_id" not in mapped
    assert "client_secret" not in mapped

    preserved = normalize_connection_params({
        "auth_type": "azure-sp-m2m",
        "client_id": "alias_cid",
        "client_secret": "alias_csec",
        "extra": {"azure_client_id": "explicit_cid", "azure_client_secret": "explicit_csec"},
    })
    assert preserved["azure_client_id"] == "explicit_cid"
    assert preserved["azure_client_secret"] == "explicit_csec"
    assert "client_id" not in preserved
    assert "client_secret" not in preserved


@pytest.mark.parametrize("auth_type", ["pat", "databricks-oauth", "azure-oauth"])
def test_databricks_non_m2m_auth_strips_client_credentials(auth_type: str) -> None:
    """pat, databricks-oauth, and azure-oauth strip unused client_id and client_secret keys."""
    from sqlspec.adapters.databricks.core import normalize_connection_params

    normalized = normalize_connection_params({"auth_type": auth_type, "client_id": "cid", "client_secret": "csec"})
    assert "client_id" not in normalized
    assert "client_secret" not in normalized


@pytest.mark.parametrize("auth_type", ["databricks-oauth", "azure-oauth"])
@pytest.mark.parametrize(
    "token_source",
    [
        {"access_token": "stale_pat"},
        {"extra": {"access_token": "stale_pat"}},
        {"dsn": "databricks://token:stale_pat@reader.cloud.databricks.com/cat/sch?http_path=/sql/1.0/r"},
    ],
    ids=["top-level", "extra", "dsn"],
)
def test_databricks_oauth_strips_access_token_from_all_sources(auth_type: str, token_source: dict[str, Any]) -> None:
    """databricks-oauth and azure-oauth remove access_token from top-level, extra, and DSN inputs."""
    params = normalize_connection_params({
        "server_hostname": "reader.cloud.databricks.com",
        "http_path": "/sql/1.0/r",
        "auth_type": auth_type,
        **token_source,
    })
    assert params["auth_type"] == auth_type
    assert "access_token" not in params


def test_databricks_derive_pool_strips_shadowed_keys_from_same_call_extra() -> None:
    """derive_pool strips shadowed endpoint and auth keys from same-call extra and OAuth overrides."""
    parent = DatabricksConfig(
        connection_config={
            "server_hostname": "writer.cloud.databricks.com",
            "http_path": "/sql/1.0/w",
            "access_token": "writer_tok",
        }
    )
    dsn_derived = parent.derive_pool(
        dsn="databricks://token:fresh_tok@reader.cloud.databricks.com/cat/sch?http_path=/sql/1.0/r",
        extra={
            "server_hostname": "stale_extra",
            "http_path": "/sql/1.0/stale",
            "access_token": "stale_tok",
            "use_kernel": True,
        },
    )
    assert dsn_derived.connection_config["extra"] == {"use_kernel": True}
    dsn_params = normalize_connection_params(dsn_derived.connection_config)
    assert dsn_params["server_hostname"] == "reader.cloud.databricks.com"
    assert dsn_params["http_path"] == "/sql/1.0/r"
    assert dsn_params["access_token"] == "fresh_tok"
    assert dsn_params["use_kernel"] is True

    pat_derived = parent.derive_pool(
        access_token="fresh_pat", extra={"client_id": "stale_cid", "client_secret": "stale_sec"}
    )
    assert "extra" not in pat_derived.connection_config
    pat_params = normalize_connection_params(pat_derived.connection_config)
    assert pat_params["access_token"] == "fresh_pat"
    assert "client_id" not in pat_params
    assert "client_secret" not in pat_params

    oauth_derived = parent.derive_pool(auth_type="databricks-oauth", extra={"access_token": "stale_pat"})
    assert "extra" not in oauth_derived.connection_config
    oauth_params = normalize_connection_params(oauth_derived.connection_config)
    assert oauth_params["auth_type"] == "databricks-oauth"
    assert "access_token" not in oauth_params

    oauth_dsn = parent.derive_pool(
        dsn="databricks://token:stale_pat@reader.cloud.databricks.com/cat/sch?http_path=/sql/1.0/r",
        auth_type="databricks-oauth",
    )
    oauth_dsn_params = normalize_connection_params(oauth_dsn.connection_config)
    assert oauth_dsn_params["auth_type"] == "databricks-oauth"
    assert "access_token" not in oauth_dsn_params
