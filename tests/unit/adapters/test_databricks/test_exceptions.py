"""Unit tests for Databricks core param normalization, DSN parsing, and exception mapping."""

import importlib
import os
import subprocess
import sys
import types
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from sqlspec.adapters.databricks.core import (
    DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS,
    POOL_CONFIG_KEYS,
    create_mapped_exception,
    format_databricks_identifier,
    is_databricks_error,
    merge_databricks_derive_overrides,
    normalize_connection_params,
    resolve_paramstyle,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    MissingDependencyError,
    NotFoundError,
    NotNullViolationError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
)
from sqlspec.exceptions import DataError as SQLSpecDataError
from sqlspec.exceptions import IntegrityError as SQLSpecIntegrityError
from sqlspec.exceptions import OperationalError as SQLSpecOperationalError
from sqlspec.exceptions import TransactionError as SQLSpecTransactionError
from tests.unit.adapters.test_databricks.conftest import (
    DatabaseError,
    DataError,
    IntegrityError,
    InterfaceError,
    NotSupportedError,
    OperationalError,
    ProgrammingError,
    RequestError,
    ServerOperationError,
    SessionAlreadyClosedError,
    TransactionError,
)


def _dummy_credentials_provider() -> Any:
    return lambda: {"Authorization": "Bearer test-token-placeholder"}


def _alt_credentials_provider() -> Any:
    return lambda: {"Authorization": "Bearer test-token-placeholder-alt"}


def test_core_public_exports() -> None:
    """Core module exposes expected Part 1 constants and helper functions."""
    module = importlib.import_module("sqlspec.adapters.databricks.core")
    expected_exports = {
        "DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS",
        "POOL_CONFIG_KEYS",
        "create_mapped_exception",
        "format_databricks_identifier",
        "is_databricks_error",
        "merge_databricks_derive_overrides",
        "normalize_connection_params",
        "resolve_paramstyle",
    }
    assert expected_exports.issubset(set(module.__all__))
    assert DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS == 1000
    assert POOL_CONFIG_KEYS == frozenset({
        "pool_min_size",
        "pool_max_size",
        "pool_timeout",
        "pool_recycle_seconds",
        "health_check_interval",
    })


def test_core_lazy_import_isolation() -> None:
    """Importing databricks.core must not load databricks, databricks.sdk, pandas, or pyarrow."""
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
    env = dict(os.environ)
    env["PYTHONPATH"] = repo_root
    script = (
        "import importlib, sys; "
        "importlib.import_module('sqlspec.adapters.databricks.core'); "
        "forbidden = ('databricks', 'databricks.sql', 'databricks.sdk', 'pandas', 'pyarrow'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'Unexpectedly loaded: {loaded}'"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("tbl", "`tbl`"),
        ("sch.tbl", "`sch`.`tbl`"),
        ("cat.sch.tbl", "`cat`.`sch`.`tbl`"),
        ("`my``cat`.sch.tbl", "`my``cat`.`sch`.`tbl`"),
        ("`a.b`.`c d`", "`a.b`.`c d`"),
        ("`my-cat`.sch.tbl", "`my-cat`.`sch`.`tbl`"),
        ("  cat . sch . tbl  ", "`cat`.`sch`.`tbl`"),
        ("````", "````"),
    ],
)
def test_format_databricks_identifier_valid(raw: str, expected: str) -> None:
    """Valid 1- to 3-part Databricks identifiers format with backtick quoting."""
    assert format_databricks_identifier(raw) == expected


@pytest.mark.parametrize(
    "invalid",
    [
        "",
        "   ",
        "a.b.c.d",
        ".tbl",
        "tbl.",
        "a..b",
        "``",
        "`   `",
        "`unclosed",
        "`my`cat`",
        "tbl; DROP TABLE x",
        "a\x00b",
        "tbl\n",
        123,
    ],
)
def test_format_databricks_identifier_invalid(invalid: Any) -> None:
    """Empty, malformed, NUL-containing, or >3-part identifiers raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        format_databricks_identifier(invalid)


@pytest.mark.parametrize(
    ("config", "expected"),
    [
        (None, "qmark"),
        ({}, "qmark"),
        ({"paramstyle": "qmark"}, "qmark"),
        ({"paramstyle": "named"}, "named"),
        ({"paramstyle": "NAMED"}, "named"),
        ({"dsn": "databricks://host?http_path=/sql/1&paramstyle=named"}, "named"),
        ({"extra": {"paramstyle": "named"}}, "named"),
        (
            {
                "paramstyle": "qmark",
                "dsn": "databricks://host?http_path=/sql/1&paramstyle=named",
                "extra": {"paramstyle": "named"},
            },
            "qmark",
        ),
        ({"dsn": "databricks://host?http_path=/sql/1&paramstyle=named", "extra": {"paramstyle": "qmark"}}, "qmark"),
    ],
)
def test_resolve_paramstyle_valid(config: dict[str, Any] | None, expected: str) -> None:
    """resolve_paramstyle respects explicit > extra > dsn precedence with qmark default."""
    assert resolve_paramstyle(config) == expected


@pytest.mark.parametrize(
    "config",
    [
        {"paramstyle": "format"},
        {"paramstyle": "pyformat"},
        {"paramstyle": ""},
        {"paramstyle": 123},
        {"dsn": "databricks://host?paramstyle=numeric"},
        {"extra": {"paramstyle": "format"}},
    ],
)
def test_resolve_paramstyle_invalid(config: dict[str, Any]) -> None:
    """Unsupported paramstyle values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        resolve_paramstyle(config)


def test_normalize_connection_params_dsn_and_precedence() -> None:
    """databricks:// DSN fields parse cleanly with explicit > extra > dsn precedence and paramstyle stripped."""
    config = {
        "dsn": (
            "databricks://token:test-token-placeholder@adb.cloud.databricks.com/cat/sch"
            "?http_path=/sql/1&paramstyle=named&pool_max_size=10"
        ),
        "schema": "override",
        "pool_min_size": 1,
        "extra": {"catalog": "extra_catalog", "user_agent_entry": "sqlspec-test", "pool_timeout": 5.0},
    }
    assert resolve_paramstyle(config) == "named"
    params = normalize_connection_params(config, require_endpoint=True)
    assert params == {
        "server_hostname": "adb.cloud.databricks.com",
        "access_token": "test-token-placeholder",
        "catalog": "extra_catalog",
        "schema": "override",
        "http_path": "/sql/1",
        "user_agent_entry": "sqlspec-test",
        "ignore_transactions": True,
        "_use_arrow_native_complex_types": True,
    }
    assert "paramstyle" not in params
    assert "dsn" not in params
    assert not (POOL_CONFIG_KEYS & set(params))


@pytest.mark.parametrize(
    ("dsn", "expected_subset"),
    [
        (
            "databricks://host.databricks.com/only_cat?http_path=/sql/1",
            {"server_hostname": "host.databricks.com", "catalog": "only_cat", "http_path": "/sql/1"},
        ),
        (
            "databricks://token:tok%2B1@host.databricks.com/my%20cat/my_sch?http_path=/sql/1&ignore_transactions=false",
            {
                "server_hostname": "host.databricks.com",
                "access_token": "tok+1",
                "catalog": "my cat",
                "schema": "my_sch",
                "http_path": "/sql/1",
                "ignore_transactions": False,
            },
        ),
        (
            (
                "databricks://token:tok@adb.example.com:8443/cat/sch"
                "?warehouse_id=wh123&_tls_no_verify=false&_tls_verify_hostname=0"
                "&use_cloud_fetch=off&enable_telemetry=1&use_inline_params=silent"
                "&_socket_timeout=30.5&max_download_threads=8&_pool_maxsize=12&_retry_delay_min=0.25"
            ),
            {
                "server_hostname": "adb.example.com",
                "_port": 8443,
                "access_token": "tok",
                "catalog": "cat",
                "schema": "sch",
                "http_path": "/sql/1.0/warehouses/wh123",
                "_tls_no_verify": False,
                "_tls_verify_hostname": False,
                "use_cloud_fetch": False,
                "enable_telemetry": True,
                "use_inline_params": "silent",
                "_socket_timeout": 30.5,
                "max_download_threads": 8,
                "_pool_maxsize": 12,
                "_retry_delay_min": 0.25,
            },
        ),
        (
            "databricks://[::1]:8443/cat/sch?http_path=/sql/1&server_hostname=[::1]",
            {"server_hostname": "[::1]", "_port": 8443, "catalog": "cat", "schema": "sch", "http_path": "/sql/1"},
        ),
    ],
)
def test_normalize_connection_params_dsn_variants(dsn: str, expected_subset: dict[str, Any]) -> None:
    """DSN parsing handles 1-segment paths, percent-decoding, IPv6/port, and typed query params."""
    params = normalize_connection_params({"dsn": dsn}, require_endpoint=True)
    assert {key: params[key] for key in expected_subset} == expected_subset


@pytest.mark.parametrize(
    "dsn",
    [
        "",
        "   ",
        "https://host.databricks.com/cat/sch?http_path=/sql/1",
        "databricks:///cat/sch?http_path=/sql/1",
        "databricks://host.databricks.com/a/b/c?http_path=/sql/1",
        "databricks://host.databricks.com/a//b?http_path=/sql/1",
        "databricks://token:secret@host.databricks.com:notaport?http_path=/sql/1",
        "databricks://host.databricks.com:0?http_path=/sql/1",
        "databricks://host.databricks.com?http_path=/sql/1&_socket_timeout=nan",
        "databricks://host.databricks.com?http_path=/sql/1&_socket_timeout=abc",
        "databricks://host.databricks.com?http_path=/sql/1&max_download_threads=2.5",
        "databricks://host.databricks.com?http_path=/sql/1&_port=70000",
        "databricks://host.databricks.com?http_path=/sql/1&server_hostname=evil.example.com",
        "databricks://host.databricks.com?http_path=/sql/1.0/warehouses/a&warehouse_id=b",
        "databricks://host.databricks.com?warehouse_id=bad/id",
        123,
    ],
)
def test_normalize_connection_params_invalid_dsn(dsn: Any) -> None:
    """Invalid DSN schemes, missing hosts, ports, numeric values, and conflicts raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError) as exc_info:
        normalize_connection_params({"dsn": dsn})
    assert "secret" not in str(exc_info.value)


@pytest.mark.parametrize(
    ("config", "expected_auth_type", "expect_provider"),
    [
        ({"auth_type": "pat", "access_token": "test-token-placeholder"}, None, False),
        ({"auth_type": "PAT", "access_token": "test-token-placeholder"}, None, False),
        ({"auth_type": "databricks-oauth"}, "databricks-oauth", False),
        ({"auth_type": "DATABRICKS-OAUTH"}, "databricks-oauth", False),
        ({"auth_type": "azure-oauth"}, "azure-oauth", False),
        ({"auth_type": "azure-sp-m2m"}, "azure-sp-m2m", False),
        ({"auth_type": "pat", "credentials_provider": _dummy_credentials_provider}, None, True),
        ({"auth_type": "oauth-m2m", "credentials_provider": _dummy_credentials_provider}, None, True),
        ({"credentials_provider": _dummy_credentials_provider}, None, True),
    ],
)
def test_normalize_connection_params_auth_modes(
    config: dict[str, Any], expected_auth_type: str | None, expect_provider: bool
) -> None:
    """Auth mode normalization handles pat, databricks-oauth, and explicit credentials_provider."""
    params = normalize_connection_params(config)
    assert params.get("auth_type") == expected_auth_type
    if expect_provider:
        assert params["credentials_provider"] is _dummy_credentials_provider
    else:
        assert "credentials_provider" not in params


def test_normalize_connection_params_oauth_m2m_constructs_provider(monkeypatch: pytest.MonkeyPatch) -> None:
    """oauth-m2m builds a credentials_provider via databricks.sdk.core and strips client creds."""
    sdk_pkg = types.ModuleType("databricks")
    sdk_pkg.__path__ = []
    sdk_mod = types.ModuleType("databricks.sdk")
    sdk_mod.__path__ = []
    sdk_core = types.ModuleType("databricks.sdk.core")

    captured: dict[str, Any] = {}

    class FakeConfig:
        def __init__(self, **kwargs: Any) -> None:
            captured["config_kwargs"] = kwargs

    def fake_oauth_service_principal(cfg: FakeConfig) -> str:
        captured["oauth_config"] = cfg
        return "oauth-strategy"

    sdk_core.Config = FakeConfig  # type: ignore[attr-defined]
    sdk_core.oauth_service_principal = fake_oauth_service_principal  # type: ignore[attr-defined]
    sdk_mod.core = sdk_core  # type: ignore[attr-defined]
    sdk_pkg.sdk = sdk_mod  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "databricks", sdk_pkg)
    monkeypatch.setitem(sys.modules, "databricks.sdk", sdk_mod)
    monkeypatch.setitem(sys.modules, "databricks.sdk.core", sdk_core)

    params = normalize_connection_params(
        {
            "server_hostname": "adb.cloud.databricks.com",
            "http_path": "/sql/1",
            "auth_type": "oauth-m2m",
            "client_id": "test-client-id",
            "client_secret": "test-token-placeholder",
        },
        require_endpoint=True,
    )
    assert "auth_type" not in params
    assert "client_id" not in params
    assert "client_secret" not in params
    provider = params["credentials_provider"]
    assert callable(provider)
    assert provider() == "oauth-strategy"
    assert captured["config_kwargs"] == {
        "host": "https://adb.cloud.databricks.com",
        "client_id": "test-client-id",
        "client_secret": "test-token-placeholder",
    }
    assert captured["oauth_config"] is not None
    assert isinstance(captured["oauth_config"], FakeConfig)

    inferred = normalize_connection_params(
        {
            "server_hostname": "adb.cloud.databricks.com",
            "http_path": "/sql/1",
            "client_id": "test-client-id",
            "client_secret": "test-token-placeholder",
        },
        require_endpoint=True,
    )
    assert "client_id" not in inferred
    assert "client_secret" not in inferred
    assert callable(inferred["credentials_provider"])


def test_normalize_connection_params_oauth_m2m_missing_sdk(monkeypatch: pytest.MonkeyPatch) -> None:
    """oauth-m2m without credentials_provider raises MissingDependencyError when databricks-sdk is absent."""
    monkeypatch.setattr("sqlspec.adapters.databricks.core.import_optional", lambda _name: None)
    with pytest.raises(MissingDependencyError, match="databricks-sdk"):
        normalize_connection_params({
            "server_hostname": "adb.cloud.databricks.com",
            "http_path": "/sql/1",
            "auth_type": "oauth-m2m",
            "client_id": "test-client-id",
            "client_secret": "test-token-placeholder",
        })


@pytest.mark.parametrize(
    "config",
    [
        {"credentials_provider": "not-callable"},
        {"auth_type": "basic"},
        {"auth_type": 42},
        {"auth_type": "oauth-m2m"},
        {"auth_type": "oauth-m2m", "client_id": "only-id"},
        {"auth_type": "oauth-m2m", "client_secret": "test-token-placeholder"},
        {"client_id": "only-id"},
        {"client_secret": "test-token-placeholder"},
        {"http_headers": "X-Bad: 1"},
        {"http_headers": [("only-one",)]},
        {"extra": ["not", "a", "mapping"]},
        {"session_configuration": ["not", "a", "mapping"]},
        {"query_tags": ["not", "a", "mapping"]},
        {"staging_allowed_local_path": 123},
        {"staging_allowed_local_path": b"/tmp/a"},
        {"staging_allowed_local_path": [Path("/a"), 123]},
    ],
)
def test_normalize_connection_params_validation_errors(config: dict[str, Any]) -> None:
    """Invalid auth modes, providers, mappings, or staging paths raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        normalize_connection_params(config)


@pytest.mark.parametrize(
    ("raw_staging", "expected"),
    [
        (Path("/tmp/a"), "/tmp/a"),
        ("/tmp/a", "/tmp/a"),
        ([Path("/a"), "/b"], ["/a", "/b"]),
        ((Path("/a"), Path("/b")), ["/a", "/b"]),
    ],
)
def test_normalize_connection_params_staging_paths_and_defaults(raw_staging: Any, expected: Any) -> None:
    """Staging paths normalize to str or list[str], and defaults populate cleanly."""
    params = normalize_connection_params({
        "staging_allowed_local_path": raw_staging,
        "http_headers": (("X-Custom", "1"),),
        "session_configuration": {"ANSI_MODE": "true"},
        "query_tags": {"app": "sqlspec", "team_id": 7, "flag_only": None},
    })
    assert params["staging_allowed_local_path"] == expected
    assert params["http_headers"] == [("X-Custom", "1")]
    assert params["session_configuration"] == {"ANSI_MODE": "true"}
    assert params["query_tags"] == {"app": "sqlspec", "team_id": "7", "flag_only": None}
    assert params["ignore_transactions"] is True
    assert params["_use_arrow_native_complex_types"] is True


@pytest.mark.parametrize(
    "config",
    [
        {},
        {"server_hostname": "adb.cloud.databricks.com"},
        {"http_path": "/sql/1"},
        {"server_hostname": "   ", "http_path": "/sql/1"},
        {"server_hostname": "adb.cloud.databricks.com", "http_path": "  "},
    ],
)
def test_normalize_connection_params_require_endpoint(config: dict[str, Any]) -> None:
    """require_endpoint=True rejects missing or blank server_hostname or http_path."""
    with pytest.raises(ImproperConfigurationError):
        normalize_connection_params(config, require_endpoint=True)


@pytest.mark.parametrize(
    ("base_config", "overrides", "expected_present", "expected_absent"),
    [
        (
            {
                "server_hostname": "host",
                "http_path": "/sql/1",
                "access_token": "test-token-placeholder",
                "auth_type": "pat",
            },
            {"credentials_provider": _dummy_credentials_provider},
            {"server_hostname": "host", "http_path": "/sql/1", "credentials_provider": _dummy_credentials_provider},
            ("access_token", "auth_type"),
        ),
        (
            {"server_hostname": "host", "http_path": "/sql/1", "credentials_provider": _dummy_credentials_provider},
            {"access_token": "test-token-placeholder"},
            {"server_hostname": "host", "http_path": "/sql/1", "access_token": "test-token-placeholder"},
            ("credentials_provider", "auth_type"),
        ),
        (
            {"dsn": "databricks://token:test-token-placeholder@host/cat/sch?http_path=/sql/1"},
            {"auth_type": "databricks-oauth"},
            {
                "server_hostname": "host",
                "http_path": "/sql/1",
                "catalog": "cat",
                "schema": "sch",
                "auth_type": "databricks-oauth",
            },
            ("dsn", "access_token"),
        ),
        (
            {"server_hostname": "rw.host", "http_path": "/sql/rw", "access_token": "test-token-placeholder"},
            {"dsn": "databricks://ro.host?http_path=/sql/ro"},
            {"dsn": "databricks://ro.host?http_path=/sql/ro", "access_token": "test-token-placeholder"},
            ("server_hostname", "http_path"),
        ),
        (
            {
                "server_hostname": "host",
                "http_path": "/sql/1",
                "auth_type": "oauth-m2m",
                "client_id": "old-id",
                "client_secret": "test-token-placeholder",
            },
            {"credentials_provider": _alt_credentials_provider},
            {"credentials_provider": _alt_credentials_provider},
            ("auth_type", "client_id", "client_secret"),
        ),
        (
            {
                "server_hostname": "host",
                "http_path": "/sql/1",
                "auth_type": "oauth-m2m",
                "client_id": "old-id",
                "client_secret": "test-token-placeholder",
            },
            {"dsn": "databricks://token:tok@ro.host?http_path=/sql/ro"},
            {"dsn": "databricks://token:tok@ro.host?http_path=/sql/ro"},
            ("auth_type", "client_id", "client_secret"),
        ),
        (
            {"server_hostname": "host", "http_path": "/sql/1", "access_token": "old-tok"},
            {"dsn": "databricks://ro.host?http_path=/sql/ro&auth_type=databricks-oauth"},
            {"dsn": "databricks://ro.host?http_path=/sql/ro&auth_type=databricks-oauth"},
            ("access_token",),
        ),
        (
            {"server_hostname": "host", "http_path": "/sql/1", "auth_type": "pat", "access_token": "old-tok"},
            {"client_id": "cid", "client_secret": "csec"},
            {"client_id": "cid", "client_secret": "csec"},
            ("auth_type", "access_token"),
        ),
    ],
)
def test_merge_databricks_derive_overrides_auth_and_dsn(
    base_config: dict[str, Any],
    overrides: dict[str, Any],
    expected_present: dict[str, Any],
    expected_absent: tuple[str, ...],
) -> None:
    """Derive overrides clear shadowed auth and DSN fields without losing non-conflicting config."""
    merged = merge_databricks_derive_overrides(base_config, overrides)
    assert {key: merged[key] for key in expected_present} == expected_present
    assert not (set(expected_absent) & set(merged))


def test_merge_databricks_derive_overrides_merges_mappings() -> None:
    """session_configuration and query_tags merge into fresh dicts without mutating base_config."""
    base_session = {"ANSI_MODE": "true", "TIMEZONE": "UTC"}
    base_tags = {"app": "api", "env": "prod"}
    base_config = {
        "server_hostname": "host",
        "http_path": "/sql/1",
        "session_configuration": base_session,
        "query_tags": base_tags,
    }
    merged = merge_databricks_derive_overrides(
        base_config, {"session_configuration": {"TIMEZONE": "America/New_York"}, "query_tags": {"tier": "ro"}}
    )
    assert merged["session_configuration"] == {"ANSI_MODE": "true", "TIMEZONE": "America/New_York"}
    assert merged["query_tags"] == {"app": "api", "env": "prod", "tier": "ro"}
    assert base_session == {"ANSI_MODE": "true", "TIMEZONE": "UTC"}
    assert base_tags == {"app": "api", "env": "prod"}


def test_is_databricks_error_with_fake_sdk(fake_databricks_sql: Any) -> None:
    """is_databricks_error detects databricks.sql.exc.Error instances via import_optional."""
    _ = fake_databricks_sql
    assert is_databricks_error(ServerOperationError("server failed")) is True
    assert is_databricks_error(SessionAlreadyClosedError("closed")) is True
    assert is_databricks_error(ValueError("unrelated")) is False


def test_is_databricks_error_module_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """is_databricks_error falls back to module prefix inspection when SDK is absent."""
    monkeypatch.setattr("sqlspec.adapters.databricks.core.import_optional", lambda _name: None)
    offline_exc_cls = type("OfflineError", (Exception,), {"__module__": "databricks.sql.exc"})
    offline_sub_cls = type("OfflineSubError", (offline_exc_cls,), {"__module__": "custom.caller"})
    assert is_databricks_error(offline_exc_cls("boom")) is True
    assert is_databricks_error(offline_sub_cls("sub")) is True
    assert is_databricks_error(RuntimeError("not databricks")) is False


@pytest.mark.parametrize(
    ("error", "expected_type"),
    [
        (SessionAlreadyClosedError("session closed"), DatabaseConnectionError),
        (InterfaceError("transport error"), DatabaseConnectionError),
        (ServerOperationError("conn broken", sqlstate="08001"), DatabaseConnectionError),
        (ServerOperationError("Invalid session handle"), DatabaseConnectionError),
        (RequestError("too many requests", http_status=429), SQLSpecOperationalError),
        (ServerOperationError("throttled", error_class="TOO_MANY_REQUESTS"), SQLSpecOperationalError),
        (ServerOperationError("limit hit", error_class="REQUEST_LIMIT_EXCEEDED"), SQLSpecOperationalError),
        (RequestError("unauthorized", http_status=401), PermissionDeniedError),
        (RequestError("forbidden", http_status=403), PermissionDeniedError),
        (ServerOperationError("denied", sqlstate="42501"), PermissionDeniedError),
        (ServerOperationError("bad auth", sqlstate="28000"), PermissionDeniedError),
        (ServerOperationError("no access", error_class="PERMISSION_DENIED"), PermissionDeniedError),
        (ServerOperationError("auth required", error_class="UNAUTHORIZED"), PermissionDeniedError),
        (TransactionError("tx aborted"), SQLSpecTransactionError),
        (TransactionError("cannot write in read-only mode"), ReadOnlyTransactionError),
        (ServerOperationError("readonly", sqlstate="25006"), ReadOnlyTransactionError),
        (ServerOperationError("cancelled", sqlstate="57014"), QueryTimeoutError),
        (ServerOperationError("stopped", error_class="QUERY_CANCELED"), QueryTimeoutError),
        (ServerOperationError("deadline", error_class="STATEMENT_TIMEOUT"), QueryTimeoutError),
        (TimeoutError("socket timed out"), QueryTimeoutError),
        (ServerOperationError("execution timed out after 30s"), QueryTimeoutError),
        (ServerOperationError("missing table", sqlstate="42P01"), NotFoundError),
        (ServerOperationError("missing obj", sqlstate="42704"), NotFoundError),
        (ServerOperationError("no table", error_class="TABLE_OR_VIEW_NOT_FOUND"), NotFoundError),
        (ServerOperationError("no schema", error_class="SCHEMA_NOT_FOUND"), NotFoundError),
        (ServerOperationError("no catalog", error_class="CATALOG_NOT_FOUND"), NotFoundError),
        (ServerOperationError("no volume", error_class="VOLUME_NOT_FOUND"), NotFoundError),
        (ServerOperationError("no column", error_class="UNRESOLVED_COLUMN"), NotFoundError),
        (ServerOperationError("duplicate key", sqlstate="23505"), UniqueViolationError),
        (ServerOperationError("fk fail", sqlstate="23503"), ForeignKeyViolationError),
        (ServerOperationError("null col", sqlstate="23502"), NotNullViolationError),
        (ServerOperationError("not null", error_class="NOT_NULL_CONSTRAINT_VIOLATION"), NotNullViolationError),
        (ServerOperationError("check fail", sqlstate="23514"), CheckViolationError),
        (ServerOperationError("delta check", error_class="DELTA_VIOLATE_CONSTRAINT_WITH_VALUES"), CheckViolationError),
        (ServerOperationError("integrity", sqlstate="23000"), SQLSpecIntegrityError),
        (IntegrityError("constraint failed"), SQLSpecIntegrityError),
        (ServerOperationError("syntax err", sqlstate="42601"), SQLParsingError),
        (ServerOperationError("analysis err", sqlstate="42000"), SQLParsingError),
        (ServerOperationError("parse failed", error_class="PARSE_SYNTAX_ERROR"), SQLParsingError),
        (ProgrammingError("bad sql"), SQLParsingError),
        (ServerOperationError("overflow", sqlstate="22003"), SQLSpecDataError),
        (ServerOperationError("bad cast", error_class="CAST_INVALID_INPUT"), SQLSpecDataError),
        (ServerOperationError("range error", error_class="NUMERIC_VALUE_OUT_OF_RANGE"), SQLSpecDataError),
        (DataError("invalid value"), SQLSpecDataError),
        (ServerOperationError("warehouse error"), SQLSpecOperationalError),
        (RequestError("network hiccup"), SQLSpecOperationalError),
        (DatabaseError("db error"), SQLSpecOperationalError),
        (OperationalError("op error"), SQLSpecOperationalError),
        (NotSupportedError("unsupported"), SQLSpecOperationalError),
        (RuntimeError("fallback"), SQLSpecOperationalError),
    ],
)
def test_create_mapped_exception_matrix(error: BaseException, expected_type: type[SQLSpecError]) -> None:
    """Every Databricks error class, SQLSTATE, and HTTP status maps to the specified SQLSpecError."""
    mapped = create_mapped_exception(error)
    assert type(mapped) is expected_type
    assert mapped.__cause__ is error


def test_create_mapped_exception_query_id_and_logger() -> None:
    """Query ID is appended once and debug logging runs when logger is supplied."""
    logger = Mock()
    err = ServerOperationError("execution failed", context={"query-id": "q-12345", "http-status": "429"})
    mapped = create_mapped_exception(err, logger=logger)
    assert type(mapped) is SQLSpecOperationalError
    assert str(mapped) == "execution failed [query_id=q-12345]"
    assert mapped.__cause__ is err
    logger.debug.assert_called_once()
