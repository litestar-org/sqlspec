"""Snowflake configuration and authentication normalization tests."""

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from sqlspec.adapters.snowflake.config import SnowflakeConfig
from sqlspec.adapters.snowflake.core import apply_driver_features, build_statement_config, normalize_connection_params
from sqlspec.core import ParameterStyle
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.correlation import CorrelationContext


@pytest.mark.parametrize(
    ("auth_type", "expected"),
    [
        ("snowflake", "snowflake"),
        ("password", "snowflake"),
        ("jwt", "SNOWFLAKE_JWT"),
        ("keypair", "SNOWFLAKE_JWT"),
        ("pat", "PROGRAMMATIC_ACCESS_TOKEN"),
        ("wif", "WORKLOAD_IDENTITY"),
        ("oauth", "oauth"),
        ("mfa", "username_password_mfa"),
        ("externalbrowser", "externalbrowser"),
    ],
)
def test_authentication_aliases(auth_type: str, expected: str) -> None:
    assert normalize_connection_params({"auth_type": auth_type}) == {"authenticator": expected, "paramstyle": "qmark"}


@pytest.mark.parametrize(
    "options",
    [
        {"auth_type": "unknown"},
        {"auth_type": "okta"},
        {"auth_type": "jwt", "authenticator": "oauth"},
        {"workload_identity_provider": "unknown"},
        {"auth_token_provider": "token"},
        {"auth_token_provider": lambda: ""},
        {"paramstyle": "unknown"},
        {"session_parameters": "QUERY_TAG=x"},
    ],
)
def test_invalid_connection_options(options: dict[str, Any]) -> None:
    with pytest.raises(ImproperConfigurationError):
        normalize_connection_params(options)


def test_rotating_workload_identity_tokens_and_session_options() -> None:
    tokens = iter(["token-one", "token-two"])
    source = {
        "username": "service",
        "auth_type": "wif",
        "auth_token_provider": lambda: next(tokens),
        "workload_identity_provider": "gcp",
        "workload_identity_impersonation_path": "svc@example.com",
        "query_tag": "default",
        "timezone": "UTC",
        "session_parameters": {"QUERY_TAG": "explicit"},
        "pool_max_size": 2,
        "extra": {"application": "test", "user": "ignored"},
    }
    first, second = normalize_connection_params(source), normalize_connection_params(source)
    assert first["token"] == "token-one"
    assert second["token"] == "token-two"
    assert first["authenticator"] == "WORKLOAD_IDENTITY"
    assert first["workload_identity_provider"] == "GCP"
    assert first["workload_identity_impersonation_path"] == ["svc@example.com"]
    assert first["session_parameters"] == {"QUERY_TAG": "explicit", "TIMEZONE": "UTC"}
    assert source["session_parameters"] == {"QUERY_TAG": "explicit"}
    assert source["pool_max_size"] == 2


def test_password_token_provider_and_profile_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKE_DEFAULT_CONNECTION_NAME", "profile")
    assert normalize_connection_params({"auth_token_provider": lambda: "secret"}) == {
        "password": "secret",
        "connection_name": "profile",
        "paramstyle": "qmark",
    }


def test_private_key_path_and_der() -> None:
    assert normalize_connection_params({"private_key": Path("/keys/key.p8"), "private_key_passphrase": "secret"}) == {
        "private_key_file": "/keys/key.p8",
        "private_key_password": "secret",
        "authenticator": "SNOWFLAKE_JWT",
        "paramstyle": "qmark",
    }
    assert normalize_connection_params({"private_key": b"der"})["private_key"] == b"der"


def test_pem_and_private_key_object_produce_identical_der() -> None:
    serialization = pytest.importorskip("cryptography.hazmat.primitives.serialization")
    rsa = pytest.importorskip("cryptography.hazmat.primitives.asymmetric.rsa")
    key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    pem = key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.BestAvailableEncryption(b"secret")
    ).decode()
    expected = key.private_bytes(
        serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()
    )
    assert (
        normalize_connection_params({"private_key": pem, "private_key_passphrase": "secret"})["private_key"] == expected
    )
    assert normalize_connection_params({"private_key": key})["private_key"] == expected

    pem_bytes = pem.encode("utf-8")
    encrypted_der = key.private_bytes(
        serialization.Encoding.DER, serialization.PrivateFormat.PKCS8, serialization.BestAvailableEncryption(b"secret")
    )
    assert (
        normalize_connection_params({"private_key": pem_bytes, "private_key_passphrase": "secret"})["private_key"]
        == expected
    )
    assert (
        normalize_connection_params({"private_key": encrypted_der, "private_key_passphrase": "secret"})["private_key"]
        == expected
    )
    assert (
        normalize_connection_params({"private_key": encrypted_der, "private_key_passphrase": b"secret"})["private_key"]
        == expected
    )


@pytest.mark.parametrize(
    ("paramstyle", "expected"),
    [
        ("qmark", ParameterStyle.QMARK),
        ("numeric", ParameterStyle.POSITIONAL_COLON),
        ("pyformat", ParameterStyle.POSITIONAL_PYFORMAT),
        ("format", ParameterStyle.POSITIONAL_PYFORMAT),
    ],
)
def test_binding_mode_profiles(paramstyle: str, expected: ParameterStyle) -> None:
    config = build_statement_config(paramstyle=paramstyle)
    assert config.dialect == "snowflake"
    assert config.parameter_config.default_execution_parameter_style == expected


def test_config_does_not_resolve_rotating_credentials_until_connect() -> None:
    calls: list[str] = []

    def token() -> str:
        calls.append("called")
        return "credential"

    config = SnowflakeConfig(
        connection_config={"account": "org-acct", "auth_type": "pat", "auth_token_provider": token}
    )
    assert calls == []
    assert config.statement_config.dialect == "snowflake"
    assert config.supports_transactional_ddl is False
    assert config.supports_native_arrow_export is True
    assert config.driver_features["enable_lowercase_column_names"] is True


def test_derive_pool_preserves_base_configuration_and_separates_pool() -> None:
    config = SnowflakeConfig(connection_config={"account": "org-acct", "warehouse": "DEFAULT"}, bind_key="primary")
    derived = config.derive_pool(role="ANALYST", warehouse="BI", bind_key="analytics")
    assert derived.connection_config == {"account": "org-acct", "warehouse": "BI", "role": "ANALYST"}
    assert derived.bind_key == "analytics"
    assert derived.connection_instance is None
    assert config.connection_config == {"account": "org-acct", "warehouse": "DEFAULT"}
    assert config.get_event_runtime_hints().poll_interval == 2.0


@pytest.mark.parametrize("threshold", [True, 0, -1, 1.5])
def test_stage_threshold_requires_positive_integer(threshold: object) -> None:
    with pytest.raises(ImproperConfigurationError, match="positive integer"):
        apply_driver_features(None, {"stage_parquet_threshold_rows": threshold})


@pytest.mark.parametrize(
    ("options", "expected_tag"),
    [
        ({"query_tag": "sales-report"}, "sales-report"),
        (
            {"query_tag": "ignored", "session_parameters": {"QUERY_TAG": "nested-report", "TIMEZONE": "Asia/Tokyo"}},
            "nested-report",
        ),
        ({"query_tag": "custom:tag/with spaces"}, "custom:tag/with spaces"),
    ],
)
def test_config_preserves_query_tag_when_correlating_cached_statements(
    monkeypatch: pytest.MonkeyPatch, snowflake_connection: Any, options: dict[str, Any], expected_tag: str
) -> None:
    connector = pytest.importorskip("snowflake.connector")
    connected: list[dict[str, Any]] = []

    def connect(**kwargs: Any) -> Any:
        connected.append(kwargs)
        snowflake_connection.config = SimpleNamespace(session_parameters=dict(kwargs.get("session_parameters", {})))
        snowflake_connection.is_closed = lambda: False
        snowflake_connection.close = lambda: None
        return snowflake_connection

    monkeypatch.setattr(connector, "connect", connect)
    snowflake_connection.default_result = {"description": [("ID", 0, None, None, 18, 0, False)], "rows": [(1,)]}
    config = SnowflakeConfig(
        connection_config=options,
        driver_features={"enable_query_tag_correlation": True},
        statement_config=build_statement_config().replace(enable_caching=True),
    )
    try:
        with config.provide_session() as session:
            for correlation_id in ("request-a", "request-b"):
                with CorrelationContext.context(correlation_id):
                    assert session.select("SELECT 1 AS ID") == [{"id": 1}]
            session.select("SELECT 1 AS ID")
        assert session.connection is _CLOSED_CONNECTION
        assert [call[2] for call in snowflake_connection.calls] == [
            {"_statement_params": {"QUERY_TAG": f"{expected_tag}:request-a"}},
            {"_statement_params": {"QUERY_TAG": f"{expected_tag}:request-b"}},
            {},
        ]
        expected_session = dict(options.get("session_parameters", {}))
        expected_session.setdefault("QUERY_TAG", options.get("query_tag"))
        assert connected[0]["session_parameters"] == expected_session
    finally:
        config.close_pool()


@pytest.mark.parametrize("session_source", ["config", "legacy"])
def test_named_profile_query_tag_is_preserved_for_correlation(
    monkeypatch: pytest.MonkeyPatch, snowflake_connection: Any, session_source: str
) -> None:
    connector = pytest.importorskip("snowflake.connector")

    def connect(**kwargs: Any) -> Any:
        assert kwargs["connection_name"] == "reporting"
        if session_source == "config":
            snowflake_connection.config = SimpleNamespace(session_parameters={"QUERY_TAG": "profile-report"})
        else:
            snowflake_connection._session_parameters = {"QUERY_TAG": "profile-report"}
        snowflake_connection.is_closed = lambda: False
        snowflake_connection.close = lambda: None
        return snowflake_connection

    monkeypatch.setattr(connector, "connect", connect)
    snowflake_connection.default_result = {"description": [("ID", 0, None, None, 18, 0, False)], "rows": [(1,)]}
    config = SnowflakeConfig(
        connection_config={"connection_name": "reporting"}, driver_features={"enable_query_tag_correlation": True}
    )
    try:
        with config.provide_session() as session, CorrelationContext.context("request-a"):
            session.select("SELECT 1 AS ID")
        assert session.connection is _CLOSED_CONNECTION
        assert snowflake_connection.calls[-1][2] == {"_statement_params": {"QUERY_TAG": "profile-report:request-a"}}
    finally:
        config.close_pool()


def test_derive_pool_routes_query_tag_to_session_parameters() -> None:
    """A derived pool forwards an overridden query tag to the connector session."""
    derived = SnowflakeConfig(connection_config={"account": "acct", "user": "u"}).derive_pool(query_tag="etl")

    assert derived.connection_config["query_tag"] == "etl"
    assert "query_tag" not in derived.driver_features
    assert normalize_connection_params(derived.connection_config)["session_parameters"]["QUERY_TAG"] == "etl"


def test_derive_aliases_replace_inherited_auth_and_session_settings() -> None:
    primary = SnowflakeConfig(
        connection_config={
            "account": "acct",
            "user": "writer",
            "auth_type": "jwt",
            "session_parameters": {"QUERY_TAG": "etl", "TIMEZONE": "America/New_York"},
        }
    )
    replica = primary.derive_pool(
        username="reader", auth_type="password", password="pw", query_tag="bi_ro", timezone="UTC"
    )
    assert replica.connection_config["user"] == "reader"
    assert "authenticator" not in replica.connection_config
    normalized = normalize_connection_params(replica.connection_config)
    assert normalized["session_parameters"] == {"QUERY_TAG": "bi_ro", "TIMEZONE": "UTC"}
    assert primary.connection_config["session_parameters"] == {"QUERY_TAG": "etl", "TIMEZONE": "America/New_York"}


def test_replica_warehouse_and_url_shorthands() -> None:
    primary = SnowflakeConfig(
        connection_config={"account": "acct", "user": "writer"},
        replicas=["COMPUTE_WH_RO", "snowflake://reader:pw@acct/db/public?warehouse=WH2&role=ANALYST"],
    )
    first, second = primary.replica_groups["default"].configs
    assert first.connection_config["warehouse"] == "COMPUTE_WH_RO"
    assert second.connection_config["warehouse"] == "WH2"
    assert second.connection_config["role"] == "ANALYST"
    assert second.connection_config["user"] == "reader"
    with pytest.raises(ImproperConfigurationError):
        SnowflakeConfig(
            connection_config={"account": "acct", "user": "writer"},
            replicas=["snowflake://reader:pw@acct/db/public?account=evil"],
        )
    with pytest.raises(ImproperConfigurationError):
        SnowflakeConfig(
            connection_config={"account": "acct", "user": "writer"},
            replicas=["snowflake://reader:pw@acct/db/public?port=notanint"],
        )
    typed = (
        SnowflakeConfig(
            connection_config={"account": "acct", "user": "writer"},
            replicas=["snowflake://reader:pw@acct/db/public?port=8443&ssl=true&validate_default_parameters=false"],
        )
        .replica_groups["default"]
        .configs[0]
    )
    assert typed.connection_config["port"] == 8443
    assert typed.connection_config["ssl"] is True
    assert typed.connection_config["validate_default_parameters"] is False
    with pytest.raises(ImproperConfigurationError):
        SnowflakeConfig(replicas=True)


def test_derived_auth_and_passphrase_aliases_do_not_mutate_parent_or_eagerly_resolve_tokens() -> None:
    calls: list[str] = []

    def token() -> str:
        calls.append("token")
        return "credential"

    primary = SnowflakeConfig(
        connection_config={
            "account": "acct",
            "user": "writer",
            "auth_type": "jwt",
            "private_key_file": "writer.pem",
            "private_key_file_pwd": "old",
            "session_parameters": {"QUERY_TAG": "parent"},
            "auth_token_provider": token,
        }
    )
    password = primary.derive_pool(auth_type="password", password="pw")
    assert normalize_connection_params(password.connection_config)["password"] == "pw"
    assert calls == []
    changed = primary.derive_pool(
        private_key_passphrase="new",
        query_tag="shortcut",
        connection_config_overrides={"session_parameters": {"QUERY_TAG": "explicit"}},
    )
    normalized = normalize_connection_params(changed.connection_config)
    assert normalized["private_key_password"] == "new"
    assert "private_key_file_pwd" not in normalized
    assert normalized["session_parameters"]["QUERY_TAG"] == "explicit"
    assert primary.connection_config["private_key_file_pwd"] == "old"
    assert primary.connection_config["session_parameters"]["QUERY_TAG"] == "parent"


@pytest.mark.parametrize(
    ("base_cfg", "override_cfg", "stale_key"),
    [
        ({"private_key_password": "old"}, {"private_key_file_pwd": "new"}, "private_key_password"),
        ({"extra": {"private_key_password": "old"}}, {"private_key_file_pwd": "new"}, "private_key_password"),
        ({"private_key_file_pwd": "old"}, {"private_key_password": "new"}, "private_key_file_pwd"),
        ({"extra": {"private_key_file_pwd": "old"}}, {"private_key_password": "new"}, "private_key_file_pwd"),
    ],
)
def test_derived_mixed_private_key_password_aliases_replace_stale_value(
    base_cfg: dict[str, Any], override_cfg: dict[str, Any], stale_key: str
) -> None:
    """Mixed private_key_file_pwd and private_key_password overrides drop the stale alias and emit canonical key."""
    primary = SnowflakeConfig(
        connection_config={"account": "acct", "user": "writer", "private_key_file": "writer.pem", **base_cfg}
    )
    derived = primary.derive_pool(connection_config_overrides=override_cfg)
    assert stale_key not in derived.connection_config
    assert stale_key not in derived.connection_config.get("extra", {})
    normalized = normalize_connection_params(derived.connection_config)
    assert normalized["private_key_password"] == "new"
    assert "private_key_file_pwd" not in normalized


def test_normalize_mixed_private_key_password_top_level_beats_extra() -> None:
    """Top-level private_key_file_pwd overrides extra private_key_password without emitting deprecated key."""
    normalized = normalize_connection_params({
        "account": "acct",
        "private_key_file": "writer.pem",
        "private_key_file_pwd": "new",
        "extra": {"private_key_password": "old"},
    })
    assert normalized["private_key_password"] == "new"
    assert "private_key_file_pwd" not in normalized


@pytest.mark.parametrize("extra_pwd_key", ["private_key_password", "private_key_file_pwd"])
def test_private_key_passphrase_beats_extra_password_aliases(extra_pwd_key: str) -> None:
    """Top-level private_key_passphrase overrides extra key password aliases in direct and derived configs."""
    direct = normalize_connection_params({
        "account": "acct",
        "private_key_file": "writer.pem",
        "private_key_passphrase": "new",
        "extra": {extra_pwd_key: "old"},
    })
    assert direct["private_key_password"] == "new"
    assert "private_key_file_pwd" not in direct

    primary = SnowflakeConfig(connection_config={"account": "acct", "user": "writer", "private_key_file": "writer.pem"})
    derived = primary.derive_pool(private_key_passphrase="new", extra={extra_pwd_key: "old", "role": "ANALYST"})
    assert extra_pwd_key not in derived.connection_config.get("extra", {})
    assert derived.connection_config["extra"] == {"role": "ANALYST"}
    normalized = normalize_connection_params(derived.connection_config)
    assert normalized["private_key_password"] == "new"
    assert "private_key_file_pwd" not in normalized


def test_derive_pool_honors_explicit_paramstyle_override() -> None:
    """SnowflakeConfig.derive_pool updates execution parameter style when paramstyle is overridden."""
    from sqlspec.core.parameters._types import ParameterStyle

    primary = SnowflakeConfig(connection_config={"account": "acct", "user": "writer", "paramstyle": "qmark"})
    assert primary.statement_config.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK

    pyformat_pool = primary.derive_pool(paramstyle="pyformat")
    assert (
        pyformat_pool.statement_config.parameter_config.default_execution_parameter_style
        == ParameterStyle.POSITIONAL_PYFORMAT
    )

    roundtrip = pyformat_pool.derive_pool(paramstyle="qmark")
    assert roundtrip.statement_config.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK
    assert primary.statement_config.parameter_config.default_execution_parameter_style == ParameterStyle.QMARK
