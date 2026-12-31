"""Snowflake option precedence and connection normalization boundaries."""

from pathlib import Path

import pytest

from sqlspec.adapters.snowflake.core import normalize_connection_params
from sqlspec.exceptions import ImproperConfigurationError


def test_explicit_username_and_session_settings_override_extra() -> None:
    options = {
        "username": "explicit",
        "query_tag": "top-level",
        "session_parameters": {"QUERY_TAG": "session"},
        "extra": {"user": "extra", "query_tag": "extra", "request_timeout": 12},
    }
    normalized = normalize_connection_params(options)
    assert normalized == {
        "user": "explicit",
        "request_timeout": 12,
        "session_parameters": {"QUERY_TAG": "session"},
        "paramstyle": "qmark",
    }
    assert options["username"] == "explicit"


def test_okta_url_and_profile_paths() -> None:
    normalized = normalize_connection_params({
        "auth_type": "okta",
        "authenticator": "https://acme.okta.com",
        "connections_file_path": Path("profiles.toml"),
        "token_file_path": Path("token.txt"),
    })
    assert normalized == {
        "authenticator": "https://acme.okta.com",
        "connections_file_path": "profiles.toml",
        "token_file_path": "token.txt",
        "paramstyle": "qmark",
    }


def test_okta_rejects_untrusted_authenticator_host() -> None:
    with pytest.raises(ImproperConfigurationError):
        normalize_connection_params({"auth_type": "okta", "authenticator": "https://acme.example.com"})


def test_file_passphrase_preserves_non_utf8_bytes() -> None:
    normalized = normalize_connection_params({"private_key_file": "key.p8", "private_key_passphrase": b"\xff"})
    assert normalized["private_key_password"] == b"\xff"
    assert "private_key_file_pwd" not in normalized


def test_explicit_account_suppresses_default_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SNOWFLAKE_DEFAULT_CONNECTION_NAME", "default-profile")
    assert normalize_connection_params({"account": "org-acct"}) == {"account": "org-acct", "paramstyle": "qmark"}


@pytest.mark.parametrize(
    ("auth_type", "expected"),
    [
        ("pat_with_external_session", "PAT_WITH_EXTERNAL_SESSION"),
        ("PAT_WITH_EXTERNAL_SESSION", "PAT_WITH_EXTERNAL_SESSION"),
        ("oauth_authorization_code", "OAUTH_AUTHORIZATION_CODE"),
        ("oauth_client_credentials", "OAUTH_CLIENT_CREDENTIALS"),
    ],
)
def test_snowflake_new_auth_aliases(auth_type: str, expected: str) -> None:
    """New Snowflake 5.4.0 authenticator aliases resolve to canonical names."""
    normalized = normalize_connection_params({"auth_type": auth_type})
    assert normalized["authenticator"] == expected


def test_snowflake_pat_with_external_session_uses_token_for_provider() -> None:
    """PAT_WITH_EXTERNAL_SESSION routes auth_token_provider output to token rather than password."""
    normalized = normalize_connection_params({
        "auth_type": "PAT_WITH_EXTERNAL_SESSION",
        "auth_token_provider": lambda: "ext-pat-tok",
    })
    assert normalized["token"] == "ext-pat-tok"
    assert "password" not in normalized


@pytest.mark.parametrize(
    "conflicting_config",
    [
        pytest.param({"auth_type": "password", "private_key_file": "key.p8"}, id="password-and-key-file"),
        pytest.param({"auth_type": "password", "private_key": b"der-bytes"}, id="password-and-key-bytes"),
        pytest.param(
            {"auth_type": "pat", "auth_token_provider": lambda: "tok", "token_file_path": "/tmp/tok"},
            id="token-provider-and-token-file-path",
        ),
    ],
)
def test_snowflake_rejects_conflicting_auth_combinations(conflicting_config: dict[str, object]) -> None:
    """Conflicting password+key and token-provider+token-file combinations raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        normalize_connection_params(conflicting_config)


def test_snowflake_preserves_explicit_application_none() -> None:
    """Explicit application=None is preserved instead of stripped as unset."""
    assert normalize_connection_params({"account": "acct", "application": None})["application"] is None
    assert normalize_connection_params({"account": "acct", "extra": {"application": None}})["application"] is None


def test_snowflake_derive_pool_clears_canonical_private_key_password() -> None:
    """Overriding private_key_passphrase clears inherited private_key_password."""
    from sqlspec.adapters.snowflake.core import merge_snowflake_derive_overrides

    derived = merge_snowflake_derive_overrides(
        {"private_key_file": "k.p8", "private_key_password": "old"}, {"private_key_passphrase": "new"}
    )
    assert "private_key_password" not in derived
    assert derived["private_key_passphrase"] == "new"


def test_snowflake_replica_url_scheme_is_case_insensitive() -> None:
    """Uppercase SNOWFLAKE:// replica URLs are parsed as URLs rather than warehouse names."""
    from sqlspec.adapters.snowflake.config import SnowflakeConfig

    primary = SnowflakeConfig(connection_config={"account": "primary", "user": "svc"})
    replica = primary._build_replica_spec_overrides("SNOWFLAKE://reader.acct/analytics/public")  # pyright: ignore[reportPrivateUsage]
    assert replica["connection_config_overrides"]["account"] == "reader.acct"
    assert replica["connection_config_overrides"]["database"] == "analytics"
    assert replica["connection_config_overrides"]["schema"] == "public"
