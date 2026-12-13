"""Test _ConfigState dataclass for Starlette extension."""

from typing import TYPE_CHECKING, Any, cast
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import (
    TENANT_RECEIPT_KEY,
    build_tenant_receipt_keys,
    has_tenant_strategy,
    should_auto_begin_on_write,
    uses_request_routing,
)
from sqlspec.extensions.starlette import SQLSpecConfigState

if TYPE_CHECKING:
    from collections.abc import Callable


def test_config_state_creation() -> None:
    """Test _ConfigState dataclass creation."""
    mock_config = MagicMock()

    state = SQLSpecConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    assert state.config is mock_config
    assert state.connection_key == "db_connection"
    assert state.pool_key == "db_pool"
    assert state.session_key == "db_session"
    assert state.commit_mode == "manual"
    assert state.extra_commit_statuses is None
    assert state.extra_rollback_statuses is None


def test_config_state_with_extra_statuses() -> None:
    """Test _ConfigState with extra commit and rollback statuses."""
    mock_config = MagicMock()
    extra_commit = {201, 202}
    extra_rollback = {409, 418}

    state = SQLSpecConfigState(
        config=mock_config,
        connection_key="conn",
        pool_key="pool",
        session_key="session",
        commit_mode="autocommit",
        extra_commit_statuses=extra_commit,
        extra_rollback_statuses=extra_rollback,
        disable_di=False,
    )

    assert state.extra_commit_statuses == extra_commit
    assert state.extra_rollback_statuses == extra_rollback


def test_config_state_rejects_conflicting_extra_statuses() -> None:
    """Test extra commit and rollback statuses cannot overlap."""
    mock_config = MagicMock()

    with pytest.raises(ImproperConfigurationError) as exc_info:
        SQLSpecConfigState(
            config=mock_config,
            connection_key="conn",
            pool_key="pool",
            session_key="session",
            commit_mode="autocommit",
            extra_commit_statuses={418},
            extra_rollback_statuses={418},
            disable_di=False,
        )

    assert "must not share" in str(exc_info.value)


def test_config_state_commit_modes() -> None:
    """Test _ConfigState with different commit modes."""
    mock_config = MagicMock()

    for mode in ["manual", "autocommit", "autocommit_include_redirect"]:
        state = SQLSpecConfigState(
            config=mock_config,
            connection_key="conn",
            pool_key="pool",
            session_key="session",
            commit_mode=mode,  # type: ignore[arg-type]
            extra_commit_statuses=None,
            extra_rollback_statuses=None,
            disable_di=False,
        )
        assert state.commit_mode == mode


@pytest.mark.parametrize("extractor", [123, "tenant", False])
def test_config_state_rejects_invalid_tenant_extractor(extractor: object) -> None:
    with pytest.raises(ImproperConfigurationError, match="tenant_extractor"):
        SQLSpecConfigState(
            config=MagicMock(),
            connection_key="conn",
            pool_key="pool",
            session_key="session",
            commit_mode="manual",
            extra_commit_statuses=None,
            extra_rollback_statuses=None,
            disable_di=False,
            tenant_extractor=cast("Callable[[Any], Any]", extractor),
        )


@pytest.mark.parametrize(
    ("config_factory", "expected_is_async", "expected_auto_begin"),
    [
        (lambda: SqliteConfig(connection_config={"database": ":memory:"}), False, False),
        (lambda: AiosqliteConfig(connection_config={"database": ":memory:"}), True, False),
        (lambda: DuckDBConfig(connection_config={"database": ":memory:"}), False, True),
        (lambda: AsyncpgConfig(), True, True),
    ],
)
@pytest.mark.parametrize("commit_mode", ["manual", "autocommit", "autocommit_include_redirect"])
def test_config_state_precomputes_async_auto_begin_and_derived_keys(
    config_factory: "Callable[[], Any]", expected_is_async: bool, expected_auto_begin: bool, commit_mode: str
) -> None:
    """SQLSpecConfigState precomputes async flag, lazy-begin arming, and derived keys in __post_init__."""
    config = config_factory()
    state = SQLSpecConfigState(
        config=config,
        connection_key="primary_conn",
        pool_key="primary_pool",
        session_key="primary_sess",
        commit_mode=cast("Any", commit_mode),
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    assert state.is_async is expected_is_async
    assert state.is_async is bool(config.is_async)
    assert state.auto_begin_on_write is expected_auto_begin
    assert state.auto_begin_on_write is should_auto_begin_on_write(config, commit_mode)
    assert state.session_instance_key == "primary_sess_instance"
    assert state.deferred_session_key == "primary_sess_deferred"
    assert state.deferred_connection_key == "sqlspec_pending_connection_primary_conn"
    assert state.response_completion_key == "sqlspec_response_owner_primary_conn"
    assert state.tenant_receipt_keys == build_tenant_receipt_keys(("primary_sess", "primary_conn"))


@pytest.mark.parametrize(
    ("driver_features", "expected_tenant"),
    [
        ({}, False),
        ({"tenant_strategy": None}, False),
        ({"tenant_strategy": False}, False),
        ({"tenant_strategy": "rls"}, True),
    ],
)
def test_config_state_precomputes_tenant_strategy_and_bind_receipt_keys(
    driver_features: "dict[str, Any]", expected_tenant: bool
) -> None:
    """SQLSpecConfigState precomputes tenant strategy presence and ordered tenant receipt keys."""
    config = AsyncpgConfig(bind_key="tenant_db", driver_features=driver_features)
    state = SQLSpecConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    assert state.has_tenant_strategy is expected_tenant
    assert state.has_tenant_strategy is has_tenant_strategy(config)
    assert state.tenant_receipt_keys == (
        f"{TENANT_RECEIPT_KEY}_db_session",
        f"{TENANT_RECEIPT_KEY}_db_connection",
        f"{TENANT_RECEIPT_KEY}_tenant_db",
        TENANT_RECEIPT_KEY,
    )


@pytest.mark.parametrize(
    ("routing_header", "primary_pin_cookie", "default_routing_mode", "enable_routing_middleware", "expected"),
    [
        (None, None, "auto", True, False),
        ("X-Sqlspec-Route", None, "auto", True, True),
        (None, "sqlspec_pin", "auto", True, True),
        (None, None, "primary", True, True),
        ("X-Sqlspec-Route", "sqlspec_pin", "primary", False, False),
    ],
)
def test_config_state_precomputes_request_routing_flags(
    routing_header: "str | None",
    primary_pin_cookie: "str | None",
    default_routing_mode: str,
    enable_routing_middleware: bool,
    expected: bool,
) -> None:
    """SQLSpecConfigState precomputes routing enablement and lowercased routing header bytes."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    state = SQLSpecConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
        default_routing_mode=default_routing_mode,
        enable_routing_middleware=enable_routing_middleware,
        routing_header=routing_header,
        primary_pin_cookie=primary_pin_cookie,
        primary_pin_secret="test-token-placeholder" if primary_pin_cookie else None,
    )

    assert state.uses_request_routing is expected
    assert state.uses_request_routing is uses_request_routing(state)
    expected_bytes = routing_header.lower().encode("ascii") if routing_header else None
    assert state.routing_header_bytes == expected_bytes
