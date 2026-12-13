"""Tests for Flask configuration state."""

from typing import TYPE_CHECKING, Any

import pytest

from sqlspec import SQLSpec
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
from sqlspec.extensions.flask import FlaskConfigState, SQLSpecPlugin

if TYPE_CHECKING:
    from collections.abc import Callable


def test_should_commit_manual_mode() -> None:
    """Test should_commit in manual mode never commits."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert not state.should_commit(200)
    assert not state.should_commit(201)
    assert not state.should_commit(204)
    assert not state.should_commit(400)
    assert not state.should_commit(500)


def test_should_commit_autocommit_mode() -> None:
    """Test should_commit in autocommit mode commits on 2xx."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert state.should_commit(200)
    assert state.should_commit(201)
    assert state.should_commit(204)
    assert state.should_commit(299)

    assert not state.should_commit(300)
    assert not state.should_commit(301)
    assert not state.should_commit(400)
    assert not state.should_commit(500)


def test_should_commit_autocommit_include_redirect_mode() -> None:
    """Test should_commit in autocommit_include_redirect mode commits on 2xx-3xx."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="autocommit_include_redirect",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert state.should_commit(200)
    assert state.should_commit(201)
    assert state.should_commit(299)
    assert state.should_commit(300)
    assert state.should_commit(301)
    assert state.should_commit(302)
    assert state.should_commit(303)
    assert state.should_commit(399)

    assert not state.should_commit(400)
    assert not state.should_commit(404)
    assert not state.should_commit(500)


def test_should_commit_extra_commit_statuses() -> None:
    """Test extra_commit_statuses override default behavior."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="autocommit",
        extra_commit_statuses={404, 500},
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert state.should_commit(200)
    assert state.should_commit(404)
    assert state.should_commit(500)


def test_should_commit_extra_rollback_statuses() -> None:
    """Test extra_rollback_statuses override default behavior."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses={201},
        is_async=False,
        disable_di=False,
    )

    assert state.should_commit(200)
    assert not state.should_commit(201)


def test_config_state_rejects_conflicting_extra_statuses() -> None:
    """Test extra commit and rollback statuses cannot overlap."""
    with pytest.raises(ImproperConfigurationError) as exc_info:
        FlaskConfigState(
            config=None,  # type: ignore[arg-type]
            connection_key="conn",
            session_key="db",
            commit_mode="autocommit",
            extra_commit_statuses={418},
            extra_rollback_statuses={418},
            is_async=False,
            disable_di=False,
        )

    assert "must not share" in str(exc_info.value)


def test_should_rollback_manual_mode() -> None:
    """Test should_rollback in manual mode always rolls back uncommitted work."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="manual",
        extra_commit_statuses={200, 404},
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert state.should_rollback(200)
    assert state.should_rollback(400)
    assert state.should_rollback(404)
    assert state.should_rollback(500)
    assert not state.should_commit(200)
    assert not state.should_commit(404)


def test_should_rollback_autocommit_mode() -> None:
    """Test should_rollback in autocommit mode rolls back on non-2xx."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert not state.should_rollback(200)
    assert not state.should_rollback(201)

    assert state.should_rollback(300)
    assert state.should_rollback(301)
    assert state.should_rollback(400)
    assert state.should_rollback(500)


def test_should_rollback_autocommit_include_redirect_mode() -> None:
    """Test should_rollback in autocommit_include_redirect mode rolls back on non-2xx-3xx."""
    state = FlaskConfigState(
        config=None,  # type: ignore[arg-type]
        connection_key="conn",
        session_key="db",
        commit_mode="autocommit_include_redirect",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )

    assert not state.should_rollback(200)
    assert not state.should_rollback(300)

    assert state.should_rollback(400)
    assert state.should_rollback(500)


@pytest.mark.parametrize(
    ("config_factory", "expected_is_async", "expected_auto_begin"),
    [
        (
            lambda: SqliteConfig(
                connection_config={"database": ":memory:"},
                extension_config={"flask": {"session_key": "primary_sess", "connection_key": "primary_conn"}},
            ),
            False,
            False,
        ),
        (
            lambda: AiosqliteConfig(
                connection_config={"database": ":memory:"},
                extension_config={"flask": {"session_key": "primary_sess", "connection_key": "primary_conn"}},
            ),
            True,
            False,
        ),
        (
            lambda: DuckDBConfig(
                connection_config={"database": ":memory:"},
                extension_config={"flask": {"session_key": "primary_sess", "connection_key": "primary_conn"}},
            ),
            False,
            True,
        ),
        (
            lambda: AsyncpgConfig(
                extension_config={"flask": {"session_key": "primary_sess", "connection_key": "primary_conn"}}
            ),
            True,
            True,
        ),
    ],
)
@pytest.mark.parametrize("commit_mode", ["manual", "autocommit", "autocommit_include_redirect"])
def test_flask_config_state_precomputes_async_auto_begin_and_derived_keys(
    config_factory: "Callable[[], Any]", expected_is_async: bool, expected_auto_begin: bool, commit_mode: str
) -> None:
    """FlaskConfigState precomputes async flag, lazy-begin arming, and derived Flask g keys."""
    config = config_factory()
    config.extension_config["flask"]["commit_mode"] = commit_mode
    spec = SQLSpec()
    spec.add_config(config)
    state = SQLSpecPlugin(spec)._config_states[0]

    assert state.is_async is expected_is_async
    assert state.is_async is bool(config.is_async)
    assert state.auto_begin_on_write is expected_auto_begin
    assert state.auto_begin_on_write is should_auto_begin_on_write(config, commit_mode)
    assert state.session_cache_key == "sqlspec_session_cache_primary_sess"
    assert state.portal_session_key == "sqlspec_portal_session_primary_sess"
    assert state.connection_ctx_key == "primary_conn_ctx"
    assert state.tenant_payload_key == "primary_conn_tenant_payload"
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
def test_flask_config_state_precomputes_tenant_strategy_and_bind_receipt_keys(
    driver_features: "dict[str, Any]", expected_tenant: bool
) -> None:
    """FlaskConfigState precomputes tenant strategy presence and ordered tenant receipt keys."""
    config = AsyncpgConfig(bind_key="tenant_db", driver_features=driver_features)
    state = FlaskConfigState(
        config=config,
        connection_key="db_connection",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=True,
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
def test_flask_config_state_precomputes_request_routing_flags(
    routing_header: "str | None",
    primary_pin_cookie: "str | None",
    default_routing_mode: str,
    enable_routing_middleware: bool,
    expected: bool,
) -> None:
    """FlaskConfigState precomputes request routing enablement from config and routing options."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    state = FlaskConfigState(
        config=config,
        connection_key="db_connection",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
        default_routing_mode=default_routing_mode,
        enable_routing_middleware=enable_routing_middleware,
        routing_header=routing_header,
        primary_pin_cookie=primary_pin_cookie,
        primary_pin_secret="test-token-placeholder" if primary_pin_cookie else None,
    )

    assert state.uses_request_routing is expected
    assert state.uses_request_routing is uses_request_routing(state)
