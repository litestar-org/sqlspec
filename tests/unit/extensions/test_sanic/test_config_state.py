"""Tests for Sanic extension configuration state."""

from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.base import SQLSpec
from sqlspec.core import CorrelationExtractor, StatementConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import (
    TENANT_RECEIPT_KEY,
    build_tenant_receipt_keys,
    has_tenant_strategy,
    should_auto_begin_on_write,
    uses_request_routing,
)
from sqlspec.extensions.sanic import SanicConfigState, SQLSpecPlugin
from sqlspec.utils.correlation import CorrelationContext


def test_config_state_creation() -> None:
    """SanicConfigState should preserve configured context keys."""
    mock_config = MagicMock()
    state = SanicConfigState(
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
    assert state.sqlcommenter_framework == "sanic"


def test_config_state_rejects_conflicting_extra_statuses() -> None:
    """Extra commit and rollback statuses cannot overlap."""
    mock_config = MagicMock()
    with pytest.raises(ImproperConfigurationError) as exc_info:
        SanicConfigState(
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


def test_duplicate_context_keys_are_rejected() -> None:
    """Each configured Sanic context key should be unique across configs."""
    mock_config = MagicMock()
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={}))
    state_one = SanicConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
    state_two = SanicConfigState(
        config=mock_config,
        connection_key="other_connection",
        pool_key="db_pool",
        session_key="other_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
    plugin._config_states = [state_one, state_two]
    with pytest.raises(ImproperConfigurationError) as exc_info:
        plugin._ensure_unique_keys()
    assert "Duplicate context keys" in str(exc_info.value)


@pytest.mark.parametrize(
    ("supports_connection_pooling", "expected_pool_key_prefix"), [(True, "db_pool"), (False, "_db_pool_")]
)
def test_pool_key_defaults_handle_pooled_and_non_pooled_configs(
    supports_connection_pooling: bool, expected_pool_key_prefix: str
) -> None:
    """Non-pooled configs should get isolated pool keys for duplicate-key validation."""
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={}))
    config = MagicMock()
    config.supports_connection_pooling = supports_connection_pooling
    config.extension_config = {"sanic": {}}
    settings = plugin._extract_extension_settings(config)
    assert settings["pool_key"].startswith(expected_pool_key_prefix)


pytestmark = pytest.mark.anyio


def _make_config(*, enable_correlation: bool = False) -> MagicMock:
    config = MagicMock()
    config.supports_connection_pooling = True
    config.extension_config = {
        "sanic": {
            "disable_di": True,
            "enable_correlation_middleware": enable_correlation,
            "enable_sqlcommenter_middleware": False,
        }
    }
    return config


def _make_request(correlation_id: str) -> SimpleNamespace:
    return SimpleNamespace(
        app=SimpleNamespace(ctx=SimpleNamespace()),
        ctx=SimpleNamespace(),
        endpoint=None,
        headers={"x-request-id": correlation_id},
        path="/test",
        uri_template=None,
    )


def test_extractor_init_sanic_plugin_extractor_is_none_when_correlation_disabled() -> None:
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": _make_config(enable_correlation=False)}))
    assert plugin._extractor is None


def test_extractor_init_sanic_plugin_builds_extractor_when_correlation_enabled() -> None:
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": _make_config(enable_correlation=True)}))
    assert isinstance(plugin._extractor, CorrelationExtractor)


async def test_extractor_init_sanic_plugin_reuses_same_extractor_across_requests() -> None:
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={"default": _make_config(enable_correlation=True)}))
    extractor_id = id(plugin._extractor)
    try:
        for index in range(5):
            request = _make_request(f"request-{index}")
            plugin._set_correlation_context(request)
            assert CorrelationContext.get() == f"request-{index}"
            assert id(plugin._extractor) == extractor_id
            plugin._restore_correlation_context(request, SimpleNamespace(headers={}))
    finally:
        CorrelationContext.clear()


def test_config_state_by_key_unknown_key_raises_value_error() -> None:
    """Unknown session keys should raise ValueError with the Sanic message."""
    plugin = SQLSpecPlugin(MagicMock(spec=SQLSpec, configs={}))
    with pytest.raises(ValueError, match="No configuration found with session_key: missing"):
        plugin._config_state_by_key("missing")


@pytest.mark.parametrize(
    ("config_factory", "expected_is_async", "expected_auto_begin", "commit_mode"),
    [
        (lambda: SqliteConfig(connection_config={"database": ":memory:"}), False, False, "autocommit"),
        (lambda: AiosqliteConfig(connection_config={"database": ":memory:"}), True, False, "autocommit"),
        (lambda: AsyncpgConfig(), True, True, "autocommit"),
        (lambda: AsyncpgConfig(), True, True, "manual"),
        (lambda: AsyncpgConfig(), True, True, "autocommit_include_redirect"),
    ],
)
def test_config_state_precomputes_async_lazy_begin_and_request_keys(
    config_factory: "Callable[[], Any]", expected_is_async: bool, expected_auto_begin: bool, commit_mode: str
) -> None:
    """SanicConfigState precomputes async flag, lazy-begin arming, and derived request keys."""
    config = config_factory()
    state = SanicConfigState(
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
    assert state.deferred_key == "primary_conn_deferred_tenant"
    assert state.connection_manager_key == "primary_conn_context_manager"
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
def test_config_state_precomputes_tenant_strategy_and_bind_receipt_keys(
    driver_features: "dict[str, Any]", expected_tenant: bool
) -> None:
    """SanicConfigState precomputes tenant strategy presence and ordered tenant receipt keys."""
    config = AsyncpgConfig(bind_key="tenant_db", driver_features=driver_features)
    state = SanicConfigState(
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
    (
        "routing_header",
        "primary_pin_cookie",
        "default_routing_mode",
        "enable_routing_middleware",
        "enable_sqlcommenter",
        "expected_routing",
    ),
    [
        (None, None, "auto", True, False, False),
        ("X-Sqlspec-Route", None, "auto", True, True, True),
        (None, "sqlspec_pin", "auto", True, True, True),
        (None, None, "primary", True, False, True),
        ("X-Sqlspec-Route", "sqlspec_pin", "primary", False, True, False),
    ],
)
def test_config_state_precomputes_request_routing_and_sqlcommenter_flags(
    routing_header: "str | None",
    primary_pin_cookie: "str | None",
    default_routing_mode: str,
    enable_routing_middleware: bool,
    enable_sqlcommenter: bool,
    expected_routing: bool,
) -> None:
    """SanicConfigState precomputes routing enablement and SQLCommenter state."""
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        statement_config=StatementConfig(enable_sqlcommenter=enable_sqlcommenter),
    )
    state = SanicConfigState(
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

    assert state.uses_request_routing is expected_routing
    assert state.uses_request_routing is uses_request_routing(state)
    assert state.enables_sqlcommenter is enable_sqlcommenter
