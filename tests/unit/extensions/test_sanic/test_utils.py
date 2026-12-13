"""Tests for Sanic extension context utilities."""

from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import LAZY_BEGIN_ADAPTERS
from sqlspec.extensions.sanic import SanicConfigState, get_connection_from_request, get_or_create_db_session
from sqlspec.extensions.sanic._utils import (
    _LAZY_BEGIN_ADAPTERS,
    get_context_value,
    get_request_tenant,
    pop_context_value,
    set_context_value,
    set_request_tenant,
)
from sqlspec.utils.tenant import TenantContextPayload


def test_context_set_get_pop() -> None:
    """Sanic ctx helpers should use attribute storage."""
    ctx = SimpleNamespace()
    value = object()

    set_context_value(ctx, "db_connection", value)

    assert get_context_value(ctx, "db_connection") is value
    assert pop_context_value(ctx, "db_connection") is value
    assert pop_context_value(ctx, "db_connection") is None


def test_get_connection_from_request() -> None:
    """get_connection_from_request should read request.ctx."""
    connection = object()
    request = SimpleNamespace(ctx=SimpleNamespace(db_connection=connection))
    config_state = _make_state()

    result = get_connection_from_request(request, config_state)

    assert result is connection


def test_get_connection_from_request_raises_when_missing() -> None:
    """Missing request connections should raise a SQLSpec configuration error."""
    request = SimpleNamespace(ctx=SimpleNamespace())
    config_state = _make_state()

    with pytest.raises(ImproperConfigurationError) as exc_info:
        get_connection_from_request(request, config_state)

    assert "db_connection" in str(exc_info.value)


def test_get_or_create_session_creates_and_caches_session() -> None:
    """get_or_create_db_session should cache one driver instance per request."""
    connection = object()
    request = SimpleNamespace(ctx=SimpleNamespace(db_connection=connection))
    config = MagicMock()
    config.driver_type = MagicMock()
    config.statement_config = {"test": "config"}
    config.driver_features = {"feature": True}
    config_state = _make_state(config=config)

    session = get_or_create_db_session(request, config_state)
    cached_session = get_or_create_db_session(request, config_state)

    assert cached_session is session
    config.driver_type.assert_called_once_with(
        connection=connection, statement_config={"test": "config"}, driver_features={"feature": True}
    )


def test_sanic_utils_reexports_shared_lazy_begin_adapters() -> None:
    """Sanic utils should re-export the shared LAZY_BEGIN_ADAPTERS set from _web_common."""
    assert _LAZY_BEGIN_ADAPTERS is LAZY_BEGIN_ADAPTERS


def test_set_request_tenant_merges_variables() -> None:
    """set_request_tenant merges extra variables onto an existing TenantContextPayload."""
    request = SimpleNamespace(ctx=SimpleNamespace())
    config_state = _make_state()
    base = TenantContextPayload("tenant-a", variables={"role": "reader"})

    stored = set_request_tenant(request, base, variables={"region": "us"}, key="db_session")

    assert stored == TenantContextPayload("tenant-a", variables={"role": "reader", "region": "us"})
    assert get_request_tenant(request, config_state) == stored


@pytest.mark.parametrize(
    ("config_factory", "commit_mode", "expect_auto_begin"),
    [
        (lambda: SqliteConfig(connection_config={"database": ":memory:"}), "autocommit", False),
        (AsyncpgConfig, "autocommit", True),
        (AsyncpgConfig, "manual", True),
    ],
)
def test_get_or_create_db_session_arms_auto_begin_from_state(
    config_factory: Any, commit_mode: str, expect_auto_begin: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """get_or_create_db_session arms _auto_begin_on_write using precomputed config_state.auto_begin_on_write."""
    config = config_factory()
    monkeypatch.setattr(config, "_prepare_driver", lambda drv: drv)
    request = SimpleNamespace(ctx=SimpleNamespace(db_connection=MagicMock()))
    state = SanicConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode=cast("Any", commit_mode),
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    session = get_or_create_db_session(request, state)

    assert session._auto_begin_on_write is expect_auto_begin


def _make_state(config: MagicMock | None = None) -> SanicConfigState:
    return SanicConfigState(
        config=config or MagicMock(),
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
