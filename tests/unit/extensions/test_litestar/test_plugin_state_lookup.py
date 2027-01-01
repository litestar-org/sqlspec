"""Regression tests for SQLSpecPlugin key-lookup parity across state accessors."""

from typing import TYPE_CHECKING, Any, cast

import pytest
from litestar.config.app import AppConfig
from litestar.datastructures.state import State

from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.adapters.sqlite.config import SqliteConfig
from sqlspec.base import SQLSpec
from sqlspec.config import LitestarConfig
from sqlspec.extensions.litestar import LitestarConfig as PublicLitestarConfig
from sqlspec.extensions.litestar._utils import (
    _SCOPE_NAMESPACE,
    delete_sqlspec_scope_state,
    get_sqlspec_scope_state,
    set_sqlspec_scope_state,
)
from sqlspec.extensions.litestar.config import LitestarConfig as ExtensionLitestarConfig
from sqlspec.extensions.litestar.plugin import (
    DEFAULT_CONNECTION_KEY,
    DEFAULT_SESSION_KEY,
    ConnectionCleanupMiddleware,
    SQLSpecPlugin,
    _ConnectionCleanupTarget,
)

if TYPE_CHECKING:
    from litestar.types import HTTPScope

REPLICA_KEYS: "dict[str, Any]" = {
    "connection_key": "replica_connection",
    "pool_key": "replica_pool",
    "session_key": "replica_session",
}

ALIASED_KEYS: "dict[str, Any]" = {
    "connection_key": "aliased_connection",
    "pool_key": "aliased_pool",
    "session_key": "aliased_session",
}


def _build_initialized_plugin() -> SQLSpecPlugin:
    """Build a plugin and run on_app_init, which populates PluginConfigState.annotation."""
    sqlspec = SQLSpec()
    sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    plugin.on_app_init(AppConfig())
    return plugin


def _build_dual_plugin() -> "tuple[SQLSpecPlugin, AiosqliteConfig, AiosqliteConfig]":
    """Build a plugin holding two configurations of the same concrete type."""
    sqlspec = SQLSpec()
    primary = sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}, bind_key="primary"))
    replica = sqlspec.add_config(
        AiosqliteConfig(
            connection_config={"database": ":memory:"}, bind_key="replica", extension_config={"litestar": REPLICA_KEYS}
        )
    )
    return SQLSpecPlugin(sqlspec=sqlspec), primary, replica


def test_get_annotation_resolves_by_session_key() -> None:
    """get_annotation() must resolve the session key like get_config()/_get_plugin_state()."""
    plugin = _build_initialized_plugin()
    by_connection = plugin.get_annotation(DEFAULT_CONNECTION_KEY)
    by_session = plugin.get_annotation(DEFAULT_SESSION_KEY)
    assert by_session is by_connection


def test_get_config_and_get_annotation_agree_on_session_key() -> None:
    """Both accessors resolve the same config for the session key."""
    plugin = _build_initialized_plugin()
    config = plugin.get_config(DEFAULT_SESSION_KEY)
    assert plugin.get_config(DEFAULT_CONNECTION_KEY) is config
    assert plugin.get_annotation(DEFAULT_SESSION_KEY) is type(config)


def test_post_registration_identifiers_agree() -> None:
    """Bind key, unique config type, instance, and dependency keys resolve to one config."""
    sqlspec = SQLSpec()
    config = sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}, bind_key="primary"))
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    plugin.on_app_init(AppConfig())

    assert plugin.get_config("primary") is config
    assert plugin.get_config(AiosqliteConfig) is config
    assert plugin.get_config(config) is config
    assert plugin.get_config(DEFAULT_SESSION_KEY) is config
    assert plugin.get_config(DEFAULT_CONNECTION_KEY) is config


def test_distinct_bind_keys_resolve_before_registration() -> None:
    """Two configs of the same type stay distinguishable by bind key at construction."""
    plugin, primary, replica = _build_dual_plugin()
    assert plugin.get_config("primary") is primary
    assert plugin.get_config("replica") is replica


def test_distinct_bind_keys_resolve_after_registration() -> None:
    """Bind-key resolution is unchanged once on_app_init has run."""
    plugin, primary, replica = _build_dual_plugin()
    plugin.on_app_init(AppConfig())
    assert plugin.get_config("primary") is primary
    assert plugin.get_config("replica") is replica


def test_repeated_config_type_is_ambiguous_before_registration() -> None:
    """A repeated concrete type never falls back to first-match selection."""
    plugin, _, _ = _build_dual_plugin()
    with pytest.raises(KeyError) as exc_info:
        plugin.get_config(AiosqliteConfig)
    message = str(exc_info.value)
    assert "primary" in message
    assert "replica" in message


def test_repeated_config_type_is_ambiguous_after_registration() -> None:
    """Registration does not resolve the ambiguity of a repeated concrete type."""
    plugin, _, _ = _build_dual_plugin()
    plugin.on_app_init(AppConfig())
    with pytest.raises(KeyError) as exc_info:
        plugin.get_config(AiosqliteConfig)
    message = str(exc_info.value)
    assert "primary" in message
    assert "replica" in message


def test_unbound_config_type_ambiguity_lists_marker() -> None:
    """Configs without a bind key are reported with an explicit marker."""
    sqlspec = SQLSpec()
    sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    sqlspec.add_config(
        AiosqliteConfig(connection_config={"database": ":memory:"}, extension_config={"litestar": REPLICA_KEYS})
    )
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    with pytest.raises(KeyError, match="<unbound>"):
        plugin.get_config(AiosqliteConfig)


def test_bind_key_wins_over_colliding_dependency_key() -> None:
    """get_config() prefers a registry bind key while request accessors keep dependency-key meaning."""
    sqlspec = SQLSpec()
    aliased = sqlspec.add_config(
        AiosqliteConfig(
            connection_config={"database": ":memory:"},
            bind_key=DEFAULT_SESSION_KEY,
            extension_config={"litestar": ALIASED_KEYS},
        )
    )
    default = sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    plugin.on_app_init(AppConfig())

    assert plugin.get_config(DEFAULT_SESSION_KEY) is aliased
    assert plugin.get_config(default) is default

    scope = cast("HTTPScope", {"type": "http"})
    connection = object()
    set_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY, connection)
    assert plugin.provide_db_connection(DEFAULT_SESSION_KEY, State(), scope) is connection


@pytest.mark.parametrize("pop", [False, True])
def test_scope_state_reads_and_deletes_do_not_mutate_empty_scope(pop: bool) -> None:
    """Read-only lookups and deletes must leave scopes without _sqlspec completely untouched."""
    scope = cast("HTTPScope", {"type": "http"})
    sentinel = object()

    assert get_sqlspec_scope_state(scope, "missing", pop=pop) is None
    assert "state" not in scope
    assert _SCOPE_NAMESPACE not in scope
    assert get_sqlspec_scope_state(scope, "missing", default=sentinel, pop=pop) is sentinel
    assert "state" not in scope
    assert _SCOPE_NAMESPACE not in scope

    delete_sqlspec_scope_state(scope, "missing")
    assert "state" not in scope
    assert _SCOPE_NAMESPACE not in scope

    set_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY, "conn-value")
    assert _SCOPE_NAMESPACE not in scope
    assert _SCOPE_NAMESPACE in scope["state"]
    assert get_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY) == "conn-value"

    delete_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY)
    assert get_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY) is None

    set_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY, "conn-value-2")
    assert get_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY, pop=True) == "conn-value-2"
    assert get_sqlspec_scope_state(scope, DEFAULT_CONNECTION_KEY) is None


@pytest.mark.parametrize(
    ("config_factory", "expected_async", "expected_auto_begin"),
    [
        (lambda: SqliteConfig(connection_config={"database": ":memory:"}), False, False),
        (lambda: AiosqliteConfig(connection_config={"database": ":memory:"}), True, False),
        (lambda: AsyncpgConfig(connection_config={"dsn": "postgresql://localhost/db"}), True, True),
    ],
    ids=["sqlite", "aiosqlite", "asyncpg"],
)
def test_plugin_config_state_precomputes_derived_keys_and_flags(
    config_factory: Any, expected_async: bool, expected_auto_begin: bool
) -> None:
    """PluginConfigState precomputes async flag, lazy-begin flag, and derived scope keys."""
    sqlspec = SQLSpec()
    cfg = sqlspec.add_config(config_factory())
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    state = plugin._plugin_configs[0]

    assert state.is_async is expected_async
    assert state.auto_begin_on_write is expected_auto_begin
    assert state.connection_ctx_key == f"{DEFAULT_CONNECTION_KEY}_ctx"
    assert state.connection_session_key == f"{DEFAULT_CONNECTION_KEY}_session"
    assert state.session_instance_key == f"{DEFAULT_SESSION_KEY}_instance"
    assert state.deferred_session_key == f"{DEFAULT_SESSION_KEY}_deferred"
    assert state.tenant_payload_key == f"{DEFAULT_CONNECTION_KEY}_tenant_payload"
    assert state.resolved_tenant_key == f"_sqlspec_resolved_tenant_{id(cfg)}"
    assert state.tenant_receipt_keys == ("_sqlspec_tenant_context_db_session", "_sqlspec_tenant_context_db_connection")

    target = _ConnectionCleanupTarget(
        connection_key=DEFAULT_CONNECTION_KEY,
        session_key=DEFAULT_SESSION_KEY,
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
        is_async=state.is_async,
        auto_begin_on_write=state.auto_begin_on_write,
    )
    assert target.ctx_scope_key == f"{DEFAULT_CONNECTION_KEY}_ctx"
    assert target.session_scope_key == f"{DEFAULT_SESSION_KEY}_instance"
    assert target.deferred_scope_key == f"{DEFAULT_SESSION_KEY}_deferred"
    assert target.stream_deferred_scope_key == f"{DEFAULT_CONNECTION_KEY}_stream_deferred"
    assert target.lock_scope_key == f"{DEFAULT_CONNECTION_KEY}_lock"
    assert target.should_commit(200) is True
    assert target.should_commit(500) is False
    assert target.should_commit(None) is False


async def test_cleanup_middleware_non_db_request_leaves_scope_untouched_and_allocates_no_locks(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Non-DB requests through ConnectionCleanupMiddleware neither mutate scope nor allocate asyncio.Lock."""
    import asyncio

    lock_calls = 0
    real_lock = asyncio.Lock

    def tracking_lock() -> asyncio.Lock:
        nonlocal lock_calls
        lock_calls += 1
        return real_lock()

    monkeypatch.setattr(asyncio, "Lock", tracking_lock)

    target = _ConnectionCleanupTarget(
        connection_key=DEFAULT_CONNECTION_KEY,
        session_key=DEFAULT_SESSION_KEY,
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
    )

    async def non_db_app(_scope: Any, _receive: Any, send: Any) -> None:
        await send({"type": "http.response.start", "status": 200, "headers": []})
        await send({"type": "http.response.body", "body": b"ok", "more_body": False})

    middleware = ConnectionCleanupMiddleware(targets=(target,))
    scope = cast("HTTPScope", {"type": "http", "state": {}})

    async def noop_receive() -> dict[str, str]:
        return {"type": "http.request"}

    async def noop_send(_message: Any) -> None:
        return None

    await middleware(cast("Any", non_db_app))(cast("Any", scope), cast("Any", noop_receive), cast("Any", noop_send))
    assert _SCOPE_NAMESPACE not in scope
    assert _SCOPE_NAMESPACE not in scope["state"]
    assert lock_calls == 0


def test_litestar_config_reexports() -> None:
    assert PublicLitestarConfig is LitestarConfig
    assert ExtensionLitestarConfig is LitestarConfig
