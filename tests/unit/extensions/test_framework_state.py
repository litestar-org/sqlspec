"""Tests for framework-owned configuration state."""

import asyncio
import sqlite3
from dataclasses import fields
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.flask._state import FlaskConfigState
from sqlspec.extensions.sanic._state import SanicConfigState
from sqlspec.extensions.starlette._state import SQLSpecConfigState
from tests.unit.extensions._framework_apps import FRAMEWORKS, Access, serve

_STATE_TYPES = (FlaskConfigState, SanicConfigState, SQLSpecConfigState)

FrameworkState = FlaskConfigState | SanicConfigState | SQLSpecConfigState


def _state(
    commit_mode: str, extra_commit: "set[int] | None", extra_rollback: "set[int] | None"
) -> "list[FrameworkState]":
    states: list[FrameworkState] = []
    for state_type in _STATE_TYPES:
        state = cast("FrameworkState", object.__new__(state_type))
        state.commit_mode = cast("Any", commit_mode)
        state.extra_commit_statuses = extra_commit
        state.extra_rollback_statuses = extra_rollback
        states.append(state)
    return states


def _should_commit(
    status_code: int, commit_mode: str, extra_commit: "set[int] | None", extra_rollback: "set[int] | None"
) -> bool:
    results = {state.should_commit(status_code) for state in _state(commit_mode, extra_commit, extra_rollback)}
    assert len(results) == 1
    return results.pop()


def _should_rollback(
    status_code: int, commit_mode: str, extra_commit: "set[int] | None", extra_rollback: "set[int] | None"
) -> bool:
    results = {state.should_rollback(status_code) for state in _state(commit_mode, extra_commit, extra_rollback)}
    assert len(results) == 1
    return results.pop()


_COMMON_FIELDS = [
    "config",
    "connection_key",
    "pool_key",
    "session_key",
    "commit_mode",
    "extra_commit_statuses",
    "extra_rollback_statuses",
    "disable_di",
    "enable_correlation_middleware",
    "correlation_header",
    "correlation_headers",
    "auto_trace_headers",
    "enable_sqlcommenter_middleware",
]

_ALL_ADAPTER_SPECS: list[tuple[str, str, dict[str, Any], bool, bool]] = [
    ("adbc", "AdbcConfig", {}, True, False),
    ("aiomysql", "AiomysqlConfig", {}, False, False),
    ("aiosqlite", "AiosqliteConfig", {"connection_config": {"database": ":memory:"}}, False, False),
    ("arrow_odbc", "ArrowOdbcConfig", {"connection_config": {"connection_string": "Driver=test"}}, True, False),
    ("asyncmy", "AsyncmyConfig", {}, False, False),
    ("asyncpg", "AsyncpgConfig", {}, True, False),
    ("bigquery", "BigQueryConfig", {}, False, True),
    ("cockroach_asyncpg", "CockroachAsyncpgConfig", {}, True, False),
    ("cockroach_psycopg", "CockroachPsycopgSyncConfig", {}, False, False),
    ("databricks", "DatabricksConfig", {}, False, True),
    ("db2", "Db2SyncConfig", {}, True, False),
    ("duckdb", "DuckDBConfig", {}, True, False),
    ("mssql_python", "MssqlPythonConfig", {}, False, False),
    ("mysqlconnector", "MysqlConnectorSyncConfig", {}, False, False),
    ("oracledb", "OracleSyncConfig", {}, False, False),
    ("pg8000", "Pg8000Config", {}, True, False),
    ("psqlpy", "PsqlpyConfig", {}, True, False),
    ("psycopg", "PsycopgSyncConfig", {}, False, False),
    ("pydrda", "PydrdaSyncConfig", {}, True, False),
    ("pymssql", "PymssqlConfig", {}, False, False),
    ("pymysql", "PyMysqlConfig", {}, False, False),
    ("snowflake", "SnowflakeConfig", {}, True, False),
    ("spanner", "SpannerSyncConfig", {"connection_config": {"instance_id": "i", "database_id": "d"}}, False, True),
    ("sqlanywhere", "SqlanywhereConfig", {}, False, False),
    ("sqlite", "SqliteConfig", {"connection_config": {"database": ":memory:"}}, False, False),
    ("sybase", "SybaseConfig", {}, True, False),
    ("teradata", "TeradataConfig", {}, True, False),
]


def test_starlette_config_state_field_order() -> None:
    """SQLSpecConfigState preserves its positional fields and includes tenant extraction."""
    assert [f.name for f in fields(SQLSpecConfigState)] == [
        *_COMMON_FIELDS,
        "sqlcommenter_framework",
        "tenant_extractor",
        "tenant_receipt_keys",
        "replica_session_key",
        "replica_connection_key",
        "replica_pool_key",
        "routing_session_key",
        "default_routing_mode",
        "enable_routing_middleware",
        "routing_header",
        "primary_pin_cookie",
        "primary_pin_secret",
        "routing_header_bytes",
        "is_async",
        "auto_begin_on_write",
        "has_tenant_strategy",
        "uses_request_routing",
        "session_instance_key",
        "deferred_session_key",
        "deferred_connection_key",
        "response_completion_key",
    ]


def test_sanic_config_state_field_order() -> None:
    """SanicConfigState exposes its request tenant extractor after core fields."""
    assert [f.name for f in fields(SanicConfigState)] == [
        *_COMMON_FIELDS[:8],
        "tenant_extractor",
        "tenant_receipt_keys",
        *_COMMON_FIELDS[8:],
        "sqlcommenter_framework",
        "replica_session_key",
        "replica_connection_key",
        "replica_pool_key",
        "routing_session_key",
        "default_routing_mode",
        "enable_routing_middleware",
        "routing_header",
        "primary_pin_cookie",
        "primary_pin_secret",
        "is_async",
        "auto_begin_on_write",
        "has_tenant_strategy",
        "uses_request_routing",
        "enables_sqlcommenter",
        "session_instance_key",
        "deferred_session_key",
        "deferred_key",
        "connection_manager_key",
        "tenant_payload_key",
    ]


def test_flask_config_state_field_order() -> None:
    """FlaskConfigState exposes its request tenant extractor after core fields."""
    assert [f.name for f in fields(FlaskConfigState)] == [
        "config",
        "connection_key",
        "session_key",
        "commit_mode",
        "extra_commit_statuses",
        "extra_rollback_statuses",
        "is_async",
        "disable_di",
        "tenant_extractor",
        "tenant_receipt_keys",
        "extractor_takes_request",
        "enable_correlation_middleware",
        "correlation_header",
        "correlation_headers",
        "auto_trace_headers",
        "enable_sqlcommenter_middleware",
        "replica_session_key",
        "replica_connection_key",
        "routing_session_key",
        "default_routing_mode",
        "enable_routing_middleware",
        "routing_header",
        "primary_pin_cookie",
        "primary_pin_secret",
        "auto_begin_on_write",
        "has_tenant_strategy",
        "uses_request_routing",
        "session_cache_key",
        "portal_session_key",
        "connection_ctx_key",
        "tenant_payload_key",
    ]


def test_sqlcommenter_framework_defaults() -> None:
    """Each subclass keeps its framework-specific sqlcommenter default."""
    starlette_default = next(f for f in fields(SQLSpecConfigState) if f.name == "sqlcommenter_framework").default
    sanic_default = next(f for f in fields(SanicConfigState) if f.name == "sqlcommenter_framework").default
    assert starlette_default == "starlette"
    assert sanic_default == "sanic"


@pytest.mark.parametrize("status_code", [200, 204, 299, 300, 302, 399, 400, 500])
def test_should_commit_manual_mode_never_commits(status_code: int) -> None:
    """Manual mode never commits regardless of status code."""
    assert not _should_commit(status_code, "manual", None, None)


def test_should_commit_autocommit_mode_commits_2xx_only() -> None:
    """Autocommit mode commits on 2xx and rolls back everything else."""
    assert _should_commit(200, "autocommit", None, None)
    assert _should_commit(201, "autocommit", None, None)
    assert _should_commit(299, "autocommit", None, None)

    assert not _should_commit(300, "autocommit", None, None)
    assert not _should_commit(302, "autocommit", None, None)
    assert not _should_commit(400, "autocommit", None, None)
    assert not _should_commit(500, "autocommit", None, None)


def test_should_commit_autocommit_include_redirect_mode_commits_2xx_3xx() -> None:
    """Redirect-inclusive autocommit commits on 2xx-3xx."""
    assert _should_commit(200, "autocommit_include_redirect", None, None)
    assert _should_commit(300, "autocommit_include_redirect", None, None)
    assert _should_commit(302, "autocommit_include_redirect", None, None)
    assert _should_commit(399, "autocommit_include_redirect", None, None)

    assert not _should_commit(400, "autocommit_include_redirect", None, None)
    assert not _should_commit(500, "autocommit_include_redirect", None, None)


@pytest.mark.parametrize("commit_mode", ["autocommit", "autocommit_include_redirect"])
def test_should_commit_extra_commit_statuses_override(commit_mode: str) -> None:
    """Extra commit statuses force a commit in autocommit modes only."""
    assert _should_commit(404, commit_mode, {404}, None)
    assert _should_commit(500, commit_mode, {500}, None)


@pytest.mark.parametrize("status_code", [200, 302, 404, 500])
def test_manual_mode_ignores_extra_commit_and_rollback_statuses(status_code: int) -> None:
    """Manual mode never applies extra_commit_statuses or extra_rollback_statuses."""
    assert not _should_commit(status_code, "manual", {200, 302, 404, 500}, None)
    assert _should_rollback(status_code, "manual", {200, 302, 404, 500}, None)
    assert _should_rollback(status_code, "manual", None, {status_code})


@pytest.mark.parametrize("commit_mode", ["autocommit", "autocommit_include_redirect"])
def test_should_commit_extra_rollback_statuses_override(commit_mode: str) -> None:
    """Extra rollback statuses force a rollback in autocommit modes."""
    assert not _should_commit(200, commit_mode, None, {200})
    assert not _should_commit(201, commit_mode, None, {201})


def test_should_commit_extra_commit_takes_precedence_over_extra_rollback() -> None:
    """Extra commit statuses are checked before extra rollback statuses."""
    assert _should_commit(404, "autocommit", {404}, {418})
    assert not _should_commit(418, "autocommit", {404}, {418})


@pytest.mark.parametrize("status_code", [200, 300, 400, 500])
def test_should_rollback_manual_mode_always_rolls_back(status_code: int) -> None:
    """Manual mode rolls back uncommitted work regardless of status code."""
    assert _should_rollback(status_code, "manual", None, None)


def test_should_rollback_autocommit_mode_inverts_commit() -> None:
    """Autocommit mode rolls back any status that does not commit."""
    assert not _should_rollback(200, "autocommit", None, None)
    assert not _should_rollback(299, "autocommit", None, None)

    assert _should_rollback(300, "autocommit", None, None)
    assert _should_rollback(400, "autocommit", None, None)
    assert _should_rollback(500, "autocommit", None, None)


def test_should_rollback_autocommit_include_redirect_mode_inverts_commit() -> None:
    """Redirect-inclusive autocommit rolls back only 4xx and above."""
    assert not _should_rollback(200, "autocommit_include_redirect", None, None)
    assert not _should_rollback(302, "autocommit_include_redirect", None, None)

    assert _should_rollback(400, "autocommit_include_redirect", None, None)
    assert _should_rollback(500, "autocommit_include_redirect", None, None)


def test_should_rollback_respects_extra_statuses() -> None:
    """Extra status overrides feed through to the rollback decision."""
    assert not _should_rollback(404, "autocommit", {404}, None)
    assert _should_rollback(200, "autocommit", None, {200})


@pytest.mark.parametrize("state_type", _STATE_TYPES)
def test_read_and_routing_key_defaults(state_type: Any) -> None:
    defaults = {item.name: item.default for item in fields(state_type)}
    assert defaults["replica_session_key"] == "db_replica_session"
    assert defaults["replica_connection_key"] == "db_replica_connection"
    assert defaults["routing_session_key"] is None
    assert defaults["default_routing_mode"] == "auto"


@pytest.mark.parametrize("framework", ["litestar", "starlette", "fastapi", "flask", "sanic"])
def test_all_frameworks_default_to_autocommit(framework: str) -> None:
    """Verify every web framework extension defaults commit_mode to 'autocommit'."""
    import importlib

    from sqlspec import SQLSpec
    from sqlspec.adapters.sqlite import SqliteConfig

    mod_name = "plugin" if framework == "litestar" else "extension"
    ext = importlib.import_module(f"sqlspec.extensions.{framework}.{mod_name}")
    plugin_cls = ext.SQLSpecPlugin
    default_mode = getattr(ext, "DEFAULT_COMMIT_MODE", None)
    if default_mode is not None:
        assert default_mode == "autocommit"

    spec = SQLSpec()
    spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))
    plugin = plugin_cls(spec)
    states = getattr(plugin, "_plugin_configs", None) or plugin._config_states
    assert len(states) == 1
    assert states[0].commit_mode == "autocommit"


@pytest.mark.parametrize(
    "module_path",
    [
        "sqlspec.extensions.litestar.handlers",
        "sqlspec.extensions.starlette._utils",
        "sqlspec.extensions.flask._utils",
        "sqlspec.extensions.sanic._utils",
    ],
)
def test_lazy_begin_adapters_parity(module_path: str) -> None:
    """Verify _LAZY_BEGIN_ADAPTERS aliases _web_common.LAZY_BEGIN_ADAPTERS across all framework registries."""
    import importlib

    from sqlspec.extensions._web_common import LAZY_BEGIN_ADAPTERS

    mod = importlib.import_module(module_path)
    expected = frozenset({
        "adbc",
        "arrow_odbc",
        "asyncpg",
        "cockroach_asyncpg",
        "db2",
        "duckdb",
        "pg8000",
        "psqlpy",
        "pydrda",
        "snowflake",
        "sybase",
        "teradata",
    })
    assert mod._LAZY_BEGIN_ADAPTERS is LAZY_BEGIN_ADAPTERS
    assert mod._LAZY_BEGIN_ADAPTERS == expected


@pytest.mark.parametrize(
    ("adapter", "cfg_name", "cfg_kwargs", "expect_lazy_begin", "is_client_tx_exception"),
    _ALL_ADAPTER_SPECS,
    ids=[spec[0] for spec in _ALL_ADAPTER_SPECS],
)
@pytest.mark.parametrize("commit_mode", ["manual", "autocommit", "autocommit_include_redirect"])
def test_all_adapters_lazy_begin_arming_across_commit_modes(
    adapter: str,
    cfg_name: str,
    cfg_kwargs: dict[str, Any],
    expect_lazy_begin: bool,
    is_client_tx_exception: bool,
    commit_mode: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify lazy-begin arming across all adapters in Litestar, Starlette, Flask, and Sanic."""
    import importlib
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from sqlspec.extensions.flask._state import FlaskConfigState
    from sqlspec.extensions.flask._utils import get_or_create_db_session as flask_get_session
    from sqlspec.extensions.litestar.handlers import build_db_session as litestar_build_session
    from sqlspec.extensions.sanic._state import SanicConfigState
    from sqlspec.extensions.sanic._utils import get_or_create_db_session as sanic_get_session
    from sqlspec.extensions.sanic._utils import set_context_value as sanic_set_ctx
    from sqlspec.extensions.starlette._utils import _get_connected_db_session as starlette_get_session

    _ = is_client_tx_exception
    try:
        cfg_cls = getattr(importlib.import_module(f"sqlspec.adapters.{adapter}.config"), cfg_name)
    except (ImportError, OSError) as exc:
        pytest.skip(f"optional driver dependency unavailable for {adapter}: {exc}")
    monkeypatch.setattr(cfg_cls, "_prepare_driver", lambda _self, drv: drv)
    config = cfg_cls(**cfg_kwargs)

    litestar_session = litestar_build_session(config, MagicMock(), cast("Any", commit_mode))
    assert litestar_session._auto_begin_on_write is expect_lazy_begin

    starlette_state = SQLSpecConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode=cast("Any", commit_mode),
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
    assert starlette_state.auto_begin_on_write is expect_lazy_begin
    starlette_req = SimpleNamespace(state=SimpleNamespace(db_connection=MagicMock()))
    starlette_session = starlette_get_session(cast("Any", starlette_req), starlette_state)
    assert starlette_session._auto_begin_on_write is expect_lazy_begin

    sanic_state = SanicConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode=cast("Any", commit_mode),
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
    assert sanic_state.auto_begin_on_write is expect_lazy_begin
    sanic_req = SimpleNamespace(ctx=SimpleNamespace())
    sanic_set_ctx(sanic_req.ctx, "db_connection", MagicMock())
    sanic_session = sanic_get_session(sanic_req, sanic_state)
    assert sanic_session._auto_begin_on_write is expect_lazy_begin

    from flask import Flask, g

    flask_state = FlaskConfigState(
        config=config,
        connection_key="db_connection",
        session_key="db_session",
        commit_mode=cast("Any", commit_mode),
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        is_async=False,
        disable_di=False,
    )
    assert flask_state.auto_begin_on_write is expect_lazy_begin
    flask_app = Flask(__name__)
    with flask_app.app_context():
        g.db_connection = MagicMock()
        flask_session = flask_get_session(flask_state, portal=None)
        assert flask_session._auto_begin_on_write is expect_lazy_begin


@pytest.mark.parametrize(
    ("adapter", "cfg_name", "cfg_kwargs", "expect_lazy_begin", "is_client_tx_exception"),
    _ALL_ADAPTER_SPECS,
    ids=[spec[0] for spec in _ALL_ADAPTER_SPECS],
)
async def test_all_adapters_manual_mode_rollback_and_explicit_commit_contract(
    adapter: str,
    cfg_name: str,
    cfg_kwargs: dict[str, Any],
    expect_lazy_begin: bool,
    is_client_tx_exception: bool,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Contract across all adapters: manual mode discards uncommitted writes and preserves explicit commit()."""
    import importlib
    from types import SimpleNamespace
    from unittest.mock import MagicMock

    from sqlspec.extensions.litestar.handlers import _finalize_request_transaction as _finalize_litestar_request
    from sqlspec.extensions.litestar.handlers import build_db_session
    from sqlspec.extensions.starlette._utils import set_state_value
    from sqlspec.extensions.starlette.middleware import _finalize_request_transaction

    try:
        cfg_cls = getattr(importlib.import_module(f"sqlspec.adapters.{adapter}.config"), cfg_name)
    except (ImportError, OSError) as exc:
        pytest.skip(f"optional driver dependency unavailable for {adapter}: {exc}")
    monkeypatch.setattr(cfg_cls, "_prepare_driver", lambda _self, drv: drv)
    config = cfg_cls(**cfg_kwargs)

    if is_client_tx_exception:
        conn = MagicMock()
        if adapter in {"bigquery", "databricks"}:
            raw_session = build_db_session(config, conn, "manual")
            assert raw_session._auto_begin_on_write is False
            raw_session.rollback()
            assert raw_session._connection_in_transaction() is False
        else:
            raw_session = config.driver_type(
                connection=conn, statement_config=config.statement_config, driver_features=config.driver_features
            )
            raw_session._owns_transaction = False
            raw_session.begin()
            raw_session.rollback()
            conn.rollback.assert_not_called()

            tx_session, tx_counts = _build_contract_driver(config, monkeypatch)
            tx_session._owns_transaction = True
            tx_session.begin()
            await _finalize_litestar_request(tx_session, tx_session.connection, commit=False)
            assert tx_counts["rollback"] == 1
        return

    session, counts = _build_contract_driver(config, monkeypatch)
    session._auto_begin_on_write = expect_lazy_begin
    if expect_lazy_begin:
        await _finalize_litestar_request(session, session.connection, commit=False)
        assert counts["rollback"] == 0

    if config.is_async:
        await session.begin()
    else:
        session.begin()
    await _finalize_litestar_request(session, session.connection, commit=False)
    assert counts["rollback"] == 1
    assert counts["commit"] == 0

    starlette_state = SQLSpecConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
    req = SimpleNamespace(state=SimpleNamespace())
    set_state_value(req.state, "db_session_instance", session)

    if config.is_async:
        await session.begin()
        await session.commit()
    else:
        session.begin()
        session.commit()
    assert counts["commit"] == 1
    await _finalize_request_transaction(cast("Any", req), starlette_state, session.connection, commit=False)
    if expect_lazy_begin:
        assert counts["rollback"] == 1
    else:
        assert counts["rollback"] == 2
    assert counts["commit"] == 1


def _build_contract_driver(config: Any, monkeypatch: pytest.MonkeyPatch) -> tuple[Any, dict[str, int]]:
    from unittest.mock import AsyncMock, MagicMock

    counts = {"begin": 0, "commit": 0, "rollback": 0}
    conn = AsyncMock() if config.is_async else MagicMock()
    session = config._prepare_driver(
        config.driver_type(
            connection=conn, statement_config=config.statement_config, driver_features=config.driver_features
        )
    )
    tx_active = False

    def _record_begin(_self: Any = None) -> None:
        nonlocal tx_active
        counts["begin"] += 1
        tx_active = True

    def _record_commit(_self: Any = None) -> None:
        nonlocal tx_active
        counts["commit"] += 1
        tx_active = False

    def _record_rollback(_self: Any = None) -> None:
        nonlocal tx_active
        counts["rollback"] += 1
        tx_active = False

    driver_cls = type(session)
    if config.is_async:

        async def _abegin(_self: Any = None) -> None:
            _record_begin()

        async def _acommit(_self: Any = None) -> None:
            _record_commit()

        async def _arollback(_self: Any = None) -> None:
            _record_rollback()

        monkeypatch.setattr(driver_cls, "begin", _abegin)
        monkeypatch.setattr(driver_cls, "commit", _acommit)
        monkeypatch.setattr(driver_cls, "rollback", _arollback)
    else:
        monkeypatch.setattr(driver_cls, "begin", _record_begin)
        monkeypatch.setattr(driver_cls, "commit", _record_commit)
        monkeypatch.setattr(driver_cls, "rollback", _record_rollback)
    monkeypatch.setattr(driver_cls, "_connection_in_transaction", lambda _self: tx_active)
    return session, counts


@pytest.mark.parametrize("framework", ["litestar", "starlette", "fastapi", "flask", "sanic"])
def test_bigquery_defaults_to_manual_and_rejects_autocommit(framework: str) -> None:
    """Non-transactional configs default web plugin commit_mode to manual and reject autocommit."""
    import importlib

    from sqlspec import SQLSpec
    from sqlspec.adapters.bigquery import BigQueryConfig
    from sqlspec.exceptions import ImproperConfigurationError

    mod_name = "plugin" if framework == "litestar" else "extension"
    ext = importlib.import_module(f"sqlspec.extensions.{framework}.{mod_name}")
    plugin_cls = ext.SQLSpecPlugin

    spec = SQLSpec()
    spec.add_config(BigQueryConfig(connection_config={"project": "test-project"}))
    plugin = plugin_cls(spec)
    states = getattr(plugin, "_plugin_configs", None) or plugin._config_states
    assert len(states) == 1
    assert states[0].commit_mode == "manual"

    for invalid_mode in ("autocommit", "autocommit_include_redirect"):
        bad_spec = SQLSpec()
        bad_spec.add_config(
            BigQueryConfig(
                connection_config={"project": "test-project"},
                extension_config=cast("Any", {framework: {"commit_mode": invalid_mode}}),
            )
        )
        with pytest.raises(ImproperConfigurationError, match="does not support transactions"):
            plugin_cls(bad_spec)


_STATE_FRAMEWORKS = ["starlette", "fastapi", "flask", "sanic"]


def _build_framework_plugin(framework: str, settings: "dict[str, Any]") -> Any:
    """Construct a framework plugin for one SQLite config carrying ``settings`` as its extension config."""
    import importlib

    from sqlspec import SQLSpec
    from sqlspec.adapters.sqlite import SqliteConfig

    plugin_cls = importlib.import_module(f"sqlspec.extensions.{framework}.extension").SQLSpecPlugin
    spec = SQLSpec()
    spec.add_config(
        SqliteConfig(connection_config={"database": ":memory:"}, extension_config=cast("Any", {framework: settings}))
    )
    return plugin_cls(spec)


@pytest.mark.parametrize("framework", _STATE_FRAMEWORKS)
@pytest.mark.parametrize(
    ("settings", "message"),
    [
        ({"enable_routing_middleware": "yes"}, "enable_routing_middleware must be a boolean"),
        ({"enable_routing_middleware": 1}, "enable_routing_middleware must be a boolean"),
        ({"routing_header": 1}, "routing_header must be None or a non-empty printable ASCII header name"),
        ({"primary_pin_cookie": 1}, "primary_pin_cookie must be None or a non-empty printable token"),
        ({"primary_pin_secret": 1}, "primary_pin_secret must be a non-empty str or bytes"),
    ],
)
def test_framework_plugins_name_invalid_routing_settings(
    framework: str, settings: "dict[str, Any]", message: str
) -> None:
    """Invalid routing settings are rejected with an error naming the setting."""
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError, match=message):
        _build_framework_plugin(framework, settings)


@pytest.mark.parametrize("framework", _STATE_FRAMEWORKS)
def test_framework_plugins_normalize_set_like_statuses_and_truthy_flags(framework: str) -> None:
    """Set-like status overrides and truthy or falsy flags are stored as ``set`` and ``bool`` values."""
    plugin = _build_framework_plugin(
        framework,
        {
            "extra_commit_statuses": frozenset({404}),
            "extra_rollback_statuses": {200: "ok"}.keys(),
            "disable_di": 1,
            "enable_correlation_middleware": 0,
            "auto_trace_headers": "yes",
            "enable_sqlcommenter_middleware": None,
            "primary_pin_secret": "top-secret",
        },
    )
    state = plugin._config_states[0]

    assert (type(state.extra_commit_statuses), state.extra_commit_statuses) == (set, {404})
    assert (type(state.extra_rollback_statuses), state.extra_rollback_statuses) == (set, {200})
    assert state.should_commit(404)
    assert state.should_rollback(200)
    assert state.disable_di is True
    assert state.enable_correlation_middleware is False
    assert state.auto_trace_headers is True
    assert state.enable_sqlcommenter_middleware is False
    assert state.primary_pin_secret == b"top-secret"


@pytest.mark.parametrize("framework", _STATE_FRAMEWORKS)
@pytest.mark.parametrize("empty", [frozenset(), [], ()])
def test_framework_plugins_treat_empty_status_overrides_as_unset(framework: str, empty: Any) -> None:
    """Empty status override collections leave the commit mode defaults in effect."""
    state = _build_framework_plugin(
        framework, {"extra_commit_statuses": empty, "extra_rollback_statuses": empty}
    )._config_states[0]

    assert state.extra_commit_statuses is None
    assert state.extra_rollback_statuses is None
    assert state.should_commit(200)
    assert state.should_rollback(404)


@pytest.mark.parametrize("framework", _STATE_FRAMEWORKS)
@pytest.mark.parametrize("statuses", [[404, 409], (404, 409)], ids=["list", "tuple"])
def test_framework_plugins_accept_status_overrides_as_sequences(framework: str, statuses: Any) -> None:
    """List and tuple status overrides are stored as a ``set``."""
    state = _build_framework_plugin(framework, {"extra_commit_statuses": statuses})._config_states[0]

    assert (type(state.extra_commit_statuses), state.extra_commit_statuses) == (set, {404, 409})
    assert state.should_commit(409)


@pytest.mark.parametrize("framework", _STATE_FRAMEWORKS)
def test_framework_plugins_reject_overlapping_set_like_statuses(framework: str) -> None:
    """Overlapping commit and rollback overrides are rejected for any set-like input."""
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError, match="must not share any status codes"):
        _build_framework_plugin(
            framework, {"extra_commit_statuses": frozenset({404}), "extra_rollback_statuses": frozenset({404})}
        )


def test_litestar_get_plugin_state_raises_on_ambiguous_config_type() -> None:
    """SQLSpecPlugin._get_plugin_state rejects duplicate config type lookups with KeyError."""
    from litestar import Litestar

    from sqlspec import SQLSpec
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.extensions.litestar import SQLSpecPlugin

    spec = SQLSpec()
    spec.add_config(
        SqliteConfig(
            connection_config={"database": ":memory:"},
            bind_key="primary",
            extension_config={"litestar": {"session_key": "s1", "connection_key": "c1", "pool_key": "p1"}},
        )
    )
    spec.add_config(
        SqliteConfig(
            connection_config={"database": ":memory:"},
            bind_key="secondary",
            extension_config={"litestar": {"session_key": "s2", "connection_key": "c2", "pool_key": "p2"}},
        )
    )
    plugin = SQLSpecPlugin(spec)
    Litestar(plugins=[plugin])

    with pytest.raises(KeyError, match="Multiple database configurations"):
        plugin._get_plugin_state(SqliteConfig)


def test_flask_execute_commit_and_rollback_skip_raw_connection_without_tx_methods() -> None:
    """Flask autocommit commit and rollback guards ignore raw connections lacking tx methods."""
    from sqlspec import SQLSpec
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.extensions.flask.extension import SQLSpecPlugin

    spec = SQLSpec()
    spec.add_config(SqliteConfig(connection_config={"database": ":memory:"}))
    plugin = SQLSpecPlugin(spec)
    state = plugin._config_states[0]

    raw_without_tx = object()
    plugin._execute_commit(None, state, connection=raw_without_tx)
    plugin._execute_rollback(None, state, connection=raw_without_tx)


@pytest.mark.parametrize("commit_mode", ["manual", "autocommit", "autocommit_include_redirect"])
@pytest.mark.parametrize("status_code", [200, 302, 404, 500])
def test_four_framework_status_and_auto_begin_parity(commit_mode: str, status_code: int) -> None:
    """Starlette, Flask, Sanic, and Litestar agree on status commit rules and precomputed auto_begin_on_write."""
    from sqlspec.adapters.asyncpg import AsyncpgConfig
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.extensions._web_common import should_auto_begin_on_write, should_commit_status
    from sqlspec.extensions.litestar.handlers import build_db_session

    extra_commit = {404}
    extra_rollback = {201}
    expected_commit = should_commit_status(status_code, commit_mode, extra_commit, extra_rollback)
    for state in _state(commit_mode, extra_commit, extra_rollback):
        assert state.should_commit(status_code) is expected_commit
        assert state.should_rollback(status_code) is (not expected_commit)

    for cfg in (SqliteConfig(connection_config={"database": ":memory:"}), AsyncpgConfig()):
        expected_lazy = should_auto_begin_on_write(cfg, commit_mode)
        starlette_state = SQLSpecConfigState(
            config=cfg,
            connection_key="db_connection",
            pool_key="db_pool",
            session_key="db_session",
            commit_mode=cast("Any", commit_mode),
            extra_commit_statuses=None,
            extra_rollback_statuses=None,
            disable_di=False,
        )
        flask_state = FlaskConfigState(
            config=cfg,
            connection_key="db_connection",
            session_key="db_session",
            commit_mode=cast("Any", commit_mode),
            extra_commit_statuses=None,
            extra_rollback_statuses=None,
            is_async=bool(cfg.is_async),
            disable_di=False,
        )
        sanic_state = SanicConfigState(
            config=cfg,
            connection_key="db_connection",
            pool_key="db_pool",
            session_key="db_session",
            commit_mode=cast("Any", commit_mode),
            extra_commit_statuses=None,
            extra_rollback_statuses=None,
            disable_di=False,
        )
        litestar_session = build_db_session(cfg, object(), cast("Any", commit_mode))
        assert starlette_state.auto_begin_on_write is expected_lazy
        assert flask_state.auto_begin_on_write is expected_lazy
        assert sanic_state.auto_begin_on_write is expected_lazy
        assert litestar_session._auto_begin_on_write is expected_lazy


QUERY = "SELECT status FROM items ORDER BY status"


class SpyConnectionContext:
    """Connection context that records whether the request stream was closed when it exits."""

    def __init__(self, wrapped: Any, observed: "list[bool]", streams: "list[Any]") -> None:
        self._wrapped = wrapped
        self._observed = observed
        self._streams = streams

    async def __aenter__(self) -> Any:
        return await self._wrapped.__aenter__()

    async def __aexit__(self, *exc_info: Any) -> Any:
        self._observed.append(real_stream(self._streams[0])._closed)
        return await self._wrapped.__aexit__(*exc_info)


def real_stream(stream: Any) -> Any:
    for attribute in ("_target", "_resource"):
        if hasattr(stream, attribute) and getattr(stream, attribute) is not None:
            return getattr(stream, attribute)
    return stream


def build_database(tmp_path: Path) -> str:
    database = str(tmp_path / "streams.db")
    connection = sqlite3.connect(database)
    connection.execute("CREATE TABLE items (status INTEGER)")
    connection.executemany("INSERT INTO items VALUES (?)", [(1,), (2,), (3,)])
    connection.commit()
    connection.close()
    return database


def spy_config(database: str, framework: str, observed: "list[bool]", streams: "list[Any]") -> AiosqliteConfig:
    class SpyConfig(AiosqliteConfig):
        def provide_connection(self, *args: Any, **kwargs: Any) -> Any:
            return SpyConnectionContext(super().provide_connection(*args, **kwargs), observed, streams)

    return SpyConfig(connection_config={"database": database}, extension_config={framework: {"commit_mode": "manual"}})


async def next_row(stream: Any) -> Any:
    return await stream.__anext__()


@pytest.mark.parametrize("framework", FRAMEWORKS)
def test_request_stream_closed_before_release(framework: str, tmp_path: Path) -> None:
    observed: list[bool] = []
    streams: list[Any] = []
    config = spy_config(build_database(tmp_path), framework, observed, streams)

    async def read_one(access: Access, status: int) -> Any:
        stream = access.session().select_stream(QUERY, chunk_size=1)
        row = await next_row(stream)
        streams.append(stream)
        return {"status": row["status"]}

    with serve(framework, config, {"read_one": read_one}) as run:
        assert run("read_one", 200) == (200, {"status": 1})
    assert observed == [True]
    stream = streams[0]
    with pytest.raises(ImproperConfigurationError):
        asyncio.run(next_row(stream))


def test_flask_async_config_stream_closed_through_portal(tmp_path: Path) -> None:
    from flask import Flask

    from sqlspec.extensions.flask import SQLSpecPlugin

    observed: list[bool] = []
    streams: list[Any] = []
    config = spy_config(build_database(tmp_path), "flask", observed, streams)
    app = Flask(__name__)
    plugin = SQLSpecPlugin(config, app)

    @app.get("/read")
    def read() -> Any:
        stream = plugin.get_session().select_stream(QUERY, chunk_size=1)
        row = next(stream)
        streams.append(stream)
        return {"status": row["status"]}

    try:
        assert app.test_client().get("/read").json == {"status": 1}
        assert observed == [True]
        with pytest.raises(ImproperConfigurationError):
            next(streams[0])
    finally:
        plugin.shutdown()


@pytest.mark.parametrize("framework", _STATE_FRAMEWORKS)
def test_primary_pin_secret_hidden_from_state_repr(framework: str) -> None:
    """Dataclass repr omits primary_pin_secret on every framework configuration state holder."""
    plugin = _build_framework_plugin(
        framework, {"primary_pin_cookie": "sqlspec_pin", "primary_pin_secret": "ultra-secret-token"}
    )
    state = plugin._config_states[0] if hasattr(plugin, "_config_states") else plugin._plugin_configs[0]
    assert "ultra-secret-token" not in repr(state)


def test_litestar_cleanup_target_hides_primary_pin_secret_from_repr() -> None:
    """_ConnectionCleanupTarget repr omits primary_pin_secret."""
    from sqlspec.extensions.litestar.plugin import _ConnectionCleanupTarget

    target = _ConnectionCleanupTarget(
        connection_key="db_connection",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=frozenset(),
        extra_rollback_statuses=frozenset(),
        primary_pin_cookie="sqlspec_pin",
        primary_pin_secret=b"cleanup-secret-token",
    )
    assert "cleanup-secret-token" not in repr(target)


@pytest.mark.parametrize("statuses", [[404, 409], (404, 409)], ids=["list", "tuple"])
def test_litestar_overlap_validation_runs_when_disable_di_true(statuses: Any) -> None:
    """Litestar validates overlapping commit and rollback statuses even when disable_di=True."""
    from sqlspec.adapters.sqlite import SqliteConfig
    from sqlspec.extensions.litestar import SQLSpecPlugin

    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={
            "litestar": {"disable_di": True, "extra_commit_statuses": statuses, "extra_rollback_statuses": [409]}
        },
    )
    with pytest.raises(ImproperConfigurationError, match="must not share any status codes"):
        SQLSpecPlugin(config)
