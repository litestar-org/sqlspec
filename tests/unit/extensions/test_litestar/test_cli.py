"""Unit tests for Litestar CLI integration with SQLSpec."""

import asyncio
import sys
from pathlib import Path
from typing import Any

import pytest
import rich_click as click
from click.testing import CliRunner
from litestar import Litestar
from litestar.cli._utils import LitestarEnv, LitestarGroup
from litestar.cli.commands.sessions import sessions_group
from litestar.middleware.session.server_side import ServerSideSessionConfig
from litestar.stores.memory import MemoryStore

from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.litestar import SqliteStore
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import SQLSpecPlugin
from sqlspec.extensions.litestar import cli as litestar_cli
from sqlspec.extensions.litestar.cli import (
    _safe_group,
    add_sessions_delete_expired_command,
    get_database_migration_plugin,
)


def test_database_commands_receive_litestar_context_once() -> None:
    """LitestarGroup and SQLSpec must not both inject the Click context."""
    config = SqliteConfig(connection_config={"database": ":memory:"}, migration_config={"enabled": True})
    sqlspec = SQLSpec()
    sqlspec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    app = Litestar(route_handlers=[], plugins=[plugin])
    env = LitestarEnv(app_path="audit:app", app=app, cwd=Path.cwd(), is_app_factory=False)
    cli = LitestarGroup(name="litestar")
    plugin.on_cli_init(cli)

    result = CliRunner().invoke(cli, ["db", "show-config"], obj=env)

    assert result.exit_code == 0, result.output
    assert "Migration Configurations" in result.output


def test_get_database_migration_plugin_returns_registered_plugin() -> None:
    """get_database_migration_plugin locates the registered SQLSpecPlugin."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    sqlspec = SQLSpec()
    sqlspec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    app = Litestar(route_handlers=[], plugins=[plugin])

    assert get_database_migration_plugin(app) is plugin


def test_get_database_migration_plugin_raises_when_missing() -> None:
    """get_database_migration_plugin raises ImproperConfigurationError if absent."""
    app = Litestar(route_handlers=[])

    with pytest.raises(ImproperConfigurationError, match="SQLSpec plugin is missing"):
        get_database_migration_plugin(app)


def test_safe_group_without_aliases_and_type_error_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """_safe_group supports omitted aliases and falls back when click.group rejects aliases."""
    plain_decorator = _safe_group(name="plain")

    @plain_decorator
    def plain_cmd() -> None:
        return None

    assert plain_cmd.name == "plain"

    real_group = click.group
    calls: list[dict[str, Any]] = []

    def rejecting_group(**kwargs: Any) -> Any:
        calls.append(dict(kwargs))
        if "aliases" in kwargs:
            msg = "aliases not supported"
            raise TypeError(msg)
        return real_group(**kwargs)

    monkeypatch.setattr(litestar_cli.click, "group", rejecting_group)
    fallback_decorator = _safe_group(name="fallback", aliases=["fb"])

    @fallback_decorator
    def fallback_cmd() -> None:
        return None

    assert fallback_cmd.name == "fallback"
    assert len(calls) == 2
    assert "aliases" in calls[0]
    assert "aliases" not in calls[1]


def test_add_sessions_delete_expired_command_handles_missing_sessions_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """add_sessions_delete_expired_command exits cleanly when sessions CLI module is unavailable."""
    monkeypatch.setitem(sys.modules, "litestar.cli.commands.sessions", None)
    add_sessions_delete_expired_command()


def test_sessions_delete_expired_reports_unsupported_store(monkeypatch: pytest.MonkeyPatch) -> None:
    """delete-expired warns when the configured session store is not a BaseSQLSpecStore."""
    printed: list[str] = []
    monkeypatch.setattr("litestar.cli._utils.console.print", lambda msg: printed.append(str(msg)))

    session_config = ServerSideSessionConfig(store="sessions")
    app = Litestar(route_handlers=[], middleware=[session_config.middleware], stores={"sessions": MemoryStore()})
    env = LitestarEnv(app_path="test:app", app=app, cwd=Path.cwd(), is_app_factory=False)

    result = CliRunner().invoke(sessions_group, ["delete-expired"], obj=env)

    assert result.exit_code == 0, result.output
    assert any("MemoryStore does not support deleting expired sessions" in line for line in printed)


@pytest.mark.parametrize(
    ("expired_keys", "cli_args", "expected_fragment"),
    [
        ([], ["delete-expired"], "No expired sessions found"),
        (["k1", "k2"], ["delete-expired"], "Deleted 2 expired session(s)"),
        (["k1"], ["delete-expired", "--verbose"], "Successfully deleted 1 expired session(s)"),
    ],
    ids=["none-expired", "deleted-default", "deleted-verbose"],
)
def test_sessions_delete_expired_with_real_sqlite_store(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    expired_keys: list[str],
    cli_args: list[str],
    expected_fragment: str,
) -> None:
    """delete-expired deletes expired rows from a real SQLite session store and prints summary."""
    printed: list[str] = []
    monkeypatch.setattr("litestar.cli._utils.console.print", lambda msg: printed.append(str(msg)))

    db_path = str(tmp_path / "cli_sessions.db")
    config = SqliteConfig(connection_config={"database": db_path})
    store = SqliteStore(config)

    async def seed_store() -> None:
        await store.create_table()
        await store.set("active", b"still-valid", expires_in=3600)
        for key in expired_keys:
            await store.set(key, b"expired", expires_in=0)

    try:
        asyncio.run(seed_store())
        session_config = ServerSideSessionConfig(store="sessions")
        app = Litestar(route_handlers=[], middleware=[session_config.middleware], stores={"sessions": store})
        env = LitestarEnv(app_path="test:app", app=app, cwd=Path.cwd(), is_app_factory=False)

        result = CliRunner().invoke(sessions_group, cli_args, obj=env)

        assert result.exit_code == 0, result.output
        assert any(expected_fragment in line for line in printed)
        assert asyncio.run(store.exists("active")) is True
        for key in expired_keys:
            assert asyncio.run(store.exists(key)) is False
    finally:
        config.close_pool()
