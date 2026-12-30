"""Unit tests for Litestar CLI integration with SQLSpec."""

import asyncio
import subprocess
import sys
from pathlib import Path

import click
import pytest
from click.testing import CliRunner
from litestar import Litestar
from litestar.cli._utils import LitestarEnv, LitestarGroup
from litestar.cli.commands.sessions import sessions_group
from litestar.middleware.session.server_side import ServerSideSessionConfig
from litestar.stores.memory import MemoryStore

import sqlspec as sqlspec_pkg
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.litestar import SqliteStore
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import SQLSpecPlugin
from sqlspec.extensions.litestar.cli import add_sessions_delete_expired_command, get_database_migration_plugin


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


def test_database_group_supports_alias_on_plain_click_group() -> None:
    """Both db and database resolve on a plain Click group built with alias_group."""
    from sqlspec._click import alias_group

    cli = alias_group(click.Group)(name="litestar")
    config = SqliteConfig(connection_config={"database": ":memory:"}, migration_config={"enabled": True})
    sqlspec = SQLSpec()
    sqlspec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    app = Litestar(route_handlers=[], plugins=[plugin])
    env = LitestarEnv(app_path="audit:app", app=app, cwd=Path.cwd(), is_app_factory=False)
    plugin.on_cli_init(cli)

    db_result = CliRunner().invoke(cli, ["db", "show-config"], obj=env)
    alias_result = CliRunner().invoke(cli, ["database", "show-config"], obj=env)

    assert db_result.exit_code == 0, db_result.output
    assert alias_result.exit_code == 0, alias_result.output
    assert "database" in cli.commands
    assert cli.commands["database"].hidden is True
    assert "Migration Configurations" in alias_result.output


def test_supports_aliases_true_for_litestar_group() -> None:
    """supports_aliases detects aliases on RichGroup subclasses even when add_command is overridden."""
    pytest.importorskip("rich_click")
    from sqlspec._click import supports_aliases

    assert supports_aliases(LitestarGroup) is True


def test_database_group_command_order_in_help() -> None:
    """Litestar db --help lists migration commands in workflow order."""
    from sqlspec._click import COMMAND_ORDER

    config = SqliteConfig(connection_config={"database": ":memory:"}, migration_config={"enabled": True})
    sqlspec = SQLSpec()
    sqlspec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    app = Litestar(route_handlers=[], plugins=[plugin])
    env = LitestarEnv(app_path="audit:app", app=app, cwd=Path.cwd(), is_app_factory=False)
    cli = LitestarGroup(name="litestar")
    plugin.on_cli_init(cli)

    result = CliRunner().invoke(cli, ["db", "--help"], obj=env)

    assert result.exit_code == 0, result.output
    positions = [result.output.index(name) for name in COMMAND_ORDER]
    assert positions == sorted(positions), result.output


def test_litestar_group_without_rich_click() -> None:
    """Plugin CLI registration supports db, database, and command options when rich_click is absent."""
    repo_root = Path(sqlspec_pkg.__file__).resolve().parents[1]
    script = f"""
import sys
from pathlib import Path
from click.testing import CliRunner

sys.path.insert(0, {str(repo_root)!r})
sys.modules["rich_click"] = None

from litestar import Litestar
from litestar.cli._utils import LitestarEnv, LitestarGroup
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.extensions.litestar import SQLSpecPlugin

config = SqliteConfig(connection_config={{"database": ":memory:"}}, migration_config={{"enabled": True}})
spec = SQLSpec()
spec.add_config(config)
plugin = SQLSpecPlugin(sqlspec=spec)
app = Litestar(route_handlers=[], plugins=[plugin])
env = LitestarEnv(app_path="audit:app", app=app, cwd=Path.cwd(), is_app_factory=False)
cli = LitestarGroup(name="litestar")
plugin.on_cli_init(cli)

runner = CliRunner()
for args, expected in (
    (["db", "show-config"], "Migration Configurations"),
    (["database", "show-config"], "Migration Configurations"),
    (["db", "make-migration", "--help"], "--message"),
):
    res = runner.invoke(cli, args, obj=env)
    assert res.exit_code == 0, f"{{args}} failed: {{res.output}}"
    assert expected in res.output, f"{{expected!r}} not in {{res.output}}"
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"


def test_database_group_raises_litestar_missing_dependency_without_click() -> None:
    """Accessing database_group without Click raises Litestar's MissingDependencyException for litestar[cli]."""
    repo_root = Path(sqlspec_pkg.__file__).resolve().parents[1]
    script = f"""
import sys

sys.path.insert(0, {str(repo_root)!r})
for mod in ("click", "rich", "rich_click"):
    sys.modules[mod] = None

from litestar.exceptions import MissingDependencyException
import sqlspec.extensions.litestar as ext

try:
    _ = ext.database_group
except MissingDependencyException as exc:
    assert "litestar[cli]" in str(exc), str(exc)
else:
    raise AssertionError("Expected MissingDependencyException")
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"


def test_database_group_alias_resolves_through_litestar_group() -> None:
    """LitestarGroup root CLI resolves both db and database subcommand names."""
    config = SqliteConfig(connection_config={"database": ":memory:"}, migration_config={"enabled": True})
    sqlspec = SQLSpec()
    sqlspec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec=sqlspec)
    app = Litestar(route_handlers=[], plugins=[plugin])
    env = LitestarEnv(app_path="audit:app", app=app, cwd=Path.cwd(), is_app_factory=False)
    cli = LitestarGroup(name="litestar")
    plugin.on_cli_init(cli)

    alias_result = CliRunner().invoke(cli, ["database", "show-config"], obj=env)

    assert alias_result.exit_code == 0, alias_result.output
    assert "Migration Configurations" in alias_result.output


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
