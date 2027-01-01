"""Unit tests for Litestar CLI integration with SQLSpec."""

import asyncio
import copy
import subprocess
import sys
from pathlib import Path
from typing import Any, cast

import pytest
from click.testing import CliRunner
from litestar import Litestar
from litestar.cli.commands.sessions import sessions_group
from litestar.middleware.session.server_side import ServerSideSessionConfig
from litestar.stores.memory import MemoryStore

import sqlspec as sqlspec_pkg
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.litestar import SqliteStore
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import SQLSpecPlugin
from sqlspec.extensions.litestar import cli as litestar_cli
from sqlspec.extensions.litestar._compat import load_litestar_group
from sqlspec.extensions.litestar.cli import add_sessions_delete_expired_command, get_database_migration_plugin
from sqlspec.utils._console import LazyConsole


def _load_litestar_env_cls() -> type[Any]:
    try:
        from litestar.cli import LitestarEnv  # type: ignore[attr-defined]
    except ImportError:
        from litestar.cli._utils import LitestarEnv as PrivateEnv

        return PrivateEnv
    return cast("type[Any]", LitestarEnv)


def _clone_sessions_group() -> Any:
    cloned = copy.copy(sessions_group)
    cloned.commands = dict(sessions_group.commands)
    cloned.commands.pop("delete-expired", None)
    return cloned


LitestarEnv = _load_litestar_env_cls()
LitestarGroup = load_litestar_group()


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


def test_supports_aliases_true_for_litestar_group() -> None:
    """supports_aliases detects aliases on RichGroup subclasses even when add_command is overridden."""
    pytest.importorskip("rich_click")
    from sqlspec.cli import supports_aliases

    assert supports_aliases(LitestarGroup) is True


def test_database_group_command_order_in_help() -> None:
    """Litestar db --help lists migration commands in workflow order."""
    from sqlspec.cli import COMMAND_ORDER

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
try:
    from litestar.cli import LitestarEnv, LitestarGroup
except ImportError:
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


def test_database_group_raises_sqlspec_import_error_without_click() -> None:
    """Accessing database_group without Click raises LitestarMissingDependencyError naming sqlspec[cli]."""
    repo_root = Path(sqlspec_pkg.__file__).resolve().parents[1]
    script = f"""
import sys

sys.path.insert(0, {str(repo_root)!r})
for mod in ("click", "rich", "rich_click"):
    sys.modules[mod] = None

from sqlspec.exceptions import MissingDependencyError
from sqlspec.extensions.litestar._compat import LitestarMissingDependencyError
import sqlspec.extensions.litestar as ext

try:
    _ = ext.database_group
except ImportError as exc:
    assert isinstance(exc, LitestarMissingDependencyError), type(exc)
    assert isinstance(exc, MissingDependencyError), type(exc)
    assert "sqlspec[cli]" in str(exc), str(exc)
    assert "litestar[cli]" not in str(exc), str(exc)
else:
    raise AssertionError("Expected LitestarMissingDependencyError")
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"


def test_importing_cli_module_does_not_mutate_sessions_group() -> None:
    """Importing sqlspec.extensions.litestar.cli leaves Litestar's sessions_group untouched until on_cli_init."""
    repo_root = Path(sqlspec_pkg.__file__).resolve().parents[1]
    script = f"""
import sys

sys.path.insert(0, {str(repo_root)!r})

from litestar.cli.commands.sessions import sessions_group
import sqlspec.extensions.litestar.cli

assert "delete-expired" not in sessions_group.commands
"""
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"


def test_on_cli_init_attaches_delete_expired_idempotently() -> None:
    """Calling on_cli_init attaches sessions delete-expired once without mutating global sessions_group."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    plugin = SQLSpecPlugin(config)
    cli = LitestarGroup(name="litestar")
    sessions_cmd = _clone_sessions_group()
    cli.add_command(sessions_cmd, name="sessions")

    plugin.on_cli_init(cli)
    first_cmd = sessions_cmd.commands["delete-expired"]
    plugin.on_cli_init(cli)

    assert sessions_cmd.commands["delete-expired"] is first_cmd
    assert "delete-expired" not in sessions_group.commands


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
    assert "database" in cli.commands
    assert cli.commands["database"].hidden is True
    assert "Migration Configurations" in alias_result.output


def test_add_sessions_delete_expired_command_handles_missing_sessions_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """add_sessions_delete_expired_command exits cleanly when sessions CLI module is unavailable."""
    monkeypatch.setitem(sys.modules, "litestar.cli.commands.sessions", None)
    add_sessions_delete_expired_command()


def test_sessions_delete_expired_reports_unsupported_store() -> None:
    """delete-expired writes an error message to stderr when the store is not a BaseSQLSpecStore."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    plugin = SQLSpecPlugin(config)
    session_config = ServerSideSessionConfig(store="sessions")
    app = Litestar(
        route_handlers=[], middleware=[session_config.middleware], plugins=[plugin], stores={"sessions": MemoryStore()}
    )
    env = LitestarEnv(app_path="test:app", app=app, cwd=Path.cwd(), is_app_factory=False)
    cli = LitestarGroup(name="litestar")
    cli.add_command(_clone_sessions_group(), name="sessions")
    plugin.on_cli_init(cli)

    result = CliRunner().invoke(cli, ["sessions", "delete-expired"], obj=env)

    assert result.exit_code == 0, result.output
    assert "MemoryStore does not support deleting expired sessions" in result.stderr


@pytest.mark.parametrize(
    ("expired_keys", "cli_args", "expected_fragment"),
    [
        ([], ["sessions", "delete-expired"], "No expired sessions found"),
        (["k1", "k2"], ["sessions", "delete-expired"], "Deleted 2 expired session(s)"),
        (["k1"], ["sessions", "delete-expired", "--verbose"], "Successfully deleted 1 expired session(s)"),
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
    monkeypatch.setattr(litestar_cli.console, "print", lambda msg: printed.append(str(msg)))

    db_path = str(tmp_path / "cli_sessions.db")
    config = SqliteConfig(connection_config={"database": db_path})
    plugin = SQLSpecPlugin(config)
    store = SqliteStore(config)

    async def seed_store() -> None:
        await store.create_table()
        await store.set("active", b"still-valid", expires_in=3600)
        for key in expired_keys:
            await store.set(key, b"expired", expires_in=0)

    try:
        asyncio.run(seed_store())
        session_config = ServerSideSessionConfig(store="sessions")
        app = Litestar(
            route_handlers=[], middleware=[session_config.middleware], plugins=[plugin], stores={"sessions": store}
        )
        env = LitestarEnv(app_path="test:app", app=app, cwd=Path.cwd(), is_app_factory=False)
        cli = LitestarGroup(name="litestar")
        cli.add_command(_clone_sessions_group(), name="sessions")
        plugin.on_cli_init(cli)

        result = CliRunner().invoke(cli, cli_args, obj=env)

        assert result.exit_code == 0, result.output
        assert any(expected_fragment in line for line in printed)
        assert asyncio.run(store.exists("active")) is True
        for key in expired_keys:
            assert asyncio.run(store.exists(key)) is False
    finally:
        config.close_pool()


def test_litestar_cli_uses_sqlspec_lazy_console() -> None:
    """Litestar CLI uses SQLSpec's LazyConsole rather than private litestar.cli._utils.console."""
    assert isinstance(litestar_cli.console, LazyConsole)
