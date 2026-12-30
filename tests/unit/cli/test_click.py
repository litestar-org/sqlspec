"""Unit tests for optional CLI package loading, plain Click aliases, and CLI UX."""

import subprocess
import sys
from pathlib import Path
from typing import cast

import click
import pytest
from click.testing import CliRunner

import sqlspec
from sqlspec._click import COMMAND_ORDER, alias_group, group_command
from sqlspec.exceptions import MissingDependencyError

_REPO_ROOT = Path(sqlspec.__file__).resolve().parents[1]


def _run_python(code: str, *, cwd: Path | None = None) -> subprocess.CompletedProcess[str]:
    return subprocess.run([sys.executable, "-c", code], cwd=cwd, capture_output=True, text=True, check=False)


def test_missing_dependency_error_extra_argument() -> None:
    """extra overrides only the sqlspec[...] hint while preserving the standalone package name."""
    err = MissingDependencyError("click", extra="cli")
    assert "pip install sqlspec[cli]" in str(err)
    assert "pip install click" in str(err)
    assert "'pip install cli'" not in str(err)

    legacy = MissingDependencyError("asyncpg")
    assert "pip install sqlspec[asyncpg]" in str(legacy)
    assert "pip install asyncpg" in str(legacy)


@pytest.mark.parametrize(
    ("import_stmt", "forbidden"),
    [
        ("import sqlspec", ("click", "rich_click", "rich", "litestar.cli")),
        ("import sqlspec.migrations.commands", ("click", "rich_click", "rich", "litestar.cli")),
        ("import sqlspec.extensions.litestar", ("click", "rich_click", "rich", "litestar.cli")),
    ],
)
def test_runtime_imports_avoid_cli_packages(import_stmt: str, forbidden: tuple[str, ...]) -> None:
    """Core, migration, and Litestar plugin imports do not pull in CLI packages."""
    proc = _run_python(
        f"import sys; sys.path.insert(0, {str(_REPO_ROOT)!r}); {import_stmt}; "
        f"loaded = [m for m in {forbidden!r} if m in sys.modules]; "
        "assert not loaded, f'Unexpectedly loaded: {loaded}'"
    )
    assert proc.returncode == 0, proc.stderr


def test_sqlspec_help_avoids_sqlglot_config_and_migrations() -> None:
    """sqlspec --help does not import sqlglot, sqlspec.config, or sqlspec.migrations."""
    proc = _run_python(
        f"import sys; sys.path.insert(0, {str(_REPO_ROOT)!r}); "
        "from click.testing import CliRunner; "
        "from sqlspec.cli import add_migration_commands; "
        "res = CliRunner().invoke(add_migration_commands(), ['--help']); "
        "assert res.exit_code == 0, res.output; "
        "forbidden = ('sqlglot', 'sqlspec.config', 'sqlspec.migrations'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'Unexpectedly loaded: {loaded}'"
    )
    assert proc.returncode == 0, proc.stderr


def test_plain_click_alias_group_orders_commands_and_resolves_aliases() -> None:
    """alias_group supports aliases and ordering on plain click.Group without patching Click globally."""
    cls = alias_group(click.Group, command_order=("init", "create-migration", "upgrade"))
    root = cast("click.Group", cls(name="tool"))

    @root.command(name="upgrade", help="Upgrade database.")
    def upgrade_cmd() -> None:
        click.echo("upgraded")

    @root.command(name="create-migration", aliases=["make-migration"], help="Create revision.")
    def create_cmd() -> None:
        click.echo("created")

    @root.command(name="init", help="Init project.")
    def init_cmd() -> None:
        click.echo("initialized")

    @root.command(name="extra", help="Extra command.")
    def extra_cmd() -> None:
        click.echo("extra")

    runner = CliRunner()
    help_result = runner.invoke(root, ["--help"])
    assert help_result.exit_code == 0
    order = [help_result.output.index(name) for name in ("init", "create-migration", "upgrade", "extra")]
    assert order == sorted(order)
    assert "make-migration" in help_result.output

    alias_result = runner.invoke(root, ["make-migration"])
    assert alias_result.exit_code == 0
    assert "created" in alias_result.output

    plain = click.Group(name="other")
    assert not hasattr(plain, "_alias_mapping")


def test_group_command_falls_back_on_external_plain_click_group() -> None:
    """group_command omits unsupported aliases without dropping Click options."""
    external = click.Group(name="ext")

    @group_command(external, name="create-migration", aliases=["make-migration"], help="Create revision.")
    @click.option("--message", "-m", default="hi")
    def create_cmd(message: str) -> None:
        click.echo(f"created:{message}")

    result = CliRunner().invoke(external, ["create-migration", "-m", "initial"])
    assert result.exit_code == 0, result.output
    assert "created:initial" in result.output


def test_add_migration_commands_preserves_params_on_plain_click_group() -> None:
    """Mounting migration commands on a plain click.Group preserves all create-migration options."""
    from sqlspec.cli import add_migration_commands

    default_group = add_migration_commands()
    external_group = add_migration_commands(click.Group(name="ext"))
    default_params = [param.name for param in default_group.commands["create-migration"].params]
    external_params = [param.name for param in external_group.commands["create-migration"].params]
    assert external_params == default_params
    assert "message" in external_params


def test_cli_workflow_without_rich_or_rich_click(tmp_path: Path) -> None:
    """Full SQLite migration CLI workflow runs cleanly when rich and rich_click are blocked."""
    config_file = tmp_path / "app_cfg.py"
    db_path = tmp_path / "app.db"
    mig_dir = tmp_path / "migrations"
    config_file.write_text(
        "from sqlspec.adapters.sqlite import SqliteConfig\n"
        f"config = SqliteConfig(connection_config={{'database': {str(db_path)!r}}}, "
        f"migration_config={{'script_location': {str(mig_dir)!r}}})\n",
        encoding="utf-8",
    )

    script = f"""
import re
import sys
from pathlib import Path
from click.testing import CliRunner

sys.path.insert(0, {str(_REPO_ROOT)!r})
sys.path.insert(0, {str(tmp_path)!r})
sys.modules["rich_click"] = None
sys.modules["rich"] = None

from sqlspec.cli import add_migration_commands

cli = add_migration_commands()
runner = CliRunner()

help_res = runner.invoke(cli, ["--help"])
assert help_res.exit_code == 0, help_res.output
assert "make-migration" in help_res.output
assert "  adk" not in help_res.output
positions = [help_res.output.index(name) for name in {COMMAND_ORDER!r}]
assert positions == sorted(positions), help_res.output

for args in (
    ["--config", "app_cfg:config", "init", "--no-package", "-y"],
    ["--config", "app_cfg:config", "make-migration", "-m", "initial", "--yes"],
    ["--config", "app_cfg:config", "upgrade", "-y"],
    ["--config", "app_cfg:config", "show-current-revision"],
    ["--config", "app_cfg:config", "verify"],
    ["--config", "app_cfg:config", "squash", "--dry-run", "-y"],
    ["--config", "app_cfg:config", "downgrade", "-y", "--", "-1"],
):
    res = runner.invoke(cli, args)
    assert res.exit_code == 0, f"{{args}} failed: {{res.output}}"
    assert not re.search(r"\\[(?:red|green|yellow|blue|cyan|dim|bold|/)[^\\]]*\\]", res.output), res.output

assert not ({str(mig_dir)!r} and (Path({str(mig_dir)!r}) / "__init__.py").exists())
"""
    proc = _run_python(script, cwd=tmp_path)
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"


def test_cli_with_rich_and_without_rich_click() -> None:
    """When rich is available without rich_click, help is plain Click and console output uses Rich."""
    proc = _run_python(
        f"import sys; sys.path.insert(0, {str(_REPO_ROOT)!r}); "
        "sys.modules['rich_click'] = None; "
        "from click.testing import CliRunner; "
        "from sqlspec.cli import add_migration_commands; "
        "from sqlspec.utils._console import create_console; "
        "from rich.console import Console; "
        "assert isinstance(create_console(), Console); "
        "res = CliRunner().invoke(add_migration_commands(), ['--help']); "
        "assert res.exit_code == 0, res.output; "
        "assert 'Usage:' in res.output; "
        "assert '╭' not in res.output"
    )
    assert proc.returncode == 0, f"{proc.stdout}\n{proc.stderr}"


def test_adk_group_hidden_but_callable() -> None:
    """Deprecated adk group is hidden from root help while remaining callable with a warning."""
    from sqlspec.cli import add_migration_commands

    cli = add_migration_commands()
    assert cli.commands["adk"].hidden is True
    help_result = CliRunner().invoke(cli, ["--help"])
    assert help_result.exit_code == 0
    assert "adk" not in [line.strip().split()[0] for line in help_result.output.splitlines() if line.strip()]


def test_config_errors_go_to_stderr(tmp_path: Path) -> None:
    """Missing config errors write to stderr and leave stdout empty."""
    from sqlspec.cli import add_migration_commands

    cli = add_migration_commands()
    runner = CliRunner()
    with runner.isolated_filesystem(temp_dir=tmp_path):
        result = runner.invoke(cli, ["show-config"])
    assert result.exit_code == 1
    assert result.stdout == ""
    assert "Error: No SQLSpec config found." in result.stderr
