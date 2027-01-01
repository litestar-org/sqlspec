"""Litestar CLI integration for SQLSpec migrations."""

from contextlib import suppress
from typing import TYPE_CHECKING, Final

from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError
from sqlspec.extensions.litestar._compat import (
    LitestarMissingDependencyError,
    load_litestar_console,
    load_litestar_group,
)
from sqlspec.utils.logging import get_logger

try:
    from sqlspec.cli import COMMAND_ORDER, add_migration_commands, alias_group, click  # type: ignore[attr-defined]
except MissingDependencyError as exc:
    package_name = "click"
    raise LitestarMissingDependencyError(package_name, extra="cli") from exc

from sqlspec.extensions.litestar.store import BaseSQLSpecStore
from sqlspec.utils.concurrency import run_async

if TYPE_CHECKING:
    from click import Group
    from litestar import Litestar

    from sqlspec.extensions.litestar.plugin import SQLSpecPlugin

__all__ = ("add_sessions_delete_expired_command", "database_group", "get_database_migration_plugin")

logger: Final = get_logger("sqlspec.extensions.litestar.cli")


def get_database_migration_plugin(app: "Litestar") -> "SQLSpecPlugin":
    """Retrieve the SQLSpec plugin from the Litestar application's plugins.

    Args:
        app: The Litestar application

    Returns:
        The SQLSpec plugin

    Raises:
        ImproperConfigurationError: If the SQLSpec plugin is not found
    """
    from sqlspec.extensions.litestar.plugin import SQLSpecPlugin

    with suppress(KeyError):
        return app.plugins.get(SQLSpecPlugin)
    msg = "Failed to initialize database migrations. The required SQLSpec plugin is missing."
    raise ImproperConfigurationError(msg)


_DatabaseGroup = alias_group(load_litestar_group(), command_order=COMMAND_ORDER)


@click.group(cls=_DatabaseGroup, name="db", aliases=["database"])
def database_group(ctx: "click.Context") -> None:
    """Manage SQLSpec database components."""
    ctx.obj = {"app": ctx.obj, "configs": get_database_migration_plugin(ctx.obj.app).config}


add_migration_commands(database_group)


def add_sessions_delete_expired_command(cli: "Group | None" = None) -> None:
    """Attach the ``delete-expired`` command to Litestar's ``sessions`` CLI group.

    When ``cli`` is supplied (for example from :meth:`SQLSpecPlugin.on_cli_init`),
    the command attaches to ``cli.commands["sessions"]`` if present rather than
    mutating module globals at import time. Repeated calls are idempotent.

    Args:
        cli: Optional root Litestar Click group. When omitted, falls back to
            Litestar's module-level ``sessions_group``.
    """
    try:
        console = load_litestar_console()
        from litestar.cli.commands.sessions import get_session_backend, sessions_group
    except ImportError:
        logger.debug(
            "Skipping 'sessions delete-expired' CLI registration: Litestar sessions CLI unavailable", exc_info=True
        )
        return

    if cli is not None:
        candidate = cli.commands.get("sessions")
        if not isinstance(candidate, click.Group):
            return
        target_group = candidate
    else:
        target_group = sessions_group

    if "delete-expired" in target_group.commands:
        return

    @target_group.command("delete-expired")
    @click.option(
        "--verbose", is_flag=True, default=False, help="Show detailed information about the cleanup operation"
    )
    def delete_expired_sessions_command(app: "Litestar", verbose: bool) -> None:
        """Delete expired sessions from the session store.

        This command removes all sessions that have passed their expiration time.
        It can be scheduled via cron or systemd timers for automatic maintenance.
        """
        backend = get_session_backend(app)
        store = backend.config.get_store_from_app(app)

        if not isinstance(store, BaseSQLSpecStore):
            click.echo(f"{type(store).__name__} does not support deleting expired sessions", err=True)
            return

        async def _delete_expired() -> int:
            return await store.delete_expired()

        count = run_async(_delete_expired())

        if count > 0:
            if verbose:
                console.print(f"[green]Successfully deleted {count} expired session(s)")
            else:
                console.print(f"[green]Deleted {count} expired session(s)")
        else:
            console.print("[yellow]No expired sessions found")
