"""Litestar CLI integration for SQLSpec migrations."""

from contextlib import suppress
from typing import TYPE_CHECKING, Any

from litestar.exceptions import MissingDependencyException

from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError

try:
    from sqlspec.cli import COMMAND_ORDER, add_migration_commands, alias_group, click  # type: ignore[attr-defined]
except MissingDependencyError as exc:
    package_name = "click"
    raise MissingDependencyException(package_name, extra="cli") from exc

from sqlspec.extensions.litestar.store import BaseSQLSpecStore
from sqlspec.utils.concurrency import run_async

if TYPE_CHECKING:
    from litestar import Litestar

    from sqlspec.extensions.litestar.plugin import SQLSpecPlugin

__all__ = ("add_sessions_delete_expired_command", "database_group", "get_database_migration_plugin")


def _load_litestar_group() -> type[Any]:
    """Load ``LitestarGroup`` from public ``litestar.cli`` before private ``_utils``."""
    try:
        from litestar.cli import LitestarGroup  # type: ignore[attr-defined]
    except ImportError:
        pass
    else:
        return LitestarGroup  # type: ignore[no-any-return]
    try:
        from litestar.cli._utils import LitestarGroup as PrivateLitestarGroup
    except ImportError as exc:
        package_name = "click"
        raise MissingDependencyException(package_name, extra="cli") from exc
    return PrivateLitestarGroup


def _load_litestar_console() -> Any:
    """Load Litestar's shared CLI console, preferring public ``litestar.cli``."""
    try:
        from litestar.cli import console as public_console  # type: ignore[attr-defined]
    except ImportError:
        public_console = None
    if public_console is not None:
        return public_console
    from litestar.cli._utils import console as private_console

    return private_console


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


_DatabaseGroup = alias_group(_load_litestar_group(), command_order=COMMAND_ORDER)


@click.group(cls=_DatabaseGroup, name="db", aliases=["database"])
def database_group(ctx: "click.Context") -> None:
    """Manage SQLSpec database components."""
    ctx.obj = {"app": ctx.obj, "configs": get_database_migration_plugin(ctx.obj.app).config}


add_migration_commands(database_group)


def add_sessions_delete_expired_command() -> None:
    """Add delete-expired command to Litestar's sessions CLI group."""
    try:
        console = _load_litestar_console()
        from litestar.cli.commands.sessions import get_session_backend, sessions_group
    except ImportError:
        return

    @sessions_group.command("delete-expired")  # type: ignore[untyped-decorator]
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
            console.print(f"[red]{type(store).__name__} does not support deleting expired sessions")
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


add_sessions_delete_expired_command()
