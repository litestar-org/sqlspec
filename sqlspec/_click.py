"""Click and optional ``rich-click`` selection with alias and ordering helpers."""

import inspect
from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.exceptions import MissingDependencyError

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable, Sequence

try:
    import rich_click as click  # noqa: TID251
except ImportError:
    try:
        import click  # type: ignore[no-redef]
    except ImportError as exc:
        package_name = "click"
        raise MissingDependencyError(package_name, extra="cli") from exc

__all__ = (
    "BASE_GROUP_CLASS",
    "COMMAND_ORDER",
    "alias_group",
    "click",
    "group_command",
    "ordered_commands",
    "supports_aliases",
)

BASE_GROUP_CLASS: Final[type[Any]] = getattr(click, "RichGroup", click.Group)
COMMAND_ORDER: Final[tuple[str, ...]] = (
    "init",
    "create-migration",
    "upgrade",
    "downgrade",
    "show-current-revision",
    "show-config",
    "verify",
    "stamp",
    "fix",
    "squash",
    "dump-schema",
)


def supports_aliases(group_cls: type[Any]) -> bool:
    """Return True when ``group_cls`` or a base defines ``add_command`` accepting ``aliases``."""
    for cls in group_cls.__mro__:
        method = cls.__dict__.get("add_command")
        if method is None:
            continue
        try:
            if "aliases" in inspect.signature(method).parameters:
                return True
        except (TypeError, ValueError):
            continue
    return False


def ordered_commands(commands: "Iterable[str]", order: "Sequence[str] | None" = COMMAND_ORDER) -> list[str]:
    """Return command names arranged in ``order`` followed by remaining names sorted."""
    available = list(commands)
    if not order:
        return sorted(available)
    available_set = set(available)
    ordered = [name for name in order if name in available_set]
    ordered_set = set(ordered)
    remaining = sorted(name for name in available if name not in ordered_set)
    return ordered + remaining


def alias_group(base: type[Any], *, command_order: "Sequence[str] | None" = None) -> type[Any]:
    """Return a subclass of ``base`` that orders commands and supports aliases.

    Alias handling is added only when ``base`` does not already accept ``aliases``
    in ``add_command``, avoiding any global mutation of ``click.Group``.
    """
    if supports_aliases(base):

        class _OrderedGroup(base):  # type: ignore[misc]
            """Group subclass that lists subcommands in a configured order."""

            def list_commands(self, ctx: Any) -> list[str]:
                if command_order is not None:
                    return ordered_commands(super().list_commands(ctx), command_order)
                return list(super().list_commands(ctx))

        _OrderedGroup.__name__ = f"Ordered{base.__name__}"
        return _OrderedGroup

    class _AliasedOrderedGroup(base):  # type: ignore[misc]
        """Group subclass adding command aliases and deterministic ordering."""

        def __init__(self, *args: Any, aliases: "Iterable[str] | None" = None, **kwargs: Any) -> None:
            self._alias_mapping: dict[str, str] = {}
            self._command_aliases: dict[str, tuple[str, ...]] = {}
            super().__init__(*args, **kwargs)
            self.aliases = tuple(aliases or ())

        def _register_aliases(self, cmd: Any, aliases: "Iterable[str] | None", *, name: str | None = None) -> None:
            command_name = name or getattr(cmd, "name", None)
            if not command_name:
                return
            combined = tuple(dict.fromkeys((*tuple(aliases or ()), *tuple(getattr(cmd, "aliases", ()) or ()))))
            filtered = tuple(alias for alias in combined if alias != command_name)
            if filtered:
                self._command_aliases[command_name] = filtered
                for alias in filtered:
                    self._alias_mapping[alias] = command_name
            self._alias_mapping.pop(command_name, None)

        def add_command(
            self, cmd: Any, name: str | None = None, aliases: "Iterable[str] | None" = None, **kwargs: Any
        ) -> None:
            super().add_command(cmd, name=name, **kwargs)
            self._register_aliases(cmd, aliases, name=name)

        def command(self, *args: Any, **kwargs: Any) -> "Callable[[Callable[..., Any]], Any]":
            aliases = kwargs.pop("aliases", None)
            base_decorator = super().command(*args, **kwargs)

            def _decorator(func: "Callable[..., Any]") -> Any:
                cmd = base_decorator(func)
                if aliases:
                    cmd.aliases = tuple(aliases)
                    self._register_aliases(cmd, aliases)
                return cmd

            return _decorator

        def group(self, *args: Any, **kwargs: Any) -> "Callable[[Callable[..., Any]], Any]":
            aliases = kwargs.pop("aliases", None)
            base_decorator = super().group(*args, **kwargs)

            def _decorator(func: "Callable[..., Any]") -> Any:
                grp = base_decorator(func)
                if aliases:
                    grp.aliases = tuple(aliases)
                    self._register_aliases(grp, aliases)
                return grp

            return _decorator

        def get_command(self, ctx: Any, cmd_name: str) -> Any:
            resolved = self._alias_mapping.get(cmd_name, cmd_name)
            return super().get_command(ctx, resolved)

        def resolve_command(self, ctx: Any, args: list[str]) -> tuple[str | None, Any, list[str]]:
            cmd_name, cmd, remaining = super().resolve_command(ctx, args)
            if cmd is None:
                return cmd_name, cmd, remaining
            return (cmd.name or cmd_name), cmd, remaining

        def list_commands(self, ctx: Any) -> list[str]:
            if command_order is not None:
                return ordered_commands(super().list_commands(ctx), command_order)
            return list(super().list_commands(ctx))

        def format_commands(self, ctx: Any, formatter: Any) -> None:
            commands: list[tuple[str, Any]] = []
            for subcommand in self.list_commands(ctx):
                cmd = self.get_command(ctx, subcommand)
                if cmd is None or cmd.hidden:
                    continue
                aliases = self._command_aliases.get(subcommand, ())
                label = f"{subcommand} ({', '.join(aliases)})" if aliases else subcommand
                commands.append((label, cmd))
            if not commands:
                return
            limit = formatter.width - 6 - max(len(label) for label, _ in commands)
            rows = [(label, cmd.get_short_help_str(limit)) for label, cmd in commands]
            with formatter.section("Commands"):
                formatter.write_dl(rows)

    _AliasedOrderedGroup.__name__ = f"AliasedOrdered{base.__name__}"
    return _AliasedOrderedGroup


def group_command(
    group: Any, *, aliases: "Sequence[str] | None" = None, **kwargs: Any
) -> "Callable[[Callable[..., Any]], Any]":
    """Register a command on ``group`` with alias support across Click and ``rich-click``.

    Decides whether to pass ``aliases`` before invoking ``group.command`` so
    Click option decorators are not consumed by a failed attempt.
    """
    if aliases and supports_aliases(type(group)):
        return cast("Callable[[Callable[..., Any]], Any]", group.command(aliases=list(aliases), **kwargs))
    return cast("Callable[[Callable[..., Any]], Any]", group.command(**kwargs))
