# ruff: noqa: C901
"""Command-line interface for SQLSpec database migrations and extension management."""

import inspect
import sys
from collections.abc import Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, Literal, TypeAlias, cast

from sqlspec.exceptions import MissingDependencyError, SQLSpecError
from sqlspec.utils._console import Confirm, LazyConsole, Prompt, create_table, escape
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.config_tools import discover_config_from_pyproject, resolve_config_sync
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.serializers import to_json
from sqlspec.utils.sync_tools import run_

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from click import Group

    from sqlspec.config import AsyncDatabaseConfig, NoPoolAsyncConfig, NoPoolSyncConfig, SyncDatabaseConfig
    from sqlspec.extensions.adk.memory.store import BaseAsyncADKMemoryStore, BaseSyncADKMemoryStore
    from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands

    AnyDatabaseConfig: TypeAlias = (
        AsyncDatabaseConfig[Any, Any, Any]
        | SyncDatabaseConfig[Any, Any, Any]
        | NoPoolAsyncConfig[Any, Any]
        | NoPoolSyncConfig[Any, Any]
    )
    cli: Group

try:
    import rich_click as click  # noqa: TID251
except ImportError:
    try:
        import click  # type: ignore[no-redef]
    except ImportError as exc:
        package_name = "click"
        raise MissingDependencyError(package_name, extra="cli") from exc

__all__ = ("add_migration_commands", "cli", "get_sqlspec_group")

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


def get_sqlspec_group() -> "Group":
    """Get the SQLSpec CLI group.

    Returns:
        The SQLSpec CLI group.
    """

    @click.group(name="sqlspec", cls=_SQLSpecGroup, context_settings={"help_option_names": ["-h", "--help"]})
    @click.option(
        "--config",
        help="Dotted path to SQLSpec config(s) or callable function (env: SQLSPEC_CONFIG)",
        required=False,
        default=None,
        type=str,
        envvar="SQLSPEC_CONFIG",
    )
    @click.option(
        "--validate-config", is_flag=True, default=False, help="Validate configuration before executing migrations"
    )
    @click.pass_context
    def sqlspec_group(ctx: "click.Context", config: str | None, validate_config: bool) -> None:
        """SQLSpec CLI commands.

        Configuration resolution prefers CLI flag, SQLSPEC_CONFIG env var, and finally the [tool.sqlspec] section.
        Comma-separated paths are split, deduplicated by bind key, and loaded from the current working directory so local modules can be imported.
        When --validate-config is used we report each config's async capability.
        """
        console = LazyConsole()
        stderr_console = LazyConsole(stderr=True)
        ctx.ensure_object(dict)

        if _should_skip_config_resolution(ctx):
            return

        if config is None:
            config = discover_config_from_pyproject()
            if config:
                stderr_console.print("[dim]Using config from pyproject.toml[/]")

        if config is None:
            stderr_console.print("[red]Error: No SQLSpec config found.[/]")
            stderr_console.print("\nSpecify config using one of:")
            stderr_console.print("  1. CLI flag:        sqlspec --config myapp.config:get_configs <command>")
            stderr_console.print("  2. Environment var: export SQLSPEC_CONFIG=myapp.config:get_configs")
            stderr_console.print(f"  3. pyproject.toml:  {escape('[tool.sqlspec]')}")
            stderr_console.print('                      config = "myapp.config:get_configs"')
            ctx.exit(1)

        cwd = str(Path.cwd())
        cwd_added = False
        if cwd not in sys.path:
            sys.path.insert(0, cwd)
            cwd_added = True

        try:
            all_configs: list[AnyDatabaseConfig] = []
            for config_path in config.split(","):
                config_path = config_path.strip()
                if not config_path:
                    continue
                config_result = resolve_config_sync(config_path)
                if isinstance(config_result, list):
                    all_configs.extend(config_result)
                else:
                    all_configs.append(config_result)

            configs_list: list[AnyDatabaseConfig] = []
            seen_bind_keys: dict[str, int] = {}
            for cfg in all_configs:
                if cfg.bind_key is not None and cfg.bind_key in seen_bind_keys:
                    configs_list[seen_bind_keys[cfg.bind_key]] = cfg
                else:
                    if cfg.bind_key is not None:
                        seen_bind_keys[cfg.bind_key] = len(configs_list)
                    configs_list.append(cfg)

            ctx.obj["configs"] = configs_list

            if not ctx.obj["configs"]:
                stderr_console.print("[red]Error: No valid configs found after resolution.[/]")
                stderr_console.print("\nEnsure your config path returns valid config instance(s).")
                ctx.exit(1)

            ctx.obj["validate_config"] = validate_config

            if validate_config:
                console.print(f"[green]✓[/] Successfully loaded {len(ctx.obj['configs'])} config(s)")
                for i, cfg in enumerate(ctx.obj["configs"]):
                    config_name = cfg.bind_key or f"config-{i}"
                    config_type = type(cfg).__name__
                    is_async = cfg.is_async
                    execution_hint = "[dim cyan](async-capable)[/]" if is_async else "[dim](sync)[/]"
                    console.print(f"  [dim]•[/] {config_name}: {config_type} {execution_hint}")

        except (ImportError, SQLSpecError) as e:
            stderr_console.print(f"[red]Error loading config: {escape(str(e))}[/]", emoji=False)
            ctx.exit(1)
        finally:
            if cwd_added and cwd in sys.path and sys.path[0] == cwd:
                sys.path.remove(cwd)

    return sqlspec_group


def add_migration_commands(database_group: "Group | None" = None) -> "Group":
    """Add migration commands to the database group.

    Args:
        database_group: The database group to add the commands to.

    Returns:
        The database group with the migration commands added.
    """
    console = LazyConsole()
    stderr_console = LazyConsole(stderr=True)

    if database_group is None:
        database_group = get_sqlspec_group()

    bind_key_option = click.option(
        "--bind-key", help="Specify which SQLSpec config to use by bind key", type=str, default=None
    )
    verbose_option = click.option("--verbose", help="Enable verbose output.", type=bool, default=False, is_flag=True)
    no_prompt_option = click.option(
        "-y",
        "--yes",
        "--no-prompt",
        "no_prompt",
        help="Do not prompt for confirmation before executing the command.",
        type=bool,
        default=False,
        required=False,
        show_default=True,
        is_flag=True,
    )
    include_option = click.option(
        "--include", multiple=True, help="Include only specific configurations (can be used multiple times)"
    )
    exclude_option = click.option(
        "--exclude", multiple=True, help="Exclude specific configurations (can be used multiple times)"
    )
    dry_run_option = click.option(
        "--dry-run", is_flag=True, default=False, help="Show what would be executed without making changes"
    )
    use_logger_option = click.option(
        "--use-logger",
        is_flag=True,
        default=False,
        help="Emit migration output via structured logger instead of console output",
    )
    no_echo_option = click.option(
        "--no-echo", is_flag=True, default=False, help="Disable console output for migration commands"
    )
    summary_only_option = click.option(
        "--summary",
        "summary_only",
        is_flag=True,
        default=False,
        help="Emit a single summary log entry when logger output is enabled",
    )
    no_auto_sync_option = click.option(
        "--no-auto-sync",
        is_flag=True,
        default=False,
        help="Disable automatic version reconciliation when migrations have been renamed",
    )

    def get_config_by_bind_key(ctx: "click.Context", bind_key: str | None) -> "AnyDatabaseConfig":
        """Get the SQLSpec config for the specified bind key.

        Args:
            ctx: The click context.
            bind_key: The bind key to get the config for.

        Returns:
            The SQLSpec config for the specified bind key.
        """
        configs = ctx.obj["configs"]
        if bind_key is None:
            config = configs[0]
        else:
            config = None
            for cfg in configs:
                config_name = cfg.bind_key
                if config_name == bind_key:
                    config = cfg
                    break

            if config is None:
                stderr_console.print(f"[red]No config found for bind key: {escape(bind_key)}[/]")
                sys.exit(1)

        return cast("AnyDatabaseConfig", config)

    def _adk_configs(ctx: "click.Context", bind_key: str | None) -> "list[AnyDatabaseConfig]":
        if bind_key is not None:
            return [get_config_by_bind_key(ctx, bind_key)]

        configs = ctx.obj["configs"]
        return [cfg for cfg in configs if "adk" in cfg.extension_config]

    def _get_memory_store_class(
        config: "AnyDatabaseConfig",
    ) -> "type[BaseAsyncADKMemoryStore[Any] | BaseSyncADKMemoryStore[Any]] | None":
        from sqlspec.extensions.adk._config_utils import resolve_adk_memory_store_class

        try:
            return cast(
                "type[BaseAsyncADKMemoryStore[Any] | BaseSyncADKMemoryStore[Any]] | None",
                resolve_adk_memory_store_class(config),
            )
        except Exception:
            return None

    def _is_adk_memory_enabled(config: "AnyDatabaseConfig") -> bool:
        from sqlspec.extensions.adk._config_utils import resolve_adk_config

        adk_config = resolve_adk_config(config)
        return bool(adk_config.get("enable_memory", True))

    async def _close_cli_created_pool(config: Any, *, had_pool: bool) -> None:
        """Close an async pool initialized by a short-lived CLI event loop."""
        if had_pool or getattr(config, "connection_instance", None) is None:
            return
        close_pool = getattr(config, "close_pool", None)
        if close_pool is None:
            return
        maybe_awaitable = close_pool()
        if inspect.isawaitable(maybe_awaitable):
            await maybe_awaitable

    async def _cleanup_memory_entries_async(store: "BaseAsyncADKMemoryStore[Any]", days: int) -> int:
        had_pool = getattr(store.config, "connection_instance", None) is not None
        try:
            return await store.delete_entries_older_than(days)
        finally:
            await _close_cli_created_pool(store.config, had_pool=had_pool)

    async def _verify_memory_table_async(
        config: "AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]", memory_table: str
    ) -> None:
        had_pool = getattr(config, "connection_instance", None) is not None
        try:
            async with config.provide_session() as driver:
                quoted_table = _quote_verified_table_identifier(
                    config, memory_table, _resolve_verify_dialect(config, driver)
                )
                await driver.execute(f"SELECT 1 FROM {quoted_table} WHERE 1 = 0")
        finally:
            await _close_cli_created_pool(config, had_pool=had_pool)

    def get_configs_with_migrations(
        ctx: "click.Context", enabled_only: bool = False
    ) -> "list[tuple[str, AnyDatabaseConfig]]":
        """Get all configurations that have migrations enabled.

        Args:
            ctx: The click context.
            enabled_only: If True, only return configs with enabled=True.

        Returns:
            List of tuples (config_name, config) for configs with migrations enabled.
        """
        configs: list[AnyDatabaseConfig] = ctx.obj["configs"]
        migration_configs: list[tuple[str, AnyDatabaseConfig]] = []

        for config in configs:
            migration_config = config.migration_config
            if migration_config:
                enabled = migration_config.get("enabled", True)
                if not enabled_only or enabled:
                    config_name = config.bind_key or str(type(config).__name__)
                    migration_configs.append((config_name, config))

        return migration_configs

    def _create_cli_migration_commands(config: Any) -> "SyncMigrationCommands[Any] | AsyncMigrationCommands[Any]":
        """Create migration commands, reporting a rejected configuration as a CLI error.

        Args:
            config: The database configuration.

        Returns:
            Migration commands for the configuration.

        Raises:
            click.ClickException: When the configuration is rejected.
        """
        from sqlspec.migrations import commands as migration_commands_module

        try:
            return migration_commands_module.create_migration_commands(config=config)
        except SQLSpecError as exc:
            raise click.ClickException(str(exc)) from exc

    def _dispatch_migration_call(config: Any, method_name: str, **kwargs: Any) -> Any:
        """Run a migration command method with sync/async dispatch for one config.

        SQLSpec errors become ``click.ClickException`` so the CLI exits non-zero with the message instead of a
        traceback.

        Args:
            config: The database configuration.
            method_name: Name of the migration command method to invoke.
            **kwargs: Arguments forwarded to the command method.

        Returns:
            The result of the command method.

        Raises:
            click.ClickException: When the command raises a SQLSpec error.
        """
        migration_commands = _create_cli_migration_commands(config)
        method = getattr(migration_commands, method_name)
        try:
            if config.is_async:
                had_pool = getattr(config, "connection_instance", None) is not None

                async def _run_with_cleanup() -> Any:
                    try:
                        return await method(**kwargs)
                    finally:
                        await _close_cli_created_pool(config, had_pool=had_pool)

                return run_(_run_with_cleanup)()
            return method(**kwargs)
        except SQLSpecError as exc:
            raise click.ClickException(str(exc)) from exc

    async def _dispatch_migration_call_async(config: Any, method_name: str, **kwargs: Any) -> Any:
        """Await a migration command method inside an already-running event loop.

        Args:
            config: The async database configuration.
            method_name: Name of the migration command method to invoke.
            **kwargs: Arguments forwarded to the command method.

        Returns:
            The result of the command method.

        Raises:
            click.ClickException: When the command raises a SQLSpec error.
        """
        migration_commands = _create_cli_migration_commands(config)
        try:
            return await getattr(migration_commands, method_name)(**kwargs)
        except SQLSpecError as exc:
            raise click.ClickException(str(exc)) from exc

    def _run_multi_config_operation(
        configs_to_process: "list[tuple[str, Any]]",
        method_name: str,
        method_kwargs: "dict[str, Any]",
        *,
        should_echo: "Callable[[Any], bool]",
        progress_message: "Callable[[str], str] | None",
        success_message: "Callable[[str], str] | None",
        failure_message: "Callable[[str, Exception], str]",
        output_console: Any = None,
        on_result: "Callable[[Any], None] | None" = None,
    ) -> None:
        """Dispatch a migration operation across multiple configs.

        Sync configs execute inline; async configs are batched into a single
        ``run_`` call so they share one event loop.

        Args:
            configs_to_process: List of (config_name, config) tuples.
            method_name: Name of the migration command method to invoke.
            method_kwargs: Keyword arguments forwarded to the command method.
            should_echo: Per-config predicate gating console output.
            progress_message: Builds the per-config progress line, or None to skip.
            success_message: Builds the per-config success line, or None to skip.
            failure_message: Builds the per-config failure line.
            output_console: Optional Console override for progress and error output.
            on_result: Optional callback invoked with each command's return value before logging success.
        """
        active_console = output_console if output_console is not None else console
        sync_configs = [(name, cfg) for name, cfg in configs_to_process if not cfg.is_async]
        async_configs = [(name, cfg) for name, cfg in configs_to_process if cfg.is_async]
        errors: list[tuple[str, Exception]] = []

        for config_name, config in sync_configs:
            if progress_message is not None and should_echo(config):
                active_console.print(progress_message(config_name))
            try:
                result = _dispatch_migration_call(config, method_name, **method_kwargs)
                if on_result is not None:
                    on_result(result)
                if success_message is not None and should_echo(config):
                    active_console.print(success_message(config_name))
            except Exception as e:
                errors.append((config_name, e))
                if should_echo(config):
                    active_console.print(failure_message(config_name, e))

        if async_configs:

            async def _run_async_configs() -> None:
                for config_name, config in async_configs:
                    had_pool = getattr(config, "connection_instance", None) is not None
                    if progress_message is not None and should_echo(config):
                        active_console.print(progress_message(config_name))
                    try:
                        result = await _dispatch_migration_call_async(config, method_name, **method_kwargs)
                        if on_result is not None:
                            on_result(result)
                        if success_message is not None and should_echo(config):
                            active_console.print(success_message(config_name))
                    except Exception as e:
                        errors.append((config_name, e))
                        if should_echo(config):
                            active_console.print(failure_message(config_name, e))
                    finally:
                        await _close_cli_created_pool(config, had_pool=had_pool)

            run_(_run_async_configs)()

        if errors:
            failed = ", ".join(name for name, _ in errors)
            msg = f"Operation failed for config(s): {failed}"
            raise click.ClickException(msg)

    def _validate_cli_reconcilers(config: Any, op: Literal["upgrade", "downgrade"], target_revision: str) -> None:
        """Validate extension reconciler guards before running CLI operations."""
        commands = _create_cli_migration_commands(config)
        try:
            commands.ensure_reconcilers_allow(op, target_revision)
        except SQLSpecError as exc:
            raise click.ClickException(str(exc)) from exc

    def process_multiple_configs(
        ctx: "click.Context",
        bind_key: str | None,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        dry_run: bool,
        operation_name: str,
        echo: bool = True,
        output_console: Any = None,
        before_dry_run: "Callable[[Any], None] | None" = None,
    ) -> "list[tuple[str, Any]] | None":
        """Process configuration selection for multi-config operations.

        Requests targeting a single bind key or with only one available config run in single-config mode.
        Enabled configs are used unless include/exclude widen the set, and dry runs simply list the configs that would execute.

        Args:
            ctx: Click context.
            bind_key: Specific bind key to target.
            include: Config names to include.
            exclude: Config names to exclude.
            dry_run: Whether this is a dry run.
            operation_name: Name of the operation for display.
            echo: Whether to echo output to the console.
            output_console: Optional Console override for status messages.
            before_dry_run: Optional preflight validator executed per selected config before printing dry-run output.

        Returns:
            List of (config_name, config) tuples to process, or None for single config mode.
        """
        active_console = output_console if output_console is not None else console
        if bind_key and not include and not exclude:
            return None

        enabled_only = not include and not exclude
        migration_configs = get_configs_with_migrations(ctx, enabled_only=enabled_only)

        if len(migration_configs) <= 1 and not include and not exclude:
            return None

        configs_to_process = migration_configs
        if include:
            configs_to_process = [(name, config) for name, config in configs_to_process if name in include]
        if exclude:
            configs_to_process = [(name, config) for name, config in configs_to_process if name not in exclude]

        if not configs_to_process:
            if echo:
                active_console.print("[yellow]No configurations match the specified criteria.[/]")
            return []

        if dry_run:
            if before_dry_run is not None:
                for _, cfg in configs_to_process:
                    before_dry_run(cfg)
            if echo:
                active_console.print(
                    f"[blue]Dry run: Would {operation_name} {len(configs_to_process)} configuration(s)[/]"
                )
                for config_name, _ in configs_to_process:
                    active_console.print(f"  • {config_name}")
            return []

        return configs_to_process

    @database_group.command(name="show-current-revision", help="Shows the current revision for the database.")
    @bind_key_option
    @verbose_option
    @include_option
    @exclude_option
    def show_database_revision(  # pyright: ignore[reportUnusedFunction]
        bind_key: str | None, verbose: bool, include: "tuple[str, ...]", exclude: "tuple[str, ...]"
    ) -> None:
        """Show current database revision.

        Supports multi-config execution by partitioning selected configs into sync and async groups before dispatching them separately.
        """
        ctx = _ensure_click_context()
        current_kwargs: dict[str, Any] = {"verbose": verbose}

        configs_to_process = process_multiple_configs(
            ctx, bind_key, include, exclude, dry_run=False, operation_name="show current revision"
        )

        if configs_to_process is not None:
            if not configs_to_process:
                return

            console.rule("[yellow]Listing current revisions for all configurations[/]", align="left")

            _run_multi_config_operation(
                configs_to_process,
                "current",
                current_kwargs,
                should_echo=lambda _config: True,
                progress_message=lambda name: f"\n[blue]Configuration: {name}[/]",
                success_message=None,
                failure_message=lambda name, e: (
                    f"[red]✗ Failed to get current revision for {name}: {escape(str(e))}[/]"
                ),
            )
        else:
            console.rule("[yellow]Listing current revision[/]", align="left")
            sqlspec_config = get_config_by_bind_key(ctx, bind_key)
            _dispatch_migration_call(sqlspec_config, "current", **current_kwargs)

    def _create_echo_settings(
        no_echo: bool, summary_only: bool, use_logger: bool
    ) -> tuple[bool | None, bool | None, bool, Callable[[Any], bool]]:
        """Create echo and summary settings with echo predicate closure.

        Args:
            no_echo: Flag indicating console output should be suppressed.
            summary_only: Flag indicating only summary logs should be emitted.
            use_logger: Flag indicating logger is used rather than console.

        Returns:
            Tuple of (echo_setting, summary_setting, echo_enabled, should_echo_predicate).
        """
        effective_no_echo = no_echo or summary_only
        echo_setting = False if effective_no_echo else None
        summary_setting = True if summary_only else None
        echo_enabled = not effective_no_echo and not use_logger

        def _should_echo(config: Any) -> bool:
            if not echo_enabled:
                return False
            migration_config = cast("dict[str, Any]", getattr(config, "migration_config", None)) or {}
            return not bool(migration_config.get("use_logger", False))

        return echo_setting, summary_setting, echo_enabled, _should_echo

    @database_group.command(name="downgrade", help="Downgrade database to a specific revision.")
    @bind_key_option
    @no_prompt_option
    @include_option
    @exclude_option
    @dry_run_option
    @use_logger_option
    @no_echo_option
    @summary_only_option
    @click.option(
        "--no-verify-checksums",
        is_flag=True,
        default=False,
        help="Skip applied migration checksum verification for this run.",
    )
    @click.argument("revision", type=str, default="-1")
    def downgrade_database(  # pyright: ignore[reportUnusedFunction]
        bind_key: str | None,
        revision: str,
        no_prompt: bool,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        dry_run: bool,
        use_logger: bool,
        no_echo: bool,
        summary_only: bool,
        no_verify_checksums: bool,
    ) -> None:
        """Downgrade the database by one revision or to the given revision."""
        ctx = _ensure_click_context()
        echo_setting, summary_setting, echo_enabled, _should_echo = _create_echo_settings(
            no_echo, summary_only, use_logger
        )
        downgrade_kwargs: dict[str, Any] = {
            "revision": revision,
            "dry_run": dry_run,
            "use_logger": use_logger,
            "echo": echo_setting,
            "summary_only": summary_setting,
        }
        if no_verify_checksums:
            downgrade_kwargs["verify_checksums"] = False

        configs_to_process = process_multiple_configs(
            ctx,
            bind_key,
            include,
            exclude,
            dry_run=dry_run,
            operation_name=f"downgrade to {revision}",
            echo=echo_enabled,
            before_dry_run=lambda cfg: _validate_cli_reconcilers(cfg, "downgrade", revision),
        )

        if configs_to_process is not None:
            if not configs_to_process:
                return

            if not no_prompt and not Confirm.ask(
                f"[bold]Are you sure you want to downgrade {len(configs_to_process)} configuration(s) to revision {revision}?[/]"
            ):
                if echo_enabled:
                    console.print("[yellow]Operation cancelled.[/]")
                return

            if echo_enabled:
                console.rule("[yellow]Starting multi-configuration downgrade process[/]", align="left")

            _run_multi_config_operation(
                configs_to_process,
                "downgrade",
                downgrade_kwargs,
                should_echo=_should_echo,
                progress_message=lambda name: f"[blue]Downgrading configuration: {name}[/]",
                success_message=lambda name: f"[green]✓ Successfully downgraded: {name}[/]",
                failure_message=lambda name, e: f"[red]✗ Failed to downgrade {name}: {escape(str(e))}[/]",
            )
        else:
            if echo_enabled:
                console.rule("[yellow]Starting database downgrade process[/]", align="left")
            input_confirmed = (
                True
                if no_prompt
                else Confirm.ask(f"Are you sure you want to downgrade the database to the `{revision}` revision?")
            )
            if input_confirmed:
                sqlspec_config = get_config_by_bind_key(ctx, bind_key)
                _dispatch_migration_call(sqlspec_config, "downgrade", **downgrade_kwargs)

    @database_group.command(name="upgrade", help="Upgrade database to a specific revision.")
    @bind_key_option
    @no_prompt_option
    @include_option
    @exclude_option
    @dry_run_option
    @use_logger_option
    @no_echo_option
    @summary_only_option
    @no_auto_sync_option
    @click.option(
        "--allow-missing",
        is_flag=True,
        default=False,
        help="Allow out-of-order migrations even when strict ordering is enabled.",
    )
    @click.option(
        "--no-verify-checksums",
        is_flag=True,
        default=False,
        help="Skip applied migration checksum verification for this run.",
    )
    @click.argument("revision", type=str, default="head")
    def upgrade_database(  # pyright: ignore[reportUnusedFunction]
        bind_key: str | None,
        revision: str,
        no_prompt: bool,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        dry_run: bool,
        use_logger: bool,
        no_echo: bool,
        summary_only: bool,
        no_auto_sync: bool,
        allow_missing: bool,
        no_verify_checksums: bool,
    ) -> None:
        """Upgrade the database to the latest revision."""
        ctx = _ensure_click_context()
        echo_setting, summary_setting, echo_enabled, _should_echo = _create_echo_settings(
            no_echo, summary_only, use_logger
        )
        upgrade_kwargs: dict[str, Any] = {
            "revision": revision,
            "allow_missing": allow_missing,
            "auto_sync": not no_auto_sync,
            "dry_run": dry_run,
            "use_logger": use_logger,
            "echo": echo_setting,
            "summary_only": summary_setting,
        }
        if no_verify_checksums:
            upgrade_kwargs["verify_checksums"] = False

        configs_to_process = process_multiple_configs(
            ctx,
            bind_key,
            include,
            exclude,
            dry_run,
            operation_name=f"upgrade to {revision}",
            echo=echo_enabled,
            before_dry_run=lambda cfg: _validate_cli_reconcilers(cfg, "upgrade", revision),
        )

        if configs_to_process is not None:
            if not configs_to_process:
                return

            if not no_prompt and not Confirm.ask(
                f"[bold]Are you sure you want to upgrade {len(configs_to_process)} configuration(s) to revision {revision}?[/]"
            ):
                if echo_enabled:
                    console.print("[yellow]Operation cancelled.[/]")
                return

            if echo_enabled:
                console.rule("[yellow]Starting multi-configuration upgrade process[/]", align="left")

            _run_multi_config_operation(
                configs_to_process,
                "upgrade",
                upgrade_kwargs,
                should_echo=_should_echo,
                progress_message=lambda name: f"[blue]Upgrading configuration: {name}[/]",
                success_message=lambda name: f"[green]✓ Successfully upgraded: {name}[/]",
                failure_message=lambda name, e: f"[red]✗ Failed to upgrade {name}: {escape(str(e))}[/]",
            )
        else:
            if echo_enabled:
                console.rule("[yellow]Starting database upgrade process[/]", align="left")
            input_confirmed = (
                True
                if no_prompt
                else Confirm.ask(
                    f"[bold]Are you sure you want to migrate the database to the `{revision}` revision?[/]"
                )
            )
            if input_confirmed:
                sqlspec_config = get_config_by_bind_key(ctx, bind_key)
                _dispatch_migration_call(sqlspec_config, "upgrade", **upgrade_kwargs)

    @database_group.command(help="Stamp the revision table with the given revision")
    @click.argument("revision", type=str)
    @bind_key_option
    @no_prompt_option
    def stamp(bind_key: str | None, revision: str, no_prompt: bool) -> None:  # pyright: ignore[reportUnusedFunction]
        """Stamp the revision table with the given revision."""
        ctx = _ensure_click_context()
        input_confirmed = (
            True
            if no_prompt
            else Confirm.ask(f"[bold]Are you sure you want to stamp the database to the `{revision}` revision?[/]")
        )
        if input_confirmed:
            sqlspec_config = get_config_by_bind_key(ctx, bind_key)
            _dispatch_migration_call(sqlspec_config, "stamp", revision=revision)

    @database_group.command(name="init", help="Initialize migrations for the project.")
    @bind_key_option
    @click.argument("directory", default=None, required=False)
    @click.option(
        "--package/--no-package", default=True, show_default=True, help="Create `__init__.py` for created folder"
    )
    @no_prompt_option
    def init_sqlspec(  # pyright: ignore[reportUnusedFunction]
        bind_key: str | None, directory: str | None, package: bool, no_prompt: bool
    ) -> None:
        """Initialize the database migrations.

        Sync configs are handled inline while async configs run via a single ``run_`` call so migrations stay in sync.
        """
        ctx = _ensure_click_context()

        console.rule("[yellow]Initializing database migrations.", align="left")
        input_confirmed = (
            True
            if no_prompt
            else Confirm.ask("[bold]Are you sure you want to initialize migrations for the project?[/]")
        )
        if not input_confirmed:
            return

        configs = [get_config_by_bind_key(ctx, bind_key)] if bind_key is not None else ctx.obj["configs"]

        sync_configs = [cfg for cfg in configs if not cfg.is_async]
        async_configs = [cfg for cfg in configs if cfg.is_async]
        initialized_dirs: set[Path] = set()

        for config in sync_configs:
            migration_config_dict = config.migration_config or {}
            target_directory = (
                str(migration_config_dict.get("script_location", "migrations")) if directory is None else directory
            )
            resolved_dir = Path(target_directory).resolve()
            if resolved_dir in initialized_dirs:
                continue
            initialized_dirs.add(resolved_dir)
            migration_commands = _create_cli_migration_commands(config)
            try:
                migration_commands.init(directory=target_directory, package=package)
            except SQLSpecError as exc:
                raise click.ClickException(str(exc)) from exc

        if async_configs:
            async_targets: list[tuple[AnyDatabaseConfig, str]] = []
            for config in async_configs:
                migration_config_dict = config.migration_config or {}
                target_directory = (
                    str(migration_config_dict.get("script_location", "migrations")) if directory is None else directory
                )
                resolved_dir = Path(target_directory).resolve()
                if resolved_dir in initialized_dirs:
                    continue
                initialized_dirs.add(resolved_dir)
                async_targets.append((config, target_directory))

            async def _init_async_configs() -> None:
                for config, target_directory in async_targets:
                    migration_commands: AsyncMigrationCommands[Any] = cast(
                        "AsyncMigrationCommands[Any]", _create_cli_migration_commands(config)
                    )
                    try:
                        await migration_commands.init(directory=target_directory, package=package)
                    except SQLSpecError as exc:
                        raise click.ClickException(str(exc)) from exc

            if async_targets:
                run_(_init_async_configs)()

    @group_command(
        database_group, name="create-migration", help="Create a new migration revision.", aliases=["make-migration"]
    )
    @bind_key_option
    @click.option("-m", "--message", default=None, help="Revision message")
    @click.option(
        "--format",
        "--file-type",
        "file_format",
        type=click.Choice(["sql", "py"]),
        default=None,
        help="File format for the generated migration (defaults to template profile)",
    )
    @click.option(
        "--from-schema", is_flag=True, default=False, help="Bootstrap migration with current database schema DDL."
    )
    @click.option(
        "--from-data",
        default=None,
        type=str,
        help=(
            "Bootstrap migration DDL from a data file or existing staging table. Values containing a path separator "
            "or ending in a data suffix are files; other values are table names."
        ),
    )
    @click.option("--schema", default=None, type=str, help="Database schema name for --from-schema or --from-data.")
    @click.option("--target-table", default=None, type=str, help="Target table name when bootstrapping from data.")
    @no_prompt_option
    def create_revision(
        bind_key: str | None,
        message: str | None,
        file_format: str | None,
        from_schema: bool,
        from_data: str | None,
        schema: str | None,
        target_table: str | None,
        no_prompt: bool,
    ) -> None:
        """Create a new database revision."""
        ctx = _ensure_click_context()

        if from_data is not None and not target_table:
            from sqlspec.migrations import commands as migration_commands_module

            if not migration_commands_module.MigrationCommandsCore._looks_like_data_path(from_data):
                msg = "--target-table is required when --from-data specifies a source table name."
                raise click.ClickException(msg)

        console.rule("[yellow]Creating new migration revision[/]", align="left")
        message_text = message
        if message_text is None:
            message_text = (
                "new migration" if no_prompt else Prompt.ask("Please enter a message describing this revision")
            )

        sqlspec_config = get_config_by_bind_key(ctx, bind_key)
        _dispatch_migration_call(
            sqlspec_config,
            "revision",
            message=message_text,
            file_type=file_format,
            from_schema=from_schema,
            from_data=from_data,
            schema=schema,
            target_table=target_table,
        )

    @database_group.command(name="fix", help="Convert timestamp migrations to sequential format.")
    @bind_key_option
    @dry_run_option
    @no_prompt_option
    @include_option
    @exclude_option
    @use_logger_option
    @no_echo_option
    @click.option("--no-database", is_flag=True, help="Skip database record updates")
    @click.option(
        "--accept-checksums",
        is_flag=True,
        default=False,
        help="Skip file renames and accept drifted checksums in the tracking table.",
    )
    @click.option(
        "--versions",
        multiple=True,
        help="Comma-separated or repeated applied migration versions to accept checksums for.",
    )
    def fix_migrations(
        bind_key: str | None,
        dry_run: bool,
        no_prompt: bool,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        use_logger: bool,
        no_echo: bool,
        no_database: bool,
        accept_checksums: bool,
        versions: "tuple[str, ...]",
    ) -> None:
        """Convert timestamp migrations to sequential format and sync applied checksums."""
        ctx = _ensure_click_context()
        _, _, echo_enabled, _should_echo = _create_echo_settings(no_echo, False, use_logger)
        fix_kwargs: dict[str, Any] = {"dry_run": dry_run, "update_database": not no_database, "yes": no_prompt}
        if accept_checksums:
            fix_kwargs["accept_checksums"] = True
        if versions:
            fix_kwargs["versions"] = versions

        configs_to_process = process_multiple_configs(
            ctx, bind_key, include, exclude, dry_run=dry_run, operation_name="fix migrations", echo=echo_enabled
        )
        if configs_to_process is not None:
            if not configs_to_process:
                return
            if echo_enabled:
                console.rule("[yellow]Migration Fix Command[/]", align="left")
            _run_multi_config_operation(
                configs_to_process,
                "fix",
                fix_kwargs,
                should_echo=_should_echo,
                progress_message=lambda name: f"[blue]Fixing configuration: {name}[/]",
                success_message=lambda name: f"[green]✓ Successfully fixed: {name}[/]",
                failure_message=lambda name, e: f"[red]✗ Failed to fix {name}: {escape(str(e))}[/]",
            )
            return

        if echo_enabled:
            console.rule("[yellow]Migration Fix Command[/]", align="left")
        sqlspec_config = get_config_by_bind_key(ctx, bind_key)
        _dispatch_migration_call(sqlspec_config, "fix", **fix_kwargs)

    @database_group.command(name="squash")
    @bind_key_option
    @click.argument("version_range", required=False, default=None)
    @click.option("-m", "--message", required=False, default=None, help="Description for the squashed migration.")
    @dry_run_option
    @no_prompt_option
    @include_option
    @exclude_option
    @use_logger_option
    @no_echo_option
    @click.option("--no-database", is_flag=True, help="Skip database record updates")
    @click.option("--allow-gaps", is_flag=True, help="Allow gaps in version sequence")
    @click.option(
        "--output-format",
        type=click.Choice(["sql", "py"], case_sensitive=False),
        default="sql",
        help="Output format for squashed migration (default: sql)",
    )
    @click.option(
        "--strategy",
        type=click.Choice(["ddl", "schema", "concat"], case_sensitive=False),
        default="concat",
        show_default=True,
        help=(
            "Squash strategy: keep every statement in order (concat), fold DDL into its final shape and refuse "
            "ranges that cannot be folded faithfully (ddl), or reflect the live database schema (schema)."
        ),
    )
    @click.option(
        "--single-file/--split",
        "single_file",
        default=None,
        help=(
            "Force a single squashed file (--single-file) or split when file types or "
            "execution directives change (--split)."
        ),
    )
    def squash_migrations(
        bind_key: str | None,
        version_range: str | None,
        message: str | None,
        dry_run: bool,
        no_prompt: bool,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        use_logger: bool,
        no_echo: bool,
        no_database: bool,
        allow_gaps: bool,
        output_format: str,
        strategy: str,
        single_file: bool | None,
    ) -> None:
        """Squash multiple sequential migrations into a single file.

        VERSION_RANGE accepts START:END, START..END, or START-END, for example 1:7.
        """
        ctx = _ensure_click_context()
        _, _, echo_enabled, _should_echo = _create_echo_settings(no_echo, False, use_logger)

        start_version: str | None = None
        end_version: str | None = None
        if version_range is not None:
            from sqlspec.migrations.squash import parse_version_range

            try:
                start_version, end_version = parse_version_range(version_range)
            except ValueError as exc:
                raise click.ClickException(str(exc)) from exc

        squash_kwargs: dict[str, Any] = {
            "start_version": start_version,
            "end_version": end_version,
            "description": message,
            "dry_run": dry_run,
            "update_database": not no_database,
            "yes": no_prompt,
            "allow_gaps": allow_gaps,
            "output_format": output_format.lower(),
            "strategy": strategy.lower(),
        }
        if single_file is not None:
            squash_kwargs["single_file"] = single_file

        configs_to_process = process_multiple_configs(
            ctx, bind_key, include, exclude, dry_run=False, operation_name="squash migrations", echo=echo_enabled
        )
        if configs_to_process is not None:
            if not configs_to_process:
                return
            if echo_enabled:
                console.rule("[yellow]Migration Squash Command[/]", align="left")
            _run_multi_config_operation(
                configs_to_process,
                "squash",
                squash_kwargs,
                should_echo=_should_echo,
                progress_message=lambda name: f"[blue]Squashing configuration: {name}[/]",
                success_message=lambda name: f"[green]✓ Successfully squashed: {name}[/]",
                failure_message=lambda name, e: f"[red]✗ Failed to squash {name}: {escape(str(e))}[/]",
            )
            return

        if echo_enabled:
            console.rule("[yellow]Migration Squash Command[/]", align="left")
        sqlspec_config = get_config_by_bind_key(ctx, bind_key)
        _dispatch_migration_call(sqlspec_config, "squash", **squash_kwargs)

    @database_group.command(name="dump-schema", help="Export the current database schema DDL.")
    @click.option(
        "-o", "--output", type=click.Path(path_type=Path), default=None, help="Output file path for schema DDL."
    )
    @click.option("--schema", default=None, help="Database schema name to inspect.")
    @click.option(
        "--include-migrations-table",
        is_flag=True,
        default=False,
        help="Include the migration tracking table in the exported DDL.",
    )
    @click.option(
        "--prefer-native/--synthesize",
        default=True,
        help="Prefer engine-native catalog DDL when available or synthesize via SQLSpec builders.",
    )
    @click.option("--target-dialect", default=None, help="Target SQLGlot dialect for cross-dialect DDL transpilation.")
    @bind_key_option
    @include_option
    @exclude_option
    @no_echo_option
    def dump_schema_cmd(
        output: Path | None,
        schema: str | None,
        include_migrations_table: bool,
        prefer_native: bool,
        target_dialect: str | None,
        bind_key: str | None,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        no_echo: bool,
    ) -> None:
        """Export current database schema DDL.

        Without ``--output`` the DDL is written to stdout byte-for-byte (no Rich markup or wrapping) so it can be
        redirected to a file.
        """
        ctx = _ensure_click_context()
        echo_value = not no_echo

        def _write_ddl(rendered: str) -> None:
            if output is None and echo_value:
                sys.stdout.write(rendered)
                sys.stdout.flush()

        dump_kwargs: dict[str, Any] = {
            "output_path": output,
            "schema": schema,
            "include_migrations_table": include_migrations_table,
            "prefer_native": prefer_native,
            "target_dialect": target_dialect,
            "echo": echo_value,
        }

        configs_to_process = process_multiple_configs(
            ctx,
            bind_key,
            include,
            exclude,
            dry_run=False,
            operation_name="dump schema",
            echo=echo_value,
            output_console=stderr_console,
        )
        if configs_to_process is not None:
            if not configs_to_process:
                return
            if output is not None:
                msg = (
                    "Cannot use a single --output file when dumping schema across multiple configurations; "
                    "specify --bind-key or omit --output."
                )
                raise click.ClickException(msg)
            _run_multi_config_operation(
                configs_to_process,
                "dump_schema",
                dump_kwargs,
                should_echo=lambda _cfg: echo_value,
                progress_message=lambda name: f"[blue]Dumping schema for configuration: {name}[/]",
                success_message=None,
                failure_message=lambda name, e: f"[red]✗ Failed to dump schema for {name}: {escape(str(e))}[/]",
                output_console=stderr_console,
                on_result=_write_ddl,
            )
            return

        sqlspec_config = get_config_by_bind_key(ctx, bind_key)
        _write_ddl(_dispatch_migration_call(sqlspec_config, "dump_schema", **dump_kwargs))

    @database_group.command(
        name="verify", help="Verify database migration tracking records against migration files on disk."
    )
    @click.option(
        "--strict",
        is_flag=True,
        default=False,
        help="Exit non-zero on checksum mismatch, orphaned applied migration, or partially applied squash.",
    )
    @click.option("--fail-on-pending", is_flag=True, default=False, help="Exit non-zero when migrations are pending.")
    @click.option(
        "--against-ref",
        default=None,
        help="Compare working-tree migration files against a git ref without opening a database connection.",
    )
    @click.option(
        "--json",
        "json_output",
        is_flag=True,
        default=False,
        help="Emit one JSON array of verification reports to stdout with no other stdout output.",
    )
    @bind_key_option
    @include_option
    @exclude_option
    @use_logger_option
    @no_echo_option
    def verify_migrations_cmd(
        strict: bool,
        fail_on_pending: bool,
        against_ref: str | None,
        json_output: bool,
        bind_key: str | None,
        include: "tuple[str, ...]",
        exclude: "tuple[str, ...]",
        use_logger: bool,
        no_echo: bool,
    ) -> None:
        """Verify database migration tracking records against migration files on disk.

        Verification is read-only and never creates the tracking table. With ``--against-ref``,
        verifies migration files against a git ref offline.
        """
        ctx = _ensure_click_context()
        effective_strict = strict or against_ref is not None
        echo_setting, _, echo_enabled, _should_echo = _create_echo_settings(no_echo, False, use_logger)
        if json_output:
            echo_setting = False
            echo_enabled = False
        verify_kwargs: dict[str, Any] = {
            "strict": False if json_output else effective_strict,
            "fail_on_pending": False if json_output else fail_on_pending,
            "use_logger": False if json_output else use_logger,
            "echo": echo_setting,
        }
        if against_ref is not None:
            verify_kwargs["against_ref"] = against_ref

        configs_to_process = process_multiple_configs(
            ctx, bind_key, include, exclude, dry_run=False, operation_name="verify migrations", echo=echo_enabled
        )
        if json_output:
            target_configs: list[tuple[str, AnyDatabaseConfig]]
            if configs_to_process is not None:
                target_configs = list(configs_to_process)
            else:
                single_cfg = get_config_by_bind_key(ctx, bind_key)
                single_name = single_cfg.bind_key or str(type(single_cfg).__name__)
                target_configs = [(single_name, single_cfg)]
            reports: list[dict[str, Any]] = []
            failed = False
            for config_name, config in target_configs:
                report = cast("dict[str, Any]", _dispatch_migration_call(config, "verify", **verify_kwargs))
                reports.append({"config": config_name, **report})
                if (effective_strict and not report.get("valid", True)) or (
                    fail_on_pending and bool(report.get("pending_versions"))
                ):
                    failed = True
            sys.stdout.write(to_json(reports) + "\n")
            sys.stdout.flush()
            if failed:
                raise SystemExit(1)
            return

        if configs_to_process is not None:
            if not configs_to_process:
                return
            _run_multi_config_operation(
                configs_to_process,
                "verify",
                verify_kwargs,
                should_echo=_should_echo,
                progress_message=lambda name: f"[blue]Verifying configuration: {name}[/]",
                success_message=None,
                failure_message=lambda name, e: f"[red]✗ Verification failed for {name}: {escape(str(e))}[/]",
            )
            return

        sqlspec_config = get_config_by_bind_key(ctx, bind_key)
        _dispatch_migration_call(sqlspec_config, "verify", **verify_kwargs)

    @database_group.command(name="show-config", help="Show all configurations with migrations enabled.")
    @bind_key_option
    def show_config(bind_key: str | None = None) -> None:  # pyright: ignore[reportUnusedFunction]
        """Show and display all configurations with migrations enabled.

        Providing a bind key validates that config while still iterating the original config list to remain compatible with existing callers.
        """
        ctx = _ensure_click_context()

        if bind_key is not None:
            get_config_by_bind_key(ctx, bind_key)
            migration_configs: list[tuple[str, AnyDatabaseConfig]] = [
                (bind_key, cfg) for cfg in ctx.obj["configs"] if cfg.bind_key == bind_key and cfg.migration_config
            ]
        else:
            migration_configs = get_configs_with_migrations(ctx)

        if not migration_configs:
            console.print("[yellow]No configurations with migrations detected.[/]")
            return

        table = create_table(title="Migration Configurations")
        table.add_column("Configuration Name", style="cyan")
        table.add_column("Migration Path", style="blue")
        table.add_column("Status", style="green")

        for config_name, config in migration_configs:
            migration_config_dict = config.migration_config or {}
            script_location = migration_config_dict.get("script_location", "migrations")
            table.add_row(config_name, str(script_location), "Migration Enabled")

        console.print(table)
        console.print(f"[blue]Found {len(migration_configs)} configuration(s) with migrations enabled.[/]")

    @database_group.group(name="adk", hidden=True, help="[Deprecated] ADK extension commands")
    def adk_group() -> None:  # pyright: ignore[reportUnusedFunction]
        """ADK extension commands (deprecated in SQLSpec 0.77.0, removed in 0.80.0)."""
        warn_deprecation(
            version="0.77.0",
            deprecated_name="sqlspec adk",
            kind="function",
            removal_in="0.80.0",
            info="The Google ADK CLI commands are deprecated in SQLSpec.",
        )
        console.print(
            "[yellow]Warning: 'sqlspec adk' commands are deprecated in SQLSpec 0.77.0 and will be removed in 0.80.0.[/]"
        )

    @adk_group.group(name="memory", help="[Deprecated] ADK memory store commands")
    def adk_memory_group() -> None:  # pyright: ignore[reportUnusedFunction]
        """ADK memory store commands."""

    @adk_memory_group.command(name="cleanup", help="Delete memory entries older than N days")
    @bind_key_option
    @click.option("--days", type=int, required=True, help="Delete entries older than this many days")
    def cleanup_memory(bind_key: str | None, days: int) -> None:  # pyright: ignore[reportUnusedFunction]
        """Cleanup memory entries older than N days."""
        ctx = _ensure_click_context()
        configs = _adk_configs(ctx, bind_key)

        if not configs:
            console.print("[yellow]No ADK configurations found.[/]")
            return

        for cfg in configs:
            config_name = cfg.bind_key or "default"
            if not _is_adk_memory_enabled(cfg):
                console.print(f"[yellow]Memory disabled for {config_name}; skipping.[/]")
                continue

            store_class = _get_memory_store_class(cfg)
            if store_class is None:
                console.print(f"[yellow]No memory store found for {config_name}; skipping.[/]")
                continue

            if cfg.is_async:
                async_store = cast("BaseAsyncADKMemoryStore[Any]", store_class(cfg))
                deleted = run_(_cleanup_memory_entries_async)(async_store, days)
                console.print(f"[green]✓[/] {config_name}: deleted {deleted} memory entries older than {days} days")
                continue
            sync_store = cast("BaseSyncADKMemoryStore[Any]", store_class(cfg))
            deleted = sync_store.delete_entries_older_than(days)
            console.print(f"[green]✓[/] {config_name}: deleted {deleted} memory entries older than {days} days")

    @adk_memory_group.command(name="verify", help="Verify memory table exists and is reachable")
    @bind_key_option
    def verify_memory(bind_key: str | None) -> None:  # pyright: ignore[reportUnusedFunction]
        """Verify memory tables are reachable for configured adapters."""
        ctx = _ensure_click_context()
        configs = _adk_configs(ctx, bind_key)

        if not configs:
            console.print("[yellow]No ADK configurations found.[/]")
            return

        failed_configs: list[str] = []
        for cfg in configs:
            config_name = cfg.bind_key or "default"
            if not _is_adk_memory_enabled(cfg):
                console.print(f"[yellow]Memory disabled for {config_name}; skipping.[/]")
                continue

            store_class = _get_memory_store_class(cfg)
            if store_class is None:
                console.print(f"[yellow]No memory store found for {config_name}; skipping.[/]")
                continue

            try:
                if cfg.is_async:
                    async_cfg = cast("AsyncDatabaseConfig[Any, Any, Any] | NoPoolAsyncConfig[Any, Any]", cfg)
                    async_store = cast("BaseAsyncADKMemoryStore[Any]", store_class(async_cfg))
                    run_(_verify_memory_table_async)(async_cfg, async_store.memory_table)
                    console.print(f"[green]✓[/] {config_name}: memory table reachable")
                    continue
                sync_cfg = cast("SyncDatabaseConfig[Any, Any, Any] | NoPoolSyncConfig[Any, Any]", cfg)
                sync_store = cast("BaseSyncADKMemoryStore[Any]", store_class(sync_cfg))
                with sync_cfg.provide_session() as driver:
                    quoted_table = _quote_verified_table_identifier(
                        sync_cfg, sync_store.memory_table, _resolve_verify_dialect(sync_cfg, driver)
                    )
                    driver.execute(f"SELECT 1 FROM {quoted_table} WHERE 1 = 0")
                console.print(f"[green]✓[/] {config_name}: memory table reachable")
            except Exception as exc:
                console.print(f"[red]✗[/] {config_name}: {escape(str(exc))}")
                failed_configs.append(config_name)

        if failed_configs:
            msg = f"Memory table verification failed for: {', '.join(failed_configs)}"
            raise click.ClickException(msg)

    return database_group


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


def __getattr__(name: str) -> Any:
    """Lazily construct the root Click command group for CLI documentation tools."""
    if name == "cli":
        return add_migration_commands()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


_BACKTICK_QUOTE_DIALECTS: Final[frozenset[str]] = frozenset({"mysql", "mariadb", "bigquery", "spanner"})
_BRACKET_QUOTE_DIALECTS: Final[frozenset[str]] = frozenset({"tsql", "mssql", "sybase"})
_UPPERCASE_QUOTE_DIALECTS: Final[frozenset[str]] = frozenset({"oracle", "db2", "snowflake", "teradata", "vantage"})
_LOWERCASE_QUOTE_DIALECTS: Final[frozenset[str]] = frozenset({
    "postgres",
    "postgresql",
    "pgvector",
    "paradedb",
    "pg_textsearch",
    "pgtextsearch",
    "cockroach",
    "cockroachdb",
    "spangres",
})
_DBO_DEFAULT_SCHEMA_ADAPTERS: Final[frozenset[str]] = frozenset({"mssql_python", "pymssql", "sybase"})
_TSQL_DIALECTS: Final[frozenset[str]] = frozenset({"tsql", "mssql"})
_MIN_QUOTED_TOKEN_LEN: Final[int] = 2


def _normalize_verify_dialect(dialect: Any) -> str | None:
    """Normalize a string or SQLGlot Dialect class/instance to a lowercase dialect name."""
    from sqlglot.dialects.dialect import Dialect

    if isinstance(dialect, str):
        cleaned = dialect.strip().lower()
        return cleaned or None
    if isinstance(dialect, type) and issubclass(dialect, Dialect):
        return dialect.__name__.lower()
    if isinstance(dialect, Dialect):
        return type(dialect).__name__.lower()
    return None


def _resolve_verify_dialect(config: Any, driver: Any = None) -> str | None:
    """Resolve the active SQL dialect for ADK table verification."""
    from sqlspec.migrations.context import MigrationContext

    driver_dialect_name = getattr(driver, "_dialect_name", None)
    if isinstance(driver_dialect_name, str) and (cleaned_name := driver_dialect_name.strip().lower()):
        return cleaned_name
    return (
        _normalize_verify_dialect(getattr(getattr(driver, "statement_config", None), "dialect", None))
        or _normalize_verify_dialect(MigrationContext.from_config(config).dialect)
        or _normalize_verify_dialect(getattr(driver, "dialect", None))
    )


def _split_identifier_tokens(identifier: str) -> list[tuple[str, bool]]:
    """Split a qualified SQL identifier into ``(unquoted_part, was_quoted)`` tokens."""
    cleaned = identifier.strip()
    if not cleaned:
        return []

    raw_parts: list[str] = []
    chars: list[str] = []
    quote_end = ""
    index = 0
    length = len(cleaned)
    while index < length:
        char = cleaned[index]
        if quote_end:
            chars.append(char)
            if char == quote_end:
                if index + 1 < length and cleaned[index + 1] == quote_end:
                    chars.append(cleaned[index + 1])
                    index += 2
                    continue
                quote_end = ""
            index += 1
            continue
        if char == "[":
            quote_end = "]"
            chars.append(char)
            index += 1
            continue
        if char in {'"', "`"}:
            quote_end = char
            chars.append(char)
            index += 1
            continue
        if char == ".":
            part = "".join(chars).strip()
            if part:
                raw_parts.append(part)
            chars.clear()
            index += 1
            continue
        chars.append(char)
        index += 1

    tail = "".join(chars).strip()
    if tail:
        raw_parts.append(tail)

    tokens: list[tuple[str, bool]] = []
    for raw in raw_parts:
        if len(raw) >= _MIN_QUOTED_TOKEN_LEN and raw[0] == "[" and raw[-1] == "]":
            tokens.append((raw[1:-1].replace("]]", "]"), True))
        elif len(raw) >= _MIN_QUOTED_TOKEN_LEN and raw[0] == '"' and raw[-1] == '"':
            tokens.append((raw[1:-1].replace('""', '"'), True))
        elif len(raw) >= _MIN_QUOTED_TOKEN_LEN and raw[0] == "`" and raw[-1] == "`":
            tokens.append((raw[1:-1].replace("``", "`"), True))
        else:
            tokens.append((raw, False))
    return tokens


def _quote_identifier_token(part: str, *, was_quoted: bool, normalized_dialect: str) -> str:
    """Quote a single identifier token using dialect-specific delimiters and case folding."""
    if normalized_dialect in _BACKTICK_QUOTE_DIALECTS:
        return f"`{part.replace('`', '``')}`"
    if normalized_dialect in _BRACKET_QUOTE_DIALECTS:
        return f"[{part.replace(']', ']]')}]"
    if normalized_dialect in _UPPERCASE_QUOTE_DIALECTS:
        folded = part if was_quoted else part.upper()
        return f'"{folded.replace(chr(34), chr(34) * 2)}"'
    if normalized_dialect in _LOWERCASE_QUOTE_DIALECTS:
        folded = part if was_quoted else part.lower()
        return f'"{folded.replace(chr(34), chr(34) * 2)}"'
    return f'"{part.replace(chr(34), chr(34) * 2)}"'


def _quote_identifier_for_dialect(identifier: str, dialect: str | None) -> str:
    """Quote a single or qualified SQL identifier for the target dialect."""
    normalized = (dialect or "").strip().lower()
    tokens = _split_identifier_tokens(identifier)
    if not tokens:
        return _quote_identifier_token(identifier, was_quoted=False, normalized_dialect=normalized)
    return ".".join(
        _quote_identifier_token(part, was_quoted=was_quoted, normalized_dialect=normalized)
        for part, was_quoted in tokens
    )


def _quote_verified_table_identifier(config: Any, memory_table: str, dialect: str | None) -> str:
    """Quote and default-schema qualify an ADK memory table identifier for verification."""
    normalized = (dialect or "").strip().lower()
    tokens = _split_identifier_tokens(memory_table)
    if len(tokens) == 1:
        adapter_name = resolve_adapter_name(config)
        cleaned_table = memory_table.strip()
        if adapter_name in _DBO_DEFAULT_SCHEMA_ADAPTERS or (
            adapter_name == "arrow_odbc" and normalized in _TSQL_DIALECTS
        ):
            return _quote_identifier_for_dialect(f"[dbo].{cleaned_table}", dialect)
        if adapter_name == "sqlanywhere":
            return _quote_identifier_for_dialect(f'"DBA".{cleaned_table}', dialect)
    return _quote_identifier_for_dialect(memory_table, dialect)


if TYPE_CHECKING:
    _SQLSpecGroupBase = Group
else:
    _SQLSpecGroupBase = alias_group(BASE_GROUP_CLASS, command_order=COMMAND_ORDER)


class _SQLSpecGroup(_SQLSpecGroupBase):
    """Click group that records raw CLI arguments prior to subcommand resolution."""

    def parse_args(self, ctx: "click.Context", args: "list[str]") -> "list[str]":
        ctx.ensure_object(dict)
        raw_args = args[: args.index("--")] if "--" in args else args
        ctx.obj["_raw_cli_args"] = tuple(raw_args)
        return super().parse_args(ctx, args)


def _should_skip_config_resolution(ctx: "click.Context") -> bool:
    if ctx.resilient_parsing:
        return True
    help_flags = set(ctx.help_option_names) | {"--help", "-h"}
    raw_args = ctx.obj.get("_raw_cli_args") if isinstance(ctx.obj, dict) else None
    if raw_args is not None:
        return any(arg in help_flags for arg in raw_args)
    argv_tail = sys.argv[1:]
    argv_args = argv_tail[: argv_tail.index("--")] if "--" in argv_tail else argv_tail
    return any(arg in help_flags for arg in argv_args)


def _ensure_click_context() -> "click.Context":
    """Return the active Click context."""
    return cast("click.Context", click.get_current_context())
