"""Create Litestar session table migration using store DDL definitions."""

from typing import TYPE_CHECKING, Final, NoReturn

from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.adapters import resolve_adapter_name, resolve_extension_store_class
from sqlspec.utils.logging import get_logger

if TYPE_CHECKING:
    from sqlspec.extensions.litestar.store import BaseSQLSpecStore
    from sqlspec.migrations.context import MigrationContext

__all__ = ("down", "up")

logger: Final = get_logger("sqlspec.migrations.litestar.session")


async def up(context: "MigrationContext | None" = None) -> "list[str]":
    """Create the litestar session table using store DDL definitions.

    This migration delegates to the appropriate store class to generate
    dialect-specific DDL. The store classes contain the single source of
    truth for session table schemas.

    Args:
        context: Migration context containing config.

    Returns:
        List of SQL statements to execute for upgrade.
    """
    store_class = _get_store_class(context)
    if context is None or context.config is None:
        _raise_missing_config()
    store = store_class(config=context.config)
    if context.driver is not None:
        if context.is_async_driver:
            await store.prepare_schema_async(context.driver)
        else:
            store.prepare_schema_sync(context.driver)

    return [store._table_ddl()]  # pyright: ignore[reportPrivateUsage]


async def down(context: "MigrationContext | None" = None) -> "list[str]":
    """Drop the litestar session table using store DDL definitions.

    This migration delegates to the appropriate store class to generate
    dialect-specific DROP statements. The store classes contain the single
    source of truth for session table schemas.

    Args:
        context: Migration context containing config.

    Returns:
        List of SQL statements to execute for downgrade.
    """
    store_class = _get_store_class(context)
    if context is None or context.config is None:
        _raise_missing_config()
    store = store_class(config=context.config)

    return store._drop_table_sql()  # pyright: ignore[reportPrivateUsage]


def _get_store_class(context: "MigrationContext | None") -> "type[BaseSQLSpecStore]":
    """Get the appropriate store class for the migration context configuration.

    Args:
        context: Migration context containing config.

    Returns:
        Store class matching the config's adapter.
    """
    if not context or not context.config:
        _raise_missing_config()

    config = context.config
    config_class = type(config)
    config_module = config_class.__module__
    config_name = config_class.__name__
    adapter_name = resolve_adapter_name(config)
    store_class_name = config_name.replace("Config", "Store")
    store_path = (
        f"sqlspec.adapters.{adapter_name}.litestar.store.{store_class_name}"
        if adapter_name is not None
        else f"{config_module}.{store_class_name}"
    )

    try:
        store_class = resolve_extension_store_class(
            config, extension="litestar", store_attr="litestar_store_class", store_suffix="Store"
        )
    except ImportError as e:
        _raise_store_import_failed(store_path, e)

    if store_class is None:
        if adapter_name is None:
            _raise_unsupported_config(f"{config_module}.{config_name}")
        _raise_store_import_failed(store_path, ImportError(store_class_name))

    return store_class


def _raise_missing_config() -> NoReturn:
    """Raise error when migration context has no config.

    Raises:
        SQLSpecError: Always raised.
    """
    msg = "Migration context must have a config to determine store class"
    raise SQLSpecError(msg)


def _raise_unsupported_config(config_type: str) -> NoReturn:
    """Raise error for unsupported config type.

    Args:
        config_type: The unsupported config type name.

    Raises:
        SQLSpecError: Always raised with config type info.
    """
    msg = f"Unsupported config type for Litestar session migration: {config_type}"
    raise SQLSpecError(msg)


def _raise_store_import_failed(store_path: str, error: ImportError) -> NoReturn:
    """Raise error when store class import fails.

    Args:
        store_path: The import path that failed.
        error: The original import error.

    Raises:
        SQLSpecError: Always raised with import details.
    """
    msg = f"Failed to import Litestar store class from {store_path}: {error}"
    raise SQLSpecError(msg) from error
