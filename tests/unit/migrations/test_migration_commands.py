"""Unit tests for migration commands functionality.

Tests focused on MigrationCommands class behavior including:
- Async/sync command delegation
- Initialization behavior
- Configuration handling
- Error scenarios and edge cases
- Command routing and parameter passing
"""

import ast
import gzip
import hashlib
import inspect
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

import sqlspec.migrations.commands as commands_module
from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.adapters.asyncpg.config import AsyncpgConfig
from sqlspec.adapters.psqlpy.config import PsqlpyConfig
from sqlspec.adapters.psycopg.config import PsycopgAsyncConfig, PsycopgSyncConfig
from sqlspec.adapters.sqlite.config import SqliteConfig
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.base import AppliedMigrationRecord, BaseMigrationCommands, LoadedMigrationMetadata
from sqlspec.migrations.commands import (
    AsyncMigrationCommands,
    MigrationCommandsCore,
    SyncMigrationCommands,
    create_migration_commands,
)
from sqlspec.migrations.fix import MigrationFixer
from sqlspec.migrations.runner import BaseMigrationRunner
from sqlspec.migrations.tracker import AsyncMigrationTracker, SyncMigrationTracker
from sqlspec.migrations.validation import detect_out_of_order_migrations
from sqlspec.observability import ObservabilityRuntime
from sqlspec.utils.tenant import TenantContext


@pytest.fixture
def sync_config() -> SqliteConfig:
    """Create a sync database config for testing."""
    return SqliteConfig(connection_config={"database": ":memory:"})


@pytest.fixture
def async_config() -> AiosqliteConfig:
    """Create an async database config for testing."""
    return AiosqliteConfig(connection_config={"database": ":memory:"})


@pytest.mark.parametrize("tenant_scope", [False, True])
@pytest.mark.parametrize("is_async", [False, True])
def test_migrations_reject_tenant_configuration(tenant_scope: bool, is_async: bool) -> None:
    config = AiosqliteConfig() if is_async else SqliteConfig()
    config.driver_features["tenant_strategy"] = object()
    with TenantContext.scope("tenant-a") if tenant_scope else TenantContext.bypass():
        with pytest.raises(MigrationError, match=r"tenant_strategy.*separate configuration"):
            create_migration_commands(config)


def test_migrations_reject_tenant_strategy_after_direct_config_derivation() -> None:
    derived = SqliteConfig()
    derived.driver_features["tenant_strategy"] = object()

    class DirectConfig(SqliteConfig):
        __slots__ = ()

        def derive_direct_config(self) -> SqliteConfig:
            return derived

    config = DirectConfig(driver_features={"direct_dsn": "sqlite://direct"})

    with pytest.raises(MigrationError, match=r"tenant_strategy.*separate configuration"):
        SyncMigrationCommands(config)


@pytest.mark.parametrize("strategy", [None, False])
def test_migrations_accept_disabled_tenant_strategy(strategy: object) -> None:
    config = SqliteConfig(driver_features={"tenant_strategy": strategy})

    assert SyncMigrationCommands(config).config is config


def test_migration_commands_sync_config_initialization(sync_config: SqliteConfig) -> None:
    """Test SyncMigrationCommands initializes correctly with sync config."""
    commands = SyncMigrationCommands(sync_config)
    assert commands is not None
    assert hasattr(commands, "runner")


def test_migration_commands_async_config_initialization(async_config: AiosqliteConfig) -> None:
    """Test AsyncMigrationCommands initializes correctly with async config."""
    commands = AsyncMigrationCommands(async_config)
    assert commands is not None
    assert hasattr(commands, "runner")


def test_cached_sync_migration_commands_have_resolved_dialect(sync_config: SqliteConfig) -> None:
    """Cached sync migration commands inherit the config's resolved dialect."""
    commands = sync_config.get_migration_commands()

    assert commands.runner.context is not None
    assert commands.runner.context.dialect == "sqlite"


def test_cached_async_migration_commands_have_resolved_dialect(async_config: AiosqliteConfig) -> None:
    """Cached async migration commands inherit the config's resolved dialect."""
    commands = async_config.get_migration_commands()

    assert commands.runner.context is not None
    assert commands.runner.context.dialect == "sqlite"


def test_migration_commands_sync_init_delegation(tmp_path: Path, sync_config: SqliteConfig) -> None:
    """Test that sync config init is delegated directly to sync implementation."""
    with patch.object(SyncMigrationCommands, "init") as mock_init:
        commands = SyncMigrationCommands(sync_config)
        migration_dir = str(tmp_path / "migrations")
        commands.init(migration_dir, package=False)
        mock_init.assert_called_once_with(migration_dir, package=False)


async def test_migration_commands_async_init_delegation(tmp_path: Path, async_config: AiosqliteConfig) -> None:
    """Test that async config init calls async method directly."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "init", new_callable=AsyncMock) as mock_init:
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        migration_dir = str(tmp_path / "migrations")
        await commands.init(migration_dir, package=True)
        mock_init.assert_called_once_with(migration_dir, package=True)


def test_migration_commands_sync_current_delegation(sync_config: SqliteConfig) -> None:
    """Test that sync config current is delegated directly to sync implementation."""
    with patch.object(SyncMigrationCommands, "current") as mock_current:
        commands = SyncMigrationCommands(sync_config)
        commands.current(verbose=True)
        mock_current.assert_called_once_with(verbose=True)


async def test_migration_commands_async_current_delegation(async_config: AiosqliteConfig) -> None:
    """Test that async config current calls async method directly."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "current", new_callable=AsyncMock) as mock_current:
        mock_current.return_value = "test_version"
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        result = await commands.current(verbose=False)
        mock_current.assert_called_once_with(verbose=False)
        assert result == "test_version"


def test_sync_current_verbose_reuses_applied_migration_query(sync_config: SqliteConfig) -> None:
    """Verbose current output should derive the current version from its history query."""
    commands = SyncMigrationCommands(sync_config)
    driver = MagicMock()
    driver.data_dictionary.get_tables.return_value = [{"table_name": "ddl_migrations"}]
    session = MagicMock()
    session.__enter__.return_value = driver
    commands.tracker = MagicMock()
    commands.tracker.version_table_name = "ddl_migrations"
    commands.tracker.version_table_schema = None
    commands.tracker.catalog_schema_name.return_value = None
    commands.tracker.get_applied_migrations.return_value = [
        {
            "version_num": "0001",
            "version_type": "sequential",
            "execution_sequence": 1,
            "description": "initial",
            "applied_at": "now",
            "execution_time_ms": 1,
            "checksum": "abc",
            "applied_by": "tester",
            "replaces": None,
        }
    ]

    with patch.object(sync_config, "provide_session", return_value=session):
        assert commands.current(verbose=True) == "0001"

    commands.tracker.get_current_version.assert_not_called()
    commands.tracker.get_applied_migrations.assert_called_once_with(driver)


async def test_async_current_verbose_reuses_applied_migration_query(async_config: AiosqliteConfig) -> None:
    """Async verbose current output should also issue one history query."""
    commands = AsyncMigrationCommands(async_config)
    driver = MagicMock()
    driver.data_dictionary.get_tables = AsyncMock(return_value=[{"table_name": "ddl_migrations"}])
    session = MagicMock()
    session.__aenter__ = AsyncMock(return_value=driver)
    session.__aexit__ = AsyncMock(return_value=None)
    commands.tracker = MagicMock()
    commands.tracker.version_table_name = "ddl_migrations"
    commands.tracker.version_table_schema = None
    commands.tracker.catalog_schema_name.return_value = None
    commands.tracker.ensure_tracking_table = AsyncMock()
    commands.tracker.get_current_version = AsyncMock()
    commands.tracker.get_applied_migrations = AsyncMock(
        return_value=[
            {
                "version_num": "0001",
                "version_type": "sequential",
                "execution_sequence": 1,
                "description": "initial",
                "applied_at": "now",
                "execution_time_ms": 1,
                "checksum": "abc",
                "applied_by": "tester",
                "replaces": None,
            }
        ]
    )

    with patch.object(async_config, "provide_session", return_value=session):
        assert await commands.current(verbose=True) == "0001"

    commands.tracker.get_current_version.assert_not_awaited()
    commands.tracker.get_applied_migrations.assert_awaited_once_with(driver)


def test_migration_commands_sync_upgrade_delegation(sync_config: SqliteConfig) -> None:
    """Test that sync config upgrade is delegated directly to sync implementation."""
    with patch.object(SyncMigrationCommands, "upgrade") as mock_upgrade:
        commands = SyncMigrationCommands(sync_config)
        commands.upgrade(revision="001")
        mock_upgrade.assert_called_once_with(revision="001")


async def test_migration_commands_async_upgrade_delegation(async_config: AiosqliteConfig) -> None:
    """Test that async config upgrade calls async method directly."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "upgrade", new_callable=AsyncMock) as mock_upgrade:
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        await commands.upgrade(revision="002")
        mock_upgrade.assert_called_once_with(revision="002")


def test_migration_commands_sync_downgrade_delegation(sync_config: SqliteConfig) -> None:
    """Test that sync config downgrade is delegated directly to sync implementation."""
    with patch.object(SyncMigrationCommands, "downgrade") as mock_downgrade:
        commands = SyncMigrationCommands(sync_config)
        commands.downgrade(revision="base")
        mock_downgrade.assert_called_once_with(revision="base")


async def test_migration_commands_async_downgrade_delegation(async_config: AiosqliteConfig) -> None:
    """Test that async config downgrade calls async method directly."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "downgrade", new_callable=AsyncMock) as mock_downgrade:
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        await commands.downgrade(revision="001")
        mock_downgrade.assert_called_once_with(revision="001")


def test_migration_commands_sync_stamp_delegation(sync_config: SqliteConfig) -> None:
    """Test that sync config stamp is delegated directly to sync implementation."""
    with patch.object(SyncMigrationCommands, "stamp") as mock_stamp:
        commands = SyncMigrationCommands(sync_config)
        commands.stamp("001")
        mock_stamp.assert_called_once_with("001")


async def test_migration_commands_async_stamp_delegation(async_config: AiosqliteConfig) -> None:
    """Test that async config stamp calls async method directly."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "stamp", new_callable=AsyncMock) as mock_stamp:
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        await commands.stamp("002")
        mock_stamp.assert_called_once_with("002")


def test_migration_commands_sync_revision_delegation(sync_config: SqliteConfig) -> None:
    """Test that sync config revision is delegated directly to sync implementation."""
    with patch.object(SyncMigrationCommands, "revision") as mock_revision:
        commands = SyncMigrationCommands(sync_config)
        commands.revision("Test revision", "sql")
        mock_revision.assert_called_once_with("Test revision", "sql")


async def test_migration_commands_async_revision_delegation(async_config: AiosqliteConfig) -> None:
    """Test that async config revision calls async method directly."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "revision", new_callable=AsyncMock) as mock_revision:
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        await commands.revision("Test async revision", "python")
        mock_revision.assert_called_once_with("Test async revision", "python")


def test_migration_commands_factory_returns_sync_for_sync_config(sync_config: SqliteConfig) -> None:
    """Test that sync config returns SyncMigrationCommands from factory."""
    commands: SyncMigrationCommands[SqliteConfig] | AsyncMigrationCommands[AiosqliteConfig] = create_migration_commands(
        sync_config
    )
    assert isinstance(commands, SyncMigrationCommands)
    assert commands.config == sync_config
    import inspect

    assert not inspect.iscoroutinefunction(commands.init)
    assert not inspect.iscoroutinefunction(commands.upgrade)
    assert not inspect.iscoroutinefunction(commands.downgrade)


def test_sync_migration_commands_initialization(sync_config: SqliteConfig) -> None:
    """Test SyncMigrationCommands proper initialization."""
    commands = SyncMigrationCommands(sync_config)
    assert commands.config == sync_config
    assert hasattr(commands, "tracker")
    assert hasattr(commands, "runner")


def test_async_migration_commands_initialization(async_config: AiosqliteConfig) -> None:
    """Test AsyncMigrationCommands proper initialization."""
    commands = AsyncMigrationCommands(async_config)
    assert commands.config == async_config
    assert hasattr(commands, "tracker")
    assert hasattr(commands, "runner")


class SchemaAwareSqliteConfig(SqliteConfig):
    supports_migration_schemas = True


class SchemaAwareAiosqliteConfig(AiosqliteConfig):
    supports_migration_schemas = True


class LegacySyncMigrationTracker(SyncMigrationTracker):
    def __init__(self, version_table_name: str = "ddl_migrations") -> None:
        super().__init__(version_table_name)


class LegacyAsyncMigrationTracker(AsyncMigrationTracker):
    def __init__(self, version_table_name: str = "ddl_migrations") -> None:
        super().__init__(version_table_name)


class LegacyTrackerSqliteConfig(SqliteConfig):
    migration_tracker_type = LegacySyncMigrationTracker


class LegacyTrackerAiosqliteConfig(AiosqliteConfig):
    migration_tracker_type = LegacyAsyncMigrationTracker


def test_sync_commands_keep_legacy_tracker_constructor_shape_without_schema(tmp_path: Path) -> None:
    config = LegacyTrackerSqliteConfig(
        connection_config={"database": ":memory:"}, migration_config={"script_location": str(tmp_path)}
    )
    commands = SyncMigrationCommands(config)
    assert isinstance(commands.tracker, LegacySyncMigrationTracker)
    assert commands.tracker.version_table == "ddl_migrations"


def test_async_commands_keep_legacy_tracker_constructor_shape_without_schema(tmp_path: Path) -> None:
    config = LegacyTrackerAiosqliteConfig(
        connection_config={"database": ":memory:"}, migration_config={"script_location": str(tmp_path)}
    )
    commands = AsyncMigrationCommands(config)
    assert isinstance(commands.tracker, LegacyAsyncMigrationTracker)
    assert commands.tracker.version_table == "ddl_migrations"


def test_sync_commands_pass_resolved_tracker_schema_when_supported(tmp_path: Path) -> None:
    config = SchemaAwareSqliteConfig(
        connection_config={"database": ":memory:"},
        migration_config={"script_location": str(tmp_path), "default_schema": "app_schema"},
    )
    commands = SyncMigrationCommands(config)
    assert commands.tracker.version_table_schema == "app_schema"
    assert commands.tracker.version_table == "app_schema.ddl_migrations"


def test_async_commands_pass_resolved_tracker_schema_when_supported(tmp_path: Path) -> None:
    config = SchemaAwareAiosqliteConfig(
        connection_config={"database": ":memory:"},
        migration_config={"script_location": str(tmp_path), "version_table_schema": "history_schema"},
    )
    commands = AsyncMigrationCommands(config)
    assert commands.tracker.version_table_schema == "history_schema"
    assert commands.tracker.version_table == "history_schema.ddl_migrations"


def test_sync_validate_migration_schema_raises_for_missing_schema(tmp_path: Path) -> None:
    config = SchemaAwareSqliteConfig(
        connection_config={"database": str(tmp_path / "db.sqlite")},
        migration_config={"default_schema": "missing_schema"},
    )
    commands = SyncMigrationCommands(config)
    driver = MagicMock()
    driver.has_schema.return_value = False
    with pytest.raises(MigrationError, match="Configured schema 'missing_schema' does not exist"):
        commands._validate_migration_schema(driver)
    driver.has_schema.assert_called_once_with("missing_schema")


async def test_async_validate_migration_schema_raises_for_missing_schema(tmp_path: Path) -> None:
    config = SchemaAwareAiosqliteConfig(
        connection_config={"database": str(tmp_path / "db.sqlite")},
        migration_config={"default_schema": "missing_schema"},
    )
    commands = AsyncMigrationCommands(config)
    driver = AsyncMock()
    driver.has_schema.return_value = False
    with pytest.raises(MigrationError, match="Configured schema 'missing_schema' does not exist"):
        await commands._validate_migration_schema(driver)
    driver.has_schema.assert_awaited_once_with("missing_schema")


def test_sync_commands_reject_default_schema_when_adapter_lacks_support(sync_config: SqliteConfig) -> None:
    sync_config.set_migration_config({"default_schema": "any_schema"})
    with pytest.raises(MigrationError, match="SqliteConfig does not support migration default schemas"):
        SyncMigrationCommands(sync_config)


def test_async_commands_reject_default_schema_when_adapter_lacks_support(async_config: AiosqliteConfig) -> None:
    async_config.set_migration_config({"default_schema": "any_schema"})
    with pytest.raises(MigrationError, match="AiosqliteConfig does not support migration default schemas"):
        AsyncMigrationCommands(async_config)


def test_sync_commands_reject_version_table_schema_when_adapter_lacks_support(sync_config: SqliteConfig) -> None:
    sync_config.set_migration_config({"version_table_schema": "history"})
    with pytest.raises(
        MigrationError, match=r"does not support migration version table schemas.*version_table_schema='history'"
    ):
        SyncMigrationCommands(sync_config)


def test_async_commands_reject_version_table_schema_when_adapter_lacks_support(async_config: AiosqliteConfig) -> None:
    async_config.set_migration_config({"version_table_schema": "history"})
    with pytest.raises(
        MigrationError, match=r"does not support migration version table schemas.*version_table_schema='history'"
    ):
        AsyncMigrationCommands(async_config)


def test_commands_reject_default_schema_first_when_both_schema_options_are_set(sync_config: SqliteConfig) -> None:
    sync_config.set_migration_config({"default_schema": "any_schema", "version_table_schema": "history"})
    with pytest.raises(MigrationError, match="does not support migration default schemas"):
        SyncMigrationCommands(sync_config)


def test_commands_accept_empty_schema_options_when_adapter_lacks_support(sync_config: SqliteConfig) -> None:
    sync_config.set_migration_config({"default_schema": "", "version_table_schema": ""})
    commands = SyncMigrationCommands(sync_config)
    assert commands.tracker.version_table_schema is None


def test_commands_accept_qualified_version_table_when_adapter_lacks_support(sync_config: SqliteConfig) -> None:
    sync_config.set_migration_config({"version_table_name": "audit.ddl_migrations"})
    commands = SyncMigrationCommands(sync_config)
    assert commands.tracker.version_table_schema == "audit"


def test_sync_migration_commands_init_creates_directory(tmp_path: Path, sync_config: SqliteConfig) -> None:
    """Test that SyncMigrationCommands init creates migration directory structure."""
    commands = SyncMigrationCommands(sync_config)
    migration_dir = tmp_path / "migrations"
    commands.init(str(migration_dir), package=True)
    assert migration_dir.exists()
    assert (migration_dir / "__init__.py").exists()


def test_sync_migration_commands_init_without_package(tmp_path: Path, sync_config: SqliteConfig) -> None:
    """Test that SyncMigrationCommands init creates directory without __init__.py when package=False."""
    commands = SyncMigrationCommands(sync_config)
    migration_dir = tmp_path / "migrations"
    commands.init(str(migration_dir), package=False)
    assert migration_dir.exists()
    assert not (migration_dir / "__init__.py").exists()


async def test_migration_commands_error_propagation(async_config: AiosqliteConfig) -> None:
    """Test that errors from underlying implementations are properly propagated."""
    from typing import cast

    with patch.object(AsyncMigrationCommands, "upgrade", side_effect=ValueError("Test error")):
        commands = cast(AsyncMigrationCommands, create_migration_commands(async_config))
        with pytest.raises(ValueError, match="Test error"):
            await commands.upgrade()


def test_migration_commands_sync_parameter_forwarding(sync_config: SqliteConfig) -> None:
    """Test that all parameters are properly forwarded to sync implementations."""
    with patch.object(SyncMigrationCommands, "upgrade") as mock_upgrade:
        commands: SyncMigrationCommands[SqliteConfig] | AsyncMigrationCommands[AiosqliteConfig] = (
            create_migration_commands(sync_config)
        )
        commands.upgrade()
        mock_upgrade.assert_called_with()
        commands.upgrade("specific_revision")
        mock_upgrade.assert_called_with("specific_revision")


def test_migration_commands_config_type_detection(sync_config: SqliteConfig, async_config: AiosqliteConfig) -> None:
    """Test that MigrationCommands work with their respective config types."""
    sync_commands = SyncMigrationCommands(sync_config)
    async_commands = AsyncMigrationCommands(async_config)
    assert sync_commands is not None
    assert async_commands is not None
    assert hasattr(sync_commands, "runner")
    assert hasattr(async_commands, "runner")


def test_sync_upgrade_empty_migration_folder(sync_config: SqliteConfig) -> None:
    """Test that sync upgrade shows helpful message when migration folder is empty."""
    from unittest.mock import MagicMock

    commands = SyncMigrationCommands(sync_config)
    mock_driver = MagicMock()
    with (
        patch.object(sync_config, "provide_session") as mock_session,
        patch("sqlspec.migrations.commands.console") as mock_console,
        patch.object(commands.runner, "get_migration_files", return_value=[]),
    ):
        mock_session.return_value.__enter__.return_value = mock_driver
        commands.upgrade()
        mock_console.print.assert_called_once()
        call_args = str(mock_console.print.call_args)
        assert "No migrations found" in call_args
        assert "sqlspec create-migration" in call_args


async def test_async_upgrade_empty_migration_folder(async_config: AiosqliteConfig) -> None:
    """Test that async upgrade shows helpful message when migration folder is empty."""
    commands = AsyncMigrationCommands(async_config)
    mock_driver = AsyncMock()
    mock_driver.driver_features = {}
    with (
        patch.object(async_config, "provide_session") as mock_session,
        patch("sqlspec.migrations.commands.console") as mock_console,
        patch.object(commands.runner, "get_migration_files", return_value=[]),
        patch.object(commands.tracker, "get_applied_migrations", return_value=[]),
        patch.object(commands.tracker, "ensure_tracking_table", return_value=None),
    ):
        mock_session.return_value.__aenter__.return_value = mock_driver
        await commands.upgrade()
        mock_console.print.assert_called_once()
        call_args = str(mock_console.print.call_args)
        assert "No migrations found" in call_args
        assert "sqlspec create-migration" in call_args


def test_sync_upgrade_already_at_latest_version(sync_config: SqliteConfig, tmp_path: Path) -> None:
    """Test that sync upgrade shows 'already at latest' when all migrations are applied."""
    from unittest.mock import MagicMock

    commands = SyncMigrationCommands(sync_config)
    mock_driver = MagicMock()
    mock_migration_file = tmp_path / "0001_initial.sql"
    mock_migration_file.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    applied = [
        {
            "version_num": "0001",
            "checksum": commands.runner.calculate_checksum(mock_migration_file.read_text(encoding="utf-8")),
        }
    ]
    with (
        patch.object(sync_config, "provide_session") as mock_session,
        patch("sqlspec.migrations.commands.console") as mock_console,
        patch.object(commands.runner, "get_migration_files", return_value=[("0001", mock_migration_file)]),
        patch.object(commands.tracker, "get_applied_migrations", return_value=applied),
    ):
        mock_session.return_value.__enter__.return_value = mock_driver
        commands.upgrade()
        mock_console.print.assert_called_once()
        call_args = str(mock_console.print.call_args)
        assert "Already at latest version" in call_args
        assert "No migrations found" not in call_args


async def test_async_upgrade_already_at_latest_version(async_config: AiosqliteConfig, tmp_path: Path) -> None:
    """Test that async upgrade shows 'already at latest' when all migrations are applied."""
    commands = AsyncMigrationCommands(async_config)
    mock_driver = AsyncMock()
    mock_driver.driver_features = {}
    mock_migration_file = tmp_path / "0001_initial.sql"
    mock_migration_file.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    applied = [
        {
            "version_num": "0001",
            "checksum": commands.runner.calculate_checksum(mock_migration_file.read_text(encoding="utf-8")),
        }
    ]
    with (
        patch.object(async_config, "provide_session") as mock_session,
        patch("sqlspec.migrations.commands.console") as mock_console,
        patch.object(commands.runner, "get_migration_files", return_value=[("0001", mock_migration_file)]),
        patch.object(commands.tracker, "get_applied_migrations", return_value=applied),
    ):
        mock_session.return_value.__aenter__.return_value = mock_driver
        await commands.upgrade()
        mock_console.print.assert_called_once()
        call_args = str(mock_console.print.call_args)
        assert "Already at latest version" in call_args
        assert "No migrations found" not in call_args


def test_commands_contract_base_revision_file_type_default_matches_concrete_commands() -> None:
    base_param = inspect.signature(BaseMigrationCommands.revision).parameters["file_type"]
    sync_param = inspect.signature(SyncMigrationCommands.revision).parameters["file_type"]
    async_param = inspect.signature(AsyncMigrationCommands.revision).parameters["file_type"]
    assert base_param.default is None
    assert sync_param.default is None
    assert async_param.default is None


async def test_migration_commands_route_over_direct_dsn() -> None:
    """SyncMigrationCommands and AsyncMigrationCommands derive a session-mode config when direct_dsn is configured."""
    pooled_sync = PsycopgSyncConfig(
        connection_config={"conninfo": "postgresql://pooler:6432/db"},
        driver_features={"pooler_mode": "transaction", "direct_dsn": "postgresql://direct:5432/db"},
    )
    sync_commands = SyncMigrationCommands(pooled_sync)
    assert sync_commands.config is not pooled_sync
    assert sync_commands.config.connection_config["conninfo"] == "postgresql://direct:5432/db"
    assert sync_commands.config.driver_features["pooler_mode"] == "session"
    assert sync_commands.config.driver_features["direct_dsn"] is None

    mock_sync_driver = MagicMock()
    mock_sync_driver.data_dictionary.get_tables.return_value = [{"table_name": "ddl_migrations"}]
    with (
        patch.object(sync_commands.config, "provide_session") as mock_direct_session,
        patch.object(pooled_sync, "provide_session") as mock_pooled_session,
        patch("sqlspec.migrations.commands.console"),
    ):
        mock_direct_session.return_value.__enter__.return_value = mock_sync_driver
        sync_commands.tracker = MagicMock()
        sync_commands.tracker.version_table_name = "ddl_migrations"
        sync_commands.tracker.version_table_schema = None
        sync_commands.tracker.catalog_schema_name.return_value = None
        sync_commands.tracker.uses_explicit_applied_columns = False
        sync_commands.tracker.get_applied_migrations.return_value = [{"version_num": "0001"}]
        assert sync_commands.current() == "0001"
        sync_commands.tracker.ensure_tracking_table.assert_not_called()
        mock_direct_session.assert_called_once()
        mock_pooled_session.assert_not_called()

    for async_cfg in (
        AsyncpgConfig(
            connection_config={"dsn": "postgresql://pooler:6432/db"},
            driver_features={"pooler_mode": "transaction", "direct_dsn": "postgresql://direct:5432/db"},
        ),
        PsycopgAsyncConfig(
            connection_config={"conninfo": "postgresql://pooler:6432/db"},
            driver_features={"pooler_mode": "transaction", "direct_dsn": "postgresql://direct:5432/db"},
        ),
        PsqlpyConfig(
            connection_config={"dsn": "postgresql://pooler:6432/db"},
            driver_features={"pooler_mode": "transaction", "direct_dsn": "postgresql://direct:5432/db"},
        ),
    ):
        async_commands = AsyncMigrationCommands(async_cfg)
        assert async_commands.config is not async_cfg
        assert async_commands.config.driver_features["pooler_mode"] == "session"
        assert async_commands.config.driver_features["direct_dsn"] is None
        mock_async_driver = AsyncMock()
        mock_async_driver.data_dictionary.get_tables = AsyncMock(return_value=[{"table_name": "ddl_migrations"}])
        with (
            patch.object(async_commands.config, "provide_session") as mock_direct_async_session,
            patch.object(async_cfg, "provide_session") as mock_pooled_async_session,
            patch("sqlspec.migrations.commands.console"),
        ):
            mock_direct_async_session.return_value.__aenter__.return_value = mock_async_driver
            async_commands.tracker = MagicMock()
            async_commands.tracker.version_table_name = "ddl_migrations"
            async_commands.tracker.version_table_schema = None
            async_commands.tracker.catalog_schema_name.return_value = None
            async_commands.tracker.uses_explicit_applied_columns = False
            async_commands.tracker.get_applied_migrations = AsyncMock(return_value=[{"version_num": "0001"}])
            async_commands.tracker.ensure_tracking_table = AsyncMock()
            assert await async_commands.current() == "0001"
            async_commands.tracker.ensure_tracking_table.assert_not_called()
            mock_direct_async_session.assert_called_once()
            mock_pooled_async_session.assert_not_called()


def _build_sqlite_mode_config(
    db_path: Path,
    migrations_dir: Path,
    *,
    is_async: bool,
    include_extensions: list[str] | None = None,
    extension_config: dict[str, dict[str, object]] | None = None,
    extra_migration_config: dict[str, object] | None = None,
) -> SqliteConfig | AiosqliteConfig:
    from typing import Any, cast

    migration_cfg: dict[str, Any] = {"script_location": str(migrations_dir)}
    if include_extensions is not None:
        migration_cfg["include_extensions"] = include_extensions
    if extra_migration_config:
        migration_cfg.update(extra_migration_config)
    ext_cfg = cast("Any", extension_config or {})
    if is_async:
        return AiosqliteConfig(
            connection_config={"database": str(db_path)}, migration_config=migration_cfg, extension_config=ext_cfg
        )
    return SqliteConfig(
        connection_config={"database": str(db_path)}, migration_config=migration_cfg, extension_config=ext_cfg
    )


async def _run_upgrade(config: SqliteConfig | AiosqliteConfig, **kwargs: object) -> None:
    from typing import cast

    cmds = create_migration_commands(config)
    if isinstance(cmds, AsyncMigrationCommands):
        await cmds.upgrade(**cast("dict[str, Any]", kwargs))
    else:
        cmds.upgrade(**cast("dict[str, Any]", kwargs))


async def _run_verify(config: SqliteConfig | AiosqliteConfig, *, strict: bool = False) -> dict[str, object]:
    from typing import cast

    cmds = create_migration_commands(config)
    if isinstance(cmds, AsyncMigrationCommands):
        return cast("dict[str, object]", await cmds.verify(strict=strict, echo=False))
    return cast("dict[str, object]", cmds.verify(strict=strict, echo=False))


async def _run_stamp(config: SqliteConfig | AiosqliteConfig, revision: str) -> None:
    cmds = create_migration_commands(config)
    if isinstance(cmds, AsyncMigrationCommands):
        await cmds.stamp(revision)
    else:
        cmds.stamp(revision)


async def _fetch_rows(config: SqliteConfig | AiosqliteConfig, query: str) -> list[dict[str, object]]:
    from typing import cast

    if isinstance(config, AiosqliteConfig):
        async with config.provide_session() as driver:
            rows = await driver.select(query)
        return cast("list[dict[str, object]]", rows)
    with config.provide_session() as driver:
        rows = driver.select(query)
    return cast("list[dict[str, object]]", rows)


async def _close_config_pool(config: SqliteConfig | AiosqliteConfig) -> None:
    if isinstance(config, AiosqliteConfig):
        await config.close_pool()
    else:
        config.close_pool()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_retained_reconcile_ledger_survives_checksum_collision_verify_stamp_and_mode_switch(
    tmp_path: Path, is_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Retained ext_<name>_* ledger rows survive auto-sync collisions, verify(strict=True), stamp, and mode toggles."""
    db_path = tmp_path / "ledger.db"
    core_dir = tmp_path / "migrations"
    core_dir.mkdir()
    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()

    shared_ddl = "-- name: migrate-0001-up\nCREATE TABLE demo_or_app (id INTEGER PRIMARY KEY);\n"
    (ext_dir / "0001_init.sql").write_text(shared_ddl, encoding="utf-8")
    (ext_dir / "reconcile.py").write_text("def reconcile(context):\n    return None\n", encoding="utf-8")

    cfg_v1 = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "versioned"}},
    )
    await _run_upgrade(cfg_v1, echo=False)
    snapshot_before = await _fetch_rows(
        cfg_v1, "SELECT version_num, checksum, execution_sequence FROM ddl_migrations ORDER BY execution_sequence"
    )
    await _close_config_pool(cfg_v1)
    assert len(snapshot_before) == 1
    assert snapshot_before[0]["version_num"] == "ext_demo_0001"
    retained_checksum = snapshot_before[0]["checksum"]

    (ext_dir / "0001_init.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE edited_ignored (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )

    cfg_reconcile = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}},
    )
    cols_before = await _fetch_rows(cfg_reconcile, "PRAGMA table_info(ddl_migrations)")
    with caplog.at_level("WARNING", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg_reconcile, use_logger=True)
        await _run_upgrade(cfg_reconcile, use_logger=True)
    assert not any("checksum" in rec.getMessage().lower() for rec in caplog.records)
    cols_after = await _fetch_rows(cfg_reconcile, "PRAGMA table_info(ddl_migrations)")
    snapshot_after_switch = await _fetch_rows(
        cfg_reconcile,
        "SELECT version_num, checksum, execution_sequence FROM ddl_migrations ORDER BY execution_sequence",
    )
    assert cols_after == cols_before
    assert snapshot_after_switch == snapshot_before
    cmds_check = create_migration_commands(cfg_reconcile)
    current_val = await cmds_check.current() if isinstance(cmds_check, AsyncMigrationCommands) else cmds_check.current()
    assert current_val == "ext_demo_0001"

    (core_dir / "0001_app.sql").write_text(shared_ddl, encoding="utf-8")
    if isinstance(cfg_reconcile, AiosqliteConfig):
        async with cfg_reconcile.provide_session() as drv:
            await drv.execute("DROP TABLE demo_or_app")
            await drv.commit()
    else:
        with cfg_reconcile.provide_session() as drv:
            drv.execute("DROP TABLE demo_or_app")
            drv.commit()

    caplog.clear()
    with caplog.at_level("WARNING", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg_reconcile, use_logger=True)
    assert not any("checksum" in rec.getMessage().lower() for rec in caplog.records)

    rows_after_collision = await _fetch_rows(
        cfg_reconcile, "SELECT version_num, checksum FROM ddl_migrations ORDER BY execution_sequence"
    )
    assert rows_after_collision == [
        {"version_num": "ext_demo_0001", "checksum": retained_checksum},
        {"version_num": "0001", "checksum": retained_checksum},
    ]

    report = await _run_verify(cfg_reconcile, strict=True)
    assert report == {
        "valid": True,
        "orphaned_records": [],
        "checksum_mismatches": [],
        "pending_versions": [],
        "partial_squash_errors": [],
        "unrecorded_replaces": [],
    }

    if isinstance(cfg_reconcile, AiosqliteConfig):
        async with cfg_reconcile.provide_session() as drv:
            await AsyncMigrationCommands(cfg_reconcile).tracker.record_migration(drv, "9999", "orphan", 0, "abc")
    else:
        with cfg_reconcile.provide_session() as drv:
            SyncMigrationCommands(cfg_reconcile).tracker.record_migration(drv, "9999", "orphan", 0, "abc")

    with pytest.raises(MigrationError, match=r"orphaned applied records \[9999\]"):
        await _run_verify(cfg_reconcile, strict=True)

    await _run_stamp(cfg_reconcile, "base")
    stamped_base = await _fetch_rows(cfg_reconcile, "SELECT version_num FROM ddl_migrations")
    assert [r["version_num"] for r in stamped_base] == ["ext_demo_0001"]

    await _run_stamp(cfg_reconcile, "0001")
    stamped_rev = await _fetch_rows(cfg_reconcile, "SELECT version_num FROM ddl_migrations")
    assert {r["version_num"] for r in stamped_rev} == {"0001", "ext_demo_0001"}
    await _close_config_pool(cfg_reconcile)

    (ext_dir / "0001_init.sql").write_text(shared_ddl, encoding="utf-8")
    (ext_dir / "0002_extra.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE demo_extra (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    cfg_back_versioned = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "versioned"}},
    )
    await _run_upgrade(cfg_back_versioned, echo=False)
    final_versions = [
        r["version_num"]
        for r in await _fetch_rows(
            cfg_back_versioned, "SELECT version_num FROM ddl_migrations ORDER BY execution_sequence"
        )
    ]
    await _close_config_pool(cfg_back_versioned)
    assert final_versions == ["ext_demo_0001", "0001", "ext_demo_0002"]


def test_plan_version_reconciliation_excludes_retained_reconcile_rows_and_ignores_unparseable_versions(
    tmp_path: Path,
) -> None:
    """_plan_version_reconciliation excludes retained reconcile rows while renaming non-reconcile orphan matches."""
    from typing import cast

    from sqlspec.migrations.base import AppliedMigrationRecord

    core_dir = tmp_path / "migrations"
    core_dir.mkdir()
    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()
    (ext_dir / "reconcile.py").write_text("def reconcile(context):\n    return None\n", encoding="utf-8")

    core_file = core_dir / "0001_app.sql"
    core_file.write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")

    reconcile_cfg = _build_sqlite_mode_config(
        tmp_path / "plan1.db",
        core_dir,
        is_async=False,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}},
    )
    reconcile_cmds = SyncMigrationCommands(cast("SqliteConfig", reconcile_cfg))
    loaded = {"0001": reconcile_cmds.runner.load_migration(core_file, "0001")}
    checksum = loaded["0001"]["checksum"]
    applied: list[AppliedMigrationRecord] = [
        {
            "version_num": "ext_demo_0001",
            "version_type": "sequential",
            "execution_sequence": 1,
            "description": "init",
            "applied_at": "now",
            "execution_time_ms": 0,
            "checksum": checksum,
            "applied_by": "tester",
            "replaces": None,
        },
        {
            "version_num": "custom-unparseable-tag",
            "version_type": "sequential",
            "execution_sequence": 2,
            "description": "custom",
            "applied_at": "now",
            "execution_time_ms": 0,
            "checksum": "other",
            "applied_by": "tester",
            "replaces": None,
        },
    ]

    plan_reconcile = reconcile_cmds._plan_version_reconciliation([("0001", core_file)], applied, loaded)
    assert plan_reconcile.renames == ()
    assert plan_reconcile.applied_versions == ("ext_demo_0001", "custom-unparseable-tag")

    plain_cfg = _build_sqlite_mode_config(tmp_path / "plan2.db", core_dir, is_async=False)
    plain_cmds = SyncMigrationCommands(cast("SqliteConfig", plain_cfg))
    plan_plain = plain_cmds._plan_version_reconciliation([("0001", core_file)], applied, loaded)
    assert plan_plain.renames == ()
    assert plan_plain.checksum_mismatches == ()

    core_orphan_applied: list[AppliedMigrationRecord] = [
        *applied,
        {
            "version_num": "20250101120000",
            "version_type": "timestamp",
            "execution_sequence": 3,
            "description": "legacy_ts",
            "applied_at": "now",
            "execution_time_ms": 0,
            "checksum": checksum,
            "applied_by": "tester",
            "replaces": None,
        },
    ]
    plan_core_orphan = plain_cmds._plan_version_reconciliation([("0001", core_file)], core_orphan_applied, loaded)
    assert len(plan_core_orphan.renames) == 1
    assert plan_core_orphan.renames[0].old_version == "20250101120000"
    assert plan_core_orphan.renames[0].new_version == "0001"


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_upgrade_head_schedules_reconcilers_before_pending_and_repeats_at_head(
    tmp_path: Path, is_async: bool
) -> None:
    """upgrade('head') runs reconcilers in include_extensions order before pending migrations and repeats at head."""
    db_path = tmp_path / "head_sched.db"
    core_dir = tmp_path / "migrations"
    core_dir.mkdir()
    second_dir = tmp_path / "ext_second"
    second_dir.mkdir()
    first_dir = tmp_path / "ext_first"
    first_dir.mkdir()
    versioned_dir = tmp_path / "ext_versioned"
    versioned_dir.mkdir()

    (core_dir / "0001_app.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE app_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    (versioned_dir / "0001_v.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE versioned_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )

    callback_template = """
async def _run_async(driver, ext_name):
    await driver.execute("CREATE TABLE IF NOT EXISTS reconcile_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, ext TEXT, app_seen INTEGER)")
    rows = await driver.select("SELECT COUNT(*) AS cnt FROM sqlite_master WHERE type = 'table' AND name = 'app_t'")
    await driver.execute("INSERT INTO reconcile_log (ext, app_seen) VALUES (:ext, :seen)", ext=ext_name, seen=rows[0]["cnt"])

def _run_sync(driver, ext_name):
    driver.execute("CREATE TABLE IF NOT EXISTS reconcile_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, ext TEXT, app_seen INTEGER)")
    rows = driver.select("SELECT COUNT(*) AS cnt FROM sqlite_master WHERE type = 'table' AND name = 'app_t'")
    driver.execute("INSERT INTO reconcile_log (ext, app_seen) VALUES (:ext, :seen)", ext=ext_name, seen=rows[0]["cnt"])

def reconcile(context):
    if context.is_async_driver:
        return _run_async(context.driver, {ext_name!r})
    _run_sync(context.driver, {ext_name!r})
    return None
"""
    (second_dir / "reconcile.py").write_text(callback_template.format(ext_name="second"), encoding="utf-8")
    (first_dir / "reconcile.py").write_text(callback_template.format(ext_name="first"), encoding="utf-8")

    cfg = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["second", "first", "versioned_ext"],
        extension_config={
            "second": {"migrations_path": second_dir, "migration_mode": "reconcile"},
            "first": {"migrations_path": first_dir, "migration_mode": "reconcile"},
            "versioned_ext": {"migrations_path": versioned_dir, "migration_mode": "versioned"},
        },
    )

    await _run_upgrade(cfg, echo=False)
    await _run_upgrade(cfg, echo=False)

    log_rows = await _fetch_rows(cfg, "SELECT ext, app_seen FROM reconcile_log ORDER BY seq")
    ledger_rows = await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations ORDER BY execution_sequence")
    await _close_config_pool(cfg)

    assert log_rows == [
        {"ext": "second", "app_seen": 0},
        {"ext": "first", "app_seen": 0},
        {"ext": "second", "app_seen": 1},
        {"ext": "first", "app_seen": 1},
    ]
    assert [r["version_num"] for r in ledger_rows] == ["ext_versioned_ext_0001", "0001"]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_upgrade_empty_directory_and_summary_logging_with_reconcilers(
    tmp_path: Path, is_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Reconciler-only apps run on empty core directories, report Already at latest version, and log reconcilers_invoked."""
    db_path = tmp_path / "empty_core.db"
    core_dir = tmp_path / "empty_migs"
    core_dir.mkdir()
    demo_dir = tmp_path / "ext_demo"
    demo_dir.mkdir()

    (demo_dir / "reconcile.py").write_text(
        """
async def _async_op(driver):
    await driver.execute("CREATE TABLE IF NOT EXISTS solo_log (id INTEGER PRIMARY KEY AUTOINCREMENT)")
    await driver.execute("INSERT INTO solo_log DEFAULT VALUES")

def reconcile(context):
    if context.is_async_driver:
        return _async_op(context.driver)
    context.driver.execute("CREATE TABLE IF NOT EXISTS solo_log (id INTEGER PRIMARY KEY AUTOINCREMENT)")
    context.driver.execute("INSERT INTO solo_log DEFAULT VALUES")
    return None
""",
        encoding="utf-8",
    )

    cfg = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": demo_dir, "migration_mode": "reconcile"}},
    )

    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg, use_logger=True, summary_only=False)
    info_messages = [rec.getMessage() for rec in caplog.records]
    assert any("Reconciler demo (mode=reconcile) complete in" in msg for msg in info_messages)
    assert any("Already at latest version" in msg for msg in info_messages)
    assert not any("No migrations found" in msg for msg in info_messages)
    assert not any("Applied" in msg for msg in info_messages)

    caplog.clear()
    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg, use_logger=True, summary_only=True)
    summary_records = [rec for rec in caplog.records if rec.getMessage() == "migration.command.summary"]
    assert len(summary_records) == 1
    extra = getattr(summary_records[0], "extra_fields", {})
    assert extra["reconcilers_invoked"] == 1
    assert extra["applied_count"] == 0
    assert extra["pending_count"] == 0

    solo_rows = await _fetch_rows(cfg, "SELECT COUNT(*) AS cnt FROM solo_log")
    ledger_rows = await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")
    await _close_config_pool(cfg)
    assert solo_rows == [{"cnt": 2}]
    assert ledger_rows == []


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_upgrade_reconciler_failure_stops_subsequent_work_and_strict_ordering_aborts_before_reconcilers(
    tmp_path: Path, is_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Mid-batch reconciler failure stops remaining work; OutOfOrderMigrationError and dry_run skip reconcilers."""
    from sqlspec.exceptions import OutOfOrderMigrationError

    db_path = tmp_path / "fail_stop.db"
    core_dir = tmp_path / "migs"
    core_dir.mkdir()
    (core_dir / "0001_app.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE app_after_fail (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )

    first_dir = tmp_path / "ext_first"
    first_dir.mkdir()
    second_dir = tmp_path / "ext_second"
    second_dir.mkdir()
    third_dir = tmp_path / "ext_third"
    third_dir.mkdir()

    ok_tpl = """
async def _async_op(driver, name):
    await driver.execute("CREATE TABLE IF NOT EXISTS batch_log (name TEXT)")
    await driver.execute("INSERT INTO batch_log VALUES (:name)", name=name)

def reconcile(context):
    if context.is_async_driver:
        return _async_op(context.driver, {name!r})
    context.driver.execute("CREATE TABLE IF NOT EXISTS batch_log (name TEXT)")
    context.driver.execute("INSERT INTO batch_log VALUES (:name)", name={name!r})
    return None
"""
    (first_dir / "reconcile.py").write_text(ok_tpl.format(name="first"), encoding="utf-8")
    (second_dir / "reconcile.py").write_text(
        'def reconcile(context):\n    raise ValueError("boom")\n', encoding="utf-8"
    )
    (third_dir / "reconcile.py").write_text(ok_tpl.format(name="third"), encoding="utf-8")

    cfg = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["first", "second", "third"],
        extension_config={
            "first": {"migrations_path": first_dir, "migration_mode": "reconcile"},
            "second": {"migrations_path": second_dir, "migration_mode": "reconcile"},
            "third": {"migrations_path": third_dir, "migration_mode": "reconcile"},
        },
    )

    with caplog.at_level("ERROR", logger="sqlspec.migrations.commands"), pytest.raises(MigrationError):
        await _run_upgrade(cfg, use_logger=True, summary_only=True, echo=False)
    fail_summaries = [rec for rec in caplog.records if rec.getMessage() == "migration.command.summary"]
    assert len(fail_summaries) == 1
    fail_extra = getattr(fail_summaries[0], "extra_fields", {})
    assert fail_extra["status"] == "failed"
    assert fail_extra["reconcilers_invoked"] == 1
    assert fail_extra["applied_count"] == 0

    batch_rows = await _fetch_rows(cfg, "SELECT name FROM batch_log")
    tables = {r["name"] for r in await _fetch_rows(cfg, "SELECT name FROM sqlite_master WHERE type = 'table'")}
    ledger_rows = await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")
    await _close_config_pool(cfg)
    assert batch_rows == [{"name": "first"}]
    assert "app_after_fail" not in tables
    assert ledger_rows == []

    order_db = tmp_path / "strict_order.db"
    order_migs = tmp_path / "order_migs"
    order_migs.mkdir()
    (order_migs / "0002_second.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE second_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    cfg_init = _build_sqlite_mode_config(order_db, order_migs, is_async=is_async)
    await _run_upgrade(cfg_init, echo=False)
    await _close_config_pool(cfg_init)

    (order_migs / "0001_late.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE late_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    probe_dir = tmp_path / "ext_probe"
    probe_dir.mkdir()
    (probe_dir / "reconcile.py").write_text(ok_tpl.format(name="ran_unexpectedly"), encoding="utf-8")

    cfg_strict = _build_sqlite_mode_config(
        order_db,
        order_migs,
        is_async=is_async,
        include_extensions=["probe"],
        extension_config={"probe": {"migrations_path": probe_dir, "migration_mode": "reconcile"}},
        extra_migration_config={"strict_ordering": True},
    )
    with pytest.raises(OutOfOrderMigrationError):
        await _run_upgrade(cfg_strict, echo=False)
    strict_tables = {
        r["name"] for r in await _fetch_rows(cfg_strict, "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    await _close_config_pool(cfg_strict)
    assert "batch_log" not in strict_tables

    dry_dir = tmp_path / "ext_dry"
    dry_dir.mkdir()
    (dry_dir / "reconcile.py").write_text('raise RuntimeError("dry_run_imported")\n', encoding="utf-8")
    cfg_dry = _build_sqlite_mode_config(
        tmp_path / "dry.db",
        core_dir,
        is_async=is_async,
        include_extensions=["dry"],
        extension_config={"dry": {"migrations_path": dry_dir, "migration_mode": "reconcile"}},
    )
    await _run_upgrade(cfg_dry, dry_run=True, echo=False)
    await _close_config_pool(cfg_dry)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_upgrade_reruns_converge_after_concurrent_duplicate_error_and_missing_schema_aborts_early(
    tmp_path: Path, is_async: bool
) -> None:
    """Re-running upgrade converges after a transient duplicate-object error, and missing default_schema aborts first."""
    db_path = tmp_path / "converge.db"
    core_dir = tmp_path / "converge_migs"
    core_dir.mkdir()
    ext_dir = tmp_path / "ext_converge"
    ext_dir.mkdir()
    flag_file = tmp_path / "fail_once.flag"
    flag_file.write_text("1", encoding="utf-8")

    (ext_dir / "reconcile.py").write_text(
        f"""
import sqlite3
from pathlib import Path

async def _async_op(driver):
    await driver.execute("CREATE TABLE IF NOT EXISTS demo_t (id INTEGER PRIMARY KEY)")
    flag = Path({str(flag_file)!r})
    if flag.exists():
        flag.unlink()
        raise sqlite3.OperationalError("table demo_t already exists")

def reconcile(context):
    if context.is_async_driver:
        return _async_op(context.driver)
    context.driver.execute("CREATE TABLE IF NOT EXISTS demo_t (id INTEGER PRIMARY KEY)")
    flag = Path({str(flag_file)!r})
    if flag.exists():
        flag.unlink()
        raise sqlite3.OperationalError("table demo_t already exists")
    return None
""",
        encoding="utf-8",
    )

    cfg = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}},
    )

    with pytest.raises(MigrationError) as first_exc:
        await _run_upgrade(cfg, echo=False)
    assert first_exc.value.__cause__ is not None

    await _run_upgrade(cfg, echo=False)
    tables = [
        r["name"]
        for r in await _fetch_rows(cfg, "SELECT name FROM sqlite_master WHERE type = 'table' AND name = 'demo_t'")
    ]
    ledger = await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")
    await _close_config_pool(cfg)
    assert tables == ["demo_t"]
    assert ledger == []

    never_dir = tmp_path / "ext_never"
    never_dir.mkdir()
    (never_dir / "reconcile.py").write_text('raise RuntimeError("reconciler_should_not_run")\n', encoding="utf-8")
    schema_cls = SchemaAwareAiosqliteConfig if is_async else SchemaAwareSqliteConfig
    schema_cfg: SqliteConfig | AiosqliteConfig = schema_cls(
        connection_config={"database": str(tmp_path / "missing_schema.db")},
        migration_config={
            "script_location": str(core_dir),
            "include_extensions": ["never"],
            "default_schema": "missing",
        },
        extension_config={"never": {"migrations_path": never_dir, "migration_mode": "reconcile"}},
    )
    cmds = create_migration_commands(schema_cfg)
    if isinstance(cmds, AsyncMigrationCommands):
        mock_drv = AsyncMock()
        mock_drv.has_schema.return_value = False
        with patch.object(cmds.config, "provide_session") as mock_sess, pytest.raises(MigrationError, match="missing"):
            mock_sess.return_value.__aenter__.return_value = mock_drv
            await cmds.upgrade(echo=False)
    else:
        mock_drv = MagicMock()
        mock_drv.has_schema.return_value = False
        with patch.object(cmds.config, "provide_session") as mock_sess, pytest.raises(MigrationError, match="missing"):
            mock_sess.return_value.__enter__.return_value = mock_drv
            cmds.upgrade(echo=False)


async def _run_downgrade(config: SqliteConfig | AiosqliteConfig, **kwargs: object) -> None:
    from typing import cast

    cmds = create_migration_commands(config)
    if isinstance(cmds, AsyncMigrationCommands):
        await cmds.downgrade(**cast("dict[str, Any]", kwargs))
    else:
        cmds.downgrade(**cast("dict[str, Any]", kwargs))


async def _run_current(config: SqliteConfig | AiosqliteConfig, *, verbose: bool = False) -> str | None:
    cmds = create_migration_commands(config)
    if isinstance(cmds, AsyncMigrationCommands):
        return await cmds.current(verbose=verbose)
    return cmds.current(verbose=verbose)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_historical_upgrade_and_downgrade_refused_before_session_with_reconcilers(
    tmp_path: Path, is_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Targeted upgrade runs reconcilers; partial downgrade preserves reconciled tables; base downgrade drops them in reverse order."""
    db_path = tmp_path / "reconcile_lifecycle.db"
    core_dir = tmp_path / "migrations"
    core_dir.mkdir()
    (core_dir / "0001_app.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE app_t (id INTEGER PRIMARY KEY);\n\n"
        "-- name: migrate-0001-down\nDROP TABLE app_t;\n",
        encoding="utf-8",
    )
    (core_dir / "0002_extra.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE extra_t (id INTEGER PRIMARY KEY);\n\n"
        "-- name: migrate-0002-down\nDROP TABLE extra_t;\n",
        encoding="utf-8",
    )

    first_dir = tmp_path / "ext_first"
    first_dir.mkdir()
    second_dir = tmp_path / "ext_second"
    second_dir.mkdir()

    reconcile_template = """
async def _up_async(driver):
    await driver.execute("CREATE TABLE IF NOT EXISTS {table_name} (id INTEGER PRIMARY KEY)")
    await driver.execute("CREATE TABLE IF NOT EXISTS ext_lifecycle_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT)")
    await driver.execute("INSERT INTO ext_lifecycle_log (action) VALUES (:act)", act="up:{ext_name}")

def _up_sync(driver):
    driver.execute("CREATE TABLE IF NOT EXISTS {table_name} (id INTEGER PRIMARY KEY)")
    driver.execute("CREATE TABLE IF NOT EXISTS ext_lifecycle_log (seq INTEGER PRIMARY KEY AUTOINCREMENT, action TEXT)")
    driver.execute("INSERT INTO ext_lifecycle_log (action) VALUES (:act)", act="up:{ext_name}")

async def _down_async(driver):
    await driver.execute("DROP TABLE IF EXISTS {table_name}")
    await driver.execute("INSERT INTO ext_lifecycle_log (action) VALUES (:act)", act="down:{ext_name}")

def _down_sync(driver):
    driver.execute("DROP TABLE IF EXISTS {table_name}")
    driver.execute("INSERT INTO ext_lifecycle_log (action) VALUES (:act)", act="down:{ext_name}")

def reconcile(context):
    if context.is_async_driver:
        return _up_async(context.driver)
    _up_sync(context.driver)
    return None

def downgrade(context):
    if context.is_async_driver:
        return _down_async(context.driver)
    _down_sync(context.driver)
    return None
"""
    (first_dir / "reconcile.py").write_text(
        reconcile_template.format(ext_name="first", table_name="ext_first_t"), encoding="utf-8"
    )
    (second_dir / "reconcile.py").write_text(
        reconcile_template.format(ext_name="second", table_name="ext_second_t"), encoding="utf-8"
    )

    cfg = _build_sqlite_mode_config(
        db_path,
        core_dir,
        is_async=is_async,
        include_extensions=["first", "second"],
        extension_config={"first": {"migrations_path": first_dir}, "second": {"migrations_path": second_dir}},
    )

    await _run_upgrade(cfg, revision="0001", echo=False)
    ledger_after_0001 = [r["version_num"] for r in await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")]
    tables_after_0001 = {
        r["name"] for r in await _fetch_rows(cfg, "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert ledger_after_0001 == ["0001"]
    assert {"app_t", "ext_first_t", "ext_second_t"}.issubset(tables_after_0001)
    assert "extra_t" not in tables_after_0001

    await _run_upgrade(cfg, revision="head", echo=False)
    ledger_after_head = [r["version_num"] for r in await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")]
    assert ledger_after_head == ["0001", "0002"]

    await _run_downgrade(cfg, revision="-1", echo=False)
    ledger_after_partial = [r["version_num"] for r in await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")]
    tables_after_partial = {
        r["name"] for r in await _fetch_rows(cfg, "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert ledger_after_partial == ["0001"]
    assert "extra_t" not in tables_after_partial
    assert {"app_t", "ext_first_t", "ext_second_t"}.issubset(tables_after_partial)

    caplog.clear()
    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_downgrade(cfg, revision="base", dry_run=True, use_logger=True, echo=False)
    preview_msgs = [rec.getMessage() for rec in caplog.records]
    assert any("Would downgrade reconciler 1/2: second" in m for m in preview_msgs)
    assert any("Would downgrade reconciler 2/2: first" in m for m in preview_msgs)

    await _run_downgrade(cfg, revision="-1", echo=False)
    ledger_after_step = [r["version_num"] for r in await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")]
    tables_after_step = {
        r["name"] for r in await _fetch_rows(cfg, "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    assert ledger_after_step == []
    assert "app_t" not in tables_after_step
    assert {"ext_first_t", "ext_second_t"}.issubset(tables_after_step)

    await _run_downgrade(cfg, revision="base", echo=False)
    ledger_after_base = [r["version_num"] for r in await _fetch_rows(cfg, "SELECT version_num FROM ddl_migrations")]
    tables_after_base = {
        r["name"] for r in await _fetch_rows(cfg, "SELECT name FROM sqlite_master WHERE type = 'table'")
    }
    log_actions = [r["action"] for r in await _fetch_rows(cfg, "SELECT action FROM ext_lifecycle_log ORDER BY seq")]
    await _close_config_pool(cfg)

    assert ledger_after_base == []
    assert "app_t" not in tables_after_base
    assert "ext_first_t" not in tables_after_base
    assert "ext_second_t" not in tables_after_base
    assert log_actions[-2:] == ["down:second", "down:first"]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_current_stamp_fix_and_squash_never_import_reconcile_module(tmp_path: Path, is_async: bool) -> None:
    """current, stamp, fix, and squash never import reconcile.py and leave reconcile-mode numbered files untouched."""
    core_dir = tmp_path / "migrations"
    core_dir.mkdir()
    (core_dir / "0001_u.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE u_t (id INTEGER PRIMARY KEY);\n\n"
        "-- name: migrate-0001-down\nDROP TABLE u_t;\n",
        encoding="utf-8",
    )
    (core_dir / "0002_p.sql").write_text(
        "-- name: migrate-0002-up\nCREATE TABLE p_t (id INTEGER PRIMARY KEY);\n\n"
        "-- name: migrate-0002-down\nDROP TABLE p_t;\n",
        encoding="utf-8",
    )

    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()
    ext_sql = "-- name: migrate-20251011120000-up\nCREATE TABLE untouched (id INTEGER PRIMARY KEY);\n"
    (ext_dir / "20251011120000_init.sql").write_text(ext_sql, encoding="utf-8")
    (ext_dir / "reconcile.py").write_text('raise RuntimeError("poisoned_reconcile_module")\n', encoding="utf-8")

    cfg = _build_sqlite_mode_config(
        tmp_path / "tools.db",
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}},
    )
    cmds = create_migration_commands(cfg)
    if isinstance(cmds, AsyncMigrationCommands):
        assert await cmds.current(verbose=True) is None
        await cmds.stamp("base")
        await cmds.fix(dry_run=True, yes=True)
        await cmds.squash(start_version="0001", end_version="0002", description="rel", update_database=False, yes=True)
    else:
        assert cmds.current(verbose=True) is None
        cmds.stamp("base")
        cmds.fix(dry_run=True, yes=True)
        cmds.squash(start_version="0001", end_version="0002", description="rel", update_database=False, yes=True)
    await _close_config_pool(cfg)
    assert (ext_dir / "20251011120000_init.sql").read_text(encoding="utf-8") == ext_sql


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_upgrade_dry_run_preview_is_read_only_ordered_and_propagates_catalog_errors(
    tmp_path: Path, is_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """upgrade(dry_run=True) previews reconcilers in order without creating/mutating ddl_migrations or importing callbacks."""
    import sqlite3

    from sqlspec.migrations.fix import MigrationFixer
    from sqlspec.migrations.version import generate_conversion_map

    fresh_db = tmp_path / "preview_fresh.db"
    sqlite3.connect(fresh_db).close()
    core_dir = tmp_path / "preview_migs"
    core_dir.mkdir()
    second_dir = tmp_path / "ext_second"
    second_dir.mkdir()
    first_dir = tmp_path / "ext_first"
    first_dir.mkdir()
    second_reconcile = second_dir / "reconcile.py"
    first_reconcile = first_dir / "reconcile.py"
    second_reconcile.write_text('raise RuntimeError("imported_second")\n', encoding="utf-8")
    first_reconcile.write_text('raise RuntimeError("imported_first")\n', encoding="utf-8")

    cfg_fresh = _build_sqlite_mode_config(
        fresh_db,
        core_dir,
        is_async=is_async,
        include_extensions=["second", "first"],
        extension_config={
            "second": {"migrations_path": second_dir, "migration_mode": "reconcile"},
            "first": {"migrations_path": first_dir, "migration_mode": "reconcile"},
        },
    )

    with patch("sqlspec.migrations.commands.console") as mock_console:
        await _run_upgrade(cfg_fresh, dry_run=True, echo=True)
    printed = "\n".join(str(call.args[0]) for call in mock_console.print.call_args_list if call.args)
    assert "second" in printed
    assert str(second_reconcile) in printed
    assert "live catalog inspection" in printed
    with sqlite3.connect(fresh_db) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall() == []

    caplog.clear()
    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg_fresh, dry_run=True, use_logger=True, echo=False)
    messages = [rec.getMessage() for rec in caplog.records]
    idx_second = next(i for i, m in enumerate(messages) if "1/2: second" in m)
    idx_first = next(i for i, m in enumerate(messages) if "2/2: first" in m)
    assert idx_second < idx_first
    assert any("live catalog inspection" in m for m in messages)
    await _close_config_pool(cfg_fresh)

    retained_db = tmp_path / "preview_retained.db"
    retained_ext = tmp_path / "ext_ret"
    retained_ext.mkdir()
    (retained_ext / "0001_init.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE ret_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    cfg_v = _build_sqlite_mode_config(
        retained_db,
        core_dir,
        is_async=is_async,
        include_extensions=["ret"],
        extension_config={"ret": {"migrations_path": retained_ext, "migration_mode": "versioned"}},
    )
    await _run_upgrade(cfg_v, echo=False)
    snap_before = await _fetch_rows(cfg_v, "SELECT * FROM ddl_migrations")
    await _close_config_pool(cfg_v)

    (retained_ext / "reconcile.py").write_text('raise RuntimeError("imported_ret")\n', encoding="utf-8")
    cfg_r = _build_sqlite_mode_config(
        retained_db,
        core_dir,
        is_async=is_async,
        include_extensions=["ret"],
        extension_config={"ret": {"migrations_path": retained_ext, "migration_mode": "reconcile"}},
    )
    caplog.clear()
    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg_r, dry_run=True, use_logger=True, echo=False)
    assert any("ret" in rec.getMessage() for rec in caplog.records)
    assert await _fetch_rows(cfg_r, "SELECT * FROM ddl_migrations") == snap_before
    await _close_config_pool(cfg_r)

    fixer_db = tmp_path / "preview_fixer.db"
    fixer_migs = tmp_path / "fixer_migs"
    fixer_migs.mkdir()
    (fixer_migs / "20251011120000_users.sql").write_text(
        "-- name: migrate-20251011120000-up\nCREATE TABLE users_f (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    cfg_ts = _build_sqlite_mode_config(fixer_db, fixer_migs, is_async=is_async)
    await _run_upgrade(cfg_ts, echo=False)
    await _close_config_pool(cfg_ts)

    fixer = MigrationFixer(fixer_migs)
    conv_map = generate_conversion_map([("20251011120000", fixer_migs / "20251011120000_users.sql")])
    fixer.apply_renames(fixer.plan_renames(conv_map))

    noop_ext = tmp_path / "ext_noop"
    noop_ext.mkdir()
    (noop_ext / "reconcile.py").write_text("def reconcile(context):\n    return None\n", encoding="utf-8")
    cfg_fixed = _build_sqlite_mode_config(
        fixer_db,
        fixer_migs,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": noop_ext, "migration_mode": "reconcile"}},
    )
    await _run_upgrade(cfg_fixed, dry_run=True, echo=False)
    assert [r["version_num"] for r in await _fetch_rows(cfg_fixed, "SELECT version_num FROM ddl_migrations")] == [
        "20251011120000"
    ]
    await _run_upgrade(cfg_fixed, echo=False)
    assert [r["version_num"] for r in await _fetch_rows(cfg_fixed, "SELECT version_num FROM ddl_migrations")] == [
        "0001"
    ]
    await _close_config_pool(cfg_fixed)

    plain_migs = tmp_path / "plain_dry_migs"
    plain_migs.mkdir()
    (plain_migs / "0001_app.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE p_app (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    cfg_plain_dry = _build_sqlite_mode_config(tmp_path / "plain_dry.db", plain_migs, is_async=is_async)
    caplog.clear()
    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg_plain_dry, dry_run=True, use_logger=True, echo=False)
    plain_msgs = [rec.getMessage() for rec in caplog.records]
    assert any("Would apply 0001" in m for m in plain_msgs)
    assert not any("reconciler" in m.lower() for m in plain_msgs)
    await _close_config_pool(cfg_plain_dry)

    err_cmds = create_migration_commands(cfg_fresh)
    if isinstance(err_cmds, AsyncMigrationCommands):
        err_drv = AsyncMock()
        err_drv.data_dictionary.get_tables = AsyncMock(side_effect=RuntimeError("catalog-down"))
        with (
            patch.object(err_cmds.config, "provide_session") as mock_sess,
            pytest.raises(RuntimeError, match="catalog-down"),
        ):
            mock_sess.return_value.__aenter__.return_value = err_drv
            await err_cmds.upgrade(dry_run=True, echo=False)
    else:
        err_drv = MagicMock()
        err_drv.data_dictionary.get_tables.side_effect = RuntimeError("catalog-down")
        with (
            patch.object(err_cmds.config, "provide_session") as mock_sess,
            pytest.raises(RuntimeError, match="catalog-down"),
        ):
            mock_sess.return_value.__enter__.return_value = err_drv
            err_cmds.upgrade(dry_run=True, echo=False)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_current_is_read_only_and_verbose_renders_configured_reconcilers_table(
    tmp_path: Path, is_async: bool
) -> None:
    """current() never creates ddl_migrations on fresh DBs, and current(verbose=True) renders the reconcilers table."""
    import sqlite3

    from rich.table import Table  # noqa: TID251

    plain_fresh_db = tmp_path / "plain_current.db"
    sqlite3.connect(plain_fresh_db).close()
    core_dir = tmp_path / "current_migs"
    core_dir.mkdir()
    cfg_plain = _build_sqlite_mode_config(plain_fresh_db, core_dir, is_async=is_async)
    assert await _run_current(cfg_plain, verbose=False) is None
    with sqlite3.connect(plain_fresh_db) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall() == []
    await _close_config_pool(cfg_plain)

    ext_dir = tmp_path / "ext_demo_cur"
    ext_dir.mkdir()
    (ext_dir / "reconcile.py").write_text('raise RuntimeError("imported_current")\n', encoding="utf-8")

    rec_fresh_db = tmp_path / "rec_current_fresh.db"
    sqlite3.connect(rec_fresh_db).close()
    cfg_rec_fresh = _build_sqlite_mode_config(
        rec_fresh_db,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}},
    )
    with patch("sqlspec.migrations.commands.console") as mock_console:
        assert await _run_current(cfg_rec_fresh, verbose=True) is None
    printed_tables = [
        call.args[0] for call in mock_console.print.call_args_list if call.args and isinstance(call.args[0], Table)
    ]
    assert [t.title for t in printed_tables] == ["Configured reconcilers (run on upgrade; drop at base downgrade)"]
    assert printed_tables[0].row_count == 1
    with sqlite3.connect(rec_fresh_db) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall() == []
    await _close_config_pool(cfg_rec_fresh)

    pop_db = tmp_path / "rec_current_pop.db"
    (core_dir / "0001_app.sql").write_text(
        "-- name: migrate-0001-up\nCREATE TABLE cur_app (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
    )
    cfg_seed = _build_sqlite_mode_config(pop_db, core_dir, is_async=is_async)
    await _run_upgrade(cfg_seed, echo=False)
    await _close_config_pool(cfg_seed)

    cfg_rec_pop = _build_sqlite_mode_config(
        pop_db,
        core_dir,
        is_async=is_async,
        include_extensions=["demo"],
        extension_config={"demo": {"migrations_path": ext_dir, "migration_mode": "reconcile"}},
    )
    with patch("sqlspec.migrations.commands.console") as mock_console_v:
        assert await _run_current(cfg_rec_pop, verbose=True) == "0001"
    pop_tables = [
        call.args[0] for call in mock_console_v.print.call_args_list if call.args and isinstance(call.args[0], Table)
    ]
    assert [t.title for t in pop_tables] == [
        "Applied Migrations",
        "Configured reconcilers (run on upgrade; drop at base downgrade)",
    ]
    assert pop_tables[0].row_count == 1
    assert pop_tables[1].row_count == 1

    with patch("sqlspec.migrations.commands.console") as mock_console_nv:
        assert await _run_current(cfg_rec_pop, verbose=False) == "0001"
    nv_tables = [
        call.args[0] for call in mock_console_nv.print.call_args_list if call.args and isinstance(call.args[0], Table)
    ]
    assert nv_tables == []
    await _close_config_pool(cfg_rec_pop)


def test_versioned_extensions_skip_out_of_order_and_checksum_warnings(tmp_path: Path) -> None:
    """Versioned extensions skip out-of-order checks, report modified checksums, and honor retained reconcile rows."""
    assert detect_out_of_order_migrations(["ext_demo_0001"], ["0002", "20260101120000"]) == []
    assert detect_out_of_order_migrations(["20260101120000"], ["ext_demo_20270101120000"]) == []

    applied: list[AppliedMigrationRecord] = [
        {
            "version_num": "ext_demo_0001",
            "version_type": "sequential",
            "execution_sequence": 1,
            "description": "init",
            "applied_at": "now",
            "execution_time_ms": 0,
            "checksum": "old_checksum",
            "applied_by": "tester",
            "replaces": None,
        }
    ]
    loaded: dict[str, LoadedMigrationMetadata] = {
        "ext_demo_0001": {
            "version": "ext_demo_0001",
            "description": "init",
            "file_path": tmp_path / "0001_init.sql",
            "content": "-- name: migrate-0001-up\nSELECT 1;\n",
            "checksum": "new_package_checksum",
            "replaces": [],
            "loader": MagicMock(),
            "transactional": None,
        }
    }
    report = SyncMigrationCommands._evaluate_verification(applied, loaded)
    assert report["valid"] is False
    assert [item["version"] for item in report["checksum_mismatches"]] == ["ext_demo_0001"]

    retained_report = SyncMigrationCommands._evaluate_verification(applied, loaded, retained_versions={"ext_demo_0001"})
    assert retained_report["valid"] is True
    assert retained_report["checksum_mismatches"] == []


@pytest.mark.parametrize("compressed", [False, True], ids=["plain", "gzip"])
def test_read_data_file_records_enforces_size_limit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, compressed: bool
) -> None:
    """MigrationCommandsCore._read_data_file_records rejects oversized plain and gzipped data files."""
    monkeypatch.setattr(commands_module, "_MAX_DATA_FILE_BYTES", 64)
    payload = b'[{"id": "' + (b"a" * 128) + b'"}]'
    suffix = ".json.gz" if compressed else ".json"
    data_path = tmp_path / f"seed{suffix}"
    if compressed:
        data_path.write_bytes(gzip.compress(payload))
    else:
        data_path.write_bytes(payload)

    with pytest.raises(MigrationError, match="exceeds maximum allowed size"):
        MigrationCommandsCore._read_data_file_records(data_path, suffix)


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [
        (".json", '[{"id": 1, "label": "café 🚀 日本語"}, {"id": 2, "label": "ok"}]'),
        (".json.gz", '[{"id": 1, "label": "café 🚀 日本語"}, {"id": 2, "label": "ok"}]'),
        (".jsonl", '{"id": 1, "label": "café 🚀 日本語"}\n{"id": 2, "label": "ok"}\n'),
        (".jsonl.gz", '{"id": 1, "label": "café 🚀 日本語"}\n{"id": 2, "label": "ok"}\n'),
        (".ndjson", '{"id": 1, "label": "café 🚀 日本語"}\n{"id": 2, "label": "ok"}\n'),
    ],
    ids=["json", "json-gz", "jsonl", "jsonl-gz", "ndjson"],
)
def test_read_data_file_records_decodes_utf8_bytes_for_json_and_jsonl(
    tmp_path: Path, suffix: str, payload: str
) -> None:
    """MigrationCommandsCore._read_data_file_records decodes plain and gzipped JSON/JSONL UTF-8 bytes."""
    data_path = tmp_path / f"seed{suffix}"
    raw_bytes = payload.encode("utf-8")
    data_path.write_bytes(gzip.compress(raw_bytes) if suffix.endswith(".gz") else raw_bytes)

    records = MigrationCommandsCore._read_data_file_records(data_path, suffix)

    assert records == [{"id": 1, "label": "café 🚀 日本語"}, {"id": 2, "label": "ok"}]


@pytest.mark.parametrize(
    ("suffix", "payload"),
    [(".json", '{"id": 1}'), (".json", '[{"id": 1}, "not-a-dict"]'), (".jsonl", "123\n")],
    ids=["json-object", "json-mixed-list", "jsonl-scalar"],
)
def test_read_data_file_records_rejects_invalid_structures(tmp_path: Path, suffix: str, payload: str) -> None:
    """MigrationCommandsCore._read_data_file_records rejects non-list or non-object payloads."""
    data_path = tmp_path / f"bad{suffix}"
    data_path.write_bytes(payload.encode("utf-8"))

    with pytest.raises(MigrationError, match="must contain a list of JSON objects"):
        MigrationCommandsCore._read_data_file_records(data_path, suffix)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("failure_kind", ["upgrade_sql", "downgrade_sql", "downgrade_missing_down", "stamp_unknown"])
async def test_commands_propagate_migration_error_and_increment_span_error_once(
    tmp_path: Path, is_async: bool, failure_kind: str
) -> None:
    """upgrade, downgrade, and stamp raise MigrationError on failure without double-counting span errors."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    if failure_kind == "upgrade_sql":
        (migrations_dir / "0001_bad.sql").write_text("-- name: migrate-0001-up\nINVALID SQL HERE;\n", encoding="utf-8")
    elif failure_kind == "downgrade_sql":
        (migrations_dir / "0001_bad_down.sql").write_text(
            "-- name: migrate-0001-up\nCREATE TABLE tmp_t (id INTEGER PRIMARY KEY);\n\n"
            "-- name: migrate-0001-down\nINVALID DOWNGRADE SQL;\n",
            encoding="utf-8",
        )
    elif failure_kind == "downgrade_missing_down":
        (migrations_dir / "0001_irreversible.sql").write_text(
            "-- name: migrate-0001-up\nCREATE TABLE tmp_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
        )
    else:
        (migrations_dir / "0001_ok.sql").write_text(
            "-- name: migrate-0001-up\nCREATE TABLE tmp_t (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
        )

    runtime = ObservabilityRuntime(config_name="mig_cfg")
    cfg = _build_sqlite_mode_config(tmp_path / "errors.db", migrations_dir, is_async=is_async)
    cmds = create_migration_commands(cfg)
    cmds._runtime = runtime

    try:
        if failure_kind in {"downgrade_sql", "downgrade_missing_down"}:
            await _run_upgrade(cfg, echo=False)

        with pytest.raises(MigrationError):
            if failure_kind == "upgrade_sql":
                if isinstance(cmds, AsyncMigrationCommands):
                    await cmds.upgrade(echo=False)
                else:
                    cmds.upgrade(echo=False)
            elif failure_kind in {"downgrade_sql", "downgrade_missing_down"}:
                if isinstance(cmds, AsyncMigrationCommands):
                    await cmds.downgrade(revision="base", echo=False)
                else:
                    cmds.downgrade(revision="base", echo=False)
            elif isinstance(cmds, AsyncMigrationCommands):
                await cmds.stamp("9999_missing")
            else:
                cmds.stamp("9999_missing")

        snapshot = runtime.metrics_snapshot()
        if failure_kind == "upgrade_sql":
            assert snapshot["mig_cfg.migrations.command.upgrade.errors"] == 1.0
        elif failure_kind in {"downgrade_sql", "downgrade_missing_down"}:
            assert snapshot["mig_cfg.migrations.command.downgrade.errors"] == 1.0
    finally:
        await _close_config_pool(cfg)


@pytest.mark.parametrize(
    "scenario", ["ext_drift", "unrecorded_replaces", "modified_single_replace", "legacy_md5_valid"]
)
def test_verify_strict_covers_extension_drift_unrecorded_squash_and_legacy_md5(tmp_path: Path, scenario: str) -> None:
    """verify(strict=True) rejects modified ext_* and unrecorded replaces while validating legacy MD5 digests."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    mig_file = migrations_dir / "0001_users.sql"
    mig_content = "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n"
    mig_file.write_text(mig_content, encoding="utf-8")

    ext_dir = tmp_path / "ext_demo"
    if scenario == "ext_drift":
        ext_dir.mkdir()
        (ext_dir / "0001_demo.sql").write_text(
            "-- name: migrate-0001-up\nCREATE TABLE demo_ext (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
        )
        cfg = _build_sqlite_mode_config(
            tmp_path / "verify_strict.db",
            migrations_dir,
            is_async=False,
            include_extensions=["demo"],
            extension_config={"demo": {"migrations_path": ext_dir}},
        )
    else:
        cfg = _build_sqlite_mode_config(tmp_path / "verify_strict.db", migrations_dir, is_async=False)

    assert isinstance(cfg, SqliteConfig)
    commands = SyncMigrationCommands(cfg)
    try:
        commands.upgrade(echo=False)
        if scenario == "ext_drift":
            (ext_dir / "0001_demo.sql").write_text(
                "-- name: migrate-0001-up\nCREATE TABLE demo_ext (id INTEGER PRIMARY KEY, extra TEXT);\n",
                encoding="utf-8",
            )
            report = commands.verify(echo=False)
            assert report["valid"] is False
            assert [item["version"] for item in report["checksum_mismatches"]] == ["ext_demo_0001"]
            with pytest.raises(MigrationError, match="ext_demo_0001"):
                commands.verify(strict=True, echo=False)
        elif scenario == "unrecorded_replaces":
            mig2 = migrations_dir / "0002_posts.sql"
            mig2.write_text(
                "-- name: migrate-0002-up\nCREATE TABLE posts (id INTEGER PRIMARY KEY);\n", encoding="utf-8"
            )
            commands.upgrade(echo=False)
            mig2.unlink()
            mig_file.write_text(
                "-- name: migrate-0001-up\nCREATE TABLE users (id INTEGER PRIMARY KEY);\n"
                "CREATE TABLE posts (id INTEGER PRIMARY KEY);\n",
                encoding="utf-8",
            )
            squashed_py = migrations_dir / "0001_release.py"
            mig_file.unlink()
            squashed_py.write_text(
                '__replaces__ = ["0001", "0002"]\n'
                "def up():\n"
                '    return ["CREATE TABLE users (id INTEGER PRIMARY KEY);", "CREATE TABLE posts (id INTEGER PRIMARY KEY);"]\n',
                encoding="utf-8",
            )
            report = commands.verify(echo=False)
            assert report["valid"] is False
            assert report["unrecorded_replaces"] == [{"version": "0001", "replaces": ["0001", "0002"]}]
            with pytest.raises(MigrationError, match=r"unrecorded squash replacements in \[0001\]"):
                commands.verify(strict=True, echo=False)
        elif scenario == "modified_single_replace":
            squashed_py = migrations_dir / "0001_release.py"
            mig_file.unlink()
            squashed_py.write_text(
                '__replaces__ = ["0001"]\n'
                "def up():\n"
                '    return ["CREATE TABLE users (id INTEGER PRIMARY KEY, modified TEXT);"]\n',
                encoding="utf-8",
            )
            report = commands.verify(echo=False)
            assert report["valid"] is False
            with pytest.raises(MigrationError, match="0001"):
                commands.verify(strict=True, echo=False)
        else:
            canonical = BaseMigrationRunner._canonicalize_migration_content(mig_content)  # pyright: ignore[reportPrivateUsage]
            legacy_md5 = hashlib.md5(canonical.encode("utf-8"), usedforsecurity=False).hexdigest()
            with cfg.provide_session() as driver:
                driver.execute(
                    "UPDATE ddl_migrations SET checksum = :checksum WHERE version_num = :version",
                    {"checksum": legacy_md5, "version": "0001"},
                )
                driver.commit()
            report = commands.verify(strict=True, echo=False)
            assert report["valid"] is True
            assert report["checksum_mismatches"] == []
    finally:
        cfg.close_pool()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_commands_fix_wraps_target_file_collision_value_error_in_migration_error(
    tmp_path: Path, is_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """commands.fix converts MigrationFixer target collisions into MigrationError while keeping plan_renames ValueError."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_existing.sql").write_text("-- name: migrate-0001-up\nSELECT 1;\n", encoding="utf-8")
    (migrations_dir / "20250101000000_existing.sql").write_text(
        "-- name: migrate-20250101000000-up\nSELECT 2;\n", encoding="utf-8"
    )

    fixer = MigrationFixer(migrations_dir)
    with pytest.raises(ValueError, match="Target file already exists"):
        fixer.plan_renames({"20250101000000": "0001"})

    monkeypatch.setattr(
        "sqlspec.migrations.commands.generate_conversion_map", lambda _migrations: {"20250101000000": "0001"}
    )

    if is_async:
        cfg_async = AiosqliteConfig(
            connection_config={"database": str(tmp_path / "fix_collision_async.db")},
            migration_config={"script_location": str(migrations_dir)},
        )
        try:
            with pytest.raises(MigrationError, match="Target file already exists"):
                await AsyncMigrationCommands(cfg_async).fix(dry_run=True, update_database=False, yes=True)
        finally:
            await cfg_async.close_pool()
        return

    cfg_sync = SqliteConfig(
        connection_config={"database": str(tmp_path / "fix_collision_sync.db")},
        migration_config={"script_location": str(migrations_dir)},
    )
    try:
        with pytest.raises(MigrationError, match="Target file already exists"):
            SyncMigrationCommands(cfg_sync).fix(dry_run=True, update_database=False, yes=True)
    finally:
        cfg_sync.close_pool()


def test_init_emits_valid_package_and_refuses_overwrite(tmp_path: Path, sync_config: SqliteConfig) -> None:
    """init creates AST-valid __init__.py and refuses overwriting existing initialization files."""
    commands = SyncMigrationCommands(sync_config)
    migration_dir = tmp_path / "migrations"
    commands.init(str(migration_dir), package=True)

    init_file = migration_dir / "__init__.py"
    readme_file = migration_dir / "README.md"
    ast.parse(init_file.read_text(encoding="utf-8"))

    init_file.write_text('"""Custom init."""\n', encoding="utf-8")
    readme_file.write_text("Custom readme\n", encoding="utf-8")

    with pytest.raises(MigrationError, match="Refusing to overwrite existing migration file"):
        commands.init(str(migration_dir), package=True)
    assert init_file.read_text(encoding="utf-8") == '"""Custom init."""\n'
    assert readme_file.read_text(encoding="utf-8") == "Custom readme\n"

    with pytest.raises(MigrationError, match="Refusing to overwrite existing migration file"):
        commands.init(str(migration_dir), package=False)
    assert readme_file.read_text(encoding="utf-8") == "Custom readme\n"


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_dry_run_and_verify_inspect_python_migrations_via_ast_without_executing(
    tmp_path: Path, is_async: bool
) -> None:
    """upgrade(dry_run=True), downgrade(dry_run=True), and verify extract AST metadata without importing module."""
    migrations_dir = tmp_path / "ast_migrations"
    migrations_dir.mkdir()
    marker_file = tmp_path / "side_effect_ran.txt"
    migration_file = migrations_dir / "0001_ast_safe.py"
    migration_file.write_text(
        f'"""Create items table."""\n\n'
        f"from pathlib import Path\n\n"
        f"Path({str(marker_file)!r}).write_text('executed', encoding='utf-8')\n"
        f"raise RuntimeError('module top-level code executed during inspection')\n\n"
        f"def up() -> list[str]:\n"
        f"    return ['CREATE TABLE items (id INTEGER PRIMARY KEY)']\n\n"
        f"def down() -> list[str]:\n"
        f"    return ['DROP TABLE items']\n",
        encoding="utf-8",
    )

    cfg = _build_sqlite_mode_config(tmp_path / "ast.db", migrations_dir, is_async=is_async)
    cmds = create_migration_commands(cfg)
    try:
        if isinstance(cmds, AsyncMigrationCommands):
            await cmds.upgrade(dry_run=True, echo=False)
            verify_pending = await cmds.verify(echo=False)
            await cmds.stamp("0001")
            await cmds.downgrade("base", dry_run=True, echo=False)
            verify_stamped = await cmds.verify(strict=True, echo=False)
        else:
            cmds.upgrade(dry_run=True, echo=False)
            verify_pending = cmds.verify(echo=False)
            cmds.stamp("0001")
            cmds.downgrade("base", dry_run=True, echo=False)
            verify_stamped = cmds.verify(strict=True, echo=False)
    finally:
        await _close_config_pool(cfg)

    assert not marker_file.exists()
    assert verify_pending["pending_versions"] == ["0001"]
    assert verify_stamped["valid"] is True
    assert verify_stamped["checksum_mismatches"] == []


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_current_and_downgrade_dry_run_do_not_create_tracking_table(tmp_path: Path, is_async: bool) -> None:
    """current() and downgrade(dry_run=True) stay read-only on an empty database."""
    migrations_dir = tmp_path / "ro_migrations"
    migrations_dir.mkdir()
    db_path = tmp_path / f"ro_{is_async}.db"
    cfg = _build_sqlite_mode_config(db_path, migrations_dir, is_async=is_async)
    try:
        if isinstance(cfg, AiosqliteConfig):
            async_cmds = AsyncMigrationCommands(cfg)
            assert await async_cmds.current() is None
            await async_cmds.downgrade("base", dry_run=True, echo=False)
            async with cfg.provide_session() as async_driver:
                tables = await async_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
        else:
            sync_cmds = SyncMigrationCommands(cfg)
            assert sync_cmds.current() is None
            sync_cmds.downgrade("base", dry_run=True, echo=False)
            with cfg.provide_session() as sync_driver:
                tables = sync_driver.select("SELECT name FROM sqlite_master WHERE type = 'table'")
    finally:
        await _close_config_pool(cfg)

    assert "ddl_migrations" not in {row["name"] for row in tables}


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_stamp_preloads_targets_before_clearing_tracking_table(
    tmp_path: Path, is_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """stamp leaves existing tracking rows intact when loading a target migration fails."""
    migrations_dir = tmp_path / "stamp_migrations"
    migrations_dir.mkdir()
    (migrations_dir / "0001_first.sql").write_text("-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n")
    (migrations_dir / "0002_second.sql").write_text("-- name: migrate-0002-up\nCREATE TABLE b (id INT);\n")
    cfg = _build_sqlite_mode_config(tmp_path / f"stamp_{is_async}.db", migrations_dir, is_async=is_async)
    cmds = create_migration_commands(cfg)
    try:
        if isinstance(cmds, AsyncMigrationCommands):
            await cmds.stamp("0001")
            orig_load = cmds.runner.load_migration

            async def _fail_second_async(file_path: Path, version: str | None = None) -> Any:
                if version == "0002":
                    raise MigrationError("boom loading 0002")
                return await orig_load(file_path, version)

            monkeypatch.setattr(cmds.runner, "load_migration", _fail_second_async)
            with pytest.raises(MigrationError, match="boom loading 0002"):
                await cmds.stamp("0002")
            assert await cmds.current() == "0001"
        else:
            cmds.stamp("0001")
            orig_load_sync = cmds.runner.load_migration

            def _fail_second_sync(file_path: Path, version: str | None = None) -> Any:
                if version == "0002":
                    raise MigrationError("boom loading 0002")
                return orig_load_sync(file_path, version)

            monkeypatch.setattr(cmds.runner, "load_migration", _fail_second_sync)
            with pytest.raises(MigrationError, match="boom loading 0002"):
                cmds.stamp("0002")
            assert cmds.current() == "0001"
    finally:
        await _close_config_pool(cfg)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_fix_excludes_extension_migrations_and_updates_only_renamed_rows(
    tmp_path: Path, is_async: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """fix ignores ext_* migrations and updates DB rows only for files actually renamed on disk."""
    migrations_dir = tmp_path / "fix_core"
    migrations_dir.mkdir()
    ext_dir = tmp_path / "ext_demo"
    ext_dir.mkdir()
    (migrations_dir / "20250101010101_core.sql").write_text(
        "-- name: migrate-20250101010101-up\nCREATE TABLE core_tbl (id INT);\n", encoding="utf-8"
    )
    ext_file = ext_dir / "20250102020202_ext.sql"
    ext_file.write_text("-- name: migrate-20250102020202-up\nCREATE TABLE ext_tbl (id INT);\n", encoding="utf-8")

    cfg = _build_sqlite_mode_config(tmp_path / f"fix_{is_async}.db", migrations_dir, is_async=is_async)
    try:
        if isinstance(cfg, AiosqliteConfig):
            async_cmds = AsyncMigrationCommands(cfg)
            async_cmds.runner.extension_migrations = {"demo": ext_dir}
            await async_cmds.stamp("20250101010101")
            await async_cmds.fix(yes=True)
            async with cfg.provide_session() as async_driver:
                rows = await async_driver.select("SELECT version_num FROM ddl_migrations ORDER BY version_num")
        else:
            sync_cmds = SyncMigrationCommands(cfg)
            sync_cmds.runner.extension_migrations = {"demo": ext_dir}
            sync_cmds.stamp("20250101010101")
            sync_cmds.fix(yes=True)
            with cfg.provide_session() as sync_driver:
                rows = sync_driver.select("SELECT version_num FROM ddl_migrations ORDER BY version_num")
    finally:
        await _close_config_pool(cfg)

    assert ext_file.exists()
    assert (migrations_dir / "0001_core.sql").exists()
    assert [row["version_num"] for row in rows] == ["0001"]


async def test_migration_batch_transaction_async_rolls_back_on_commit_failure() -> None:
    """_migration_batch_transaction_async rolls back when commit() raises."""
    from sqlspec.migrations.commands import _migration_batch_transaction_async

    class _FakeDriver:
        def __init__(self) -> None:
            self.events: list[str] = []

        def _connection_in_transaction(self) -> bool:
            return False

        async def _connection_in_transaction_async(self) -> bool:
            return False

        async def begin(self) -> None:
            self.events.append("begin")

        async def commit(self) -> None:
            self.events.append("commit")
            raise RuntimeError("commit failed")

        async def rollback(self) -> None:
            self.events.append("rollback")

    driver = _FakeDriver()
    with pytest.raises(RuntimeError, match="commit failed"):
        async with _migration_batch_transaction_async(object(), driver):
            driver.events.append("body")

    assert driver.events == ["begin", "body", "commit", "rollback"]


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_upgrade_dry_run_previews_builtin_reconciler_sql_without_mutating(
    tmp_path: Path, is_async: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """upgrade(dry_run=True) prints planned CREATE TABLE and index SQL for built-in reconcilers without writing."""
    import sqlite3

    db_file = tmp_path / "builtin_preview.db"
    sqlite3.connect(db_file).close()
    core_dir = tmp_path / "core_migs"
    core_dir.mkdir()
    cfg = _build_sqlite_mode_config(
        db_file,
        core_dir,
        is_async=is_async,
        include_extensions=["events", "litestar"],
        extension_config={"events": {"queue_table": "prev_events"}, "litestar": {"session_table": "prev_sessions"}},
    )
    caplog.clear()
    with caplog.at_level("INFO", logger="sqlspec.migrations.commands"):
        await _run_upgrade(cfg, dry_run=True, use_logger=True, echo=False)
    messages = [rec.getMessage() for rec in caplog.records]
    assert any("Would execute:" in m and "prev_events" in m for m in messages)
    assert any("Would execute:" in m and "CREATE INDEX" in m and "prev_events" in m for m in messages)
    assert any("Would execute:" in m and "prev_sessions" in m for m in messages)
    assert not any("not evaluated during dry run" in m for m in messages)
    with sqlite3.connect(db_file) as conn:
        assert conn.execute("SELECT name FROM sqlite_master WHERE type = 'table'").fetchall() == []
    await _close_config_pool(cfg)
