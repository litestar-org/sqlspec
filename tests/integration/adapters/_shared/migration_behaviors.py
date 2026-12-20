"""Behavior helpers for shared migration-lifecycle contract tests."""

import contextlib
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest

from sqlspec.exceptions import MigrationError, UniqueViolationError
from sqlspec.migrations.commands import AsyncMigrationCommands, SyncMigrationCommands
from sqlspec.migrations.schema import metadata_has_index
from sqlspec.utils.text import quote_identifier
from tests.integration.adapters._shared._migration_cases import MigrationCase


def _migration_paths(case: MigrationCase, behavior: str, tmp_path: Path) -> "tuple[str, str, str, str]":
    if case.uses_oracle_ddl:
        token = f"ora_{case.mode[0]}_{behavior[:5]}_{uuid4().hex[:4]}"
        script_location = str(tmp_path / f"mig_{token}")
        version_table = f"dm_{token}".upper()
        table = f"mu_{token}".upper()
        return token, script_location, version_table, table
    if case.uses_db2_ddl:
        token = f"db2_{case.mode[0]}_{behavior[:5]}_{uuid4().hex[:4]}"
        return token, str(tmp_path / f"mig_{token}"), f"dm_{token}", f"mu_{token}"
    token = f"{case.id}_{behavior}".replace("-", "_")
    script_location = str(tmp_path / f"mig_{token}")
    version_table = f"ddl_mig_{token}"
    table = f"mig_users_{token}"
    return token, script_location, version_table, table


def _table_ddl(case: MigrationCase, table: str) -> "tuple[str, str]":
    if case.uses_oracle_ddl:
        return f"CREATE TABLE {table} (id NUMBER, name VARCHAR2(255) NOT NULL)", f"DROP TABLE {table}"
    if case.uses_spanner_ddl:
        return (
            f"CREATE TABLE {table} (id INT64 NOT NULL, name STRING(255) NOT NULL) PRIMARY KEY (id)",
            f"DROP TABLE IF EXISTS {table}",
        )
    if case.uses_teradata_ddl:
        return (
            f"CREATE MULTISET TABLE {table} (id INTEGER NOT NULL, name VARCHAR(255) NOT NULL) PRIMARY INDEX (id)",
            f"DROP TABLE {table}",
        )
    create_sql = f"CREATE TABLE {table} (id INTEGER, name VARCHAR(255) NOT NULL)"
    drop_sql = f"DROP TABLE {table}" if case.uses_db2_ddl else f"DROP TABLE IF EXISTS {table}"
    return create_sql, drop_sql


def _create_table_migration(case: MigrationCase, table: str) -> str:
    create_sql, drop_sql = _table_ddl(case, table)
    return f'''"""Create {table}."""


def up():
    """Create the table."""
    return ["{create_sql}"]


def down():
    """Drop the table."""
    return ["{drop_sql}"]
'''


def _seeded_table_migration(case: MigrationCase, table: str) -> str:
    create_sql, drop_sql = _table_ddl(case, table)
    return f'''"""Create {table} with seed rows."""


def up():
    """Create the table and seed two rows."""
    return [
        "{create_sql}",
        "INSERT INTO {table} (id, name) VALUES (1, 'first')",
        "INSERT INTO {table} (id, name) VALUES (2, 'second')",
    ]


def down():
    """Drop the table."""
    return ["{drop_sql}"]
'''


def _bad_migration() -> str:
    return '''"""Migration with invalid SQL."""


def up():
    """Invalid SQL that fails to apply."""
    return ["CREATE INVALID SQL STATEMENT"]


def down():
    """No-op downgrade."""
    return []
'''


def _build(make_config: Any, script_location: str, version_table: str, suffix: str) -> Any:
    return make_config(script_location=script_location, version_table_name=version_table, suffix=suffix)


def _build_with_schema(
    make_config: Any,
    script_location: str,
    version_table: str,
    suffix: str,
    *,
    default_schema: str | None = None,
    version_table_schema: str | None = None,
) -> Any:
    return make_config(
        script_location=script_location,
        version_table_name=version_table,
        suffix=suffix,
        default_schema=default_schema,
        version_table_schema=version_table_schema,
    )


def _write_migration(script_location: str, filename: str, content: str) -> None:
    (Path(script_location) / filename).write_text(content)


def _write_non_transactional_sql_migration(script_location: str, table: str) -> None:
    (Path(script_location) / "0001_create_unqualified_table.sql").write_text(f"""-- transactional: false
-- name: migrate-0001-up
CREATE TABLE {table} (
    id SERIAL PRIMARY KEY,
    name TEXT NOT NULL
);

-- name: migrate-0001-down
DROP TABLE IF EXISTS {table};""")


def _schema_identifier(prefix: str) -> str:
    return f"{prefix}_{uuid4().hex[:10]}"


def _create_schema_sql(schema: str) -> str:
    return f"CREATE SCHEMA {quote_identifier(schema)}"


def _drop_schema_sql(schema: str) -> str:
    return f"DROP SCHEMA IF EXISTS {quote_identifier(schema)} CASCADE"


def _drop_schema_sync(driver: Any, case: MigrationCase, schema: str) -> None:
    if case.schema_dialect == "mssql":
        tables = driver.select(
            "SELECT TABLE_NAME FROM INFORMATION_SCHEMA.TABLES WHERE TABLE_SCHEMA = :schema", schema=schema
        )
        for row in tables:
            tbl = row["TABLE_NAME"]
            driver.execute_script(f"DROP TABLE IF EXISTS [{schema}].[{tbl}]")
        driver.execute_script(f"DROP SCHEMA IF EXISTS [{schema}]")
    else:
        driver.execute_script(_drop_schema_sql(schema))


def _default_schema_name(case: MigrationCase) -> str:
    if case.schema_dialect == "duckdb":
        return "main"
    if case.schema_dialect == "mssql":
        return "dbo"
    return "public"


def _table_exists_in_schema_sync(driver: Any, schema: str, table: str) -> bool:
    result = driver.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = :schema AND table_name = :table",
        schema=schema,
        table=table,
    )
    return bool(result.data)


async def _table_exists_in_schema_async(driver: Any, schema: str, table: str) -> bool:
    result = await driver.execute(
        "SELECT 1 FROM information_schema.tables WHERE table_schema = :schema AND table_name = :table",
        schema=schema,
        table=table,
    )
    return bool(result.data)


def _table_exists_sync(config: Any, table: str) -> bool:
    with config.provide_session() as driver:
        try:
            driver.execute(f"SELECT 1 FROM {table} WHERE 1 = 0")
        except Exception:
            return False
        return True


async def _table_exists_async(config: Any, table: str) -> bool:
    async with config.provide_session() as driver:
        try:
            await driver.execute(f"SELECT 1 FROM {table} WHERE 1 = 0")
        except Exception:
            return False
        return True


def _driver_table_exists_sync(driver: Any, config: Any, table: str) -> bool:
    if str(getattr(driver, "dialect", "")) == "spanner":
        folded = table.casefold()
        return any(str(row["table_name"]).casefold() == folded for row in driver.data_dictionary.get_tables(driver))
    return _table_exists_sync(config, table)


async def _driver_table_exists_async(driver: Any, config: Any, table: str) -> bool:
    if str(getattr(driver, "dialect", "")) == "spanner":
        folded = table.casefold()
        rows = await driver.data_dictionary.get_tables(driver)
        return any(str(row["table_name"]).casefold() == folded for row in rows)
    return await _table_exists_async(config, table)


def _recorded_count_sync(config: Any, version_table: str) -> int:
    with config.provide_session() as driver:
        try:
            return int(driver.select_value(f"SELECT COUNT(*) FROM {version_table}"))
        except Exception:
            return 0


async def _recorded_count_async(config: Any, version_table: str) -> int:
    async with config.provide_session() as driver:
        try:
            return int(await driver.select_value(f"SELECT COUNT(*) FROM {version_table}"))
        except Exception:
            return 0


def assert_sync_migration_full_workflow_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations init, upgrade to create a table, then downgrade to remove it."""
    token, script_location, version_table, table = _migration_paths(case, "full", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))

        commands.upgrade()
        assert _table_exists_sync(config, table)
        with config.provide_session() as driver:
            driver.execute(f"INSERT INTO {table} (id, name) VALUES (1, 'alpha')")
            rows = driver.execute(f"SELECT name FROM {table}")
            assert rows.get_data()[0]["name"] == "alpha"

        commands.downgrade("base")
        assert not _table_exists_sync(config, table)
    finally:
        config.close_pool()


async def assert_async_migration_full_workflow_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async migrations init, upgrade to create a table, then downgrade to remove it."""
    token, script_location, version_table, table = _migration_paths(case, "full", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))

        await commands.upgrade()
        assert await _table_exists_async(config, table)
        async with config.provide_session() as driver:
            await driver.execute(f"INSERT INTO {table} (id, name) VALUES (1, 'alpha')")
            rows = await driver.execute(f"SELECT name FROM {table}")
            assert rows.get_data()[0]["name"] == "alpha"

        await commands.downgrade("base")
        assert not await _table_exists_async(config, table)
    finally:
        await config.close_pool()


def assert_sync_migration_multiple_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations apply two revisions, downgrade one, then downgrade all."""
    token, script_location, version_table, table = _migration_paths(case, "multi", tmp_path)
    second_table = f"{table}_b"
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_first.py", _create_table_migration(case, table))
        _write_migration(script_location, "0002_second.py", _create_table_migration(case, second_table))

        commands.upgrade()
        assert _table_exists_sync(config, table)
        assert _table_exists_sync(config, second_table)

        commands.downgrade("0001")
        assert _table_exists_sync(config, table)
        assert not _table_exists_sync(config, second_table)

        commands.downgrade("base")
        assert not _table_exists_sync(config, table)
        assert not _table_exists_sync(config, second_table)
    finally:
        config.close_pool()


async def assert_async_migration_multiple_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async migrations apply two revisions, downgrade one, then downgrade all."""
    token, script_location, version_table, table = _migration_paths(case, "multi", tmp_path)
    second_table = f"{table}_b"
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_first.py", _create_table_migration(case, table))
        _write_migration(script_location, "0002_second.py", _create_table_migration(case, second_table))

        await commands.upgrade()
        assert await _table_exists_async(config, table)
        assert await _table_exists_async(config, second_table)

        await commands.downgrade("0001")
        assert await _table_exists_async(config, table)
        assert not await _table_exists_async(config, second_table)

        await commands.downgrade("base")
        assert not await _table_exists_async(config, table)
        assert not await _table_exists_async(config, second_table)
    finally:
        await config.close_pool()


def assert_sync_migration_current_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync current command reports base, then the applied revision, then base again."""
    token, script_location, version_table, table = _migration_paths(case, "current", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        assert commands.current() in (None, "base")

        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        commands.upgrade()
        assert commands.current() == "0001"

        commands.downgrade("base")
        assert commands.current() in (None, "base")
    finally:
        config.close_pool()


async def assert_async_migration_current_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async current command reports base, then the applied revision, then base again."""
    token, script_location, version_table, table = _migration_paths(case, "current", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        assert await commands.current() in (None, "base")

        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        await commands.upgrade()
        assert await commands.current() == "0001"

        await commands.downgrade("base")
        assert await commands.current() in (None, "base")
    finally:
        await config.close_pool()


def assert_sync_migration_error_handling_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync upgrade of an invalid migration records no applied version."""
    token, script_location, version_table, _table = _migration_paths(case, "error", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_bad.py", _bad_migration())

        with contextlib.suppress(Exception):
            commands.upgrade()
        assert _recorded_count_sync(config, version_table) == 0
    finally:
        config.close_pool()


async def assert_async_migration_error_handling_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async upgrade of an invalid migration records no applied version."""
    token, script_location, version_table, _table = _migration_paths(case, "error", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_bad.py", _bad_migration())

        with contextlib.suppress(Exception):
            await commands.upgrade()
        assert await _recorded_count_async(config, version_table) == 0
    finally:
        await config.close_pool()


def assert_sync_migration_multi_statement_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations apply every statement in a multi-statement revision atomically."""
    token, script_location, version_table, table = _migration_paths(case, "multistmt", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_seed.py", _seeded_table_migration(case, table))

        commands.upgrade()
        with config.provide_session() as driver:
            count = driver.select_value(f"SELECT COUNT(*) FROM {table}")
            assert int(count) == 2

        commands.downgrade("base")
        assert not _table_exists_sync(config, table)
    finally:
        config.close_pool()


async def assert_async_migration_multi_statement_contract(
    make_config: Any, case: MigrationCase, tmp_path: Path
) -> None:
    """Async migrations apply every statement in a multi-statement revision atomically."""
    token, script_location, version_table, table = _migration_paths(case, "multistmt", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_seed.py", _seeded_table_migration(case, table))

        await commands.upgrade()
        async with config.provide_session() as driver:
            count = await driver.select_value(f"SELECT COUNT(*) FROM {table}")
            assert int(count) == 2

        await commands.downgrade("base")
        assert not await _table_exists_async(config, table)
    finally:
        await config.close_pool()


def assert_sync_migration_default_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations run unqualified DDL in the configured default schema."""
    if not case.supports_default_schema:
        pytest.skip(f"{case.adapter} has no default-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "schema", tmp_path)
    schema = _schema_identifier(f"{case.adapter}_default")
    config = _build_with_schema(make_config, script_location, version_table, token, default_schema=schema)
    try:
        with config.provide_session() as driver:
            driver.execute_script(_create_schema_sql(schema))
            driver.commit()

        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        commands.upgrade()

        with config.provide_session() as driver:
            assert _table_exists_in_schema_sync(driver, schema, table)
            assert _table_exists_in_schema_sync(driver, schema, version_table)
            assert not _table_exists_in_schema_sync(driver, _default_schema_name(case), table)
    finally:
        with contextlib.suppress(Exception):
            with config.provide_session() as driver:
                _drop_schema_sync(driver, case, schema)
                driver.commit()
        config.close_pool()


async def assert_async_migration_default_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async migrations run unqualified DDL in the configured default schema."""
    if not case.supports_default_schema:
        pytest.skip(f"{case.adapter} has no default-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "schema", tmp_path)
    schema = _schema_identifier(f"{case.adapter}_default")
    config = _build_with_schema(make_config, script_location, version_table, token, default_schema=schema)
    try:
        async with config.provide_session() as driver:
            await driver.execute_script(_create_schema_sql(schema))
            await driver.commit()

        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        await commands.upgrade()

        async with config.provide_session() as driver:
            assert await _table_exists_in_schema_async(driver, schema, table)
            assert await _table_exists_in_schema_async(driver, schema, version_table)
            assert not await _table_exists_in_schema_async(driver, _default_schema_name(case), table)
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(_drop_schema_sql(schema))
                await driver.commit()
        await config.close_pool()


def assert_sync_migration_multi_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations can separate migrated DDL and tracker schemas."""
    if not case.supports_multi_schema_migrations:
        pytest.skip(f"{case.adapter} has no multi-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "multischema", tmp_path)
    default_schema = _schema_identifier(f"{case.adapter}_default")
    tracker_schema = _schema_identifier(f"{case.adapter}_tracker")
    config = _build_with_schema(
        make_config,
        script_location,
        version_table,
        token,
        default_schema=default_schema,
        version_table_schema=tracker_schema,
    )
    try:
        with config.provide_session() as driver:
            driver.execute_script(_create_schema_sql(default_schema))
            driver.execute_script(_create_schema_sql(tracker_schema))
            driver.commit()

        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        commands.upgrade()

        with config.provide_session() as driver:
            assert _table_exists_in_schema_sync(driver, default_schema, table)
            assert _table_exists_in_schema_sync(driver, tracker_schema, version_table)
            assert not _table_exists_in_schema_sync(driver, default_schema, version_table)
    finally:
        with contextlib.suppress(Exception):
            with config.provide_session() as driver:
                _drop_schema_sync(driver, case, default_schema)
                _drop_schema_sync(driver, case, tracker_schema)
                driver.commit()
        config.close_pool()


async def assert_async_migration_multi_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async migrations can separate migrated DDL and tracker schemas."""
    if not case.supports_multi_schema_migrations:
        pytest.skip(f"{case.adapter} has no multi-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "multischema", tmp_path)
    default_schema = _schema_identifier(f"{case.adapter}_default")
    tracker_schema = _schema_identifier(f"{case.adapter}_tracker")
    config = _build_with_schema(
        make_config,
        script_location,
        version_table,
        token,
        default_schema=default_schema,
        version_table_schema=tracker_schema,
    )
    try:
        async with config.provide_session() as driver:
            await driver.execute_script(_create_schema_sql(default_schema))
            await driver.execute_script(_create_schema_sql(tracker_schema))
            await driver.commit()

        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        await commands.upgrade()

        async with config.provide_session() as driver:
            assert await _table_exists_in_schema_async(driver, default_schema, table)
            assert await _table_exists_in_schema_async(driver, tracker_schema, version_table)
            assert not await _table_exists_in_schema_async(driver, default_schema, version_table)
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(_drop_schema_sql(default_schema))
                await driver.execute_script(_drop_schema_sql(tracker_schema))
                await driver.commit()
        await config.close_pool()


def assert_sync_migration_version_table_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations can place the tracker table in a configured schema without changing DDL schema."""
    if not case.supports_multi_schema_migrations:
        pytest.skip(f"{case.adapter} has no version-table-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "trackschema", tmp_path)
    tracker_schema = _schema_identifier(f"{case.adapter}_tracker")
    config = _build_with_schema(make_config, script_location, version_table, token, version_table_schema=tracker_schema)
    try:
        with config.provide_session() as driver:
            driver.execute_script(_create_schema_sql(tracker_schema))
            driver.commit()

        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        commands.upgrade()

        with config.provide_session() as driver:
            assert _table_exists_in_schema_sync(driver, _default_schema_name(case), table)
            assert _table_exists_in_schema_sync(driver, tracker_schema, version_table)
            assert not _table_exists_in_schema_sync(driver, _default_schema_name(case), version_table)
    finally:
        with contextlib.suppress(Exception):
            with config.provide_session() as driver:
                _drop_schema_sync(driver, case, tracker_schema)
                driver.commit()
        config.close_pool()


async def assert_async_migration_version_table_schema_contract(
    make_config: Any, case: MigrationCase, tmp_path: Path
) -> None:
    """Async migrations can place the tracker table in a configured schema without changing DDL schema."""
    if not case.supports_multi_schema_migrations:
        pytest.skip(f"{case.adapter} has no version-table-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "trackschema", tmp_path)
    tracker_schema = _schema_identifier(f"{case.adapter}_tracker")
    config = _build_with_schema(make_config, script_location, version_table, token, version_table_schema=tracker_schema)
    try:
        async with config.provide_session() as driver:
            await driver.execute_script(_create_schema_sql(tracker_schema))
            await driver.commit()

        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        await commands.upgrade()

        async with config.provide_session() as driver:
            assert await _table_exists_in_schema_async(driver, _default_schema_name(case), table)
            assert await _table_exists_in_schema_async(driver, tracker_schema, version_table)
            assert not await _table_exists_in_schema_async(driver, _default_schema_name(case), version_table)
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(_drop_schema_sql(tracker_schema))
                await driver.commit()
        await config.close_pool()


def assert_sync_migration_missing_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync migrations fail before touching public schema when the configured schema is absent."""
    if not case.supports_missing_schema_validation:
        pytest.skip(f"{case.adapter} has no missing-schema validation contract")
    token, script_location, version_table, table = _migration_paths(case, "misschema", tmp_path)
    schema = _schema_identifier(f"{case.adapter}_missing")
    config = _build_with_schema(make_config, script_location, version_table, token, default_schema=schema)
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))

        with pytest.raises(MigrationError, match=f"Configured schema '{schema}' does not exist"):
            commands.upgrade()

        with config.provide_session() as driver:
            assert not _table_exists_in_schema_sync(driver, _default_schema_name(case), version_table)
            assert not _table_exists_in_schema_sync(driver, _default_schema_name(case), table)
    finally:
        config.close_pool()


async def assert_async_migration_missing_schema_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async migrations fail before touching public schema when the configured schema is absent."""
    if not case.supports_missing_schema_validation:
        pytest.skip(f"{case.adapter} has no missing-schema validation contract")
    token, script_location, version_table, table = _migration_paths(case, "misschema", tmp_path)
    schema = _schema_identifier(f"{case.adapter}_missing")
    config = _build_with_schema(make_config, script_location, version_table, token, default_schema=schema)
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))

        with pytest.raises(MigrationError, match=f"Configured schema '{schema}' does not exist"):
            await commands.upgrade()

        async with config.provide_session() as driver:
            assert not await _table_exists_in_schema_async(driver, _default_schema_name(case), version_table)
            assert not await _table_exists_in_schema_async(driver, _default_schema_name(case), table)
    finally:
        await config.close_pool()


async def assert_async_migration_non_transactional_default_schema_contract(
    make_config: Any, case: MigrationCase, tmp_path: Path
) -> None:
    """Async non-transactional SQL migrations honor the configured default schema."""
    if not case.supports_non_transactional_default_schema:
        pytest.skip(f"{case.adapter} has no non-transactional default-schema migration support")
    token, script_location, version_table, table = _migration_paths(case, "nontxschema", tmp_path)
    schema = _schema_identifier(f"{case.adapter}_default")
    config = _build_with_schema(make_config, script_location, version_table, token, default_schema=schema)
    try:
        async with config.provide_session() as driver:
            await driver.execute_script(_create_schema_sql(schema))
            await driver.commit()

        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_non_transactional_sql_migration(script_location, table)
        await commands.upgrade()

        async with config.provide_session() as driver:
            assert await _table_exists_in_schema_async(driver, schema, table)
            assert not await _table_exists_in_schema_async(driver, _default_schema_name(case), table)
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(_drop_schema_sql(schema))
                await driver.commit()
        await config.close_pool()


def _reconcile_ordered_table_migration(case: MigrationCase, table: str, smoke_table: str) -> str:
    create_sql, drop_sql = _table_ddl(case, table)
    return f'''"""Create {table} populated from reconciled {smoke_table}."""


def up():
    """Create the table and copy reconciled rows."""
    return [
        "{create_sql}",
        "INSERT INTO {table} (id, name) SELECT id, name FROM {smoke_table}",
    ]


def down():
    """Drop the table."""
    return ["{drop_sql}"]
'''


def assert_sync_extension_reconciliation_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync head upgrades run opt-in reconcilers before numbered revisions without writing ext_* ledger rows."""
    token, script_location, version_table, table = _migration_paths(case, "reconcile", tmp_path)
    smoke_table = f"{table}_s"
    numbered_table = f"{table}_n"
    create_smoke_sql, drop_smoke_sql = _table_ddl(case, smoke_table)
    _, drop_table_sql = _table_ddl(case, table)
    ext_dir = tmp_path / f"ext_{token}"
    ext_dir.mkdir(parents=True, exist_ok=True)
    (ext_dir / "0001_shipped.sql").write_text(
        f"-- name: migrate-0001-up\nCREATE TABLE {numbered_table} (id INTEGER);\n"
        f"-- name: migrate-0001-down\nDROP TABLE {numbered_table};\n",
        encoding="utf-8",
    )
    (ext_dir / "reconcile.py").write_text(
        "from tests.integration.adapters._shared.migration_behaviors import _driver_table_exists_sync\n\n\n"
        "def reconcile(context) -> None:\n"
        "    assert context.driver is not None\n"
        f"    if not _driver_table_exists_sync(context.driver, context.config, {smoke_table!r}):\n"
        f"        context.driver.execute_script({create_smoke_sql!r})\n"
        f"    max_id = context.driver.select_value('SELECT MAX(id) FROM {smoke_table}')\n"
        "    next_id = (int(max_id) if max_id is not None else 0) + 1\n"
        f"    context.driver.execute_script(f\"INSERT INTO {smoke_table} (id, name) VALUES ({{next_id}}, 'run')\")\n",
        encoding="utf-8",
    )
    config = _build(make_config, script_location, version_table, token)
    config.add_extension_migrations("smoke_ext", ext_dir, migration_mode="reconcile")
    try:
        commands = SyncMigrationCommands(config)
        commands.init(script_location, package=True)
        _write_migration(
            script_location, "0001_create.py", _reconcile_ordered_table_migration(case, table, smoke_table)
        )

        commands.upgrade(echo=False)
        commands.upgrade(echo=False)

        assert _table_exists_sync(config, table)
        assert _table_exists_sync(config, smoke_table)
        assert not _table_exists_sync(config, numbered_table)
        with config.provide_session() as driver:
            smoke_ids = [int(row["id"]) for row in driver.select(f"SELECT id FROM {smoke_table} ORDER BY id")]
            copied_ids = [int(row["id"]) for row in driver.select(f"SELECT id FROM {table} ORDER BY id")]
            versions = [
                str(row["version_num"])
                for row in driver.select(f"SELECT version_num FROM {version_table} ORDER BY execution_sequence")
            ]
            ext_ledger_count = int(
                driver.select_value(f"SELECT COUNT(*) FROM {version_table} WHERE version_num LIKE 'ext_smoke_ext_%'")
            )
        assert smoke_ids == [1, 2]
        assert copied_ids == [1]
        assert versions == ["0001"]
        assert ext_ledger_count == 0
    finally:
        with contextlib.suppress(Exception):
            with config.provide_session() as driver:
                driver.execute_script(drop_table_sql)
                driver.commit()
        with contextlib.suppress(Exception):
            with config.provide_session() as driver:
                driver.execute_script(drop_smoke_sql)
                driver.commit()
        config.close_pool()


async def assert_async_extension_reconciliation_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async head upgrades run opt-in reconcilers before numbered revisions without writing ext_* ledger rows."""
    token, script_location, version_table, table = _migration_paths(case, "reconcile", tmp_path)
    smoke_table = f"{table}_s"
    numbered_table = f"{table}_n"
    create_smoke_sql, drop_smoke_sql = _table_ddl(case, smoke_table)
    _, drop_table_sql = _table_ddl(case, table)
    ext_dir = tmp_path / f"ext_{token}"
    ext_dir.mkdir(parents=True, exist_ok=True)
    (ext_dir / "0001_shipped.sql").write_text(
        f"-- name: migrate-0001-up\nCREATE TABLE {numbered_table} (id INTEGER);\n"
        f"-- name: migrate-0001-down\nDROP TABLE {numbered_table};\n",
        encoding="utf-8",
    )
    (ext_dir / "reconcile.py").write_text(
        "from tests.integration.adapters._shared.migration_behaviors import _driver_table_exists_async\n\n\n"
        "async def reconcile(context) -> None:\n"
        "    assert context.driver is not None\n"
        f"    if not await _driver_table_exists_async(context.driver, context.config, {smoke_table!r}):\n"
        f"        await context.driver.execute_script({create_smoke_sql!r})\n"
        f"    max_id = await context.driver.select_value('SELECT MAX(id) FROM {smoke_table}')\n"
        "    next_id = (int(max_id) if max_id is not None else 0) + 1\n"
        f"    await context.driver.execute_script(f\"INSERT INTO {smoke_table} (id, name) VALUES ({{next_id}}, 'run')\")\n",
        encoding="utf-8",
    )
    config = _build(make_config, script_location, version_table, token)
    config.add_extension_migrations("smoke_ext", ext_dir, migration_mode="reconcile")
    try:
        commands = AsyncMigrationCommands(config)
        await commands.init(script_location, package=True)
        _write_migration(
            script_location, "0001_create.py", _reconcile_ordered_table_migration(case, table, smoke_table)
        )

        await commands.upgrade(echo=False)
        await commands.upgrade(echo=False)

        assert await _table_exists_async(config, table)
        assert await _table_exists_async(config, smoke_table)
        assert not await _table_exists_async(config, numbered_table)
        async with config.provide_session() as driver:
            smoke_ids = [int(row["id"]) for row in await driver.select(f"SELECT id FROM {smoke_table} ORDER BY id")]
            copied_ids = [int(row["id"]) for row in await driver.select(f"SELECT id FROM {table} ORDER BY id")]
            versions = [
                str(row["version_num"])
                for row in await driver.select(f"SELECT version_num FROM {version_table} ORDER BY execution_sequence")
            ]
            ext_ledger_count = int(
                await driver.select_value(
                    f"SELECT COUNT(*) FROM {version_table} WHERE version_num LIKE 'ext_smoke_ext_%'"
                )
            )
        assert smoke_ids == [1, 2]
        assert copied_ids == [1]
        assert versions == ["0001"]
        assert ext_ledger_count == 0
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(drop_table_sql)
                await driver.commit()
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(drop_smoke_sql)
                await driver.commit()
        await config.close_pool()


def assert_sync_migration_config_helpers_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Sync DatabaseConfig migration helper methods cover init, up, down, current, create, stamp, and fix dry-run."""
    token, script_location, version_table, table = _migration_paths(case, "helpers", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        config.init_migrations()
        assert config.get_current_migration() in (None, "base")

        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        config.migrate_up()
        assert config.get_current_migration() == "0001"
        assert _table_exists_sync(config, table)

        config.migrate_down()
        assert not _table_exists_sync(config, table)

        config.stamp_migration("0001")
        assert config.get_current_migration() == "0001"
        assert not _table_exists_sync(config, table)

        config.create_migration("add helper table", file_type="py")
        generated = [f for f in Path(script_location).glob("*.py") if "add_helper_table" in f.name]
        assert len(generated) == 1

        timestamp_dir = tmp_path / f"fix_{token}"
        fix_config = _build(make_config, str(timestamp_dir), f"{version_table}_fix", f"{token}_fix")
        try:
            fix_config.init_migrations()
            ts_file = timestamp_dir / "20251030120000_timestamp_migration.py"
            ts_file.write_text(_create_table_migration(case, f"{table}_ts"))
            fix_config.fix_migrations(dry_run=True, yes=True)
            assert ts_file.exists()
            assert not (timestamp_dir / "0001_timestamp_migration.py").exists()
        finally:
            fix_config.close_pool()
    finally:
        config.close_pool()


def _find_migration_files(script_location: str, substring: str) -> list[Path]:
    return [f for f in Path(script_location).glob("*.py") if substring in f.name]


def _write_duplicate_pk_migration(script_location: str, schema: str) -> Path:
    migration_dir = Path(script_location)
    migration_dir.mkdir(parents=True, exist_ok=True)
    migration_file = migration_dir / "0001_duplicate.sql"
    migration_file.write_text(
        f"-- name: migrate-0001-up\n"
        f"CREATE TABLE {schema}.dup (id INTEGER PRIMARY KEY);\n"
        f"INSERT INTO {schema}.dup VALUES (1);\n"
        f"INSERT INTO {schema}.dup VALUES (1);\n\n"
        f"-- name: migrate-0001-down\n"
        f"DROP TABLE {schema}.dup;\n",
        encoding="utf-8",
    )
    return migration_file


def _write_timestamp_migration(timestamp_dir: Path, content: str) -> Path:
    ts_file = timestamp_dir / "20251030120000_timestamp_migration.py"
    ts_file.write_text(content, encoding="utf-8")
    return ts_file


def _path_exists(path: Path) -> bool:
    return path.exists()


async def assert_async_migration_config_helpers_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Async DatabaseConfig migration helper methods cover init, up, down, current, create, stamp, and fix dry-run."""
    token, script_location, version_table, table = _migration_paths(case, "helpers", tmp_path)
    config = _build(make_config, script_location, version_table, token)
    try:
        await config.init_migrations()
        assert await config.get_current_migration() in (None, "base")

        _write_migration(script_location, "0001_create.py", _create_table_migration(case, table))
        await config.migrate_up()
        assert await config.get_current_migration() == "0001"
        assert await _table_exists_async(config, table)

        await config.migrate_down()
        assert not await _table_exists_async(config, table)

        await config.stamp_migration("0001")
        assert await config.get_current_migration() == "0001"
        assert not await _table_exists_async(config, table)

        await config.create_migration("add helper table", file_type="py")
        generated = _find_migration_files(script_location, "add_helper_table")
        assert len(generated) == 1

        timestamp_dir = tmp_path / f"fix_{token}"
        fix_config = _build(make_config, str(timestamp_dir), f"{version_table}_fix", f"{token}_fix")
        try:
            await fix_config.init_migrations()
            ts_file = _write_timestamp_migration(timestamp_dir, _create_table_migration(case, f"{table}_ts"))
            await fix_config.fix_migrations(dry_run=True, yes=True)
            assert _path_exists(ts_file)
            assert not _path_exists(timestamp_dir / "0001_timestamp_migration.py")
        finally:
            await fix_config.close_pool()
    finally:
        await config.close_pool()


async def assert_async_migration_failed_constraint_restores_schema_contract(
    make_config: Any, case: MigrationCase, tmp_path: Path
) -> None:
    """A duplicate-key migration surfaces UniqueViolationError, rolls back DDL, and restores search_path."""
    if not case.supports_default_schema or case.schema_dialect != "postgres":
        pytest.skip(f"{case.adapter} does not run PostgreSQL search_path rollback contract")
    token, script_location, version_table, _table = _migration_paths(case, "failschema", tmp_path)
    schema = _schema_identifier(f"{case.adapter}_fail")
    migration_file = _write_duplicate_pk_migration(script_location, schema)
    config = _build_with_schema(make_config, script_location, version_table, token, default_schema=schema)
    try:
        async with config.provide_session() as driver:
            await driver.execute_script(_create_schema_sql(schema))
            await driver.commit()

        commands = AsyncMigrationCommands(config)
        migration = await commands.runner.load_migration(migration_file, "0001")
        async with config.provide_session() as driver:
            with pytest.raises(UniqueViolationError):
                await commands.runner.execute_upgrade(driver, migration, use_transaction=True)

        async with config.provide_session() as driver:
            assert await driver.select_value("SELECT current_setting('search_path')") == '"$user", public'
            assert not await _table_exists_in_schema_async(driver, schema, "dup")
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as driver:
                await driver.execute_script(_drop_schema_sql(schema))
                await driver.commit()
        await config.close_pool()


def _builtin_reconcile_extension_config(
    prefix: str, index_suffix: str
) -> "tuple[dict[str, Any], tuple[str, ...], str]":
    litestar_table = f"{prefix}_ls"
    events_table = f"{prefix}_ev"
    adk_session = f"{prefix}_as"
    adk_event = f"{prefix}_ae"
    adk_app_state = f"{prefix}_aa"
    adk_user_state = f"{prefix}_au"
    adk_meta = f"{prefix}_am"
    adk_memory = f"{prefix}_amem"
    ext: dict[str, Any] = {
        "litestar": {"migration_mode": "reconcile", "session_table": litestar_table},
        "events": {"migration_mode": "reconcile", "queue_table": events_table},
        "adk": {
            "migration_mode": "reconcile",
            "enable_memory": True,
            "session_table": adk_session,
            "events_table": adk_event,
            "app_state_table": adk_app_state,
            "user_state_table": adk_user_state,
            "metadata_table": adk_meta,
            "memory_table": adk_memory,
        },
    }
    tables = (adk_memory, adk_meta, adk_user_state, adk_app_state, adk_event, adk_session, events_table, litestar_table)
    dropped_index = f"idx_{adk_session}_{index_suffix}"
    return ext, tables, dropped_index


def assert_sync_builtin_extension_reconcile_contract(make_config: Any, case: MigrationCase, tmp_path: Path) -> None:
    """Built-in litestar, events, and adk reconcile mode converges tables and repairs dropped companion indexes."""
    if not case.supports_builtin_extension_reconcile:
        pytest.skip(f"{case.id} does not opt into built-in extension reconcile contract")
    prefix = f"{case.adapter[:4]}_rs_{uuid4().hex[:6]}"
    mig_table = f"{prefix}_mig"
    script_location = str(tmp_path / f"mig_{prefix}")
    ext, tables, dropped_index = _builtin_reconcile_extension_config(prefix, case.reconcile_dropped_index_suffix)
    adk_session = ext["adk"]["session_table"]
    config = make_config(
        script_location=script_location, version_table_name=mig_table, suffix=prefix, extension_config=ext
    )
    try:
        config.migrate_up()
        with config.provide_session() as driver:
            if case.reconcile_assert_empty_ledger:
                existing_tables = {row["table_name"].casefold() for row in driver.data_dictionary.get_tables(driver)}
                assert {name.casefold() for name in tables}.issubset(existing_tables)
                assert int(driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
            indexes = driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(indexes, adk_session, dropped_index) is True
            if case.reconcile_drop_index_uses_if_exists:
                driver.execute_script(f'DROP INDEX IF EXISTS "{dropped_index}"')
            else:
                driver.execute(f"DROP INDEX {dropped_index}")
            driver.commit()
            after_drop = driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(after_drop, adk_session, dropped_index) is False

        config.migrate_up()
        config.migrate_up()
        with config.provide_session() as driver:
            restored = driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(restored, adk_session, dropped_index) is True
            if case.reconcile_assert_empty_ledger:
                assert int(driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
    finally:
        with contextlib.suppress(Exception), config.provide_session() as cleanup:
            with contextlib.suppress(Exception):
                cleanup.rollback()
            for table in (*tables, mig_table):
                try:
                    if case.reconcile_drop_table_schema:
                        cleanup.execute_script(f'DROP TABLE IF EXISTS "{case.reconcile_drop_table_schema}"."{table}"')
                    else:
                        cleanup.execute(f"DROP TABLE {table}")
                    cleanup.commit()
                except Exception:
                    with contextlib.suppress(Exception):
                        cleanup.rollback()
        config.close_pool()


async def assert_async_builtin_extension_reconcile_contract(
    make_config: Any, case: MigrationCase, tmp_path: Path
) -> None:
    """Async built-in litestar, events, and adk reconcile mode converges tables and repairs dropped companion indexes."""
    if not case.supports_builtin_extension_reconcile:
        pytest.skip(f"{case.id} does not opt into built-in extension reconcile contract")
    prefix = f"{case.adapter[:4]}_ra_{uuid4().hex[:6]}"
    mig_table = f"{prefix}_mig"
    script_location = str(tmp_path / f"mig_{prefix}")
    ext, tables, dropped_index = _builtin_reconcile_extension_config(prefix, case.reconcile_dropped_index_suffix)
    adk_session = ext["adk"]["session_table"]
    config = make_config(
        script_location=script_location, version_table_name=mig_table, suffix=prefix, extension_config=ext
    )
    try:
        await config.migrate_up()
        async with config.provide_session() as driver:
            if case.reconcile_assert_empty_ledger:
                existing_tables = {
                    row["table_name"].casefold() for row in await driver.data_dictionary.get_tables(driver)
                }
                assert {name.casefold() for name in tables}.issubset(existing_tables)
                assert int(await driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
            indexes = await driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(indexes, adk_session, dropped_index) is True
            if case.reconcile_drop_index_uses_if_exists:
                await driver.execute_script(f'DROP INDEX IF EXISTS "{dropped_index}"')
            else:
                await driver.execute(f"DROP INDEX {dropped_index}")
            await driver.commit()
            after_drop = await driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(after_drop, adk_session, dropped_index) is False

        await config.migrate_up()
        await config.migrate_up()
        async with config.provide_session() as driver:
            restored = await driver.data_dictionary.get_indexes(driver, table=adk_session)
            assert metadata_has_index(restored, adk_session, dropped_index) is True
            if case.reconcile_assert_empty_ledger:
                assert int(await driver.select_value(f"SELECT COUNT(*) FROM {mig_table}")) == 0
    finally:
        with contextlib.suppress(Exception):
            async with config.provide_session() as cleanup:
                with contextlib.suppress(Exception):
                    await cleanup.rollback()
                for table in (*tables, mig_table):
                    try:
                        if case.reconcile_drop_table_schema:
                            await cleanup.execute_script(
                                f'DROP TABLE IF EXISTS "{case.reconcile_drop_table_schema}"."{table}"'
                            )
                        else:
                            await cleanup.execute(f"DROP TABLE {table}")
                        await cleanup.commit()
                    except Exception:
                        with contextlib.suppress(Exception):
                            await cleanup.rollback()
        await config.close_pool()
