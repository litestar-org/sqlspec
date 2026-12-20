"""Connection pooling, connection hooks, connection instances, and connect-time settings behaviors."""

import contextlib

import pytest

from sqlspec.exceptions import ConnectionTimeoutError
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncConfigFactory,
    SyncConfigFactory,
    get_async_connect_time_settings_verifier,
    get_sync_connect_time_settings_verifier,
)


def assert_sync_connect_time_settings_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert a fresh sync connection receives its family-registered connect-time settings profile."""
    verifier = get_sync_connect_time_settings_verifier(case.id)
    assert verifier is not None, f"No sync connect-time settings verifier registered for {case.id}"
    verifier(make_config, case)


async def assert_async_connect_time_settings_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Assert a fresh async connection receives its family-registered connect-time settings profile."""
    verifier = get_async_connect_time_settings_verifier(case.id)
    assert verifier is not None, f"No async connect-time settings verifier registered for {case.id}"
    await verifier(make_config, case)


def _pool_contract_table(case: DriverCase) -> str:
    return f"pool_contract_{case.adapter}_{case.mode}"


def _connection_probe_sql(case: DriverCase) -> str:
    """Scalar query that acquires a native connection for lifecycle contracts."""
    if case.dialect == "oracle":
        return "SELECT 1 FROM DUAL"
    if case.dialect == "db2":
        return "SELECT 1 FROM SYSIBM.SYSDUMMY1"
    return "SELECT 1"


def assert_sync_connection_hook_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert the on_connection_create driver-feature hook fires and propagates errors for sync connections."""
    hook_calls = 0

    def hook(connection: object, *_args: object) -> None:
        nonlocal hook_calls
        hook_calls += 1

    config = make_config(driver_features={"on_connection_create": hook})
    try:
        with config.provide_session() as session:
            session.execute(_connection_probe_sql(case))
        assert hook_calls >= 1, f"{case.adapter} on_connection_create hook should fire at least once"
    finally:
        config.close_pool()

    def failing_hook(connection: object, *_args: object) -> None:
        msg = "hook boom"
        raise RuntimeError(msg)

    is_background_pool = case.adapter in {"psycopg", "cockroach_psycopg"}
    failing_config = (
        make_config(
            driver_features={"on_connection_create": failing_hook},
            connection_overrides={"timeout": 1.0, "reconnect_timeout": 1.0},
        )
        if is_background_pool
        else make_config(driver_features={"on_connection_create": failing_hook})
    )
    try:
        if is_background_pool:
            with pytest.raises((RuntimeError, ConnectionTimeoutError)), failing_config.provide_session() as session:
                session.execute(_connection_probe_sql(case))
        else:
            with pytest.raises(RuntimeError, match="hook boom"), failing_config.provide_session() as session:
                session.execute(_connection_probe_sql(case))
    finally:
        with contextlib.suppress(Exception):
            failing_config.close_pool()


async def assert_async_connection_hook_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Assert the on_connection_create driver-feature hook fires and propagates errors for async connections."""
    hook_calls = 0

    async def hook(connection: object, *_args: object) -> None:
        nonlocal hook_calls
        hook_calls += 1

    config = make_config(driver_features={"on_connection_create": hook})
    try:
        async with config.provide_session() as session:
            await session.execute(_connection_probe_sql(case))
        assert hook_calls >= 1, f"{case.adapter} on_connection_create hook should fire at least once"
    finally:
        await config.close_pool()

    async def failing_hook(connection: object, *_args: object) -> None:
        msg = "hook boom"
        raise RuntimeError(msg)

    is_background_pool = case.adapter in {"psycopg", "cockroach_psycopg"}
    failing_config = (
        make_config(
            driver_features={"on_connection_create": failing_hook},
            connection_overrides={"timeout": 1.0, "reconnect_timeout": 1.0},
        )
        if is_background_pool
        else make_config(driver_features={"on_connection_create": failing_hook})
    )
    try:
        if is_background_pool:
            with pytest.raises((RuntimeError, ConnectionTimeoutError)):
                async with failing_config.provide_session() as session:
                    await session.execute(_connection_probe_sql(case))
        else:
            with pytest.raises(RuntimeError, match="hook boom"):
                async with failing_config.provide_session() as session:
                    await session.execute(_connection_probe_sql(case))
    finally:
        with contextlib.suppress(Exception):
            await failing_config.close_pool()


def assert_sync_pooling_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert sync pooled configs share data across sessions drawn from the same pool."""
    config = make_config(pooled=True)
    table = _pool_contract_table(case)
    try:
        with config.provide_session() as session:
            session.execute_script(case.table.pooling_create_sql.format(table=table))
            session.execute(f"INSERT INTO {table} (id, value) VALUES (1, 'shared')")
            session.commit()
        with config.provide_session() as session:
            assert session.select_value(f"SELECT value FROM {table} WHERE id = 1") == "shared"
            session.execute_script(f"DROP TABLE {table}")
            session.commit()
    finally:
        config.close_pool()


async def assert_async_pooling_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Assert async pooled configs share data across sessions drawn from the same pool."""
    config = make_config(pooled=True)
    table = _pool_contract_table(case)
    try:
        async with config.provide_session() as session:
            await session.execute_script(case.table.pooling_create_sql.format(table=table))
            await session.execute(f"INSERT INTO {table} (id, value) VALUES (1, 'shared')")
            await session.commit()
        async with config.provide_session() as session:
            assert await session.select_value(f"SELECT value FROM {table} WHERE id = 1") == "shared"
            await session.execute_script(f"DROP TABLE {table}")
            await session.commit()
    finally:
        await config.close_pool()


def assert_sync_connection_instance_contract(make_config: SyncConfigFactory, case: DriverCase) -> None:
    """Assert an injected connection_instance pool is honored end-to-end; None builds a fresh pool."""
    source = make_config(pooled=True)
    injected_pool = source.provide_pool()
    table = _pool_contract_table(case)
    try:
        config = make_config(pooled=True, connection_instance=injected_pool)
        assert config.connection_instance is injected_pool
        assert config.provide_pool() is injected_pool
        with config.provide_session() as session:
            session.execute_script(case.table.pooling_create_sql.format(table=table))
            session.execute(f"INSERT INTO {table} (id, value) VALUES (1, 'injected')")
            session.commit()
        with config.provide_session() as session:
            assert session.select_value(f"SELECT value FROM {table} WHERE id = 1") == "injected"
            session.execute_script(f"DROP TABLE {table}")
            session.commit()
    finally:
        source.close_pool()

    fresh = make_config(pooled=True, connection_instance=None)
    fresh_instance = fresh.connection_instance
    assert fresh_instance is None
    try:
        assert fresh.provide_pool() is not None
        with fresh.provide_session() as session:
            assert session.select_value(_connection_probe_sql(case)) == 1
    finally:
        fresh.close_pool()


async def assert_async_connection_instance_contract(make_config: AsyncConfigFactory, case: DriverCase) -> None:
    """Assert an injected connection_instance pool is honored end-to-end; None builds a fresh pool."""
    source = make_config(pooled=True)
    injected_pool = await source.provide_pool()
    table = _pool_contract_table(case)
    try:
        config = make_config(pooled=True, connection_instance=injected_pool)
        assert config.connection_instance is injected_pool
        assert await config.provide_pool() is injected_pool
        async with config.provide_session() as session:
            await session.execute_script(case.table.pooling_create_sql.format(table=table))
            await session.execute(f"INSERT INTO {table} (id, value) VALUES (1, 'injected')")
            await session.commit()
        async with config.provide_session() as session:
            assert await session.select_value(f"SELECT value FROM {table} WHERE id = 1") == "injected"
            await session.execute_script(f"DROP TABLE {table}")
            await session.commit()
    finally:
        await source.close_pool()

    fresh = make_config(pooled=True, connection_instance=None)
    fresh_instance = fresh.connection_instance
    assert fresh_instance is None
    try:
        assert await fresh.provide_pool() is not None
        async with fresh.provide_session() as session:
            assert await session.select_value(_connection_probe_sql(case)) == 1
    finally:
        await fresh.close_pool()


__all__ = (
    "assert_async_connect_time_settings_contract",
    "assert_async_connection_hook_contract",
    "assert_async_connection_instance_contract",
    "assert_async_pooling_contract",
    "assert_sync_connect_time_settings_contract",
    "assert_sync_connection_hook_contract",
    "assert_sync_connection_instance_contract",
    "assert_sync_pooling_contract",
)
