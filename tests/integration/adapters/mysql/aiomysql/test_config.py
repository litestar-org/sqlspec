"""Integration tests for aiomysql configuration."""

import pytest
from pytest_databases.docker.mysql import MySQLService

from sqlspec.adapters.aiomysql import AiomysqlConfig, AiomysqlDriver
from sqlspec.exceptions import SQLSpecError

pytestmark = pytest.mark.mysql


async def test_aiomysql_config_provide_session(mysql_service: MySQLService) -> None:
    """Test aiomysql config provide_session context manager."""
    connection_config = {
        "host": mysql_service.host,
        "port": mysql_service.port,
        "user": mysql_service.user,
        "password": mysql_service.password,
        "db": mysql_service.db,
    }
    config = AiomysqlConfig(connection_config=connection_config)

    try:
        async with config.provide_session() as session:
            assert isinstance(session, AiomysqlDriver)
            assert session.statement_config is not None
            assert session.statement_config.parameter_config is not None
    finally:
        await config.close_pool()


async def test_aiomysql_multi_statement_disabled_by_default(mysql_service: MySQLService) -> None:
    """Default AiomysqlConfig rejects stacked SQL via COM_SET_OPTION across checkouts while allowing execute_script."""
    config = AiomysqlConfig(
        connection_config={
            "host": mysql_service.host,
            "port": mysql_service.port,
            "user": mysql_service.user,
            "password": mysql_service.password,
            "db": mysql_service.db,
            "minsize": 1,
            "maxsize": 1,
        }
    )
    try:
        async with config.provide_session() as session:
            with pytest.raises(SQLSpecError):
                await session.execute("SELECT 1; SELECT 2")
            script_result = await session.execute_script("SELECT 1; SELECT 2")
            assert script_result is not None
        async with config.provide_session() as session:
            with pytest.raises(SQLSpecError):
                await session.execute("SELECT 1; SELECT 2")
            assert await session.select_value("SELECT 42") == 42
    finally:
        await config.close_pool()
