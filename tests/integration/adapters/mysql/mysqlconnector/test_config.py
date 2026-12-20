"""Integration tests for MysqlConnector configuration."""

import pytest
from pytest_databases.docker.mysql import MySQLService

from sqlspec.adapters.mysqlconnector import MysqlConnectorAsyncConfig

pytestmark = [pytest.mark.mysql, pytest.mark.mysql_connector]


async def test_mysqlconnector_async_config_provide_session(mysql_service: MySQLService) -> None:
    """Test MysqlConnector async config provide_session context manager."""
    connection_config = {
        "host": mysql_service.host,
        "port": mysql_service.port,
        "user": mysql_service.user,
        "password": mysql_service.password,
        "database": mysql_service.db,
        "use_pure": True,
    }
    config = MysqlConnectorAsyncConfig(connection_config=connection_config)

    try:
        async with config.provide_session() as session:
            assert session.statement_config is not None
            assert session.statement_config.parameter_config is not None
    finally:
        await config.close_pool()
