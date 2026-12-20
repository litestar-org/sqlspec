"""Unit tests for mysql-connector Litestar session store specifics."""

from unittest.mock import MagicMock

from sqlspec.adapters.mysqlconnector.litestar import MysqlConnectorSyncStore


def _mock_config(litestar_config: dict[str, object] | None = None) -> MagicMock:
    config = MagicMock()
    config.extension_config = {"litestar": litestar_config or {}}
    return config


def test_mysqlconnector_sync_create_table_does_not_commit() -> None:
    """Sync _create_table does not call driver.commit() after execute_script."""
    driver = MagicMock()
    session = MagicMock()
    session.__enter__ = MagicMock(return_value=driver)
    session.__exit__ = MagicMock(return_value=None)
    config = _mock_config()
    config.provide_session = lambda *_a, **_k: session

    store = MysqlConnectorSyncStore(config)
    store._create_table()

    assert driver.execute_script.called
    assert not driver.commit.called
