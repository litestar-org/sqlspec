"""IBM Db2-owned dialect contract helpers and hook registrations."""

from typing import Any

from tests.integration.adapters._shared.behaviors._helpers import (
    register_async_table_dropper,
    register_sync_table_dropper,
)

_DB2_TABLE_EXISTS_SQL = "SELECT COUNT(*) FROM SYSCAT.TABLES WHERE TABSCHEMA = CURRENT SCHEMA AND TABNAME = ?"


def _drop_db2_table_sync(driver: Any, table: str) -> None:
    """Drop an unquoted Db2 table in the current schema when the catalog lists it."""
    if driver.select_value(_DB2_TABLE_EXISTS_SQL, (table.upper(),)):
        driver.execute_script(f"DROP TABLE {table}")


async def _drop_db2_table_async(driver: Any, table: str) -> None:
    """Async mirror of _drop_db2_table_sync."""
    if await driver.select_value(_DB2_TABLE_EXISTS_SQL, (table.upper(),)):
        await driver.execute_script(f"DROP TABLE {table}")


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register Db2-owned dialect hooks once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_sync_table_dropper("db2", _drop_db2_table_sync)
    register_async_table_dropper("db2", _drop_db2_table_async)


__all__ = ("register_contract_helpers",)
