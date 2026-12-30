"""aiomysql LOAD DATA LOCAL INFILE bulk-load helpers and config gate."""

import threading
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from sqlspec.adapters.aiomysql import driver as aiomysql_driver_module
from sqlspec.adapters.aiomysql.config import AiomysqlConfig
from sqlspec.adapters.aiomysql.core import build_load_data_statement, encode_records_for_local_infile
from sqlspec.adapters.aiomysql.driver import AiomysqlDriver
from sqlspec.exceptions import ImproperConfigurationError


def test_encode_records_handles_none_bool_and_escapes() -> None:
    records = [("hi", None, True, "x\ty"), ("a\\b", 42, False, "line\nbreak")]
    payload = encode_records_for_local_infile(records)
    assert payload == b"hi\t\\N\t1\tx\\ty\na\\\\b\t42\t0\tline\\nbreak\n"


def test_encode_records_escapes_carriage_return() -> None:
    assert encode_records_for_local_infile([("a\rb",)]) == b"a\\rb\n"


def test_build_load_data_statement_binds_the_filename() -> None:
    statement = build_load_data_statement("orders", ["id", "name"])
    assert statement == (
        "LOAD DATA LOCAL INFILE %s INTO TABLE `orders` "
        "CHARACTER SET utf8mb4 FIELDS TERMINATED BY '\\t' ESCAPED BY '\\\\' "
        "LINES TERMINATED BY '\\n' (`id`, `name`)"
    )


def test_config_gate_raises_when_local_infile_disabled() -> None:
    with pytest.raises(ImproperConfigurationError):
        AiomysqlConfig(driver_features={"enable_local_infile_bulk_load": True})


def test_config_gate_allows_when_local_infile_set() -> None:
    config = AiomysqlConfig(connection_config={"local_infile": True})
    assert config.driver_features["enable_local_infile_bulk_load"] is True


def test_build_load_data_statement_never_embeds_a_path() -> None:
    """The statement carries a placeholder, so no path text can be escaped or injected."""
    assert "LOAD DATA LOCAL INFILE %s INTO TABLE" in build_load_data_statement("orders", ["id"])


async def test_aiomysql_load_from_arrow_encodes_local_infile_off_event_loop(monkeypatch: pytest.MonkeyPatch) -> None:
    """load_from_arrow encodes LOCAL INFILE records on a worker thread."""
    pa = pytest.importorskip("pyarrow")
    loop_thread = threading.get_ident()
    seen_threads: list[int] = []

    def _spy_encode(records: list[tuple[Any, ...]]) -> bytes:
        seen_threads.append(threading.get_ident())
        return encode_records_for_local_infile(records)

    monkeypatch.setattr(aiomysql_driver_module, "encode_records_for_local_infile", _spy_encode)
    cursor = AsyncMock()
    cursor.execute = AsyncMock()
    cursor.close = AsyncMock()
    conn = AsyncMock()
    conn.cursor = AsyncMock(return_value=cursor)
    driver = AiomysqlDriver(
        cast("Any", conn),
        driver_features={"enable_local_infile_bulk_load": True, "storage_capabilities": {"arrow_import_enabled": True}},
    )

    await driver.load_from_arrow("orders", pa.table({"id": [1, 2], "name": ["a", "b"]}))

    assert seen_threads
    assert all(tid != loop_thread for tid in seen_threads)
    cursor.execute.assert_awaited_once()
