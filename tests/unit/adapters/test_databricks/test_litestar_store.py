"""Databricks Litestar binary session store contracts."""

import datetime as dt
from collections.abc import Generator
from contextlib import contextmanager
from typing import Any
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.litestar import DatabricksStore
from sqlspec.utils.adapters import resolve_extension_store_class


def _store_config(
    monkeypatch: pytest.MonkeyPatch, extension_config: dict[str, Any] | None = None
) -> tuple[DatabricksConfig, MagicMock]:
    config = DatabricksConfig(
        connection_config={
            "server_hostname": "example.cloud.databricks.com",
            "http_path": "/sql/1.0/warehouses/test-warehouse",
            "access_token": "test-token-placeholder",
        },
        extension_config=extension_config or {},
    )
    driver = MagicMock()
    driver.execute.return_value.get_affected_count.return_value = 1
    driver.execute.return_value.rows_affected = 1
    driver.select_one_or_none.return_value = None
    driver.select.return_value = []

    @contextmanager
    def provide_session(self: DatabricksConfig, *args: Any, **kwargs: Any) -> Generator[Any, None, None]:
        yield driver

    monkeypatch.setattr(DatabricksConfig, "provide_session", provide_session)
    return config, driver


def test_litestar_store_resolution_and_delta_schema_targets(monkeypatch: pytest.MonkeyPatch) -> None:
    config, _ = _store_config(monkeypatch, {"litestar": {"session_table": "custom_sessions"}})
    assert (
        resolve_extension_store_class(
            config, extension="litestar", store_attr="litestar_store_class", store_suffix="Store"
        )
        is DatabricksStore
    )
    store = DatabricksStore(config)
    assert DatabricksStore.adapter_name == "databricks"
    assert store.get_companion_indexes() == []
    assert store.table_name == "custom_sessions"
    targets = store.get_schema_targets()
    assert len(targets) == 1
    assert targets[0].table_name == "custom_sessions"
    assert targets[0].create_statement == (
        "CREATE TABLE IF NOT EXISTS custom_sessions ("
        "session_id STRING NOT NULL PRIMARY KEY, data BINARY NOT NULL, expires_at TIMESTAMP)"
    )
    assert [drop.statement for drop in store.downgrade_drops()] == ["DROP TABLE IF EXISTS custom_sessions"]


@pytest.mark.parametrize(
    ("table_name", "expected_error"),
    [
        pytest.param("bad;drop", "Invalid table name", id="semicolon"),
        pytest.param("123_invalid", "Invalid table name", id="leading-digit"),
        pytest.param("", "Table name cannot be empty", id="empty"),
    ],
)
def test_litestar_store_rejects_invalid_table_name(
    monkeypatch: pytest.MonkeyPatch, table_name: str, expected_error: str
) -> None:
    config, _ = _store_config(monkeypatch, {"litestar": {"session_table": table_name}})
    with pytest.raises(ValueError, match=expected_error):
        DatabricksStore(config)


@pytest.mark.parametrize(
    ("settings", "creates_table", "inspects_columns"),
    [
        pytest.param({"create_schema": True}, True, True, id="create-enabled"),
        pytest.param({"create_schema": False}, False, True, id="create-disabled"),
        pytest.param({"manage_schema": False}, False, False, id="manage-disabled"),
    ],
)
async def test_litestar_create_table_honors_schema_lifecycle(
    monkeypatch: pytest.MonkeyPatch, settings: dict[str, bool], creates_table: bool, inspects_columns: bool
) -> None:
    config, driver = _store_config(monkeypatch, {"litestar": {"session_table": "custom_sessions", **settings}})
    driver.data_dictionary.get_tables.return_value = [{"table_name": "custom_sessions"}]
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "session_id", "data_type": "STRING", "is_nullable": "NO"},
        {"column_name": "data", "data_type": "BINARY", "is_nullable": "NO"},
        {"column_name": "expires_at", "data_type": "TIMESTAMP", "is_nullable": "YES"},
    ]

    await DatabricksStore(config).create_table()

    if creates_table:
        driver.execute_script.assert_called_once_with(
            "CREATE TABLE IF NOT EXISTS custom_sessions ("
            "session_id STRING NOT NULL PRIMARY KEY, data BINARY NOT NULL, expires_at TIMESTAMP)"
        )
    else:
        driver.execute_script.assert_not_called()
    assert driver.data_dictionary.get_columns.called is inspects_columns
    driver.execute.assert_not_called()


async def test_litestar_create_table_defers_missing_schema_when_creation_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config, driver = _store_config(monkeypatch, {"litestar": {"create_schema": False}})
    driver.data_dictionary.get_tables.return_value = []

    await DatabricksStore(config).create_table()

    driver.data_dictionary.get_tables.assert_called_once_with(driver)
    driver.data_dictionary.get_columns.assert_not_called()
    driver.execute_script.assert_not_called()
    driver.execute.assert_not_called()


@pytest.mark.parametrize(
    ("value", "expected_hex", "expires_in"),
    [
        pytest.param(b"\x00\xab\xff", "00abff", 120, id="bytes-with-ttl"),
        pytest.param("hi", "6869", None, id="str-permanent"),
    ],
)
async def test_litestar_set_uses_unhex_merge(
    monkeypatch: pytest.MonkeyPatch, value: str | bytes, expected_hex: str, expires_in: int | None
) -> None:
    config, driver = _store_config(monkeypatch)
    await DatabricksStore(config).set("sid-1", value, expires_in=expires_in)
    sql, parameters = driver.execute.call_args.args
    assert "MERGE INTO litestar_session t" in sql
    assert "USING (SELECT ? AS session_id, UNHEX(?) AS data, ? AS expires_at) s" in sql
    assert parameters[:2] == ("sid-1", expected_hex)
    if expires_in is None:
        assert parameters[2] is None
    else:
        assert 118 <= (parameters[2] - dt.datetime.now(dt.UTC)).total_seconds() <= 120
    driver.commit.assert_called_once_with()


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        pytest.param(b"hi", b"hi", id="bytes"),
        pytest.param(bytearray(b"hi"), b"hi", id="bytearray"),
        pytest.param(memoryview(b"hi"), b"hi", id="memoryview"),
        pytest.param("6869", b"hi", id="hex-str"),
        pytest.param(None, None, id="none"),
    ],
)
async def test_litestar_get_decodes_binary_and_preserves_permanent_session(
    monkeypatch: pytest.MonkeyPatch, raw: object, expected: bytes | None
) -> None:
    config, driver = _store_config(monkeypatch)
    driver.select_one_or_none.return_value = {"data": raw, "expires_at": None}
    assert await DatabricksStore(config).get("sid", renew_for=60) == expected
    select_sql = driver.select_one_or_none.call_args.args[0]
    assert "SELECT data AS `data`, expires_at AS `expires_at` FROM litestar_session" in select_sql
    assert '"' not in select_sql
    driver.execute.assert_not_called()


@pytest.mark.parametrize(
    ("renew_for", "expect_renew"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero"),
        pytest.param(-1, False, id="negative"),
        pytest.param(dt.timedelta(0), False, id="zero-timedelta"),
        pytest.param(dt.timedelta(milliseconds=500), True, id="subsecond-timedelta"),
        pytest.param(30, True, id="positive-int"),
    ],
)
async def test_litestar_get_renews_only_for_positive_duration(
    monkeypatch: pytest.MonkeyPatch, renew_for: int | dt.timedelta | None, expect_renew: bool
) -> None:
    config, driver = _store_config(monkeypatch)
    driver.select_one_or_none.return_value = {
        "data": b"payload",
        "expires_at": dt.datetime.now(dt.UTC) + dt.timedelta(seconds=60),
    }

    assert await DatabricksStore(config).get("sid", renew_for=renew_for) == b"payload"

    if expect_renew:
        driver.execute.assert_called_once()
        sql, parameters = driver.execute.call_args.args
        assert sql == "UPDATE litestar_session SET expires_at = ? WHERE session_id = ?"
        assert parameters[1] == "sid"
        assert parameters[0] > dt.datetime.now(dt.UTC) - dt.timedelta(seconds=2)
        driver.commit.assert_called_once_with()
    else:
        driver.execute.assert_not_called()
        driver.commit.assert_not_called()


async def test_litestar_ttl_missing_permanent_expired_and_future(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksStore(config)
    assert await store.get("missing") is None
    assert await store.exists("missing") is False
    assert await store.expires_in("missing") is None
    expires_sql = driver.select_one_or_none.call_args.args[0]
    assert "SELECT expires_at AS `expires_at` FROM litestar_session WHERE session_id = ?" == expires_sql
    assert '"' not in expires_sql

    driver.select_one_or_none.return_value = {"expires_at": None}
    assert await store.expires_in("permanent") is None

    driver.select_one_or_none.return_value = {"expires_at": dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5)}
    assert await store.expires_in("expired") == 0

    future_aware = (dt.datetime.now(dt.UTC) + dt.timedelta(seconds=90)).isoformat()
    driver.select_one_or_none.return_value = {"expires_at": future_aware}
    assert await store.exists("active") is True
    assert await store.expires_in("active") in {89, 90}

    future_naive = (dt.datetime.now(dt.UTC) + dt.timedelta(seconds=90)).replace(tzinfo=None).isoformat()
    driver.select_one_or_none.return_value = {"expires_at": future_naive}
    assert await store.expires_in("active-naive") in {89, 90}


async def test_litestar_delete_operations_commit_and_count(monkeypatch: pytest.MonkeyPatch) -> None:
    config, driver = _store_config(monkeypatch)
    store = DatabricksStore(config)
    await store.delete("sid")
    driver.execute.assert_called_with("DELETE FROM litestar_session WHERE session_id = ?", ("sid",))
    await store.delete_all()
    driver.execute.assert_called_with("DELETE FROM litestar_session")
    driver.execute.return_value.get_affected_count.return_value = 3
    assert await store.delete_expired() == 3
    driver.execute.assert_called_with("DELETE FROM litestar_session WHERE expires_at <= CURRENT_TIMESTAMP()")
    driver.execute.return_value.get_affected_count.return_value = -1
    assert await store.delete_expired() == 0
    assert driver.commit.call_count == 4
