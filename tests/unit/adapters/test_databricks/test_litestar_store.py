"""Databricks Litestar binary session store contracts."""

import datetime as dt
from collections.abc import Callable, Generator
from contextlib import contextmanager
from typing import Any, cast

import pytest

from sqlspec.adapters.databricks.config import DatabricksConfig
from sqlspec.adapters.databricks.litestar import DatabricksStore
from sqlspec.utils.adapters import resolve_extension_store_class
from tests.unit.adapters.test_databricks.conftest import DatabricksConnectionFake, DatabricksCursorFake


class _StoreCursorFake(DatabricksCursorFake):
    """Recording cursor fake supporting scripted responses and auto-derived descriptions."""

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> "_StoreCursorFake":
        super().execute(sql, parameters, **kwargs)
        conn = cast("_StoreConnectionFake", self.connection)
        if conn.handler is not None:
            outcome = conn.handler(sql, parameters)
            if outcome is not None:
                self._apply_outcome(outcome)
                return self
        for idx, (predicate, outcome) in enumerate(conn.queued_outcomes):
            if predicate(sql, parameters):
                conn.queued_outcomes.pop(idx)
                self._apply_outcome(outcome)
                return self
        if self.description is None and self.rows and isinstance(self.rows[0], dict):
            self.description = [(key, "STRING", None, None, None, None, True) for key in self.rows[0]]
        return self

    def _apply_outcome(self, outcome: Any) -> None:
        if isinstance(outcome, BaseException):
            raise outcome
        if isinstance(outcome, int):
            self.description = None
            self.rows = []
            self.rowcount = outcome
            return
        rows = list(outcome.get("rows", []))
        desc = outcome.get("description")
        if desc is None and rows and isinstance(rows[0], dict):
            desc = [(key, "STRING", None, None, None, None, True) for key in rows[0]]
        self.description = desc
        self.rows = rows
        self.rowcount = outcome.get("rowcount", len(rows))


class _StoreConnectionFake(DatabricksConnectionFake):
    """Recording connection fake with sequential outcome queue and optional dynamic handler."""

    def __init__(self, *, ignore_transactions: bool = False) -> None:
        super().__init__(ignore_transactions=ignore_transactions)
        self.handler: Callable[[str, Any], Any] | None = None
        self.queued_outcomes: list[tuple[Callable[[str, Any], bool], Any]] = []

    def cursor(self) -> _StoreCursorFake:
        cursor = _StoreCursorFake(self)
        self.cursors.append(cursor)
        return cursor

    def queue(self, predicate: Callable[[str, Any], bool], outcome: Any) -> None:
        self.queued_outcomes.append((predicate, outcome))


class _RecordingPoolFake:
    """Minimal pool fake exposing get_connection() for DatabricksConfig."""

    def __init__(self, connection: _StoreConnectionFake) -> None:
        self.connection = connection

    @contextmanager
    def get_connection(self) -> Generator[_StoreConnectionFake, None, None]:
        yield self.connection

    def close(self) -> None:
        self.connection.close()


def _store_config(
    extension_config: dict[str, Any] | None = None, *, paramstyle: str | None = None
) -> tuple[DatabricksConfig, _StoreConnectionFake]:
    conn = _StoreConnectionFake(ignore_transactions=False)
    connection_config: dict[str, Any] = {
        "server_hostname": "example.cloud.databricks.com",
        "http_path": "/sql/1.0/warehouses/test-warehouse",
        "access_token": "test-token-placeholder",
    }
    if paramstyle is not None:
        connection_config["paramstyle"] = paramstyle
    config = DatabricksConfig(
        connection_config=connection_config,
        connection_instance=cast("Any", _RecordingPoolFake(conn)),
        extension_config=extension_config or {},
    )
    return config, conn


def test_litestar_store_resolution_and_delta_schema_targets() -> None:
    config, _ = _store_config({"litestar": {"session_table": "custom_sessions"}})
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
def test_litestar_store_rejects_invalid_table_name(table_name: str, expected_error: str) -> None:
    config, _ = _store_config({"litestar": {"session_table": table_name}})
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
    settings: dict[str, bool], creates_table: bool, inspects_columns: bool
) -> None:
    config, conn = _store_config({"litestar": {"session_table": "custom_sessions", **settings}})

    def _catalog_handler(sql: str, _params: Any) -> Any:
        if sql.lstrip().startswith("SELECT current_catalog()"):
            return {"rows": [{"catalog_name": "main", "schema_name": "default"}]}
        if "system.information_schema.tables" in sql.lower():
            return {"rows": [{"table_name": "custom_sessions"}]}
        if "system.information_schema.columns" in sql.lower():
            return {
                "rows": [
                    {"column_name": "session_id", "data_type": "STRING", "is_nullable": "NO"},
                    {"column_name": "data", "data_type": "BINARY", "is_nullable": "NO"},
                    {"column_name": "expires_at", "data_type": "TIMESTAMP", "is_nullable": "YES"},
                ]
            }
        return None

    conn.handler = _catalog_handler

    await DatabricksStore(config).create_table()

    create_calls = [sql for sql, _, _ in conn.calls if sql.startswith("CREATE TABLE IF NOT EXISTS")]
    column_queries = [sql for sql, _, _ in conn.calls if "system.information_schema.columns" in sql.lower()]
    if creates_table:
        assert create_calls == [
            (
                "CREATE TABLE IF NOT EXISTS custom_sessions ("
                "session_id STRING NOT NULL PRIMARY KEY, data BINARY NOT NULL, expires_at TIMESTAMP)"
            )
        ]
    else:
        assert create_calls == []
    assert bool(column_queries) is inspects_columns
    assert all(not sql.startswith("ALTER TABLE") for sql, _, _ in conn.calls)


async def test_litestar_create_table_defers_missing_schema_when_creation_disabled() -> None:
    config, conn = _store_config({"litestar": {"create_schema": False}})

    def _missing_table_handler(sql: str, _params: Any) -> Any:
        if sql.lstrip().startswith("SELECT current_catalog()"):
            return {"rows": [{"catalog_name": "main", "schema_name": "default"}]}
        if "system.information_schema.tables" in sql.lower():
            return {"rows": []}
        return None

    conn.handler = _missing_table_handler

    await DatabricksStore(config).create_table()

    assert any("system.information_schema.tables" in sql.lower() for sql, _, _ in conn.calls)
    assert all("system.information_schema.columns" not in sql.lower() for sql, _, _ in conn.calls)
    assert all(not sql.startswith("CREATE TABLE") for sql, _, _ in conn.calls)


@pytest.mark.parametrize(
    ("value", "expected_hex", "expires_in"),
    [
        pytest.param(b"\x00\xab\xff", "00abff", 120, id="bytes-with-ttl"),
        pytest.param("hi", "6869", None, id="str-permanent"),
    ],
)
async def test_litestar_set_uses_unhex_merge(value: str | bytes, expected_hex: str, expires_in: int | None) -> None:
    config, conn = _store_config()
    await DatabricksStore(config).set("sid-1", value, expires_in=expires_in)
    sql, parameters, _ = conn.calls[-1]
    assert "MERGE INTO litestar_session t" in sql
    assert "USING (SELECT ? AS session_id, UNHEX(?) AS data, ? AS expires_at) s" in sql
    assert list(parameters[:2]) == ["sid-1", expected_hex]
    if expires_in is None:
        assert parameters[2] is None
    else:
        assert 118 <= (parameters[2] - dt.datetime.now(dt.UTC)).total_seconds() <= 120
    assert conn.commits == 1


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
async def test_litestar_get_decodes_binary_and_preserves_permanent_session(raw: object, expected: bytes | None) -> None:
    config, conn = _store_config()
    conn.queue(lambda sql, _params: "FROM litestar_session" in sql, {"rows": [{"data": raw, "expires_at": None}]})
    assert await DatabricksStore(config).get("sid", renew_for=60) == expected
    assert len(conn.calls) == 1
    select_sql = conn.calls[0][0]
    assert "SELECT data AS `data`, expires_at AS `expires_at` FROM litestar_session" in select_sql
    assert '"' not in select_sql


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
    renew_for: int | dt.timedelta | None, expect_renew: bool
) -> None:
    config, conn = _store_config()
    conn.queue(
        lambda sql, _params: "FROM litestar_session" in sql,
        {"rows": [{"data": b"payload", "expires_at": dt.datetime.now(dt.UTC) + dt.timedelta(seconds=60)}]},
    )

    assert await DatabricksStore(config).get("sid", renew_for=renew_for) == b"payload"

    update_calls = [call for call in conn.calls if call[0].startswith("UPDATE ")]
    if expect_renew:
        assert len(update_calls) == 1
        sql, parameters, _ = update_calls[0]
        assert sql == "UPDATE litestar_session SET expires_at = ? WHERE session_id = ?"
        assert parameters[1] == "sid"
        assert parameters[0] > dt.datetime.now(dt.UTC) - dt.timedelta(seconds=2)
        assert conn.commits == 1
    else:
        assert update_calls == []
        assert conn.commits == 0


async def test_litestar_ttl_missing_permanent_expired_and_future() -> None:
    config, conn = _store_config()
    store = DatabricksStore(config)
    assert await store.get("missing") is None
    assert await store.exists("missing") is False
    assert await store.expires_in("missing") is None
    expires_sql = conn.calls[-1][0]
    assert expires_sql == "SELECT expires_at AS `expires_at` FROM litestar_session WHERE session_id = ?"
    assert '"' not in expires_sql

    conn.queue(lambda sql, _params: "FROM litestar_session" in sql, {"rows": [{"expires_at": None}]})
    assert await store.expires_in("permanent") is None

    conn.queue(
        lambda sql, _params: "FROM litestar_session" in sql,
        {"rows": [{"expires_at": dt.datetime.now(dt.UTC) - dt.timedelta(seconds=5)}]},
    )
    assert await store.expires_in("expired") == 0

    future_aware = (dt.datetime.now(dt.UTC) + dt.timedelta(seconds=90)).isoformat()
    conn.queue(lambda sql, _params: "FROM litestar_session" in sql, {"rows": [{"expires_at": future_aware}]})
    assert await store.exists("active") is True
    conn.queue(lambda sql, _params: "FROM litestar_session" in sql, {"rows": [{"expires_at": future_aware}]})
    assert await store.expires_in("active") in {89, 90}

    future_naive = (dt.datetime.now(dt.UTC) + dt.timedelta(seconds=90)).replace(tzinfo=None).isoformat()
    conn.queue(lambda sql, _params: "FROM litestar_session" in sql, {"rows": [{"expires_at": future_naive}]})
    assert await store.expires_in("active-naive") in {89, 90}


async def test_litestar_delete_operations_commit_and_count() -> None:
    config, conn = _store_config()
    store = DatabricksStore(config)
    await store.delete("sid")
    assert conn.calls[-1][0] == "DELETE FROM litestar_session WHERE session_id = ?"
    assert list(conn.calls[-1][1]) == ["sid"]

    await store.delete_all()
    assert conn.calls[-1][0] == "DELETE FROM litestar_session"

    conn.queue(lambda sql, _params: "expires_at <= CURRENT_TIMESTAMP()" in sql, 3)
    assert await store.delete_expired() == 3
    assert conn.calls[-1][0] == "DELETE FROM litestar_session WHERE expires_at <= CURRENT_TIMESTAMP()"

    conn.queue(lambda sql, _params: "expires_at <= CURRENT_TIMESTAMP()" in sql, -1)
    assert await store.delete_expired() == 0
    assert conn.commits == 4


async def test_litestar_store_compiles_qmark_sql_to_named_params_through_driver() -> None:
    config, conn = _store_config(paramstyle="named")
    store = DatabricksStore(config)
    await store.set("sid-1", b"hi", expires_in=60)
    merge_sql, merge_params, _ = conn.calls[-1]
    assert "?" not in merge_sql
    assert ":param_0" in merge_sql
    assert isinstance(merge_params, dict)
    assert merge_params["param_0"] == "sid-1"
    assert merge_params["param_1"] == "6869"

    await store.delete("sid-1")
    delete_sql, delete_params, _ = conn.calls[-1]
    assert "?" not in delete_sql
    assert ":param_0" in delete_sql
    assert delete_params == {"param_0": "sid-1"}
