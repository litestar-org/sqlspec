"""Spanner load_from_arrow mutations transport (insert_or_update)."""

from typing import Any, cast

import pyarrow as pa
import pytest

import sqlspec.adapters.spanner.driver as spanner_driver
from sqlspec.adapters.spanner.config import SpannerSyncConfig
from sqlspec.adapters.spanner.driver import SpannerSyncDriver


class _FakeTransaction:
    def __init__(self) -> None:
        self.insert_or_update_calls: list[tuple[str, list[str], list[list[Any]]]] = []
        self.execute_update_calls: list[str] = []
        self.committed = None

    def insert_or_update(self, table: str, columns: Any, values: Any) -> None:
        self.insert_or_update_calls.append((table, list(columns), [list(v) for v in values]))

    def execute_update(self, sql: str, params: Any = None, param_types: Any = None, **kwargs: Any) -> int:
        self.execute_update_calls.append(sql)
        return 0


@pytest.fixture
def mutations_driver(monkeypatch: pytest.MonkeyPatch) -> SpannerSyncDriver:
    monkeypatch.setattr(spanner_driver, "SpannerTransaction", _FakeTransaction)
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    return SpannerSyncDriver(cast("Any", _FakeTransaction()), driver_features=config.driver_features)


def test_load_from_arrow_uses_single_insert_or_update(mutations_driver: SpannerSyncDriver) -> None:
    txn = cast("_FakeTransaction", mutations_driver.connection)
    arrow_table = pa.table({"id": list(range(50)), "name": [f"n{i}" for i in range(50)]})

    result = mutations_driver.load_from_arrow("users", arrow_table)

    assert result.telemetry["rows_processed"] == 50
    assert len(txn.insert_or_update_calls) == 1
    table, columns, values = txn.insert_or_update_calls[0]
    assert table == "users"
    assert columns == ["id", "name"]
    assert len(values) == 50
    assert values[0] == [0, "n0"]


def test_load_from_arrow_chunks_above_cell_cap(mutations_driver: SpannerSyncDriver) -> None:
    txn = cast("_FakeTransaction", mutations_driver.connection)
    columns = {f"c{c}": list(range(8001)) for c in range(10)}
    arrow_table = pa.table(columns)

    mutations_driver.load_from_arrow("wide", arrow_table)

    assert len(txn.insert_or_update_calls) == 2
    assert len(txn.insert_or_update_calls[0][2]) == 8000
    assert len(txn.insert_or_update_calls[1][2]) == 1


def test_load_from_arrow_overwrite_deletes_then_mutates(mutations_driver: SpannerSyncDriver) -> None:
    txn = cast("_FakeTransaction", mutations_driver.connection)
    arrow_table = pa.table({"id": [1, 2], "name": ["a", "b"]})

    mutations_driver.load_from_arrow("users", arrow_table, overwrite=True)

    assert txn.execute_update_calls
    assert "DELETE FROM `users` WHERE TRUE" in txn.execute_update_calls[0]
    assert len(txn.insert_or_update_calls) == 1


def test_load_from_arrow_overwrite_quotes_qualified_table_identifier(mutations_driver: SpannerSyncDriver) -> None:
    txn = cast("_FakeTransaction", mutations_driver.connection)
    arrow_table = pa.table({"id": [1]})

    mutations_driver.load_from_arrow("my_schema.order", arrow_table, overwrite=True)

    assert txn.execute_update_calls == ["DELETE FROM `my_schema`.`order` WHERE TRUE"]


def test_dispatch_execute_script_recognizes_union_and_spanner_queries_as_reads() -> None:
    class _ReadSnapshot:
        def __init__(self) -> None:
            self.executed_sql: list[str] = []

        def execute_sql(self, sql: str, **_kwargs: Any) -> list[Any]:
            self.executed_sql.append(sql)
            return []

    snapshot = _ReadSnapshot()
    driver = SpannerSyncDriver(cast("Any", snapshot))
    script = (
        "SELECT 1 UNION ALL SELECT 2; @{FORCE_INDEX=_BASE_TABLE} SELECT * FROM users @{FORCE_INDEX=idx_users_name};"
    )
    result = driver.dispatch_execute_script(cast("Any", snapshot), driver.prepare_statement(script))

    assert result.statement_count == 2
    assert len(snapshot.executed_sql) == 2


def test_load_from_arrow_rerun_is_idempotent(mutations_driver: SpannerSyncDriver) -> None:
    txn = cast("_FakeTransaction", mutations_driver.connection)
    arrow_table = pa.table({"id": [1, 2], "name": ["a", "b"]})

    mutations_driver.load_from_arrow("users", arrow_table)
    mutations_driver.load_from_arrow("users", arrow_table)

    assert len(txn.insert_or_update_calls) == 2


@pytest.mark.parametrize(
    ("load_kwargs", "expected_key", "expected_value"),
    [
        pytest.param(
            {"exclude_update_columns": ["created_at"]}, "exclude_update_columns", ["created_at"], id="exclude"
        ),
        pytest.param({"type_casts": {"id": "INT64"}}, "type_casts", {"id": "INT64"}, id="type-casts"),
    ],
)
def test_load_from_arrow_routes_exclude_and_type_casts_through_staged_load(
    mutations_driver: SpannerSyncDriver,
    monkeypatch: pytest.MonkeyPatch,
    load_kwargs: dict[str, Any],
    expected_key: str,
    expected_value: Any,
) -> None:
    """exclude_update_columns and type_casts route through staged merge SQL instead of direct mutations."""
    assert "_pending_execute_options" not in SpannerSyncDriver.__slots__
    staged_calls: list[dict[str, Any]] = []

    def _fake_staged(_driver: Any, table: str, _source: Any, **kwargs: Any) -> Any:
        staged_calls.append(kwargs)
        return mutations_driver._storage_job({"destination": table, "rows_processed": 1, "format": "arrow"})

    monkeypatch.setattr("sqlspec.storage._ingest.execute_staged_load_sync", _fake_staged)

    mutations_driver.load_from_arrow("users", pa.table({"id": [1], "created_at": ["t"]}), **load_kwargs)

    assert len(staged_calls) == 1
    assert staged_calls[0][expected_key] == expected_value


@pytest.mark.parametrize(
    "load_kwargs",
    [
        pytest.param({"exclude_update_columns": ["created_at"]}, id="exclude"),
        pytest.param({"type_casts": {"id": "INT64"}}, id="type-casts"),
        pytest.param({"conflict_keys": ["id"], "on_conflict": "nothing"}, id="on-conflict-nothing"),
    ],
)
def test_load_from_arrow_stages_real_ingest_and_rejects_explicit_false(
    mutations_driver: SpannerSyncDriver, monkeypatch: pytest.MonkeyPatch, load_kwargs: dict[str, Any]
) -> None:
    """Real staged-load path creates and merges a stage table when stage_table is omitted, and rejects False."""
    from sqlspec.exceptions import ImproperConfigurationError

    executed_sql: list[str] = []

    def _recording_execute(_self: Any, sql: Any, *_args: Any, **_kwargs: Any) -> Any:
        executed_sql.append(str(sql))
        return None

    monkeypatch.setattr(SpannerSyncDriver, "execute", _recording_execute)
    if "on_conflict" in load_kwargs:
        mutations_driver.driver_features["enable_batch_write_api"] = True
        monkeypatch.setattr(SpannerSyncDriver, "_batch_write_mutations", lambda *_args, **_kwargs: None)

    arrow_table = pa.table({"id": [1], "created_at": ["t"]})
    with pytest.raises(ImproperConfigurationError, match="stage_table=False"):
        mutations_driver.load_from_arrow("users", arrow_table, stage_table=False, **load_kwargs)

    job = mutations_driver.load_from_arrow("users", arrow_table, **load_kwargs)
    assert job.telemetry["destination"] == "users"
    assert any("CREATE TABLE" in sql for sql in executed_sql)
    assert any("MERGE" in sql or "INSERT" in sql for sql in executed_sql)
    assert any("DROP TABLE" in sql for sql in executed_sql)
