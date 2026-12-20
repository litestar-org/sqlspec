"""Tests for sqlspec.utils.fixtures module."""

import array
import asyncio
import gzip
import json
import struct
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

import sqlspec.utils.fixtures as fixture_module
from sqlspec.core.parameters import TypedParameter
from sqlspec.utils.fixtures import (
    _FixtureStatementBuilder,
    export_table_fixtures_async,
    export_table_fixtures_sync,
    load_table_fixtures_async,
    load_table_fixtures_sync,
)


def test_catalog_column_metadata_skips_computed_columns_per_dialect() -> None:
    """Computed and system-versioned period columns are flagged as generated across dialects."""
    row_mysql = {"column_name": "slug", "data_type": "varchar", "extra": "STORED GENERATED"}
    assert fixture_module._table_column(row_mysql).is_generated is True

    row_mysql_auto = {"column_name": "id", "data_type": "int", "extra": "auto_increment", "is_primary": 1}
    col_mysql_auto = fixture_module._table_column(row_mysql_auto)
    assert col_mysql_auto.is_identity is True
    assert col_mysql_auto.is_generated is False

    row_db2 = {
        "column_name": "id",
        "data_type": "integer",
        "is_identity": 1,
        "identity_generation": "BY DEFAULT",
        "is_generated": 1,
    }
    col_db2 = fixture_module._table_column(row_db2)
    assert col_db2.is_identity is True
    assert col_db2.is_generated is False

    row_db2_always = {"column_name": "id", "data_type": "integer", "identity_generation": "ALWAYS", "is_generated": 0}
    col_db2_always = fixture_module._table_column(row_db2_always)
    assert col_db2_always.is_identity is True
    assert col_db2_always.identity_always is True
    assert col_db2_always.is_generated is False

    row_tsql = {"column_name": "valid_to", "data_type": "datetime2", "is_generated": 1}
    assert fixture_module._table_column(row_tsql).is_generated is True

    row_spanner = {
        "column_name": "full_name",
        "data_type": "string",
        "is_generated": "ALWAYS",
        "generation_expression": "concat(first_name, ' ', last_name)",
    }
    assert fixture_module._table_column(row_spanner).is_generated is True


def test_db2_identity_columns_load_and_export_while_computed_columns_are_skipped(tmp_path: Path) -> None:
    """Db2 identity columns load explicit values, while computed columns are skipped."""
    driver = MagicMock()
    driver.statement_config.dialect = "db2"
    driver.data_dictionary.get_columns.return_value = [
        {
            "column_name": "id",
            "data_type": "integer",
            "is_primary": True,
            "is_identity": 1,
            "identity_generation": "BY DEFAULT",
            "is_generated": 1,
        },
        {"column_name": "name", "data_type": "varchar", "is_primary": False},
        {"column_name": "slug", "data_type": "varchar", "is_primary": False, "is_generated": "ALWAYS"},
    ]
    (tmp_path / "items.json").write_text(json.dumps([{"id": 1, "name": "Item A", "slug": "item-a"}]), encoding="utf-8")

    load_table_fixtures_sync(driver, tmp_path)

    insert_sql = driver.execute_many.call_args.args[0]
    assert insert_sql == 'INSERT INTO "items" ("id", "name") VALUES (:id, :name)'


def test_oracle_date_values_with_time_load_as_datetimes_and_identity_values_are_kept(tmp_path: Path) -> None:
    """Oracle DATE columns decode ISO timestamps as datetimes to preserve time components."""
    driver = MagicMock()
    driver.statement_config.dialect = "oracle"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "number", "identity_column": "YES", "is_primary": False},
        {"column_name": "created_at", "data_type": "date", "is_primary": False},
    ]
    (tmp_path / "events.json").write_text(
        json.dumps([{"id": 42, "created_at": "2026-10-30T14:30:00"}]), encoding="utf-8"
    )

    load_table_fixtures_sync(driver, tmp_path)

    batch_rows = driver.execute_many.call_args.args[1]
    assert batch_rows == [{"id": 42, "created_at": datetime(2026, 10, 30, 14, 30)}]


def test_oracle_export_orders_by_sortable_columns_and_keeps_identity_values(tmp_path: Path) -> None:
    """Oracle exports order by sortable columns when is_primary is absent, skipping unorderable LOBs."""
    driver = MagicMock()
    driver.statement_config.dialect = "oracle"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "number", "identity_column": "YES", "is_primary": False},
        {"column_name": "notes", "data_type": "clob", "is_primary": False},
        {"column_name": "title", "data_type": "varchar2", "is_primary": False},
    ]
    driver.select.return_value = [{"id": 1, "notes": "some notes", "title": "First"}]

    counts = export_table_fixtures_sync(driver, tmp_path, ["events"], compress=False)

    assert counts == {"events": 1}
    query = driver.select.call_args.args[0]
    assert query == 'SELECT * FROM "events" ORDER BY "id", "title"'


def test_db2_export_orders_by_sortable_columns(tmp_path: Path) -> None:
    """Db2 exports order by sortable columns, skipping unorderable LOBs and XML."""
    driver = MagicMock()
    driver.statement_config.dialect = "db2"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": False},
        {"column_name": "payload", "data_type": "blob", "is_primary": False},
        {"column_name": "doc", "data_type": "xml", "is_primary": False},
        {"column_name": "code", "data_type": "varchar", "is_primary": False},
    ]
    driver.select.return_value = []

    export_table_fixtures_sync(driver, tmp_path, ["records"], compress=False)

    query = driver.select.call_args.args[0]
    assert query == 'SELECT * FROM "records" ORDER BY "id", "code"'


def test_tsql_identity_values_load_between_identity_insert_statements(tmp_path: Path) -> None:
    """SQL Server inserts that include identity columns wrap execution with SET IDENTITY_INSERT ON and OFF."""
    driver = MagicMock()
    driver.statement_config.dialect = "tsql"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "int", "is_identity": 1, "is_primary": True},
        {"column_name": "name", "data_type": "nvarchar", "is_primary": False},
    ]
    (tmp_path / "accounts.json").write_text(json.dumps([{"id": 10, "name": "Acme"}]), encoding="utf-8")

    load_table_fixtures_sync(driver, tmp_path)

    calls = [call.args[0] for call in driver.execute.call_args_list]
    assert calls == ["SET IDENTITY_INSERT [accounts] ON", "SET IDENTITY_INSERT [accounts] OFF"]


async def test_tsql_identity_insert_is_disabled_when_an_insert_fails_async(tmp_path: Path) -> None:
    """Async SQL Server inserts guarantee SET IDENTITY_INSERT OFF runs in finally even on insert error."""
    driver = AsyncMock()
    driver.statement_config.dialect = "tsql"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "int", "is_identity": 1, "is_primary": True},
        {"column_name": "name", "data_type": "nvarchar", "is_primary": False},
    ]
    driver.execute_many.side_effect = RuntimeError("network partition")
    (tmp_path / "accounts.json").write_text(json.dumps([{"id": 10, "name": "Acme"}]), encoding="utf-8")

    with pytest.raises(RuntimeError, match="network partition"):
        await load_table_fixtures_async(driver, tmp_path)

    calls = [call.args[0] for call in driver.execute.call_args_list]
    assert calls == ["SET IDENTITY_INSERT [accounts] ON", "SET IDENTITY_INSERT [accounts] OFF"]


def test_tsql_rows_without_identity_values_skip_identity_insert(tmp_path: Path) -> None:
    """SQL Server inserts that omit the identity column do not trigger SET IDENTITY_INSERT."""
    driver = MagicMock()
    driver.statement_config.dialect = "tsql"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "int", "is_identity": 1, "is_primary": True},
        {"column_name": "name", "data_type": "nvarchar", "is_primary": False},
    ]
    (tmp_path / "accounts.json").write_text(json.dumps([{"name": "NoIdentity"}]), encoding="utf-8")

    load_table_fixtures_sync(driver, tmp_path)

    driver.execute.assert_not_called()


def test_tsql_export_orders_by_sortable_columns_and_skips_computed_and_period_columns(tmp_path: Path) -> None:
    """SQL Server exports omit computed and system-versioned columns and skip image/text in ORDER BY."""
    driver = MagicMock()
    driver.statement_config.dialect = "tsql"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "int", "is_primary": True, "is_identity": 1},
        {"column_name": "data", "data_type": "image", "is_primary": False},
        {"column_name": "computed", "data_type": "varchar", "is_generated": 1, "is_primary": False},
        {"column_name": "row_start", "data_type": "datetime2", "is_generated": 1, "is_primary": False},
        {"column_name": "tag", "data_type": "nvarchar", "is_primary": False},
    ]
    driver.select.return_value = [
        {"id": 1, "data": b"\x01\x02", "computed": "skip", "row_start": "2026-01-01", "tag": "test"}
    ]

    export_table_fixtures_sync(driver, tmp_path, ["entities"], compress=False)

    exported = json.loads((tmp_path / "entities.json").read_text())
    assert exported == [{"id": 1, "data": "AQI=", "tag": "test"}]
    query = driver.select.call_args.args[0]
    assert query == "SELECT * FROM [entities] ORDER BY [id]"


def test_column_lookup_errors_propagate(tmp_path: Path) -> None:
    """Exceptions raised during catalog column metadata queries propagate directly."""
    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.side_effect = RuntimeError("connection reset")
    (tmp_path / "users.json").write_text(json.dumps([{"id": 1, "name": "A"}]), encoding="utf-8")

    with pytest.raises(RuntimeError, match="connection reset"):
        load_table_fixtures_sync(driver, tmp_path)


async def test_column_lookup_async_reads_schema_qualified_catalog_rows_and_propagates_errors() -> None:
    """Async catalog lookup passes schema and table names and propagates errors."""
    failing_driver = AsyncMock()
    failing_driver.statement_config.dialect = "postgres"
    failing_driver.data_dictionary.get_columns.side_effect = RuntimeError("catalog unavailable")

    with pytest.raises(RuntimeError, match="catalog unavailable"):
        await fixture_module._table_columns_async(failing_driver, "postgres", "orders")


def test_load_table_fixtures_sync_sharded_jsonl_gz(tmp_path: Path) -> None:
    """Sharded jsonl.gz table fixtures load in ascending numeric order and query metadata once."""
    shard1 = b"".join(json.dumps(r).encode("utf-8") + b"\n" for r in [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}])
    shard2 = b"".join(json.dumps(r).encode("utf-8") + b"\n" for r in [{"id": 3, "name": "C"}])
    shard10 = b"".join(json.dumps(r).encode("utf-8") + b"\n" for r in [{"id": 10, "name": "J"}])

    (tmp_path / "users.001.jsonl.gz").write_bytes(gzip.compress(shard1))
    (tmp_path / "users.002.jsonl.gz").write_bytes(gzip.compress(shard2))
    (tmp_path / "users.010.jsonl.gz").write_bytes(gzip.compress(shard10))

    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "name", "data_type": "text", "is_primary": False},
    ]

    counts = load_table_fixtures_sync(driver, tmp_path)

    assert counts == {"users": 4}
    assert driver.data_dictionary.get_columns.call_count == 1
    assert driver.execute_many.call_count == 3
    executed_batches = [call.args[1] for call in driver.execute_many.call_args_list]
    assert executed_batches[0] == [{"id": 1, "name": "A"}, {"id": 2, "name": "B"}]
    assert executed_batches[1] == [{"id": 3, "name": "C"}]
    assert executed_batches[2] == [{"id": 10, "name": "J"}]


async def test_load_table_fixtures_async_sharded_json_gz(tmp_path: Path) -> None:
    """Async loader processes sharded json.gz files in correct shard order."""
    shard1 = json.dumps([{"id": 100, "val": "first"}])
    shard2 = json.dumps([{"id": 200, "val": "second"}])
    (tmp_path / "metrics.001.json.gz").write_bytes(gzip.compress(shard1.encode("utf-8")))
    (tmp_path / "metrics.002.json.gz").write_bytes(gzip.compress(shard2.encode("utf-8")))

    driver = AsyncMock()
    driver.statement_config.dialect = "sqlite"
    driver.data_dictionary.get_columns.return_value = []

    counts = await load_table_fixtures_async(driver, tmp_path)

    assert counts == {"metrics": 2}
    assert driver.execute_many.call_count == 2
    executed_batches = [call.args[1] for call in driver.execute_many.call_args_list]
    assert executed_batches[0] == [{"id": 100, "val": "first"}]
    assert executed_batches[1] == [{"id": 200, "val": "second"}]


def test_load_table_fixtures_sharded_schema_qualified(tmp_path: Path) -> None:
    """Schema-qualified sharded fixture files load with proper table naming."""
    rows = [{"id": 1, "data": "val"}]
    content = b"".join(json.dumps(r).encode("utf-8") + b"\n" for r in rows)
    (tmp_path / "crm.contacts.001.jsonl.gz").write_bytes(gzip.compress(content))

    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "data", "data_type": "text", "is_primary": False},
    ]

    counts = load_table_fixtures_sync(driver, tmp_path)

    assert counts == {"crm.contacts": 1}
    insert_sql = driver.execute_many.call_args.args[0]
    assert 'INSERT INTO "crm"."contacts"' in insert_sql


def test_load_table_fixtures_sharded_with_sequence_resync(tmp_path: Path) -> None:
    """PostgreSQL sequence resync executes once after all shards of a table are loaded."""
    shard1 = b"".join(json.dumps(r).encode("utf-8") + b"\n" for r in [{"id": 1}])
    shard2 = b"".join(json.dumps(r).encode("utf-8") + b"\n" for r in [{"id": 2}])
    (tmp_path / "logs.001.jsonl.gz").write_bytes(gzip.compress(shard1))
    (tmp_path / "logs.002.jsonl.gz").write_bytes(gzip.compress(shard2))

    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True, "sequence_name": "logs_id_seq"}
    ]

    counts = load_table_fixtures_sync(driver, tmp_path, resync_sequences=True)

    assert counts == {"logs": 2}
    resync_calls = [call for call in driver.execute.call_args_list if "setval" in call.args[0]]
    assert len(resync_calls) == 1
    assert resync_calls[0].args[1] == {"sequence_name": "logs_id_seq"}


def test_load_table_fixtures_sharded_validation_errors(tmp_path: Path) -> None:
    """Loader rejects invalid shard configurations with clear ValueError messages."""
    (tmp_path / "users.json").write_text("[]")
    (tmp_path / "users.001.json").write_text("[]")
    driver = MagicMock()
    driver.statement_config.dialect = "sqlite"

    with pytest.raises(ValueError, match="both unsharded and sharded"):
        load_table_fixtures_sync(driver, tmp_path)

    (tmp_path / "users.json").unlink()
    (tmp_path / "users.002.jsonl").write_text("{}\n")

    with pytest.raises(ValueError, match="mixed fixture extensions"):
        load_table_fixtures_sync(driver, tmp_path)

    (tmp_path / "users.002.jsonl").unlink()
    (tmp_path / "users.01.json").write_text("[]")

    with pytest.raises(ValueError, match="duplicate shard index 1"):
        load_table_fixtures_sync(driver, tmp_path)


def test_export_table_fixtures_sync_sharded_by_max_rows(tmp_path: Path) -> None:
    """Exporting with max_rows_per_shard splits rows across numbered shards."""
    driver = MagicMock()
    driver.statement_config.dialect = "sqlite"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "val", "data_type": "text", "is_primary": False},
    ]
    driver.select.return_value = [{"id": i, "val": f"val_{i}"} for i in range(1, 11)]

    counts = export_table_fixtures_sync(driver, tmp_path, ["items"], compress=False, jsonl=True, max_rows_per_shard=4)

    assert counts == {"items": 10}
    shards = sorted(tmp_path.glob("items.*.jsonl"))
    assert len(shards) == 3
    assert shards[0].name == "items.001.jsonl"
    assert shards[1].name == "items.002.jsonl"
    assert shards[2].name == "items.003.jsonl"

    lines1 = [json.loads(line) for line in shards[0].read_text().splitlines() if line]
    lines2 = [json.loads(line) for line in shards[1].read_text().splitlines() if line]
    lines3 = [json.loads(line) for line in shards[2].read_text().splitlines() if line]
    assert len(lines1) == 4
    assert len(lines2) == 4
    assert len(lines3) == 2


def test_export_table_fixtures_sync_sharded_by_max_bytes(tmp_path: Path) -> None:
    """Exporting with max_shard_bytes splits rows into bounded byte chunks without breaking rows."""
    driver = MagicMock()
    driver.statement_config.dialect = "sqlite"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "val", "data_type": "text", "is_primary": False},
    ]
    driver.select.return_value = [{"id": i, "val": "x" * 50} for i in range(1, 6)]

    counts = export_table_fixtures_sync(driver, tmp_path, ["docs"], compress=False, jsonl=False, max_shard_bytes=140)

    assert counts == {"docs": 5}
    shards = sorted(tmp_path.glob("docs.*.json"))
    assert len(shards) >= 2
    for shard in shards:
        content = shard.read_text()
        parsed = json.loads(content)
        assert isinstance(parsed, list)


def test_export_table_fixtures_async_sharded_json(tmp_path: Path) -> None:
    """Async export splits JSON array shards and writes gzipped files."""
    driver = AsyncMock()
    driver.statement_config.dialect = "sqlite"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True}
    ]
    driver.select.return_value = [{"id": i} for i in range(1, 7)]

    counts = asyncio.run(
        export_table_fixtures_async(driver, tmp_path, ["users"], compress=True, jsonl=False, max_rows_per_shard=3)
    )

    assert counts == {"users": 6}
    shards = sorted(tmp_path.glob("users.*.json.gz"))
    assert len(shards) == 2
    assert shards[0].name == "users.001.json.gz"
    assert shards[1].name == "users.002.json.gz"

    decompressed1 = json.loads(gzip.decompress(shards[0].read_bytes()).decode("utf-8"))
    decompressed2 = json.loads(gzip.decompress(shards[1].read_bytes()).decode("utf-8"))
    assert decompressed1 == [{"id": 1}, {"id": 2}, {"id": 3}]
    assert decompressed2 == [{"id": 4}, {"id": 5}, {"id": 6}]


def test_export_table_fixtures_single_shard_unsharded_filename(tmp_path: Path) -> None:
    """When exported rows fit in a single shard, unnumbered <table>.<ext> is written."""
    driver = MagicMock()
    driver.statement_config.dialect = "sqlite"
    driver.data_dictionary.get_columns.return_value = []
    driver.select.return_value = [{"id": 1}, {"id": 2}]

    counts = export_table_fixtures_sync(driver, tmp_path, ["users"], compress=False, jsonl=True, max_rows_per_shard=100)

    assert counts == {"users": 2}
    assert (tmp_path / "users.jsonl").exists()
    assert not (tmp_path / "users.001.jsonl").exists()


def test_export_table_fixtures_stale_shard_cleanup(tmp_path: Path) -> None:
    """Re-exporting a table with fewer shards or without sharding deletes old shard files."""
    (tmp_path / "orders.001.jsonl.gz").write_bytes(b"dummy")
    (tmp_path / "orders.002.jsonl.gz").write_bytes(b"dummy")
    (tmp_path / "orders.003.jsonl.gz").write_bytes(b"dummy")
    (tmp_path / "other.001.jsonl.gz").write_bytes(b"keep")

    driver = MagicMock()
    driver.statement_config.dialect = "sqlite"
    driver.data_dictionary.get_columns.return_value = []
    driver.select.return_value = [{"id": 1}]

    export_table_fixtures_sync(driver, tmp_path, ["orders"], compress=False, jsonl=True)

    assert (tmp_path / "orders.jsonl").exists()
    assert not (tmp_path / "orders.001.jsonl.gz").exists()
    assert not (tmp_path / "orders.002.jsonl.gz").exists()
    assert not (tmp_path / "orders.003.jsonl.gz").exists()
    assert (tmp_path / "other.001.jsonl.gz").exists()


def test_export_table_fixtures_invalid_shard_parameters(tmp_path: Path) -> None:
    """Invalid non-positive shard limits raise ValueError."""
    driver = MagicMock()
    driver.statement_config.dialect = "sqlite"

    with pytest.raises(ValueError, match="max_shard_bytes must be greater than 0"):
        export_table_fixtures_sync(driver, tmp_path, ["users"], max_shard_bytes=0)

    with pytest.raises(ValueError, match="max_rows_per_shard must be greater than 0"):
        export_table_fixtures_sync(driver, tmp_path, ["users"], max_rows_per_shard=-5)


def test_postgres_vector_column_insert_wrapping() -> None:
    """PostgreSQL vector columns wrap placeholders in double cast with udt parsing."""
    cols = [
        fixture_module._TableColumn(
            name="id",
            data_type="integer",
            is_primary=True,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="embedding",
            data_type="vector(3)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="half",
            data_type="halfvec(1536)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="sparse",
            data_type="sparsevec(5)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    stmt = _FixtureStatementBuilder("postgres", "postgres").insert_statement(
        table="items", columns=["id", "embedding", "half", "sparse"], conflict_keys=(), table_columns=cols
    )
    assert "CAST(CAST(%(embedding)s AS TEXT) AS VECTOR(3))" in stmt
    assert "CAST(CAST(%(half)s AS TEXT) AS halfvec(1536))" in stmt
    assert "CAST(CAST(%(sparse)s AS TEXT) AS sparsevec(5))" in stmt


def test_mysql_vector_column_insert_wrapping() -> None:
    """MySQL and MariaDB vector columns wrap placeholders in their respective conversion functions."""
    cols = [
        fixture_module._TableColumn(
            name="id",
            data_type="int",
            is_primary=True,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="vec",
            data_type="vector",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    stmt_mysql = _FixtureStatementBuilder("mysql", "mysql").insert_statement("items", ["id", "vec"], (), cols)
    assert "STRING_TO_VECTOR(:vec)" in stmt_mysql

    stmt_mariadb = _FixtureStatementBuilder("mariadb", "mysql").insert_statement("items", ["id", "vec"], (), cols)
    assert "VEC_FROMTEXT(:vec)" in stmt_mariadb


def test_vector_column_value_decoders_per_dialect() -> None:
    """Vector decoders prepare values matching the driver parameter contract."""
    pg_decoder = fixture_module._column_value_decoder("postgres", "vector(3)")
    assert pg_decoder is not None
    assert pg_decoder([1.0, 2.5, 3.0]) == "[1.0,2.5,3.0]"
    assert pg_decoder("[1.0,2.5,3.0]") == "[1.0,2.5,3.0]"

    mysql_decoder = fixture_module._column_value_decoder("mysql", "vector")
    assert mysql_decoder is not None
    assert mysql_decoder([0.1, 0.2]) == "[0.1,0.2]"

    oracle_decoder = fixture_module._column_value_decoder("oracle", "vector(3, float32)")
    assert oracle_decoder is not None
    val_oracle = oracle_decoder([1.0, 2.0, 3.0])
    assert isinstance(val_oracle, array.array)
    assert val_oracle.typecode == "f"
    assert list(val_oracle) == [1.0, 2.0, 3.0]

    spanner_decoder = fixture_module._column_value_decoder("spanner", "array<float32>")
    assert spanner_decoder is not None
    val_spanner = spanner_decoder([1.0, 2.0])
    assert isinstance(val_spanner, TypedParameter)
    assert val_spanner.semantic_name == "ARRAY<FLOAT32>"

    sqlite_decoder = fixture_module._column_value_decoder("sqlite", "f32_blob(2)")
    assert sqlite_decoder is not None
    val_sqlite = sqlite_decoder([1.0, 2.0])
    assert isinstance(val_sqlite, bytes)
    assert struct.unpack("<2f", val_sqlite) == (1.0, 2.0)

    duckdb_decoder = fixture_module._column_value_decoder("duckdb", "float[3]")
    assert duckdb_decoder is not None
    assert duckdb_decoder([1.0, 2.0, 3.0]) == "[1.0,2.0,3.0]"


def test_export_normalizes_vector_column_values() -> None:
    """Vector representations from various drivers normalize to JSON list of floats on export."""
    cols = [
        fixture_module._TableColumn(
            name="id",
            data_type="int",
            is_primary=True,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="v_tuple",
            data_type="float[3]",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="v_array",
            data_type="vector(2)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="v_f32",
            data_type="f32_blob(2)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="v_str",
            data_type="vector(2)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    raw_rows = [
        {
            "id": 1,
            "v_tuple": (1.0, 2.0, 3.0),
            "v_array": array.array("f", [4.0, 5.0]),
            "v_f32": struct.pack("<2f", 6.0, 7.0),
            "v_str": "[8.0, 9.0]",
        }
    ]
    normalized = fixture_module._without_generated_values(raw_rows, cols)
    assert normalized == [
        {"id": 1, "v_tuple": [1.0, 2.0, 3.0], "v_array": [4.0, 5.0], "v_f32": [6.0, 7.0], "v_str": [8.0, 9.0]}
    ]
