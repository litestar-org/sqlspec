"""Tests for sqlspec.utils.fixtures module."""

import array
import json
import struct
from datetime import UTC, datetime, time
from decimal import Decimal
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock, call, patch
from uuid import UUID

import pytest

import sqlspec.utils.fixtures as fixture_module
from sqlspec.adapters.db2.data_dictionary import build_column_metadata as build_db2_column_metadata
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.utils.fixtures import (
    _FixtureStatementBuilder,
    export_table_fixtures_sync,
    load_table_fixtures_async,
    load_table_fixtures_sync,
)


def test_export_order_by_skips_vector_and_unorderable_columns() -> None:
    """Export SELECT excludes vector and unorderable columns from ORDER BY."""
    cols = [
        fixture_module._TableColumn(
            name="id",
            data_type="integer",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="embedding",
            data_type="vector(1536)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    query = _FixtureStatementBuilder("postgres", "postgres").export_query("items", cols)
    assert query == 'SELECT * FROM "items" ORDER BY "id"'

    cols_vector_only = [
        fixture_module._TableColumn(
            name="vec",
            data_type="vector(3)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        )
    ]
    query_no_order = _FixtureStatementBuilder("postgres", "postgres").export_query("embeddings", cols_vector_only)
    assert "ORDER BY" not in query_no_order


def test_sqlite_vector_and_sharded_round_trip(tmp_path: Path) -> None:
    """SQLite round trip verifies sharded export and import of vector data."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE embeddings (id INTEGER PRIMARY KEY, title TEXT, vec TEXT)")
        driver.execute("INSERT INTO embeddings VALUES (1, 'First', '[1.0, 2.0]'), (2, 'Second', '[3.0, 4.0]')")
        driver.execute("INSERT INTO embeddings VALUES (3, 'Third', '[5.0, 6.0]'), (4, 'Fourth', '[7.0, 8.0]')")

        counts = export_table_fixtures_sync(
            driver, tmp_path, ["embeddings"], compress=True, jsonl=True, max_rows_per_shard=2
        )
        assert counts == {"embeddings": 4}

    shards = sorted(tmp_path.glob("embeddings.*.jsonl.gz"))
    assert len(shards) == 2

    target = SqliteConfig(connection_config={"database": ":memory:"})
    with target.provide_session() as driver:
        driver.execute("CREATE TABLE embeddings (id INTEGER PRIMARY KEY, title TEXT, vec TEXT)")
        load_counts = load_table_fixtures_sync(driver, tmp_path)
        assert load_counts == {"embeddings": 4}
        rows = driver.select("SELECT * FROM embeddings ORDER BY id")
        assert len(rows) == 4
        assert rows[0]["vec"] == "[1.0, 2.0]"
        assert rows[3]["vec"] == "[7.0, 8.0]"


def test_standalone_sequence_extraction_and_resync_across_dialects() -> None:
    """Standalone sequence defaults are parsed from column_default and resynchronized without converting to identity."""
    col_pg = fixture_module._table_column({
        "column_name": "id",
        "data_type": "integer",
        "column_default": "nextval('custom_user_seq'::regclass)",
        "is_primary": True,
    })
    assert col_pg.is_identity is False
    assert col_pg.sequence_name == "custom_user_seq"

    col_crdb = fixture_module._table_column({
        "column_name": "id",
        "data_type": "int8",
        "column_default": "nextval('public.orders_seq'::REGCLASS)",
        "is_primary": True,
    })
    assert col_crdb.is_identity is False
    assert col_crdb.sequence_name == "public.orders_seq"

    col_duckdb = fixture_module._table_column({
        "column_name": "id",
        "data_type": "integer",
        "column_default": "nextval('items_seq')",
        "is_primary": True,
    })
    assert col_duckdb.is_identity is False
    assert col_duckdb.sequence_name == "items_seq"

    col_ora_seq = fixture_module._table_column({
        "column_name": "id",
        "data_type": "number",
        "column_default": '"APP"."USERS_SEQ".NEXTVAL',
        "is_identity": 0,
        "is_primary": True,
    })
    assert col_ora_seq.is_identity is False
    assert col_ora_seq.sequence_name == "APP.USERS_SEQ"
    mock_ora = MagicMock()
    mock_ora.select_value.return_value = 55
    fixture_module._resync_table_sequences_sync(mock_ora, "oracle", "oracle", "users", [col_ora_seq])
    mock_ora.select_value.assert_called_once_with('SELECT coalesce(max("id"), 0) + 1 FROM "users"')
    mock_ora.execute.assert_called_once_with('ALTER SEQUENCE "APP"."USERS_SEQ" RESTART START WITH 55')

    col_ora_on_null = fixture_module._table_column({
        "column_name": "id",
        "data_type": "number",
        "is_identity": 1,
        "identity_generation": "BY DEFAULT ON NULL",
        "is_primary": True,
    })
    assert col_ora_on_null.is_identity is True
    assert col_ora_on_null.identity_always is False
    assert col_ora_on_null.identity_on_null is True

    col_tsql_seq = fixture_module._table_column({
        "column_name": "id",
        "data_type": "int",
        "column_default": "(NEXT VALUE FOR [dbo].[OrderSeq])",
        "is_identity": 0,
        "is_primary": True,
    })
    assert col_tsql_seq.is_identity is False
    assert col_tsql_seq.sequence_name == "dbo.OrderSeq"
    mock_tsql = MagicMock()
    mock_tsql.select_value.return_value = 77
    fixture_module._resync_table_sequences_sync(mock_tsql, "tsql", "mssql", "orders", [col_tsql_seq])
    mock_tsql.select_value.assert_called_once_with("SELECT coalesce(max([id]), 0) + 1 FROM [orders]")
    mock_tsql.execute.assert_called_once_with("ALTER SEQUENCE [dbo].[OrderSeq] RESTART WITH 77")

    col_db2_seq = fixture_module._table_column({
        "column_name": "id",
        "data_type": "integer",
        "column_default": 'NEXT VALUE FOR "APP"."INVOICE_SEQ"',
        "identity_generation": None,
        "is_primary": True,
    })
    assert col_db2_seq.is_identity is False
    assert col_db2_seq.sequence_name == "APP.INVOICE_SEQ"
    mock_db2 = MagicMock()
    mock_db2.select_value.return_value = 12
    fixture_module._resync_table_sequences_sync(mock_db2, "db2", "db2", "invoices", [col_db2_seq])
    mock_db2.select_value.assert_called_once_with('SELECT coalesce(max("id"), 0) + 1 FROM "invoices"')
    mock_db2.execute.assert_called_once_with('ALTER SEQUENCE "APP"."INVOICE_SEQ" RESTART WITH 12')

    col_mariadb_seq = fixture_module._table_column({
        "column_name": "id",
        "data_type": "int",
        "column_default": "(nextval(`account_seq`))",
        "extra": "",
        "is_primary": True,
    })
    assert col_mariadb_seq.is_identity is False
    assert col_mariadb_seq.sequence_name == "account_seq"
    mock_mariadb = MagicMock()
    mock_mariadb.select_value.return_value = 99
    fixture_module._resync_table_sequences_sync(mock_mariadb, "mysql", "mariadb", "accounts", [col_mariadb_seq])
    mock_mariadb.select_value.assert_called_once_with("SELECT coalesce(max(`id`), 0) + 1 FROM `accounts`")
    mock_mariadb.execute.assert_called_once_with("ALTER SEQUENCE `account_seq` RESTART WITH 99")


def test_duckdb_sequence_resync_round_trip(tmp_path: Path) -> None:
    """DuckDB table backed by CREATE SEQUENCE resynchronizes nextval past loaded fixture rows."""
    (tmp_path / "events.json").write_text(
        json.dumps([{"id": 10, "name": "ten"}, {"id": 25, "name": "twenty-five"}]), encoding="utf-8"
    )
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE SEQUENCE events_id_seq START 1")
            driver.execute(
                "CREATE TABLE events (id INTEGER DEFAULT nextval('events_id_seq') PRIMARY KEY, name VARCHAR)"
            )
            counts = load_table_fixtures_sync(driver, tmp_path, resync_sequences=True)
            assert counts == {"events": 2}
            driver.execute("INSERT INTO events (name) VALUES ('next-after-fixture')")
            next_id = driver.select_value("SELECT id FROM events WHERE name = 'next-after-fixture'")
            assert next_id == 26
    finally:
        config.close_pool()


def test_duckdb_sequence_resync_increment_and_schema(tmp_path: Path) -> None:
    """DuckDB sequence resync handles non-unit increment, schema qualification, and empty tables."""
    (tmp_path / "custom.items.json").write_text(json.dumps([{"id": 11, "name": "first"}]), encoding="utf-8")
    (tmp_path / "custom.empty_items.json").write_text(json.dumps([]), encoding="utf-8")
    config = DuckDBConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE SCHEMA custom")
            driver.execute("CREATE SEQUENCE custom.items_id_seq INCREMENT BY 2 START 1")
            driver.execute("CREATE SEQUENCE custom.empty_id_seq START 1")
            driver.execute(
                "CREATE TABLE custom.items (id INTEGER DEFAULT nextval('custom.items_id_seq') PRIMARY KEY, name VARCHAR)"
            )
            driver.execute(
                "CREATE TABLE custom.empty_items (id INTEGER DEFAULT nextval('custom.empty_id_seq') PRIMARY KEY, name VARCHAR)"
            )
            counts = load_table_fixtures_sync(driver, tmp_path, resync_sequences=True)
            assert counts == {"custom.items": 1, "custom.empty_items": 0}
            driver.execute("INSERT INTO custom.items (name) VALUES ('next-after-fixture')")
            next_id = driver.select_value("SELECT id FROM custom.items WHERE name = 'next-after-fixture'")
            assert next_id == 13
            driver.execute("INSERT INTO custom.empty_items (name) VALUES ('first-after-empty')")
            empty_next_id = driver.select_value("SELECT id FROM custom.empty_items WHERE name = 'first-after-empty'")
            assert empty_next_id == 1
    finally:
        config.close_pool()


def test_sybase_identity_resync_executes_sp_chgattribute_sync(tmp_path: Path) -> None:
    """Sybase fixture load with resync_sequences=True should execute sp_chgattribute when max > 0."""
    rows = [{"id": 42, "name": "Alice"}]
    (tmp_path / "users.json").write_text(json.dumps(rows), encoding="utf-8")
    driver = MagicMock()
    driver.statement_config.dialect = "sybase"
    driver.data_dictionary.get_columns.return_value = [
        {
            "column_name": "id",
            "data_type": "int",
            "is_primary": True,
            "identity_generation": "ALWAYS",
            "is_generated": 0,
        },
        {
            "column_name": "name",
            "data_type": "varchar",
            "is_primary": False,
            "identity_generation": None,
            "is_generated": 0,
        },
    ]
    driver.select_value.return_value = 42

    counts = load_table_fixtures_sync(driver, tmp_path, resync_sequences=True)

    assert counts == {"users": 1}
    assert driver.execute_many.call_args.args[1] == [{"id": 42, "name": "Alice"}]
    driver.select_value.assert_called_once_with('SELECT coalesce(max("id"), 0) FROM "users"')
    assert call("EXEC sp_chgattribute 'users', 'identity_burn_max', 0, '42'") in driver.execute.call_args_list


def test_sybase_identity_resync_skips_when_max_is_zero(tmp_path: Path) -> None:
    """Sybase fixture load should skip sp_chgattribute when table max is 0."""
    (tmp_path / "users.json").write_text("[]", encoding="utf-8")
    driver = MagicMock()
    driver.statement_config.dialect = "sybase"
    driver.data_dictionary.get_columns.return_value = [
        {
            "column_name": "id",
            "data_type": "int",
            "is_primary": True,
            "identity_generation": "ALWAYS",
            "is_generated": 0,
        },
        {
            "column_name": "name",
            "data_type": "varchar",
            "is_primary": False,
            "identity_generation": None,
            "is_generated": 0,
        },
    ]
    driver.select_value.return_value = 0

    counts = load_table_fixtures_sync(driver, tmp_path, resync_sequences=True)

    assert counts == {"users": 0}
    driver.select_value.assert_called_once_with('SELECT coalesce(max("id"), 0) FROM "users"')
    driver.execute.assert_not_called()


async def test_sqlanywhere_identity_resync_executes_sa_reset_identity_async(tmp_path: Path) -> None:
    """SQL Anywhere async fixture load should execute CALL sa_reset_identity with table, schema, and max."""
    rows = [{"id": 15, "name": "Bob"}]
    (tmp_path / "DBA.users.json").write_text(json.dumps(rows), encoding="utf-8")
    driver = MagicMock()
    driver.statement_config.dialect = "sqlanywhere"
    driver.data_dictionary.get_columns = AsyncMock(
        return_value=[
            {
                "column_name": "id",
                "data_type": "integer",
                "is_primary": True,
                "identity_generation": "ALWAYS",
                "is_generated": 0,
            },
            {
                "column_name": "name",
                "data_type": "varchar",
                "is_primary": False,
                "identity_generation": None,
                "is_generated": 0,
            },
        ]
    )
    driver.execute_many = AsyncMock()
    driver.execute = AsyncMock()
    driver.select_value = AsyncMock(return_value=15)

    counts = await load_table_fixtures_async(driver, tmp_path, resync_sequences=True)

    assert counts == {"DBA.users": 1}
    assert driver.execute_many.call_args.args[1] == [{"id": 15, "name": "Bob"}]
    driver.select_value.assert_awaited_once_with('SELECT coalesce(max("id"), 0) FROM "DBA"."users"')
    driver.execute.assert_awaited_once_with("CALL sa_reset_identity('users', 'DBA', 15)")


def test_sybase_and_sqlanywhere_lob_types_excluded_from_export_order_by(tmp_path: Path) -> None:
    """Unorderable LOB types in Sybase and SQL Anywhere should be excluded from export ORDER BY."""
    driver = MagicMock()
    driver.statement_config.dialect = "sybase"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "code", "data_type": "varchar", "is_primary": False},
        {"column_name": "notes_text", "data_type": "text", "is_primary": False},
        {"column_name": "notes_unitext", "data_type": "unitext", "is_primary": False},
        {"column_name": "photo", "data_type": "image", "is_primary": False},
        {"column_name": "sa_clob", "data_type": "long varchar", "is_primary": False},
        {"column_name": "sa_nclob", "data_type": "long nvarchar", "is_primary": False},
        {"column_name": "sa_blob", "data_type": "long binary", "is_primary": False},
    ]
    driver.select.return_value = []

    export_table_fixtures_sync(driver, tmp_path, ["docs"], compress=False)

    select_query = driver.select.call_args.args[0]
    order_by_clause = select_query.partition("ORDER BY")[2]
    assert "[code]" in order_by_clause or '"code"' in order_by_clause
    for lob_col in ("notes_text", "notes_unitext", "photo", "sa_clob", "sa_nclob", "sa_blob"):
        assert lob_col not in order_by_clause


def test_sybase_and_sqlanywhere_value_decoders(tmp_path: Path) -> None:
    """Sybase and SQL Anywhere temporal, monetary, UUID, and binary column types should decode on load."""
    rows = [
        {
            "id": 1,
            "big_dt": "2026-10-30T12:34:56.123456+00:00",
            "small_dt": "2026-10-30T12:34:00+00:00",
            "dt_tz": "2026-10-30T12:34:56+00:00",
            "big_t": "12:34:56.123456",
            "price": "19.95",
            "small_price": "5.50",
            "ext_id": "7f3c1d2e-9a4b-4c5d-8e6f-0a1b2c3d4e5f",
            "raw_image": "AP8=",
            "raw_long_bin": "AP8=",
        }
    ]
    (tmp_path / "records.json").write_text(json.dumps(rows), encoding="utf-8")
    columns = [
        {"column_name": "id", "data_type": "int", "is_primary": True},
        {"column_name": "big_dt", "data_type": "bigdatetime", "is_primary": False},
        {"column_name": "small_dt", "data_type": "smalldatetime", "is_primary": False},
        {"column_name": "dt_tz", "data_type": "datetimetz", "is_primary": False},
        {"column_name": "big_t", "data_type": "bigtime", "is_primary": False},
        {"column_name": "price", "data_type": "money", "is_primary": False},
        {"column_name": "small_price", "data_type": "smallmoney", "is_primary": False},
        {"column_name": "ext_id", "data_type": "uniqueidentifier", "is_primary": False},
        {"column_name": "raw_image", "data_type": "image", "is_primary": False},
        {"column_name": "raw_long_bin", "data_type": "long binary", "is_primary": False},
    ]
    driver = MagicMock()
    driver.statement_config.dialect = "sybase"
    driver.data_dictionary.get_columns.return_value = columns

    load_table_fixtures_sync(driver, tmp_path)

    loaded_row = driver.execute_many.call_args.args[1][0]
    assert loaded_row["big_dt"] == datetime(2026, 10, 30, 12, 34, 56, 123456, tzinfo=UTC)
    assert loaded_row["small_dt"] == datetime(2026, 10, 30, 12, 34, 0, tzinfo=UTC)
    assert loaded_row["dt_tz"] == datetime(2026, 10, 30, 12, 34, 56, tzinfo=UTC)
    assert loaded_row["big_t"] == time(12, 34, 56, 123456)
    assert loaded_row["price"] == Decimal("19.95")
    assert loaded_row["small_price"] == Decimal("5.50")
    assert loaded_row["ext_id"] == UUID("7f3c1d2e-9a4b-4c5d-8e6f-0a1b2c3d4e5f")
    assert loaded_row["raw_image"] == b"\x00\xff"
    assert loaded_row["raw_long_bin"] == b"\x00\xff"


def test_mysql_vector_export_unpacks_float32_bytes(tmp_path: Path) -> None:
    """MySQL binary VECTOR column bytes unpack into float lists during fixture export."""
    packed = struct.pack("<3f", 1.5, -2.0, 3.25)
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
            name="embedding",
            data_type="vector(3)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    rows = fixture_module._without_generated_values([{"id": 1, "embedding": packed}], cols, family="mysql")
    assert rows == [{"id": 1, "embedding": [1.5, -2.0, 3.25]}]

    driver = MagicMock()
    driver.statement_config.dialect = "mysql"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "int", "is_primary": True},
        {"column_name": "embedding", "data_type": "vector(3)", "is_primary": False},
    ]
    driver.select.return_value = [{"id": 1, "embedding": packed}]

    export_table_fixtures_sync(driver, tmp_path, ["items"], compress=False)
    exported = json.loads((tmp_path / "items.json").read_text(encoding="utf-8"))
    assert exported == [{"id": 1, "embedding": [1.5, -2.0, 3.25]}]


def test_pgvector_halfvec_and_sparsevec_export_and_decode() -> None:
    """pgvector HalfVector and SparseVector round-trip through export and sparsevec formatting."""
    half = _FakeHalfVector([0.5, 1.5, 2.5])
    sparse = _FakeSparseVector([0.0, 1.25, 0.0, -3.5])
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
            name="half_col",
            data_type="halfvec(3)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="sparse_col",
            data_type="sparsevec(4)",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    exported_rows = fixture_module._without_generated_values(
        [{"id": 1, "half_col": half, "sparse_col": sparse}], cols, family="postgres"
    )
    assert exported_rows == [{"id": 1, "half_col": [0.5, 1.5, 2.5], "sparse_col": [0.0, 1.25, 0.0, -3.5]}]
    assert fixture_module._exportable_value(half) == [0.5, 1.5, 2.5]
    assert fixture_module._exportable_value(sparse) == [0.0, 1.25, 0.0, -3.5]

    half_decoder = fixture_module._column_value_decoder("postgres", "halfvec(3)")
    sparse_decoder = fixture_module._column_value_decoder("postgres", "sparsevec(4)")
    assert half_decoder is not None
    assert sparse_decoder is not None
    assert half_decoder(half) == "[0.5,1.5,2.5]"
    assert half_decoder([0.5, 1.5, 2.5]) == "[0.5,1.5,2.5]"
    assert sparse_decoder(sparse) == "{2:1.25,4:-3.5}/4"
    assert sparse_decoder([0.0, 1.25, 0.0, -3.5]) == "{2:1.25,4:-3.5}/4"
    assert sparse_decoder("{2:1.25,4:-3.5}/4") == "{2:1.25,4:-3.5}/4"
    assert fixture_module._vector_items("{2:1.25,4:-3.5}/4") == [0.0, 1.25, 0.0, -3.5]


def test_oracle_vector_decoder_uses_double_for_float64_and_unannotated() -> None:
    """Oracle vector decoder returns array('d') for FLOAT64 or unannotated VECTOR and array('f') for FLOAT32."""
    dec_f32 = fixture_module._column_value_decoder("oracle", "vector(3, float32)")
    dec_f64 = fixture_module._column_value_decoder("oracle", "vector(3, float64)")
    dec_unannotated = fixture_module._column_value_decoder("oracle", "vector(3)")
    dec_bare = fixture_module._column_value_decoder("oracle", "vector")

    assert dec_f32 is not None
    assert dec_f64 is not None
    assert dec_unannotated is not None
    assert dec_bare is not None

    arr_f32 = dec_f32([1.0, 2.0, 3.0])
    arr_f64 = dec_f64([1.0, 2.0, 3.0])
    arr_unannotated = dec_unannotated([1.0, 2.0, 3.0])
    arr_bare = dec_bare([1.0, 2.0, 3.0])

    assert isinstance(arr_f32, array.array) and arr_f32.typecode == "f"
    assert isinstance(arr_f64, array.array) and arr_f64.typecode == "d"
    assert isinstance(arr_unannotated, array.array) and arr_unannotated.typecode == "d"
    assert isinstance(arr_bare, array.array) and arr_bare.typecode == "d"


def test_catalog_columns_sql_and_db2_metadata_completeness() -> None:
    """Dialect columns.sql queries and Db2 build_column_metadata preserve identity and generated metadata."""
    repo_root = Path(fixture_module.__file__).resolve().parents[2]
    mssql_sql = (repo_root / "sqlspec/data_dictionary/dialects/mssql/sql/columns.sql").read_text(encoding="utf-8")
    assert "CASE WHEN cc.object_id IS NOT NULL OR c.generated_always_type <> 0 THEN 1 ELSE 0 END" in mssql_sql
    assert "generated_always_type_desc" not in mssql_sql

    spanner_sql = (repo_root / "sqlspec/data_dictionary/dialects/spanner/sql/columns.sql").read_text(encoding="utf-8")
    assert "WITH pk_cols AS" in spanner_sql
    assert "LEFT JOIN pk_cols" in spanner_sql
    assert "AS is_primary" in spanner_sql
    assert "AS is_identity" in spanner_sql
    assert "AS is_generated" in spanner_sql
    assert "c.generation_expression" in spanner_sql

    sqlite_config = SqliteConfig(connection_config={"database": ":memory:"})
    with sqlite_config.provide_session() as driver:
        driver.execute("CREATE TABLE items (id INTEGER PRIMARY KEY AUTOINCREMENT, code INTEGER, label TEXT)")
        columns = driver.data_dictionary.get_columns(driver, "items")
        col_map = {col["column_name"]: col for col in columns}
        assert bool(col_map["id"].get("is_identity")) is True
        assert bool(col_map["code"].get("is_identity")) is False

        table_cols = fixture_module._table_columns_sync(driver, "sqlite", "items")
        id_col = next(col for col in table_cols if col.name == "id")
        assert id_col.is_identity is True

    db2_rows = build_db2_column_metadata([
        {
            "column_name": "ID",
            "data_type": "INTEGER",
            "is_nullable": "NO",
            "is_primary": 1,
            "is_identity": 1,
            "identity_generation": "ALWAYS",
            "is_generated": 0,
            "generation_expression": None,
            "column_comment": "Primary identifier",
        },
        {
            "column_name": "TOTAL",
            "data_type": "INTEGER",
            "is_nullable": "YES",
            "is_primary": 0,
            "is_identity": 0,
            "identity_generation": None,
            "is_generated": 1,
            "generation_expression": "GENERATED ALWAYS AS (A + B)",
            "column_comment": "Computed sum",
        },
    ])
    assert db2_rows[0].get("is_identity") is True
    assert db2_rows[0].get("column_comment") == "Primary identifier"
    assert db2_rows[1].get("is_identity") is False
    assert db2_rows[1].get("generation_expression") == "GENERATED ALWAYS AS (A + B)"
    assert db2_rows[1].get("column_comment") == "Computed sum"

    parsed_id_col = fixture_module._table_column(dict(db2_rows[0]))
    parsed_gen_col = fixture_module._table_column(dict(db2_rows[1]))
    assert parsed_id_col.is_identity is True
    assert parsed_id_col.is_generated is False
    assert parsed_gen_col.is_identity is False
    assert parsed_gen_col.is_generated is True


def test_write_table_fixture_unlinks_stale_shards_before_renaming_tmp(tmp_path: Path) -> None:
    """Stale shards are unlinked before renaming temporary shard files into place."""
    stale_shard = tmp_path / "events.002.jsonl"
    stale_shard.write_text('{"id": 99}\n', encoding="utf-8")

    observed_stale_during_replace: list[bool] = []
    original_replace = Path.replace

    def tracking_replace(self: Path, target: Path) -> Path:
        observed_stale_during_replace.append(stale_shard.exists())
        return original_replace(self, target)

    with patch.object(Path, "replace", tracking_replace):
        fixture_module._write_table_fixture(
            tmp_path, "events", [{"id": 1}, {"id": 2}], compress=False, jsonl=True, max_rows_per_shard=10
        )

    assert observed_stale_during_replace == [False]
    assert (tmp_path / "events.jsonl").exists()
    assert not stale_shard.exists()


def test_sequence_resync_step_planner_is_shared_and_debloated() -> None:
    """Sync and async sequence resync share _plan_sequence_resync_steps without dead _PG_SEQUENCE_DIALECTS."""
    col = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=True,
        identity_always=True,
        sequence_name=None,
        is_generated=False,
    )
    sybase_steps = fixture_module._plan_sequence_resync_steps("users", [col], dialect_name="sybase", family="sybase")
    assert len(sybase_steps) == 1
    assert sybase_steps[0].skip_when_zero is True
    assert (
        sybase_steps[0].statement.replace(fixture_module._NEXT_VAL_PLACEHOLDER, "42")
        == "EXEC sp_chgattribute 'users', 'identity_burn_max', 0, '42'"
    )

    sa_steps = fixture_module._plan_sequence_resync_steps(
        "DBA.users", [col], dialect_name="sqlanywhere", family="sqlanywhere"
    )
    assert len(sa_steps) == 1
    assert sa_steps[0].skip_when_zero is False
    assert (
        sa_steps[0].statement.replace(fixture_module._NEXT_VAL_PLACEHOLDER, "15")
        == "CALL sa_reset_identity('users', 'DBA', 15)"
    )


class _FakeHalfVector:
    """Stub representing pgvector.HalfVector without a numpy tolist() method."""

    def __init__(self, values: list[float]) -> None:
        self._values = values

    def to_list(self) -> list[float]:
        return list(self._values)

    def to_text(self) -> str:
        return "[" + ",".join(str(v) for v in self._values) + "]"


class _FakeSparseVector:
    """Stub representing pgvector.SparseVector with to_list() and to_text()."""

    def __init__(self, values: list[float]) -> None:
        self._values = values

    def to_list(self) -> list[float]:
        return list(self._values)

    def to_text(self) -> str:
        nonzero = [f"{idx}:{val}" for idx, val in enumerate(self._values, start=1) if val != 0.0]
        return f"{{{','.join(nonzero)}}}/{len(self._values)}"


@pytest.mark.parametrize("dialect", ["teradata", "vantage"])
def test_teradata_lob_export_ordering(tmp_path: Path, dialect: str) -> None:
    driver = MagicMock()
    driver.statement_config.dialect = dialect
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": name, "data_type": kind, "is_primary": False}
        for name, kind in [("id", "INTEGER"), ("doc", "JSON"), ("raw", "BLOB"), ("win", "PERIOD(DATE)")]
    ]
    driver.select.return_value = []
    export_table_fixtures_sync(driver, tmp_path, ["docs"], compress=False)
    assert driver.select.call_args.args[0].partition("ORDER BY")[2].strip() == '"id"'
