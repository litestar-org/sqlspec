"""Tests for sqlspec.utils.fixtures module."""

import json
import zipfile
from datetime import time, timedelta, timezone
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

import sqlspec.utils.fixtures as fixture_module
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.utils.fixtures import (
    _FixtureFileReader,
    _FixtureStatementBuilder,
    export_table_fixtures_async,
    export_table_fixtures_sync,
    load_table_fixtures_async,
    load_table_fixtures_sync,
    open_fixture_sync,
    write_fixture_sync,
)
from sqlspec.utils.serializers import from_json, to_json

USER_ROWS: "list[dict[str, Any]]" = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]


def _normalized(rows: "list[dict[str, Any]]") -> "list[dict[str, Any]]":
    return sorted(from_json(to_json(rows)), key=lambda row: row["id"])


def _postgres_mock_driver(columns: "list[dict[str, Any]]") -> MagicMock:
    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.return_value = columns
    return driver


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("P1DT5S", timedelta(days=1, seconds=5)),
        ("-PT86395S", timedelta(days=-1, seconds=5)),
        ("PT7200.000005S", timedelta(hours=2, microseconds=5)),
        ("P2W", timedelta(weeks=2)),
        ("PT1H30M", timedelta(hours=1, minutes=30)),
        ("P0D", timedelta(0)),
        (90, timedelta(seconds=90)),
        (1.5, timedelta(seconds=1, microseconds=500000)),
        (True, True),
        ("1 day", "1 day"),
        ("P", "P"),
        ([0, 1, 0], [0, 1, 0]),
    ],
)
def test_decode_interval(value: Any, expected: Any) -> None:
    """ISO 8601 durations and numbers of seconds decode to timedeltas; other values pass through."""
    assert fixture_module._decode_interval(value) == expected


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ([14, 2, 3_000_000_000], "14 months 2 days 3000000 microseconds"),
        ([0, -1, -5000], "0 months -1 days -5 microseconds"),
        ("P1D", timedelta(days=1)),
        ([1, 2], [1, 2]),
    ],
)
def test_decode_duckdb_interval(value: Any, expected: Any) -> None:
    """DuckDB month-day-nanosecond lists decode to interval text and other values decode like intervals."""
    assert fixture_module._decode_duckdb_interval(value) == expected


def test_interval_and_time_with_time_zone_columns_are_decoded(tmp_path: Path) -> None:
    """PostgreSQL interval and time with time zone values decode to timedelta and offset-aware time."""
    rows = [{"id": 1, "span": "P1DT5.5S", "at": "03:04:05+02:00", "seconds": 30}]
    (tmp_path / "items.json").write_text(json.dumps(rows), encoding="utf-8")
    driver = _postgres_mock_driver([
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "span", "data_type": "interval", "is_primary": False},
        {"column_name": "at", "data_type": "time with time zone", "is_primary": False},
        {"column_name": "seconds", "data_type": "interval second", "is_primary": False},
    ])

    load_table_fixtures_sync(driver, tmp_path)

    assert driver.execute_many.call_args.args[1] == [
        {
            "id": 1,
            "span": timedelta(days=1, seconds=5, microseconds=500000),
            "at": time(3, 4, 5, tzinfo=timezone(timedelta(hours=2))),
            "seconds": timedelta(seconds=30),
        }
    ]


def test_export_load_roundtrip_duckdb_json_scalars_and_objects(tmp_path: Path) -> None:
    """DuckDB JSON columns with scalars, objects, arrays, and NULLs export without double-encoding and reload cleanly."""
    config = DuckDBConfig(connection_config={"database": str(tmp_path / "json_test.duckdb")})
    export_dir = tmp_path / "exported"
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE app_config (id INTEGER PRIMARY KEY, key VARCHAR NOT NULL, val JSON)")
        driver.execute(
            "INSERT INTO app_config VALUES "
            "(1, 'theme', '\"console\"'::JSON), "
            "(2, 'enabled', 'true'::JSON), "
            "(3, 'count', '42'::JSON), "
            "(4, 'meta', '{\"nested\": true}'::JSON), "
            "(5, 'tags', '[\"a\", \"b\"]'::JSON), "
            "(6, 'empty', NULL)"
        )
        before = driver.select("SELECT * FROM app_config ORDER BY id")

        export_table_fixtures_sync(driver, export_dir, ["app_config"], compress=False, jsonl=True)
        exported_rows = [json.loads(line) for line in (export_dir / "app_config.jsonl").read_text().splitlines()]
        assert exported_rows == [
            {"id": 1, "key": "theme", "val": "console"},
            {"id": 2, "key": "enabled", "val": True},
            {"id": 3, "key": "count", "val": 42},
            {"id": 4, "key": "meta", "val": {"nested": True}},
            {"id": 5, "key": "tags", "val": ["a", "b"]},
            {"id": 6, "key": "empty", "val": None},
        ]

        driver.execute("DELETE FROM app_config")
        counts = load_table_fixtures_sync(driver, export_dir, conflict_keys={"app_config": "id"})
        after = driver.select("SELECT * FROM app_config ORDER BY id")

        assert counts == {"app_config": 6}
        assert [json.loads(row["val"]) if row["val"] is not None else None for row in after] == [
            json.loads(row["val"]) if row["val"] is not None else None for row in before
        ]
    config.close_pool()


async def test_export_decodes_json_and_jsonb_string_cells_with_fallback_async(tmp_path: Path) -> None:
    """Async export decodes valid JSON string cells on json/jsonb columns and preserves non-JSON strings."""
    driver = AsyncMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "payload", "data_type": "jsonb", "is_primary": False},
        {"column_name": "raw_json", "data_type": "json", "is_primary": False},
    ]
    driver.select.return_value = [
        {"id": 1, "payload": '{"a": 1}', "raw_json": '"scalar"'},
        {"id": 2, "payload": "not-valid-json", "raw_json": None},
    ]

    await export_table_fixtures_async(driver, tmp_path, ["events"], compress=False)

    assert driver.select.call_args.args[0] == (
        'SELECT "id", CAST("payload" AS TEXT) AS "payload", CAST("raw_json" AS TEXT) AS "raw_json" '
        'FROM "events" ORDER BY "id"'
    )
    exported = json.loads((tmp_path / "events.json").read_text())
    assert exported == [
        {"id": 1, "payload": {"a": 1}, "raw_json": "scalar"},
        {"id": 2, "payload": "not-valid-json", "raw_json": None},
    ]


@pytest.mark.parametrize(
    ("raw_value", "expected_json_text"),
    [
        ("console", '"console"'),
        ("true", '"true"'),
        (True, "true"),
        (42, "42"),
        ({"k": "v"}, '{"k":"v"}'),
        ([1, 2], "[1,2]"),
        ('{"k": "v"}', json.dumps('{"k": "v"}')),
        ("  [1, 2] ", json.dumps("  [1, 2] ")),
        ("{not valid json", '"{not valid json"'),
    ],
)
def test_fixture_json_conversion_preserves_scalar_types(raw_value: Any, expected_json_text: str) -> None:
    """Fixture values represent JSON values, including strings that look like objects or arrays."""
    decoder = fixture_module._column_value_decoder("duckdb", "json")
    assert callable(decoder)
    encoded = decoder(raw_value)
    assert json.loads(encoded) == json.loads(expected_json_text)


def test_conflict_keys_accepts_bare_string_and_ignores_unloaded_tables(tmp_path: Path) -> None:
    """Bare string conflict_keys normalize to single-column tuples and unloaded tables are ignored."""
    (tmp_path / "users.json").write_text(json.dumps(USER_ROWS), encoding="utf-8")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        load_table_fixtures_sync(driver, tmp_path)

        updated = [{"id": 1, "name": "Alice Updated"}, {"id": 2, "name": "Bob"}]
        (tmp_path / "users.json").write_text(json.dumps(updated), encoding="utf-8")
        counts = load_table_fixtures_sync(
            driver, tmp_path, conflict_keys={"users": "id", "unloaded_table": "key", "other_table": ["a", "b"]}
        )

        assert counts == {"users": 2}
        assert _normalized(driver.select("SELECT * FROM users")) == updated
    config.close_pool()


async def test_conflict_keys_accepts_bare_string_and_ignores_unloaded_tables_async(tmp_path: Path) -> None:
    """Async loader normalizes bare string conflict_keys and ignores unloaded tables."""
    (tmp_path / "users.json").write_text(json.dumps(USER_ROWS), encoding="utf-8")
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    async with config.provide_session() as driver:
        await driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        await load_table_fixtures_async(driver, tmp_path)

        updated = [{"id": 1, "name": "Alice Async"}, {"id": 2, "name": "Bob"}]
        (tmp_path / "users.json").write_text(json.dumps(updated), encoding="utf-8")
        counts = await load_table_fixtures_async(
            driver, tmp_path, conflict_keys={"users": "id", "unloaded_table": "key"}
        )

        assert counts == {"users": 2}
        assert _normalized(await driver.select("SELECT * FROM users")) == updated
    await config.close_pool()


def test_conflict_keys_rejects_empty_and_bytes_values(tmp_path: Path) -> None:
    """Empty sequences, empty strings, and bytes in conflict_keys raise before any statement runs."""
    (tmp_path / "users.json").write_text(json.dumps(USER_ROWS), encoding="utf-8")
    driver = _postgres_mock_driver([])

    with pytest.raises(ValueError, match="must not be empty"):
        load_table_fixtures_sync(driver, tmp_path, conflict_keys={"users": []})
    with pytest.raises(ValueError, match="Invalid column name"):
        load_table_fixtures_sync(driver, tmp_path, conflict_keys={"users": ""})
    with pytest.raises(TypeError, match="not bytes"):
        load_table_fixtures_sync(driver, tmp_path, conflict_keys=cast("Any", {"users": b"id"}))


def test_load_table_fixtures_supports_sparse_rows(tmp_path: Path) -> None:
    """Sparse JSONL and JSON rows normalize across the ordered union of columns with None defaults."""
    sparse_lines = [
        json.dumps({"id": 1, "name": "Alice"}),
        json.dumps({"id": 2, "name": "Bob", "bio": "Engineer"}),
        json.dumps({"id": 3, "role": "admin"}),
    ]
    (tmp_path / "profiles.jsonl").write_text("\n".join(sparse_lines) + "\n", encoding="utf-8")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE profiles (id INTEGER PRIMARY KEY, name TEXT, bio TEXT, role TEXT)")

        counts = load_table_fixtures_sync(driver, tmp_path)

        assert counts == {"profiles": 3}
        rows = driver.select("SELECT * FROM profiles ORDER BY id")
        assert rows == [
            {"id": 1, "name": "Alice", "bio": None, "role": None},
            {"id": 2, "name": "Bob", "bio": "Engineer", "role": None},
            {"id": 3, "name": None, "bio": None, "role": "admin"},
        ]
    config.close_pool()


def test_ignore_unknown_columns_strips_extra_columns_and_skips_when_none_remain(tmp_path: Path) -> None:
    """ignore_unknown_columns drops columns missing from table metadata and skips insert if all are unknown."""
    (tmp_path / "users.json").write_text(
        json.dumps([{"id": 1, "name": "Alice", "legacy_flag": True}, {"id": 2, "name": "Bob", "extra": "x"}]),
        encoding="utf-8",
    )
    (tmp_path / "obsolete.json").write_text(json.dumps([{"old_a": 1, "old_b": 2}]), encoding="utf-8")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
        driver.execute("CREATE TABLE obsolete (id INTEGER PRIMARY KEY)")

        counts = load_table_fixtures_sync(
            driver, tmp_path, table_order=["users", "obsolete"], ignore_unknown_columns=True
        )

        assert counts == {"users": 2, "obsolete": 0}
        assert _normalized(driver.select("SELECT * FROM users")) == USER_ROWS
        assert driver.select("SELECT * FROM obsolete") == []
    config.close_pool()


async def test_ignore_unknown_columns_async(tmp_path: Path) -> None:
    """Async loader supports ignore_unknown_columns and still rejects rows with only generated columns."""
    (tmp_path / "users.json").write_text(json.dumps([{"id": 1, "name": "Alice", "removed_col": 99}]), encoding="utf-8")
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    async with config.provide_session() as driver:
        await driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")

        counts = await load_table_fixtures_async(driver, tmp_path, ignore_unknown_columns=True)

        assert counts == {"users": 1}
        assert await driver.select("SELECT * FROM users") == [{"id": 1, "name": "Alice"}]
    await config.close_pool()

    (tmp_path / "users.json").write_text(json.dumps([{"doubled": 2}]), encoding="utf-8")
    mock_driver = _postgres_mock_driver([
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "doubled", "data_type": "integer", "is_generated": True},
    ])
    with pytest.raises(ValueError, match="only contain generated columns"):
        load_table_fixtures_sync(mock_driver, tmp_path, ignore_unknown_columns=True)


def test_exclude_update_columns_omits_columns_from_upsert_and_falls_back_to_do_nothing(tmp_path: Path) -> None:
    """exclude_update_columns preserves specified columns on conflict and falls back to DO NOTHING when all are excluded."""
    initial = [{"id": 1, "name": "Alice", "created_at": "2024-01-01"}]
    updated = [{"id": 1, "name": "Alice Updated", "created_at": "2099-01-01"}]
    (tmp_path / "users.json").write_text(json.dumps(initial), encoding="utf-8")
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with config.provide_session() as driver:
        driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL)")
        load_table_fixtures_sync(driver, tmp_path)

        (tmp_path / "users.json").write_text(json.dumps(updated), encoding="utf-8")
        load_table_fixtures_sync(driver, tmp_path, conflict_keys={"users": "id"}, exclude_update_columns=["created_at"])
        assert driver.select("SELECT * FROM users") == [{"id": 1, "name": "Alice Updated", "created_at": "2024-01-01"}]

        second_update = [{"id": 1, "name": "Ignored Name", "created_at": "2099-01-01"}]
        (tmp_path / "users.json").write_text(json.dumps(second_update), encoding="utf-8")
        load_table_fixtures_sync(
            driver,
            tmp_path,
            conflict_keys={"users": "id"},
            exclude_update_columns={"users": ["name", "created_at"], "other_table": "created_at"},
        )
        assert driver.select("SELECT * FROM users") == [{"id": 1, "name": "Alice Updated", "created_at": "2024-01-01"}]
    config.close_pool()


async def test_exclude_update_columns_async_and_validation(tmp_path: Path) -> None:
    """Async loader supports per-table bare string exclude_update_columns and validates invalid inputs."""
    (tmp_path / "users.json").write_text(
        json.dumps([{"id": 1, "name": "Alice", "created_at": "2024-01-01"}]), encoding="utf-8"
    )
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    async with config.provide_session() as driver:
        await driver.execute(
            "CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL, created_at TEXT NOT NULL)"
        )
        await load_table_fixtures_async(driver, tmp_path)

        (tmp_path / "users.json").write_text(
            json.dumps([{"id": 1, "name": "Alicia", "created_at": "2099-01-01"}]), encoding="utf-8"
        )
        await load_table_fixtures_async(
            driver, tmp_path, conflict_keys={"users": "id"}, exclude_update_columns={"users": "created_at"}
        )
        assert await driver.select("SELECT * FROM users") == [{"id": 1, "name": "Alicia", "created_at": "2024-01-01"}]

        with pytest.raises(TypeError, match="exclude_update_columns"):
            await load_table_fixtures_async(driver, tmp_path, exclude_update_columns="created_at")
        with pytest.raises(ValueError, match="Invalid column name"):
            await load_table_fixtures_async(driver, tmp_path, exclude_update_columns=["bad col"])
    await config.close_pool()


@pytest.mark.parametrize("config_type", [SqliteConfig, DuckDBConfig])
def test_json_fixture_roundtrip_preserves_string_scalar_types(
    tmp_path: Path, config_type: type[SqliteConfig] | type[DuckDBConfig]
) -> None:
    values = ["true", "42", "null", "[1, 2]", '{"key": 1}', True, 42, [1, 2], {"key": 1}, None]
    config = config_type(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE json_values (id INTEGER PRIMARY KEY, payload JSON)")
            driver.execute_many(
                "INSERT INTO json_values (id, payload) VALUES (:id, :payload)",
                [
                    {"id": index, "payload": None if value is None else json.dumps(value)}
                    for index, value in enumerate(values)
                ],
            )
            export_table_fixtures_sync(driver, tmp_path, ["json_values"], compress=False)
            assert [row["payload"] for row in json.loads((tmp_path / "json_values.json").read_text())] == values
            driver.execute("DELETE FROM json_values")
            load_table_fixtures_sync(driver, tmp_path)
            loaded = driver.select("SELECT CAST(payload AS TEXT) AS payload FROM json_values ORDER BY id")
            assert [None if row["payload"] is None else json.loads(row["payload"]) for row in loaded] == values
    finally:
        config.close_pool()


def test_ignore_unknown_fixture_columns_uses_exact_quoted_names(tmp_path: Path) -> None:
    (tmp_path / "users.json").write_text(json.dumps([{"id": 1, "Name": "wrong column"}]), encoding="utf-8")
    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "integer", "is_primary": True},
        {"column_name": "name", "data_type": "text", "is_primary": False},
    ]

    assert load_table_fixtures_sync(driver, tmp_path, ignore_unknown_columns=True) == {"users": 1}
    assert driver.execute_many.call_args.args[1] == [{"id": 1}]


@pytest.mark.parametrize("bad_name", ["../secret", "sub/table", "..\\secret", "", ".", ".."])
def test_fixture_name_rejects_path_traversal(tmp_path: Path, bad_name: str) -> None:
    """open_fixture_sync and write_fixture_sync reject fixture names with path separators or traversal."""
    with pytest.raises(ValueError, match="Invalid fixture name"):
        open_fixture_sync(tmp_path, bad_name)
    with pytest.raises(ValueError, match="Invalid fixture name"):
        write_fixture_sync(str(tmp_path), bad_name, [{"id": 1}])


def test_read_compressed_file_rejects_oversized_zip_member(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """_read_compressed_file rejects ZIP members larger than _MAX_ZIP_FIXTURE_BYTES."""
    zip_file = tmp_path / "bomb.json.zip"
    with zipfile.ZipFile(zip_file, "w") as zf:
        zf.writestr("bomb.json", json.dumps([{"id": 1, "payload": "x" * 200}]))

    monkeypatch.setattr(fixture_module, "_MAX_ZIP_FIXTURE_BYTES", 50)
    with pytest.raises(ValueError, match="exceeds maximum allowed size"):
        _FixtureFileReader.read_compressed_file(zip_file)


def test_postgres_table_columns_falls_back_to_current_schema() -> None:
    """Unqualified PostgreSQL table column lookup falls back to SELECT current_schema() when initial lookup is empty."""
    driver = MagicMock()
    driver.statement_config.dialect = "postgres"
    driver.select_value_or_none.return_value = "tenant_a"
    driver.data_dictionary.get_columns.side_effect = [
        [],
        [{"column_name": "id", "data_type": "integer", "is_primary": True}],
    ]

    cols = fixture_module._table_columns_sync(driver, "postgres", "users")
    assert len(cols) == 1
    assert cols[0].name == "id"
    assert driver.data_dictionary.get_columns.call_count == 2
    assert driver.data_dictionary.get_columns.call_args_list[1].kwargs["schema"] == '"tenant_a"'


def test_table_insert_statement_overriding_system_value_does_not_corrupt_conflict_clause() -> None:
    """OVERRIDING SYSTEM VALUE insertion targets only the top-level column list boundary."""
    cols = [
        fixture_module._TableColumn(
            name="id",
            data_type="integer",
            is_primary=True,
            is_identity=True,
            identity_always=True,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="note",
            data_type="text",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    stmt = _FixtureStatementBuilder("postgres", "postgres").insert_statement(
        table="users", columns=["id", "note"], conflict_keys=(("id",),), table_columns=cols
    )
    assert isinstance(stmt, str)
    assert stmt.count("OVERRIDING SYSTEM VALUE") == 1
    assert ") OVERRIDING SYSTEM VALUE VALUES (" in stmt


def test_sequence_resync_dialect_qualification() -> None:
    """Sequence resync enables for supported dialects and disables for unsupported ones."""
    assert fixture_module._dialect_family("cockroach") == "postgres"
    assert fixture_module._dialect_family("cockroachdb") == "postgres"
    assert fixture_module._sequence_resync_enabled(True, "postgres", "postgres") is True
    assert fixture_module._sequence_resync_enabled(True, "cockroach", "postgres") is True
    assert fixture_module._sequence_resync_enabled(True, "cockroachdb", "postgres") is True
    assert fixture_module._sequence_resync_enabled(True, "oracle", "oracle") is True
    assert fixture_module._sequence_resync_enabled(True, "tsql", "tsql") is True
    assert fixture_module._sequence_resync_enabled(True, "mssql", "tsql") is True
    assert fixture_module._sequence_resync_enabled(True, "sqlite", "sqlite") is True
    assert fixture_module._sequence_resync_enabled(True, "db2", "db2") is True
    assert fixture_module._sequence_resync_enabled(True, "mysql", "mysql") is True
    assert fixture_module._sequence_resync_enabled(True, "mariadb", "mysql") is True
    assert fixture_module._sequence_resync_enabled(True, "duckdb", "duckdb") is True
    assert fixture_module._sequence_resync_enabled(True, "spanner", "spanner") is False
    assert fixture_module._sequence_resync_enabled(True, "bigquery", "bigquery") is False


def test_sequence_resync_statements_cross_dialect() -> None:
    """_sequence_resync_statements generates appropriate DDL and DML across supported dialects."""
    col_seq = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=False,
        identity_always=False,
        sequence_name="users_id_seq",
        is_generated=False,
    )
    col_ident = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=True,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )

    stmts_pg = fixture_module._sequence_resync_statements(
        "users", [col_seq], dialect_name="postgres", family="postgres"
    )
    assert len(stmts_pg) == 1
    assert "pg_catalog.pg_sequence" in stmts_pg[0][0]
    assert stmts_pg[0][1] == {"sequence_name": "users_id_seq"}

    stmts_crdb = fixture_module._sequence_resync_statements(
        "users", [col_seq], dialect_name="cockroach", family="postgres"
    )
    assert len(stmts_crdb) == 1
    assert 'setval(CAST(:sequence_name AS text), coalesce(max("id"), 1)' in stmts_crdb[0][0]
    assert stmts_crdb[0][1] == {"sequence_name": "users_id_seq"}

    stmts_ora = fixture_module._sequence_resync_statements("users", [col_ident], dialect_name="oracle", family="oracle")
    assert len(stmts_ora) == 1
    assert (
        stmts_ora[0][0] == 'ALTER TABLE "users" MODIFY ("id" GENERATED BY DEFAULT AS IDENTITY (START WITH LIMIT VALUE))'
    )
    assert stmts_ora[0][1] == {}

    col_ora_always = fixture_module._TableColumn(
        name="id",
        data_type="number",
        is_primary=True,
        is_identity=True,
        identity_always=True,
        sequence_name="ISEQ$$_1",
        is_generated=False,
    )
    stmts_ora_always = fixture_module._sequence_resync_statements(
        "users", [col_ora_always], dialect_name="oracle", family="oracle"
    )
    assert (
        stmts_ora_always[0][0]
        == 'ALTER TABLE "users" MODIFY ("id" GENERATED ALWAYS AS IDENTITY (START WITH LIMIT VALUE))'
    )

    col_ora_on_null = fixture_module._TableColumn(
        name="id",
        data_type="number",
        is_primary=True,
        is_identity=True,
        identity_always=False,
        sequence_name="ISEQ$$_2",
        is_generated=False,
        identity_on_null=True,
    )
    stmts_ora_on_null = fixture_module._sequence_resync_statements(
        "users", [col_ora_on_null], dialect_name="oracle", family="oracle"
    )
    assert (
        stmts_ora_on_null[0][0]
        == 'ALTER TABLE "users" MODIFY ("id" GENERATED BY DEFAULT ON NULL AS IDENTITY (START WITH LIMIT VALUE))'
    )

    stmts_duckdb = fixture_module._sequence_resync_statements(
        "users", [col_seq], dialect_name="duckdb", family="duckdb"
    )
    assert len(stmts_duckdb) == 1
    assert "count(nextval(" in stmts_duckdb[0][0]
    assert stmts_duckdb[0][1] == {
        "sequence_schema": "main",
        "sequence_name": "users_id_seq",
        "quoted_seq": '"main"."users_id_seq"',
    }

    assert "database_name = current_database()" in stmts_duckdb[0][0]
    assert fixture_module._sequence_resync_statements("users", [col_ident], dialect_name="tsql", family="tsql") == []

    stmts_sqlite = fixture_module._sequence_resync_statements(
        "users", [col_seq], dialect_name="sqlite", family="sqlite"
    )
    assert len(stmts_sqlite) == 1
    assert "UPDATE sqlite_sequence SET seq" in stmts_sqlite[0][0]
    assert stmts_sqlite[0][1] == {"table_name": "users"}

    stmts_sqlite_attached = fixture_module._sequence_resync_statements(
        "aux.users", [col_seq], dialect_name="sqlite", family="sqlite"
    )
    assert len(stmts_sqlite_attached) == 1
    assert 'UPDATE "aux".sqlite_sequence SET seq' in stmts_sqlite_attached[0][0]
    assert '"aux".sqlite_sequence.name = :table_name' in stmts_sqlite_attached[0][0]
    assert stmts_sqlite_attached[0][1] == {"table_name": "users"}


def test_resync_table_sequences_dynamic_db2_and_mysql() -> None:
    """Dynamic two-phase sequence resync queries max value and executes restart DDL on Db2 and MySQL."""
    col_ident = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=True,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )
    col_pk = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=False,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )

    mock_db2 = MagicMock()
    mock_db2.select_value.return_value = 42
    fixture_module._resync_table_sequences_sync(mock_db2, "db2", "db2", "users", [col_ident])
    mock_db2.execute.assert_called_with('ALTER TABLE "users" ALTER COLUMN "id" RESTART WITH 42')

    mock_mysql = MagicMock()
    mock_mysql.select_value.return_value = 100
    fixture_module._resync_table_sequences_sync(mock_mysql, "mysql", "mysql", "users", [col_ident])
    mock_mysql.select_value.assert_called_with("SELECT coalesce(max(`id`), 0) + 1 FROM `users`")
    mock_mysql.execute.assert_called_with("ALTER TABLE `users` AUTO_INCREMENT = 100")

    mock_mysql_non_ident = MagicMock()
    fixture_module._resync_table_sequences_sync(mock_mysql_non_ident, "mysql", "mysql", "users", [col_pk])
    mock_mysql_non_ident.select_value.assert_not_called()
    mock_mysql_non_ident.execute.assert_not_called()

    mock_tsql = MagicMock()
    mock_tsql.select_value.return_value = 42
    fixture_module._resync_table_sequences_sync(mock_tsql, "tsql", "mssql", "dbo.users", [col_ident])
    mock_tsql.select_value.assert_called_with("SELECT coalesce(max([id]), 0) FROM [dbo].[users]")
    mock_tsql.execute.assert_called_with("DBCC CHECKIDENT ('[dbo].[users]', RESEED, 42)")

    col_uuid_pk = fixture_module._TableColumn(
        name="id",
        data_type="varchar",
        is_primary=True,
        is_identity=False,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )
    mock_mysql_uuid = MagicMock()
    fixture_module._resync_table_sequences_sync(mock_mysql_uuid, "mysql", "mysql", "users", [col_uuid_pk])
    mock_mysql_uuid.select_value.assert_not_called()
    mock_mysql_uuid.execute.assert_not_called()
    assert fixture_module._sequence_resync_statements("users", [col_uuid_pk], "sqlite", "sqlite") == []

    col_pg_ident_no_seq = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=True,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )
    stmts_pg = fixture_module._sequence_resync_statements("users", [col_pg_ident_no_seq], "postgres", "postgres")
    assert len(stmts_pg) == 1
    assert "pg_get_serial_sequence(:table_name, :column_name)" in stmts_pg[0][0]
    assert stmts_pg[0][1] == {"table_name": '"users"', "column_name": "id"}


@pytest.mark.parametrize("dialect", ("snowflake", "bigquery"))
def test_multi_key_merge_preserves_pk_skip_when_is_primary_absent(dialect: str) -> None:
    """Multi-key MERGE skips the first conflict key set when catalog rows omit is_primary."""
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
            name="code",
            data_type="varchar",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="name",
            data_type="varchar",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    updatable = fixture_module._FixtureStatementBuilder(dialect, dialect)._updatable_columns(
        ["id", "code", "name"], (("id",), ("code",)), cols
    )
    assert "id" not in updatable
    assert "name" in updatable


def test_resync_escapes_single_quotes_and_braces_in_identifiers() -> None:
    """Sequence resync escapes single quotes in MSSQL literals and leaves braces untouched."""
    col = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=True,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )
    tsql_steps = fixture_module._plan_sequence_resync_steps("o'hare", [col], dialect_name="mssql", family="tsql")
    assert tsql_steps[0].statement == f"DBCC CHECKIDENT ('[o''hare]', RESEED, {fixture_module._NEXT_VAL_PLACEHOLDER})"

    mock_driver = MagicMock()
    mock_driver.select_value.return_value = 9
    fixture_module._resync_table_sequences_sync(mock_driver, "tsql", "mssql", "tbl{x}", [col])
    mock_driver.execute.assert_called_once_with("DBCC CHECKIDENT ('[tbl{x}]', RESEED, 9)")


@pytest.mark.parametrize("is_async", (False, True))
async def test_load_table_fixtures_detects_mariadb_for_vector_columns(tmp_path: Path, is_async: bool) -> None:
    """MySQL adapter drivers connected to MariaDB emit VEC_FromText for vector columns."""
    from unittest.mock import AsyncMock

    from sqlspec.data_dictionary import MetadataCapabilityProfile
    from sqlspec.utils.fixtures import load_table_fixtures_async, load_table_fixtures_sync

    fixture_file = tmp_path / "docs.json"
    fixture_file.write_text('[{"id": 1, "vec": [0.1, 0.2]}]', encoding="utf-8")
    columns = [
        {"column_name": "id", "data_type": "int", "is_primary": True},
        {"column_name": "vec", "data_type": "vector", "is_primary": False},
    ]
    profile = MetadataCapabilityProfile("mariadb", adapter="fake", capabilities=())
    driver = MagicMock()
    driver.statement_config.dialect = "mysql"
    driver.data_dictionary.dialect = "mysql"
    if is_async:
        driver.data_dictionary.get_columns = AsyncMock(return_value=columns)
        driver.data_dictionary.get_metadata_capabilities = AsyncMock(return_value=profile)
        driver.execute_many = AsyncMock()
        await load_table_fixtures_async(driver, tmp_path)
    else:
        driver.data_dictionary.get_columns.return_value = columns
        driver.data_dictionary.get_metadata_capabilities.return_value = profile
        load_table_fixtures_sync(driver, tmp_path)

    rendered_sql = driver.execute_many.call_args.args[0]
    assert "VEC_FROMTEXT" in rendered_sql.upper()
    assert "STRING_TO_VECTOR" not in rendered_sql.upper()


@pytest.mark.parametrize("is_async", (False, True))
async def test_export_table_fixtures_uses_effective_dialect_name(tmp_path: Path, is_async: bool) -> None:
    """export_table_fixtures uses data_dictionary.dialect when refining wire-compatible drivers."""
    from unittest.mock import AsyncMock

    from sqlspec.utils.fixtures import export_table_fixtures_async, export_table_fixtures_sync

    driver = MagicMock()
    driver.statement_config.dialect = None
    driver.data_dictionary.dialect = "mariadb"
    columns = [{"column_name": "id", "data_type": "int", "is_primary": True}]
    if is_async:
        driver.data_dictionary.get_columns = AsyncMock(return_value=columns)
        driver.select = AsyncMock(return_value=[])
        await export_table_fixtures_async(driver, tmp_path, ["items"], compress=False)
    else:
        driver.data_dictionary.get_columns.return_value = columns
        driver.select.return_value = []
        export_table_fixtures_sync(driver, tmp_path, ["items"], compress=False)

    assert "SELECT * FROM `items`" in driver.select.call_args.args[0]


@pytest.mark.parametrize("is_async", (False, True))
async def test_resync_skips_schema_qualified_missing_sqlite_sequence(is_async: bool) -> None:
    """Missing schema-qualified sqlite_sequence tables are skipped without raising."""
    from unittest.mock import AsyncMock

    col = fixture_module._TableColumn(
        name="id",
        data_type="integer",
        is_primary=True,
        is_identity=True,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )
    driver = MagicMock()
    err = RuntimeError("no such table: aux.sqlite_sequence")
    if is_async:
        driver.execute = AsyncMock(side_effect=err)
        await fixture_module._resync_table_sequences_async(driver, "sqlite", "sqlite", "aux.users", [col])
    else:
        driver.execute.side_effect = err
        fixture_module._resync_table_sequences_sync(driver, "sqlite", "sqlite", "aux.users", [col])
    driver.execute.assert_called_once()


@pytest.mark.parametrize("is_async", (False, True))
async def test_load_table_fixtures_empty_first_shard_still_detects_mariadb(tmp_path: Path, is_async: bool) -> None:
    """An empty first fixture shard must not pin insert_dialect to mysql before inspecting later shards."""
    from unittest.mock import AsyncMock

    from sqlspec.data_dictionary import MetadataCapabilityProfile
    from sqlspec.utils.fixtures import load_table_fixtures_async, load_table_fixtures_sync

    (tmp_path / "docs.0001.json").write_text("[]", encoding="utf-8")
    (tmp_path / "docs.0002.json").write_text('[{"id": 1, "vec": [0.1, 0.2]}]', encoding="utf-8")
    columns = [
        {"column_name": "id", "data_type": "int", "is_primary": True},
        {"column_name": "vec", "data_type": "vector", "is_primary": False},
    ]
    profile = MetadataCapabilityProfile("mariadb", adapter="fake", capabilities=())
    driver = MagicMock()
    driver.statement_config.dialect = "mysql"
    driver.data_dictionary.dialect = "mysql"
    if is_async:
        driver.data_dictionary.get_columns = AsyncMock(return_value=columns)
        driver.data_dictionary.get_metadata_capabilities = AsyncMock(return_value=profile)
        driver.execute_many = AsyncMock()
        loaded = await load_table_fixtures_async(driver, tmp_path)
    else:
        driver.data_dictionary.get_columns.return_value = columns
        driver.data_dictionary.get_metadata_capabilities.return_value = profile
        loaded = load_table_fixtures_sync(driver, tmp_path)

    assert loaded == {"docs": 1}
    rendered_sql = driver.execute_many.call_args.args[0]
    assert "VEC_FROMTEXT" in rendered_sql.upper()
    assert "STRING_TO_VECTOR" not in rendered_sql.upper()
