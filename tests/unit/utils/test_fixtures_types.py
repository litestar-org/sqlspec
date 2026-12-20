"""Tests for sqlspec.utils.fixtures module."""

import gzip
import json
from pathlib import Path
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock, call

import pytest

import sqlspec.utils.fixtures as fixture_module
from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.data_dictionary._types import VersionInfo
from sqlspec.exceptions import UniqueViolationError
from sqlspec.utils.fixtures import (
    _FixtureFileReader,
    _FixtureStatementBuilder,
    load_table_fixtures_async,
    load_table_fixtures_sync,
)
from sqlspec.utils.serializers import to_json


@pytest.mark.parametrize("type_label", ["BYTE", "VARBYTE", "BYTE(16)", "VARBYTE(64)"])
def test_teradata_byte_and_varbyte_columns_decode_base64_payloads(type_label: str) -> None:
    import base64

    encoded = base64.b64encode(b"\x01\x02\xff").decode("ascii")
    col = fixture_module._TableColumn(
        name="payload",
        data_type=type_label,
        is_primary=False,
        is_identity=False,
        identity_always=False,
        sequence_name=None,
        is_generated=False,
    )
    rows: list[dict[str, Any]] = [{"payload": encoded}]
    fixture_module._decode_row_values(rows, "teradata", [col])
    assert rows == [{"payload": b"\x01\x02\xff"}]


def test_snowflake_fixture_variant_insert_uses_parse_json_select(tmp_path: Path) -> None:
    from sqlspec.adapters.snowflake import SnowflakeDriver

    class Cursor:
        def __init__(self, connection: Any) -> None:
            self.connection = connection
            self.description = [
                ("schema_name", 2, None, None, None, None, False),
                ("table_name", 2, None, None, None, None, False),
                ("column_name", 2, None, None, None, None, False),
                ("data_type", 2, None, None, None, None, False),
                ("ordinal_position", 0, None, None, 18, 0, False),
            ]
            self.rowcount = 1
            self.session_scope = False

        def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> None:
            self.connection.calls.append((sql, parameters))
            self.session_scope = "CURRENT_DATABASE()" in sql
            if self.session_scope:
                self.description = [
                    ("database_name", 2, None, None, None, None, True),
                    ("schema_name", 2, None, None, None, None, True),
                ]
            if sql.startswith("INSERT"):
                identifier, payload, items, object_value = parameters
                self.connection.rows.append({
                    "id": identifier,
                    "payload": json.loads(payload) if payload is not None else None,
                    "items": json.loads(items) if items is not None else None,
                    "object": json.loads(object_value) if object_value is not None else None,
                })

        def fetchall(self) -> list[tuple[Any, ...]]:
            if self.session_scope:
                return [("APP_DB", "PUBLIC")]
            return [
                ("PUBLIC", "records", "id", "NUMBER", 1),
                ("PUBLIC", "records", "payload", "VARIANT", 2),
                ("PUBLIC", "records", "items", "ARRAY", 3),
                ("PUBLIC", "records", "object", "OBJECT", 4),
            ]

        def executemany(self, sql: str, parameters: Any) -> None:
            from snowflake.connector.errors import NotSupportedError

            raise NotSupportedError(msg="Snowflake INSERT SELECT does not support array binding")

        def close(self) -> None:
            return None

    class Connection:
        def __init__(self) -> None:
            self.calls: list[tuple[str, Any]] = []
            self.rows: list[dict[str, Any]] = []

        def cursor(self) -> Cursor:
            return Cursor(self)

    expected_rows = [
        {"id": 1, "payload": {"k": 1}, "items": ["a"], "object": None},
        {"id": 2, "payload": None, "items": [], "object": {"ok": True}},
    ]
    (tmp_path / "records.json").write_text(json.dumps(expected_rows), encoding="utf-8")
    connection = Connection()
    loaded = load_table_fixtures_sync(SnowflakeDriver(connection), tmp_path, tables=["records"])
    assert loaded == {"records": 2}
    assert connection.rows == expected_rows
    inserts = [statement for statement, _ in connection.calls if statement.startswith("INSERT")]
    assert inserts == [
        'INSERT INTO "records" ("id", "payload", "items", "object") SELECT ?, PARSE_JSON(?), PARSE_JSON(?), PARSE_JSON(?)',
        'INSERT INTO "records" ("id", "payload", "items", "object") SELECT ?, PARSE_JSON(?), PARSE_JSON(?), PARSE_JSON(?)',
    ]


def test_read_compressed_file_enforces_gzip_size_limit(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """_read_compressed_file rejects gzip streams whose uncompressed payload exceeds _MAX_ZIP_FIXTURE_BYTES."""
    monkeypatch.setattr(fixture_module, "_MAX_ZIP_FIXTURE_BYTES", 64)
    gz_file = tmp_path / "oversized.json.gz"
    with gzip.open(gz_file, "wb") as handle:
        handle.write(b"x" * 128)

    with pytest.raises(ValueError, match="exceeds maximum allowed size"):
        _FixtureFileReader.read_compressed_file(gz_file)


@pytest.mark.parametrize(
    ("default_expr", "expected"),
    [
        ("nextval('public.users_id_seq'::regclass)", "public.users_id_seq"),
        ('nextval(\'"public"."users_id_seq"\'::regclass)', "public.users_id_seq"),
        ("nextval('users_id_seq')", "users_id_seq"),
        ("nextval('users_id_seq); SELECT 1'::regclass)", None),
        ("nextval('bad space seq'::regclass)", None),
    ],
)
def test_extract_sequence_from_default_validates_single_quoted_names(default_expr: str, expected: str | None) -> None:
    """_extract_sequence_from_default accepts valid identifiers and rejects arbitrary expressions."""
    assert fixture_module._extract_sequence_from_default(default_expr) == expected


@pytest.mark.parametrize(("json_type", "expected_cast"), [("jsonb", "JSONB"), ("json", "JSON")])
def test_postgres_fixture_insert_statement_casts_json_placeholders_via_text(json_type: str, expected_cast: str) -> None:
    """PostgreSQL JSON and JSONB fixture inserts wrap placeholders in CAST(CAST(:col AS TEXT) AS JSON/JSONB)."""
    columns = [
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
            name="payload",
            data_type=json_type,
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    sql_text = _FixtureStatementBuilder("postgres", "postgres").insert_statement(
        "events", ["id", "payload"], (), columns
    )
    assert sql_text == (
        f'INSERT INTO "events" ("id", "payload") VALUES (%(id)s, CAST(CAST(%(payload)s AS TEXT) AS {expected_cast}))'
    )


def test_fixture_insert_sanitizes_placeholder_names_for_special_columns() -> None:
    """Fixture INSERT builder sanitizes columns containing spaces or punctuation while remapping row dicts."""
    columns = [
        fixture_module._TableColumn(
            name="first name",
            data_type="text",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="first-name",
            data_type="text",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]
    sql_text = _FixtureStatementBuilder("sqlite", "sqlite").insert_statement(
        "users", ["first name", "first-name"], (), columns
    )
    assert ":first_name" in sql_text
    assert ":first_name_2" in sql_text

    recorded: list[tuple[str, Any]] = []

    class _FakeDriver:
        def execute(self, *_args: Any) -> None:
            return None

        def execute_many(self, stmt: str, batch: list[dict[str, Any]]) -> None:
            recorded.append((stmt, batch))

    count = fixture_module._insert_table_rows_sync(
        cast("Any", _FakeDriver()),
        "sqlite",
        "sqlite",
        "users",
        [{"first name": "Ada", "first-name": "Lovelace"}],
        columns,
        (),
        set(),
        10,
    )
    assert count == 1
    assert recorded[0][1] == [{"first_name": "Ada", "first_name_2": "Lovelace"}]


@pytest.mark.parametrize(
    ("raw_keys", "expected"),
    [
        ("id", (("id",),)),
        (["id"], (("id",),)),
        (("scope_id", "rule_key"), (("scope_id", "rule_key"),)),
        ((("id",),), (("id",),)),
        ((("id",), ("scope_id", "rule_key")), (("id",), ("scope_id", "rule_key"))),
        ([["id"], ["scope_id", "rule_key"], ["id"]], (("id",), ("scope_id", "rule_key"))),
    ],
    ids=["single-str", "single-list", "composite", "nested-single", "multi-key", "dedup-multi-key"],
)
def test_normalize_conflict_keys_accepts_single_composite_and_multi_key_forms(
    raw_keys: Any, expected: "tuple[tuple[str, ...], ...]"
) -> None:
    """_normalize_conflict_keys normalizes string, composite, and multi-key-set forms."""
    assert fixture_module._normalize_conflict_keys(raw_keys, "conflict_keys['app_rules']") == expected


@pytest.mark.parametrize(
    ("raw_keys", "exc_type"),
    [
        ("", ValueError),
        ([], ValueError),
        ((("id",), ()), ValueError),
        (b"id", TypeError),
        ((("id",), b"email"), TypeError),
        (("id", ("scope_id", "rule_key")), TypeError),
        ((("id",), ("scope_id", 123)), TypeError),
        (123, TypeError),
        ((("id",), ("bad-col; DROP",)), ValueError),
    ],
    ids=[
        "empty-str",
        "empty-list",
        "empty-nested",
        "bytes",
        "nested-bytes",
        "mixed-str-and-seq",
        "non-str-in-set",
        "int-value",
        "unsafe-identifier",
    ],
)
def test_normalize_conflict_keys_rejects_invalid_shapes(raw_keys: Any, exc_type: type[Exception]) -> None:
    """Invalid conflict_keys shapes raise ValueError or TypeError."""
    with pytest.raises(exc_type):
        fixture_module._normalize_conflict_keys(raw_keys, "conflict_keys['app_rules']")


def _app_rule_columns() -> "list[fixture_module._TableColumn]":
    return [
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
            name="scope_id",
            data_type="integer",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="rule_key",
            data_type="text",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="enabled",
            data_type="boolean",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
    ]


@pytest.mark.parametrize(
    ("dialect", "family", "expected_sql"),
    [
        (
            "postgres",
            "postgres",
            (
                'MERGE INTO "app_rules" AS "target" USING (SELECT 1 AS "one") AS "src" '
                'ON ("target"."id" = %(id)s) OR ("target"."scope_id" = %(scope_id)s AND "target"."rule_key" = %(rule_key)s) '
                'WHEN MATCHED THEN UPDATE SET "scope_id" = %(scope_id)s, "rule_key" = %(rule_key)s, "enabled" = %(enabled)s '
                'WHEN NOT MATCHED THEN INSERT ("id", "scope_id", "rule_key", "enabled") '
                "VALUES (%(id)s, %(scope_id)s, %(rule_key)s, %(enabled)s)"
            ),
        ),
        (
            "duckdb",
            "duckdb",
            (
                'MERGE INTO "app_rules" AS "target" USING (SELECT 1 AS "one") AS "src" '
                'ON ("target"."id" = $id) OR ("target"."scope_id" = $scope_id AND "target"."rule_key" = $rule_key) '
                'WHEN MATCHED THEN UPDATE SET "scope_id" = $scope_id, "rule_key" = $rule_key, "enabled" = $enabled '
                'WHEN NOT MATCHED THEN INSERT ("id", "scope_id", "rule_key", "enabled") '
                "VALUES ($id, $scope_id, $rule_key, $enabled)"
            ),
        ),
        (
            "sqlite",
            "sqlite",
            (
                'INSERT INTO "app_rules" ("id", "scope_id", "rule_key", "enabled") '
                "VALUES (:id, :scope_id, :rule_key, :enabled) "
                'ON CONFLICT("id") DO UPDATE SET "scope_id" = "excluded"."scope_id", '
                '"rule_key" = "excluded"."rule_key", "enabled" = "excluded"."enabled" '
                'ON CONFLICT("scope_id", "rule_key") DO UPDATE SET "enabled" = "excluded"."enabled"'
            ),
        ),
        (
            "mysql",
            "mysql",
            (
                "INSERT INTO `app_rules` (`id`, `scope_id`, `rule_key`, `enabled`) "
                "VALUES (:id, :scope_id, :rule_key, :enabled) "
                "ON DUPLICATE KEY UPDATE `scope_id` = VALUES(`scope_id`), "
                "`rule_key` = VALUES(`rule_key`), `enabled` = VALUES(`enabled`)"
            ),
        ),
        (
            "oracle",
            "oracle",
            (
                'MERGE INTO "app_rules" "target" USING ('
                'SELECT "match".ROWID AS "__sqlspec_rowid" FROM DUAL LEFT JOIN "app_rules" "match" '
                'ON ("match"."id" = :id) OR ("match"."scope_id" = :scope_id AND "match"."rule_key" = :rule_key)'
                ') "src" ON ("target".ROWID = "src"."__sqlspec_rowid") '
                'WHEN MATCHED THEN UPDATE SET "scope_id" = :scope_id, "rule_key" = :rule_key, "enabled" = :enabled '
                'WHEN NOT MATCHED THEN INSERT ("id", "scope_id", "rule_key", "enabled") '
                "VALUES (:id, :scope_id, :rule_key, :enabled)"
            ),
        ),
        (
            "tsql",
            "tsql",
            (
                "MERGE INTO [app_rules] AS [target] USING (SELECT 1 AS [one]) AS [src] "
                "ON ([target].[id] = :id) OR ([target].[scope_id] = :scope_id AND [target].[rule_key] = :rule_key) "
                "WHEN MATCHED THEN UPDATE SET [scope_id] = :scope_id, [rule_key] = :rule_key, [enabled] = :enabled "
                "WHEN NOT MATCHED THEN INSERT ([id], [scope_id], [rule_key], [enabled]) "
                "VALUES (:id, :scope_id, :rule_key, :enabled);"
            ),
        ),
        (
            "db2",
            "db2",
            (
                'MERGE INTO "app_rules" AS "target" USING (SELECT 1 AS "one" FROM SYSIBM.SYSDUMMY1) AS "src" '
                'ON ("target"."id" = :id) OR ("target"."scope_id" = :scope_id AND "target"."rule_key" = :rule_key) '
                'WHEN MATCHED THEN UPDATE SET "scope_id" = :scope_id, "rule_key" = :rule_key, "enabled" = :enabled '
                'WHEN NOT MATCHED THEN INSERT ("id", "scope_id", "rule_key", "enabled") '
                "VALUES (:id, :scope_id, :rule_key, :enabled)"
            ),
        ),
        (
            "bigquery",
            "bigquery",
            (
                "MERGE INTO `app_rules` AS `target` USING (SELECT 1 AS `one`) AS `src` "
                "ON (`target`.`id` = @id) OR (`target`.`scope_id` = @scope_id AND `target`.`rule_key` = @rule_key) "
                "WHEN MATCHED THEN UPDATE SET `scope_id` = @scope_id, `rule_key` = @rule_key, `enabled` = @enabled "
                "WHEN NOT MATCHED THEN INSERT (`id`, `scope_id`, `rule_key`, `enabled`) "
                "VALUES (@id, @scope_id, @rule_key, @enabled)"
            ),
        ),
        (
            "snowflake",
            "snowflake",
            (
                'MERGE INTO "app_rules" AS "target" USING (SELECT 1 AS "one") AS "src" '
                'ON ("target"."id" = :id) OR ("target"."scope_id" = :scope_id AND "target"."rule_key" = :rule_key) '
                'WHEN MATCHED THEN UPDATE SET "scope_id" = :scope_id, "rule_key" = :rule_key, "enabled" = :enabled '
                'WHEN NOT MATCHED THEN INSERT ("id", "scope_id", "rule_key", "enabled") '
                "VALUES (:id, :scope_id, :rule_key, :enabled)"
            ),
        ),
    ],
    ids=["postgres", "duckdb", "sqlite", "mysql", "oracle", "tsql", "db2", "bigquery", "snowflake"],
)
def test_multi_key_conflict_statement_sql_per_dialect(dialect: str, family: str, expected_sql: str) -> None:
    """Multi-key conflict_keys render the expected dialect-native MERGE or upsert statement."""
    rendered = _FixtureStatementBuilder(dialect, family).insert_statement(
        "app_rules", ["id", "scope_id", "rule_key", "enabled"], (("id",), ("scope_id", "rule_key")), _app_rule_columns()
    )
    assert rendered == expected_sql


@pytest.mark.parametrize("dialect", ["oracle", "tsql", "db2", "bigquery", "snowflake"])
def test_single_key_merge_dialects_render_merge_and_skip_key_in_update(dialect: str) -> None:
    """MERGE-only dialects support single-key conflict_keys and omit the key column from UPDATE SET."""
    rendered = _FixtureStatementBuilder(dialect, dialect).insert_statement(
        "app_rules", ["id", "scope_id", "rule_key", "enabled"], (("id",),), _app_rule_columns()
    )
    assert rendered.startswith("MERGE INTO ")
    assert "WHEN MATCHED THEN UPDATE SET" in rendered
    assert "WHEN NOT MATCHED THEN INSERT" in rendered
    if dialect == "tsql":
        assert rendered.endswith(";")


def test_postgres_multi_key_merge_applies_jsonb_vector_casts_and_overriding_system_value() -> None:
    """PostgreSQL MERGE keeps jsonb/pgvector casts and OVERRIDING SYSTEM VALUE on GENERATED ALWAYS."""
    columns = [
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
            name="slug",
            data_type="text",
            is_primary=False,
            is_identity=False,
            identity_always=False,
            sequence_name=None,
            is_generated=False,
        ),
        fixture_module._TableColumn(
            name="meta",
            data_type="jsonb",
            is_primary=False,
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
    rendered = _FixtureStatementBuilder("postgres", "postgres").insert_statement(
        "docs", ["id", "slug", "meta", "embedding"], (("id",), ("slug",)), columns
    )
    assert "OVERRIDING SYSTEM VALUE VALUES" in rendered
    assert "CAST(CAST(%(meta)s AS TEXT) AS JSONB)" in rendered
    assert "CAST(CAST(%(embedding)s AS TEXT) AS VECTOR(3))" in rendered
    assert '"id" = ' not in rendered.split("WHEN MATCHED THEN UPDATE SET", 1)[1].split("WHEN NOT MATCHED", 1)[0]


def test_snowflake_merge_uses_parse_json_for_variant_columns() -> None:
    """Snowflake MERGE wraps variant, object, and array columns with PARSE_JSON in UPDATE and INSERT."""
    columns = [
        fixture_module._TableColumn("id", "number", True, False, False, None, False),
        fixture_module._TableColumn("slug", "varchar", False, False, False, None, False),
        fixture_module._TableColumn("payload", "variant", False, False, False, None, False),
    ]
    rendered = _FixtureStatementBuilder("snowflake", "snowflake").insert_statement(
        "events", ["id", "slug", "payload"], (("id",), ("slug",)), columns
    )
    assert '"payload" = PARSE_JSON(:payload)' in rendered
    assert "VALUES (:id, :slug, PARSE_JSON(:payload))" in rendered


def test_mysql_multi_key_empty_update_uses_noop_self_assignment() -> None:
    """MySQL multi-key conflict_keys with no updatable columns preserves the matched primary key."""
    columns = [
        fixture_module._TableColumn("id", "int", True, False, False, None, False),
        fixture_module._TableColumn("slug", "varchar", False, False, False, None, False),
    ]
    rendered = _FixtureStatementBuilder("mysql", "mysql").insert_statement(
        "tags", ["id", "slug"], (("id",), ("slug",)), columns, excluded_updates={"slug"}
    )
    assert rendered == "INSERT INTO `tags` (`id`, `slug`) VALUES (:id, :slug) ON DUPLICATE KEY UPDATE `id` = `id`"


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_cockroachdb_driver_with_postgres_statement_dialect_rejects_multi_key(
    tmp_path: Path, is_async: bool
) -> None:
    """CockroachDB drivers declaring postgres statement dialect still reject multi-key conflict_keys."""
    (tmp_path / "app_rules.json").write_text(
        to_json([{"id": 1, "scope_id": 10, "rule_key": "r1", "enabled": True}]), encoding="utf-8"
    )
    driver = MagicMock()
    driver.statement_config = MagicMock(dialect="postgres")
    driver.data_dictionary = MagicMock(dialect="cockroachdb")
    if is_async:
        driver.execute_many = AsyncMock()
        driver.data_dictionary.get_columns = AsyncMock(return_value=[])
        with pytest.raises(ValueError, match="cockroachdb"):
            await load_table_fixtures_async(
                driver, tmp_path, conflict_keys={"app_rules": (("id",), ("scope_id", "rule_key"))}
            )
    else:
        driver.data_dictionary.get_columns.return_value = []
        with pytest.raises(ValueError, match="cockroachdb"):
            load_table_fixtures_sync(driver, tmp_path, conflict_keys={"app_rules": (("id",), ("scope_id", "rule_key"))})
    driver.execute_many.assert_not_called()


def test_tsql_merge_brackets_identity_insert_and_omits_identity_from_update(tmp_path: Path) -> None:
    """SQL Server MERGE runs inside SET IDENTITY_INSERT ON/OFF and does not update identity columns."""
    (tmp_path / "app_rules.json").write_text(
        to_json([{"id": 1, "scope_id": 10, "rule_key": "r1", "enabled": True}]), encoding="utf-8"
    )
    driver = MagicMock()
    driver.statement_config.dialect = "tsql"
    driver.data_dictionary.get_columns.return_value = [
        {"column_name": "id", "data_type": "int", "is_primary": True, "is_identity": True},
        {"column_name": "scope_id", "data_type": "int", "is_primary": False, "is_identity": False},
        {"column_name": "rule_key", "data_type": "nvarchar", "is_primary": False, "is_identity": False},
        {"column_name": "enabled", "data_type": "bit", "is_primary": False, "is_identity": False},
    ]

    load_table_fixtures_sync(driver, tmp_path, conflict_keys={"app_rules": (("id",), ("scope_id", "rule_key"))})

    assert driver.execute.call_args_list == [
        call("SET IDENTITY_INSERT [app_rules] ON"),
        call("SET IDENTITY_INSERT [app_rules] OFF"),
    ]
    stmt = driver.execute_many.call_args.args[0]
    assert stmt.startswith("MERGE INTO [app_rules]")
    assert stmt.endswith(";")
    update_segment = stmt.split("WHEN MATCHED THEN UPDATE SET", 1)[1].split("WHEN NOT MATCHED", 1)[0]
    assert "[id]" not in update_segment
    assert "[rule_key] = :rule_key" in update_segment


def test_multi_key_without_metadata_treats_first_key_set_as_primary_key() -> None:
    """When table column metadata is absent, the first key set is protected as the primary key."""
    rendered = _FixtureStatementBuilder("postgres", "postgres").insert_statement(
        "app_rules", ["id", "scope_id", "rule_key", "enabled"], (("id",), ("scope_id", "rule_key")), []
    )
    update_segment = rendered.split("WHEN MATCHED THEN UPDATE SET", 1)[1].split("WHEN NOT MATCHED", 1)[0]
    assert '"id"' not in update_segment
    assert '"scope_id" = %(scope_id)s' in update_segment
    assert '"rule_key" = %(rule_key)s' in update_segment


def test_merge_raises_when_conflict_key_column_missing_from_fixture_rows() -> None:
    """MERGE raises a clear ValueError when a conflict_keys column is not present in loaded rows."""
    with pytest.raises(ValueError, match="conflict_keys column 'rule_key' is not present in fixture rows"):
        _FixtureStatementBuilder("oracle", "oracle").insert_statement(
            "app_rules", ["id", "enabled"], (("id",), ("rule_key",)), _app_rule_columns()
        )


@pytest.mark.parametrize("dialect", ["cockroach", "cockroachdb"])
def test_cockroach_rejects_multiple_conflict_keys(tmp_path: Path, dialect: str) -> None:
    """CockroachDB continues supporting single keys and rejects multiple conflict key sets."""
    (tmp_path / "app_rules.json").write_text(to_json([{"id": 1, "rule_key": "r1"}]), encoding="utf-8")
    driver = MagicMock()
    driver.statement_config.dialect = dialect

    with pytest.raises(ValueError, match="Multiple conflict_keys are not supported"):
        load_table_fixtures_sync(driver, tmp_path, conflict_keys={"app_rules": (("id",), ("rule_key",))})

    driver.execute_many.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("dialect", "too_old", "minimum_ok", "expected_label"),
    [
        ("postgres", VersionInfo(14, 12, 0), VersionInfo(15, 0, 0), "PostgreSQL 15"),
        ("sqlite", VersionInfo(3, 34, 1), VersionInfo(3, 35, 0), "SQLite 3.35"),
        ("duckdb", VersionInfo(1, 3, 2), VersionInfo(1, 4, 0), "DuckDB 1.4"),
    ],
    ids=["postgres", "sqlite", "duckdb"],
)
async def test_multi_key_version_checks_enforce_minimum_server_versions(
    tmp_path: Path, is_async: bool, dialect: str, too_old: VersionInfo, minimum_ok: VersionInfo, expected_label: str
) -> None:
    """Multi-key conflict_keys check server version via data_dictionary.get_version."""
    (tmp_path / "app_rules.json").write_text(
        to_json([{"id": 1, "scope_id": 10, "rule_key": "r1", "enabled": True}]), encoding="utf-8"
    )
    conflict_spec = {"app_rules": (("id",), ("scope_id", "rule_key"))}

    driver = MagicMock()
    driver.statement_config.dialect = dialect
    if is_async:
        driver.data_dictionary.get_version = AsyncMock(return_value=too_old)
        driver.data_dictionary.get_columns = AsyncMock(return_value=[])
        driver.select_value_or_none = AsyncMock(return_value=None)
        driver.execute_many = AsyncMock()
        with pytest.raises(ValueError, match=expected_label):
            await load_table_fixtures_async(driver, tmp_path, conflict_keys=conflict_spec)
        driver.execute_many.assert_not_called()

        driver.data_dictionary.get_version = AsyncMock(return_value=minimum_ok)
        counts = await load_table_fixtures_async(driver, tmp_path, conflict_keys=conflict_spec)
    else:
        driver.data_dictionary.get_version.return_value = too_old
        driver.data_dictionary.get_columns.return_value = []
        with pytest.raises(ValueError, match=expected_label):
            load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
        driver.execute_many.assert_not_called()

        driver.data_dictionary.get_version.return_value = minimum_ok
        counts = load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)

    assert counts == {"app_rules": 1}
    driver.execute_many.assert_called_once()


@pytest.mark.parametrize("backend", ["sqlite", "duckdb"])
def test_multi_key_conflict_keys_live_sync_scenarios(tmp_path: Path, backend: str) -> None:
    """Live SQLite and DuckDB multi-key upserts cover rename, new-id match, new row, exclusions, NULLs, and dual collision."""
    config: Any = (
        SqliteConfig(connection_config={"database": ":memory:"})
        if backend == "sqlite"
        else DuckDBConfig(connection_config={"database": ":memory:"})
    )
    conflict_spec = {"app_rules": (("id",), ("scope_id", "rule_key"))}
    try:
        with config.provide_session() as driver:
            if backend == "sqlite":
                driver.execute("PRAGMA foreign_keys = ON")
            driver.execute(
                "CREATE TABLE app_rules ("
                "id INTEGER PRIMARY KEY, "
                "scope_id INTEGER, "
                "rule_key VARCHAR, "
                "enabled INTEGER NOT NULL, "
                "created_at VARCHAR NOT NULL, "
                "UNIQUE (scope_id, rule_key))"
            )
            if backend == "sqlite":
                driver.execute(
                    "CREATE TABLE rule_refs (id INTEGER PRIMARY KEY, rule_id INTEGER NOT NULL REFERENCES app_rules(id))"
                )

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": 1, "created_at": "2026-01-01"},
                    {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": 1, "created_at": "2026-01-02"},
                ]),
                encoding="utf-8",
            )
            assert load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec) == {"app_rules": 2}
            if backend == "sqlite":
                driver.execute("INSERT INTO rule_refs (id, rule_id) VALUES (100, 1)")

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0, "created_at": "2099-01-01"},
                    {"id": 99, "scope_id": 10, "rule_key": "beta", "enabled": 0, "created_at": "2099-01-02"},
                    {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": 1, "created_at": "2026-01-03"},
                    {"id": 4, "scope_id": None, "rule_key": "nullable", "enabled": 1, "created_at": "2026-01-04"},
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(
                driver, tmp_path, conflict_keys=conflict_spec, exclude_update_columns=["created_at"]
            )

            rows = driver.select("SELECT id, scope_id, rule_key, enabled, created_at FROM app_rules ORDER BY id")
            assert rows == [
                {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": 0, "created_at": "2026-01-01"},
                {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": 0, "created_at": "2026-01-02"},
                {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": 1, "created_at": "2026-01-03"},
                {"id": 4, "scope_id": None, "rule_key": "nullable", "enabled": 1, "created_at": "2026-01-04"},
            ]

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 5, "scope_id": None, "rule_key": "nullable", "enabled": 1, "created_at": "2026-01-05"}
                ]),
                encoding="utf-8",
            )
            load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
            assert driver.select_value("SELECT count(*) FROM app_rules WHERE rule_key = 'nullable'") == 2

            (tmp_path / "app_rules.json").write_text(
                to_json([{"id": 1, "scope_id": 10, "rule_key": "beta", "enabled": 1, "created_at": "2026-01-06"}]),
                encoding="utf-8",
            )
            with pytest.raises(UniqueViolationError):
                load_table_fixtures_sync(driver, tmp_path, conflict_keys=conflict_spec)
    finally:
        config.close_pool()


@pytest.mark.anyio
async def test_multi_key_conflict_keys_live_async_aiosqlite(tmp_path: Path) -> None:
    """Async multi-key upserts on aiosqlite handle rename and natural-key matches in one batch."""
    config = AiosqliteConfig(connection_config={"database": ":memory:"})
    conflict_spec = {"app_rules": (("id",), ("scope_id", "rule_key"))}
    try:
        async with config.provide_session() as driver:
            await driver.execute(
                "CREATE TABLE app_rules ("
                "id INTEGER PRIMARY KEY, "
                "scope_id INTEGER NOT NULL, "
                "rule_key TEXT NOT NULL, "
                "enabled INTEGER NOT NULL, "
                "UNIQUE (scope_id, rule_key))"
            )
            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "r1", "enabled": 1},
                    {"id": 2, "scope_id": 10, "rule_key": "r2", "enabled": 1},
                ]),
                encoding="utf-8",
            )
            await load_table_fixtures_async(driver, tmp_path, conflict_keys=conflict_spec)

            (tmp_path / "app_rules.json").write_text(
                to_json([
                    {"id": 1, "scope_id": 10, "rule_key": "r1_renamed", "enabled": 0},
                    {"id": 50, "scope_id": 10, "rule_key": "r2", "enabled": 0},
                ]),
                encoding="utf-8",
            )
            await load_table_fixtures_async(driver, tmp_path, conflict_keys=conflict_spec)

            rows = await driver.select("SELECT id, scope_id, rule_key, enabled FROM app_rules ORDER BY id")
            assert rows == [
                {"id": 1, "scope_id": 10, "rule_key": "r1_renamed", "enabled": 0},
                {"id": 2, "scope_id": 10, "rule_key": "r2", "enabled": 0},
            ]
    finally:
        await config.close_pool()
