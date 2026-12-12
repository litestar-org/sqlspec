"""Public Databricks migration tracker tests against a local DB-API boundary."""

import datetime as dt
import re
import sqlite3
from typing import Any

import pytest

from sqlspec.adapters.databricks import DatabricksDriver
from sqlspec.adapters.databricks.migrations import DatabricksSyncMigrationTracker
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.schema import ensure_schema_sync

_QUALIFIED_PREFIX_RE = re.compile(r"(?:`[^`]+`\.)+(`[^`]+`)")


class LedgerCursor:
    """Execute Databricks ledger SQL against an in-memory SQLite table while capturing raw SQL."""

    def __init__(self, connection: "LedgerConnection") -> None:
        self.connection = connection
        self.cursor = connection.database.cursor()
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount = -1

    def execute(self, statement: str, parameters: Any = None, **kwargs: Any) -> None:
        self.connection.statements.append(statement)
        self.connection.parameters.append(parameters)
        sqlite_sql = _QUALIFIED_PREFIX_RE.sub(r"\1", statement).replace(" STRING", " TEXT")
        sqlite_params = _normalize_sqlite_parameters(parameters)
        self.cursor.execute(sqlite_sql, sqlite_params)
        self.description = (
            [(column[0], "STRING", None, None, None, None, True) for column in self.cursor.description]
            if self.cursor.description
            else None
        )
        self.rowcount = self.cursor.rowcount

    def fetchall(self) -> list[Any]:
        return self.cursor.fetchall()

    def close(self) -> None:
        self.cursor.close()


class LedgerConnection:
    """Local DB-API collaborator preserving emitted Databricks SQL and parameter values."""

    def __init__(self) -> None:
        self.database = sqlite3.connect(":memory:")
        self.statements: list[str] = []
        self.parameters: list[Any] = []

    def cursor(self) -> LedgerCursor:
        return LedgerCursor(self)

    def commit(self) -> None:
        self.database.commit()

    def rollback(self) -> None:
        self.database.rollback()


class SpyDataDictionary:
    """Minimal data dictionary collaborator recording schema-qualified column lookups."""

    def __init__(self, columns: list[dict[str, Any]]) -> None:
        self.columns = columns
        self.calls: list[tuple[str | None, str | None]] = []

    def get_columns(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[dict[str, Any]]:
        self.calls.append((table, schema))
        return list(self.columns)


@pytest.mark.parametrize(
    ("version_table_name", "version_table_schema", "expected_table", "expected_name", "expected_schema"),
    [
        ("ddl_migrations", None, "`ddl_migrations`", "ddl_migrations", None),
        ("analytics.ddl_migrations", None, "`analytics`.`ddl_migrations`", "ddl_migrations", "analytics"),
        ("main.analytics.ddl_migrations", None, "`main`.`analytics`.`ddl_migrations`", "ddl_migrations", "analytics"),
        ("ddl_migrations", "analytics", "`analytics`.`ddl_migrations`", "ddl_migrations", "analytics"),
        ("ddl_migrations", "main.analytics", "`main`.`analytics`.`ddl_migrations`", "ddl_migrations", "analytics"),
        (
            "analytics.ddl_migrations",
            "main.analytics",
            "`main`.`analytics`.`ddl_migrations`",
            "ddl_migrations",
            "analytics",
        ),
        (
            "MAIN.ANALYTICS.ddl_migrations",
            "main.analytics",
            "`main`.`analytics`.`ddl_migrations`",
            "ddl_migrations",
            "analytics",
        ),
        (
            "main.analytics.ddl_migrations",
            "analytics",
            "`main`.`analytics`.`ddl_migrations`",
            "ddl_migrations",
            "analytics",
        ),
        ("`my``cat`.`my.sch`.`my``tbl`", None, "`my``cat`.`my.sch`.`my``tbl`", "my`tbl", "my.sch"),
        (
            '"main"."analytics"."ddl_migrations"',
            None,
            "`main`.`analytics`.`ddl_migrations`",
            "ddl_migrations",
            "analytics",
        ),
    ],
)
def test_tracker_qualifies_one_two_and_three_part_names(
    version_table_name: str,
    version_table_schema: str | None,
    expected_table: str,
    expected_name: str,
    expected_schema: str | None,
) -> None:
    tracker = DatabricksSyncMigrationTracker(
        version_table_name=version_table_name, version_table_schema=version_table_schema
    )
    assert tracker.version_table == expected_table
    assert tracker.version_table_name == expected_name
    assert tracker.version_table_schema == expected_schema


@pytest.mark.parametrize(
    ("version_table_name", "version_table_schema"),
    [
        ("a.b.c", "x.y"),
        ("a.b.c", "x.b"),
        ("a.b.c", "a.y"),
        ("a.b.c", "y"),
        ("a.b", "x"),
        ("a.b.c.d", None),
        ("ddl_migrations", "a.b.c"),
        ("", None),
        ("   ", None),
        ("analytics..ddl_migrations", None),
        (".ddl_migrations", None),
        ("analytics.", None),
        ("``", None),
        ("` `", None),
        ("`a`.` `", None),
        ("ddl_migrations", ""),
        ("ddl_migrations", "   "),
        ("ddl_migrations", "main."),
        ("ddl_migrations", ".analytics"),
        ("ddl_migrations", "main..analytics"),
        ("ddl\x00migrations", None),
        ("ddl_migrations", "main\x00.analytics"),
        ("`unclosed", None),
    ],
)
def test_tracker_rejects_invalid_or_conflicting_qualification(
    version_table_name: str, version_table_schema: str | None
) -> None:
    with pytest.raises(MigrationError):
        DatabricksSyncMigrationTracker(version_table_name=version_table_name, version_table_schema=version_table_schema)


def test_tracker_rejects_non_positive_lock_lease_seconds() -> None:
    with pytest.raises(MigrationError):
        DatabricksSyncMigrationTracker(lock_lease_seconds=0)


@pytest.mark.parametrize(
    ("version_table_name", "version_table_schema", "expected_catalog_schema"),
    [
        ("ddl_migrations", None, None),
        ("analytics.ddl_migrations", None, "`analytics`"),
        ("main.analytics.ddl_migrations", None, "`main`.`analytics`"),
        ("ddl_migrations", "main.analytics", "`main`.`analytics`"),
    ],
)
def test_tracker_catalog_schema_name_and_schema_target(
    version_table_name: str, version_table_schema: str | None, expected_catalog_schema: str | None
) -> None:
    tracker = DatabricksSyncMigrationTracker(
        version_table_name=version_table_name, version_table_schema=version_table_schema
    )
    assert tracker.catalog_schema_name() == expected_catalog_schema

    target = tracker._tracking_schema_target()
    assert target.table_name == "ddl_migrations"
    assert target.schema == expected_catalog_schema

    connection = LedgerConnection()
    driver = DatabricksDriver(connection)
    spy_dictionary = SpyDataDictionary([
        {"column_name": "version_num"},
        {"column_name": "version_type"},
        {"column_name": "execution_sequence"},
        {"column_name": "description"},
        {"column_name": "applied_at"},
        {"column_name": "execution_time_ms"},
        {"column_name": "checksum"},
        {"column_name": "down_checksum"},
        {"column_name": "applied_by"},
    ])
    setattr(driver, "_data_dictionary", spy_dictionary)
    try:
        driver.execute(tracker._tracking_table_ddl())
        connection.database.execute("DROP TABLE `ddl_migrations`")
        connection.database.execute(
            "CREATE TABLE `ddl_migrations` ("
            "`version_num` STRING PRIMARY KEY, "
            "`version_type` STRING, "
            "`execution_sequence` INT, "
            "`description` STRING, "
            "`applied_at` TIMESTAMP NOT NULL, "
            "`execution_time_ms` INT, "
            "`checksum` STRING, "
            "`down_checksum` STRING, "
            "`applied_by` STRING)"
        )
        connection.statements.clear()

        result = ensure_schema_sync(driver, [target], manage_schema=True, create_schema=False, assume_existing=True)

        assert spy_dictionary.calls == [("ddl_migrations", expected_catalog_schema)]
        assert result.added_columns[target.identity] == ["replaces"]
        assert connection.statements == [f"ALTER TABLE {tracker.version_table} ADD COLUMN `replaces` STRING"]
    finally:
        connection.database.close()


@pytest.mark.parametrize(
    ("version_table_name", "version_table_schema", "expected_prefix"),
    [
        ("ddl_migrations", None, "CREATE TABLE IF NOT EXISTS `ddl_migrations`"),
        ("analytics.ddl_migrations", None, "CREATE TABLE IF NOT EXISTS `analytics`.`ddl_migrations`"),
        ("main.analytics.ddl_migrations", None, "CREATE TABLE IF NOT EXISTS `main`.`analytics`.`ddl_migrations`"),
        ("ddl_migrations", "main.analytics", "CREATE TABLE IF NOT EXISTS `main`.`analytics`.`ddl_migrations`"),
    ],
)
def test_tracker_delta_ddl_types_without_column_defaults(
    version_table_name: str, version_table_schema: str | None, expected_prefix: str
) -> None:
    tracker = DatabricksSyncMigrationTracker(
        version_table_name=version_table_name, version_table_schema=version_table_schema
    )
    sql_text = tracker._tracking_table_ddl().build(dialect="databricks").sql

    assert sql_text.startswith(expected_prefix)
    assert "DEFAULT" not in sql_text.upper()
    assert "`version_num` STRING NOT NULL PRIMARY KEY" in sql_text
    assert "`version_type` STRING" in sql_text
    assert "`execution_sequence` INT" in sql_text
    assert "`description` STRING" in sql_text
    assert "`applied_at` TIMESTAMP NOT NULL" in sql_text
    assert "`execution_time_ms` INT" in sql_text
    assert "`checksum` STRING" in sql_text
    assert "`down_checksum` STRING" in sql_text
    assert "`applied_by` STRING" in sql_text
    assert "`replaces` STRING" in sql_text


def test_tracker_query_builders_emit_backtick_lowercase_aliases() -> None:
    tracker = DatabricksSyncMigrationTracker("main.analytics.ddl_migrations")

    current_sql = tracker._current_version_query().build(dialect="databricks").sql
    applied_sql = tracker._applied_migrations_query().build(dialect="databricks").sql
    next_seq_sql = tracker._next_execution_sequence_query().build(dialect="databricks").sql
    check_sql = tracker._check_versions_query(["0001", "0002"]).build(dialect="databricks").sql

    assert "AS `version_num`" in current_sql
    assert "`main`.`analytics`.`ddl_migrations`" in current_sql
    assert set(re.findall(r"AS `([^`]+)`", re.split(r"\bFROM\b", applied_sql, maxsplit=1)[0])) == {
        "version_num",
        "version_type",
        "execution_sequence",
        "description",
        "applied_at",
        "execution_time_ms",
        "checksum",
        "down_checksum",
        "applied_by",
        "replaces",
    }
    assert "AS `next_seq`" in next_seq_sql
    assert "AS `version_num`" in check_sql


@pytest.mark.parametrize("replaces_input", ["0001,0002", ["0001", "0002"], ("0001", "0002")])
def test_record_statements_bind_utc_applied_at_and_preserve_replaces(
    replaces_input: list[str] | tuple[str, ...] | str,
) -> None:
    tracker = DatabricksSyncMigrationTracker("main.analytics.ddl_migrations")

    normal_built = tracker._record_migration_statement(
        "0003", "sequential", 3, "add_users", 25, "chk-3", "tester"
    ).build(dialect="databricks")
    assert "down_checksum" not in normal_built.sql
    normal_params = normal_built.parameters
    assert isinstance(normal_params, dict)
    normal_applied_at = normal_params["applied_at"]
    assert isinstance(normal_applied_at, dt.datetime)
    assert normal_applied_at.tzinfo == dt.UTC

    normal_with_down = tracker._record_migration_statement(
        "0003", "sequential", 3, "add_users", 25, "chk-3", "tester", "down-3"
    ).build(dialect="databricks")
    assert "down_checksum" in normal_with_down.sql
    assert isinstance(normal_with_down.parameters, dict)
    assert normal_with_down.parameters["down_checksum"] == "down-3"

    squashed_built = tracker._record_squashed_migration_statement(
        "0003", "sequential", 3, "squashed", 40, "chk-s", "tester", replaces_input
    ).build(dialect="databricks")
    assert "down_checksum" not in squashed_built.sql
    squashed_params = squashed_built.parameters
    assert isinstance(squashed_params, dict)
    squashed_applied_at = squashed_params["applied_at"]
    assert isinstance(squashed_applied_at, dt.datetime)
    assert squashed_applied_at.tzinfo == dt.UTC
    assert squashed_params["replaces"] == "0001,0002"

    squashed_with_down = tracker._record_squashed_migration_statement(
        "0003", "sequential", 3, "squashed", 40, "chk-s", "tester", replaces_input, "down-s"
    ).build(dialect="databricks")
    assert "down_checksum" in squashed_with_down.sql
    assert isinstance(squashed_with_down.parameters, dict)
    assert squashed_with_down.parameters["down_checksum"] == "down-s"


@pytest.mark.parametrize(
    ("version_table_name", "version_table_schema", "expected_table"),
    [
        ("ddl_migrations", None, "`ddl_migrations`"),
        ("analytics.ddl_migrations", None, "`analytics`.`ddl_migrations`"),
        ("main.analytics.ddl_migrations", None, "`main`.`analytics`.`ddl_migrations`"),
        ("ddl_migrations", "main.analytics", "`main`.`analytics`.`ddl_migrations`"),
    ],
)
def test_native_ledger_records_reads_updates_and_removes_versions(
    version_table_name: str, version_table_schema: str | None, expected_table: str
) -> None:
    connection = LedgerConnection()
    driver = DatabricksDriver(connection)
    tracker = DatabricksSyncMigrationTracker(
        version_table_name=version_table_name, version_table_schema=version_table_schema
    )
    try:
        tracker.ensure_tracking_table(driver)
        assert tracker.get_current_version(driver) is None

        tracker.record_migration(driver, "0001", "first", 12, "checksum-a", replaces=[])
        tracker.record_migration(driver, "0002", "squashed", 15, "checksum-b", replaces=["0000", "0000b"])

        insert_statements = [stmt for stmt in connection.statements if stmt.startswith("INSERT INTO")]
        assert len(insert_statements) == 2
        assert "replaces" not in insert_statements[0].lower()
        assert "replaces" in insert_statements[1].lower()

        assert tracker.get_current_version(driver) == "0002"
        applied = tracker.get_applied_migrations(driver)
        assert [(row["version_num"], row["execution_sequence"], row["description"]) for row in applied] == [
            ("0001", 1, "first"),
            ("0002", 2, "squashed"),
        ]
        assert applied[0]["applied_at"] is not None
        assert applied[1]["applied_at"] is not None
        assert applied[1]["replaces"] == "0000,0000b"

        insert_params = [
            params
            for stmt, params in zip(connection.statements, connection.parameters, strict=True)
            if stmt.startswith("INSERT INTO")
        ]
        assert len(insert_params) == 2
        for bound in insert_params:
            bound_datetimes = [value for value in bound if isinstance(value, dt.datetime)]
            assert len(bound_datetimes) == 1
            assert bound_datetimes[0].tzinfo == dt.UTC

        assert tracker.is_squash_already_applied(driver, "0004", ["0001", "0002"])

        tracker.update_version_record(driver, "0002", "0003")
        assert tracker.get_current_version(driver) == "0003"

        tracker.update_checksum(driver, "0003", "checksum-updated")
        updated_rows = {row["version_num"]: row["checksum"] for row in tracker.get_applied_migrations(driver)}
        assert updated_rows["0003"] == "checksum-updated"

        tracker.remove_migration(driver, "0003")
        assert tracker.get_current_version(driver) == "0001"
        assert connection.statements[0].startswith(f"CREATE TABLE IF NOT EXISTS {expected_table}")
        assert "DEFAULT CURRENT_TIMESTAMP" not in connection.statements[0].upper()
    finally:
        connection.database.close()


def _normalize_sqlite_parameters(parameters: Any) -> Any:
    if parameters is None:
        return ()
    if isinstance(parameters, dict):
        return {
            key: value.isoformat() if isinstance(value, dt.datetime) else value for key, value in parameters.items()
        }
    return tuple(value.isoformat() if isinstance(value, dt.datetime) else value for value in parameters)
