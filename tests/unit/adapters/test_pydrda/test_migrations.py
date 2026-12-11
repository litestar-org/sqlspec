"""Tests for IBM Db2 DRDA (pydrda) migration trackers, catalog drop helper, and config wiring."""

import datetime as dt
from typing import Any

import pytest

from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.core import TABLE_EXISTS_SQL, split_db2_table_name
from sqlspec.adapters.pydrda.migrations import (
    PydrdaAsyncMigrationTracker,
    PydrdaMigrationTrackerMixin,
    PydrdaSyncMigrationTracker,
    build_guarded_drop_table,
)
from sqlspec.adapters.pydrda.type_converter import to_db_timestamp, utc_now

pytestmark = pytest.mark.anyio

EXPECTED_TRACKING_DDL = """CREATE TABLE ddl_migrations (
  version_num VARCHAR(32) NOT NULL PRIMARY KEY,
  version_type VARCHAR(16),
  execution_sequence INTEGER,
  description VARCHAR(2000),
  applied_at TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
  execution_time_ms INTEGER,
  checksum VARCHAR(64),
  down_checksum VARCHAR(64),
  applied_by VARCHAR(255),
  replaces VARCHAR(1000)
)"""


class _ProbeDriver:
    """Sync driver stand-in answering tracking-table catalog probes from a scripted list or set."""

    def __init__(self, probe_results: "list[Any]", catalog: "set[tuple[str | None, str]] | None" = None) -> None:
        self.driver_features: dict[str, Any] = {}
        self.probe_results = probe_results
        self.catalog = catalog
        self.probes: list[tuple[str, Any]] = []
        self.executed: list[Any] = []
        self.commits = 0

    def select_value_or_none(self, statement: str, parameters: Any) -> Any:
        self.probes.append((statement, parameters))
        if self.catalog is not None:
            return 1 if tuple(parameters) in self.catalog else None
        return self.probe_results.pop(0)

    def execute(self, statement: Any) -> None:
        self.executed.append(statement)
        if self.catalog is None:
            return
        rendered_sql = statement.build(dialect="db2").sql
        if not rendered_sql.startswith("CREATE TABLE "):
            return
        rendered_name = rendered_sql.removeprefix("CREATE TABLE ").split(" (", 1)[0]
        cataloged_name = split_db2_table_name(rendered_name)
        if cataloged_name in self.catalog:
            msg = f"SQL0601N {rendered_name} already exists"
            raise RuntimeError(msg)
        self.catalog.add(cataloged_name)

    def commit(self) -> None:
        self.commits += 1


class _AsyncProbeDriver(_ProbeDriver):
    """Async driver stand-in answering tracking-table catalog probes."""

    async def select_value_or_none(self, statement: str, parameters: Any) -> Any:  # type: ignore[override]
        return super().select_value_or_none(statement, parameters)

    async def execute(self, statement: Any) -> None:  # type: ignore[override]
        super().execute(statement)

    async def commit(self) -> None:  # type: ignore[override]
        super().commit()


@pytest.mark.parametrize("tracker_cls", [PydrdaSyncMigrationTracker, PydrdaAsyncMigrationTracker])
def test_tracking_table_ddl_renders_db2_columns_and_default(
    tracker_cls: "type[PydrdaSyncMigrationTracker | PydrdaAsyncMigrationTracker]",
) -> None:
    """Tracking table DDL renders Db2 VARCHAR columns and DEFAULT CURRENT TIMESTAMP."""
    tracker = tracker_cls()
    assert isinstance(tracker, PydrdaMigrationTrackerMixin)
    built = tracker._tracking_table_ddl().build(dialect="db2")
    assert built.sql == EXPECTED_TRACKING_DDL


@pytest.mark.parametrize(
    ("version_table", "expected_params", "expected_schema", "expected_target_schema", "expected_target_table"),
    [
        ("ddl_migrations", (None, "DDL_MIGRATIONS"), None, None, "DDL_MIGRATIONS"),
        ("app.ddl_migrations", ("APP", "DDL_MIGRATIONS"), "APP", "APP", "DDL_MIGRATIONS"),
        ('"Mixed"."Ver"', ("Mixed", "Ver"), "Mixed", "Mixed", "Ver"),
        ('"lower"."tbl"', ("lower", "tbl"), '"lower"', '"lower"', '"tbl"'),
    ],
)
def test_catalog_probe_and_schema_target_normalization(
    version_table: str,
    expected_params: "tuple[str | None, str]",
    expected_schema: "str | None",
    expected_target_schema: "str | None",
    expected_target_table: str,
) -> None:
    """Catalog probes and schema targets fold unquoted names and preserve quoted mixed case."""
    tracker = PydrdaSyncMigrationTracker(version_table_name=version_table)

    probe_sql, params = tracker._tracking_table_exists_sql()
    assert probe_sql == TABLE_EXISTS_SQL
    assert params == expected_params
    assert tracker.catalog_schema_name() == expected_schema

    target = tracker._tracking_schema_target()
    assert target.schema == expected_target_schema
    assert target.table_name == expected_target_table


@pytest.mark.parametrize(
    ("version_table", "expected_probe_params"),
    [
        ("ddl_migrations", (None, "DDL_MIGRATIONS")),
        ("app.ddl_migrations", ("APP", "DDL_MIGRATIONS")),
        ('"Mixed"."Ver"', ("Mixed", "Ver")),
    ],
)
def test_sync_ensure_tracking_table_probes_creates_once_and_commits(
    version_table: str, expected_probe_params: "tuple[str | None, str]", monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync tracker creates and commits once when absent, then skips CREATE TABLE when present."""
    tracker = PydrdaSyncMigrationTracker(version_table_name=version_table)
    driver = _ProbeDriver(probe_results=[], catalog=set())
    schema_checks: list[Any] = []
    monkeypatch.setattr(tracker, "_migrate_schema_if_needed", schema_checks.append)

    tracker.ensure_tracking_table(driver)  # type: ignore[arg-type]
    tracker.ensure_tracking_table(driver)  # type: ignore[arg-type]

    assert driver.probes == [(TABLE_EXISTS_SQL, expected_probe_params), (TABLE_EXISTS_SQL, expected_probe_params)]
    assert len(driver.executed) == 1
    assert driver.executed[0].build(dialect="db2").sql.startswith(f"CREATE TABLE {version_table} (")
    assert driver.commits == 1
    assert schema_checks == [driver, driver]


@pytest.mark.parametrize(
    ("version_table", "expected_probe_params"),
    [
        ("ddl_migrations", (None, "DDL_MIGRATIONS")),
        ("app.ddl_migrations", ("APP", "DDL_MIGRATIONS")),
        ('"Mixed"."Ver"', ("Mixed", "Ver")),
    ],
)
async def test_async_ensure_tracking_table_probes_creates_once_and_commits(
    version_table: str, expected_probe_params: "tuple[str | None, str]", monkeypatch: pytest.MonkeyPatch
) -> None:
    """Async tracker creates and commits once when absent, then skips CREATE TABLE when present."""
    tracker = PydrdaAsyncMigrationTracker(version_table_name=version_table)
    driver = _AsyncProbeDriver(probe_results=[], catalog=set())
    schema_checks: list[Any] = []

    async def _record_schema_check(target_driver: Any) -> None:
        schema_checks.append(target_driver)

    monkeypatch.setattr(tracker, "_migrate_schema_if_needed", _record_schema_check)

    await tracker.ensure_tracking_table(driver)  # type: ignore[arg-type]
    await tracker.ensure_tracking_table(driver)  # type: ignore[arg-type]

    assert driver.probes == [(TABLE_EXISTS_SQL, expected_probe_params), (TABLE_EXISTS_SQL, expected_probe_params)]
    assert len(driver.executed) == 1
    assert driver.executed[0].build(dialect="db2").sql.startswith(f"CREATE TABLE {version_table} (")
    assert driver.commits == 1
    assert schema_checks == [driver, driver]


def test_record_migration_statement_binds_naive_utc_timestamp() -> None:
    """Standard migration record INSERT binds a naive UTC datetime for applied_at."""
    tracker = PydrdaSyncMigrationTracker()
    before = utc_now()
    built = tracker._record_migration_statement(
        version="0001",
        version_type="sequential",
        execution_sequence=1,
        description="initial",
        execution_time_ms=42,
        checksum="abc123",
        applied_by="tester",
    ).build(dialect="db2")
    after = utc_now()

    params = list(built.parameters.values())
    applied_at = params[4]
    assert isinstance(applied_at, dt.datetime)
    assert applied_at.tzinfo is None
    assert before <= applied_at <= after
    assert "replaces" not in built.sql
    assert "down_checksum" not in built.sql

    with_down = tracker._record_migration_statement(
        version="0001",
        version_type="sequential",
        execution_sequence=1,
        description="initial",
        execution_time_ms=42,
        checksum="abc123",
        applied_by="tester",
        down_checksum="down123",
    ).build(dialect="db2")
    assert "down_checksum" in with_down.sql
    assert with_down.parameters["down_checksum"] == "down123"


@pytest.mark.parametrize(
    ("replaces_input", "expected_replaces"),
    [(["0001", "0002"], "0001,0002"), (("0001", "0002", "0003"), "0001,0002,0003"), ("0001,0002", "0001,0002")],
)
def test_record_squashed_migration_statement_binds_naive_utc_and_replaces(
    replaces_input: "list[str] | tuple[str, ...] | str", expected_replaces: str
) -> None:
    """Squashed migration record INSERT binds naive UTC applied_at and joins replaces."""
    tracker = PydrdaSyncMigrationTracker()
    before = utc_now()
    built = tracker._record_squashed_migration_statement(
        version="0003",
        version_type="squashed",
        execution_sequence=3,
        description="squash",
        execution_time_ms=15,
        checksum="def456",
        applied_by="tester",
        replaces=replaces_input,
    ).build(dialect="db2")
    after = utc_now()

    params = list(built.parameters.values())
    applied_at = params[4]
    assert isinstance(applied_at, dt.datetime)
    assert applied_at.tzinfo is None
    assert before <= applied_at <= after
    assert params[-1] == expected_replaces
    assert "replaces" in built.sql
    assert "down_checksum" not in built.sql

    with_down = tracker._record_squashed_migration_statement(
        version="0003",
        version_type="squashed",
        execution_sequence=3,
        description="squash",
        execution_time_ms=15,
        checksum="def456",
        applied_by="tester",
        replaces=replaces_input,
        down_checksum="down456",
    ).build(dialect="db2")
    assert "down_checksum" in with_down.sql
    assert with_down.parameters["down_checksum"] == "down456"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (
            dt.datetime(2026, 4, 15, 14, 30, 0, tzinfo=dt.timezone(dt.timedelta(hours=2))),
            dt.datetime(2026, 4, 15, 12, 30, 0),
        ),
        (dt.datetime(2026, 4, 15, 12, 30, 0, tzinfo=dt.UTC), dt.datetime(2026, 4, 15, 12, 30, 0)),
        (dt.datetime(2026, 4, 15, 12, 30, 0), dt.datetime(2026, 4, 15, 12, 30, 0)),
        (None, None),
    ],
)
def test_to_db_timestamp_normalizes_aware_naive_and_none(
    value: "dt.datetime | None", expected: "dt.datetime | None"
) -> None:
    """Aware datetimes convert to naive UTC while naive datetimes and None stay unchanged."""
    result = to_db_timestamp(value)
    assert result == expected
    if result is not None:
        assert result.tzinfo is None


@pytest.mark.parametrize(
    ("table_name", "statement", "expected_params"),
    [
        ("app.my_table", "DROP TABLE app.my_table", ("APP", "MY_TABLE")),
        ("my_table", "DROP TABLE my_table", (None, "MY_TABLE")),
        ('"Mixed"."Tbl"', 'DROP TABLE "Mixed"."Tbl"', ("Mixed", "Tbl")),
    ],
)
def test_build_guarded_drop_table_populates_catalog_probe(
    table_name: str, statement: str, expected_params: "tuple[str | None, str]"
) -> None:
    """Guarded drop helper builds a DropStatement backed by SYSCAT.TABLES probe."""
    drop = build_guarded_drop_table(table_name, statement)
    assert drop.statement == statement
    assert drop.exists_sql == TABLE_EXISTS_SQL
    assert drop.exists_parameters == expected_params


@pytest.mark.parametrize(
    ("config_cls", "expected_tracker_cls"),
    [(PydrdaSyncConfig, PydrdaSyncMigrationTracker), (PydrdaAsyncConfig, PydrdaAsyncMigrationTracker)],
)
def test_config_migration_tracker_type_wiring(
    config_cls: "type[PydrdaSyncConfig | PydrdaAsyncConfig]",
    expected_tracker_cls: "type[PydrdaSyncMigrationTracker | PydrdaAsyncMigrationTracker]",
) -> None:
    """Pydrda sync and async configs expose their dedicated migration tracker classes."""
    assert config_cls.migration_tracker_type is expected_tracker_cls
    assert config_cls().migration_tracker_type is expected_tracker_cls
