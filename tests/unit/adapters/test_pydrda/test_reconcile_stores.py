"""Unit tests for pyDRDA Litestar, event queue, and ADK schema reconciliation."""

import inspect
from typing import Any

import pytest

from sqlspec.adapters.pydrda.adk import (
    PydrdaAsyncADKMemoryStore,
    PydrdaAsyncADKStore,
    PydrdaSyncADKMemoryStore,
    PydrdaSyncADKStore,
)
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.driver import PydrdaAsyncDriver, PydrdaSyncDriver
from sqlspec.adapters.pydrda.events import PydrdaAsyncEventQueueStore, PydrdaSyncEventQueueStore
from sqlspec.adapters.pydrda.litestar import PydrdaAsyncStore, PydrdaSyncStore
from sqlspec.adapters.pydrda.litestar.store import _session_companion_index, session_index_ddl
from sqlspec.extensions.adk.migrations import reconcile as adk_module
from sqlspec.extensions.adk.migrations.reconcile import reconcile as reconcile_adk
from sqlspec.extensions.events.migrations import reconcile as events_module
from sqlspec.extensions.events.migrations.reconcile import reconcile as reconcile_events
from sqlspec.extensions.litestar.migrations import reconcile as litestar_module
from sqlspec.extensions.litestar.migrations.reconcile import reconcile as reconcile_litestar
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.utils import UNCONDITIONAL_BUILTIN_RECONCILE_ADAPTERS, validate_builtin_reconcile_adapter
from tests.unit.adapters.test_pydrda._fakes import FakePydrdaAsyncConnection, FakePydrdaConnection, db2_description
from tests.unit.adapters.test_pydrda.conftest import PydrdaDriverMode

pytestmark = pytest.mark.anyio

_TABLE_COLUMNS = ("schema_name", "table_name", "table_type")
_COLUMN_COLUMNS = (
    "schema_name",
    "table_name",
    "column_name",
    "data_type",
    "is_nullable",
    "column_default",
    "ordinal_position",
    "max_length",
    "numeric_scale",
    "is_primary",
    "is_unique",
    "identity_generation",
    "is_generated",
)
_INDEX_COLUMNS = (
    "schema_name",
    "table_name",
    "index_name",
    "column_name",
    "column_position",
    "is_unique",
    "is_primary",
)


def _col_row(
    table: str, name: str, dtype: str, *, nullable: bool, ordinal: int, primary: bool = False, schema: str = "DB2INST1"
) -> tuple[Any, ...]:
    """Build a SYSCAT.COLUMNS introspection row tuple for test fixtures."""
    return (
        schema,
        table,
        name,
        dtype,
        1 if nullable else 0,
        None,
        ordinal,
        255,
        0,
        1 if primary else 0,
        1 if primary else 0,
        "N",
        0,
    )


def _session_column_rows(table: str = "LITESTAR_SESSION") -> list[tuple[Any, ...]]:
    """Build catalog column rows for the Litestar session table."""
    return [
        _col_row(table, "SESSION_ID", "VARCHAR", nullable=False, ordinal=1, primary=True),
        _col_row(table, "DATA", "BLOB", nullable=False, ordinal=2),
        _col_row(table, "EXPIRES_AT", "TIMESTAMP", nullable=True, ordinal=3),
        _col_row(table, "CREATED_AT", "TIMESTAMP", nullable=False, ordinal=4),
        _col_row(table, "UPDATED_AT", "TIMESTAMP", nullable=False, ordinal=5),
    ]


def _event_column_rows(table: str = "SQLSPEC_EVENT_QUEUE") -> list[tuple[Any, ...]]:
    """Build catalog column rows for the SQLSpec event queue table."""
    return [
        _col_row(table, "EVENT_ID", "VARCHAR", nullable=False, ordinal=1, primary=True),
        _col_row(table, "CHANNEL", "VARCHAR", nullable=False, ordinal=2),
        _col_row(table, "PAYLOAD_JSON", "VARCHAR", nullable=False, ordinal=3),
        _col_row(table, "METADATA_JSON", "VARCHAR", nullable=True, ordinal=4),
        _col_row(table, "STATUS", "VARCHAR", nullable=False, ordinal=5),
        _col_row(table, "AVAILABLE_AT", "TIMESTAMP", nullable=False, ordinal=6),
        _col_row(table, "LEASE_EXPIRES_AT", "TIMESTAMP", nullable=True, ordinal=7),
        _col_row(table, "ATTEMPTS", "INTEGER", nullable=False, ordinal=8),
        _col_row(table, "CREATED_AT", "TIMESTAMP", nullable=False, ordinal=9),
        _col_row(table, "ACKNOWLEDGED_AT", "TIMESTAMP", nullable=True, ordinal=10),
    ]


def _adk_table_columns(table: str) -> list[tuple[Any, ...]]:
    """Build catalog column rows for an ADK session or memory table."""
    if table == "ADK_SESSION":
        return [
            _col_row(table, "ID", "VARCHAR", nullable=False, ordinal=1, primary=True),
            _col_row(table, "APP_NAME", "VARCHAR", nullable=False, ordinal=2),
            _col_row(table, "USER_ID", "VARCHAR", nullable=False, ordinal=3),
            _col_row(table, "STATE", "CLOB", nullable=False, ordinal=4),
            _col_row(table, "CREATE_TIME", "TIMESTAMP", nullable=False, ordinal=5),
            _col_row(table, "UPDATE_TIME", "TIMESTAMP", nullable=False, ordinal=6),
        ]
    if table == "ADK_EVENT":
        return [
            _col_row(table, "ID", "VARCHAR", nullable=False, ordinal=1, primary=True),
            _col_row(table, "APP_NAME", "VARCHAR", nullable=False, ordinal=2),
            _col_row(table, "USER_ID", "VARCHAR", nullable=False, ordinal=3),
            _col_row(table, "SESSION_ID", "VARCHAR", nullable=False, ordinal=4),
            _col_row(table, "INVOCATION_ID", "VARCHAR", nullable=False, ordinal=5),
            _col_row(table, "TIMESTAMP", "TIMESTAMP", nullable=False, ordinal=6),
            _col_row(table, "EVENT_DATA", "CLOB", nullable=False, ordinal=7),
        ]
    if table == "ADK_APP_STATE":
        return [
            _col_row(table, "APP_NAME", "VARCHAR", nullable=False, ordinal=1, primary=True),
            _col_row(table, "STATE", "CLOB", nullable=False, ordinal=2),
            _col_row(table, "UPDATE_TIME", "TIMESTAMP", nullable=False, ordinal=3),
        ]
    if table == "ADK_USER_STATE":
        return [
            _col_row(table, "APP_NAME", "VARCHAR", nullable=False, ordinal=1, primary=True),
            _col_row(table, "USER_ID", "VARCHAR", nullable=False, ordinal=2, primary=True),
            _col_row(table, "STATE", "CLOB", nullable=False, ordinal=3),
            _col_row(table, "UPDATE_TIME", "TIMESTAMP", nullable=False, ordinal=4),
        ]
    if table == "ADK_INTERNAL_METADATA":
        return [
            _col_row(table, "KEY", "VARCHAR", nullable=False, ordinal=1, primary=True),
            _col_row(table, "VALUE", "VARCHAR", nullable=False, ordinal=2),
        ]
    return [
        _col_row(table, "ID", "VARCHAR", nullable=False, ordinal=1, primary=True),
        _col_row(table, "SESSION_ID", "VARCHAR", nullable=False, ordinal=2),
        _col_row(table, "APP_NAME", "VARCHAR", nullable=False, ordinal=3),
        _col_row(table, "USER_ID", "VARCHAR", nullable=False, ordinal=4),
        _col_row(table, "SCOPE", "VARCHAR", nullable=False, ordinal=5),
        _col_row(table, "EVENT_ID", "VARCHAR", nullable=False, ordinal=6),
        _col_row(table, "AUTHOR", "VARCHAR", nullable=True, ordinal=7),
        _col_row(table, "TIMESTAMP", "TIMESTAMP", nullable=False, ordinal=8),
        _col_row(table, "CONTENT_JSON", "CLOB", nullable=False, ordinal=9),
        _col_row(table, "CONTENT_TEXT", "CLOB", nullable=False, ordinal=10),
        _col_row(table, "METADATA_JSON", "CLOB", nullable=True, ordinal=11),
        _col_row(table, "INSERTED_AT", "TIMESTAMP", nullable=False, ordinal=12),
    ]


def _make_config(mode: PydrdaDriverMode, extension_config: dict[str, Any]) -> PydrdaSyncConfig | PydrdaAsyncConfig:
    """Create a sync or async pyDRDA config matching the active test mode."""
    if mode.is_async:
        return PydrdaAsyncConfig(
            connection_config={"host": "localhost", "database": "TESTDB"}, extension_config=extension_config
        )
    return PydrdaSyncConfig(
        connection_config={"host": "localhost", "database": "TESTDB"}, extension_config=extension_config
    )


def _make_driver(
    mode: PydrdaDriverMode, connection: FakePydrdaConnection | FakePydrdaAsyncConnection
) -> PydrdaSyncDriver | PydrdaAsyncDriver:
    """Create a sync or async pyDRDA migration driver with autocommit disabled."""
    if mode.is_async:
        return PydrdaAsyncDriver(connection, autocommit=False)
    return PydrdaSyncDriver(connection, autocommit=False)


async def _invoke_reconcile(fn: Any, context: MigrationContext) -> Any:
    """Invoke a sync or async reconcile entrypoint and await it when needed."""
    result = fn(context)
    if inspect.isawaitable(result):
        return await result
    return result


def _executed_ddl(connection: FakePydrdaConnection | FakePydrdaAsyncConnection) -> list[str]:
    """Return all non-query DDL statements executed across a connection's cursors."""
    return [
        sql.strip()
        for cursor in connection.cursors
        for sql, _ in cursor.executed
        if not sql.lstrip().upper().startswith(("SELECT", "WITH", "VALUES"))
    ]


class _DropCatalog:
    """Catalog fake whose DROP TABLE fails for absent tables, like Db2 SQLSTATE 42704."""

    def __init__(self, tables: set[str]) -> None:
        self.tables = tables
        self.dropped: list[str] = []

    def probe(self, parameters: tuple[str | None, str]) -> dict[str, int] | None:
        """Return a hit row when the catalog table name is still present."""
        return {"found": 1} if parameters[1] in self.tables else None

    def drop(self, statement: str) -> None:
        """Drop a present table or raise Db2 SQLSTATE 42704 if already absent."""
        name = statement.removeprefix("DROP TABLE ").upper()
        if name not in self.tables:
            msg = f"SQL0204N {name} is an undefined name. SQLSTATE=42704"
            raise RuntimeError(msg)
        self.tables.discard(name)
        self.dropped.append(name)


class _SyncDropDriver:
    """Minimal synchronous driver double exercising catalog-probed drops."""

    def __init__(self, catalog: _DropCatalog) -> None:
        self._catalog = catalog

    def select_one_or_none(self, _sql: str, parameters: tuple[str | None, str]) -> dict[str, int] | None:
        """Probe the fake catalog for a table."""
        return self._catalog.probe(parameters)

    def execute_script(self, statement: str) -> None:
        """Execute a DROP TABLE statement against the fake catalog."""
        self._catalog.drop(statement)


class _AsyncDropDriver:
    """Minimal asynchronous driver double exercising catalog-probed drops."""

    def __init__(self, catalog: _DropCatalog) -> None:
        self._catalog = catalog

    async def select_one_or_none(self, _sql: str, parameters: tuple[str | None, str]) -> dict[str, int] | None:
        """Asynchronously probe the fake catalog for a table."""
        return self._catalog.probe(parameters)

    async def execute_script(self, statement: str) -> None:
        """Asynchronously execute a DROP TABLE statement against the fake catalog."""
        self._catalog.drop(statement)


@pytest.mark.parametrize("config_class", [PydrdaSyncConfig, PydrdaAsyncConfig])
def test_validate_builtin_reconcile_adapter_accepts_pydrda(config_class: type[Any]) -> None:
    """validate_builtin_reconcile_adapter accepts both PydrdaSyncConfig and PydrdaAsyncConfig."""
    config = config_class(connection_config={"host": "localhost", "database": "TESTDB"})
    assert "pydrda" in UNCONDITIONAL_BUILTIN_RECONCILE_ADAPTERS
    assert validate_builtin_reconcile_adapter(config) == "pydrda"


@pytest.mark.parametrize(
    ("table_name", "expected_table", "expected_schema"),
    [("litestar_session", "LITESTAR_SESSION", None), ("app_schema.litestar_session", "LITESTAR_SESSION", "APP_SCHEMA")],
    ids=["unqualified", "schema_qualified"],
)
def test_session_companion_index_uses_catalog_folded_names(
    table_name: str, expected_table: str, expected_schema: str | None
) -> None:
    """_session_companion_index returns upper-folded catalog table, schema, and index names."""
    companion = _session_companion_index(table_name)
    assert companion.name == "IX_LITESTAR_SESSION_EXP"
    assert companion.table == expected_table
    assert companion.schema == expected_schema
    assert companion.ddl == session_index_ddl(table_name)


async def test_pydrda_litestar_reconcile_repairs_missing_session_index(pydrda_mode: PydrdaDriverMode) -> None:
    """Litestar reconcile repairs a missing Db2 session expiry index once without committing."""
    table_rows = [("DB2INST1", "LITESTAR_SESSION", "BASE TABLE")]
    cursors = [
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=_session_column_rows(), description=db2_description(*_COLUMN_COLUMNS)),
        pydrda_mode.make_cursor(rows=[], description=db2_description(*_INDEX_COLUMNS)),
        pydrda_mode.make_cursor(),
    ]
    connection = pydrda_mode.make_connection(cursors=cursors)
    driver = _make_driver(pydrda_mode, connection)
    config = _make_config(pydrda_mode, {"litestar": {"migration_mode": "reconcile"}})
    store: PydrdaAsyncStore | PydrdaSyncStore = (
        PydrdaAsyncStore(config) if isinstance(config, PydrdaAsyncConfig) else PydrdaSyncStore(config)
    )
    assert [idx.name for idx in store.get_companion_indexes()] == ["IX_LITESTAR_SESSION_EXP"]

    ctx = MigrationContext(config=config, dialect="db2", driver=driver)
    await _invoke_reconcile(reconcile_litestar, ctx)

    assert _executed_ddl(connection) == [session_index_ddl("litestar_session")]
    assert connection.commits == 0


async def test_pydrda_litestar_reconcile_skips_present_uppercase_index(pydrda_mode: PydrdaDriverMode) -> None:
    """Litestar reconcile emits no DDL when the catalog already reports the upper-case Db2 index."""
    table_rows = [("DB2INST1", "LITESTAR_SESSION", "BASE TABLE")]
    index_rows = [("DB2INST1", "LITESTAR_SESSION", "IX_LITESTAR_SESSION_EXP", "EXPIRES_AT", 1, 0, 0)]
    cursors = [
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=_session_column_rows(), description=db2_description(*_COLUMN_COLUMNS)),
        pydrda_mode.make_cursor(rows=index_rows, description=db2_description(*_INDEX_COLUMNS)),
    ]
    connection = pydrda_mode.make_connection(cursors=cursors)
    driver = _make_driver(pydrda_mode, connection)
    config = _make_config(pydrda_mode, {"litestar": {"migration_mode": "reconcile"}})

    ctx = MigrationContext(config=config, dialect="db2", driver=driver)
    await _invoke_reconcile(reconcile_litestar, ctx)

    assert _executed_ddl(connection) == []
    assert connection.commits == 0


@pytest.mark.parametrize(
    ("index_rows", "expected_ddl"),
    [
        (
            [],
            [
                "CREATE INDEX idx_sqlspec_event_queue_channel_status ON sqlspec_event_queue(channel, status, available_at)"
            ],
        ),
        ([("DB2INST1", "SQLSPEC_EVENT_QUEUE", "IDX_SQLSPEC_EVENT_QUEUE_CHANNEL_STATUS", "CHANNEL", 1, 0, 0)], []),
    ],
    ids=["missing_index", "present_uppercase_index"],
)
async def test_pydrda_events_reconcile_repairs_missing_index_and_skips_when_present(
    pydrda_mode: PydrdaDriverMode, index_rows: list[tuple[Any, ...]], expected_ddl: list[str]
) -> None:
    """Events reconcile repairs the Db2 queue index once when absent and skips DDL when present."""
    table_rows = [("DB2INST1", "SQLSPEC_EVENT_QUEUE", "BASE TABLE")]
    cursors = [
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=_event_column_rows(), description=db2_description(*_COLUMN_COLUMNS)),
        pydrda_mode.make_cursor(rows=index_rows, description=db2_description(*_INDEX_COLUMNS)),
    ]
    if expected_ddl:
        cursors.append(pydrda_mode.make_cursor())
    connection = pydrda_mode.make_connection(cursors=cursors)
    config = _make_config(pydrda_mode, {"events": {"migration_mode": "reconcile"}})

    await _invoke_reconcile(
        reconcile_events, MigrationContext(config=config, dialect="db2", driver=_make_driver(pydrda_mode, connection))
    )

    assert _executed_ddl(connection) == expected_ddl
    assert connection.commits == 0


async def test_pydrda_adk_reconcile_entrypoint_repairs_session_and_memory_indexes(
    pydrda_mode: PydrdaDriverMode,
) -> None:
    """ADK reconcile repairs a single missing Db2 memory index across session and memory stores without committing."""
    adk_tables = ["ADK_SESSION", "ADK_EVENT", "ADK_APP_STATE", "ADK_USER_STATE", "ADK_INTERNAL_METADATA", "ADK_MEMORY"]
    table_rows = [("DB2INST1", name, "BASE TABLE") for name in adk_tables]
    session_indexes = [
        ("DB2INST1", "ADK_SESSION", "IDX_ADK_SESSION_APP_USER", "APP_NAME", 1, 0, 0),
        ("DB2INST1", "ADK_SESSION", "IDX_ADK_SESSION_UPDATE_TIME", "UPDATE_TIME", 1, 0, 0),
    ]
    event_indexes = [
        ("DB2INST1", "ADK_EVENT", "IDX_ADK_EVENT_SCOPE", "APP_NAME", 1, 0, 0),
        ("DB2INST1", "ADK_EVENT", "IDX_ADK_EVENT_SESSION", "SESSION_ID", 1, 0, 0),
        ("DB2INST1", "ADK_EVENT", "IDX_ADK_EVENT_INVOCATION", "INVOCATION_ID", 1, 0, 0),
        ("DB2INST1", "ADK_EVENT", "IDX_ADK_EVENT_TIMESTAMP", "TIMESTAMP", 1, 0, 0),
        ("DB2INST1", "ADK_EVENT", "IDX_ADK_EVENT_APP_TIMESTAMP", "APP_NAME", 1, 0, 0),
    ]
    memory_indexes = [
        ("DB2INST1", "ADK_MEMORY", "IDX_ADK_MEMORY_SCOPE", "APP_NAME", 1, 0, 0),
        ("DB2INST1", "ADK_MEMORY", "IDX_ADK_MEMORY_SESSION", "SESSION_ID", 1, 0, 0),
    ]
    cursors = [
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        pydrda_mode.make_cursor(rows=table_rows, description=db2_description(*_TABLE_COLUMNS)),
        *(
            pydrda_mode.make_cursor(rows=_adk_table_columns(name), description=db2_description(*_COLUMN_COLUMNS))
            for name in adk_tables
        ),
        pydrda_mode.make_cursor(rows=session_indexes, description=db2_description(*_INDEX_COLUMNS)),
        pydrda_mode.make_cursor(rows=event_indexes, description=db2_description(*_INDEX_COLUMNS)),
        pydrda_mode.make_cursor(rows=memory_indexes, description=db2_description(*_INDEX_COLUMNS)),
        pydrda_mode.make_cursor(),
    ]
    connection = pydrda_mode.make_connection(cursors=cursors)
    config = _make_config(pydrda_mode, {"adk": {"migration_mode": "reconcile", "enable_memory": True}})

    await _invoke_reconcile(
        reconcile_adk, MigrationContext(config=config, dialect="db2", driver=_make_driver(pydrda_mode, connection))
    )

    assert _executed_ddl(connection) == ["CREATE INDEX idx_adk_memory_inserted ON adk_memory (inserted_at)"]
    assert connection.commits == 0


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
async def test_pydrda_extension_downgrades_skip_tables_already_dropped(is_async: bool) -> None:
    """Retrying a partially applied downgrade drops only the tables the catalog still lists."""
    extension_config: Any = {"adk": {"enable_memory": True}}
    if is_async:
        config: Any = PydrdaAsyncConfig(
            connection_config={"host": "localhost", "database": "SAMPLE"}, extension_config=extension_config
        )
        adk_stores: list[Any] = [PydrdaAsyncADKStore(config), PydrdaAsyncADKMemoryStore(config)]
        session_store: Any = PydrdaAsyncStore(config)
        queue_store: Any = PydrdaAsyncEventQueueStore(config)
    else:
        config = PydrdaSyncConfig(
            connection_config={"host": "localhost", "database": "SAMPLE"}, extension_config=extension_config
        )
        adk_stores = [PydrdaSyncADKStore(config), PydrdaSyncADKMemoryStore(config)]
        session_store = PydrdaSyncStore(config)
        queue_store = PydrdaSyncEventQueueStore(config)

    async def run(module: Any, *args: Any) -> None:
        if is_async:
            await module._downgrade_async(*args)
        else:
            module._downgrade_sync(*args)

    catalog = _DropCatalog({"ADK_SESSION", "ADK_EVENT", "ADK_MEMORY", "LITESTAR_SESSION"})
    driver: Any = _AsyncDropDriver(catalog) if is_async else _SyncDropDriver(catalog)
    await run(adk_module, driver, adk_stores)
    await run(adk_module, driver, adk_stores)
    await run(litestar_module, driver, session_store)
    await run(litestar_module, driver, session_store)
    await run(events_module, driver, queue_store, True)
    assert catalog.dropped == ["ADK_MEMORY", "ADK_EVENT", "ADK_SESSION", "LITESTAR_SESSION"]
    assert catalog.tables == set()
