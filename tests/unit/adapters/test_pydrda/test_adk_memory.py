"""Unit tests for pydrda sync and async ADK memory stores."""

import ast
import datetime as dt
import pathlib
from typing import Any, Literal

import pytest

from sqlspec.adapters.pydrda.adk._memory import PydrdaAsyncADKMemoryStore, PydrdaSyncADKMemoryStore
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL
from sqlspec.adapters.pydrda.driver import PydrdaAsyncDriver, PydrdaSyncDriver
from sqlspec.exceptions import SQLSpecError
from sqlspec.extensions.adk.memory import StoredMemory
from tests.unit.adapters.test_pydrda._fakes import FakeDrdaAioModule, FakeDrdaModule, db2_description, pydrda_error
from tests.unit.adapters.test_pydrda.conftest import PydrdaDriverMode

MEMORY_COLUMNS = (
    "id",
    "session_id",
    "app_name",
    "user_id",
    "scope",
    "event_id",
    "author",
    "timestamp",
    "content_json",
    "content_text",
    "metadata_json",
    "inserted_at",
)

UNDEFINED_NAME_TEXT = '"DB2INST1.ADK_MEMORY_ENTRIES" is an undefined name.'


class _FakeSyncDataDictionary:
    """Minimal sync data dictionary stub for companion index reconciliation tests."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str | None, str]] = []

    def get_indexes(self, driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        del driver
        self.calls.append((schema, table))
        return list(self._rows)


class _FakeAsyncDataDictionary:
    """Minimal async data dictionary stub for companion index reconciliation tests."""

    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows
        self.calls: list[tuple[str | None, str]] = []

    async def get_indexes(self, driver: Any, *, table: str, schema: str | None = None) -> list[dict[str, Any]]:
        del driver
        self.calls.append((schema, table))
        return list(self._rows)


class _FakeSyncReconcileDriver:
    """Minimal sync driver stub capturing companion index DDL without committing."""

    def __init__(self, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        self.data_dictionary = _FakeSyncDataDictionary(existing_indexes or [])
        self.executed: list[str] = []
        self.commit_calls = 0

    def execute(self, sql: str) -> None:
        self.executed.append(sql)

    def commit(self) -> None:
        self.commit_calls += 1


class _FakeAsyncReconcileDriver:
    """Minimal async driver stub capturing companion index DDL without committing."""

    def __init__(self, existing_indexes: list[dict[str, Any]] | None = None) -> None:
        self.data_dictionary = _FakeAsyncDataDictionary(existing_indexes or [])
        self.executed: list[str] = []
        self.commit_calls = 0

    async def execute(self, sql: str) -> None:
        self.executed.append(sql)

    async def commit(self) -> None:
        self.commit_calls += 1


def _sample_entry(
    entry_id: str,
    event_id: str,
    *,
    session_id: str = "s1",
    app_name: str = "app",
    user_id: str = "u1",
    scope: Literal["user", "app"] = "user",
    content_text: str = "remember this",
) -> StoredMemory:
    ts = dt.datetime(2026, 9, 24, 12, 0, 0, tzinfo=dt.UTC)
    return StoredMemory(
        id=entry_id,
        session_id=session_id,
        app_name=app_name,
        user_id=user_id,
        scope=scope,
        event_id=event_id,
        author="user",
        timestamp=ts,
        content_json={"text": content_text},
        content_text=content_text,
        metadata_json={"source": "unit"},
        inserted_at=ts,
        embedding=None,
    )


def _build_store(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    *cursors: Any,
    adk: dict[str, Any] | None = None,
    read_cursors: tuple[Any, ...] | None = None,
    rollback_error: BaseException | None = None,
) -> tuple[PydrdaSyncADKMemoryStore | PydrdaAsyncADKMemoryStore, Any, Any | None]:
    drda_mod, aio_mod = fake_drda
    primary_conn = pydrda_mode.make_connection(cursors=list(cursors), rollback_error=rollback_error)
    read_conn = pydrda_mode.make_connection(cursors=list(read_cursors)) if read_cursors is not None else None
    scripted_conns: list[Any] = [primary_conn] if read_conn is None else [primary_conn, read_conn]
    if pydrda_mode.is_async:
        aio_mod._scripted.extend(scripted_conns)
        primary_cfg = PydrdaAsyncConfig(connection_config={"host": "localhost", "database": "TESTDB"})
        primary_cfg.extension_config["adk"] = dict(adk or {})
        read_cfg = (
            PydrdaAsyncConfig(connection_config={"host": "replica.local", "database": "TESTDB"})
            if read_conn is not None
            else None
        )
        if read_cfg is not None:
            read_cfg.extension_config["adk"] = dict(adk or {})
        store: PydrdaSyncADKMemoryStore | PydrdaAsyncADKMemoryStore = PydrdaAsyncADKMemoryStore(
            primary_cfg, read_config=read_cfg
        )
    else:
        drda_mod._scripted.extend(scripted_conns)
        primary_cfg_sync = PydrdaSyncConfig(connection_config={"host": "localhost", "database": "TESTDB"})
        primary_cfg_sync.extension_config["adk"] = dict(adk or {})
        read_cfg_sync = (
            PydrdaSyncConfig(connection_config={"host": "replica.local", "database": "TESTDB"})
            if read_conn is not None
            else None
        )
        if read_cfg_sync is not None:
            read_cfg_sync.extension_config["adk"] = dict(adk or {})
        store = PydrdaSyncADKMemoryStore(primary_cfg_sync, read_config=read_cfg_sync)
    return store, primary_conn, read_conn


def _utc_naive_now() -> dt.datetime:
    return dt.datetime.now(dt.UTC).replace(tzinfo=None)


def test_memory_store_module_contracts() -> None:
    """Verify exports, slots, adapter_name, table-part cap, and zero db2 imports."""
    assert PydrdaSyncADKMemoryStore.adapter_name == "pydrda"
    assert PydrdaAsyncADKMemoryStore.adapter_name == "pydrda"
    assert PydrdaSyncADKMemoryStore._max_table_name_parts == 2
    assert PydrdaAsyncADKMemoryStore._max_table_name_parts == 2
    assert PydrdaSyncADKMemoryStore.__slots__ == ()
    assert PydrdaAsyncADKMemoryStore.__slots__ == ()

    module_path = pathlib.Path("sqlspec/adapters/pydrda/adk/_memory.py")
    tree = ast.parse(module_path.read_text(encoding="utf-8"))
    imported_modules = [
        node.module for node in ast.walk(tree) if isinstance(node, ast.ImportFrom) and node.module is not None
    ]
    assert not any(mod.startswith("sqlspec.adapters.db2") for mod in imported_modules)


def test_disabled_store_guards(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Disabled memory stores reject insert/search and make schema methods no-ops."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda, adk={"enable_memory": False})

    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        pydrda_mode.run(store.insert_memory_entries([_sample_entry("m1", "e1")]))

    with pytest.raises(RuntimeError, match="Memory store is disabled"):
        pydrda_mode.run(store.search_entries("hello", "app", "u1"))

    pydrda_mode.run(store.create_tables())
    assert conn.executed == []
    assert conn.commits == 0

    if pydrda_mode.is_async:
        assert isinstance(store, PydrdaAsyncADKMemoryStore)
        reconcile_driver: Any = _FakeAsyncReconcileDriver()
        assert pydrda_mode.run(store.get_schema_targets_async(reconcile_driver)) == []
        pydrda_mode.run(store.reconcile_companion_objects_async(reconcile_driver))
    else:
        assert isinstance(store, PydrdaSyncADKMemoryStore)
        reconcile_driver = _FakeSyncReconcileDriver()
        assert store.get_schema_targets_sync(reconcile_driver) == []
        store.reconcile_companion_objects_sync(reconcile_driver)

    assert reconcile_driver.data_dictionary.calls == []
    assert reconcile_driver.executed == []


def test_create_tables_creates_missing_table_and_indexes(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """create_tables probes catalog for table and 3 indexes, creates missing ones, and commits."""

    def _probe_miss() -> Any:
        return pydrda_mode.make_cursor(rows=[], description=db2_description("1"))

    def _ddl_ok() -> Any:
        return pydrda_mode.make_cursor(rowcount=-1)

    store, conn, _ = _build_store(
        pydrda_mode,
        fake_drda,
        _probe_miss(),
        _ddl_ok(),
        _probe_miss(),
        _ddl_ok(),
        _probe_miss(),
        _ddl_ok(),
        _probe_miss(),
        _ddl_ok(),
    )

    pydrda_mode.run(store.create_tables())

    sqls = [sql for sql, _ in conn.executed]
    assert sqls[0] == TABLE_EXISTS_SQL
    assert "CREATE TABLE adk_memory" in sqls[1]
    assert sqls[2] == INDEX_EXISTS_SQL
    assert "CREATE INDEX idx_adk_memory_scope" in sqls[3]
    assert sqls[4] == INDEX_EXISTS_SQL
    assert "CREATE INDEX idx_adk_memory_session" in sqls[5]
    assert sqls[6] == INDEX_EXISTS_SQL
    assert "CREATE INDEX idx_adk_memory_inserted" in sqls[7]
    assert conn.commits >= 1


def test_create_tables_delegates_to_reconcile_when_create_schema_disabled(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], monkeypatch: pytest.MonkeyPatch
) -> None:
    """create_tables calls reconcile_schema when create_schema is False."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda, adk={"create_schema": False, "manage_schema": True})
    called: list[bool] = []

    if pydrda_mode.is_async:

        async def _fake_reconcile(self: Any, *, assume_existing: bool = False) -> None:
            del self
            called.append(assume_existing)

        monkeypatch.setattr(type(store), "reconcile_schema", _fake_reconcile)
    else:

        def _fake_reconcile_sync(self: Any, *, assume_existing: bool = False) -> None:
            del self
            called.append(assume_existing)

        monkeypatch.setattr(type(store), "reconcile_schema", _fake_reconcile_sync)

    pydrda_mode.run(store.create_tables())

    assert called == [False]
    assert conn.executed == []


def test_insert_memory_entries_empty_returns_zero(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Empty insert returns 0 without executing SQL or opening a session."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda)

    inserted = pydrda_mode.run(store.insert_memory_entries([]))

    assert inserted == 0
    assert conn.executed == []
    assert conn.commits == 0


@pytest.mark.parametrize("existing_case", ["lower", "upper"])
def test_insert_memory_entries_deduplicates_and_commits_once(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], existing_case: str
) -> None:
    """Batch insert deduplicates in-batch and against DB rows inside one transaction."""
    columns = ("app_name", "user_id", "event_id") if existing_case == "lower" else ("APP_NAME", "USER_ID", "EVENT_ID")
    existing_cursor = pydrda_mode.make_cursor(
        rows=[("app", "u1", "evt-existing")],
        description=[(name, None, None, None, None, None, None) for name in columns],
    )
    insert_cursor_1 = pydrda_mode.make_cursor(rowcount=-1)
    insert_cursor_2 = pydrda_mode.make_cursor(rowcount=-1)
    store, conn, _ = _build_store(pydrda_mode, fake_drda, existing_cursor, insert_cursor_1, insert_cursor_2)

    entries = [
        _sample_entry("m1", "evt-existing"),
        _sample_entry("m2", "evt-new-1"),
        _sample_entry("m2-dup", "evt-new-1"),
        _sample_entry("m3", "evt-new-2"),
    ]

    inserted = pydrda_mode.run(store.insert_memory_entries(entries))

    assert inserted == 2
    assert conn.commits == 1
    assert len(conn.executed) == 3
    select_sql, select_params = conn.executed[0]
    assert select_sql == "SELECT app_name, user_id, event_id FROM adk_memory WHERE event_id IN (?, ?, ?)"
    assert select_params == ("evt-existing", "evt-new-1", "evt-new-2")
    assert "INSERT INTO adk_memory" in conn.executed[1][0]
    assert conn.executed[1][1][0] == "m2"
    assert conn.executed[2][1][0] == "m3"


def test_insert_memory_entries_with_owner_id_column(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Owner ID column is appended to INSERT columns and bound parameters."""
    existing_cursor = pydrda_mode.make_cursor(rows=[], description=db2_description("app_name", "user_id", "event_id"))
    insert_cursor = pydrda_mode.make_cursor(rowcount=-1)
    store, conn, _ = _build_store(
        pydrda_mode, fake_drda, existing_cursor, insert_cursor, adk={"owner_id_column": "tenant_id VARCHAR(64)"}
    )

    inserted = pydrda_mode.run(store.insert_memory_entries([_sample_entry("m1", "evt-1")], owner_id="tenant-42"))

    assert inserted == 1
    assert conn.commits == 1
    insert_sql, insert_params = conn.executed[1]
    assert "tenant_id" in insert_sql
    assert insert_params[-1] == "tenant-42"


def test_insert_memory_entries_rolls_back_on_error(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Failed insert rolls back the transaction and propagates the error."""
    existing_cursor = pydrda_mode.make_cursor(rows=[], description=db2_description("app_name", "user_id", "event_id"))
    failing_cursor = pydrda_mode.make_cursor(error=pydrda_error(-803, "23505", "Duplicate key"))
    store, conn, _ = _build_store(pydrda_mode, fake_drda, existing_cursor, failing_cursor)

    with pytest.raises(SQLSpecError):
        pydrda_mode.run(store.insert_memory_entries([_sample_entry("m1", "evt-1")]))

    assert conn.commits == 0
    assert conn.rollbacks >= 1


@pytest.mark.parametrize(
    ("scope_filter", "expected_where", "expected_params"),
    [
        (
            "all",
            "app_name = ? AND ((scope = 'user' AND user_id = ?) OR scope = 'app')",
            ("test_app", "user_1", "hello"),
        ),
        ("user", "app_name = ? AND scope = 'user' AND user_id = ?", ("test_app", "user_1", "hello")),
        ("app", "app_name = ? AND scope = 'app'", ("test_app", "hello")),
    ],
)
def test_search_entries_sql_and_decoding(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    scope_filter: Literal["all", "user", "app"],
    expected_where: str,
    expected_params: tuple[Any, ...],
) -> None:
    """search_entries emits case-insensitive LOCATE, FETCH FIRST, and decodes StoredMemory rows."""
    stored_ts = dt.datetime(2026, 9, 24, 15, 30, 0)
    search_cursor = pydrda_mode.make_cursor(
        rows=[
            (
                "m1",
                "s1",
                "test_app",
                "user_1",
                "user",
                "e1",
                "user",
                stored_ts,
                '{"text":"hello world"}',
                "hello world",
                '{"tag":"a"}',
                stored_ts,
            )
        ],
        description=db2_description(*MEMORY_COLUMNS),
    )
    store, conn, _ = _build_store(pydrda_mode, fake_drda, search_cursor)

    results = pydrda_mode.run(store.search_entries("hello", "test_app", "user_1", limit=7, scope_filter=scope_filter))

    [(sql, params)] = conn.executed
    assert expected_where in sql
    assert "LOCATE(LOWER(CAST(? AS VARCHAR(4000))), LOWER(content_text)) > 0" in sql
    assert "FETCH FIRST 7 ROWS ONLY" in sql
    assert params == expected_params
    assert len(results) == 1
    assert results[0]["id"] == "m1"
    assert results[0]["content_json"] == {"text": "hello world"}
    assert results[0]["metadata_json"] == {"tag": "a"}
    assert results[0]["timestamp"] == dt.datetime(2026, 9, 24, 15, 30, 0, tzinfo=dt.UTC)
    assert results[0]["embedding"] is None


@pytest.mark.parametrize("limit", [0, -5])
def test_search_entries_non_positive_limit_short_circuits(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], limit: int
) -> None:
    """Zero or negative search limit returns [] without hitting the database."""
    store, conn, _ = _build_store(pydrda_mode, fake_drda)

    results = pydrda_mode.run(store.search_entries("hello", "app", "u1", limit=limit))

    assert results == []
    assert conn.executed == []


def test_search_entries_missing_table_vs_other_error(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """SQLSTATE 42704 returns []; other Db2 errors propagate."""
    missing_cursor = pydrda_mode.make_cursor(error=pydrda_error(-204, "42704", UNDEFINED_NAME_TEXT))
    store, _, _ = _build_store(pydrda_mode, fake_drda, missing_cursor)
    assert pydrda_mode.run(store.search_entries("hello", "app", "u1")) == []

    syntax_cursor = pydrda_mode.make_cursor(error=pydrda_error(-104, "42601", "Unexpected token"))
    failing_store, _, _ = _build_store(pydrda_mode, fake_drda, syntax_cursor)
    with pytest.raises(SQLSpecError):
        pydrda_mode.run(failing_store.search_entries("hello", "app", "u1"))


def test_search_entries_uses_read_replica(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """search_entries routes reads through _provide_replica_session(primary=False)."""
    read_cursor = pydrda_mode.make_cursor(rows=[], description=db2_description(*MEMORY_COLUMNS))
    store, primary_conn, read_conn = _build_store(pydrda_mode, fake_drda, read_cursors=(read_cursor,))
    assert read_conn is not None
    if pydrda_mode.is_async:
        fake_drda[1]._scripted.clear()
        fake_drda[1]._scripted.append(read_conn)
    else:
        fake_drda[0]._scripted.clear()
        fake_drda[0]._scripted.append(read_conn)

    assert pydrda_mode.run(store.search_entries("hello", "app", "u1")) == []
    assert primary_conn.executed == []
    assert len(read_conn.executed) == 1
    assert "FETCH FIRST 20 ROWS ONLY" in read_conn.executed[0][0]


@pytest.mark.parametrize(
    ("count_value", "delete_rowcount", "expected_deleted"), [(2, -1, 2), (0, -1, 0), (None, -1, 0), (2, 5, 5)]
)
def test_delete_entries_by_session_count_then_delete(
    pydrda_mode: PydrdaDriverMode,
    fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule],
    count_value: int | None,
    delete_rowcount: int,
    expected_deleted: int,
) -> None:
    """delete_entries_by_session counts then deletes in one transaction and handles rowcount=-1."""
    count_cursor = pydrda_mode.make_cursor(rows=[(count_value,)], description=db2_description("row_count"))
    delete_cursor = pydrda_mode.make_cursor(rowcount=delete_rowcount)
    store, conn, _ = _build_store(pydrda_mode, fake_drda, count_cursor, delete_cursor)

    deleted = pydrda_mode.run(store.delete_entries_by_session("s1", "app", "u1"))

    assert deleted == expected_deleted
    assert conn.commits == 1
    assert len(conn.executed) == 2
    assert conn.executed[0] == (
        "SELECT COUNT(*) AS row_count FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?",
        ("s1", "app", "u1"),
    )
    assert conn.executed[1] == (
        "DELETE FROM adk_memory WHERE session_id = ? AND app_name = ? AND user_id = ?",
        ("s1", "app", "u1"),
    )


def test_delete_entries_older_than_count_then_delete_with_unknown_rowcount(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """delete_entries_older_than binds naive-UTC cutoff, counts, deletes, commits once, returns 2."""
    count_cursor = pydrda_mode.make_cursor(rows=[(2,)], description=db2_description("row_count"))
    delete_cursor = pydrda_mode.make_cursor(rowcount=-1)
    store, conn, _ = _build_store(pydrda_mode, fake_drda, count_cursor, delete_cursor)

    deleted = pydrda_mode.run(store.delete_entries_older_than(30, app_name="app", scope="user"))

    assert deleted == 2
    assert conn.commits == 1
    [(count_sql, count_params), (delete_sql, delete_params)] = conn.executed
    assert (
        count_sql == "SELECT COUNT(*) AS row_count FROM adk_memory WHERE inserted_at < ? AND app_name = ? AND scope = ?"
    )
    assert delete_sql == "DELETE FROM adk_memory WHERE inserted_at < ? AND app_name = ? AND scope = ?"
    assert count_params == delete_params
    cutoff = count_params[0]
    assert isinstance(cutoff, dt.datetime)
    assert cutoff.tzinfo is None
    assert abs((cutoff - (_utc_naive_now() - dt.timedelta(days=30))).total_seconds()) < 2
    assert count_params[1:] == ("app", "user")


@pytest.mark.parametrize("method", ["session", "older_than"])
def test_delete_missing_table_returns_zero(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], method: str
) -> None:
    """SQLSTATE 42704 during _delete_counted rolls back and returns 0."""
    missing_cursor = pydrda_mode.make_cursor(error=pydrda_error(-204, "42704", UNDEFINED_NAME_TEXT))
    store, conn, _ = _build_store(pydrda_mode, fake_drda, missing_cursor)

    if method == "session":
        deleted = pydrda_mode.run(store.delete_entries_by_session("s1", "app", "u1"))
    else:
        deleted = pydrda_mode.run(store.delete_entries_older_than(30, app_name="app"))

    assert deleted == 0
    assert conn.commits == 0
    assert conn.rollbacks >= 1


def test_delete_non_missing_error_propagates_with_rollback_suppressed(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Non-42704 errors propagate even if driver.rollback() itself raises."""
    failing_cursor = pydrda_mode.make_cursor(error=pydrda_error(-104, "42601", "Unexpected token"))
    store, _, _ = _build_store(pydrda_mode, fake_drda, failing_cursor)

    rollback_calls = 0

    if pydrda_mode.is_async:
        orig_async = PydrdaAsyncDriver.rollback

        async def _broken_rollback_async(self: Any) -> None:
            nonlocal rollback_calls
            rollback_calls += 1
            if rollback_calls == 1:
                msg = "transient rollback failure"
                raise RuntimeError(msg)
            await orig_async(self)

        monkeypatch.setattr(PydrdaAsyncDriver, "rollback", _broken_rollback_async)
    else:
        orig_sync = PydrdaSyncDriver.rollback

        def _broken_rollback_sync(self: Any) -> None:
            nonlocal rollback_calls
            rollback_calls += 1
            if rollback_calls == 1:
                msg = "transient rollback failure"
                raise RuntimeError(msg)
            orig_sync(self)

        monkeypatch.setattr(PydrdaSyncDriver, "rollback", _broken_rollback_sync)

    with pytest.raises(SQLSpecError):
        pydrda_mode.run(store.delete_entries_by_session("s1", "app", "u1"))

    assert rollback_calls >= 1


def test_schema_targets_and_downgrade_drops_for_qualified_table(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """Qualified table produces upper-folded SchemaTarget and catalog-probed DropStatement."""
    store, _, _ = _build_store(pydrda_mode, fake_drda, adk={"memory_table": "app.adk_memory"})

    if pydrda_mode.is_async:
        assert isinstance(store, PydrdaAsyncADKMemoryStore)
        targets = pydrda_mode.run(store.get_schema_targets_async(_FakeAsyncReconcileDriver()))
    else:
        assert isinstance(store, PydrdaSyncADKMemoryStore)
        targets = store.get_schema_targets_sync(_FakeSyncReconcileDriver())

    assert len(targets) == 1
    target = targets[0]
    assert target.schema == "APP"
    assert target.table_name == "ADK_MEMORY"

    drops = store.downgrade_drops()
    assert len(drops) == 1
    assert drops[0].statement == "DROP TABLE app.adk_memory"
    assert drops[0].exists_sql == TABLE_EXISTS_SQL
    assert drops[0].exists_parameters == ("APP", "ADK_MEMORY")


def test_reconcile_companion_objects_creates_missing_indexes_without_committing(
    pydrda_mode: PydrdaDriverMode, fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]
) -> None:
    """reconcile_companion_objects creates absent indexes and never calls commit."""
    store, _, _ = _build_store(pydrda_mode, fake_drda, adk={"memory_table": "app.adk_memory"})
    existing = [{"table_name": "ADK_MEMORY", "index_name": "IDX_APP_ADK_MEMORY_SCOPE", "schema_name": "APP"}]

    if pydrda_mode.is_async:
        assert isinstance(store, PydrdaAsyncADKMemoryStore)
        driver: Any = _FakeAsyncReconcileDriver(existing)
        pydrda_mode.run(store.reconcile_companion_objects_async(driver))
    else:
        assert isinstance(store, PydrdaSyncADKMemoryStore)
        driver = _FakeSyncReconcileDriver(existing)
        store.reconcile_companion_objects_sync(driver)

    assert driver.data_dictionary.calls == [("APP", "ADK_MEMORY")]
    assert len(driver.executed) == 2
    assert 'CREATE INDEX "APP"."IDX_APP_ADK_MEMORY_SESSION" ON app.adk_memory' in driver.executed[0]
    assert 'CREATE INDEX "APP"."IDX_APP_ADK_MEMORY_INSERTED" ON app.adk_memory' in driver.executed[1]
    assert driver.commit_calls == 0
