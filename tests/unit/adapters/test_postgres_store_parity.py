"""Cross-driver parity between psycopg sync and pg8000 PostgreSQL extension stores."""

import ast
import datetime as dt
from contextlib import nullcontext
from pathlib import Path
from typing import Any, Literal, Self, cast

import pytest

pytest.importorskip("psycopg")
pytest.importorskip("pg8000")

import sqlspec.adapters.pg8000 as pg8000_adapter_pkg
from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000.adk import Pg8000ADKMemoryStore, Pg8000ADKStore
from sqlspec.adapters.pg8000.core import build_postgres_storage_params_sql as pg8000_storage_params_sql
from sqlspec.adapters.pg8000.events import Pg8000EventQueueStore
from sqlspec.adapters.pg8000.litestar import Pg8000Store
from sqlspec.adapters.psycopg import PsycopgSyncConfig
from sqlspec.adapters.psycopg.adk import PsycopgSyncADKMemoryStore, PsycopgSyncADKStore
from sqlspec.adapters.psycopg.core import build_postgres_storage_params_sql as psycopg_storage_params_sql
from sqlspec.adapters.psycopg.events import PsycopgSyncEventQueueStore
from sqlspec.adapters.psycopg.litestar import PsycopgSyncStore
from sqlspec.extensions.adk import StoredEvent
from sqlspec.extensions.adk.memory._types import StoredMemory

_FORBIDDEN_SIBLING_ADAPTERS: frozenset[str] = frozenset({"psycopg", "asyncpg", "psqlpy"})


class _RecordingCursor:
    """Fake DB-API cursor compatible with both psycopg context managers and pg8000 cursors."""

    def __init__(self, *, rowcount: int = 1) -> None:
        self.calls: list[tuple[str, tuple[Any, ...]]] = []
        self.rowcount = rowcount
        self.description: list[tuple[Any, ...]] | None = None

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> Literal[False]:
        return False

    def execute(self, sql: Any, params: Any = None) -> None:
        rendered = sql.as_string(None) if hasattr(sql, "as_string") else str(sql)
        bound = tuple(params) if params is not None else ()
        self.calls.append((rendered, bound))

    def fetchall(self) -> list[Any]:
        return []

    def fetchone(self) -> Any:
        return None

    def close(self) -> None:
        return None


class _RecordingConnection:
    """Fake DB-API connection returning a shared recording cursor."""

    def __init__(self, cursor: _RecordingCursor) -> None:
        self._cursor = cursor
        self.autocommit = False

    def cursor(self, *_args: Any, **_kwargs: Any) -> _RecordingCursor:
        return self._cursor

    def commit(self) -> None:
        return None

    def rollback(self) -> None:
        return None


class _RecordingDriver:
    """Fake sync driver recording execute_script and commit calls."""

    def __init__(self) -> None:
        self.scripts: list[str] = []
        self.commit_calls = 0

    def execute_script(self, script: str) -> None:
        self.scripts.append(script)

    def commit(self) -> None:
        self.commit_calls += 1


@pytest.mark.parametrize(
    "events_ext",
    [
        pytest.param({}, id="default"),
        pytest.param({"queue_table": "custom_events"}, id="custom-table"),
        pytest.param({"queue_table": "app.events"}, id="qualified-table"),
        pytest.param(
            {"fillfactor": 75, "autovacuum_vacuum_scale_factor": 0.08, "autovacuum_analyze_scale_factor": 0.04},
            id="storage-tuning",
        ),
    ],
)
def test_event_queue_ddl_and_drops_match(events_ext: dict[str, Any]) -> None:
    """Events DDL, drop statements, downgrade drops, and storage clauses match across psycopg and pg8000."""
    psycopg_store = PsycopgSyncEventQueueStore(PsycopgSyncConfig(extension_config={"events": events_ext}))
    pg8000_store = Pg8000EventQueueStore(Pg8000Config(extension_config={"events": events_ext}))

    assert _normalized_list(psycopg_store.create_statements()) == _normalized_list(pg8000_store.create_statements())
    assert _normalized_list(psycopg_store.drop_statements()) == _normalized_list(pg8000_store.drop_statements())
    assert psycopg_store.downgrade_drops() == pg8000_store.downgrade_drops()
    assert psycopg_storage_params_sql(events_ext, include_autovacuum=True, section="events") == (
        pg8000_storage_params_sql(events_ext, include_autovacuum=True, section="events")
    )


@pytest.mark.parametrize(
    "litestar_ext",
    [
        pytest.param({}, id="default"),
        pytest.param({"session_table": "custom_sessions"}, id="custom-table"),
        pytest.param(
            {"fillfactor": 70, "autovacuum_vacuum_scale_factor": 0.1, "autovacuum_analyze_scale_factor": 0.05},
            id="storage-overrides",
        ),
    ],
)
def test_litestar_store_ddl_indexes_and_drops_match(litestar_ext: dict[str, Any]) -> None:
    """Litestar DDL, drop SQL, downgrade drops, and companion indexes match across psycopg and pg8000."""
    psycopg_store = PsycopgSyncStore(PsycopgSyncConfig(extension_config={"litestar": litestar_ext}))
    pg8000_store = Pg8000Store(Pg8000Config(extension_config={"litestar": litestar_ext}))

    assert _normalized(psycopg_store._table_ddl()) == _normalized(pg8000_store._table_ddl())
    assert _normalized_list(psycopg_store._drop_table_sql()) == _normalized_list(pg8000_store._drop_table_sql())
    assert psycopg_store.downgrade_drops() == pg8000_store.downgrade_drops()
    assert psycopg_store.get_companion_indexes() == pg8000_store.get_companion_indexes()


@pytest.mark.parametrize(
    "invalid_table",
    [
        pytest.param("auth.sessions", id="qualified-table"),
        pytest.param("", id="empty"),
        pytest.param("bad;name", id="unsafe-characters"),
    ],
)
def test_litestar_store_rejects_invalid_table_names(invalid_table: str) -> None:
    """Both PostgreSQL Litestar stores reject qualified and unsafe session_table names identically."""
    with pytest.raises(ValueError) as psycopg_exc:
        PsycopgSyncStore(PsycopgSyncConfig(extension_config={"litestar": {"session_table": invalid_table}}))
    with pytest.raises(ValueError) as pg8000_exc:
        Pg8000Store(Pg8000Config(extension_config={"litestar": {"session_table": invalid_table}}))
    assert str(psycopg_exc.value) == str(pg8000_exc.value)


@pytest.mark.parametrize(
    "adk_ext",
    [
        pytest.param({}, id="default"),
        pytest.param({"owner_id_column": "tenant_id BIGINT NOT NULL"}, id="owner-id-column"),
        pytest.param({"session_table": "app.sessions", "events_table": "audit.events"}, id="qualified-tables"),
        pytest.param(
            {
                "enable_event_generated_columns": True,
                "enable_covering_indexes": True,
                "fillfactor": 75,
                "autovacuum_vacuum_scale_factor": 0.05,
                "autovacuum_analyze_scale_factor": 0.02,
            },
            id="generated-columns-covering-indexes-and-tuning",
        ),
    ],
)
def test_adk_session_ddl_companions_and_drops_match(adk_ext: dict[str, Any]) -> None:
    """ADK session, event, scoped-state, metadata DDL, drops, and companion indexes match across psycopg and pg8000."""
    psycopg_store = PsycopgSyncADKStore(PsycopgSyncConfig(extension_config={"adk": adk_ext}))
    pg8000_store = Pg8000ADKStore(Pg8000Config(extension_config={"adk": adk_ext}))

    assert _normalized(psycopg_store._sessions_table_ddl()) == _normalized(pg8000_store._sessions_table_ddl())
    assert _normalized(psycopg_store._events_table_ddl()) == _normalized(pg8000_store._events_table_ddl())
    assert _normalized(psycopg_store._app_states_table_ddl()) == _normalized(pg8000_store._app_states_table_ddl())
    assert _normalized(psycopg_store._user_states_table_ddl()) == _normalized(pg8000_store._user_states_table_ddl())
    assert _normalized(psycopg_store._metadata_table_ddl()) == _normalized(pg8000_store._metadata_table_ddl())
    assert _normalized_list(psycopg_store._drop_tables_sql()) == _normalized_list(pg8000_store._drop_tables_sql())
    assert psycopg_store.downgrade_drops() == pg8000_store.downgrade_drops()

    psycopg_driver = _RecordingDriver()
    pg8000_driver = _RecordingDriver()
    psycopg_store.reconcile_companion_objects_sync(psycopg_driver)
    pg8000_store.reconcile_companion_objects_sync(pg8000_driver)

    psycopg_companions = _normalized_list(psycopg_driver.scripts)
    pg8000_companions = _normalized_list(pg8000_driver.scripts)
    assert psycopg_companions == pg8000_companions
    assert len(psycopg_companions) >= 5
    assert psycopg_driver.commit_calls == 0
    assert pg8000_driver.commit_calls == 0


@pytest.mark.parametrize(
    "adk_ext",
    [
        pytest.param({"enable_memory": True, "vector_index_type": "hnsw"}, id="hnsw"),
        pytest.param({"enable_memory": True, "vector_index_type": "ivfflat"}, id="ivfflat"),
        pytest.param(
            {"enable_memory": True, "vector_index_type": "scann", "scann_num_leaves": 64, "scann_quantizer": "FP32"},
            id="scann",
        ),
        pytest.param({"enable_memory": True, "memory_use_fts": True, "enable_bm25": True}, id="fts-and-bm25"),
        pytest.param({"enable_memory": True, "owner_id_column": "tenant_id BIGINT NOT NULL"}, id="owner-id-column"),
        pytest.param({"enable_memory": True, "memory_table": "app.memories"}, id="qualified-table"),
    ],
)
def test_adk_memory_ddl_companions_and_drops_match(adk_ext: dict[str, Any]) -> None:
    """ADK memory DDL, drop statements, downgrade drops, and companion indexes match across psycopg and pg8000."""
    psycopg_store = PsycopgSyncADKMemoryStore(PsycopgSyncConfig(extension_config={"adk": adk_ext}))
    pg8000_store = Pg8000ADKMemoryStore(Pg8000Config(extension_config={"adk": adk_ext}))

    assert _normalized(psycopg_store._memory_table_ddl()) == _normalized(pg8000_store._memory_table_ddl())
    assert _normalized_list(psycopg_store._drop_memory_table_sql()) == _normalized_list(
        pg8000_store._drop_memory_table_sql()
    )
    assert psycopg_store.downgrade_drops() == pg8000_store.downgrade_drops()

    psycopg_driver = _RecordingDriver()
    pg8000_driver = _RecordingDriver()
    psycopg_store.reconcile_companion_objects_sync(psycopg_driver)
    pg8000_store.reconcile_companion_objects_sync(pg8000_driver)

    psycopg_companions = _normalized_list(psycopg_driver.scripts)
    pg8000_companions = _normalized_list(pg8000_driver.scripts)
    assert psycopg_companions == pg8000_companions
    assert len(psycopg_companions) >= 4
    assert psycopg_driver.commit_calls == 0
    assert pg8000_driver.commit_calls == 0


@pytest.mark.parametrize(
    ("operation", "adk_ext", "kwargs"),
    [
        pytest.param("list_sessions", {}, {"app_name": "app"}, id="list-sessions-default"),
        pytest.param(
            "list_sessions",
            {},
            {
                "app_name": "app",
                "user_id": "u1",
                "order_by": "create_time",
                "descending": False,
                "limit": 10,
                "offset": 20,
            },
            id="list-sessions-filtered-paginated",
        ),
        pytest.param(
            "list_sessions",
            {"session_table": "app.sessions"},
            {"app_name": "app", "user_id": "u1", "limit": 5},
            id="list-sessions-qualified",
        ),
        pytest.param(
            "get_events",
            {},
            {"app_name": "app", "user_id": "u1", "session_id": "s1", "after_timestamp": None, "limit": None},
            id="get-events-unbounded",
        ),
        pytest.param(
            "get_events",
            {},
            {
                "app_name": "app",
                "user_id": "u1",
                "session_id": "s1",
                "after_timestamp": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
                "limit": 5,
            },
            id="get-events-bounded",
        ),
        pytest.param(
            "get_events",
            {"session_table": "app.sessions", "events_table": "audit.events"},
            {
                "app_name": "app",
                "user_id": "u1",
                "session_id": "s1",
                "after_timestamp": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
                "limit": 3,
            },
            id="get-events-qualified",
        ),
    ],
)
def test_adk_session_and_event_query_parity(
    monkeypatch: pytest.MonkeyPatch, operation: str, adk_ext: dict[str, Any], kwargs: dict[str, Any]
) -> None:
    """Captured SQL, ordering, and parameter tuples match for list_sessions and get_events."""
    psycopg_cursor = _RecordingCursor()
    pg8000_cursor = _RecordingCursor()
    monkeypatch.setattr(
        PsycopgSyncConfig, "provide_connection", lambda _self: nullcontext(_RecordingConnection(psycopg_cursor))
    )
    monkeypatch.setattr(
        Pg8000Config, "provide_connection", lambda _self: nullcontext(_RecordingConnection(pg8000_cursor))
    )

    psycopg_store = PsycopgSyncADKStore(PsycopgSyncConfig(extension_config={"adk": adk_ext}))
    pg8000_store = Pg8000ADKStore(Pg8000Config(extension_config={"adk": adk_ext}))

    getattr(psycopg_store, operation)(**kwargs)
    getattr(pg8000_store, operation)(**kwargs)

    assert len(psycopg_cursor.calls) == 1
    assert len(pg8000_cursor.calls) == 1
    psycopg_sql, psycopg_params = psycopg_cursor.calls[0]
    pg8000_sql, pg8000_params = pg8000_cursor.calls[0]
    assert _normalized(psycopg_sql) == _normalized(pg8000_sql)
    assert psycopg_params == pg8000_params


@pytest.mark.parametrize(
    "operation",
    [
        pytest.param("update_session_state", id="update-session-state"),
        pytest.param("append_event", id="append-event"),
        pytest.param("upsert_app_state", id="upsert-app-state"),
        pytest.param("upsert_user_state", id="upsert-user-state"),
        pytest.param("insert_memory_entries", id="insert-memory-entries"),
    ],
)
def test_adk_jsonb_write_query_parity(monkeypatch: pytest.MonkeyPatch, operation: str) -> None:
    """JSONB write statements match after accounting for pg8000's explicit %s::jsonb cast and bind equal param counts."""
    psycopg_cursor = _RecordingCursor(rowcount=1)
    pg8000_cursor = _RecordingCursor(rowcount=1)
    monkeypatch.setattr(
        PsycopgSyncConfig, "provide_connection", lambda _self: nullcontext(_RecordingConnection(psycopg_cursor))
    )
    monkeypatch.setattr(
        Pg8000Config, "provide_connection", lambda _self: nullcontext(_RecordingConnection(pg8000_cursor))
    )

    now = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    if operation == "insert_memory_entries":
        entry = cast(
            "StoredMemory",
            {
                "id": "mem-1",
                "session_id": "s1",
                "app_name": "app",
                "user_id": "u1",
                "scope": "user",
                "event_id": "evt-1",
                "author": "user",
                "timestamp": now,
                "embedding": [0.1, 0.2],
                "content_json": {"text": "hello"},
                "content_text": "hello",
                "metadata_json": {"source": "chat"},
                "inserted_at": now,
            },
        )
        PsycopgSyncADKMemoryStore(
            PsycopgSyncConfig(extension_config={"adk": {"enable_memory": True}})
        ).insert_memory_entries([entry])
        Pg8000ADKMemoryStore(Pg8000Config(extension_config={"adk": {"enable_memory": True}})).insert_memory_entries([
            entry
        ])
    else:
        psycopg_store = PsycopgSyncADKStore(PsycopgSyncConfig(extension_config={"adk": {}}))
        pg8000_store = Pg8000ADKStore(Pg8000Config(extension_config={"adk": {}}))
        if operation == "update_session_state":
            psycopg_store.update_session_state("app", "u1", "s1", {"step": 1})
            pg8000_store.update_session_state("app", "u1", "s1", {"step": 1})
        elif operation == "append_event":
            event = cast(
                "StoredEvent",
                {
                    "id": "evt-1",
                    "app_name": "app",
                    "user_id": "u1",
                    "session_id": "s1",
                    "invocation_id": "inv-1",
                    "timestamp": now,
                    "event_data": {"text": "hello"},
                },
            )
            psycopg_store.append_event(event)
            pg8000_store.append_event(event)
        elif operation == "upsert_app_state":
            psycopg_store.upsert_app_state("app", {"feature": True})
            pg8000_store.upsert_app_state("app", {"feature": True})
        else:
            psycopg_store.upsert_user_state("app", "u1", {"theme": "dark"})
            pg8000_store.upsert_user_state("app", "u1", {"theme": "dark"})

    assert len(psycopg_cursor.calls) == 1
    assert len(pg8000_cursor.calls) == 1
    psycopg_sql, psycopg_params = psycopg_cursor.calls[0]
    pg8000_sql, pg8000_params = pg8000_cursor.calls[0]
    assert "%s::jsonb" in pg8000_sql
    assert _normalized(psycopg_sql) == _normalized(pg8000_sql.replace("%s::jsonb", "%s"))
    assert len(psycopg_params) == len(pg8000_params)


@pytest.mark.parametrize(
    ("adk_ext", "search_kwargs"),
    [
        pytest.param(
            {"enable_memory": True},
            {
                "query": "",
                "app_name": "app",
                "user_id": "u1",
                "limit": 5,
                "scope_filter": "all",
                "embedding": [0.1, 0.2],
            },
            id="vector-all",
        ),
        pytest.param(
            {"enable_memory": True, "memory_table": "app.memories"},
            {
                "query": "",
                "app_name": "app",
                "user_id": "u1",
                "limit": 3,
                "scope_filter": "user",
                "embedding": [0.5, 0.25],
            },
            id="vector-qualified-user-scope",
        ),
        pytest.param(
            {"enable_memory": True, "memory_use_fts": True},
            {"query": "postgres memory", "app_name": "app", "user_id": "u1", "limit": 7, "scope_filter": "all"},
            id="fts-all",
        ),
        pytest.param(
            {"enable_memory": True, "memory_use_fts": False},
            {"query": "postgres", "app_name": "app", "user_id": "u1", "limit": 4, "scope_filter": "app"},
            id="simple-app-scope",
        ),
        pytest.param(
            {"enable_memory": True, "enable_bm25": True},
            {
                "query": "hybrid search",
                "app_name": "app",
                "user_id": "u1",
                "limit": 6,
                "scope_filter": "user",
                "embedding": [0.3, 0.7],
            },
            id="hybrid-bm25-and-vector",
        ),
    ],
)
def test_adk_memory_search_query_parity(
    monkeypatch: pytest.MonkeyPatch, adk_ext: dict[str, Any], search_kwargs: dict[str, Any]
) -> None:
    """Captured SQL, ordering, and parameter tuples match across vector, FTS, simple, and hybrid memory search modes."""
    psycopg_cursor = _RecordingCursor()
    pg8000_cursor = _RecordingCursor()
    monkeypatch.setattr(
        PsycopgSyncConfig, "provide_connection", lambda _self: nullcontext(_RecordingConnection(psycopg_cursor))
    )
    monkeypatch.setattr(
        Pg8000Config, "provide_connection", lambda _self: nullcontext(_RecordingConnection(pg8000_cursor))
    )

    psycopg_cfg = PsycopgSyncConfig(extension_config={"adk": adk_ext})
    pg8000_cfg = Pg8000Config(extension_config={"adk": adk_ext})
    psycopg_store = PsycopgSyncADKMemoryStore(psycopg_cfg)
    pg8000_store = Pg8000ADKMemoryStore(pg8000_cfg)
    if adk_ext.get("enable_bm25"):
        psycopg_store.finalize_reconcile_sync(_RecordingDriver())
        pg8000_store.finalize_reconcile_sync(_RecordingDriver())

    psycopg_store.search_entries(**search_kwargs)
    pg8000_store.search_entries(**search_kwargs)

    assert len(psycopg_cursor.calls) == 1
    assert len(pg8000_cursor.calls) == 1
    psycopg_sql, psycopg_params = psycopg_cursor.calls[0]
    pg8000_sql, pg8000_params = pg8000_cursor.calls[0]
    assert _normalized(psycopg_sql) == _normalized(pg8000_sql)
    assert psycopg_params == pg8000_params


@pytest.mark.parametrize(
    "subpackage",
    [pytest.param("events", id="events"), pytest.param("litestar", id="litestar"), pytest.param("adk", id="adk")],
)
def test_pg8000_extension_stores_have_zero_cross_adapter_imports(subpackage: str) -> None:
    """Pg8000 extension store modules contain zero AST imports from sibling PostgreSQL or other adapters."""
    pkg_dir = Path(pg8000_adapter_pkg.__file__).resolve().parent / subpackage
    source_files = sorted(pkg_dir.glob("*.py"))
    assert source_files

    violations: list[tuple[str, str]] = []
    for path in source_files:
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for imported in _iter_imported_modules(tree):
            if not imported.startswith("sqlspec.adapters."):
                continue
            parts = imported.split(".")
            if len(parts) < 3:
                continue
            target_adapter = parts[2]
            if target_adapter != "pg8000" or target_adapter in _FORBIDDEN_SIBLING_ADAPTERS:
                violations.append((path.name, imported))

    assert violations == []


def _normalized(sql: str) -> str:
    return " ".join(sql.split())


def _normalized_list(statements: list[str]) -> list[str]:
    return [_normalized(statement) for statement in statements]


def _iter_imported_modules(tree: ast.AST) -> list[str]:
    modules: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.extend(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.append(node.module)
    return modules
