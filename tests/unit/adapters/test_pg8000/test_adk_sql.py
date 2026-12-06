"""Unit tests for pg8000 ADK configuration, DDL, identifier, codec, and query helpers."""

import datetime as dt
import struct
from typing import Any, Literal, cast

import pytest

pytest.importorskip("pg8000")

from pg8000 import dbapi as pg8000_dbapi

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000.adk._sql import (
    Pg8000ADKConfig,
    adk_config_from,
    app_states_table_ddl,
    decode_json_state,
    decode_postgres_vector,
    encode_jsonb,
    events_query,
    events_table_ddl,
    format_ddl_identifier,
    format_dml_identifier,
    is_undefined_table_error,
    memory_table_ddl,
    metadata_table_ddl,
    postgres_event_index_statements,
    postgres_memory_extensions,
    postgres_memory_index_statements,
    postgres_session_index_statements,
    refresh_pg8000_config_extension_flags,
    rollback_if_needed,
    scope_where_clause,
    scoped_state_queries,
    session_list_query,
    sessions_table_ddl,
    user_states_table_ddl,
)
from sqlspec.exceptions import ImproperConfigurationError

__all__ = ()


class _VectorWrapper:
    def __init__(self, values: list[float]) -> None:
        self._values = values

    def to_list(self) -> list[float]:
        return list(self._values)


class _SqlstateError(Exception):
    def __init__(self, message: str, sqlstate: str | None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate


class _FakeRollbackConn:
    def __init__(self, *, autocommit: bool = False, fail_rollback: bool = False) -> None:
        self.autocommit = autocommit
        self.rollback_calls = 0
        self._fail_rollback = fail_rollback

    def rollback(self) -> None:
        self.rollback_calls += 1
        if self._fail_rollback:
            msg = "connection closed"
            raise RuntimeError(msg)


class _NoRollbackConn:
    def __init__(self, *, autocommit: bool = False) -> None:
        self.autocommit = autocommit
        self.rollback_calls = 0
        self.rollback: Any = None


class _ConfigStub:
    def __init__(self, extension_config: Any) -> None:
        self.extension_config = extension_config


def test_pg8000_adk_config_keys_and_extraction() -> None:
    expected_pg_keys = {
        "enable_event_generated_columns",
        "enable_covering_indexes",
        "fillfactor",
        "autovacuum_vacuum_scale_factor",
        "autovacuum_analyze_scale_factor",
        "vector_index_type",
        "vector_dimensions",
        "enable_bm25",
        "scann_num_leaves",
        "scann_quantizer",
    }
    assert expected_pg_keys.issubset(Pg8000ADKConfig.__optional_keys__)

    cfg_stub = _ConfigStub({"adk": {"fillfactor": 85, "enable_covering_indexes": True}})
    assert adk_config_from(cfg_stub) == {"fillfactor": 85, "enable_covering_indexes": True}
    assert adk_config_from(_ConfigStub("invalid")) == {}
    assert adk_config_from(_ConfigStub({"adk": "invalid"})) == {}
    assert adk_config_from(Pg8000Config()) == {}
    assert adk_config_from(object()) == {}


@pytest.mark.parametrize(
    ("table_name", "expected_ddl", "expected_dml", "expected_idx"),
    [
        ("adk_sessions", "adk_sessions", '"adk_sessions"', "idx_adk_sessions_app_user"),
        ("app.sessions", "app.sessions", '"app"."sessions"', "idx_app_sessions_app_user"),
        (
            '"MySchema"."MySessions"',
            '"MySchema"."MySessions"',
            '"MySchema"."MySessions"',
            '"idx_MySchema_MySessions_app_user"',
        ),
        (
            'my_schema."MixedTable"',
            'my_schema."MixedTable"',
            '"my_schema"."MixedTable"',
            '"idx_my_schema_MixedTable_app_user"',
        ),
        ("", '""', '""', "idx__app_user"),
    ],
)
def test_identifier_formatting(table_name: str, expected_ddl: str, expected_dml: str, expected_idx: str) -> None:
    assert format_ddl_identifier(table_name) == expected_ddl
    assert format_dml_identifier(table_name) == expected_dml
    statements = postgres_session_index_statements(table_name)
    assert statements[0] == f"CREATE INDEX IF NOT EXISTS {expected_idx} ON {expected_ddl}(app_name, user_id);"


@pytest.mark.parametrize(
    ("session_table", "owner_ddl", "adk_config", "expected_fragments"),
    [
        (
            "adk_sessions",
            None,
            {},
            [
                "CREATE TABLE IF NOT EXISTS adk_sessions (",
                "state JSONB NOT NULL DEFAULT '{}'::jsonb,",
                ") WITH (fillfactor = 80);",
                "CREATE INDEX IF NOT EXISTS idx_adk_sessions_app_user ON adk_sessions(app_name, user_id);",
                "CREATE INDEX IF NOT EXISTS idx_adk_sessions_update_time ON adk_sessions(update_time DESC);",
                "CREATE INDEX IF NOT EXISTS idx_adk_sessions_state ON adk_sessions USING GIN (state) WHERE state != '{}'::jsonb;",
            ],
        ),
        (
            "app.sessions",
            "tenant_id UUID NOT NULL REFERENCES tenants(id)",
            {"fillfactor": 75},
            [
                "CREATE TABLE IF NOT EXISTS app.sessions (",
                "user_id VARCHAR(128) NOT NULL,\n            tenant_id UUID NOT NULL REFERENCES tenants(id),",
                ") WITH (fillfactor = 75);",
                "CREATE INDEX IF NOT EXISTS idx_app_sessions_app_user ON app.sessions(app_name, user_id);",
            ],
        ),
    ],
)
def test_sessions_table_ddl(
    session_table: str, owner_ddl: str | None, adk_config: Pg8000ADKConfig, expected_fragments: list[str]
) -> None:
    ddl = sessions_table_ddl(session_table, owner_ddl, adk_config)
    for fragment in expected_fragments:
        assert fragment in ddl


def test_events_table_ddl_and_index_options() -> None:
    default_ddl = events_table_ddl("adk_events", "adk_sessions", {})
    assert "CREATE TABLE IF NOT EXISTS adk_events (" in default_ddl
    assert "FOREIGN KEY (session_id) REFERENCES adk_sessions(id) ON DELETE CASCADE" in default_ddl
    assert ") WITH (fillfactor = 80);" in default_ddl
    assert "author_gc" not in default_ddl
    assert "INCLUDE (invocation_id)" not in default_ddl
    assert len(postgres_event_index_statements({}, "adk_events")) == 2

    tuned_config: Pg8000ADKConfig = {
        "enable_event_generated_columns": True,
        "enable_covering_indexes": True,
        "fillfactor": 90,
        "autovacuum_vacuum_scale_factor": 0.05,
        "autovacuum_analyze_scale_factor": 0.02,
    }
    tuned_ddl = events_table_ddl("app.events", "app.sessions", tuned_config)
    assert "CREATE TABLE IF NOT EXISTS app.events (" in tuned_ddl
    assert "FOREIGN KEY (session_id) REFERENCES app.sessions(id) ON DELETE CASCADE" in tuned_ddl
    assert "author_gc VARCHAR(256) GENERATED ALWAYS AS (event_data->>'author') STORED," in tuned_ddl
    assert "node_path_gc TEXT GENERATED ALWAYS AS (event_data->'node_info'->>'path') STORED," in tuned_ddl
    assert (
        ") WITH (fillfactor = 90, autovacuum_vacuum_scale_factor = 0.05, autovacuum_analyze_scale_factor = 0.02);"
        in tuned_ddl
    )

    tuned_indexes = postgres_event_index_statements(tuned_config, "app.events")
    assert len(tuned_indexes) == 4
    assert (
        "CREATE INDEX IF NOT EXISTS idx_app_events_session ON app.events(session_id, timestamp ASC) INCLUDE (invocation_id);"
        in tuned_indexes
    )
    assert (
        "CREATE INDEX IF NOT EXISTS idx_app_events_author_gc ON app.events(session_id, author_gc, timestamp ASC);"
        in tuned_indexes
    )
    assert (
        "CREATE INDEX IF NOT EXISTS idx_app_events_node_path_gc ON app.events(session_id, node_path_gc, timestamp ASC);"
        in tuned_indexes
    )


def test_state_and_metadata_table_ddls() -> None:
    app_ddl = app_states_table_ddl("app.app_states", {"fillfactor": 70})
    assert "CREATE TABLE IF NOT EXISTS app.app_states (" in app_ddl
    assert "app_name VARCHAR(128) PRIMARY KEY," in app_ddl
    assert ") WITH (fillfactor = 70);" in app_ddl

    user_ddl = user_states_table_ddl("app.user_states", {})
    assert "CREATE TABLE IF NOT EXISTS app.user_states (" in user_ddl
    assert "PRIMARY KEY (app_name, user_id)" in user_ddl
    assert ") WITH (fillfactor = 80);" in user_ddl

    meta_ddl = metadata_table_ddl("app.adk_metadata")
    assert "CREATE TABLE IF NOT EXISTS app.adk_metadata (" in meta_ddl
    assert "key VARCHAR(128) PRIMARY KEY," in meta_ddl
    assert "value VARCHAR(512) NOT NULL" in meta_ddl


def test_session_index_statements_qualified() -> None:
    statements = postgres_session_index_statements("app.sessions")
    assert statements == [
        "CREATE INDEX IF NOT EXISTS idx_app_sessions_app_user ON app.sessions(app_name, user_id);",
        "CREATE INDEX IF NOT EXISTS idx_app_sessions_update_time ON app.sessions(update_time DESC);",
        "CREATE INDEX IF NOT EXISTS idx_app_sessions_state ON app.sessions USING GIN (state) WHERE state != '{}'::jsonb;",
    ]


@pytest.mark.parametrize(
    ("vector_index_type", "use_fts", "enable_bm25", "scann_num_leaves", "scann_quantizer", "expected_fragments"),
    [
        ("hnsw", False, False, 100, "SQ8", ["USING hnsw (embedding vector_cosine_ops);"]),
        (
            "ivfflat",
            True,
            False,
            100,
            "SQ8",
            ["USING GIN (to_tsvector('english', content_text));", "USING ivfflat (embedding vector_cosine_ops);"],
        ),
        (
            "scann",
            True,
            True,
            64,
            "FP32",
            [
                "USING GIN (to_tsvector('english', content_text));",
                "USING bm25 (content_text) WITH (text_config='english');",
                "USING scann (embedding) WITH (num_leaves = 64, quantizer = 'FP32');",
            ],
        ),
    ],
)
def test_memory_table_ddl_and_index_statements(
    vector_index_type: str,
    use_fts: bool,
    enable_bm25: bool,
    scann_num_leaves: int,
    scann_quantizer: str,
    expected_fragments: list[str],
) -> None:
    ddl = memory_table_ddl(
        "app.memories",
        "owner_id BIGINT NOT NULL",
        768,
        use_fts=use_fts,
        enable_bm25=enable_bm25,
        vector_index_type=vector_index_type,
        scann_num_leaves=scann_num_leaves,
        scann_quantizer=scann_quantizer,
    )
    assert "CREATE TABLE IF NOT EXISTS app.memories (" in ddl
    assert "author VARCHAR(256),\n            owner_id BIGINT NOT NULL," in ddl
    assert "embedding VECTOR(768)," in ddl
    for fragment in expected_fragments:
        assert fragment in ddl

    indexes = postgres_memory_index_statements(
        "app.memories", use_fts, enable_bm25, vector_index_type, scann_num_leaves, scann_quantizer
    )
    assert any("idx_app_memories_app_scope_user_time" in stmt for stmt in indexes)
    for fragment in expected_fragments:
        assert any(fragment in stmt for stmt in indexes)


@pytest.mark.parametrize(
    ("vector_index_type", "scann_num_leaves", "scann_quantizer", "match"),
    [
        ("diskann", 100, "SQ8", "Invalid vector_index_type"),
        ("scann", 0, "SQ8", "scann_num_leaves"),
        ("scann", -5, "SQ8", "scann_num_leaves"),
        ("scann", True, "SQ8", "scann_num_leaves"),
        ("scann", False, "SQ8", "scann_num_leaves"),
        ("scann", cast("int", "100"), "SQ8", "scann_num_leaves"),
        ("scann", 100, "INT4", "scann_quantizer"),
    ],
)
def test_memory_index_statements_invalid_config(
    vector_index_type: str, scann_num_leaves: int, scann_quantizer: str, match: str
) -> None:
    with pytest.raises(ImproperConfigurationError, match=match):
        postgres_memory_index_statements(
            "adk_memories", False, False, vector_index_type, scann_num_leaves, scann_quantizer
        )


def test_postgres_memory_extensions() -> None:
    assert postgres_memory_extensions(enable_bm25=False) == [("vector", "CREATE EXTENSION IF NOT EXISTS vector")]
    assert postgres_memory_extensions(enable_bm25=True) == [
        ("vector", "CREATE EXTENSION IF NOT EXISTS vector"),
        ("pg_textsearch", "CREATE EXTENSION IF NOT EXISTS pg_textsearch"),
    ]


def test_refresh_pg8000_config_extension_flags() -> None:
    config = Pg8000Config(driver_features={"enable_pgvector": True, "enable_pg_textsearch": True})
    config._pg_textsearch_probe_error = RuntimeError("transient probe failure")

    pgvector_ready = refresh_pg8000_config_extension_flags(config, {"vector", "pg_textsearch"})
    assert pgvector_ready is True
    assert config._pgvector_available is True
    assert config._pg_textsearch_available is True
    assert config._pg_textsearch_probe_error is None

    assert refresh_pg8000_config_extension_flags(object(), {"vector"}) is False


@pytest.mark.parametrize(
    ("raw_embedding", "expected"),
    [
        (None, None),
        (b"\x00\x02\x00\x00" + struct.pack(">2f", 1.5, -2.5), [1.5, -2.5]),
        (bytearray(b"\x00\x00\x00\x00"), []),
        (memoryview(b"\x00\x01\x00\x00" + struct.pack(">1f", 3.25)), [3.25]),
        (b"[0.1, 0.2]", [0.1, 0.2]),
        ("[0.1, 0.2]", [0.1, 0.2]),
        ("[]", []),
        ("   ", []),
        (_VectorWrapper([0.5, 1.5]), [0.5, 1.5]),
        ((1, 2.5, -3), [1.0, 2.5, -3.0]),
    ],
)
def test_decode_postgres_vector(raw_embedding: Any, expected: list[float] | None) -> None:
    result = decode_postgres_vector(raw_embedding)
    if expected is None:
        assert result is None
    else:
        assert result == pytest.approx(expected)


@pytest.mark.parametrize(
    ("value", "expected"),
    [(None, None), ('{"already":true}', '{"already":true}'), ({"a": 1}, '{"a":1}'), ([1, 2, 3], "[1,2,3]")],
)
def test_encode_jsonb(value: Any, expected: str | None) -> None:
    assert encode_jsonb(value) == expected


@pytest.mark.parametrize(
    ("raw", "expected"), [('{"k": "v"}', {"k": "v"}), ("[1, 2, 3]", {}), ({"x": 1}, {"x": 1}), (None, {}), (42, {})]
)
def test_decode_json_state(raw: Any, expected: dict[str, Any]) -> None:
    result = decode_json_state(raw)
    assert result == expected
    if isinstance(raw, dict):
        assert result is not raw


@pytest.mark.parametrize(
    ("exc", "expected"),
    [
        (pg8000_dbapi.DatabaseError({"S": "ERROR", "C": "42P01", "M": 'relation "adk_sessions" does not exist'}), True),
        (
            pg8000_dbapi.DatabaseError({
                "S": "ERROR",
                "C": "42703",
                "M": 'column "foo" of relation "adk_sessions" does not exist',
            }),
            False,
        ),
        (pg8000_dbapi.DatabaseError({"S": "ERROR", "C": "23505", "M": "duplicate key value"}), False),
        (_SqlstateError("missing table", "42P01"), True),
        (_SqlstateError('column "x" of relation "t" does not exist', "42703"), False),
        (RuntimeError('relation "adk_sessions" does not exist'), True),
        (RuntimeError('column "x" of relation "adk_sessions" does not exist'), False),
        (RuntimeError("ERROR 42703: column does not exist"), False),
        (RuntimeError("syntax error at or near SELECT"), False),
    ],
)
def test_is_undefined_table_error(exc: BaseException, expected: bool) -> None:
    assert is_undefined_table_error(exc) is expected


@pytest.mark.parametrize(
    ("autocommit", "fail_rollback", "has_rollback", "expected_calls"),
    [(False, False, True, 1), (True, False, True, 0), (False, True, True, 1), (False, False, False, 0)],
)
def test_rollback_if_needed(autocommit: bool, fail_rollback: bool, has_rollback: bool, expected_calls: int) -> None:
    conn: _FakeRollbackConn | _NoRollbackConn = (
        _FakeRollbackConn(autocommit=autocommit, fail_rollback=fail_rollback)
        if has_rollback
        else _NoRollbackConn(autocommit=autocommit)
    )
    rollback_if_needed(conn)
    assert conn.rollback_calls == expected_calls


@pytest.mark.parametrize(
    ("table", "user_id", "column", "direction", "limit", "offset", "expected_sql_parts", "expected_params"),
    [
        (
            "adk_sessions",
            None,
            "update_time",
            "DESC",
            None,
            0,
            ['FROM "adk_sessions"', "WHERE app_name = %s", "ORDER BY update_time DESC, id DESC"],
            ("app1",),
        ),
        (
            "app.sessions",
            "user1",
            "create_time",
            "ASC",
            25,
            50,
            [
                'FROM "app"."sessions"',
                "WHERE app_name = %s AND user_id = %s",
                "ORDER BY create_time ASC, id ASC LIMIT %s OFFSET %s",
            ],
            ("app1", "user1", 25, 50),
        ),
    ],
)
def test_session_list_query(
    table: str,
    user_id: str | None,
    column: str,
    direction: str,
    limit: int | None,
    offset: int,
    expected_sql_parts: list[str],
    expected_params: tuple[Any, ...],
) -> None:
    sql, params = session_list_query(table, "app1", user_id, column, direction, limit, offset)
    for part in expected_sql_parts:
        assert part in sql
    assert params == expected_params


@pytest.mark.parametrize(
    ("after_timestamp", "limit", "expected_order", "expected_has_after"),
    [
        (None, None, "ORDER BY e.timestamp ASC, e.id ASC", False),
        (dt.datetime(2026, 1, 1, tzinfo=dt.UTC), None, "ORDER BY e.timestamp ASC, e.id ASC", True),
        (None, 10, "ORDER BY e.timestamp DESC, e.id DESC LIMIT %s", False),
        (dt.datetime(2026, 1, 1, tzinfo=dt.UTC), 5, "ORDER BY e.timestamp DESC, e.id DESC LIMIT %s", True),
    ],
)
def test_events_query(
    after_timestamp: dt.datetime | None, limit: int | None, expected_order: str, expected_has_after: bool
) -> None:
    sql, params = events_query("app.events", "app.sessions", "app1", "user1", "sess1", after_timestamp, limit)
    assert 'FROM "app"."events" e' in sql
    assert 'JOIN "app"."sessions" s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id' in sql
    assert expected_order in sql
    assert ("e.timestamp > %s" in sql) is expected_has_after

    expected_params: list[Any] = ["app1", "user1", "sess1"]
    if after_timestamp is not None:
        expected_params.append(after_timestamp)
    if limit is not None:
        expected_params.append(limit)
    assert params == tuple(expected_params)


@pytest.mark.parametrize(
    ("table", "key_columns", "expected_select", "expected_ensure", "expected_lock", "expected_update"),
    [
        (
            "adk_app_states",
            ("app_name",),
            'SELECT state FROM "adk_app_states" WHERE "app_name" = %s',
            'INSERT INTO "adk_app_states" ("app_name", "state", "update_time") VALUES (%s, %s::jsonb, CURRENT_TIMESTAMP) ON CONFLICT ("app_name") DO NOTHING',
            'SELECT state FROM "adk_app_states" WHERE "app_name" = %s FOR UPDATE',
            'UPDATE "adk_app_states" SET state = %s::jsonb, update_time = CURRENT_TIMESTAMP WHERE "app_name" = %s',
        ),
        (
            "app.user_states",
            ("app_name", "user_id"),
            'SELECT state FROM "app"."user_states" WHERE "app_name" = %s AND "user_id" = %s',
            'INSERT INTO "app"."user_states" ("app_name", "user_id", "state", "update_time") VALUES (%s, %s, %s::jsonb, CURRENT_TIMESTAMP) ON CONFLICT ("app_name", "user_id") DO NOTHING',
            'SELECT state FROM "app"."user_states" WHERE "app_name" = %s AND "user_id" = %s FOR UPDATE',
            'UPDATE "app"."user_states" SET state = %s::jsonb, update_time = CURRENT_TIMESTAMP WHERE "app_name" = %s AND "user_id" = %s',
        ),
    ],
)
def test_scoped_state_queries(
    table: str,
    key_columns: tuple[str, ...],
    expected_select: str,
    expected_ensure: str,
    expected_lock: str,
    expected_update: str,
) -> None:
    select_sql, ensure_sql, lock_sql, update_sql = scoped_state_queries(table, key_columns)
    assert select_sql == expected_select
    assert ensure_sql == expected_ensure
    assert lock_sql == expected_lock
    assert update_sql == expected_update


@pytest.mark.parametrize(
    ("scope_filter", "expected_where", "expected_params"),
    [
        ("all", "app_name = %s AND ((scope = 'user' AND user_id = %s) OR scope = 'app')", ("app1", "user1")),
        ("user", "app_name = %s AND scope = 'user' AND user_id = %s", ("app1", "user1")),
        ("app", "app_name = %s AND scope = 'app'", ("app1",)),
    ],
)
def test_scope_where_clause(
    scope_filter: Literal["all", "user", "app"], expected_where: str, expected_params: tuple[Any, ...]
) -> None:
    where_sql, params = scope_where_clause("app1", "user1", scope_filter)
    assert where_sql == expected_where
    assert params == expected_params
