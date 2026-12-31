"""Unit tests for pg8000 parameter profile, feature defaults, percent escaping, row helpers, cache hits, and streaming."""

import datetime as dt
import inspect
from collections.abc import Callable
from types import SimpleNamespace
from typing import Any, cast
from uuid import UUID

import pg8000.dbapi
import pytest

from sqlspec.adapters.pg8000 import Pg8000Config
from sqlspec.adapters.pg8000 import core as pg8000_core
from sqlspec.adapters.pg8000._typing import PG8000_DRIVER_ERRORS, Pg8000InterfaceError
from sqlspec.adapters.pg8000.core import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    Pg8000StreamSource,
    apply_driver_features,
    build_profile,
    build_statement_config,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    driver_profile,
    escape_literal_percent,
    execute_cache_hit,
    execute_with_optional_parameters,
    resolve_many_rowcount,
    resolve_rowcount,
    source_uses_pyformat,
)
from sqlspec.adapters.pg8000.driver import Pg8000Driver
from sqlspec.adapters.pg8000.type_converter import resolve_column_types
from sqlspec.core import (
    SQL,
    OperationProfile,
    OperationType,
    ParameterInfo,
    ParameterProfile,
    ParameterStyle,
    ProcessedState,
    StatementConfig,
)
from sqlspec.core.cache import CachedQuery
from sqlspec.core.parameters._validator import ParameterValidator
from sqlspec.core.result import DMLResult, SQLResult
from sqlspec.driver._stream import SyncRowStream
from sqlspec.exceptions import (
    ConnectionTimeoutError,
    DatabaseConnectionError,
    ImproperConfigurationError,
    UniqueViolationError,
)
from sqlspec.typing import PGVECTOR_INSTALLED
from sqlspec.utils.serializers import from_json, to_json
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, FakePg8000Cursor, make_pg_database_error

__all__ = ()


def test_driver_profile_and_default_statement_config_contract() -> None:
    """Verify pg8000 DriverParameterProfile and module singletons."""
    profile = build_profile()

    assert profile.name == "pg8000"
    assert profile.default_style == ParameterStyle.NUMERIC
    assert profile.supported_styles == {
        ParameterStyle.NUMERIC,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.POSITIONAL_PYFORMAT,
    }
    assert profile.default_execution_style == ParameterStyle.POSITIONAL_PYFORMAT
    assert profile.supported_execution_styles == frozenset({ParameterStyle.POSITIONAL_PYFORMAT})
    assert profile.has_native_list_expansion is True
    assert profile.preserve_parameter_format is True
    assert profile.needs_static_script_compilation is False
    assert profile.allow_mixed_parameter_styles is False
    assert profile.preserve_original_params_for_many is False
    assert profile.json_serializer_strategy == "helper"
    assert profile.default_dialect == "postgres"
    assert driver_profile.name == "pg8000"
    assert default_statement_config.dialect == "postgres"
    assert (
        default_statement_config.parameter_config.default_execution_parameter_style
        == ParameterStyle.POSITIONAL_PYFORMAT
    )


@pytest.mark.parametrize(
    ("raw_sql", "positional", "named", "expected_sql", "expected_params"),
    [
        (
            "SELECT * FROM items WHERE id = $1 AND active = $2",
            (42, True),
            {},
            "SELECT * FROM items WHERE id = %s AND active = %s",
            [42, True],
        ),
        (
            "SELECT * FROM items WHERE tag = :tag AND owner_id = :owner_id",
            (),
            {"tag": "alpha", "owner_id": 7},
            "SELECT * FROM items WHERE tag = %s AND owner_id = %s",
            ["alpha", 7],
        ),
        ("SELECT * FROM items WHERE id = %s", (9,), {}, "SELECT * FROM items WHERE id = %s", [9]),
    ],
)
def test_default_statement_config_compiles_supported_styles_to_pyformat(
    raw_sql: str, positional: tuple[Any, ...], named: dict[str, Any], expected_sql: str, expected_params: list[Any]
) -> None:
    """Verify numeric, named-colon, and positional-pyformat SQL compile to %s under postgres dialect."""
    statement = SQL(raw_sql, *positional, statement_config=default_statement_config, **named)
    compiled_sql, params = statement.compile()

    assert compiled_sql == expected_sql
    assert list(params) == expected_params


def test_default_statement_config_preserves_native_uuid_and_temporal_types() -> None:
    """Verify UUID, datetime, date, and time pass through unchanged while dict lists/tuples serialize to JSON."""
    uid = UUID("12345678-1234-5678-1234-567812345678")
    ts = dt.datetime(2026, 5, 1, 12, 30, 0, tzinfo=dt.UTC)
    day = dt.date(2026, 5, 1)
    clock = dt.time(12, 30, 0)

    statement = SQL(
        "INSERT INTO events (id, ts, day, clock, meta) VALUES ($1, $2, $3, $4, $5)",
        uid,
        ts,
        day,
        clock,
        [{"k": 1}],
        statement_config=default_statement_config,
    )
    compiled_sql, params = statement.compile()

    assert compiled_sql == "INSERT INTO events (id, ts, day, clock, meta) VALUES (%s, %s, %s, %s, %s)"
    assert params[0] is uid
    assert params[1] is ts
    assert params[2] is day
    assert params[3] is clock
    assert params[4] == '[{"k":1}]'


def test_build_statement_config_custom_json_codecs() -> None:
    """Verify build_statement_config wires custom JSON serializer and deserializer into type coercions."""
    serialized_calls: list[Any] = []

    def custom_serializer(value: Any) -> str:
        serialized_calls.append(value)
        return f"custom:{to_json(value)}"

    def custom_deserializer(value: str) -> Any:
        return from_json(value)

    config = build_statement_config(json_serializer=custom_serializer, json_deserializer=custom_deserializer)
    list_converter = config.parameter_config.type_coercion_map[list]
    tuple_converter = config.parameter_config.type_coercion_map[tuple]

    assert config.parameter_config.json_serializer is custom_serializer
    assert config.parameter_config.json_deserializer is custom_deserializer
    assert list_converter([{"a": 1}]) == 'custom:[{"a":1}]'
    assert tuple_converter(({"b": 2},)) == 'custom:[{"b":2}]'
    assert len(serialized_calls) == 2


def test_apply_driver_features_signature_and_defaults() -> None:
    """Verify uniform apply_driver_features signature, defaults, AlloyDB parity keys, and custom key preservation."""
    signature = inspect.signature(apply_driver_features)
    assert tuple(signature.parameters) == ("statement_config", "driver_features")

    updated_config, features = apply_driver_features(StatementConfig(), {"custom": "v", "pooler_mode": "auto"})

    assert isinstance(updated_config, StatementConfig)
    assert isinstance(features, dict)
    assert features["custom"] == "v"
    assert features["json_serializer"] is to_json
    assert features["json_deserializer"] is from_json
    assert features["enable_pgvector"] is PGVECTOR_INSTALLED
    assert features["enable_paradedb"] is True
    assert features["enable_pg_textsearch"] is True
    assert features["reset_session_on_release"] is False
    assert features["direct_dsn"] is None
    assert features["pooler_mode"] == "session"
    assert features["enable_cloud_sql"] is False
    assert features["cloud_sql_enable_iam_auth"] is False
    assert features["cloud_sql_ip_type"] == "PRIVATE"
    assert features["enable_alloydb"] is False
    assert features["enable_alloydb_iam_auth"] is False
    assert features["enable_alloydb_columnar"] is False
    assert features["alloydb_ip_type"] == "PRIVATE"
    assert features["connector_retry_count"] == DEFAULT_CONNECTOR_RETRY_COUNT
    assert features["connector_retry_delay"] == DEFAULT_CONNECTOR_RETRY_DELAY
    assert features["connector_retry_max_delay"] == DEFAULT_CONNECTOR_RETRY_MAX_DELAY
    assert updated_config.parameter_config.default_execution_parameter_style == ParameterStyle.POSITIONAL_PYFORMAT


@pytest.mark.parametrize(
    ("raw_mode", "expected_mode"),
    [
        (None, "session"),
        ("auto", "session"),
        ("AUTO", "session"),
        ("session", "session"),
        ("transaction", "transaction"),
        ("TRANSACTION", "transaction"),
        ("statement", "statement"),
    ],
)
def test_apply_driver_features_pooler_mode_normalization(raw_mode: str | None, expected_mode: str) -> None:
    """Verify supported pooler modes normalize consistently."""
    _, features = apply_driver_features(StatementConfig(), {"pooler_mode": raw_mode})
    assert features["pooler_mode"] == expected_mode


@pytest.mark.parametrize("bad_mode", ["bad", "pooled", "", 42])
def test_apply_driver_features_rejects_invalid_pooler_mode(bad_mode: Any) -> None:
    """Verify unsupported pooler_mode values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="Invalid pooler_mode"):
        apply_driver_features(StatementConfig(), {"pooler_mode": bad_mode})


def test_apply_driver_features_preserves_explicit_cloud_sql_and_alloydb_overrides() -> None:
    """Verify explicit AlloyDB, Cloud SQL, and custom JSON codec overrides are preserved."""
    uri = "projects/p/locations/us-central1/clusters/c/instances/i"

    def custom_ser(val: Any) -> str:
        return to_json(val)

    def custom_deser(val: str) -> Any:
        return from_json(val)

    updated_config, features = apply_driver_features(
        StatementConfig(),
        {
            "json_serializer": custom_ser,
            "json_deserializer": custom_deser,
            "enable_alloydb": True,
            "enable_alloydb_iam_auth": True,
            "enable_alloydb_columnar": True,
            "alloydb_instance_uri": uri,
            "alloydb_ip_type": "PUBLIC",
            "cloud_sql_instance": "proj:reg:inst",
            "cloud_sql_ip_type": "PSC",
        },
    )

    assert features["enable_alloydb"] is True
    assert features["enable_alloydb_iam_auth"] is True
    assert features["enable_alloydb_columnar"] is True
    assert features["alloydb_instance_uri"] == uri
    assert features["alloydb_ip_type"] == "PUBLIC"
    assert features["cloud_sql_instance"] == "proj:reg:inst"
    assert features["cloud_sql_ip_type"] == "PSC"
    assert updated_config.parameter_config.json_serializer is custom_ser
    assert updated_config.parameter_config.json_deserializer is custom_deser


@pytest.mark.parametrize(
    ("raw_sql", "expected"),
    [
        ("SELECT * FROM t WHERE id = %s", True),
        ("SELECT * FROM t WHERE id = %(id)s", True),
        ("SELECT * FROM t WHERE id = $1", False),
        ("SELECT * FROM t WHERE id = :id", False),
        ("SELECT * FROM t WHERE name LIKE '%sale%'", False),
        ("SELECT 1", False),
    ],
)
def test_source_uses_pyformat(raw_sql: str, expected: bool) -> None:
    """Verify source_uses_pyformat detects pyformat placeholders outside literals."""
    validator = ParameterValidator()
    assert source_uses_pyformat(raw_sql, validator) is expected


@pytest.mark.parametrize(
    ("sql", "parameters", "preserve", "expected"),
    [
        (
            "SELECT * FROM t WHERE name LIKE 'a%b' AND id = %s",
            (1,),
            False,
            "SELECT * FROM t WHERE name LIKE 'a%b' AND id = %s",
        ),
        (
            "SELECT * FROM t WHERE name ILIKE '%bar%' AND id = %s",
            (1,),
            False,
            "SELECT * FROM t WHERE name ILIKE '%bar%' AND id = %s",
        ),
        (
            "SELECT * FROM t WHERE name LIKE 'a%%b' AND id = %s",
            (1,),
            True,
            "SELECT * FROM t WHERE name LIKE 'a%%b' AND id = %s",
        ),
        (
            "SELECT * FROM t WHERE name LIKE 'a%%b' AND id = %s",
            (1,),
            False,
            "SELECT * FROM t WHERE name LIKE 'a%%b' AND id = %s",
        ),
        (
            "SELECT '50%', E'50%', E'it\\'s 50%', $$50%$$, $tag$50%$tag$, \"col%\" WHERE id = %s -- 50%\n/* 50% */",
            (1,),
            False,
            (
                "SELECT '50%', E'50%', E'it\\'s 50%', $$50%$$, "
                f"$tag$50{'%' if pg8000_core._SUPPORTS_TAGGED_DOLLAR else '%%'}$tag$, "
                f'"col%" WHERE id = %s -- 50%\n/* 50{"%" if pg8000_core._SUPPORTS_BLOCK_COMMENTS else "%%"} */'
            ),
        ),
        (
            "SELECT /* /* nested % */ 50% */ '50%', 10 % 3 WHERE id = %s",
            (1,),
            False,
            (
                "SELECT /* /* nested "
                f"{'%' if pg8000_core._SUPPORTS_BLOCK_COMMENTS else '%%'} */ "
                f"50{'%' if pg8000_core._SUPPORTS_BLOCK_COMMENTS else '%%'} */ '50%', 10 %% 3 WHERE id = %s"
            ),
        ),
        ("SELECT 10 %% 3, 20 % 3 WHERE id = %s", (1,), True, "SELECT 10 %% 3, 20 %% 3 WHERE id = %s"),
        ("SELECT 10 %% 3 WHERE id = %s", (1,), False, "SELECT 10 %%%% 3 WHERE id = %s"),
        ("SELECT * FROM t WHERE name LIKE 'a%b'", (), False, "SELECT * FROM t WHERE name LIKE 'a%b'"),
        ("SELECT 10 % 3", (), False, "SELECT 10 % 3"),
        ("SELECT * FROM t WHERE id = %s", (1,), False, "SELECT * FROM t WHERE id = %s"),
    ],
)
def test_escape_literal_percent(sql: str, parameters: Any, preserve: bool, expected: str) -> None:
    """Verify SQL-aware percent escaping preserves literals/comments and doubles bare % outside quotes."""
    validator = ParameterValidator()
    result = escape_literal_percent(sql, parameters, validator, preserve_percent_escapes=preserve)
    assert result == expected
    if parameters:
        wire_sql, _ = pg8000.dbapi.convert_paramstyle("format", result, parameters)
        assert "$" in wire_sql


def test_escape_literal_percent_older_pg8000_lexer_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify older pg8000 lexers without block comments or tagged dollar quotes double percents in those regions."""
    monkeypatch.setattr(pg8000_core, "_SUPPORTS_BLOCK_COMMENTS", False)
    monkeypatch.setattr(pg8000_core, "_SUPPORTS_TAGGED_DOLLAR", False)
    validator = ParameterValidator()
    sql = "SELECT '50%', $$50%$$, $tag$50%$tag$, 10 % 3 WHERE id = %s -- 50%\n/* 50% */"

    escaped = escape_literal_percent(sql, (1,), validator)

    assert escaped == "SELECT '50%', $$50%$$, $tag$50%%$tag$, 10 %% 3 WHERE id = %s -- 50%\n/* 50%% */"


def test_escape_literal_percent_force_for_empty_parameters() -> None:
    """Verify force=True escapes unquoted % even when parameters are empty (COPY stream path)."""
    validator = ParameterValidator()
    sql = "COPY (SELECT '50%', 10 % 3) TO STDOUT"
    escaped = escape_literal_percent(sql, (), validator, force=True)
    assert escaped == "COPY (SELECT '50%', 10 %% 3) TO STDOUT"
    wire_sql, _ = pg8000.dbapi.convert_paramstyle("format", escaped, ())
    assert wire_sql == "COPY (SELECT '50%', 10 % 3) TO STDOUT"


@pytest.mark.parametrize(
    ("fetched_data", "description", "expected_rows", "expected_cols"),
    [
        (
            [(1, "alice"), (2, "bob")],
            [("id", 23, None, None, None, None, None), ("name", 25, None, None, None, None, None)],
            [(1, "alice"), (2, "bob")],
            ["id", "name"],
        ),
        ([(10,)], [SimpleNamespace(name="total", type_code=20)], [(10,)], ["total"]),
        (None, [("id", 23, None, None, None, None, None)], [], ["id"]),
        ([(1,)], None, [], []),
        ([(1,)], [], [], []),
    ],
)
def test_collect_rows(
    fetched_data: list[Any] | None, description: list[Any] | None, expected_rows: list[Any], expected_cols: list[str]
) -> None:
    """Verify collect_rows handles 7-tuple descriptions, attribute objects, and empty descriptions."""
    rows, cols = collect_rows(fetched_data, description)
    assert rows == expected_rows
    assert cols == expected_cols


@pytest.mark.parametrize(
    ("cursor", "expected"),
    [
        (SimpleNamespace(rowcount=5), 5),
        (SimpleNamespace(rowcount=0), 0),
        (SimpleNamespace(rowcount=-1), 0),
        (SimpleNamespace(rowcount=None), 0),
        (SimpleNamespace(rowcount=True), 0),
        (SimpleNamespace(), 0),
    ],
)
def test_resolve_rowcount(cursor: Any, expected: int) -> None:
    """Verify resolve_rowcount returns positive integer rowcounts or 0."""
    assert resolve_rowcount(cursor) == expected


@pytest.mark.parametrize(
    ("cursor", "parameters", "fallback_count", "expected"),
    [
        (SimpleNamespace(rowcount=4), [(1,), (2,), (3,)], None, 4),
        (SimpleNamespace(rowcount=-1), [(1,), (2,), (3,)], None, 3),
        (SimpleNamespace(rowcount=-1), [(1,), (2,), (3,)], 7, 7),
        (SimpleNamespace(rowcount=-1), [], None, 0),
        (SimpleNamespace(rowcount=0), [], None, 0),
        (SimpleNamespace(), [(1,), (2,)], None, 2),
        (SimpleNamespace(rowcount=-1), iter([(1,)]), None, 0),
    ],
)
def test_resolve_many_rowcount(cursor: Any, parameters: Any, fallback_count: int | None, expected: int) -> None:
    """Verify resolve_many_rowcount handles executemany -1 fallback and empty batches."""
    assert resolve_many_rowcount(cursor, parameters, fallback_count=fallback_count) == expected


def test_resolve_many_rowcount_with_fake_pg8000_executemany() -> None:
    """Verify resolve_many_rowcount works end-to-end with FakePg8000Cursor.executemany semantics."""
    conn = FakePg8000Connection()
    cursor = conn.cursor()
    cursor.executemany("INSERT INTO t (v) VALUES (%s)", [(1,), (2,), (3,)])

    assert cursor.rowcount == -1
    assert resolve_many_rowcount(cursor, [(1,), (2,), (3,)]) == 3

    cursor.executemany("INSERT INTO t (v) VALUES (%s)", [])
    assert resolve_many_rowcount(cursor, []) == 0


def test_execute_with_optional_parameters() -> None:
    """Verify execute_with_optional_parameters omits empty parameters and forwards truthy ones."""
    conn = FakePg8000Connection()
    cursor = FakePg8000Cursor(conn)

    execute_with_optional_parameters(cursor, "SELECT 1", None)
    execute_with_optional_parameters(cursor, "SELECT 2", ())
    execute_with_optional_parameters(cursor, "SELECT %s", (42,))

    assert cursor.executed == [("SELECT 1", (), None), ("SELECT 2", (), None), ("SELECT %s", (42,), None)]


def test_execute_cache_hit_select() -> None:
    """Verify execute_cache_hit builds SQLResult with 7-tuple column names and closes cursor."""
    conn = FakePg8000Connection()
    conn.queue_result(rows=[(1, "alice"), (2, "bob")], columns=[("id", 23), ("name", 25)], rowcount=2)
    cached = _make_cached_query("SELECT id, name FROM users WHERE org_id = %s", param_count=1)

    result = execute_cache_hit(
        conn, "SELECT id, name FROM users WHERE org_id = $1", (10,), cached, default_statement_config, None
    )

    assert isinstance(result, SQLResult)
    assert result.column_names == ["id", "name"]
    assert result.get_metadata("column_types") == {"id": "int32", "name": "string"}
    assert result.data == [(1, "alice"), (2, "bob")]
    assert result.rows_affected == 2
    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1


def test_execute_cache_hit_empty_select_attaches_column_types() -> None:
    """Verify execute_cache_hit attaches OID column_types metadata for zero-row cached selects."""
    conn = FakePg8000Connection()
    conn.queue_result(rows=[], columns=[("id", 23), ("name", 25)], rowcount=0)
    cached = _make_cached_query("SELECT id, name FROM users WHERE org_id = %s", param_count=1)

    result = execute_cache_hit(
        conn, "SELECT id, name FROM users WHERE org_id = $1", (10,), cached, default_statement_config, None
    )

    assert isinstance(result, SQLResult)
    assert result.data == []
    assert result.column_names == ["id", "name"]
    assert result.get_metadata("column_types") == {"id": "int32", "name": "string"}


def test_execute_cache_hit_dml() -> None:
    """Verify execute_cache_hit returns DMLResult for non-row-returning statements and closes cursor."""
    conn = FakePg8000Connection()
    conn.queue_result(rows=[], columns=None, rowcount=3)
    cached = _make_cached_query(
        "UPDATE users SET active = %s", param_count=1, operation_type="UPDATE", returns_rows=False
    )

    result = execute_cache_hit(conn, "UPDATE users SET active = $1", (False,), cached, default_statement_config, None)

    assert isinstance(result, DMLResult)
    assert result.rows_affected == 3
    assert conn.cursor_close_calls == 1


@pytest.mark.parametrize(
    ("compiled_sql", "param_count", "params"),
    [("SELECT * FROM t WHERE name LIKE 'a%b' AND id = %s", 1, (1,)), ("SELECT * FROM t WHERE name LIKE '100%'", 0, ())],
)
def test_execute_cache_hit_declines_extra_literal_percent(compiled_sql: str, param_count: int, params: Any) -> None:
    """Verify execute_cache_hit declines statements with extra literal percent characters."""
    conn = FakePg8000Connection()
    cached = _make_cached_query(compiled_sql, param_count=param_count)

    result = execute_cache_hit(conn, compiled_sql, params, cached, default_statement_config, None)

    assert result is None
    assert conn.cursor_calls == 0


@pytest.mark.parametrize(
    ("driver_error", "expected_exc"),
    [
        (make_pg_database_error("23505", "duplicate key"), UniqueViolationError),
        (Pg8000InterfaceError("broken socket"), DatabaseConnectionError),
        (TimeoutError("timed out"), ConnectionTimeoutError),
    ],
)
def test_execute_cache_hit_maps_errors_and_closes_cursor(
    driver_error: BaseException, expected_exc: type[Exception]
) -> None:
    """Verify execute_cache_hit maps PG8000_DRIVER_ERRORS and always closes the cursor."""
    conn = FakePg8000Connection()
    conn.queue_error(driver_error)
    cached = _make_cached_query("SELECT %s", param_count=1)

    with pytest.raises(expected_exc) as exc_info:
        execute_cache_hit(conn, "SELECT $1", (1,), cached, default_statement_config, None)

    assert exc_info.value.__cause__ is driver_error
    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1


def test_pg8000_stream_source_multi_chunk_and_column_types() -> None:
    """Verify Pg8000StreamSource streams chunks of dicts, sets column_types, and closes idempotently."""
    conn = FakePg8000Connection()
    rows = [(idx, f"user-{idx}") for idx in range(1, 6)]
    conn.queue_result(rows=rows, columns=[("id", 23), ("name", 25)], rowcount=5)
    driver = _FakeStreamDriver(conn)
    source = Pg8000StreamSource(
        driver, "SELECT id, name FROM users WHERE org_id = %s", (7,), 2, column_types_resolver=resolve_column_types
    )

    source.start()
    assert source.column_types == {"id": "int32", "name": "string"}
    assert source.fetch_chunk() == [{"id": 1, "name": "user-1"}, {"id": 2, "name": "user-2"}]
    assert source.fetch_chunk() == [{"id": 3, "name": "user-3"}, {"id": 4, "name": "user-4"}]
    assert source.fetch_chunk() == [{"id": 5, "name": "user-5"}]
    assert source.fetch_chunk() == []

    source.close()
    source.close()

    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1
    assert source.fetch_chunk() == []


def test_pg8000_stream_source_early_close_via_sync_row_stream() -> None:
    """Verify early close via SyncRowStream stops iteration and closes cursor cleanly."""
    conn = FakePg8000Connection()
    rows = [(idx, f"item-{idx}") for idx in range(1, 6)]
    conn.queue_result(rows=rows, columns=[("id", 23), ("label", 25)], rowcount=5)
    driver = _FakeStreamDriver(conn)
    source = Pg8000StreamSource(driver, "SELECT id, label FROM items", None, 2)

    stream: SyncRowStream[dict[str, Any]] = SyncRowStream(source)
    with stream:
        first = next(stream)
        assert first == {"id": 1, "label": "item-1"}

    assert conn.cursor_close_calls == 1


def test_pg8000_stream_source_close_skips_when_connection_detached() -> None:
    """Verify close does not close cursor if the driver connection was already released or replaced."""
    conn = FakePg8000Connection()
    conn.queue_result(rows=[(1,)], columns=[("id", 23)], rowcount=1)
    driver = _FakeStreamDriver(conn)
    source = Pg8000StreamSource(driver, "SELECT id FROM items", None, 2)
    source.start()

    driver.connection = None
    source.close()

    assert conn.cursor_close_calls == 0


def test_pg8000_stream_source_maps_start_and_fetch_errors_and_closes_cursor() -> None:
    """Verify errors during start close the opened cursor and surface mapped SQLSpecError."""
    conn = FakePg8000Connection()
    conn.queue_error(make_pg_database_error("23505", "unique conflict"))
    driver = _FakeStreamDriver(conn)
    source = Pg8000StreamSource(driver, "SELECT 1", None, 2)

    with pytest.raises(UniqueViolationError):
        source.start()

    assert conn.cursor_calls == 1
    assert conn.cursor_close_calls == 1


def test_collect_rows_and_execute_cache_hit_materialize_tuple_fetchall() -> None:
    """Verify tuple-of-list results from pg8000 fetchall() materialize as list[tuple] for SQLResult."""
    description = (("id", 23, None, None, None, None, None), ("label", 25, None, None, None, None, None))
    rows, names = collect_rows(([1, "alpha"], [2, "beta"]), description)

    assert type(rows) is list
    assert all(type(row) is tuple for row in rows)
    assert rows == [(1, "alpha"), (2, "beta")]
    assert names == ["id", "label"]

    conn = FakePg8000Connection()
    conn.queue_result(rows=[(42,)], columns=[("answer", 23)], rowcount=1)
    cached = _make_cached_query("SELECT %s AS answer", param_count=1)

    result = execute_cache_hit(conn, "SELECT $1 AS answer", (42,), cached, default_statement_config, None)
    assert isinstance(result, SQLResult)
    assert type(result.data) is list
    assert type(result.data[0]) is tuple
    assert result.scalar() == 42
    assert result.all() == [{"answer": 42}]


def test_core_module_exports_are_complete_and_sorted() -> None:
    """Verify __all__ in sqlspec.adapters.pg8000.core contains all expected t03 and t04 public symbols."""
    expected_symbols = {
        "DEFAULT_CONNECTOR_RETRY_COUNT",
        "DEFAULT_CONNECTOR_RETRY_DELAY",
        "DEFAULT_CONNECTOR_RETRY_MAX_DELAY",
        "Pg8000StreamSource",
        "apply_driver_features",
        "build_connection_config",
        "build_postgres_storage_params_sql",
        "build_profile",
        "build_statement_config",
        "calculate_connector_backoff_seconds",
        "collect_rows",
        "create_mapped_exception",
        "default_statement_config",
        "driver_profile",
        "escape_literal_percent",
        "execute_cache_hit",
        "execute_with_optional_parameters",
        "extract_error_response",
        "is_transient_connector_error",
        "merge_derive_overrides",
        "parse_pg8000_dsn",
        "parse_pg8000_replica_shorthand",
        "resolve_many_rowcount",
        "resolve_rowcount",
        "source_uses_pyformat",
    }
    assert set(pg8000_core.__all__) == expected_symbols
    for symbol in expected_symbols:
        assert hasattr(pg8000_core, symbol)


class _FakeExceptionHandler:
    def __init__(self) -> None:
        self.pending_exception: Exception | None = None

    def handle(self, exc: BaseException) -> None:
        if isinstance(exc, PG8000_DRIVER_ERRORS):
            self.pending_exception = create_mapped_exception(exc)


class _FakeStreamDriver:
    def __init__(self, connection: Any) -> None:
        self.connection = connection

    def handle_database_exceptions(self) -> _FakeExceptionHandler:
        return _FakeExceptionHandler()

    def _run_with_exception_handler(
        self, handler: _FakeExceptionHandler, func: Callable[..., Any], *args: Any, **kwargs: Any
    ) -> Any:
        try:
            return func(*args, **kwargs)
        except PG8000_DRIVER_ERRORS as exc:
            handler.handle(exc)
            return None

    def _check_pending_exception(self, handler: _FakeExceptionHandler) -> None:
        if handler.pending_exception is not None:
            raise handler.pending_exception


def _make_cached_query(
    compiled_sql: str, *, param_count: int = 0, operation_type: OperationType = "SELECT", returns_rows: bool = True
) -> CachedQuery:
    parameters = tuple(
        ParameterInfo(
            name=None, style=ParameterStyle.POSITIONAL_PYFORMAT, position=idx, ordinal=idx, placeholder_text="%s"
        )
        for idx in range(param_count)
    )
    parameter_profile = ParameterProfile(parameters)
    operation_profile = OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows)
    processed_state = ProcessedState(compiled_sql=compiled_sql, execution_parameters=[], operation_type=operation_type)
    return CachedQuery(
        compiled_sql=compiled_sql,
        parameter_profile=parameter_profile,
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type=operation_type,
        operation_profile=operation_profile,
        param_count=param_count,
        processed_state=processed_state,
    )


@pytest.mark.parametrize(
    ("value", "expected_json"),
    [([], "[]"), ((), "[]"), ([1, 2], "[1,2]"), ((1, 2), "[1,2]"), ({"a": 1}, '{"a":1}'), (True, "true"), (1, "1")],
)
def test_pg8000_declared_json_coercer_serializes_and_pickles(value: Any, expected_json: str) -> None:
    """pg8000 declared JSON coercer serializes non-string values and round-trips through pickle."""
    import pickle

    coercer = pg8000_core.build_statement_config().parameter_config.declared_json_coercer
    assert coercer is not None
    assert coercer(value, "jsonb") == expected_json
    restored = pickle.loads(pickle.dumps(coercer))
    assert restored == coercer
    assert hash(restored) == hash(coercer)
    assert restored(value, "json") == expected_json


@pytest.mark.parametrize(
    ("cast_type", "payload", "expected"), [("JSONB", [], "[]"), ("JSON", (), "[]"), ("JSONB", [1, 2], "[1,2]")]
)
def test_pg8000_coerce_parameters_with_casts_serializes_containers(cast_type: str, payload: Any, expected: str) -> None:
    """pg8000 cast-aware coercion serializes container values bound to JSON/JSONB cast targets."""
    from sqlspec.utils.serializers._json import to_json

    coerced = pg8000_core._coerce_parameters_with_casts([payload], {1: cast_type}, to_json)  # pyright: ignore[reportPrivateUsage]
    assert coerced == [expected]


@pytest.mark.parametrize("cast_type", ["JSONB", "JSON"])
def test_pg8000_coerce_repeated_named_placeholder_before_json_cast(cast_type: str) -> None:
    """Repeated named placeholders before a JSON/JSONB cast keep earlier parameters unserialized."""
    coerced = pg8000_core._coerce_parameters_with_casts(  # pyright: ignore[reportPrivateUsage]
        {"a": [1, 2], "b": []}, {2: cast_type}, to_json, named_parameters=("a", "a", "b")
    )
    assert coerced == {"a": [1, 2], "b": "[]"}
    assert type(coerced["a"]) is list


@pytest.mark.parametrize(
    ("sql_text", "params", "expected"),
    [
        ("SELECT :arg::jsonb AS v", {"arg": []}, ("[]",)),
        ("SELECT :arg::jsonb AS v", {"arg": ()}, ("[]",)),
        ("SELECT :a, :a, :b::jsonb AS v", {"a": 1, "b": []}, (1, 1, "[]")),
        ("SELECT :a::jsonb, :b::jsonb", {"a": [], "b": ()}, ("[]", "[]")),
    ],
)
def test_pg8000_dispatch_select_stream_serializes_inline_jsonb_cast(
    sql_text: str, params: dict[str, Any], expected: tuple[Any, ...]
) -> None:
    """Pg8000Driver.dispatch_select_stream serializes inline JSONB casts at their compiled positions."""
    driver = Pg8000Driver(connection=cast("Any", FakePg8000Connection()))
    stmt = SQL(sql_text, params, statement_config=driver.statement_config)
    stmt.compile()
    stream = driver.dispatch_select_stream(stmt, 10)
    assert stream is not None
    assert cast("Any", stream._source)._parameters == expected  # pyright: ignore[reportPrivateUsage]


@pytest.mark.parametrize("dsn_key", ["dsn", "url", "connection_string"])
def test_pg8000_extra_dsn_parsed_and_never_leaked(dsn_key: str) -> None:
    """DSN keys inside extra are parsed when top-level DSN is unset and never leak into the normalized config."""
    cfg = pg8000_core.build_connection_config({"extra": {dsn_key: "postgresql://alice:pw@db.internal:5433/app"}})
    assert dsn_key not in cfg
    assert cfg["user"] == "alice"
    assert cfg["host"] == "db.internal"
    assert cfg["port"] == 5433
    assert cfg["database"] == "app"


@pytest.mark.parametrize("param", ["connect_timeout=0", "timeout=0", "connect_timeout=0.0"])
def test_pg8000_dsn_zero_timeout_maps_to_none(param: str) -> None:
    """DSN zero timeout maps to None (no timeout) instead of 0.0 (non-blocking socket)."""
    parsed = pg8000_core.parse_pg8000_dsn(f"postgresql://u@localhost/app?{param}")
    assert parsed["timeout"] is None


def test_pg8000_startup_params_three_layer_merge_and_host_clears_unix_sock() -> None:
    """startup_params deep-merges DSN < extra < top-level and explicit host clears unix_sock and sock."""
    cfg = pg8000_core.build_connection_config({
        "dsn": "postgresql:///app?host=/var/run/postgresql&a=dsn&b=dsn",
        "extra": {"startup_params": {"b": "extra", "c": "extra"}},
        "startup_params": {"c": "top", "d": "top"},
        "host": "db.internal",
    })
    assert cfg["startup_params"] == {"a": "dsn", "b": "extra", "c": "top", "d": "top"}
    assert cfg["host"] == "db.internal"
    assert "unix_sock" not in cfg
    assert "sock" not in cfg

    derived = pg8000_core.merge_derive_overrides(
        {"unix_sock": "/tmp/.s.PGSQL.5432", "sock": object(), "database": "old"},
        {"host": "reader.internal", "extra": {"dbname": "new"}},
    )
    assert "unix_sock" not in derived
    assert "sock" not in derived
    assert derived["database"] == "new"


def test_pg8000_derive_pool_explicit_dsn_ignores_extra_endpoint_keys() -> None:
    """An explicit top-level dsn override beats endpoint identity keys inside extra."""
    primary = Pg8000Config(connection_config={"dsn": "postgresql://w@writer/rw"})
    derived = primary.derive_pool(
        dsn="postgresql://user@reader/ro",
        extra={"host": "stale_extra", "database": "stale_db", "user": "stale_u", "application_name": "reader-app"},
    )
    assert derived.connection_config["host"] == "reader"
    assert derived.connection_config["database"] == "ro"
    assert derived.connection_config["user"] == "user"
    assert derived.connection_config["application_name"] == "reader-app"

    merged = pg8000_core.merge_derive_overrides(
        {"dsn": "postgresql://w@writer/rw"},
        {"dsn": "postgresql://user@reader/ro", "extra": {"host": "stale_extra", "database": "stale_db"}},
    )
    assert merged["dsn"] == "postgresql://user@reader/ro"
    assert "extra" not in merged

    inherited = pg8000_core.merge_derive_overrides(
        {"dsn": "postgresql://w@writer/rw", "extra": {"host": "stale_inherited", "application_name": "keep"}},
        {"dsn": "postgresql://user@reader/ro"},
    )
    assert inherited["dsn"] == "postgresql://user@reader/ro"
    assert inherited["extra"] == {"application_name": "keep"}
