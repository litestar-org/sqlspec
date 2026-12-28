"""Unit tests for pyDRDA core profile, rowcount/column helpers, autocommit predicate, and cache-hit executors."""

import asyncio
import datetime as dt
import io
from types import SimpleNamespace
from typing import Any
from uuid import UUID

import drda as real_drda
import pytest

import sqlspec.adapters.pydrda._typing as typing_module
from sqlspec.adapters.pydrda.core import (
    apply_driver_features,
    build_profile,
    build_statement_config,
    collect_rows,
    default_statement_config,
    driver_profile,
    execute_cache_hit_async,
    force_close_async_connection,
    force_close_sync_connection,
    normalize_execute_many_parameters,
    normalize_execute_parameters,
    resolve_column_names,
    resolve_many_rowcount,
    resolve_rowcount,
    should_autocommit_statement,
)
from sqlspec.adapters.pydrda.pool import _is_async_connection_open, _is_sync_connection_open
from sqlspec.core import SQL
from sqlspec.core.cache import CachedQuery
from sqlspec.core.compiler import OperationProfile
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.core.result._base import DMLResult
from sqlspec.core.statement import ProcessedState
from sqlspec.exceptions import DatabaseConnectionError, UniqueViolationError
from sqlspec.utils.serializers._json import from_json, to_json
from tests.unit.adapters.test_pydrda._fakes import (
    FakeAsyncSocketStream,
    FakeDrdaAioModule,
    FakeDrdaModule,
    FakePydrdaCursor,
    FakePydrdaDisconnectByPeer,
    FakeSocket,
    pydrda_error,
)
from tests.unit.adapters.test_pydrda.conftest import PydrdaDriverMode

_SAMPLE_UUID = UUID("12345678-1234-5678-1234-567812345678")
_AWARE_DT = dt.datetime(2026, 6, 15, 14, 30, 0, tzinfo=dt.timezone(dt.timedelta(hours=2)))
_NAIVE_UTC_DT = dt.datetime(2026, 6, 15, 12, 30, 0)


@pytest.mark.parametrize(
    ("raw_params", "expected"),
    [
        (None, None),
        ([], ()),
        ([1, "ok"], (1, "ok")),
        (
            [_SAMPLE_UUID, _AWARE_DT, bytearray(b"abc"), memoryview(b"xyz")],
            (str(_SAMPLE_UUID), _NAIVE_UTC_DT, b"abc", b"xyz"),
        ),
        ((_SAMPLE_UUID, _NAIVE_UTC_DT), (str(_SAMPLE_UUID), _NAIVE_UTC_DT)),
        ({"id": 1}, {"id": 1}),
    ],
)
def test_normalize_execute_parameters(raw_params: Any, expected: Any) -> None:
    """Verify sequence conversion and scalar parameter coercion."""
    result = normalize_execute_parameters(raw_params)
    assert result == expected
    if isinstance(raw_params, (list, tuple)):
        assert isinstance(result, tuple)


@pytest.mark.parametrize(
    ("raw_params", "expected"),
    [
        (None, None),
        ([], ()),
        ((), ()),
        ([[1, _SAMPLE_UUID], (2, _AWARE_DT, bytearray(b"hi"))], ((1, str(_SAMPLE_UUID)), (2, _NAIVE_UTC_DT, b"hi"))),
        (((_SAMPLE_UUID, memoryview(b"mv")),), ((str(_SAMPLE_UUID), b"mv"),)),
    ],
)
def test_normalize_execute_many_parameters(raw_params: Any, expected: Any) -> None:
    """Verify batch parameter sequences normalize to tuple-of-tuples with coerced values."""
    result = normalize_execute_many_parameters(raw_params)
    assert result == expected
    if raw_params is not None:
        assert isinstance(result, tuple)


@pytest.mark.parametrize(
    ("cursor_obj", "expected"),
    [
        (SimpleNamespace(rowcount=-1), -1),
        (SimpleNamespace(rowcount=-5), -1),
        (SimpleNamespace(rowcount=None), -1),
        (SimpleNamespace(rowcount=0), 0),
        (SimpleNamespace(rowcount=3), 3),
        (SimpleNamespace(), -1),
    ],
)
def test_resolve_rowcount(cursor_obj: Any, expected: int) -> None:
    """Verify negative and missing rowcounts normalize to ``-1`` while non-negative counts pass through."""
    assert resolve_rowcount(cursor_obj) == expected


@pytest.mark.parametrize(
    ("cursor_rowcount", "params", "expected"),
    [
        (-1, [], 0),
        (-5, (), 0),
        (None, None, 0),
        (-5, [(1,), (2,), (3,), (4,), (5,)], -1),
        (-1, [(1,), (2,)], -1),
        (None, [(1,)], -1),
        (3, [(1,), (2,), (3,)], 3),
        (0, [(1,)], 0),
    ],
)
def test_resolve_many_rowcount(cursor_rowcount: int | None, params: Any, expected: int) -> None:
    """Verify batch rowcount returns 0 for empty batches, -1 for negative sums, and exact positive counts."""
    cursor = SimpleNamespace(rowcount=cursor_rowcount)
    assert resolve_many_rowcount(cursor, params) == expected


def test_resolve_many_rowcount_with_fake_pydrda_negative_sum() -> None:
    """Verify sync ``FakePydrdaCursor.executemany`` ``-N`` rowcount never leaks past ``resolve_many_rowcount``."""
    cursor = FakePydrdaCursor(rowcount=-1)
    batch = [(1,), (2,), (3,), (4,), (5,)]
    cursor.executemany("INSERT INTO items (id) VALUES (?)", batch)
    assert cursor.rowcount == -5
    assert resolve_many_rowcount(cursor, batch) == -1


@pytest.mark.parametrize(
    ("description", "lowercase", "expected"),
    [
        (None, True, []),
        ([], True, []),
        ([("USER_ID",), ("MixedCase",), ("1COL",)], True, ["user_id", "MixedCase", "1COL"]),
        ([("USER_ID",), ("MixedCase",), ("1COL",)], False, ["USER_ID", "MixedCase", "1COL"]),
        ([("COL_1",), ("_PRIVATE",), ("lower_col",)], True, ["col_1", "_private", "lower_col"]),
    ],
)
def test_resolve_column_names(description: Any, lowercase: bool, expected: list[str]) -> None:
    """Verify Db2 uppercase folding respects ``lowercase`` and preserves quoted/digit-leading names."""
    assert resolve_column_names(description, lowercase=lowercase) == expected


def test_resolve_column_names_cache_hit_and_eviction() -> None:
    """Verify ``resolve_column_names`` caches by column names and evicts beyond 256 entries."""
    cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
    description = [("USER_ID",), ("MixedCase",), ("1COL",)]
    first = resolve_column_names(description, cache, lowercase=True)
    second = resolve_column_names([("USER_ID",), ("MixedCase",), ("1COL",)], cache, lowercase=True)
    assert first == ["user_id", "MixedCase", "1COL"]
    assert second is first

    extra_descriptions = [[(f"COL_{idx}",)] for idx in range(260)]
    results = [resolve_column_names(desc, cache, lowercase=True) for desc in extra_descriptions]
    assert len(cache) == 256
    assert results[-1] == ["col_259"]


def test_collect_rows_coerces_buffers_and_lobs() -> None:
    """Verify ``collect_rows`` coerces binary buffers and readable CLOB/BLOB handles and returns tuple format."""
    description = [
        ("USER_ID", 496, None, None, None, None, False),
        ("PAYLOAD", 408, None, None, None, None, True),
        ("RAW_BIN", 404, None, None, None, None, True),
    ]
    fetched = [[1, io.BytesIO(b'{"a":1}'), bytearray(b"\x01\x02")], (2, io.StringIO("plain"), memoryview(b"\x03\x04"))]
    rows, column_names, row_format = collect_rows(fetched, description, lowercase=True)
    assert column_names == ["user_id", "payload", "raw_bin"]
    assert row_format == "tuple"
    assert rows == [(1, '{"a":1}', b"\x01\x02"), (2, "plain", b"\x03\x04")]


def test_collect_rows_empty_returns_empty_list_and_tuple_format() -> None:
    """Verify ``collect_rows`` returns an empty list with normalized column names for empty fetches."""
    rows, column_names, row_format = collect_rows(None, [("ID",)], lowercase=True)
    assert rows == []
    assert column_names == ["id"]
    assert row_format == "tuple"


@pytest.mark.parametrize(
    ("sql", "is_read_only", "expected"),
    [
        ("SELECT 1 FROM SYSIBM.SYSDUMMY1", True, False),
        ("INSERT INTO items (id) VALUES (?)", False, True),
        ("CREATE TABLE items (id INT)", False, True),
        ("/* note */ SAVEPOINT sp1", False, False),
        ("  -- header\n  RELEASE SAVEPOINT sp1", False, False),
        ("ROLLBACK;", False, False),
        ("COMMIT;", False, False),
        ("/* c1 */ -- c2\nBEGIN", False, False),
        ("SELECT * FROM FINAL TABLE (INSERT INTO items (id) VALUES (?))", False, True),
        ("/* only a comment */", False, False),
        ("", False, False),
    ],
)
def test_should_autocommit_statement(sql: str, is_read_only: bool, expected: bool) -> None:
    """Verify autocommit predicate handles read-only flags, leading comments, txn control, and FINAL TABLE."""
    assert should_autocommit_statement(sql, is_read_only=is_read_only) is expected


def test_driver_profile_and_statement_config() -> None:
    """Verify compiled ``driver_profile``, ``build_profile``, and ``default_statement_config`` defaults."""
    profile = build_profile()
    assert profile.name == "pydrda"
    assert driver_profile.name == "pydrda"
    assert profile.default_style == ParameterStyle.QMARK
    assert profile.supported_styles == {ParameterStyle.QMARK}
    assert profile.default_dialect == "db2"
    assert profile.json_serializer_strategy == "helper"
    assert profile.custom_type_coercions is not None
    assert profile.custom_type_coercions[dt.datetime](_AWARE_DT) == _NAIVE_UTC_DT
    assert profile.custom_type_coercions[UUID](_SAMPLE_UUID) == str(_SAMPLE_UUID)

    config = build_statement_config()
    assert config.dialect == "db2"
    assert default_statement_config.dialect == "db2"


def test_apply_driver_features_defaults_and_overrides() -> None:
    """Verify ``apply_driver_features`` populates Db2 defaults and applies custom JSON hooks."""
    config, features = apply_driver_features(default_statement_config, None)
    assert features["json_serializer"] is to_json
    assert features["json_deserializer"] is from_json
    assert features["enable_lowercase_column_names"] is True
    assert features["enable_events"] is True
    assert features["events_backend"] == "poll_queue"
    assert config.parameter_config.json_serializer is to_json
    assert config.parameter_config.json_deserializer is from_json

    def _custom_dump(value: Any) -> str:
        return f"custom:{value}"

    def _custom_load(text: str) -> Any:
        return {"loaded": text}

    custom_config, custom_features = apply_driver_features(
        default_statement_config,
        {
            "json_serializer": _custom_dump,
            "json_deserializer": _custom_load,
            "enable_lowercase_column_names": False,
            "enable_events": False,
        },
    )
    assert custom_features["enable_lowercase_column_names"] is False
    assert custom_features["enable_events"] is False
    assert custom_features["events_backend"] == "poll_queue"
    assert custom_config.parameter_config.json_serializer is _custom_dump
    assert custom_config.parameter_config.json_deserializer is _custom_load


@pytest.mark.parametrize(
    ("autocommit_enabled", "cursor_rowcount", "expected_commits", "expected_rowcount"),
    [(True, 3, 1, 3), (False, 3, 0, 3), (True, -5, 1, -1)],
)
def test_cache_hit_write_commits_and_normalizes_rowcount(
    pydrda_mode: PydrdaDriverMode,
    autocommit_enabled: bool,
    cursor_rowcount: int,
    expected_commits: int,
    expected_rowcount: int,
) -> None:
    """Verify sync and async cache-hit DML respects live autocommit box and normalizes rowcount."""
    sql = "INSERT INTO items (id, ref) VALUES (?, ?)"
    cached = _build_cached_query(sql, 1, _SAMPLE_UUID)
    cursor = pydrda_mode.make_cursor(rowcount=cursor_rowcount)
    connection = pydrda_mode.make_connection(cursors=[cursor])
    autocommit_box = [autocommit_enabled]
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = ({}, True, autocommit_box)

    result = pydrda_mode.execute_cache_hit(connection, sql, [1, _SAMPLE_UUID], cached, default_statement_config, state)

    assert isinstance(result, DMLResult)
    assert result.rows_affected == expected_rowcount
    assert connection.commits == expected_commits
    assert cursor.closed is True
    assert cursor.executed == [(sql, (1, str(_SAMPLE_UUID)))]


def test_cache_hit_write_observes_live_autocommit_box_mutation(pydrda_mode: PydrdaDriverMode) -> None:
    """Verify mutating ``state[2][0]`` toggles commits on subsequent unobserved cache hits."""
    sql = "INSERT INTO items (id) VALUES (?)"
    cached = _build_cached_query(sql, 1)
    first_cursor = pydrda_mode.make_cursor(rowcount=1)
    second_cursor = pydrda_mode.make_cursor(rowcount=1)
    connection = pydrda_mode.make_connection(cursors=[first_cursor, second_cursor])
    autocommit_box = [True]
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = ({}, True, autocommit_box)

    pydrda_mode.execute_cache_hit(connection, sql, (1,), cached, default_statement_config, state)
    assert connection.commits == 1

    autocommit_box[0] = False
    pydrda_mode.execute_cache_hit(connection, sql, (2,), cached, default_statement_config, state)
    assert connection.commits == 1


def test_cache_hit_savepoint_and_wire_sql_override(pydrda_mode: PydrdaDriverMode) -> None:
    """Verify transaction-control SQL skips autocommit and ``wire_sql`` is forwarded to cursor."""
    sql = "SAVEPOINT sp1"
    wire_sql = "/* trace=abc */ SAVEPOINT sp1"
    cached = _build_cached_query(
        sql, operation_profile=OperationProfile(returns_rows=False, modifies_rows=False, is_read_only=False)
    )
    cursor = pydrda_mode.make_cursor(rowcount=0)
    connection = pydrda_mode.make_connection(cursors=[cursor])
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = ({}, True, [True])

    result = pydrda_mode.execute_cache_hit(
        connection, sql, None, cached, default_statement_config, state, wire_sql=wire_sql
    )

    assert isinstance(result, DMLResult)
    assert connection.commits == 0
    assert cursor.executed == [(wire_sql, None)]
    assert cursor.closed is True


def test_cache_hit_select_attaches_column_types_and_coerces_rows(pydrda_mode: PydrdaDriverMode) -> None:
    """Verify sync and async cache-hit SELECT populates ``metadata['column_types']`` even on all-NULL rows."""
    sql = "SELECT id, amount, payload FROM items WHERE id = ?"
    cached = _build_cached_query(sql, 1)
    description = [
        ("ID", 496, None, None, None, None, True),
        ("AMOUNT", 484, None, None, 10, 2, True),
        ("PAYLOAD", 404, None, None, None, None, True),
    ]
    cursor = pydrda_mode.make_cursor(rows=[(None, None, bytearray(b"ok"))], description=description)
    connection = pydrda_mode.make_connection(cursors=[cursor])
    cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = (cache, True, [True])

    result = pydrda_mode.execute_cache_hit(connection, sql, [1], cached, default_statement_config, state)

    assert connection.commits == 0
    assert cursor.closed is True
    assert result.column_names == ["id", "amount", "payload"]
    assert result.data == [(None, None, b"ok")]
    assert result.metadata == {"column_types": {"id": "int32", "amount": "decimal(10,2)", "payload": "binary"}}


@pytest.mark.parametrize(("autocommit_enabled", "expected_commits"), [(True, 1), (False, 0)])
def test_cache_hit_final_table_select_commits_when_autocommit_enabled(
    pydrda_mode: PydrdaDriverMode, autocommit_enabled: bool, expected_commits: int
) -> None:
    """Verify row-returning data-change statements commit in autocommit mode and preserve metadata."""
    sql = "SELECT id FROM FINAL TABLE (INSERT INTO items (id) VALUES (?))"
    cached = _build_cached_query(
        sql, 42, operation_profile=OperationProfile(returns_rows=True, modifies_rows=True, is_read_only=False)
    )
    description = [("ID", 496, None, None, None, None, False)]
    cursor = pydrda_mode.make_cursor(rows=[(42,)], description=description)
    connection = pydrda_mode.make_connection(cursors=[cursor])
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = ({}, True, [autocommit_enabled])

    result = pydrda_mode.execute_cache_hit(connection, sql, (42,), cached, default_statement_config, state)

    assert connection.commits == expected_commits
    assert result.column_names == ["id"]
    assert result.data == [(42,)]
    assert result.metadata == {"column_types": {"id": "int32"}}
    assert cursor.closed is True


@pytest.mark.parametrize(
    ("driver_error", "expected_exc_type"),
    [
        (FakePydrdaDisconnectByPeer("peer reset"), DatabaseConnectionError),
        (OSError("broken pipe"), DatabaseConnectionError),
        (pydrda_error(-803, "23505", "duplicate key"), UniqueViolationError),
    ],
)
def test_cache_hit_maps_driver_errors_and_closes_cursor(
    pydrda_mode: PydrdaDriverMode, driver_error: BaseException, expected_exc_type: type[Exception]
) -> None:
    """Verify sync and async cache-hit executors map ``PYDRDA_DRIVER_ERRORS`` with ``__cause__`` and close cursor."""
    sql = "SELECT id FROM items WHERE id = ?"
    cached = _build_cached_query(sql, 1)
    cursor = pydrda_mode.make_cursor(error=driver_error)
    connection = pydrda_mode.make_connection(cursors=[cursor])
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = ({}, True, [True])

    with pytest.raises(expected_exc_type) as exc_info:
        pydrda_mode.execute_cache_hit(connection, sql, (1,), cached, default_statement_config, state)

    assert exc_info.value.__cause__ is driver_error
    assert cursor.closed is True


def test_execute_cache_hit_async_supports_awaitable_cursor_and_sync_close() -> None:
    """Verify ``execute_cache_hit_async`` handles both awaitable ``cursor()`` and sync ``cursor.close()``."""
    sql = "INSERT INTO items (id) VALUES (?)"
    cached = _build_cached_query(sql, 7)
    cursor = _SyncCloseAsyncCursor(rowcount=1)
    connection = _AwaitableCursorConnection(cursor)
    state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]] = ({}, True, [True])

    result = asyncio.run(execute_cache_hit_async(connection, sql, (7,), cached, default_statement_config, state))

    assert isinstance(result, DMLResult)
    assert result.rows_affected == 1
    assert connection.commits == 1
    assert cursor.closed is True


def test_fake_drda_fixture_patches_typing_and_aio(fake_drda: tuple[FakeDrdaModule, FakeDrdaAioModule]) -> None:
    """Verify ``fake_drda`` monkeypatches both ``_typing.drda`` and ``drda.aio``."""
    drda_mod, aio_mod = fake_drda
    patched_drda: Any = typing_module.drda
    patched_real_drda: Any = real_drda
    assert patched_drda is drda_mod
    assert patched_drda.aio is aio_mod
    assert patched_real_drda.aio is aio_mod


def test_force_close_sync_connection_closes_socket_when_protocol_close_raises() -> None:
    """Verify ``force_close_sync_connection`` closes ``sock`` even when ``close()`` raises first."""

    class _BrokenCloseSyncConn:
        def __init__(self) -> None:
            self.sock = FakeSocket(fd=9)

        def is_connect(self) -> bool:
            return bool(self.sock)

        def close(self) -> None:
            msg = "RDBRLLBCK failed on broken pipe"
            raise BrokenPipeError(msg)

    conn = _BrokenCloseSyncConn()
    assert _is_sync_connection_open(conn) is True

    force_close_sync_connection(conn)

    assert conn.sock.closed is True
    assert _is_sync_connection_open(conn) is False

    conn2 = _BrokenCloseSyncConn()
    with pytest.raises(BrokenPipeError, match="RDBRLLBCK"):
        force_close_sync_connection(conn2, suppress_errors=False)
    assert conn2.sock.closed is True
    assert _is_sync_connection_open(conn2) is False


def test_force_close_async_connection_closes_socket_and_writer_when_protocol_close_raises() -> None:
    """Verify ``force_close_async_connection`` closes ``sock`` and fallback writers when ``close()`` raises."""

    class _BrokenCloseAsyncConn:
        def __init__(self) -> None:
            self.sock = FakeAsyncSocketStream()

        def is_connect(self) -> bool:
            return bool(self.sock)

        async def close(self) -> None:
            msg = "RDBRLLBCK failed on broken async pipe"
            raise BrokenPipeError(msg)

    class _FailingSockCloseStream(FakeAsyncSocketStream):
        async def close(self) -> None:
            msg = "sock close raised before writer close"
            raise OSError(msg)

    async def _run() -> None:
        conn = _BrokenCloseAsyncConn()
        assert _is_async_connection_open(conn) is True
        await force_close_async_connection(conn)
        assert conn.sock.closed is True
        assert _is_async_connection_open(conn) is False

        conn_with_bad_sock_close = _BrokenCloseAsyncConn()
        conn_with_bad_sock_close.sock = _FailingSockCloseStream()
        assert _is_async_connection_open(conn_with_bad_sock_close) is True
        with pytest.raises(BrokenPipeError, match="RDBRLLBCK"):
            await force_close_async_connection(conn_with_bad_sock_close, suppress_errors=False)
        assert conn_with_bad_sock_close.sock._writer is not None
        assert conn_with_bad_sock_close.sock._writer.is_closing() is True
        assert _is_async_connection_open(conn_with_bad_sock_close) is False

    asyncio.run(_run())


def _build_cached_query(sql: str, *params: Any, operation_profile: OperationProfile | None = None) -> CachedQuery:
    """Compile ``sql`` with ``default_statement_config`` into a real ``CachedQuery``."""
    statement = SQL(sql, *params, statement_config=default_statement_config)
    statement.compile()
    processed_state = statement.get_processed_state()
    assert isinstance(processed_state, ProcessedState)
    profile = operation_profile if operation_profile is not None else processed_state.operation_profile
    return CachedQuery(
        compiled_sql=processed_state.compiled_sql,
        parameter_profile=processed_state.parameter_profile,
        input_named_parameters=processed_state.input_named_parameters,
        applied_wrap_types=False,
        parameter_casts=processed_state.parameter_casts,
        operation_type=processed_state.operation_type,
        operation_profile=profile,
        param_count=len(params),
        processed_state=processed_state,
    )


class _AwaitableCursorConnection:
    """Async connection stub whose ``cursor()`` is awaitable."""

    def __init__(self, cursor: Any) -> None:
        self._cursor = cursor
        self.commits = 0

    async def cursor(self) -> Any:
        return self._cursor

    async def commit(self) -> None:
        self.commits += 1


class _SyncCloseAsyncCursor:
    """Async cursor stub whose ``execute()`` is async and ``close()`` is synchronous."""

    def __init__(self, *, rowcount: int = -1) -> None:
        self.rowcount = rowcount
        self.closed = False
        self.executed: list[tuple[str, Any]] = []

    async def execute(self, query: str, args: Any = None) -> None:
        self.executed.append((query, args))

    def close(self) -> None:
        self.closed = True


def test_force_close_sync_connection_sets_socket_timeout_and_closes_on_timeout() -> None:
    """force_close_sync_connection bounds blocking RDBRLLBCK teardown and always closes the raw socket."""
    from sqlspec.adapters.pydrda.core import force_close_sync_connection

    class _StubSocket:
        def __init__(self) -> None:
            self.timeouts: list[float | None] = []
            self.closed = False

        def settimeout(self, timeout: float | None) -> None:
            self.timeouts.append(timeout)

        def close(self) -> None:
            self.closed = True

    class _StubConnection:
        def __init__(self) -> None:
            self.sock = _StubSocket()

        def close(self) -> None:
            msg = "timed out waiting for RDBRLLBCK"
            raise TimeoutError(msg)

    conn = _StubConnection()
    force_close_sync_connection(conn)
    assert conn.sock.timeouts == [2.0]
    assert conn.sock.closed is True


async def test_force_close_async_connection_bounds_hanging_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """force_close_async_connection cancels a hung protocol close and still closes socket and writer."""
    import asyncio

    from sqlspec.adapters.pydrda import core as pydrda_core

    monkeypatch.setattr(pydrda_core, "_FORCE_CLOSE_TIMEOUT_SECONDS", 0.05)

    class _StubWriter:
        def __init__(self) -> None:
            self.closed = False

        def is_closing(self) -> bool:
            return self.closed

        def close(self) -> None:
            self.closed = True

    class _StubSock:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    class _HungAsyncConnection:
        def __init__(self) -> None:
            self.sock = _StubSock()
            self.writer = _StubWriter()

        async def close(self) -> None:
            await asyncio.sleep(10.0)

    conn = _HungAsyncConnection()
    await pydrda_core.force_close_async_connection(conn)
    assert conn.sock.closed is True
    assert conn.writer.closed is True


def test_pydrda_apply_driver_features_reuses_unchanged_statement_config() -> None:
    """apply_driver_features returns the original StatementConfig when defaults already match."""
    updated, _ = apply_driver_features(default_statement_config, None)
    assert updated is default_statement_config
