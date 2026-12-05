"""Integration tests for the pure-Python pg8000 PostgreSQL adapter."""

import contextlib
import datetime as dt
import io
import threading
from typing import TYPE_CHECKING, Any, cast
from uuid import UUID, uuid4

import pytest

from sqlspec.adapters.pg8000 import Pg8000Config, Pg8000ConnectionParams
from sqlspec.exceptions import ConnectionTimeoutError, UniqueViolationError

if TYPE_CHECKING:
    import pyarrow as pa

    from sqlspec.adapters.pg8000 import Pg8000Driver

pytestmark = [pytest.mark.postgres, pytest.mark.pg8000, pytest.mark.integration]


def _unique_table(prefix: str) -> str:
    return f"pg8000_{prefix}_{uuid4().hex[:8]}"


def _drop_table(session: "Pg8000Driver", table: str) -> None:
    with contextlib.suppress(Exception):
        session.rollback()
    with contextlib.suppress(Exception):
        session.execute(f"DROP TABLE IF EXISTS {table}")
        session.commit()


def test_pool_lifecycle_and_double_close_safety(pg8000_connection_config: Pg8000ConnectionParams) -> None:
    """Pool provides connections and sessions cleanly and tolerates repeated close_pool() calls."""
    config = Pg8000Config(connection_config=dict(pg8000_connection_config))
    try:
        with config.provide_connection() as conn, contextlib.closing(conn.cursor()) as cursor:
            cursor.execute("SELECT 1")
            row = cursor.fetchone()
            assert row is not None
            assert row[0] == 1

        with config.provide_session() as session:
            assert session.select_value("SELECT 1") == 1
    finally:
        config.close_pool()
        config.close_pool()
    assert config.connection_instance is None


def test_pool_bounded_max_size_enforces_acquire_timeout(pg8000_connection_config: Pg8000ConnectionParams) -> None:
    """Bounded max_size rejects concurrent checkouts after acquire_timeout and recovers on release."""
    config = Pg8000Config(connection_config={**pg8000_connection_config, "max_size": 1, "acquire_timeout": 0.05})
    acquired_event = threading.Event()
    release_event = threading.Event()
    holder_errors: list[BaseException] = []
    contender_errors: list[BaseException] = []
    followup_values: list[int] = []

    def hold_slot() -> None:
        try:
            with config.provide_connection():
                acquired_event.set()
                release_event.wait(timeout=5.0)
        except BaseException as exc:
            acquired_event.set()
            holder_errors.append(exc)

    def contend_slot() -> None:
        try:
            with config.provide_connection():
                pass
        except BaseException as exc:
            contender_errors.append(exc)

    def followup_checkout() -> None:
        with config.provide_session() as session:
            followup_values.append(int(session.select_value("SELECT 1")))

    holder = threading.Thread(target=hold_slot)
    contender = threading.Thread(target=contend_slot)
    followup = threading.Thread(target=followup_checkout)
    try:
        holder.start()
        assert acquired_event.wait(timeout=5.0)
        assert not holder_errors

        contender.start()
        contender.join(timeout=5.0)
        assert len(contender_errors) == 1
        assert isinstance(contender_errors[0], ConnectionTimeoutError)

        release_event.set()
        holder.join(timeout=5.0)
        assert not holder_errors

        followup.start()
        followup.join(timeout=5.0)
        assert followup_values == [1]
    finally:
        release_event.set()
        if holder.is_alive():
            holder.join(timeout=5.0)
        config.close_pool()


@pytest.mark.parametrize(
    ("sql", "args", "kwargs", "expected_value"),
    [
        ("SELECT '50%' AS label, 5 % 2 AS remainder, CAST(:value AS INTEGER) AS value", (), {"value": 7}, 7),
        ("SELECT '50%' AS label, 5 % 2 AS remainder, CAST($1 AS INTEGER) AS value", (11,), {}, 11),
        ("SELECT '50%' AS label, 5 % 2 AS remainder, CAST(%s AS INTEGER) AS value", (13,), {}, 13),
        ("SELECT '50%' AS label, 5 %% 2 AS remainder, CAST(%s AS INTEGER) AS value", (17,), {}, 17),
    ],
)
def test_parameter_styles_and_percent_escaping(
    pg8000_session: "Pg8000Driver", sql: str, args: tuple[Any, ...], kwargs: dict[str, Any], expected_value: int
) -> None:
    """Named, positional, and pyformat styles preserve literal percents and modulo operators."""
    row = pg8000_session.select_one(sql, *args, **kwargs)
    assert row == {"label": "50%", "remainder": 1, "value": expected_value}


def test_crud_returning_and_rich_postgres_types(pg8000_session: "Pg8000Driver") -> None:
    """CRUD operations round-trip RETURNING clauses alongside JSONB, UUID, BYTEA, and TIMESTAMPTZ."""
    table = _unique_table("crud")
    external_id = UUID("12345678-1234-5678-1234-567812345678")
    payload = {"nested": {"flag": True}, "tags": ["pg8000", "postgres"]}
    updated_payload = {"nested": {"flag": False}, "count": 2}
    raw_bytes = b"\x00\x01pg8000\xff"
    recorded_at = dt.datetime(2026, 5, 1, 14, 30, 15, tzinfo=dt.UTC)

    try:
        pg8000_session.execute(
            f"""
            CREATE TABLE {table} (
                id SERIAL PRIMARY KEY,
                name TEXT NOT NULL,
                payload JSONB NOT NULL,
                external_id UUID NOT NULL,
                raw_bytes BYTEA NOT NULL,
                recorded_at TIMESTAMPTZ NOT NULL
            )
            """
        )

        inserted = pg8000_session.select_one(
            f"""
            INSERT INTO {table} (name, payload, external_id, raw_bytes, recorded_at)
            VALUES (:name, :payload, :external_id, :raw_bytes, :recorded_at)
            RETURNING id, name, payload, external_id, raw_bytes, recorded_at
            """,
            name="alpha",
            payload=payload,
            external_id=external_id,
            raw_bytes=raw_bytes,
            recorded_at=recorded_at,
        )
        row_id = inserted["id"]
        assert isinstance(row_id, int)
        assert inserted["name"] == "alpha"
        assert inserted["payload"] == payload
        assert inserted["external_id"] == external_id
        assert bytes(inserted["raw_bytes"]) == raw_bytes
        assert isinstance(inserted["recorded_at"], dt.datetime)
        assert inserted["recorded_at"].astimezone(dt.UTC) == recorded_at

        fetched = pg8000_session.select_one(
            f"SELECT id, name, payload, external_id, raw_bytes, recorded_at FROM {table} WHERE id = $1", (row_id,)
        )
        assert fetched["payload"] == payload
        assert fetched["external_id"] == external_id
        assert bytes(fetched["raw_bytes"]) == raw_bytes

        updated = pg8000_session.select_one(
            f"UPDATE {table} SET name = :name, payload = :payload WHERE id = :id RETURNING name, payload",
            name="beta",
            payload=updated_payload,
            id=row_id,
        )
        assert updated == {"name": "beta", "payload": updated_payload}

        deleted = pg8000_session.select_one(f"DELETE FROM {table} WHERE id = $1 RETURNING id", (row_id,))
        assert deleted == {"id": row_id}
        assert pg8000_session.select_value(f"SELECT COUNT(*) FROM {table}") == 0
        pg8000_session.commit()
    finally:
        _drop_table(pg8000_session, table)


@pytest.mark.parametrize(
    ("batch_rows", "expected_affected"), [([("alpha", 10), ("beta", 20), ("gamma", 30)], 3), ([], 0)]
)
def test_execute_many_rowcount_aggregation(
    pg8000_session: "Pg8000Driver", batch_rows: list[tuple[str, int]], expected_affected: int
) -> None:
    """Batch execute_many aggregates affected rowcounts across populated and empty batches."""
    table = _unique_table("many")
    try:
        pg8000_session.execute(
            f"CREATE TABLE {table} (id SERIAL PRIMARY KEY, label TEXT NOT NULL, score INTEGER NOT NULL)"
        )
        result = pg8000_session.execute_many(f"INSERT INTO {table} (label, score) VALUES ($1, $2)", batch_rows)
        pg8000_session.commit()

        assert result.rows_affected == expected_affected
        assert pg8000_session.select_value(f"SELECT COUNT(*) FROM {table}") == expected_affected
    finally:
        _drop_table(pg8000_session, table)


def test_execute_script_multi_statement(pg8000_session: "Pg8000Driver") -> None:
    """Multi-statement execute_script runs sequential DDL and DML statements cleanly."""
    table = _unique_table("script")
    try:
        result = pg8000_session.execute_script(
            f"""
            CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
            INSERT INTO {table} (id, label) VALUES (1, 'one');
            INSERT INTO {table} (id, label) VALUES (2, 'two');
            UPDATE {table} SET label = 'two_updated' WHERE id = 2;
            """
        )
        pg8000_session.commit()

        assert result.total_statements == 4
        assert result.successful_statements == 4
        rows = pg8000_session.select(f"SELECT id, label FROM {table} ORDER BY id")
        assert rows == [{"id": 1, "label": "one"}, {"id": 2, "label": "two_updated"}]
    finally:
        _drop_table(pg8000_session, table)


@pytest.mark.parametrize(("action", "expected_count"), [("commit", 1), ("rollback", 0)])
def test_transaction_commit_and_rollback(pg8000_session: "Pg8000Driver", action: str, expected_count: int) -> None:
    """Explicit transactions persist rows on commit and discard rows on rollback."""
    table = _unique_table("tx")
    try:
        pg8000_session.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        pg8000_session.commit()

        pg8000_session.begin()
        pg8000_session.execute(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", (1, action))
        if action == "commit":
            pg8000_session.commit()
        else:
            pg8000_session.rollback()

        assert pg8000_session.select_value(f"SELECT COUNT(*) FROM {table}") == expected_count
    finally:
        _drop_table(pg8000_session, table)


def test_savepoint_rollback_and_release(pg8000_session: "Pg8000Driver") -> None:
    """Savepoints roll back intermediate writes while preserving surrounding transactional work."""
    table = _unique_table("savepoint")
    try:
        pg8000_session.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        pg8000_session.commit()

        pg8000_session.begin()
        pg8000_session.execute(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", (1, "kept_before"))
        pg8000_session.create_savepoint("sp_mid")
        pg8000_session.execute(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", (2, "reverted_mid"))
        pg8000_session.rollback_to_savepoint("sp_mid")
        pg8000_session.release_savepoint("sp_mid")
        pg8000_session.execute(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", (3, "kept_after"))
        pg8000_session.commit()

        rows = pg8000_session.select(f"SELECT id, label FROM {table} ORDER BY id")
        assert rows == [{"id": 1, "label": "kept_before"}, {"id": 3, "label": "kept_after"}]
    finally:
        _drop_table(pg8000_session, table)


@pytest.mark.parametrize("stream_kind", ["bytes", "string"])
def test_copy_from_stdin_and_to_stdout_streams(pg8000_session: "Pg8000Driver", stream_kind: str) -> None:
    """COPY FROM STDIN and COPY TO STDOUT round-trip CSV rows via BytesIO and StringIO streams."""
    table = _unique_table("copy")
    csv_text = "1,alpha\n2,beta\n"
    stream: io.BytesIO | io.StringIO = (
        io.BytesIO(csv_text.encode("utf-8")) if stream_kind == "bytes" else io.StringIO(csv_text)
    )

    try:
        pg8000_session.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        copy_in = pg8000_session.execute(f"COPY {table} (id, label) FROM STDIN WITH (FORMAT CSV)", stream)
        assert copy_in.metadata["copy_operation"] == "FROM_STDIN"
        assert copy_in.rows_affected == 2

        copy_out = pg8000_session.execute(
            f"COPY (SELECT id, label FROM {table} ORDER BY id) TO STDOUT WITH (FORMAT CSV)"
        )
        assert copy_out.metadata["copy_operation"] == "TO_STDOUT"
        assert copy_out.get_data() == [{"copy_output": csv_text}]
        pg8000_session.commit()
    finally:
        _drop_table(pg8000_session, table)


def test_select_stream_chunked_iteration_and_early_exit(pg8000_session: "Pg8000Driver") -> None:
    """Chunked select_stream iterates all rows and keeps the session usable after early exit."""
    table = _unique_table("stream")
    seed_rows = [(idx, f"row-{idx}") for idx in range(1, 6)]
    try:
        pg8000_session.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        pg8000_session.execute_many(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", seed_rows)
        pg8000_session.commit()

        with pg8000_session.select_stream(f"SELECT id, label FROM {table} ORDER BY id", chunk_size=2) as stream:
            streamed = list(stream)
        assert streamed == [{"id": idx, "label": f"row-{idx}"} for idx in range(1, 6)]

        with pg8000_session.select_stream(f"SELECT id, label FROM {table} ORDER BY id", chunk_size=2) as stream:
            first_row = next(iter(stream))
        assert first_row == {"id": 1, "label": "row-1"}
        assert pg8000_session.select_value(f"SELECT COUNT(*) FROM {table}") == 5
    finally:
        _drop_table(pg8000_session, table)


def test_select_to_arrow_populated_and_empty_oid_schema(pg8000_session: "Pg8000Driver") -> None:
    """Arrow export returns typed tables for populated queries and preserves OID schemas on empty results."""
    pa_module = pytest.importorskip("pyarrow")
    table = _unique_table("arrow")
    recorded_at = dt.datetime(2026, 6, 15, 8, 45, 0, tzinfo=dt.UTC)
    try:
        pg8000_session.execute(
            f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL, recorded_at TIMESTAMPTZ NOT NULL)"
        )
        pg8000_session.execute_many(
            f"INSERT INTO {table} (id, label, recorded_at) VALUES ($1, $2, $3)",
            [(1, "alpha", recorded_at), (2, "beta", recorded_at)],
        )
        pg8000_session.commit()

        populated_result = pg8000_session.select_to_arrow(f"SELECT id, label, recorded_at FROM {table} ORDER BY id")
        populated_table = cast("pa.Table", populated_result.data)
        assert isinstance(populated_table, pa_module.Table)
        assert populated_table.num_rows == 2
        assert populated_table.column("id").to_pylist() == [1, 2]
        assert populated_table.column("label").to_pylist() == ["alpha", "beta"]

        empty_result = pg8000_session.select_to_arrow(f"SELECT id, label, recorded_at FROM {table} WHERE 1 = 0")
        empty_table = cast("pa.Table", empty_result.data)
        assert isinstance(empty_table, pa_module.Table)
        assert empty_table.num_rows == 0
        expected_fields: list[tuple[str, Any]] = [
            ("id", pa_module.int32()),
            ("label", pa_module.string()),
            ("recorded_at", pa_module.timestamp("us", tz="UTC")),
        ]
        assert empty_table.schema == pa_module.schema(expected_fields)
    finally:
        _drop_table(pg8000_session, table)


def test_data_dictionary_reflection(pg8000_session: "Pg8000Driver") -> None:
    """Data dictionary reflects PostgreSQL server version, tables, and column metadata."""
    table = _unique_table("catalog")
    try:
        version = pg8000_session.data_dictionary.get_version(pg8000_session)
        assert version is not None
        assert version.major >= 12

        pg8000_session.execute(
            f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL, amount NUMERIC(10, 2))"
        )
        pg8000_session.commit()

        tables = pg8000_session.data_dictionary.get_tables(pg8000_session)
        assert table in {entry["table_name"] for entry in tables}

        columns = pg8000_session.data_dictionary.get_columns(pg8000_session, table)
        assert [column["column_name"] for column in columns] == ["id", "label", "amount"]
    finally:
        _drop_table(pg8000_session, table)


def test_unique_violation_sqlstate_mapping(pg8000_session: "Pg8000Driver") -> None:
    """Duplicate primary key insertion (SQLSTATE 23505) maps to UniqueViolationError and recovers after rollback."""
    table = _unique_table("unique")
    try:
        pg8000_session.execute(f"CREATE TABLE {table} (id INTEGER PRIMARY KEY, label TEXT NOT NULL)")
        pg8000_session.execute(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", (1, "first"))
        pg8000_session.commit()

        with pytest.raises(UniqueViolationError):
            pg8000_session.execute(f"INSERT INTO {table} (id, label) VALUES ($1, $2)", (1, "duplicate"))

        pg8000_session.rollback()
        assert pg8000_session.select_value("SELECT 1") == 1
    finally:
        _drop_table(pg8000_session, table)
