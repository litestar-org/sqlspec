"""PGO training workload for sqlspec.

Exercises hot paths to generate compiler profile data for Profile-Guided Optimization.
This script runs against compiled modules and should not be packaged with the library.

Run as: python tools/scripts/pgo_training.py

Pass ``--strict`` when the environment is expected to provide every optional SDK the workloads use,
so that a skipped workload fails the run.
"""

import argparse
import sys
import tempfile
import time
from dataclasses import dataclass
from datetime import UTC
from pathlib import Path
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from collections.abc import Sequence

__all__ = ("main",)

_OPTIONAL_SDK_MODULES: frozenset[str] = frozenset({
    "adbc_driver_manager",
    "adbc_driver_sqlite",
    "aiosqlite",
    "duckdb",
    "librt",
    "msgspec",
    "pyarrow",
})


def main(argv: "Sequence[str] | None" = None) -> None:
    """Run all PGO training workloads.

    A workload whose optional SDK is not installed is skipped, or fails the run with ``--strict``.
    Every other import failure propagates.

    Args:
        argv: Command-line arguments, defaulting to ``sys.argv[1:]``.

    Raises:
        RuntimeError: If ``--strict`` is set and a workload's optional SDK is not installed.
    """
    parser = argparse.ArgumentParser(description="Run the PGO training workloads.")
    parser.add_argument(
        "--strict", action="store_true", help="Fail instead of skipping a workload whose optional SDK is not installed."
    )
    args = parser.parse_args(argv)
    start = time.perf_counter()

    workloads = [
        ("text_transforms", _train_text_transforms),
        ("schema_transforms", _train_schema_transforms),
        ("type_dispatch", _train_type_dispatch),
        ("query_cache", _train_query_cache),
        ("hashable_keys", _train_hashable_keys),
        ("serialization", _train_serialization),
        ("msgspec_serialization", _train_msgspec_serialization),
        ("filters_and_results", _train_filters_and_results),
        ("param_fingerprinting", _train_parameter_fingerprinting),
        ("param_parsing", _train_parameter_parsing),
        ("builder_and_where", _train_builder_and_where),
        ("sqlite_sync", _train_sqlite_sync),
        ("duckdb_sync", _train_duckdb_sync),
        ("aiosqlite_async", _train_aiosqlite_async),
        ("routing_and_loader", _train_routing_and_loader),
        ("splitters_hashing_storage_schemas", _train_splitters_hashing_storage_and_schemas),
        ("concurrency_wire_storage_and_extensions", _train_concurrency_wire_storage_and_extensions),
        ("adbc_sqlite", _train_adbc_sqlite),
        ("librt_probe", _train_librt_probe),
    ]

    for name, fn in workloads:
        t0 = time.perf_counter()
        try:
            fn()
        except ImportError as exc:
            missing = _missing_optional_sdk(exc)
            if missing is None:
                raise
            if args.strict:
                msg = f"workload {name} requires {missing}, which is not installed"
                raise RuntimeError(msg) from exc
            print(f"  {name}: skipped ({missing} not installed)")  # noqa: T201
            continue
        elapsed = time.perf_counter() - t0
        print(f"  {name}: {elapsed:.2f}s")  # noqa: T201

    total = time.perf_counter() - start
    print(f"PGO training complete in {total:.2f}s")  # noqa: T201


@dataclass(slots=True)
class _TrainingRow:
    """Dataclass row schema for exercising schema-mapped reads during PGO training."""

    id: int
    value: str


def _train_text_transforms() -> None:
    """Exercise text transformation hot paths."""
    from sqlspec.utils.text import camelize, kebabize, pascalize, slugify, snake_case

    inputs = [
        "hello_world",
        "foo_bar_baz",
        "some_long_name",
        "a_b",
        "test_input_string",
        "already_camel",
        "UPPER_CASE",
        "x",
        "multi_word_column_name_here",
    ]
    for _ in range(25000):
        for value in inputs:
            camelize(value)
            snake_case(value)
            pascalize(value)
            kebabize(value)
            slugify(value)


def _train_schema_transforms() -> None:
    """Exercise schema and dict-key transforms."""
    from sqlspec.utils.schema import transform_dict_keys
    from sqlspec.utils.text import camelize

    small = {f"key_{i}": i for i in range(5)}
    medium = {f"key_{i}": i for i in range(20)}
    large = {f"key_{i}": i for i in range(100)}
    for _ in range(15000):
        transform_dict_keys(small, camelize)
        transform_dict_keys(medium, camelize)
        transform_dict_keys(large, camelize)


def _train_type_dispatch() -> None:
    """Exercise TypeDispatcher hot paths — O(1) type lookups with MRO caching."""
    from decimal import Decimal

    from sqlspec.utils.dispatch import TypeDispatcher

    dispatcher: TypeDispatcher[str] = TypeDispatcher()
    dispatcher.register_all((
        (int, "integer"),
        (float, "float"),
        (str, "string"),
        (bool, "boolean"),
        (bytes, "bytes"),
        (Decimal, "decimal"),
        (list, "list"),
        (dict, "dict"),
        (tuple, "tuple"),
        (type(None), "null"),
    ))

    objects: list[object] = [42, 3.14, "hello", True, b"data", Decimal("1.5"), [1], {"k": 1}, (1,), None]
    for _ in range(50000):
        for obj in objects:
            dispatcher.get(obj)


def _train_query_cache() -> None:
    """Exercise QueryCache, NamespacedCache, and LRUCache hits, misses, and evictions."""
    from sqlspec.core.cache import CacheConfig, CachedQuery, CacheKey, LRUCache, NamespacedCache, QueryCache
    from sqlspec.core.compiler import OperationProfile
    from sqlspec.core.parameters._types import ParameterInfo, ParameterProfile, ParameterStyle
    from sqlspec.core.statement import ProcessedState

    cache = QueryCache(max_size=64)
    lru_cache = LRUCache(max_size=64, ttl_seconds=None, namespace="pgo")
    namespaced = NamespacedCache(config=CacheConfig(sql_cache_size=64, optimized_cache_size=64), ttl_seconds=None)

    parameter_profile = ParameterProfile((
        ParameterInfo(name=None, style=ParameterStyle.QMARK, position=1, ordinal=1, placeholder_text="?"),
    ))
    operation_profile = OperationProfile(returns_rows=True, modifies_rows=False)

    dummy_entries: list[tuple[str, CachedQuery]] = []
    lru_keys: list[CacheKey] = []
    for i in range(100):
        compiled_sql = f"SELECT * FROM t{i} WHERE id = ?"
        processed_state = ProcessedState(
            compiled_sql=compiled_sql,
            execution_parameters=(),
            parsed_expression=None,
            operation_type="SELECT",
            input_named_parameters=(),
            applied_wrap_types=False,
            filter_hash=0,
            parameter_fingerprint=None,
            parameter_casts={},
            validation_errors=[],
            parameter_profile=parameter_profile,
            operation_profile=operation_profile,
            is_many=False,
        )
        entry = CachedQuery(
            compiled_sql=compiled_sql,
            parameter_profile=parameter_profile,
            input_named_parameters=(),
            applied_wrap_types=False,
            parameter_casts={},
            operation_type="SELECT",
            operation_profile=operation_profile,
            param_count=parameter_profile.total_count,
            processed_state=processed_state,
        )
        dummy_entries.append((compiled_sql, entry))
        lru_keys.append(CacheKey(("pgo", compiled_sql)))

    for _ in range(2000):
        for sql, entry in dummy_entries:
            cache.set(sql, entry)
        for sql, _ in dummy_entries[-64:]:
            cache.get(sql)
        for sql, _ in dummy_entries[:36]:
            cache.get(sql)
        cache.clear()

    for _ in range(500):
        for cache_key, (_, entry) in zip(lru_keys, dummy_entries, strict=True):
            lru_cache.put(cache_key, entry)
        for cache_key in lru_keys[-64:]:
            lru_cache.get(cache_key)
        for cache_key in lru_keys[:36]:
            lru_cache.get(cache_key)
        lru_cache.clear()

    for _ in range(300):
        for sql, entry in dummy_entries:
            namespaced.put_statement(sql, entry, dialect="postgres")
            namespaced.put_optimized(sql, entry, dialect="postgres")
        for sql, _ in dummy_entries[-64:]:
            namespaced.get_statement(sql, dialect="postgres")
            namespaced.get_optimized(sql, dialect="postgres")
        for sql, _ in dummy_entries[:36]:
            namespaced.get_statement(sql, dialect="postgres")
            namespaced.get_optimized(sql, dialect="postgres")
        namespaced.clear()


def _train_hashable_keys() -> None:
    """Exercise _compile_cache_key — cache-key generation for compiled statements."""
    from sqlspec import SQLSpec
    from sqlspec.adapters.sqlite.config import SqliteConfig
    from sqlspec.core.statement import SQL

    spec = SQLSpec()
    config = SqliteConfig(connection_config={"database": ":memory:"})
    with spec.provide_session(config) as session:
        statements = (
            SQL("SELECT * FROM t WHERE id = ?", (1,), statement_config=session.statement_config),
            SQL("SELECT * FROM t WHERE name = :name", {"name": "test"}, statement_config=session.statement_config),
            SQL("SELECT * FROM t WHERE id IN (?, ?, ?)", (1, 2, 3), statement_config=session.statement_config),
            SQL("SELECT * FROM t", statement_config=session.statement_config),
        )
        for _ in range(20000):
            for stmt in statements:
                session._compile_cache_key(stmt, session.statement_config, False)


def _train_serialization() -> None:
    """Exercise JSON encode/decode paths."""
    from datetime import datetime

    from sqlspec.utils.serializers._json import convert_date_to_iso, convert_datetime_to_gmt_iso, from_json, to_json

    small_obj = {"key": "value", "num": 42}
    medium_obj = {f"field_{i}": i * 1.5 for i in range(20)}
    list_obj = [{"id": i, "name": f"item_{i}", "active": i % 2 == 0} for i in range(50)]
    now = datetime.now(tz=UTC)
    today = datetime.now(tz=UTC).date()

    for _ in range(10000):
        s1 = to_json(small_obj)
        from_json(s1)
        s2 = to_json(medium_obj)
        from_json(s2)
        s3 = to_json(list_obj)
        from_json(s3)
        convert_datetime_to_gmt_iso(now)
        convert_date_to_iso(today)


def _train_msgspec_serialization() -> None:
    """Exercise MsgspecSerializer and msgspec.Struct schema conversion hot paths."""
    import msgspec

    from sqlspec.utils.schema import to_schema
    from sqlspec.utils.serializers._json import MsgspecSerializer
    from sqlspec.utils.serializers._schema import serialize_collection

    class _PlainUser(msgspec.Struct):
        id: int
        name: str
        active: bool
        score: float

    class _CamelUser(msgspec.Struct, rename="camel"):
        user_id: int
        display_name: str

    serializer = MsgspecSerializer()
    plain_dicts = [{"id": i, "name": f"u{i}", "active": True, "score": 1.5} for i in range(50)]
    camel_dicts = [{"user_id": i, "display_name": f"u{i}"} for i in range(50)]
    struct_rows = [_PlainUser(id=i, name=f"u{i}", active=True, score=1.5) for i in range(50)]
    small_payload = {"key": "value", "num": 42, "active": True}

    for _ in range(300):
        encoded = serializer.encode(small_payload)
        serializer.decode(encoded)
        serializer.encode(plain_dicts)
        serializer.encode(plain_dicts, as_bytes=True)
        serializer.encode_jsonl(plain_dicts)
        to_schema(plain_dicts, schema_type=_PlainUser)
        to_schema(camel_dicts, schema_type=_CamelUser)
        dumped = serialize_collection(struct_rows)
        serializer.encode_jsonl(dumped)


def _train_filters_and_results() -> None:
    """Exercise SQLResult materialization, statement filters, DML/MERGE builders, and cursor codecs."""
    from sqlspec.builder import Update
    from sqlspec.builder._merge import Merge
    from sqlspec.core._cursor import decode_cursor, encode_cursor, order_fingerprint
    from sqlspec.core.filters import BooleanFilter, InCollectionFilter, LimitOffsetFilter, OrderByFilter, SearchFilter
    from sqlspec.core.result import SQLResult
    from sqlspec.core.statement import SQL

    columns = ["id", "value"]
    dict_rows = [{"id": i, "value": f"value_{i}"} for i in range(50)]
    tuple_rows = [(i, f"value_{i}") for i in range(50)]
    single_dict_row = [{"id": 1, "value": "value_1"}]
    single_tuple_row = [(1, "value_1")]
    base_stmt = SQL("SELECT id, value FROM test")

    for _ in range(500):
        dict_result = SQLResult(statement=base_stmt, data=dict_rows, column_names=columns, row_format="dict")
        dict_result.get_first()
        dict_result.get_first(schema_type=_TrainingRow)
        dict_result.get_data()
        dict_result.get_data(schema_type=_TrainingRow)
        dict_result.all()

        tuple_result = SQLResult(statement=base_stmt, data=tuple_rows, column_names=columns, row_format="tuple")
        tuple_result.get_first()
        tuple_result.get_first(schema_type=_TrainingRow)
        tuple_result.get_data()
        tuple_result.get_data(schema_type=_TrainingRow)
        tuple_result.all()

        scalar_dict = SQLResult(statement=base_stmt, data=single_dict_row, column_names=columns, row_format="dict")
        scalar_dict.scalar()

        scalar_tuple = SQLResult(statement=base_stmt, data=single_tuple_row, column_names=columns, row_format="tuple")
        scalar_tuple.scalar()

    filters = (
        InCollectionFilter("id", [1, 2, 3, 4, 5]),
        BooleanFilter("active", True),
        SearchFilter("value", "alice", ignore_case=True),
        OrderByFilter("id", sort_order="desc", nulls="last"),
        LimitOffsetFilter(limit=25, offset=50),
    )
    for _ in range(400):
        SQL("SELECT id, value, active FROM users", *filters).compile()

    update_builder = Update().table("users").set(name="Bob", active=False).where("id = :id", id=1)
    merge_builder = (
        Merge()
        .into("target_table")
        .using("source_table", alias="s")
        .on("target_table.id = s.id")
        .when_matched_then_update(name="s.name", updated_at="NOW()")
        .when_not_matched_then_insert(columns=["id", "name"], values=["s.id", "s.name"])
    )
    for _ in range(300):
        update_builder.to_statement()
        merge_builder.to_statement()

    fingerprint = order_fingerprint((("id", "asc", None), ("value", "desc", "last")))
    cursor_values: tuple[object, ...] = (42, "alice")
    cursor_secret = b"pgo-training-cursor-secret"
    for _ in range(1000):
        unsigned_token = encode_cursor(cursor_values, fingerprint)
        decode_cursor(unsigned_token, fingerprint, len(cursor_values))
        signed_token = encode_cursor(cursor_values, fingerprint, secret=cursor_secret, ttl=60.0)
        decode_cursor(signed_token, fingerprint, len(cursor_values), secret=cursor_secret, ttl=60.0)
        encrypted_token = encode_cursor(
            cursor_values, fingerprint, backward=True, secret=cursor_secret, ttl=60.0, encrypted=True
        )
        decode_cursor(encrypted_token, fingerprint, len(cursor_values), secret=cursor_secret, ttl=60.0, encrypted=True)


def _train_parameter_fingerprinting() -> None:
    """Exercise structural and value fingerprinting — used for query cache keying."""
    from sqlspec.core.parameters import structural_fingerprint, value_fingerprint

    dict_params = {"name": "test", "id": 42, "active": True}
    tuple_params = ("test", 42, True)
    list_params = [("a", 1), ("b", 2), ("c", 3)]

    for _ in range(15000):
        structural_fingerprint(dict_params)
        structural_fingerprint(tuple_params)
        structural_fingerprint(list_params, is_many=True)
        value_fingerprint(dict_params)
        value_fingerprint(tuple_params)


def _train_sqlite_sync() -> None:
    """Exercise sync driver paths via file-backed SQLite."""
    from sqlspec import SQLSpec, StatementStack, sql
    from sqlspec.adapters.sqlite.config import SqliteConfig

    create_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT);"
    insert_sql = "INSERT INTO test (id, value) VALUES (?, ?);"
    upsert_many_sql = "INSERT OR REPLACE INTO test (id, value) VALUES (?, ?);"
    select_all = "SELECT id, value FROM test;"
    select_page = "SELECT id, value FROM test ORDER BY id LIMIT 50;"
    select_by = "SELECT id, value FROM test WHERE id = ?;"
    select_value_sql = "SELECT value FROM test WHERE id = ?;"
    select_named = "SELECT id, value FROM test WHERE id = :id AND value = :val;"

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        tmp_name = tmp.name

    try:
        spec = SQLSpec()
        config = SqliteConfig(connection_config={"database": tmp_name})
        with spec.provide_session(config) as session:
            session.execute(create_sql)

            data = [(i, f"value_{i}") for i in range(2000)]
            session.execute_many(insert_sql, data)
            warm_batch = [(i, f"value_{i}") for i in range(50)]
            for _ in range(100):
                session.execute_many(upsert_many_sql, warm_batch)
            session.select(select_all)
            session.select(select_page, schema_type=_TrainingRow)
            session.execute_script("CREATE INDEX IF NOT EXISTS idx_test_value ON test (value);")

            for i in range(2000):
                session.select(select_page)
                session.select(select_by, i % 100, schema_type=_TrainingRow)
                session.select_one(select_by, (i % 100,))
                session.select_one(select_by, (i % 100,), schema_type=_TrainingRow)
                session.select_one(sql.select("id", "value").from_("test").where_eq("id", i % 100))
                session.select_value(select_value_sql, (i % 100,))
                session.select_value_or_none(select_value_sql, (i % 100,))
                session.select_with_total(select_page)
                session.fetch_one_or_none(select_by, i % 100)
                session.execute(select_by, i % 100).scalar()
                session.execute(select_named, {"id": i % 100, "val": f"value_{i % 100}"}).all()

            stack = (
                StatementStack()
                .push_execute(select_by, (1,))
                .push_execute(select_value_sql, (2,))
                .push_execute(select_named, {"id": 3, "val": "value_3"})
            )
            for _ in range(500):
                session.execute_stack(stack)

            for i in range(300):
                with spec.provide_session(config) as pooled_session:
                    pooled_session.select_one(select_by, i % 100)

        config.close_pool()
    finally:
        Path(tmp_name).unlink(missing_ok=True)


def _train_duckdb_sync() -> None:
    """Exercise sync driver via in-memory DuckDB."""
    from sqlspec import SQLSpec, sql
    from sqlspec.adapters.duckdb.config import DuckDBConfig

    create_sql = "CREATE TABLE test (id INTEGER, value TEXT);"
    insert_sql = "INSERT INTO test (id, value) VALUES (?, ?);"
    select_all = "SELECT * FROM test;"
    select_by = "SELECT * FROM test WHERE id = ?;"

    spec = SQLSpec()
    config = DuckDBConfig()
    with spec.provide_session(config) as session:
        session.execute(create_sql)
        data = [(i, f"value_{i}") for i in range(2000)]
        session.execute_many(insert_sql, data)
        session.fetch(select_all)
        for i in range(5000):
            session.fetch_one_or_none(select_by, (i % 100,))
        for i in range(1000):
            session.select_one(select_by, (i % 100,), schema_type=_TrainingRow)
            session.select_one(sql.select("id", "value").from_("test").where_eq("id", i % 100))
            session.select_value("SELECT value FROM test WHERE id = ?", i % 100)
    config.close_pool()


def _train_aiosqlite_async() -> None:
    """Exercise async driver paths via file-backed aiosqlite."""
    import asyncio

    async def _run() -> None:
        from sqlspec import SQLSpec, StatementStack, sql
        from sqlspec.adapters.aiosqlite.config import AiosqliteConfig

        create_sql = "CREATE TABLE test (id INTEGER PRIMARY KEY, value TEXT);"
        insert_sql = "INSERT INTO test (id, value) VALUES (?, ?);"
        upsert_many_sql = "INSERT OR REPLACE INTO test (id, value) VALUES (?, ?);"
        select_all = "SELECT id, value FROM test;"
        select_page = "SELECT id, value FROM test ORDER BY id LIMIT 50;"
        select_by = "SELECT id, value FROM test WHERE id = ?;"
        select_value_sql = "SELECT value FROM test WHERE id = ?;"
        select_named = "SELECT id, value FROM test WHERE id = :id AND value = :val;"

        with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
            tmp_name = tmp.name

        try:
            spec = SQLSpec()
            config = AiosqliteConfig(connection_config={"database": tmp_name})
            async with spec.provide_session(config) as session:
                await session.execute(create_sql)
                data = [(i, f"value_{i}") for i in range(1000)]
                await session.execute_many(insert_sql, data)
                warm_batch = [(i, f"value_{i}") for i in range(50)]
                for _ in range(50):
                    await session.execute_many(upsert_many_sql, warm_batch)
                await session.select(select_all)
                await session.execute_script("CREATE INDEX IF NOT EXISTS idx_async_value ON test (value);")
                for i in range(1000):
                    await session.select(select_page)
                    await session.select(select_by, i % 100, schema_type=_TrainingRow)
                    await session.select_one(select_by, (i % 100,))
                    await session.select_one(select_by, (i % 100,), schema_type=_TrainingRow)
                    await session.select_one(sql.select("id", "value").from_("test").where_eq("id", i % 100))
                    await session.select_value(select_value_sql, (i % 100,))
                    await session.select_value_or_none(select_value_sql, (i % 100,))
                    await session.select_with_total(select_page)
                    await session.fetch_one_or_none(select_by, i % 100)
                    await session.execute(select_named, {"id": i % 100, "val": f"value_{i % 100}"})
                stack = (
                    StatementStack()
                    .push_execute(select_by, (1,))
                    .push_execute(select_value_sql, (2,))
                    .push_execute(select_named, {"id": 3, "val": "value_3"})
                )
                for _ in range(300):
                    await session.execute_stack(stack)
            for i in range(200):
                async with spec.provide_session(config) as session:
                    _ = await session.select_value(select_value_sql, i % 100)
            await config.close_pool()
        finally:
            await asyncio.to_thread(Path(tmp_name).unlink, missing_ok=True)

    asyncio.run(_run())


def _train_routing_and_loader() -> None:
    """Exercise routing sessions, HMAC routing hints, file loader, and numeric Postgres compilation."""
    import asyncio
    import sqlite3

    from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
    from sqlspec.adapters.sqlite.config import SqliteConfig
    from sqlspec.core.parameters import ParameterStyle, ParameterStyleConfig
    from sqlspec.core.statement import SQL, StatementConfig
    from sqlspec.driver import AsyncRoutingSession, SyncRoutingSession
    from sqlspec.loader import SQLFileLoader
    from sqlspec.utils.routing import (
        RoutingContext,
        RoutingContextPayload,
        apply_request_routing_hints,
        sign_primary_pin,
    )

    pg_config = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.NUMERIC,
            supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON, ParameterStyle.QMARK},
            default_execution_parameter_style=ParameterStyle.NUMERIC,
            supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        ),
    )
    for i in range(5000):
        SQL(
            "SELECT id, value FROM test WHERE id = :id AND value = :val",
            {"id": i, "val": "item"},
            statement_config=pg_config,
        ).compile()

    with tempfile.TemporaryDirectory() as tmp_dir:
        base = Path(tmp_dir)
        sql_file = base / "queries.sql"
        sql_file.write_text(
            "-- name: by_id\n-- slot: table\nSELECT id, value FROM /* slot: table */ WHERE id = :id;\n",
            encoding="utf-8",
        )
        loader = SQLFileLoader()
        loader.add_fragment("common_cols", "id, value")
        loader.add_named_sql("by_frag", "SELECT /* include: common_cols */ FROM test WHERE id = :id")
        loader.load_sql(sql_file)
        for _ in range(1000):
            loader.get_sql("by_id", table="test").compile()
            loader.get_sql("by_frag").compile()

        secret = b"pgo-training-secret-key"
        causal_val = "lsn-1"
        token = sign_primary_pin(secret, ttl_seconds=60.0, bind_key="default", causal_token=causal_val)
        base_payload = RoutingContextPayload()
        for _ in range(1000):
            apply_request_routing_hints(
                base_payload,
                bind_key="default",
                routing_header_value="replica",
                cookie_header=f"sqlspec_pin={token}",
                primary_pin_cookie="sqlspec_pin",
                primary_pin_secret=secret,
            )

        primary_db = str(base / "primary.db")
        replica_db = str(base / "replica.db")
        for db_path, origin in ((primary_db, "primary"), (replica_db, "replica")):
            with sqlite3.connect(db_path) as conn:
                conn.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY, origin TEXT)")
                conn.executemany("INSERT INTO notes VALUES (?, ?)", [(i, origin) for i in range(10)])
                conn.commit()

        sync_cfg = SqliteConfig(connection_config={"database": primary_db}, replicas=[{"database": replica_db}])
        try:
            with SyncRoutingSession(sync_cfg) as rs:
                for i in range(500):
                    rs.select("SELECT id, origin FROM notes WHERE id < ?", (5,))
                    rs.select_one("SELECT id, origin FROM notes WHERE id = ?", (i % 10,))
                    rs.select_one_or_none("SELECT id, origin FROM notes WHERE id = ?", (i % 10,))
                    rs.select_value("SELECT origin FROM notes WHERE id = ?", (i % 10,))
                    rs.fetch("SELECT id, origin FROM notes WHERE id < ?", (5,))
                    rs.fetch_one("SELECT id, origin FROM notes WHERE id = ?", (i % 10,))
                with RoutingContext.primary(), rs.transaction():
                    rs.execute("UPDATE notes SET origin = ? WHERE id = ?", ("updated", 1))
                with RoutingContext.replica():
                    rs.select_value("SELECT origin FROM notes WHERE id = ?", (2,))
                with RoutingContext.auto():
                    rs.select_value("SELECT origin FROM notes WHERE id = ?", (3,))
        finally:
            sync_cfg.close_pool()

        async def _run_async_routing() -> None:
            async_cfg = AiosqliteConfig(connection_config={"database": primary_db}, replicas=[{"database": replica_db}])
            try:
                async with AsyncRoutingSession(async_cfg) as rs:
                    for i in range(300):
                        await rs.select("SELECT id, origin FROM notes WHERE id < ?", (5,))
                        await rs.select_one("SELECT id, origin FROM notes WHERE id = ?", (i % 10,))
                        await rs.select_one_or_none("SELECT id, origin FROM notes WHERE id = ?", (i % 10,))
                        await rs.select_value("SELECT origin FROM notes WHERE id = ?", (i % 10,))
                        await rs.fetch("SELECT id, origin FROM notes WHERE id < ?", (5,))
                        await rs.fetch_one("SELECT id, origin FROM notes WHERE id = ?", (i % 10,))
                    with RoutingContext.primary():
                        async with rs.transaction():
                            await rs.execute("UPDATE notes SET origin = ? WHERE id = ?", ("async-upd", 1))
            finally:
                await async_cfg.close_pool()

        asyncio.run(_run_async_routing())


def _train_builder_and_where() -> None:
    """Exercise SQL builder construction, WHERE clauses, and compilation."""
    from sqlspec.builder import Delete, Insert, Select, Update
    from sqlspec.builder._merge import Merge

    for _ in range(1000):
        q = Select("id", "name", "email").from_("users").where("id = :id", id=42).where("active = :active", active=True)
        q.build()

        q = (
            Select("*")
            .from_("orders")
            .where("status = :status", status="pending")
            .where("total > :total", total=99.99)
            .order_by("created_at")
            .limit(10)
        )
        q.build()

        q = (
            Select("u.id", "u.name", "o.total")
            .from_("users", alias="u")
            .join("orders", alias="o", on="u.id = o.user_id")
            .where("u.active = :active", active=True)
            .order_by("o.total", desc=True)
            .limit(25)
            .offset(50)
        )
        q.build()

        q = Select("category", "COUNT(*) as cnt").from_("products").group_by("category").having("COUNT(*) > 5")
        q.build()

    for idx in range(1000):
        Insert().into("users").columns("name", "email", "active").values(
            f"user_{idx}", f"u{idx}@test.com", True
        ).build()

    for _ in range(1000):
        Update().table("users").set(name="Bob", active=False).where("id = :id", id=1).build()

    for _ in range(1000):
        Delete().from_("sessions").where("expired = :expired", expired=True).build()

    for _ in range(500):
        (
            Merge()
            .into("target_table")
            .using("source_table", alias="s")
            .on("target_table.id = s.id")
            .when_matched_then_update(name="s.name", updated_at="NOW()")
            .when_not_matched_then_insert(columns=["id", "name"], values=["s.id", "s.name"])
        ).build()


def _train_adbc_sqlite() -> None:
    """Exercise ADBC driver via SQLite backend."""
    import pyarrow as pa

    from sqlspec import SQLSpec
    from sqlspec.adapters.adbc.config import AdbcConfig

    _ = pa.__version__
    spec = SQLSpec()

    with tempfile.NamedTemporaryFile(suffix=".db", delete=False) as tmp:
        tmp_name = tmp.name

    try:
        config = AdbcConfig(connection_config={"uri": f"sqlite://{tmp_name}"})
        with spec.provide_session(config) as session:
            session.execute("CREATE TABLE test (id INTEGER, value TEXT);")
            data = [(i, f"value_{i}") for i in range(1000)]
            session.execute_many("INSERT INTO test (id, value) VALUES (?, ?);", data)
            session.fetch("SELECT * FROM test;")
            for i in range(5000):
                session.fetch_one_or_none("SELECT * FROM test WHERE id = ?;", (i % 100,))
    finally:
        Path(tmp_name).unlink()


def _train_parameter_parsing() -> None:
    """Exercise uncached lexical scanning, style conversion, cached rebinding, coercion, and alignment."""
    from datetime import date, datetime
    from decimal import Decimal

    from sqlspec.core.parameters import (
        ParameterConverter,
        ParameterProcessor,
        ParameterProfile,
        ParameterStyle,
        ParameterStyleConfig,
        ParameterValidator,
        unescape_qmark_operator,
        validate_parameter_alignment,
    )
    from sqlspec.core.parameters._declared import matches_param_type

    uncached_validator = ParameterValidator(cache_max_size=0)
    cached_validator = ParameterValidator(cache_max_size=256)
    converter = ParameterConverter(uncached_validator)
    processor = ParameterProcessor(cache_max_size=256)

    dialect_samples = (
        ("SELECT id, name FROM users WHERE active = TRUE", "postgres"),
        ("SELECT id, name FROM users WHERE id = ? AND tenant = ?", "sqlite"),
        ("SELECT id, name FROM users WHERE id = $1 AND tenant = $2 AND payload ? 'key'", "postgres"),
        (
            (
                "WITH recent AS (SELECT id, org_id FROM orders WHERE status = :status AND created_at >= :since "
                "AND note != 'don''t :skip' /* outer /* nested :skip */ */) "
                "SELECT r.id, u.email::text FROM recent r JOIN users u ON u.id = r.id "
                "WHERE r.org_id = :org AND u.tier = :tier AND u.score >= :min_score LIMIT :limit"
            ),
            "postgres",
        ),
        ("SELECT id FROM items WHERE label = q'[it's :not_a_param]' AND id = :id AND code = :code", "oracle"),
        ("SELECT id, payload:meta:tag FROM events WHERE account = :acct AND id = :id AND flag = ?", "snowflake"),
        ("SELECT id FROM users WHERE tenant_id = @tenant AND status = @status", "mysql"),
        ("SET @running = 1; SELECT @running := @running + 1, id FROM users WHERE status = @status", "mysql"),
        ("SELECT id FROM [dbo].[users] WHERE [tenant] = @tenant AND [name] = @name", "tsql"),
        ("DECLARE @cutoff INT = 10; SELECT id FROM [dbo].[users] WHERE age > @cutoff AND org = @org", "tsql"),
        ("SELECT * FROM docs WHERE data ?? :key AND id = :id", "postgres"),
        ("SELECT * FROM users WHERE id = %(id)s AND email = %(email)s", None),
    )
    for _ in range(1500):
        for sql_text, dialect in dialect_samples:
            uncached_validator.extract_parameters(sql_text, dialect=dialect)
            cached_validator.extract_parameters(sql_text, dialect=dialect)
        unescape_qmark_operator("SELECT * FROM docs WHERE data ?? 'k' AND id = :id", dialect="postgres")
        matches_param_type("str", "value")
        matches_param_type("int", 42)
        matches_param_type("decimal", Decimal("1.5"))

    med_sql = (
        "SELECT id, name FROM orders WHERE org_id = :org AND status = :status "
        "AND region = :region AND owner = :owner AND min_total >= :total AND tag = :tag"
    )
    med_info = uncached_validator.extract_parameters(med_sql, dialect="postgres")
    med_dict = {"org": 1, "status": "open", "region": "us", "owner": "alice", "total": 100, "tag": "vip"}
    many_dicts = [
        {"org": i, "status": "open", "region": "us", "owner": "alice", "total": i * 10, "tag": "vip"}
        for i in range(100)
    ]
    for _ in range(1500):
        converter.convert_placeholder_style(med_sql, med_dict, ParameterStyle.NUMERIC, param_info=med_info)
        converter.convert_placeholder_style(med_sql, med_dict, ParameterStyle.QMARK, param_info=med_info)
        converter.convert_placeholder_style(med_sql, med_dict, ParameterStyle.NAMED_PYFORMAT, param_info=med_info)
        converter.convert_placeholder_style(
            med_sql, med_dict, ParameterStyle.STATIC, dialect="postgres", param_info=med_info
        )
    for _ in range(100):
        converter.convert_placeholder_style(
            med_sql, many_dicts, ParameterStyle.NUMERIC, is_many=True, param_info=med_info
        )
        converter.convert_placeholder_style(
            med_sql, many_dicts, ParameterStyle.QMARK, is_many=True, param_info=med_info
        )

    pg_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON, ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        type_coercion_map={Decimal: float, date: date.isoformat, datetime: datetime.isoformat},
    )
    qmark_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    cold_processor = ParameterProcessor(cache_max_size=0, validator_cache_max_size=0)
    coerced_dict = {
        "org": 1,
        "status": "open",
        "region": "us",
        "owner": "alice",
        "total": Decimal("12.5"),
        "tag": "vip",
    }
    qmark_sql = "SELECT id FROM users WHERE id = ? AND status = ? AND active = ?"
    qmark_params = (1, "open", True)
    for _ in range(800):
        cold_processor.process(med_sql, coerced_dict, pg_cfg, dialect="postgres")
        processor.process(med_sql, coerced_dict, pg_cfg, dialect="postgres")
        processor.process(med_sql, med_dict, pg_cfg, dialect="postgres")
        processor.process(qmark_sql, qmark_params, qmark_cfg, dialect="sqlite")

    med_profile = ParameterProfile(med_info)
    qmark_profile = ParameterProfile(uncached_validator.extract_parameters(qmark_sql, dialect="sqlite"))
    many_tuples = [(i, "open", True) for i in range(100)]
    for _ in range(2000):
        validate_parameter_alignment(med_profile, med_dict)
        validate_parameter_alignment(qmark_profile, qmark_params)
    for _ in range(100):
        validate_parameter_alignment(med_profile, many_dicts, is_many=True)
        validate_parameter_alignment(qmark_profile, many_tuples, is_many=True)


def _train_splitters_hashing_storage_and_schemas() -> None:
    """Exercise dual-mode scanners, AST hashing, DDL/MERGE builders, storage paths, and schema serializers."""
    import sqlglot

    from sqlspec import sql
    from sqlspec.core.hashing import hash_expression, hash_parameters
    from sqlspec.core.splitter import _get_cached_splitter, contains_statement_terminator
    from sqlspec.core.sqlcommenter import generate_comment
    from sqlspec.driver._stream import rows_to_dicts
    from sqlspec.loader import SQLFileLoader
    from sqlspec.storage._paths import glob_to_regex, resolve_storage_path
    from sqlspec.storage._staging_sql import build_stage_merge_sql
    from sqlspec.storage.registry import StorageRegistry
    from sqlspec.utils.module_loader import import_optional, import_optional_attr
    from sqlspec.utils.schema import to_schema
    from sqlspec.utils.serializers._json import to_jsonl
    from sqlspec.utils.serializers._schema import serialize_collection
    from sqlspec.utils.text import slugify, snake_case, split_qualified_identifier

    pydantic_mod = import_optional("pydantic")
    attrs_mod = import_optional("attrs")
    pg8000_collect_rows = import_optional_attr("sqlspec.adapters.pg8000.core", "collect_rows")

    scripts = (
        ("generic", "SELECT 1; -- comment\nSELECT 'a;b' FROM t; /* block */ DELETE FROM t WHERE id = 1;"),
        ("postgres", "CREATE FUNCTION f() RETURNS int AS $$ BEGIN RETURN 1; END; $$ LANGUAGE plpgsql; SELECT f();"),
        ("oracle", "SELECT Q'[a;b]' FROM dual; BEGIN NULL; END;\n/"),
        ("tsql", "SELECT [a;b] FROM [dbo].[t]\nGO\nSELECT 2;"),
        ("mysql", "SELECT 'it\\'s;ok' # hash\nFROM `t`; SELECT 2;"),
        ("snowflake", "BEGIN IF (1 = 1) THEN RETURN 1; END IF; END; SELECT 2;"),
        ("sqlite", "SELECT 1; SELECT 2;"),
    )
    splitters = [(_get_cached_splitter(d, strip_trailing_terminator=False), script) for d, script in scripts]
    for _ in range(400):
        for splitter, script in splitters:
            splitter._do_split(script)
            contains_statement_terminator("SELECT id, name FROM users WHERE active = 1")

    ast_expr = sqlglot.parse_one(
        "SELECT u.id, u.name, COUNT(o.id) FROM users u LEFT JOIN orders o ON u.id = o.user_id "
        "WHERE u.active = :active GROUP BY u.id, u.name ORDER BY u.id DESC NULLS LAST LIMIT 20"
    )
    params = {"active": True, "min_id": 10, "region": "us", "score": 4.5, "tag": None}
    attrs = {"controller": "users", "action": "index", "framework": "litestar", "route": "/users"}
    for _ in range(1000):
        hash_expression(ast_expr)
        hash_parameters(named_parameters=params)
        generate_comment(attrs)

    select_b = sql.select("id", "name").from_("users").where_eq("active", True).limit(10)
    insert_b = sql.insert("users").columns("id", "name").values(1, "alice")
    update_b = sql.update("users").set("name", "bob").where_eq("id", 1)
    ddl_b = (
        sql
        .create_table("events", dialect="postgres")
        .column("id", "BIGINT", primary_key=True)
        .column("user_id", "INTEGER", not_null=True)
        .column("payload", "TEXT")
        .column("created_at", "TIMESTAMP")
    )
    for _ in range(300):
        select_b.to_statement()
        insert_b.to_statement()
        update_b.to_statement()
        ddl_b.to_statement()

    loader_script = (
        "-- fragment: active_filter\nactive = TRUE\n\n"
        "-- name: list_users\n-- dialect: postgres\n-- slot: extra = 1 = 1\n"
        "SELECT id, name FROM users WHERE /* include: active_filter */ AND /* slot: extra */;\n\n"
        "-- name: get-user-by-id\nSELECT id, name FROM users WHERE id = :user_id;\n"
    )
    for _ in range(300):
        SQLFileLoader._parse_statements(loader_script, "pgo_train.sql")

    plain_dicts = [{"id": i, "name": f"u{i}", "active": True, "score": 1.5} for i in range(50)]

    @dataclass(slots=True)
    class _DataclassUser:
        id: int
        name: str
        active: bool
        score: float

    dc_rows = [_DataclassUser(id=i, name=f"u{i}", active=True, score=1.5) for i in range(50)]
    for _ in range(300):
        to_schema(plain_dicts, schema_type=_DataclassUser)
        dumped = serialize_collection(dc_rows)
        to_jsonl(dumped)

    if pydantic_mod is not None:
        create_model = getattr(pydantic_mod, "create_model", None)
        if create_model is not None:
            pydantic_user = create_model(
                "_PydanticUser", id=(int, ...), name=(str, ...), active=(bool, ...), score=(float, ...)
            )
            pydantic_rows = to_schema(plain_dicts, schema_type=pydantic_user)
            for _ in range(100):
                to_schema(plain_dicts, schema_type=pydantic_user)
                serialize_collection(pydantic_rows)

    if attrs_mod is not None:
        make_class = getattr(attrs_mod, "make_class", None)
        field_fn = getattr(attrs_mod, "field", None)
        if make_class is not None and field_fn is not None:
            attrs_user = make_class(
                "_AttrsUser",
                {
                    "id": field_fn(type=int),
                    "name": field_fn(type=str),
                    "active": field_fn(type=bool),
                    "score": field_fn(type=float),
                },
                slots=True,
            )
            attrs_rows = to_schema(plain_dicts, schema_type=attrs_user)
            for _ in range(100):
                to_schema(plain_dicts, schema_type=attrs_user)
                serialize_collection(attrs_rows)

    camel_samples = ("getHTTPResponseCode", "user2FAEnabled", "already_snake_case", "foo-bar.baz@qux")
    for _ in range(1000):
        snake_case.cache_clear()
        for sample in camel_samples:
            snake_case(sample)
        slugify("Hello World Example 2026")
        slugify("get-user-by-id", separator="_")
        split_qualified_identifier("catalog.schema.table_name")
        split_qualified_identifier('"my.schema"."my""table"')

    registry = StorageRegistry()
    with tempfile.TemporaryDirectory() as tmp_dir:
        registry.register_alias("pgo_local", f"file://{tmp_dir}")
        for _ in range(1000):
            registry.get("pgo_local")
            resolve_storage_path("file:///tmp/data/batch_001.jsonl")
            glob_to_regex("warehouse/*/2026/*.parquet")
            build_stage_merge_sql("postgres", "target_tbl", "stage_tbl", ("id", "name", "score"), conflict_keys=("id",))

    desc_5 = (("id",), ("name",), ("active",), ("score",), ("tag",))
    tuple_rows = [(i, "alice", True, 1.5, "ok") for i in range(50)]
    cols_5 = ["id", "name", "active", "score", "tag"]
    for _ in range(500):
        if pg8000_collect_rows is not None:
            pg8000_collect_rows(tuple_rows, desc_5)
        rows_to_dicts(tuple_rows, cols_5)


def _train_concurrency_wire_storage_and_extensions() -> None:
    """Exercise local storage I/O, wire row writers, sqlcommenter context, executors, loop shards, and web helpers."""
    import asyncio
    from types import SimpleNamespace

    import sqlglot

    from sqlspec.core.sqlcommenter import (
        SQLCommenterContext,
        append_comment,
        generate_comment,
        parse_comment,
        strip_sqlcomment,
    )
    from sqlspec.driver._wire import BinaryRowWriter
    from sqlspec.extensions._web_common import has_tenant_strategy
    from sqlspec.storage.backends.local import LocalStore
    from sqlspec.utils.concurrency._pool import (
        AsyncLoopShardedResource,
        SyncLoopShardedResource,
        get_default_async_executor,
        shutdown_default_async_executor,
    )

    with tempfile.TemporaryDirectory() as tmp_dir:
        store = LocalStore(f"file://{tmp_dir}")
        payload = b"pgo-wire-bytes"
        for i in range(100):
            key = f"item_{i % 10}.bin"
            store.write_bytes_sync(key, payload, overwrite=True)
            store.read_bytes_sync(key)
            store.resolve_uri(key)
        store.write_text_sync("note.txt", "pgo", overwrite=True)
        store.read_text_sync("note.txt")

    for use_librt in (True, False):
        for _ in range(500):
            writer = BinaryRowWriter(_use_librt=use_librt)
            writer.write_row_header(3)
            writer.write_field(b"alice")
            writer.write_prefixed_field(b"ok", 1)
            writer.write_null()
            writer.getvalue()

    attrs = {"controller": "orders", "action": "list", "framework": "litestar", "route": "/orders"}
    with SQLCommenterContext.scope(attrs):
        for _ in range(500):
            current = SQLCommenterContext.get() or {}
            generate_comment(current)
            strip_sqlcomment("SELECT id FROM orders /*action='list',controller='orders'*/")
        expr = sqlglot.parse_one("SELECT id FROM orders")
        append_comment(expr, attrs)
        parse_comment(expr)

    tenant_enabled = SimpleNamespace(driver_features={"tenant_strategy": "rls"})
    tenant_disabled = SimpleNamespace(driver_features={"tenant_strategy": False})
    tenant_missing = SimpleNamespace(driver_features=None)
    for _ in range(1000):
        has_tenant_strategy(tenant_enabled)
        has_tenant_strategy(tenant_disabled)
        has_tenant_strategy(tenant_missing)

    async def _exercise_pool_and_shards() -> None:
        sync_shard: SyncLoopShardedResource[object] = SyncLoopShardedResource(object)
        async_shard: AsyncLoopShardedResource[object] = AsyncLoopShardedResource(_async_object_factory)
        for _ in range(500):
            sync_shard.get()
            sync_shard.get_existing()
            _ = len(sync_shard)
            await async_shard.get()
            async_shard.get_existing()
            _ = len(async_shard)
        sync_shard.discard()
        sync_shard.clear()
        await async_shard.discard()
        await async_shard.aclose()

    try:
        for _ in range(1000):
            get_default_async_executor()
        asyncio.run(_exercise_pool_and_shards())
    finally:
        shutdown_default_async_executor(wait=False)


async def _async_object_factory() -> object:
    return object()


def _train_librt_probe() -> None:
    """Verify the optional librt runtime extension is importable during PGO training."""
    import librt

    _ = librt.__name__


def _missing_optional_sdk(exc: ImportError) -> str | None:
    """Return the missing module name when an import failed because an optional SDK is absent.

    Any other import failure, including one raised for a ``sqlspec`` module or by an installed SDK,
    returns ``None``.
    """
    if not isinstance(exc, ModuleNotFoundError) or not exc.name:
        return None
    return exc.name if exc.name.partition(".")[0] in _OPTIONAL_SDK_MODULES else None


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"PGO training failed: {exc}", file=sys.stderr)  # noqa: T201
        sys.exit(1)
