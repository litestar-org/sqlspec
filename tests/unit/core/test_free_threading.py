"""Multi-threaded and free-threading (Py_GIL_DISABLED) stress tests for SQLSpec."""

import concurrent.futures
import datetime as dt
import os
import subprocess
import sys
import sysconfig
import threading
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, TypedDict
from uuid import UUID, uuid4

import pytest
from sqlglot import exp

from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.events.store import SqliteEventQueueStore
from sqlspec.builder import sql
from sqlspec.builder._generation import generator_class_for_dialect
from sqlspec.builder._locking import register_lock_generator
from sqlspec.builder._temporal import create_temporal_table, register_version_generators
from sqlspec.builder._vector_distance import VectorDistance, register_vector_distance_generator
from sqlspec.core._pipeline import StatementPipelineRegistry
from sqlspec.core.cache import CachedQuery, CacheKey, LRUCache, QueryCache
from sqlspec.core.compiler import SQLProcessor
from sqlspec.core.hashing import hash_sql_statement
from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.data_dictionary import get_dialect_config, list_registered_dialects, register_dialect
from sqlspec.dialects.spanner._parsers import register_spanner_property_parsers
from sqlspec.extensions.events import EventMessage, SyncEventChannel
from sqlspec.observability import ObservabilityConfig, ObservabilityRuntime, TelemetryConfig
from sqlspec.observability._spans import SpanManager
from sqlspec.storage.registry import StorageRegistry
from sqlspec.typing import MSGSPEC_INSTALLED, NUMPY_INSTALLED, OPENTELEMETRY_INSTALLED, PROMETHEUS_INSTALLED
from sqlspec.utils import module_loader
from sqlspec.utils.schema import to_schema, try_hydrate_tuple_row, try_hydrate_tuple_rows
from sqlspec.utils.schema._hydration import SchemaConverterRegistry
from sqlspec.utils.schema._numpy import NumpyConverter
from sqlspec.utils.serializers import from_json, get_collection_serializer, schema_dump, to_json

_WORKERS = 8


@dataclass(slots=True)
class _UserRecord:
    id: int
    name: str
    score: float


class _UserDict(TypedDict):
    id: int
    name: str
    score: float


def _run_with_barrier(fn: Any, *, workers: int = _WORKERS) -> list[Any]:
    """Execute ``fn(worker_id)`` across ``workers`` threads synchronized on a barrier."""
    barrier = threading.Barrier(workers)

    def _runner(worker_id: int) -> Any:
        barrier.wait(timeout=10)
        return fn(worker_id)

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_runner, worker_id) for worker_id in range(workers)]
        return [future.result(timeout=30) for future in futures]


def test_concurrent_first_use_sqlglot_transforms_and_parsers_wrap_once() -> None:
    """8-thread cold first-use registers SQLGlot transforms and parsers strictly once."""
    script = """
import concurrent.futures
import threading
import sqlglot
from sqlglot import exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.generator import Generator
from sqlglot.parsers.bigquery import BigQueryParser
from sqlglot.parsers.postgres import PostgresParser

WORKERS = 8
barrier = threading.Barrier(WORKERS)


def worker(worker_id: int) -> tuple[str, str, str, str, str, str]:
    barrier.wait(timeout=10)
    from sqlspec.builder import sql
    from sqlspec.builder._locking import register_lock_generator
    from sqlspec.builder._temporal import create_temporal_table
    from sqlspec.builder._vector_distance import VectorDistance, register_vector_distance_generator
    from sqlspec.data_dictionary import get_dialect_config
    from sqlspec.dialects.postgres import _generators as pg_generators
    from sqlspec.dialects.postgres._operators import register_postgres_extension_operators
    from sqlspec.dialects.spanner._parsers import register_spanner_property_parsers

    register_postgres_extension_operators()
    pg_generators.postgres_extension_dispatch(getattr(Postgres.Generator(dialect=Postgres()), "_dispatch"))
    register_spanner_property_parsers()
    register_lock_generator("postgres")
    register_lock_generator("mysql")
    register_lock_generator(None)

    vec = VectorDistance(
        this=exp.column("embedding"),
        expression=exp.Array(expressions=[exp.Literal.number(1), exp.Literal.number(2)]),
        metric="cosine",
    )
    register_vector_distance_generator("sqlite")
    vec_pg = vec.sql(dialect="postgres")
    plain_op = exp.Operator(this=exp.column("a"), expression=exp.column("b"), operator="&&").sql(dialect="postgres")

    temporal_sql = exp.select("*").from_(create_temporal_table("orders", "2026-01-01T00:00:00Z")).sql(dialect="oracle")
    lock_sql = sql.select("id").from_("users").for_update(skip_locked=True).to_statement().sql
    pgv_sql = sqlglot.parse_one("SELECT a <=> b FROM items", dialect="pgvector").sql(dialect="pgvector")
    spanner_sql = sqlglot.parse_one(
        "CREATE TABLE child (id INT64) PRIMARY KEY (id), INTERLEAVE IN PARENT parent ON DELETE CASCADE",
        dialect="spanner",
    ).sql(dialect="spanner")
    cfg = get_dialect_config("postgres")
    assert cfg.name == "postgres"
    return (vec_pg, plain_op, temporal_sql, lock_sql, pgv_sql, spanner_sql)


with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
    results = [f.result(timeout=30) for f in [pool.submit(worker, i) for i in range(WORKERS)]]

assert len(results) == WORKERS
for vec_pg, plain_op, temporal_sql, lock_sql, pgv_sql, spanner_sql in results:
    assert "<=>" in vec_pg, vec_pg
    assert "&&" in plain_op, plain_op
    assert "AS OF TIMESTAMP" in temporal_sql, temporal_sql
    assert "FOR UPDATE SKIP LOCKED" in lock_sql, lock_sql
    assert "<=>" in pgv_sql, pgv_sql
    assert "INTERLEAVE IN PARENT" in spanner_sql, spanner_sql

from sqlspec.builder import _vector_distance as vd
from sqlspec.dialects.spanner._parsers import register_spanner_property_parsers

assert Generator.TRANSFORMS[exp.Operator] is vd._operator_sql_base
assert vd._BASE_OPERATOR_TRANSFORM is not vd._operator_sql_base
assert vd._POSTGRES_OPERATOR_TRANSFORM is not vd._operator_sql_postgres
assert not getattr(Postgres.Generator.TRANSFORMS[exp.Operator], "__module__", "").startswith("sqlspec.dialects.postgres")
assert Postgres.Generator.TRANSFORMS[exp.Operator] is vd._operator_sql_postgres

bq_before = BigQueryParser.PROPERTY_PARSERS
pg_before = PostgresParser.PROPERTY_PARSERS
with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
    futs = [pool.submit(register_spanner_property_parsers) for _ in range(WORKERS)]
    for f in futs:
        f.result(timeout=15)
assert BigQueryParser.PROPERTY_PARSERS is bq_before
assert PostgresParser.PROPERTY_PARSERS is pg_before
print("ok")
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, timeout=60)
    assert result.returncode == 0, f"stderr:\n{result.stderr}\nstdout:\n{result.stdout}"
    assert "ok" in result.stdout


def test_concurrent_sql_compilation_and_cache_eviction() -> None:
    """8 threads compiling and evicting across QueryCache, LRUCache, and SQLProcessor do not corrupt state."""
    config = StatementConfig(dialect="postgres")
    config.freeze()
    processor = SQLProcessor(config, max_cache_size=24)
    query_cache = QueryCache(max_size=24)
    lru_cache = LRUCache(max_size=24, ttl_seconds=60)

    def worker(worker_id: int) -> int:
        completed = 0
        for idx in range(60):
            key_num = (worker_id * 17 + idx) % 48
            raw_sql = f"SELECT id, name FROM users WHERE id = :id AND tenant = {key_num}"
            stmt = SQL(raw_sql, {"id": idx}, statement_config=config)
            compiled_sql, params = stmt.compile()
            assert f"tenant = {key_num}" in compiled_sql
            assert params is not None

            state = processor.compile_to_state(raw_sql, {"id": idx}, False)
            assert f"tenant = {key_num}" in state.compiled_sql

            digest = hash_sql_statement(stmt)
            assert digest

            cache_key = CacheKey((raw_sql, key_num))
            lru_cache.put(cache_key, state.compiled_sql)
            cached_lru = lru_cache.get(cache_key)
            if cached_lru is not None:
                assert f"tenant = {key_num}" in cached_lru

            cached_entry = CachedQuery(
                compiled_sql=state.compiled_sql,
                parameter_profile=state.parameter_profile,
                input_named_parameters=state.input_named_parameters,
                applied_wrap_types=state.applied_wrap_types,
                parameter_casts=state.parameter_casts,
                operation_type=state.operation_type,
                operation_profile=state.operation_profile,
                param_count=len(state.parameter_profile.parameters),
                processed_state=state,
            )
            query_cache.set(raw_sql, cached_entry)
            cached_query = query_cache.get(raw_sql)
            if cached_query is not None:
                assert f"tenant = {key_num}" in cached_query.compiled_sql
            completed += 1
        return completed

    counts = _run_with_barrier(worker)
    assert counts == [60] * _WORKERS


def test_concurrent_pipeline_registry_eviction_and_reset() -> None:
    """8 threads evicting, resetting, and reconfiguring StatementPipelineRegistry do not corrupt OrderedDict state."""
    registry = StatementPipelineRegistry(max_pipelines=4, cache_size=16, parse_cache_size=32)
    dialects = ("postgres", "sqlite", "mysql", "oracle", "duckdb", "bigquery", "snowflake", "spanner")
    configs = [StatementConfig(dialect=dialect) for dialect in dialects]
    for cfg in configs:
        cfg.freeze()

    def worker(worker_id: int) -> int:
        completed = 0
        for idx in range(40):
            cfg = configs[(worker_id + idx) % len(configs)]
            compiled = registry.compile(cfg, f"SELECT {idx} AS v WHERE id = :id", {"id": worker_id})
            assert str(idx) in compiled.compiled_sql
            processor = registry.resolve_processor(cfg)
            assert processor is not None or registry.metrics() is not None
            if idx % 13 == 0:
                registry.reset()
            elif idx % 17 == 0:
                registry.configure_cache(16, 32, True)
            _ = registry.metrics()
            completed += 1
        return completed

    counts = _run_with_barrier(worker)
    assert counts == [40] * _WORKERS
    assert len(registry._pipelines) <= 4  # pyright: ignore[reportPrivateUsage]


def test_concurrent_sqlglot_dialect_and_generator_resolution() -> None:
    """8 threads resolving dialects and rendering vector, temporal, and locking SQL remain consistent."""
    dialects = ("postgres", "mysql", "oracle", "bigquery", "duckdb", "snowflake", "sqlite", "spanner")

    def worker(worker_id: int) -> int:
        rendered = 0
        for step in range(25):
            dialect = dialects[(worker_id + step) % len(dialects)]
            gen_cls = generator_class_for_dialect(dialect)
            assert gen_cls is not None
            register_lock_generator(dialect)
            register_version_generators()
            register_spanner_property_parsers()
            register_vector_distance_generator(dialect)

            vec_expr = VectorDistance(
                this=exp.column("vec"),
                expression=exp.Array(expressions=[exp.Literal.number(1.0), exp.Literal.number(2.0)]),
                metric="euclidean",
            )
            vec_sql = vec_expr.sql(dialect=dialect)
            assert vec_sql

            temporal_tbl = create_temporal_table("events", "2026-01-01T00:00:00Z")
            temporal_sql = exp.select("id").from_(temporal_tbl).sql(dialect=dialect)
            assert "events" in temporal_sql

            locked = sql.select("id").from_("jobs").for_update(skip_locked=True).to_statement().sql
            assert "FOR UPDATE SKIP LOCKED" in locked
            rendered += 1
        return rendered

    counts = _run_with_barrier(worker)
    assert counts == [25] * _WORKERS


def test_concurrent_schema_hydration_and_numpy_converter() -> None:
    """8 threads hydrating schemas and lazily probing NumpyConverter complete without races."""
    registry = SchemaConverterRegistry()
    converter = NumpyConverter()
    columns = ["id", "name", "score"]

    struct_type: Any = None
    if MSGSPEC_INSTALLED:
        import msgspec

        class _UserStruct(msgspec.Struct):
            id: int
            name: str
            score: float

        struct_type = _UserStruct

    def worker(worker_id: int) -> int:
        hydrated = 0
        for idx in range(50):
            row_dict = {"id": worker_id * 100 + idx, "name": f"user_{worker_id}_{idx}", "score": float(idx) + 0.5}
            row_tuple = (row_dict["id"], row_dict["name"], row_dict["score"])

            dc_item = to_schema(row_dict, schema_type=_UserRecord)
            assert dc_item.id == row_dict["id"]
            assert dc_item.name == row_dict["name"]

            td_item = to_schema(row_dict, schema_type=_UserDict)
            assert td_item["id"] == row_dict["id"]

            tuple_dc = try_hydrate_tuple_row(row_tuple, columns, _UserRecord)
            assert isinstance(tuple_dc, _UserRecord)
            assert tuple_dc.id == row_dict["id"]

            batch = try_hydrate_tuple_rows([row_tuple, row_tuple], columns, _UserRecord)
            assert batch is not None
            assert len(batch) == 2

            if struct_type is not None:
                struct_item = try_hydrate_tuple_row(row_tuple, columns, struct_type)
                assert struct_item.id == row_dict["id"]

            assert registry.get_converter(_UserRecord) is not None
            assert converter.convert_recursive(row_dict) is row_dict
            hydrated += 1
        return hydrated

    counts = _run_with_barrier(worker)
    assert counts == [50] * _WORKERS

    if NUMPY_INSTALLED:
        import numpy as np

        fresh_converter = NumpyConverter()

        def numpy_worker(worker_id: int) -> list[float]:
            arr = np.array([float(worker_id), float(worker_id + 1)])
            payload = {"vec": arr}
            converted = fresh_converter.convert_recursive(payload)
            assert isinstance(converted["vec"], list)
            return converted["vec"]

        converted_vectors = _run_with_barrier(numpy_worker)
        assert converted_vectors == [[float(i), float(i + 1)] for i in range(_WORKERS)]
        assert fresh_converter._ndarray_type is np.ndarray  # pyright: ignore[reportPrivateUsage]


def test_concurrent_serializer_caching_and_schema_dump() -> None:
    """8 threads serializing JSON and dumping schemas concur safely with zero state corruption."""
    fixed_ts = dt.datetime(2026, 12, 19, 12, 0, 0, tzinfo=dt.UTC)
    fixed_id = UUID("12345678-1234-5678-1234-567812345678")

    def worker(worker_id: int) -> int:
        serialized = 0
        for idx in range(50):
            record = _UserRecord(id=worker_id * 100 + idx, name=f"n_{worker_id}_{idx}", score=float(idx))
            dumped = schema_dump(record)
            assert dumped["id"] == record.id

            serializer = get_collection_serializer(_UserRecord)
            assert serializer is not None

            payload = {
                "worker": worker_id,
                "idx": idx,
                "uuid": fixed_id,
                "amount": Decimal("19.95"),
                "created_at": fixed_ts,
                "path": Path(f"/tmp/item_{worker_id}"),
                "record": dumped,
            }
            encoded = to_json(payload)
            decoded = from_json(encoded)
            assert decoded["worker"] == worker_id
            assert decoded["idx"] == idx
            assert decoded["record"]["name"] == record.name
            serialized += 1
        return serialized

    counts = _run_with_barrier(worker)
    assert counts == [50] * _WORKERS


def test_concurrent_storage_registry_alias_resolution(tmp_path: Path) -> None:
    """8 threads resolving and mutating StorageRegistry aliases share canonical instances without races."""
    registry = StorageRegistry()
    shared_dir = tmp_path / "shared"
    shared_dir.mkdir()
    registry.register_alias("shared", str(shared_dir))

    def cold_get_worker(_worker_id: int) -> Any:
        return registry.get("shared")

    cold_instances = _run_with_barrier(cold_get_worker)
    canonical = cold_instances[0]
    assert all(inst is canonical for inst in cold_instances)

    worker_dirs = []
    for worker_id in range(_WORKERS):
        target_dir = tmp_path / f"worker_{worker_id}"
        target_dir.mkdir()
        worker_dirs.append(target_dir)

    def churn_worker(worker_id: int) -> int:
        alias = f"alias_{worker_id}"
        target_uri = str(worker_dirs[worker_id])
        ops = 0
        for step in range(40):
            registry.register_alias(alias, target_uri)
            inst = registry.get(alias)
            assert inst is not None
            shared_inst = registry.get("shared")
            assert shared_inst is not None
            assert registry.is_alias_registered("shared")
            assert "shared" in registry.list_aliases()
            if step % 8 == 0:
                registry.clear_cache(alias)
            if step % 15 == 0:
                registry.unregister_alias(alias)
                registry.register_alias(alias, target_uri)
            ops += 1
        return ops

    counts = _run_with_barrier(churn_worker)
    assert counts == [40] * _WORKERS
    assert registry.is_alias_registered("shared")
    for worker_id in range(_WORKERS):
        assert registry.is_alias_registered(f"alias_{worker_id}")


def test_concurrent_observability_runtime_and_span_manager() -> None:
    """8 threads updating ObservabilityRuntime metrics, db_system cache, and SpanManager lose zero updates."""
    runtime = ObservabilityRuntime(ObservabilityConfig(), bind_key="primary", config_name="SqliteConfig")
    iterations = 100

    def worker(worker_id: int) -> int:
        for idx in range(iterations):
            runtime.increment_metric("queries", 1.0)
            runtime.record_metric(f"worker.{worker_id}", float(idx))
            snapshot = runtime.metrics_snapshot()
            assert f"primary.worker.{worker_id}" in snapshot
            event = runtime.create_statement_event(
                sql="SELECT 1",
                parameters=(),
                driver=f"Driver{worker_id % 4}",
                operation="SELECT",
                db_system="sqlite" if idx % 2 == 0 else None,
            )
            assert event.db_system
        return iterations

    counts = _run_with_barrier(worker)
    assert counts == [iterations] * _WORKERS
    final_snapshot = runtime.metrics_snapshot()
    assert final_snapshot["primary.queries"] == float(_WORKERS * iterations)

    if OPENTELEMETRY_INSTALLED:
        span_manager = SpanManager(TelemetryConfig(enable_spans=True))

        def span_worker(worker_id: int) -> int:
            for idx in range(30):
                span = span_manager.start_query_span(
                    driver="SqliteDriver",
                    adapter="SqliteConfig",
                    bind_key="primary",
                    sql=f"SELECT {worker_id} + {idx}",
                    operation="SELECT",
                    db_system="sqlite",
                )
                span_manager.end_span(span)
            return 30

        span_counts = _run_with_barrier(span_worker)
        assert span_counts == [30] * _WORKERS


def test_concurrent_prometheus_observer_label_caching() -> None:
    """8 threads recording events into PrometheusStatementObserver safely update COW child caches."""
    if not PROMETHEUS_INSTALLED:
        pytest.skip("prometheus_client not installed")

    from prometheus_client import CollectorRegistry

    from sqlspec.extensions.prometheus import PrometheusStatementObserver
    from sqlspec.observability import create_event

    collector = CollectorRegistry()
    observer = PrometheusStatementObserver(
        namespace="sqlspec_ft", subsystem="stress", registry=collector, label_names=("db_system", "operation")
    )
    iterations = 50
    operations = ("SELECT", "INSERT", "UPDATE", "DELETE")

    def worker(worker_id: int) -> int:
        for idx in range(iterations):
            op = operations[(worker_id + idx) % len(operations)]
            rows_affected = None if idx % 2 == 0 else idx + 1
            event = create_event(
                sql=f"{op} 1",
                parameters=(),
                driver="SqliteDriver",
                adapter="SqliteConfig",
                bind_key=None,
                operation=op,
                execution_mode="sync",
                is_many=False,
                is_script=False,
                rows_affected=rows_affected,
                duration_s=0.001,
                correlation_id=None,
                db_system="sqlite",
            )
            observer(event)
        return iterations

    counts = _run_with_barrier(worker)
    assert counts == [iterations] * _WORKERS

    total = 0.0
    for op in operations:
        value = collector.get_sample_value("sqlspec_ft_stress_query_total", {"db_system": "sqlite", "operation": op})
        assert value is not None
        total += value
    assert total == float(_WORKERS * iterations)


def test_concurrent_sync_event_channel_listeners(tmp_path: Path) -> None:
    """8 threads registering and stopping SyncEventChannel listeners complete without dict mutation errors."""
    db_path = tmp_path / "events_ft.sqlite"
    config = SqliteConfig(connection_config={"database": str(db_path)})
    store = SqliteEventQueueStore(config)
    with config.provide_session() as driver:
        for statement in store.create_statements():
            driver.execute_script(statement)

    channel = SyncEventChannel(config)
    received: list[EventMessage] = []

    def handler(message: EventMessage) -> None:
        received.append(message)

    def worker(worker_id: int) -> int:
        for step in range(4):
            listener = channel.listen(f"orders_{worker_id}_{step}", handler, poll_interval=0.005)
            channel.stop_listener(listener.id)
        return 4

    try:
        counts = _run_with_barrier(worker)
        assert counts == [4] * _WORKERS
    finally:
        channel.shutdown()

    assert len(channel._listeners) == 0  # pyright: ignore[reportPrivateUsage]


def test_concurrent_module_loader_and_data_dictionary_registry() -> None:
    """8 threads probing module_loader caches and data_dictionary registry run lock-free and race-free."""
    missing_pkg = f"sqlspec_ft_missing_{uuid4().hex}"
    flag = module_loader.dependency_flag(missing_pkg)
    postgres_cfg = get_dialect_config("postgres")

    def worker(worker_id: int) -> int:
        for step in range(40):
            assert module_loader.module_available("json") is True
            assert module_loader.import_optional("json") is not None
            assert module_loader.module_available(missing_pkg) is False
            assert module_loader.import_optional(missing_pkg) is None
            assert bool(flag) is False
            if step % 10 == 0:
                module_loader.reset_dependency_cache(missing_pkg)

            cfg = get_dialect_config("pg" if (worker_id + step) % 2 == 0 else "sqlite")
            assert cfg.name in {"postgres", "sqlite"}
            dialects = list_registered_dialects()
            assert "postgres" in dialects
            if step % 20 == 0:
                register_dialect(postgres_cfg)
        return 40

    try:
        counts = _run_with_barrier(worker)
        assert counts == [40] * _WORKERS
    finally:
        module_loader.reset_dependency_cache(missing_pkg)


def test_concurrent_sql_processor_compilation_and_eviction() -> None:
    """8 threads compiling and evicting on a bounded SQLProcessor keep cache sizes and counters exact."""
    config = StatementConfig(dialect="postgres")
    config.freeze()
    processor = SQLProcessor(config, max_cache_size=8, parse_cache_size=8)
    iterations = 64

    def worker(worker_id: int) -> int:
        for idx in range(iterations):
            tenant_id = (worker_id * 11 + idx) % 32
            raw_sql = f"SELECT id FROM items WHERE id = :id AND tenant_id = {tenant_id}"
            compiled = processor.compile(raw_sql, {"id": idx})
            assert f"tenant_id = {tenant_id}" in compiled.compiled_sql
            parsed = processor.get_parsed_expression(raw_sql)
            assert parsed is not None
        return iterations

    counts = _run_with_barrier(worker)
    assert counts == [iterations] * _WORKERS
    stats = processor.cache_stats
    assert stats["size"] <= 8
    assert stats["parse_size"] <= 8
    assert stats["hits"] + stats["misses"] == _WORKERS * iterations


def test_concurrent_register_postgres_extension_operators() -> None:
    """8 threads registering Postgres extension operators preserve table identity and base Postgres isolation."""
    script = """
import concurrent.futures
import threading
import sqlglot
from sqlglot import exp
from sqlglot.generators.postgres import PostgresGenerator
from sqlglot.parsers.postgres import PostgresParser

WORKERS = 8
barrier = threading.Barrier(WORKERS)


def worker(worker_id: int) -> tuple[str, str, str, object]:
    barrier.wait(timeout=10)
    from sqlspec.dialects.postgres import PGTextSearch, PGVector, ParadeDB
    from sqlspec.dialects.postgres._operators import register_postgres_extension_operators

    register_postgres_extension_operators()
    pgv = sqlglot.parse_one("SELECT embedding <=> '[1,2]' FROM items", dialect=PGVector).sql(dialect=PGVector)
    pdb = sqlglot.parse_one("SELECT * FROM items WHERE body @@@ 'shoes'", dialect=ParadeDB).sql(dialect=ParadeDB)
    pts = sqlglot.parse_one("SELECT content <@> 'search' FROM docs", dialect=PGTextSearch).sql(dialect=PGTextSearch)
    return pgv, pdb, pts, PostgresParser.JSON_OPERATORS


with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
    results = [f.result(timeout=30) for f in [pool.submit(worker, i) for i in range(WORKERS)]]

tables = {id(entry[3]) for entry in results}
assert len(tables) == 1
for pgv, pdb, pts, _ in results:
    assert "<=>" in pgv, pgv
    assert "@@@" in pdb, pdb
    assert "<@>" in pts, pts

assert not getattr(PostgresGenerator.TRANSFORMS[exp.Operator], "__module__", "").startswith("sqlspec.dialects.postgres")
print("ok")
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, timeout=60)
    assert result.returncode == 0, f"stderr:\n{result.stderr}\nstdout:\n{result.stdout}"
    assert "ok" in result.stdout


def test_concurrent_cache_config_and_default_serializer() -> None:
    """8 threads cold-initializing cache config and default serializer share one instance cleanly."""
    import sqlspec.core.cache as cache_module
    import sqlspec.utils.serializers._json as json_module
    from sqlspec.core.cache import CacheConfig, get_cache_config, update_cache_config
    from sqlspec.utils.serializers._json import get_default_serializer

    previous_config = cache_module._global_cache_config
    previous_serializer = json_module._default_serializer
    cache_module._global_cache_config = None
    json_module._default_serializer = None
    try:

        def cold_worker(_worker_id: int) -> tuple[CacheConfig, Any]:
            return get_cache_config(), get_default_serializer()

        cold_results = _run_with_barrier(cold_worker)
        configs = {id(item[0]) for item in cold_results}
        serializers = {id(item[1]) for item in cold_results}
        assert len(configs) == 1
        assert len(serializers) == 1

        def update_worker(worker_id: int) -> int:
            for idx in range(20):
                if (worker_id + idx) % 4 == 0:
                    update_cache_config(CacheConfig(sql_cache_size=16 + worker_id))
                else:
                    cfg = get_cache_config()
                    assert cfg.sql_cache_size > 0
            return 20

        assert _run_with_barrier(update_worker) == [20] * _WORKERS
    finally:
        cache_module._global_cache_config = previous_config
        json_module._default_serializer = previous_serializer


def test_concurrent_global_cache_access_and_reconfiguration() -> None:
    """8 threads reading global caches during update_cache_config and set_cache_instances never receive None."""
    from sqlspec.core.cache import (
        CacheConfig,
        LRUCache,
        NamespacedCache,
        clear_all_caches,
        get_cache,
        get_cache_config,
        get_cache_instances,
        get_cache_statistics,
        get_default_cache,
        reset_stats_only,
        set_cache_instances,
        update_cache_config,
    )

    previous_config = get_cache_config()
    previous_default, previous_namespaced = get_cache_instances()
    try:
        set_cache_instances(None, None)

        def worker(worker_id: int) -> int:
            for idx in range(30):
                default_cache = get_default_cache()
                namespaced_cache = get_cache()
                assert isinstance(default_cache, LRUCache)
                assert isinstance(namespaced_cache, NamespacedCache)
                if (worker_id + idx) % 6 == 0:
                    update_cache_config(CacheConfig(sql_cache_size=16 + worker_id))
                elif (worker_id + idx) % 6 == 1:
                    set_cache_instances(None, None)
                elif (worker_id + idx) % 6 == 2:
                    clear_all_caches()
                elif (worker_id + idx) % 6 == 3:
                    reset_stats_only()
                elif (worker_id + idx) % 6 == 4:
                    stats = get_cache_statistics()
                    assert "default" in stats
                    assert "namespaced" in stats
            return 30

        assert _run_with_barrier(worker) == [30] * _WORKERS
    finally:
        update_cache_config(previous_config)
        set_cache_instances(previous_default, previous_namespaced)


def test_free_threaded_python_gil_disabled_subprocess_probe() -> None:
    """Verify SQLSpec runs with sys._is_gil_enabled() is False under PYTHON_GIL=0 on free-threaded Python."""
    if not sysconfig.get_config_var("Py_GIL_DISABLED"):
        pytest.skip("Interpreter was not built with Py_GIL_DISABLED")

    probe_script = """
import concurrent.futures
import sys
import tempfile
import threading

assert hasattr(sys, "_is_gil_enabled"), "sys._is_gil_enabled unavailable"
assert sys._is_gil_enabled() is False, "GIL unexpectedly enabled before importing sqlspec"

import sqlspec
from sqlglot import exp
from sqlspec.builder._temporal import create_temporal_table
from sqlspec.builder._vector_distance import VectorDistance
from sqlspec.core.statement import SQL, get_default_config
from sqlspec.data_dictionary import get_dialect_config
from sqlspec.storage.registry import StorageRegistry
from sqlspec.utils.serializers import from_json, to_json

assert sys._is_gil_enabled() is False, "Importing sqlspec re-enabled the GIL"

barrier = threading.Barrier(8)
registry = StorageRegistry()
with tempfile.TemporaryDirectory() as tmpdir:
    registry.register_alias("probe", tmpdir)

    def worker(i: int) -> bool:
        barrier.wait(timeout=10)
        cfg = get_default_config()
        compiled, _ = SQL(f"SELECT {i} AS n", statement_config=cfg).compile()
        assert str(i) in compiled
        vec = VectorDistance(this=exp.column("v"), expression=exp.column("q"), metric="cosine").sql(dialect="postgres")
        assert "<=>" in vec
        assert create_temporal_table("t", "2026-01-01").sql(dialect="oracle")
        assert get_dialect_config("postgres").name == "postgres"
        assert registry.get("probe") is not None
        assert from_json(to_json({"i": i}))["i"] == i
        return sys._is_gil_enabled() is False

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        outcomes = [f.result(timeout=30) for f in [pool.submit(worker, i) for i in range(8)]]

assert all(outcomes)
assert sys._is_gil_enabled() is False, "Exercising sqlspec re-enabled the GIL"

try:
    import psycopg
    import psycopg_pool
    import sqlspec.adapters.psycopg.config
except ImportError:
    pass
else:
    pq_impl = getattr(getattr(psycopg, "pq", None), "__impl__", "unknown")
    assert sys._is_gil_enabled() is False, f"Importing psycopg (pq={pq_impl}) re-enabled the GIL"

print("gil_disabled_ok")
"""
    env = dict(os.environ)
    env["PYTHON_GIL"] = "0"
    result = subprocess.run(
        [sys.executable, "-c", probe_script], env=env, capture_output=True, text=True, check=False, timeout=60
    )
    assert result.returncode == 0, f"stderr:\n{result.stderr}\nstdout:\n{result.stdout}"
    assert "gil_disabled_ok" in result.stdout
