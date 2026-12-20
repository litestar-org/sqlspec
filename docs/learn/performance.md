# Performance

SQLSpec adds little overhead above the underlying database drivers. This page covers statement caching, compiled wheels, typed hydration, and columnar fetches.

## Per-Config Statement Caching

Every adapter config (`AsyncpgConfig`, `SqliteConfig`, `OracleAsyncConfig`, etc.) owns a thread-safe `StatementCacheHolder` shared across all sessions opened via `config.provide_session()`.

On the first execution of a SQL string, SQLSpec parses it with SQLGlot, compiles dialect placeholders, and caches the result. Later executions of the same SQL in any session from that config take a fast path:

- No SQLGlot re-parsing; the cached AST is shared and copied only if a caller mutates `.expression`.
- Warm `select*` and `fetch*` calls on both sync and async drivers reuse cached statements on the direct fast path.
- `SQLResult.statement` is built lazily, so read queries do not allocate `SQL` wrappers unless you inspect `.statement`.
- `enable_sqlcommenter=True` and active `ObservabilityConfig` spans or observers keep the fast path.

Always open sessions with `config.provide_session()` or `spec.provide_session(config)` rather than instantiating `*Driver(connection=...)` directly; direct driver construction allocates an unshared cache per call.

<figure class="sqlspec-diagram">
  <img src="../assets/diagrams/cache-fast-path-light.svg#only-light" alt="Statement and parameter cache miss compilation path versus cache hit fast path" loading="lazy" />
  <img src="../assets/diagrams/cache-fast-path-dark.svg#only-dark" alt="Statement and parameter cache miss compilation path versus cache hit fast path" loading="lazy" />
</figure>

### Writing Cache-Friendly Call Shapes

Pass SQL strings with keyword arguments, a single parameter dictionary, or a positional tuple so calls match the direct cache key without creating per-call SQL string variants:

```python
from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig

spec = SQLSpec()
config = spec.add_config(
    SqliteConfig(connection_config={"database": ":memory:"})
)

with spec.provide_session(config) as session:
    session.execute(
        """
        CREATE TABLE accounts (
            id INTEGER PRIMARY KEY,
            region TEXT,
            balance INTEGER
        )
        """
    )
    session.execute_many(
        "INSERT INTO accounts (region, balance) VALUES (?, ?)",
        [("us-east", 500), ("eu-west", 900)],
    )

    for region in ("us-east", "eu-west"):
        rows = session.select(
            "SELECT id, balance FROM accounts WHERE region = :region",
            region=region,
        )
        assert len(rows) == 1
```

### Configuring and Inspecting Caches and Telemetry

`SQLSpec` and `sqlspec.core` expose global cache size controls, hit/miss statistics, cache eviction helpers, and aggregated telemetry snapshots:

| Method / Function | Purpose |
| --- | --- |
| `SQLSpec.configure_cache(sql_cache_size=..., fragment_cache_size=..., optimized_cache_size=..., compiled_cache_enabled=...)` | Tunes the global LRU capacities and feature flags for statement, fragment, and optimized AST caches. |
| `SQLSpec.get_cache_stats()` / `SQLSpec.reset_stats_only()` | Returns current cache hit/miss counters or resets statistics without evicting cached entries. |
| `clear_all_caches()` (`from sqlspec.core import clear_all_caches`) | Evicts all global statement, builder, fragment, and parameter caches across configs. |
| `spec.clear_sql_cache()` | Clears the `SQLFileLoader` cache on a specific `SQLSpec` registry instance. |
| `spec.telemetry_snapshot()` | Returns aggregated lifecycle, pool, and loader diagnostics across all configs registered on `spec`. |

```python
from sqlspec import SQLSpec
from sqlspec.core import clear_all_caches

SQLSpec.configure_cache(sql_cache_size=2048, fragment_cache_size=1024)
stats = SQLSpec.get_cache_stats()
SQLSpec.reset_stats_only()

spec = SQLSpec()
snapshot = spec.telemetry_snapshot()
spec.clear_sql_cache()
clear_all_caches()
```

## Pre-Compiled MyPyC Wheels and SQLGlot C Extension

SQLSpec compiles its hot-path modules (across `core`, `driver`, `builder`, `dialects`, `migrations`, `data_dictionary`, `storage`, `service`, `observability`, `utils`, `extensions`, and each database adapter) to native C extensions with `mypyc` (`mypy>=2.5.0`):

- **Precompiled wheels**: Include SQLSpec's native modules and declare `librt>=0.17.0` automatically (pure-Python wheels omit it).
- **`mypyc` extra**: Installs `sqlglot[c]` and `librt` without compiling SQLSpec itself.
- **`performance` extra**: Installs `msgspec` and `librt` runtime helpers; combine both extras when your deployment needs both:

=== "uv"

    ```bash
    uv add "sqlspec[mypyc,performance]"
    ```

=== "pip"

    ```bash
    pip install "sqlspec[mypyc,performance]"
    ```

=== "pdm"

    ```bash
    pdm add "sqlspec[mypyc,performance]"
    ```

=== "poetry"

    ```bash
    poetry add "sqlspec[mypyc,performance]"
    ```

### Packaging and pure-Python limitations

- **Cross-platform lockfiles**: Precompiled wheels declare `librt>=0.17.0`, while pure-Python wheels and the source distribution omit it. If a universal lockfile resolver reads metadata from the pure-Python wheel or source distribution and installs a compiled wheel on another platform, add `librt>=0.17.0` or the `mypyc` or `performance` extra explicitly. See [Releases](../releases.md#compiled-wheel-build-hook-and-limitations) for build-hook details.
- **Pure-Python wheels with `librt` installed**: Interpreted builds skip the unboxed `librt` row-writing loop during PostgreSQL binary `COPY` framing and use column-wise `bytes` interleaving instead. Installing `librt` alongside a pure-Python wheel does not slow down `COPY` framing, though the native `librt` speedups require a precompiled wheel.

### Measured Compiled Overhead

On a compiled wheel, SQLSpec's end-to-end overhead sits within roughly 1–2% of raw `sqlite3` on repeated reads, writes, and declared-parameter queries (`tools/scripts/bench_gate.py --require-compiled`, 10,000 rows), with sub-microsecond compilation and fast warm query execution (`tools/perf_baselines/subsystems.json`).

The subsystem rows below come from a single-host snapshot (`17ee5bbf`, `2026-12-19T22:47:22-0600`) recorded before `tools/scripts/bench_subsystems.py` saved `metadata.environment`, so its CPU, OS, and Python version are not stored in the file. Absolute timings vary across hardware and filesystems. Run `bench_subsystems.py` on the same host to compare releases.

| Workload | Compiled Measurement | Notes |
| --- | --- | --- |
| Warm `SQL.compile()` (`SELECT`) | `0.25 us/op` (`3.95M ops/s`) | Cached AST and placeholder compilation |
| `QueryBuilder.to_statement()` (same shape) | `1.24 us/op` (`804K ops/s`) | Lazy-shape cache reuse as bind values vary |
| Warm `SqliteDriver.select_one()` (raw SQL) | `3.07 us/op` (`326K ops/s`) | Direct statement cache fast path |
| Warm `SqliteDriver.select_one(sql.select())` | `8.12 us/op` (`123K ops/s`) | Builder shape cache + direct execution |
| `bench_gate` (`repeated_queries` / `declared_parameters`) | `+1.9%` / `+1.2%` vs raw `sqlite3` | `write_heavy` `+0.1%`, `read_heavy` `-7.9%` |
| Arrow batch to PostgreSQL binary `COPY` (1,000 rows) | `27.9 us/batch` (`35.8M rows/s`) | Native columnar binary wire framing |

## Fast Typed Hydration with msgspec.Struct

On latency-critical hot paths, `msgspec.Struct(..., frozen=True, gc=False)` delivers the lowest per-row overhead—within ~3% of plain dictionary rows on a 100-row `SqliteDriver.select()` (`44.4 us` vs `43.1 us`) and `1.75x` faster than Pydantic v2 `BaseModel` (`77.6 us`):

- Avoids per-row Pydantic validator overhead and omits CPython's `PyGC_Head` cyclic garbage-collection header.
- Flat Pydantic v2 `BaseModel`, `dataclass`, and `attrs` schemas also benefit from direct tuple-row hydration.

```python
import msgspec


class OrderSummary(msgspec.Struct, frozen=True, gc=False):
    order_id: int
    customer_id: int
    total_cents: int
```

For serialization on hot HTTP or queue paths, pair `msgspec.Struct` with SQLSpec's centralized `msgspec`-backed JSON encoders (`sqlspec.utils.serializers`).

## Batched Writes and Arrow Thresholds

- **Prefer `execute_many` or `select_to_arrow` over row loops**: Single-pass parameter preparation in `execute_many` avoids repeated per-row compilation.
- **DuckDB small-result threshold**: Queries expected to return fewer than `64` rows—or columns whose types do not round-trip through Arrow—use `fetchall()` to skip Arrow conversion; larger scans stream through Arrow.
- **DuckDB container memory limits**: In containers, `DuckDBConfig` reads cgroup v1/v2 memory limits and caps `memory_limit` at a fraction (`0.8` by default) of the container quota instead of host RAM.
- **Large Analytical Exports and Streaming Coercion**: Use `session.select_to_arrow(..., return_format="batches")`, `pipeline.read_arrow_batches(...)`, or `session.select_stream(..., chunk_size=1000)` to bound resident memory on multi-million-row reads and bulk loads.

## Summary Checklist

| Lever | Recommendation |
| --- | --- |
| **Session Creation** | Always use `config.provide_session()` / `spec.provide_session(config)` so `StatementCacheHolder` is shared across requests. |
| **Compiled Runtime** | Install `sqlspec[mypyc,performance]` to pair compiled `sqlspec` modules with `sqlglot[c]` and `msgspec`. |
| **Row Models** | Use `msgspec.Struct(..., frozen=True, gc=False)` or `TypedDict` on latency-sensitive endpoints. |
| **Parameter Style** | Pass a dict/kwargs or tuple directly to `session.select(sql, ...)` so calls hit the direct statement cache path. |
| **Bulk Reads/Writes** | Use `execute_many` for multi-row DML and `select_to_arrow` / `load_from_arrow` for columnar workloads. |
