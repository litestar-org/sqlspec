# Adding SQLSpec tests

Put each new test at the lowest layer that proves the behavior once. This keeps adapter coverage aligned and avoids repeats.

## Choose the test location

Use `tests/integration/adapters/<database>/test_shared.py` when every capable driver for a database family should act the same. Reusable templates, capability metadata, and domain behavior modules live in `tests/integration/adapters/_shared/` and `tests/integration/adapters/_shared/behaviors/` (`crud`, `transactions`, `types`, `arrow`, `storage`, `streaming`, `merge`, `routing`, `events`, `data_dictionary`, `explain`, `tenant`); family modules own collection so failures are reported under SQLite, DuckDB, ADBC, MySQL, PostgreSQL, Oracle, MSSQL, and the other database families. Engine-family fixture factories live under `tests/integration/fixtures/cases/` and are exposed through `tests/integration/fixtures/adapter_cases.py`. Retired duplicate adapter test files are tracked in `CONTRACT_OWNED_REMOVED_TEST_PATHS` so they cannot be accidentally reintroduced.

Use `tests/integration/adapters/<database>/<driver>/` for behavior that belongs to one driver or vendor API. Examples include emulator differences, native bulk loads, server data types, and unique driver options. Reuse `tests/integration/fixtures/`. Do not create a second pool or service fixture in the driver folder.

Use `tests/unit/` for fast offline checks that do not require an external database server. Good targets include SQL parsing, config setup, parameter conversion, cache-hit executors, and clear third-party boundaries. When testing execution paths, prefer real embedded databases (`sqlite3`, `aiosqlite`, or `duckdb`) over mock connections; do not build a driver over a fake connection or patch private compile or dispatch methods.

Use `tests/unit/adapters/_contracts/` for unit contracts shared across adapters. A frozen `AdapterSpec` registry in `tests/unit/adapters/_contracts/_registry.py` enumerates every non-private package under `sqlspec/adapters/` (configs, drivers, capabilities, and optional dependencies) and drives the parameterized contract suites (`test_config_contract.py`, `test_cache_hit_executor_contract.py`, `test_pool_contract.py`, `test_tenant_contract.py`, `test_litestar_store_contract.py`, `test_events_store_contract.py`, `test_data_dictionary_contract.py`, `test_migrations_contract.py`, plus cross-adapter session-lifecycle, shared-harness, and driver-behavior contracts). A `@pytest.mark.repo_meta` completeness test fails if any adapter package on disk is missing from `ADAPTER_SPECS`.

Place adapter-unique unit tests inside `tests/unit/adapters/test_<adapter>/` rather than loose files in `tests/unit/adapters/`. Guard optional native driver imports (such as `arrow_odbc`) against `(ImportError, OSError)` so test collection stays clean on hosts missing native system libraries. Write function-based `pytest` tests without test classes.

## Async execution and concurrency

Async test functions and async fixtures execute on scoped `asyncio.Runner(loop_factory=create_event_loop)` instances managed by `_AsyncRunnerPlugin` in `tests/conftest.py`. Pytest runs with `-p no:anyio`, and `pyproject.toml` bans `anyio` imports globally via Ruff `TID251`.

Runtime and test concurrency primitives live in `sqlspec.utils.concurrency` (`create_event_loop`, `create_runner`, `run_async`, `shield_cleanup`, `PortalProvider`, `CapacityLimiter`). Set `SQLSPEC_LOOP` (`auto`, `asyncio`, `uvloop`, `winloop`, `rloop`, `zuvloop`, or `module:factory`) to select an event loop backend; free-threaded Python runtimes automatically quarantine loop backends that re-enable the GIL and fall back to stdlib `asyncio`.

## Architectural import boundaries

`tests/unit/test_import_boundaries.py` (`@pytest.mark.repo_meta`) permanently enforces two AST import tiers across `sqlspec/`:

- Full runtime imports (excluding `if TYPE_CHECKING:` blocks) prohibit unallowlisted cross-adapter imports, cross-extension imports, and static imports of guarded optional dependencies (`anyio`, `pgvector`, `rloop`, `uuid_utils`, `uvloop`, `winloop`, `zuvloop`).
- Module-top-level eager imports enforce bottom-to-top package layering outside exact-match allowlists.

`@pytest.mark.repo_meta` tests run on the primary canary job rather than across every Python version or compiled matrix job.

## Use integration resources and shards correctly

Integration tests require `pytest-databases>=0.22.0` with path- and backend-scoped plugin registration in `tests/integration/conftest.py`. Keep pool configs session-scoped and give each test a fresh driver session. Worker-isolated families (`postgres`, `cockroach`, `mysql`, `oracle`, `mssql`, `sqlite`, `duckdb`, `adbc`) scale across xdist workers without a family `xdist_group`; shared non-isolated families (`db2`/`pydrda`, `bigquery`, `spanner`, `snowflake`, `gizmosql`, `databricks`, `sqlanywhere`, `sybase`, `teradata`) and opt-in container variants (`mariadb`, `oracle_18c`, `oracle_adb`, `pgvector`, `paradedb`, `alloydb`) remain pinned via `xdist_group`.

PostgreSQL tests support `--postgres-backend=embedded` for containerless local runs and use xdist template database cloning (`xdist_postgres_isolation_level = "template"`) to isolate parallel workers.

`Makefile` defines the canonical integration shards:

- `SHARD_EMBEDDED`: containerless `sqlite`, `duckdb`, `adbc`, `cli`, `builder`, `migrations`, `test_collection_groups.py`, and `test_adbc_reconcile.py` (`--only-backends=sqlite,duckdb`).
- Containerized CI shards: `SHARD_POSTGRES_COCKROACH`, `SHARD_MYSQL_MARIADB`, `SHARD_ORACLE`, `SHARD_MSSQL_DB2`, and `SHARD_CLOUD_ADBC_STORAGE`.
- `SHARD_LOCAL_ENTERPRISE`: local enterprise adapters (`databricks`, `sqlanywhere`, `sybase`, `teradata`).

Cloud emulator tests are off locally unless their noted environment flag and command option are both present. A missing service may skip at its availability boundary. A failed query or setup step must fail the test.

## Typing, coverage, compiled wheels, and free-threading

- **Progressive `mypy` enforcement**: `pyproject.toml` re-enables `no-untyped-def`, `return-value`, and `unused-ignore` checks on `tests/unit/adapters/_contracts/` and `tests/integration/adapters/_shared/`. Keep all contract helpers and test functions fully annotated.
- **Coverage under xdist**: `[tool.coverage.run]` sets `branch = true`, `parallel = true`, `sigterm = true`, and `concurrency = ["multiprocessing", "thread"]` so xdist worker fragments combine cleanly without data loss. The CI `test-canary` job enforces coverage floors across combined unit and embedded integration runs.
- **Compiled wheels (`canary-mypyc`)**: CI builds a single-pass Linux MyPyC wheel (`mypy>=2.5.0`), runs `mypyc_smoke.py --require-compiled` and `pgo_training.py --strict`, and executes compiled-compatible unit suites (core, builder, driver wire/stream, CLI, dialects, docs examples, loader, service, storage iterators, migration checksums, Litestar tenant) plus containerless `sqlite`, `duckdb`, `adbc`, `cli`, `builder`, and `migrations` integration suites against the compiled wheel. ADBC tests run against compiled wheels by default (the retired `--run-compiled-adbc` flag remains a no-op alias for CLI compatibility).
- **Free-threaded Python (`3.14t`)**: `.github/workflows/ci-full.yml` runs a non-blocking pure-Python `3.14t` job (`PYTHON_GIL=0`, `--only-binary :all:`) executing `tests/unit/core/test_free_threading.py` and core, driver, builder, utility, and compatible adapter unit tests.

## Verify the change

Run the smallest relevant file or adapter directory first.

```bash
uv run pytest tests/path/to/test_file.py -n 2
```

Then run the repository gates before opening a pull request.

```bash
make lint
make type-check
make test
make coverage
```

When adapter behavior changes, run the database family's `test_shared.py` and the driver's integration directory. Compiled-build changes require `make install-compiled` followed by `make test`.
