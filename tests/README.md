# Adding SQLSpec tests

Put each new test at the lowest layer that proves the behavior once. This keeps adapter coverage aligned and avoids repeats.

## Choose the test location

Use `tests/integration/adapters/<database>/test_shared.py` when every capable driver for a database family should act the same. Reusable templates and capability metadata live in `tests/integration/adapters/_shared/`; family modules own collection so failures are reported under SQLite, MySQL, PostgreSQL, Oracle, MSSQL, and the other database families.

Use `tests/integration/adapters/<database>/<driver>/` for behavior that belongs to one driver or vendor API. Examples include emulator differences, native bulk loads, server data types, and unique driver options. Reuse `tests/integration/fixtures/`. Do not create a second pool or service fixture in the driver folder.

Use `tests/unit/` for fast offline checks that do not require an external database server. Good targets include SQL parsing, config setup, parameter conversion, cache-hit executors, and clear third-party boundaries. When testing execution paths, prefer real embedded databases (`sqlite3`, `aiosqlite`, or `duckdb`) over mock connections; do not build a driver over a fake connection or patch private compile or dispatch methods.

Use `tests/unit/adapters/_contracts/` for unit contracts shared across adapters. A frozen `AdapterSpec` registry in `tests/unit/adapters/_contracts/_registry.py` enumerates every non-private package under `sqlspec/adapters/` (configs, drivers, capabilities, and optional dependencies) and drives the parameterized contract suites (`test_config_contract.py`, `test_cache_hit_executor_contract.py`, `test_pool_contract.py`, `test_tenant_contract.py`, `test_litestar_store_contract.py`, `test_events_store_contract.py`, `test_data_dictionary_contract.py`, `test_migrations_contract.py`, plus cross-adapter session-lifecycle, shared-harness, and driver-behavior contracts). A `@pytest.mark.repo_meta` completeness test fails if any adapter package on disk is missing from `ADAPTER_SPECS`.

Place adapter-unique unit tests inside `tests/unit/adapters/test_<adapter>/` rather than loose files in `tests/unit/adapters/`. Guard optional native driver imports (such as `arrow_odbc`) against `(ImportError, OSError)` so test collection stays clean on hosts missing native system libraries. Write function-based `pytest` tests without test classes.

## Use integration resources correctly

Integration tests use `pytest-databases`. Keep pool configs session-scoped and give each test a fresh driver session. Use the existing `xdist_group` for shared services such as Oracle, MySQL, BigQuery, and Spanner.

Cloud emulator tests are off locally unless their noted environment flag and command option are both present. A missing service may skip at its availability boundary. A failed query or setup step must fail the test.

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
