"""Unit tests verifying the shared integration contract harness, metadata invariants, and suite wiring."""

import re
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from _pytest.mark.structures import ParameterSet

from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.utils.tenant import TenantContext
from tests.integration.adapters._shared import (
    CONTRACT_OWNED_REMOVED_TEST_PATHS,
    _case_matches_family,
    behaviors,
    install_shared_tests,
)
from tests.integration.adapters._shared._adk_cases import AdkStoreCase, adk_store_params_with
from tests.integration.adapters._shared._cases import (
    ACTIVE_DRIVER_CASES,
    ASYNC_LIFECYCLE_DRIVER_PARAMS,
    DRIVER_CASES,
    LIFECYCLE_CAPABILITIES,
    SYNC_LIFECYCLE_DRIVER_PARAMS,
    DriverCase,
    async_driver_params_with,
    get_driver_case,
    sync_driver_params_with,
)
from tests.integration.adapters._shared._inputs import (
    PARAMETER_STYLE_EXECUTE_MANY_PARAMS,
    PARAMETER_STYLE_EXECUTE_PARAMS,
    PARAMETER_STYLE_PARAMS,
    ParameterStyleCase,
)
from tests.integration.adapters._shared._migration_cases import ACTIVE_MIGRATION_CASES
from tests.integration.adapters._shared._postgres_extension_cases import (
    ASYNC_POSTGRES_EXTENSION_CASES,
    SYNC_POSTGRES_EXTENSION_CASES,
)
from tests.integration.adapters._shared._schema import DEFAULT_CONTRACT_TABLE
from tests.integration.adapters._shared.behaviors import (
    DRIVER_BASICS_PROOF_KEY,
    DRIVER_BASICS_SCOPE,
    assert_async_tenant_context_isolation_contract,
    assert_sync_driver_basics_contract,
    assert_sync_tenant_context_isolation_contract,
    known_extra_assertion_keys,
    register_sync_extra_assertion,
    validate_extra_assertions,
)

MYSQL_ROW_LOCKING_CASE_IDS = {
    "aiomysql-async",
    "asyncmy-async",
    "mysqlconnector-async",
    "mysqlconnector-sync",
    "pymysql-sync",
}
DATA_DICTIONARY_CASE_IDS = {
    "adbc-duckdb-sync",
    "adbc-postgres-sync",
    "adbc-sqlite-sync",
    "aiosqlite-async",
    "asyncpg-async",
    "duckdb-sync",
    "psycopg-async",
    "psycopg-sync",
    "psqlpy-async",
    "sqlite-sync",
}
DEFAULT_SCHEMA_MIGRATION_CASE_IDS = {
    "adbc-postgres-sync",
    "asyncpg-async",
    "duckdb-sync",
    "mssql-python-sync",
    "psqlpy-async",
    "psycopg-async",
    "psycopg-sync",
    "pymssql-sync",
}
MIGRATION_LIFECYCLE_CASE_IDS = {
    "adbc-gizmosql-duckdb-sync",
    "adbc-postgres-sync",
    "adbc-sqlite-sync",
    "aiomysql-async",
    "aiosqlite-async",
    "asyncmy-async",
    "asyncpg-async",
    "db2-async",
    "db2-sync",
    "duckdb-sync",
    "mssql-python-sync",
    "mysqlconnector-async",
    "oracledb-async",
    "oracledb-sync",
    "psqlpy-async",
    "psycopg-async",
    "psycopg-sync",
    "pydrda-async",
    "pydrda-sync",
    "pymssql-sync",
    "pymysql-sync",
    "spanner-async",
    "spanner-sync",
    "sqlanywhere-sync",
    "sqlite-sync",
    "teradata-sync",
}
MERGE_CASE_IDS = {"asyncpg-async", "oracledb-async", "oracledb-sync", "psqlpy-async", "psycopg-async", "psycopg-sync"}
MERGE_BULK_CASE_IDS = {"asyncpg-async", "oracledb-async", "psqlpy-async", "psycopg-async", "psycopg-sync"}
VECTOR_CASE_IDS = {"adbc-duckdb-sync", "duckdb-sync", "oracledb-async", "oracledb-sync"}
STORAGE_BRIDGE_DECIMAL_CASE_IDS = {"aiomysql-async", "asyncmy-async"}
UNSUPPORTED_EXCEPTION_TRANSLATION_CASE_IDS = {
    "adbc-gizmosql-duckdb-sync",
    "adbc-sqlite-sync",
    "arrow-odbc-sync",
    "bigquery-sync",
    "databricks-sync",
}
ORACLE_NATIVE_STATEMENT_STACK_CASE_IDS = {"oracledb-async"}
POSTGRES_EXTENSION_CASE_IDS = {
    "adbc-paradedb-sync",
    "adbc-pgvector-sync",
    "asyncpg-paradedb-async",
    "asyncpg-pgvector-async",
    "psqlpy-paradedb-async",
    "psqlpy-pgvector-async",
    "psycopg-paradedb-sync",
    "psycopg-pgvector-sync",
}


def _driver_cases(params: tuple[ParameterSet, ...]) -> tuple[DriverCase, ...]:
    return tuple(cast("DriverCase", param.values[0]) for param in params)


def _adk_cases(params: tuple[ParameterSet, ...]) -> tuple[AdkStoreCase, ...]:
    return tuple(cast("AdkStoreCase", param.values[0]) for param in params)


def _parameter_style_cases(params: tuple[ParameterSet, ...]) -> tuple[ParameterStyleCase, ...]:
    return tuple(cast("ParameterStyleCase", param.values[0]) for param in params)


def test_active_driver_cases_do_not_use_string_deviations() -> None:
    """Active cases use typed capability metadata instead of broad string deviations."""
    cases_with_deviations = {
        case.id: case.deviations
        for case in ACTIVE_DRIVER_CASES
        if case.integration_status == "active" and case.deviations
    }
    assert cases_with_deviations == {}


def test_lifecycle_params_are_capability_filtered() -> None:
    """Lifecycle contract params collect only cases that can run at least one lifecycle behavior."""
    sync_cases = _driver_cases(SYNC_LIFECYCLE_DRIVER_PARAMS)
    async_cases = _driver_cases(ASYNC_LIFECYCLE_DRIVER_PARAMS)
    assert all(any(getattr(case, name) for name in LIFECYCLE_CAPABILITIES) for case in sync_cases)
    assert all(any(getattr(case, name) for name in LIFECYCLE_CAPABILITIES) for case in async_cases)


def test_capability_params_match_requested_capability() -> None:
    """Capability-filtered params collect only cases that declare the requested capability."""
    for capability_name in (
        *LIFECYCLE_CAPABILITIES,
        "supports_arrow",
        "supports_exception_translation",
        "supports_execute_many",
        "supports_for_update",
        "supports_grouped_subquery",
        "supports_data_dictionary",
        "supports_data_dictionary_topology",
        "supports_merge",
        "supports_merge_bulk",
        "supports_native_bulk_ingest",
        "supports_native_metadata",
        "supports_schema_qualified_data_dictionary",
        "supports_storage_bridge",
        "supports_vector",
    ):
        sync_cases = _driver_cases(sync_driver_params_with(capability_name))
        async_cases = _driver_cases(async_driver_params_with(capability_name))
        assert all(getattr(case, capability_name) for case in sync_cases)
        assert all(getattr(case, capability_name) for case in async_cases)


def test_mysql_row_locking_cases_are_contract_owned() -> None:
    """MySQL row-locking behavior belongs to the shared driver contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if case.id in MYSQL_ROW_LOCKING_CASE_IDS}
    assert set(cases) == MYSQL_ROW_LOCKING_CASE_IDS
    assert all(case.supports_for_update for case in cases.values())
    assert all(case.supports_for_share for case in cases.values())


def test_data_dictionary_cases_are_contract_owned() -> None:
    """Data-dictionary behavior belongs to the shared metadata contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if case.id in DATA_DICTIONARY_CASE_IDS}
    assert set(cases) == DATA_DICTIONARY_CASE_IDS
    assert all(case.supports_data_dictionary for case in cases.values())


def test_data_dictionary_query_limits_are_contract_metadata() -> None:
    """Data-dictionary batch/N+1 behavior is guarded by typed case metadata."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if case.id in DATA_DICTIONARY_CASE_IDS}

    assert all(case.data_dictionary_schema_query_limit >= 1 for case in cases.values())
    assert all(case.data_dictionary_index_query_limit >= 1 for case in cases.values())


def test_default_schema_migration_cases_are_contract_owned() -> None:
    """Default-schema migration behavior belongs to the shared migration contract."""
    cases = {case.id: case for case in ACTIVE_MIGRATION_CASES if case.id in DEFAULT_SCHEMA_MIGRATION_CASE_IDS}
    assert set(cases) == DEFAULT_SCHEMA_MIGRATION_CASE_IDS
    assert all(case.supports_default_schema for case in cases.values())


def test_migration_lifecycle_cases_are_contract_owned() -> None:
    """Migration lifecycle behavior belongs to the shared migration contract."""
    cases = {case.id: case for case in ACTIVE_MIGRATION_CASES}
    assert set(cases) == MIGRATION_LIFECYCLE_CASE_IDS


def test_merge_cases_are_contract_owned() -> None:
    """MERGE builder runtime behavior belongs to the shared driver contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if case.id in MERGE_CASE_IDS}
    assert set(cases) == MERGE_CASE_IDS
    assert all(case.supports_merge for case in cases.values())


def test_merge_bulk_cases_are_contract_owned() -> None:
    """Bulk MERGE strategy behavior belongs to the shared driver contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if case.id in MERGE_BULK_CASE_IDS}
    assert set(cases) == MERGE_BULK_CASE_IDS
    assert all(case.supports_merge_bulk for case in cases.values())


def test_plain_vector_cases_are_contract_owned() -> None:
    """Plain vector-distance execution belongs to the shared driver contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if case.id in VECTOR_CASE_IDS}
    assert set(cases) == VECTOR_CASE_IDS
    assert all(case.supports_vector for case in cases.values())


def test_storage_bridge_decimal_cases_are_contract_owned() -> None:
    """MySQL DECIMAL storage-bridge behavior belongs to the shared driver contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if "storage_bridge:mysql_decimal" in case.extra_assertions}
    assert set(cases) == STORAGE_BRIDGE_DECIMAL_CASE_IDS
    assert all(case.supports_storage_bridge for case in cases.values())


def test_exception_translation_gated_cases_are_explicit() -> None:
    """Cases excluded from the exception contract are explicit capability decisions."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if not case.supports_exception_translation}
    assert set(cases) == UNSUPPORTED_EXCEPTION_TRANSLATION_CASE_IDS


def test_oracle_native_statement_stack_case_is_contract_owned() -> None:
    """Oracle native statement-stack behavior belongs to the shared driver contract."""
    cases = {case.id: case for case in ACTIVE_DRIVER_CASES if "statement_stack:oracle_native" in case.extra_assertions}
    assert set(cases) == ORACLE_NATIVE_STATEMENT_STACK_CASE_IDS


def test_postgres_extension_cases_are_contract_owned() -> None:
    """pgvector/ParadeDB extension behavior belongs to the shared extension contract."""
    case_ids = {case.id for case in (*SYNC_POSTGRES_EXTENSION_CASES, *ASYNC_POSTGRES_EXTENSION_CASES)}
    assert case_ids == POSTGRES_EXTENSION_CASE_IDS


def test_adk_capability_params_match_requested_capability() -> None:
    """ADK capability-filtered params collect only cases that declare the requested capability."""
    cases = _adk_cases(adk_store_params_with("supports_atomic_state_update"))
    assert all(case.supports_atomic_state_update for case in cases)


def test_parameter_style_params_are_method_filtered() -> None:
    """Parameter-style params separate execute and execute_many cases before driver selection."""
    execute_cases = _parameter_style_cases(PARAMETER_STYLE_EXECUTE_PARAMS)
    execute_many_cases = _parameter_style_cases(PARAMETER_STYLE_EXECUTE_MANY_PARAMS)
    all_cases = _parameter_style_cases(PARAMETER_STYLE_PARAMS)
    assert all(case.method == "execute" for case in execute_cases)
    assert all(case.method == "execute_many" for case in execute_many_cases)
    assert {case.id for case in execute_cases} | {case.id for case in execute_many_cases} == {
        case.id for case in all_cases
    }


def test_noop_proof_key_registered_in_both_registries() -> None:
    """The demonstration no-op proof key is registered for sync and async basics."""
    assert behaviors._SYNC_EXTRA_ASSERTIONS[DRIVER_BASICS_PROOF_KEY][0] == DRIVER_BASICS_SCOPE
    assert behaviors._ASYNC_EXTRA_ASSERTIONS[DRIVER_BASICS_PROOF_KEY][0] == DRIVER_BASICS_SCOPE


def test_sqlite_case_opts_into_noop_proof() -> None:
    """The wired SQLite case carries the no-op proof key, exercising the hook in the live matrix."""
    assert DRIVER_BASICS_PROOF_KEY in get_driver_case("sqlite-sync").extra_assertions
    assert DRIVER_BASICS_PROOF_KEY in get_driver_case("aiosqlite-async").extra_assertions


def test_basics_contract_dispatches_extra_assertions() -> None:
    """Running the sync basics contract dispatches proofs owned by the driver-basics scope."""
    config = SqliteConfig(connection_config={"database": ":memory:"})
    ran: list[object] = []
    key = "driver_basics:spy-proof"
    register_sync_extra_assertion(key, DRIVER_BASICS_SCOPE, lambda driver, case: ran.append(driver))
    try:
        with config.provide_session() as driver:
            driver.execute("PRAGMA foreign_keys = ON")
            driver.execute_script(DEFAULT_CONTRACT_TABLE.create_sql)
            driver.commit()
            case = replace(get_driver_case("sqlite-sync"), extra_assertions=(key,))
            assert_sync_driver_basics_contract(driver, case)
            assert ran == [driver]
    finally:
        behaviors._SYNC_EXTRA_ASSERTIONS.pop(key, None)


def test_validate_extra_assertions_accepts_registered_cases_and_rejects_unknown_keys() -> None:
    """validate_extra_assertions accepts every registered DriverCase and fails loud on unknown keys."""
    for case in DRIVER_CASES:
        validate_extra_assertions(case)

    assert DRIVER_BASICS_PROOF_KEY in known_extra_assertion_keys()
    bogus = DriverCase(
        id="unit-bogus",
        fixture_name="f",
        adapter="sqlite",
        dialect="sqlite",
        mode="sync",
        extra_assertions=("nonexistent:proof",),
    )
    with pytest.raises(KeyError, match="unregistered extra_assertions"):
        validate_extra_assertions(bogus)


def test_driver_case_defaults_and_deviations() -> None:
    """DriverCase defaults optional capabilities to False and stores explicit deviations cleanly."""
    bare = DriverCase(id="bare-case", fixture_name="f", adapter="sqlite", dialect="sqlite", mode="sync")
    assert bare.supports_arrow is False
    assert bare.supports_merge is False
    assert bare.supports_pooling is False
    assert bare.supports_vector is False
    assert bare.deviations == ()
    assert bare.extra_assertions == ()

    with_deviation = replace(bare, deviations=("custom-deviation",), supports_arrow=True)
    assert with_deviation.deviations == ("custom-deviation",)
    assert with_deviation.supports_arrow is True


def test_install_shared_tests_scopes_family_contracts_and_rejects_duplicates() -> None:
    """install_shared_tests installs family-scoped templates without leaking postgres or oracle suites."""
    sqlite_ns: dict[str, Any] = {}
    install_shared_tests(sqlite_ns, "sqlite")
    assert "test_sync_driver_basics_contract" in sqlite_ns
    assert "test_sync_events_queue_lifecycle_contract" in sqlite_ns
    assert "test_sync_listen_notify_delivery_contract" not in sqlite_ns
    assert "test_sync_pgvector_contract" not in sqlite_ns
    assert "test_sync_oracle_lob_fetch_contract" not in sqlite_ns

    postgres_ns: dict[str, Any] = {}
    install_shared_tests(postgres_ns, "postgres")
    assert "test_sync_listen_notify_delivery_contract" in postgres_ns
    assert "test_sync_pgvector_contract" in postgres_ns
    assert "test_sync_events_queue_lifecycle_contract" in postgres_ns

    bigquery_ns: dict[str, Any] = {}
    install_shared_tests(bigquery_ns, "bigquery")
    assert "test_sync_driver_basics_contract" in bigquery_ns
    assert "test_sync_events_queue_lifecycle_contract" not in bigquery_ns

    duplicate_ns: dict[str, Any] = {"test_sync_driver_basics_contract": lambda: None}
    with pytest.raises(RuntimeError, match="Duplicate shared test template"):
        install_shared_tests(duplicate_ns, "sqlite")


@pytest.mark.anyio
async def test_tenant_context_isolation_helpers_scope_and_restore() -> None:
    """Shared sync and async tenant isolation helpers scope reads and restore ambient tenant state."""
    assert_sync_tenant_context_isolation_contract(lambda: [TenantContext.get_tenant_id()], "tenant-a", "tenant-b")

    async def _read_async() -> list[str | None]:
        return [TenantContext.get_tenant_id()]

    await assert_async_tenant_context_isolation_contract(_read_async, "tenant-a", "tenant-b")


def _adapter_family_directories() -> set[str]:
    repo_root = Path(__file__).resolve().parents[2]
    adapters_root = repo_root / "tests" / "integration" / "adapters"
    return {
        entry.name
        for entry in adapters_root.iterdir()
        if entry.is_dir() and not entry.name.startswith("_") and entry.name != "__pycache__"
    }


def test_every_adapter_family_has_shared_suite_registered() -> None:
    """Every adapter family under tests/integration/adapters/ has a registered test_shared.py."""
    from tests.integration.adapters.conftest import _SHARED_TEST_FAMILIES
    from tests.integration.conftest import _BACKEND_FIXTURE_MODULES

    repo_root = Path(__file__).resolve().parents[2]
    adapters_root = repo_root / "tests" / "integration" / "adapters"
    families = _adapter_family_directories()

    assert families
    for family in sorted(families):
        shared_suite = adapters_root / family / "test_shared.py"
        assert shared_suite.is_file(), f"Missing shared suite for adapter family: {family}"
        source = shared_suite.read_text(encoding="utf-8")
        assert f'install_shared_tests(globals(), "{family}")' in source, (
            f"{shared_suite} must call install_shared_tests(globals(), {family!r})"
        )
        assert family in _SHARED_TEST_FAMILIES, f"{family} missing from adapters/conftest.py _SHARED_TEST_FAMILIES"
        assert family in _BACKEND_FIXTURE_MODULES, (
            f"{family} missing from integration/conftest.py _BACKEND_FIXTURE_MODULES"
        )


def test_makefile_shards_cover_all_adapter_families() -> None:
    """Makefile SHARD_* definitions cover every adapter family directory under tests/integration/adapters/."""
    repo_root = Path(__file__).resolve().parents[2]
    makefile_text = (repo_root / "Makefile").read_text(encoding="utf-8")
    covered: set[str] = set()
    for line in makefile_text.splitlines():
        if not line.startswith("SHARD_"):
            continue
        for match in re.finditer(r"tests/integration/adapters/([a-z0-9_]+)(?:\s|$)", line):
            covered.add(match.group(1))

    missing = sorted(_adapter_family_directories() - covered)
    assert missing == [], f"Adapter families omitted from Makefile SHARD_* definitions: {missing}"


def test_contract_owned_removed_test_paths_do_not_exist() -> None:
    """Retired contract-owned duplicate test paths are tracked cleanly and stay absent on disk."""
    repo_root = Path(__file__).resolve().parents[2]
    assert CONTRACT_OWNED_REMOVED_TEST_PATHS
    assert tuple(sorted(set(CONTRACT_OWNED_REMOVED_TEST_PATHS))) == CONTRACT_OWNED_REMOVED_TEST_PATHS
    resurrected = [rel for rel in CONTRACT_OWNED_REMOVED_TEST_PATHS if (repo_root / rel).exists()]
    assert resurrected == [], f"Retired duplicate test paths still exist on disk: {resurrected}"


def test_install_shared_tests_filters_cases_before_parametrization() -> None:
    """Shared test templates pre-filter case parameters to their owning family and omit empty suites."""
    sqlite_ns: dict[str, Any] = {}
    install_shared_tests(sqlite_ns, "sqlite")
    duckdb_ns: dict[str, Any] = {}
    install_shared_tests(duckdb_ns, "duckdb")

    assert "test_async_driver_basics_contract" not in duckdb_ns
    assert "test_async_driver_feature_parity_contract" not in sqlite_ns
    assert "test_sync_driver_feature_row_format_contract" not in duckdb_ns
    assert "test_async_native_metadata_contract" not in sqlite_ns

    basics_marks = getattr(sqlite_ns["test_sync_driver_basics_contract"], "pytestmark", ())
    parametrize_marks = [mark for mark in basics_marks if mark.name == "parametrize"]
    assert len(parametrize_marks) == 1
    assert parametrize_marks[0].args[0] == "sync_driver_case"
    params = parametrize_marks[0].args[1]
    assert params
    assert all(_case_matches_family(param, "sqlite") for param in params)


def test_integration_plugin_resolver_handles_embedded_postgres_and_containerless_runs() -> None:
    """Embedded PostgreSQL runs avoid Docker plugins and sqlite/duckdb/adbc stay containerless."""
    from tests.integration.conftest import _EMBEDDED_POSTGRES_PLUGIN, _resolve_integration_plugins

    repo_root = Path(__file__).resolve().parents[2]

    def _fake_config(args: list[str], *, only_backends: str = "", postgres_backend: str = "docker") -> Any:
        options = {"--only-backends": only_backends, "postgres_backend": postgres_backend}
        return SimpleNamespace(
            args=args,
            rootpath=repo_root,
            getoption=lambda name, default=None: options.get(name, default),
            getini=lambda _name: "",
        )

    embedded_plugins, embedded_modules = _resolve_integration_plugins(
        _fake_config(
            ["tests/integration/adapters/postgres/test_shared.py"],
            only_backends="postgres",
            postgres_backend="embedded",
        )
    )
    assert embedded_plugins == (_EMBEDDED_POSTGRES_PLUGIN,)
    assert embedded_modules is not None
    assert "postgres" in embedded_modules
    assert "adapter_cases" in embedded_modules

    docker_plugins, _ = _resolve_integration_plugins(
        _fake_config(
            ["tests/integration/adapters/postgres/test_shared.py"], only_backends="postgres", postgres_backend="docker"
        )
    )
    assert docker_plugins == ("pytest_databases.docker.postgres", "pytest_databases.docker.rustfs")

    for target, backends in (
        ("tests/integration/adapters/sqlite/test_shared.py", "sqlite"),
        ("tests/integration/adapters/duckdb/test_shared.py", "duckdb"),
        ("tests/integration/adapters/adbc/test_shared.py", ""),
    ):
        containerless_plugins, _ = _resolve_integration_plugins(_fake_config([target], only_backends=backends))
        assert containerless_plugins == ()


def test_postgres_fixture_helpers_support_embedded_trust_auth_and_template_setup() -> None:
    """PostgreSQL fixture helpers format trust-auth URIs, GUCs, and template cloning cleanly."""
    from tests.integration.fixtures import postgres as pg_fixtures

    trust_service = cast(
        "Any", SimpleNamespace(host="127.0.0.1", port=5432, user="postgres", password="", database="postgres")
    )
    auth_service = cast(
        "Any", SimpleNamespace(host="127.0.0.1", port=5432, user="postgres", password="secret", database="postgres")
    )

    assert pg_fixtures._postgres_conninfo(trust_service) == "postgresql://postgres@127.0.0.1:5432/postgres"
    assert pg_fixtures._psqlpy_dsn(trust_service) == "postgres://postgres@127.0.0.1:5432/postgres"
    assert "password" not in pg_fixtures._postgres_connection_config(trust_service)
    assert pg_fixtures._postgres_conninfo(auth_service) == "postgresql://postgres:secret@127.0.0.1:5432/postgres"
    assert pg_fixtures._postgres_connection_config(auth_service)["password"] == "secret"

    gucs = cast("Any", pg_fixtures.postgres_gucs).__wrapped__()
    assert gucs == {"fsync": "off", "synchronous_commit": "off", "full_page_writes": "off"}
    assert cast("Any", pg_fixtures.embedded_postgres_conf).__wrapped__(gucs) == gucs
    assert cast("Any", pg_fixtures.xdist_postgres_isolation_level).__wrapped__() == "template"
    assert cast("Any", pg_fixtures.xdist_embedded_postgres_isolation_level).__wrapped__() == "template"
    assert "CREATE EXTENSION IF NOT EXISTS vector" in cast("Any", pg_fixtures.postgres_template_setup).__wrapped__()
    assert (
        "CREATE EXTENSION IF NOT EXISTS vector"
        in cast("Any", pg_fixtures.embedded_postgres_template_setup).__wrapped__()
    )


__all__ = ()
