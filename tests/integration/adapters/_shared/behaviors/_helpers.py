"""Shared protocols, extra-assertion registry, dialect hook registries, and table helpers."""

import contextlib
import json
from collections.abc import Awaitable, Callable
from typing import TYPE_CHECKING, Any, Literal, Protocol

import pytest

from sqlspec import SQL, SQLResult, StatementConfig
from sqlspec.data_dictionary import TableStatisticsMetadata
from tests.integration.adapters._shared._assertions import assert_sql_result
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import DEFAULT_CONTRACT_TABLE, ContractRow, ContractTable

if TYPE_CHECKING:
    from sqlspec.protocols import AsyncDataDictionaryProtocol, SyncDataDictionaryProtocol

SyncDialectTableDropper = Callable[[Any, str], None]
AsyncDialectTableDropper = Callable[[Any, str], Awaitable[None]]
SyncConnectTimeSettingsVerifier = Callable[["SyncConfigFactory", DriverCase], None]
AsyncConnectTimeSettingsVerifier = Callable[["AsyncConfigFactory", DriverCase], Awaitable[None]]
SyncUuidFeatureVerifier = Callable[["SyncConfigFactory", DriverCase], None]
AsyncUuidFeatureVerifier = Callable[["AsyncConfigFactory", DriverCase], Awaitable[None]]
SyncVectorResidualVerifier = Callable[["SyncContractDriver", DriverCase, str], None]
AsyncVectorResidualVerifier = Callable[["AsyncContractDriver", DriverCase, str], Awaitable[None]]

_SYNC_DIALECT_TABLE_DROPPERS: dict[str, SyncDialectTableDropper] = {}
_ASYNC_DIALECT_TABLE_DROPPERS: dict[str, AsyncDialectTableDropper] = {}
_SYNC_CONNECT_TIME_SETTINGS_VERIFIERS: dict[str, SyncConnectTimeSettingsVerifier] = {}
_ASYNC_CONNECT_TIME_SETTINGS_VERIFIERS: dict[str, AsyncConnectTimeSettingsVerifier] = {}
_SYNC_UUID_FEATURE_VERIFIERS: dict[str, SyncUuidFeatureVerifier] = {}
_ASYNC_UUID_FEATURE_VERIFIERS: dict[str, AsyncUuidFeatureVerifier] = {}
_SYNC_VECTOR_RESIDUAL_VERIFIERS: dict[str, SyncVectorResidualVerifier] = {}
_ASYNC_VECTOR_RESIDUAL_VERIFIERS: dict[str, AsyncVectorResidualVerifier] = {}


def register_sync_table_dropper(dialect: str, fn: SyncDialectTableDropper) -> SyncDialectTableDropper:
    """Register a dialect-specific synchronous table-drop helper."""
    _SYNC_DIALECT_TABLE_DROPPERS[dialect] = fn
    return fn


def register_async_table_dropper(dialect: str, fn: AsyncDialectTableDropper) -> AsyncDialectTableDropper:
    """Register a dialect-specific asynchronous table-drop helper."""
    _ASYNC_DIALECT_TABLE_DROPPERS[dialect] = fn
    return fn


def drop_dialect_table_sync(driver: Any, case: DriverCase, table: str) -> bool:
    """Invoke a registered dialect sync table dropper; return True when handled."""
    dropper = _SYNC_DIALECT_TABLE_DROPPERS.get(case.dialect)
    if dropper is None:
        return False
    dropper(driver, table)
    return True


async def drop_dialect_table_async(driver: Any, case: DriverCase, table: str) -> bool:
    """Invoke a registered dialect async table dropper; return True when handled."""
    dropper = _ASYNC_DIALECT_TABLE_DROPPERS.get(case.dialect)
    if dropper is None:
        return False
    await dropper(driver, table)
    return True


def register_sync_connect_time_settings_verifier(
    case_id: str, fn: SyncConnectTimeSettingsVerifier
) -> SyncConnectTimeSettingsVerifier:
    """Register a family-owned sync connect-time settings verifier."""
    _SYNC_CONNECT_TIME_SETTINGS_VERIFIERS[case_id] = fn
    return fn


def register_async_connect_time_settings_verifier(
    case_id: str, fn: AsyncConnectTimeSettingsVerifier
) -> AsyncConnectTimeSettingsVerifier:
    """Register a family-owned async connect-time settings verifier."""
    _ASYNC_CONNECT_TIME_SETTINGS_VERIFIERS[case_id] = fn
    return fn


def get_sync_connect_time_settings_verifier(case_id: str) -> SyncConnectTimeSettingsVerifier | None:
    """Return the registered sync connect-time settings verifier for a driver case."""
    return _SYNC_CONNECT_TIME_SETTINGS_VERIFIERS.get(case_id)


def get_async_connect_time_settings_verifier(case_id: str) -> AsyncConnectTimeSettingsVerifier | None:
    """Return the registered async connect-time settings verifier for a driver case."""
    return _ASYNC_CONNECT_TIME_SETTINGS_VERIFIERS.get(case_id)


def register_sync_uuid_feature_verifier(dialect: str, fn: SyncUuidFeatureVerifier) -> SyncUuidFeatureVerifier:
    """Register a family-owned sync UUID feature verifier."""
    _SYNC_UUID_FEATURE_VERIFIERS[dialect] = fn
    return fn


def register_async_uuid_feature_verifier(dialect: str, fn: AsyncUuidFeatureVerifier) -> AsyncUuidFeatureVerifier:
    """Register a family-owned async UUID feature verifier."""
    _ASYNC_UUID_FEATURE_VERIFIERS[dialect] = fn
    return fn


def get_sync_uuid_feature_verifier(dialect: str) -> SyncUuidFeatureVerifier | None:
    """Return the registered sync UUID feature verifier for a dialect."""
    return _SYNC_UUID_FEATURE_VERIFIERS.get(dialect)


def get_async_uuid_feature_verifier(dialect: str) -> AsyncUuidFeatureVerifier | None:
    """Return the registered async UUID feature verifier for a dialect."""
    return _ASYNC_UUID_FEATURE_VERIFIERS.get(dialect)


def register_sync_vector_residual_verifier(dialect: str, fn: SyncVectorResidualVerifier) -> SyncVectorResidualVerifier:
    """Register a family-owned sync vector residual verifier."""
    _SYNC_VECTOR_RESIDUAL_VERIFIERS[dialect] = fn
    return fn


def register_async_vector_residual_verifier(
    dialect: str, fn: AsyncVectorResidualVerifier
) -> AsyncVectorResidualVerifier:
    """Register a family-owned async vector residual verifier."""
    _ASYNC_VECTOR_RESIDUAL_VERIFIERS[dialect] = fn
    return fn


def run_sync_vector_residuals(driver: "SyncContractDriver", case: DriverCase, table: str) -> None:
    """Run any family-registered sync vector residual checks for the case dialect."""
    verifier = _SYNC_VECTOR_RESIDUAL_VERIFIERS.get(case.dialect)
    if verifier is not None:
        verifier(driver, case, table)


async def run_async_vector_residuals(driver: "AsyncContractDriver", case: DriverCase, table: str) -> None:
    """Run any family-registered async vector residual checks for the case dialect."""
    verifier = _ASYNC_VECTOR_RESIDUAL_VERIFIERS.get(case.dialect)
    if verifier is not None:
        await verifier(driver, case, table)


SyncExtraAssertion = Callable[[object, DriverCase], None]


AsyncExtraAssertion = Callable[[object, DriverCase], Awaitable[None]]


_SYNC_EXTRA_ASSERTIONS: "dict[str, tuple[str, SyncExtraAssertion]]" = {}


_ASYNC_EXTRA_ASSERTIONS: "dict[str, tuple[str, AsyncExtraAssertion]]" = {}


def register_sync_extra_assertion(key: str, scope: str, fn: SyncExtraAssertion) -> SyncExtraAssertion:
    """Register an additive sync proof under a unique key, owned by a behavior scope."""
    if key in _SYNC_EXTRA_ASSERTIONS:
        msg = f"duplicate sync extra assertion key {key!r}"
        raise ValueError(msg)
    _SYNC_EXTRA_ASSERTIONS[key] = (scope, fn)
    return fn


def register_async_extra_assertion(key: str, scope: str, fn: AsyncExtraAssertion) -> AsyncExtraAssertion:
    """Register an additive async proof under a unique key, owned by a behavior scope."""
    if key in _ASYNC_EXTRA_ASSERTIONS:
        msg = f"duplicate async extra assertion key {key!r}"
        raise ValueError(msg)
    _ASYNC_EXTRA_ASSERTIONS[key] = (scope, fn)
    return fn


def known_extra_assertion_keys() -> "set[str]":
    """Return every registered proof key across both sync and async registries."""
    return set(_SYNC_EXTRA_ASSERTIONS) | set(_ASYNC_EXTRA_ASSERTIONS)


def validate_extra_assertions(case: DriverCase) -> None:
    """Fail loud if a case opts into a proof key registered in neither registry (no silent coverage loss)."""
    known = known_extra_assertion_keys()
    unknown = [key for key in case.extra_assertions if key not in known]
    if unknown:
        msg = f"{case.id} declares unregistered extra_assertions {unknown!r}"
        raise KeyError(msg)


def dispatch_sync_extra_assertions(driver: object, case: DriverCase, scope: str) -> None:
    """Run the case's additive sync proofs owned by ``scope``; ignore keys owned elsewhere."""
    for key in case.extra_assertions:
        entry = _SYNC_EXTRA_ASSERTIONS.get(key)
        if entry is None or entry[0] != scope:
            continue
        entry[1](driver, case)


async def dispatch_async_extra_assertions(driver: object, case: DriverCase, scope: str) -> None:
    """Await the case's additive async proofs owned by ``scope``; ignore keys owned elsewhere."""
    for key in case.extra_assertions:
        entry = _ASYNC_EXTRA_ASSERTIONS.get(key)
        if entry is None or entry[0] != scope:
            continue
        await entry[1](driver, case)


class SupportsStatistics(Protocol):
    """Optional data dictionary surface for adapters exposing native table statistics."""

    def get_statistics(
        self, driver: Any, table: str, schema: "str | None" = None, *, approximate: bool = True
    ) -> "list[TableStatisticsMetadata]": ...


class SyncContractDriver(Protocol):
    """Sync driver surface used by adapter contract helpers."""

    statement_config: StatementConfig

    @property
    def data_dictionary(self) -> "SyncDataDictionaryProtocol": ...

    def begin(self) -> None: ...

    def commit(self) -> None: ...

    def rollback(self) -> None: ...

    def create_savepoint(self, name: str) -> None: ...

    def release_savepoint(self, name: str) -> None: ...

    def rollback_to_savepoint(self, name: str) -> None: ...

    def execute(self, statement: object, /, *parameters: object, **kwargs: Any) -> SQLResult: ...

    def execute_many(self, statement: object, parameters: object, /, **kwargs: Any) -> SQLResult: ...

    def execute_script(self, statement: object, /, *parameters: object, **kwargs: Any) -> SQLResult: ...

    def execute_stack(self, stack: object, /, *, continue_on_error: bool = False) -> "tuple[Any, ...]": ...

    def select(self, statement: object, /, *parameters: object, **kwargs: Any) -> list[dict[str, Any]]: ...

    def select_one(self, statement: object, /, *parameters: object, **kwargs: Any) -> dict[str, Any]: ...

    def select_one_or_none(self, statement: object, /, *parameters: object, **kwargs: Any) -> dict[str, Any] | None: ...

    def select_value(self, statement: object, /, *parameters: object, **kwargs: Any) -> object: ...

    def select_stream(self, statement: object, /, *parameters: object, **kwargs: Any) -> Any: ...

    def select_to_arrow(self, statement: object, /, *parameters: object, **kwargs: Any) -> Any: ...

    def select_to_storage(
        self, statement: object, destination: object, /, *parameters: object, **kwargs: Any
    ) -> Any: ...

    def load_from_arrow(self, table: str, source: Any, /, **kwargs: Any) -> Any: ...

    def load_from_records(self, table: str, records: Any, /, **kwargs: Any) -> Any: ...

    def load_from_storage(self, table: str, source: object, /, **kwargs: Any) -> Any: ...


class AsyncContractDriver(Protocol):
    """Async driver surface used by adapter contract helpers."""

    statement_config: StatementConfig

    @property
    def data_dictionary(self) -> "AsyncDataDictionaryProtocol": ...

    async def begin(self) -> None: ...

    async def commit(self) -> None: ...

    async def rollback(self) -> None: ...

    async def create_savepoint(self, name: str) -> None: ...

    async def release_savepoint(self, name: str) -> None: ...

    async def rollback_to_savepoint(self, name: str) -> None: ...

    async def execute(self, statement: object, /, *parameters: object, **kwargs: Any) -> SQLResult: ...

    async def execute_many(self, statement: object, parameters: object, /, **kwargs: Any) -> SQLResult: ...

    async def execute_script(self, statement: object, /, *parameters: object, **kwargs: Any) -> SQLResult: ...

    async def execute_stack(self, stack: object, /, *, continue_on_error: bool = False) -> "tuple[Any, ...]": ...

    async def select(self, statement: object, /, *parameters: object, **kwargs: Any) -> list[dict[str, Any]]: ...

    async def select_one(self, statement: object, /, *parameters: object, **kwargs: Any) -> dict[str, Any]: ...

    async def select_one_or_none(
        self, statement: object, /, *parameters: object, **kwargs: Any
    ) -> dict[str, Any] | None: ...

    async def select_value(self, statement: object, /, *parameters: object, **kwargs: Any) -> object: ...

    def select_stream(self, statement: object, /, *parameters: object, **kwargs: Any) -> Any: ...

    async def select_to_arrow(self, statement: object, /, *parameters: object, **kwargs: Any) -> Any: ...

    async def select_to_storage(
        self, statement: object, destination: object, /, *parameters: object, **kwargs: Any
    ) -> Any: ...

    async def load_from_arrow(self, table: str, source: Any, /, **kwargs: Any) -> Any: ...

    async def load_from_records(self, table: str, records: Any, /, **kwargs: Any) -> Any: ...

    async def load_from_storage(self, table: str, source: object, /, **kwargs: Any) -> Any: ...


class SyncLifecycleConfig(Protocol):
    """Sync config surface the pooling/connection-hook contracts exercise."""

    connection_instance: object

    def provide_session(self) -> "contextlib.AbstractContextManager[SyncContractDriver]": ...

    def provide_pool(self) -> object: ...

    def close_pool(self) -> None: ...


class AsyncLifecycleConfig(Protocol):
    """Async config surface the pooling/connection-hook contracts exercise."""

    connection_instance: object

    def provide_session(self) -> "contextlib.AbstractAsyncContextManager[AsyncContractDriver]": ...

    async def provide_pool(self) -> object: ...

    async def close_pool(self) -> None: ...


SyncConfigFactory = Callable[..., SyncLifecycleConfig]


AsyncConfigFactory = Callable[..., AsyncLifecycleConfig]


ConnectionHook = Callable[[object], None]


def _with_table(value: object, table: ContractTable) -> object:
    """Rewrite the canonical ``contract_items`` table reference to the case's table name.

    A no-op for adapters whose table is literally ``contract_items``; for adapters that
    require a qualified identifier (e.g. BigQuery ``project.dataset.contract_items``) it
    substitutes the resolved name into raw SQL strings and ``SQL`` statement objects.
    """
    if table.name == "contract_items":
        return value
    if isinstance(value, str):
        return value.replace("contract_items", table.name)
    if isinstance(value, SQL):
        rewritten = value.raw_sql.replace("contract_items", table.name)
        if value.named_parameters:
            return SQL(rewritten, **value.named_parameters)
        if value.positional_parameters:
            return SQL(rewritten, value.positional_parameters)
        return SQL(rewritten)
    return value


def _row_parameters(rows: tuple[ContractRow, ...]) -> list[tuple[object, ...]]:
    return [(row.name, row.value, row.note) for row in rows]


def _execute_sync(driver: SyncContractDriver, statement: object, parameters: object | None = None) -> SQLResult:
    if parameters is None:
        return driver.execute(statement)
    return driver.execute(statement, parameters)


async def _execute_async(driver: AsyncContractDriver, statement: object, parameters: object | None = None) -> SQLResult:
    if parameters is None:
        return await driver.execute(statement)
    return await driver.execute(statement, parameters)


def _rowcount_policy(case: DriverCase, method: Literal["execute", "execute_many"] = "execute") -> str:
    return case.execute_many_rowcount_policy if method == "execute_many" else case.execute_rowcount_policy


def _reports_execute_rows_affected(case: DriverCase, method: Literal["execute", "execute_many"] = "execute") -> bool:
    return _rowcount_policy(case, method) == "exact"


def _assert_sql_result_rows_affected(
    result: object, case: DriverCase, rows_affected: int, method: Literal["execute", "execute_many"] = "execute"
) -> SQLResult:
    policy = _rowcount_policy(case, method)
    sql_result = assert_sql_result(result, rows_affected=rows_affected if policy == "exact" else None)
    if policy == "non_negative":
        assert sql_result.rows_affected >= 0
    return sql_result


def _sqlglot_dialect(case: DriverCase) -> str:
    return "tsql" if case.dialect == "mssql" else case.dialect


def _contract_rows_to_arrow(rows: tuple[ContractRow, ...]) -> Any:
    import pyarrow as pa

    return pa.table({
        "name": pa.array([row.name for row in rows], type=pa.string()),
        "value": pa.array([row.value for row in rows], type=pa.int64()),
        "note": pa.array([None if row.note is None else str(row.note) for row in rows], type=pa.string()),
    })


def _seed_sync(
    driver: SyncContractDriver,
    rows: tuple[ContractRow, ...],
    table: ContractTable = DEFAULT_CONTRACT_TABLE,
    case: DriverCase | None = None,
) -> None:
    if rows:
        if case is not None and not case.supports_execute_many:
            if not case.supports_native_bulk_ingest:
                pytest.skip(f"{case.adapter} cannot seed contract rows without execute_many or native bulk ingest")
            driver.load_from_arrow(table.name, _contract_rows_to_arrow(rows), overwrite=True)
            driver.commit()
            return
        driver.execute_many(table.insert_qmark_sql, _row_parameters(rows))
        driver.commit()


async def _seed_async(
    driver: AsyncContractDriver,
    rows: tuple[ContractRow, ...],
    table: ContractTable = DEFAULT_CONTRACT_TABLE,
    case: DriverCase | None = None,
) -> None:
    if rows:
        if case is not None and not case.supports_execute_many:
            if not case.supports_native_bulk_ingest:
                pytest.skip(f"{case.adapter} cannot seed contract rows without execute_many or native bulk ingest")
            await driver.load_from_arrow(table.name, _contract_rows_to_arrow(rows), overwrite=True)
            await driver.commit()
            return
        await driver.execute_many(table.insert_qmark_sql, _row_parameters(rows))
        await driver.commit()


def _update_value_sql(table: ContractTable) -> str:
    return f"UPDATE {table.name} SET value = ? WHERE name = ?"


def _delete_by_name_sql(table: ContractTable) -> str:
    return f"DELETE FROM {table.name} WHERE name = ?"


def _em_table(case: DriverCase, suffix: str) -> str:
    return f"em_spec_{suffix}_{case.adapter}_{case.mode}"


def _pc_table(case: DriverCase, suffix: str) -> str:
    return f"pc_{suffix}_{case.adapter}_{case.mode}"


def _arrow_spec_table(case: DriverCase, suffix: str) -> str:
    return f"arrow_spec_{suffix}_{case.adapter}_{case.mode}"


def _lower_keys(row: dict[str, object]) -> dict[str, Any]:
    return {key.lower(): value for key, value in row.items()}


def _as_json_obj(value: object) -> object:
    return json.loads(value) if isinstance(value, str) else value


def _sync_drop_table(driver: "SyncContractDriver", name: str) -> None:
    with contextlib.suppress(Exception):
        driver.execute(f"DROP TABLE {name}")
    with contextlib.suppress(Exception):
        driver.commit()


async def _async_drop_table(driver: "AsyncContractDriver", name: str) -> None:
    with contextlib.suppress(Exception):
        await driver.execute(f"DROP TABLE {name}")
    with contextlib.suppress(Exception):
        await driver.commit()


def _reset_contract_table_sync(driver: SyncContractDriver, case: DriverCase) -> None:
    table = case.table
    if not drop_dialect_table_sync(driver, case, table.name):
        with contextlib.suppress(Exception):
            driver.execute_script(f"DROP TABLE IF EXISTS {table.name}")
    driver.execute_script(table.create_sql)
    driver.commit()


async def _reset_contract_table_async(driver: AsyncContractDriver, case: DriverCase) -> None:
    table = case.table
    if not await drop_dialect_table_async(driver, case, table.name):
        with contextlib.suppress(Exception):
            await driver.execute_script(f"DROP TABLE IF EXISTS {table.name}")
    await driver.execute_script(table.create_sql)
    await driver.commit()


__all__ = (
    "_ASYNC_EXTRA_ASSERTIONS",
    "_SYNC_EXTRA_ASSERTIONS",
    "AsyncConfigFactory",
    "AsyncConnectTimeSettingsVerifier",
    "AsyncContractDriver",
    "AsyncDialectTableDropper",
    "AsyncExtraAssertion",
    "AsyncLifecycleConfig",
    "AsyncUuidFeatureVerifier",
    "AsyncVectorResidualVerifier",
    "ConnectionHook",
    "SupportsStatistics",
    "SyncConfigFactory",
    "SyncConnectTimeSettingsVerifier",
    "SyncContractDriver",
    "SyncDialectTableDropper",
    "SyncExtraAssertion",
    "SyncLifecycleConfig",
    "SyncUuidFeatureVerifier",
    "SyncVectorResidualVerifier",
    "_arrow_spec_table",
    "_as_json_obj",
    "_assert_sql_result_rows_affected",
    "_async_drop_table",
    "_contract_rows_to_arrow",
    "_delete_by_name_sql",
    "_em_table",
    "_execute_async",
    "_execute_sync",
    "_lower_keys",
    "_pc_table",
    "_reports_execute_rows_affected",
    "_reset_contract_table_async",
    "_reset_contract_table_sync",
    "_row_parameters",
    "_rowcount_policy",
    "_seed_async",
    "_seed_sync",
    "_sqlglot_dialect",
    "_sync_drop_table",
    "_update_value_sql",
    "_with_table",
    "dispatch_async_extra_assertions",
    "dispatch_sync_extra_assertions",
    "drop_dialect_table_async",
    "drop_dialect_table_sync",
    "get_async_connect_time_settings_verifier",
    "get_async_uuid_feature_verifier",
    "get_sync_connect_time_settings_verifier",
    "get_sync_uuid_feature_verifier",
    "known_extra_assertion_keys",
    "register_async_connect_time_settings_verifier",
    "register_async_extra_assertion",
    "register_async_table_dropper",
    "register_async_uuid_feature_verifier",
    "register_async_vector_residual_verifier",
    "register_sync_connect_time_settings_verifier",
    "register_sync_extra_assertion",
    "register_sync_table_dropper",
    "register_sync_uuid_feature_verifier",
    "register_sync_vector_residual_verifier",
    "run_async_vector_residuals",
    "run_sync_vector_residuals",
    "validate_extra_assertions",
)
