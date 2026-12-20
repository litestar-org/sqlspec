"""Shared CRUD, statement input, result, execute_many, script, and exception contracts."""

from typing import Any

import pytest

from sqlspec import SQL, SQLResult
from tests.integration.adapters._shared._cases import (
    DriverCase,
    DriverCaseContext,
    async_driver_params_with,
    async_driver_params_with_extra_scope,
    sync_driver_params_with,
    sync_driver_params_with_extra_scope,
)
from tests.integration.adapters._shared._inputs import (
    EXCEPTION_VIOLATION_PARAMS,
    STATEMENT_INPUT_PARAMS,
    ExceptionViolationCase,
    StatementInputCase,
)
from tests.integration.adapters._shared._schema import build_bigquery_contract_table
from tests.integration.adapters._shared.behaviors.crud import (
    assert_async_driver_basics_contract,
    assert_async_exception_contract,
    assert_async_execute_many_contract,
    assert_async_execute_many_empty_contract,
    assert_async_execute_many_input_contract,
    assert_async_execute_many_mutation_contract,
    assert_async_execute_many_specifics_contract,
    assert_async_result_contract,
    assert_async_script_error_contract,
    assert_async_script_parameter_embedding_contract,
    assert_async_statement_input_contract,
    assert_async_statement_stack_contract,
    assert_sync_driver_basics_contract,
    assert_sync_exception_contract,
    assert_sync_execute_many_contract,
    assert_sync_execute_many_empty_contract,
    assert_sync_execute_many_input_contract,
    assert_sync_execute_many_mutation_contract,
    assert_sync_execute_many_specifics_contract,
    assert_sync_result_contract,
    assert_sync_script_error_contract,
    assert_sync_script_parameter_embedding_contract,
    assert_sync_statement_input_contract,
    assert_sync_statement_stack_contract,
)
from tests.integration.adapters._shared.behaviors.types import (
    assert_async_parameter_values_are_data_contract,
    assert_sync_parameter_values_are_data_contract,
)


class _ScriptRecordingDriver:
    __slots__ = ("scripts",)

    def __init__(self) -> None:
        self.scripts: list[str] = []

    def execute_script(self, script: str) -> SQLResult:
        self.scripts.append(script)
        return SQLResult(statement=SQL(script), operation_type="SCRIPT")

    def execute(self, statement: str, *args: Any, **kwargs: Any) -> SQLResult:
        del args, kwargs
        return SQLResult(
            statement=SQL(statement),
            data=[{"name": "script1", "value": 30}, {"name": "script2", "value": 20}],
            operation_type="SELECT",
        )


def test_sync_driver_basics_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync drivers run the CRUD lifecycle and expose result column metadata."""
    assert_sync_driver_basics_contract(sync_driver_case.driver, sync_driver_case.case)


async def test_async_driver_basics_contract(async_driver_case: DriverCaseContext) -> None:
    """Async drivers run the CRUD lifecycle and expose result column metadata."""
    await assert_async_driver_basics_contract(async_driver_case.driver, async_driver_case.case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_execute_many"), indirect=True)
def test_sync_driver_execute_many_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers insert batches and return ordered rows consistently."""
    assert_sync_execute_many_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_execute_many"), indirect=True
)
async def test_async_driver_execute_many_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers insert batches and return ordered rows consistently."""
    await assert_async_execute_many_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


def test_sync_statement_stack_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync drivers execute a StatementStack sequentially and return per-operation results."""
    assert_sync_statement_stack_contract(sync_driver_case.driver, sync_driver_case.case)


async def test_async_statement_stack_contract(async_driver_case: DriverCaseContext) -> None:
    """Async drivers execute a StatementStack sequentially and return per-operation results."""
    await assert_async_statement_stack_contract(async_driver_case.driver, async_driver_case.case)


def test_driver_case_metadata_resolves_fixture(driver_case: DriverCaseContext) -> None:
    """Every driver case resolves by fixture name and carries required metadata."""
    assert driver_case.driver is not None
    assert driver_case.case.adapter
    assert driver_case.case.dialect
    assert driver_case.case.fixture_name
    assert driver_case.case.supports_execute_many or driver_case.case.supports_native_bulk_ingest


def test_sync_parameter_values_are_data_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync drivers treat parameter values strictly as data rather than SQL syntax."""
    assert_sync_parameter_values_are_data_contract(sync_driver_case.driver, sync_driver_case.case)


async def test_async_parameter_values_are_data_contract(async_driver_case: DriverCaseContext) -> None:
    """Async drivers treat parameter values strictly as data rather than SQL syntax."""
    await assert_async_parameter_values_are_data_contract(async_driver_case.driver, async_driver_case.case)


def test_sync_result_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync drivers materialize rows, scalar values, and empty results consistently."""
    assert_sync_result_contract(sync_driver_case.driver, sync_driver_case.case)


async def test_async_result_contract(async_driver_case: DriverCaseContext) -> None:
    """Async drivers materialize rows, scalar values, and empty results consistently."""
    await assert_async_result_contract(async_driver_case.driver, async_driver_case.case)


@pytest.mark.parametrize("statement_input_case", STATEMENT_INPUT_PARAMS)
def test_sync_statement_input_contract(
    sync_driver_case: DriverCaseContext, statement_input_case: StatementInputCase
) -> None:
    """Sync drivers execute every supported statement input shape consistently."""
    assert_sync_statement_input_contract(sync_driver_case.driver, sync_driver_case.case, statement_input_case)


@pytest.mark.parametrize("statement_input_case", STATEMENT_INPUT_PARAMS)
async def test_async_statement_input_contract(
    async_driver_case: DriverCaseContext, statement_input_case: StatementInputCase
) -> None:
    """Async drivers execute every supported statement input shape consistently."""
    await assert_async_statement_input_contract(async_driver_case.driver, async_driver_case.case, statement_input_case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_execute_many"), indirect=True)
def test_sync_execute_many_empty_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers treat an empty batch as a no-op with a zero row count."""
    assert_sync_execute_many_empty_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_execute_many"), indirect=True
)
async def test_async_execute_many_empty_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers treat an empty batch as a no-op with a zero row count."""
    await assert_async_execute_many_empty_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_execute_many"), indirect=True)
def test_sync_execute_many_mutation_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers batch insert, update, and delete with accurate row counts."""
    assert_sync_execute_many_mutation_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_execute_many"), indirect=True
)
async def test_async_execute_many_mutation_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers batch insert, update, and delete with accurate row counts."""
    await assert_async_execute_many_mutation_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_execute_many"), indirect=True)
def test_sync_execute_many_input_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers batch a large sequence and an is_many SQL object."""
    assert_sync_execute_many_input_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_execute_many"), indirect=True
)
async def test_async_execute_many_input_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers batch a large sequence and an is_many SQL object."""
    await assert_async_execute_many_input_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with_extra_scope("execute_many_specifics"), indirect=True
)
def test_sync_execute_many_specifics_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers run folded driver-specific execute_many proofs (arrays/JSON/edge cases)."""
    assert_sync_execute_many_specifics_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with_extra_scope("execute_many_specifics"), indirect=True
)
async def test_async_execute_many_specifics_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers run folded driver-specific execute_many proofs (arrays/JSON/edge cases)."""
    await assert_async_execute_many_specifics_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


def test_sync_script_error_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync drivers execute scripts and map generic SQL errors consistently."""
    assert_sync_script_error_contract(sync_driver_case.driver, sync_driver_case.case)


def test_bigquery_sync_script_contract_matches_emulator_safe_main_shape() -> None:
    """BigQuery script contract mirrors the adapter-local script proof from main."""
    driver = _ScriptRecordingDriver()
    case = DriverCase(
        id="bigquery-sync",
        fixture_name="contract_bigquery_driver",
        adapter="bigquery",
        dialect="bigquery",
        mode="sync",
        table=build_bigquery_contract_table("contract_items"),
        invalid_sql_error_policy="emulator_retries",
    )

    assert_sync_script_error_contract(driver, case)

    script = driver.scripts[0]
    assert "INSERT INTO contract_items (name, value)" in script
    assert "note" not in script
    assert "NULL" not in script


async def test_async_script_error_contract(async_driver_case: DriverCaseContext) -> None:
    """Async drivers execute scripts and map generic SQL errors consistently."""
    await assert_async_script_error_contract(async_driver_case.driver, async_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_execute_script"), indirect=True
)
def test_sync_script_parameter_embedding_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync script-capable drivers embed one flat payload across all statements."""
    assert_sync_script_parameter_embedding_contract(
        sync_capability_driver_case.driver, sync_capability_driver_case.case
    )


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_execute_script"), indirect=True
)
async def test_async_script_parameter_embedding_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async script-capable drivers embed one flat payload across all statements."""
    await assert_async_script_parameter_embedding_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("violation", EXCEPTION_VIOLATION_PARAMS)
@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_exception_translation"), indirect=True
)
def test_sync_exception_contract(
    sync_capability_driver_case: DriverCaseContext, violation: ExceptionViolationCase
) -> None:
    """Sync drivers normalize constraint violations to shared sqlspec exceptions."""
    assert_sync_exception_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case, violation)


@pytest.mark.parametrize("violation", EXCEPTION_VIOLATION_PARAMS)
@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_exception_translation"), indirect=True
)
async def test_async_exception_contract(
    async_capability_driver_case: DriverCaseContext, violation: ExceptionViolationCase
) -> None:
    """Async drivers normalize constraint violations to shared sqlspec exceptions."""
    await assert_async_exception_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case, violation
    )


__all__ = (
    "test_async_driver_basics_contract",
    "test_async_driver_execute_many_contract",
    "test_async_exception_contract",
    "test_async_execute_many_empty_contract",
    "test_async_execute_many_input_contract",
    "test_async_execute_many_mutation_contract",
    "test_async_execute_many_specifics_contract",
    "test_async_parameter_values_are_data_contract",
    "test_async_result_contract",
    "test_async_script_error_contract",
    "test_async_script_parameter_embedding_contract",
    "test_async_statement_input_contract",
    "test_async_statement_stack_contract",
    "test_bigquery_sync_script_contract_matches_emulator_safe_main_shape",
    "test_driver_case_metadata_resolves_fixture",
    "test_sync_driver_basics_contract",
    "test_sync_driver_execute_many_contract",
    "test_sync_exception_contract",
    "test_sync_execute_many_empty_contract",
    "test_sync_execute_many_input_contract",
    "test_sync_execute_many_mutation_contract",
    "test_sync_execute_many_specifics_contract",
    "test_sync_parameter_values_are_data_contract",
    "test_sync_result_contract",
    "test_sync_script_error_contract",
    "test_sync_script_parameter_embedding_contract",
    "test_sync_statement_input_contract",
    "test_sync_statement_stack_contract",
)
