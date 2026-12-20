"""EXPLAIN plan and dialect-modifier contract behaviors."""

from typing import cast

import pytest

from sqlspec import SQLResult
from tests.integration.adapters._shared._assertions import assert_sql_result
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._inputs import ExplainCase
from tests.integration.adapters._shared._schema import ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _sqlglot_dialect,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
)

EMPTY_PLAN_CASES: "frozenset[tuple[str, str]]" = frozenset({("sqlite", "insert")})


def _explain_skip_reason(case: DriverCase) -> str:
    if case.unsupported_explain_reason is not None:
        return case.unsupported_explain_reason
    return f"{case.adapter} ({case.dialect}) has no verified EXPLAIN support"


def _expects_plan_rows(case: DriverCase, explain_case: ExplainCase) -> bool:
    """Whether the database returns plan rows for this driver and artifact."""
    return (case.dialect, explain_case.id) not in EMPTY_PLAN_CASES


def _assert_explain_plan(result: "SQLResult", case: DriverCase, explain_case: ExplainCase) -> None:
    """Assert the driver surfaced the plan the database produced."""
    assert result.data is not None
    if _expects_plan_rows(case, explain_case):
        assert result.data, (
            f"{case.id} discarded the plan for the {explain_case.id!r} EXPLAIN artifact; "
            f"expected plan rows, got {result.data!r}"
        )


def assert_sync_explain_contract(driver: object, case: DriverCase, explain_case: ExplainCase) -> None:
    """Assert sync drivers execute one EXPLAIN artifact and return plan rows."""
    if not case.supports_explain:
        pytest.skip(_explain_skip_reason(case))
    sync_driver = cast("SyncContractDriver", driver)
    result = assert_sql_result(sync_driver.execute(explain_case.build(case.table, _sqlglot_dialect(case))))
    _assert_explain_plan(result, case, explain_case)


async def assert_async_explain_contract(driver: object, case: DriverCase, explain_case: ExplainCase) -> None:
    """Assert async drivers execute one EXPLAIN artifact and return plan rows."""
    if not case.supports_explain:
        pytest.skip(_explain_skip_reason(case))
    async_driver = cast("AsyncContractDriver", driver)
    result = assert_sql_result(await async_driver.execute(explain_case.build(case.table, _sqlglot_dialect(case))))
    _assert_explain_plan(result, case, explain_case)


EXPLAIN_MODIFIERS_SCOPE = "explain_modifiers"


def _explain_select_sql(table: ContractTable) -> str:
    return f"SELECT name, value FROM {table.name}"


def _assert_sync_explain_artifacts(driver: object, artifacts: "list[object]") -> None:
    sync_driver = cast("SyncContractDriver", driver)
    for artifact in artifacts:
        result = assert_sql_result(sync_driver.execute(artifact))
        assert result.data is not None


async def _assert_async_explain_artifacts(driver: object, artifacts: "list[object]") -> None:
    async_driver = cast("AsyncContractDriver", driver)
    for artifact in artifacts:
        result = assert_sql_result(await async_driver.execute(artifact))
        assert result.data is not None


def assert_sync_explain_modifiers_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded dialect-specific EXPLAIN modifier proofs, if any."""
    dispatch_sync_extra_assertions(driver, case, EXPLAIN_MODIFIERS_SCOPE)


async def assert_async_explain_modifiers_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded dialect-specific EXPLAIN modifier proofs, if any."""
    await dispatch_async_extra_assertions(driver, case, EXPLAIN_MODIFIERS_SCOPE)


__all__ = (
    "EMPTY_PLAN_CASES",
    "EXPLAIN_MODIFIERS_SCOPE",
    "_assert_async_explain_artifacts",
    "_assert_sync_explain_artifacts",
    "_explain_select_sql",
    "assert_async_explain_contract",
    "assert_async_explain_modifiers_contract",
    "assert_sync_explain_contract",
    "assert_sync_explain_modifiers_contract",
)
