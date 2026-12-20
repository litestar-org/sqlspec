"""Shared transaction semantics, savepoint, row-locking, and nested transaction contracts."""

import pytest

from tests.integration.adapters._shared._cases import (
    DriverCaseContext,
    async_driver_params_with,
    sync_driver_params_with,
)
from tests.integration.adapters._shared.behaviors.transactions import (
    assert_async_for_update_contract,
    assert_async_nested_transaction_contract,
    assert_async_savepoint_round_trip_contract,
    assert_async_savepoint_unsafe_name_contract,
    assert_async_transaction_semantics_contract,
    assert_sync_for_update_contract,
    assert_sync_nested_transaction_contract,
    assert_sync_savepoint_round_trip_contract,
    assert_sync_savepoint_unsafe_name_contract,
    assert_sync_transaction_semantics_contract,
)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_transactions"), indirect=True)
def test_sync_transaction_semantics_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers roll back caller work, commit durable work, and preserve outer stack ownership."""
    assert_sync_transaction_semantics_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_transactions"), indirect=True
)
async def test_async_transaction_semantics_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers roll back caller work, commit durable work, and preserve outer stack ownership."""
    await assert_async_transaction_semantics_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_savepoints"), indirect=True)
def test_sync_savepoint_unsafe_name_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers reject unsafe savepoint names before sending SQL to the database."""
    assert_sync_savepoint_unsafe_name_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_savepoints"), indirect=True)
async def test_async_savepoint_unsafe_name_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers reject unsafe savepoint names before sending SQL to the database."""
    await assert_async_savepoint_unsafe_name_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_savepoints"), indirect=True)
def test_sync_savepoint_round_trip_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers roll back only work after a savepoint and commit later work."""
    assert_sync_savepoint_round_trip_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_savepoints"), indirect=True)
async def test_async_savepoint_round_trip_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers roll back only work after a savepoint and commit later work."""
    await assert_async_savepoint_round_trip_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_for_update"), indirect=True)
def test_sync_for_update_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers that support row locking honor FOR UPDATE / SKIP LOCKED / FOR SHARE."""
    assert_sync_for_update_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_for_update"), indirect=True)
async def test_async_for_update_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers that support row locking honor FOR UPDATE / SKIP LOCKED / FOR SHARE."""
    await assert_async_for_update_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_transactions"), indirect=True)
def test_sync_nested_transaction_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync services and drivers nest transaction blocks through savepoints or refuse clearly."""
    assert_sync_nested_transaction_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_transactions"), indirect=True
)
async def test_async_nested_transaction_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async services and drivers nest transaction blocks through savepoints or refuse clearly."""
    await assert_async_nested_transaction_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


__all__ = (
    "test_async_for_update_contract",
    "test_async_nested_transaction_contract",
    "test_async_savepoint_round_trip_contract",
    "test_async_savepoint_unsafe_name_contract",
    "test_async_transaction_semantics_contract",
    "test_sync_for_update_contract",
    "test_sync_nested_transaction_contract",
    "test_sync_savepoint_round_trip_contract",
    "test_sync_savepoint_unsafe_name_contract",
    "test_sync_transaction_semantics_contract",
)
