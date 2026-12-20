"""Apache Arrow export, streaming, Polars, and adapter-specific Arrow contract behaviors."""

from typing import TYPE_CHECKING, cast

import pytest

from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._schema import ContractRow, ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _seed_async,
    _seed_sync,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
)

if TYPE_CHECKING:
    from sqlspec.typing import ArrowRecordBatch


def assert_sync_arrow_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers return Arrow tables, batches, filtered, and empty results."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    import pyarrow as pa

    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(sync_driver, (ContractRow("a", 1), ContractRow("b", 2), ContractRow("c", 3)), table, case)

    table_result = sync_driver.select_to_arrow(table.select_ordered_sql)
    assert isinstance(table_result.data, pa.Table)
    assert table_result.rows_affected == 3
    assert table_result.data.column("name").to_pylist() == ["a", "b", "c"]

    batch_result = sync_driver.select_to_arrow(table.select_ordered_sql, return_format="batch")
    assert isinstance(batch_result.data, pa.RecordBatch)
    assert batch_result.rows_affected == 3

    filtered = sync_driver.select_to_arrow(table.select_by_name_qmark_sql, ("b",))
    assert filtered.rows_affected == 1
    assert filtered.data.column("value").to_pylist() == [2]

    empty = sync_driver.select_to_arrow(table.select_by_name_qmark_sql, ("missing",))
    assert empty.rows_affected == 0

    _assert_sync_arrow_streaming(sync_driver, case, table)
    _assert_sync_arrow_native_only(sync_driver, case, table)


async def assert_async_arrow_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers return Arrow tables, batches, filtered, and empty results."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    import pyarrow as pa

    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(async_driver, (ContractRow("a", 1), ContractRow("b", 2), ContractRow("c", 3)), table, case)

    table_result = await async_driver.select_to_arrow(table.select_ordered_sql)
    assert isinstance(table_result.data, pa.Table)
    assert table_result.rows_affected == 3
    assert table_result.data.column("name").to_pylist() == ["a", "b", "c"]

    batch_result = await async_driver.select_to_arrow(table.select_ordered_sql, return_format="batch")
    assert isinstance(batch_result.data, pa.RecordBatch)
    assert batch_result.rows_affected == 3

    filtered = await async_driver.select_to_arrow(table.select_by_name_qmark_sql, ("b",))
    assert filtered.rows_affected == 1
    assert filtered.data.column("value").to_pylist() == [2]

    empty = await async_driver.select_to_arrow(table.select_by_name_qmark_sql, ("missing",))
    assert empty.rows_affected == 0

    await _assert_async_arrow_streaming(async_driver, case, table)
    await _assert_async_arrow_native_only(async_driver, case, table)


def _assert_batch_rows(batches: "list[ArrowRecordBatch]", expected_rows: int, *, batch_size: int, exact: bool) -> None:
    batch_sizes = [batch.num_rows for batch in batches]
    assert sum(batch_sizes) == expected_rows
    if exact:
        assert batch_sizes
        assert all(size <= batch_size for size in batch_sizes)
        assert all(size == batch_size for size in batch_sizes[:-1])


def _assert_reader_rows_affected(case: DriverCase, rows_affected: int, expected_rows: int) -> None:
    if case.arrow_reader_reports_rows_affected:
        assert rows_affected == expected_rows
        return
    assert rows_affected == -1


def _assert_sync_arrow_streaming(driver: SyncContractDriver, case: DriverCase, table: ContractTable) -> None:
    """Assert native Arrow streaming formats for adapters that advertise them."""
    if not case.supports_arrow_streaming:
        return
    import pyarrow as pa

    batch_size = 2
    reader_result = driver.select_to_arrow(table.select_ordered_sql, return_format="reader", batch_size=batch_size)
    assert isinstance(reader_result.data, pa.RecordBatchReader)
    _assert_reader_rows_affected(case, reader_result.rows_affected, 3)
    assert reader_result.data.read_all().column("name").to_pylist() == ["a", "b", "c"]

    batches_result = driver.select_to_arrow(table.select_ordered_sql, return_format="batches", batch_size=batch_size)
    assert isinstance(batches_result.data, list)
    _assert_batch_rows(batches_result.data, 3, batch_size=batch_size, exact=case.arrow_reader_honors_batch_size)


async def _assert_async_arrow_streaming(driver: AsyncContractDriver, case: DriverCase, table: ContractTable) -> None:
    """Assert native Arrow streaming formats for async adapters that advertise them."""
    if not case.supports_arrow_streaming:
        return
    import pyarrow as pa

    batch_size = 2
    reader_result = await driver.select_to_arrow(
        table.select_ordered_sql, return_format="reader", batch_size=batch_size
    )
    assert isinstance(reader_result.data, pa.RecordBatchReader)
    _assert_reader_rows_affected(case, reader_result.rows_affected, 3)
    assert reader_result.data.read_all().column("name").to_pylist() == ["a", "b", "c"]

    batches_result = await driver.select_to_arrow(
        table.select_ordered_sql, return_format="batches", batch_size=batch_size
    )
    assert isinstance(batches_result.data, list)
    _assert_batch_rows(batches_result.data, 3, batch_size=batch_size, exact=case.arrow_reader_honors_batch_size)


def _assert_sync_arrow_native_only(driver: SyncContractDriver, case: DriverCase, table: ContractTable) -> None:
    """Assert native_only direction for Arrow-capable sync adapters."""
    from sqlspec.exceptions import ImproperConfigurationError

    if case.supports_native_arrow:
        result = driver.select_to_arrow(table.select_ordered_sql, native_only=True)
        assert result.rows_affected == 3
        return
    with pytest.raises(ImproperConfigurationError):
        driver.select_to_arrow(table.select_ordered_sql, native_only=True)


async def _assert_async_arrow_native_only(driver: AsyncContractDriver, case: DriverCase, table: ContractTable) -> None:
    """Assert native_only direction for Arrow-capable async adapters."""
    from sqlspec.exceptions import ImproperConfigurationError

    if case.supports_native_arrow:
        result = await driver.select_to_arrow(table.select_ordered_sql, native_only=True)
        assert result.rows_affected == 3
        return
    with pytest.raises(ImproperConfigurationError):
        await driver.select_to_arrow(table.select_ordered_sql, native_only=True)


_ARROW_LARGE_ROW_COUNT = 1000


def assert_sync_arrow_extras_contract(driver: object, case: DriverCase) -> None:
    """Assert sync Arrow output preserves NULLs and scales to a large result set."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    import pyarrow as pa

    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    _seed_sync(sync_driver, (ContractRow("a", 1, None), ContractRow("b", 2, "noted")), table, case)
    null_result = sync_driver.select_to_arrow(table.select_ordered_sql)
    assert isinstance(null_result.data, pa.Table)
    assert null_result.data.column("note").to_pylist() == [None, "noted"]

    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    _seed_sync(sync_driver, tuple(ContractRow(f"n{i}", i) for i in range(1, _ARROW_LARGE_ROW_COUNT + 1)), table, case)
    large_result = sync_driver.select_to_arrow(table.select_ordered_sql)
    assert large_result.rows_affected == _ARROW_LARGE_ROW_COUNT
    assert sum(large_result.data.column("value").to_pylist()) == sum(range(1, _ARROW_LARGE_ROW_COUNT + 1))


async def assert_async_arrow_extras_contract(driver: object, case: DriverCase) -> None:
    """Assert async Arrow output preserves NULLs and scales to a large result set."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    import pyarrow as pa

    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    await _seed_async(async_driver, (ContractRow("a", 1, None), ContractRow("b", 2, "noted")), table, case)
    null_result = await async_driver.select_to_arrow(table.select_ordered_sql)
    assert isinstance(null_result.data, pa.Table)
    assert null_result.data.column("note").to_pylist() == [None, "noted"]

    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    await _seed_async(
        async_driver, tuple(ContractRow(f"n{i}", i) for i in range(1, _ARROW_LARGE_ROW_COUNT + 1)), table, case
    )
    large_result = await async_driver.select_to_arrow(table.select_ordered_sql)
    assert large_result.rows_affected == _ARROW_LARGE_ROW_COUNT
    assert sum(large_result.data.column("value").to_pylist()) == sum(range(1, _ARROW_LARGE_ROW_COUNT + 1))


def assert_sync_arrow_polars_contract(driver: object, case: DriverCase) -> None:
    """Assert sync Arrow results convert to a Polars DataFrame."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    pytest.importorskip("polars")

    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(sync_driver, (ContractRow("a", 1), ContractRow("b", 2)), table, case)

    frame = sync_driver.select_to_arrow(table.select_ordered_sql).to_polars()
    assert len(frame) == 2
    assert frame["name"].to_list() == ["a", "b"]


async def assert_async_arrow_polars_contract(driver: object, case: DriverCase) -> None:
    """Assert async Arrow results convert to a Polars DataFrame."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    pytest.importorskip("polars")

    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(async_driver, (ContractRow("a", 1), ContractRow("b", 2)), table, case)

    frame = (await async_driver.select_to_arrow(table.select_ordered_sql)).to_polars()
    assert len(frame) == 2
    assert frame["name"].to_list() == ["a", "b"]


ARROW_SPECIFICS_SCOPE = "arrow_specifics"


def assert_sync_arrow_specifics_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-specific Arrow proofs (type preservation, codecs, load), if any."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    dispatch_sync_extra_assertions(driver, case, ARROW_SPECIFICS_SCOPE)


async def assert_async_arrow_specifics_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-specific Arrow proofs (type preservation, codecs, load), if any."""
    if not case.supports_arrow:
        pytest.skip(f"{case.adapter} has no verified Arrow support")
    await dispatch_async_extra_assertions(driver, case, ARROW_SPECIFICS_SCOPE)


__all__ = (
    "ARROW_SPECIFICS_SCOPE",
    "assert_async_arrow_contract",
    "assert_async_arrow_extras_contract",
    "assert_async_arrow_polars_contract",
    "assert_async_arrow_specifics_contract",
    "assert_sync_arrow_contract",
    "assert_sync_arrow_extras_contract",
    "assert_sync_arrow_polars_contract",
    "assert_sync_arrow_specifics_contract",
)
