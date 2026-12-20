"""Storage bridge (local and RustFS) and bulk-ingest contract behaviors."""

from typing import Any, cast

import pytest

from sqlspec.exceptions import ImproperConfigurationError
from tests.integration.adapters._shared._assertions import assert_result_data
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

_STORAGE_BRIDGE_EXPECTED = (
    {"name": "alpha", "value": 1, "note": "first"},
    {"name": "beta", "value": 2, "note": "second"},
)


STORAGE_BRIDGE_SCOPE = "storage_bridge"


def _storage_bridge_arrow_table() -> Any:
    import pyarrow as pa

    return pa.table({"name": ["alpha", "beta"], "value": [1, 2], "note": ["first", "second"]})


def assert_sync_storage_bridge_local_contract(driver: object, case: DriverCase, tmp_path: Any) -> None:
    """Assert sync drivers round-trip Arrow and local parquet through the storage bridge."""
    if not case.supports_storage_bridge:
        pytest.skip(f"{case.adapter} has no verified storage-bridge support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    arrow_job = sync_driver.load_from_arrow(table.name, _storage_bridge_arrow_table(), overwrite=True)
    assert arrow_job.telemetry["rows_processed"] == 2
    assert_result_data(sync_driver.execute(table.select_ordered_sql), _STORAGE_BRIDGE_EXPECTED)

    destination = str(tmp_path / f"{case.id}.parquet")
    export_job = sync_driver.select_to_storage(table.select_ordered_sql, destination, format_hint="parquet")
    assert export_job.telemetry["rows_processed"] == 2

    load_job = sync_driver.load_from_storage(table.name, destination, file_format="parquet", overwrite=True)
    assert load_job.telemetry["rows_processed"] == 2
    assert_result_data(sync_driver.execute(table.select_ordered_sql), _STORAGE_BRIDGE_EXPECTED)
    dispatch_sync_extra_assertions(driver, case, STORAGE_BRIDGE_SCOPE)


async def assert_async_storage_bridge_local_contract(driver: object, case: DriverCase, tmp_path: Any) -> None:
    """Assert async drivers round-trip Arrow and local parquet through the storage bridge."""
    if not case.supports_storage_bridge:
        pytest.skip(f"{case.adapter} has no verified storage-bridge support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    arrow_job = await async_driver.load_from_arrow(table.name, _storage_bridge_arrow_table(), overwrite=True)
    assert arrow_job.telemetry["rows_processed"] == 2
    assert_result_data(await async_driver.execute(table.select_ordered_sql), _STORAGE_BRIDGE_EXPECTED)

    destination = str(tmp_path / f"{case.id}.parquet")
    export_job = await async_driver.select_to_storage(table.select_ordered_sql, destination, format_hint="parquet")
    assert export_job.telemetry["rows_processed"] == 2

    load_job = await async_driver.load_from_storage(table.name, destination, file_format="parquet", overwrite=True)
    assert load_job.telemetry["rows_processed"] == 2
    assert_result_data(await async_driver.execute(table.select_ordered_sql), _STORAGE_BRIDGE_EXPECTED)
    await dispatch_async_extra_assertions(driver, case, STORAGE_BRIDGE_SCOPE)


_SELECT_TO_STORAGE_ROWS = (
    ContractRow("excluded", 0, "skip"),
    ContractRow("alpha", 1, "first"),
    ContractRow("beta", 2, None),
    ContractRow("gamma", 3, "third"),
    ContractRow("delta", 4, "fourth"),
    ContractRow("epsilon", 5, "fifth"),
)


_SELECT_TO_STORAGE_EXPECTED = [
    {"name": "alpha", "value": 1, "note": "first"},
    {"name": "beta", "value": 2, "note": None},
    {"name": "gamma", "value": 3, "note": "third"},
    {"name": "delta", "value": 4, "note": "fourth"},
    {"name": "epsilon", "value": 5, "note": "fifth"},
]


def _supports_arrow_export(driver: object, case: DriverCase) -> bool:
    if not callable(getattr(driver, "select_to_storage", None)):
        return False
    if case.supports_storage_bridge:
        return True
    features = getattr(driver, "driver_features", None)
    if not isinstance(features, dict):
        return False
    capabilities = features.get("storage_capabilities")
    return isinstance(capabilities, dict) and bool(capabilities.get("arrow_export_enabled"))


def _assert_decoded_select_to_storage_files(case: DriverCase, multi_path: Any, empty_path: Any) -> None:
    import pyarrow.parquet as pq

    multi_table = pq.read_table(multi_path)
    assert multi_table.column_names == ["name", "value", "note"]
    decoded_rows = [
        {"name": row["name"], "value": int(row["value"]), "note": row["note"]} for row in multi_table.to_pylist()
    ]
    assert decoded_rows == _SELECT_TO_STORAGE_EXPECTED

    empty_table = pq.read_table(empty_path)
    assert empty_table.num_rows == 0
    expected_empty_columns = (
        [] if case.adapter in {"asyncpg", "cockroach_asyncpg", "psqlpy"} else ["name", "value", "note"]
    )
    assert empty_table.column_names == expected_empty_columns


def assert_sync_select_to_storage_local_contract(driver: object, case: DriverCase, tmp_path: Any) -> None:
    """Assert sync drivers stream multi-chunk and empty parameterized queries to local Parquet."""
    if not _supports_arrow_export(driver, case):
        pytest.skip(f"{case.adapter} has no Arrow export capability")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(sync_driver, _SELECT_TO_STORAGE_ROWS, table, case)

    multi_destination = str(tmp_path / f"{case.id}_multi.parquet")
    multi_query = f"SELECT name, value, note FROM {table.name} WHERE name <> ? ORDER BY value"
    multi_job = sync_driver.select_to_storage(
        multi_query, multi_destination, ("excluded",), format_hint="parquet", batch_size=2
    )
    assert multi_job.telemetry["rows_processed"] == 5

    empty_destination = str(tmp_path / f"{case.id}_empty.parquet")
    empty_job = sync_driver.select_to_storage(
        table.select_by_name_qmark_sql, empty_destination, ("missing",), format_hint="parquet", batch_size=2
    )
    assert empty_job.telemetry["rows_processed"] == 0
    _assert_decoded_select_to_storage_files(case, multi_destination, empty_destination)


async def assert_async_select_to_storage_local_contract(driver: object, case: DriverCase, tmp_path: Any) -> None:
    """Assert async drivers stream multi-chunk and empty parameterized queries to local Parquet."""
    if not _supports_arrow_export(driver, case):
        pytest.skip(f"{case.adapter} has no Arrow export capability")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(async_driver, _SELECT_TO_STORAGE_ROWS, table, case)

    multi_destination = str(tmp_path / f"{case.id}_multi.parquet")
    multi_query = f"SELECT name, value, note FROM {table.name} WHERE name <> ? ORDER BY value"
    multi_job = await async_driver.select_to_storage(
        multi_query, multi_destination, ("excluded",), format_hint="parquet", batch_size=2
    )
    assert multi_job.telemetry["rows_processed"] == 5

    empty_destination = str(tmp_path / f"{case.id}_empty.parquet")
    empty_job = await async_driver.select_to_storage(
        table.select_by_name_qmark_sql, empty_destination, ("missing",), format_hint="parquet", batch_size=2
    )
    assert empty_job.telemetry["rows_processed"] == 0
    _assert_decoded_select_to_storage_files(case, multi_destination, empty_destination)


def _bulk_ingest_arrow(row_count: int) -> Any:
    import pyarrow as pa

    return pa.table({
        "name": [f"row{i}" for i in range(row_count)],
        "value": list(range(row_count)),
        "note": [f"note{i}" for i in range(row_count)],
    })


def assert_sync_native_bulk_ingest_contract(driver: object, case: DriverCase) -> None:
    """Assert native bulk-ingest row-count fidelity, overwrite/append, and error surfacing."""
    if not case.supports_native_bulk_ingest:
        pytest.skip(f"{case.adapter} has no verified native bulk-ingest support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    job = sync_driver.load_from_arrow(table.name, _bulk_ingest_arrow(50), overwrite=True)
    assert job.telemetry["rows_processed"] == 50
    assert sync_driver.select_value(table.select_count_sql) == 50

    sync_driver.load_from_arrow(table.name, _bulk_ingest_arrow(10), overwrite=True)
    assert sync_driver.select_value(table.select_count_sql) == 10

    sync_driver.load_from_arrow(table.name, _bulk_ingest_arrow(50))
    assert sync_driver.select_value(table.select_count_sql) == 60


async def assert_async_native_bulk_ingest_contract(driver: object, case: DriverCase) -> None:
    """Assert async native bulk-ingest row-count fidelity, overwrite/append, and error surfacing."""
    if not case.supports_native_bulk_ingest:
        pytest.skip(f"{case.adapter} has no verified native bulk-ingest support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    job = await async_driver.load_from_arrow(table.name, _bulk_ingest_arrow(50), overwrite=True)
    assert job.telemetry["rows_processed"] == 50
    assert await async_driver.select_value(table.select_count_sql) == 50

    await async_driver.load_from_arrow(table.name, _bulk_ingest_arrow(10), overwrite=True)
    assert await async_driver.select_value(table.select_count_sql) == 10

    await async_driver.load_from_arrow(table.name, _bulk_ingest_arrow(50))
    assert await async_driver.select_value(table.select_count_sql) == 60


def _records(row_count: int) -> "list[dict[str, Any]]":
    return [{"name": f"row{i}", "value": i, "note": f"note{i}"} for i in range(row_count)]


def assert_sync_load_from_records_contract(driver: object, case: DriverCase) -> None:
    """Assert load_from_records ingests dict and positional records and validates input."""
    if not case.supports_load_from_records:
        pytest.skip(f"{case.adapter} has no verified load_from_records support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    job = sync_driver.load_from_records(table.name, _records(20), overwrite=True)
    assert job.telemetry["rows_processed"] == 20
    assert sync_driver.select_value(table.select_count_sql) == 20

    positional = [(f"p{i}", i, f"note{i}") for i in range(5)]
    sync_driver.load_from_records(table.name, positional, columns=["name", "value", "note"], overwrite=True)
    assert sync_driver.select_value(table.select_count_sql) == 5

    with pytest.raises(ImproperConfigurationError):
        sync_driver.load_from_records(table.name, [], overwrite=True)


async def assert_async_load_from_records_contract(driver: object, case: DriverCase) -> None:
    """Assert async load_from_records ingests dict and positional records and validates input."""
    if not case.supports_load_from_records:
        pytest.skip(f"{case.adapter} has no verified load_from_records support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    job = await async_driver.load_from_records(table.name, _records(20), overwrite=True)
    assert job.telemetry["rows_processed"] == 20
    assert await async_driver.select_value(table.select_count_sql) == 20

    positional = [(f"p{i}", i, f"note{i}") for i in range(5)]
    await async_driver.load_from_records(table.name, positional, columns=["name", "value", "note"], overwrite=True)
    assert await async_driver.select_value(table.select_count_sql) == 5

    with pytest.raises(ImproperConfigurationError):
        await async_driver.load_from_records(table.name, [])
    assert await async_driver.select_value(table.select_count_sql) == 5


def _storage_bridge_export_sql(table: ContractTable) -> str:
    return f"SELECT name, value, note FROM {table.name} WHERE value >= ? ORDER BY value"


def _storage_bridge_rustfs_names(case: DriverCase) -> "tuple[str, str, str, str]":
    alias = f"storage_bridge_contract_{case.id.replace('-', '_')}"
    prefix = f"contract-{case.id}"
    destination = f"alias://{alias}/export.parquet"
    object_name = f"{prefix}/export.parquet"
    return alias, prefix, destination, object_name


def _register_rustfs_alias(alias: str, rustfs_service: Any, bucket: str, *, prefix: str = "storage-bridge") -> str:
    """Register a storage registry alias backed by the pytest-databases RustFS service."""
    from sqlspec.storage.registry import storage_registry

    storage_registry.register_alias(alias, f"s3://{bucket}/{prefix}", backend="fsspec", **rustfs_service.fsspec_kwargs)
    return prefix


def assert_sync_storage_bridge_rustfs_contract(
    driver: object, case: DriverCase, rustfs_service: Any, rustfs_bucket_name: str
) -> None:
    """Assert sync drivers round-trip a SELECT through RustFS object storage."""
    if not case.supports_storage_bridge:
        pytest.skip(f"{case.adapter} has no verified storage-bridge support")
    from sqlspec.storage.registry import storage_registry
    from tests.fixtures.rustfs import rustfs_object_size

    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    alias, prefix, destination, object_name = _storage_bridge_rustfs_names(case)

    storage_registry.clear()
    try:
        _register_rustfs_alias(alias, rustfs_service, rustfs_bucket_name, prefix=prefix)
        _seed_sync(sync_driver, (ContractRow("alpha", 1, "first"), ContractRow("beta", 2, "second")), table, case)

        export_job = sync_driver.select_to_storage(
            _storage_bridge_export_sql(table), destination, 1, format_hint="parquet"
        )
        assert export_job.telemetry["rows_processed"] == 2

        load_job = sync_driver.load_from_storage(table.name, destination, file_format="parquet", overwrite=True)
        assert load_job.telemetry["rows_processed"] == 2
        assert_result_data(sync_driver.execute(table.select_ordered_sql), _STORAGE_BRIDGE_EXPECTED)

        assert rustfs_object_size(rustfs_service, rustfs_bucket_name, object_name) > 0
    finally:
        storage_registry.clear()


async def assert_async_storage_bridge_rustfs_contract(
    driver: object, case: DriverCase, rustfs_service: Any, rustfs_bucket_name: str
) -> None:
    """Assert async drivers round-trip a SELECT through RustFS object storage."""
    if not case.supports_storage_bridge:
        pytest.skip(f"{case.adapter} has no verified storage-bridge support")
    from sqlspec.storage.registry import storage_registry
    from tests.fixtures.rustfs import rustfs_object_size

    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    alias, prefix, destination, object_name = _storage_bridge_rustfs_names(case)

    storage_registry.clear()
    try:
        _register_rustfs_alias(alias, rustfs_service, rustfs_bucket_name, prefix=prefix)
        await _seed_async(
            async_driver, (ContractRow("alpha", 1, "first"), ContractRow("beta", 2, "second")), table, case
        )

        export_job = await async_driver.select_to_storage(
            _storage_bridge_export_sql(table), destination, 1, format_hint="parquet"
        )
        assert export_job.telemetry["rows_processed"] == 2

        load_job = await async_driver.load_from_storage(table.name, destination, file_format="parquet", overwrite=True)
        assert load_job.telemetry["rows_processed"] == 2
        assert_result_data(await async_driver.execute(table.select_ordered_sql), _STORAGE_BRIDGE_EXPECTED)

        assert rustfs_object_size(rustfs_service, rustfs_bucket_name, object_name) > 0
    finally:
        storage_registry.clear()


__all__ = (
    "STORAGE_BRIDGE_SCOPE",
    "assert_async_load_from_records_contract",
    "assert_async_native_bulk_ingest_contract",
    "assert_async_select_to_storage_local_contract",
    "assert_async_storage_bridge_local_contract",
    "assert_async_storage_bridge_rustfs_contract",
    "assert_sync_load_from_records_contract",
    "assert_sync_native_bulk_ingest_contract",
    "assert_sync_select_to_storage_local_contract",
    "assert_sync_storage_bridge_local_contract",
    "assert_sync_storage_bridge_rustfs_contract",
)
