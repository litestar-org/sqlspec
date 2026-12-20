"""Shared Arrow, row-streaming, bulk-ingest, and storage-bridge contracts."""

from pathlib import Path
from typing import TYPE_CHECKING

import pytest

from sqlspec.typing import FSSPEC_INSTALLED, PYARROW_INSTALLED
from tests.integration.adapters._shared._cases import (
    DriverCaseContext,
    async_driver_params_with,
    async_driver_params_with_extra_scope,
    async_driver_params_without,
    sync_driver_params_with,
    sync_driver_params_with_extra_scope,
    sync_driver_params_without,
)
from tests.integration.adapters._shared.behaviors.arrow import (
    assert_async_arrow_contract,
    assert_async_arrow_extras_contract,
    assert_async_arrow_polars_contract,
    assert_async_arrow_specifics_contract,
    assert_sync_arrow_contract,
    assert_sync_arrow_extras_contract,
    assert_sync_arrow_polars_contract,
    assert_sync_arrow_specifics_contract,
)
from tests.integration.adapters._shared.behaviors.storage import (
    assert_async_load_from_records_contract,
    assert_async_native_bulk_ingest_contract,
    assert_async_select_to_storage_local_contract,
    assert_async_storage_bridge_local_contract,
    assert_async_storage_bridge_rustfs_contract,
    assert_sync_load_from_records_contract,
    assert_sync_native_bulk_ingest_contract,
    assert_sync_select_to_storage_local_contract,
    assert_sync_storage_bridge_local_contract,
    assert_sync_storage_bridge_rustfs_contract,
)
from tests.integration.adapters._shared.behaviors.streaming import (
    assert_async_streaming_contract,
    assert_async_streaming_unsupported_contract,
    assert_sync_streaming_contract,
    assert_sync_streaming_unsupported_contract,
)

if TYPE_CHECKING:
    from pytest_databases.docker.rustfs import RustfsService


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_arrow"), indirect=True)
def test_sync_arrow_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers return Arrow tables, batches, filtered, and empty results."""
    assert_sync_arrow_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_arrow"), indirect=True)
async def test_async_arrow_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers return Arrow tables, batches, filtered, and empty results."""
    await assert_async_arrow_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_arrow"), indirect=True)
def test_sync_arrow_extras_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync Arrow output preserves NULLs and scales to a large result set."""
    assert_sync_arrow_extras_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_arrow"), indirect=True)
async def test_async_arrow_extras_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async Arrow output preserves NULLs and scales to a large result set."""
    await assert_async_arrow_extras_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_arrow"), indirect=True)
def test_sync_arrow_polars_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync Arrow results convert to a Polars DataFrame."""
    assert_sync_arrow_polars_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_arrow"), indirect=True)
async def test_async_arrow_polars_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async Arrow results convert to a Polars DataFrame."""
    await assert_async_arrow_polars_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with_extra_scope("arrow_specifics"), indirect=True
)
def test_sync_arrow_specifics_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers run folded driver-specific Arrow proofs (type preservation, codecs, load)."""
    assert_sync_arrow_specifics_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with_extra_scope("arrow_specifics"), indirect=True
)
async def test_async_arrow_specifics_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers run folded driver-specific Arrow proofs (type preservation, codecs, load)."""
    await assert_async_arrow_specifics_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_native_row_streaming"), indirect=True
)
def test_sync_streaming_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers stream dict rows in bounded chunks with cleanup guarantees."""
    assert_sync_streaming_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_native_row_streaming"), indirect=True
)
async def test_async_streaming_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers stream dict rows in bounded chunks with cleanup guarantees."""
    await assert_async_streaming_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_without("supports_native_row_streaming"), indirect=True
)
def test_sync_streaming_unsupported_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers without native streaming raise unless eager fallback is requested."""
    assert_sync_streaming_unsupported_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_without("supports_native_row_streaming"), indirect=True
)
async def test_async_streaming_unsupported_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers without native streaming raise unless eager fallback is requested."""
    await assert_async_streaming_unsupported_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_native_bulk_ingest"), indirect=True
)
def test_sync_native_bulk_ingest_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers honor row-count fidelity, overwrite/append, and error surfacing."""
    assert_sync_native_bulk_ingest_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_native_bulk_ingest"), indirect=True
)
async def test_async_native_bulk_ingest_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers honor row-count fidelity, overwrite/append, and error surfacing."""
    await assert_async_native_bulk_ingest_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_load_from_records"), indirect=True
)
def test_sync_load_from_records_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers ingest dict + positional records and validate input."""
    assert_sync_load_from_records_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_load_from_records"), indirect=True
)
async def test_async_load_from_records_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers ingest dict + positional records and validate input."""
    await assert_async_load_from_records_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_arrow", "supports_storage_bridge"), indirect=True
)
def test_sync_select_to_storage_local_contract(sync_capability_driver_case: DriverCaseContext, tmp_path: Path) -> None:
    """Sync drivers stream multi-chunk and empty parameterized queries to local Parquet."""
    assert_sync_select_to_storage_local_contract(
        sync_capability_driver_case.driver, sync_capability_driver_case.case, tmp_path
    )


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_arrow", "supports_storage_bridge"), indirect=True
)
async def test_async_select_to_storage_local_contract(
    async_capability_driver_case: DriverCaseContext, tmp_path: Path
) -> None:
    """Async drivers stream multi-chunk and empty parameterized queries to local Parquet."""
    await assert_async_select_to_storage_local_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case, tmp_path
    )


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_storage_bridge"), indirect=True
)
def test_sync_storage_bridge_local_contract(sync_capability_driver_case: DriverCaseContext, tmp_path: Path) -> None:
    """Sync drivers round-trip Arrow and local parquet through the storage bridge."""
    assert_sync_storage_bridge_local_contract(
        sync_capability_driver_case.driver, sync_capability_driver_case.case, tmp_path
    )


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_storage_bridge"), indirect=True
)
async def test_async_storage_bridge_local_contract(
    async_capability_driver_case: DriverCaseContext, tmp_path: Path
) -> None:
    """Async drivers round-trip Arrow and local parquet through the storage bridge."""
    await assert_async_storage_bridge_local_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case, tmp_path
    )


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec not installed")
@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_storage_bridge"), indirect=True
)
def test_sync_storage_bridge_rustfs_contract(
    sync_capability_driver_case: DriverCaseContext, rustfs_service: "RustfsService", rustfs_bucket_name: str
) -> None:
    """Sync drivers round-trip a SELECT through RustFS object storage."""
    assert_sync_storage_bridge_rustfs_contract(
        sync_capability_driver_case.driver, sync_capability_driver_case.case, rustfs_service, rustfs_bucket_name
    )


@pytest.mark.skipif(not FSSPEC_INSTALLED, reason="fsspec not installed")
@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_storage_bridge"), indirect=True
)
async def test_async_storage_bridge_rustfs_contract(
    async_capability_driver_case: DriverCaseContext, rustfs_service: "RustfsService", rustfs_bucket_name: str
) -> None:
    """Async drivers round-trip a SELECT through RustFS object storage."""
    await assert_async_storage_bridge_rustfs_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case, rustfs_service, rustfs_bucket_name
    )


__all__ = (
    "test_async_arrow_contract",
    "test_async_arrow_extras_contract",
    "test_async_arrow_polars_contract",
    "test_async_arrow_specifics_contract",
    "test_async_load_from_records_contract",
    "test_async_native_bulk_ingest_contract",
    "test_async_select_to_storage_local_contract",
    "test_async_storage_bridge_local_contract",
    "test_async_storage_bridge_rustfs_contract",
    "test_async_streaming_contract",
    "test_async_streaming_unsupported_contract",
    "test_sync_arrow_contract",
    "test_sync_arrow_extras_contract",
    "test_sync_arrow_polars_contract",
    "test_sync_arrow_specifics_contract",
    "test_sync_load_from_records_contract",
    "test_sync_native_bulk_ingest_contract",
    "test_sync_select_to_storage_local_contract",
    "test_sync_storage_bridge_local_contract",
    "test_sync_storage_bridge_rustfs_contract",
    "test_sync_streaming_contract",
    "test_sync_streaming_unsupported_contract",
)
