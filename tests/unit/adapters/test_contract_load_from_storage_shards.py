"""load_from_storage loads every shard of a multi-file source on adapters that override it."""

from inspect import isawaitable
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from sqlspec.driver import AsyncDriverAdapterBase

_CAPABILITIES = {
    "arrow_import_enabled": True,
    "arrow_export_enabled": True,
    "parquet_import_enabled": True,
    "parquet_export_enabled": True,
    "partition_strategies": [],
}
_DRIVERS = [
    ("sqlspec.adapters.spanner.driver", "SpannerSyncDriver"),
    ("sqlspec.adapters.spanner.driver", "SpannerAsyncDriver"),
    ("sqlspec.adapters.sybase.driver", "SybaseDriver"),
    ("sqlspec.adapters.sqlanywhere.driver", "SqlanywhereDriver"),
    ("sqlspec.adapters.teradata.driver", "TeradataDriver"),
    ("sqlspec.adapters.pymssql.driver", "PymssqlDriver"),
    ("sqlspec.adapters.oracledb.driver", "OracleSyncDriver"),
    ("sqlspec.adapters.oracledb.driver", "OracleAsyncDriver"),
]


def _driver_class(module_name: str, class_name: str) -> Any:
    module = pytest.importorskip(module_name)
    return getattr(module, class_name)


@pytest.fixture
def shard_dir(tmp_path: Path) -> Path:
    pq.write_table(pa.table({"id": [1, 2]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": [3, 4]}), tmp_path / "b.parquet")
    return tmp_path


@pytest.mark.anyio
@pytest.mark.parametrize(("module_name", "class_name"), _DRIVERS, ids=[name for _, name in _DRIVERS])
@pytest.mark.parametrize("shape", ["glob", "list", "directory", "single"])
async def test_load_from_storage_loads_every_shard(
    module_name: str, class_name: str, shape: str, shard_dir: Path
) -> None:
    driver_cls = _driver_class(module_name, class_name)
    sources: dict[str, Any] = {
        "glob": str(shard_dir / "*.parquet"),
        "list": [str(shard_dir / "a.parquet"), str(shard_dir / "b.parquet")],
        "directory": f"{shard_dir}/",
        "single": str(shard_dir / "a.parquet"),
    }
    loaded: list[int] = []

    driver = driver_cls(connection=MagicMock(), driver_features={"storage_capabilities": _CAPABILITIES})

    async def fake_async_load(self: Any, table: str, data: Any, **_: Any) -> Any:
        loaded.append(data.num_rows)
        return MagicMock(telemetry={})

    def fake_sync_load(self: Any, table: str, data: Any, **_: Any) -> Any:
        loaded.append(data.num_rows)
        return MagicMock(telemetry={})

    fake_load: Any = fake_async_load if isinstance(driver, AsyncDriverAdapterBase) else fake_sync_load
    with patch.object(driver_cls, "load_from_arrow", fake_load):
        result = driver.load_from_storage("t", sources[shape], file_format="parquet")
        if isawaitable(result):
            await result

    assert sorted(loaded) == ([2] if shape == "single" else [2, 2])
