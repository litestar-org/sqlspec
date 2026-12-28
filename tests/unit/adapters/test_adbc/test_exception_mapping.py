"""ADBC exception mapping for Arrow conversion and DuckDB I/O failures."""

from pathlib import Path
from typing import Any

import pytest

from sqlspec.adapters.adbc import AdbcConfig
from sqlspec.exceptions import DataError, OperationalError
from sqlspec.utils.module_loader import import_optional


@pytest.fixture
def adbc_sqlite_session() -> "Any":
    config = AdbcConfig(connection_config={"driver_name": "adbc_driver_sqlite", "uri": ":memory:"})
    with config.provide_session() as session:
        yield session


@pytest.mark.parametrize("parameter", [[1, "x"], object()], ids=["nested-list", "object"])
def test_adbc_arrow_errors_map_to_data_error(adbc_sqlite_session: "Any", parameter: object) -> None:
    with pytest.raises(DataError, match="could not convert"):
        adbc_sqlite_session.execute("select ? as v", [parameter])


def test_adbc_arrow_errors_map_to_data_error_for_mixed_many(adbc_sqlite_session: "Any") -> None:
    adbc_sqlite_session.execute("create table t(a, b)")

    with pytest.raises(DataError, match="could not convert"):
        adbc_sqlite_session.execute_many("insert into t values (?, ?)", [(1, "a"), ("b", 2)])


def test_adbc_duckdb_io_error_maps_to_operational_error(tmp_path: Path) -> None:
    """Live DuckDB ADBC COPY IO Error with INVALID_ARGUMENT maps to OperationalError."""
    if import_optional("adbc_driver_duckdb") is None:
        pytest.skip("adbc_driver_duckdb not installed")
    missing_target = tmp_path / "missing_dir" / "profile.txt"
    config = AdbcConfig(connection_config={"driver_name": "duckdb", "uri": ":memory:"})
    with config.provide_session() as session, pytest.raises(OperationalError, match="IO Error"):
        session.execute(f"COPY (SELECT 1) TO '{missing_target.as_posix()}'")
