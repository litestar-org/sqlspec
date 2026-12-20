"""Shared GizmoSQL ADBC integration contracts and backend-specific dialect checks."""

from typing import TYPE_CHECKING, TypeAlias

import pytest

from sqlspec.adapters.adbc.core import detect_dialect
from sqlspec.exceptions import UniqueViolationError
from tests.integration.adapters._shared import install_shared_tests
from tests.integration.fixtures.adbc import xfail_if_driver_missing

if TYPE_CHECKING:
    from sqlspec.adapters.adbc import AdbcConfig, AdbcDriver

install_shared_tests(globals(), "gizmosql")

SQLITE_FLIGHTSQL_RESULT_XFAIL = (
    "GizmoSQL SQLite currently returns inconsistent Flight SQL ADBC result schemas for SELECT statements"
)
DUCKDB_DUPLICATE_KEY_XFAIL = (
    "GizmoSQL DuckDB currently acknowledges duplicate-key writes without surfacing a constraint error"
)

GizmoSQLConfigCase: TypeAlias = tuple["AdbcConfig", str]


@pytest.fixture(
    params=[
        pytest.param(("adbc_gizmosql_config", "duckdb"), id="duckdb"),
        pytest.param(
            ("adbc_gizmosql_sqlite_config", "sqlite"), id="sqlite", marks=pytest.mark.xdist_group("gizmosql_sqlite")
        ),
    ]
)
def gizmosql_config_case(request: pytest.FixtureRequest) -> GizmoSQLConfigCase:
    """Return a GizmoSQL config and expected backend dialect."""
    fixture_name, expected_dialect = request.param
    return request.getfixturevalue(fixture_name), expected_dialect


@pytest.mark.adbc
@pytest.mark.xdist_group("gizmosql")
@xfail_if_driver_missing
def test_gizmosql_provides_connection_and_session(gizmosql_config_case: GizmoSQLConfigCase) -> None:
    """GizmoSQL configs provide raw ADBC connections and SQLSpec sessions for both backends."""
    from sqlspec.adapters.adbc import AdbcDriver

    config, expected_dialect = gizmosql_config_case

    with config.provide_connection() as connection:
        assert connection is not None
        assert detect_dialect(connection) == expected_dialect

    with config.provide_session() as session:
        assert isinstance(session, AdbcDriver)
        assert session.dialect == expected_dialect


@pytest.mark.adbc
@pytest.mark.xdist_group("gizmosql_sqlite")
@pytest.mark.xfail(reason=SQLITE_FLIGHTSQL_RESULT_XFAIL, strict=False)
@xfail_if_driver_missing
def test_gizmosql_sqlite_result_streams_fetch(adbc_gizmosql_sqlite_config: "AdbcConfig") -> None:
    """GizmoSQL SQLite should return stable FlightSQL result schemas."""
    with adbc_gizmosql_sqlite_config.provide_session() as session:
        result = session.execute("SELECT 1 AS value")

    assert result.data is not None
    assert result.get_data() == [{"value": 1}]


@pytest.mark.adbc
@pytest.mark.xdist_group("gizmosql")
@pytest.mark.xfail(reason=DUCKDB_DUPLICATE_KEY_XFAIL, strict=False)
@xfail_if_driver_missing
def test_gizmosql_unique_violation_maps_to_sqlspec_exception(adbc_gizmosql_session: "AdbcDriver") -> None:
    """GizmoSQL duplicate primary keys should map to UniqueViolationError."""
    adbc_gizmosql_session.execute(
        "INSERT INTO test_table_adbc (id, name, value) VALUES (?, ?, ?)", (30, "unique-one", 1)
    )

    with pytest.raises(UniqueViolationError):
        adbc_gizmosql_session.execute(
            "INSERT INTO test_table_adbc (id, name, value) VALUES (?, ?, ?)", (30, "unique-two", 2)
        )
