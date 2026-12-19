"""Unit tests for the CockroachDB asyncpg cache-hit executor."""

from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.adapters.cockroach_asyncpg.core import default_statement_config, execute_cache_hit
from sqlspec.core import OperationProfile, ParameterProfile, ProcessedState
from sqlspec.core.cache import CachedQuery


def _cached(compiled_sql: str, operation_type: Any, *, returns_rows: bool, param_count: int = 0) -> CachedQuery:
    return CachedQuery(
        compiled_sql=compiled_sql,
        parameter_profile=ParameterProfile(),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type=operation_type,
        operation_profile=OperationProfile(
            returns_rows=returns_rows, modifies_rows=not returns_rows, is_read_only=returns_rows
        ),
        param_count=param_count,
        processed_state=ProcessedState(
            compiled_sql=compiled_sql, execution_parameters=[], operation_type=operation_type
        ),
    )


@pytest.mark.parametrize(
    ("driver_features", "returns_rows"),
    [
        ({"read_only_session": True}, True),
        ({"read_only_session": True}, False),
        ({"enable_follower_reads": True}, True),
    ],
    ids=["read-only-session-read", "read-only-session-write", "follower-read"],
)
async def test_execute_cache_hit_declines_follower_and_read_only_sessions(
    driver_features: "dict[str, Any]", returns_rows: bool
) -> None:
    """Statements that need a follower-read transaction or a read-only check are declined untouched."""
    connection = MagicMock()
    connection.fetch = AsyncMock()
    connection.execute = AsyncMock()
    cached = _cached("SELECT 1", "SELECT" if returns_rows else "UPDATE", returns_rows=returns_rows)

    result = await execute_cache_hit(connection, "SELECT 1", (), cached, default_statement_config, driver_features)

    assert result is None
    connection.fetch.assert_not_awaited()
    connection.execute.assert_not_awaited()


async def test_execute_cache_hit_runs_writes_on_follower_read_sessions() -> None:
    """A modifying statement on a follower-read session executes directly."""
    connection = MagicMock()
    connection.execute = AsyncMock(return_value="DELETE 4")
    cached = _cached("DELETE FROM items", "DELETE", returns_rows=False)

    result = await execute_cache_hit(
        connection, "DELETE FROM items", (), cached, default_statement_config, {"enable_follower_reads": True}
    )

    assert result is not None
    assert result.rows_affected == 4
