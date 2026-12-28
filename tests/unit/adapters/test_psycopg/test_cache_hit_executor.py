"""Unit tests for the psycopg cache-hit executors."""

import inspect
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest

from sqlspec.adapters.psycopg.core import default_statement_config, execute_cache_hit, execute_cache_hit_async
from sqlspec.core import OperationProfile, ParameterProfile, ParameterStyle, ProcessedState
from sqlspec.core.cache import CachedQuery
from sqlspec.core.parameters import ParameterInfo

pytestmark = pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])


def _cached(compiled_sql: str, operation_type: Any, *, returns_rows: bool, param_count: int = 0) -> CachedQuery:
    parameters = [
        ParameterInfo(None, ParameterStyle.POSITIONAL_PYFORMAT, position, position, "%s")
        for position in range(param_count)
    ]
    return CachedQuery(
        compiled_sql=compiled_sql,
        parameter_profile=ParameterProfile(parameters),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type=operation_type,
        operation_profile=OperationProfile(returns_rows=returns_rows, modifies_rows=not returns_rows),
        param_count=param_count,
        processed_state=ProcessedState(
            compiled_sql=compiled_sql, execution_parameters=[], operation_type=operation_type
        ),
    )


def _cursor(is_async: bool) -> MagicMock:
    cursor = MagicMock()
    if is_async:
        cursor.execute = AsyncMock()
        cursor.fetchall = AsyncMock()
        cursor.close = AsyncMock()
    return cursor


def _connection(cursor: MagicMock) -> MagicMock:
    connection = MagicMock()
    connection.cursor.return_value = cursor
    return connection


async def _execute(is_async: bool, connection: Any, sql: str, params: Any, cached: CachedQuery) -> Any:
    executor = execute_cache_hit_async if is_async else execute_cache_hit
    result = executor(connection, sql, params, cached, default_statement_config, None)
    return await result if inspect.isawaitable(result) else result


@pytest.mark.parametrize(
    ("sql", "params", "param_count"),
    [("SELECT 10 % 3 AS value", (), 0), ("SELECT %s AS value WHERE name LIKE '100%'", (1,), 1)],
    ids=["no-parameters", "with-parameters"],
)
async def test_execute_cache_hit_declines_literal_percent(
    is_async: bool, sql: str, params: "tuple[Any, ...]", param_count: int
) -> None:
    """Compiled SQL holding a percent sign that is not a placeholder is declined before a cursor is opened."""
    connection = _connection(_cursor(is_async))
    cached = _cached(sql, "SELECT", returns_rows=True, param_count=param_count)

    result = await _execute(is_async, connection, sql, params, cached)

    assert result is None
    connection.cursor.assert_not_called()


async def test_execute_cache_hit_preserves_column_types(is_async: bool) -> None:
    """Warm cache hits forward cursor.description column types to SQLResult."""
    cursor = _cursor(is_async)
    cursor.description = [
        SimpleNamespace(name="id", type_code=20, precision=None, scale=None),
        SimpleNamespace(name="amount", type_code=1700, precision=10, scale=2),
    ]
    if is_async:
        cursor.fetchall = AsyncMock(return_value=[])
    else:
        cursor.fetchall.return_value = []
    connection = _connection(cursor)
    sql = "SELECT id, amount FROM ledger"
    cached = _cached(sql, "SELECT", returns_rows=True)

    result = await _execute(is_async, connection, sql, (), cached)

    assert result is not None
    assert result.get_metadata("column_types") == {"id": "int64", "amount": "decimal(10,2)"}
