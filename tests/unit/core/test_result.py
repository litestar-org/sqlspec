"""Tests for the SQLResult iteration functionality."""

import inspect
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any, TypedDict, cast
from unittest.mock import patch

import attrs
import msgspec
import pydantic
import pytest

import sqlspec.core as core_module
import sqlspec.core.result._base as result_base
from sqlspec.core import (
    SQL,
    ArrowResult,
    OperationType,
    ProcessedState,
    SQLResult,
    StackResult,
    StatementConfig,
    create_arrow_result,
    create_sql_result,
)
from sqlspec.core.result import build_arrow_result_from_reader
from sqlspec.exceptions import MultipleResultsFoundError
from sqlspec.typing import PYARROW_INSTALLED
from sqlspec.utils.arrow_helpers import coerce_arrow_batches, coerce_arrow_table

if TYPE_CHECKING:
    import pyarrow as pa
else:
    try:
        import pyarrow as pa
    except ImportError:
        pa = None  # type: ignore[assignment]

_RESULT_BASE_COMPILED = (result_base.__file__ or "").endswith((".so", ".pyd"))


class UpperRaises(str):
    """String sentinel that exposes redundant upper() calls in result helpers."""

    __slots__ = ()

    def upper(self) -> str:
        msg = "operation_type is already normalized"
        raise AssertionError(msg)


def _operation_type(value: str) -> OperationType:
    return cast("OperationType", UpperRaises(value))


def test_dml_result_core_export_is_additive() -> None:
    """DMLResult is an additive core export for the existing result class."""
    assert "DMLResult" in core_module.__all__
    assert core_module.DMLResult is result_base.DMLResult


def test_dml_result_schema_type_does_not_raise() -> None:
    """DMLResult must initialize its schema-row cache slots so schema_type access does not raise."""

    @dataclass
    class _Row:
        id: int

    result = result_base.DMLResult("INSERT", 1)
    assert result.all(schema_type=_Row) == []
    assert result.one_or_none(schema_type=_Row) is None


def test_sql_result_helpers_do_not_upper_operation_type() -> None:
    stmt = SQL("INSERT INTO users (id) VALUES (1)")
    result = SQLResult(statement=stmt, operation_type=_operation_type("INSERT"), rows_affected=1)
    assert result.is_success() is True
    assert result.was_inserted() is True
    assert result.was_updated() is False
    assert result.was_deleted() is False
    assert result.get_data() == []


def test_arrow_result_operation_type_survives_statement_reset() -> None:
    stmt = SQL("SELECT * FROM users")
    stmt.compile()
    result = ArrowResult(statement=stmt, data=None)

    stmt.reset()

    assert stmt.operation_type == "COMMAND"
    assert result.operation_type == "SELECT"


def test_sql_result_operation_type_explicit_value_overrides_base_snapshot() -> None:
    stmt = SQL("SELECT * FROM users")
    stmt.compile()
    result = SQLResult(statement=stmt, operation_type="INSERT")

    assert result.operation_type == "INSERT"


def test_stack_result_type_does_not_upper_sql_result_operation_type() -> None:
    stmt = SQL("SELECT * FROM users")
    result = SQLResult(statement=stmt, operation_type=_operation_type("SELECT"), data=[])
    stack = StackResult(result)
    assert stack.result_type == "SELECT"


def test_create_sql_result_signature_has_no_kwargs() -> None:
    """create_sql_result should expose explicit SQLResult constructor options."""
    signature = inspect.signature(create_sql_result)
    assert not any(parameter.kind is inspect.Parameter.VAR_KEYWORD for parameter in signature.parameters.values())
    assert "row_format" in signature.parameters


@pytest.fixture
def sample_data() -> list[dict[str, Any]]:
    """Create sample dict data for testing."""
    return [
        {"id": 1, "name": "Alice", "age": 30},
        {"id": 2, "name": "Bob", "age": 25},
        {"id": 3, "name": "Charlie", "age": 35},
    ]


@pytest.fixture
def sql_result(sample_data: list[dict[str, Any]]) -> SQLResult:
    """Create an SQLResult with sample data."""
    stmt = SQL("SELECT * FROM users")
    return SQLResult(statement=stmt, data=sample_data, rows_affected=3)


@pytest.fixture
def sample_arrow_table():
    """Create a sample Arrow table for testing."""
    data: dict[str, Any] = {"id": [1, 2, 3], "name": ["Alice", "Bob", "Charlie"], "age": [30, 25, 35]}
    return pa.Table.from_pydict(data)


@pytest.fixture
def arrow_result(sample_arrow_table):
    """Create an ArrowResult with sample data."""
    stmt = SQL("SELECT * FROM users")
    return ArrowResult(statement=stmt, data=sample_arrow_table, rows_affected=3)


def test_sql_result_basic_iteration() -> None:
    """Test basic iteration over SQLResult rows."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": "bob@example.com"},
        {"id": 3, "name": "Charlie", "email": "charlie@example.com"},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=3)
    rows = list(result)
    assert len(rows) == 3
    assert rows[0]["name"] == "Alice"
    assert rows[1]["name"] == "Bob"
    assert rows[2]["name"] == "Charlie"


def test_sql_result_iteration_with_empty_data() -> None:
    """Test iteration when SQLResult has no data."""
    sql_stmt = SQL("SELECT * FROM empty_table")
    result = SQLResult(statement=sql_stmt, data=None, rows_affected=0)
    rows = list(result)
    assert len(rows) == 0
    result = SQLResult(statement=sql_stmt, data=[], rows_affected=0)
    rows = list(result)
    assert len(rows) == 0


def test_sql_result_iteration_with_list_comprehension() -> None:
    """Test that SQLResult works with list comprehensions."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "age": 25},
        {"id": 2, "name": "Bob", "age": 30},
        {"id": 3, "name": "Charlie", "age": 35},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=3)
    names = [row["name"] for row in result]
    assert names == ["Alice", "Bob", "Charlie"]
    ages = [row["age"] for row in result]
    assert ages == [25, 30, 35]


def test_sql_result_iteration_with_filtering() -> None:
    """Test that SQLResult works with filtering during iteration."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "age": 25, "active": True},
        {"id": 2, "name": "Bob", "age": 30, "active": False},
        {"id": 3, "name": "Charlie", "age": 35, "active": True},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=3)
    active_users = [row for row in result if row["active"]]
    assert len(active_users) == 2
    assert active_users[0]["name"] == "Alice"
    assert active_users[1]["name"] == "Charlie"


def test_sql_result_iteration_preserves_existing_functionality() -> None:
    """Test that iteration doesn't break existing SQLResult functionality."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=2)
    assert len(result) == 2
    assert result[0]["name"] == "Alice"
    assert result[1]["name"] == "Bob"
    assert result.get_count() == 2
    first = result.get_first()
    assert first is not None
    assert first["name"] == "Alice"
    assert not result.is_empty()
    for i, row in enumerate(result):
        assert row == result[i]


def test_sql_result_iteration_multiple_times() -> None:
    """Test that SQLResult can be iterated multiple times."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=2)
    first_iteration = list(result)
    assert len(first_iteration) == 2
    second_iteration = list(result)
    assert len(second_iteration) == 2
    assert first_iteration == second_iteration


def test_sql_result_iterator_protocol() -> None:
    """Test that SQLResult follows the iterator protocol correctly."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [{"id": 1, "name": "Alice"}]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=1)
    iterator = iter(result)
    assert hasattr(iterator, "__next__")
    first_item = next(iterator)
    assert first_item == {"id": 1, "name": "Alice"}
    with pytest.raises(StopIteration):
        next(iterator)


def test_create_sql_result_iteration() -> None:
    """Test that create_sql_result function produces iterable results."""
    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [{"id": 1, "name": "Alice"}]
    result = create_sql_result(statement=sql_stmt, data=test_data, rows_affected=1)
    rows = list(result)
    assert len(rows) == 1
    assert rows[0]["name"] == "Alice"


def test_sql_result_get_data_with_schema_type() -> None:
    """Test SQLResult.get_data() with schema_type parameter."""

    @dataclass
    class User:
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": "bob@example.com"},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=2)
    data_dicts = result.get_data()
    assert isinstance(data_dicts, list)
    assert len(data_dicts) == 2
    assert isinstance(data_dicts[0], dict)
    assert data_dicts[0]["name"] == "Alice"
    users = result.get_data(schema_type=User)
    assert isinstance(users, list)
    assert len(users) == 2
    assert isinstance(users[0], User)
    assert users[0].name == "Alice"
    assert users[0].email == "alice@example.com"
    assert users[1].name == "Bob"


def test_sql_result_get_data_with_typeddict() -> None:
    """Test SQLResult.get_data() with TypedDict schema_type."""

    class UserDict(TypedDict):
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT * FROM users")
    test_data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": "bob@example.com"},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=2)
    users = result.get_data(schema_type=UserDict)
    assert isinstance(users, list)
    assert len(users) == 2
    assert users is test_data
    assert isinstance(users[0], dict)
    assert users[0]["name"] == "Alice"
    assert users[1]["name"] == "Bob"


def test_sql_result_get_data_with_schema_type_releases_materialized_dict_cache() -> None:
    """Schema conversion should release the cached dict materialization."""

    @dataclass
    class User:
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice"), (2, "Bob")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name"], row_format="tuple"
    )
    users = result.get_data(schema_type=User)
    assert len(users) == 2
    assert result._materialized_dicts is None
    assert result._schema_rows_cache is not None
    assert result._schema_rows_cache[User] is users


@pytest.mark.skipif(not __debug__, reason="row_format assertions are disabled under optimization")
def test_sql_result_get_data_with_mismatched_row_format_raises() -> None:
    """The row_format hook should reject mismatched first-row shapes in debug mode."""

    @dataclass
    class User:
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users")
    raw_rows: list[Any] = [(1, "Alice")]
    result = SQLResult(
        statement=sql_stmt, data=raw_rows, rows_affected=1, column_names=["id", "name"], row_format="dict"
    )
    with pytest.raises(AssertionError, match="row_format"):
        result.get_data(schema_type=User)


def test_stack_result_from_sql_result() -> None:
    sql_stmt = SQL("SELECT * FROM users")
    sql_result = SQLResult(statement=sql_stmt, data=[{"id": 1}], rows_affected=1, metadata={"warning": "slow"})
    stack_result = StackResult.from_sql_result(sql_result)
    assert stack_result.rows_affected == 1
    assert stack_result.warning == "slow"
    assert stack_result.result is sql_result
    assert stack_result.get_result() is not None
    assert stack_result.get_result().get_data() == [{"id": 1}]


def test_stack_result_with_error_and_factory() -> None:
    sql_stmt = SQL("SELECT 1")
    sql_result = SQLResult(statement=sql_stmt, data=[{"value": 1}], rows_affected=1)
    stack_result = StackResult(result=sql_result)
    updated = stack_result.with_error(ValueError("boom"))
    assert updated.error is not None
    assert updated.result is sql_result
    assert list(updated.get_result()) == list(stack_result.get_result())
    failure = StackResult.from_error(RuntimeError("stack"))
    assert failure.is_error()
    assert failure.is_sql_result()
    assert failure.get_result().get_data() == []


def test_sql_result_all_with_schema_type() -> None:
    """Test SQLResult.all() with schema_type parameter."""

    @dataclass
    class User:
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT * FROM users")
    test_data = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": "bob@example.com"},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=2)
    users = result.all(schema_type=User)
    assert len(users) == 2
    assert isinstance(users[0], User)
    assert users[0].name == "Alice"
    assert users[1].name == "Bob"


def test_sql_result_one_with_schema_type() -> None:
    """Test SQLResult.one() with schema_type parameter."""

    @dataclass
    class User:
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT * FROM users WHERE id = 1")
    test_data = [{"id": 1, "name": "Alice", "email": "alice@example.com"}]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=1)
    user = result.one(schema_type=User)
    assert isinstance(user, User)
    assert user.name == "Alice"
    assert user.email == "alice@example.com"


def test_sql_result_one_or_none_with_schema_type() -> None:
    """Test SQLResult.one_or_none() with schema_type parameter."""

    @dataclass
    class User:
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT * FROM users WHERE id = 1")
    test_data = [{"id": 1, "name": "Alice", "email": "alice@example.com"}]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=1)
    user = result.one_or_none(schema_type=User)
    assert isinstance(user, User)
    assert user.name == "Alice"
    empty_result = SQLResult(statement=sql_stmt, data=[], rows_affected=0)
    none_user = empty_result.one_or_none(schema_type=User)
    assert none_user is None


def test_sql_result_one_or_none_raises_domain_error_for_multiple_rows() -> None:
    """Multiple rows use SQLSpec's public domain exception."""
    sql_stmt = SQL("SELECT * FROM users")
    result = SQLResult(statement=sql_stmt, data=[{"id": 1}, {"id": 2}], rows_affected=2)

    with pytest.raises(MultipleResultsFoundError, match=r"Multiple results found \(2\)"):
        result.one_or_none()


def test_sql_result_get_first_with_schema_type() -> None:
    """Test SQLResult.get_first() with schema_type parameter."""

    @dataclass
    class User:
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT * FROM users")
    test_data = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": "bob@example.com"},
    ]
    result = SQLResult(statement=sql_stmt, data=test_data, rows_affected=2)
    user = result.get_first(schema_type=User)
    assert isinstance(user, User)
    assert user.name == "Alice"
    empty_result = SQLResult(statement=sql_stmt, data=[], rows_affected=0)
    none_user = empty_result.get_first(schema_type=User)
    assert none_user is None


@pytest.mark.skipif(_RESULT_BASE_COMPILED, reason="patch.object cannot intercept mypyc-compiled modules")
def test_sql_result_reuses_cached_schema_list_conversion() -> None:
    """Repeated list-shaped schema access should not re-run to_schema()."""

    @dataclass
    class User:
        id: int
        name: str

    result = SQLResult(
        statement=SQL("SELECT id, name FROM users"),
        data=[{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}],
        rows_affected=2,
    )
    original_to_schema = result_base.to_schema
    with patch.object(result_base, "to_schema", wraps=original_to_schema) as mocked_to_schema:
        first = result.get_data(schema_type=User)
        second = result.all(schema_type=User)
    assert first is second
    assert mocked_to_schema.call_count == 1


def test_get_schema_row_uses_requested_row_after_get_data_cache_warm() -> None:

    @dataclass
    class User:
        id: int
        name: str

    rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    result = SQLResult(statement=SQL("SELECT id, name FROM users"), data=rows, rows_affected=2)
    cached_rows = result.get_data(schema_type=User)
    row = result._get_schema_row(User, rows[1])
    assert row == User(id=2, name="Bob")
    assert row is not cached_rows[0]


def test_get_schema_row_uses_requested_row_after_all_cache_warm() -> None:

    @dataclass
    class User:
        id: int
        name: str

    rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    result = SQLResult(statement=SQL("SELECT id, name FROM users"), data=rows, rows_affected=2)
    cached_rows = result.all(schema_type=User)
    row = result._get_schema_row(User, rows[1])
    assert row == User(id=2, name="Bob")
    assert row is not cached_rows[0]


def test_get_schema_row_populates_single_row_cache_when_rows_cache_is_warm() -> None:

    @dataclass
    class User:
        id: int
        name: str

    rows = [{"id": 1, "name": "Alice"}, {"id": 2, "name": "Bob"}]
    result = SQLResult(statement=SQL("SELECT id, name FROM users"), data=rows, rows_affected=2)
    result.all(schema_type=User)
    row = result._get_schema_row(User, rows[1])
    assert result._schema_row_cache is not None
    assert result._schema_row_cache[User] is row


@pytest.mark.skipif(_RESULT_BASE_COMPILED, reason="patch.object cannot intercept mypyc-compiled modules")
def test_sql_result_reuses_cached_single_row_schema_conversion() -> None:
    """Repeated single-row schema access should not re-run to_schema()."""

    @dataclass
    class User:
        id: int
        name: str

    result = SQLResult(
        statement=SQL("SELECT id, name FROM users WHERE id = 1"), data=[{"id": 1, "name": "Alice"}], rows_affected=1
    )
    original_to_schema = result_base.to_schema
    with patch.object(result_base, "to_schema", wraps=original_to_schema) as mocked_to_schema:
        first = result.get_first(schema_type=User)
        second = result.one(schema_type=User)
        third = result.one_or_none(schema_type=User)
    assert isinstance(first, User)
    assert first is second
    assert second is third
    assert mocked_to_schema.call_count == 1


def test_tuple_format_schema_type_get_data_materializes_tuples_to_dicts() -> None:
    """Tuple-format data should be materialized to dicts by get_data()."""
    sql_stmt = SQL("SELECT id, name, email FROM users")
    raw_tuples: list[Any] = [(1, "Alice", "alice@example.com"), (2, "Bob", "bob@example.com")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name", "email"], row_format="tuple"
    )
    assert result.data is not None
    assert result.data[0] == (1, "Alice", "alice@example.com")
    data = result.get_data()
    assert len(data) == 2
    assert isinstance(data[0], dict)
    assert data[0] == {"id": 1, "name": "Alice", "email": "alice@example.com"}
    assert data[1] == {"id": 2, "name": "Bob", "email": "bob@example.com"}


def test_tuple_format_schema_type_get_data_with_schema_type_from_tuples() -> None:
    """schema_type should work through the full tuple -> dict -> schema pipeline."""

    @dataclass
    class User:
        id: int
        name: str
        email: str

    sql_stmt = SQL("SELECT id, name, email FROM users")
    raw_tuples: list[Any] = [(1, "Alice", "alice@example.com"), (2, "Bob", "bob@example.com")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name", "email"], row_format="tuple"
    )
    users = result.get_data(schema_type=User)
    assert len(users) == 2
    assert isinstance(users[0], User)
    assert users[0].name == "Alice"
    assert users[0].email == "alice@example.com"
    assert users[1].name == "Bob"


def test_tuple_format_schema_type_all_with_schema_type_from_tuples() -> None:
    """all(schema_type=...) should work with tuple-format data."""

    @dataclass
    class User:
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice"), (2, "Bob")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name"], row_format="tuple"
    )
    users = result.all(schema_type=User)
    assert len(users) == 2
    assert isinstance(users[0], User)
    assert users[0].name == "Alice"


def test_tuple_format_schema_type_one_with_schema_type_from_tuples() -> None:
    """one(schema_type=...) should work with tuple-format data."""

    @dataclass
    class User:
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users WHERE id = 1")
    raw_tuples: list[Any] = [(1, "Alice")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=1, column_names=["id", "name"], row_format="tuple"
    )
    user = result.one(schema_type=User)
    assert isinstance(user, User)
    assert user.name == "Alice"


def test_tuple_format_schema_type_one_or_none_with_schema_type_from_tuples() -> None:
    """one_or_none(schema_type=...) should work with tuple-format data."""

    @dataclass
    class User:
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users WHERE id = 1")
    raw_tuples: list[Any] = [(1, "Alice")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=1, column_names=["id", "name"], row_format="tuple"
    )
    user = result.one_or_none(schema_type=User)
    assert isinstance(user, User)
    assert user.name == "Alice"
    empty = SQLResult(statement=sql_stmt, data=[], rows_affected=0, column_names=["id", "name"], row_format="tuple")
    assert empty.one_or_none(schema_type=User) is None


def test_tuple_format_schema_type_get_first_with_schema_type_from_tuples() -> None:
    """get_first(schema_type=...) should work with tuple-format data."""

    @dataclass
    class User:
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice"), (2, "Bob")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name"], row_format="tuple"
    )
    user = result.get_first(schema_type=User)
    assert isinstance(user, User)
    assert user.name == "Alice"
    empty = SQLResult(statement=sql_stmt, data=[], rows_affected=0, column_names=["id", "name"], row_format="tuple")
    assert empty.get_first(schema_type=User) is None


def test_tuple_format_schema_type_get_data_with_typeddict_from_tuples() -> None:
    """TypedDict schema_type should work with tuple-format data."""

    class UserDict(TypedDict):
        id: int
        name: str

    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice"), (2, "Bob")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name"], row_format="tuple"
    )
    users = result.get_data(schema_type=UserDict)
    assert len(users) == 2
    assert isinstance(users[0], dict)
    assert users[0]["name"] == "Alice"


def test_tuple_format_schema_type_record_format_materializes_to_dicts() -> None:
    """Record-format data (dict-like objects) should materialize via dict()."""

    class FakeRecord:
        """Simulates asyncpg.Record or sqlite3.Row."""

        def __init__(self, data: dict[str, Any]) -> None:
            self._data = data

        def keys(self) -> Any:
            return self._data.keys()

        def __getitem__(self, key: str) -> Any:
            return self._data[key]

    sql_stmt = SQL("SELECT id, name FROM users")
    records: list[Any] = [FakeRecord({"id": 1, "name": "Alice"}), FakeRecord({"id": 2, "name": "Bob"})]
    result = SQLResult(
        statement=sql_stmt, data=records, rows_affected=2, column_names=["id", "name"], row_format="record"
    )
    data = result.get_data()
    assert len(data) == 2
    assert isinstance(data[0], dict)
    assert data[0] == {"id": 1, "name": "Alice"}


def test_tuple_format_schema_type_iteration_over_tuple_format_yields_dicts() -> None:
    """Iterating SQLResult with tuple data should yield dicts, not tuples."""
    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice"), (2, "Bob")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name"], row_format="tuple"
    )
    rows = list(result)
    assert len(rows) == 2
    assert isinstance(rows[0], dict)
    assert rows[0]["name"] == "Alice"


def test_tuple_format_schema_type_getitem_on_tuple_format_returns_dict() -> None:
    """Indexing SQLResult with tuple data should return a dict."""
    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=1, column_names=["id", "name"], row_format="tuple"
    )
    row = result[0]
    assert isinstance(row, dict)
    assert row == {"id": 1, "name": "Alice"}


def test_tuple_format_schema_type_lazy_materialization_caches_result() -> None:
    """_get_rows() should cache the materialized dicts."""
    sql_stmt = SQL("SELECT id, name FROM users")
    raw_tuples: list[Any] = [(1, "Alice")]
    result = SQLResult(
        statement=sql_stmt, data=raw_tuples, rows_affected=1, column_names=["id", "name"], row_format="tuple"
    )
    first_call = result.get_data()
    second_call = result.get_data()
    assert first_call is second_call


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_sql_result_to_arrow(sql_result: SQLResult) -> None:
    """Test converting SQLResult to Arrow Table."""
    table = sql_result.to_arrow()
    assert isinstance(table, pa.Table)
    assert table.num_rows == 3
    assert table.column_names == ["id", "name", "age"]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_sql_result_to_arrow_empty_data() -> None:
    """Test to_arrow() with empty data list."""
    stmt = SQL("SELECT * FROM users WHERE 1=0")
    result = SQLResult(statement=stmt, data=[])
    table = result.to_arrow()
    assert isinstance(table, pa.Table)
    assert table.num_rows == 0


def test_sql_result_to_pandas(sql_result: SQLResult) -> None:
    """Test converting SQLResult to pandas DataFrame."""
    pandas = pytest.importorskip("pandas")
    df = sql_result.to_pandas()
    assert isinstance(df, pandas.DataFrame)
    assert len(df) == 3
    assert list(df.columns) == ["id", "name", "age"]
    assert df["name"].tolist() == ["Alice", "Bob", "Charlie"]


def test_sql_result_to_pandas_empty_data() -> None:
    """Test to_pandas() with empty data list."""
    pandas = pytest.importorskip("pandas")
    stmt = SQL("SELECT * FROM users WHERE 1=0")
    result = SQLResult(statement=stmt, data=[])
    df = result.to_pandas()
    assert isinstance(df, pandas.DataFrame)
    assert len(df) == 0


def test_sql_result_to_pandas_with_null_values() -> None:
    """Test to_pandas() correctly handles NULL values."""
    pandas = pytest.importorskip("pandas")
    data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": None},
        {"id": 3, "name": None, "email": "charlie@example.com"},
    ]
    stmt = SQL("SELECT * FROM users")
    result = SQLResult(statement=stmt, data=data)
    df = result.to_pandas()
    assert pandas.isna(df.loc[1, "email"])
    assert pandas.isna(df.loc[2, "name"])


def test_sql_result_to_polars(sql_result: SQLResult) -> None:
    """Test converting SQLResult to Polars DataFrame."""
    polars = pytest.importorskip("polars")
    df = sql_result.to_polars()
    assert isinstance(df, polars.DataFrame)
    assert len(df) == 3
    assert df.columns == ["id", "name", "age"]
    assert df["name"].to_list() == ["Alice", "Bob", "Charlie"]


def test_sql_result_to_polars_empty_data() -> None:
    """Test to_polars() with empty data list."""
    polars = pytest.importorskip("polars")
    stmt = SQL("SELECT * FROM users WHERE 1=0")
    result = SQLResult(statement=stmt, data=[])
    df = result.to_polars()
    assert isinstance(df, polars.DataFrame)
    assert len(df) == 0


@pytest.mark.parametrize("backend", ["pandas", "polars"])
def test_duplicate_tuple_columns_match_materialized_rows(backend: str) -> None:
    pytest.importorskip(backend)
    result = SQLResult(
        statement=SQL("SELECT 1 AS id, 2 AS id"),
        data=[(1, 2)],
        rows_affected=1,
        column_names=["id", "id"],
        row_format="tuple",
    )
    for _ in range(2):
        if backend == "pandas":
            frame = result.to_pandas()
            assert list(frame.columns) == ["id"]
            rows = frame.to_dict("records")
        else:
            rows = result.to_polars().to_dicts()
        assert rows == result.get_data() == [{"id": 2}]


def test_sql_result_to_polars_with_null_values() -> None:
    """Test to_polars() correctly handles NULL values."""
    pytest.importorskip("polars")
    data: list[dict[str, Any]] = [
        {"id": 1, "name": "Alice", "email": "alice@example.com"},
        {"id": 2, "name": "Bob", "email": None},
        {"id": 3, "name": None, "email": "charlie@example.com"},
    ]
    stmt = SQL("SELECT * FROM users")
    result = SQLResult(statement=stmt, data=data)
    df = result.to_polars()
    assert df["email"][1] is None
    assert df["name"][2] is None


def test_sql_result_methods_with_none_data_raise() -> None:
    """Test that methods raise ValueError when data is None."""
    stmt = SQL("SELECT * FROM users")
    result = SQLResult(statement=stmt, data=None)
    with pytest.raises(ValueError, match="No data available"):
        result.to_pandas()
    with pytest.raises(ValueError, match="No data available"):
        result.to_polars()


def test_io_module_deleted_and_methods_still_work() -> None:
    """Regression: _io.py is deleted; to_pandas/to_polars use inlined bodies."""
    pandas = pytest.importorskip("pandas")
    polars = pytest.importorskip("polars")
    data: list[dict[str, Any]] = [{"x": 1}, {"x": 2}]
    result = SQLResult(statement=SQL("SELECT x FROM t"), data=data)

    df_pd = result.to_pandas()
    assert isinstance(df_pd, pandas.DataFrame)
    assert list(df_pd["x"]) == [1, 2]

    df_pl = result.to_polars()
    assert isinstance(df_pl, polars.DataFrame)
    assert df_pl["x"].to_list() == [1, 2]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_sql_result_to_arrow_with_none_data_raises() -> None:
    """Test that to_arrow() raises ValueError when data is None."""
    stmt = SQL("SELECT * FROM users")
    result = SQLResult(statement=stmt, data=None)
    with pytest.raises(ValueError, match="No data available"):
        result.to_arrow()


def test_arrow_result_to_pandas(arrow_result: ArrowResult) -> None:
    """Test converting ArrowResult to pandas DataFrame."""
    pandas = pytest.importorskip("pandas")
    df = arrow_result.to_pandas()
    assert isinstance(df, pandas.DataFrame)
    assert len(df) == 3
    assert list(df.columns) == ["id", "name", "age"]
    assert df["name"].tolist() == ["Alice", "Bob", "Charlie"]


def test_arrow_result_to_polars(arrow_result: ArrowResult) -> None:
    """Test converting ArrowResult to Polars DataFrame."""
    polars = pytest.importorskip("polars")
    df = arrow_result.to_polars()
    assert isinstance(df, polars.DataFrame)
    assert len(df) == 3
    assert df.columns == ["id", "name", "age"]
    assert df["name"].to_list() == ["Alice", "Bob", "Charlie"]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("is_async", (False, True))
@pytest.mark.parametrize("values", ([], [1]))
async def test_arrow_result_writes_polars_stream_to_storage(tmp_path: Path, is_async: bool, values: list[int]) -> None:
    import pyarrow.parquet as pq

    polars = pytest.importorskip("polars")
    frame = polars.DataFrame({"id": values}, schema={"id": polars.Int64})
    result = ArrowResult(statement=SQL("SELECT id FROM example"), data=frame)
    path = tmp_path / "polars.parquet"

    if is_async:
        await result.write_to_storage_async(path, format_hint="parquet")
    else:
        result.write_to_storage_sync(path, format_hint="parquet")
    restored = pq.read_table(path)

    assert restored.to_pydict() == {"id": values}
    assert restored.schema == pa.schema([("id", pa.int64())])


def test_arrow_result_to_dict(arrow_result: ArrowResult) -> None:
    """Test converting ArrowResult to list of dicts."""
    result = arrow_result.to_dict()
    assert isinstance(result, list)
    assert len(result) == 3
    assert result[0] == {"id": 1, "name": "Alice", "age": 30}
    assert result[1] == {"id": 2, "name": "Bob", "age": 25}
    assert result[2] == {"id": 3, "name": "Charlie", "age": 35}


def test_arrow_result_len(arrow_result: ArrowResult) -> None:
    """Test __len__() returns number of rows."""
    assert len(arrow_result) == 3


def test_arrow_result_iter(arrow_result: ArrowResult) -> None:
    """Test __iter__() yields rows as dicts."""
    rows = list(arrow_result)
    assert len(rows) == 3
    assert rows[0] == {"id": 1, "name": "Alice", "age": 30}
    assert rows[1] == {"id": 2, "name": "Bob", "age": 25}
    assert rows[2] == {"id": 3, "name": "Charlie", "age": 35}


def test_arrow_result_iter_in_for_loop(arrow_result: ArrowResult) -> None:
    """Test iterating over ArrowResult in for loop."""
    names = [row["name"] for row in arrow_result]
    assert names == ["Alice", "Bob", "Charlie"]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_arrow_stack_external_api_smoke(arrow_result: ArrowResult) -> None:
    """Arrow/stack result helpers are external API and remain callable."""
    assert arrow_result.num_columns == 3

    stack = StackResult.from_arrow_result(arrow_result)
    assert stack.is_arrow_result() is True
    assert stack.result is arrow_result
    assert stack.rows_affected == arrow_result.rows_affected


@pytest.mark.skipif(_RESULT_BASE_COMPILED, reason="compiled descriptors do not expose Python docstring metadata")
def test_result_external_api_docstring_markers() -> None:
    """Dead-code policy markers identify externally callable result helpers."""
    for member in (ArrowResult.num_columns.fget, StackResult.is_arrow_result, StackResult.from_arrow_result):
        assert "External/extension API" in (inspect.getdoc(member) or "")


def test_arrow_result_to_pandas_with_null_values() -> None:
    """Test to_pandas() correctly handles NULL values."""
    pandas = pytest.importorskip("pandas")

    data: dict[str, Any] = {
        "id": [1, 2, 3],
        "name": ["Alice", "Bob", None],
        "email": ["alice@example.com", None, "charlie@example.com"],
    }
    table = pa.Table.from_pydict(data)
    stmt = SQL("SELECT * FROM users")
    result = ArrowResult(statement=stmt, data=table)
    df = result.to_pandas()
    assert pandas.isna(df.loc[1, "email"])
    assert pandas.isna(df.loc[2, "name"])


def test_arrow_result_empty_table() -> None:
    """Test ArrowResult methods with empty table."""
    empty_table = pa.Table.from_pydict(cast(dict[str, Any], {}))
    stmt = SQL("SELECT * FROM users WHERE 1=0")
    result = ArrowResult(statement=stmt, data=empty_table)
    assert len(result) == 0
    assert result.to_dict() == []
    assert list(result) == []


def test_arrow_result_methods_with_none_data_raise() -> None:
    """Test that methods raise ValueError when data is None."""
    stmt = SQL("SELECT * FROM users")
    result = ArrowResult(statement=stmt, data=None)
    with pytest.raises(ValueError, match="No Arrow table available"):
        result.to_pandas()
    with pytest.raises(ValueError, match="No Arrow table available"):
        result.to_polars()
    with pytest.raises(ValueError, match="No Arrow table available"):
        result.to_dict()
    with pytest.raises(ValueError, match="No Arrow table available"):
        len(result)
    with pytest.raises(ValueError, match="No Arrow table available"):
        list(result)


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_build_arrow_result_from_reader_reader_format() -> None:
    reader = pa.table({"id": pa.array([0, 1, 2])}).to_reader()
    result = build_arrow_result_from_reader(SQL("select 1"), reader, return_format="reader")

    assert isinstance(result.data, pa.RecordBatchReader)
    assert result.rows_affected == -1


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_build_arrow_result_from_reader_batches_format() -> None:
    reader = pa.table({"id": pa.array(range(5))}).to_reader()
    result = build_arrow_result_from_reader(SQL("select 1"), reader, return_format="reader")
    assert result is not None
    reader2 = pa.table({"id": pa.array(range(5))}).to_reader()
    result2 = build_arrow_result_from_reader(SQL("select 1"), reader2, return_format="batches")

    assert isinstance(result2.data, list)
    assert result2.rows_affected == 5


@pytest.mark.parametrize(
    ("op_type", "rows_affected", "expected"),
    [
        ("MERGE", 2, True),
        ("UPSERT", 1, True),
        ("DDL", 0, True),
        ("DDL", -1, True),
        ("PRAGMA", 0, True),
        ("COPY", 5, True),
        ("COPY_FROM", 5, True),
        ("COPY_TO", 5, True),
        ("COMMAND", 0, True),
        ("COMMAND", -1, True),
    ],
)
def test_sql_result_is_success_non_dml_and_merge_operations(
    op_type: OperationType, rows_affected: int, expected: bool
) -> None:
    stmt = SQL("SELECT 1")
    res = SQLResult(statement=stmt, data=[], rows_affected=rows_affected, operation_type=op_type)
    assert res.is_success() is expected


def test_sql_result_schema_cache_avoids_rematerialization_and_preserves_prior_dicts() -> None:
    @dataclass
    class Item:
        id: int
        name: str

    stmt = SQL("SELECT id, name FROM items")
    raw_tuples: list[Any] = [(1, "A"), (2, "B")]
    res = SQLResult(statement=stmt, data=raw_tuples, rows_affected=2, column_names=["id", "name"], row_format="tuple")

    dicts_before = res.get_data()
    assert res._materialized_dicts is dicts_before
    first_item = res.get_first(schema_type=Item)
    assert first_item == Item(id=1, name="A")
    assert res._materialized_dicts is dicts_before

    items = res.get_data(schema_type=Item)
    assert len(items) == 2
    assert res._materialized_dicts is dicts_before


def test_cached_select_result_and_dml_result_lazy_lists_and_fast_scalar() -> None:
    """CachedSelectResult and DMLResult defer empty lists and scalar() avoids dict materialization."""
    from sqlspec.core import ProcessedState, StatementConfig
    from sqlspec.core.result import DMLResult
    from sqlspec.core.result._base import CachedSelectResult

    state = ProcessedState(compiled_sql="SELECT ? AS val", execution_parameters=[42], operation_type="SELECT")
    res = SQLResult.create_cached_select(
        sql="SELECT ? AS val",
        config=StatementConfig(),
        cached_state=state,
        compiled_sql="SELECT ? AS val",
        params=(42,),
        data=[(42,)],
        column_names=["val"],
        rows_affected=1,
        row_format="tuple",
    )
    assert isinstance(res, CachedSelectResult)
    assert isinstance(res, SQLResult)
    assert res.is_success() is True
    assert res.scalar() == 42
    assert res.scalar_or_none() == 42
    assert res._materialized_dicts is None
    assert res._inserted_ids is None
    assert res._statement_results is None
    assert res._errors is None

    one_row = res.one()
    assert one_row == {"val": 42}
    assert res._materialized_dicts is None
    assert res.inserted_ids == []

    dml = DMLResult("INSERT", rows_affected=1)
    assert dml._column_names is None
    assert dml._inserted_ids is None
    assert dml._statement_results is None
    assert dml._errors is None
    assert dml.is_success() is True
    assert dml._errors is None
    assert dml.errors == []


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("return_format", ["table", "batch", "batches", "reader"])
def test_arrow_result_helpers_work_across_all_return_formats(return_format: str) -> None:
    """ArrowResult helpers work consistently across table, batch, batches, and reader payloads."""
    batch = pa.RecordBatch.from_arrays([pa.array([1.0, 2.0]), pa.array(["a", "b"])], names=["amount", "label"])
    payloads: dict[str, Any] = {
        "table": pa.Table.from_batches([batch]),
        "batch": batch,
        "batches": [batch],
        "reader": pa.RecordBatchReader.from_batches(batch.schema, [batch]),
    }
    res = create_arrow_result(SQL("SELECT 1"), payloads[return_format])

    assert len(res) == 2
    assert res.num_rows == 2
    assert res.num_columns == 2
    assert res.column_names == ["amount", "label"]
    expected_rows = [{"amount": 1.0, "label": "a"}, {"amount": 2.0, "label": "b"}]
    assert res.to_dict() == expected_rows
    assert list(res) == expected_rows
    assert coerce_arrow_table(res).to_pylist() == expected_rows


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_arrow_result_helpers_handle_empty_batches_list() -> None:
    """ArrowResult backed by an empty batch list returns zero rows without error."""
    res = create_arrow_result(SQL("SELECT 1 WHERE 1=0"), [])

    assert len(res) == 0
    assert res.num_rows == 0
    assert res.num_columns == 0
    assert res.column_names == []
    assert res.to_dict() == []
    assert list(res) == []


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("return_format", ["batch", "batches", "reader"])
def test_arrow_result_dataframe_exports_work_for_non_table_formats(return_format: str) -> None:
    """to_pandas and to_polars work for batch, batches, and reader payloads."""
    pandas = pytest.importorskip("pandas")
    polars = pytest.importorskip("polars")

    batch = pa.record_batch({"amount": [1.0, 2.0]})
    payloads: dict[str, Any] = {
        "batch": batch,
        "batches": [batch],
        "reader": pa.RecordBatchReader.from_batches(batch.schema, [batch]),
    }
    res = create_arrow_result(SQL("SELECT 1"), payloads[return_format])

    pdf = res.to_pandas()
    pldf = res.to_polars()
    assert isinstance(pdf, pandas.DataFrame)
    assert isinstance(pldf, polars.DataFrame)
    assert pdf["amount"].tolist() == [1.0, 2.0]
    assert pldf["amount"].to_list() == [1.0, 2.0]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("is_async", [False, True])
async def test_arrow_result_reader_caches_for_repeated_reads_and_storage_writes(tmp_path: Path, is_async: bool) -> None:
    """Materializing a reader-backed ArrowResult closes stream_close and preserves rows for storage writes."""
    import pyarrow.parquet as pq

    closed: list[bool] = []
    batch = pa.record_batch({"id": [1, 2]})
    reader = pa.RecordBatchReader.from_batches(batch.schema, [batch])
    res = create_arrow_result(
        SQL("SELECT 1"), reader, rows_affected=-1, metadata={"stream_close": lambda: closed.append(True)}
    )

    assert len(res) == 2
    assert closed == [True]
    assert res.to_dict() == [{"id": 1}, {"id": 2}]

    destination = tmp_path / "cached_reader.parquet"
    if is_async:
        await res.write_to_storage_async(destination, format_hint="parquet")
    else:
        res.write_to_storage_sync(destination, format_hint="parquet")
    assert pq.read_table(destination).to_pylist() == [{"id": 1}, {"id": 2}]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
def test_arrow_result_async_generator_rejects_sync_table_materialization() -> None:
    """Async batch iterators raise TypeError on synchronous ArrowResult helper access."""

    async def _async_batches() -> Any:
        yield pa.record_batch({"id": [1]})

    res = create_arrow_result(SQL("SELECT 1"), _async_batches())
    with pytest.raises(TypeError, match="Async Arrow batch sources"):
        len(res)


_SINGLE_PASS_ROWS = [{"id": 1}, {"id": 2}, {"id": 3}]


def _single_pass_payload(kind: str) -> Any:
    batches = pa.Table.from_pylist(_SINGLE_PASS_ROWS).to_batches(max_chunksize=2)
    payloads: dict[str, Any] = {
        "reader": pa.RecordBatchReader.from_batches(batches[0].schema, batches),
        "batch_generator": (batch for batch in batches),
    }
    return payloads[kind]


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("payload_kind", ["reader", "batch_generator"])
def test_arrow_result_get_data_returns_all_rows_after_row_helper(payload_kind: str) -> None:
    """get_data() hands out the materialized rows after a row helper drained a single-pass payload."""
    res = create_arrow_result(SQL("SELECT 1"), _single_pass_payload(payload_kind))

    assert len(res) == 3
    first = res.get_data()
    second = res.get_data()

    assert isinstance(first, pa.RecordBatchReader)
    assert first is not second
    assert first.read_all().to_pylist() == _SINGLE_PASS_ROWS
    assert second.read_all().to_pylist() == _SINGLE_PASS_ROWS
    assert pa.Table.from_batches(list(coerce_arrow_batches(res)[1])).to_pylist() == _SINGLE_PASS_ROWS
    assert res.to_dict() == _SINGLE_PASS_ROWS


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("payload_kind", ["reader", "batch_generator"])
@pytest.mark.parametrize(
    "hand_out",
    [
        pytest.param(lambda res, _: res.get_data(), id="get-data"),
        pytest.param(lambda res, _: list(coerce_arrow_batches(res)[1]), id="coerce-arrow-batches"),
        pytest.param(lambda res, _: coerce_arrow_table(res), id="coerce-arrow-table"),
        pytest.param(
            lambda res, tmp_path: res.write_to_storage_sync(tmp_path / "out.parquet", format_hint="parquet"),
            id="write-to-storage-sync",
        ),
    ],
)
@pytest.mark.parametrize(
    "row_helper",
    [
        pytest.param(len, id="len"),
        pytest.param(list, id="iter"),
        pytest.param(lambda res: res.num_rows, id="num-rows"),
        pytest.param(lambda res: res.column_names, id="column-names"),
        pytest.param(lambda res: res.to_dict(), id="to-dict"),
    ],
)
def test_arrow_result_row_helpers_raise_after_single_pass_payload_is_handed_out(
    tmp_path: Path, payload_kind: str, hand_out: Any, row_helper: Any
) -> None:
    """Row helpers raise instead of reporting zero rows once a single-pass payload left the result."""
    res = create_arrow_result(SQL("SELECT 1"), _single_pass_payload(payload_kind))

    hand_out(res, tmp_path)

    with pytest.raises(ValueError, match="already handed out"):
        row_helper(res)


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
async def test_arrow_result_row_helpers_raise_after_async_storage_write(tmp_path: Path) -> None:
    """An async storage write that streamed a reader payload leaves row helpers raising, not empty."""
    import pyarrow.parquet as pq

    res = create_arrow_result(SQL("SELECT 1"), _single_pass_payload("reader"))
    destination = tmp_path / "streamed.parquet"

    await res.write_to_storage_async(destination, format_hint="parquet")

    assert pq.read_table(destination).to_pylist() == _SINGLE_PASS_ROWS
    with pytest.raises(ValueError, match="already handed out"):
        len(res)


@pytest.mark.skipif(not PYARROW_INSTALLED, reason="pyarrow not installed")
@pytest.mark.parametrize("return_format", ["table", "batch", "batches"])
def test_arrow_result_get_data_keeps_re_readable_payload_identity(return_format: str) -> None:
    """Table, batch, and batch-list payloads stay the same object across get_data() and row helpers."""
    batch = pa.record_batch({"id": [1, 2, 3]})
    payloads: dict[str, Any] = {"table": pa.Table.from_batches([batch]), "batch": batch, "batches": [batch]}
    payload = payloads[return_format]
    res = create_arrow_result(SQL("SELECT 1"), payload)

    assert res.get_data() is payload
    assert len(res) == 3
    assert res.get_data() is payload
    assert res.to_dict() == _SINGLE_PASS_ROWS


def test_sql_result_tuple_direct_hydration_msgspec() -> None:
    """Flat msgspec.Struct tuple hydration bypasses dict materialization across all/get_data/first/one."""
    import msgspec

    class _User(msgspec.Struct):
        id: int
        name: str
        active: bool = True

    stmt = SQL("SELECT id, name, active FROM users")
    tuples = [(1, "Alice", True), (2, "Bob", False)]
    all_res = SQLResult(
        statement=stmt, data=tuples, rows_affected=2, column_names=["id", "name", "active"], row_format="tuple"
    )
    users = all_res.all(schema_type=_User)
    assert users == [_User(id=1, name="Alice", active=True), _User(id=2, name="Bob", active=False)]
    assert all_res._materialized_dicts is None
    assert all_res.get_data(schema_type=_User) is users
    assert all_res.get_first(schema_type=_User) == _User(id=1, name="Alice", active=True)
    assert all_res._materialized_dicts is None

    single_res = SQLResult(
        statement=stmt,
        data=[(1, "Alice", True)],
        rows_affected=1,
        column_names=["id", "name", "active"],
        row_format="tuple",
    )
    first_one = single_res.one(schema_type=_User)
    assert first_one == _User(id=1, name="Alice", active=True)
    assert single_res.one_or_none(schema_type=_User) is first_one
    assert single_res._materialized_dicts is None


def test_sql_result_tuple_direct_hydration_edge_cases() -> None:
    """Tuple hydration handles column reordering, defaults, forbids unknown fields, and falls back safely."""
    from datetime import date
    from typing import Annotated

    import msgspec

    class _Item(msgspec.Struct):
        id: int
        label: str
        score: float = 0.0

    class _StrictItem(msgspec.Struct, forbid_unknown_fields=True):
        id: int
        label: str

    class _KwOnlyItem(msgspec.Struct, kw_only=True):
        id: int
        label: str

    class _ConstrainedItem(msgspec.Struct):
        id: int
        tag: Annotated[str, msgspec.Meta(min_length=2)]

    class _DateItem(msgspec.Struct):
        id: int
        day: date

    reordered = SQLResult(
        statement=SQL("SELECT label, id FROM items"),
        data=[("alpha", 7)],
        rows_affected=1,
        column_names=["label", "id"],
        row_format="tuple",
    )
    assert reordered.all(schema_type=_Item) == [_Item(id=7, label="alpha", score=0.0)]
    assert reordered._materialized_dicts is None

    strict_ok = SQLResult(
        statement=SQL("SELECT id, label FROM items"),
        data=[(1, "ok")],
        rows_affected=1,
        column_names=["id", "label"],
        row_format="tuple",
    )
    assert strict_ok.one(schema_type=_StrictItem) == _StrictItem(id=1, label="ok")

    strict_extra = SQLResult(
        statement=SQL("SELECT id, label, extra FROM items"),
        data=[(1, "ok", 9)],
        rows_affected=1,
        column_names=["id", "label", "extra"],
        row_format="tuple",
    )
    with pytest.raises(msgspec.ValidationError):
        strict_extra.all(schema_type=_StrictItem)

    kw_res = SQLResult(
        statement=SQL("SELECT id, label FROM items"),
        data=[(2, "kw")],
        rows_affected=1,
        column_names=["id", "label"],
        row_format="tuple",
    )
    assert kw_res.one(schema_type=_KwOnlyItem) == _KwOnlyItem(id=2, label="kw")

    constrained_bad = SQLResult(
        statement=SQL("SELECT id, tag FROM items"),
        data=[(1, "x")],
        rows_affected=1,
        column_names=["id", "tag"],
        row_format="tuple",
    )
    with pytest.raises(msgspec.ValidationError):
        constrained_bad.all(schema_type=_ConstrainedItem)

    coerced_date = SQLResult(
        statement=SQL("SELECT id, day FROM items"),
        data=[(1, "2026-05-01")],
        rows_affected=1,
        column_names=["id", "day"],
        row_format="tuple",
    )
    assert coerced_date.one(schema_type=_DateItem) == _DateItem(id=1, day=date(2026, 5, 1))

    bool_for_int = SQLResult(
        statement=SQL("SELECT id, label FROM items"),
        data=[(True, "bad")],
        rows_affected=1,
        column_names=["id", "label"],
        row_format="tuple",
    )
    with pytest.raises(msgspec.ValidationError):
        bool_for_int.all(schema_type=_StrictItem)


@pytest.mark.skipif(_RESULT_BASE_COMPILED, reason="mypyc native classes do not expose __slots__")
def test_statement_result_slots_and_dead_sentinel_removed() -> None:
    """StatementResult moves lazy slots to CachedSelectResult and deletes _DEFAULT_DML_METADATA."""
    lazy_slots = ("_lazy_cached_state", "_lazy_compiled_sql", "_lazy_config", "_lazy_params", "_lazy_sql")
    for slot in lazy_slots:
        assert slot not in result_base.StatementResult.__slots__
        assert slot in result_base.CachedSelectResult.__slots__
    assert "_metadata" in result_base.StatementResult.__slots__
    assert "metadata" not in result_base.StatementResult.__slots__
    assert not hasattr(result_base, "_DEFAULT_DML_METADATA")


@pytest.mark.parametrize(
    ("row_format", "bad_rows", "expected_message"),
    [
        ("dict", [(1, "Alice")], "row_format='dict' requires dict rows"),
        ("tuple", [{"id": 1, "name": "Alice"}], "row_format='tuple' requires tuple rows"),
        ("record", [(1, "Alice")], "row_format='record' requires dict-like rows"),
        ("record", [type("_NonCallableKeys", (), {"keys": 123})()], "row_format='record' requires dict-like rows"),
    ],
    ids=["dict-given-tuple", "tuple-given-dict", "record-missing-keys", "record-noncallable-keys"],
)
def test_sql_result_row_format_fidelity_raises_assertion_error(
    row_format: result_base.RowFormat, bad_rows: list[Any], expected_message: str
) -> None:
    """_assert_row_format_fidelity raises explicit AssertionError for mismatched row shapes."""
    result = SQLResult(
        statement=SQL("SELECT id, name FROM users"),
        data=bad_rows,
        rows_affected=len(bad_rows),
        column_names=["id", "name"],
        row_format=row_format,
    )
    with pytest.raises(AssertionError, match=expected_message):
        result._assert_row_format_fidelity(bad_rows)
    with pytest.raises(AssertionError, match=expected_message):
        result.all()


@pytest.mark.parametrize("kind", ["sql_result", "dml_result", "cached_select_result"])
def test_result_metadata_lazy_init_setter_get_and_set(kind: str) -> None:
    """metadata allocates lazily, supports setter reassignment, zero-alloc get_metadata, and set_metadata."""
    from sqlspec.core import ProcessedState, StatementConfig

    def _make_result() -> result_base.StatementResult:
        if kind == "sql_result":
            return SQLResult(statement=SQL("SELECT 1"), data=[{"a": 1}], rows_affected=1)
        if kind == "dml_result":
            return result_base.DMLResult("INSERT", rows_affected=1)
        state = ProcessedState(compiled_sql="SELECT 1 AS a", execution_parameters=[], operation_type="SELECT")
        return SQLResult.create_cached_select(
            sql="SELECT 1 AS a",
            config=StatementConfig(),
            cached_state=state,
            compiled_sql="SELECT 1 AS a",
            params=(),
            data=[(1,)],
            column_names=["a"],
            rows_affected=1,
            row_format="tuple",
        )

    res = _make_result()
    assert res._metadata is None
    assert res.get_metadata("missing") is None
    assert res.get_metadata("missing", "fallback") == "fallback"
    assert res._metadata is None

    res.set_metadata("driver", "sqlite")
    assert res._metadata == {"driver": "sqlite"}
    assert res.get_metadata("driver") == "sqlite"
    res.set_metadata("count", 3)
    assert res.metadata == {"driver": "sqlite", "count": 3}

    res.metadata = {"source": "driver"}
    assert res._metadata == {"source": "driver"}
    assert res.get_metadata("source") == "driver"

    res.metadata = None
    assert res._metadata is None
    assert res.get_metadata("source", "missing") == "missing"
    assert res._metadata is None

    lazy_dict = res.metadata
    assert lazy_dict == {}
    assert res._metadata is lazy_dict
    assert res.metadata is lazy_dict


def test_cached_select_result_statement_lazy_materialization_and_setter() -> None:
    """CachedSelectResult materializes statement lazily, caches it, and supports statement reassignment."""
    from sqlspec.core import ProcessedState, StatementConfig

    state = ProcessedState(compiled_sql="SELECT ? AS val", execution_parameters=[42], operation_type="SELECT")
    cached = SQLResult.create_cached_select(
        sql="SELECT ? AS val",
        config=StatementConfig(),
        cached_state=state,
        compiled_sql="SELECT ? AS val",
        params=(42,),
        data=[(42,)],
        column_names=["val"],
        rows_affected=1,
        row_format="tuple",
    )
    assert cached._statement is None

    materialized = cached.statement
    assert isinstance(materialized, SQL)
    assert materialized.raw_sql == "SELECT ? AS val"
    assert cached._statement is materialized
    assert cached.statement is materialized

    replacement = SQL("SELECT 99 AS val")
    cached.statement = replacement
    assert cached._statement is replacement
    assert cached.statement is replacement

    fresh = SQLResult.create_cached_select(
        sql="SELECT ? AS val",
        config=StatementConfig(),
        cached_state=state,
        compiled_sql="SELECT ? AS val",
        params=(42,),
        data=[(42,)],
        column_names=["val"],
        rows_affected=1,
        row_format="tuple",
    )
    fresh.statement = replacement
    assert fresh.statement is replacement


@pytest.mark.parametrize(
    ("tuple_rows", "dict_rows"),
    [
        (
            [(1, "Alice", 30), (2, "Bob", 25), (3, "Charlie", 35)],
            [
                {"id": 1, "name": "Alice", "age": 30},
                {"id": 2, "name": "Bob", "age": 25},
                {"id": 3, "name": "Charlie", "age": 35},
            ],
        ),
        (
            [(1, "Alice", None), (2, None, 25)],
            [{"id": 1, "name": "Alice", "age": None}, {"id": 2, "name": None, "age": 25}],
        ),
    ],
    ids=["dense", "with-nulls"],
)
def test_sql_result_tuple_row_exports_skip_dict_materialization(
    tuple_rows: list[tuple[Any, ...]], dict_rows: list[dict[str, Any]]
) -> None:
    """Tuple-row to_arrow, to_pandas, and to_polars avoid dict materialization and match dict-row exports."""
    stmt = SQL("SELECT id, name, age FROM users")
    columns = ["id", "name", "age"]

    dict_result = SQLResult(statement=stmt, data=dict_rows, rows_affected=len(dict_rows), column_names=columns)

    if PYARROW_INSTALLED:
        arrow_tuple_res = SQLResult(
            statement=stmt, data=tuple_rows, rows_affected=len(tuple_rows), column_names=columns, row_format="tuple"
        )
        tuple_table = arrow_tuple_res.to_arrow()
        dict_table = dict_result.to_arrow()
        assert arrow_tuple_res._materialized_dicts is None
        assert tuple_table.column_names == dict_table.column_names
        assert tuple_table.to_pylist() == dict_table.to_pylist()

    pandas = pytest.importorskip("pandas")
    pd_tuple_res = SQLResult(
        statement=stmt, data=tuple_rows, rows_affected=len(tuple_rows), column_names=columns, row_format="tuple"
    )
    tuple_pdf = pd_tuple_res.to_pandas()
    dict_pdf = dict_result.to_pandas()
    assert pd_tuple_res._materialized_dicts is None
    assert isinstance(tuple_pdf, pandas.DataFrame)
    assert list(tuple_pdf.columns) == list(dict_pdf.columns)
    assert tuple_pdf.equals(dict_pdf)

    polars = pytest.importorskip("polars")
    pl_tuple_res = SQLResult(
        statement=stmt, data=tuple_rows, rows_affected=len(tuple_rows), column_names=columns, row_format="tuple"
    )
    tuple_pldf = pl_tuple_res.to_polars()
    dict_pldf = dict_result.to_polars()
    assert pl_tuple_res._materialized_dicts is None
    assert isinstance(tuple_pldf, polars.DataFrame)
    assert tuple_pldf.columns == dict_pldf.columns
    assert tuple_pldf.equals(dict_pldf)


def test_sql_result_tuple_row_empty_exports_skip_dict_materialization() -> None:
    """Empty tuple-row exports skip dict materialization and match empty dict-row exports."""
    stmt = SQL("SELECT id, name FROM users WHERE 1=0")
    columns = ["id", "name"]

    if PYARROW_INSTALLED:
        res_arrow = SQLResult(statement=stmt, data=[], rows_affected=0, column_names=columns, row_format="tuple")
        table = res_arrow.to_arrow()
        assert res_arrow._materialized_dicts is None
        assert table.num_rows == 0
        assert table.column_names == []

    pandas = pytest.importorskip("pandas")
    res_pd = SQLResult(statement=stmt, data=[], rows_affected=0, column_names=columns, row_format="tuple")
    df_pd = res_pd.to_pandas()
    assert res_pd._materialized_dicts is None
    assert isinstance(df_pd, pandas.DataFrame)
    assert df_pd.equals(pandas.DataFrame([]))

    polars = pytest.importorskip("polars")
    res_pl = SQLResult(statement=stmt, data=[], rows_affected=0, column_names=columns, row_format="tuple")
    df_pl = res_pl.to_polars()
    assert res_pl._materialized_dicts is None
    assert isinstance(df_pl, polars.DataFrame)
    assert len(df_pl) == 0
    assert df_pl.columns == []


def test_sql_result_tuple_exports_check_row_format_fidelity() -> None:
    """Tuple-row export fast paths enforce row_format='tuple' fidelity checks."""
    stmt = SQL("SELECT id FROM users")
    bad_rows: list[Any] = [{"id": 1}]

    if PYARROW_INSTALLED:
        res_arrow = SQLResult(statement=stmt, data=bad_rows, rows_affected=1, column_names=["id"], row_format="tuple")
        with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
            res_arrow.to_arrow()

    pytest.importorskip("pandas")
    res_pd = SQLResult(statement=stmt, data=bad_rows, rows_affected=1, column_names=["id"], row_format="tuple")
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        res_pd.to_pandas()

    pytest.importorskip("polars")
    res_pl = SQLResult(statement=stmt, data=bad_rows, rows_affected=1, column_names=["id"], row_format="tuple")
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        res_pl.to_polars()


class _UnifiedMsgspecUser(msgspec.Struct):
    id: int
    name: str
    active: bool = True


class _UnifiedPydanticUser(pydantic.BaseModel):
    id: int
    name: str
    active: bool = True


@dataclass
class _UnifiedDataclassUser:
    id: int
    name: str
    active: bool = True


@attrs.define
class _UnifiedAttrsUser:
    id: int
    name: str
    active: bool = True


class _TypedDictUser(TypedDict):
    id: int
    name: str
    active: bool


class _ValidatedPydanticUser(pydantic.BaseModel):
    id: int
    name: str
    active: bool = True

    @pydantic.field_validator("id")
    @classmethod
    def _must_be_positive(cls, value: int) -> int:
        if value <= 0:
            msg = "id must be positive"
            raise ValueError(msg)
        return value


@dataclass(kw_only=True)
class _KwOnlyDataclassUser:
    id: int
    name: str
    active: bool = True


def _coerce_upper(value: str) -> str:
    return value.upper()


@attrs.define
class _ConvertedAttrsUser:
    id: int
    name: str = attrs.field(converter=_coerce_upper)
    active: bool = True


class _StrictMsgspecUser(msgspec.Struct, forbid_unknown_fields=True):
    id: int
    name: str


_UNIFIED_SCHEMA_MAP: dict[str, type[Any]] = {
    "msgspec": _UnifiedMsgspecUser,
    "pydantic": _UnifiedPydanticUser,
    "dataclass": _UnifiedDataclassUser,
    "attrs": _UnifiedAttrsUser,
}


@pytest.mark.parametrize("library", ["msgspec", "pydantic", "dataclass", "attrs"])
def test_sql_result_tuple_direct_hydration_multi_library(library: str) -> None:
    """Unified tuple hydration bypasses dict materialization across all four schema libraries."""
    schema_type = _UNIFIED_SCHEMA_MAP[library]
    stmt = SQL("SELECT id, name, active FROM users")
    tuples = [(1, "Alice", True), (2, "Bob", False)]
    all_res = SQLResult(
        statement=stmt, data=tuples, rows_affected=2, column_names=["id", "name", "active"], row_format="tuple"
    )
    users = all_res.all(schema_type=schema_type)
    assert users == [schema_type(id=1, name="Alice", active=True), schema_type(id=2, name="Bob", active=False)]
    assert all_res._materialized_dicts is None
    assert all_res.get_data(schema_type=schema_type) is users
    assert all_res.get_first(schema_type=schema_type) == schema_type(id=1, name="Alice", active=True)
    assert all_res._materialized_dicts is None

    single_res = SQLResult(
        statement=stmt,
        data=[(1, "Alice", True)],
        rows_affected=1,
        column_names=["id", "name", "active"],
        row_format="tuple",
    )
    first_one = single_res.one(schema_type=schema_type)
    assert first_one == schema_type(id=1, name="Alice", active=True)
    assert single_res.one_or_none(schema_type=schema_type) is first_one
    assert single_res._materialized_dicts is None


@pytest.mark.parametrize(
    ("schema_type", "row", "column_names", "expected", "error_type"),
    [
        (
            _TypedDictUser,
            (1, "Alice", True),
            ["id", "name", "active"],
            {"id": 1, "name": "Alice", "active": True},
            None,
        ),
        (
            _ValidatedPydanticUser,
            (1, "Alice", True),
            ["id", "name", "active"],
            _ValidatedPydanticUser(id=1, name="Alice", active=True),
            None,
        ),
        (_ValidatedPydanticUser, (0, "Bad", True), ["id", "name", "active"], None, pydantic.ValidationError),
        (
            _KwOnlyDataclassUser,
            (1, "Alice", True),
            ["id", "name", "active"],
            _KwOnlyDataclassUser(id=1, name="Alice", active=True),
            None,
        ),
        (
            _ConvertedAttrsUser,
            (1, "alice", True),
            ["id", "name", "active"],
            _ConvertedAttrsUser(id=1, name="alice", active=True),
            None,
        ),
        (_StrictMsgspecUser, (1, "Alice", 99), ["id", "name", "extra"], None, msgspec.ValidationError),
    ],
    ids=[
        "typed-dict-valid",
        "pydantic-validator-valid",
        "pydantic-validator-invalid",
        "kwonly-dataclass-valid",
        "attrs-converter-valid",
        "msgspec-extra-col-invalid",
    ],
)
def test_sql_result_tuple_hydration_ineligible_fallbacks(
    schema_type: type[Any],
    row: tuple[Any, ...],
    column_names: list[str],
    expected: Any,
    error_type: type[Exception] | None,
) -> None:
    """Ineligible schemas fall back cleanly to to_schema conversion and native validation errors."""
    res = SQLResult(
        statement=SQL("SELECT * FROM users"), data=[row], rows_affected=1, column_names=column_names, row_format="tuple"
    )
    if error_type is not None:
        with pytest.raises(error_type):
            res.all(schema_type=schema_type)
        return
    assert res.one(schema_type=schema_type) == expected
    assert res.all(schema_type=schema_type) == [expected]


@pytest.mark.skipif(_RESULT_BASE_COMPILED, reason="mypyc native classes do not expose __slots__")
def test_sql_result_slots_include_trusted_row_format() -> None:
    """SQLResult defines _trusted_row_format in __slots__."""
    assert "_trusted_row_format" in result_base.SQLResult.__slots__


def test_sql_result_trusted_row_format_defaults_and_subclass_slot_sync() -> None:
    """SQLResult defaults _trusted_row_format to False while CachedSelectResult and DMLResult initialize it to True."""
    from sqlspec.core import ProcessedState, StatementConfig

    user_result = SQLResult(
        statement=SQL("SELECT id FROM users"), data=[(1,)], rows_affected=1, column_names=["id"], row_format="tuple"
    )
    assert user_result._trusted_row_format is False

    trusted_result = SQLResult(
        statement=SQL("SELECT id FROM users"),
        data=[{"id": 1}],
        rows_affected=1,
        column_names=["id"],
        row_format="tuple",
        trusted_row_format=True,
    )
    assert trusted_result._trusted_row_format is True
    trusted_result._assert_row_format_fidelity([{"id": 1}])

    state = ProcessedState(compiled_sql="SELECT 1 AS id", execution_parameters=[], operation_type="SELECT")
    cached_result = SQLResult.create_cached_select(
        sql="SELECT 1 AS id",
        config=StatementConfig(),
        cached_state=state,
        compiled_sql="SELECT 1 AS id",
        params=(),
        data=[(1,)],
        column_names=["id"],
        rows_affected=1,
        row_format="tuple",
    )
    assert cached_result._trusted_row_format is True
    assert cached_result.one() == {"id": 1}
    assert cached_result.scalar() == 1
    assert cached_result.all() == [{"id": 1}]

    dml_result = result_base.DMLResult("INSERT", rows_affected=2)
    assert dml_result._trusted_row_format is True
    assert dml_result.get_data() == []
    assert dml_result.one_or_none() is None


@pytest.mark.skipif(not __debug__, reason="row_format assertions are disabled under optimization")
def test_manual_sql_result_with_bad_tuple_rows_still_raises_assertion_error() -> None:
    """Manually constructed SQLResult validates row_format fidelity and raises AssertionError on bad rows."""
    bad_rows: list[Any] = [{"id": 1, "name": "Alice"}]
    result = SQLResult(
        statement=SQL("SELECT id, name FROM users"),
        data=bad_rows,
        rows_affected=1,
        column_names=["id", "name"],
        row_format="tuple",
    )
    assert result._trusted_row_format is False
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        result._assert_row_format_fidelity(bad_rows)
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        result.get_first()
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        result.one()
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        result.scalar()
    with pytest.raises(AssertionError, match="row_format='tuple' requires tuple rows"):
        result.all()


@pytest.mark.parametrize("op_type", ["INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT", "EXECUTE"])
def test_dml_is_success_accepts_unknown_minus_one_rowcount(op_type: Any) -> None:
    """DML results with unknown (-1) rowcount report success when error-free."""
    sql_res = SQLResult(statement=SQL("UPDATE items SET name = 'a'"), rows_affected=-1, operation_type=op_type)
    dml_res = result_base.DMLResult(op_type, rows_affected=-1)
    assert sql_res.is_success() is True
    assert dml_res.is_success() is True


def test_cached_select_preserves_column_types_and_dml_lazy_statement() -> None:
    """create_cached_select preserves column_types and DMLResult rebuilds statement lazily."""
    cfg = StatementConfig()
    state = ProcessedState(compiled_sql="INSERT INTO t VALUES (?)", execution_parameters=(1,), operation_type="INSERT")
    dml = result_base.DMLResult("INSERT", rows_affected=1)
    dml._bind_source("INSERT INTO t VALUES (?)", cfg, state, (1,))
    assert dml.statement.raw_sql == "INSERT INTO t VALUES (?)"

    sel_state = ProcessedState(compiled_sql="SELECT ts FROM t", execution_parameters=(), operation_type="SELECT")
    sel = SQLResult.create_cached_select(
        sql="SELECT ts FROM t",
        config=cfg,
        cached_state=sel_state,
        compiled_sql="SELECT ts FROM t",
        params=(),
        data=[(None,)],
        column_names=["ts"],
        rows_affected=1,
        row_format="tuple",
        column_types={"ts": "timestamp"},
    )
    assert sel.metadata["column_types"] == {"ts": "timestamp"}


def test_arrow_result_second_write_to_storage_raises_value_error(tmp_path: Any) -> None:
    """Writing an already-consumed single-pass ArrowResult a second time raises ValueError."""
    pyarrow = pytest.importorskip("pyarrow")
    batch = pyarrow.RecordBatch.from_pydict({"id": [1, 2]})
    reader = pyarrow.RecordBatchReader.from_batches(batch.schema, [batch])
    arrow_res = result_base.ArrowResult(statement=SQL("SELECT id FROM t"), data=reader, rows_affected=-1)
    arrow_res.write_to_storage_sync(tmp_path / "first.parquet", format_hint="parquet")
    with pytest.raises(ValueError, match="already handed out"):
        arrow_res.write_to_storage_sync(tmp_path / "second.parquet", format_hint="parquet")
