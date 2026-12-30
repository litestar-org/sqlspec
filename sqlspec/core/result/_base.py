"""SQL result classes for query execution results.

This module provides result classes for handling SQL query execution results
including regular results and Apache Arrow format results.

Classes:
    StatementResult: Abstract base class for SQL results.
    SQLResult: Standard implementation for regular results.
    ArrowResult: Apache Arrow format results for data interchange.
"""

import contextlib
from abc import abstractmethod
from collections.abc import Iterable, Iterator, Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast, final, overload

from mypy_extensions import mypyc_attr
from typing_extensions import TypeVar

from sqlspec.core.statement import SQL, ProcessedState
from sqlspec.exceptions import MultipleResultsFoundError, with_cause
from sqlspec.utils.arrow_helpers import (
    arrow_reader_to_return_format,
    arrow_table_column_names,
    arrow_table_num_columns,
    arrow_table_num_rows,
    arrow_table_to_pandas,
    arrow_table_to_polars,
    arrow_table_to_pylist,
    arrow_table_to_return_format,
    cast_arrow_table_schema,
    coerce_arrow_batches,
    coerce_arrow_table,
    convert_dict_to_arrow,
)
from sqlspec.utils.deprecation import warn_deprecation
from sqlspec.utils.module_loader import ensure_pandas, ensure_polars
from sqlspec.utils.schema import _TUPLE_HYDRATE_FALLBACK, to_schema, try_hydrate_tuple_row, try_hydrate_tuple_rows
from sqlspec.utils.type_guards import has_arrow_table_stats

if TYPE_CHECKING:
    from sqlspec.core.compiler import OperationType
    from sqlspec.core.statement import StatementConfig
    from sqlspec.storage.pipeline import (
        AsyncStoragePipeline,
        StorageDestination,
        StorageFormat,
        StorageTelemetry,
        SyncStoragePipeline,
    )
    from sqlspec.typing import ArrowReturnFormat, ArrowTable, PandasDataFrame, PolarsDataFrame, SchemaT


__all__ = (
    "ArrowResult",
    "CachedSelectResult",
    "DMLResult",
    "EmptyResult",
    "SQLResult",
    "StackResult",
    "StatementResult",
)

T = TypeVar("T")
RowFormat = Literal["dict", "tuple", "record"]
_EMPTY_RESULT_STATEMENT: Final = SQL("-- empty stack result --")
_EMPTY_RESULT_DATA: Final[tuple[Any, ...]] = ()
_PEEK_EMPTY: Final = object()
_TWO_COLUMN_THRESHOLD: Final[int] = 2
_THREE_COLUMN_THRESHOLD: Final[int] = 3
_FOUR_COLUMN_THRESHOLD: Final[int] = 4
_FIVE_COLUMN_THRESHOLD: Final[int] = 5


@mypyc_attr(allow_interpreted_subclasses=False)
class StatementResult:
    """Abstract base class for SQL statement execution results.

    Provides a common interface for handling different types of SQL operation
    results. Subclasses implement specific behavior for SELECT, INSERT, UPDATE,
    DELETE, and script operations.

    Attributes:
        data: The result data from the operation.
        rows_affected: Number of rows affected by the operation.
        last_inserted_id: Last inserted ID from INSERT operations.
        execution_time: Time taken to execute the statement in seconds.
        metadata: Additional metadata about the operation.
    """

    __slots__ = (
        "_metadata",
        "_operation_type",
        "_statement",
        "data",
        "execution_time",
        "last_inserted_id",
        "rows_affected",
    )

    _operation_type: "OperationType"
    data: Any

    def __init__(
        self,
        statement: "SQL | None" = None,
        data: Any = None,
        rows_affected: int = 0,
        last_inserted_id: int | str | None = None,
        execution_time: float | None = None,
        metadata: "dict[str, Any] | None" = None,
    ) -> None:
        """Initialize statement result.

        Args:
            statement: The original SQL statement that was executed.
            data: The result data from the operation.
            rows_affected: Number of rows affected by the operation.
            last_inserted_id: Last inserted ID from the operation.
            execution_time: Time taken to execute the statement in seconds.
            metadata: Additional metadata about the operation.
        """
        self._statement: SQL | None = statement
        self._operation_type = statement.operation_type if statement is not None else "SELECT"
        self.data = data
        self.rows_affected = rows_affected
        self.last_inserted_id = last_inserted_id
        self.execution_time = execution_time
        self._metadata: dict[str, Any] | None = metadata

    @abstractmethod
    def __iter__(self) -> "Iterator[Any]":
        """Iterate over result rows."""

    @property
    def statement(self) -> "SQL":
        """Return the executed SQL statement."""
        return self._statement if self._statement is not None else _EMPTY_RESULT_STATEMENT

    @statement.setter
    def statement(self, value: "SQL") -> None:
        self._statement = value

    @property
    def metadata(self) -> "dict[str, Any]":
        """Additional metadata about the operation, allocated lazily on first access."""
        meta = self._metadata
        if meta is None:
            meta = {}
            self._metadata = meta
        return meta

    @metadata.setter
    def metadata(self, value: "dict[str, Any] | None") -> None:
        self._metadata = value

    @property
    def operation_type(self) -> "OperationType":
        """Get operation type from the statement.

        Returns:
            The type of SQL operation that produced this result.
        """
        return self._operation_type

    @abstractmethod
    def is_success(self) -> bool:
        """Check if the operation was successful.

        Returns:
            True if the operation completed successfully, False otherwise.
        """

    @abstractmethod
    def get_data(self) -> "Any":
        """Get the processed data from the result.

        Returns:
            The processed result data in an appropriate format.
        """

    def get_metadata(self, key: str, default: Any = None) -> Any:
        """Get metadata value by key.

        Args:
            key: The metadata key to retrieve.
            default: Default value if key is not found.

        Returns:
            The metadata value or default.
        """
        meta = self._metadata
        if meta is None:
            return default
        return meta.get(key, default)

    def set_metadata(self, key: str, value: Any) -> None:
        """Set metadata value by key.

        Args:
            key: The metadata key to set.
            value: The value to set.
        """
        meta = self._metadata
        if meta is None:
            self._metadata = {key: value}
            return
        meta[key] = value


@mypyc_attr(allow_interpreted_subclasses=False)
class SQLResult(StatementResult):
    """Result class for SQL operations that return rows or affect rows.

    Handles SELECT, INSERT, UPDATE, DELETE operations. For DML operations with
    RETURNING clauses, the returned data is stored in the data attribute.
    The operation_type attribute indicates the nature of the operation.

    For script execution, tracks multiple statement results and errors.
    """

    __slots__ = (
        "_column_names",
        "_errors",
        "_inserted_ids",
        "_materialized_dicts",
        "_row_format",
        "_schema_row_cache",
        "_schema_rows_cache",
        "_statement_results",
        "_trusted_row_format",
        "error",
        "has_more",
        "operation_index",
        "parameters",
        "successful_statements",
        "total_count",
        "total_statements",
    )

    _row_format: RowFormat
    _trusted_row_format: bool

    def __init__(
        self,
        statement: "SQL | None" = None,
        data: "Sequence[Any] | None" = None,
        rows_affected: int = 0,
        last_inserted_id: int | str | None = None,
        execution_time: float | None = None,
        metadata: "dict[str, Any] | None" = None,
        error: Exception | None = None,
        operation_type: "OperationType" = "SELECT",
        operation_index: int | None = None,
        parameters: Any | None = None,
        column_names: "list[str] | None" = None,
        total_count: int | None = None,
        has_more: bool = False,
        inserted_ids: "list[int | str] | None" = None,
        statement_results: "list[SQLResult] | None" = None,
        errors: "list[str] | None" = None,
        total_statements: int = 0,
        successful_statements: int = 0,
        row_format: RowFormat = "dict",
        *,
        trusted_row_format: bool = False,
    ) -> None:
        """Initialize SQL result.

        Args:
            statement: The original SQL statement that was executed.
            data: The result data from the operation (raw driver-native format).
            rows_affected: Number of rows affected by the operation.
            last_inserted_id: Last inserted ID from the operation.
            execution_time: Time taken to execute the statement in seconds.
            metadata: Additional metadata about the operation.
            error: Exception that occurred during execution.
            operation_type: Type of SQL operation performed.
            operation_index: Index of operation in a script.
            parameters: Parameters used for the query.
            column_names: Names of columns in the result set.
            total_count: Total number of rows in the complete result set.
            has_more: Whether there are additional result pages available.
            inserted_ids: List of IDs from INSERT operations.
            statement_results: Results from individual statements in a script.
            errors: List of error messages for script execution.
            total_statements: Total number of statements in a script.
            successful_statements: Count of successful statements in a script.
            row_format: Format of raw rows - "tuple", "dict", or "record".
            trusted_row_format: Whether ``data`` was produced by a trusted driver
                path and may skip debug-only row-format shape assertions.
        """
        self._statement = statement
        self._operation_type = operation_type
        self.data = data
        self.rows_affected = rows_affected
        self.last_inserted_id = last_inserted_id
        self.execution_time = execution_time
        self._metadata = metadata
        self.error = error
        self.operation_index = operation_index
        self.parameters = parameters
        self._row_format = row_format
        self._trusted_row_format = trusted_row_format
        self._materialized_dicts: list[dict[str, Any]] | None = None
        self._schema_rows_cache: dict[type[Any], list[Any]] | None = None
        self._schema_row_cache: dict[type[Any], Any] | None = None

        self._column_names: list[str] | None = column_names
        self.total_count = total_count
        self.has_more = has_more
        self._inserted_ids: list[int | str] | None = inserted_ids
        self._statement_results: list[SQLResult] | None = statement_results
        self._errors: list[str] | None = errors
        self.total_statements = total_statements
        self.successful_statements = successful_statements

        if not self._column_names and data and len(data) > 0:
            first_row = data[0]
            if isinstance(first_row, dict):
                self._column_names = list(first_row.keys())
        if self.total_count is None:
            self.total_count = len(data) if data is not None else 0

    @property
    def column_names(self) -> "list[str]":
        """Column names for the result set, initialized lazily when empty."""
        val = self._column_names
        if val is None:
            val = []
            self._column_names = val
        return val

    @column_names.setter
    def column_names(self, value: "list[str]") -> None:
        self._column_names = value

    @property
    def inserted_ids(self) -> "list[int | str]":
        """Inserted row identifiers, allocated lazily."""
        val = self._inserted_ids
        if val is None:
            val = []
            self._inserted_ids = val
        return val

    @inserted_ids.setter
    def inserted_ids(self, value: "list[int | str]") -> None:
        self._inserted_ids = value

    @property
    def statement_results(self) -> "list[SQLResult]":
        """Individual statement results for scripts, allocated lazily."""
        val = self._statement_results
        if val is None:
            val = []
            self._statement_results = val
        return val

    @statement_results.setter
    def statement_results(self, value: "list[SQLResult]") -> None:
        self._statement_results = value

    @property
    def errors(self) -> "list[str]":
        """Script error messages, allocated lazily."""
        val = self._errors
        if val is None:
            val = []
            self._errors = val
        return val

    @errors.setter
    def errors(self, value: "list[str]") -> None:
        self._errors = value

    def __len__(self) -> int:
        """Get the number of rows in the result set.

        Returns:
            Number of rows in the data.
        """
        return len(self.data) if self.data is not None else 0

    def __getitem__(self, index: int) -> "dict[str, Any]":
        """Get a row by index.

        Args:
            index: Row index

        Returns:
            The row at the specified index
        """
        rows = self._get_rows()
        if not rows:
            msg = "No data available"
            raise IndexError(msg)
        return rows[index]

    def __iter__(self) -> "Iterator[dict[str, Any]]":
        """Iterate over the rows in the result.

        Returns:
            Iterator that yields each row as a dictionary
        """
        return iter(self._get_rows())

    @property
    def raw_data(self) -> "tuple[list[Any], list[str]]":
        """Zero-copy access to raw driver-native rows and column names.

        Returns:
            Tuple of (raw_rows, column_names).
        """
        return (self.data if self.data is not None else [], self.column_names)

    @property
    def num_rows(self) -> int:
        """Get the number of rows affected (alias for get_total_rows_affected).

        Returns:
            Total rows affected.
        """
        return self.get_total_rows_affected()

    @property
    def num_columns(self) -> int:
        """Get the number of columns in the result data.

        Returns:
            Number of columns.
        """
        return len(self._column_names) if self._column_names else 0

    @classmethod
    def create_cached_select(
        cls,
        sql: str,
        config: "StatementConfig",
        cached_state: "ProcessedState",
        compiled_sql: str,
        params: Any,
        data: "list[Any]",
        column_names: "list[str]",
        rows_affected: int,
        row_format: RowFormat = "dict",
        last_inserted_id: int | str | None = None,
        column_types: "dict[str, str] | None" = None,
    ) -> "SQLResult":
        """Construct a fast-path SELECT result with deferred SQL statement materialization.

        Intended for executors installed with ``set_cached_statement_executor``
        and internal driver fast paths that build row-returning results without eagerly
        constructing an ``SQL`` wrapper object.

        Args:
            sql: Raw SQL string passed by the caller.
            config: Active :class:`~sqlspec.core.StatementConfig` used to rebuild the statement lazily.
            cached_state: Compiled :class:`~sqlspec.core.ProcessedState` from the cache entry.
            compiled_sql: Wire SQL string sent to the database driver.
            params: Parameters bound for this execution.
            data: Fetched row sequence in the format specified by ``row_format``.
            column_names: Ordered result column names.
            rows_affected: Number of returned rows.
            row_format: Storage shape of each row inside ``data`` (``"dict"``, ``"tuple"``, or ``"record"``).
            last_inserted_id: Optional last inserted row identifier (for ``INSERT ... RETURNING``).
            column_types: Optional map of column name to neutral type token for Arrow typing.

        Returns:
            An :class:`SQLResult` exposing the fetched rows with lazy ``.statement`` access.
        """
        return CachedSelectResult(
            sql=sql,
            config=config,
            cached_state=cached_state,
            compiled_sql=compiled_sql,
            params=params,
            data=data,
            column_names=column_names,
            rows_affected=rows_affected,
            row_format=row_format,
            last_inserted_id=last_inserted_id,
            column_types=column_types,
        )

    def is_success(self) -> bool:
        """Check if the operation was successful.

        Returns:
            True if operation was successful, False otherwise.
        """
        op_type = self.operation_type

        if op_type == "SCRIPT" or self._statement_results:
            return not self._errors and self.total_statements == self.successful_statements

        if op_type == "SELECT":
            return self.data is not None and self.rows_affected >= 0

        if op_type in {"INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT", "EXECUTE"}:
            return not self._errors and self.rows_affected >= -1

        if op_type in {"DDL", "PRAGMA", "COPY", "COPY_FROM", "COPY_TO", "COMMAND"}:
            return not self._errors and self.rows_affected >= -1

        return False

    @overload
    def get_data(self, *, schema_type: "type[SchemaT]") -> "list[SchemaT]": ...
    @overload
    def get_data(self, *, schema_type: None = None) -> "list[dict[str, Any]]": ...
    def get_data(self, *, schema_type: "type[SchemaT] | None" = None) -> "list[SchemaT] | list[dict[str, Any]]":
        """Get the data from the result.

        For regular operations, returns the list of rows.
        For script operations, returns a summary dictionary containing
        execution statistics and results.

        Args:
            schema_type: Optional schema type to transform the data into.
                Supports Pydantic models, dataclasses, msgspec structs, attrs classes, and TypedDict.

        Returns:
            List of result rows (optionally transformed to schema_type) or script summary.
        """
        if self.operation_type == "SCRIPT":
            failed_statements = self.total_statements - self.successful_statements
            return [
                {
                    "total_statements": self.total_statements,
                    "successful_statements": self.successful_statements,
                    "failed_statements": failed_statements,
                    "errors": self.errors,
                    "statement_results": self.statement_results,
                    "total_rows_affected": self.get_total_rows_affected(),
                }
            ]
        if schema_type:
            return self._get_schema_rows(schema_type)
        return self._get_rows()

    def add_statement_result(self, result: "SQLResult") -> None:
        """Add a statement result to the script execution results.

        .. deprecated:: 0.80.0
            Will be removed in SQLSpec 0.81.0.

        Args:
            result: Statement result to add.
        """
        warn_deprecation("0.80.0", "SQLResult.add_statement_result", "method", removal_in="0.81.0")
        self.statement_results.append(result)
        self.total_statements += 1
        if result.is_success():
            self.successful_statements += 1

    def get_total_rows_affected(self) -> int:
        """Get the total number of rows affected across all statements.

        Returns:
            Total rows affected.
        """
        if self._statement_results:
            total = 0
            for stmt in self._statement_results:
                if stmt.rows_affected and stmt.rows_affected > 0:
                    total += stmt.rows_affected
            return total
        return self.rows_affected if self.rows_affected and self.rows_affected > 0 else 0

    @overload
    def get_first(self, *, schema_type: "type[SchemaT]") -> "SchemaT | None": ...
    @overload
    def get_first(self, *, schema_type: None = None) -> "dict[str, Any] | None": ...
    def get_first(self, *, schema_type: "type[SchemaT] | None" = None) -> "SchemaT | dict[str, Any] | None":
        """Get the first row from the result, if any.

        Args:
            schema_type: Optional schema type to transform the data into.
                Supports Pydantic models, dataclasses, msgspec structs, attrs classes, and TypedDict.

        Returns:
            First row (optionally transformed to schema_type) or None if no data.
        """
        if self._materialized_dicts is None and not (self._row_format == "tuple" and not self._column_names):
            raw = self.data
            if not raw or not isinstance(raw, list):
                return None
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            if schema_type:
                return self._get_raw_first_schema_row(raw[0], schema_type)
            return self._row_to_dict(raw[0])
        rows = self._get_rows()
        if not rows:
            return None
        row = rows[0]
        if schema_type:
            return self._get_schema_row(schema_type, row)
        return row

    def get_count(self) -> int:
        """Get the number of rows in the current result set.

        Returns:
            Number of rows in current result set.
        """
        return len(self.data) if self.data is not None else 0

    def is_empty(self) -> bool:
        """Check if the result set (self.data) is empty.

        Returns:
            True if result set is empty.
        """
        return not self.data if self.data is not None else True

    def get_affected_count(self) -> int:
        """Get the number of rows affected by a DML operation.

        Returns:
            Number of affected rows.
        """
        return self.rows_affected or 0

    def was_inserted(self) -> bool:
        """Check if this was an INSERT operation.

        Returns:
            True if INSERT operation.
        """
        return self.operation_type == "INSERT"

    def was_updated(self) -> bool:
        """Check if this was an UPDATE operation.

        Returns:
            True if UPDATE operation.
        """
        return self.operation_type == "UPDATE"

    def was_deleted(self) -> bool:
        """Check if this was a DELETE operation.

        Returns:
            True if DELETE operation.
        """
        return self.operation_type == "DELETE"

    @overload
    def all(self, *, schema_type: "type[SchemaT]") -> "list[SchemaT]": ...
    @overload
    def all(self, *, schema_type: None = None) -> "list[dict[str, Any]]": ...
    def all(self, *, schema_type: "type[SchemaT] | None" = None) -> "list[SchemaT] | list[dict[str, Any]]":
        """Return all rows as a list.

        Args:
            schema_type: Optional schema type to transform the data into.
                Supports Pydantic models, dataclasses, msgspec structs, attrs classes, and TypedDict.

        Returns:
            List of all rows (optionally transformed to schema_type)
        """
        if schema_type:
            return self._get_schema_rows(schema_type)
        return self._get_rows()

    @overload
    def one(self, *, schema_type: "type[SchemaT]") -> "SchemaT": ...
    @overload
    def one(self, *, schema_type: None = None) -> "dict[str, Any]": ...
    def one(self, *, schema_type: "type[SchemaT] | None" = None) -> "SchemaT | dict[str, Any]":
        """Return exactly one row.

        Args:
            schema_type: Optional schema type to transform the data into.
                Supports Pydantic models, dataclasses, msgspec structs, attrs classes, and TypedDict.

        Returns:
            The single row (optionally transformed to schema_type)

        Raises:
            ValueError: If no results or more than one result
        """
        if self._materialized_dicts is None and not (self._row_format == "tuple" and not self._column_names):
            raw = self.data
            if not raw or not isinstance(raw, list):
                msg = "No result found, exactly one row expected"
                raise ValueError(msg)
            data_len = len(raw)
            if data_len > 1:
                msg = f"Multiple results found ({data_len}), exactly one row expected"
                raise ValueError(msg)
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            if schema_type:
                return self._get_raw_first_schema_row(raw[0], schema_type)
            return self._row_to_dict(raw[0])
        rows = self._get_rows()
        if not rows:
            msg = "No result found, exactly one row expected"
            raise ValueError(msg)

        data_len = len(rows)
        if data_len > 1:
            msg = f"Multiple results found ({data_len}), exactly one row expected"
            raise ValueError(msg)

        row = rows[0]
        if schema_type:
            return self._get_schema_row(schema_type, row)
        return row

    @overload
    def one_or_none(self, *, schema_type: "type[SchemaT]") -> "SchemaT | None": ...
    @overload
    def one_or_none(self, *, schema_type: None = None) -> "dict[str, Any] | None": ...
    def one_or_none(self, *, schema_type: "type[SchemaT] | None" = None) -> "SchemaT | dict[str, Any] | None":
        """Return at most one row.

        Args:
            schema_type: Optional schema type to transform the data into.
                Supports Pydantic models, dataclasses, msgspec structs, attrs classes, and TypedDict.

        Returns:
            The single row (optionally transformed to schema_type) or None if no results

        Raises:
            MultipleResultsFoundError: If more than one result.
        """
        if self._materialized_dicts is None and not (self._row_format == "tuple" and not self._column_names):
            raw = self.data
            if not raw or not isinstance(raw, list):
                return None
            data_len = len(raw)
            if data_len > 1:
                msg = f"Multiple results found ({data_len}), at most one row expected"
                raise MultipleResultsFoundError(msg)
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            if schema_type:
                return self._get_raw_first_schema_row(raw[0], schema_type)
            return self._row_to_dict(raw[0])
        rows = self._get_rows()
        if not rows:
            return None

        data_len = len(rows)
        if data_len > 1:
            msg = f"Multiple results found ({data_len}), at most one row expected"
            raise MultipleResultsFoundError(msg)

        row = rows[0]
        if schema_type:
            return self._get_schema_row(schema_type, row)
        return row

    def scalar(self) -> Any:
        """Return the first column of the first row.

        Returns:
            The scalar value from first column of first row
        """
        if self._materialized_dicts is None and not (self._row_format == "tuple" and not self._column_names):
            raw = self.data
            if not raw or not isinstance(raw, list):
                msg = "No result found, exactly one row expected"
                raise ValueError(msg)
            data_len = len(raw)
            if data_len > 1:
                msg = f"Multiple results found ({data_len}), exactly one row expected"
                raise ValueError(msg)
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            first_row = raw[0]
            if self._row_format == "dict":
                return next(iter(cast("dict[str, Any]", first_row).values()))
            return first_row[0]
        row = self.one()
        return next(iter(row.values()))

    def scalar_or_none(self) -> Any:
        """Return the first column of the first row, or None if no results.

        Returns:
            The scalar value from first column of first row, or None
        """
        if self._materialized_dicts is None and not (self._row_format == "tuple" and not self._column_names):
            raw = self.data
            if not raw or not isinstance(raw, list):
                return None
            data_len = len(raw)
            if data_len > 1:
                msg = f"Multiple results found ({data_len}), at most one row expected"
                raise MultipleResultsFoundError(msg)
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            first_row = raw[0]
            if self._row_format == "dict":
                return next(iter(cast("dict[str, Any]", first_row).values()))
            return first_row[0]
        row = self.one_or_none()
        if row is None:
            return None

        return next(iter(row.values()))

    def to_arrow(self) -> "ArrowTable":
        """Convert result data to Apache Arrow Table.

        Returns:
            Arrow Table containing the result data.

        Raises:
            ValueError: If no data available.
        """
        if self.data is None:
            msg = "No data available"
            raise ValueError(msg)

        if (
            self._materialized_dicts is None
            and self._row_format == "tuple"
            and self._column_names
            and isinstance(self.data, list)
        ):
            raw = self.data
            if not raw:
                return convert_dict_to_arrow([], return_format="table")
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            col_names = self._column_names
            return coerce_arrow_table({col: [row[idx] for row in raw] for idx, col in enumerate(col_names)})

        return convert_dict_to_arrow(self._get_rows(), return_format="table")

    def to_pandas(self) -> "PandasDataFrame":
        """Convert result data to pandas DataFrame.

        Returns:
            pandas DataFrame containing the result data.

        Raises:
            ValueError: If no data available.
        """
        if self.data is None:
            msg = "No data available"
            raise ValueError(msg)

        ensure_pandas()
        import pandas as pd

        if (
            self._materialized_dicts is None
            and self._row_format == "tuple"
            and self._column_names
            and len(set(self._column_names)) == len(self._column_names)
            and isinstance(self.data, list)
        ):
            raw = self.data
            if not raw:
                return pd.DataFrame([])
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            return pd.DataFrame(raw, columns=self._column_names)

        return pd.DataFrame(self._get_rows())

    def to_polars(self) -> "PolarsDataFrame":
        """Convert result data to Polars DataFrame.

        Returns:
            Polars DataFrame containing the result data.

        Raises:
            ValueError: If no data available.
        """
        if self.data is None:
            msg = "No data available"
            raise ValueError(msg)

        ensure_polars()
        import polars as pl

        if (
            self._materialized_dicts is None
            and self._row_format == "tuple"
            and self._column_names
            and len(set(self._column_names)) == len(self._column_names)
            and isinstance(self.data, list)
        ):
            raw = self.data
            if not raw:
                return pl.DataFrame([])
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(raw)
            return pl.DataFrame(raw, schema=self._column_names, orient="row")

        return pl.DataFrame(self._get_rows())

    def write_to_storage_sync(
        self,
        destination: "StorageDestination",
        *,
        format_hint: "StorageFormat | None" = None,
        storage_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
        pipeline: "SyncStoragePipeline | None" = None,
    ) -> "StorageTelemetry":
        if pipeline is None:
            from sqlspec.storage.pipeline import SyncStoragePipeline

            active_pipeline = SyncStoragePipeline()
        else:
            active_pipeline = pipeline
        rows = self.get_data()
        return active_pipeline.write_rows(
            rows, destination, format_hint=format_hint, storage_options=storage_options, overwrite=overwrite
        )

    async def write_to_storage_async(
        self,
        destination: "StorageDestination",
        *,
        format_hint: "StorageFormat | None" = None,
        storage_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
        pipeline: "AsyncStoragePipeline | None" = None,
    ) -> "StorageTelemetry":
        if pipeline is None:
            from sqlspec.storage.pipeline import AsyncStoragePipeline

            active_pipeline = AsyncStoragePipeline()
        else:
            active_pipeline = pipeline
        rows = self.get_data()
        return await active_pipeline.write_rows(
            rows, destination, format_hint=format_hint, storage_options=storage_options, overwrite=overwrite
        )

    def _get_rows(self) -> "list[dict[str, Any]]":
        """Get row data as list of dicts, materializing lazily from raw format.

        Returns:
            List of row dictionaries, empty list if no data.
        """
        if self._materialized_dicts is not None:
            return self._materialized_dicts
        if self.data is None:
            return []
        if not isinstance(self.data, list):
            return []
        raw = self.data
        if not raw:
            self._materialized_dicts = []
            return self._materialized_dicts
        if __debug__ and not self._trusted_row_format:
            self._assert_row_format_fidelity(raw)
        fmt = self._row_format
        if fmt == "dict":
            self._materialized_dicts = raw
        elif fmt == "tuple":
            col_names = self._column_names
            col_count = len(col_names) if col_names else 0
            if col_count == 0 or not col_names:
                self._materialized_dicts = []
            elif col_count == 1:
                key = col_names[0]
                self._materialized_dicts = [{key: row[0]} for row in raw]
            elif col_count == _TWO_COLUMN_THRESHOLD:
                key0, key1 = col_names
                self._materialized_dicts = [{key0: row[0], key1: row[1]} for row in raw]
            elif col_count == _THREE_COLUMN_THRESHOLD:
                key0, key1, key2 = col_names
                self._materialized_dicts = [{key0: row[0], key1: row[1], key2: row[2]} for row in raw]
            elif col_count == _FOUR_COLUMN_THRESHOLD:
                key0, key1, key2, key3 = col_names
                self._materialized_dicts = [{key0: row[0], key1: row[1], key2: row[2], key3: row[3]} for row in raw]
            elif col_count == _FIVE_COLUMN_THRESHOLD:
                key0, key1, key2, key3, key4 = col_names
                self._materialized_dicts = [
                    {key0: row[0], key1: row[1], key2: row[2], key3: row[3], key4: row[4]} for row in raw
                ]
            else:
                self._materialized_dicts = [dict(zip(col_names, row, strict=False)) for row in raw]
        else:
            self._materialized_dicts = [dict(record) for record in raw]
        return self._materialized_dicts

    def _assert_row_format_fidelity(self, rows: "list[Any]") -> None:
        """Debug-only row-format shape check for first-row fidelity."""
        if not __debug__ or self._trusted_row_format or not rows:
            return

        first_row = rows[0]
        row_format = self._row_format
        if row_format == "dict":
            if not isinstance(first_row, dict):
                msg = "row_format='dict' requires dict rows"
                raise AssertionError(msg)
            return
        if row_format == "tuple":
            if not isinstance(first_row, tuple):
                msg = "row_format='tuple' requires tuple rows"
                raise AssertionError(msg)
            return
        if row_format == "record":
            try:
                keys = first_row.keys
            except AttributeError as exc:
                msg = "row_format='record' requires dict-like rows"
                raise with_cause(AssertionError(msg), exc) from exc
            if not callable(keys):
                msg = "row_format='record' requires dict-like rows"
                raise AssertionError(msg)

    def _get_schema_rows(self, schema_type: "type[SchemaT]") -> "list[SchemaT]":
        cache = self._schema_rows_cache
        if cache is not None:
            cached_rows = cache.get(schema_type)
            if cached_rows is not None:
                return cast("list[SchemaT]", cached_rows)
        preserve_dicts = self._materialized_dicts is not None
        converted_rows: list[SchemaT] | None = None
        if not preserve_dicts and self._row_format == "tuple" and self._column_names and isinstance(self.data, list):
            if __debug__ and not self._trusted_row_format:
                self._assert_row_format_fidelity(self.data)
            hydrated = try_hydrate_tuple_rows(self.data, self._column_names, schema_type)
            if hydrated is not None:
                converted_rows = cast("list[SchemaT]", hydrated)
        if converted_rows is None:
            converted_rows = cast("list[SchemaT]", to_schema(self._get_rows(), schema_type=schema_type))
            if not preserve_dicts:
                self._materialized_dicts = None
        if cache is None:
            self._schema_rows_cache = {schema_type: converted_rows}
        else:
            cache[schema_type] = converted_rows
        return converted_rows

    def _get_raw_first_schema_row(self, raw_first: Any, schema_type: "type[SchemaT]") -> "SchemaT":
        row_cache = self._schema_row_cache
        if row_cache is not None:
            cached_row = row_cache.get(schema_type)
            if cached_row is not None:
                return cast("SchemaT", cached_row)
        if self._row_format == "tuple" and self._column_names:
            hydrated = try_hydrate_tuple_row(raw_first, self._column_names, schema_type)
            if hydrated is not _TUPLE_HYDRATE_FALLBACK:
                converted_row = cast("SchemaT", hydrated)
                if row_cache is None:
                    self._schema_row_cache = {schema_type: converted_row}
                else:
                    row_cache[schema_type] = converted_row
                return converted_row
        return self._get_schema_row(schema_type, self._row_to_dict(raw_first))

    def _get_schema_row(self, schema_type: "type[SchemaT]", row: "dict[str, Any]") -> "SchemaT":
        row_cache = self._schema_row_cache
        if row_cache is not None:
            cached_row = row_cache.get(schema_type)
            if cached_row is not None:
                return cast("SchemaT", cached_row)
        converted_row = to_schema(row, schema_type=schema_type)
        if row_cache is None:
            self._schema_row_cache = {schema_type: converted_row}
        else:
            row_cache[schema_type] = converted_row
        return converted_row

    def _row_to_dict(self, row: Any) -> "dict[str, Any]":
        """Materialize a single raw row into a dict without allocating a row list."""
        fmt = self._row_format
        if fmt == "dict":
            return cast("dict[str, Any]", row)
        if fmt == "tuple":
            col_names = self._column_names
            col_count = len(col_names) if col_names else 0
            if col_count == 0 or not col_names:
                return {}
            if col_count == 1:
                return {col_names[0]: row[0]}
            if col_count == _TWO_COLUMN_THRESHOLD:
                return {col_names[0]: row[0], col_names[1]: row[1]}
            if col_count == _THREE_COLUMN_THRESHOLD:
                return {col_names[0]: row[0], col_names[1]: row[1], col_names[2]: row[2]}
            if col_count == _FOUR_COLUMN_THRESHOLD:
                return {col_names[0]: row[0], col_names[1]: row[1], col_names[2]: row[2], col_names[3]: row[3]}
            if col_count == _FIVE_COLUMN_THRESHOLD:
                return {
                    col_names[0]: row[0],
                    col_names[1]: row[1],
                    col_names[2]: row[2],
                    col_names[3]: row[3],
                    col_names[4]: row[4],
                }
            return dict(zip(col_names, row, strict=False))
        return dict(row)


@mypyc_attr(allow_interpreted_subclasses=False)
class ArrowResult(StatementResult):
    """Result class for SQL operations that return Apache Arrow data.

    Used when database drivers support returning results in Apache Arrow
    format for data interchange. Suitable for analytics workloads and
    data science applications.

    Attributes:
        schema: Arrow schema information for the result data.
    """

    __slots__ = ("_cached_table", "_source_consumed", "schema")

    def __init__(
        self,
        statement: "SQL",
        data: Any,
        rows_affected: int = 0,
        last_inserted_id: int | str | None = None,
        execution_time: float | None = None,
        metadata: "dict[str, Any] | None" = None,
        schema: "dict[str, Any] | None" = None,
    ) -> None:
        """Initialize Arrow result.

        Args:
            statement: The original SQL statement that was executed.
            data: The Apache Arrow payload (Table, RecordBatch, list of RecordBatch, or RecordBatchReader).
            rows_affected: Number of rows affected by the operation.
            last_inserted_id: Last inserted ID (if applicable).
            execution_time: Time taken to execute the statement in seconds.
            metadata: Additional metadata about the operation.
            schema: Optional Arrow schema information.
        """
        super().__init__(
            statement=statement,
            data=data,
            rows_affected=rows_affected,
            last_inserted_id=last_inserted_id,
            execution_time=execution_time,
            metadata=metadata,
        )

        self._cached_table: ArrowTable | None = None
        self._source_consumed = False
        self.schema = schema

    def __len__(self) -> int:
        """Return number of rows in the Arrow table.

        Returns:
            Number of rows.
        """
        return arrow_table_num_rows(self._as_table())

    def __iter__(self) -> "Iterator[dict[str, Any]]":
        """Iterate over rows as dictionaries.

        Returns:
            Iterator of row dictionaries.
        """
        return iter(arrow_table_to_pylist(self._as_table()))

    @property
    def column_names(self) -> "list[str]":
        """Get the column names from the Arrow table.

        Returns:
            List of column names.
        """
        return arrow_table_column_names(self._as_table())

    @property
    def num_rows(self) -> int:
        """Get the number of rows in the Arrow table.

        Returns:
            Number of rows.
        """
        return arrow_table_num_rows(self._as_table())

    @property
    def num_columns(self) -> int:
        """Get the number of columns in the Arrow table.

        External/extension API: not called internally.

        Returns:
            Number of columns.
        """
        return arrow_table_num_columns(self._as_table())

    def is_success(self) -> bool:
        """Check if the operation was successful.

        Returns:
            True if Arrow table data is available, False otherwise.
        """
        return self.data is not None

    def get_data(self) -> "Any":
        """Get the Arrow payload from the result.

        Returns the value shaped by ``arrow_table_to_return_format``: a
        ``pa.Table`` for ``return_format='table'``, a ``pa.RecordBatchReader``
        for ``'reader'``, a single ``pa.RecordBatch`` for ``'batch'``, or a
        ``list[pa.RecordBatch]`` for ``'batches'``.

        A single-pass payload (a ``pa.RecordBatchReader``, a C stream, or a batch
        iterator) is handed out as the live stream, after which the row helpers
        raise instead of reading a stream the caller may have advanced. Once a row
        helper has materialized a single-pass payload, each call returns a new
        ``pa.RecordBatchReader`` over the materialized rows.

        Raises:
            ValueError: If no Arrow data is available.
        """
        if self.data is None:
            msg = "No Arrow data available for this result"
            raise ValueError(msg)
        if not self._is_single_pass():
            return self.data
        if self._cached_table is not None:
            return arrow_table_to_return_format(self._cached_table, "reader")
        self._source_consumed = True
        return self.data

    def to_pandas(self) -> "PandasDataFrame":
        """Convert Arrow data to pandas DataFrame.

        Returns:
            pandas DataFrame containing the result data.
        """
        return arrow_table_to_pandas(self._as_table())

    def to_polars(self) -> "PolarsDataFrame":
        """Convert Arrow data to Polars DataFrame.

        Returns:
            Polars DataFrame containing the result data.
        """
        return arrow_table_to_polars(self._as_table())

    def to_dict(self) -> "list[dict[str, Any]]":
        """Convert Arrow data to list of dictionaries.

        Returns:
            List of dictionaries, one per row.
        """
        return arrow_table_to_pylist(self._as_table())

    def write_to_storage_sync(
        self,
        destination: "StorageDestination",
        *,
        format_hint: "StorageFormat | None" = None,
        storage_options: "dict[str, Any] | None" = None,
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
        pipeline: "SyncStoragePipeline | None" = None,
    ) -> "StorageTelemetry":
        if self.data is None:
            msg = "No Arrow table available for this result"
            raise ValueError(msg)
        if hasattr(self.data, "__aiter__"):
            msg = "Async Arrow batch sources require write_to_storage_async"
            raise TypeError(msg)
        batch_iter: Any = None
        result_metadata = self._metadata
        stream_close = result_metadata.get("stream_close") if isinstance(result_metadata, dict) else None
        table_data = self.data if self._cached_table is None else self._cached_table
        if self._cached_table is None and self._is_single_pass():
            if self._source_consumed:
                msg = (
                    "Arrow stream for this result was already handed out by get_data() or written to storage; "
                    "call the row helpers first to keep the rows available"
                )
                raise ValueError(msg)
            self._source_consumed = True
        from sqlspec.storage.pipeline import SyncStoragePipeline, close_sync_arrow_source

        try:
            active_pipeline = pipeline or SyncStoragePipeline()
            table: Any = None
            batches: Any = None
            if has_arrow_table_stats(table_data) and hasattr(table_data, "combine_chunks"):
                table = table_data
            elif type(self.data) is dict or isinstance(self.data, Mapping):
                table = coerce_arrow_table(self.data)
            elif has_arrow_table_stats(self.data) or hasattr(self.data, "__arrow_c_stream__"):
                batches = self.data
            elif (
                (isinstance(self.data, Iterable) and not isinstance(self.data, (str, bytes, bytearray)))
                or callable(getattr(self.data, "to_batches", None))
                or callable(getattr(self.data, "iter_batches", None))
            ):
                batch_iter = self._resolve_arrow_result_batches_source(self.data)
                batches = batch_iter
            else:
                table = coerce_arrow_table(self.data)
            if batches is None:
                return active_pipeline.write_arrow(
                    table,
                    destination,
                    format_hint=format_hint,
                    storage_options=storage_options,
                    compression=compression,
                    write_options=write_options,
                    overwrite=overwrite,
                )
            return active_pipeline.write_arrow_batches(
                destination,
                batches,
                file_format=format_hint or "parquet",
                compression=compression,
                write_options=write_options,
                storage_options=storage_options,
                overwrite=overwrite,
            )
        finally:
            if batch_iter is not None and batch_iter is not self.data:
                close_sync_arrow_source(batch_iter)
            close_sync_arrow_source(self.data)
            if callable(stream_close):
                with contextlib.suppress(Exception):
                    stream_close()

    async def write_to_storage_async(
        self,
        destination: "StorageDestination",
        *,
        format_hint: "StorageFormat | None" = None,
        storage_options: "dict[str, Any] | None" = None,
        compression: str | None = None,
        write_options: "dict[str, Any] | None" = None,
        overwrite: bool = True,
        pipeline: "AsyncStoragePipeline | None" = None,
    ) -> "StorageTelemetry":
        if self.data is None:
            msg = "No Arrow table available for this result"
            raise ValueError(msg)
        batch_iter: Any = None
        telemetry: StorageTelemetry | None = None
        pending_exc: BaseException | None = None
        result_metadata = self._metadata
        stream_aclose = result_metadata.get("stream_aclose") if isinstance(result_metadata, dict) else None
        stream_close = result_metadata.get("stream_close") if isinstance(result_metadata, dict) else None
        table_data = self.data if self._cached_table is None else self._cached_table
        if self._cached_table is None and self._is_single_pass():
            if self._source_consumed:
                msg = (
                    "Arrow stream for this result was already handed out by get_data() or written to storage; "
                    "call the row helpers first to keep the rows available"
                )
                raise ValueError(msg)
            self._source_consumed = True
        import asyncio

        from sqlspec.storage.pipeline import AsyncStoragePipeline, close_async_arrow_result_resources

        try:
            active_pipeline = pipeline or AsyncStoragePipeline()
            table: Any = None
            batches: Any = None
            if hasattr(self.data, "__aiter__"):
                batches = self.data
            elif has_arrow_table_stats(table_data) and hasattr(table_data, "combine_chunks"):
                table = table_data
            elif type(self.data) is dict or isinstance(self.data, Mapping):
                table = coerce_arrow_table(self.data)
            elif has_arrow_table_stats(self.data) or hasattr(self.data, "__arrow_c_stream__"):
                batches = self.data
            elif (
                (isinstance(self.data, Iterable) and not isinstance(self.data, (str, bytes, bytearray)))
                or callable(getattr(self.data, "to_batches", None))
                or callable(getattr(self.data, "iter_batches", None))
            ):
                batch_iter = self._resolve_arrow_result_batches_source(self.data)
                batches = batch_iter
            else:
                table = coerce_arrow_table(self.data)
            if batches is None:
                telemetry = await active_pipeline.write_arrow(
                    table,
                    destination,
                    format_hint=format_hint,
                    storage_options=storage_options,
                    compression=compression,
                    write_options=write_options,
                    overwrite=overwrite,
                )
            else:
                telemetry = await active_pipeline.write_arrow_batches_async(
                    destination,
                    batches,
                    file_format=format_hint or "parquet",
                    compression=compression,
                    write_options=write_options,
                    storage_options=storage_options,
                    overwrite=overwrite,
                )
        except BaseException as exc:
            pending_exc = exc
        cleanup_cancel: asyncio.CancelledError | None = None
        try:
            await close_async_arrow_result_resources(
                self.data,
                batch_iter=batch_iter,
                stream_aclose=stream_aclose if callable(stream_aclose) else None,
                stream_close=stream_close if callable(stream_close) else None,
            )
        except asyncio.CancelledError as caught_cancel:
            cleanup_cancel = caught_cancel
        if pending_exc is not None:
            raise pending_exc
        if cleanup_cancel is not None:
            raise cleanup_cancel
        if telemetry is None:
            msg = "Unreachable"
            raise RuntimeError(msg)
        return telemetry

    def _as_table(self) -> "ArrowTable":
        if self._cached_table is not None:
            return self._cached_table
        if self.data is None:
            msg = "No Arrow table available for this result"
            raise ValueError(msg)
        if hasattr(self.data, "__aiter__"):
            msg = "Async Arrow batch sources cannot be materialized synchronously; use write_to_storage_async"
            raise TypeError(msg)
        if self._source_consumed:
            msg = (
                "Arrow stream for this result was already handed out by get_data() or written to storage; "
                "call the row helpers first to keep the rows available"
            )
            raise ValueError(msg)
        result_metadata = self._metadata
        stream_close = result_metadata.get("stream_close") if isinstance(result_metadata, dict) else None
        try:
            table = coerce_arrow_table(self.data)
        finally:
            if callable(stream_close):
                from sqlspec.storage.pipeline import close_sync_arrow_source

                close_sync_arrow_source(self.data)
                with contextlib.suppress(Exception):
                    stream_close()
        self._cached_table = table
        return table

    def _is_single_pass(self) -> bool:
        data = self.data
        return not (has_arrow_table_stats(data) or isinstance(data, (Sequence, Mapping)))

    def _resolve_arrow_result_batches_source(self, data: Any) -> Any:
        """Resolve an iterable or batch-producing object into a streaming batch source."""
        source = data
        if not isinstance(source, Iterable):
            to_batches_fn = getattr(source, "to_batches", None)
            if callable(to_batches_fn):
                source = to_batches_fn()
            else:
                iter_batches_fn = getattr(source, "iter_batches", None)
                if callable(iter_batches_fn):
                    source = iter_batches_fn()
        iterable_source = cast("Iterable[Any]", source)
        iterator = iter(iterable_source)
        try:
            first = next(iterator, _PEEK_EMPTY)
        except BaseException:
            from sqlspec.storage.pipeline import close_sync_arrow_source

            close_sync_arrow_source(iterator)
            raise
        if first is _PEEK_EMPTY:
            from sqlspec.storage.pipeline import close_sync_arrow_source

            close_sync_arrow_source(iterator)
            return ()
        chained = _ChainedCloseableIterator(first, iterator)
        if has_arrow_table_stats(first) and not hasattr(first, "combine_chunks"):
            return chained
        try:
            _cols, batch_iter = coerce_arrow_batches(chained)
        finally:
            chained.close()
        return batch_iter


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class EmptyResult(StatementResult):
    """Sentinel result used when a stack operation has no driver result."""

    __slots__ = ()

    def __init__(self) -> None:
        super().__init__(statement=_EMPTY_RESULT_STATEMENT, data=_EMPTY_RESULT_DATA, rows_affected=0)

    def __iter__(self) -> "Iterator[Any]":
        return iter(())

    def is_success(self) -> bool:
        return True

    def get_data(self) -> "list[Any]":
        return []


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class CachedSelectResult(SQLResult):
    """Optimized flat-slot SELECT result constructed by cached query fast paths."""

    __slots__ = ("_lazy_cached_state", "_lazy_compiled_sql", "_lazy_config", "_lazy_params", "_lazy_sql")

    def __init__(
        self,
        sql: str,
        config: "StatementConfig",
        cached_state: "ProcessedState",
        compiled_sql: str,
        params: Any,
        data: "list[Any]",
        column_names: "list[str]",
        rows_affected: int,
        row_format: RowFormat = "dict",
        last_inserted_id: int | str | None = None,
        column_types: "dict[str, str] | None" = None,
    ) -> None:
        self._statement = None
        self._lazy_sql: str = sql
        self._lazy_config: StatementConfig = config
        self._lazy_cached_state: ProcessedState = cached_state
        self._lazy_compiled_sql: str = compiled_sql
        self._lazy_params: Any = params
        self._operation_type = "SELECT"
        self.data = data
        self.rows_affected = rows_affected
        self.last_inserted_id = last_inserted_id
        self.execution_time = None
        self._metadata = {"column_types": column_types} if column_types else None

        self.error = None
        self.operation_index = None
        self.parameters = None
        self._row_format = row_format
        self._trusted_row_format = True
        self._materialized_dicts = None
        self._schema_rows_cache = None
        self._schema_row_cache = None

        self._column_names = column_names
        if not column_names and data:
            first_row = data[0]
            if isinstance(first_row, dict):
                self._column_names = list(first_row.keys())
        self.total_count = rows_affected
        self.has_more = False
        self._inserted_ids = None
        self._statement_results = None
        self._errors = None
        self.total_statements = 0
        self.successful_statements = 0

    @property
    def statement(self) -> "SQL":
        """Return the executed SQL statement, materializing it on demand for fast-path results."""
        stmt = self._statement
        if stmt is not None:
            return stmt
        cached_state = self._lazy_cached_state
        stmt = _statement_from_cached_state(
            self._lazy_sql,
            self._lazy_config,
            cached_state,
            self._lazy_compiled_sql or cached_state.compiled_sql,
            self._lazy_params,
        )
        self._statement = stmt
        return stmt

    @statement.setter
    def statement(self, value: "SQL") -> None:
        self._statement = value


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class DMLResult(SQLResult):
    """Optimized result for simple DML operations (INSERT/UPDATE/DELETE).

    Used by the ultra-fast execution path to bypass full SQLResult construction
    and pooling for non-SELECT operations.
    """

    __slots__ = ("_lazy_cached_state", "_lazy_config", "_lazy_params", "_lazy_sql")

    def __init__(
        self, op_type: "OperationType", rows_affected: int = 0, last_inserted_id: int | str | None = None
    ) -> None:
        self._statement = None
        self._lazy_sql: str | None = None
        self._lazy_config: StatementConfig | None = None
        self._lazy_cached_state: ProcessedState | None = None
        self._lazy_params: Any = None
        self.data = _EMPTY_RESULT_DATA
        self.rows_affected = rows_affected
        self.last_inserted_id = last_inserted_id
        self.execution_time = None
        self._metadata = None

        self.error = None
        self._operation_type = op_type
        self.operation_index = None
        self.parameters = None
        self._row_format = "dict"
        self._trusted_row_format = True
        self._materialized_dicts = None
        self._schema_rows_cache = None
        self._schema_row_cache = None

        self._column_names = None
        self.total_count = 0
        self.has_more = False
        self._inserted_ids = None
        self._statement_results = None
        self._errors = None
        self.total_statements = 0
        self.successful_statements = 0

    def __iter__(self) -> "Iterator[Any]":
        return iter(())

    @property
    def statement(self) -> "SQL":
        """Return the executed SQL statement, building it on first access."""
        stmt = self._statement
        if stmt is not None:
            return stmt
        sql, config, state = self._lazy_sql, self._lazy_config, self._lazy_cached_state
        if sql is None or config is None or state is None:
            return _EMPTY_RESULT_STATEMENT
        stmt = _statement_from_cached_state(sql, config, state, state.compiled_sql, self._lazy_params)
        self._statement = stmt
        return stmt

    @statement.setter
    def statement(self, value: "SQL") -> None:
        self._statement = value

    def is_success(self) -> bool:
        return self.rows_affected >= -1

    def get_data(self, *, schema_type: "type[SchemaT] | None" = None) -> "list[Any]":
        return []

    def _bind_source(self, sql: str, config: "StatementConfig", state: "ProcessedState", params: Any) -> None:
        """Record what was executed so ``statement`` can be rebuilt on demand."""
        self._lazy_sql = sql
        self._lazy_config = config
        self._lazy_cached_state = state
        self._lazy_params = params


@mypyc_attr(allow_interpreted_subclasses=False)
class StackResult:
    """Wrapper for per-operation stack results that surfaces driver results directly."""

    __slots__ = ("error", "metadata", "result", "rows_affected", "warning")

    def __init__(
        self,
        result: "StatementResult | ArrowResult | None" = None,
        *,
        rows_affected: int | None = None,
        error: Exception | None = None,
        warning: Any | None = None,
        metadata: "dict[str, Any] | None" = None,
    ) -> None:
        self.result: StatementResult | ArrowResult = result if result is not None else EmptyResult()
        if rows_affected is not None:
            self.rows_affected = rows_affected
        else:
            try:
                result_rows = object.__getattribute__(self.result, "rows_affected")
            except AttributeError:
                self.rows_affected = 0
            else:
                self.rows_affected = int(result_rows)
        self.error = error
        self.warning = warning
        self.metadata = dict(metadata) if metadata else None

    @property
    def result_type(self) -> str:
        """Describe the underlying result type (SQL operation, Arrow, or custom)."""

        if isinstance(self.result, ArrowResult):
            return "ARROW"
        if isinstance(self.result, SQLResult):
            return self.result.operation_type
        return type(self.result).__name__.upper()

    def get_result(self) -> "StatementResult | ArrowResult":
        """Return the underlying driver result."""

        return self.result

    def is_sql_result(self) -> bool:
        """Return True when the underlying result is an SQLResult."""

        return isinstance(self.result, StatementResult) and not isinstance(self.result, ArrowResult)

    def is_arrow_result(self) -> bool:
        """Return True when the underlying result is an ArrowResult.

        External/extension API: not called internally.
        """

        return isinstance(self.result, ArrowResult)

    def is_error(self) -> bool:
        """Return True when the stack operation captured an error."""

        return self.error is not None

    def with_error(self, error: Exception) -> "StackResult":
        """Return a copy of the result that records the provided error."""

        return StackResult(
            result=self.result,
            rows_affected=self.rows_affected,
            warning=self.warning,
            metadata=self.metadata,
            error=error,
        )

    @classmethod
    def from_sql_result(cls, result: "SQLResult") -> "StackResult":
        """Convert a standard SQLResult into a stack-friendly representation."""

        metadata = result._metadata or None
        warning = metadata.get("warning") if metadata else None
        return cls(result=result, rows_affected=result.rows_affected, warning=warning, metadata=metadata)

    @classmethod
    def from_arrow_result(cls, result: "ArrowResult") -> "StackResult":
        """Create a stack result from an ArrowResult instance.

        External/extension API: not called internally.
        """

        metadata = result._metadata or None
        return cls(result=result, rows_affected=result.rows_affected, metadata=metadata)

    @classmethod
    def from_error(cls, error: Exception) -> "StackResult":
        """Create an error-only stack result."""

        return cls(result=EmptyResult(), rows_affected=0, error=error)


def create_sql_result(
    statement: "SQL",
    data: "list[Any] | None" = None,
    rows_affected: int = 0,
    last_inserted_id: int | str | None = None,
    execution_time: float | None = None,
    metadata: "dict[str, Any] | None" = None,
    error: Exception | None = None,
    operation_type: "OperationType" = "SELECT",
    operation_index: int | None = None,
    parameters: Any | None = None,
    column_names: "list[str] | None" = None,
    total_count: int | None = None,
    has_more: bool = False,
    inserted_ids: "list[int | str] | None" = None,
    statement_results: "list[SQLResult] | None" = None,
    errors: "list[str] | None" = None,
    total_statements: int = 0,
    successful_statements: int = 0,
    row_format: RowFormat = "dict",
) -> SQLResult:
    """Create SQLResult instance.

    Args:
        statement: The SQL statement that produced this result.
        data: Result data from query execution (raw driver-native format).
        rows_affected: Number of rows affected by the operation.
        last_inserted_id: Last inserted ID (for INSERT operations).
        execution_time: Execution time in seconds.
        metadata: Additional metadata about the result.
        error: Exception that occurred during execution.
        operation_type: Type of SQL operation performed.
        operation_index: Index of operation in a script.
        parameters: Parameters used for the query.
        column_names: Names of columns in the result set.
        total_count: Total number of rows in the complete result set.
        has_more: Whether there are additional result pages available.
        inserted_ids: List of IDs from INSERT operations.
        statement_results: Results from individual statements in a script.
        errors: List of error messages for script execution.
        total_statements: Total number of statements in a script.
        successful_statements: Count of successful statements in a script.
        row_format: Format of raw rows - "tuple", "dict", or "record".

    Returns:
        SQLResult instance.
    """
    return SQLResult(
        statement=statement,
        data=data,
        rows_affected=rows_affected,
        last_inserted_id=last_inserted_id,
        execution_time=execution_time,
        metadata=metadata,
        error=error,
        operation_type=operation_type,
        operation_index=operation_index,
        parameters=parameters,
        column_names=column_names,
        total_count=total_count,
        has_more=has_more,
        inserted_ids=inserted_ids,
        statement_results=statement_results,
        errors=errors,
        total_statements=total_statements,
        successful_statements=successful_statements,
        row_format=row_format,
    )


def build_arrow_result_from_table(
    statement: "SQL",
    table: "ArrowTable",
    *,
    return_format: "ArrowReturnFormat" = "table",
    batch_size: int | None = None,
    arrow_schema: Any = None,
) -> ArrowResult:
    """Create ArrowResult from a pyarrow table with optional formatting.

    Args:
        statement: SQL statement that produced the table.
        table: Arrow table to wrap.
        return_format: Output format for the Arrow data.
        batch_size: Batch size hint for batch-based formats.
        arrow_schema: Optional pyarrow.Schema for casting.

    Returns:
        ArrowResult instance.
    """

    coerced_table = cast_arrow_table_schema(table, arrow_schema)
    arrow_data = arrow_table_to_return_format(coerced_table, return_format=return_format, batch_size=batch_size)
    rows_affected = arrow_table_num_rows(coerced_table)
    return create_arrow_result(statement=statement, data=arrow_data, rows_affected=rows_affected)


def build_arrow_result_from_reader(
    statement: "SQL",
    reader: Any,
    *,
    return_format: "ArrowReturnFormat" = "reader",
    batch_size: "int | None" = None,
    arrow_schema: Any = None,
) -> ArrowResult:
    """Create ArrowResult from a pyarrow RecordBatchReader without table materialization.

    Args:
        statement: SQL statement that produced the reader.
        reader: RecordBatchReader to wrap or drain.
        return_format: Output format for the Arrow data.
        batch_size: Batch size hint for batch-based formats.
        arrow_schema: Optional pyarrow.Schema for casting.

    Returns:
        ArrowResult instance. rows_affected is -1 for lazy reader payloads.
    """

    arrow_data, rows_affected = arrow_reader_to_return_format(
        reader, return_format=return_format, batch_size=batch_size, arrow_schema=arrow_schema
    )
    return create_arrow_result(statement=statement, data=arrow_data, rows_affected=rows_affected)


def create_arrow_result(
    statement: "SQL",
    data: Any,
    rows_affected: int = 0,
    last_inserted_id: int | str | None = None,
    execution_time: float | None = None,
    metadata: "dict[str, Any] | None" = None,
    schema: "dict[str, Any] | None" = None,
) -> ArrowResult:
    """Create ArrowResult instance.

    Args:
        statement: The SQL statement that produced this result.
        data: Arrow-based result data.
        rows_affected: Number of rows affected by the operation.
        last_inserted_id: Last inserted ID (for INSERT operations).
        execution_time: Execution time in seconds.
        metadata: Additional metadata about the result.
        schema: Optional Arrow schema information.

    Returns:
        ArrowResult instance.
    """
    return ArrowResult(
        statement=statement,
        data=data,
        rows_affected=rows_affected,
        last_inserted_id=last_inserted_id,
        execution_time=execution_time,
        metadata=metadata,
        schema=schema,
    )


def _statement_from_cached_state(
    sql: str, config: "StatementConfig", cached_state: "ProcessedState", compiled_sql: str, params: Any
) -> "SQL":
    """Rebuild the executed statement from cached compilation state."""
    direct_state = ProcessedState(
        compiled_sql=compiled_sql,
        execution_parameters=params,
        parsed_expression=cached_state.parsed_expression,
        operation_type=cached_state.operation_type,
        input_named_parameters=cached_state.input_named_parameters,
        applied_wrap_types=cached_state.applied_wrap_types,
        filter_hash=cached_state.filter_hash,
        parameter_fingerprint=cached_state.parameter_fingerprint,
        parameter_casts=cached_state.parameter_casts,
        validation_errors=cached_state.validation_errors,
        parameter_profile=cached_state.parameter_profile,
        operation_profile=cached_state.operation_profile,
        is_many=False,
        expression_is_shared=True,
    )
    return SQL._create_cached_direct(sql, config, direct_state, pooled=False)


class _ChainedCloseableIterator:
    """Chain a peeked first item with an iterator while releasing the first item and forwarding close()."""

    __slots__ = ("_exhausted_first", "_first", "_iterator")

    def __init__(self, first: Any, iterator: Iterator[Any]) -> None:
        self._first = first
        self._iterator = iterator
        self._exhausted_first = False

    def __iter__(self) -> "_ChainedCloseableIterator":
        return self

    def __next__(self) -> Any:
        if not self._exhausted_first:
            self._exhausted_first = True
            first = self._first
            self._first = None
            return first
        return next(self._iterator)

    def close(self) -> None:
        self._exhausted_first = True
        self._first = None
        from sqlspec.storage.pipeline import close_sync_arrow_source

        close_sync_arrow_source(self._iterator)
