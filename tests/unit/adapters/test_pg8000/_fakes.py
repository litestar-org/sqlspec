"""Shared offline pg8000.dbapi test doubles for unit suites."""

import io
from collections import deque
from collections.abc import Callable, Sequence
from typing import Any, Self

from sqlspec.adapters.pg8000._typing import (
    Pg8000DatabaseError,
    Pg8000DataError,
    Pg8000Error,
    Pg8000IntegrityError,
    Pg8000InterfaceError,
    Pg8000InternalError,
    Pg8000NotSupportedError,
    Pg8000OperationalError,
    Pg8000ProgrammingError,
    pg8000_dbapi,
)

__all__ = ("FakePg8000Connection", "FakePg8000Cursor", "FakePg8000Module", "make_pg_database_error")

DescriptionTuple = tuple[str, int, None, None, None, None, None]


def make_pg_database_error(
    code: str,
    message: str = "database error",
    *,
    detail: str | None = None,
    hint: str | None = None,
    severity: str = "ERROR",
    error_cls: type[Pg8000DatabaseError] = Pg8000DatabaseError,
) -> Pg8000DatabaseError:
    """Build a pg8000 DatabaseError carrying a PostgreSQL ErrorResponse mapping.

    Args:
        code: Five-character PostgreSQL SQLSTATE code.
        message: Primary PostgreSQL error message stored under key ``M``.
        detail: Optional detail message stored under key ``D``.
        hint: Optional hint message stored under key ``H``.
        severity: PostgreSQL severity label stored under key ``S``.
        error_cls: Concrete pg8000 DatabaseError subclass to instantiate.

    Returns:
        Instantiated pg8000 exception carrying the ErrorResponse dictionary.
    """
    payload: dict[str, str] = {"S": severity, "C": code, "M": message}
    if detail is not None:
        payload["D"] = detail
    if hint is not None:
        payload["H"] = hint
    return error_cls(payload)


class FakePg8000Cursor:
    """Offline fake modeling pg8000.dbapi.Cursor behavior."""

    def __init__(self, connection: "FakePg8000Connection") -> None:
        self.connection = connection
        self.description: list[DescriptionTuple] | None = None
        self.rowcount: int = -1
        self.arraysize: int = 1
        self.closed: bool = False
        self.executed: list[tuple[str, Any, Any]] = []
        self.wire_executed: list[tuple[str, Any, Any]] = []
        self.executemany_calls: list[tuple[str, list[Any]]] = []
        self._rows: list[Any] = []
        self._row_index: int = 0

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    def execute(self, operation: str, args: Any = (), stream: Any = None) -> "FakePg8000Cursor":
        """Execute a SQL statement, tracking lazy-begin transactions and COPY streams."""
        if self.closed:
            msg = "Cursor closed"
            raise Pg8000InterfaceError(msg)
        if self.connection._usock is None:
            msg = "connection is closed"
            raise Pg8000InterfaceError(msg)

        if not self.connection._in_transaction and not self.connection.autocommit:
            self.connection._in_transaction = True
            self.connection._transaction_status = b"T"

        effective_args = () if args is None else args
        if len(effective_args) == 0 and stream is None:
            wire_sql, wire_args = operation, effective_args
        else:
            wire_sql, wire_args = pg8000_dbapi.convert_paramstyle("format", operation, effective_args)

        self.executed.append((operation, args, stream))
        self.connection.executed.append((operation, args, stream))
        self.wire_executed.append((wire_sql, wire_args, stream))
        self.connection.wire_executed.append((wire_sql, wire_args, stream))

        if stream is not None:
            self._handle_copy_stream(operation, stream)

        outcome: Any = None
        if self.connection.execute_handler is not None:
            outcome = self.connection.execute_handler(operation, args, stream)
        elif self.connection._queued_results:
            outcome = self.connection._queued_results.popleft()

        if isinstance(outcome, BaseException):
            if self.connection._in_transaction:
                self.connection._transaction_status = b"E"
            raise outcome

        if outcome is None:
            self._rows = []
            self._row_index = 0
            self.description = None
            self.rowcount = 0 if stream is not None else -1
            return self

        rows, description, rowcount = outcome
        self._rows = [list(row) if isinstance(row, (list, tuple)) else row for row in rows] if rows is not None else []
        self._row_index = 0
        self.description = list(description) if description is not None else None
        self.rowcount = rowcount
        return self

    def executemany(self, operation: str, param_sets: Sequence[Any]) -> None:
        """Execute a statement across a sequence of parameter sets."""
        param_list = list(param_sets)
        self.executemany_calls.append((operation, param_list))
        self.connection.executemany_calls.append((operation, param_list))

        if not param_list:
            self._rows = []
            self._row_index = 0
            self.description = None
            self.rowcount = -1
            return

        rowcounts: list[int] = []
        for params in param_list:
            self.execute(operation, params)
            rowcounts.append(self.rowcount)

        self.rowcount = -1 if -1 in rowcounts else sum(rowcounts)

    def fetchone(self) -> Any:
        """Return the next result row matching pg8000.dbapi.Cursor.fetchone()."""
        if self._row_index >= len(self._rows):
            return None
        row = self._rows[self._row_index]
        self._row_index += 1
        return row

    def fetchmany(self, size: int | None = None) -> tuple[Any, ...]:
        """Return up to size rows as a tuple matching pg8000.dbapi.Cursor.fetchmany()."""
        count = self.arraysize if size is None else size
        if count <= 0 or self._row_index >= len(self._rows):
            return ()
        end = self._row_index + count
        batch = self._rows[self._row_index : end]
        self._row_index = min(end, len(self._rows))
        return tuple(batch)

    def fetchall(self) -> tuple[Any, ...]:
        """Return all remaining rows as a tuple matching pg8000.dbapi.Cursor.fetchall()."""
        remaining = self._rows[self._row_index :]
        self._row_index = len(self._rows)
        return tuple(remaining)

    def close(self) -> None:
        """Mark the cursor closed and increment connection tracking."""
        if not self.closed:
            self.closed = True
            self.connection.cursor_close_calls += 1

    def _handle_copy_stream(self, operation: str, stream: Any) -> None:
        upper_op = operation.upper()
        is_copy_to = "TO STDOUT" in upper_op or (hasattr(stream, "write") and not hasattr(stream, "read"))
        if is_copy_to:
            for chunk in self.connection.copy_out_chunks:
                stream.write(chunk)
            return

        if hasattr(stream, "read"):
            chunks: list[Any] = []
            while True:
                piece = stream.read(8192)
                if not piece:
                    break
                chunks.append(piece)
            if chunks:
                first = chunks[0]
                payload: bytes | str = b"".join(chunks) if isinstance(first, bytes) else "".join(chunks)
            else:
                payload = "" if isinstance(stream, io.TextIOBase) else b""
            self.connection.copy_in_payloads.append(payload)


class FakePg8000Connection:
    """Offline fake modeling pg8000.dbapi.Connection behavior."""

    def __init__(
        self,
        *,
        connect_kwargs: dict[str, Any] | None = None,
        autocommit: bool = False,
        execute_handler: Callable[[str, Any, Any], Any] | None = None,
    ) -> None:
        self.autocommit: bool = autocommit
        self._in_transaction: bool = False
        self._transaction_status: bytes = b"I"
        self._usock: object | None = object()
        self._sock: object | None = object()
        self.closed: bool = False
        self.close_calls: int = 0
        self.commit_calls: int = 0
        self.rollback_calls: int = 0
        self.cursor_calls: int = 0
        self.cursor_close_calls: int = 0
        self.executed: list[tuple[str, Any, Any]] = []
        self.wire_executed: list[tuple[str, Any, Any]] = []
        self.simple_executed: list[str] = []
        self.executemany_calls: list[tuple[str, list[Any]]] = []
        self.connect_kwargs: dict[str, Any] = dict(connect_kwargs) if connect_kwargs else {}
        self.pg_types: dict[int, Callable[..., Any]] = {}
        self.py_types: dict[type[Any], Callable[..., Any]] = {}
        self.in_adapters: list[tuple[int, Callable[..., Any]]] = []
        self.out_adapters: list[tuple[type[Any], Callable[..., Any]]] = []
        self.copy_in_payloads: list[bytes | str] = []
        self.copy_out_chunks: list[bytes | str] = []
        self.execute_handler = execute_handler
        self._queued_results: deque[Any] = deque()
        self.raise_on_commit: Exception | None = None
        self.raise_on_rollback: Exception | None = None
        self.raise_on_close: Exception | None = None

    def cursor(self) -> FakePg8000Cursor:
        """Create a new fake cursor attached to this connection."""
        if self._usock is None:
            msg = "connection is closed"
            raise Pg8000InterfaceError(msg)
        self.cursor_calls += 1
        return FakePg8000Cursor(self)

    def execute_simple(self, statement: str) -> Any:
        """Execute a simple-query statement directly on the connection."""
        if self._usock is None:
            msg = "connection is closed"
            raise Pg8000InterfaceError(msg)
        self.simple_executed.append(statement)
        self.executed.append((statement, (), None))
        self.wire_executed.append((statement, (), None))

        outcome: Any = None
        if self.execute_handler is not None:
            outcome = self.execute_handler(statement, (), None)
        elif self._queued_results:
            outcome = self._queued_results.popleft()

        if isinstance(outcome, BaseException):
            if self._in_transaction:
                self._transaction_status = b"E"
            raise outcome

        upper = statement.strip().upper()
        if upper.startswith("BEGIN"):
            self._in_transaction = True
            self._transaction_status = b"T"
        elif upper.startswith(("COMMIT", "ROLLBACK")):
            self._in_transaction = False
            self._transaction_status = b"I"
        elif not self.autocommit and not self._in_transaction:
            self._in_transaction = True
            self._transaction_status = b"T"
        return outcome

    def commit(self) -> None:
        """Commit the active transaction."""
        if self._usock is None:
            msg = "connection is closed"
            raise Pg8000InterfaceError(msg)
        if self.raise_on_commit is not None:
            raise self.raise_on_commit
        self.commit_calls += 1
        self._in_transaction = False
        self._transaction_status = b"I"

    def rollback(self) -> None:
        """Roll back the active transaction."""
        if self._usock is None:
            msg = "connection is closed"
            raise Pg8000InterfaceError(msg)
        if self.raise_on_rollback is not None:
            raise self.raise_on_rollback
        self.rollback_calls += 1
        self._in_transaction = False
        self._transaction_status = b"I"

    def close(self) -> None:
        """Close the connection, raising InterfaceError on repeated calls."""
        if self._usock is None:
            msg = "connection is closed"
            raise Pg8000InterfaceError(msg)
        self.close_calls += 1
        self._usock = None
        self._sock = None
        self.closed = True
        self._in_transaction = False
        self._transaction_status = b"I"
        if self.raise_on_close is not None:
            raise self.raise_on_close

    def register_in_adapter(self, oid: int, in_func: Callable[..., Any]) -> None:
        """Record an input adapter mapping a PostgreSQL OID to a Python decoder."""
        self.in_adapters.append((oid, in_func))
        self.pg_types[oid] = in_func

    def register_out_adapter(self, typ: type[Any], out_func: Callable[..., Any]) -> None:
        """Record an output adapter mapping a Python type to a PostgreSQL encoder."""
        self.out_adapters.append((typ, out_func))
        self.py_types[typ] = out_func

    def queue_result(
        self,
        *,
        rows: Sequence[tuple[Any, ...]] | None = None,
        columns: Sequence[tuple[str, int]] | None = None,
        rowcount: int = -1,
    ) -> None:
        """Enqueue a result tuple with pg8000-style 7-tuple column descriptions."""
        description: list[DescriptionTuple] | None = (
            [(name, oid, None, None, None, None, None) for name, oid in columns] if columns is not None else None
        )
        self._queued_results.append((list(rows) if rows is not None else [], description, rowcount))

    def queue_error(self, error: BaseException) -> None:
        """Enqueue an exception to be raised on the next cursor execution."""
        self._queued_results.append(error)


class FakePg8000Module:
    """Offline fake modeling the pg8000.dbapi module interface."""

    apilevel = "2.0"
    paramstyle = "format"
    threadsafety = 1
    Error = Pg8000Error
    InterfaceError = Pg8000InterfaceError
    DatabaseError = Pg8000DatabaseError
    DataError = Pg8000DataError
    OperationalError = Pg8000OperationalError
    IntegrityError = Pg8000IntegrityError
    InternalError = Pg8000InternalError
    ProgrammingError = Pg8000ProgrammingError
    NotSupportedError = Pg8000NotSupportedError

    def __init__(self, connect_factory: Callable[..., FakePg8000Connection] | None = None) -> None:
        self.connect_factory = connect_factory
        self.connect_calls: list[dict[str, Any]] = []
        self.connections: list[FakePg8000Connection] = []

    def connect(self, *args: Any, **kwargs: Any) -> FakePg8000Connection:
        """Record connection parameters and return a FakePg8000Connection."""
        recorded = dict(kwargs)
        if args:
            recorded["_args"] = args
        self.connect_calls.append(recorded)
        conn = (
            self.connect_factory(*args, **kwargs)
            if self.connect_factory is not None
            else FakePg8000Connection(connect_kwargs=recorded)
        )
        self.connections.append(conn)
        return conn
