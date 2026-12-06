"""In-memory pydrda stand-ins reproducing verified pydrda 0.6.4 behavior for unit tests."""

from collections import deque
from typing import TYPE_CHECKING, Any

from sqlspec.adapters.pydrda._typing import PydrdaDisconnectByPeer, PydrdaError

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

__all__ = (
    "DiagnosticAttributeError",
    "FakeAsyncSocketStream",
    "FakeDrdaAioModule",
    "FakeDrdaModule",
    "FakePydrdaAsyncConnection",
    "FakePydrdaAsyncCursor",
    "FakePydrdaConnection",
    "FakePydrdaCursor",
    "FakePydrdaDisconnectByPeer",
    "FakePydrdaError",
    "FakeSocket",
    "FakeStreamWriter",
    "db2_description",
    "pydrda_error",
)

_QUERY_KEYWORDS = frozenset({"SELECT", "WITH", "VALUES"})
_DATA_CHANGE_MARKERS = ("FINAL TABLE", "NEW TABLE", "OLD TABLE")
_READ_ONLY_KEYWORDS = frozenset({"SELECT", "WITH", "VALUES", "SET", "COMMIT", "ROLLBACK"})


class FakePydrdaError(PydrdaError):
    """Stand-in for ``drda.Error`` carrying structured ``sqlcode``, ``sqlstate``, and ``message``."""


class FakePydrdaDisconnectByPeer(PydrdaDisconnectByPeer):
    """Stand-in for ``drda.DisconnectByPeer`` (which subclasses ``Warning``, not ``drda.Error``)."""


class DiagnosticAttributeError(Exception):
    """Non-driver exception exposing Db2 diagnostics as attributes instead of message text."""

    def __init__(
        self,
        message: str,
        *,
        sqlstate: str | None = None,
        state: str | None = None,
        sqlcode: int | str | None = None,
        error_code: int | str | None = None,
    ) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.state = state
        self.sqlcode = sqlcode
        self.error_code = error_code


def pydrda_error(sqlcode: int, sqlstate: str, message: str, *, reason: int | None = None) -> FakePydrdaError:
    """Build a structured ``FakePydrdaError`` matching ``drda.Error`` diagnostics.

    Args:
        sqlcode: Negative Db2 SQLCODE such as ``-803``.
        sqlstate: Five-character SQLSTATE such as ``"23505"``.
        message: Human-readable Db2 diagnostic text.
        reason: Optional Db2 reason code appended as ``Reason code "<n>".``.

    Returns:
        FakePydrdaError: Ready-to-raise driver error instance.
    """
    reason_part = f' Reason code "{reason}".' if reason is not None else ""
    return FakePydrdaError(sqlcode, sqlstate, f"{message}{reason_part}")


def db2_description(*names: str) -> list[tuple[Any, ...]]:
    """Build DB-API 7-tuples matching Db2 column-name folding rules.

    Unquoted names fold to uppercase while double-quoted names retain their exact case.

    Args:
        *names: Column names as written in the SELECT list.

    Returns:
        list[tuple[Any, ...]]: Seven-item cursor description tuples.
    """
    folded = [name[1:-1] if len(name) > 1 and name[0] == name[-1] == '"' else name.upper() for name in names]
    return [(name, None, None, None, None, None, True) for name in folded]


class FakeSocket:
    """Fake sync socket reproducing pydrda 0.6.4 ``Connection.is_connect()`` behavior.

    After ``close()``, ``fileno()`` returns ``-1`` while ``bool(sock)`` stays ``True`` because
    ``drda.connection.Connection.close()`` closes the socket without clearing ``self.sock``.
    """

    def __init__(self, *, fd: int = 10) -> None:
        self._fd = fd
        self.closed = False

    def fileno(self) -> int:
        """Return ``-1`` after close and the fake file descriptor while open."""
        return -1 if self.closed else self._fd

    def close(self) -> None:
        """Mark the fake socket closed."""
        self.closed = True

    def __bool__(self) -> bool:
        """Remain truthy after close to mirror ``socket.socket`` truthiness in pydrda 0.6.4."""
        return True


class FakeStreamWriter:
    """Fake ``asyncio.StreamWriter`` whose ``is_closing()`` flips to ``True`` on close."""

    def __init__(self) -> None:
        self._closing = False
        self.wait_closed_calls = 0

    def is_closing(self) -> bool:
        """Return whether ``close()`` has been called."""
        return self._closing

    def close(self) -> None:
        """Transition the writer into the closing state."""
        self._closing = True

    async def wait_closed(self) -> None:
        """Record awaiting writer shutdown."""
        self.wait_closed_calls += 1


class FakeAsyncSocketStream:
    """Stand-in for ``drda.aio.stream.AsyncSocketStream`` wrapping a ``FakeStreamWriter``."""

    def __init__(self) -> None:
        self._writer: FakeStreamWriter | None = FakeStreamWriter()
        self.closed = False

    async def close(self) -> None:
        """Close the wrapped writer and mark the stream closed."""
        self.closed = True
        if self._writer is not None:
            self._writer.close()
            await self._writer.wait_closed()

    def __bool__(self) -> bool:
        """Mirror ``AsyncSocketStream.__bool__`` checking writer presence and ``is_closing()``."""
        return self._writer is not None and not self._writer.is_closing()


class FakePydrdaCursor:
    """Scripted synchronous cursor reproducing pydrda 0.6.4 query routing and rowcount quirks."""

    def __init__(
        self,
        rows: "Sequence[Any] | None" = None,
        description: "Sequence[tuple[Any, ...]] | None" = None,
        rowcount: int = -1,
        error: BaseException | None = None,
        responder: "Callable[[str, Any], tuple[Sequence[Any], Sequence[tuple[Any, ...]] | None, int]] | None" = None,
    ) -> None:
        self.rows: list[Any] = list(rows) if rows is not None else []
        self.description: list[tuple[Any, ...]] | None = list(description) if description is not None else None
        self._base_rowcount = rowcount
        self.rowcount = rowcount
        self.error = error
        self._responder = responder
        self.arraysize = 1
        self.query: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.query_flags: list[bool] = []
        self.closed = False
        self.connection: FakePydrdaConnection | None = None
        self._pending_rows: deque[Any] = deque(self.rows)

    def execute(self, query: str, args: "Sequence[Any] | None" = None) -> None:
        """Record the statement, route query vs non-query, and update manual-UOW tracking."""
        self.query = query
        self.executed.append((query, args))
        is_query = _is_query(query)
        self.query_flags.append(is_query)
        if self.connection is not None:
            self.connection.executed.append((query, args))
            self.connection.in_transaction = True
            if _is_write_sql(query):
                self.connection.uncommitted_writes += 1
        if self.error is not None:
            raise self.error
        if self._responder is not None:
            rows, description, rowcount = self._responder(query, args)
            self._pending_rows = deque(rows) if is_query else deque()
            self.description = list(description) if (is_query and description is not None) else None
            self.rowcount = rowcount
            return
        self.rowcount = self._base_rowcount
        if is_query:
            self._pending_rows = deque(self.rows)
        else:
            self._pending_rows = deque()
            self.description = None

    def executemany(self, query: str, seq_of_params: "Sequence[Sequence[Any]]") -> None:
        """Loop over parameter rows and sum ``rowcount`` per call, reproducing pydrda ``-N`` totals."""
        total = 0
        for params in seq_of_params:
            self.execute(query, params)
            total += self.rowcount
        self.rowcount = total

    def fetchone(self) -> Any:
        """Pop and return the next pending row or ``None``."""
        if self._pending_rows:
            return self._pending_rows.popleft()
        return None

    def fetchmany(self, size: int | None = None) -> list[Any]:
        """Return up to ``size`` pending rows (defaulting to ``arraysize``)."""
        limit = self.arraysize if size is None else size
        result: list[Any] = []
        for _ in range(limit):
            row = self.fetchone()
            if row is None:
                break
            result.append(row)
        return result

    def fetchall(self) -> list[Any]:
        """Drain and return all remaining pending rows."""
        result = list(self._pending_rows)
        self._pending_rows.clear()
        return result

    def close(self) -> None:
        """Mark the cursor closed."""
        self.closed = True


class FakePydrdaConnection:
    """Fake synchronous ``drda.connection.Connection`` with manual-UOW and quirk F6 behavior."""

    def __init__(
        self,
        *,
        host: str = "localhost",
        database: str = "TESTDB",
        port: int = 50000,
        user: str | None = None,
        password: str | None = None,
        use_ssl: bool = False,
        ssl_client_cert_path: str | None = None,
        timeout: float | None = None,
        cursors: "Sequence[FakePydrdaCursor] | None" = None,
        commit_error: BaseException | None = None,
        rollback_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self.host = host
        self.database = database
        self.port = port
        self.user = user
        self.password = password
        self.use_ssl = use_ssl
        self.ssl_client_cert_path = ssl_client_cert_path
        self.timeout = timeout
        self.sock = FakeSocket()
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.in_transaction = False
        self.uncommitted_writes = 0
        self.executed: list[tuple[str, Any]] = []
        self.cursors: list[FakePydrdaCursor] = []
        self._scripted_cursors: deque[FakePydrdaCursor] = deque(cursors or ())
        self.commit_error = commit_error
        self.rollback_error = rollback_error
        self.close_error = close_error

    def cursor(self, factory: Any = None, cursor_factory: Any = None) -> FakePydrdaCursor:
        """Return the next scripted cursor or a fresh ``FakePydrdaCursor``."""
        del factory, cursor_factory
        cursor = self._scripted_cursors.popleft() if self._scripted_cursors else FakePydrdaCursor()
        cursor.connection = self
        self.cursors.append(cursor)
        return cursor

    def is_connect(self) -> bool:
        """Reproduce pydrda 0.6.4 ``bool(self.sock)`` remaining ``True`` even after ``close()``."""
        return bool(self.sock)

    def commit(self) -> None:
        """Commit the open unit of work and clear uncommitted write state."""
        if self.commit_error is not None:
            raise self.commit_error
        self.commits += 1
        self.in_transaction = False
        self.uncommitted_writes = 0

    def rollback(self) -> None:
        """Roll back the open unit of work and clear uncommitted write state."""
        if self.rollback_error is not None:
            raise self.rollback_error
        self.rollbacks += 1
        self.in_transaction = False
        self.uncommitted_writes = 0

    def close(self) -> None:
        """Close the socket without clearing ``self.sock`` and reset transaction state."""
        self.sock.close()
        self.closed = True
        self.in_transaction = False
        self.uncommitted_writes = 0
        if self.close_error is not None:
            raise self.close_error


class FakePydrdaAsyncCursor:
    """Scripted asynchronous cursor reproducing pydrda 0.6.4 ``AsyncCursor`` behavior."""

    def __init__(
        self,
        rows: "Sequence[Any] | None" = None,
        description: "Sequence[tuple[Any, ...]] | None" = None,
        rowcount: int = -1,
        error: BaseException | None = None,
        responder: "Callable[[str, Any], tuple[Sequence[Any], Sequence[tuple[Any, ...]] | None, int]] | None" = None,
    ) -> None:
        self.rows: list[Any] = list(rows) if rows is not None else []
        self.description: list[tuple[Any, ...]] | None = list(description) if description is not None else None
        self._base_rowcount = rowcount
        self.rowcount = rowcount
        self.error = error
        self._responder = responder
        self.arraysize = 1
        self.query: str | None = None
        self.executed: list[tuple[str, Any]] = []
        self.query_flags: list[bool] = []
        self.closed = False
        self.connection: FakePydrdaAsyncConnection | None = None
        self._pending_rows: deque[Any] = deque(self.rows)

    async def execute(self, query: str, args: "Sequence[Any] | None" = None) -> None:
        """Record the statement, route query vs non-query, and update manual-UOW tracking."""
        self.query = query
        self.executed.append((query, args))
        is_query = _is_query(query)
        self.query_flags.append(is_query)
        if self.connection is not None:
            self.connection.executed.append((query, args))
            self.connection.in_transaction = True
            if _is_write_sql(query):
                self.connection.uncommitted_writes += 1
        if self.error is not None:
            raise self.error
        if self._responder is not None:
            rows, description, rowcount = self._responder(query, args)
            self._pending_rows = deque(rows) if is_query else deque()
            self.description = list(description) if (is_query and description is not None) else None
            self.rowcount = rowcount
            return
        self.rowcount = self._base_rowcount
        if is_query:
            self._pending_rows = deque(self.rows)
        else:
            self._pending_rows = deque()
            self.description = None

    async def executemany(self, query: str, seq_of_params: "Sequence[Sequence[Any]]") -> None:
        """Loop over parameter rows and sum ``rowcount`` per call, reproducing pydrda ``-N`` totals."""
        total = 0
        for params in seq_of_params:
            await self.execute(query, params)
            total += self.rowcount
        self.rowcount = total

    async def fetchone(self) -> Any:
        """Pop and return the next pending row or ``None``."""
        if self._pending_rows:
            return self._pending_rows.popleft()
        return None

    async def fetchmany(self, size: int | None = None) -> list[Any]:
        """Return up to ``size`` pending rows (defaulting to ``arraysize``)."""
        limit = self.arraysize if size is None else size
        result: list[Any] = []
        for _ in range(limit):
            row = await self.fetchone()
            if row is None:
                break
            result.append(row)
        return result

    async def fetchall(self) -> list[Any]:
        """Drain and return all remaining pending rows."""
        result = list(self._pending_rows)
        self._pending_rows.clear()
        return result

    async def close(self) -> None:
        """Mark the async cursor closed."""
        self.closed = True


class FakePydrdaAsyncConnection:
    """Fake ``drda.aio.connection.AsyncConnection`` with sync ``cursor()`` and async lifecycle."""

    def __init__(
        self,
        *,
        host: str = "localhost",
        database: str = "TESTDB",
        port: int = 50000,
        user: str | None = None,
        password: str | None = None,
        use_ssl: bool = False,
        ssl_client_cert_path: str | None = None,
        timeout: float | None = None,
        cursors: "Sequence[FakePydrdaAsyncCursor] | None" = None,
        commit_error: BaseException | None = None,
        rollback_error: BaseException | None = None,
        close_error: BaseException | None = None,
    ) -> None:
        self.host = host
        self.database = database
        self.port = port
        self.user = user
        self.password = password
        self.use_ssl = use_ssl
        self.ssl_client_cert_path = ssl_client_cert_path
        self.timeout = timeout
        self.sock = FakeAsyncSocketStream()
        self.commits = 0
        self.rollbacks = 0
        self.closed = False
        self.in_transaction = False
        self.uncommitted_writes = 0
        self.executed: list[tuple[str, Any]] = []
        self.cursors: list[FakePydrdaAsyncCursor] = []
        self._scripted_cursors: deque[FakePydrdaAsyncCursor] = deque(cursors or ())
        self.commit_error = commit_error
        self.rollback_error = rollback_error
        self.close_error = close_error

    def cursor(self, factory: Any = None, cursor_factory: Any = None) -> FakePydrdaAsyncCursor:
        """Synchronously return a ``FakePydrdaAsyncCursor`` matching ``AsyncConnection.cursor()``."""
        del factory, cursor_factory
        cursor = self._scripted_cursors.popleft() if self._scripted_cursors else FakePydrdaAsyncCursor()
        cursor.connection = self
        self.cursors.append(cursor)
        return cursor

    def is_connect(self) -> bool:
        """Return ``bool(self.sock)``, reflecting writer ``is_closing()`` state."""
        return bool(self.sock)

    async def commit(self) -> None:
        """Asynchronously commit the open unit of work."""
        if self.commit_error is not None:
            raise self.commit_error
        self.commits += 1
        self.in_transaction = False
        self.uncommitted_writes = 0

    async def rollback(self) -> None:
        """Asynchronously roll back the open unit of work."""
        if self.rollback_error is not None:
            raise self.rollback_error
        self.rollbacks += 1
        self.in_transaction = False
        self.uncommitted_writes = 0

    async def close(self) -> None:
        """Asynchronously close the underlying stream writer and reset transaction state."""
        await self.sock.close()
        self.closed = True
        self.in_transaction = False
        self.uncommitted_writes = 0
        if self.close_error is not None:
            raise self.close_error


class FakeDrdaAioModule:
    """Stand-in for the ``drda.aio`` module recording async ``connect()`` calls."""

    AsyncConnection = FakePydrdaAsyncConnection
    AsyncCursor = FakePydrdaAsyncCursor

    def __init__(
        self,
        connections: "Sequence[FakePydrdaAsyncConnection] | None" = None,
        connect_error: BaseException | None = None,
    ) -> None:
        self._scripted: deque[FakePydrdaAsyncConnection] = deque(connections or ())
        self.connect_error = connect_error
        self.connect_calls: list[dict[str, Any]] = []
        self.connections: list[FakePydrdaAsyncConnection] = []

    async def connect(self, **kwargs: Any) -> FakePydrdaAsyncConnection:
        """Record connect kwargs and return a scripted or newly constructed async connection."""
        self.connect_calls.append(dict(kwargs))
        if self.connect_error is not None:
            raise self.connect_error
        conn = self._scripted.popleft() if self._scripted else FakePydrdaAsyncConnection(**kwargs)
        self.connections.append(conn)
        return conn


class FakeDrdaModule:
    """Stand-in for the top-level ``drda`` module recording sync ``connect()`` calls."""

    Error = FakePydrdaError
    DisconnectByPeer = FakePydrdaDisconnectByPeer
    Connection = FakePydrdaConnection
    Cursor = FakePydrdaCursor

    def __init__(
        self,
        connections: "Sequence[FakePydrdaConnection] | None" = None,
        connect_error: BaseException | None = None,
        aio_module: FakeDrdaAioModule | None = None,
    ) -> None:
        self._scripted: deque[FakePydrdaConnection] = deque(connections or ())
        self.connect_error = connect_error
        self.connect_calls: list[dict[str, Any]] = []
        self.connections: list[FakePydrdaConnection] = []
        self.aio = aio_module if aio_module is not None else FakeDrdaAioModule()

    def connect(self, **kwargs: Any) -> FakePydrdaConnection:
        """Record connect kwargs and return a scripted or newly constructed sync connection."""
        self.connect_calls.append(dict(kwargs))
        if self.connect_error is not None:
            raise self.connect_error
        conn = self._scripted.popleft() if self._scripted else FakePydrdaConnection(**kwargs)
        self.connections.append(conn)
        return conn


def _strip_leading_comments(sql: str) -> str:
    """Strip leading whitespace, block comments, and line comments like ``drda.cursor._is_query``."""
    text = sql.strip()
    while True:
        if text.startswith("/*"):
            end = text.find("*/")
            if end != -1:
                text = text[end + 2 :].strip()
                continue
        elif text.startswith("--"):
            end = text.find("\n")
            if end != -1:
                text = text[end + 1 :].strip()
                continue
            return ""
        break
    return text.lstrip("(").strip()


def _is_query(sql: str) -> bool:
    """Match ``drda.cursor._is_query`` routing for ``SELECT``, ``WITH``, and ``VALUES``."""
    stripped = _strip_leading_comments(sql)
    parts = stripped.split()
    first_word = parts[0].upper() if parts else ""
    return first_word in _QUERY_KEYWORDS


def _is_write_sql(sql: str) -> bool:
    """Identify statements that modify database state in manual-UOW tracking."""
    stripped = _strip_leading_comments(sql)
    upper = stripped.upper()
    if any(marker in upper for marker in _DATA_CHANGE_MARKERS):
        return True
    parts = upper.split()
    first_word = parts[0] if parts else ""
    return bool(first_word) and first_word not in _READ_ONLY_KEYWORDS
