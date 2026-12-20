"""In-memory stand-ins for ``ibm_db`` and ``ibm_db_dbi`` reproducing Db2 CLI wire semantics."""

import inspect
from collections.abc import AsyncGenerator, Callable, Generator, Sequence
from contextlib import asynccontextmanager, contextmanager
from typing import Any

import sqlspec.adapters.db2._typing as db2_typing
import sqlspec.adapters.db2.config as db2_config
import sqlspec.adapters.db2.driver as db2_driver
import sqlspec.adapters.db2.migrations as db2_migrations
from sqlspec.adapters.db2._typing import Db2Error
from sqlspec.adapters.db2.core import default_statement_config
from sqlspec.adapters.db2.driver import Db2SyncDriver

SQL_ATTR_AUTOCOMMIT = 102
SQL_AUTOCOMMIT_ON = 1
SQL_AUTOCOMMIT_OFF = 0
_READ_ONLY_KEYWORDS = ("SELECT", "WITH", "VALUES")


class FakeDb2Error(Db2Error):  # type: ignore[misc]
    """Base driver error formatted like ``ibm_db_dbi.Error``."""

    dbi_name = "Error"

    def __init__(self, message: str) -> None:
        self._message = message
        super().__init__(message)

    def __str__(self) -> str:
        return f"ibm_db_dbi::{self.dbi_name}: {self._message}"


class FakeDb2IntegrityError(FakeDb2Error):
    """Stand-in for ``ibm_db_dbi.IntegrityError``."""

    dbi_name = "IntegrityError"


class FakeDb2OperationalError(FakeDb2Error):
    """Stand-in for ``ibm_db_dbi.OperationalError``."""

    dbi_name = "OperationalError"


class FakeDb2ProgrammingError(FakeDb2Error):
    """Stand-in for ``ibm_db_dbi.ProgrammingError``."""

    dbi_name = "ProgrammingError"


class DiagnosticAttributeError(Exception):
    """Non-driver exception exposing Db2 diagnostics as attributes instead of message text."""

    def __init__(self, message: str, sqlstate: str | None = None, error_code: "str | int | None" = None) -> None:
        super().__init__(message)
        self.sqlstate = sqlstate
        self.error_code = error_code


def db2_error(
    sqlcode: int,
    sqlstate: str,
    text: str,
    cls: "type[FakeDb2Error]" = FakeDb2ProgrammingError,
    reason: "int | None" = None,
) -> FakeDb2Error:
    """Build a driver error carrying a CLI-formatted Db2 diagnostic."""
    suffix = "C" if sqlcode == -1042 else "N"
    reason_part = f'  Reason code "{reason}".' if reason is not None else ""
    return cls(
        f"[IBM][CLI Driver][DB2/LINUXX8664] SQL{abs(sqlcode):04d}{suffix}  {text}{reason_part} "
        f"SQLSTATE={sqlstate} SQLCODE={sqlcode}"
    )


def db2_description(*names: str) -> "list[tuple[Any, ...]]":
    """Build a cursor description folding unquoted names to uppercase like Db2."""
    folded = [name[1:-1] if len(name) > 1 and name[0] == name[-1] == '"' else name.upper() for name in names]
    return [(name, None, None, None, None, None, True) for name in folded]


class FakeDb2Cursor:
    """Scripted cursor recording statements and tracking pending/committed writes."""

    def __init__(
        self,
        rows: "Sequence[Any] | None" = None,
        description: "Sequence[tuple[Any, ...]] | None" = None,
        rowcount: int = -1,
        error: "BaseException | None" = None,
    ) -> None:
        self.rows = list(rows) if rows is not None else []
        self.description = description
        self.rowcount = rowcount
        self.error = error
        self.executed: list[tuple[str, Any]] = []
        self.closed = False
        self.connection: FakeDb2Connection | None = None

    def execute(self, sql: str, params: object = None) -> "FakeDb2Cursor":
        self.executed.append((sql, params))
        if self.error is not None:
            raise self.error
        self._track_write(sql, params)
        return self

    def executemany(self, sql: str, seq: "Sequence[Any]") -> "FakeDb2Cursor":
        self.executed.append((sql, seq))
        self._track_write(sql, seq)
        return self

    def fetchone(self) -> Any:
        return self.rows.pop(0) if self.rows else None

    def fetchmany(self, size: int = 1) -> "list[Any]":
        chunk = self.rows[:size]
        self.rows = self.rows[size:]
        return chunk

    def fetchall(self) -> "list[Any]":
        return list(self.rows)

    def close(self) -> None:
        self.closed = True

    def _track_write(self, sql: str, params: object) -> None:
        if self.connection is None or sql.lstrip().upper().startswith(_READ_ONLY_KEYWORDS):
            return
        target = self.connection.committed if self.connection.autocommit else self.connection.pending
        target.append((sql, params))


class FakeDb2Connection:
    """Connection double following ``ibm_db_dbi.Connection`` transaction semantics."""

    def __init__(
        self, cursors: "Sequence[FakeDb2Cursor] | Callable[[], FakeDb2Cursor] | None" = None, autocommit: bool = False
    ) -> None:
        self.conn_handler: object | None = object()
        self.autocommit = autocommit
        self.current_schema: str | None = None
        self.pending: list[tuple[str, object]] = []
        self.committed: list[tuple[str, object]] = []
        self.rollbacks = 0
        self.commits = 0
        self.closed = False
        self.cursors: list[FakeDb2Cursor] = []
        self._cursor_factory = cursors if callable(cursors) else None
        self._scripted = list(cursors) if cursors is not None and not callable(cursors) else []

    def cursor(self) -> FakeDb2Cursor:
        if self._cursor_factory is not None:
            cursor = self._cursor_factory()
        elif self._scripted:
            cursor = self._scripted.pop(0)
        else:
            cursor = FakeDb2Cursor()
        cursor.connection = self
        self.cursors.append(cursor)
        return cursor

    def set_autocommit(self, is_on: bool) -> None:
        self.autocommit = bool(is_on)

    def set_current_schema(self, schema: str) -> bool:
        self.current_schema = schema
        return True

    def commit(self) -> None:
        self.commits += 1
        self.committed.extend(self.pending)
        self.pending.clear()

    def rollback(self) -> None:
        self.rollbacks += 1
        self.pending.clear()

    def close(self) -> None:
        self.rollbacks += 1
        self.pending.clear()
        self.conn_handler = None
        self.closed = True


class FakeIbmDbModule:
    """Stand-in for the ``ibm_db`` extension module's autocommit accessor."""

    SQL_ATTR_AUTOCOMMIT = SQL_ATTR_AUTOCOMMIT
    SQL_AUTOCOMMIT_ON = SQL_AUTOCOMMIT_ON
    SQL_AUTOCOMMIT_OFF = SQL_AUTOCOMMIT_OFF

    def __init__(self) -> None:
        self.connections: dict[object, FakeDb2Connection] = {}

    def register(self, connection: FakeDb2Connection) -> None:
        self.connections[connection.conn_handler] = connection

    def autocommit(self, handle: object) -> int:
        return SQL_AUTOCOMMIT_ON if self.connections[handle].autocommit else SQL_AUTOCOMMIT_OFF


class FakeDb2AsyncCursor:
    """Stand-in for ``ibm_db_dbi.AsyncCursor`` wrapping a scripted sync cursor."""

    def __init__(self, cursor: FakeDb2Cursor) -> None:
        self.sync_cursor = cursor

    @property
    def description(self) -> "Sequence[tuple[Any, ...]] | None":
        return self.sync_cursor.description

    @property
    def rowcount(self) -> int:
        return self.sync_cursor.rowcount

    async def execute(self, operation: str, parameters: object = None) -> FakeDb2Cursor:
        return self.sync_cursor.execute(operation, parameters)

    async def executemany(self, operation: str, seq_parameters: "Sequence[Any]") -> FakeDb2Cursor:
        return self.sync_cursor.executemany(operation, seq_parameters)

    async def fetchone(self) -> Any:
        return self.sync_cursor.fetchone()

    async def fetchmany(self, size: int = 0) -> "list[Any]":
        return self.sync_cursor.fetchmany(size)

    async def fetchall(self) -> "list[Any]":
        return self.sync_cursor.fetchall()

    async def close(self) -> None:
        self.sync_cursor.close()


class FakeDb2AsyncConnection:
    """Stand-in for ``ibm_db_dbi.AsyncConnection`` wrapping a sync fake connection."""

    def __init__(self, connection: "FakeDb2Connection | None" = None) -> None:
        self.sync_connection = connection if connection is not None else FakeDb2Connection()

    @property
    def conn_handler(self) -> object:
        return self.sync_connection.conn_handler

    async def cursor(self) -> FakeDb2AsyncCursor:
        return FakeDb2AsyncCursor(self.sync_connection.cursor())

    async def close(self) -> None:
        self.sync_connection.close()

    async def commit(self) -> None:
        self.sync_connection.commit()

    async def rollback(self) -> None:
        self.sync_connection.rollback()

    async def set_autocommit(self, is_on: bool) -> None:
        self.sync_connection.set_autocommit(is_on)

    async def set_current_schema(self, schema: str) -> bool:
        return self.sync_connection.set_current_schema(schema)


class _FakeAsyncConnectionFactory:
    def __init__(self, module: "FakeIbmDbDbiModule") -> None:
        self._module = module

    async def connect(
        self,
        dsn: str,
        user: str = "",
        password: str = "",
        host: str = "",
        database: str = "",
        conn_options: "dict[int, int] | None" = None,
    ) -> FakeDb2AsyncConnection:
        return FakeDb2AsyncConnection(self._module.connect(dsn, user, password, host, database, conn_options))


class FakeIbmDbDbiModule:
    """Stand-in for ``ibm_db_dbi`` applying ``conn_options`` autocommit and registering handles."""

    SQL_ATTR_AUTOCOMMIT = SQL_ATTR_AUTOCOMMIT
    SQL_AUTOCOMMIT_ON = SQL_AUTOCOMMIT_ON
    SQL_AUTOCOMMIT_OFF = SQL_AUTOCOMMIT_OFF

    def __init__(self, ibm_db: "FakeIbmDbModule | None" = None) -> None:
        self.ibm_db = ibm_db or FakeIbmDbModule()
        self.pending_connections: list[FakeDb2Connection] = []
        self.connect_calls: list[tuple[str, str, str, str, str, dict[int, int] | None]] = []
        self.connect_errors: list[BaseException] = []
        self.AsyncConnection = _FakeAsyncConnectionFactory(self)

    def connect(
        self,
        dsn: str,
        user: str = "",
        password: str = "",
        host: str = "",
        database: str = "",
        conn_options: "dict[int, int] | None" = None,
    ) -> FakeDb2Connection:
        self.connect_calls.append((dsn, user, password, host, database, conn_options))
        if self.connect_errors:
            raise self.connect_errors.pop(0)
        options = dict(conn_options) if conn_options is not None else {}
        options.setdefault(SQL_ATTR_AUTOCOMMIT, SQL_AUTOCOMMIT_OFF)
        connection = self.pending_connections.pop(0) if self.pending_connections else FakeDb2Connection()
        connection.autocommit = options[SQL_ATTR_AUTOCOMMIT] == SQL_AUTOCOMMIT_ON
        self.ibm_db.register(connection)
        return connection


class _FakeDb2SessionState:
    def __init__(
        self, cursors: "Sequence[FakeDb2Cursor]" = (), extension_config: "dict[str, Any] | None" = None
    ) -> None:
        self.connection = FakeDb2Connection(list(cursors), autocommit=True)
        self.extension_config: dict[str, Any] = extension_config or {}
        self.statement_config = default_statement_config
        self.driver_features: dict[str, Any] = {}

    @property
    def executed(self) -> "list[tuple[str, Any]]":
        return [call for cursor in self.connection.cursors for call in cursor.executed]


class _FakeDb2SessionConfig(_FakeDb2SessionState):
    @contextmanager
    def provide_session(self, **_: Any) -> "Generator[Db2SyncDriver, None, None]":
        yield Db2SyncDriver(
            self.connection, statement_config=default_statement_config, driver_features=self.driver_features
        )


class _FakeDb2AsyncSessionConfig(_FakeDb2SessionState):
    @asynccontextmanager
    async def provide_session(self, **_: Any) -> "AsyncGenerator[Any, None]":
        yield db2_driver.Db2AsyncDriver(
            FakeDb2AsyncConnection(self.connection),
            statement_config=default_statement_config,
            driver_features=self.driver_features,
        )


class AsyncDriverDouble:
    """Async driver stand-in delegating ``select`` calls to a sync Db2 driver."""

    def __init__(self, delegate: Any) -> None:
        self.delegate = delegate

    async def select(self, *args: Any, **kwargs: Any) -> Any:
        return self.delegate.select(*args, **kwargs)

    async def select_one_or_none(self, *args: Any, **kwargs: Any) -> Any:
        return self.delegate.select_one_or_none(*args, **kwargs)


class DriverMode:
    """Build and drive sync or async Db2 adapter objects uniformly over shared sync fakes."""

    def __init__(self, name: str) -> None:
        self.name = name
        self.is_async = name == "async"

    def connection(self, connection: FakeDb2Connection) -> Any:
        return FakeDb2AsyncConnection(connection) if self.is_async else connection

    def cursor(self, cursor: FakeDb2Cursor) -> Any:
        return FakeDb2AsyncCursor(cursor) if self.is_async else cursor

    def driver(self, connection: FakeDb2Connection, **kwargs: Any) -> Any:
        driver_class = db2_driver.Db2AsyncDriver if self.is_async else Db2SyncDriver
        return driver_class(self.connection(connection), **kwargs)

    def config(self, **kwargs: Any) -> Any:
        config_class = db2_config.Db2AsyncConfig if self.is_async else db2_config.Db2SyncConfig
        return config_class(**kwargs)

    def session_config(
        self, cursors: "Sequence[FakeDb2Cursor]" = (), extension_config: "dict[str, Any] | None" = None
    ) -> Any:
        config_class = _FakeDb2AsyncSessionConfig if self.is_async else _FakeDb2SessionConfig
        return config_class(cursors, extension_config=extension_config)

    def tracker(self, *args: Any) -> Any:
        tracker_class = (
            db2_migrations.Db2AsyncMigrationTracker if self.is_async else db2_migrations.Db2SyncMigrationTracker
        )
        return tracker_class(*args)

    def exception_handler(self) -> Any:
        return db2_driver.Db2AsyncExceptionHandler() if self.is_async else db2_driver.Db2SyncExceptionHandler()

    def session_context(
        self,
        connection: FakeDb2Connection,
        released: "list[tuple[object, object]]",
        *,
        statement_config: Any = default_statement_config,
        **kwargs: Any,
    ) -> Any:
        wrapped = self.connection(connection)

        def record(conn: Any, **release_kwargs: Any) -> None:
            released.append((getattr(conn, "sync_connection", conn), release_kwargs.get("exc_type")))

        if self.is_async:

            async def acquire_async() -> Any:
                return wrapped

            async def release_async(conn: Any, **release_kwargs: Any) -> None:
                record(conn, **release_kwargs)

            return db2_typing.Db2AsyncSessionContext(
                acquire_connection=acquire_async,
                release_connection=release_async,
                statement_config=statement_config,
                driver_features={},
                prepare_driver=lambda driver: driver,
                **kwargs,
            )
        return db2_typing.Db2SyncSessionContext(
            acquire_connection=lambda: wrapped,
            release_connection=record,
            statement_config=statement_config,
            driver_features={},
            prepare_driver=lambda driver: driver,
            **kwargs,
        )

    async def call(self, function: "Callable[..., Any]", *args: Any, **kwargs: Any) -> Any:
        result = function(*args, **kwargs)
        if inspect.isawaitable(result):
            return await result
        return result

    @asynccontextmanager
    async def enter(self, manager: Any) -> "AsyncGenerator[Any, None]":
        if hasattr(manager, "__aenter__"):
            async with manager as value:
                yield value
        else:
            with manager as value:
                yield value

    async def collect(self, stream: Any) -> "list[Any]":
        async with self.enter(stream) as opened:
            if self.is_async:
                return [row async for row in opened]
            return list(opened)
