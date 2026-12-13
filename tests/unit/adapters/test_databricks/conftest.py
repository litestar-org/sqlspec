"""Reusable offline DB-API, exception, and Arrow fakes for Databricks unit tests."""

import sys
import types
from collections.abc import Callable, Iterator
from typing import Any

import pytest

from sqlspec.utils.module_loader import reset_dependency_cache

__all__ = (
    "DataError",
    "DatabaseError",
    "DatabricksConnectionFake",
    "DatabricksCursorFake",
    "FakeDatabricksError",
    "IntegrityError",
    "InterfaceError",
    "NotSupportedError",
    "OperationalError",
    "ProgrammingError",
    "RequestError",
    "ServerOperationError",
    "SessionAlreadyClosedError",
    "TransactionError",
    "databricks_connection",
    "fake_databricks_sql",
    "install_fake_databricks_sql",
)


class FakeDatabricksError(Exception):
    """Base fake exception mirroring ``databricks.sql.exc.Error`` metadata."""

    def __init__(
        self,
        message: str = "",
        *,
        context: dict[str, Any] | None = None,
        sqlstate: str | None = None,
        http_status: int | None = None,
        error_class: str | None = None,
        query_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.context: dict[str, Any] = dict(context) if context is not None else {}
        if error_class is not None and "error-class" not in self.context:
            self.context["error-class"] = error_class
        if http_status is not None and "http-status" not in self.context:
            self.context["http-status"] = http_status
        if query_id is not None and "query-id" not in self.context:
            self.context["query-id"] = query_id
        self.sqlstate = sqlstate
        resolved_status = http_status
        if resolved_status is None:
            raw_status = self.context.get("http-status")
            if isinstance(raw_status, int):
                resolved_status = raw_status
        self.http_status: int | None = resolved_status


class InterfaceError(FakeDatabricksError):
    """Fake ``databricks.sql.exc.InterfaceError``."""


class DatabaseError(FakeDatabricksError):
    """Fake ``databricks.sql.exc.DatabaseError``."""


class DataError(DatabaseError):
    """Fake ``databricks.sql.exc.DataError``."""


class OperationalError(DatabaseError):
    """Fake ``databricks.sql.exc.OperationalError``."""


class IntegrityError(DatabaseError):
    """Fake ``databricks.sql.exc.IntegrityError``."""


class ProgrammingError(DatabaseError):
    """Fake ``databricks.sql.exc.ProgrammingError``."""


class NotSupportedError(DatabaseError):
    """Fake ``databricks.sql.exc.NotSupportedError``."""


class TransactionError(DatabaseError):
    """Fake ``databricks.sql.exc.TransactionError``."""


class ServerOperationError(OperationalError):
    """Fake ``databricks.sql.exc.ServerOperationError``."""


class RequestError(OperationalError):
    """Fake ``databricks.sql.exc.RequestError``."""


class SessionAlreadyClosedError(OperationalError):
    """Fake ``databricks.sql.exc.SessionAlreadyClosedError``."""


class DatabricksCursorFake:
    """Offline DB-API 2.0 and Cloud Fetch Arrow cursor fake."""

    def __init__(self, connection: "DatabricksConnectionFake") -> None:
        self.connection = connection
        self.description: list[tuple[Any, ...]] | None = None
        self.rowcount: int = -1
        self.query_id: str | None = None
        self.rows: list[Any] = []
        self.arrow_tables: list[Any] = []
        self.arrow_error: BaseException | None = None
        self.fail_on: str | None = None
        self.failure: BaseException | None = None
        self.closed: bool = False
        self.close_count: int = 0
        self.cancelled: bool = False
        self.cancel_count: int = 0
        self.async_result_fetched: bool = False
        self.fetchall_arrow_calls: int = 0
        self.fetchmany_arrow_sizes: list[int] = []
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []

    def execute(self, sql: str, parameters: Any = None, **kwargs: Any) -> "DatabricksCursorFake":
        """Record an execution call and populate configured row or Arrow results."""
        recorded_kwargs = dict(kwargs)
        self.calls.append((sql, parameters, recorded_kwargs))
        self.connection.calls.append((sql, parameters, recorded_kwargs))
        if self.fail_on and self.fail_on in sql:
            raise self.failure or self.connection.failure
        if self.connection.fail_on and self.connection.fail_on in sql:
            raise self.connection.failure

        self.query_id = self.connection.next_query_id()
        normalized = sql.strip().rstrip(";").upper()
        if normalized == "SELECT 1" and sql not in self.connection.results:
            self.description = [("1", "INT", None, None, None, None, False)]
            self.rows = [(1,)]
            self.arrow_tables = []
            self.rowcount = 1
            return self

        result = self.connection.results.get(sql, self.connection.default_result)
        if result is not None and (
            sql.lstrip().upper().startswith(("SELECT", "(SELECT", "WITH", "SHOW", "DESCRIBE", "EXPLAIN", "VALUES"))
            or sql in self.connection.results
        ):
            self.description = result.get("description")
            self.rows = list(result.get("rows", []))
            self.arrow_tables = list(result.get("arrow_tables", result.get("tables", [])))
            if "arrow_error" in result:
                self.arrow_error = result["arrow_error"]
            if "query_id" in result:
                self.query_id = result["query_id"]
            self.rowcount = result.get("rowcount", len(self.rows))
        else:
            self.description = None
            self.rows = []
            self.arrow_tables = []
            self.rowcount = 1
        return self

    def executemany(self, sql: str, parameters: Any, **kwargs: Any) -> "DatabricksCursorFake":
        """Record a batched execution call and set rowcount from parameter sequence length."""
        recorded_kwargs = dict(kwargs)
        self.calls.append((sql, parameters, recorded_kwargs))
        self.connection.calls.append((sql, parameters, recorded_kwargs))
        if self.fail_on and self.fail_on in sql:
            raise self.failure or self.connection.failure
        if self.connection.fail_on and self.connection.fail_on in sql:
            raise self.connection.failure
        self.description = None
        self.rows = []
        self.arrow_tables = []
        self.rowcount = len(parameters) if parameters is not None else 0
        return self

    def execute_async(self, sql: str, parameters: Any = None, **kwargs: Any) -> "DatabricksCursorFake":
        """Submit an asynchronous warehouse query and retain ``query_id``."""
        return self.execute(sql, parameters, **kwargs)

    def get_async_execution_result(self) -> None:
        """Mark async query results ready or raise configured async failure."""
        self.async_result_fetched = True
        if self.connection.async_result_error is not None:
            raise self.connection.async_result_error

    def cancel(self) -> None:
        """Record query cancellation or raise configured cancel failure."""
        self.cancelled = True
        self.cancel_count += 1
        if self.connection.cancel_error is not None:
            raise self.connection.cancel_error

    def fetchall(self) -> list[Any]:
        """Drain and return buffered row tuples."""
        rows, self.rows = self.rows, []
        return rows

    def fetchall_arrow(self) -> Any:
        """Return the next buffered Arrow table or raise configured Arrow error."""
        self.fetchall_arrow_calls += 1
        if self.arrow_error is not None:
            raise self.arrow_error
        if self.connection.arrow_error is not None:
            raise self.connection.arrow_error
        if not self.arrow_tables:
            return None
        return self.arrow_tables.pop(0)

    def fetchmany_arrow(self, size: int) -> Any:
        """Record requested chunk size and return the next buffered Arrow table chunk."""
        self.fetchmany_arrow_sizes.append(size)
        if self.arrow_error is not None:
            raise self.arrow_error
        if self.connection.arrow_error is not None:
            raise self.connection.arrow_error
        if not self.arrow_tables:
            return None
        return self.arrow_tables.pop(0)

    def close(self) -> None:
        """Mark the cursor closed and increment close counter."""
        self.close_count += 1
        self.closed = True


class DatabricksConnectionFake:
    """Offline Databricks DB-API 2.0 connection fake recording calls and lifecycle."""

    def __init__(
        self,
        *,
        connect_kwargs: dict[str, Any] | None = None,
        ignore_transactions: bool = True,
        query_tags: dict[str, str] | None = None,
    ) -> None:
        self._open: bool = True
        self.connect_kwargs: dict[str, Any] = dict(connect_kwargs) if connect_kwargs is not None else {}
        self._ignore_transactions: bool = bool(self.connect_kwargs.get("ignore_transactions", ignore_transactions))
        raw_tags = query_tags if query_tags is not None else self.connect_kwargs.get("query_tags")
        self._query_tags: dict[str, str] = dict(raw_tags) if isinstance(raw_tags, dict) else {}
        self.calls: list[tuple[str, Any, dict[str, Any]]] = []
        self.cursors: list[DatabricksCursorFake] = []
        self.results: dict[str, dict[str, Any]] = {}
        self.default_result: dict[str, Any] | None = None
        self.fail_on: str | None = None
        self.failure: BaseException = RuntimeError("databricks connector failure")
        self.arrow_error: BaseException | None = None
        self.rollback_error: BaseException | None = None
        self.commit_error: BaseException | None = None
        self.close_error: BaseException | None = None
        self.async_result_error: BaseException | None = None
        self.cancel_error: BaseException | None = None
        self.commits: int = 0
        self.rollbacks: int = 0
        self.close_count: int = 0
        self._query_counter: int = 0

    @property
    def open(self) -> bool:
        """Return whether the connection remains open."""
        return self._open

    def cursor(self) -> DatabricksCursorFake:
        """Create and record a new cursor bound to this connection."""
        cursor = DatabricksCursorFake(self)
        self.cursors.append(cursor)
        return cursor

    def next_query_id(self) -> str:
        """Generate a deterministic synthetic Databricks query identifier."""
        self._query_counter += 1
        return f"dbx-query-{self._query_counter}"

    def commit(self) -> None:
        """Record a commit call or raise configured commit error."""
        self.commits += 1
        if self.commit_error is not None:
            raise self.commit_error

    def rollback(self) -> None:
        """Record a rollback call or raise configured rollback error."""
        self.rollbacks += 1
        if self.rollback_error is not None:
            raise self.rollback_error

    def close(self) -> None:
        """Mark the connection closed and raise configured close error if any."""
        self.close_count += 1
        self._open = False
        if self.close_error is not None:
            raise self.close_error


def install_fake_databricks_sql(
    monkeypatch: pytest.MonkeyPatch, *, connect: Callable[..., Any] | None = None
) -> types.ModuleType:
    """Install fake ``databricks``, ``databricks.sql``, and ``databricks.sql.exc`` modules into ``sys.modules``."""
    databricks_pkg = types.ModuleType("databricks")
    databricks_pkg.__path__ = []
    sql_module = types.ModuleType("databricks.sql")
    exc_module = types.ModuleType("databricks.sql.exc")

    exc_exports: dict[str, type[FakeDatabricksError]] = {
        "Error": FakeDatabricksError,
        "InterfaceError": InterfaceError,
        "DatabaseError": DatabaseError,
        "DataError": DataError,
        "OperationalError": OperationalError,
        "IntegrityError": IntegrityError,
        "ProgrammingError": ProgrammingError,
        "NotSupportedError": NotSupportedError,
        "TransactionError": TransactionError,
        "ServerOperationError": ServerOperationError,
        "RequestError": RequestError,
        "SessionAlreadyClosedError": SessionAlreadyClosedError,
    }
    for name, exc_cls in exc_exports.items():
        setattr(exc_module, name, exc_cls)
        setattr(sql_module, name, exc_cls)

    connect_calls: list[dict[str, Any]] = []
    created_connections: list[DatabricksConnectionFake] = []

    def _default_connect(**kwargs: Any) -> DatabricksConnectionFake:
        recorded = dict(kwargs)
        connect_calls.append(recorded)
        conn = DatabricksConnectionFake(connect_kwargs=recorded)
        created_connections.append(conn)
        return conn

    sql_module.exc = exc_module  # type: ignore[attr-defined]
    sql_module.connect = connect or _default_connect  # type: ignore[attr-defined]
    sql_module.connect_calls = connect_calls  # type: ignore[attr-defined]
    sql_module.created_connections = created_connections  # type: ignore[attr-defined]
    databricks_pkg.sql = sql_module  # type: ignore[attr-defined]

    monkeypatch.setitem(sys.modules, "databricks", databricks_pkg)
    monkeypatch.setitem(sys.modules, "databricks.sql", sql_module)
    monkeypatch.setitem(sys.modules, "databricks.sql.exc", exc_module)
    return sql_module


@pytest.fixture
def databricks_connection() -> DatabricksConnectionFake:
    """Return a fresh offline Databricks connection fake."""
    return DatabricksConnectionFake()


@pytest.fixture
def fake_databricks_sql(monkeypatch: pytest.MonkeyPatch) -> types.ModuleType:
    """Install and return the fake ``databricks.sql`` module for offline SDK tests."""
    return install_fake_databricks_sql(monkeypatch)


@pytest.fixture(autouse=True)
def _reset_databricks_dependency_cache() -> Iterator[None]:
    """Invalidate cached optional databricks modules before and after each test."""
    reset_dependency_cache("databricks.sql")
    reset_dependency_cache("databricks.sql.exc")
    yield
    reset_dependency_cache("databricks.sql")
    reset_dependency_cache("databricks.sql.exc")
