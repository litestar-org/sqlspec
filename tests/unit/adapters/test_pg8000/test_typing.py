"""Unit tests for sqlspec.adapters.pg8000._typing."""

import contextlib
import subprocess
import sys
import textwrap
import types
from typing import Any

import pg8000.dbapi
import pytest

from sqlspec.core import StatementConfig


class _FakeCursor:
    """Minimal DB-API cursor double tracking close invocations."""

    __slots__ = ("close_calls", "raise_on_close")

    def __init__(self, *, raise_on_close: bool = False) -> None:
        self.close_calls = 0
        self.raise_on_close = raise_on_close

    def close(self) -> None:
        self.close_calls += 1
        if self.raise_on_close:
            msg = "cursor close failed"
            raise RuntimeError(msg)


class _FakeConnection:
    """Minimal DB-API connection double creating tracked cursors."""

    __slots__ = ("cursor_calls", "last_cursor", "raise_on_close")

    def __init__(self, *, raise_on_close: bool = False) -> None:
        self.cursor_calls = 0
        self.last_cursor: _FakeCursor | None = None
        self.raise_on_close = raise_on_close

    def cursor(self) -> _FakeCursor:
        self.cursor_calls += 1
        cursor = _FakeCursor(raise_on_close=self.raise_on_close)
        self.last_cursor = cursor
        return cursor


class _FakeDriver:
    """Minimal driver double recording session lifecycle calls."""

    __slots__ = ("connection", "driver_features", "events", "statement_config")

    def __init__(self, connection: Any, statement_config: StatementConfig, driver_features: dict[str, Any]) -> None:
        self.connection = connection
        self.statement_config = statement_config
        self.driver_features = driver_features
        self.events: list[tuple[str, Any]] = driver_features["events"]

    def _close_open_streams(self, *, error: bool = False) -> None:
        self.events.append(("close_open_streams", error))

    def _mark_closed(self) -> None:
        self.events.append(("mark_closed", True))


@pytest.mark.parametrize(
    ("alias_name", "expected_symbol"),
    [
        ("pg8000_dbapi", pg8000.dbapi),
        ("Pg8000Connect", pg8000.dbapi.connect),
        ("Pg8000Connection", pg8000.dbapi.Connection),
        ("Pg8000RawCursor", pg8000.dbapi.Cursor),
        ("Pg8000DatabaseError", pg8000.dbapi.DatabaseError),
        ("Pg8000DataError", pg8000.dbapi.DataError),
        ("Pg8000Error", pg8000.dbapi.Error),
        ("Pg8000IntegrityError", pg8000.dbapi.IntegrityError),
        ("Pg8000InterfaceError", pg8000.dbapi.InterfaceError),
        ("Pg8000InternalError", pg8000.dbapi.InternalError),
        ("Pg8000NotSupportedError", pg8000.dbapi.NotSupportedError),
        ("Pg8000OperationalError", pg8000.dbapi.OperationalError),
        ("Pg8000ProgrammingError", pg8000.dbapi.ProgrammingError),
    ],
)
def test_eager_driver_aliases_resolve_to_pg8000_dbapi(alias_name: str, expected_symbol: Any) -> None:
    """Every exported alias resolves directly to the concrete pg8000.dbapi symbol."""
    import sqlspec.adapters.pg8000._typing as pg8000_typing

    assert alias_name in pg8000_typing.__all__
    assert getattr(pg8000_typing, alias_name) is expected_symbol


def test_package_scaffold_exports_all() -> None:
    """The pg8000 package root exposes an explicit __all__ tuple."""
    import sqlspec.adapters.pg8000 as pg8000_pkg

    assert isinstance(pg8000_pkg.__all__, tuple)


@pytest.mark.parametrize(
    "error_instance",
    [
        pg8000.dbapi.Error("driver error"),
        pg8000.dbapi.DatabaseError("db error"),
        TimeoutError("timed out"),
        OSError("socket reset"),
    ],
)
def test_driver_errors_tuple_matches_expected_exceptions(error_instance: BaseException) -> None:
    """PG8000_DRIVER_ERRORS includes Pg8000Error, TimeoutError, and OSError."""
    from sqlspec.adapters.pg8000._typing import PG8000_DRIVER_ERRORS

    assert PG8000_DRIVER_ERRORS == (pg8000.dbapi.Error, TimeoutError, OSError)
    assert isinstance(error_instance, PG8000_DRIVER_ERRORS)


def test_import_typing_does_not_load_cloud_sql_connector() -> None:
    """Importing sqlspec.adapters.pg8000._typing never imports google.cloud.sql.connector."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(
                """
                import importlib.abc
                import sys

                class _BlockCloudSql(importlib.abc.MetaPathFinder):
                    def find_spec(self, fullname, path=None, target=None):
                        if fullname.startswith("google.cloud.sql.connector"):
                            raise ModuleNotFoundError(fullname)
                        return None

                sys.meta_path.insert(0, _BlockCloudSql())
                import sqlspec.adapters.pg8000._typing as pg8000_typing

                assert "google.cloud.sql.connector" not in sys.modules
                assert pg8000_typing.Pg8000Connect is pg8000_typing.pg8000_dbapi.connect
                """
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


def test_cloud_sql_connector_loader_raises_import_error_when_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """Calling Pg8000CloudSqlConnector raises ImportError when the connector extra is missing."""
    import sqlspec.adapters.pg8000._typing as pg8000_typing

    monkeypatch.setattr(pg8000_typing, "import_optional_attr", lambda _module, _attr: None)

    with pytest.raises(ImportError, match=r"google\.cloud\.sql\.connector"):
        pg8000_typing.Pg8000CloudSqlConnector()


def test_cloud_sql_connector_loader_delegates_when_available(monkeypatch: pytest.MonkeyPatch) -> None:
    """Calling Pg8000CloudSqlConnector constructs the resolved Connector with all arguments."""
    import sqlspec.adapters.pg8000._typing as pg8000_typing

    captured: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    class _FakeConnector:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            captured.append((args, kwargs))

    def _fake_import(module_path: str, attr_name: str) -> type[_FakeConnector]:
        assert module_path == "google.cloud.sql.connector"
        assert attr_name == "Connector"
        return _FakeConnector

    monkeypatch.setattr(pg8000_typing, "import_optional_attr", _fake_import)

    connector = pg8000_typing.Pg8000CloudSqlConnector("arg1", refresh_strategy="lazy")

    assert isinstance(connector, _FakeConnector)
    assert captured == [(("arg1",), {"refresh_strategy": "lazy"})]


@pytest.mark.parametrize(
    ("raise_in_body", "raise_on_close"), [(False, False), (True, False), (False, True), (True, True)]
)
def test_cursor_context_lifecycle(raise_in_body: bool, raise_on_close: bool) -> None:
    """Pg8000Cursor opens one cursor, closes it on exit, and suppresses close errors."""
    from sqlspec.adapters.pg8000._typing import Pg8000Cursor

    connection = _FakeConnection(raise_on_close=raise_on_close)
    yielded_cursor: Any = None

    if raise_in_body:
        with pytest.raises(ValueError, match="body failed"):
            with Pg8000Cursor(connection) as cursor:  # type: ignore[arg-type]
                yielded_cursor = cursor
                msg = "body failed"
                raise ValueError(msg)
    else:
        with Pg8000Cursor(connection) as cursor:  # type: ignore[arg-type]
            yielded_cursor = cursor

    assert connection.cursor_calls == 1
    assert yielded_cursor is connection.last_cursor
    assert connection.last_cursor is not None
    assert connection.last_cursor.close_calls == 1


@pytest.mark.parametrize("body_error", [None, RuntimeError("query failed")])
def test_session_context_exit_ordering_and_exception_forwarding(body_error: BaseException | None) -> None:
    """Pg8000SessionContext closes streams, forwards exception triples, and marks the driver closed."""
    from sqlspec.adapters.pg8000._typing import Pg8000SessionContext

    events: list[tuple[str, Any]] = []
    connection = object()
    released_calls: list[tuple[Any, dict[str, Any]]] = []

    def _release(conn: Any, **kwargs: Any) -> None:
        events.append(("release_connection", kwargs.get("exc_type")))
        released_calls.append((conn, kwargs))

    context = Pg8000SessionContext(
        acquire_connection=lambda: connection,
        release_connection=_release,
        statement_config=StatementConfig(),
        driver_features={"events": events},
        prepare_driver=lambda driver: driver,
        driver_class=_FakeDriver,
    )

    if body_error is not None:
        with pytest.raises(RuntimeError, match="query failed"):
            with context as driver:
                assert isinstance(driver, _FakeDriver)
                assert driver.connection is connection
                raise body_error
    else:
        with context as driver:
            assert isinstance(driver, _FakeDriver)
            assert driver.connection is connection

    expected_exc_type = type(body_error) if body_error is not None else None
    assert events == [
        ("close_open_streams", body_error is not None),
        ("release_connection", expected_exc_type),
        ("mark_closed", True),
    ]
    assert len(released_calls) == 1
    released_conn, released_kwargs = released_calls[0]
    assert released_conn is connection
    assert released_kwargs["exc_type"] is expected_exc_type
    assert released_kwargs["exc_val"] is body_error
    if body_error is not None:
        assert released_kwargs["exc_tb"] is not None
    else:
        assert released_kwargs["exc_tb"] is None


def test_session_context_marks_driver_closed_when_release_fails() -> None:
    """Pg8000SessionContext still invokes driver._mark_closed() when release_connection raises."""
    from sqlspec.adapters.pg8000._typing import Pg8000SessionContext

    events: list[tuple[str, Any]] = []

    def _failing_release(_conn: Any, **_kwargs: Any) -> None:
        events.append(("release_connection", "failed"))
        msg = "release failed"
        raise OSError(msg)

    context = Pg8000SessionContext(
        acquire_connection=object,
        release_connection=_failing_release,
        statement_config=StatementConfig(),
        driver_features={"events": events},
        prepare_driver=lambda driver: driver,
        driver_class=_FakeDriver,
    )

    with contextlib.suppress(OSError):
        with context:
            pass

    assert events == [("close_open_streams", False), ("release_connection", "failed"), ("mark_closed", True)]


def test_session_context_resolves_driver_class_lazily(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pg8000SessionContext._resolve_driver_class lazily resolves sqlspec.adapters.pg8000.driver.Pg8000Driver."""
    from sqlspec.adapters.pg8000._typing import Pg8000SessionContext

    fake_driver_module = types.ModuleType("sqlspec.adapters.pg8000.driver")
    fake_driver_module.Pg8000Driver = _FakeDriver  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, "sqlspec.adapters.pg8000.driver", fake_driver_module)

    events: list[tuple[str, Any]] = []
    context = Pg8000SessionContext(
        acquire_connection=object,
        release_connection=lambda _conn, **_kwargs: events.append(("release_connection", None)),
        statement_config=StatementConfig(),
        driver_features={"events": events},
        prepare_driver=lambda driver: driver,
    )

    with context as driver:
        assert isinstance(driver, _FakeDriver)

    assert events == [("close_open_streams", False), ("release_connection", None), ("mark_closed", True)]
