"""Unit tests for Databricks adapter packaging metadata, lazy typing facade, and session context."""

import os
import subprocess
import sys
import tomllib
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

import sqlspec.adapters.databricks as databricks_adapter
import sqlspec.adapters.databricks._typing as databricks_typing
from sqlspec.adapters.databricks._typing import DatabricksCursor, DatabricksSessionContext
from sqlspec.core import StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION


class _StubRawCursor:
    """Minimal DB-API cursor double recording close calls."""

    def __init__(self, *, fail_close: bool = False) -> None:
        self.fail_close = fail_close
        self.close_calls = 0

    def close(self) -> None:
        self.close_calls += 1
        if self.fail_close:
            raise RuntimeError("close failure")


class _StubConnection:
    """Minimal DB-API connection double recording cursor openings."""

    def __init__(self, raw_cursor: _StubRawCursor) -> None:
        self._raw_cursor = raw_cursor
        self.cursor_calls = 0

    def cursor(self) -> _StubRawCursor:
        self.cursor_calls += 1
        return self._raw_cursor


@pytest.mark.parametrize("module_name", ["sqlspec.adapters.databricks", "sqlspec.adapters.databricks._typing"])
def test_databricks_typing_lazy_import_isolation(module_name: str) -> None:
    """Importing databricks package or _typing must not load optional SDK, pandas, or pyarrow."""
    repo_root = Path(__file__).resolve().parents[4]
    env = dict(os.environ)
    env["PYTHONPATH"] = str(repo_root)
    script = (
        f"import importlib, sys; "
        f"importlib.import_module({module_name!r}); "
        f"forbidden = ('databricks', 'databricks.sql', 'pandas', 'pyarrow'); "
        f"loaded = [m for m in forbidden if m in sys.modules]; "
        f"assert not loaded, f'Unexpectedly loaded: {{loaded}}'"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout


def test_databricks_typing_public_exports() -> None:
    """_typing exports the four expected symbols and package __init__ defines __all__."""
    assert databricks_typing.__all__ == (
        "DatabricksConnection",
        "DatabricksCursor",
        "DatabricksRawCursor",
        "DatabricksSessionContext",
    )
    assert isinstance(databricks_adapter.__all__, tuple)


@pytest.mark.parametrize(("body_error", "fail_close"), [(False, False), (True, False), (False, True), (True, True)])
def test_databricks_cursor_lifecycle(body_error: bool, fail_close: bool) -> None:
    """DatabricksCursor opens once, closes on exit, resets cursor to None, and suppresses close errors."""
    raw_cursor: Any = _StubRawCursor(fail_close=fail_close)
    connection: Any = _StubConnection(raw_cursor)
    cursor_cm = DatabricksCursor(connection)

    if body_error:
        with pytest.raises(ValueError, match="body boom"), cursor_cm as yielded:
            assert yielded is raw_cursor
            assert cursor_cm.cursor is raw_cursor
            raise ValueError("body boom")
    else:
        with cursor_cm as yielded:
            assert yielded is raw_cursor
            assert cursor_cm.cursor is raw_cursor

    assert connection.cursor_calls == 1
    assert raw_cursor.close_calls == 1
    assert cursor_cm.cursor is None


@pytest.mark.parametrize("raise_in_body", [False, True])
def test_databricks_session_context_lifecycle(raise_in_body: bool) -> None:
    """DatabricksSessionContext cleans up streams, closes driver, releases connection, and marks closed in order."""
    events: list[tuple[str, Any]] = []
    connection = object()

    class _StubDriver:
        def __init__(
            self, *, connection: Any, statement_config: StatementConfig, driver_features: dict[str, Any]
        ) -> None:
            self.connection = connection
            self.statement_config = statement_config
            self.driver_features = driver_features
            events.append(("init", connection))

        def close(self) -> None:
            events.append(("close", None))

        def _close_open_streams(self, *, error: bool) -> None:
            events.append(("close_open_streams", error))

        def _mark_closed(self) -> None:
            self.connection = _CLOSED_CONNECTION
            events.append(("mark_closed", self.connection))

    def acquire() -> Any:
        events.append(("acquire", connection))
        return connection

    def release(conn: Any, **kwargs: Any) -> None:
        events.append(("release", (conn, kwargs.get("exc_type"))))

    def prepare(driver: Any) -> Any:
        events.append(("prepare", driver))
        return driver

    session = DatabricksSessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=StatementConfig(),
        driver_features={},
        prepare_driver=prepare,
        driver_class=_StubDriver,
    )

    if raise_in_body:
        with pytest.raises(RuntimeError, match="session boom"), session as driver:
            assert driver.connection is connection
            raise RuntimeError("session boom")
    else:
        with session as driver:
            assert driver.connection is connection

    expected_exc_type = RuntimeError if raise_in_body else None
    assert driver.connection is _CLOSED_CONNECTION
    assert events == [
        ("acquire", connection),
        ("init", connection),
        ("prepare", driver),
        ("close_open_streams", raise_in_body),
        ("close", None),
        ("release", (connection, expected_exc_type)),
        ("mark_closed", _CLOSED_CONNECTION),
    ]


def test_databricks_session_context_resolves_driver_class_lazily(monkeypatch: pytest.MonkeyPatch) -> None:
    """_resolve_driver_class resolves DatabricksDriver via importlib without eager import."""
    sentinel_driver = type("DatabricksDriver", (), {})
    fake_module = SimpleNamespace(DatabricksDriver=sentinel_driver)
    imported: list[str] = []

    def fake_import_module(name: str) -> Any:
        imported.append(name)
        return fake_module

    monkeypatch.setattr("sqlspec.adapters.databricks._typing.importlib.import_module", fake_import_module)
    session = DatabricksSessionContext(
        acquire_connection=object,
        release_connection=lambda _conn, **_kwargs: None,
        statement_config=StatementConfig(),
        driver_features={},
        prepare_driver=lambda driver: driver,
    )

    resolved = session._resolve_driver_class()
    assert resolved is sentinel_driver
    assert imported == ["sqlspec.adapters.databricks.driver"]


def test_pyproject_databricks_optional_dependencies() -> None:
    """pyproject.toml declares the databricks extra in alphabetical order with expected pins."""
    pyproject_path = Path(__file__).resolve().parents[4] / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    optional_deps: dict[str, list[str]] = data["project"]["optional-dependencies"]
    keys = list(optional_deps.keys())

    assert "databricks" in optional_deps
    assert optional_deps["databricks"] == ["databricks-sql-connector>=4.0.0", "pyarrow>=14.0.1"]
    assert keys.index("cockroachdb") < keys.index("databricks") < keys.index("db2")


@pytest.mark.parametrize(
    "expected_marker",
    [
        "databricks: marks tests specific to Databricks",
        "databricks_connector: marks tests using databricks-sql-connector",
    ],
)
def test_pyproject_databricks_pytest_markers(expected_marker: str) -> None:
    """pyproject.toml registers Databricks pytest markers."""
    pyproject_path = Path(__file__).resolve().parents[4] / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    markers: list[str] = data["tool"]["pytest"]["ini_options"]["markers"]
    assert expected_marker in markers


@pytest.mark.parametrize("expected_module", ["databricks", "databricks.*"])
def test_pyproject_databricks_mypy_overrides(expected_module: str) -> None:
    """pyproject.toml ignores missing imports for databricks modules."""
    pyproject_path = Path(__file__).resolve().parents[4] / "pyproject.toml"
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    overrides: list[dict[str, Any]] = data["tool"]["mypy"]["overrides"]
    assert any(
        override.get("ignore_missing_imports") is True
        and (
            override.get("module") == expected_module
            or (isinstance(override.get("module"), list) and expected_module in override["module"])
        )
        for override in overrides
    )
