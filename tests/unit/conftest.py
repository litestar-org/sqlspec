"""Global conftest.py for SQLSpec unit tests.

Provides fixtures for configuration, caching, SQL statements, mock databases,
and test isolation.
"""

from collections.abc import AsyncGenerator, Generator
from typing import TYPE_CHECKING, cast

import pytest

if TYPE_CHECKING:
    from sqlspec.adapters.aiosqlite import AiosqliteDriver
    from sqlspec.adapters.sqlite import SqliteDriver
    from sqlspec.core import SQL, StatementConfig

    class FixtureSqliteDriver(SqliteDriver):
        """Test-friendly SQLite driver that allows patching."""

    class FixtureAiosqliteDriver(AiosqliteDriver):
        """Test-friendly aiosqlite driver that allows patching."""


__all__ = ("aiosqlite_async_driver", "sample_sql_statement", "sample_statement_config", "sqlite_sync_driver")

_FIXTURE_SQLITE_DRIVER: "type[FixtureSqliteDriver] | None" = None
_FIXTURE_AIOSQLITE_DRIVER: "type[FixtureAiosqliteDriver] | None" = None


def _get_fixture_sqlite_driver() -> "type[FixtureSqliteDriver]":
    """Lazily import SqliteDriver and construct the test-friendly subclass."""
    global _FIXTURE_SQLITE_DRIVER
    driver_cls = _FIXTURE_SQLITE_DRIVER
    if driver_cls is None:
        from sqlspec.adapters.sqlite import SqliteDriver

        class _FixtureSqliteDriver(SqliteDriver):
            """Test-friendly SQLite driver that allows patching."""

        _FixtureSqliteDriver.__name__ = "FixtureSqliteDriver"
        _FixtureSqliteDriver.__qualname__ = "FixtureSqliteDriver"
        _FixtureSqliteDriver.__module__ = __name__
        driver_cls = cast("type[FixtureSqliteDriver]", _FixtureSqliteDriver)
        _FIXTURE_SQLITE_DRIVER = driver_cls
    return driver_cls


def _get_fixture_aiosqlite_driver() -> "type[FixtureAiosqliteDriver]":
    """Lazily import AiosqliteDriver and construct the test-friendly subclass."""
    global _FIXTURE_AIOSQLITE_DRIVER
    driver_cls = _FIXTURE_AIOSQLITE_DRIVER
    if driver_cls is None:
        from sqlspec.adapters.aiosqlite import AiosqliteDriver

        class _FixtureAiosqliteDriver(AiosqliteDriver):
            """Test-friendly aiosqlite driver that allows patching."""

        _FixtureAiosqliteDriver.__name__ = "FixtureAiosqliteDriver"
        _FixtureAiosqliteDriver.__qualname__ = "FixtureAiosqliteDriver"
        _FixtureAiosqliteDriver.__module__ = __name__
        driver_cls = cast("type[FixtureAiosqliteDriver]", _FixtureAiosqliteDriver)
        _FIXTURE_AIOSQLITE_DRIVER = driver_cls
    return driver_cls


def __getattr__(name: str) -> object:
    """Lazily resolve fixture driver subclasses on explicit import."""
    if name == "FixtureSqliteDriver":
        return _get_fixture_sqlite_driver()
    if name == "FixtureAiosqliteDriver":
        return _get_fixture_aiosqlite_driver()
    msg = f"module {__name__!r} has no attribute {name!r}"
    raise AttributeError(msg)


@pytest.fixture
def sample_statement_config() -> "StatementConfig":
    """Return a sample SQLite statement configuration."""
    from sqlspec.core import ParameterStyle, ParameterStyleConfig, StatementConfig

    return StatementConfig(
        dialect="sqlite",
        enable_caching=False,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_execution_parameter_styles={ParameterStyle.QMARK},
        ),
    )


@pytest.fixture
def sample_sql_statement(sample_statement_config: "StatementConfig") -> "SQL":
    """Return a sample parameterized SQL statement."""
    from sqlspec.core import SQL

    return SQL("SELECT * FROM users WHERE id = ?", 1, statement_config=sample_statement_config)


@pytest.fixture
def sqlite_sync_driver() -> "Generator[FixtureSqliteDriver, None, None]":
    """Fixture for a real SQLite sync driver using in-memory database."""
    import sqlite3

    driver_cls = _get_fixture_sqlite_driver()
    conn = sqlite3.connect(":memory:")
    try:
        conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        conn.execute("INSERT INTO users (name) VALUES ('test'), ('example')")
        conn.commit()
        yield driver_cls(conn)
    finally:
        conn.close()


@pytest.fixture
async def aiosqlite_async_driver() -> "AsyncGenerator[FixtureAiosqliteDriver, None]":
    """Fixture for a real aiosqlite async driver using in-memory database."""
    import aiosqlite

    driver_cls = _get_fixture_aiosqlite_driver()
    conn = await aiosqlite.connect(":memory:")
    try:
        await conn.execute("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT)")
        await conn.execute("INSERT INTO users (name) VALUES ('test'), ('example')")
        await conn.commit()
        yield driver_cls(conn)
    finally:
        await conn.close()
