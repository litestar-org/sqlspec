"""Fixtures wiring the shared pydrda fakes into the pyDRDA adapter unit tests."""

import asyncio
import inspect
from typing import TYPE_CHECKING, Any

import drda as real_drda
import pytest

import sqlspec.adapters.pydrda._typing as typing_module
from sqlspec.adapters.pydrda.core import execute_cache_hit, execute_cache_hit_async
from tests.unit.adapters.test_pydrda._fakes import (
    FakeDrdaAioModule,
    FakeDrdaModule,
    FakePydrdaAsyncConnection,
    FakePydrdaAsyncCursor,
    FakePydrdaConnection,
    FakePydrdaCursor,
)

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence

    from sqlspec.core.cache import CachedQuery
    from sqlspec.core.result import SQLResult
    from sqlspec.core.statement import StatementConfig

__all__ = ("PydrdaDriverMode", "fake_async_connection", "fake_connection", "fake_drda", "pydrda_mode")


class PydrdaDriverMode:
    """Dual-mode helper exposing sync and async execution factories for pyDRDA unit tests."""

    __slots__ = ("name",)

    def __init__(self, name: str) -> None:
        """Initialize the mode helper for ``"sync"`` or ``"async"`` execution."""
        self.name = name

    @property
    def is_async(self) -> bool:
        """Return ``True`` when running in async mode."""
        return self.name == "async"

    def run(self, value: Any) -> Any:
        """Resolve an awaitable with ``asyncio.run`` in async mode or return ``value`` directly."""
        if inspect.iscoroutine(value):
            return asyncio.run(value)
        if inspect.isawaitable(value):
            return asyncio.run(_await_value(value))
        return value

    def make_cursor(
        self,
        *,
        rows: "Sequence[Any] | None" = None,
        description: "Sequence[tuple[Any, ...]] | None" = None,
        rowcount: int = -1,
        error: BaseException | None = None,
        responder: "Callable[[str, Any], tuple[Sequence[Any], Sequence[tuple[Any, ...]] | None, int]] | None" = None,
    ) -> FakePydrdaCursor | FakePydrdaAsyncCursor:
        """Create a scripted sync or async fake cursor matching the active mode."""
        if self.is_async:
            return FakePydrdaAsyncCursor(
                rows=rows, description=description, rowcount=rowcount, error=error, responder=responder
            )
        return FakePydrdaCursor(rows=rows, description=description, rowcount=rowcount, error=error, responder=responder)

    def make_connection(
        self,
        *,
        cursors: "Sequence[Any] | None" = None,
        commit_error: BaseException | None = None,
        rollback_error: BaseException | None = None,
        close_error: BaseException | None = None,
        **kwargs: Any,
    ) -> FakePydrdaConnection | FakePydrdaAsyncConnection:
        """Create a scripted sync or async fake connection matching the active mode."""
        if self.is_async:
            return FakePydrdaAsyncConnection(
                cursors=cursors,
                commit_error=commit_error,
                rollback_error=rollback_error,
                close_error=close_error,
                **kwargs,
            )
        return FakePydrdaConnection(
            cursors=cursors, commit_error=commit_error, rollback_error=rollback_error, close_error=close_error, **kwargs
        )

    def execute_cache_hit(
        self,
        connection: Any,
        sql: str,
        params: Any,
        cached: "CachedQuery",
        statement_config: "StatementConfig",
        state: tuple[dict[tuple[tuple[str, ...], bool], list[str]], bool, list[bool]],
        wire_sql: str | None = None,
    ) -> "SQLResult":
        """Invoke the sync or async cache-hit executor matching the active mode."""
        if self.is_async:
            return asyncio.run(
                execute_cache_hit_async(connection, sql, params, cached, statement_config, state, wire_sql=wire_sql)
            )
        return execute_cache_hit(connection, sql, params, cached, statement_config, state, wire_sql=wire_sql)


@pytest.fixture
def fake_drda(monkeypatch: pytest.MonkeyPatch) -> tuple[FakeDrdaModule, FakeDrdaAioModule]:
    """Patch ``sqlspec.adapters.pydrda._typing.drda`` and ``drda.aio`` with paired fakes.

    Returns:
        tuple[FakeDrdaModule, FakeDrdaAioModule]: Paired fake ``drda`` and ``drda.aio`` modules.
    """
    aio_module = FakeDrdaAioModule()
    drda_module = FakeDrdaModule(aio_module=aio_module)
    monkeypatch.setattr(typing_module, "drda", drda_module)
    monkeypatch.setattr(real_drda, "aio", aio_module)
    return drda_module, aio_module


@pytest.fixture
def fake_connection() -> FakePydrdaConnection:
    """Return a fresh fake synchronous pyDRDA connection."""
    return FakePydrdaConnection()


@pytest.fixture
def fake_async_connection() -> FakePydrdaAsyncConnection:
    """Return a fresh fake asynchronous pyDRDA connection."""
    return FakePydrdaAsyncConnection()


@pytest.fixture(params=["sync", "async"])
def pydrda_mode(request: pytest.FixtureRequest) -> PydrdaDriverMode:
    """Return a dual-mode helper parameterized over sync and async execution."""
    return PydrdaDriverMode(str(request.param))


async def _await_value(awaitable: Any) -> Any:
    """Await a generic awaitable inside a coroutine for ``asyncio.run``."""
    return await awaitable
