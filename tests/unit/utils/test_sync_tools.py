# pyright: reportPrivateImportUsage = false, reportPrivateUsage = false
# pyright: reportPrivateImportUsage = false, reportPrivateUsage = false
"""Tests for sqlspec.utils.sync_tools module.

Tests synchronization tools including async/sync conversion utilities,
capacity limiting, and async context management.
"""

import asyncio
import concurrent.futures
import contextvars
import inspect
import os
import threading
import time
from collections.abc import Coroutine
from typing import Any, Self, assert_type, cast
from unittest.mock import MagicMock, patch

import pytest

# Detect whether the sync_tools module is mypyc-compiled.
# When compiled, `patch.object` / `patch()` on C-extension modules is a no-op,
# so tests that assert mock call counts must be skipped.
import sqlspec.utils.concurrency._pool as _pool_module
import sqlspec.utils.sync_tools as _sync_tools_module
from sqlspec.exceptions import MissingDependencyError
from sqlspec.utils.portal import PortalManager
from sqlspec.utils.sync_tools import (
    CapacityLimiter,
    NoValue,
    async_,
    await_,
    ensure_async_,
    get_next,
    run_,
    with_ensure_async_,
)

_SYNC_TOOLS_COMPILED = (_sync_tools_module.__file__ or "").endswith((".so", ".pyd")) or (
    _pool_module.__file__ or ""
).endswith((".so", ".pyd"))


def test_capacity_limiter_basic() -> None:
    """Test CapacityLimiter basic functionality."""
    limiter = CapacityLimiter(5)
    assert limiter.total_tokens == 5


def test_capacity_limiter_property_setter() -> None:
    """Test CapacityLimiter total_tokens property setter."""
    limiter = CapacityLimiter(5)
    limiter.total_tokens = 10
    assert limiter.total_tokens == 10


async def test_capacity_limiter_async_context() -> None:
    """Test CapacityLimiter as async context manager."""
    limiter = CapacityLimiter(1)

    async with limiter:
        assert limiter._semaphore._value == 0

    assert limiter._semaphore._value == 1


async def test_capacity_limiter_acquire_release() -> None:
    """Test CapacityLimiter manual acquire/release."""
    limiter = CapacityLimiter(1)

    await limiter.acquire()
    assert limiter._semaphore._value == 0

    limiter.release()
    assert limiter._semaphore._value == 1


async def test_capacity_limiter_concurrent_access_edge_cases() -> None:
    """Test CapacityLimiter with edge case concurrent scenarios."""
    limiter = CapacityLimiter(1)
    results = []

    async def worker(worker_id: int) -> None:
        try:
            async with limiter:
                results.append(f"worker_{worker_id}_started")
                await asyncio.sleep(0.001)
                results.append(f"worker_{worker_id}_finished")
        except Exception as e:
            results.append(f"worker_{worker_id}_error_{e}")

    tasks = [worker(i) for i in range(5)]
    await asyncio.gather(*tasks)

    assert len(results) == 10
    assert all("error" not in result for result in results)


def test_run_basic() -> None:
    """Test run_ decorator basic functionality."""

    @run_
    async def async_function(x: int) -> int:
        return x * 2

    result = async_function(5)
    assert result == 10


def test_async_public_signature_exposes_executor_parameter() -> None:
    """async_ keeps executor as an additive keyword-only parameter."""
    signature = inspect.signature(async_)

    assert list(signature.parameters) == ["function", "limiter", "executor"]
    assert signature.parameters["limiter"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["executor"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["executor"].default is None


def test_wrappers_preserve_wrapped_function_signature_metadata() -> None:
    """Public wrapper factories preserve callable metadata for introspection."""

    def sync_function(value: int, *, flag: bool = False) -> str:
        return f"{value}:{flag}"

    async def async_function(value: int, *, flag: bool = False) -> str:
        return f"{value}:{flag}"

    for wrapper in (async_(sync_function), ensure_async_(sync_function), run_(async_function), await_(async_function)):
        assert wrapper.__name__ in {"sync_function", "async_function"}
        assert inspect.signature(wrapper) == inspect.signature(sync_function)


def test_run_with_exception() -> None:
    """Test run_ decorator with exception."""

    @run_
    async def async_failing_function() -> None:
        raise ValueError("Async error")

    with pytest.raises(ValueError, match="Async error"):
        async_failing_function()


def test_run_exception_propagation_detailed() -> None:
    """Test that run_ properly propagates various exception types."""

    async def async_func_value_error() -> None:
        raise ValueError("Async ValueError")

    async def async_func_runtime_error() -> None:
        raise RuntimeError("Async RuntimeError")

    async def async_func_custom_error() -> None:
        raise MissingDependencyError("Custom error")

    sync_func_ve = run_(async_func_value_error)
    with pytest.raises(ValueError, match="Async ValueError"):
        sync_func_ve()

    sync_func_re = run_(async_func_runtime_error)
    with pytest.raises(RuntimeError, match="Async RuntimeError"):
        sync_func_re()

    sync_func_ce = run_(async_func_custom_error)
    with pytest.raises(MissingDependencyError, match="Custom error"):
        sync_func_ce()


def test_await_basic() -> None:
    """Test await_ decorator basic functionality with automatic portal."""

    async def async_function(x: int) -> int:
        return x * 3

    sync_version = await_(async_function)
    result = sync_version(4)
    assert result == 12


def test_await_sync_error() -> None:
    """Test await_ decorator raises error when opt-in with raise_sync_error=True."""

    async def async_function() -> int:
        return 42

    sync_version = await_(async_function, raise_sync_error=True)

    try:
        asyncio.get_running_loop()

        with pytest.raises(RuntimeError):
            sync_version()
    except RuntimeError:
        with pytest.raises(RuntimeError):
            sync_version()


def test_await_raise_sync_error_configurations() -> None:
    """Test await_ with different raise_sync_error configurations."""

    async def simple_async_func(x: int) -> int:
        await asyncio.sleep(0.001)
        return x * 2

    sync_func_default = await_(simple_async_func)
    result = sync_func_default(21)
    assert result == 42

    sync_func_strict = await_(simple_async_func, raise_sync_error=True)
    with pytest.raises(RuntimeError, match="Cannot run async function"):
        sync_func_strict(21)


async def test_async_basic() -> None:
    """Test async_ decorator basic functionality."""

    def sync_function(x: int) -> int:
        return x * 4

    async_version = async_(sync_function)
    result = await async_version(3)
    assert result == 12


async def test_async_with_limiter() -> None:
    """Test async_ decorator with custom limiter."""
    limiter = CapacityLimiter(1)

    def sync_function(x: int) -> int:
        return x * 5

    async_version = async_(sync_function, limiter=limiter)
    result = await async_version(2)
    assert result == 10


async def test_async_default_path_preserves_contextvars() -> None:
    """Default async_ offload keeps context propagation through SQLSpec's managed pool."""
    request_id: contextvars.ContextVar[str] = contextvars.ContextVar("request_id")
    request_id.set("default-context")

    def sync_function() -> str:
        return request_id.get()

    async_version = async_(sync_function)

    assert await async_version() == "default-context"


async def test_async_default_uses_managed_pool_without_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """async_ uses SQLSpec's bounded managed pool by default."""
    monkeypatch.delenv("SQLSPEC_ASYNC_THREAD_LIMIT", raising=False)

    def sync_function() -> str:
        return threading.current_thread().name

    try:
        async_version = async_(sync_function)

        thread_name = await async_version()
        executor = _sync_tools_module.get_default_async_executor()

        assert thread_name.startswith("sqlspec-async")
        assert isinstance(executor, concurrent.futures.ThreadPoolExecutor)
        assert executor._max_workers == _sync_tools_module.DEFAULT_ASYNC_THREAD_LIMIT
    finally:
        _sync_tools_module.shutdown_default_async_executor()


async def test_async_explicit_executor_runs_on_that_executor() -> None:
    """Explicit executor routes sync work through the caller-provided pool."""

    def sync_function() -> str:
        return threading.current_thread().name

    with concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="sqlspec-test-explicit") as executor:
        async_version = async_(sync_function, executor=executor)

        assert (await async_version()).startswith("sqlspec-test-explicit")


def test_async_rejects_process_pool_executor() -> None:
    """async_ requires thread executors because it preserves contextvars."""

    with concurrent.futures.ProcessPoolExecutor(max_workers=1) as executor:
        with pytest.raises(TypeError, match="ThreadPoolExecutor"):
            async_(lambda: None, executor=cast("concurrent.futures.ThreadPoolExecutor", executor))


async def test_async_explicit_executor_preserves_contextvars() -> None:
    """Explicit run_in_executor path copies caller contextvars."""
    request_id: contextvars.ContextVar[str] = contextvars.ContextVar("request_id")
    request_id.set("explicit-context")

    def sync_function() -> str:
        return request_id.get()

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
        async_version = async_(sync_function, executor=executor)

        assert await async_version() == "explicit-context"


async def test_async_limiter_wraps_executor_backed_calls() -> None:
    """CapacityLimiter applies before dispatching to explicit executors."""
    active = 0
    max_active = 0
    lock = threading.Lock()
    limiter = CapacityLimiter(1)

    def sync_function() -> int:
        nonlocal active, max_active
        with lock:
            active += 1
            max_active = max(max_active, active)
        time.sleep(0.01)
        with lock:
            active -= 1
        return max_active

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        async_version = async_(sync_function, limiter=limiter, executor=executor)

        results = await asyncio.gather(*(async_version() for _ in range(5)))

    assert results == [1, 1, 1, 1, 1]
    assert max_active == 1


async def test_async_explicit_executor_propagates_exceptions() -> None:
    """Exceptions from executor-backed calls propagate unchanged."""

    def sync_function() -> None:
        raise ValueError("executor error")

    with concurrent.futures.ThreadPoolExecutor(max_workers=1) as executor:
        async_version = async_(sync_function, executor=executor)

        with pytest.raises(ValueError, match="executor error"):
            await async_version()


async def test_async_env_thread_limit_enables_managed_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLSPEC_ASYNC_THREAD_LIMIT configures SQLSpec's managed executor."""
    monkeypatch.setenv("SQLSPEC_ASYNC_THREAD_LIMIT", "1")

    def sync_function() -> str:
        return threading.current_thread().name

    try:
        async_version = async_(sync_function)

        thread_name = await async_version()
        executor = _sync_tools_module.get_default_async_executor()

        assert thread_name.startswith("sqlspec-async")
        assert isinstance(executor, concurrent.futures.ThreadPoolExecutor)
        assert executor._max_workers == 1  # pyright: ignore[reportPrivateUsage]
    finally:
        _sync_tools_module.shutdown_default_async_executor()


def test_enable_default_async_thread_pool_reuses_pool_across_event_loops() -> None:
    """Programmatic managed pool is process-wide instead of per-event-loop."""

    def sync_function() -> int:
        return threading.get_ident()

    async def run_sync_function() -> int:
        return await async_(sync_function)()

    try:
        _sync_tools_module.enable_default_async_thread_pool(max_workers=1)

        first_thread = asyncio.run(run_sync_function())
        second_thread = asyncio.run(run_sync_function())

        assert first_thread == second_thread
    finally:
        _sync_tools_module.shutdown_default_async_executor()


async def test_set_default_async_executor_wins_over_env_managed_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    """Caller-owned default executor takes precedence over env-managed pools."""
    monkeypatch.setenv("SQLSPEC_ASYNC_THREAD_LIMIT", "1")

    def sync_function() -> str:
        return threading.current_thread().name

    caller_executor = concurrent.futures.ThreadPoolExecutor(
        max_workers=1, thread_name_prefix="sqlspec-test-caller-owned"
    )
    try:
        _sync_tools_module.set_default_async_executor(caller_executor)
        async_version = async_(sync_function)

        assert (await async_version()).startswith("sqlspec-test-caller-owned")
    finally:
        _sync_tools_module.shutdown_default_async_executor()
        caller_executor.shutdown(wait=False)


def test_set_default_async_executor_rejects_process_pool_executor() -> None:
    """Process pools are not valid defaults for the context-preserving bridge."""

    with concurrent.futures.ProcessPoolExecutor(max_workers=1) as executor:
        with pytest.raises(TypeError, match="ThreadPoolExecutor"):
            _sync_tools_module.set_default_async_executor(cast("concurrent.futures.ThreadPoolExecutor", executor))


def test_default_async_executor_pid_change_rebuilds_managed_and_clears_caller_owned(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PID changes rebuild managed pools and clear caller-owned defaults."""
    base_pid = os.getpid()
    try:
        _sync_tools_module.enable_default_async_thread_pool(max_workers=1)
        managed_executor = _sync_tools_module.get_default_async_executor()
        with monkeypatch.context() as mp:
            mp.setattr(os, "getpid", lambda: base_pid + 1)
            rebuilt_executor = _sync_tools_module.get_default_async_executor()

        assert rebuilt_executor is not managed_executor
    finally:
        _sync_tools_module.shutdown_default_async_executor()

    caller_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        _sync_tools_module.set_default_async_executor(caller_executor)
        with monkeypatch.context() as mp:
            mp.setattr(os, "getpid", lambda: base_pid + 2)
            fallback_executor = _sync_tools_module.get_default_async_executor()

        assert fallback_executor is not caller_executor
        assert isinstance(fallback_executor, concurrent.futures.ThreadPoolExecutor)
    finally:
        _sync_tools_module.shutdown_default_async_executor()
        caller_executor.shutdown(wait=False)


@pytest.mark.parametrize(("initial_limit", "updated_limit"), [("1", "3"), ("2", "4")])
def test_default_async_executor_env_change_refreshes_cached_pool(
    monkeypatch: pytest.MonkeyPatch, initial_limit: str, updated_limit: str
) -> None:
    """Changing SQLSPEC_ASYNC_THREAD_LIMIT refreshes the lock-free cached managed pool."""
    try:
        _sync_tools_module.shutdown_default_async_executor()
        monkeypatch.setenv(_sync_tools_module.ASYNC_THREAD_LIMIT_ENV, initial_limit)
        first = _sync_tools_module.get_default_async_executor()
        second = _sync_tools_module.get_default_async_executor()

        assert first is second
        assert first._max_workers == int(initial_limit)

        monkeypatch.setenv(_sync_tools_module.ASYNC_THREAD_LIMIT_ENV, updated_limit)
        refreshed = _sync_tools_module.get_default_async_executor()

        assert refreshed is not first
        assert refreshed._max_workers == int(updated_limit)
        assert _sync_tools_module.get_default_async_executor() is refreshed
    finally:
        _sync_tools_module.shutdown_default_async_executor()


def test_default_async_executor_precedence_and_explicit_max_workers(monkeypatch: pytest.MonkeyPatch) -> None:
    """Caller-owned default beats managed pool, and explicit max_workers beats env changes."""
    caller_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        _sync_tools_module.shutdown_default_async_executor()
        monkeypatch.setenv(_sync_tools_module.ASYNC_THREAD_LIMIT_ENV, "2")
        _sync_tools_module.enable_default_async_thread_pool(max_workers=3)
        explicit_pool = _sync_tools_module.get_default_async_executor()
        assert explicit_pool._max_workers == 3

        monkeypatch.setenv(_sync_tools_module.ASYNC_THREAD_LIMIT_ENV, "5")
        assert _sync_tools_module.get_default_async_executor() is explicit_pool

        _sync_tools_module.set_default_async_executor(caller_executor)
        assert _sync_tools_module.get_default_async_executor() is caller_executor

        _sync_tools_module.enable_default_async_thread_pool(max_workers=4)
        assert _sync_tools_module.get_default_async_executor() is caller_executor

        _sync_tools_module.set_default_async_executor(None)
        restored_pool = _sync_tools_module.get_default_async_executor()
        assert restored_pool is not caller_executor
        assert restored_pool._max_workers == 4

        _sync_tools_module.enable_default_async_thread_pool(max_workers=None)
        env_pool = _sync_tools_module.get_default_async_executor()
        assert env_pool._max_workers == 5
        assert not hasattr(_sync_tools_module, "run_in_thread")
    finally:
        _sync_tools_module.shutdown_default_async_executor()
        caller_executor.shutdown(wait=False)


def test_shutdown_default_async_executor_shuts_down_only_managed_pool() -> None:
    """Shutdown owns managed pools but leaves caller-owned executors running."""
    _sync_tools_module.enable_default_async_thread_pool(max_workers=1)
    managed_executor = _sync_tools_module.get_default_async_executor()

    _sync_tools_module.shutdown_default_async_executor()

    assert isinstance(managed_executor, concurrent.futures.ThreadPoolExecutor)
    with pytest.raises(RuntimeError, match="cannot schedule new futures"):
        managed_executor.submit(lambda: None)

    caller_executor = concurrent.futures.ThreadPoolExecutor(max_workers=1)
    try:
        _sync_tools_module.set_default_async_executor(caller_executor)

        _sync_tools_module.shutdown_default_async_executor()

        assert caller_executor.submit(lambda: 1).result() == 1
        next_executor = _sync_tools_module.get_default_async_executor()

        assert next_executor is not caller_executor
        assert isinstance(next_executor, concurrent.futures.ThreadPoolExecutor)
    finally:
        caller_executor.shutdown(wait=False)
        _sync_tools_module.shutdown_default_async_executor()


async def test_ensure_async_with_async_function() -> None:
    """Test ensure_async_ with already async function."""

    async def already_async(x: int) -> int:
        return x * 6

    ensured = ensure_async_(already_async)
    result_coroutine = assert_type(ensured(2), Coroutine[Any, Any, int])
    assert isinstance(result_coroutine, Coroutine)
    result = await result_coroutine
    assert result == 12


async def test_ensure_async_with_sync_function() -> None:
    """Test ensure_async_ with sync function."""

    def sync_function(x: int) -> int:
        return x * 7

    ensured = ensure_async_(sync_function)
    result_coroutine = assert_type(ensured(3), Coroutine[Any, Any, int])
    assert isinstance(result_coroutine, Coroutine)
    result = await result_coroutine
    assert result == 21


async def test_ensure_async_exception_propagation() -> None:
    """Test ensure_async_ properly propagates exceptions."""

    @ensure_async_
    def sync_func_that_raises() -> None:
        raise ValueError("Sync function error")

    with pytest.raises(ValueError, match="Sync function error"):
        await sync_func_that_raises()


async def test_with_ensure_async_context_manager() -> None:
    """Test with_ensure_async_ with sync context manager."""

    class SyncContextManager:
        def __init__(self) -> None:
            self.entered = False
            self.exited = False

        def __enter__(self) -> Self:
            self.entered = True
            return self

        def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            self.exited = True

    sync_cm = SyncContextManager()
    async_cm = with_ensure_async_(sync_cm)

    async with async_cm as result:
        assert result.entered is True
        assert result.exited is False

    assert result.exited is True


async def test_with_ensure_async_async_context_manager() -> None:
    """Test with_ensure_async_ with already async context manager."""

    class AsyncContextManager:
        def __init__(self) -> None:
            self.entered = False
            self.exited = False

        async def __aenter__(self) -> Self:
            self.entered = True
            return self

        async def __aexit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
            self.exited = True

    async_cm = AsyncContextManager()
    ensured = with_ensure_async_(async_cm)

    async with ensured as result:
        assert result.entered is True
        assert result.exited is False

    assert result.exited is True


async def test_get_next_basic() -> None:
    """Test get_next with async iterator."""

    class AsyncIterator:
        def __init__(self, items: list[int]) -> None:
            self.items = items
            self.index = 0

        def __aiter__(self) -> "AsyncIterator":
            return self

        async def __anext__(self) -> int:
            if self.index >= len(self.items):
                raise StopAsyncIteration
            value = self.items[self.index]
            self.index += 1
            return value

    iterator = AsyncIterator([1, 2, 3])

    result1 = await get_next(iterator)
    assert result1 == 1

    result2 = await get_next(iterator)
    assert result2 == 2


async def test_get_next_with_default() -> None:
    """Test get_next with default value when iterator is exhausted."""

    class EmptyAsyncIterator:
        def __aiter__(self) -> "EmptyAsyncIterator":
            return self

        async def __anext__(self) -> int:
            raise StopAsyncIteration

    iterator = EmptyAsyncIterator()

    result = await get_next(iterator, "default_value")
    assert result == "default_value"


async def test_get_next_no_default_behavior() -> None:
    """Test get_next behavior when iterator is exhausted without default."""

    class EmptyAsyncIterator:
        def __aiter__(self) -> "EmptyAsyncIterator":
            return self

        async def __anext__(self) -> int:
            raise StopAsyncIteration

    iterator = EmptyAsyncIterator()

    # Should raise StopAsyncIteration when no default is provided
    with pytest.raises(StopAsyncIteration):
        await get_next(iterator)


def test_no_value_class() -> None:
    """Test NoValue class basic functionality."""
    no_val = NoValue()
    assert isinstance(no_val, NoValue)

    assert no_val is not None
    assert no_val != "some_value"  # type: ignore[comparison-overlap]  # pyright: ignore[reportUnnecessaryComparison]


def test_sync_tools_error_handling() -> None:
    """Test sync tools handle errors appropriately."""

    @run_
    async def async_function_with_error() -> None:
        raise RuntimeError("Async runtime error")

    with pytest.raises(RuntimeError, match="Async runtime error"):
        async_function_with_error()


async def test_async_tools_integration() -> None:
    """Test async tools work together."""

    def blocking_operation(x: int) -> int:
        return x**2

    async_op = async_(blocking_operation)

    CapacityLimiter(2)

    tasks = [async_op(i) for i in range(5)]
    results = await asyncio.gather(*tasks)

    expected = [i**2 for i in range(5)]
    assert results == expected


def test_await_portal_integration() -> None:
    """Test await_ uses portal automatically with default settings."""

    async def async_add(x: int, y: int) -> int:
        await asyncio.sleep(0.01)
        return x + y

    sync_add = await_(async_add)
    result = sync_add(5, 3)

    assert result == 8


def test_await_portal_integration_multiple_calls() -> None:
    """Test await_ portal integration with multiple calls reuses same portal."""

    async def async_multiply(x: int) -> int:
        await asyncio.sleep(0.01)
        return x * 2

    sync_multiply = await_(async_multiply)

    result1 = sync_multiply(5)
    result2 = sync_multiply(10)
    result3 = sync_multiply(20)

    assert result1 == 10
    assert result2 == 20
    assert result3 == 40


def test_await_portal_exception_propagation() -> None:
    """Test await_ portal integration propagates exceptions correctly."""

    async def async_error() -> int:
        await asyncio.sleep(0.01)
        raise ValueError("Portal error test")

    sync_error = await_(async_error)

    with pytest.raises(ValueError, match="Portal error test"):
        sync_error()


def test_await_portal_with_complex_types() -> None:
    """Test await_ portal integration with complex return types."""

    async def fetch_data(user_id: int) -> dict[str, Any]:
        await asyncio.sleep(0.01)
        return {"user_id": user_id, "status": "active", "data": [1, 2, 3]}

    sync_fetch = await_(fetch_data)
    result = sync_fetch(42)

    assert result == {"user_id": 42, "status": "active", "data": [1, 2, 3]}


def test_await_portal_cleanup() -> None:
    """Test await_ portal integration - verify portal is running and can be stopped."""

    async def async_func() -> int:
        await asyncio.sleep(0.01)
        return 100

    sync_func = await_(async_func)
    result = sync_func()

    assert result == 100

    manager = PortalManager()
    assert manager.is_running

    manager.stop()
    assert not manager.is_running


@pytest.mark.parametrize("timeout_value", [5, 0.001, "custom-timeout", None])
def test_await_forwards_timeout_kwarg_to_wrapped_coroutine(timeout_value: Any) -> None:
    """await_ forwards caller timeout= kwargs to the wrapped coroutine via Portal._call_with_args."""

    async def capture_timeout(label: str, *, timeout: Any = "missing") -> tuple[str, Any]:
        await asyncio.sleep(0.01)
        return label, timeout

    sync_capture = await_(capture_timeout)
    assert sync_capture("job", timeout=timeout_value) == ("job", timeout_value)


async def test_await_raise_sync_error_false_works_inside_running_loop() -> None:
    """await_ with raise_sync_error=False bridges via portal without raising on a running loop."""

    async def async_add(x: int, y: int) -> int:
        return x + y

    sync_add = await_(async_add, raise_sync_error=False)
    assert sync_add(19, 23) == 42


@pytest.mark.skipif(_SYNC_TOOLS_COMPILED, reason="patch.object cannot intercept mypyc-compiled methods")
def test_await_portal_fallback_when_current_task_exists() -> None:
    """When raise_sync_error=False, await_ skips get_running_loop and calls portal._call_with_args."""

    async def async_double(x: int, *, timeout: int = 0) -> int:
        return x * 2 + timeout

    mock_portal = MagicMock()
    mock_portal._call_with_args.return_value = 42

    with (
        patch("asyncio.get_running_loop", side_effect=AssertionError("should not probe loop")),
        patch("sqlspec.utils.concurrency._pool.get_global_portal", return_value=mock_portal) as mock_get_portal,
    ):
        sync_double = await_(async_double, raise_sync_error=False)
        result = sync_double(21, timeout=5)

    assert result == 42
    mock_get_portal.assert_called_once()
    mock_portal._call_with_args.assert_called_once_with(async_double, (21,), {"timeout": 5})


@pytest.mark.skipif(_SYNC_TOOLS_COMPILED, reason="patch.object cannot intercept mypyc-compiled methods")
def test_await_raises_when_current_task_exists_and_raise_sync_error_true() -> None:
    """When a loop is running and raise_sync_error=True, await_ raises RuntimeError."""

    async def async_func() -> int:
        return 1

    mock_loop = MagicMock()
    mock_loop.is_running.return_value = True

    with patch("asyncio.get_running_loop", return_value=mock_loop):
        sync_func = await_(async_func, raise_sync_error=True)
        with pytest.raises(RuntimeError, match="await_ cannot be called from within an async task"):
            sync_func()


@pytest.mark.skipif(_SYNC_TOOLS_COMPILED, reason="patch.object cannot intercept mypyc-compiled methods")
def test_await_portal_fallback_propagates_exceptions() -> None:
    """Exceptions raised through portal._call_with_args propagate unchanged."""

    async def async_explode() -> int:
        raise ValueError("test error from async")

    mock_portal = MagicMock()
    mock_portal._call_with_args.side_effect = ValueError("test error from async")

    with patch("sqlspec.utils.concurrency._pool.get_global_portal", return_value=mock_portal):
        sync_explode = await_(async_explode, raise_sync_error=False)
        with pytest.raises(ValueError, match="test error from async"):
            sync_explode()


@pytest.mark.skipif(_SYNC_TOOLS_COMPILED, reason="patch.object cannot intercept mypyc-compiled methods")
def test_await_delegates_to_portal_when_no_current_task() -> None:
    """await_ delegates directly to portal._call_with_args without functools.partial."""

    async def async_add(a: int, b: int) -> int:
        return a + b

    mock_portal = MagicMock()
    mock_portal._call_with_args.return_value = 7

    with patch("sqlspec.utils.concurrency._pool.get_global_portal", return_value=mock_portal):
        sync_add = await_(async_add, raise_sync_error=False)
        result = sync_add(3, 4)

    assert result == 7
    mock_portal._call_with_args.assert_called_once_with(async_add, (3, 4), {})
