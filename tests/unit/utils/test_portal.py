"""Unit tests for portal provider and portal manager."""

import asyncio
import concurrent.futures
import contextvars
import threading
from collections.abc import Callable, Coroutine, Generator
from typing import Any

import pytest

from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.portal import Portal, PortalManager, PortalProvider, get_global_portal


def _reset_portal_manager() -> None:
    manager = PortalManager()
    if manager.is_running:
        manager.stop()
    PortalManager._instance = None  # pyright: ignore[reportPrivateUsage]


@pytest.fixture(autouse=True)
def _cleanup_portal_manager() -> Generator[None, None, None]:
    """Reset the portal manager singleton before and after each test."""
    _reset_portal_manager()
    yield
    _reset_portal_manager()


@pytest.fixture()
def async_add() -> Callable[[int, int], Coroutine[Any, Any, int]]:
    """Fixture providing simple async addition function."""

    async def sample_async_function(x: int, y: int) -> int:
        await asyncio.sleep(0.01)
        return x + y

    return sample_async_function


@pytest.fixture()
def async_multiply() -> Callable[[int], Coroutine[Any, Any, int]]:
    """Fixture providing async multiplication function."""

    async def sample_async_function(x: int) -> int:
        await asyncio.sleep(0.01)
        return x * 2

    return sample_async_function


def test_portal_provider_not_singleton() -> None:
    """PortalProvider instances are independent, not singleton."""
    provider1 = PortalProvider()
    provider2 = PortalProvider()
    assert provider1 is not provider2


def test_portal_provider_start_stop() -> None:
    """PortalProvider can be started and stopped."""
    provider = PortalProvider()
    assert not provider.is_running
    assert not provider.is_ready

    provider.start()
    assert provider.is_running
    assert provider.is_ready

    provider.stop()
    assert not provider.is_running


def test_portal_provider_start_already_started() -> None:
    """Starting already-started provider is idempotent."""
    provider = PortalProvider()
    provider.start()
    assert provider.is_running

    provider.start()
    assert provider.is_running

    provider.stop()


def test_portal_provider_stop_not_started() -> None:
    """Stopping non-started provider is safe."""
    provider = PortalProvider()
    provider.stop()
    assert not provider.is_running


def test_portal_provider_call(async_multiply: Callable[[int], Coroutine[Any, Any, int]]) -> None:
    """PortalProvider.call executes async function from sync context."""
    provider = PortalProvider()
    provider.start()

    result = provider.call(async_multiply, 5)
    assert result == 10

    provider.stop()


def test_portal_provider_call_preserves_caller_contextvars() -> None:
    """PortalProvider.call propagates caller context into the portal coroutine."""
    request_id: contextvars.ContextVar[str] = contextvars.ContextVar("portal_request_id")
    token = request_id.set("portal-context")

    async def read_context() -> str:
        return request_id.get()

    provider = PortalProvider()
    provider.start()
    try:
        assert provider.call(read_context) == "portal-context"
    finally:
        provider.stop()
        request_id.reset(token)


def test_portal_provider_call_after_stop(async_add: Callable[[int, int], Coroutine[Any, Any, int]]) -> None:
    """PortalProvider.call raises once the provider has been stopped."""
    provider = PortalProvider()
    provider.start()
    provider.stop()

    with pytest.raises(ImproperConfigurationError, match="Portal provider not running"):
        provider.call(async_add, 1, 2)


def test_portal_provider_call_with_kwargs(async_add: Callable[[int, int], Coroutine[Any, Any, int]]) -> None:
    """PortalProvider.call supports keyword arguments."""
    provider = PortalProvider()
    provider.start()

    result = provider.call(async_add, x=5, y=3)
    assert result == 8

    result = provider.call(async_add, 10, y=20)
    assert result == 30

    provider.stop()


def test_portal_provider_call_not_started() -> None:
    """PortalProvider.call raises error when not started."""
    provider = PortalProvider()

    async def dummy() -> int:
        return 42

    with pytest.raises(ImproperConfigurationError, match="Portal provider not running"):
        provider.call(dummy)


def test_portal_direct_future_dispatch_handles_cancelled_and_shutdown() -> None:
    """Single-Future call_soon_threadsafe dispatch handles pre-cancelled futures and in-flight stop."""
    provider = PortalProvider()
    assert not hasattr(provider, "_request_queue")

    entered = threading.Event()

    async def wait_until_stopped() -> int:
        entered.set()
        await asyncio.sleep(10)
        return 1

    provider.start()
    try:
        cancelled_future: concurrent.futures.Future[int] = concurrent.futures.Future()
        cancelled_future.cancel()
        ran = False

        async def should_not_run() -> int:
            nonlocal ran
            ran = True
            return 1

        provider.loop.call_soon_threadsafe(provider._dispatch_call, cancelled_future, should_not_run, (), {})
        assert provider.call(lambda: asyncio.sleep(0, result="ok")) == "ok"
        assert ran is False

        errors: list[BaseException] = []

        def caller() -> None:
            try:
                provider.call(wait_until_stopped)
            except BaseException as exc:
                errors.append(exc)

        thread = threading.Thread(target=caller)
        thread.start()
        assert entered.wait(timeout=5.0)
        provider.stop()
        thread.join(timeout=5.0)
        assert not thread.is_alive()
        assert len(errors) == 1
        assert isinstance(errors[0], ImproperConfigurationError)
        assert "Portal provider stopped" in str(errors[0])
    finally:
        if provider.is_running:
            provider.stop()


@pytest.mark.parametrize("error", [ValueError, TimeoutError])
def test_portal_provider_call_exception(error: type[Exception]) -> None:
    """PortalProvider.call propagates exceptions from async function."""

    async def faulty_async_function() -> None:
        raise error("Intentional error")

    provider = PortalProvider()
    provider.start()

    try:
        with pytest.raises(error, match="Intentional error"):
            provider.call(faulty_async_function)
    finally:
        provider.stop()


def test_portal_provider_multiple_calls(async_multiply: Callable[[int], Coroutine[Any, Any, int]]) -> None:
    """PortalProvider can handle multiple sequential calls."""
    provider = PortalProvider()
    provider.start()

    result1 = provider.call(async_multiply, 3)
    result2 = provider.call(async_multiply, 7)
    result3 = provider.call(async_multiply, 10)

    assert result1 == 6
    assert result2 == 14
    assert result3 == 20

    provider.stop()


def test_portal_call(async_multiply: Callable[[int], Coroutine[Any, Any, int]]) -> None:
    """Portal.call delegates to provider."""
    provider = PortalProvider()
    portal = Portal(provider)
    provider.start()

    result = portal.call(async_multiply, 3)
    assert result == 6

    provider.stop()


def test_portal_provider_property() -> None:
    """PortalProvider.portal property returns Portal instance."""
    provider = PortalProvider()
    portal = provider.portal

    assert isinstance(portal, Portal)


def test_portal_manager_singleton() -> None:
    """PortalManager is a singleton."""
    manager1 = PortalManager()
    manager2 = PortalManager()

    assert manager1 is manager2


def test_portal_manager_get_or_create_portal() -> None:
    """PortalManager.get_or_create_portal returns global portal."""
    manager = PortalManager()
    portal1 = manager.get_or_create_portal()
    portal2 = manager.get_or_create_portal()

    assert portal1 is portal2
    assert manager.is_running

    manager.stop()


def test_portal_manager_lazy_initialization() -> None:
    """PortalManager only starts portal on first get_or_create_portal call."""
    manager = PortalManager()

    assert not manager.is_running

    portal = manager.get_or_create_portal()

    assert manager.is_running
    assert isinstance(portal, Portal)

    manager.stop()


def test_portal_manager_restarts_after_pid_change(monkeypatch: Any) -> None:
    """PortalManager rebuilds the portal when it detects a PID change."""
    manager = PortalManager()
    portal1 = manager.get_or_create_portal()
    provider1 = manager._provider  # type: ignore[attr-defined]

    assert manager.is_running
    assert provider1 is not None

    monkeypatch.setattr(manager, "_pid", -1)

    portal2 = manager.get_or_create_portal()
    provider2 = manager._provider  # type: ignore[attr-defined]

    assert portal2 is not portal1
    assert provider2 is not provider1
    assert provider1 is not None
    assert not provider1.is_running

    manager.stop()


def test_portal_manager_stop() -> None:
    """PortalManager.stop cleans up portal provider."""
    manager = PortalManager()
    manager.get_or_create_portal()

    assert manager.is_running

    manager.stop()

    assert not manager.is_running


def test_get_global_portal() -> None:
    """get_global_portal returns singleton portal."""
    portal1 = get_global_portal()
    portal2 = get_global_portal()

    assert portal1 is portal2

    manager = PortalManager()
    assert manager.is_running

    manager.stop()


def test_get_global_portal_functional(async_add: Callable[[int, int], Coroutine[Any, Any, int]]) -> None:
    """get_global_portal provides working portal."""
    portal = get_global_portal()
    result = portal.call(async_add, 5, 3)

    assert result == 8

    manager = PortalManager()
    manager.stop()


def test_portal_loop_property() -> None:
    """PortalProvider.loop property returns event loop."""
    provider = PortalProvider()

    with pytest.raises(ImproperConfigurationError, match="Portal provider not started"):
        _ = provider.loop

    provider.start()
    loop = provider.loop

    assert isinstance(loop, asyncio.AbstractEventLoop)
    assert loop.is_running()

    provider.stop()


def test_portal_concurrent_calls(async_add: Callable[[int, int], Coroutine[Any, Any, int]]) -> None:
    """PortalProvider handles multiple calls correctly (sequential in practice)."""
    provider = PortalProvider()
    provider.start()

    results = []
    for i in range(10):
        result = provider.call(async_add, i, i)
        results.append(result)

    assert results == [0, 2, 4, 6, 8, 10, 12, 14, 16, 18]

    provider.stop()


def test_portal_with_complex_return_type() -> None:
    """PortalProvider handles complex return types."""

    async def fetch_data() -> dict[str, Any]:
        await asyncio.sleep(0.01)
        return {"status": "success", "data": [1, 2, 3], "count": 3}

    provider = PortalProvider()
    provider.start()

    result = provider.call(fetch_data)

    assert result == {"status": "success", "data": [1, 2, 3], "count": 3}

    provider.stop()


def test_portal_thread_safety() -> None:
    """PortalManager is thread-safe (basic check)."""
    import threading

    manager = PortalManager()
    portals = []

    def get_portal() -> None:
        portal = manager.get_or_create_portal()
        portals.append(portal)

    threads = [threading.Thread(target=get_portal) for _ in range(10)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert len(portals) == 10
    assert all(p is portals[0] for p in portals)

    manager.stop()


def test_portal_manager_atexit_registration() -> None:
    """PortalManager registers atexit handler on portal creation."""
    manager = PortalManager()

    assert not manager._atexit_registered  # pyright: ignore[reportPrivateUsage]

    manager.get_or_create_portal()

    assert manager._atexit_registered  # pyright: ignore[reportPrivateUsage]
    assert manager.is_running

    manager.stop()


def test_portal_manager_atexit_cleanup() -> None:
    """PortalManager._atexit_cleanup stops running provider."""
    manager = PortalManager()
    manager.get_or_create_portal()

    assert manager.is_running

    manager._atexit_cleanup()  # pyright: ignore[reportPrivateUsage]

    assert not manager.is_running


def test_portal_manager_atexit_cleanup_noop_when_stopped() -> None:
    """PortalManager._atexit_cleanup is no-op when already stopped."""
    manager = PortalManager()
    manager.get_or_create_portal()
    manager.stop()

    assert not manager.is_running

    manager._atexit_cleanup()  # pyright: ignore[reportPrivateUsage]

    assert not manager.is_running


def test_portal_call_timeout() -> None:
    """PortalProvider.call raises error on timeout and cancels the in-flight task."""
    cancelled = False

    async def slow_function() -> int:
        nonlocal cancelled
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled = True
            raise
        return 42

    provider = PortalProvider()
    provider.start()

    with pytest.raises(ImproperConfigurationError, match="timed out after"):
        provider.call(slow_function, timeout=0.05)

    provider.stop()
    assert cancelled is True


def test_portal_call_rejects_same_thread_reentrancy() -> None:
    """PortalProvider.call raises ImproperConfigurationError when called from its own event-loop thread."""
    provider = PortalProvider()
    provider.start()

    async def reentrant() -> int:
        return provider.call(reentrant)

    try:
        with pytest.raises(ImproperConfigurationError, match="event loop thread"):
            provider.call(reentrant)
    finally:
        provider.stop()


def test_portal_call_propagates_cancelled_error() -> None:
    """PortalProvider.call propagates asyncio.CancelledError instead of hanging."""
    provider = PortalProvider()
    provider.start()

    async def cancel_me() -> int:
        raise asyncio.CancelledError("task cancelled")

    try:
        with pytest.raises(asyncio.CancelledError):
            provider.call(cancel_me)
    finally:
        provider.stop()


def test_portal_call_isolates_contextvars_across_concurrent_threads() -> None:
    """Concurrent Portal.call invocations keep caller ContextVars isolated."""
    tenant_var: contextvars.ContextVar[str] = contextvars.ContextVar("portal_tenant", default="unset")
    route_var: contextvars.ContextVar[str] = contextvars.ContextVar("portal_route", default="auto")
    provider = PortalProvider()
    provider.start()
    portal = Portal(provider)
    thread_count = 8
    barrier = threading.Barrier(thread_count)
    results: dict[int, tuple[str, str, str, str]] = {}
    errors: list[BaseException] = []

    async def inspect_and_mutate(worker_index: int) -> tuple[str, str, str, str]:
        before_tenant = tenant_var.get()
        before_route = route_var.get()
        await asyncio.sleep(0.005)
        tenant_var.set(f"mutated-{worker_index}")
        await asyncio.sleep(0.002)
        return (before_tenant, before_route, tenant_var.get(), route_var.get())

    def worker(worker_index: int) -> None:
        tenant_tok = tenant_var.set(f"tenant-{worker_index}")
        route_tok = route_var.set(f"route-{worker_index}")
        try:
            barrier.wait(timeout=5.0)
            results[worker_index] = portal.call(inspect_and_mutate, worker_index)
            assert tenant_var.get() == f"tenant-{worker_index}"
            assert route_var.get() == f"route-{worker_index}"
        except BaseException as exc:
            errors.append(exc)
        finally:
            route_var.reset(route_tok)
            tenant_var.reset(tenant_tok)

    threads = [threading.Thread(target=worker, args=(idx,)) for idx in range(thread_count)]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10.0)
    finally:
        provider.stop()

    assert not errors
    for idx in range(thread_count):
        assert results[idx] == (f"tenant-{idx}", f"route-{idx}", f"mutated-{idx}", f"route-{idx}")


def test_portal_dispatched_futures_use_own_caller_context() -> None:
    """Direct call_soon_threadsafe dispatches run each Future in its own captured caller context."""
    correlation_var: contextvars.ContextVar[str] = contextvars.ContextVar("portal_correlation", default="none")
    provider = PortalProvider()
    provider.start()
    try:
        loop = provider.loop
        future_a: concurrent.futures.Future[str] = concurrent.futures.Future()
        future_b: concurrent.futures.Future[str] = concurrent.futures.Future()

        async def read_correlation() -> str:
            return correlation_var.get()

        def capture(value: str) -> contextvars.Context:
            tok = correlation_var.set(value)
            try:
                return contextvars.copy_context()
            finally:
                correlation_var.reset(tok)

        ctx_a = capture("corr-alpha")
        ctx_b = capture("corr-beta")

        loop.call_soon_threadsafe(provider._dispatch_call, future_a, read_correlation, (), {}, context=ctx_a)
        loop.call_soon_threadsafe(provider._dispatch_call, future_b, read_correlation, (), {}, context=ctx_b)

        assert future_a.result(timeout=5.0) == "corr-alpha"
        assert future_b.result(timeout=5.0) == "corr-beta"
    finally:
        provider.stop()


@pytest.mark.parametrize("via_portal", [False, True])
@pytest.mark.parametrize("caller_timeout", [5, 0.001, "custom-timeout", None])
def test_portal_call_with_args_preserves_caller_timeout_kwarg(via_portal: bool, caller_timeout: Any) -> None:
    """_call_with_args on PortalProvider and Portal passes caller timeout= kwargs intact."""

    async def echo_timeout(tag: str, *, timeout: Any = "unset") -> tuple[str, Any]:
        await asyncio.sleep(0.01)
        return tag, timeout

    provider = PortalProvider()
    provider.start()
    target: PortalProvider | Portal = Portal(provider) if via_portal else provider
    try:
        assert target._call_with_args(echo_timeout, ("req",), {"timeout": caller_timeout}) == ("req", caller_timeout)
    finally:
        provider.stop()


@pytest.mark.parametrize("via_portal", [False, True])
def test_portal_timeout_raises_improper_configuration_error_not_timeout_error(via_portal: bool) -> None:
    """Portal timeout raises ImproperConfigurationError rather than TimeoutError."""
    cancelled = False

    async def slow_task() -> int:
        nonlocal cancelled
        try:
            await asyncio.sleep(10)
        except asyncio.CancelledError:
            cancelled = True
            raise
        return 1

    provider = PortalProvider()
    provider.start()
    target: PortalProvider | Portal = Portal(provider) if via_portal else provider
    try:
        with pytest.raises(ImproperConfigurationError, match="Portal call timed out after") as exc_info:
            target._call_with_args(slow_task, (), {}, timeout=0.05)
        assert not isinstance(exc_info.value, TimeoutError)
    finally:
        provider.stop()
    assert cancelled is True


def test_portal_provider_concurrent_calls_mix_results_and_exceptions() -> None:
    """Concurrent PortalProvider.call invocations isolate results and exceptions across threads."""
    provider = PortalProvider()
    provider.start()
    thread_count = 12
    barrier = threading.Barrier(thread_count)
    outcomes: dict[int, int | str] = {}

    async def compute(idx: int) -> int:
        await asyncio.sleep(0.005)
        if idx % 3 == 0:
            msg = f"boom-{idx}"
            raise ValueError(msg)
        return idx * 10

    def worker(idx: int) -> None:
        barrier.wait(timeout=5.0)
        try:
            outcomes[idx] = provider.call(compute, idx)
        except ValueError as exc:
            outcomes[idx] = str(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(thread_count)]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=10.0)
    finally:
        provider.stop()

    for i in range(thread_count):
        if i % 3 == 0:
            assert outcomes[i] == f"boom-{i}"
        else:
            assert outcomes[i] == i * 10
