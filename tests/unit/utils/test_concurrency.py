"""Unit tests for sqlspec.utils.concurrency package and native asyncio runtime."""

import asyncio
import contextvars
import gc
import os
import subprocess
import sys
import sysconfig
import threading
import types
import weakref
from typing import Any

import pytest

import sqlspec.utils.concurrency as concurrency_pkg
import sqlspec.utils.concurrency._loops as loops_mod
import sqlspec.utils.concurrency._pool as pool_mod
import sqlspec.utils.concurrency._portal as portal_mod
import sqlspec.utils.portal as portal_shim
import sqlspec.utils.sync_tools as sync_tools_shim
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils import module_loader
from sqlspec.utils.concurrency import (
    EAGER_TASKS_ENV,
    LOOP_BACKEND_CHOICES,
    LOOP_BACKEND_ENV,
    QUARANTINED_LOOPS_ENV,
    STRICT_FREE_THREADING_ENV,
    AsyncLoopShardedResource,
    CapacityLimiter,
    LoopBackend,
    LoopBackendSpec,
    Portal,
    PortalManager,
    PortalProvider,
    SyncLoopShardedResource,
    async_,
    checkpoint,
    create_event_loop,
    create_runner,
    current_task_id,
    is_free_threaded,
    register_loop_backend,
    resolve_loop_backend,
    run_,
    run_async,
    shield_cleanup,
    should_start_eagerly,
    unregister_loop_backend,
)


@pytest.fixture(autouse=True)
def _reset_loop_registry(monkeypatch: pytest.MonkeyPatch) -> Any:
    """Keep custom loop backends and quarantine state isolated across tests."""
    loops_mod._clear_quarantined_loops()
    env_keys = (LOOP_BACKEND_ENV, QUARANTINED_LOOPS_ENV, STRICT_FREE_THREADING_ENV, EAGER_TASKS_ENV)
    for key in env_keys:
        monkeypatch.delenv(key, raising=False)
    try:
        yield
    finally:
        for key in env_keys:
            os.environ.pop(key, None)
        loops_mod._clear_quarantined_loops()


def test_shim_modules_reexport_concurrency_surface() -> None:
    """sync_tools and portal shims preserve exact exports and object identity."""
    assert sync_tools_shim.async_ is pool_mod.async_
    assert sync_tools_shim._AsyncWrapper is pool_mod._AsyncWrapper
    assert sync_tools_shim.CapacityLimiter is pool_mod.CapacityLimiter
    assert portal_shim.PortalProvider is portal_mod.PortalProvider
    assert portal_shim.Portal is portal_mod.Portal
    assert portal_shim.PortalManager is portal_mod.PortalManager
    assert portal_shim.get_global_portal is portal_mod.get_global_portal
    assert concurrency_pkg.shield_cleanup is shield_cleanup
    assert concurrency_pkg.run_async is run_async


def test_importing_concurrency_shims_defers_loop_backends_and_anyio() -> None:
    """Importing concurrency, sync_tools, and portal never eagerly imports optional loops or anyio."""
    script = (
        "import sys; "
        "import sqlspec.utils.concurrency; "
        "import sqlspec.utils.sync_tools; "
        "import sqlspec.utils.portal; "
        "forbidden = ('anyio', 'uvloop', 'winloop', 'zuvloop', 'rloop'); "
        "loaded = [name for name in forbidden if name in sys.modules]; "
        "assert not loaded, f'Eagerly imported forbidden modules: {loaded}'"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_loop_backend_enum_and_spec_defaults() -> None:
    """LoopBackend enum values and LoopBackendSpec defaults preserve Python 3.11+ support."""
    assert LOOP_BACKEND_CHOICES == ("auto", "uvloop", "winloop", "rloop", "zuvloop", "asyncio")
    spec = LoopBackendSpec(name="sample", module="sample_loop")
    assert spec.min_python == (3, 11)
    assert spec.factory_attr == "new_event_loop"
    assert hasattr(LoopBackendSpec, "__slots__")

    with pytest.raises(ValueError, match="non-empty string"):
        LoopBackendSpec(name="  ", factory=asyncio.new_event_loop)

    with pytest.raises(ValueError, match="either 'module' or 'factory'"):
        LoopBackendSpec(name="incomplete")


def test_resolve_loop_backend_explicit_asyncio_and_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLSPEC_LOOP=asyncio and LoopBackend.ASYNCIO resolve directly to stdlib asyncio."""
    monkeypatch.setenv(LOOP_BACKEND_ENV, "asyncio")
    resolved_env = resolve_loop_backend()
    assert resolved_env.name == "asyncio"
    assert resolved_env.factory is loops_mod._new_stdlib_event_loop

    resolved_enum = resolve_loop_backend(LoopBackend.ASYNCIO)
    assert resolved_enum.name == "asyncio"
    assert resolved_enum.factory is loops_mod._new_stdlib_event_loop


def test_resolve_loop_backend_rejects_unknown_or_malformed_specs() -> None:
    """Unknown backend names and malformed module:factory specs raise ValueError."""
    with pytest.raises(ValueError, match="Unknown event loop backend"):
        resolve_loop_backend("nonexistent_backend")

    with pytest.raises(ValueError, match="expected 'module:factory'"):
        resolve_loop_backend(":new_event_loop")

    with pytest.raises(ValueError, match="expected 'module:factory'"):
        resolve_loop_backend("asyncio:")


def test_resolve_loop_backend_module_factory_and_missing_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """SQLSPEC_LOOP=module:factory loads custom factories lazily and falls back to asyncio if missing."""
    calls: list[str] = []

    def fake_factory() -> asyncio.AbstractEventLoop:
        calls.append("called")
        return asyncio.new_event_loop()

    fake_mod_name = "_sqlspec_test_loop_factory_mod"
    fake_mod = types.ModuleType(fake_mod_name)
    fake_mod.make_loop = fake_factory  # type: ignore[attr-defined]
    monkeypatch.setitem(sys.modules, fake_mod_name, fake_mod)
    module_loader.reset_dependency_cache(fake_mod_name)

    try:
        monkeypatch.setenv(LOOP_BACKEND_ENV, f"{fake_mod_name}:make_loop")
        resolved = resolve_loop_backend()
        assert resolved.name == f"{fake_mod_name}:make_loop"
        assert resolved.factory is fake_factory

        loop = create_event_loop()
        try:
            assert isinstance(loop, asyncio.AbstractEventLoop)
            assert calls == ["called"]
        finally:
            loop.close()

        monkeypatch.setenv(LOOP_BACKEND_ENV, "_sqlspec_missing_loop_mod:make_loop")
        fallback = resolve_loop_backend()
        assert fallback.name == "asyncio"
        assert fallback.factory is loops_mod._new_stdlib_event_loop
    finally:
        module_loader.reset_dependency_cache(fake_mod_name)


def test_register_and_unregister_custom_loop_backend() -> None:
    """Custom backends participate in auto discovery by priority and can be unregistered cleanly."""
    created_loops: list[asyncio.AbstractEventLoop] = []

    def custom_factory() -> asyncio.AbstractEventLoop:
        loop = asyncio.new_event_loop()
        created_loops.append(loop)
        return loop

    spec = LoopBackendSpec(name="CustomTest", factory=custom_factory, priority=1)
    register_loop_backend(spec)
    try:
        resolved_auto = resolve_loop_backend("auto")
        assert resolved_auto.name == "customtest"
        assert resolved_auto.factory is custom_factory

        resolved_named = resolve_loop_backend("CUSTOMTEST")
        assert resolved_named.name == "customtest"

        with pytest.raises(ValueError, match="already registered"):
            register_loop_backend(spec, replace=False)

        with pytest.raises(ValueError, match="reserved loop backend name"):
            register_loop_backend(LoopBackendSpec(name="auto", factory=custom_factory))

        loop = create_event_loop("customtest")
        try:
            assert loop in created_loops
        finally:
            loop.close()
    finally:
        removed = unregister_loop_backend("customtest")
        assert removed is not None
        assert removed.name == "customtest"
        assert unregister_loop_backend("customtest") is None


def test_auto_discovery_on_python_311_selects_uvloop_and_winloop(monkeypatch: pytest.MonkeyPatch) -> None:
    """Auto discovery honors min_python=(3, 11) for both posix/uvloop and win32/winloop."""
    uv_mod = types.ModuleType("uvloop")
    uv_mod.new_event_loop = asyncio.new_event_loop  # type: ignore[attr-defined]
    win_mod = types.ModuleType("winloop")
    win_mod.new_event_loop = asyncio.new_event_loop  # type: ignore[attr-defined]

    monkeypatch.setattr(loops_mod.sys, "version_info", (3, 11, 9, "final", 0))
    monkeypatch.setattr(loops_mod, "is_free_threaded", lambda: False)

    def fake_import_optional(name: str) -> Any:
        if name == "uvloop":
            return uv_mod
        if name == "winloop":
            return win_mod
        return None

    monkeypatch.setattr(loops_mod, "import_optional", fake_import_optional)

    monkeypatch.setattr(loops_mod.sys, "platform", "linux")
    monkeypatch.setattr(loops_mod.os, "name", "posix")
    assert resolve_loop_backend("auto").name == "uvloop"

    monkeypatch.setattr(loops_mod.sys, "platform", "win32")
    monkeypatch.setattr(loops_mod.os, "name", "nt")
    assert resolve_loop_backend("auto").name == "winloop"


def test_is_free_threaded_checks_sys_hook_and_sysconfig_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """is_free_threaded inspects sys._is_gil_enabled() first and falls back to Py_GIL_DISABLED."""
    monkeypatch.setattr(sys, "_is_gil_enabled", lambda: False, raising=False)
    assert is_free_threaded() is True

    monkeypatch.setattr(sys, "_is_gil_enabled", lambda: True, raising=False)
    assert is_free_threaded() is False

    monkeypatch.delattr(sys, "_is_gil_enabled", raising=False)
    monkeypatch.setattr(sysconfig, "get_config_var", lambda key: 1 if key == "Py_GIL_DISABLED" else 0)
    assert is_free_threaded() is True


def test_free_threaded_gil_quarantine_persists_and_falls_back_to_asyncio(monkeypatch: pytest.MonkeyPatch) -> None:
    """Importing a loop backend that re-enables the GIL quarantines it persistently and falls back to asyncio."""
    gil_state = {"enabled": False}
    import_attempts: list[str] = []

    monkeypatch.setattr(sys, "_is_gil_enabled", lambda: gil_state["enabled"], raising=False)
    monkeypatch.setattr(loops_mod.sys, "platform", "linux")
    monkeypatch.setattr(loops_mod.os, "name", "posix")

    fake_uvloop = types.ModuleType("uvloop")
    fake_uvloop.new_event_loop = asyncio.new_event_loop  # type: ignore[attr-defined]

    def fake_import_optional(name: str) -> Any:
        import_attempts.append(name)
        if name == "uvloop":
            gil_state["enabled"] = True
            return fake_uvloop
        return None

    monkeypatch.setattr(loops_mod, "import_optional", fake_import_optional)

    resolved = resolve_loop_backend("uvloop")
    assert resolved.name == "asyncio"
    assert "uvloop" in os.environ.get(QUARANTINED_LOOPS_ENV, "")
    assert import_attempts == ["uvloop"]

    gil_state["enabled"] = False
    resolved_again = resolve_loop_backend("uvloop")
    assert resolved_again.name == "asyncio"
    assert import_attempts == ["uvloop"]


def test_strict_free_threading_skips_unverified_backends_and_quarantines_runtime_flip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """SQLSPEC_STRICT_FREE_THREADING skips unverified backends pre-import and quarantines runtime GIL flips."""
    gil_state = {"enabled": False}
    import_attempts: list[str] = []

    monkeypatch.setattr(sys, "_is_gil_enabled", lambda: gil_state["enabled"], raising=False)
    monkeypatch.setenv(STRICT_FREE_THREADING_ENV, "1")
    monkeypatch.setattr(loops_mod.sys, "platform", "linux")
    monkeypatch.setattr(loops_mod.os, "name", "posix")

    def tracking_import_optional(name: str) -> Any:
        import_attempts.append(name)
        return None

    monkeypatch.setattr(loops_mod, "import_optional", tracking_import_optional)

    assert resolve_loop_backend("auto").name == "asyncio"
    assert import_attempts == []

    closed_bad_loops: list[bool] = []

    def lying_ft_factory() -> asyncio.AbstractEventLoop:
        gil_state["enabled"] = True
        loop = asyncio.new_event_loop()
        orig_close = loop.close

        def tracked_close() -> None:
            closed_bad_loops.append(True)
            orig_close()

        loop.close = tracked_close  # type: ignore[method-assign]
        return loop

    spec = LoopBackendSpec(name="lying_ft", factory=lying_ft_factory, supports_free_threading=True, priority=1)
    register_loop_backend(spec)
    try:
        loop = create_event_loop("lying_ft")
        try:
            assert isinstance(loop, asyncio.BaseEventLoop)
            assert closed_bad_loops == [True]
            assert "lying_ft" in os.environ.get(QUARANTINED_LOOPS_ENV, "")
        finally:
            loop.close()
    finally:
        unregister_loop_backend("lying_ft")


def test_create_runner_run_async_and_should_start_eagerly(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_runner and run_async execute coroutines on the selected backend and gate eager tasks on 3.12+."""

    async def compute(value: int) -> int:
        await asyncio.sleep(0)
        return value * 3

    with create_runner(backend="asyncio") as runner:
        assert runner.run(compute(7)) == 21

    assert run_async(compute(14), backend="asyncio") == 42

    @run_
    async def wrapped_compute(value: int) -> int:
        await asyncio.sleep(0)
        return value + 5

    assert wrapped_compute(10) == 15

    stdlib_loop = create_event_loop("asyncio")
    try:
        if sys.version_info >= (3, 12):
            assert should_start_eagerly(stdlib_loop) is True
            monkeypatch.setenv(EAGER_TASKS_ENV, "0")
            assert should_start_eagerly(stdlib_loop) is False
            monkeypatch.delenv(EAGER_TASKS_ENV, raising=False)
            monkeypatch.setattr(loops_mod.sys, "version_info", (3, 11, 8, "final", 0))
            assert should_start_eagerly(stdlib_loop) is False
    finally:
        stdlib_loop.close()

    coro = compute(1)
    with pytest.raises(ValueError, match="Unknown event loop backend"):
        run_async(coro, backend="invalid_backend_name")


def test_sync_loop_sharded_resource_isolation_cleanup_pid_and_gc(monkeypatch: pytest.MonkeyPatch) -> None:
    """SyncLoopShardedResource shards per loop, cleans up, resets on PID change, and evicts closed loops."""
    created: list[object] = []
    cleaned: list[object] = []

    def factory() -> object:
        obj = object()
        created.append(obj)
        return obj

    resource: SyncLoopShardedResource[object] = SyncLoopShardedResource(factory, cleanup=cleaned.append)

    loop_a = asyncio.new_event_loop()
    loop_b = asyncio.new_event_loop()
    try:
        item_a1 = resource.get(loop_a)
        item_a2 = resource.get(loop_a)
        item_b = resource.get(loop_b)

        assert item_a1 is item_a2
        assert item_a1 is not item_b
        assert resource.get_existing(loop_a) is item_a1
        assert len(resource) == 2

        removed = resource.discard(loop_a)
        assert removed is item_a1
        assert cleaned == [item_a1]
        assert resource.get_existing(loop_a) is None

        base_pid = os.getpid()
        monkeypatch.setattr(os, "getpid", lambda: base_pid + 999)
        assert len(resource) == 0
        assert cleaned == [item_a1]
        forked_item = resource.get(loop_b)
        assert forked_item is not item_b
        resource.close()
        assert cleaned == [item_a1, forked_item]
    finally:
        loop_a.close()
        loop_b.close()

    ephemeral_loop = asyncio.new_event_loop()
    resource.get(ephemeral_loop)
    assert len(resource) == 1
    ephemeral_loop.close()
    del ephemeral_loop
    gc.collect()
    assert len(resource) == 0


async def test_async_loop_sharded_resource_single_flight_per_loop_and_aclose(monkeypatch: pytest.MonkeyPatch) -> None:
    """AsyncLoopShardedResource initializes once per loop under concurrent callers and awaits aclose."""
    created_count = 0
    closed_items: list[object] = []

    async def factory() -> object:
        nonlocal created_count
        await asyncio.sleep(0.01)
        created_count += 1
        return {"id": created_count}

    async def aclose_item(item: object) -> None:
        await asyncio.sleep(0)
        closed_items.append(item)

    resource: AsyncLoopShardedResource[object] = AsyncLoopShardedResource(factory, aclose=aclose_item)

    results = await asyncio.gather(*(resource.get() for _ in range(6)))
    assert created_count == 1
    assert all(item is results[0] for item in results)
    assert resource.get_existing() is results[0]

    other_thread_item: list[object] = []

    def run_second_loop() -> None:
        async def fetch() -> object:
            return await resource.get()

        other_thread_item.append(run_async(fetch(), backend="asyncio"))

    thread = threading.Thread(target=run_second_loop)
    thread.start()
    thread.join(timeout=5.0)
    assert not thread.is_alive()
    assert len(other_thread_item) == 1
    assert other_thread_item[0] is not results[0]

    await resource.aclose()
    assert results[0] in closed_items
    assert len(resource) == 0

    recreated = await resource.get()
    base_pid = os.getpid()
    monkeypatch.setattr(os, "getpid", lambda: base_pid + 555)
    assert len(resource) == 0
    await resource.aclose()
    assert recreated not in closed_items


def test_capacity_limiter_shards_semaphores_per_event_loop_and_validates_tokens() -> None:
    """CapacityLimiter isolates semaphores across concurrent event loops and rejects invalid token counts."""
    with pytest.raises(ValueError, match="positive integer"):
        CapacityLimiter(0)
    with pytest.raises(ValueError, match="positive integer"):
        CapacityLimiter(True)

    limiter = CapacityLimiter(1)
    with pytest.raises(ValueError, match="positive integer"):
        limiter.total_tokens = False

    barrier = threading.Barrier(2)
    semaphores: list[asyncio.Semaphore] = []
    errors: list[BaseException] = []

    def run_in_loop() -> None:
        async def acquire_and_hold() -> None:
            async with limiter:
                semaphores.append(limiter._semaphore)
                await asyncio.to_thread(barrier.wait, 5.0)

        try:
            run_async(acquire_and_hold(), backend="asyncio")
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=run_in_loop) for _ in range(2)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join(timeout=10.0)

    assert not errors
    assert len(semaphores) == 2
    assert semaphores[0] is not semaphores[1]


async def test_capacity_limiter_cache_invalidation_and_lock_free_fast_path(monkeypatch: pytest.MonkeyPatch) -> None:
    """CapacityLimiter reuses its cached same-loop semaphore and invalidates on token and PID changes."""
    limiter = CapacityLimiter(2)
    initial = limiter._semaphore
    assert limiter._semaphore is initial

    if not (pool_mod.__file__ or "").endswith((".so", ".pyd")):

        class CountingLock:
            def __init__(self) -> None:
                self._inner = threading.Lock()
                self.acquires = 0

            def __enter__(self) -> bool:
                self.acquires += 1
                return self._inner.__enter__()

            def __exit__(self, *args: Any) -> None:
                self._inner.__exit__(*args)

        counting_lock = CountingLock()
        object.__setattr__(limiter, "_lock", counting_lock)
        async with limiter:
            pass
        await limiter.acquire()
        limiter.release()
        assert counting_lock.acquires == 0

    limiter.total_tokens = 4
    resized = limiter._semaphore
    assert resized is not initial
    assert limiter.total_tokens == 4

    base_pid = os.getpid()
    with monkeypatch.context() as mp:
        mp.setattr(os, "getpid", lambda: base_pid + 777)
        after_pid_patch = limiter._semaphore
        assert after_pid_patch is not resized

    restored = limiter._semaphore
    assert restored is not after_pid_patch

    pool_mod._fork_state.pid = base_pid + 888
    try:
        after_fork_state = limiter._semaphore
        assert after_fork_state is not restored
    finally:
        pool_mod._refresh_fork_pid()
    assert pool_mod._fork_state.pid == base_pid


def test_capacity_limiter_releases_closed_loop_and_supports_no_loop_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    """CapacityLimiter does not pin closed event loops and isolates its no-loop fallback per PID."""
    limiter = CapacityLimiter(2)
    loop = asyncio.new_event_loop()
    loop_ref = weakref.ref(loop)

    async def touch() -> None:
        async with limiter:
            pass

    loop.run_until_complete(touch())
    loop.close()
    del loop
    gc.collect()
    assert loop_ref() is None
    assert len(limiter._semaphores) == 0

    fallback = limiter._semaphore
    assert limiter._semaphore is fallback
    base_pid = os.getpid()
    monkeypatch.setattr(os, "getpid", lambda: base_pid + 321)
    assert limiter._semaphore is not fallback


async def test_async_translates_stop_iteration_in_worker_thread() -> None:
    """StopIteration raised inside an async_() worker thread becomes RuntimeError with __cause__."""
    empty_iter = iter(())
    async_next = async_(next)

    with pytest.raises(RuntimeError, match="StopIteration raised inside worker thread") as exc_info:
        await async_next(empty_iter)

    assert isinstance(exc_info.value.__cause__, StopIteration)


def test_portal_provider_propagates_startup_error_without_hanging(monkeypatch: pytest.MonkeyPatch) -> None:
    """PortalProvider.start() propagates loop creation errors immediately and recovers cleanly."""
    should_fail = True
    real_create_event_loop = portal_mod.create_event_loop

    def flaky_create_event_loop() -> asyncio.AbstractEventLoop:
        if should_fail:
            msg = "portal loop init failure"
            raise RuntimeError(msg)
        return real_create_event_loop()

    monkeypatch.setattr(portal_mod, "create_event_loop", flaky_create_event_loop)

    provider = PortalProvider()
    with pytest.raises(RuntimeError, match="portal loop init failure"):
        provider.start()

    assert not provider.is_running
    assert not provider.is_ready

    should_fail = False
    provider.start()
    try:
        assert provider.is_running
        assert provider.is_ready
        assert provider.call(lambda: asyncio.sleep(0, result="recovered")) == "recovered"
    finally:
        provider.stop()


@pytest.mark.parametrize(
    "bad_timeout", [True, False, 0, 0.0, -1, -0.5, float("nan"), float("inf"), float("-inf"), "invalid", None]
)
def test_portal_rejects_invalid_timeouts_with_value_error(bad_timeout: Any) -> None:
    """PortalProvider and Portal raise ValueError on bool, non-finite, non-positive, or non-numeric timeouts."""
    provider = PortalProvider()
    portal = Portal(provider)
    provider.start()

    async def noop() -> int:
        return 1

    try:
        with pytest.raises(ValueError, match="Portal timeout must be a positive finite number"):
            provider.call(noop, timeout=bad_timeout)

        with pytest.raises(ValueError, match="Portal timeout must be a positive finite number"):
            provider._call_with_args(noop, (), {}, timeout=bad_timeout)

        with pytest.raises(ValueError, match="Portal timeout must be a positive finite number"):
            portal.call(noop, timeout=bad_timeout)
    finally:
        provider.stop()


def test_portal_provider_fork_pid_change_resets_and_restarts(monkeypatch: pytest.MonkeyPatch) -> None:
    """PortalProvider detects PID changes after fork, reports not running, and restarts cleanly."""
    provider = PortalProvider()
    provider.start()
    parent_loop = provider.loop
    parent_thread = provider._loop_thread
    assert parent_thread is not None

    base_pid = os.getpid()
    try:
        monkeypatch.setattr(os, "getpid", lambda: base_pid + 42)
        assert not provider.is_running
        assert not provider.is_ready
        with pytest.raises(ImproperConfigurationError, match="Portal provider not started"):
            _ = provider.loop
        with pytest.raises(ImproperConfigurationError, match="Portal provider not running"):
            provider.call(lambda: asyncio.sleep(0, result=1))

        provider.stop()
        assert provider._loop is None
        assert parent_thread.is_alive()

        provider.start()
        assert provider.is_running
        assert provider.loop is not parent_loop
        assert provider.call(lambda: asyncio.sleep(0, result="child-ok")) == "child-ok"
        provider.stop()
    finally:
        monkeypatch.setattr(os, "getpid", lambda: base_pid)
        if not parent_loop.is_closed():
            parent_loop.call_soon_threadsafe(parent_loop.stop)
        parent_thread.join(timeout=5.0)
        if not parent_loop.is_closed():
            parent_loop.close()


def test_portal_provider_concurrent_submissions_and_stop_race() -> None:
    """Concurrent multi-threaded portal calls and stop() synchronize _pending_futures without races."""
    provider = PortalProvider()
    provider.start()
    worker_count = 16
    barrier = threading.Barrier(worker_count + 1)
    outcomes: list[str] = []
    outcomes_lock = threading.Lock()

    async def slow_or_fast(idx: int) -> int:
        await asyncio.sleep(0.01 if idx % 2 == 0 else 0.2)
        return idx

    def worker(idx: int) -> None:
        barrier.wait(timeout=5.0)
        try:
            result = provider.call(slow_or_fast, idx, timeout=2.0)
            outcome = f"ok:{result}"
        except ImproperConfigurationError:
            outcome = "stopped"
        with outcomes_lock:
            outcomes.append(outcome)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(worker_count)]
    for thread in threads:
        thread.start()
    barrier.wait(timeout=5.0)
    threading.Event().wait(0.02)
    provider.stop()
    for thread in threads:
        thread.join(timeout=10.0)
        assert not thread.is_alive()

    assert len(outcomes) == worker_count
    assert all(item.startswith("ok:") or item == "stopped" for item in outcomes)


def test_portal_provider_concurrent_start_failure_wakes_all_waiters(monkeypatch: pytest.MonkeyPatch) -> None:
    """Concurrent PortalProvider.start() callers all wake and observe startup failures without hanging."""
    should_fail = True
    real_create_event_loop = portal_mod.create_event_loop
    failed_events: list[threading.Event] = []
    provider = PortalProvider()

    def flaky_create_event_loop() -> asyncio.AbstractEventLoop:
        if should_fail:
            failed_events.append(provider._ready_event)
            threading.Event().wait(0.01)
            msg = "concurrent portal loop init failure"
            raise RuntimeError(msg)
        return real_create_event_loop()

    monkeypatch.setattr(portal_mod, "create_event_loop", flaky_create_event_loop)

    worker_count = 8
    for _ in range(4):
        barrier = threading.Barrier(worker_count)
        errors: list[BaseException] = []
        errors_lock = threading.Lock()

        def failing_starter(
            start_barrier: threading.Barrier = barrier,
            bucket: list[BaseException] = errors,
            lock: threading.Lock = errors_lock,
        ) -> None:
            start_barrier.wait(timeout=5.0)
            try:
                provider.start()
            except BaseException as exc:
                with lock:
                    bucket.append(exc)

        threads = [threading.Thread(target=failing_starter) for _ in range(worker_count)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5.0)
            assert not thread.is_alive()

        assert len(errors) == worker_count
        assert all(
            isinstance(exc, RuntimeError) and "concurrent portal loop init failure" in str(exc) for exc in errors
        )
        assert not provider.is_running
        assert not provider.is_ready

    assert failed_events
    assert all(event.is_set() for event in failed_events)
    assert all(event is not provider._ready_event for event in failed_events)

    should_fail = False
    recover_barrier = threading.Barrier(worker_count)
    recover_errors: list[BaseException] = []

    def recovering_starter() -> None:
        recover_barrier.wait(timeout=5.0)
        try:
            provider.start()
        except BaseException as exc:
            recover_errors.append(exc)

    threads = [threading.Thread(target=recovering_starter) for _ in range(worker_count)]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=5.0)
            assert not thread.is_alive()
        assert not recover_errors
        assert provider.is_running
        assert provider.is_ready
        assert provider.call(lambda: asyncio.sleep(0, result="recovered")) == "recovered"
    finally:
        provider.stop()


def test_portal_manager_concurrent_get_or_create_and_stop_never_returns_none() -> None:
    """Concurrent PortalManager.get_or_create_portal() and stop() never return None."""
    manager = PortalManager()
    manager.stop()
    reader_count = 6
    stopper_count = 2
    iterations = 30
    barrier = threading.Barrier(reader_count + stopper_count)
    observed: list[Any] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def reader() -> None:
        barrier.wait(timeout=5.0)
        try:
            for _ in range(iterations):
                portal = manager.get_or_create_portal()
                with lock:
                    observed.append(portal)
        except BaseException as exc:
            with lock:
                errors.append(exc)

    def stopper() -> None:
        barrier.wait(timeout=5.0)
        try:
            for _ in range(iterations):
                manager.stop()
                threading.Event().wait(0.001)
        except BaseException as exc:
            with lock:
                errors.append(exc)

    threads = [threading.Thread(target=reader) for _ in range(reader_count)] + [
        threading.Thread(target=stopper) for _ in range(stopper_count)
    ]
    try:
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join(timeout=15.0)
            assert not thread.is_alive()
    finally:
        manager.stop()

    assert not errors
    assert len(observed) == reader_count * iterations
    assert all(isinstance(portal, Portal) for portal in observed)


async def test_shield_cleanup_completes_under_cancellation_and_rearms_checkpoint() -> None:
    """shield_cleanup runs cleanup to completion on cancellation, preserves task id, and re-arms pending cancel."""
    cleanup_started = asyncio.Event()
    cleanup_finished = False
    observed_task_id: int | None = None
    expected_task_id: int | None = None
    ctx_var: contextvars.ContextVar[str | None] = contextvars.ContextVar("shield_ctx", default="initial")

    async def cleanup() -> str:
        nonlocal cleanup_finished, observed_task_id
        observed_task_id = current_task_id()
        cleanup_started.set()
        await asyncio.sleep(0.03)
        ctx_var.set("cleaned-up")
        cleanup_finished = True
        return "cleanup-ok"

    async def outer() -> None:
        nonlocal expected_task_id
        expected_task_id = current_task_id()
        ctx_var.set("active")
        result = await shield_cleanup(cleanup())
        assert result == "cleanup-ok"
        assert ctx_var.get() == "cleaned-up"
        await checkpoint()

    task = asyncio.create_task(outer())
    await cleanup_started.wait()
    task.cancel("stop-reason")

    with pytest.raises(asyncio.CancelledError, match="stop-reason"):
        await task

    assert cleanup_finished is True
    assert observed_task_id is not None
    assert observed_task_id == expected_task_id


async def test_shield_cleanup_handles_multi_arg_cancelled_error_without_type_error() -> None:
    """Multi-arg CancelledError thrown during shield_cleanup re-arms safely via args[0]."""
    cleanup_done = False

    async def cleanup() -> str:
        nonlocal cleanup_done
        await asyncio.sleep(0.02)
        cleanup_done = True
        return "finished"

    outer_result: list[str] = []
    rearmed_args: list[tuple[Any, ...]] = []

    async def runner() -> str:
        value = await shield_cleanup(cleanup())
        outer_result.append(value)
        return value

    task = asyncio.create_task(runner())
    await asyncio.sleep(0.005)
    task.cancel("first-arg")
    with pytest.raises(asyncio.CancelledError, match="first-arg"):
        await task
    assert cleanup_done is True
    assert outer_result == ["finished"]

    multi_cleanup_done = False

    async def multi_cleanup() -> str:
        nonlocal multi_cleanup_done
        await asyncio.sleep(0.01)
        multi_cleanup_done = True
        return "multi-ok"

    class _MultiArgCancelInjector:
        def __init__(self, coro: Any) -> None:
            self._coro = coro
            self._injected = False

        def __await__(self) -> Any:
            val: Any = None
            while True:
                try:
                    yielded = self._coro.send(val)
                except StopIteration as stop:
                    return stop.value
                if not self._injected:
                    self._injected = True
                    try:
                        yielded = self._coro.throw(asyncio.CancelledError("primary-msg", "secondary-arg", 99))
                    except StopIteration as stop:
                        return stop.value
                val = yield yielded

    async def outer_multi_arg() -> None:
        res = await _MultiArgCancelInjector(shield_cleanup(multi_cleanup()))
        outer_result.append(res)
        try:
            await checkpoint()
        except asyncio.CancelledError as exc:
            rearmed_args.append(exc.args)
            raise

    multi_task = asyncio.create_task(outer_multi_arg())
    with pytest.raises(asyncio.CancelledError, match="primary-msg"):
        await multi_task

    assert multi_cleanup_done is True
    assert "multi-ok" in outer_result
    assert rearmed_args == [("primary-msg",)]


async def test_shield_cleanup_preserves_asyncio_timeout_semantics_and_cleanup_timeout() -> None:
    """shield_cleanup preserves outer asyncio.timeout conversion and enforces its own timeout."""
    cleanup_started = asyncio.Event()
    cleanup_done = False

    async def cleanup() -> None:
        nonlocal cleanup_done
        cleanup_started.set()
        await asyncio.sleep(0.03)
        cleanup_done = True

    with pytest.raises(TimeoutError):
        async with asyncio.timeout(0.01):
            await shield_cleanup(cleanup())
            await checkpoint()

    assert cleanup_done is True

    child_cancelled = False

    async def hanging_cleanup() -> None:
        nonlocal child_cancelled
        try:
            await asyncio.sleep(10.0)
        except asyncio.CancelledError:
            child_cancelled = True
            raise

    with pytest.raises(TimeoutError, match="Shielded cleanup timed out"):
        await shield_cleanup(hanging_cleanup(), timeout=0.02)

    assert child_cancelled is True

    for bad_timeout in (True, False, -0.1, float("nan"), float("inf")):
        coro = asyncio.sleep(0)
        with pytest.raises(ValueError, match="Cleanup timeout must be a non-negative finite number"):
            await shield_cleanup(coro, timeout=bad_timeout)  # type: ignore[arg-type]


async def test_shield_cleanup_propagates_contextvar_resets_and_accepts_futures() -> None:
    """shield_cleanup propagates ContextVar sets/resets on errors too and supports non-coroutine awaitables."""
    loop = asyncio.get_running_loop()
    var: contextvars.ContextVar[str | None] = contextvars.ContextVar("cleanup_var", default=None)
    token = var.set("before")
    try:

        async def failing_cleanup() -> None:
            await asyncio.sleep(0)
            var.set(None)
            msg = "rollback failed"
            raise RuntimeError(msg)

        with pytest.raises(RuntimeError, match="rollback failed"):
            await shield_cleanup(failing_cleanup())

        assert var.get() is None

        fut: asyncio.Future[str] = loop.create_future()
        fut.set_result("future-val")
        assert await shield_cleanup(fut) == "future-val"
    finally:
        var.reset(token)


def test_asyncio_backend_bypasses_mutated_event_loop_policy() -> None:
    """Explicit asyncio backend returns a stdlib BaseEventLoop even if global policy is overridden."""

    class _CustomPolicy(asyncio.DefaultEventLoopPolicy):
        def new_event_loop(self) -> asyncio.AbstractEventLoop:
            msg = "mutated global event loop policy should not be called by stdlib asyncio backend"
            raise AssertionError(msg)

    original_policy = asyncio.get_event_loop_policy()
    asyncio.set_event_loop_policy(_CustomPolicy())
    try:
        loop = create_event_loop("asyncio")
        try:
            assert isinstance(loop, asyncio.BaseEventLoop)
            if sys.version_info >= (3, 12):
                assert should_start_eagerly(loop) is True
        finally:
            loop.close()
    finally:
        asyncio.set_event_loop_policy(original_policy)


@pytest.fixture(scope="module")
async def _ch08_module_async_loop() -> asyncio.AbstractEventLoop:
    """Module-scoped async fixture verifying shared runner loop with session fixtures."""
    return asyncio.get_running_loop()


@pytest.fixture(scope="session")
async def _ch08_session_async_loop() -> asyncio.AbstractEventLoop:
    """Session-scoped async fixture requested after a module-scoped async fixture."""
    return asyncio.get_running_loop()


async def test_module_async_fixture_sets_up_first(_ch08_module_async_loop: asyncio.AbstractEventLoop) -> None:
    """First test requests only the module-scoped async fixture."""
    assert asyncio.get_running_loop() is _ch08_module_async_loop


async def test_session_async_fixture_shares_loop_after_module_fixture(
    _ch08_module_async_loop: asyncio.AbstractEventLoop, _ch08_session_async_loop: asyncio.AbstractEventLoop
) -> None:
    """Subsequent test requesting a session async fixture shares the exact same event loop."""
    assert _ch08_session_async_loop is _ch08_module_async_loop
    assert asyncio.get_running_loop() is _ch08_session_async_loop
