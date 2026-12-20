"""Behavioral selection and passive health recovery contracts."""

import threading
import time
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast

import pytest

import sqlspec.core.routing as routing_module
from sqlspec.core.routing import (
    RandomSelector,
    ReplicaHealthBreaker,
    ReplicaSpec,
    RoundRobinSelector,
    SelectionStrategy,
    build_selector,
)
from sqlspec.exceptions import ImproperConfigurationError


def test_smooth_weighting_and_unique_failover_order() -> None:
    selector = RoundRobinSelector([ReplicaSpec("a", weight=4), ReplicaSpec("b", weight=2)])
    orders = [selector.select_order() for _ in range(60)]
    assert Counter(order[0] for order in orders) == {0: 40, 1: 20}
    assert all(sorted(order) == [0, 1] for order in orders)
    large = RoundRobinSelector([ReplicaSpec("a", weight=10**12), ReplicaSpec("b")])
    assert sorted(large.select_order()) == [0, 1]


def test_random_weighted_order_without_replacement() -> None:
    selector = RandomSelector([ReplicaSpec("a", weight=3), ReplicaSpec("b")], seed=42)
    orders = [selector.select_order() for _ in range(400)]
    assert 260 <= sum(order[0] == 0 for order in orders) <= 340
    assert all(sorted(order) == [0, 1] for order in orders)


def test_half_open_probe_is_single_flight_and_order_does_not_reserve() -> None:
    now = [100.0]
    breaker = ReplicaHealthBreaker(2, failure_threshold=2, recovery_seconds=5, clock=lambda: now[0])
    for index in range(2):
        breaker.record_failure(index)
        breaker.record_failure(index)
    selector = RoundRobinSelector([ReplicaSpec("a"), ReplicaSpec("b")])
    assert selector.select_order(breaker) == []
    now[0] = 105
    assert sorted(selector.select_order(breaker)) == [0, 1]
    with ThreadPoolExecutor(max_workers=8) as executor:
        claims = list(executor.map(breaker.try_acquire_probe, [0] * 8))
    assert claims.count(True) == 1
    assert breaker.try_acquire_probe(1)
    breaker.release_probe(1)
    assert breaker.try_acquire_probe(1)
    breaker.record_failure(0)
    assert not breaker.is_available(0)
    now[0] = 110
    assert breaker.try_acquire_probe(0)
    breaker.record_success(0)
    assert breaker.try_acquire_probe(0)
    assert breaker.try_acquire_probe(0)
    breaker.reset()
    assert sorted(selector.select_order(breaker)) == [0, 1]


@pytest.mark.parametrize("strategy", ["round_robin", "random"])
def test_selection_filters_stale_and_unhealthy_replicas(strategy: SelectionStrategy) -> None:
    selector = build_selector(
        strategy,
        [ReplicaSpec("a", max_staleness_seconds=1), ReplicaSpec("b", max_staleness_seconds=5), ReplicaSpec("c")],
    )
    breaker = ReplicaHealthBreaker(3, failure_threshold=1)
    assert selector.select_order(breaker, max_staleness_seconds=2) == [0]
    assert sorted(selector.select_order(breaker, max_staleness_seconds=None)) == [0, 1, 2]
    breaker.record_failure(0)
    assert selector.select_order(breaker, max_staleness_seconds=2) == []
    assert sorted(selector.select_order(breaker, max_staleness_seconds=6)) == [1]


@pytest.mark.parametrize("strategy", ["round_robin", "random"])
def test_selection_allows_unbounded_homogeneous_group_with_staleness_request(strategy: SelectionStrategy) -> None:
    selector = build_selector(strategy, [ReplicaSpec("a"), ReplicaSpec("b")])
    breaker = ReplicaHealthBreaker(2, failure_threshold=1)
    assert sorted(selector.select_order(breaker, max_staleness_seconds=2)) == [0, 1]
    breaker.record_failure(0)
    assert selector.select_order(breaker, max_staleness_seconds=2) == [1]


@pytest.mark.parametrize("weight", [0, -1, True, 1.5])
def test_invalid_weights_are_rejected(weight: int) -> None:
    with pytest.raises(ImproperConfigurationError):
        ReplicaSpec("a", weight=weight)


@pytest.mark.parametrize("constructor", [RoundRobinSelector, RandomSelector])
def test_empty_selector_is_rejected(constructor: type[RoundRobinSelector] | type[RandomSelector]) -> None:
    with pytest.raises(ImproperConfigurationError):
        constructor([])


@pytest.mark.parametrize(("replica_count", "failure_threshold", "recovery_seconds"), [(0, 1, 1), (1, 0, 1), (1, 1, 0)])
def test_invalid_health_configuration(replica_count: int, failure_threshold: int, recovery_seconds: float) -> None:
    with pytest.raises(ImproperConfigurationError):
        ReplicaHealthBreaker(replica_count, failure_threshold=failure_threshold, recovery_seconds=recovery_seconds)


def test_unknown_selector_is_rejected() -> None:
    with pytest.raises(ImproperConfigurationError):
        build_selector(cast(Any, "unknown"), [ReplicaSpec("a")])


def test_root_routing_exports() -> None:
    import sqlspec
    from sqlspec.exceptions import ReadOnlyTransactionError
    from sqlspec.utils.routing import RoutingContext, RoutingScope

    assert sqlspec.ReadOnlyTransactionError is ReadOnlyTransactionError
    assert sqlspec.RoutingContext is RoutingContext
    assert sqlspec.RoutingScope is RoutingScope
    assert sqlspec.ReplicaSpec is ReplicaSpec


def test_routing_locks_and_monotonic_clock_contract() -> None:
    """Routing primitives use _Lock without importing _now and keep time.monotonic as default clock."""
    assert not hasattr(routing_module, "_now")

    specs = [ReplicaSpec("a"), ReplicaSpec("b")]
    breaker = ReplicaHealthBreaker(2)
    rr = RoundRobinSelector(specs)
    rnd = RandomSelector(specs, seed=7)
    expected_lock_type = type(routing_module._Lock())  # pyright: ignore[reportPrivateUsage]

    assert breaker._clock is time.monotonic  # pyright: ignore[reportPrivateUsage]
    for component in (breaker, rr, rnd):
        lock = component._lock  # pyright: ignore[reportPrivateUsage]
        assert isinstance(lock, expected_lock_type)
        assert lock.acquire(blocking=False) is True
        try:
            assert lock.acquire(blocking=False) is False
        finally:
            lock.release()


@pytest.mark.parametrize("strategy", ["round_robin", "random"])
def test_selectors_and_breaker_concurrent_thread_stress(strategy: SelectionStrategy) -> None:
    """Selectors and ReplicaHealthBreaker stay consistent under concurrent multi-threaded access."""
    specs = [ReplicaSpec("a", weight=3), ReplicaSpec("b", weight=2), ReplicaSpec("c", weight=1)]
    selector = build_selector(strategy, specs)
    breaker = ReplicaHealthBreaker(3, failure_threshold=2, recovery_seconds=0.001)
    barrier = threading.Barrier(6)
    errors: list[BaseException] = []
    first_choices: list[int] = []
    choices_lock = threading.Lock()

    def selector_worker() -> None:
        local_choices: list[int] = []
        try:
            barrier.wait()
            for _ in range(150):
                order = selector.select_order(breaker)
                assert len(order) == len(set(order))
                assert all(0 <= index < len(specs) for index in order)
                if order:
                    local_choices.append(order[0])
        except BaseException as exc:
            errors.append(exc)
        with choices_lock:
            first_choices.extend(local_choices)

    def breaker_worker(worker_id: int) -> None:
        try:
            barrier.wait()
            for step in range(150):
                index = (step + worker_id) % len(specs)
                if breaker.try_acquire_probe(index):
                    if step % 3 == 0:
                        breaker.record_failure(index)
                    elif step % 3 == 1:
                        breaker.record_success(index)
                    else:
                        breaker.release_probe(index)
                breaker.is_available(index)
        except BaseException as exc:
            errors.append(exc)

    threads = [
        threading.Thread(target=selector_worker),
        threading.Thread(target=selector_worker),
        threading.Thread(target=selector_worker),
        threading.Thread(target=selector_worker),
        threading.Thread(target=breaker_worker, args=(0,)),
        threading.Thread(target=breaker_worker, args=(1,)),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert not errors

    clean_selector = build_selector(strategy, specs)
    clean_barrier = threading.Barrier(4)
    clean_orders: list[list[int]] = []

    def clean_worker() -> None:
        local_orders: list[list[int]] = []
        try:
            clean_barrier.wait()
            for _ in range(150):
                order = clean_selector.select_order()
                assert sorted(order) == [0, 1, 2]
                local_orders.append(order)
        except BaseException as exc:
            errors.append(exc)
        with choices_lock:
            clean_orders.extend(local_orders)

    clean_threads = [threading.Thread(target=clean_worker) for _ in range(4)]
    for thread in clean_threads:
        thread.start()
    for thread in clean_threads:
        thread.join()

    assert not errors
    assert len(clean_orders) == 600
    if strategy == "round_robin":
        assert Counter(order[0] for order in clean_orders) == {0: 300, 1: 200, 2: 100}


def test_random_selector_deterministic_seed_and_large_seed() -> None:
    """Equal seeds produce identical orders and seeds outside int64 bounds are accepted."""
    specs = [ReplicaSpec("a", weight=5), ReplicaSpec("b", weight=2), ReplicaSpec("c", weight=1)]
    first = RandomSelector(specs, seed=12345)
    second = RandomSelector(specs, seed=12345)
    assert [first.select_order() for _ in range(30)] == [second.select_order() for _ in range(30)]

    large_seed = (1 << 80) + 7
    large_first = RandomSelector(specs, seed=large_seed)
    large_second = RandomSelector(specs, seed=large_seed)
    orders = [large_first.select_order() for _ in range(20)]
    assert orders == [large_second.select_order() for _ in range(20)]
    assert all(sorted(order) == [0, 1, 2] for order in orders)


def test_routing_lock_works_with_threading_condition() -> None:
    """Routing _Lock instances interoperate with threading.Condition wait/notify."""
    condition = threading.Condition(cast("Any", routing_module._Lock()))
    ready = False

    def notifier() -> None:
        nonlocal ready
        with condition:
            ready = True
            condition.notify()

    worker = threading.Thread(target=notifier)
    with condition:
        worker.start()
        assert condition.wait_for(lambda: ready, timeout=5.0) is True
    worker.join(timeout=5.0)
    assert not worker.is_alive()


def test_routing_pure_python_fallback_without_librt() -> None:
    """Routing locks and RandomSelector fall back cleanly to stdlib when librt is absent."""
    import subprocess
    import sys
    from importlib.machinery import EXTENSION_SUFFIXES

    if (routing_module.__file__ or "").endswith(tuple(EXTENSION_SUFFIXES)):
        pytest.skip("Fallback import path only applies to interpreted modules")

    script = (
        "import random, sys, threading; "
        "sys.modules['librt'] = None; "
        "sys.modules['librt.threading'] = None; "
        "sys.modules['librt.random'] = None; "
        "import sqlspec.core.routing as routing_mod; "
        "assert routing_mod._Lock is threading.Lock; "
        "assert routing_mod._Random is random.Random; "
        "specs = [routing_mod.ReplicaSpec('a', weight=3), routing_mod.ReplicaSpec('b')]; "
        "sel_a = routing_mod.RandomSelector(specs, seed=99); "
        "sel_b = routing_mod.RandomSelector(specs, seed=99); "
        "assert [sel_a.select_order() for _ in range(20)] == [sel_b.select_order() for _ in range(20)]"
    )
    subprocess.run([sys.executable, "-c", script], check=True)


def test_multi_replica_random_selector_weights_and_single_eligible_short_circuit() -> None:
    """RandomSelector respects weights across 3+ replicas and RoundRobinSelector short-circuits 1 eligible replica."""
    specs = [ReplicaSpec("a", weight=6), ReplicaSpec("b", weight=3), ReplicaSpec("c", weight=1)]
    selector = RandomSelector(specs, seed=77)
    orders = [selector.select_order() for _ in range(1000)]
    assert all(sorted(order) == [0, 1, 2] for order in orders)
    first_counts = Counter(order[0] for order in orders)
    assert first_counts[0] > first_counts[1] > first_counts[2]
    assert 520 <= first_counts[0] <= 680

    rr = RoundRobinSelector([ReplicaSpec("only", weight=5)])
    assert rr.select_order() == [0]
    assert rr._current_weights == [0]  # pyright: ignore[reportPrivateUsage]
