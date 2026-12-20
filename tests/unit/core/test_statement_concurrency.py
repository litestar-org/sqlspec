# pyright: reportPrivateUsage=false
"""Threaded regression tests for shared SQL statement state."""

import concurrent.futures
import subprocess
import sys
import threading

from sqlspec.core.statement import SQL, get_default_config
from sqlspec.exceptions import SQLSpecError


def test_concurrent_compile_reset_vs_current_expression() -> None:
    raw = "SELECT id, name FROM users WHERE id = :id"
    sql = SQL(raw, {"id": 1})
    sql.compile()
    crashes: list[BaseException] = []
    iterations = 2000
    start = threading.Barrier(4)

    def writer() -> None:
        start.wait()
        for _ in range(iterations):
            try:
                sql.reset()
                sql._raw_sql = raw
                sql._named_parameters["id"] = 1
                sql.compile()
            except SQLSpecError:
                pass
            except Exception as exc:
                crashes.append(exc)

    def reader() -> None:
        start.wait()
        for _ in range(iterations):
            try:
                sql.limit(1)
                sql.returns_rows()
                _ = sql.operation_type
            except SQLSpecError:
                pass
            except Exception as exc:
                crashes.append(exc)

    threads = [threading.Thread(target=writer), threading.Thread(target=reader), threading.Thread(target=reader)]
    for thread in threads:
        thread.start()
    start.wait(timeout=5)
    for thread in threads:
        thread.join(timeout=30)

    live_threads = [thread for thread in threads if thread.is_alive()]
    assert live_threads == []
    assert not crashes, f"sentinel/state crash under concurrency: {crashes[:3]}"


def test_concurrent_get_default_config_publishes_single_frozen_singleton() -> None:
    """8-thread cold first-use of get_default_config returns one pre-frozen StatementConfig singleton."""
    script = """
import concurrent.futures
import threading
from sqlspec.core.statement import get_default_config

WORKERS = 8
barrier = threading.Barrier(WORKERS)


def worker() -> tuple[int, bool]:
    barrier.wait(timeout=10)
    cfg = get_default_config()
    return (id(cfg), bool(cfg._is_frozen))


with concurrent.futures.ThreadPoolExecutor(max_workers=WORKERS) as pool:
    results = [f.result(timeout=15) for f in [pool.submit(worker) for _ in range(WORKERS)]]

ids = {item[0] for item in results}
frozen_flags = [item[1] for item in results]
assert len(ids) == 1, f"Expected one singleton id, got {ids}"
assert all(frozen_flags), f"Observed unfrozen default config: {frozen_flags}"
print("ok")
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, timeout=30)
    assert result.returncode == 0, f"stderr:\n{result.stderr}\nstdout:\n{result.stdout}"
    assert "ok" in result.stdout


def test_concurrent_shared_default_config_compilation() -> None:
    """8 threads compiling independent SQL objects against the shared default config succeed cleanly."""
    workers = 8
    barrier = threading.Barrier(workers)

    def worker(worker_id: int) -> int:
        barrier.wait(timeout=10)
        cfg = get_default_config()
        assert cfg._is_frozen is True
        for idx in range(100):
            stmt = SQL(
                f"SELECT id, name FROM users WHERE id = :id AND worker = {worker_id}", {"id": idx}, statement_config=cfg
            )
            compiled_sql, params = stmt.compile()
            assert f"worker = {worker_id}" in compiled_sql
            assert params == (idx,)
        return 100

    with concurrent.futures.ThreadPoolExecutor(max_workers=workers) as pool:
        results = [future.result(timeout=30) for future in [pool.submit(worker, i) for i in range(workers)]]

    assert results == [100] * workers
