"""Utilities for async/sync interoperability in SQLSpec.

Compatibility shim re-exporting :mod:`sqlspec.utils.concurrency._pool`.
"""

from sqlspec.utils.concurrency import _pool
from sqlspec.utils.concurrency._pool import (
    ASYNC_THREAD_LIMIT_ENV,
    DEFAULT_ASYNC_THREAD_LIMIT,
    NO_VALUE,
    CapacityLimiter,
    NoValue,
    async_,
    await_,
    enable_default_async_thread_pool,
    ensure_async_,
    exit_async_context,
    get_default_async_executor,
    get_next,
    run_,
    set_default_async_executor,
    shutdown_default_async_executor,
    with_ensure_async_,
)

_AsyncWrapper = _pool._AsyncWrapper
_AwaitWrapper = _pool._AwaitWrapper
_RunWrapper = _pool._RunWrapper

__all__ = (
    "ASYNC_THREAD_LIMIT_ENV",
    "DEFAULT_ASYNC_THREAD_LIMIT",
    "NO_VALUE",
    "CapacityLimiter",
    "NoValue",
    "async_",
    "await_",
    "enable_default_async_thread_pool",
    "ensure_async_",
    "exit_async_context",
    "get_default_async_executor",
    "get_next",
    "run_",
    "set_default_async_executor",
    "shutdown_default_async_executor",
    "with_ensure_async_",
)
