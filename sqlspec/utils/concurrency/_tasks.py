"""Focused native asyncio cleanup shielding and cancellation checkpoint helpers."""

import asyncio
import contextvars
import inspect
import math
from typing import TYPE_CHECKING, Any, Final, TypeVar

from sqlspec.exceptions import with_cause

if TYPE_CHECKING:
    from collections.abc import Awaitable, Coroutine

__all__ = ("checkpoint", "current_task_id", "shield_cleanup")

ReturnT = TypeVar("ReturnT")

_MISSING: Final = object()
_TASK_ID_VAR: Final[contextvars.ContextVar[int | None]] = contextvars.ContextVar(
    "sqlspec_current_task_id", default=None
)


def current_task_id() -> "int | None":
    """Return a stable logical identifier for the current asyncio task.

    Preserves the enclosing caller's task identifier across shielded child tasks
    spawned by :func:`shield_cleanup`.

    Returns:
        Integer identifier for the active task, or ``None`` when no task is active.
    """
    override = _TASK_ID_VAR.get()
    if override is not None:
        return override
    task = asyncio.current_task()
    return id(task) if task is not None else None


async def checkpoint() -> None:
    """Yield control to the event loop and surface any pending task cancellation."""
    await asyncio.sleep(0)


async def shield_cleanup(awaitable: "Awaitable[ReturnT]", *, timeout: "float | None" = None) -> ReturnT:
    """Run ``awaitable`` to completion even when the enclosing task is cancelled.

    Executes ``awaitable`` in a child task bound to a copied snapshot of the
    caller's context (via Python 3.11+ ``loop.create_task(..., context=child_ctx)``),
    preserves :func:`current_task_id`, honors an optional ``timeout``, and
    re-arms any external cancellation captured while shielded using at most the
    first ``CancelledError`` argument so multi-arg ``CancelledError`` instances
    never raise ``TypeError`` on ``Task.cancel(msg=None)``.

    When external cancellation arrives while shielded, ``shield_cleanup()``
    returns normally after re-arming pending cancellation on the current task
    so multi-resource cleanup blocks (such as ``except BaseException:``
    teardown sequences) complete. Callers invoking ``shield_cleanup()``
    directly inside ``asyncio.timeout()`` with no trailing ``await`` should
    either run ``shield_cleanup()`` inside ``try/finally`` or follow it with
    ``await checkpoint()`` so ``asyncio.Timeout.__aexit__`` observes
    ``CancelledError`` and translates it to ``TimeoutError``.

    ``ContextVar.set(...)`` mutations performed inside ``shield_cleanup()``
    propagate back to the caller's context upon completion, whereas
    cross-context ``ContextVar.reset(caller_token)`` raises ``ValueError``
    because ``shield_cleanup()`` runs in a copied child context.

    Args:
        awaitable: Async cleanup operation to shield from cancellation.
        timeout: Optional timeout in seconds for the cleanup operation.

    Returns:
        The value returned by ``awaitable``.

    Raises:
        TimeoutError: If ``timeout`` expires before ``awaitable`` finishes.
        ValueError: If ``timeout`` is a ``bool``, non-numeric, non-finite, or negative.
    """
    try:
        validated_timeout = _validate_cleanup_timeout(timeout)
    except BaseException:
        if inspect.iscoroutine(awaitable):
            awaitable.close()
        raise

    loop = asyncio.get_running_loop()
    current = asyncio.current_task(loop)
    caller_task_id = current_task_id()

    child_ctx = contextvars.copy_context()
    before_snapshot: dict[contextvars.ContextVar[Any], Any] = dict(child_ctx.items())
    if caller_task_id is not None:
        child_ctx.run(_TASK_ID_VAR.set, caller_task_id)

    coro: Coroutine[Any, Any, ReturnT] = awaitable if inspect.iscoroutine(awaitable) else _await_to_coro(awaitable)
    child_task: asyncio.Task[ReturnT] = loop.create_task(coro, context=child_ctx)

    deadline: float | None = loop.time() + validated_timeout if validated_timeout is not None else None
    cancelled_exc: asyncio.CancelledError | None = None
    timed_out = False

    try:
        while not child_task.done():
            try:
                if deadline is None:
                    await asyncio.shield(child_task)
                else:
                    remaining = deadline - loop.time()
                    if remaining <= 0.0:
                        timed_out = True
                        break
                    done, _ = await asyncio.wait({child_task}, timeout=remaining)
                    if not done:
                        timed_out = True
                        break
            except asyncio.CancelledError as exc:
                if child_task.done() and child_task.cancelled():
                    break
                if cancelled_exc is None:
                    cancelled_exc = exc

        if timed_out and not child_task.done():
            child_task.cancel()
            while not child_task.done():
                try:
                    await asyncio.shield(child_task)
                except asyncio.CancelledError as exc:
                    if child_task.done():
                        break
                    if cancelled_exc is None:
                        cancelled_exc = exc
                except BaseException:
                    break
    finally:
        _propagate_context_updates(before_snapshot, child_ctx)
        if cancelled_exc is not None and current is not None:
            if current.cancelling() > 0:
                current.uncancel()
            current.cancel(cancelled_exc.args[0] if cancelled_exc.args else None)

    if timed_out:
        if child_task.done() and not child_task.cancelled():
            child_task.exception()
        msg = f"Shielded cleanup timed out after {validated_timeout} seconds"
        raise TimeoutError(msg)

    return child_task.result()


async def _await_to_coro(awaitable: "Awaitable[ReturnT]") -> ReturnT:
    """Adapt an arbitrary awaitable into a coroutine for ``loop.create_task``."""
    return await awaitable


def _validate_cleanup_timeout(timeout: object) -> "float | None":
    """Validate an optional non-negative finite timeout in seconds."""
    if timeout is None:
        return None
    if type(timeout) is bool:
        msg = "Cleanup timeout must be a non-negative finite number, not bool"
        raise ValueError(msg)
    if isinstance(timeout, (int, float)):
        parsed = float(timeout)
    else:
        try:
            parsed = float(timeout)  # type: ignore[arg-type]
        except (TypeError, ValueError) as exc:
            msg = f"Cleanup timeout must be a non-negative finite number, got {timeout!r}"
            raise with_cause(ValueError(msg), exc) from exc
    if not math.isfinite(parsed) or parsed < 0.0:
        msg = f"Cleanup timeout must be a non-negative finite number, got {timeout!r}"
        raise ValueError(msg)
    return parsed


def _propagate_context_updates(
    before: "dict[contextvars.ContextVar[Any], Any]", child_ctx: contextvars.Context
) -> None:
    """Apply context variable mutations performed in ``child_ctx`` back to the caller context."""
    for var, new_value in child_ctx.items():
        if var is _TASK_ID_VAR:
            continue
        old_value = before.get(var, _MISSING)
        if old_value is _MISSING or old_value is not new_value:
            var.set(new_value)
