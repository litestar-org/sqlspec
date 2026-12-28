"""Event loop backend discovery, free-threading GIL quarantine, and runner helpers."""

import asyncio
import contextlib
import functools
import os
import sys
import sysconfig
from collections.abc import Callable, Coroutine
from dataclasses import dataclass
from enum import StrEnum
from typing import TYPE_CHECKING, Any, Final, TypeVar, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.utils.env import get_config_val
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_optional

if TYPE_CHECKING:
    import contextvars

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "EAGER_TASKS_ENV",
    "LOOP_BACKEND_CHOICES",
    "LOOP_BACKEND_ENV",
    "QUARANTINED_LOOPS_ENV",
    "STRICT_FREE_THREADING_ENV",
    "LoopBackend",
    "LoopBackendSpec",
    "create_event_loop",
    "create_runner",
    "is_free_threaded",
    "register_loop_backend",
    "resolve_loop_backend",
    "run_async",
    "should_start_eagerly",
    "unregister_loop_backend",
)

logger: Final = get_logger("sqlspec.utils.concurrency")

ReturnT = TypeVar("ReturnT")

LOOP_BACKEND_ENV: Final[str] = "SQLSPEC_LOOP"
QUARANTINED_LOOPS_ENV: Final[str] = "SQLSPEC_QUARANTINED_LOOPS"
STRICT_FREE_THREADING_ENV: Final[str] = "SQLSPEC_STRICT_FREE_THREADING"
EAGER_TASKS_ENV: Final[str] = "SQLSPEC_EAGER_TASKS"

_MIN_PYTHON_311: Final[tuple[int, int]] = (3, 11)
_DEFAULT_PRIORITY: Final[int] = 50
_ASYNCIO_PRIORITY: Final[int] = 100


class LoopBackend(StrEnum):
    """Supported event loop backend identifiers."""

    AUTO = "auto"
    UVLOOP = "uvloop"
    WINLOOP = "winloop"
    RLOOP = "rloop"
    ZUVLOOP = "zuvloop"
    ASYNCIO = "asyncio"


LOOP_BACKEND_CHOICES: Final[tuple[str, ...]] = tuple(member.value for member in LoopBackend)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
@dataclass(frozen=True, slots=True)
class LoopBackendSpec:
    """Declarative specification for an event loop backend.

    Args:
        name: Canonical lowercase backend identifier.
        module: Dotted module path imported lazily via :func:`import_optional`.
        factory_attr: Callable attribute name on ``module`` returning a new event loop.
        factory: Direct zero-argument event loop factory callable.
        platforms: Supported ``sys.platform`` or ``os.name`` entries. Empty means all platforms.
        min_python: Minimum supported ``(major, minor)`` Python version tuple.
        max_python: Optional maximum supported ``(major, minor)`` Python version tuple.
        supports_free_threading: Whether this backend is declared safe without the GIL.
        supports_eager_tasks: Whether Python 3.12+ eager task execution should be enabled.
        priority: Discovery precedence for ``auto`` mode; lower numbers are tried earlier.
    """

    name: str
    module: str | None = None
    factory_attr: str = "new_event_loop"
    factory: Callable[[], asyncio.AbstractEventLoop] | None = None
    platforms: tuple[str, ...] = ()
    min_python: tuple[int, int] = _MIN_PYTHON_311
    max_python: tuple[int, int] | None = None
    supports_free_threading: bool = False
    supports_eager_tasks: bool = False
    priority: int = _DEFAULT_PRIORITY

    def __post_init__(self) -> None:
        if not self.name or not self.name.strip():
            msg = "LoopBackendSpec.name must be a non-empty string"
            raise ValueError(msg)
        if self.factory is None and (self.module is None or not self.module.strip()):
            msg = f"LoopBackendSpec {self.name!r} must specify either 'module' or 'factory'"
            raise ValueError(msg)


def is_free_threaded() -> bool:
    """Return whether the interpreter is currently running with the GIL disabled.

    Uses ``sys._is_gil_enabled()`` when exposed by Python 3.13+ and falls back
    to the ``Py_GIL_DISABLED`` sysconfig build flag otherwise.

    Returns:
        ``True`` when running without the GIL, ``False`` otherwise.
    """
    is_gil_enabled = getattr(sys, "_is_gil_enabled", None)
    if callable(is_gil_enabled):
        return not bool(is_gil_enabled())
    return bool(sysconfig.get_config_var("Py_GIL_DISABLED") or sysconfig.get_config_var("Py_GIL_Disabled"))


def register_loop_backend(spec: LoopBackendSpec, *, replace: bool = True) -> None:
    """Register a custom event loop backend specification.

    Args:
        spec: Declarative backend specification to register.
        replace: When ``False``, raise ``ValueError`` if a custom backend with the
            same normalized name is already registered.

    Raises:
        ValueError: If ``spec.name`` is ``auto`` or already registered when ``replace=False``.
    """
    normalized = spec.name.strip().lower()
    if normalized == LoopBackend.AUTO.value:
        msg = "Cannot register reserved loop backend name 'auto'"
        raise ValueError(msg)
    normalized_spec = (
        spec
        if normalized == spec.name
        else LoopBackendSpec(
            name=normalized,
            module=spec.module,
            factory_attr=spec.factory_attr,
            factory=spec.factory,
            platforms=spec.platforms,
            min_python=spec.min_python,
            max_python=spec.max_python,
            supports_free_threading=spec.supports_free_threading,
            supports_eager_tasks=spec.supports_eager_tasks,
            priority=spec.priority,
        )
    )
    with _LOOP_LOCK:
        if not replace and normalized in _custom_backends:
            msg = f"Loop backend {normalized!r} is already registered"
            raise ValueError(msg)
        _custom_backends[normalized] = normalized_spec


def unregister_loop_backend(name: str) -> LoopBackendSpec | None:
    """Remove a previously registered custom event loop backend.

    Args:
        name: Backend name to unregister.

    Returns:
        The removed :class:`LoopBackendSpec`, or ``None`` if not registered.
    """
    normalized = name.strip().lower()
    with _LOOP_LOCK:
        return _custom_backends.pop(normalized, None)


def resolve_loop_backend(backend: "LoopBackend | str | None" = None) -> LoopBackendSpec:
    """Resolve an event loop backend specification with a ready factory callable.

    Reads ``SQLSPEC_LOOP`` when ``backend`` is ``None`` and defaults to ``auto``.
    Supports registered backend names, ``auto`` platform discovery, and explicit
    ``module:factory`` specs. Falls back cleanly to stdlib ``asyncio`` when an
    optional backend is unavailable, unsupported, or quarantined under free-threading.

    Args:
        backend: Optional backend enum, registered name, ``auto``, or ``module:factory`` spec.

    Returns:
        Resolved :class:`LoopBackendSpec` whose ``factory`` attribute is populated.

    Raises:
        ValueError: If ``backend`` is an unrecognized name or malformed ``module:factory`` spec.
    """
    raw_value = backend.value if isinstance(backend, LoopBackend) else backend
    if raw_value is None:
        raw_value = os.environ.get(LOOP_BACKEND_ENV, LoopBackend.AUTO.value)
    requested = raw_value.strip()
    if not requested:
        requested = LoopBackend.AUTO.value

    free_threaded = is_free_threaded()
    strict_ft = _is_strict_free_threading()
    quarantined = _get_quarantined_loops()

    if ":" in requested:
        return _resolve_module_factory_spec(
            requested, free_threaded=free_threaded, strict_ft=strict_ft, quarantined=quarantined
        )

    normalized = requested.lower()
    if normalized == LoopBackend.ASYNCIO.value:
        return _ASYNCIO_SPEC

    if normalized == LoopBackend.AUTO.value:
        for candidate in _ordered_candidate_specs():
            resolved = _try_resolve_spec(
                candidate, free_threaded=free_threaded, strict_ft=strict_ft, quarantined=quarantined
            )
            if resolved is not None:
                return resolved
        return _ASYNCIO_SPEC

    spec = _lookup_spec(normalized)
    if spec is None:
        valid_names = ", ".join(sorted({*LOOP_BACKEND_CHOICES, *_custom_backend_names()}))
        msg = f"Unknown event loop backend {requested!r}. Expected one of ({valid_names}) or 'module:factory'"
        raise ValueError(msg)

    resolved = _try_resolve_spec(spec, free_threaded=free_threaded, strict_ft=strict_ft, quarantined=quarantined)
    if resolved is not None:
        return resolved

    logger.debug("Requested event loop backend %r is unavailable; falling back to asyncio", normalized)
    return _ASYNCIO_SPEC


def should_start_eagerly(loop: "asyncio.AbstractEventLoop | None" = None) -> bool:
    """Return whether Python 3.12+ eager task execution should be enabled.

    Returns ``False`` on Python 3.11, when ``SQLSPEC_EAGER_TASKS`` is disabled,
    or when the target loop is a third-party loop implementation rather than
    stdlib :mod:`asyncio`.

    Args:
        loop: Optional event loop instance to inspect. When omitted, inspects
            the running loop or the currently resolved backend specification.

    Returns:
        ``True`` if eager task execution should be used, ``False`` otherwise.
    """
    if sys.version_info < (3, 12):
        return False
    if not get_config_val(EAGER_TASKS_ENV, True):
        return False
    if loop is None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return resolve_loop_backend().supports_eager_tasks
    return isinstance(loop, asyncio.BaseEventLoop) and type(loop).__module__.startswith("asyncio")


def create_event_loop(backend: "LoopBackend | str | None" = None) -> asyncio.AbstractEventLoop:
    """Construct a new event loop using the resolved backend.

    Args:
        backend: Optional backend enum, registered name, ``auto``, or ``module:factory`` spec.

    Returns:
        A newly constructed :class:`asyncio.AbstractEventLoop`.
    """
    spec = resolve_loop_backend(backend)
    return _build_event_loop(spec)


def create_runner(*, debug: "bool | None" = None, backend: "LoopBackend | str | None" = None) -> asyncio.Runner:
    """Create an :class:`asyncio.Runner` bound to the resolved event loop backend.

    Args:
        debug: Optional asyncio debug flag passed to :class:`asyncio.Runner`.
        backend: Optional backend enum, registered name, ``auto``, or ``module:factory`` spec.

    Returns:
        Configured :class:`asyncio.Runner` instance.
    """
    spec = resolve_loop_backend(backend)
    return asyncio.Runner(debug=debug, loop_factory=functools.partial(_build_event_loop, spec))


def run_async(
    coro: "Coroutine[Any, Any, ReturnT]", *, debug: "bool | None" = None, backend: "LoopBackend | str | None" = None
) -> ReturnT:
    """Run a coroutine to completion via :func:`create_runner`.

    Uses :class:`asyncio.Runner` rather than Python 3.12-only
    ``asyncio.run(..., loop_factory=...)`` to support Python 3.11+.

    Args:
        coro: Coroutine to execute.
        debug: Optional asyncio debug flag.
        backend: Optional backend enum, registered name, ``auto``, or ``module:factory`` spec.

    Returns:
        The coroutine return value.
    """
    try:
        runner = create_runner(debug=debug, backend=backend)
    except BaseException:
        coro.close()
        raise
    with runner:
        return runner.run(coro)


def _eager_task_factory(
    loop: asyncio.AbstractEventLoop,
    coro: Any,
    *,
    name: "str | None" = None,
    context: "contextvars.Context | None" = None,
) -> asyncio.Task[Any]:
    """Create an eager ``asyncio.Task`` on Python 3.12+ with 3.11 fallback."""
    if sys.version_info >= (3, 12):
        return asyncio.Task(coro, loop=loop, name=name, context=context, eager_start=True)
    return asyncio.Task(coro, loop=loop, name=name, context=context)


def _configure_loop(loop: asyncio.AbstractEventLoop, spec: LoopBackendSpec) -> asyncio.AbstractEventLoop:
    """Apply optional Python 3.12+ eager task factory configuration to ``loop``."""
    if sys.version_info >= (3, 12) and spec.supports_eager_tasks and should_start_eagerly(loop):
        loop.set_task_factory(_eager_task_factory)
    return loop


def _build_event_loop(spec: LoopBackendSpec) -> asyncio.AbstractEventLoop:
    """Instantiate a loop from ``spec``, enforcing GIL quarantine and asyncio fallback."""
    factory = spec.factory if spec.factory is not None else asyncio.new_event_loop
    was_free_threaded = is_free_threaded()
    try:
        loop = factory()
    except Exception as exc:
        if spec.name == LoopBackend.ASYNCIO.value:
            raise
        logger.warning("Event loop backend %r failed to create loop (%s); falling back to asyncio", spec.name, exc)
        return _configure_loop(asyncio.new_event_loop(), _ASYNCIO_SPEC)

    if was_free_threaded and not is_free_threaded() and spec.name != LoopBackend.ASYNCIO.value:
        _quarantine_loop(spec.name, "loop construction re-enabled the GIL", module_name=spec.module)
        with contextlib.suppress(Exception):
            loop.close()
        return _configure_loop(asyncio.new_event_loop(), _ASYNCIO_SPEC)

    return _configure_loop(loop, spec)


def _is_strict_free_threading() -> bool:
    """Return whether strict free-threading protection is enabled via environment."""
    return bool(get_config_val(STRICT_FREE_THREADING_ENV, False))


def _get_quarantined_loops() -> frozenset[str]:
    """Return the combined set of in-memory and environment-quarantined backends."""
    raw_env = os.environ.get(QUARANTINED_LOOPS_ENV, "")
    env_entries = {item.strip().lower() for item in raw_env.split(",") if item.strip()}
    with _LOOP_LOCK:
        if not _quarantined_loops:
            return frozenset(env_entries)
        return frozenset(env_entries | _quarantined_loops)


def _quarantine_loop(name: str, reason: str, *, module_name: "str | None" = None) -> None:
    """Persistently quarantine a loop backend that re-enabled the GIL."""
    normalized = name.strip().lower()
    names_to_add = {normalized}
    if module_name:
        names_to_add.add(module_name.strip().lower())
    with _LOOP_LOCK:
        _quarantined_loops.update(names_to_add)
        existing_raw = os.environ.get(QUARANTINED_LOOPS_ENV, "")
        merged = {item.strip().lower() for item in existing_raw.split(",") if item.strip()}
        merged.update(names_to_add)
        os.environ[QUARANTINED_LOOPS_ENV] = ",".join(sorted(merged))
    logger.warning("Quarantining event loop backend %r: %s", normalized, reason)


def _clear_quarantined_loops() -> None:
    """Clear in-memory quarantined loop state for test isolation."""
    with _LOOP_LOCK:
        _quarantined_loops.clear()


def _custom_backend_names() -> tuple[str, ...]:
    """Return a snapshot of registered custom backend names."""
    with _LOOP_LOCK:
        return tuple(_custom_backends)


def _lookup_spec(normalized_name: str) -> "LoopBackendSpec | None":
    """Return custom registration if present, else built-in backend spec."""
    with _LOOP_LOCK:
        custom = _custom_backends.get(normalized_name)
    if custom is not None:
        return custom
    return _BUILTIN_SPEC_MAP.get(normalized_name)


def _ordered_candidate_specs() -> tuple[LoopBackendSpec, ...]:
    """Return merged built-in and custom specs sorted by discovery priority."""
    with _LOOP_LOCK:
        merged: dict[str, LoopBackendSpec] = dict(_BUILTIN_SPEC_MAP)
        merged.update(_custom_backends)
    ordered = sorted(merged.values(), key=lambda spec: (spec.priority, spec.name))
    return tuple(ordered)


def _matches_platform(platforms: tuple[str, ...]) -> bool:
    """Return whether ``platforms`` accepts the current operating system."""
    if not platforms:
        return True
    return sys.platform in platforms or os.name in platforms


def _matches_python_version(min_python: tuple[int, int], max_python: "tuple[int, int] | None") -> bool:
    """Return whether the running Python version falls within ``[min_python, max_python]``."""
    current = (sys.version_info[0], sys.version_info[1])
    if current < min_python:
        return False
    return max_python is None or current <= max_python


def _try_resolve_spec(
    spec: LoopBackendSpec, *, free_threaded: bool, strict_ft: bool, quarantined: frozenset[str]
) -> "LoopBackendSpec | None":
    """Attempt to resolve ``spec`` into a runnable spec with a bound factory."""
    if spec.name == LoopBackend.ASYNCIO.value:
        return _ASYNCIO_SPEC

    if not _matches_platform(spec.platforms):
        return None
    if not _matches_python_version(spec.min_python, spec.max_python):
        return None

    normalized_name = spec.name.lower()
    normalized_module = spec.module.lower() if spec.module is not None else None
    if normalized_name in quarantined or (normalized_module is not None and normalized_module in quarantined):
        return None

    if free_threaded and strict_ft and not spec.supports_free_threading:
        return None

    if spec.factory is not None:
        return spec

    if spec.module is None:
        return None

    was_free_threaded = is_free_threaded()
    module = import_optional(spec.module)
    if was_free_threaded and not is_free_threaded():
        _quarantine_loop(spec.name, f"importing {spec.module!r} re-enabled the GIL", module_name=spec.module)
        return None

    if module is None:
        return None

    factory = getattr(module, spec.factory_attr, None)
    if not callable(factory):
        logger.warning("Event loop backend %r attribute %r is missing or not callable", spec.name, spec.factory_attr)
        return None

    return LoopBackendSpec(
        name=spec.name,
        module=spec.module,
        factory_attr=spec.factory_attr,
        factory=cast("Callable[[], asyncio.AbstractEventLoop]", factory),
        platforms=spec.platforms,
        min_python=spec.min_python,
        max_python=spec.max_python,
        supports_free_threading=spec.supports_free_threading,
        supports_eager_tasks=spec.supports_eager_tasks,
        priority=spec.priority,
    )


def _resolve_module_factory_spec(
    requested: str, *, free_threaded: bool, strict_ft: bool, quarantined: frozenset[str]
) -> LoopBackendSpec:
    """Resolve an explicit ``module:factory`` specification string."""
    module_name, factory_attr = requested.split(":", 1)
    module_name = module_name.strip()
    factory_attr = factory_attr.strip()
    if not module_name or not factory_attr:
        msg = f"Invalid event loop specification {requested!r}; expected 'module:factory'"
        raise ValueError(msg)

    dynamic_spec = LoopBackendSpec(
        name=requested,
        module=module_name,
        factory_attr=factory_attr,
        platforms=(),
        min_python=_MIN_PYTHON_311,
        supports_free_threading=True,
        supports_eager_tasks=False,
        priority=0,
    )
    resolved = _try_resolve_spec(
        dynamic_spec, free_threaded=free_threaded, strict_ft=strict_ft, quarantined=quarantined
    )
    if resolved is not None:
        return resolved

    logger.warning("Event loop specification %r could not be loaded; falling back to asyncio", requested)
    return _ASYNCIO_SPEC


def _new_stdlib_event_loop() -> asyncio.AbstractEventLoop:
    """Create a stdlib asyncio event loop directly, bypassing mutated global policies."""
    if sys.platform == "win32":
        proactor_cls = getattr(asyncio, "ProactorEventLoop", None)
        if proactor_cls is not None:
            return cast("asyncio.AbstractEventLoop", proactor_cls())
    return asyncio.SelectorEventLoop()


_ASYNCIO_SPEC: Final[LoopBackendSpec] = LoopBackendSpec(
    name=LoopBackend.ASYNCIO.value,
    module="asyncio",
    factory_attr="new_event_loop",
    factory=_new_stdlib_event_loop,
    platforms=(),
    min_python=_MIN_PYTHON_311,
    supports_free_threading=True,
    supports_eager_tasks=True,
    priority=_ASYNCIO_PRIORITY,
)

_BUILTIN_SPECS: Final[tuple[LoopBackendSpec, ...]] = (
    LoopBackendSpec(
        name=LoopBackend.WINLOOP.value,
        module="winloop",
        factory_attr="new_event_loop",
        platforms=("win32",),
        min_python=_MIN_PYTHON_311,
        supports_free_threading=False,
        supports_eager_tasks=False,
        priority=10,
    ),
    LoopBackendSpec(
        name=LoopBackend.UVLOOP.value,
        module="uvloop",
        factory_attr="new_event_loop",
        platforms=("posix",),
        min_python=_MIN_PYTHON_311,
        supports_free_threading=False,
        supports_eager_tasks=False,
        priority=10,
    ),
    LoopBackendSpec(
        name=LoopBackend.ZUVLOOP.value,
        module="zuvloop",
        factory_attr="new_event_loop",
        platforms=("posix", "win32"),
        min_python=_MIN_PYTHON_311,
        supports_free_threading=False,
        supports_eager_tasks=False,
        priority=20,
    ),
    LoopBackendSpec(
        name=LoopBackend.RLOOP.value,
        module="rloop",
        factory_attr="new_event_loop",
        platforms=("posix", "win32"),
        min_python=_MIN_PYTHON_311,
        supports_free_threading=False,
        supports_eager_tasks=False,
        priority=30,
    ),
    _ASYNCIO_SPEC,
)

_BUILTIN_SPEC_MAP: Final[dict[str, LoopBackendSpec]] = {spec.name: spec for spec in _BUILTIN_SPECS}
_LOOP_LOCK: Final = _Lock()
_custom_backends: dict[str, LoopBackendSpec] = {}
_quarantined_loops: set[str] = set()
