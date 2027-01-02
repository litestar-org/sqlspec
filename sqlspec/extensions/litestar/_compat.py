"""Litestar 2.25+ and Litestar 3 feature detection and compatibility helpers.

All version checks run once at import time via ``getattr`` or ``hasattr`` rather
than parsing ``litestar.__version__`` or probing per request. Private Litestar
fallbacks stay isolated here until upstream public exports ship.
"""

import copy
import functools
import importlib
import inspect
from collections.abc import Mapping
from typing import TYPE_CHECKING, Annotated, Any, Final, cast

from litestar import di as _litestar_di
from litestar.params import SkipValidation

if TYPE_CHECKING:
    from collections.abc import Callable, Sequence
    from typing import TypeAlias

    from litestar import Request
    from litestar._openapi.schema_generation.schema import SchemaCreator
    from litestar.types import ExceptionHandlersMap

    OpenAPISchemaCreator: TypeAlias = SchemaCreator

__all__ = (
    "HAS_MIDDLEWARE_CONSTRAINTS",
    "HAS_V3_DI",
    "LitestarMissingDependencyError",
    "app_from_scope",
    "build_di_provider",
    "build_filter_provider",
    "get_registered_store",
    "is_sync_provider_callable",
    "load_litestar_group",
    "make_middleware_constraints",
    "named_dependency_marker",
    "resolve_exception_handlers",
    "resolve_guards",
    "resolve_handler_controller",
)

_PROVIDER_CLS: Final[Any] = getattr(_litestar_di, "Provider", None)
HAS_V3_DI: Final[bool] = _PROVIDER_CLS is not None

try:
    _CONSTRAINTS_MODULE: Any = importlib.import_module("litestar.middleware.constraints")
except ImportError:
    _CONSTRAINTS_MODULE = None

_MIDDLEWARE_CONSTRAINTS_CLS: Final[Any] = getattr(_CONSTRAINTS_MODULE, "MiddlewareConstraints", None)
HAS_MIDDLEWARE_CONSTRAINTS: Final[bool] = _MIDDLEWARE_CONSTRAINTS_CLS is not None


class LitestarMissingDependencyError(ImportError):
    """Raised when an optional dependency required by the Litestar CLI integration is absent."""

    def __init__(self, package: str, install_package: str | None = None, extra: str | None = None) -> None:
        resolved_extra = extra or install_package or package
        resolved_pkg = install_package or package
        msg = (
            f"Package {package!r} is not installed but required. You can install it by running "
            f"'pip install sqlspec[{resolved_extra}]' to install sqlspec with the required extra "
            f"or 'pip install {resolved_pkg}' to install the package separately"
        )
        self.detail = msg
        super().__init__(msg, name=package)


def is_sync_provider_callable(fn: "Callable[..., Any]") -> bool:
    """Return whether ``fn`` (unwrapping ``functools.partial``) is a plain synchronous callable.

    Matches Litestar 3's callable-form classification, including classes and
    callable object instances whose ``__call__`` is async or a generator.
    """
    target: Any = fn
    while isinstance(target, functools.partial):
        target = target.func
    if isinstance(target, type):
        return True
    call = target if inspect.isroutine(target) else (target.__call__ if callable(target) else target)
    return not (
        inspect.iscoroutinefunction(call) or inspect.isasyncgenfunction(call) or inspect.isgeneratorfunction(call)
    )


def named_dependency_marker(target_type: Any, key: str) -> Any:
    """Return a Litestar 3 named-dependency annotation bound to an explicit key."""
    dependency_fn: Any = _litestar_di.Dependency
    skip_validation: Any = SkipValidation
    return skip_validation[Annotated[target_type, dependency_fn(key=key, kind="named")]]


def make_middleware_constraints(
    *,
    before: "Sequence[Any]" = (),
    after: "Sequence[Any]" = (),
    first: bool = False,
    last: bool = False,
    unique: bool | None = None,
) -> Any:
    """Build Litestar 3 ``MiddlewareConstraints``, or ``None`` on Litestar 2.25.x."""
    if _MIDDLEWARE_CONSTRAINTS_CLS is None:
        return None
    constraints: Any = _MIDDLEWARE_CONSTRAINTS_CLS()
    if first:
        constraints = constraints.apply_first()
    if last:
        constraints = constraints.apply_last()
    if unique is not None:
        constraints = constraints.require_unique(unique)
    for target in before:
        if isinstance(target, tuple):
            other, ignore_import_error = target
            constraints = constraints.apply_before(other, ignore_import_error=ignore_import_error)
        else:
            constraints = constraints.apply_before(target)
    for target in after:
        if isinstance(target, tuple):
            other, ignore_import_error = target
            constraints = constraints.apply_after(other, ignore_import_error=ignore_import_error)
        else:
            constraints = constraints.apply_after(target)
    return constraints


def build_di_provider(
    fn: "Callable[..., Any]",
    *,
    key: Any = None,
    kind: str | None = None,
    scope: str = "handler",
    sync_to_thread: bool | None = None,
    signature: Any = None,
    copyable: bool = False,
) -> Any:
    """Build a Litestar 3 ``Provider`` or Litestar 2 ``Provide`` for ``fn``."""
    if HAS_V3_DI:
        resolved_sync = sync_to_thread if (sync_to_thread is not None and is_sync_provider_callable(fn)) else None
        provider_cls = _COPYABLE_PROVIDER_CLS if copyable and _COPYABLE_PROVIDER_CLS is not None else _PROVIDER_CLS
        return provider_cls(fn, kind=kind, scope=scope, key=key, sync_to_thread=resolved_sync, signature=signature)
    from litestar.di import Provide

    if sync_to_thread is not None:
        return Provide(fn, sync_to_thread=sync_to_thread)
    return Provide(fn)


def build_filter_provider(
    provider: "Callable[..., Any]", *, key: str | None = None, parsed_signature: Any = None
) -> Any:
    """Build a copyable filter dependency provider for Litestar 2 or 3."""
    is_async = inspect.iscoroutinefunction(getattr(provider, "func", provider))
    if HAS_V3_DI:
        return build_di_provider(
            provider,
            key=key,
            kind="named",
            scope="handler",
            sync_to_thread=None if is_async else False,
            signature=parsed_signature,
            copyable=True,
        )
    from litestar.di import Provide

    dependency = Provide(provider) if is_async else Provide(provider, sync_to_thread=False)
    dependency.parsed_fn_signature = parsed_signature
    return dependency


def app_from_scope(scope: "Mapping[str, Any]") -> Any:
    """Return the owning ``Litestar`` application for ``scope``, safe under mounts."""
    return scope.get("litestar_app") or scope.get("app")


def get_registered_store(app: Any, name: str) -> Any:
    """Return a store already registered on ``app.stores`` without invoking ``default_factory``.

    Litestar's ``StoreRegistry.get`` materializes and caches a store via
    ``default_factory`` when ``name`` is absent, causing later
    ``app.stores.register`` calls without ``allow_override=True`` to fail.
    """
    stores = getattr(app, "stores", None)
    if stores is None:
        return None
    registered = getattr(stores, "_stores", None)
    if isinstance(registered, Mapping):
        return registered.get(name)
    contains = getattr(stores, "__contains__", None)
    get_fn = getattr(stores, "get", None)
    if callable(contains) and callable(get_fn):
        return get_fn(name) if name in stores else None
    return None


def load_litestar_group() -> type[Any]:
    """Load ``LitestarGroup`` from public ``litestar.cli`` before private ``_utils``."""
    try:
        from litestar.cli import LitestarGroup  # type: ignore[attr-defined]
    except ImportError:
        pass
    else:
        return LitestarGroup  # type: ignore[no-any-return]
    try:
        from litestar.cli._utils import LitestarGroup as PrivateGroup  # pyright: ignore[reportPrivateImportUsage]
    except ImportError as exc:
        package_name = "click"
        raise LitestarMissingDependencyError(package_name, extra="cli") from exc
    return PrivateGroup


def _build_copyable_provider_cls() -> Any:
    """Create a Litestar 3 ``Provider`` subclass whose deepcopy reuses parsed signatures."""
    if _PROVIDER_CLS is None:
        return None

    class _CopyableProvider(_PROVIDER_CLS):  # type: ignore[misc]
        def __deepcopy__(self, memo: dict[int, Any]) -> Any:
            sync_flag = self.sync_to_thread if self._form.name == "SYNC" else None
            copied = type(self)(
                copy.deepcopy(self.fn, memo),
                kind=self.kind,
                scope=self.scope,
                key=self._explicit_key,
                sync_to_thread=sync_flag,
                signature=self._signature,
            )
            memo[id(self)] = copied
            return copied

    return _CopyableProvider


def _resolve_exception_handlers_v3(request: "Request[Any, Any, Any]") -> "ExceptionHandlersMap":
    route_handler = request.scope.get("route_handler")
    if route_handler is not None:
        handlers = getattr(route_handler, "exception_handlers", None)
        if handlers is not None:
            return cast("ExceptionHandlersMap", handlers)
    return request.app.exception_handlers


def _resolve_exception_handlers_v2(request: "Request[Any, Any, Any]") -> "ExceptionHandlersMap":
    route_handler = request.scope.get("route_handler")
    if route_handler is not None:
        resolve_fn: Any = getattr(route_handler, "resolve_exception_handlers", None)
        if callable(resolve_fn):
            return cast("ExceptionHandlersMap", resolve_fn())
    return request.app.exception_handlers


def _resolve_guards_v3(route_handler: Any) -> list[Any]:
    guards = getattr(route_handler, "guards", None)
    if guards is not None:
        return list(guards)
    resolve_fn: Any = getattr(route_handler, "resolve_guards", None)
    if callable(resolve_fn):
        resolved: Any = resolve_fn()
        return list(resolved or ())
    return []


def _resolve_guards_v2(route_handler: Any) -> list[Any]:
    resolve_fn: Any = getattr(route_handler, "resolve_guards", None)
    if callable(resolve_fn):
        resolved: Any = resolve_fn()
        return list(resolved or ())
    return []


def _resolve_handler_controller_v3(route_handler: Any) -> str | None:
    fn = getattr(route_handler, "fn", None)
    if fn is None:
        return None
    qualname = getattr(fn, "__qualname__", None)
    if not isinstance(qualname, str) or "." not in qualname:
        return None
    parent = qualname.rsplit(".", 2)[-2]
    return None if parent == "<locals>" else parent


def _resolve_handler_controller_v2(route_handler: Any) -> str | None:
    owner = getattr(route_handler, "owner", None)
    if owner is None:
        return None
    owner_name = getattr(owner, "__name__", None)
    return owner_name if isinstance(owner_name, str) else None


_COPYABLE_PROVIDER_CLS: Final[Any] = _build_copyable_provider_cls() if HAS_V3_DI else None
resolve_exception_handlers: Final["Callable[[Request[Any, Any, Any]], ExceptionHandlersMap]"] = (
    _resolve_exception_handlers_v3 if HAS_V3_DI else _resolve_exception_handlers_v2
)
resolve_guards: Final["Callable[[Any], list[Any]]"] = _resolve_guards_v3 if HAS_V3_DI else _resolve_guards_v2
resolve_handler_controller: Final["Callable[[Any], str | None]"] = (
    _resolve_handler_controller_v3 if HAS_V3_DI else _resolve_handler_controller_v2
)
