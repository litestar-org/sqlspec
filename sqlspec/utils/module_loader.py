"""Module loading utilities for SQLSpec.

Provides functions for dynamic module imports, path resolution, and dependency
availability checking. Used for loading modules from dotted paths, converting
module paths to filesystem paths, and ensuring optional dependencies are installed.
"""

import importlib
from collections.abc import Callable
from importlib.util import find_spec
from pathlib import Path
from typing import TYPE_CHECKING, Any, Final, TypeVar, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import MissingDependencyError, SQLSpecError, with_cause

if TYPE_CHECKING:
    from types import ModuleType

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "OptionalDependencyFlag",
    "dependency_flag",
    "ensure_attrs",
    "ensure_cattrs",
    "ensure_fsspec",
    "ensure_litestar",
    "ensure_msgspec",
    "ensure_numpy",
    "ensure_obstore",
    "ensure_opentelemetry",
    "ensure_orjson",
    "ensure_pandas",
    "ensure_pgvector",
    "ensure_polars",
    "ensure_prometheus",
    "ensure_pyarrow",
    "ensure_pydantic",
    "ensure_uvloop",
    "import_optional",
    "import_optional_attr",
    "import_string",
    "module_available",
    "module_to_os_path",
    "reset_dependency_cache",
    "resolve_optional_attr",
)


_DEPENDENCY_CACHE_LOCK: Final = _Lock()
_CACHE_MISS: Final = object()
_dependency_cache: "dict[str, bool]" = {}
_optional_module_cache: "dict[str, ModuleType | None]" = {}
_dependency_cache_generation: int = 0
T = TypeVar("T")


def module_available(module_name: str) -> bool:
    """Return True if the given module can be resolved.

    The result is cached per interpreter session using copy-on-write dictionary
    snapshots for lock-free concurrent reads. Call
    :func:`reset_dependency_cache` to invalidate cached entries when
    tests manipulate ``sys.path``. Native shared-library load errors
    (``OSError``, such as failed ``dlopen`` while probing a package)
    are treated as unavailable optional dependencies.

    Args:
        module_name: Dotted module path to check.

    Returns:
        True if :mod:`importlib` can find the module, False otherwise.
    """
    global _dependency_cache

    cached = _dependency_cache.get(module_name)
    if cached is not None:
        return cached

    generation = _dependency_cache_generation
    try:
        is_available = find_spec(module_name) is not None
    except (ImportError, OSError):
        is_available = False

    with _DEPENDENCY_CACHE_LOCK:
        if _dependency_cache_generation == generation:
            existing = _dependency_cache.get(module_name)
            if existing is not None:
                return existing
            updated = dict(_dependency_cache)
            updated[module_name] = is_available
            _dependency_cache = updated
    return is_available


def reset_dependency_cache(module_name: str | None = None) -> None:
    """Clear cached availability for one module or the entire cache.

    Args:
        module_name: Specific dotted module path to drop from the cache.
            Clears the full cache when ``None``.
    """
    global _dependency_cache, _dependency_cache_generation, _optional_module_cache
    with _DEPENDENCY_CACHE_LOCK:
        _dependency_cache_generation += 1

        if module_name is None:
            _dependency_cache = {}
            _optional_module_cache = {}
            return

        if module_name in _dependency_cache:
            updated_dep = dict(_dependency_cache)
            updated_dep.pop(module_name, None)
            _dependency_cache = updated_dep
        if module_name in _optional_module_cache:
            updated_mod = dict(_optional_module_cache)
            updated_mod.pop(module_name, None)
            _optional_module_cache = updated_mod


def import_optional(module_name: str) -> "ModuleType | None":
    """Return the imported module if available, otherwise ``None``.

    Silent-fallback twin of the :func:`ensure_pyarrow`-style helpers: use it
    when the caller has a working fallback (e.g. stdlib ``uuid``) and must not
    raise on a missing optional dependency or a native extension whose shared
    library fails ``dlopen`` (``OSError``). The resolved module (or ``None``)
    is cached per interpreter session using copy-on-write dictionary snapshots;
    call :func:`reset_dependency_cache` to invalidate it.

    Args:
        module_name: Dotted module path to import.

    Returns:
        The imported module, or ``None`` when it is not installed or its
        native library cannot be loaded.
    """
    global _optional_module_cache

    cached = _optional_module_cache.get(module_name, _CACHE_MISS)
    if cached is not _CACHE_MISS:
        return cast("ModuleType | None", cached)

    generation = _dependency_cache_generation
    try:
        module: ModuleType | None = importlib.import_module(module_name)
    except (ImportError, OSError):
        module = None

    with _DEPENDENCY_CACHE_LOCK:
        if _dependency_cache_generation == generation:
            existing = _optional_module_cache.get(module_name, _CACHE_MISS)
            if existing is not _CACHE_MISS:
                return cast("ModuleType | None", existing)
            updated = dict(_optional_module_cache)
            updated[module_name] = module
            _optional_module_cache = updated
    return module


def import_optional_attr(module_name: str, attr: str) -> Any:
    """Return ``getattr(module, attr)`` when the module imports, else ``None``.

    Companion to :func:`import_optional` for acquiring a submodule, class, or
    constant from an optional dependency (e.g. ``pgvector.asyncpg``) without
    raising when the dependency or attribute is absent.

    Args:
        module_name: Dotted module path to import.
        attr: Attribute name to resolve on the imported module.

    Returns:
        The resolved attribute, or ``None`` when the module or attribute is
        unavailable.
    """

    module = import_optional(module_name)
    if module is None:
        return None
    return getattr(module, attr, None)


def resolve_optional_attr(module_name: str, attr: "str | None", fallback: T) -> T:
    """Return an optional module or attribute, otherwise the provided fallback.

    Unlike :func:`import_optional_attr`, this keeps the caller-supplied shim
    object stable so module-level caches can preserve identity when the optional
    dependency is missing.

    Args:
        module_name: Dotted module path to import.
        attr: Attribute name to resolve on the imported module. Returns the
            module itself when ``None``.
        fallback: Shim object to return when the module or attribute is missing.

    Returns:
        The resolved attribute or the fallback shim.
    """

    module = import_optional(module_name)
    if module is None:
        return fallback
    if attr is None:
        return cast("T", module)
    resolved = getattr(module, attr, None)
    return fallback if resolved is None else resolved


_DEFAULT_MODULE_AVAILABLE: Final[Callable[[str], bool]] = module_available


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class OptionalDependencyFlag:
    """Boolean-like wrapper that evaluates module availability lazily."""

    __slots__ = ("_cached", "_generation", "module_name")

    def __init__(self, module_name: str) -> None:
        self.module_name = module_name
        self._cached = False
        self._generation = -1

    def __bool__(self) -> bool:
        if module_available is _DEFAULT_MODULE_AVAILABLE:
            generation = _dependency_cache_generation
            if self._generation == generation:
                return self._cached
            available = module_available(self.module_name)
            with _DEPENDENCY_CACHE_LOCK:
                if _dependency_cache_generation == generation:
                    self._cached = available
                    self._generation = generation
            return available
        return bool(module_available(self.module_name))

    def __repr__(self) -> str:
        status = "available" if bool(self) else "missing"
        return f"OptionalDependencyFlag(module='{self.module_name}', status='{status}')"


def dependency_flag(module_name: str) -> "OptionalDependencyFlag":
    """Return a lazily evaluated flag for the supplied module name.

    Args:
        module_name: Dotted module path to guard.

    Returns:
        :class:`OptionalDependencyFlag` tracking the module.
    """

    return OptionalDependencyFlag(module_name)


def module_to_os_path(dotted_path: str = "app") -> "Path":
    """Convert a module dotted path to filesystem path.

    Namespace packages have no ``origin``; their first search location is used instead.

    Args:
        dotted_path: The path to the module.

    Raises:
        ModuleNotFoundError: The module could not be found.

    Returns:
        The path to the module.
    """
    msg = f"Couldn't find the path for {dotted_path}"
    try:
        src = find_spec(dotted_path)
    except ModuleNotFoundError as e:
        raise with_cause(ModuleNotFoundError(msg, name=dotted_path), e) from e

    if src is None:
        raise ModuleNotFoundError(msg, name=dotted_path)

    if not src.origin:
        locations = iter(cast("Any", src).submodule_search_locations or ())
        first_location = next(locations, None)
        if first_location is None:
            raise ModuleNotFoundError(msg, name=dotted_path)
        return Path(str(first_location))

    path = Path(src.origin)
    return path.parent if path.is_file() else path


def import_string(dotted_path: str) -> "Any":
    """Import a module or attribute from a dotted path string.

    Failures are reported as ``ImportError``, except for SQLSpec errors raised by
    the imported module itself, which propagate unchanged so their own message
    survives. ``MissingDependencyError`` is reported as ``ImportError`` because it
    describes an import failure.

    Args:
        dotted_path: The path of the module to import.

    Returns:
        The imported object.
    """

    obj: Any = None
    try:
        parts = dotted_path.split(".")
        module = None
        i = len(parts)

        for i in range(len(parts), 0, -1):
            module_path = ".".join(parts[:i])
            try:
                module = importlib.import_module(module_path)
                break
            except ModuleNotFoundError:
                continue
        else:
            _raise_import_error(f"{dotted_path} doesn't look like a module path")

        if module is None:
            _raise_import_error(f"Failed to import any module from {dotted_path}")

        obj = module
        attrs = parts[i:]
        if not attrs and i == len(parts) and len(parts) > 1:
            parent_module_path = ".".join(parts[:-1])
            attr = parts[-1]
            try:
                parent_module = importlib.import_module(parent_module_path)
            except Exception:
                return obj
            if attr not in parent_module.__dict__:
                _raise_import_error(f"Module '{parent_module_path}' has no attribute '{attr}' in '{dotted_path}'")

        for attr in attrs:
            obj = _resolve_import_attr(obj, attr, module, dotted_path)
    except MissingDependencyError as e:
        _raise_import_error(f"Could not import '{dotted_path}': {e}", e)
    except SQLSpecError:
        raise
    except Exception as exc:
        _raise_import_error(f"Could not import '{dotted_path}': {exc}", exc)
    return obj


def ensure_attrs() -> None:
    """Ensure attrs is available."""
    _require_dependency("attrs")


def ensure_cattrs() -> None:
    """Ensure cattrs is available."""
    _require_dependency("cattrs")


def ensure_fsspec() -> None:
    """Ensure fsspec is available for filesystem operations."""
    _require_dependency("fsspec")


def ensure_litestar() -> None:
    """Ensure Litestar is available."""
    _require_dependency("litestar")


def ensure_msgspec() -> None:
    """Ensure msgspec is available for serialization."""
    _require_dependency("msgspec")


def ensure_numpy() -> None:
    """Ensure NumPy is available for array operations."""
    _require_dependency("numpy")


def ensure_obstore() -> None:
    """Ensure obstore is available for object storage operations."""
    _require_dependency("obstore")


def ensure_opentelemetry() -> None:
    """Ensure OpenTelemetry is available for tracing."""
    _require_dependency("opentelemetry", package_name="opentelemetry-api", install_package="opentelemetry")


def ensure_orjson() -> None:
    """Ensure orjson is available for fast JSON operations."""
    _require_dependency("orjson")


def ensure_pandas() -> None:
    """Ensure pandas is available for DataFrame operations."""
    _require_dependency("pandas")


def ensure_pgvector() -> None:
    """Ensure pgvector is available for vector operations."""
    _require_dependency("pgvector")


def ensure_polars() -> None:
    """Ensure Polars is available for DataFrame operations."""
    _require_dependency("polars")


def ensure_prometheus() -> None:
    """Ensure Prometheus client is available for metrics."""
    _require_dependency("prometheus_client", package_name="prometheus-client", install_package="prometheus")


def ensure_pyarrow() -> None:
    """Ensure PyArrow is available for Arrow operations."""
    _require_dependency("pyarrow")


def ensure_pydantic() -> None:
    """Ensure Pydantic is available for data validation."""
    _require_dependency("pydantic")


def ensure_uvloop() -> None:
    """Ensure uvloop is available for fast event loops."""
    _require_dependency("uvloop")


def _require_dependency(
    module_name: str, *, package_name: str | None = None, install_package: str | None = None
) -> None:
    """Raise MissingDependencyError when an optional dependency is absent."""

    if module_available(module_name):
        return

    package = package_name or module_name
    install = install_package or package
    raise MissingDependencyError(package=package, install_package=install)


def _raise_import_error(msg: str, exc: "Exception | None" = None) -> None:
    """Raise an ImportError with optional exception chaining."""
    if exc is not None:
        raise with_cause(ImportError(msg), exc) from exc
    raise ImportError(msg)


def _resolve_import_attr(obj: Any, attr: str, module: "ModuleType | None", dotted_path: str) -> Any:
    """Resolve a dotted attribute path segment on a module or object."""
    try:
        return obj.__getattribute__(attr)
    except AttributeError as exc:
        module_name = module.__name__ if module is not None else "unknown"
        _raise_import_error(f"Module '{module_name}' has no attribute '{attr}' in '{dotted_path}'", exc)
        raise
