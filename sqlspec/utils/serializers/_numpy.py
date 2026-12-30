"""NumPy serialization helpers for ``sqlspec.utils.serializers``."""

from typing import Any, Final, cast

from sqlspec.typing import NUMPY_INSTALLED
from sqlspec.utils import module_loader

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("numpy_array_dec_hook", "numpy_array_enc_hook")


_NUMPY_DECODER_SENTINEL: Final[object] = object()
_NUMPY_CACHE_LOCK: Final = _Lock()
_numpy_cache: "tuple[int, tuple[Any, type[Any], type[Any]] | None] | None" = None


def numpy_array_enc_hook(value: Any) -> Any:
    """Encode NumPy arrays and scalars to JSON-compatible values."""
    if not NUMPY_INSTALLED:
        return value

    resolved = _resolve_numpy()
    if resolved is None:
        return value
    _, ndarray_type, generic_type = resolved
    if isinstance(value, ndarray_type):
        return value.tolist()
    if isinstance(value, generic_type):
        return value.item()
    return value


def numpy_array_dec_hook(target_or_value: Any, value: Any = _NUMPY_DECODER_SENTINEL) -> Any:
    """Decode JSON list payloads into NumPy arrays.

    Supports both direct one-argument usage and Litestar's
    ``(target_type, value)`` decoder contract.
    """
    if value is _NUMPY_DECODER_SENTINEL:
        raw_value = target_or_value
        should_decode = True
    else:
        raw_value = value
        should_decode = numpy_array_predicate(target_or_value)

    if not NUMPY_INSTALLED:
        return raw_value
    if not should_decode or not isinstance(raw_value, list):
        return raw_value

    resolved = _resolve_numpy()
    if resolved is None:
        return raw_value
    np_mod = resolved[0]

    try:
        return np_mod.array(raw_value)
    except Exception:
        return raw_value


def numpy_array_predicate(value_or_target: Any) -> bool:
    """Check whether a value or target type represents a NumPy array."""
    if not NUMPY_INSTALLED:
        return False

    resolved = _resolve_numpy()
    if resolved is None:
        return False
    ndarray_type = resolved[1]

    if isinstance(value_or_target, type):
        try:
            return issubclass(value_or_target, ndarray_type)
        except TypeError:
            return False
    return isinstance(value_or_target, ndarray_type)


def _resolve_numpy() -> "tuple[Any, type[Any], type[Any]] | None":
    """Return generation-cached ``(numpy, np.ndarray, np.generic)`` references."""
    global _numpy_cache
    generation = module_loader._dependency_cache_generation
    cached = _numpy_cache
    if cached is not None and cached[0] == generation:
        return cached[1]
    np_mod = module_loader.import_optional("numpy")
    resolved = (
        None if np_mod is None else (np_mod, cast("type[Any]", np_mod.ndarray), cast("type[Any]", np_mod.generic))
    )
    with _NUMPY_CACHE_LOCK:
        current = _numpy_cache
        if current is not None and current[0] == generation:
            return current[1]
        if module_loader._dependency_cache_generation == generation:
            _numpy_cache = (generation, resolved)
    return resolved
