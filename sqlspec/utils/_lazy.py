"""Shared PEP 562 lazy export helper for package ``__init__`` modules."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable, Mapping

__all__ = ("lazy_exports",)


def lazy_exports(
    module_name: str, module_globals: "dict[str, Any]", exports: "Mapping[str, tuple[str, str | None]]"
) -> "tuple[Callable[[str], Any], Callable[[], list[str]]]":
    """Return ``(__getattr__, __dir__)`` callables backed by ``exports``.

    Args:
        module_name: Calling module ``__name__``.
        module_globals: Calling module ``globals()`` mapping.
        exports: Mapping of exported attribute names to ``(module_path, attr_name)`` pairs.
            When ``attr_name`` is ``None``, the imported module itself is returned.

    Returns:
        Tuple of ``(__getattr__, __dir__)`` functions for module-level binding.
    """

    def _getattr(name: str) -> Any:
        target = exports.get(name)
        if target is None:
            msg = f"module {module_name!r} has no attribute {name!r}"
            raise AttributeError(msg)
        target_module, attribute = target
        module = import_module(target_module)
        value = module if attribute is None else getattr(module, attribute)
        module_globals[name] = value
        return value

    def _dir() -> "list[str]":
        return sorted(set(module_globals) | exports.keys())

    return _getattr, _dir
