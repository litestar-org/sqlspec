"""Storage backends."""

from typing import TYPE_CHECKING

from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.storage.backends.base import ObjectStoreBase
    from sqlspec.storage.backends.fsspec import FSSpecBackend
    from sqlspec.storage.backends.local import LocalStore
    from sqlspec.storage.backends.obstore import ObStoreBackend

__all__ = ("FSSpecBackend", "LocalStore", "ObStoreBackend", "ObjectStoreBase")

_EXPORTS: dict[str, tuple[str, str]] = {
    "FSSpecBackend": ("sqlspec.storage.backends.fsspec", "FSSpecBackend"),
    "LocalStore": ("sqlspec.storage.backends.local", "LocalStore"),
    "ObStoreBackend": ("sqlspec.storage.backends.obstore", "ObStoreBackend"),
    "ObjectStoreBase": ("sqlspec.storage.backends.base", "ObjectStoreBase"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
