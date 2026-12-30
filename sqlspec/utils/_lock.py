"""Shared thread lock helper preferring ``librt.threading.Lock`` when available."""

try:
    from librt.threading import Lock
except ImportError:
    from threading import Lock  # type: ignore[assignment]

__all__ = ("Lock",)
