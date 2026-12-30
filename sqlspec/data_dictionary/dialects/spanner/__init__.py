"""Dialect configuration for spanner."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.spanner.config import SPANNER_CONFIG, SPANNER_VERSION_PATTERN
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.spanner.dictionary import (
        SpannerAsyncDataDictionary,
        SpannerSyncDataDictionary,
    )

__all__ = ("SPANNER_CONFIG", "SPANNER_VERSION_PATTERN", "SpannerAsyncDataDictionary", "SpannerSyncDataDictionary")

_EXPORTS: dict[str, tuple[str, str]] = {
    "SpannerAsyncDataDictionary": ("sqlspec.data_dictionary.dialects.spanner.dictionary", "SpannerAsyncDataDictionary"),
    "SpannerSyncDataDictionary": ("sqlspec.data_dictionary.dialects.spanner.dictionary", "SpannerSyncDataDictionary"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
