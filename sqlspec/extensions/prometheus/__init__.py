"""Prometheus metrics helpers that integrate with statement observers."""

from typing import TYPE_CHECKING

from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.extensions.prometheus._observer import PrometheusStatementObserver, enable_metrics

__all__ = ("PrometheusStatementObserver", "enable_metrics")

_EXPORTS: dict[str, tuple[str, str]] = {
    "PrometheusStatementObserver": ("sqlspec.extensions.prometheus._observer", "PrometheusStatementObserver"),
    "enable_metrics": ("sqlspec.extensions.prometheus._observer", "enable_metrics"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
