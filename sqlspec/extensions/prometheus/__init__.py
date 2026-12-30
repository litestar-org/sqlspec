"""Prometheus metrics helpers that integrate with statement observers."""

from importlib import import_module
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from sqlspec.extensions.prometheus._observer import PrometheusStatementObserver, enable_metrics

__all__ = ("PrometheusStatementObserver", "enable_metrics")

_EXPORTS: dict[str, tuple[str, str]] = {
    "PrometheusStatementObserver": ("sqlspec.extensions.prometheus._observer", "PrometheusStatementObserver"),
    "enable_metrics": ("sqlspec.extensions.prometheus._observer", "enable_metrics"),
}


def __getattr__(name: str) -> Any:
    target = _EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, attribute = target
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | _EXPORTS.keys())
