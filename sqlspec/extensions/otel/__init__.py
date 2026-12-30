"""Optional helpers for enabling OpenTelemetry spans via ObservabilityConfig."""

from collections.abc import Callable
from importlib import import_module
from typing import TYPE_CHECKING, Any

from sqlspec.observability import ObservabilityConfig, TelemetryConfig
from sqlspec.utils.module_loader import ensure_opentelemetry

if TYPE_CHECKING:
    from sqlspec.typing import trace as trace

__all__ = ("enable_tracing",)

_LAZY_EXPORTS: dict[str, tuple[str, str]] = {"trace": ("sqlspec.typing", "trace")}


def enable_tracing(
    *,
    base_config: ObservabilityConfig | None = None,
    tracer_provider: Any | None = None,
    tracer_provider_factory: Callable[[], Any] | None = None,
    resource_attributes: dict[str, Any] | None = None,
    enable_spans: bool = True,
) -> ObservabilityConfig:
    """Return an ObservabilityConfig with OpenTelemetry spans enabled.

    Args:
        base_config: Existing observability config to extend. When omitted a new instance is created.
        tracer_provider: Optional provider instance to reuse. Mutually exclusive with tracer_provider_factory.
        tracer_provider_factory: Callable that returns a tracer provider when spans are first used.
        resource_attributes: Additional attributes to attach to every span.
        enable_spans: Allow disabling spans while keeping the rest of the config.

    Returns:
        ObservabilityConfig with telemetry options configured for OpenTelemetry.
    """

    ensure_opentelemetry()

    if tracer_provider is not None and tracer_provider_factory is not None:
        msg = "Provide either tracer_provider or tracer_provider_factory, not both"
        raise ValueError(msg)

    provider_factory = tracer_provider_factory or _wrap_provider(tracer_provider)
    if provider_factory is None:
        trace_mod = globals().get("trace") or __getattr__("trace")
        provider_factory = trace_mod.get_tracer_provider

    telemetry = TelemetryConfig(
        enable_spans=enable_spans, provider_factory=provider_factory, resource_attributes=resource_attributes
    )

    config = base_config.copy() if base_config else ObservabilityConfig()
    config.telemetry = telemetry
    return config


def __getattr__(name: str) -> Any:
    target = _LAZY_EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_name, attribute = target
    value = getattr(import_module(module_name), attribute)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | _LAZY_EXPORTS.keys())


def _wrap_provider(provider: Any | None) -> Callable[[], Any] | None:
    if provider is None:
        return None

    def _factory() -> Any:
        return provider

    return _factory
