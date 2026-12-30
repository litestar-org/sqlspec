"""Prometheus statement observer implementation."""

from collections.abc import Iterable
from typing import Any, Final, final

from mypy_extensions import mypyc_attr

from sqlspec.observability._common import resolve_db_system
from sqlspec.observability._config import ObservabilityConfig, StatementObserver
from sqlspec.observability._observer import StatementEvent
from sqlspec.typing import Counter, Histogram
from sqlspec.utils.module_loader import ensure_prometheus

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("PrometheusStatementObserver", "enable_metrics")


_ALLOWED_LABEL_NAMES: Final = frozenset({
    "adapter",
    "bind_key",
    "db_system",
    "driver",
    "execution_mode",
    "is_many",
    "is_script",
    "operation",
    "prepared_statement",
    "storage_backend",
    "transaction_state",
})
_MAX_CACHED_LABEL_SETS: Final = 1024
_DEFAULT_LABEL_NAMES: Final[tuple[str, str]] = ("db_system", "operation")


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class PrometheusStatementObserver:
    """Statement observer that records Prometheus metrics."""

    __slots__ = ("_children", "_counters", "_duration", "_label_names", "_lock", "_rows")

    def __init__(
        self,
        *,
        namespace: str = "sqlspec",
        subsystem: str = "driver",
        registry: Any | None = None,
        label_names: Iterable[str] = ("db_system", "operation"),
        duration_buckets: tuple[float, ...] | None = None,
    ) -> None:
        resolved_labels = tuple(label_names)
        disallowed = [name for name in resolved_labels if name not in _ALLOWED_LABEL_NAMES]
        if disallowed:
            disallowed_names = ", ".join(sorted(set(disallowed)))
            msg = f"High-cardinality Prometheus label names are not allowed: {disallowed_names}"
            raise ValueError(msg)
        ensure_prometheus()
        self._label_names = resolved_labels
        self._lock = _Lock()
        self._children: dict[tuple[str, ...], tuple[Any, Any, Any]] = {}
        self._counters = Counter(
            "query_total",
            "Total SQL statements executed",
            labelnames=self._label_names,
            namespace=namespace,
            subsystem=subsystem,
            registry=registry,
        )
        histogram_kwargs: dict[str, Any] = {}
        if duration_buckets is not None:
            histogram_kwargs["buckets"] = duration_buckets

        self._duration = Histogram(
            "query_duration_seconds",
            "SQL execution time in seconds",
            labelnames=self._label_names,
            namespace=namespace,
            subsystem=subsystem,
            registry=registry,
            **histogram_kwargs,
        )
        self._rows = Histogram(
            "query_rows",
            "Rows affected per statement",
            labelnames=self._label_names,
            namespace=namespace,
            subsystem=subsystem,
            registry=registry,
        )

    def __call__(self, event: StatementEvent) -> None:
        label_values = self._label_values(event)
        children = self._children.get(label_values)
        if children is None:
            children = (
                self._counters.labels(*label_values),
                self._duration.labels(*label_values),
                self._rows.labels(*label_values) if event.rows_affected is not None else None,
            )
            with self._lock:
                existing = self._children.get(label_values)
                if existing is not None:
                    children = existing
                elif len(self._children) < _MAX_CACHED_LABEL_SETS:
                    updated = dict(self._children)
                    updated[label_values] = children
                    self._children = updated
        children[0].inc()
        duration = event.duration_s
        children[1].observe(max(0.0, duration))
        if event.rows_affected is not None:
            rows = children[2]
            if rows is None:
                rows = self._rows.labels(*label_values)
                with self._lock:
                    current = self._children.get(label_values)
                    if current is not None:
                        if current[2] is None:
                            updated = dict(self._children)
                            updated[label_values] = (current[0], current[1], rows)
                            self._children = updated
                        else:
                            rows = current[2]
            rows.observe(float(event.rows_affected))

    def _label_values(self, event: StatementEvent) -> tuple[str, ...]:
        label_names = self._label_names
        if label_names == _DEFAULT_LABEL_NAMES:
            db_system = event.db_system
            if db_system is None:
                db_system = resolve_db_system(event.adapter)
            return (db_system, event.operation or "EXECUTE")
        values: list[str] = []
        for name in label_names:
            match name:
                case "db_system":
                    db_system = event.db_system
                    if db_system is None:
                        db_system = resolve_db_system(event.adapter)
                    values.append(db_system)
                case "driver":
                    values.append(event.driver)
                case "operation":
                    values.append(event.operation or "EXECUTE")
                case "adapter":
                    values.append(event.adapter)
                case "bind_key":
                    values.append(event.bind_key or "default")
                case "execution_mode":
                    values.append("" if event.execution_mode is None else event.execution_mode)
                case "is_many":
                    values.append("True" if event.is_many else "False")
                case "is_script":
                    values.append("True" if event.is_script else "False")
                case "prepared_statement":
                    values.append(
                        "" if event.prepared_statement is None else ("True" if event.prepared_statement else "False")
                    )
                case "storage_backend":
                    values.append("" if event.storage_backend is None else event.storage_backend)
                case "transaction_state":
                    values.append("" if event.transaction_state is None else event.transaction_state)
                case _:
                    value = getattr(event, name, None)
                    values.append("" if value is None else str(value))
        return tuple(values)


def enable_metrics(
    *,
    base_config: ObservabilityConfig | None = None,
    namespace: str = "sqlspec",
    subsystem: str = "driver",
    registry: Any | None = None,
    label_names: Iterable[str] = ("db_system", "operation"),
    duration_buckets: tuple[float, ...] | None = None,
) -> ObservabilityConfig:
    """Attach a Prometheus-backed statement observer to the provided config."""

    ensure_prometheus()

    observer: StatementObserver = PrometheusStatementObserver(
        namespace=namespace,
        subsystem=subsystem,
        registry=registry,
        label_names=label_names,
        duration_buckets=duration_buckets,
    )

    config = base_config.copy() if base_config else ObservabilityConfig()
    existing: list[StatementObserver] = list(config.statement_observers or ())
    existing.append(observer)
    config.statement_observers = tuple(existing)
    return config
