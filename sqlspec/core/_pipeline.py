"""Shared statement pipeline registry and instrumentation."""

import hashlib
import os
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Final, final

from mypy_extensions import mypyc_attr

from sqlspec.core.compiler import CompiledSQL, SQLProcessor

if TYPE_CHECKING:
    import sqlglot.expressions as exp

    from sqlspec.core.statement import StatementConfig

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "StatementPipelineRegistry",
    "compile_with_pipeline",
    "configure_statement_pipeline_cache",
    "get_statement_pipeline_metrics",
    "reset_statement_pipeline_cache",
    "resolve_pipeline_processor",
)

DEBUG_ENV_FLAG: Final[str] = "SQLSPEC_DEBUG_PIPELINE_CACHE"
DEFAULT_PIPELINE_CACHE_SIZE: Final[int] = 1000
DEFAULT_PIPELINE_PARSE_CACHE_SIZE: Final[int] = 5000
DEFAULT_PIPELINE_COUNT: Final[int] = 32


_METRIC_KEYS: Final[tuple[str, ...]] = (
    "hits",
    "misses",
    "size",
    "max_size",
    "parse_hits",
    "parse_misses",
    "parse_size",
    "parse_max_size",
    "parameter_hits",
    "parameter_misses",
    "parameter_size",
    "parameter_max_size",
    "validator_hits",
    "validator_misses",
    "validator_size",
    "validator_max_size",
)


_NEXT_PIPELINE_EPOCH: int = 1
_PIPELINE_EPOCH_LOCK: Final = _Lock()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class StatementPipelineRegistry:
    __slots__ = (
        "_cache_enabled",
        "_epoch",
        "_lock",
        "_max_pipelines",
        "_pipeline_cache_size",
        "_pipeline_parse_cache_size",
        "_pipelines",
    )

    def __init__(
        self,
        max_pipelines: int = DEFAULT_PIPELINE_COUNT,
        cache_size: int = DEFAULT_PIPELINE_CACHE_SIZE,
        parse_cache_size: int = DEFAULT_PIPELINE_PARSE_CACHE_SIZE,
        cache_enabled: bool = True,
    ) -> None:
        self._pipelines: OrderedDict[str, _StatementPipeline] = OrderedDict()
        self._lock: Final = _Lock()
        self._max_pipelines = max_pipelines
        self._pipeline_cache_size = cache_size
        self._pipeline_parse_cache_size = parse_cache_size
        self._cache_enabled = cache_enabled
        self._epoch = _allocate_pipeline_epoch()

    def compile(
        self,
        config: "StatementConfig",
        sql: str,
        parameters: Any,
        is_many: bool = False,
        expression: "exp.Expr | None" = None,
        param_fingerprint: "Any | None" = None,
    ) -> "CompiledSQL":
        record_metrics = _RECORD_PIPELINE_METRICS
        if config._cached_pipeline_epoch == self._epoch:
            cached_pipeline = config._cached_pipeline
            if (
                cached_pipeline is not None
                and not cached_pipeline._evicted
                and (cached_pipeline._metrics is not None) == record_metrics
            ):
                return cached_pipeline.compile(
                    sql, parameters, is_many, record_metrics, expression=expression, param_fingerprint=param_fingerprint
                )

        if not config._is_frozen:
            config.freeze()
        base_key = self._fingerprint_config(config)
        pipeline = self._resolve_pipeline(base_key, config, record_metrics)

        return pipeline.compile(
            sql, parameters, is_many, record_metrics, expression=expression, param_fingerprint=param_fingerprint
        )

    def resolve_processor(self, config: "StatementConfig") -> "SQLProcessor | None":
        """Resolve the cached ``SQLProcessor`` for ``config`` when metrics are disabled.

        Returns ``None`` when pipeline metrics recording is active so callers route
        through ``compile()`` for instrumentation.

        Args:
            config: Statement configuration to resolve.

        Returns:
            Cached ``SQLProcessor`` instance, or ``None`` when metrics are enabled.
        """
        if _RECORD_PIPELINE_METRICS:
            return None
        if config._cached_pipeline_epoch == self._epoch:
            cached_pipeline = config._cached_pipeline
            if cached_pipeline is not None and not cached_pipeline._evicted:
                return cached_pipeline._processor

        if not config._is_frozen:
            config.freeze()
        base_key = self._fingerprint_config(config)
        pipeline = self._resolve_pipeline(base_key, config, False)
        return pipeline._processor

    def reset(self) -> None:
        with self._lock:
            self._reset_locked()

    def configure_cache(self, cache_size: int, parse_cache_size: int, cache_enabled: bool) -> None:
        with self._lock:
            self._pipeline_cache_size = max(cache_size, 0)
            self._pipeline_parse_cache_size = max(parse_cache_size, 0)
            self._cache_enabled = cache_enabled
            self._reset_locked()

    def metrics(self) -> "list[dict[str, Any]]":
        if not _RECORD_PIPELINE_METRICS:
            return []

        with self._lock:
            items = list(self._pipelines.items())

        snapshots: list[dict[str, Any]] = []
        for key, pipeline in items:
            metrics = pipeline.metrics()
            if metrics is None:
                continue
            entry: dict[str, Any] = {
                "config": key.partition("#")[0],
                "dialect": pipeline.dialect,
                "parameter_style": pipeline.parameter_style,
            }
            entry.update(metrics)
            snapshots.append(entry)
        return snapshots

    def _reset_locked(self) -> None:
        for pipeline in self._pipelines.values():
            pipeline._evicted = True
            pipeline.config._cached_pipeline = None
            pipeline.config._cached_pipeline_epoch = 0
            pipeline.reset()
        self._pipelines.clear()
        self._epoch = _allocate_pipeline_epoch()

    def _resolve_pipeline(self, base_key: str, config: "StatementConfig", record_metrics: bool) -> "_StatementPipeline":
        with self._lock:
            slot_key = base_key
            collision_index = 0
            while True:
                existing = self._pipelines.get(slot_key)
                if existing is None:
                    break
                if self._matches_pipeline_config(existing.config, config):
                    self._pipelines.move_to_end(slot_key)
                    config._cached_pipeline = existing
                    config._cached_pipeline_epoch = self._epoch
                    return existing
                collision_index += 1
                slot_key = f"{base_key}#{collision_index}"
            pipeline = _StatementPipeline(
                config, self._pipeline_cache_size, self._pipeline_parse_cache_size, self._cache_enabled, record_metrics
            )
            if len(self._pipelines) >= self._max_pipelines:
                _, evicted = self._pipelines.popitem(last=False)
                evicted._evicted = True
                evicted.config._cached_pipeline = None
                evicted.config._cached_pipeline_epoch = 0
            self._pipelines[slot_key] = pipeline
            config._cached_pipeline = pipeline
            config._cached_pipeline_epoch = self._epoch
            return pipeline

    @staticmethod
    def _fingerprint_config(config: "StatementConfig") -> str:
        is_frozen = config._is_frozen
        if is_frozen:
            cached = config._fingerprint_cache
            if cached is not None:
                return cached

        config_hash = hash(config)
        converter_type = type(config.parameter_converter) if config.parameter_converter else None
        validator_type = type(config.parameter_validator) if config.parameter_validator else None
        supplement = (converter_type, validator_type)
        fingerprint = hashlib.blake2b(repr((config_hash, supplement)).encode(), digest_size=8).hexdigest()
        full_fingerprint = f"pipeline::{fingerprint}"

        if is_frozen:
            config._fingerprint_cache = full_fingerprint

        return full_fingerprint

    @staticmethod
    def _matches_pipeline_config(cached_config: "StatementConfig", config: "StatementConfig") -> bool:
        if cached_config is config:
            return True
        if cached_config != config:
            return False
        return type(cached_config.parameter_converter) is type(config.parameter_converter) and type(
            cached_config.parameter_validator
        ) is type(config.parameter_validator)


def compile_with_pipeline(
    config: "StatementConfig",
    sql: str,
    parameters: Any,
    is_many: bool = False,
    expression: "exp.Expr | None" = None,
    param_fingerprint: "Any | None" = None,
) -> "CompiledSQL":
    return _PIPELINE_REGISTRY.compile(
        config, sql, parameters, is_many=is_many, expression=expression, param_fingerprint=param_fingerprint
    )


def resolve_pipeline_processor(config: "StatementConfig") -> "SQLProcessor | None":
    """Return the cached ``SQLProcessor`` for ``config``, or ``None`` if metrics are active."""
    return _PIPELINE_REGISTRY.resolve_processor(config)


def reset_statement_pipeline_cache() -> None:
    _PIPELINE_REGISTRY.reset()


def configure_statement_pipeline_cache(cache_size: int, parse_cache_size: int, cache_enabled: bool) -> None:
    _PIPELINE_REGISTRY.configure_cache(cache_size, parse_cache_size, cache_enabled)


def get_statement_pipeline_metrics() -> "list[dict[str, Any]]":
    return _PIPELINE_REGISTRY.metrics()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class _StatementPipeline:
    __slots__ = ("_evicted", "_metrics", "_metrics_lock", "_processor", "config", "dialect", "parameter_style")

    def __init__(
        self,
        config: "StatementConfig",
        cache_size: int,
        parse_cache_size: int,
        cache_enabled: bool,
        record_metrics: bool,
    ) -> None:
        self.config: Final[StatementConfig] = config
        self._processor: Final[SQLProcessor] = SQLProcessor(
            config,
            max_cache_size=cache_size,
            parse_cache_size=parse_cache_size,
            parameter_cache_size=parse_cache_size,
            validator_cache_size=parse_cache_size,
            cache_enabled=cache_enabled,
        )
        self.dialect: Final[str] = str(config.dialect) if config.dialect else "default"
        parameter_style = config.parameter_config.default_parameter_style
        self.parameter_style: Final[str] = parameter_style.value if parameter_style else "unknown"
        self._metrics: Final[dict[str, int] | None] = dict.fromkeys(_METRIC_KEYS, 0) if record_metrics else None
        self._metrics_lock: Final[Any | None] = _Lock() if record_metrics else None
        self._evicted: bool = False

    def compile(
        self,
        sql: str,
        parameters: Any,
        is_many: bool,
        record_metrics: bool,
        expression: "exp.Expr | None" = None,
        param_fingerprint: "Any | None" = None,
    ) -> "CompiledSQL":
        result = self._processor.compile(
            sql, parameters, is_many=is_many, expression=expression, param_fingerprint=param_fingerprint
        )
        if record_metrics:
            values = self._metrics
            lock = self._metrics_lock
            if values is not None and lock is not None:
                stats = self._processor.cache_stats
                with lock:
                    for key in _METRIC_KEYS:
                        values[key] = stats.get(key, 0)
        return result

    def reset(self) -> None:
        self._processor.clear_cache()
        values = self._metrics
        lock = self._metrics_lock
        if values is not None and lock is not None:
            with lock:
                for key in _METRIC_KEYS:
                    values[key] = 0

    def metrics(self) -> "dict[str, int] | None":
        values = self._metrics
        lock = self._metrics_lock
        if values is None or lock is None:
            return None
        with lock:
            return values.copy()


def _allocate_pipeline_epoch() -> int:
    global _NEXT_PIPELINE_EPOCH
    with _PIPELINE_EPOCH_LOCK:
        epoch = _NEXT_PIPELINE_EPOCH
        _NEXT_PIPELINE_EPOCH += 1
        return epoch


def _is_truthy(value: "str | None") -> bool:
    return bool(value and value.strip().lower() in {"1", "true", "yes", "on"})


_PIPELINE_REGISTRY: Final["StatementPipelineRegistry"] = StatementPipelineRegistry()
_RECORD_PIPELINE_METRICS: Final[bool] = _is_truthy(os.environ.get(DEBUG_ENV_FLAG))
