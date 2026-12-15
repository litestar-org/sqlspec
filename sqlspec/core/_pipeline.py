"""Shared statement pipeline registry and instrumentation."""

import contextlib
import hashlib
import os
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Final, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.core.compiler import CompiledSQL, SQLProcessor
from sqlspec.core.parameters._types import hash_callable

if TYPE_CHECKING:
    import sqlglot.expressions as exp

    from sqlspec.core.statement import StatementConfig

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


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class StatementPipelineRegistry:
    __slots__ = (
        "_cache_enabled",
        "_epoch",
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
                return cast(
                    "CompiledSQL",
                    cached_pipeline.compile(
                        sql,
                        parameters,
                        is_many,
                        record_metrics,
                        expression=expression,
                        param_fingerprint=param_fingerprint,
                    ),
                )

        if not getattr(config, "_is_frozen", False):
            config.freeze()
        base_key = self._fingerprint_config(config)
        pipeline = self._resolve_pipeline(base_key, config, record_metrics)
        config._cached_pipeline = pipeline
        config._cached_pipeline_epoch = self._epoch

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
                return cast("SQLProcessor", cached_pipeline._processor)

        if not getattr(config, "_is_frozen", False):
            config.freeze()
        base_key = self._fingerprint_config(config)
        pipeline = self._resolve_pipeline(base_key, config, False)
        config._cached_pipeline = pipeline
        config._cached_pipeline_epoch = self._epoch
        return pipeline._processor

    def reset(self) -> None:
        for pipeline in self._pipelines.values():
            pipeline._evicted = True
            pipeline.config._cached_pipeline = None
            pipeline.config._cached_pipeline_epoch = 0
            pipeline.reset()
        self._pipelines.clear()
        self._epoch = _allocate_pipeline_epoch()

    def configure_cache(self, cache_size: int, parse_cache_size: int, cache_enabled: bool) -> None:
        self._pipeline_cache_size = max(cache_size, 0)
        self._pipeline_parse_cache_size = max(parse_cache_size, 0)
        self._cache_enabled = cache_enabled
        self.reset()

    def metrics(self) -> "list[dict[str, Any]]":
        if not _RECORD_PIPELINE_METRICS:
            return []

        snapshots: list[dict[str, Any]] = []
        for key, pipeline in self._pipelines.items():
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

    def _resolve_pipeline(self, base_key: str, config: "StatementConfig", record_metrics: bool) -> "_StatementPipeline":
        slot_key = base_key
        collision_index = 0
        while True:
            existing = self._pipelines.get(slot_key)
            if existing is None:
                break
            if self._matches_pipeline_config(existing.config, config):
                self._pipelines.move_to_end(slot_key)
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
        return pipeline

    @staticmethod
    def _fingerprint_config(config: "Any") -> str:
        is_frozen = bool(getattr(config, "_is_frozen", False))
        if is_frozen:
            try:
                cached = config._fingerprint_cache  # pyright: ignore[reportPrivateUsage]
                if isinstance(cached, str):
                    return cached
            except AttributeError:
                pass

        config_hash = hash(config)
        param_config = config.parameter_config
        converter_type = type(config.parameter_converter) if config.parameter_converter else None
        validator_type = type(config.parameter_validator) if config.parameter_validator else None
        param_output_transformer_hash = (
            hash_callable(param_config.output_transformer) if param_config.output_transformer is not None else None
        )
        param_ast_transformer_hash = (
            hash_callable(param_config.ast_transformer) if param_config.ast_transformer is not None else None
        )
        supplement = (converter_type, validator_type, param_output_transformer_hash, param_ast_transformer_hash)
        fingerprint = hashlib.blake2b(repr((config_hash, supplement)).encode(), digest_size=8).hexdigest()
        full_fingerprint = f"pipeline::{fingerprint}"

        if is_frozen:
            with contextlib.suppress(AttributeError):
                config._fingerprint_cache = full_fingerprint  # pyright: ignore[reportPrivateUsage]

        return full_fingerprint

    @staticmethod
    def _matches_pipeline_config(cached_config: "StatementConfig", config: "StatementConfig") -> bool:
        if cached_config is config:
            return True
        if cached_config != config:
            return False
        cached_params = cached_config.parameter_config
        target_params = config.parameter_config
        return (
            type(cached_config.parameter_converter) is type(config.parameter_converter)
            and type(cached_config.parameter_validator) is type(config.parameter_validator)
            and bool(cached_params.output_transformer == target_params.output_transformer)
            and bool(cached_params.ast_transformer == target_params.ast_transformer)
            and bool(cached_config.output_transformer == config.output_transformer)
        )


def compile_with_pipeline(
    config: "Any",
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
    __slots__ = ("_evicted", "_metrics", "_processor", "config", "dialect", "parameter_style")

    def __init__(
        self,
        config: "StatementConfig",
        cache_size: int,
        parse_cache_size: int,
        cache_enabled: bool,
        record_metrics: bool,
    ) -> None:
        self.config = config
        self._processor = SQLProcessor(
            config,
            max_cache_size=cache_size,
            parse_cache_size=parse_cache_size,
            parameter_cache_size=parse_cache_size,
            validator_cache_size=parse_cache_size,
            cache_enabled=cache_enabled,
        )
        self.dialect = str(config.dialect) if config.dialect else "default"
        parameter_style = config.parameter_config.default_parameter_style
        self.parameter_style = parameter_style.value if parameter_style else "unknown"
        self._metrics: dict[str, int] | None = dict.fromkeys(_METRIC_KEYS, 0) if record_metrics else None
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
            if values is not None:
                stats = self._processor.cache_stats
                for key in _METRIC_KEYS:
                    values[key] = stats.get(key, 0)
        return result

    def reset(self) -> None:
        self._processor.clear_cache()
        values = self._metrics
        if values is not None:
            for key in _METRIC_KEYS:
                values[key] = 0

    def metrics(self) -> "dict[str, int] | None":
        if self._metrics is None:
            return None
        return self._metrics.copy()


def _allocate_pipeline_epoch() -> int:
    global _NEXT_PIPELINE_EPOCH
    epoch = _NEXT_PIPELINE_EPOCH
    _NEXT_PIPELINE_EPOCH += 1
    return epoch


def _is_truthy(value: "str | None") -> bool:
    return bool(value and value.strip().lower() in {"1", "true", "yes", "on"})


_PIPELINE_REGISTRY: "StatementPipelineRegistry" = StatementPipelineRegistry()
_RECORD_PIPELINE_METRICS: Final[bool] = _is_truthy(os.environ.get(DEBUG_ENV_FLAG))
