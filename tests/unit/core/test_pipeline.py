# pyright: reportPrivateUsage = false
"""Unit tests for the shared statement pipeline registry."""

from unittest.mock import patch

import sqlspec.core._pipeline as pipeline_module
from sqlspec.core import SQL, get_pipeline_metrics, reset_pipeline_registry
from sqlspec.core._pipeline import StatementPipelineRegistry, reset_statement_pipeline_cache, resolve_pipeline_processor
from sqlspec.core.compiler import SQLProcessor
from sqlspec.core.parameters import ParameterConverter, ParameterStyle, ParameterStyleConfig, ParameterValidator
from sqlspec.core.statement import StatementConfig
from tests.conftest import requires_interpreted, requires_patchable_internals


def test_record_pipeline_metrics_constant_is_bool() -> None:
    assert isinstance(getattr(pipeline_module, "_RECORD_PIPELINE_METRICS", None), bool)


def test_os_getenv_not_called_during_compile() -> None:
    registry = StatementPipelineRegistry()
    config = StatementConfig()

    with patch("os.getenv") as mock_getenv:
        registry.compile(config, "SELECT 1", {})

    mock_getenv.assert_not_called()


def test_os_getenv_not_called_during_metrics() -> None:
    registry = StatementPipelineRegistry()

    with patch("os.getenv") as mock_getenv:
        registry.metrics()

    mock_getenv.assert_not_called()


@requires_patchable_internals
def test_record_pipeline_metrics_patch_controls_metrics_output() -> None:
    with patch.object(pipeline_module, "_RECORD_PIPELINE_METRICS", True):
        reset_pipeline_registry()
        SQL("SELECT 42").compile()
        SQL("SELECT 42").compile()
        metrics = get_pipeline_metrics()

    reset_pipeline_registry()
    assert metrics
    assert sum(entry.get("hits", 0) for entry in metrics) >= 1


def test_fingerprint_cache_uses_cached_slot_value() -> None:
    registry = StatementPipelineRegistry()
    config = StatementConfig()
    config.freeze()

    first_fingerprint = registry._fingerprint_config(config)
    assert first_fingerprint.startswith("pipeline::")
    assert config._fingerprint_cache == first_fingerprint

    with patch("hashlib.blake2b") as mock_blake2b:
        second_fingerprint = registry._fingerprint_config(config)

    mock_blake2b.assert_not_called()
    assert second_fingerprint == first_fingerprint


def test_pipeline_compile_freezes_config_before_fingerprinting() -> None:
    registry = StatementPipelineRegistry()
    config = StatementConfig()

    registry.compile(config, "SELECT 1", {})

    assert config._is_frozen is True
    assert config._fingerprint_cache is not None


def test_fingerprint_cache_does_not_mutate_unfrozen_config() -> None:
    registry = StatementPipelineRegistry()
    config = StatementConfig()

    first_fingerprint = registry._fingerprint_config(config)

    assert first_fingerprint.startswith("pipeline::")
    assert config._fingerprint_cache is None


@requires_interpreted
def test_fingerprint_uses_config_hash_plus_unhashed_parameter_discriminators() -> None:
    """Parameter converter type and parameter-level transformer identity remain discriminators."""
    registry = StatementPipelineRegistry()

    class ConverterA(ParameterConverter):
        pass

    class ConverterB(ParameterConverter):
        pass

    def transformer_a(value: object) -> object:
        return value

    def transformer_b(value: object) -> object:
        return value

    validator = ParameterValidator()
    converter_a_config = StatementConfig(parameter_converter=ConverterA(validator), parameter_validator=validator)
    converter_b_config = StatementConfig(parameter_converter=ConverterB(validator), parameter_validator=validator)
    transformer_a_config = StatementConfig(
        parameter_config=converter_a_config.parameter_config.replace(output_transformer=transformer_a)
    )
    transformer_b_config = StatementConfig(
        parameter_config=converter_a_config.parameter_config.replace(output_transformer=transformer_b)
    )

    assert registry._fingerprint_config(converter_a_config) != registry._fingerprint_config(converter_b_config)
    assert registry._fingerprint_config(transformer_a_config) != registry._fingerprint_config(transformer_b_config)


def test_fingerprint_distinguishes_type_coercion_map_callables() -> None:
    """Distinct coercion callables under the same key types produce distinct hashes and fingerprints."""
    registry = StatementPipelineRegistry()
    config_a = StatementConfig(
        parameter_config=ParameterStyleConfig(ParameterStyle.QMARK, type_coercion_map={int: str})
    )
    config_b = StatementConfig(
        parameter_config=ParameterStyleConfig(ParameterStyle.QMARK, type_coercion_map={int: repr})
    )

    assert hash(config_a.parameter_config) != hash(config_b.parameter_config)
    assert hash(config_a) != hash(config_b)
    assert registry._fingerprint_config(config_a) != registry._fingerprint_config(config_b)


@requires_patchable_internals
def test_pipeline_collision_fallback_isolates_configs_and_transformers() -> None:
    """Identical pipeline fingerprints with unequal configs or transformer identities must not cross-wire."""
    registry = StatementPipelineRegistry()

    def transform_a(sql: str, params: object) -> "tuple[str, object]":
        return f"{sql} /* a */", params

    def transform_b(sql: str, params: object) -> "tuple[str, object]":
        return f"{sql} /* b */", params

    config_a = StatementConfig(
        dialect="sqlite", parameter_config=ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=transform_a)
    )
    config_b = StatementConfig(
        dialect="postgres",
        parameter_config=ParameterStyleConfig(ParameterStyle.NUMERIC, output_transformer=transform_b),
    )

    with patch.object(StatementPipelineRegistry, "_fingerprint_config", return_value="pipeline::collision"):
        compiled_a1 = registry.compile(config_a, "SELECT ?", [1])
        compiled_b1 = registry.compile(config_b, "SELECT $1", [2])
        compiled_a2 = registry.compile(config_a, "SELECT ?", [3])
        compiled_b2 = registry.compile(config_b, "SELECT $1", [4])

    assert compiled_a1.compiled_sql == "SELECT ? /* a */"
    assert compiled_a2.compiled_sql == "SELECT ? /* a */"
    assert compiled_b1.compiled_sql == "SELECT $1 /* b */"
    assert compiled_b2.compiled_sql == "SELECT $1 /* b */"


def test_pipeline_retains_strong_config_reference() -> None:
    """Cached pipelines retain the StatementConfig instance alongside its transformers."""
    registry = StatementPipelineRegistry()

    def transform(sql: str, params: object) -> "tuple[str, object]":
        return sql, params

    config = StatementConfig(parameter_config=ParameterStyleConfig(ParameterStyle.QMARK, output_transformer=transform))
    registry.compile(config, "SELECT ?", [1])
    pipeline = next(iter(registry._pipelines.values()))
    assert pipeline.config is config
    assert pipeline.config.parameter_config.output_transformer is transform


def test_resolve_pipeline_processor_caches_and_resets() -> None:
    reset_statement_pipeline_cache()
    config = StatementConfig(dialect="sqlite")

    first = resolve_pipeline_processor(config)
    second = resolve_pipeline_processor(config)

    assert isinstance(first, SQLProcessor)
    assert first is second
    assert config._cached_pipeline is not None
    assert config._cached_pipeline_epoch > 0

    reset_statement_pipeline_cache()
    assert config._cached_pipeline is None
    assert config._cached_pipeline_epoch == 0

    third = resolve_pipeline_processor(config)
    assert isinstance(third, SQLProcessor)
    assert third is not first


def test_resolve_processor_invalidates_on_lru_eviction() -> None:
    registry = StatementPipelineRegistry(max_pipelines=1)
    config_a = StatementConfig(dialect="sqlite")
    config_a_alias = StatementConfig(dialect="sqlite")
    config_b = StatementConfig(dialect="postgres")

    proc_a1 = registry.resolve_processor(config_a)
    proc_a_alias = registry.resolve_processor(config_a_alias)
    assert proc_a1 is not None
    assert proc_a_alias is proc_a1

    proc_b = registry.resolve_processor(config_b)
    assert proc_b is not None
    assert proc_b is not proc_a1
    assert config_a._cached_pipeline is None
    assert config_a._cached_pipeline_epoch == 0

    proc_a2 = registry.resolve_processor(config_a)
    assert proc_a2 is not None
    assert proc_a2 is not proc_a1

    registry.resolve_processor(config_b)
    proc_a_alias_after_evict = registry.resolve_processor(config_a_alias)
    assert proc_a_alias_after_evict is not None
    assert proc_a_alias_after_evict is not proc_a1


@requires_patchable_internals
def test_resolve_pipeline_processor_returns_none_when_metrics_enabled() -> None:
    config = StatementConfig(dialect="sqlite")
    with patch.object(pipeline_module, "_RECORD_PIPELINE_METRICS", True):
        assert resolve_pipeline_processor(config) is None
        registry = StatementPipelineRegistry()
        assert registry.resolve_processor(config) is None
