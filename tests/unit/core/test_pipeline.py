"""Unit tests for the shared statement pipeline registry."""

import copy
import importlib
import pickle
import threading
from concurrent.futures import ThreadPoolExecutor
from typing import Any, cast
from unittest.mock import patch

import pytest

import sqlspec.core._pipeline as pipeline_module
import sqlspec.core.parameters._processor as processor_module
from sqlspec.core import (
    SQL,
    CacheConfig,
    clear_all_caches,
    get_cache_config,
    get_pipeline_metrics,
    reset_pipeline_registry,
    update_cache_config,
)
from sqlspec.core._pipeline import StatementPipelineRegistry, reset_statement_pipeline_cache, resolve_pipeline_processor
from sqlspec.core.compiler import SQLProcessor
from sqlspec.core.parameters import ParameterConverter, ParameterStyle, ParameterStyleConfig, ParameterValidator
from sqlspec.core.parameters._transformers import build_literal_inlining_transform, build_null_pruning_transform
from sqlspec.core.parameters._types import _TupleAdapter
from sqlspec.core.statement import StatementConfig, get_default_config
from sqlspec.core.type_converter import (
    build_json_list_converter,
    build_json_tuple_converter,
    build_nested_decimal_normalizer,
)
from sqlspec.exceptions import MissingDependencyError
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


def _sample_serializer(value: object) -> str:
    return repr(value)


def _alternate_serializer(value: object) -> str:
    return str(value)


def _build_wrapper_samples(wrapper_kind: str) -> tuple[object, object, object]:
    if wrapper_kind == "tuple_adapter":
        return (
            _TupleAdapter(_sample_serializer, True),
            _TupleAdapter(_sample_serializer, True),
            _TupleAdapter(_sample_serializer, False),
        )
    if wrapper_kind == "null_pruning":
        first = build_null_pruning_transform(dialect="postgres")
        return first, copy.deepcopy(first), build_null_pruning_transform(dialect="sqlite")
    if wrapper_kind == "literal_inlining":
        return (
            build_literal_inlining_transform(json_serializer=_sample_serializer),
            build_literal_inlining_transform(json_serializer=_sample_serializer),
            build_literal_inlining_transform(json_serializer=_alternate_serializer),
        )
    if wrapper_kind == "json_list":
        return (
            build_json_list_converter(_sample_serializer, preserve_arrays=True),
            build_json_list_converter(_sample_serializer, preserve_arrays=True),
            build_json_list_converter(_sample_serializer, preserve_arrays=False),
        )
    if wrapper_kind == "json_tuple":
        return (
            build_json_tuple_converter(_sample_serializer, preserve_arrays=False),
            build_json_tuple_converter(_sample_serializer, preserve_arrays=False),
            build_json_tuple_converter(_sample_serializer, preserve_arrays=True),
        )
    if wrapper_kind == "decimal_normalizer":
        return (
            build_nested_decimal_normalizer(mode="string"),
            build_nested_decimal_normalizer(mode="string"),
            build_nested_decimal_normalizer(mode="float"),
        )
    pytest.importorskip("snowflake.connector")
    from sqlspec.adapters.snowflake.core import _SnowflakeTupleConverter

    return (
        _SnowflakeTupleConverter(_sample_serializer),
        _SnowflakeTupleConverter(_sample_serializer),
        _SnowflakeTupleConverter(_alternate_serializer),
    )


@pytest.mark.parametrize(
    "wrapper_kind",
    [
        "tuple_adapter",
        "null_pruning",
        "literal_inlining",
        "json_list",
        "json_tuple",
        "decimal_normalizer",
        "snowflake_tuple",
    ],
)
def test_callable_wrappers_support_value_equality_hashing_and_pickle(wrapper_kind: str) -> None:
    """All 7 parameter callable wrappers implement value equality, hashing, and pickle/deepcopy."""
    first, second, different = _build_wrapper_samples(wrapper_kind)

    assert first is not second
    assert first == second
    assert hash(first) == hash(second)
    assert first != different
    assert first != object()
    assert copy.deepcopy(first) == first
    assert pickle.loads(pickle.dumps(first)) == first


def test_parameter_style_config_equality_and_ast_transformer_bypass() -> None:
    """Equivalent ParameterStyleConfigs share one pipeline while ast_transformer bypasses L1 QueryCache."""
    ast_a = build_null_pruning_transform(dialect="postgres")
    ast_b = copy.deepcopy(ast_a)
    assert ast_a is not ast_b
    param_a = ParameterStyleConfig(ParameterStyle.NUMERIC, ast_transformer=ast_a).with_json_serializers(
        _sample_serializer
    )
    param_b = ParameterStyleConfig(ParameterStyle.NUMERIC, ast_transformer=ast_b).with_json_serializers(
        _sample_serializer
    )
    cfg_a = StatementConfig(dialect="postgres", parameter_config=param_a)
    cfg_b = StatementConfig(dialect="postgres", parameter_config=param_b)

    assert param_a == param_b
    assert hash(param_a) == hash(param_b)
    assert cfg_a == cfg_b
    assert hash(cfg_a) == hash(cfg_b)
    assert cfg_a._has_uncacheable_transformers is True

    registry = StatementPipelineRegistry()
    registry.compile(cfg_a, "SELECT $1", [1])
    registry.compile(cfg_b, "SELECT $1", [2])
    assert len(registry._pipelines) == 1


def test_type_coercion_dispatcher_shared_for_equivalent_wrappers() -> None:
    """_TYPE_COERCION_DISPATCHERS reuses a single dispatcher across equivalent callable wrapper maps."""
    clear_all_caches()
    fallbacks_a = processor_module.type_coercion_fallbacks({
        list: build_json_list_converter(_sample_serializer),
        tuple: build_json_tuple_converter(_sample_serializer),
    })
    fallbacks_b = processor_module.type_coercion_fallbacks({
        list: build_json_list_converter(_sample_serializer),
        tuple: build_json_tuple_converter(_sample_serializer),
    })

    dispatcher_a = processor_module.type_coercion_dispatcher(fallbacks_a)
    dispatcher_b = processor_module.type_coercion_dispatcher(fallbacks_b)

    assert dispatcher_a is dispatcher_b
    assert len(processor_module._TYPE_COERCION_DISPATCHERS) == 1


_ALL_ADAPTER_NAMES: tuple[str, ...] = (
    "adbc",
    "aiomysql",
    "aiosqlite",
    "arrow_odbc",
    "asyncmy",
    "asyncpg",
    "bigquery",
    "cockroach_asyncpg",
    "cockroach_psycopg",
    "databricks",
    "db2",
    "duckdb",
    "mssql_python",
    "mysqlconnector",
    "oracledb",
    "pg8000",
    "psqlpy",
    "psycopg",
    "pydrda",
    "pymssql",
    "pymysql",
    "snowflake",
    "spanner",
    "sqlanywhere",
    "sqlite",
    "sybase",
    "teradata",
)


@pytest.mark.parametrize("adapter_name", _ALL_ADAPTER_NAMES)
@pytest.mark.parametrize("use_custom_serializer", [False, True], ids=["default", "custom_json"])
def test_all_adapters_share_pipeline_for_repeated_config_creation(
    adapter_name: str, use_custom_serializer: bool
) -> None:
    """Every adapter produces value-equal configs that resolve to a single _StatementPipeline."""
    try:
        core_mod = importlib.import_module(f"sqlspec.adapters.{adapter_name}.core")
    except (ImportError, MissingDependencyError, OSError) as exc:
        pytest.skip(f"{adapter_name} driver unavailable: {exc}")

    base_config = getattr(core_mod, "default_statement_config", None)
    if base_config is None:
        base_factory = cast(
            "Any", getattr(core_mod, "get_statement_config", None) or getattr(core_mod, "build_statement_config", None)
        )
        assert callable(base_factory)
        base_config = base_factory("sqlite") if adapter_name == "adbc" else base_factory()
    resolved_base = cast("StatementConfig", base_config)

    apply_fn: Any = getattr(core_mod, "apply_driver_features", None)
    features = {"json_serializer": _sample_serializer} if use_custom_serializer else {}
    if callable(apply_fn):
        res_a = cast("tuple[StatementConfig, Any]", apply_fn(resolved_base, features))
        res_b = cast("tuple[StatementConfig, Any]", apply_fn(resolved_base, features))
        cfg_a = res_a[0]
        cfg_b = res_b[0]
    elif use_custom_serializer:
        cfg_a = resolved_base.replace(
            parameter_config=resolved_base.parameter_config.with_json_serializers(_sample_serializer)
        )
        cfg_b = resolved_base.replace(
            parameter_config=resolved_base.parameter_config.with_json_serializers(_sample_serializer)
        )
    else:
        cfg_a = resolved_base.replace()
        cfg_b = resolved_base.replace()

    assert cfg_a == cfg_b
    assert hash(cfg_a) == hash(cfg_b)
    registry = StatementPipelineRegistry()
    assert registry._fingerprint_config(cfg_a) == registry._fingerprint_config(cfg_b)
    proc_a = registry.resolve_processor(cfg_a)
    proc_b = registry.resolve_processor(cfg_b)
    assert proc_a is proc_b
    assert len(registry._pipelines) == 1


@pytest.mark.parametrize(
    "adbc_dialect", ["duckdb", "postgres", "sqlite", "snowflake", "mssql", "oracle", "db2", "teradata"]
)
def test_adbc_all_dialects_share_pipeline_across_configs(adbc_dialect: str) -> None:
    """Every ADBC dialect produces repeatable hashes and shares one _StatementPipeline."""
    pytest.importorskip("adbc_driver_manager")
    from sqlspec.adapters.adbc.core import apply_driver_features, get_statement_config

    cfg_a, _ = apply_driver_features(get_statement_config(adbc_dialect), {"json_serializer": _sample_serializer})
    cfg_b, _ = apply_driver_features(get_statement_config(adbc_dialect), {"json_serializer": _sample_serializer})

    assert cfg_a == cfg_b
    assert hash(cfg_a) == hash(cfg_b)
    registry = StatementPipelineRegistry()
    assert registry.resolve_processor(cfg_a) is registry.resolve_processor(cfg_b)
    assert len(registry._pipelines) == 1


def _metrics_after_compiles(count: int) -> "list[dict[str, int]]":
    reset_pipeline_registry()
    for _ in range(count):
        SQL("SELECT 1").compile()
    return get_pipeline_metrics()


@requires_interpreted
def test_cache_config_sizes_reach_pipeline_processor() -> None:
    """sql_cache_size and fragment_cache_size size the processor's compiled and parse caches."""
    original = get_cache_config()
    try:
        with patch.object(pipeline_module, "_RECORD_PIPELINE_METRICS", True):
            update_cache_config(CacheConfig(sql_cache_size=7, fragment_cache_size=11))
            metrics = _metrics_after_compiles(2)
    finally:
        update_cache_config(original)
    assert len(metrics) == 1
    entry = metrics[0]
    assert entry["max_size"] == 7
    assert entry["parse_max_size"] == 11
    assert entry["parameter_max_size"] == 11
    assert entry["validator_max_size"] == 11
    assert entry["hits"] == 1


@requires_interpreted
def test_compiled_cache_disabled_zeroes_pipeline_caches() -> None:
    """compiled_cache_enabled=False disables compiled caching and empties the parse cache."""
    original = get_cache_config()
    try:
        with patch.object(pipeline_module, "_RECORD_PIPELINE_METRICS", True):
            update_cache_config(CacheConfig(compiled_cache_enabled=False))
            metrics = _metrics_after_compiles(2)
    finally:
        update_cache_config(original)
    entry = metrics[0]
    assert entry["max_size"] == 0
    assert entry["parse_max_size"] == 0
    assert entry["hits"] == 0
    assert entry["misses"] == 0


@requires_patchable_internals
def test_get_default_config_freezes_before_publish_under_concurrency() -> None:
    """Concurrent get_default_config() callers always observe the same frozen singleton."""
    import sqlspec.core.statement as statement_module

    original = statement_module._DEFAULT_CONFIG
    worker_count = 16
    barrier = threading.Barrier(worker_count)

    def _fetch() -> tuple[StatementConfig, bool]:
        barrier.wait()
        cfg = get_default_config()
        return cfg, cfg._is_frozen

    try:
        statement_module._DEFAULT_CONFIG = None
        with ThreadPoolExecutor(max_workers=worker_count) as pool:
            results = list(pool.map(lambda _: _fetch(), range(worker_count)))
    finally:
        statement_module._DEFAULT_CONFIG = original

    configs = [cfg for cfg, _ in results]
    frozen_flags = [is_frozen for _, is_frozen in results]
    assert all(frozen_flags)
    assert all(cfg is configs[0] for cfg in configs)
