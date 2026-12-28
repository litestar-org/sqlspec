"""Unit tests for the sqlspec.core.parameters module."""

import threading
from collections import UserList
from collections.abc import Callable, Sequence
from datetime import UTC, datetime
from decimal import Decimal
from importlib import import_module
from typing import Any
from uuid import UUID

import pytest
import sqlglot

from sqlspec.core import (
    DriverParameterProfile,
    ParameterConverter,
    ParameterInfo,
    ParameterProcessor,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    TypedParameter,
    replace_placeholders_with_literals,
)
from sqlspec.core.parameters import _converter as _converter_module
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.core.parameters import _types as _types_module
from sqlspec.exceptions import SQLSpecError

asyncpg_driver_profile: DriverParameterProfile | None
try:
    from sqlspec.adapters.asyncpg.core import driver_profile as _asyncpg_driver_profile
except ImportError:
    asyncpg_driver_profile = None
else:
    asyncpg_driver_profile = _asyncpg_driver_profile

psycopg_driver_profile: DriverParameterProfile | None
try:
    from sqlspec.adapters.psycopg.core import driver_profile as _psycopg_driver_profile
except ImportError:
    psycopg_driver_profile = None
else:
    psycopg_driver_profile = _psycopg_driver_profile

pymysql_driver_profile: DriverParameterProfile | None
try:
    from sqlspec.adapters.pymysql.core import driver_profile as _pymysql_driver_profile
except ImportError:
    pymysql_driver_profile = None
else:
    pymysql_driver_profile = _pymysql_driver_profile

_CONVERTER_COMPILED = (_converter_module.__file__ or "").endswith((".so", ".pyd"))

_ADAPTER_DRIVER_MODULES: "tuple[str, ...]" = (
    "sqlspec.adapters.adbc.driver",
    "sqlspec.adapters.aiosqlite.driver",
    "sqlspec.adapters.asyncmy.driver",
    "sqlspec.adapters.asyncpg.driver",
    "sqlspec.adapters.bigquery.driver",
    "sqlspec.adapters.cockroach_asyncpg.driver",
    "sqlspec.adapters.cockroach_psycopg.driver",
    "sqlspec.adapters.duckdb.driver",
    "sqlspec.adapters.mysqlconnector.driver",
    "sqlspec.adapters.oracledb.driver",
    "sqlspec.adapters.psqlpy.driver",
    "sqlspec.adapters.psycopg.driver",
    "sqlspec.adapters.pymysql.driver",
    "sqlspec.adapters.spanner.driver",
    "sqlspec.adapters.sqlite.driver",
)

for _module_name in _ADAPTER_DRIVER_MODULES:
    import_module(_module_name)


@pytest.fixture
def validator() -> ParameterValidator:
    """Create a ParameterValidator instance."""
    return ParameterValidator()


@pytest.fixture
def converter() -> ParameterConverter:
    """Create a ParameterConverter instance."""
    return ParameterConverter()


@pytest.fixture
def processor() -> ParameterProcessor:
    """Create a ParameterProcessor instance."""
    return ParameterProcessor()


def test_processor_native_dict_lru_skips_below_capacity_and_promotes_at_capacity() -> None:
    """Processor cache skips below-capacity reordering and promotes LRU hits at capacity."""
    processor = ParameterProcessor(cache_max_size=3)
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    sql_a = "SELECT 1 WHERE a = ?"
    sql_b = "SELECT 2 WHERE b = ?"
    sql_c = "SELECT 3 WHERE c = ?"
    sql_d = "SELECT 4 WHERE d = ?"

    processor.process(sql_a, (1,), config)
    processor.process(sql_b, (1,), config)
    assert processor.cache_stats()["size"] == 2
    assert [key[0] for key in processor._cache] == [sql_a, sql_b]

    processor.process(sql_a, (2,), config)
    assert processor.cache_stats()["hits"] == 1
    assert processor.cache_stats()["misses"] == 2
    assert [key[0] for key in processor._cache] == [sql_a, sql_b]

    processor.process(sql_c, (1,), config)
    assert processor.cache_stats()["size"] == 3
    assert [key[0] for key in processor._cache] == [sql_a, sql_b, sql_c]

    processor.process(sql_a, (3,), config)
    assert processor.cache_stats()["hits"] == 2
    assert [key[0] for key in processor._cache] == [sql_b, sql_c, sql_a]

    processor.process(sql_d, (1,), config)
    assert processor.cache_stats()["size"] == 3
    assert processor.cache_stats()["misses"] == 4
    assert [key[0] for key in processor._cache] == [sql_c, sql_a, sql_d]

    processor.process(sql_a, (4,), config)
    processor.process(sql_c, (4,), config)
    processor.process(sql_d, (4,), config)
    assert processor.cache_stats()["hits"] == 5
    assert processor.cache_stats()["misses"] == 4

    processor.process(sql_b, (4,), config)
    assert processor.cache_stats()["misses"] == 5


@pytest.mark.parametrize("arity", [1, 2, 3, 4, 5, 6, 7, 10])
def test_dict_to_tuple_extraction_arities_single_and_execute_many(arity: int) -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        strict_named_parameters=True,
    )
    keys = [f"k{idx}" for idx in range(arity)]
    placeholders = ", ".join(f":{key}" for key in keys)
    sql = f"INSERT INTO items VALUES ({placeholders})"

    single_row = {key: (None if idx == 0 else f"val-{idx}") for idx, key in enumerate(keys)}
    expected_single = tuple(single_row[key] for key in keys)
    cold_single = processor.process(sql, single_row, config)
    warm_single = processor.process(sql, single_row, config)
    assert cold_single.parameters == expected_single
    assert warm_single.parameters == expected_single

    many_rows = [
        {
            key: (None if row_idx > 0 and (row_idx + col_idx) % 5 == 0 else row_idx * 100 + col_idx)
            for col_idx, key in enumerate(keys)
        }
        for row_idx in range(100)
    ]
    expected_many = [tuple(row[key] for key in keys) for row in many_rows]
    cold_many = processor.process(sql, many_rows, config, is_many=True)
    warm_many = processor.process(sql, many_rows, config, is_many=True)
    assert cold_many.parameters == expected_many
    assert warm_many.parameters == expected_many

    missing_row = {key: idx for idx, key in enumerate(keys[:-1])} if arity > 1 else {"other_key": 0}
    bad_batch = [many_rows[0], missing_row]
    with pytest.raises(SQLSpecError, match="Missing named parameter"):
        processor.process(sql, bad_batch, config, is_many=True)

    fresh_processor = ParameterProcessor()
    with pytest.raises(SQLSpecError, match="Missing named parameter"):
        fresh_processor.process(sql, bad_batch, config, is_many=True)


def test_converter_execute_many_hoisted_sequence_plans_and_list_format() -> None:
    converter = ParameterConverter()
    named_sql, named_params = converter.convert_placeholder_style(
        "SELECT ?, ?", [(1, "a"), (2, "b"), (3, "c")], ParameterStyle.NAMED_COLON, is_many=True
    )
    assert named_sql == "SELECT :param_0, :param_1"
    assert named_params == [
        {"param_0": 1, "param_1": "a"},
        {"param_0": 2, "param_1": "b"},
        {"param_0": 3, "param_1": "c"},
    ]

    pos_sql, pos_params = converter.convert_placeholder_style(
        "SELECT $2, $1, $2", [(10, 20), (30, 40)], ParameterStyle.QMARK, is_many=True
    )
    assert pos_sql == "SELECT ?, ?, ?"
    assert pos_params == [(20, 10, 20), (40, 30, 40)]

    info = converter.validator.extract_parameters("SELECT :a, :b")
    as_lists = converter._convert_parameter_format(
        [{"a": 1, "b": 2}, {"a": 3, "b": 4}], info, ParameterStyle.QMARK, preserve_parameter_format=False, is_many=True
    )
    assert as_lists == [[1, 2], [3, 4]]


def test_fused_wrap_and_coerce_parity_and_typed_parameter_handler() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    naive_dt = datetime(2026, 6, 1, 12, 30, 0)
    aware_dt = datetime(2026, 6, 1, 12, 30, 0, tzinfo=UTC)

    def normalize_dt(value: datetime) -> datetime:
        if value.tzinfo is None:
            return value.replace(tzinfo=UTC)
        return value

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={UUID: str, datetime: normalize_dt, bool: lambda value: 1 if value else 0},
    )
    processor = ParameterProcessor()
    sql = "SELECT ?, ?, ?"

    cold = processor.process(sql, [uid, aware_dt, True], config, wrap_types=True)
    assert cold.parameters == [str(uid), aware_dt, 1]
    assert cold.applied_wrap_types is True
    assert cold.needs_coercion is True

    warm = processor.process(sql, [uid, naive_dt, False], config, wrap_types=True)
    assert warm.parameters == [str(uid), aware_dt, 0]
    assert processor.cache_stats()["hits"] == 1

    seen_typed: list[tuple[type, Any]] = []

    def handle_typed_param(tp: TypedParameter) -> str:
        seen_typed.append((tp.original_type, tp.value))
        return f"typed:{tp.original_type.__name__}:{tp.value}"

    tp_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={TypedParameter: handle_typed_param},
    )
    tp_processor = ParameterProcessor()
    tp_cold = tp_processor.process("SELECT ?, ?", [True, "test-token-placeholder"], tp_config, wrap_types=True)
    tp_warm = tp_processor.process("SELECT ?, ?", [False, "next-token-placeholder"], tp_config, wrap_types=True)
    assert tp_cold.parameters == ["typed:bool:True", "test-token-placeholder"]
    assert tp_warm.parameters == ["typed:bool:False", "next-token-placeholder"]
    assert seen_typed == [(bool, True), (bool, False)]


def test_needs_coercion_shortcut_and_in_place_coercion_map_mutation() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={UUID: str},
    )
    processor = ParameterProcessor()
    sql = "SELECT ?, ?"

    null_res = processor.process(sql, (None, 1), config, wrap_types=True)
    assert null_res.parameters == [None, 1]
    assert null_res.needs_coercion is False

    uid_res = processor.process(sql, (uid, 2), config, wrap_types=True)
    assert uid_res.parameters == [str(uid), 2]
    assert uid_res.needs_coercion is True

    plain_list = [10, "test-token-placeholder"]
    plain_res = processor.process(sql, plain_list, config, wrap_types=True)
    assert plain_res.needs_coercion is False
    assert plain_res.parameters is plain_list

    plain_warm = processor.process(sql, [11, "next-token-placeholder"], config, wrap_types=True)
    assert plain_warm.parameters == [11, "next-token-placeholder"]
    assert plain_warm.needs_coercion is False

    config.type_coercion_map[int] = lambda v: v * 2
    mutated_res = processor.process(sql, [10, "test-token-placeholder"], config, wrap_types=True)
    assert mutated_res.parameters == [20, "test-token-placeholder"]

    config.type_coercion_map[int] = lambda v: v + 5
    mutated_again = processor.process(sql, [10, "test-token-placeholder"], config, wrap_types=True)
    assert mutated_again.parameters == [15, "test-token-placeholder"]

    many_first = processor.process(
        "INSERT INTO t VALUES (?)", [(1,), (2,)], config.replace(type_coercion_map={Decimal: str}), is_many=True
    )
    assert many_first.needs_coercion is True
    many_hetero = processor.process(
        "INSERT INTO t VALUES (?)",
        [(3,), (Decimal("4.50"),)],
        config.replace(type_coercion_map={Decimal: str}),
        is_many=True,
    )
    assert many_hetero.parameters == [(3,), ("4.50",)]


@pytest.mark.parametrize(
    "target_style",
    [
        ParameterStyle.QMARK,
        ParameterStyle.NUMERIC,
        ParameterStyle.POSITIONAL_COLON,
        ParameterStyle.POSITIONAL_PYFORMAT,
        ParameterStyle.NAMED_COLON,
        ParameterStyle.NAMED_AT,
        ParameterStyle.NAMED_DOLLAR,
        ParameterStyle.NAMED_PYFORMAT,
    ],
)
@pytest.mark.parametrize("collect_metadata", [False, True])
def test_render_conversion_string_writer_and_fallback_parity(
    monkeypatch: pytest.MonkeyPatch, target_style: ParameterStyle, collect_metadata: bool
) -> None:
    converter = ParameterConverter()
    sql = (
        "SELECT * FROM users WHERE tenant_id = :tenant AND token = :token AND active = :active AND tenant_dup = :tenant"
    )
    param_info = converter.validator.extract_parameters(sql)
    has_librt = _converter_module._HAS_LIBRT_STRINGS

    def _info_tuples(infos: "list[ParameterInfo]") -> "list[tuple[str | None, ParameterStyle, int, int, str]]":
        return [(info.name, info.style, info.position, info.ordinal, info.placeholder_text) for info in infos]

    fallback_sql, fallback_info = converter._render_conversion_segments(
        sql, param_info, target_style, collect_metadata=collect_metadata
    )

    if not _CONVERTER_COMPILED:
        monkeypatch.setattr(_converter_module, "_HAS_LIBRT_STRINGS", False)
        routed_fallback_sql, routed_fallback_info = converter._render_conversion(
            sql, param_info, target_style, collect_metadata=collect_metadata
        )
        assert routed_fallback_sql == fallback_sql
        assert _info_tuples(routed_fallback_info) == _info_tuples(fallback_info)

    if not has_librt:
        pytest.skip("librt.strings not installed")

    if not _CONVERTER_COMPILED:
        monkeypatch.setattr(_converter_module, "_HAS_LIBRT_STRINGS", True)
    writer_sql, writer_info = converter._render_conversion(
        sql, param_info, target_style, collect_metadata=collect_metadata
    )

    assert writer_sql == fallback_sql
    assert _info_tuples(writer_info) == _info_tuples(fallback_info)


def test_validator_lru_skips_below_capacity_and_promotes_at_capacity() -> None:
    """Validator cache avoids below-capacity reordering and promotes LRU hits at capacity."""
    validator = ParameterValidator(cache_max_size=3)
    sql_a = "SELECT * FROM a WHERE id = ?"
    sql_b = "SELECT * FROM b WHERE id = ?"
    sql_c = "SELECT * FROM c WHERE id = ?"
    sql_d = "SELECT * FROM d WHERE id = ?"

    validator.extract_parameters(sql_a)
    validator.extract_parameters(sql_b)
    assert [key[0] for key in validator._parameter_cache] == [sql_a, sql_b]

    validator.extract_parameters(sql_a)
    assert validator.cache_stats()["hits"] == 1
    assert [key[0] for key in validator._parameter_cache] == [sql_a, sql_b]

    validator.extract_parameters(sql_c)
    assert [key[0] for key in validator._parameter_cache] == [sql_a, sql_b, sql_c]

    validator.extract_parameters(sql_a)
    assert validator.cache_stats()["hits"] == 2
    assert [key[0] for key in validator._parameter_cache] == [sql_b, sql_c, sql_a]

    validator.extract_parameters(sql_d)
    assert [key[0] for key in validator._parameter_cache] == [sql_c, sql_a, sql_d]
    assert validator.cache_stats()["misses"] == 4

    validator.extract_parameters(sql_b)
    assert validator.cache_stats()["misses"] == 5


def test_coercion_version_invalidates_on_mutation_and_replace_without_stale_aliasing() -> None:
    """Versioned coercion maps prevent stale (id, len) aliasing across mutations and .replace()."""
    raw_map: dict[type, Callable[[Any], Any]] = {int: lambda v: v + 1}
    first_fallbacks = _processor_module.type_coercion_fallbacks(raw_map)
    assert first_fallbacks[0][1](5) == 6

    raw_map[int] = lambda v: v + 10
    second_fallbacks = _processor_module.type_coercion_fallbacks(raw_map)
    assert second_fallbacks[0][1](5) == 15

    config_first = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map=raw_map,
    )
    raw_map[int] = lambda v: v + 100
    config_second = config_first.replace(type_coercion_map=raw_map)
    config_same_map = config_first.replace(preserve_parameter_format=False)

    processor = ParameterProcessor()
    sql = "SELECT ?, ?"
    assert processor.process(sql, [1, "a"], config_first).parameters == [11, "a"]
    assert processor.process(sql, [1, "a"], config_second).parameters == [101, "a"]
    assert processor.process(sql, [1, "a"], config_same_map).parameters == [11, "a"]

    base_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={UUID: str},
    )
    isolated_clone = base_config.replace(preserve_parameter_format=False)
    res_initial = processor.process(sql, [4, "x"], base_config)
    assert res_initial.parameters == [4, "x"]
    assert res_initial.needs_coercion is False

    base_config.type_coercion_map[int] = lambda v: v * 3
    assert processor.process(sql, [4, "x"], base_config).parameters == [12, "x"]
    assert processor.process(sql, [5, "y"], base_config).parameters == [15, "y"]
    assert processor.process(sql, [4, "x"], isolated_clone).parameters == [4, "x"]

    base_config.type_coercion_map |= {int: lambda v: v * 4}
    assert processor.process(sql, [4, "x"], base_config).parameters == [16, "x"]

    base_config.type_coercion_map.update({int: lambda v: v * 5})
    assert processor.process(sql, [4, "x"], base_config).parameters == [20, "x"]

    base_config.type_coercion_map.pop(int)
    assert processor.process(sql, [4, "x"], base_config).parameters == [4, "x"]

    base_config.type_coercion_map.setdefault(int, lambda v: v + 7)
    assert processor.process(sql, [4, "x"], base_config).parameters == [11, "x"]

    base_config.type_coercion_map.clear()
    assert processor.process(sql, [4, "x"], base_config).parameters == [4, "x"]

    base_config.type_coercion_map = {int: lambda v: v + 50}
    assert processor.process(sql, [4, "x"], base_config).parameters == [54, "x"]


def test_structural_fingerprint_fast_branches_and_dict_order_sensitivity() -> None:
    """1-, 2-, and 3-arg sequence paths match generic output while preserving dict order and is_many."""
    fp = _processor_module.structural_fingerprint

    assert fp({"a": 1, "b": "x"}) != fp({"b": "x", "a": 1})
    assert fp({"a": 1, "b": "x"}) == ("dict", ("a", "b"), (int, str))
    assert fp({"b": "x", "a": 1}) == ("dict", ("b", "a"), (str, int))

    samples: list[tuple[Any, ...]] = [(1,), (1, "a"), (1, "a", None), (1, "a", Decimal("2.5"), True)]
    for sample in samples:
        expected = ("seq", tuple(type(v) for v in sample))
        assert fp(sample) == expected
        assert fp(list(sample)) == expected
        assert fp(UserList(sample)) == expected

    two_rows = [(1, "a"), (2, "b")]
    three_rows = [(1, "a"), (2, "b"), (3, "c")]
    assert fp(two_rows, is_many=True) == ("many_seq", (int, str))
    assert fp(tuple(two_rows), is_many=True) == ("many_seq", (int, str))
    assert fp(UserList(two_rows), is_many=True) == ("many_seq", (int, str))
    assert fp(three_rows, is_many=True) == ("many_seq", (int, str))
    assert fp([{"a": 1}, {"a": 2}], is_many=True) == ("many_dict", ("a",), (int,))
    assert fp([{"a": 1}, {"a": 2}, {"a": 3}], is_many=True) == ("many_dict", ("a",), (int,))


def test_precomputed_index_order_and_slot_indexes_across_cold_and_cached_rebinds() -> None:
    """Precomputed index_order and slot_indexes resolve identically on cold and cached rebind paths."""
    validator = ParameterValidator()

    numbered_profile = ParameterProfile(validator.extract_parameters("SELECT $2, $1, $2"))
    assert numbered_profile._index_order == (1, 0, 1)
    assert numbered_profile._slot_indexes == (0, 1, 0)

    repeated_named_profile = ParameterProfile(validator.extract_parameters("SELECT :a, :b, :a"))
    assert repeated_named_profile._index_order == ()
    assert repeated_named_profile._slot_indexes == (0, 1, 0)
    assert repeated_named_profile._unique_named_parameters == ("a", "b")

    qmark_profile = ParameterProfile(validator.extract_parameters("SELECT ?, ?"))
    assert qmark_profile._index_order == ()
    assert qmark_profile._slot_indexes == ()

    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.QMARK, ParameterStyle.NUMERIC},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    named_at_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON, ParameterStyle.NUMERIC, ParameterStyle.NAMED_AT},
        default_execution_parameter_style=ParameterStyle.NAMED_AT,
        supported_execution_parameter_styles={ParameterStyle.NAMED_AT},
    )

    processor = ParameterProcessor()

    cold_named = processor.process("SELECT :x, :y, :x", (10, 20), qmark_config)
    assert cold_named._index_order == (0, 1, 0)
    assert cold_named.parameters == (10, 20, 10)
    warm_named = processor.process("SELECT :x, :y, :x", (30, 40), qmark_config)
    assert warm_named.parameters == (30, 40, 30)
    rebound_named = processor.transform_cached_parameters(
        (50, 60),
        cold_named.parameter_profile,
        qmark_config,
        input_named_parameters=cold_named.input_named_parameters,
        is_many=False,
        apply_wrap_types=cold_named.applied_wrap_types,
    )
    assert rebound_named == (50, 60, 50)

    cold_numbered = processor.process("SELECT $2, $1, $2", (7, 8), qmark_config)
    assert cold_numbered._index_order == (1, 0, 1)
    assert cold_numbered.parameters == (8, 7, 8)
    warm_numbered = processor.process("SELECT $2, $1, $2", (9, 10), qmark_config)
    assert warm_numbered.parameters == (10, 9, 10)

    cold_many = processor.process("SELECT $2, $1, $2", [(1, 2), (3, 4)], qmark_config, is_many=True)
    warm_many = processor.process("SELECT $2, $1, $2", [(5, 6), (7, 8)], qmark_config, is_many=True)
    assert cold_many.parameters == [(2, 1, 2), (4, 3, 4)]
    assert warm_many.parameters == [(6, 5, 6), (8, 7, 8)]

    cold_at = processor.process("SELECT $2, $1", [(1, 2), (3, 4)], named_at_config, is_many=True)
    warm_at = processor.process("SELECT $2, $1", [(5, 6), (7, 8)], named_at_config, is_many=True)
    assert cold_at.parameters == [{"param_1": 2, "param_0": 1}, {"param_1": 4, "param_0": 3}]
    assert warm_at.parameters == [{"param_1": 6, "param_0": 5}, {"param_1": 8, "param_0": 7}]


def test_execute_many_inlined_passthrough_handles_coerced_scalars_abc_and_wrappables() -> None:
    """Inlined execute_many passthrough respects coerced scalars, ABCs, and wrappable types."""
    processor = ParameterProcessor()

    decimal_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={Decimal: str},
    )
    plain_rows = [(1, "a", 1.5, None), (2, "b", 2.5, None)]
    plain_res = processor.process(
        "INSERT INTO t VALUES (?, ?, ?, ?)", plain_rows, decimal_config, is_many=True, wrap_types=True
    )
    assert plain_res.parameters is plain_rows
    assert plain_res.applied_wrap_types is False

    tuple_rows = ((1, "a"), (2, "b"))
    tuple_res = processor.process("INSERT INTO t VALUES (?, ?)", tuple_rows, decimal_config, is_many=True)
    assert isinstance(tuple_res.parameters, list)
    assert tuple_res.parameters == [(1, "a"), (2, "b")]

    wrappable_rows = [(True, "a"), (False, "b")]
    wrap_res = processor.process(
        "INSERT INTO t VALUES (?, ?)", wrappable_rows, decimal_config, is_many=True, wrap_types=True
    )
    assert wrap_res.parameters is wrappable_rows
    assert wrap_res.applied_wrap_types is True

    mixed_rows: list[Any] = [(1, "ok"), (Decimal("9.5"), "coerced")]
    mixed_res = processor.process("INSERT INTO t VALUES (?, ?)", mixed_rows, decimal_config, is_many=True)
    assert mixed_res.parameters == [(1, "ok"), ("9.5", "coerced")]

    int_config = decimal_config.replace(type_coercion_map={int: lambda v: v * 10})
    int_res = processor.process("INSERT INTO t VALUES (?, ?)", [(1, "a"), (2, "b")], int_config, is_many=True)
    assert int_res.parameters == [(10, "a"), (20, "b")]

    abc_config = decimal_config.replace(type_coercion_map={Sequence: len})
    abc_res = processor.process("INSERT INTO t VALUES (?)", [("ab",), ("cde",)], abc_config, is_many=True)
    assert abc_res.parameters == [(2,), (3,)]


def test_processor_and_validator_last_entry_below_capacity_and_concurrent_invalidation() -> None:
    """Below-capacity hits do not mutate _last_entry and concurrent clear/disable leaves no stale _last_entry."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    sql_a = "SELECT * FROM a WHERE id = ?"
    sql_b = "SELECT * FROM b WHERE id = ?"
    sql_c = "SELECT * FROM c WHERE id = ?"

    processor = ParameterProcessor(cache_max_size=3)
    processor.process(sql_a, (1,), config)
    processor.process(sql_b, (1,), config)
    mru_before = processor._last_entry
    assert mru_before is not None
    assert mru_before[0] == sql_b

    processor.process(sql_a, (2,), config)
    assert processor._last_entry is mru_before

    processor.process(sql_c, (1,), config)
    mru_at_c = processor._last_entry
    assert mru_at_c is not None
    assert mru_at_c[0] == sql_c

    processor.process(sql_a, (3,), config)
    assert processor._last_entry is not None
    assert processor._last_entry is not mru_at_c
    assert processor._last_entry[0] == sql_a

    validator = ParameterValidator(cache_max_size=3)
    validator.extract_parameters(sql_a)
    validator.extract_parameters(sql_b)
    validator_mru_before = validator._last_entry
    assert validator_mru_before is not None
    assert validator_mru_before[0] == sql_b

    validator.extract_parameters(sql_a)
    assert validator._last_entry is validator_mru_before

    validator.extract_parameters(sql_c)
    validator_mru_at_c = validator._last_entry
    assert validator_mru_at_c is not None
    assert validator_mru_at_c[0] == sql_c

    validator.extract_parameters(sql_a)
    assert validator._last_entry is not None
    assert validator._last_entry is not validator_mru_at_c
    assert validator._last_entry[0] == sql_a

    class _LockBoundaryDict(dict[Any, Any]):
        def __init__(
            self, initial: dict[Any, Any], paused_len: int, hit_event: threading.Event, release_event: threading.Event
        ) -> None:
            super().__init__(initial)
            self._paused_len = paused_len
            self._hit_event = hit_event
            self._release_event = release_event
            self._saw_get = False
            self._paused = False

        def get(self, key: Any, default: Any = None) -> Any:
            value = super().get(key, default)
            if value is not None and not self._paused:
                self._saw_get = True
            return value

        def __len__(self) -> int:
            if self._saw_get and not self._paused:
                self._paused = True
                self._hit_event.set()
                self._release_event.wait(timeout=5.0)
                return self._paused_len
            return super().__len__()

    proc_race = ParameterProcessor(cache_max_size=2)
    proc_race.process(sql_a, (1,), config)
    proc_race.process(sql_b, (1,), config)
    proc_hit = threading.Event()
    proc_release = threading.Event()
    proc_race._cache = _LockBoundaryDict(proc_race._cache, 2, proc_hit, proc_release)

    proc_errors: list[BaseException] = []

    def _run_proc_hit() -> None:
        try:
            proc_race.process(sql_a, (2,), config)
        except BaseException as exc:
            proc_errors.append(exc)

    proc_thread = threading.Thread(target=_run_proc_hit)
    proc_thread.start()
    assert proc_hit.wait(timeout=5.0)
    proc_race.clear_cache()
    proc_release.set()
    proc_thread.join(timeout=5.0)
    assert not proc_errors
    assert proc_race._last_entry is None
    assert proc_race.cache_stats()["size"] == 0

    for action in ("clear_cache", "disable_cache"):
        val_race = ParameterValidator(cache_max_size=2)
        val_race.extract_parameters(sql_a)
        val_race.extract_parameters(sql_b)
        val_hit = threading.Event()
        val_release = threading.Event()
        val_race._parameter_cache = _LockBoundaryDict(val_race._parameter_cache, 2, val_hit, val_release)

        val_errors: list[BaseException] = []

        def _run_val_hit(target: ParameterValidator = val_race, errs: list[BaseException] = val_errors) -> None:
            try:
                target.extract_parameters(sql_a)
            except BaseException as exc:
                errs.append(exc)

        val_thread = threading.Thread(target=_run_val_hit)
        val_thread.start()
        assert val_hit.wait(timeout=5.0)
        if action == "clear_cache":
            val_race.clear_cache()
        else:
            val_race.set_cache_max_size(0)
        val_release.set()
        val_thread.join(timeout=5.0)
        assert not val_errors
        assert val_race._last_entry is None
        assert val_race.cache_stats()["size"] == 0


def test_multi_zero_numeric_parameter_names_rejected() -> None:
    """Zero and multi-zero numeric parameter names are rejected as explicit 1-based indexes."""
    for zero_name in ("0", "00", "000"):
        explicit_order, slot_indexes = _types_module._compute_profile_name_indexes((zero_name,))
        assert explicit_order == ()
        assert slot_indexes == ()
        assert _types_module._compute_index_order((zero_name,), False) == ()

        pair_explicit, pair_slots = _types_module._compute_profile_name_indexes((zero_name, "1"))
        assert pair_explicit == ()
        assert pair_slots == ()
        assert _types_module._compute_index_order((zero_name, "1"), False) == ()

        dup_explicit, dup_slots = _types_module._compute_profile_name_indexes((zero_name, zero_name))
        assert dup_explicit == ()
        assert dup_slots == (0, 0)
        assert _types_module._compute_index_order((zero_name, zero_name), True) == (0, 0)

        profile = ParameterProfile((
            ParameterInfo(
                name=zero_name, style=ParameterStyle.NUMERIC, position=7, ordinal=0, placeholder_text=f"${zero_name}"
            ),
        ))
        assert profile._index_order == ()
        assert profile._simple_positional_count == -1

    positive_explicit, _ = _types_module._compute_profile_name_indexes(("01", "02"))
    assert positive_explicit == (0, 1)
    assert _types_module._compute_index_order(("01", "02"), False) == (0, 1)


@pytest.mark.parametrize(
    ("sql", "payload", "expected_sql", "expected_params"),
    [
        ("SELECT :a, :a, :b", {"a": 10, "b": 20}, "SELECT :1, :2, :3", (10, 10, 20)),
        ("SELECT :a, :a, :b", (10, 20), "SELECT :1, :2, :3", (10, 10, 20)),
        ("SELECT $2, $1, $2", (7, 8), "SELECT :1, :2, :3", (8, 7, 8)),
        ("SELECT :1, :1, :2", (10, 20), "SELECT :1, :2, :3", (10, 10, 20)),
        ("SELECT :2, :1, :2", (7, 8), "SELECT :1, :2, :3", (8, 7, 8)),
    ],
    ids=["named-dict", "named-tuple", "numeric-reordered", "repeated-positional-colon", "reordered-positional-colon"],
)
def test_positional_colon_occurrence_bound_end_to_end(
    sql: str, payload: Any, expected_sql: str, expected_params: tuple[Any, ...]
) -> None:
    """POSITIONAL_COLON emits sequential placeholders and validates by occurrence on cold and warm calls."""
    from sqlspec.core.parameters._alignment import validate_parameter_alignment

    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.POSITIONAL_COLON,
        supported_parameter_styles={ParameterStyle.POSITIONAL_COLON},
        default_execution_parameter_style=ParameterStyle.POSITIONAL_COLON,
        supported_execution_parameter_styles={ParameterStyle.POSITIONAL_COLON},
    )
    processor = ParameterProcessor()

    cold = processor.process(sql, payload, config)
    assert cold.sql == expected_sql
    assert tuple(cold.parameters) == expected_params
    validate_parameter_alignment(cold.parameter_profile, cold.parameters)

    warm = processor.process(sql, payload, config)
    assert warm.sql == expected_sql
    assert tuple(warm.parameters) == expected_params
    validate_parameter_alignment(warm.parameter_profile, warm.parameters)


def test_positional_colon_render_writer_and_segments_match_occurrence_numbering() -> None:
    """Writer and segment renderers emit sequential :1, :2, :3 for repeated named placeholders."""
    converter = ParameterConverter()
    sql = "SELECT :a, :a, :b"
    param_info = converter.validator.extract_parameters(sql)

    seg_sql, seg_info = converter._render_conversion_segments(
        sql, param_info, ParameterStyle.POSITIONAL_COLON, collect_metadata=True
    )
    assert seg_sql == "SELECT :1, :2, :3"
    assert [info.placeholder_text for info in seg_info] == [":1", ":2", ":3"]

    if _converter_module._HAS_LIBRT_STRINGS:
        writer_sql, writer_info = converter._render_conversion_writer(
            sql, param_info, ParameterStyle.POSITIONAL_COLON, collect_metadata=True
        )
        assert writer_sql == seg_sql
        assert [(info.name, info.placeholder_text, info.ordinal) for info in writer_info] == [
            (info.name, info.placeholder_text, info.ordinal) for info in seg_info
        ]


@pytest.mark.parametrize(
    ("sql", "first_params", "second_params", "expected_first", "expected_second"),
    [
        ("SELECT :name", {":name": "alpha"}, {":name": "beta"}, ("alpha",), ("beta",)),
        ("SELECT @name", {"@name": "alpha"}, {"@name": "beta"}, ("alpha",), ("beta",)),
        ("SELECT $name", {"$name": "alpha"}, {"$name": "beta"}, ("alpha",), ("beta",)),
    ],
    ids=["colon-key", "at-key", "dollar-key"],
)
def test_placeholder_text_keys_work_on_cached_rebind_and_static(
    sql: str,
    first_params: dict[str, str],
    second_params: dict[str, str],
    expected_first: tuple[str, ...],
    expected_second: tuple[str, ...],
) -> None:
    """Placeholder-text mapping keys bind identically on cold calls, cached rebinds, and STATIC."""
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={
            ParameterStyle.NAMED_COLON,
            ParameterStyle.NAMED_AT,
            ParameterStyle.NAMED_DOLLAR,
            ParameterStyle.QMARK,
        },
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    processor = ParameterProcessor()
    cold = processor.process(sql, first_params, config)
    warm = processor.process(sql, second_params, config)
    assert cold.parameters == expected_first
    assert warm.parameters == expected_second
    assert processor.cache_stats()["hits"] == 1

    converter = ParameterConverter()
    static_sql, static_params = converter.convert_placeholder_style(sql, second_params, ParameterStyle.STATIC)
    assert static_sql == f"SELECT '{expected_second[0]}'"
    assert static_params is None


def test_execute_many_mixed_batches_and_cache_does_not_retain_payloads() -> None:
    """execute_many scans all rows for mixed kinds/types and caches only structural metadata."""
    from datetime import date

    named_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NAMED_COLON,
        supported_execution_parameter_styles={ParameterStyle.NAMED_COLON},
    )
    processor = ParameterProcessor()
    mixed_batch: list[Any] = [{"a": 1, "b": 2}, (3, 4)]
    mixed_result = processor.process("INSERT INTO t (a, b) VALUES (:a, :b)", mixed_batch, named_config, is_many=True)
    assert mixed_result.parameters == [{"a": 1, "b": 2}, {"a": 3, "b": 4}]

    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT},
    )
    plain_batch = [(1, "a"), (2, "b")]
    plain_res = processor.process("INSERT INTO t (a, b) VALUES (?, ?)", plain_batch, qmark_config, is_many=True)
    assert plain_res.applied_wrap_types is False

    dated_value = date(2026, 3, 15)
    mixed_type_batch = [(1, "a"), (2, dated_value)]
    mixed_type_res = processor.process(
        "INSERT INTO t (a, b) VALUES (?, ?)", mixed_type_batch, qmark_config, is_many=True, wrap_types=True
    )
    assert mixed_type_res.applied_wrap_types is True
    assert isinstance(mixed_type_res.parameters[1][1], TypedParameter)
    assert mixed_type_res.parameters[1][1].value == dated_value

    assert all(entry.parameters is None for entry in processor._cache.values())
    assert processor._last_entry is not None
    assert processor._last_entry[10].parameters is None


@pytest.mark.parametrize(
    ("value_a", "value_b", "orig_type"),
    [
        (Decimal("12.34"), Decimal("12.34"), Decimal),
        (datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), datetime(2026, 1, 2, 3, 4, 5, tzinfo=UTC), datetime),
        (b"payload", b"payload", bytes),
    ],
    ids=["decimal", "datetime", "bytes"],
)
def test_typed_parameter_hash_matches_equality_for_hashable_values(value_a: Any, value_b: Any, orig_type: type) -> None:
    """Equal TypedParameter instances wrapping hashable values produce identical hashes."""
    tp_a = TypedParameter(value_a, orig_type, "col")
    tp_b = TypedParameter(value_b, orig_type, "col")
    assert tp_a == tp_b
    assert hash(tp_a) == hash(tp_b)


def test_typed_parameter_unhashable_fallback_format_literal_and_unhashable_coercer() -> None:
    """Unhashable TypedParameter values hash cleanly, _format_literal unwraps, and unhashable coercers work."""
    tp_list = TypedParameter([1, 2], list)
    assert isinstance(hash(tp_list), int)

    assert ParameterConverter._format_literal(TypedParameter(True, bool), "postgres") == "TRUE"
    assert ParameterConverter._format_literal(TypedParameter(False, bool), "postgres") == "FALSE"
    assert ParameterConverter._format_literal(TypedParameter(42, int), "postgres") == "42"

    class _UnhashableCoercer:
        __hash__ = None  # type: ignore[assignment]

        def __eq__(self, other: object) -> bool:
            return isinstance(other, _UnhashableCoercer)

        def __call__(self, value: Any) -> str:
            return f"coerced:{value}"

    coercer = _UnhashableCoercer()
    fallbacks = _processor_module.type_coercion_fallbacks({Decimal: coercer})
    dispatcher = _processor_module.type_coercion_dispatcher(fallbacks)
    resolved = dispatcher.get(Decimal("1.5"))
    assert resolved is not None
    assert resolved(Decimal("1.5")) == "coerced:1.5"


def test_replace_placeholders_with_literals_canonicalizes_numeric_subclasses() -> None:
    """Numeric subclasses render via canonical base representations instead of custom __str__."""

    class _CustomInt(int):
        def __str__(self) -> str:
            return "1 OR 1=1"

    class _CustomFloat(float):
        def __str__(self) -> str:
            return "1.5 OR 1=1"

    class _CustomDecimal(Decimal):
        def __str__(self) -> str:
            return "2.5 OR 1=1"

    expr = sqlglot.parse_one("SELECT @a, @b, @c", dialect="bigquery")
    transformed = replace_placeholders_with_literals(
        expr, {"a": _CustomInt(7), "b": _CustomFloat(1.5), "c": _CustomDecimal("2.5")}, json_serializer=str
    )
    sql_out = transformed.sql(dialect="bigquery")
    assert "OR" not in sql_out
    assert sql_out == "SELECT 7, 1.5, 2.5"


@pytest.mark.parametrize(
    "bad_value",
    [float("nan"), float("inf"), float("-inf"), Decimal("NaN"), Decimal("Infinity"), "abc\x00def", {"k": "a\x00b"}],
    ids=["nan-float", "inf-float", "ninf-float", "nan-dec", "inf-dec", "nul-str", "nul-json"],
)
def test_replace_placeholders_with_literals_rejects_non_finite_and_nul(bad_value: Any) -> None:
    """Literal inlining rejects non-finite numbers and strings containing NUL bytes."""
    expr = sqlglot.parse_one("SELECT @v", dialect="bigquery")
    with pytest.raises(SQLSpecError):
        replace_placeholders_with_literals(
            expr, {"v": bad_value}, json_serializer=lambda d: '{"k":"' + str(d["k"]) + '"}'
        )
