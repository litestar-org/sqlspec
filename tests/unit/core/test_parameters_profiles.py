"""Unit tests for the sqlspec.core.parameters module."""

import copy
import pickle
from collections import UserDict, UserList, defaultdict
from collections.abc import Callable
from datetime import date, datetime, time
from decimal import Decimal
from importlib import import_module
from types import MappingProxyType
from typing import Any

import pytest

from sqlspec import SQL
from sqlspec.core import (
    DriverParameterProfile,
    ParameterConverter,
    ParameterInfo,
    ParameterProcessor,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    ParameterValidator,
    StatementConfig,
    TypedParameter,
    wrap_with_type,
)
from sqlspec.core.parameters import (
    ParameterProcessingResult,
    collect_null_parameter_ordinals,
    looks_like_execute_many,
    validate_parameter_alignment,
)
from sqlspec.core.parameters import _processor as _processor_module
from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.dispatch import TypeDispatcher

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


@pytest.mark.parametrize(
    ("dialect", "sql", "params", "style", "expected_params", "expected_placeholders"),
    [
        (
            "postgres",
            "INSERT INTO t VALUES (:a,:b,:c)",
            {"a": 1, "b": 2, "c": 3},
            ParameterStyle.NUMERIC,
            (1, 2, 3),
            ("$1", "$2", "$3"),
        ),
        (
            "postgres",
            "INSERT INTO t VALUES (:a,:b,:c)",
            {"a": 1, "b": 2, "c": 3},
            ParameterStyle.NAMED_PYFORMAT,
            {"a": 1, "b": 2, "c": 3},
            ("%(a)s", "%(b)s", "%(c)s"),
        ),
        (
            "postgres",
            "INSERT INTO t VALUES ($1,$2,$3)",
            (1, 2, 3),
            ParameterStyle.NUMERIC,
            [1, 2, 3],
            ("$1", "$2", "$3"),
        ),
        (
            "duckdb",
            "INSERT INTO t VALUES (:a,:b,:c)",
            {"a": 1, "b": 2, "c": 3},
            ParameterStyle.QMARK,
            (1, 2, 3),
            ("?",),
        ),
        ("duckdb", "INSERT INTO t VALUES ($1,$2,$3)", (1, 2, 3), ParameterStyle.QMARK, [1, 2, 3], ("?",)),
        ("sqlite", "SELECT :a+:b,:c", {"a": 1, "b": 2, "c": 3}, ParameterStyle.QMARK, (1, 2, 3), ("?",)),
    ],
)
def test_adjacent_placeholders_without_whitespace_compile_cleanly(
    dialect: str,
    sql: str,
    params: Any,
    style: ParameterStyle,
    expected_params: Any,
    expected_placeholders: tuple[str, ...],
) -> None:
    config = StatementConfig(
        dialect=dialect,
        parameter_config=ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={
                ParameterStyle.QMARK,
                ParameterStyle.NAMED_COLON,
                ParameterStyle.NUMERIC,
                ParameterStyle.NAMED_PYFORMAT,
            },
            default_execution_parameter_style=style,
            supported_execution_parameter_styles={style},
        ),
    )
    stmt = (
        SQL(sql, params, statement_config=config)
        if isinstance(params, dict)
        else SQL(sql, *params, statement_config=config)
    )
    compiled_sql, compiled_params = stmt.compile()
    assert compiled_params == expected_params
    assert all(token in compiled_sql for token in expected_placeholders)


@pytest.mark.parametrize("dialect", [None, "postgres", "sqlite", "duckdb", "mysql", "oracle", "snowflake", "bigquery"])
def test_extract_parameters_detects_adjacent_named_placeholders_without_whitespace(dialect: str | None) -> None:
    validator = ParameterValidator()
    extracted = validator.extract_parameters("INSERT INTO t VALUES (:a,:b,:c)", dialect=dialect)
    assert [info.name for info in extracted] == ["a", "b", "c"]


@pytest.mark.parametrize(
    ("styles", "expected"),
    [
        ((), False),
        ((ParameterStyle.QMARK,), True),
        ((ParameterStyle.NUMERIC,), True),
        ((ParameterStyle.POSITIONAL_COLON,), True),
        ((ParameterStyle.POSITIONAL_PYFORMAT,), True),
        ((ParameterStyle.QMARK, ParameterStyle.NUMERIC), True),
        ((ParameterStyle.NAMED_COLON,), False),
        ((ParameterStyle.NAMED_PYFORMAT,), False),
        ((ParameterStyle.QMARK, ParameterStyle.NAMED_COLON), False),
    ],
)
def test_parameter_profile_precomputes_is_positional_only(styles: tuple[ParameterStyle, ...], expected: bool) -> None:
    infos = [
        ParameterInfo(
            name=None if style.value != "named_colon" else "x",
            style=style,
            position=idx,
            ordinal=idx,
            placeholder_text="?",
        )
        for idx, style in enumerate(styles)
    ]
    profile = ParameterProfile(infos)
    assert profile.is_positional_only is expected


def test_parameter_style_config_precomputes_execution_flags_and_hash_sorting() -> None:
    qmark_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={int: str, str: str.upper},
    )
    assert qmark_cfg._positional_default_execution is True
    assert qmark_cfg._supports_named_execution is False

    psycopg_like_cfg = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT},
        default_execution_parameter_style=ParameterStyle.POSITIONAL_PYFORMAT,
        supported_execution_parameter_styles={ParameterStyle.POSITIONAL_PYFORMAT, ParameterStyle.NAMED_PYFORMAT},
        type_coercion_map={str: str.upper, int: str},
    )
    assert psycopg_like_cfg._positional_default_execution is True
    assert psycopg_like_cfg._supports_named_execution is True
    assert hash(qmark_cfg) != hash(psycopg_like_cfg)
    assert hash(
        ParameterStyleConfig(
            default_parameter_style=ParameterStyle.QMARK,
            supported_parameter_styles={ParameterStyle.QMARK},
            default_execution_parameter_style=ParameterStyle.QMARK,
            supported_execution_parameter_styles={ParameterStyle.QMARK},
            type_coercion_map={str: str.upper, int: str},
        )
    ) == hash(qmark_cfg)


def test_driver_common_is_mapping_parameters_and_has_only_positional_keys() -> None:
    from types import MappingProxyType

    from sqlspec.driver._common import _has_only_positional_keys, _is_mapping_parameters

    assert _is_mapping_parameters({"a": 1}) is True
    assert _is_mapping_parameters(MappingProxyType({"a": 1})) is True
    assert _is_mapping_parameters((1, 2)) is False
    assert _is_mapping_parameters([1, 2]) is False
    assert _is_mapping_parameters("abc") is False

    assert _has_only_positional_keys({"1": "a", "$2": "b", ":3": "c", "?4": "d", "param_0": "e"}) is True
    assert _has_only_positional_keys({"id": 1, "1": "a"}) is False
    assert _has_only_positional_keys({"param_x": 1}) is False


def test_transform_cached_parameters_preserves_defaultdict_without_mutation() -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
        strict_named_parameters=True,
    )
    sql = "SELECT * FROM users WHERE id = :id AND name = :name"
    first = processor.process(sql, {"id": 1, "name": "alice"}, config, dialect="postgres")
    missing_mapping: defaultdict[str, Any] = defaultdict(lambda: "injected", id=2)
    with pytest.raises(SQLSpecError, match="Missing required parameters"):
        processor.transform_cached_parameters(
            missing_mapping,
            first.parameter_profile,
            config,
            input_named_parameters=first.input_named_parameters,
            is_many=False,
            apply_wrap_types=False,
        )
    assert "name" not in missing_mapping


@pytest.mark.parametrize(
    ("value", "expects_wrapped"), [(True, True), (False, True), (42, False), (3.14, False), ("hello", False)]
)
def test_wrap_with_type_distinguishes_bool_from_int(value: Any, expects_wrapped: bool) -> None:
    wrapped = wrap_with_type(value)
    assert isinstance(wrapped, TypedParameter) is expects_wrapped
    if expects_wrapped:
        assert wrapped.original_type is bool
        assert wrapped.value is value
    else:
        assert wrapped is value


def test_converter_is_many_pure_named_fast_path_and_alias_fallback() -> None:
    converter = ParameterConverter()
    sql = "SELECT * FROM items WHERE id = :id AND code = :code"
    rows = [{"id": 1, "code": "a"}, {":id": 2, "code": "b"}]
    converted_sql, converted_params = converter.convert_placeholder_style(
        sql, rows, ParameterStyle.NUMERIC, is_many=True
    )
    assert converted_sql == "SELECT * FROM items WHERE id = $1 AND code = $2"
    assert converted_params == [(1, "a"), (2, "b")]

    with pytest.raises(SQLSpecError, match="Missing named parameter"):
        converter.convert_placeholder_style(
            sql, [{"id": 1, "code": "a"}, {"id": 2}], ParameterStyle.NUMERIC, is_many=True
        )


@pytest.mark.parametrize(
    ("sql", "payload", "is_many", "error_pattern"),
    [
        ("SELECT ?, ?", (1, 2), False, None),
        ("SELECT ?, ?", [1, 2], False, None),
        ("SELECT ?, ?", [(1, 2), [3, 4]], True, None),
        ("SELECT ?, ?", (1,), False, "1 parameters provided but 2 placeholders detected"),
        ("SELECT ?, ?", [(1, 2), (3,)], True, "batch 1: 1 parameters provided but 2 placeholders detected"),
        ("SELECT :a, :b", {"a": 1, "b": 2}, False, None),
        ("SELECT :a, :b", {":a": 1, "b": 2}, False, None),
        ("SELECT :a, :b", [{"a": 1, "b": 2}, {"a": 3, "b": 4}], True, None),
        ("SELECT :a, :b", {"a": 1, "c": 2}, False, "expected identifiers"),
        ("SELECT :a, :b", [{"a": 1, "b": 2}, {"a": 3, "c": 4}], True, "batch 1: expected identifiers"),
    ],
)
def test_validate_parameter_alignment_fast_path_parity(
    sql: str, payload: Any, is_many: bool, error_pattern: "str | None"
) -> None:
    validator = ParameterValidator()
    profile = ParameterProfile(validator.extract_parameters(sql))
    if error_pattern is None:
        validate_parameter_alignment(profile, payload, is_many=is_many)
    else:
        with pytest.raises(SQLSpecError, match=error_pattern):
            validate_parameter_alignment(profile, payload, is_many=is_many)


def test_processor_mru_last_entry_and_clear_cache() -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    sql = "SELECT * FROM t WHERE id = ?"
    processor.process(sql, (1,), config)
    processor.process(sql, (2,), config)
    assert processor.cache_stats()["hits"] == 1
    assert processor._last_entry is not None
    processor.clear_cache()
    assert processor._last_entry is None
    assert processor.cache_stats()["hits"] == 0


def test_parameter_style_config_coercion_cache_replace_and_pickle_roundtrip() -> None:
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
        type_coercion_map={Decimal: str},
        strict_named_parameters=False,
    )
    assert config._coercion_dispatcher is None
    assert config._coercion_fallbacks is None

    dispatcher = TypeDispatcher[Callable[[Any], Any]]()
    fallbacks: tuple[tuple[type, Callable[[Any], Any]], ...] = ((Decimal, str),)
    dispatcher.register_all(fallbacks)
    config._coercion_fallbacks = fallbacks
    config._coercion_dispatcher = dispatcher

    replaced = config.replace(preserve_parameter_format=False)
    assert replaced.preserve_parameter_format is False
    assert replaced.type_coercion_map == {Decimal: str}
    assert replaced._coercion_dispatcher is None
    assert replaced._coercion_fallbacks is None
    assert config._coercion_dispatcher is dispatcher
    assert config._coercion_fallbacks is fallbacks

    deep = copy.deepcopy(config)
    restored = pickle.loads(pickle.dumps(config))
    for clone in (deep, restored):
        assert clone.default_parameter_style is config.default_parameter_style
        assert clone.supported_parameter_styles == config.supported_parameter_styles
        assert clone.supported_execution_parameter_styles == config.supported_execution_parameter_styles
        assert clone.default_execution_parameter_style is config.default_execution_parameter_style
        assert clone.type_coercion_map == config.type_coercion_map
        assert clone.strict_named_parameters is config.strict_named_parameters
        assert clone._coercion_dispatcher is None
        assert clone._coercion_fallbacks is None


@pytest.mark.parametrize("needs_coercion", [True, False])
def test_parameter_processing_result_needs_coercion_and_pickle_roundtrip(needs_coercion: bool) -> None:
    profile = ParameterProfile([ParameterInfo(None, ParameterStyle.QMARK, 7, 0, "?")])
    default_result = ParameterProcessingResult("SELECT ?", (1,), profile)
    assert default_result.needs_coercion is True

    positional_result = ParameterProcessingResult("SELECT ?", (1,), profile, "SELECT ?", None, (), False, False)
    assert positional_result.needs_coercion is True

    result = ParameterProcessingResult(
        sql="SELECT ?",
        parameters=(1,),
        parameter_profile=profile,
        sqlglot_sql="SELECT ?",
        parsed_expression=None,
        input_named_parameters=(),
        applied_wrap_types=True,
        placeholder_only=False,
        needs_coercion=needs_coercion,
    )
    deep = copy.deepcopy(result)
    restored = pickle.loads(pickle.dumps(result))
    for clone in (deep, restored):
        assert clone.sql == result.sql
        assert clone.parameters == result.parameters
        assert clone.applied_wrap_types is True
        assert clone.placeholder_only is False
        assert clone.needs_coercion is needs_coercion


@pytest.mark.parametrize(
    ("value", "expected_type", "semantic_name"),
    [
        ("test-token-placeholder", None, "token"),
        (42, None, "count"),
        (3.14, None, "ratio"),
        (None, None, "nullable"),
        ([1, 2], None, "items"),
        (True, bool, "flag"),
        (False, bool, None),
        (Decimal("9.99"), Decimal, "amount"),
        (datetime(2026, 1, 2, 3, 4, 5), datetime, "created_at"),
        (date(2026, 1, 2), date, "birth_date"),
        (time(3, 4, 5), time, "alarm_time"),
        (b"payload", bytes, "raw_bytes"),
    ],
)
def test_wrap_with_type_passthrough_and_wrapping_matrix(
    value: Any, expected_type: type | None, semantic_name: str | None
) -> None:
    result = wrap_with_type(value, semantic_name)
    if expected_type is None:
        assert result is value
    else:
        assert isinstance(result, TypedParameter)
        assert result.value == value
        assert result.original_type is expected_type
        assert result.semantic_name == semantic_name


@pytest.mark.parametrize(
    ("styles", "expected_positional_only"),
    [
        ((ParameterStyle.QMARK, ParameterStyle.NUMERIC), True),
        ((ParameterStyle.POSITIONAL_COLON, ParameterStyle.POSITIONAL_PYFORMAT), True),
        ((ParameterStyle.QMARK, ParameterStyle.NAMED_COLON), False),
    ],
)
def test_parameter_profile_mixed_styles_positional_only(
    styles: tuple[ParameterStyle, ParameterStyle], expected_positional_only: bool
) -> None:
    params = [ParameterInfo(None, styles[0], 0, 0, "?"), ParameterInfo("p1", styles[1], 5, 1, ":p1")]
    profile = ParameterProfile(params)
    assert profile.is_positional_only is expected_positional_only


@pytest.mark.parametrize(
    ("sql", "payload", "is_many", "error_pattern"),
    [
        ("SELECT ?, ?", [1, 2], False, None),
        ("SELECT ?, ?", (1, 2), False, None),
        ("SELECT ?, ?", UserList([1, 2]), False, None),
        ("SELECT ?, ?", UserList([1]), False, "1 parameters provided but 2 placeholders detected"),
        ("SELECT :a, :b", {"a": 1, "b": 2}, False, None),
        ("SELECT :a, :b", UserDict({"a": 1, "b": 2}), False, None),
        ("SELECT :a, :b", MappingProxyType({"a": 1, "b": 2}), False, None),
        ("SELECT :a, :b", UserDict({"a": 1, "c": 2}), False, "expected identifiers"),
        ("SELECT ?, ?", UserList([UserList([1, 2]), (3, 4)]), True, None),
        ("SELECT :a, :b", UserList([UserDict({"a": 1, "b": 2}), MappingProxyType({"a": 3, "b": 4})]), True, None),
        ("SELECT ?, ?", "not-a-sequence", True, "expected sequence of parameter sets for execute_many"),
    ],
)
def test_validate_parameter_alignment_container_parity(
    sql: str, payload: Any, is_many: bool, error_pattern: str | None
) -> None:
    validator = ParameterValidator()
    profile = ParameterProfile(validator.extract_parameters(sql))
    if error_pattern is None:
        validate_parameter_alignment(profile, payload, is_many=is_many)
    else:
        with pytest.raises(SQLSpecError, match=error_pattern):
            validate_parameter_alignment(profile, payload, is_many=is_many)


@pytest.mark.parametrize(
    ("sql", "payload", "expected_nulls"),
    [
        ("SELECT ?, ?, ?", [1, None, None], {1, 2}),
        ("SELECT ?, ?, ?", (1, None, None), {1, 2}),
        ("SELECT ?, ?, ?", UserList([1, None, None]), {1, 2}),
        ("SELECT :a, :b, :c", {"a": 1, "b": None, "c": None}, {1, 2}),
        ("SELECT :a, :b, :c", UserDict({"a": 1, "b": None, "c": None}), {1, 2}),
        ("SELECT :a, :b, :c", MappingProxyType({"a": 1, "b": None, "c": None}), {1, 2}),
        ("SELECT ?, ?", None, set()),
        ("SELECT ?, ?", "text", set()),
        ("SELECT ?, ?", b"bytes", set()),
    ],
)
def test_collect_null_parameter_ordinals_container_parity(sql: str, payload: Any, expected_nulls: set[int]) -> None:
    validator = ParameterValidator()
    profile = ParameterProfile(validator.extract_parameters(sql))
    assert collect_null_parameter_ordinals(payload, profile) == expected_nulls


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        ([(1, 2), (3, 4)], True),
        (([1, 2], [3, 4]), True),
        ([{"a": 1}, {"a": 2}], True),
        (UserList([UserList([1, 2]), UserDict({"a": 3})]), True),
        ([UserDict({"a": 1}), MappingProxyType({"a": 2})], True),
        ([(1, 2)], False),
        (["ab", "cd"], False),
        ("abcd", False),
        ({"a": 1, "b": 2}, False),
    ],
)
def test_looks_like_execute_many_container_parity(payload: Any, expected: bool) -> None:
    assert looks_like_execute_many(payload) is expected


@pytest.mark.parametrize(
    ("sql", "first_payload", "second_payload", "is_many", "expected_second"),
    [
        ("SELECT 1", None, None, False, None),
        (
            "SELECT ?, ?",
            (1, "test-token-placeholder"),
            (2, "next-token-placeholder"),
            False,
            (2, "next-token-placeholder"),
        ),
        (
            "SELECT ?, ?",
            [1, "test-token-placeholder"],
            [3, "other-token-placeholder"],
            False,
            [3, "other-token-placeholder"],
        ),
        (
            "SELECT :a, :b",
            {"a": 1, "b": "test-token-placeholder"},
            {"a": 4, "b": "next-token-placeholder"},
            False,
            (4, "next-token-placeholder"),
        ),
        (
            "INSERT INTO t VALUES (?, ?)",
            [(1, "test-token-placeholder"), (2, "second-token-placeholder")],
            [(3, "third-token-placeholder"), (4, "fourth-token-placeholder")],
            True,
            [(3, "third-token-placeholder"), (4, "fourth-token-placeholder")],
        ),
        (
            "INSERT INTO t VALUES (:a, :b)",
            [{"a": 1, "b": "test-token-placeholder"}, {"a": 2, "b": "second-token-placeholder"}],
            [{"a": 5, "b": "fifth-token-placeholder"}, {"a": 6, "b": "sixth-token-placeholder"}],
            True,
            [(5, "fifth-token-placeholder"), (6, "sixth-token-placeholder")],
        ),
    ],
    ids=["none", "tuple", "list", "dict", "many-seq", "many-dict"],
)
def test_processor_atomic_mru_hits_without_fingerprint_allocation(
    monkeypatch: pytest.MonkeyPatch,
    sql: str,
    first_payload: Any,
    second_payload: Any,
    is_many: bool,
    expected_second: Any,
) -> None:
    processor = ParameterProcessor()
    config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    fingerprint_calls = 0
    original_fingerprint = _processor_module.structural_fingerprint

    def counting_fingerprint(parameters: Any, many: bool = False) -> Any:
        nonlocal fingerprint_calls
        fingerprint_calls += 1
        return original_fingerprint(parameters, many)

    monkeypatch.setattr(_processor_module, "structural_fingerprint", counting_fingerprint)

    first = processor.process(sql, first_payload, config, is_many=is_many)
    second = processor.process(sql, second_payload, config, is_many=is_many)
    third = processor.process(sql, second_payload, config, is_many=is_many)

    assert second.sql == first.sql
    assert second.parameters == expected_second
    assert third.parameters == expected_second
    assert processor.cache_stats()["hits"] == 2
    assert processor.cache_stats()["misses"] == 1
    if not (_processor_module.__file__ or "").endswith((".so", ".pyd")):
        assert fingerprint_calls == 1


def test_processor_atomic_mru_invalidates_on_config_swap_and_style_change() -> None:
    processor = ParameterProcessor()
    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    numeric_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NUMERIC,
        supported_parameter_styles={ParameterStyle.NUMERIC, ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.NUMERIC,
        supported_execution_parameter_styles={ParameterStyle.NUMERIC},
    )
    equal_qmark_config = qmark_config.replace()

    sql = "SELECT * FROM items WHERE id = :id AND token = :token"
    payload = {"id": 1, "token": "test-token-placeholder"}

    res_qmark = processor.process(sql, payload, qmark_config)
    assert res_qmark.sql == "SELECT * FROM items WHERE id = ? AND token = ?"
    assert res_qmark.parameters == (1, "test-token-placeholder")

    res_equal = processor.process(sql, {"id": 2, "token": "other-token-placeholder"}, equal_qmark_config)
    assert res_equal.sql == "SELECT * FROM items WHERE id = ? AND token = ?"
    assert res_equal.parameters == (2, "other-token-placeholder")
    assert processor.cache_stats()["hits"] == 1
    assert processor.cache_stats()["misses"] == 1

    res_numeric = processor.process(sql, payload, numeric_config)
    assert res_numeric.sql == "SELECT * FROM items WHERE id = $1 AND token = $2"
    assert res_numeric.parameters == (1, "test-token-placeholder")
    assert processor.cache_stats()["misses"] == 2


def test_processor_static_script_with_parameters_bypasses_cache_and_mru() -> None:
    processor = ParameterProcessor()
    qmark_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.QMARK,
        supported_parameter_styles={ParameterStyle.QMARK},
        default_execution_parameter_style=ParameterStyle.QMARK,
        supported_execution_parameter_styles={ParameterStyle.QMARK},
    )
    static_config = ParameterStyleConfig(
        default_parameter_style=ParameterStyle.NAMED_COLON,
        supported_parameter_styles={ParameterStyle.NAMED_COLON},
        default_execution_parameter_style=ParameterStyle.STATIC,
        needs_static_script_compilation=True,
    )
    processor.process("SELECT ?", (1,), qmark_config)
    mru_before = processor._last_entry
    assert mru_before is not None

    static_result = processor.process("SELECT :v", {"v": "test-token-placeholder"}, static_config, dialect="postgres")
    assert static_result.sql == "SELECT 'test-token-placeholder'"
    assert static_result.parameters is None
    assert processor._last_entry is mru_before
    assert processor.cache_stats()["size"] == 1
