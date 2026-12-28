"""Unit tests for Databricks core parameter profiles, row helpers, and Arrow metadata."""

import importlib
import os
import subprocess
import sys
from types import SimpleNamespace
from typing import Any, NamedTuple
from uuid import UUID

import pyarrow as pa
import pytest

from sqlspec.adapters.databricks.core import (
    DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS,
    IMPLICIT_UPPER_COLUMN_PATTERN,
    POOL_CONFIG_KEYS,
    apply_driver_features,
    build_copy_into_volume_sql,
    build_empty_arrow_table_from_description,
    build_profile,
    build_put_volume_sql,
    build_remove_volume_sql,
    build_statement_config,
    collect_rows,
    databricks_type_code_to_arrow_type,
    default_statement_config,
    descriptor_column_name,
    descriptor_type_code,
    driver_profile,
    normalize_column_names,
    normalize_execute_parameters,
    normalize_many_parameters,
    resolve_column_names,
    resolve_rowcount,
    validate_staging_volume_path,
)
from sqlspec.adapters.databricks.type_converter import DatabricksOutputConverter
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.exceptions import ImproperConfigurationError, MissingDependencyError
from sqlspec.utils.serializers._json import from_json, to_json


class _NamedRow(NamedTuple):
    """Fake Databricks named tuple row."""

    ID: int
    userName: str
    PAYLOAD: str


class _AsDictRow:
    """Fake Databricks row exposing ``asDict()`` without inheriting from tuple."""

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def asDict(self) -> dict[str, Any]:
        return dict(self._data)


class _ColumnMeta:
    """Fake DB-API column descriptor exposing attribute metadata."""

    def __init__(
        self,
        name: str,
        type_code: str | None,
        *,
        precision: int | None = None,
        scale: int | None = None,
        is_nullable: bool | None = True,
    ) -> None:
        self.name = name
        self.type_code = type_code
        self.precision = precision
        self.scale = scale
        self.is_nullable = is_nullable


def test_core_public_exports_and_singletons() -> None:
    """Core module exports all Part 1 and Part 2 symbols alphabetically with singletons initialized."""
    module = importlib.import_module("sqlspec.adapters.databricks.core")
    expected_exports = (
        "DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS",
        "IMPLICIT_UPPER_COLUMN_PATTERN",
        "POOL_CONFIG_KEYS",
        "apply_driver_features",
        "build_copy_into_volume_sql",
        "build_empty_arrow_table_from_description",
        "build_profile",
        "build_put_volume_sql",
        "build_remove_volume_sql",
        "build_statement_config",
        "build_volume_stage_path",
        "collect_rows",
        "create_mapped_exception",
        "databricks_type_code_to_arrow_type",
        "default_statement_config",
        "descriptor_column_name",
        "descriptor_type_code",
        "driver_profile",
        "extract_session_query_tags",
        "format_databricks_identifier",
        "has_explicit_paramstyle",
        "is_databricks_error",
        "is_local_path_allowed",
        "merge_databricks_derive_overrides",
        "normalize_column_names",
        "normalize_connection_params",
        "normalize_execute_parameters",
        "normalize_many_parameters",
        "parse_databricks_dsn",
        "resolve_column_names",
        "resolve_paramstyle",
        "resolve_rowcount",
        "validate_staging_volume_path",
    )
    assert module.__all__ == expected_exports
    assert DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS == 1000
    assert IMPLICIT_UPPER_COLUMN_PATTERN.fullmatch("USER_ID_1") is not None
    assert "pool_max_size" in POOL_CONFIG_KEYS
    assert driver_profile.name == "Databricks"
    assert driver_profile.default_dialect == "databricks"
    assert default_statement_config.dialect == "databricks"


def test_core_lazy_import_isolation_full() -> None:
    """Importing databricks.core must not eagerly load databricks, pandas, or pyarrow."""
    repo_root = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", "..", ".."))
    env = dict(os.environ)
    env["PYTHONPATH"] = repo_root
    script = (
        "import importlib, sys; "
        "importlib.import_module('sqlspec.adapters.databricks.core'); "
        "forbidden = ('databricks', 'databricks.sql', 'databricks.sdk', 'pandas', 'pyarrow'); "
        "loaded = [m for m in forbidden if m in sys.modules]; "
        "assert not loaded, f'Unexpectedly loaded: {loaded}'"
    )
    proc = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False, env=env)
    assert proc.returncode == 0, proc.stderr or proc.stdout


@pytest.mark.parametrize(
    ("paramstyle", "expected_style"),
    [
        ("qmark", ParameterStyle.QMARK),
        ("named", ParameterStyle.NAMED_COLON),
        (" QMARK ", ParameterStyle.QMARK),
        ("Named", ParameterStyle.NAMED_COLON),
    ],
)
def test_build_profile_valid_paramstyles(paramstyle: str, expected_style: ParameterStyle) -> None:
    """build_profile configures QMARK or NAMED_COLON execution style with Databricks defaults."""
    profile = build_profile(paramstyle=paramstyle)
    assert profile.name == "Databricks"
    assert profile.default_style == ParameterStyle.QMARK
    assert profile.supported_styles == {ParameterStyle.QMARK, ParameterStyle.NAMED_COLON}
    assert profile.default_execution_style == expected_style
    assert profile.supported_execution_styles == frozenset({expected_style})
    assert profile.has_native_list_expansion is False
    assert profile.preserve_parameter_format is True
    assert profile.needs_static_script_compilation is False
    assert profile.allow_mixed_parameter_styles is False
    assert profile.preserve_original_params_for_many is False
    assert profile.json_serializer_strategy == "helper"
    assert profile.default_dialect == "databricks"
    assert profile.custom_type_coercions is not None
    assert UUID in profile.custom_type_coercions


@pytest.mark.parametrize("paramstyle", ["invalid", "", "pyformat", "numeric", "format", 123])
def test_build_profile_invalid_paramstyle(paramstyle: Any) -> None:
    """Unsupported paramstyle values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="paramstyle"):
        build_profile(paramstyle=paramstyle)


@pytest.mark.parametrize(
    ("paramstyle", "expected_style"), [("qmark", ParameterStyle.QMARK), ("named", ParameterStyle.NAMED_COLON)]
)
def test_build_statement_config(paramstyle: str, expected_style: ParameterStyle) -> None:
    """build_statement_config binds Databricks dialect, execution style, and JSON codecs."""

    def custom_serializer(value: Any) -> str:
        return f"json:{value}"

    def custom_deserializer(text: str) -> Any:
        return {"raw": text}

    config = build_statement_config(
        paramstyle=paramstyle, json_serializer=custom_serializer, json_deserializer=custom_deserializer
    )
    assert config.dialect == "databricks"
    assert config.parameter_config.default_execution_parameter_style == expected_style
    assert config.parameter_config.json_serializer is custom_serializer
    assert config.parameter_config.json_deserializer is custom_deserializer


@pytest.mark.parametrize(
    ("raw_path", "expected"),
    [
        ("/Volumes/cat/sch/vol", "/Volumes/cat/sch/vol"),
        ("/Volumes/cat/sch/vol/", "/Volumes/cat/sch/vol"),
        ("/Volumes/main/raw/stage/sub_dir/v1", "/Volumes/main/raw/stage/sub_dir/v1"),
        ("/Volumes/cat-1/sch_2/vol.3/prefix", "/Volumes/cat-1/sch_2/vol.3/prefix"),
    ],
)
def test_validate_staging_volume_path_valid(raw_path: str, expected: str) -> None:
    """Valid Unity Catalog Volumes paths are accepted and normalized without trailing slashes."""
    assert validate_staging_volume_path(raw_path) == expected


@pytest.mark.parametrize(
    "invalid_path",
    [
        "/tmp/bad",
        "/volumes/cat/sch/vol",
        "/Volumes/",
        "/Volumes/cat",
        "/Volumes/cat/sch",
        "/Volumes/cat/sch/",
        "/Volumes/cat//vol",
        "/Volumes/cat/sch/vol/../other",
        "/Volumes/cat/sch/vol/..",
        "/Volumes/cat/sch/.",
        "/Volumes/cat/sch/vol'bad",
        "/Volumes/cat/sch/vol\\bad",
        "/Volumes/cat/sch/vol\x00",
        "/Volumes/cat/sch/vol bad",
        "/Volumes/cat/sch/vol\n",
        "/Volumes/cat/sch/vol\t",
        "/Volumes/cat/sch/vol\x1f",
        "/Volumes/cat/sch/vol\x7f",
        "",
        123,
    ],
)
def test_validate_staging_volume_path_invalid(invalid_path: Any) -> None:
    """Malformed or unsafe staging volume paths raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        validate_staging_volume_path(invalid_path)


def test_apply_driver_features_defaults_and_custom_overrides() -> None:
    """apply_driver_features populates defaults, normalizes volume paths, and wires JSON codecs."""
    source_features: dict[str, Any] = {"enable_volume_staging": True, "staging_volume_path": "/Volumes/cat/sch/vol/"}
    config, features = apply_driver_features(None, source_features, paramstyle="named")

    assert source_features["staging_volume_path"] == "/Volumes/cat/sch/vol/"
    assert config.dialect == "databricks"
    assert config.parameter_config.default_execution_parameter_style == ParameterStyle.NAMED_COLON
    assert config.parameter_config.json_serializer is to_json
    assert config.parameter_config.json_deserializer is from_json
    assert features == {
        "json_serializer": to_json,
        "json_deserializer": from_json,
        "enable_lowercase_column_names": True,
        "enable_json_deserialization": True,
        "enable_query_tag_correlation": False,
        "enable_volume_staging": True,
        "staging_volume_path": "/Volumes/cat/sch/vol",
        "stage_parquet_threshold_rows": DEFAULT_STAGE_PARQUET_THRESHOLD_ROWS,
        "enable_events": True,
        "events_backend": "poll_queue",
    }

    def custom_serializer(value: Any) -> str:
        return f"custom:{value}"

    def custom_deserializer(text: str) -> Any:
        return {"decoded": text}

    base_config = build_statement_config(paramstyle="qmark")
    updated_config, updated_features = apply_driver_features(
        base_config, {"json_serializer": custom_serializer, "json_deserializer": custom_deserializer}
    )
    assert updated_config.parameter_config.json_serializer is custom_serializer
    assert updated_config.parameter_config.json_deserializer is custom_deserializer
    assert updated_features["staging_volume_path"] is None


@pytest.mark.parametrize("threshold", [0, -5, True, False, "100", 1.5])
def test_apply_driver_features_invalid_threshold(threshold: Any) -> None:
    """Invalid stage_parquet_threshold_rows values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="stage_parquet_threshold_rows"):
        apply_driver_features(None, {"stage_parquet_threshold_rows": threshold})


@pytest.mark.parametrize(
    "volume_path",
    ["/tmp/bad", "/Volumes/", "/Volumes/cat/sch", "/Volumes/cat/sch/vol/../x", "/Volumes/cat/sch/v'1", ""],
)
def test_apply_driver_features_invalid_volume_path(volume_path: str) -> None:
    """Invalid staging_volume_path values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        apply_driver_features(None, {"staging_volume_path": volume_path})


@pytest.mark.parametrize(
    ("names", "lowercase", "expected"),
    [
        (["ID", "PAYLOAD", "USER_2"], True, ["id", "payload", "user_2"]),
        (["ID", "userName", "Mixed_Case", "123"], True, ["id", "userName", "Mixed_Case", "123"]),
        (["ID", "userName", "PAYLOAD"], False, ["ID", "userName", "PAYLOAD"]),
    ],
)
def test_normalize_column_names(names: list[str], lowercase: bool, expected: list[str]) -> None:
    """Implicit all-uppercase identifiers fold to lowercase while mixed-case aliases remain intact."""
    assert normalize_column_names(names, enable_lowercase_column_names=lowercase) == expected


@pytest.mark.parametrize(
    ("descriptor", "expected_name", "expected_type"),
    [
        (("ID", "INT", None, None, None, None, False), "ID", "INT"),
        (("payload", "variant", None, None, None, None, True), "payload", "VARIANT"),
        (("empty", None, None, None, None, None, True), "empty", None),
        (("blank", "   ", None, None, None, None, True), "blank", None),
        (_ColumnMeta("userName", "string"), "userName", "STRING"),
        (_ColumnMeta("raw", None), "raw", None),
    ],
)
def test_descriptor_column_and_type_helpers(descriptor: Any, expected_name: str, expected_type: str | None) -> None:
    """Descriptor helpers extract column names and normalized type codes from tuples and objects."""
    assert descriptor_column_name(descriptor) == expected_name
    assert descriptor_type_code(descriptor) == expected_type


def test_resolve_column_names_caching_and_eviction() -> None:
    """resolve_column_names caches normalized names per flag and evicts oldest entry past 256."""
    cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
    assert resolve_column_names(None, cache) == []
    assert resolve_column_names([], cache) == []

    desc = [("ID", "INT"), ("userName", "STRING")]
    first = resolve_column_names(desc, cache, enable_lowercase_column_names=True)
    second = resolve_column_names(desc, cache, enable_lowercase_column_names=True)
    preserved = resolve_column_names(desc, cache, enable_lowercase_column_names=False)
    assert first == ["id", "userName"]
    assert first is second
    assert preserved == ["ID", "userName"]

    bounded_cache: dict[tuple[tuple[str, ...], bool], list[str]] = {
        ((f"COL_{idx}",), True): [f"col_{idx}"] for idx in range(256)
    }
    oldest_key = (("COL_0",), True)
    result = resolve_column_names([("COL_NEW", "INT")], bounded_cache)
    assert result == ["col_new"]
    assert len(bounded_cache) == 256
    assert oldest_key not in bounded_cache


@pytest.mark.parametrize(
    ("fetched_data", "use_converter", "expected_rows"),
    [
        ([(1, "alice", '{"tier": "gold"}')], True, [(1, "alice", {"tier": "gold"})]),
        ([(1, "alice", '{"tier": "gold"}')], False, [(1, "alice", '{"tier": "gold"}')]),
        ([{"ID": 2, "userName": "bob", "PAYLOAD": '{"a": 1}'}], True, [(2, "bob", {"a": 1})]),
        ([{"id": 3, "userName": "carol", "payload": '{"b": 2}'}], True, [(3, "carol", {"b": 2})]),
        ([_NamedRow(4, "dave", '{"c": 3}')], True, [(4, "dave", {"c": 3})]),
        ([_AsDictRow({"ID": 5, "userName": "erin", "PAYLOAD": '{"d": 4}'})], True, [(5, "erin", {"d": 4})]),
        ([SimpleNamespace(ID=6, userName="frank", PAYLOAD='{"e": 5}')], True, [(6, "frank", {"e": 5})]),
        ([], True, []),
        (None, True, []),
    ],
)
def test_collect_rows_variants_and_casing(
    fetched_data: Any, use_converter: bool, expected_rows: list[tuple[Any, ...]]
) -> None:
    """collect_rows normalizes sequence, mapping, and named-row inputs and decodes VARIANT payloads."""
    description = [
        ("ID", "INT", None, None, None, None, False),
        ("userName", "STRING", None, None, None, None, True),
        ("PAYLOAD", "VARIANT", None, None, None, None, True),
    ]
    cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
    converter = DatabricksOutputConverter() if use_converter else None
    rows, names, fmt = collect_rows(fetched_data, description, cache, converter=converter)
    assert rows == expected_rows
    assert names == ["id", "userName", "payload"]
    assert fmt == "tuple"


def test_collect_rows_without_description() -> None:
    """collect_rows handles mapping and tuple rows gracefully when cursor.description is absent."""
    cache: dict[tuple[tuple[str, ...], bool], list[str]] = {}
    rows, names, fmt = collect_rows([{"a": 1, "b": 2}], None, cache)
    assert rows == [(1, 2)]
    assert names == []
    assert fmt == "tuple"


@pytest.mark.parametrize(
    ("cursor", "expected"),
    [
        (SimpleNamespace(rowcount=None), -1),
        (SimpleNamespace(rowcount=-1), -1),
        (SimpleNamespace(rowcount=-10), -1),
        (SimpleNamespace(rowcount=0), 0),
        (SimpleNamespace(rowcount=5), 5),
        (SimpleNamespace(rowcount=True), -1),
        (SimpleNamespace(rowcount=False), -1),
        (SimpleNamespace(), -1),
    ],
)
def test_resolve_rowcount(cursor: Any, expected: int) -> None:
    """resolve_rowcount returns nonnegative integer row counts and -1 otherwise."""
    assert resolve_rowcount(cursor) == expected


@pytest.mark.parametrize(
    ("parameters", "expected"),
    [
        (None, None),
        ([], None),
        ((), None),
        ({}, None),
        ([1, "a"], [1, "a"]),
        ((1, "a"), (1, "a")),
        ({"id": 1}, {"id": 1}),
    ],
)
def test_normalize_execute_parameters(parameters: Any, expected: Any) -> None:
    """Empty parameter containers normalize to None while populated payloads pass through."""
    assert normalize_execute_parameters(parameters) == expected


@pytest.mark.parametrize(
    ("parameters", "expected"),
    [
        (None, []),
        ([], []),
        ([(1,), (2,)], [(1,), (2,)]),
        (((i,) for i in range(3)), [(0,), (1,), (2,)]),
        (({"id": 1}, {"id": 2}), [{"id": 1}, {"id": 2}]),
    ],
)
def test_normalize_many_parameters(parameters: Any, expected: list[Any]) -> None:
    """Batch parameters materialize into a list for executemany."""
    assert normalize_many_parameters(parameters) == expected


@pytest.mark.parametrize(
    ("type_code", "precision", "scale", "expected_arrow"),
    [
        ("BOOLEAN", None, None, pa.bool_()),
        ("boolean", None, None, pa.bool_()),
        ("TINYINT", None, None, pa.int8()),
        ("BYTE", None, None, pa.int8()),
        ("SMALLINT", None, None, pa.int16()),
        ("SHORT", None, None, pa.int16()),
        ("INT", None, None, pa.int32()),
        ("INTEGER", None, None, pa.int32()),
        ("BIGINT", None, None, pa.int64()),
        ("LONG", None, None, pa.int64()),
        ("FLOAT", None, None, pa.float32()),
        ("DOUBLE", None, None, pa.float64()),
        ("DECIMAL", None, None, pa.decimal128(38, 9)),
        ("NUMERIC", None, None, pa.decimal128(38, 9)),
        ("DECIMAL(10,2)", None, None, pa.decimal128(10, 2)),
        ("decimal(12, 4)", None, None, pa.decimal128(12, 4)),
        ("DECIMAL(10)", None, None, pa.decimal128(10, 0)),
        ("DECIMAL", 10, 2, pa.decimal128(10, 2)),
        ("DECIMAL", 50, 2, pa.decimal128(38, 2)),
        ("DECIMAL", 0, 0, pa.decimal128(1, 0)),
        ("DECIMAL", 5, 9, pa.decimal128(5, 5)),
        ("DATE", None, None, pa.date32()),
        ("TIMESTAMP", None, None, pa.timestamp("us", tz="UTC")),
        ("TIMESTAMP_NTZ", None, None, pa.timestamp("us")),
        ("BINARY", None, None, pa.binary()),
        ("STRING", None, None, pa.string()),
        ("VARCHAR(255)", None, None, pa.string()),
        ("CHAR(8)", None, None, pa.string()),
        ("VARIANT", None, None, pa.string()),
        ("ARRAY<INT>", None, None, pa.string()),
        ("MAP<STRING, INT>", None, None, pa.string()),
        ("STRUCT<a: INT>", None, None, pa.string()),
        ("UNKNOWN_TYPE", None, None, pa.string()),
        (None, None, None, pa.string()),
        (99, None, None, pa.string()),
    ],
)
def test_databricks_type_code_to_arrow_type(
    type_code: str | int | None, precision: int | None, scale: int | None, expected_arrow: Any
) -> None:
    """Databricks SQL type codes map to expected PyArrow scalar and decimal types."""
    assert databricks_type_code_to_arrow_type(type_code, precision, scale) == expected_arrow


def test_build_empty_arrow_table_from_description() -> None:
    """build_empty_arrow_table_from_description preserves names, types, and nullability."""
    description = [
        ("ID", "INT", None, None, None, None, False),
        ("BIG_ID", "BIGINT", None, None, None, None, True),
        ("AMOUNT", "DECIMAL(10,2)", None, None, None, None, False),
        ("CREATED_AT", "TIMESTAMP", None, None, None, None, True),
        ("LOCAL_TS", "TIMESTAMP_NTZ", None, None, None, None, None),
        ("RAW_BYTES", "BINARY", None, None, None, None, True),
        ("userName", "VARIANT", None, None, None, None, True),
    ]
    table = build_empty_arrow_table_from_description(description, {"enable_lowercase_column_names": True})
    assert isinstance(table, pa.Table)
    assert table.num_rows == 0
    assert table.column_names == ["id", "big_id", "amount", "created_at", "local_ts", "raw_bytes", "userName"]
    assert table.schema.field("id").type == pa.int32()
    assert table.schema.field("id").nullable is False
    assert table.schema.field("big_id").type == pa.int64()
    assert table.schema.field("big_id").nullable is True
    assert table.schema.field("amount").type == pa.decimal128(10, 2)
    assert table.schema.field("amount").nullable is False
    assert table.schema.field("created_at").type == pa.timestamp("us", tz="UTC")
    assert table.schema.field("local_ts").type == pa.timestamp("us")
    assert table.schema.field("local_ts").nullable is True
    assert table.schema.field("raw_bytes").type == pa.binary()
    assert table.schema.field("userName").type == pa.string()

    preserved = build_empty_arrow_table_from_description(
        [_ColumnMeta("PRICE", "DECIMAL", precision=8, scale=3, is_nullable=False)],
        {"enable_lowercase_column_names": False},
    )
    assert preserved.num_rows == 0
    assert preserved.column_names == ["PRICE"]
    assert preserved.schema.field("PRICE").type == pa.decimal128(8, 3)
    assert preserved.schema.field("PRICE").nullable is False

    empty = build_empty_arrow_table_from_description(None, {})
    assert empty.num_rows == 0
    assert empty.num_columns == 0


def test_arrow_helpers_raise_missing_dependency_when_pyarrow_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Arrow helpers raise MissingDependencyError targeting databricks extra when pyarrow is missing."""
    core_module = importlib.import_module("sqlspec.adapters.databricks.core")
    monkeypatch.setattr(core_module, "import_optional", lambda _name: None)

    with pytest.raises(MissingDependencyError, match="pyarrow"):
        databricks_type_code_to_arrow_type("INT")

    with pytest.raises(MissingDependencyError, match="pyarrow"):
        build_empty_arrow_table_from_description([("ID", "INT", None, None, None, None, True)], {})


def test_volume_sql_builders_escape_backslash_before_single_quote() -> None:
    """Spark SQL string literals escape backslashes before single quotes."""
    raw = "dir\\o'brien"
    put_sql = build_put_volume_sql(raw, "/Volumes/cat/sch/vol/a\\b'c.parquet")
    copy_sql = build_copy_into_volume_sql("tbl", "/Volumes/cat/sch/vol/a\\b'c.parquet")
    remove_sql = build_remove_volume_sql("/Volumes/cat/sch/vol/a\\b'c.parquet")

    assert put_sql == "PUT 'dir\\\\o\\'brien' INTO '/Volumes/cat/sch/vol/a\\\\b\\'c.parquet' OVERWRITE"
    assert copy_sql == "COPY INTO tbl FROM '/Volumes/cat/sch/vol/a\\\\b\\'c.parquet' FILEFORMAT = PARQUET"
    assert remove_sql == "REMOVE '/Volumes/cat/sch/vol/a\\\\b\\'c.parquet'"
