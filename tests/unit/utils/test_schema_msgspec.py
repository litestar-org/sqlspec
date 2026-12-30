"""Tests for msgspec schema conversion."""

import datetime as dt
import sys
from collections.abc import Iterator, Mapping
from typing import Annotated, Any, Generic, TypeVar
from uuid import UUID

import msgspec
import pytest

import sqlspec.utils.schema as schema_utils
import sqlspec.utils.schema._msgspec as schema_msgspec
import sqlspec.utils.schema._numpy as schema_numpy
from sqlspec.core import SQL, SQLResult
from sqlspec.utils.schema import (
    _DEFAULT_TYPE_DECODERS,
    _TUPLE_HYDRATE_FALLBACK,
    _default_msgspec_deserializer,
    _reset_schema_caches,
    to_schema,
    to_value_type,
    try_hydrate_tuple_row,
    try_hydrate_tuple_row_to_msgspec,
    try_hydrate_tuple_rows,
    try_hydrate_tuple_rows_to_msgspec,
)
from sqlspec.utils.schema._msgspec import MSGSPEC_CODEC, MsgspecCodec, _MsgspecPlan
from sqlspec.utils.schema._numpy import NumpyConverter


def _upper_field(name: str) -> str:
    return name.upper()


class CamelChild(msgspec.Struct, rename="camel"):
    item_name: str
    item_count: int


class SingleWordEnvelope(msgspec.Struct, rename="camel"):
    rows: list[CamelChild]
    total: int


class KebabEnvelope(msgspec.Struct, rename="kebab"):
    child_rows: list[CamelChild]


class ExplicitAliasChild(msgspec.Struct):
    display_name: str = msgspec.field(name="label")


class CallableAliasEnvelope(msgspec.Struct, rename=_upper_field):
    child: ExplicitAliasChild
    item_count: int


class OptionalCollectionEnvelope(msgspec.Struct):
    child: Annotated[CamelChild | None, "nested child"]
    children: tuple[CamelChild, ...]
    children_by_key: dict[str, CamelChild]


class ArbitraryPayloadEnvelope(msgspec.Struct, rename="camel"):
    metadata: dict[str, object]


class StrictEnvelope(msgspec.Struct, rename="camel", forbid_unknown_fields=True):
    child: CamelChild


def test_msgspec_single_word_envelope_decodes_nested_encoded_field_names() -> None:
    result = to_schema({"rows": [{"itemName": "a", "itemCount": 1}], "total": 1}, schema_type=SingleWordEnvelope)

    assert result == SingleWordEnvelope(rows=[CamelChild(item_name="a", item_count=1)], total=1)


def test_msgspec_single_word_envelope_decodes_batch() -> None:
    result = to_schema(
        [
            {"rows": [{"itemName": "a", "itemCount": 1}], "total": 1},
            {"rows": [{"itemName": "b", "itemCount": 2}], "total": 1},
        ],
        schema_type=SingleWordEnvelope,
    )

    assert result == [
        SingleWordEnvelope(rows=[CamelChild(item_name="a", item_count=1)], total=1),
        SingleWordEnvelope(rows=[CamelChild(item_name="b", item_count=2)], total=1),
    ]


def test_msgspec_mixed_parent_and_child_rename_conventions() -> None:
    result = to_schema({"child_rows": [{"itemName": "a", "itemCount": 1}]}, schema_type=KebabEnvelope)

    assert result == KebabEnvelope(child_rows=[CamelChild(item_name="a", item_count=1)])


def test_msgspec_callable_and_explicit_aliases() -> None:
    result = to_schema({"child": {"label": "Ada"}, "item_count": 1}, schema_type=CallableAliasEnvelope)

    assert result == CallableAliasEnvelope(child=ExplicitAliasChild(display_name="Ada"), item_count=1)


def test_msgspec_optional_and_collection_fields() -> None:
    child = {"itemName": "a", "itemCount": 1}
    result = to_schema(
        {"child": child, "children": [child], "children_by_key": {"arbitrary_key": child}},
        schema_type=OptionalCollectionEnvelope,
    )

    expected = CamelChild(item_name="a", item_count=1)
    assert result == OptionalCollectionEnvelope(
        child=expected, children=(expected,), children_by_key={"arbitrary_key": expected}
    )


def test_msgspec_opt_in_normalizes_declared_nested_fields() -> None:
    child = {"item_name": "python", "itemName": "encoded", "item_count": 1}
    row = {"child": child, "children": [child], "children_by_key": {"arbitrary_key": child}}
    expected = CamelChild(item_name="encoded", item_count=1)

    with pytest.raises(msgspec.ValidationError, match="itemCount"):
        to_schema(row, schema_type=OptionalCollectionEnvelope)

    assert to_schema(row, schema_type=OptionalCollectionEnvelope, normalize_nested=True) == OptionalCollectionEnvelope(
        child=expected, children=(expected,), children_by_key={"arbitrary_key": expected}
    )
    assert child == {"item_name": "python", "itemName": "encoded", "item_count": 1}


def test_msgspec_opt_in_normalizes_nested_list_in_batch() -> None:
    row = {"child_rows": [{"item_name": "a", "itemCount": 1}]}

    assert to_schema([row], schema_type=KebabEnvelope, normalize_nested=True) == [
        KebabEnvelope(child_rows=[CamelChild(item_name="a", item_count=1)])
    ]


def test_msgspec_opt_in_respects_explicit_nested_alias() -> None:
    row = {"child": {"display_name": "Ada"}, "item_count": 1}

    assert to_schema(row, schema_type=CallableAliasEnvelope, normalize_nested=True) == CallableAliasEnvelope(
        child=ExplicitAliasChild(display_name="Ada"), item_count=1
    )


def test_msgspec_optional_field_accepts_none() -> None:
    result = to_schema({"child": None, "children": [], "children_by_key": {}}, schema_type=OptionalCollectionEnvelope)

    assert result == OptionalCollectionEnvelope(child=None, children=(), children_by_key={})


def test_msgspec_already_encoded_keys_are_unchanged() -> None:
    result = to_schema({"rows": [{"itemName": "a", "itemCount": 1}], "total": 1}, schema_type=SingleWordEnvelope)

    assert result == SingleWordEnvelope(rows=[CamelChild(item_name="a", item_count=1)], total=1)


def test_msgspec_encoded_key_wins_over_python_alias() -> None:
    result = to_schema(
        {"rows": [{"item_name": "python", "itemName": "encoded", "item_count": 1, "itemCount": 2}], "total": 1},
        schema_type=SingleWordEnvelope,
    )

    assert result.rows == [CamelChild(item_name="encoded", item_count=2)]


def test_msgspec_arbitrary_mapping_keys_are_preserved() -> None:
    metadata = {"snake_case": {"nested_key": "value"}}
    result = to_schema({"metadata": metadata}, schema_type=ArbitraryPayloadEnvelope)

    assert result.metadata == metadata


def test_msgspec_unknown_fields_remain_validation_errors() -> None:
    with pytest.raises(msgspec.ValidationError, match="unknown_field"):
        to_schema({"child": {"itemName": "a", "itemCount": 1}, "unknown_field": True}, schema_type=StrictEnvelope)
    with pytest.raises(msgspec.ValidationError, match="unknown_field"):
        to_schema(
            {"child": {"item_name": "a", "item_count": 1}, "unknown_field": True},
            schema_type=StrictEnvelope,
            normalize_nested=True,
        )


def test_msgspec_ambiguous_union_is_not_normalized() -> None:
    payload = {"item_name": "a", "item_count": 1}

    assert MSGSPEC_CODEC.normalize_input(payload, CamelChild | int) is payload


def test_msgspec_field_plan_is_cached(monkeypatch: pytest.MonkeyPatch) -> None:
    class CachedStruct(msgspec.Struct, rename="camel"):
        item_name: str

    original_fields = msgspec.structs.fields
    call_count = 0

    def count_fields(schema_type: type) -> tuple[msgspec.structs.FieldInfo, ...]:
        nonlocal call_count
        call_count += 1
        return original_fields(schema_type)

    monkeypatch.setattr(msgspec.structs, "fields", count_fields)
    assert to_schema({"item_name": "a"}, schema_type=CachedStruct) == CachedStruct(item_name="a")
    assert to_schema({"item_name": "b"}, schema_type=CachedStruct) == CachedStruct(item_name="b")
    assert call_count == 1


class Prefs(msgspec.Struct, rename="camel"):
    theme: str = "light"
    is_admin: bool = False


class PrefsUser(msgspec.Struct, rename="camel"):
    id: int
    is_admin: bool = False
    prefs: Prefs | None = None


def test_nested_python_name_does_not_set_renamed_field() -> None:
    payload = {"id": 1, "prefs": {"theme": "dark", "is_admin": True}}

    result = to_schema(payload, schema_type=PrefsUser)

    assert result.prefs is not None
    assert result.prefs.is_admin is False
    assert result == msgspec.convert(payload, PrefsUser)


def test_nested_python_name_does_not_set_renamed_field_in_batch() -> None:
    result = to_schema([{"id": 1, "prefs": {"theme": "dark", "is_admin": True}}], schema_type=PrefsUser)

    assert result[0].prefs is not None
    assert result[0].prefs.is_admin is False


def test_top_level_python_names_still_normalize() -> None:
    assert to_schema({"id": 1, "is_admin": True}, schema_type=PrefsUser).is_admin is True


@pytest.mark.parametrize(
    ("annotation", "expected"),
    [
        (int, False),
        (str | None, False),
        (str | msgspec.UnsetType, False),
        (list[int], False),
        (list[str], False),
        (dict[str, str], False),
        (tuple[int, ...], False),
        (set[str], False),
        (list[CamelChild], True),
        (dict[str, CamelChild], True),
        (dict[str, object], True),
        (CamelChild | None, True),
        (list[Any], True),
    ],
)
def test_field_type_needs_nested_normalization_tightened(annotation: Any, expected: bool) -> None:
    """Scalar containers stay on the fast path while nested Struct or Any containers normalize."""
    assert MSGSPEC_CODEC._field_type_needs_nested_normalization(annotation) is expected


def test_convert_msgspec_skips_numpy_fallback_when_absent(monkeypatch: pytest.MonkeyPatch) -> None:
    """Validation errors on inputs without ndarray do not run _convert_numpy_recursive."""

    class _Item(msgspec.Struct):
        count: int

    def fail_numpy(_obj: Any) -> Any:
        pytest.fail("_convert_numpy_recursive should not run when no ndarray is present")

    monkeypatch.setattr(schema_numpy, "_convert_numpy_recursive", fail_numpy)
    with pytest.raises(msgspec.ValidationError):
        to_schema({"count": "bad"}, schema_type=_Item)


def test_convert_msgspec_flat_primitive_dict_fast_path() -> None:
    """Flat primitive structs convert dicts and batches cleanly without breaking heterogeneous fallbacks."""

    class _FlatRow(msgspec.Struct):
        id: int
        name: str
        ratio: float
        active: bool = True

    rows = [{"id": 1, "name": "a", "ratio": 1.5}, {"id": 2, "name": "b", "ratio": 2.5, "active": False}]
    converted = to_schema(rows, schema_type=_FlatRow)
    assert converted == [
        _FlatRow(id=1, name="a", ratio=1.5, active=True),
        _FlatRow(id=2, name="b", ratio=2.5, active=False),
    ]


class _ArrayLikeStruct(msgspec.Struct, array_like=True):
    id: int
    name: str


class _TagBoolStruct(msgspec.Struct, tag=True):
    id: int
    name: str


class _TagStringStruct(msgspec.Struct, tag="v1"):
    id: int
    name: str


class _TagFieldStruct(msgspec.Struct, tag_field="kind"):
    id: int
    name: str


class _PostInitStruct(msgspec.Struct):
    id: int
    name: str

    def __post_init__(self) -> None:
        if self.id < 0:
            msg = "id must be non-negative"
            raise ValueError(msg)


@pytest.mark.parametrize(
    "schema_type",
    [
        pytest.param(_ArrayLikeStruct, id="array_like"),
        pytest.param(_TagBoolStruct, id="tag_bool"),
        pytest.param(_TagStringStruct, id="tag_string"),
        pytest.param(_TagFieldStruct, id="tag_field"),
        pytest.param(_PostInitStruct, id="post_init"),
    ],
)
def test_tuple_hydration_rejects_array_like_tag_and_post_init(schema_type: type[msgspec.Struct]) -> None:
    """Structs with array_like, tag, tag_field, or __post_init__ must opt out of direct tuple hydration."""
    assert MSGSPEC_CODEC.get_plan(schema_type).tuple_plan is None
    assert try_hydrate_tuple_row_to_msgspec((1, "a"), ["id", "name"], schema_type) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_rows_to_msgspec([(1, "a")], ["id", "name"], schema_type) is None


def test_post_init_and_array_like_preserve_msgspec_validation_error() -> None:
    """Fallback to msgspec.convert preserves ValidationError wrapping for __post_init__, array_like, and tag."""
    post_init_result = SQLResult(
        statement=SQL("SELECT id, name FROM items"),
        data=[(-1, "bad")],
        rows_affected=1,
        column_names=["id", "name"],
        row_format="tuple",
    )
    with pytest.raises(msgspec.ValidationError, match="id must be non-negative"):
        post_init_result.all(schema_type=_PostInitStruct)
    with pytest.raises(msgspec.ValidationError, match="id must be non-negative"):
        post_init_result.one(schema_type=_PostInitStruct)

    array_like_result = SQLResult(
        statement=SQL("SELECT id, name FROM items"),
        data=[(1, "a")],
        rows_affected=1,
        column_names=["id", "name"],
        row_format="tuple",
    )
    with pytest.raises(msgspec.ValidationError):
        array_like_result.all(schema_type=_ArrayLikeStruct)

    tagged_bad_result = SQLResult(
        statement=SQL("SELECT type, id, name FROM items"),
        data=[("wrong", 1, "a")],
        rows_affected=1,
        column_names=["type", "id", "name"],
        row_format="tuple",
    )
    with pytest.raises(msgspec.ValidationError):
        tagged_bad_result.all(schema_type=_TagStringStruct)


def test_msgspec_codec_partial_cache_eviction_and_reset() -> None:
    """MsgspecCodec retains the newest half of cached plans on overflow and clears on reset_cache."""
    codec = MsgspecCodec()
    dynamic_types = [msgspec.defstruct(f"DynStruct{idx}", [("id", int)]) for idx in range(1025)]

    for struct_type in dynamic_types[:1024]:
        plan = codec.get_plan(struct_type)
        assert isinstance(plan, _MsgspecPlan)
    assert len(codec._field_cache) == 1024

    codec.get_plan(dynamic_types[1024])
    assert len(codec._field_cache) == 513
    assert dynamic_types[0] not in codec._field_cache
    assert dynamic_types[511] not in codec._field_cache
    assert dynamic_types[512] in codec._field_cache
    assert dynamic_types[1023] in codec._field_cache
    assert dynamic_types[1024] in codec._field_cache

    codec.reset_cache()
    assert len(codec._field_cache) == 0
    assert len(codec._mapped_plan_cache) == 0
    assert len(codec._decoder_cache) == 0


class _Arity1(msgspec.Struct):
    a: int


class _Arity2(msgspec.Struct):
    a: int
    b: str


class _Arity3(msgspec.Struct):
    a: int
    b: str
    c: float


class _Arity4(msgspec.Struct):
    a: int
    b: str
    c: float
    d: bool


class _Arity5(msgspec.Struct):
    a: int
    b: str
    c: float
    d: bool
    e: bytes


class _Arity6(msgspec.Struct):
    a: int
    b: str
    c: float
    d: bool
    e: bytes
    f: dt.date


@pytest.mark.parametrize(
    ("schema_type", "columns", "row", "expected"),
    [
        pytest.param(_Arity1, ["a"], (1,), _Arity1(1), id="arity_1"),
        pytest.param(_Arity2, ["a", "b"], (1, "x"), _Arity2(1, "x"), id="arity_2"),
        pytest.param(_Arity3, ["a", "b", "c"], (1, "x", 1.5), _Arity3(1, "x", 1.5), id="arity_3"),
        pytest.param(_Arity4, ["a", "b", "c", "d"], (1, "x", 1.5, True), _Arity4(1, "x", 1.5, True), id="arity_4"),
        pytest.param(
            _Arity5,
            ["a", "b", "c", "d", "e"],
            (1, "x", 1.5, True, b"ok"),
            _Arity5(1, "x", 1.5, True, b"ok"),
            id="arity_5",
        ),
        pytest.param(
            _Arity6,
            ["a", "b", "c", "d", "e", "f"],
            (1, "x", 1.5, True, b"ok", dt.date(2026, 5, 1)),
            _Arity6(1, "x", 1.5, True, b"ok", dt.date(2026, 5, 1)),
            id="arity_6",
        ),
    ],
)
def test_single_row_tuple_hydration_bypasses_batch_wrapper(
    monkeypatch: pytest.MonkeyPatch,
    schema_type: type[msgspec.Struct],
    columns: list[str],
    row: tuple[Any, ...],
    expected: msgspec.Struct,
) -> None:
    """Single-row tuple hydration calls hydrate_row directly without batch wrapper lists."""

    def fail_batch(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("try_hydrate_tuple_row_to_msgspec should not delegate to try_hydrate_tuple_rows_to_msgspec")

    monkeypatch.setattr(schema_utils, "try_hydrate_tuple_rows_to_msgspec", fail_batch)
    assert try_hydrate_tuple_row_to_msgspec(row, columns, schema_type) == expected


def test_single_row_tuple_hydration_mapped_and_fallbacks() -> None:
    """Single-row hydration supports reordered columns with defaults and returns sentinel on mismatch."""

    class _WithDefault(msgspec.Struct):
        id: int
        name: str
        active: bool = True

    class _Strict(msgspec.Struct, forbid_unknown_fields=True):
        id: int
        name: str

    assert try_hydrate_tuple_row_to_msgspec(("Ada", 1), ["name", "id"], _WithDefault) == _WithDefault(1, "Ada", True)
    assert (
        try_hydrate_tuple_row_to_msgspec({"id": 1, "name": "Ada"}, ["id", "name"], _Strict) is _TUPLE_HYDRATE_FALLBACK
    )
    assert try_hydrate_tuple_row_to_msgspec((1,), ["id", "name"], _Strict) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_row_to_msgspec((1, "Ada", 9), ["id", "name", "extra"], _Strict) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_row_to_msgspec(("1", "Ada"), ["id", "name"], _Strict) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_row_to_msgspec((1,), ["id"], _WithDefault) is _TUPLE_HYDRATE_FALLBACK


@pytest.mark.parametrize(
    ("columns", "rows"),
    [
        pytest.param(
            ["id", "day"],
            [(1, dt.date(2026, 5, 1)), (2, dt.date(2026, 5, 2)), (3, "2026-05-03"), (4, dt.date(2026, 5, 4))],
            id="exact_column_order",
        ),
        pytest.param(
            ["day", "id"],
            [(dt.date(2026, 5, 1), 1), (dt.date(2026, 5, 2), 2), ("2026-05-03", 3), (dt.date(2026, 5, 4), 4)],
            id="reordered_columns",
        ),
    ],
)
def test_batch_tuple_hydration_coerces_only_failing_rows(
    monkeypatch: pytest.MonkeyPatch, columns: list[str], rows: list[tuple[Any, ...]]
) -> None:
    """Batch hydration coerces only rows failing exact leaf checks without discarding valid rows."""

    class _DatedRow(msgspec.Struct):
        id: int
        day: dt.date

    original_convert = schema_msgspec.convert
    convert_calls = 0

    def spy_convert(*args: Any, **kwargs: Any) -> Any:
        nonlocal convert_calls
        convert_calls += 1
        return original_convert(*args, **kwargs)

    monkeypatch.setattr(schema_msgspec, "convert", spy_convert)
    hydrated = try_hydrate_tuple_rows_to_msgspec(rows, columns, _DatedRow)

    assert hydrated == [
        _DatedRow(1, dt.date(2026, 5, 1)),
        _DatedRow(2, dt.date(2026, 5, 2)),
        _DatedRow(3, dt.date(2026, 5, 3)),
        _DatedRow(4, dt.date(2026, 5, 4)),
    ]
    assert convert_calls == 1


class _Arity1Float(msgspec.Struct):
    a: float


@pytest.mark.parametrize(
    ("schema_type", "columns", "rows", "expected"),
    [
        pytest.param(_Arity1Float, ["a"], [(1.5,), (2,)], [_Arity1Float(1.5), _Arity1Float(2.0)], id="arity_1"),
        pytest.param(
            _Arity3,
            ["a", "b", "c"],
            [(1, "x", 1.5), (2, "y", 3)],
            [_Arity3(1, "x", 1.5), _Arity3(2, "y", 3.0)],
            id="arity_3",
        ),
        pytest.param(
            _Arity4,
            ["a", "b", "c", "d"],
            [(1, "x", 1.5, True), (2, "y", 3, False)],
            [_Arity4(1, "x", 1.5, True), _Arity4(2, "y", 3.0, False)],
            id="arity_4",
        ),
        pytest.param(
            _Arity5,
            ["a", "b", "c", "d", "e"],
            [(1, "x", 1.5, True, b"a"), (2, "y", 3, False, b"b")],
            [_Arity5(1, "x", 1.5, True, b"a"), _Arity5(2, "y", 3.0, False, b"b")],
            id="arity_5",
        ),
        pytest.param(
            _Arity6,
            ["a", "b", "c", "d", "e", "f"],
            [(1, "x", 1.5, True, b"a", dt.date(2026, 5, 1)), (2, "y", 2.5, False, b"b", "2026-05-02")],
            [
                _Arity6(1, "x", 1.5, True, b"a", dt.date(2026, 5, 1)),
                _Arity6(2, "y", 2.5, False, b"b", dt.date(2026, 5, 2)),
            ],
            id="arity_6",
        ),
    ],
)
def test_batch_tuple_hydration_mixed_coercion_across_arities(
    monkeypatch: pytest.MonkeyPatch,
    schema_type: type[msgspec.Struct],
    columns: list[str],
    rows: list[tuple[Any, ...]],
    expected: list[msgspec.Struct],
) -> None:
    """Mixed exact and coerced rows succeed across unrolled and generic arity hydration paths."""
    original_convert = schema_msgspec.convert
    convert_calls = 0

    def spy_convert(*args: Any, **kwargs: Any) -> Any:
        nonlocal convert_calls
        convert_calls += 1
        return original_convert(*args, **kwargs)

    monkeypatch.setattr(schema_msgspec, "convert", spy_convert)
    assert try_hydrate_tuple_rows_to_msgspec(rows, columns, schema_type) == expected
    assert convert_calls == 1


@pytest.mark.parametrize(
    ("columns", "rows"),
    [
        pytest.param(["a", "b"], [(1, "ok"), (2,)], id="exact_short_row"),
        pytest.param(["a", "b"], [(1, "ok"), {"a": 2, "b": "dict"}], id="exact_non_tuple_row"),
        pytest.param(["b", "a"], [("ok", 1), ("short",)], id="mapped_short_row"),
        pytest.param(["b", "a"], [("ok", 1), ["list", 2]], id="mapped_non_tuple_row"),
    ],
)
def test_batch_tuple_hydration_returns_none_on_structural_failures(columns: list[str], rows: list[Any]) -> None:
    """Batch hydration returns None only when structural preconditions fail."""
    assert try_hydrate_tuple_rows_to_msgspec(rows, columns, _Arity2) is None


def test_msgspec_field_plan_precomputes_only_nested_fields() -> None:
    """Field plan nested_fields contains only fields requiring nested normalization."""
    plan = MSGSPEC_CODEC.get_plan(PrefsUser)
    assert isinstance(plan, _MsgspecPlan)
    assert len(plan.fields) == 3
    assert plan.has_renames is True
    assert plan.has_nested_struct is True
    assert tuple(field[0] for field in plan.nested_fields) == ("prefs",)


@pytest.mark.parametrize(
    ("target_type", "raw_value", "custom_marker"),
    [
        pytest.param(UUID, "12345678-1234-5678-1234-567812345678", "custom-uuid", id="uuid"),
        pytest.param(dt.datetime, "2026-05-01T10:20:30Z", "custom-datetime", id="datetime"),
        pytest.param(dt.date, "2026-05-01", "custom-date", id="date"),
        pytest.param(dt.time, "10:20:30", "custom-time", id="time"),
    ],
)
def test_default_msgspec_deserializer_custom_type_decoders_override_shortcuts(
    target_type: type[Any], raw_value: str, custom_marker: str
) -> None:
    """Custom type_decoders run before exact-type shortcuts for UUID, datetime, date, and time."""

    def match_target(candidate: Any) -> bool:
        return candidate is target_type

    def decode_custom(_t: Any, _v: Any) -> str:
        return custom_marker

    assert _default_msgspec_deserializer(target_type, raw_value, type_decoders=[(match_target, decode_custom)]) == (
        custom_marker
    )
    default_none = _default_msgspec_deserializer(target_type, raw_value, type_decoders=None)
    default_list = _default_msgspec_deserializer(target_type, raw_value, type_decoders=_DEFAULT_TYPE_DECODERS)
    assert isinstance(default_none, target_type)
    assert default_none == default_list


def test_numpy_converter_does_not_import_numpy_when_unloaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """NumpyConverter checks sys.modules lazily and never imports numpy on its own."""
    monkeypatch.delitem(sys.modules, "numpy", raising=False)
    converter = NumpyConverter()
    payload = {"values": [1, 2, 3]}

    assert converter.ndarray_type() is None
    assert converter.convert_recursive(payload) is payload
    assert "numpy" not in sys.modules


_GenericT = TypeVar("_GenericT")


class _GenericBox(msgspec.Struct, Generic[_GenericT]):
    value: _GenericT
    label: str = "default"


class _CamelGenericBox(msgspec.Struct, Generic[_GenericT], rename="camel"):
    item_value: _GenericT
    item_label: str = "default"


class _StrictCamelItem(msgspec.Struct, rename="camel", forbid_unknown_fields=True):
    item_name: str
    item_count: int = 0


class _SwapAliasStruct(msgspec.Struct):
    a: str = msgspec.field(name="b")
    b: str = msgspec.field(name="a")


class _KwOnlyStruct(msgspec.Struct, kw_only=True):
    id: int
    name: str
    active: bool = True
    token: str = msgspec.field(default_factory=lambda: "auto")


class _StrictKwOnlyCamelStruct(msgspec.Struct, kw_only=True, rename="camel", forbid_unknown_fields=True):
    user_id: int
    display_name: str
    is_active: bool = True


class _PositionalBase(msgspec.Struct):
    id: int


class _MixedKwOnlyChild(_PositionalBase, kw_only=True):
    label: str
    note: str = "none"


class _MetaConstrainedStruct(msgspec.Struct):
    id: Annotated[int, msgspec.Meta(gt=0)]
    name: str


class _MetaOptionalConstrainedStruct(msgspec.Struct):
    id: Annotated[int, msgspec.Meta(gt=0)] | None
    name: str


class _MetaKwOnlyStruct(msgspec.Struct, kw_only=True):
    id: Annotated[int, msgspec.Meta(gt=0)]
    name: str


class _MetaCamelStruct(msgspec.Struct, rename="camel"):
    item_id: Annotated[int, msgspec.Meta(gt=0)]
    item_name: str


class _ReadOnlyMap(Mapping[str, Any]):
    __slots__ = ("_data",)

    def __init__(self, data: dict[str, Any]) -> None:
        self._data = data

    def __getitem__(self, key: str) -> Any:
        return self._data[key]

    def __iter__(self) -> Iterator[str]:
        return iter(self._data)

    def __len__(self) -> int:
        return len(self._data)


def test_tuple_hydration_rename_camel_and_explicit_aliases(monkeypatch: pytest.MonkeyPatch) -> None:
    """rename='camel' and explicit msgspec.field(name=...) hydrate directly and keep encode_name precedence."""
    _reset_schema_caches()
    plan = MSGSPEC_CODEC.get_plan(CamelChild)
    assert plan.tuple_plan is not None
    assert plan.tuple_plan.is_kw_only is False

    def fail_convert(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("direct tuple hydration should not invoke msgspec.convert on exact leaf matches")

    monkeypatch.setattr(schema_msgspec, "convert", fail_convert)

    assert try_hydrate_tuple_row(("pen", 3), ["item_name", "item_count"], CamelChild) == CamelChild("pen", 3)
    assert try_hydrate_tuple_row(("pen", 3), ["itemName", "itemCount"], CamelChild) == CamelChild("pen", 3)
    assert try_hydrate_tuple_rows([("pen", 3), ("ink", 5)], ["item_name", "item_count"], CamelChild) == [
        CamelChild("pen", 3),
        CamelChild("ink", 5),
    ]
    assert try_hydrate_tuple_rows([(3, "pen")], ["item_count", "item_name"], CamelChild) == [CamelChild("pen", 3)]
    assert (CamelChild, ("item_count", "item_name")) in MSGSPEC_CODEC._mapped_plan_cache

    assert try_hydrate_tuple_row(("python", "encoded", 2), ["item_name", "itemName", "item_count"], CamelChild) == (
        CamelChild("encoded", 2)
    )
    assert try_hydrate_tuple_row(("encoded", "python", 2), ["itemName", "item_name", "item_count"], CamelChild) == (
        CamelChild("encoded", 2)
    )
    assert try_hydrate_tuple_rows(
        [("python", "encoded", 2)], ["item_name", "itemName", "item_count"], _StrictCamelItem
    ) == [_StrictCamelItem("encoded", 2)]

    assert try_hydrate_tuple_row(("Ada",), ["display_name"], ExplicitAliasChild) == ExplicitAliasChild("Ada")
    assert try_hydrate_tuple_row(("Ada",), ["label"], ExplicitAliasChild) == ExplicitAliasChild("Ada")
    assert try_hydrate_tuple_row(("py", "enc"), ["display_name", "label"], ExplicitAliasChild) == ExplicitAliasChild(
        "enc"
    )

    assert try_hydrate_tuple_row(("val_a", "val_b"), ["a", "b"], _SwapAliasStruct) == _SwapAliasStruct(
        a="val_b", b="val_a"
    )
    assert try_hydrate_tuple_rows([("val_a", "val_b")], ["a", "b"], _SwapAliasStruct) == [
        _SwapAliasStruct(a="val_b", b="val_a")
    ]


def test_tuple_hydration_kw_only_structs_and_default_factory(monkeypatch: pytest.MonkeyPatch) -> None:
    """kw_only=True flat Structs hydrate via cached keyword layouts and invoke default_factory on omission."""
    _reset_schema_caches()
    plan = MSGSPEC_CODEC.get_plan(_KwOnlyStruct)
    assert plan.tuple_plan is not None
    assert plan.tuple_plan.is_kw_only is True

    counter = 0

    def next_token() -> str:
        nonlocal counter
        counter += 1
        return f"tok-{counter}"

    class _KwFactoryStruct(msgspec.Struct, kw_only=True):
        id: int
        name: str
        token: str = msgspec.field(default_factory=next_token)

    def fail_convert(*_args: Any, **_kwargs: Any) -> Any:
        pytest.fail("kw_only direct tuple hydration should not invoke msgspec.convert on exact leaf matches")

    monkeypatch.setattr(schema_msgspec, "convert", fail_convert)

    single = try_hydrate_tuple_row((1, "Alice"), ["id", "name"], _KwFactoryStruct)
    assert single == _KwFactoryStruct(id=1, name="Alice", token="tok-1")

    batch = try_hydrate_tuple_rows([("Bob", 2), ("Cara", 3)], ["name", "id"], _KwFactoryStruct)
    assert batch == [
        _KwFactoryStruct(id=2, name="Bob", token="tok-2"),
        _KwFactoryStruct(id=3, name="Cara", token="tok-3"),
    ]
    assert (_KwFactoryStruct, ("name", "id")) in MSGSPEC_CODEC._mapped_plan_cache

    assert try_hydrate_tuple_row((7, "Ada", False, "custom"), ["id", "name", "active", "token"], _KwOnlyStruct) == (
        _KwOnlyStruct(id=7, name="Ada", active=False, token="custom")
    )
    assert try_hydrate_tuple_row((1, "Ada"), ["user_id", "display_name"], _StrictKwOnlyCamelStruct) == (
        _StrictKwOnlyCamelStruct(user_id=1, display_name="Ada", is_active=True)
    )
    assert try_hydrate_tuple_row(
        (1, "py", "enc"), ["user_id", "display_name", "displayName"], _StrictKwOnlyCamelStruct
    ) == _StrictKwOnlyCamelStruct(user_id=1, display_name="enc", is_active=True)
    assert try_hydrate_tuple_row((5, "child"), ["id", "label"], _MixedKwOnlyChild) == _MixedKwOnlyChild(
        id=5, label="child", note="none"
    )
    assert try_hydrate_tuple_row((1,), ["id"], _KwOnlyStruct) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_rows([(1,)], ["id"], _KwOnlyStruct) is None


def test_tuple_hydration_kw_only_batch_coerces_single_failing_row() -> None:
    """kw_only batch hydration coerces only the row failing leaf checks without discarding valid rows."""

    class _KwDated(msgspec.Struct, kw_only=True):
        id: int
        day: dt.date

    rows = [(1, dt.date(2026, 5, 1)), (2, "2026-05-02"), (3, dt.date(2026, 5, 3))]
    hydrated = try_hydrate_tuple_rows(rows, ["id", "day"], _KwDated)
    assert hydrated == [
        _KwDated(id=1, day=dt.date(2026, 5, 1)),
        _KwDated(id=2, day=dt.date(2026, 5, 2)),
        _KwDated(id=3, day=dt.date(2026, 5, 3)),
    ]


@pytest.mark.parametrize("field_count", [0, 1, 2, 3, 4, 5, 6])
@pytest.mark.parametrize("row_count", [3, 20], ids=["small", "batch"])
@pytest.mark.parametrize("reordered", [False, True], ids=["ordered", "reordered"])
def test_tuple_hydration_kw_only_widths_and_batch_paths(
    field_count: int, row_count: int, reordered: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """kw_only batch hydration matches across field counts 0..6, small/large batches, and native/interpreted modes."""
    fields: list[Any] = [(f"field_{idx}", int) for idx in range(field_count)]
    fields.append(("tail", str, "default"))
    struct_cls = msgspec.defstruct(f"_KwWidth{field_count}", fields, kw_only=True, rename="camel")
    base_cols = [f"field_{idx}" for idx in range(field_count)]
    cols = list(reversed(base_cols)) if reordered else list(base_cols)
    if not cols:
        cols = ["ignored"]
        rows: list[Any] = [(r,) for r in range(row_count)]
    else:
        rows = [tuple(r * 10 + int(col.split("_")[1]) for col in cols) for r in range(row_count)]
    expected = [struct_cls(**{f"field_{idx}": r * 10 + idx for idx in range(field_count)}) for r in range(row_count)]

    assert try_hydrate_tuple_rows(rows, cols, struct_cls) == expected

    bad_rows = [*rows[:-1], (*rows[-1], 999)]
    assert try_hydrate_tuple_rows(bad_rows, cols, struct_cls) is None

    if not (schema_msgspec.__file__ or "").endswith((".so", ".pyd")):
        monkeypatch.setattr(schema_msgspec, "_USE_NATIVE_HYDRATION", True)
        assert try_hydrate_tuple_rows(rows, cols, struct_cls) == expected
        assert try_hydrate_tuple_rows(bad_rows, cols, struct_cls) is None


@pytest.mark.parametrize(
    ("schema_type", "columns", "row"),
    [
        pytest.param(_StrictCamelItem, ["item_name", "extra"], ("a", 1), id="rename_camel_forbid_unknown"),
        pytest.param(_StrictKwOnlyCamelStruct, ["user_id", "display_name", "extra"], (1, "a", 2), id="kw_only_forbid"),
    ],
)
def test_tuple_hydration_forbid_unknown_fields_on_rename_and_kw_only(
    schema_type: type[msgspec.Struct], columns: list[str], row: tuple[Any, ...]
) -> None:
    """forbid_unknown_fields=True rejects unknown columns on rename= and kw_only=True Structs."""
    assert try_hydrate_tuple_row(row, columns, schema_type) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_rows([row], columns, schema_type) is None

    result = SQLResult(
        statement=SQL("SELECT * FROM items"), data=[row], rows_affected=1, column_names=columns, row_format="tuple"
    )
    with pytest.raises(msgspec.ValidationError, match="extra"):
        result.all(schema_type=schema_type)
    with pytest.raises(msgspec.ValidationError, match="extra"):
        result.one(schema_type=schema_type)


@pytest.mark.parametrize(
    ("schema_type", "columns", "bad_row"),
    [
        pytest.param(_MetaConstrainedStruct, ["id", "name"], (0, "bad"), id="meta_gt_zero"),
        pytest.param(_MetaOptionalConstrainedStruct, ["id", "name"], (-1, "bad"), id="optional_meta_gt_zero"),
        pytest.param(_MetaKwOnlyStruct, ["id", "name"], (0, "bad"), id="kw_only_meta"),
        pytest.param(_MetaCamelStruct, ["item_id", "item_name"], (0, "bad"), id="rename_camel_meta"),
        pytest.param(
            Annotated[_Arity2, msgspec.Meta(title="annotated_struct")], ["a", "b"], (1, "ok"), id="annotated_target"
        ),
        pytest.param(
            _GenericBox[Annotated[int, msgspec.Meta(gt=0)]], ["value", "label"], (0, "bad"), id="generic_meta_field"
        ),
    ],
)
def test_tuple_hydration_never_bypasses_annotated_meta_constraints(
    schema_type: Any, columns: list[str], bad_row: tuple[Any, ...]
) -> None:
    """Annotated[..., Meta(...)] targets and fields never bypass msgspec.convert validation."""
    assert MSGSPEC_CODEC.get_plan(schema_type).tuple_plan is None
    assert try_hydrate_tuple_row(bad_row, columns, schema_type) is _TUPLE_HYDRATE_FALLBACK
    assert try_hydrate_tuple_rows([bad_row], columns, schema_type) is None

    if schema_type != Annotated[_Arity2, msgspec.Meta(title="annotated_struct")]:
        result = SQLResult(
            statement=SQL("SELECT * FROM items"),
            data=[bad_row],
            rows_affected=1,
            column_names=columns,
            row_format="tuple",
        )
        with pytest.raises(msgspec.ValidationError):
            result.all(schema_type=schema_type)


def test_generic_struct_direct_tuple_hydration_and_validation() -> None:
    """Parameterized generic Structs hydrate directly and still enforce resolved type parameters."""
    _reset_schema_caches()
    plan = MSGSPEC_CODEC.get_plan(_GenericBox[int])
    assert plan.tuple_plan is not None
    assert MSGSPEC_CODEC.get_plan(_GenericBox).tuple_plan is None

    assert try_hydrate_tuple_row((42, "ok"), ["value", "label"], _GenericBox[int]) == _GenericBox(value=42, label="ok")
    assert try_hydrate_tuple_rows([(1,), (2,)], ["value"], _GenericBox[int]) == [
        _GenericBox(value=1, label="default"),
        _GenericBox(value=2, label="default"),
    ]
    assert try_hydrate_tuple_row((9, "x"), ["item_value", "item_label"], _CamelGenericBox[int]) == _CamelGenericBox(
        item_value=9, item_label="x"
    )
    assert try_hydrate_tuple_row(("wrong", "ok"), ["value", "label"], _GenericBox[int]) is _TUPLE_HYDRATE_FALLBACK
    with pytest.raises(msgspec.ValidationError):
        try_hydrate_tuple_rows([(1, "ok"), ("wrong", "bad")], ["value", "label"], _GenericBox[int])
    assert to_schema({"value": 7}, schema_type=_GenericBox[int]) == _GenericBox(value=7, label="default")


def test_convert_skips_redundant_validation_retries_for_single_plain_dict(monkeypatch: pytest.MonkeyPatch) -> None:
    """Single plain dict failing validation on primitive Struct runs convert once; non-dict Mapping still succeeds."""

    class _FlatCount(msgspec.Struct):
        count: int

    original_convert = schema_msgspec.convert
    calls = 0

    def counting_convert(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        return original_convert(*args, **kwargs)

    monkeypatch.setattr(schema_msgspec, "convert", counting_convert)
    with pytest.raises(msgspec.ValidationError):
        to_schema({"count": "not-an-int"}, schema_type=_FlatCount)
    assert calls == 1

    assert to_schema(_ReadOnlyMap({"count": 5}), schema_type=_FlatCount) == _FlatCount(count=5)
    assert to_schema([{"count": 1}, _ReadOnlyMap({"count": 2})], schema_type=_FlatCount) == [
        _FlatCount(count=1),
        _FlatCount(count=2),
    ]


def test_uuid_utils_deserialization_and_lazy_resolution(monkeypatch: pytest.MonkeyPatch) -> None:
    """uuid_utils.UUID fields coerce cleanly when loaded and never import uuid_utils when unloaded."""
    from sqlspec.utils import module_loader

    _reset_schema_caches()
    saved_mod = sys.modules.get("uuid_utils")
    monkeypatch.delitem(sys.modules, "uuid_utils", raising=False)
    monkeypatch.setattr(schema_msgspec, "_UUID_UTILS_TYPE_CACHE", None)
    assert schema_msgspec._resolve_uuid_utils_type() is None
    assert "uuid_utils" not in sys.modules
    if saved_mod is not None:
        monkeypatch.setitem(sys.modules, "uuid_utils", saved_mod)

    pytest.importorskip("uuid_utils")
    import uuid_utils

    module_loader.reset_dependency_cache("uuid_utils")
    assert schema_msgspec._resolve_uuid_utils_type() is uuid_utils.UUID

    class _FastUuidModel(msgspec.Struct):
        id: uuid_utils.UUID

    uid_str = "550e8400-e29b-41d4-a716-446655440000"
    std_uid = UUID(uid_str)
    fast_uid = uuid_utils.UUID(uid_str)

    assert to_schema({"id": uid_str}, schema_type=_FastUuidModel) == _FastUuidModel(id=fast_uid)
    assert to_schema({"id": std_uid}, schema_type=_FastUuidModel) == _FastUuidModel(id=fast_uid)
    assert to_schema({"id": std_uid.bytes}, schema_type=_FastUuidModel) == _FastUuidModel(id=fast_uid)
    assert to_schema({"id": fast_uid}, schema_type=_FastUuidModel) == _FastUuidModel(id=fast_uid)
    assert to_value_type(f'{{"id": "{uid_str}"}}', _FastUuidModel) == _FastUuidModel(id=fast_uid)


def test_msgspec_normalizes_aliases_in_nullable_and_unset_unions() -> None:
    """Top-level Struct | None and nested Struct | UnsetType / Struct | None | UnsetType normalize aliases."""

    class _Inner(msgspec.Struct, rename="camel"):
        item_name: str

    class _Outer(msgspec.Struct, rename="camel"):
        maybe_unset: _Inner | msgspec.UnsetType = msgspec.UNSET
        maybe_both: _Inner | msgspec.UnsetType | None = msgspec.UNSET

    assert to_schema({"item_name": "bolt"}, schema_type=_Inner | None) == _Inner(item_name="bolt")  # type: ignore[arg-type]
    assert to_schema(None, schema_type=_Inner | None) is None  # type: ignore[arg-type]
    assert to_value_type('{"item_name": "nut"}', _Inner | None) == _Inner(item_name="nut")  # type: ignore[arg-type]

    converted = to_schema(
        {"maybe_unset": {"item_name": "a"}, "maybe_both": {"item_name": "b"}}, schema_type=_Outer, normalize_nested=True
    )
    assert converted == _Outer(maybe_unset=_Inner(item_name="a"), maybe_both=_Inner(item_name="b"))
    assert to_schema({"maybe_both": None}, schema_type=_Outer, normalize_nested=True) == _Outer(
        maybe_unset=msgspec.UNSET, maybe_both=None
    )


def test_msgspec_codec_accepts_deque_with_mapping_proxy() -> None:
    """MsgspecCodec handles non-sliceable Sequences such as collections.deque containing non-dict Mappings."""
    from collections import deque
    from types import MappingProxyType

    class _DequeItem(msgspec.Struct):
        id: int

    payload = deque([{"id": 1}, MappingProxyType({"id": 2})])
    result: Any = to_schema(payload, schema_type=_DequeItem)
    assert result == [_DequeItem(id=1), _DequeItem(id=2)]
