"""Unit tests for Pydantic v2 validation, plan caching, and tuple hydration (sqlspec.utils.schema._pydantic)."""

from enum import Enum
from types import GenericAlias, SimpleNamespace
from typing import Annotated, Any, Literal

import pytest

from sqlspec import typing as sqlspec_typing
from sqlspec.typing import PYDANTIC_INSTALLED
from sqlspec.utils.schema._msgspec import _TUPLE_HYDRATE_FALLBACK
from sqlspec.utils.schema._pydantic import (
    PydanticCodec,
    _is_flat_field_annotation,
    _is_flat_pydantic_model,
    _parse_json_fallback,
    _resolve_pydantic_tuple_field_types,
)

pytestmark = pytest.mark.skipif(not PYDANTIC_INSTALLED, reason="pydantic not installed")


class _Color(Enum):
    RED = "red"
    BLUE = "blue"


def _make_models() -> dict[str, type[Any]]:
    from pydantic import (
        BaseModel,
        ConfigDict,
        Field,
        PrivateAttr,
        RootModel,
        computed_field,
        field_validator,
        model_validator,
    )

    class OneField(BaseModel):
        a: int

    class TwoFields(BaseModel):
        a: int
        b: str

    class ThreeFields(BaseModel):
        a: int
        b: str
        c: float | None = None

    class FourFields(BaseModel):
        a: int
        b: str
        c: float
        d: bool

    class FiveFields(BaseModel):
        a: int
        b: str
        c: float
        d: bool
        e: str | None = None

    class SixFields(BaseModel):
        a: int
        b: str
        c: float
        d: bool
        e: str
        f: int = 99

    class ForbidExtra(BaseModel):
        model_config = ConfigDict(extra="forbid")
        a: int
        b: str = "def"

    class AllowExtra(BaseModel):
        model_config = ConfigDict(extra="allow")
        a: int

    class StripStrings(BaseModel):
        model_config = ConfigDict(str_strip_whitespace=True)
        name: str

    class EmptyModel(BaseModel):
        pass

    class CustomNew(BaseModel):
        a: int

        def __new__(cls, *args: Any, **kwargs: Any) -> Any:
            return super().__new__(cls)

    class CustomInit(BaseModel):
        a: int

        def __init__(self, **data: Any) -> None:
            super().__init__(**data)

    class CustomPostInit(BaseModel):
        a: int

        def model_post_init(self, context: Any, /) -> None:
            _ = context

    class WithPrivate(BaseModel):
        a: int
        _secret: str = PrivateAttr(default="x")

    class WithFieldValidator(BaseModel):
        a: int

        @field_validator("a")
        @classmethod
        def _positive(cls, value: int) -> int:
            return value

    class WithModelValidator(BaseModel):
        a: int

        @model_validator(mode="after")
        def _noop(self) -> "WithModelValidator":
            return self

    class WithComputed(BaseModel):
        a: int

        @computed_field
        def doubled(self) -> int:
            return self.a * 2

    class WithAlias(BaseModel):
        a: int = Field(alias="a_col")

    class WithConstraint(BaseModel):
        a: int = Field(gt=0)

    class WithInitFalse(BaseModel):
        a: int = Field(default=1, init=False)

    class WithEnumDefault(BaseModel):
        color: _Color = _Color.RED

    class WithLiteralAndAnnotated(BaseModel):
        tag: Literal["a", "b"]
        label: Annotated[str, "meta"]

    class WithNested(BaseModel):
        inner: OneField

    class IntRoot(RootModel[int]):
        pass

    class DeferredModel(BaseModel):
        model_config = ConfigDict(defer_build=True)
        a: int
        b: str = "x"

    class DiscriminatedChildA(BaseModel):
        kind: Literal["a"]

    class DiscriminatedChildB(BaseModel):
        kind: Literal["b"]

    class WithDiscriminator(BaseModel):
        item: DiscriminatedChildA | DiscriminatedChildB = Field(discriminator="kind")

    return {
        "OneField": OneField,
        "TwoFields": TwoFields,
        "ThreeFields": ThreeFields,
        "FourFields": FourFields,
        "FiveFields": FiveFields,
        "SixFields": SixFields,
        "ForbidExtra": ForbidExtra,
        "AllowExtra": AllowExtra,
        "StripStrings": StripStrings,
        "EmptyModel": EmptyModel,
        "CustomNew": CustomNew,
        "CustomInit": CustomInit,
        "CustomPostInit": CustomPostInit,
        "WithPrivate": WithPrivate,
        "WithFieldValidator": WithFieldValidator,
        "WithModelValidator": WithModelValidator,
        "WithComputed": WithComputed,
        "WithAlias": WithAlias,
        "WithConstraint": WithConstraint,
        "WithInitFalse": WithInitFalse,
        "WithEnumDefault": WithEnumDefault,
        "WithLiteralAndAnnotated": WithLiteralAndAnnotated,
        "WithNested": WithNested,
        "IntRoot": IntRoot,
        "DeferredModel": DeferredModel,
        "WithDiscriminator": WithDiscriminator,
    }


@pytest.mark.parametrize(
    "arity_key,cols,good_row,coerce_row,bad_len_row",
    [
        ("OneField", ["a"], (1,), ("2",), (1, 2)),
        ("TwoFields", ["a", "b"], (1, "x"), ("2", "y"), (1,)),
        ("ThreeFields", ["a", "b", "c"], (1, "x", 1.5), ("2", "y", None), (1, "x")),
        ("FourFields", ["a", "b", "c", "d"], (1, "x", 1.5, True), ("2", "y", "2.5", True), (1, "x", 1.5)),
        ("FiveFields", ["a", "b", "c", "d", "e"], (1, "x", 1.5, True, "ok"), ("2", "y", 2.5, False, None), (1,)),
        (
            "SixFields",
            ["a", "b", "c", "d", "e", "f"],
            (1, "x", 1.5, True, "ok", 7),
            ("2", "y", 2.5, False, "z", "8"),
            (1,),
        ),
    ],
)
def test_pydantic_codec_exact_tuple_hydration_all_arities(
    arity_key: str,
    cols: list[str],
    good_row: tuple[Any, ...],
    coerce_row: tuple[Any, ...],
    bad_len_row: tuple[Any, ...],
) -> None:
    """PydanticCodec exact single and batch tuple hydration works for 1..6+ fields including fallback and length checks."""
    models = _make_models()
    model_cls = models[arity_key]
    codec = PydanticCodec()

    single_ok = codec.hydrate_row(good_row, cols, model_cls)
    assert isinstance(single_ok, model_cls)
    assert single_ok.a == 1
    assert codec.hydrate_row(coerce_row, cols, model_cls) is _TUPLE_HYDRATE_FALLBACK
    assert codec.hydrate_row(bad_len_row, cols, model_cls) is _TUPLE_HYDRATE_FALLBACK
    assert codec.hydrate_row(list(good_row), cols, model_cls) is _TUPLE_HYDRATE_FALLBACK

    batch_ok = codec.hydrate_rows([good_row, coerce_row], cols, model_cls)
    assert batch_ok is not None
    assert len(batch_ok) == 2
    assert batch_ok[0].a == 1
    assert batch_ok[1].a == 2
    assert batch_ok[0].model_fields_set == set(cols)
    assert batch_ok[0].model_fields_set is not batch_ok[1].model_fields_set

    assert codec.hydrate_rows([bad_len_row], cols, model_cls) is None
    assert codec.hydrate_rows([list(good_row)], cols, model_cls) is None
    assert codec.hydrate_rows([], cols, model_cls) == []


def test_pydantic_codec_mapped_tuple_hydration_defaults_extra_and_fallbacks() -> None:
    """Mapped tuple hydration handles reordered columns, defaults, extra='forbid', wrong types, and wrong lengths."""
    models = _make_models()
    codec = PydanticCodec()
    three = models["ThreeFields"]
    forbid = models["ForbidExtra"]

    row_obj = codec.hydrate_row(("hi", 5), ["b", "a"], three)
    assert isinstance(row_obj, three)
    assert (row_obj.a, row_obj.b, row_obj.c) == (5, "hi", None)
    assert row_obj.model_fields_set == {"a", "b"}

    assert codec.hydrate_row(("hi",), ["b", "a"], three) is _TUPLE_HYDRATE_FALLBACK
    assert codec.hydrate_row(("hi", "not-int"), ["b", "a"], three) is _TUPLE_HYDRATE_FALLBACK
    assert codec.hydrate_row(("hi",), ["b"], three) is _TUPLE_HYDRATE_FALLBACK

    rows = codec.hydrate_rows([("hi", 5), ("yo", "6")], ["b", "a"], three)
    assert rows is not None
    assert [(r.a, r.b, r.c) for r in rows] == [(5, "hi", None), (6, "yo", None)]
    assert codec.hydrate_rows([("hi",)], ["b", "a"], three) is None
    assert codec.hydrate_rows([("hi",)], ["b"], three) is None

    assert codec.hydrate_row((1, "extra_val"), ["a", "unknown"], forbid) is _TUPLE_HYDRATE_FALLBACK
    assert codec.hydrate_rows([(1, "extra_val")], ["a", "unknown"], forbid) is None

    forbid_ok = codec.hydrate_row((7,), ("a",), forbid)
    assert isinstance(forbid_ok, forbid)
    assert (forbid_ok.a, forbid_ok.b) == (7, "def")


@pytest.mark.parametrize("fail_fast", [False, True], ids=["standard", "fail-fast"])
def test_pydantic_codec_convert_and_validate_json_with_complete_and_incomplete_models(
    monkeypatch: pytest.MonkeyPatch, fail_fast: bool
) -> None:
    """PydanticCodec.convert and validate_json_value support flat, nested, attribute, batch, and deferred models."""
    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", fail_fast)
    models = _make_models()
    codec = PydanticCodec()
    two = models["TwoFields"]
    nested = models["WithNested"]
    deferred = models["DeferredModel"]

    single = codec.convert({"a": 1, "b": "x"}, two)
    assert (single.a, single.b) == (1, "x")
    from_obj = codec.convert(SimpleNamespace(a=2, b="y"), two)
    assert (from_obj.a, from_obj.b) == (2, "y")

    batch_dicts = codec.convert([{"a": 1, "b": "x"}, {"a": 2, "b": "y"}], two)
    assert [(m.a, m.b) for m in batch_dicts] == [(1, "x"), (2, "y")]
    batch_mixed = codec.convert([{"a": 1, "b": "x"}, SimpleNamespace(a=2, b="y")], two)
    assert [(m.a, m.b) for m in batch_mixed] == [(1, "x"), (2, "y")]
    batch_tuple = codec.convert(({"a": 3, "b": "z"},), two)
    assert [(m.a, m.b) for m in batch_tuple] == [(3, "z")]

    nested_obj = codec.convert({"inner": {"a": 9}}, nested)
    assert nested_obj.inner.a == 9
    nested_batch = codec.convert([{"inner": {"a": 10}}], nested)
    assert nested_batch[0].inner.a == 10

    assert codec.get_plan(deferred) is None
    dec_batch = codec.convert([{"a": 6, "b": "ok"}], deferred)
    assert dec_batch[0].a == 6
    if not fail_fast:
        dec_single = codec.convert({"a": 5, "b": "ok"}, deferred)
        assert (dec_single.a, dec_single.b) == (5, "ok")
        json_deferred = codec.validate_json_value('{"a": 13, "b": "jd"}', deferred)
        assert (json_deferred.a, json_deferred.b) == (13, "jd")

    json_str_obj = codec.validate_json_value('{"a": 11, "b": "js"}', two)
    assert (json_str_obj.a, json_str_obj.b) == (11, "js")
    json_bytes_obj = codec.validate_json_value(b'{"a": 12, "b": "jb"}', two)
    assert (json_bytes_obj.a, json_bytes_obj.b) == (12, "jb")

    assert _parse_json_fallback('{"k": 1}') == {"k": 1}
    assert _parse_json_fallback(b'{"k": 2}') == {"k": 2}
    assert _parse_json_fallback(b"not-valid-json") == b"not-valid-json"

    with pytest.raises(Exception):
        codec.validate_json_value(b"not-valid-json", two)

    codec.reset_cache()


def test_pydantic_codec_fail_fast_fallback_and_stale_adapter_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    """Codec handles get_type_adapter RuntimeError and stale fail_fast TypeAdapter cache entries cleanly."""
    models = _make_models()
    codec = PydanticCodec()
    two = models["TwoFields"]
    deferred = models["DeferredModel"]

    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", False)
    _ = sqlspec_typing.get_type_adapter(GenericAlias(list, (two,)))
    _ = sqlspec_typing.get_type_adapter(GenericAlias(list, (deferred,)))

    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", True)
    plan = codec.get_plan(two)
    assert plan is not None
    assert codec.convert([{"a": 1, "b": "x"}], two)[0].a == 1
    assert codec.convert([{"a": 2, "b": "y"}], deferred)[0].a == 2

    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", False)
    assert codec.convert([{"a": 3, "b": "z"}], deferred)[0].a == 3

    def _raise_runtime(_tp: Any) -> Any:
        msg = "failfast rejected"
        raise RuntimeError(msg)

    codec.reset_cache()
    monkeypatch.setattr(sqlspec_typing, "PYDANTIC_USE_FAILFAST", True)
    monkeypatch.setattr(sqlspec_typing, "get_type_adapter", _raise_runtime)
    fallback_single = codec.convert({"a": 4, "b": "w"}, deferred)
    assert fallback_single.a == 4


def test_pydantic_tuple_plan_safety_guards_and_flat_annotation_helpers() -> None:
    """Safety guards disable direct tuple hydration on unsafe models and detect flat annotations accurately."""
    models = _make_models()
    codec = PydanticCodec()

    unsafe_keys = [
        "AllowExtra",
        "StripStrings",
        "EmptyModel",
        "CustomNew",
        "CustomInit",
        "CustomPostInit",
        "WithPrivate",
        "WithFieldValidator",
        "WithModelValidator",
        "WithComputed",
        "WithAlias",
        "WithConstraint",
        "WithInitFalse",
        "WithEnumDefault",
        "WithLiteralAndAnnotated",
        "WithNested",
        "IntRoot",
        "WithDiscriminator",
    ]
    for key in unsafe_keys:
        model_cls = models[key]
        plan = codec.get_plan(model_cls)
        assert plan is not None, f"expected plan for {key}"
        assert plan.tuple_plan is None, f"expected tuple_plan=None for {key}"

    for key, expected_flat in [
        ("WithLiteralAndAnnotated", True),
        ("WithEnumDefault", True),
        ("WithNested", False),
        ("IntRoot", False),
    ]:
        checked_plan = codec.get_plan(models[key])
        assert checked_plan is not None
        assert checked_plan.is_flat is expected_flat

    assert _is_flat_field_annotation(None) is False
    assert _is_flat_field_annotation(int, depth=20) is False
    assert _is_flat_field_annotation(Annotated[int, "meta"]) is True
    assert _is_flat_field_annotation(Literal["x"]) is True
    assert _is_flat_field_annotation(_Color) is True
    assert _is_flat_field_annotation(int | str | None) is True
    assert _is_flat_field_annotation(list[int]) is False

    assert _resolve_pydantic_tuple_field_types(None) is None
    assert _resolve_pydantic_tuple_field_types(int, depth=20) is None
    assert _resolve_pydantic_tuple_field_types(Annotated[int, "meta"]) is None
    assert _resolve_pydantic_tuple_field_types(int | str) == (int, str)
    assert _resolve_pydantic_tuple_field_types(int | list[str]) is None
    assert _resolve_pydantic_tuple_field_types(dict[str, int]) is None

    class _FakeRoot:
        __pydantic_root_model__ = True

    class _FakeNoFields:
        model_fields = None

    assert _is_flat_pydantic_model(_FakeRoot) is False
    assert _is_flat_pydantic_model(_FakeNoFields) is False

    class MockValSer:
        pass

    class _FakeMockValSer:
        __pydantic_complete__ = True
        __pydantic_validator__ = MockValSer()

    assert codec.get_plan(_FakeMockValSer) is None
