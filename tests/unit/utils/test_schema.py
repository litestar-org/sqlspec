"""Tests for compiled attrs codec, schema converter registry, and unified tuple hydration."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, make_dataclass
from decimal import Decimal
from typing import Annotated, Any
from uuid import UUID

import attrs
import cattrs
import msgspec
import pytest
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
from pydantic.dataclasses import dataclass as pydantic_dataclass
from typing_extensions import TypedDict

import sqlspec.typing as sqlspec_typing
import sqlspec.utils.schema as schema_utils
import sqlspec.utils.schema._attrs as schema_attrs
from sqlspec.utils.module_loader import reset_dependency_cache
from sqlspec.utils.schema import (
    _TUPLE_HYDRATE_FALLBACK,
    _reset_schema_caches,
    to_schema,
    try_hydrate_tuple_row,
    try_hydrate_tuple_row_to_msgspec,
    try_hydrate_tuple_rows,
    try_hydrate_tuple_rows_to_msgspec,
)
from sqlspec.utils.schema._attrs import ATTRS_CODEC, AttrsCodec
from sqlspec.utils.schema._hydration import (
    SCHEMA_CONVERTER_REGISTRY,
    TUPLE_HYDRATOR,
    SchemaConverterRegistry,
    TupleHydrator,
)
from tests.conftest import is_compiled, requires_patchable_internals


class _FlatMsgspec(msgspec.Struct):
    id: int
    name: str
    score: float | None = None


class _FlatPydantic(BaseModel):
    id: int
    name: str
    score: float | None = None


@dataclass
class _FlatDataclass:
    id: int
    name: str
    score: float | None = None


@attrs.define
class _FlatAttrs:
    id: int
    name: str
    score: float | None = None


@attrs.frozen
class _FrozenAttrs:
    id: int
    name: str
    score: float | None = None


@attrs.define
class _AttrsArity1:
    a: int


@attrs.define
class _AttrsArity2:
    a: int
    b: str


@attrs.define
class _AttrsArity4:
    a: int
    b: str
    c: float
    d: bool


@attrs.define
class _AttrsArity5:
    a: int
    b: str
    c: float
    d: bool
    e: bytes


@attrs.define
class _AttrsArity6:
    a: int
    b: str
    c: float
    d: bool
    e: bytes
    f: int | None = None


class _SampleTypedDict(TypedDict):
    id: int
    name: str


class _PydanticPostInit(BaseModel):
    id: int
    name: str

    def model_post_init(self, context: Any, /) -> None:
        self.name = self.name.upper()


class _PydanticCustomInit(BaseModel):
    id: int
    name: str

    def __init__(self, **data: Any) -> None:
        super().__init__(**data)


class _PydanticExtraForbid(BaseModel):
    model_config = ConfigDict(extra="forbid")
    id: int
    name: str


class _PydanticExtraAllow(BaseModel):
    model_config = ConfigDict(extra="allow")
    id: int
    name: str


class _PydanticDefaultFactory(BaseModel):
    id: int
    name: str = Field(default_factory=lambda: "generated")


class _PydanticFieldValidator(BaseModel):
    id: int
    name: str

    @field_validator("name")
    @classmethod
    def _strip_name(cls, value: str) -> str:
        return value.strip()


class _PydanticModelValidator(BaseModel):
    id: int
    name: str

    @model_validator(mode="after")
    def _check_model(self) -> "_PydanticModelValidator":
        return self


class _PydanticComputedField(BaseModel):
    id: int
    name: str

    @computed_field  # type: ignore[prop-decorator]
    @property
    def label(self) -> str:
        return f"{self.id}:{self.name}"


class _PydanticRoot(RootModel[dict[str, Any]]):
    pass


class _PydanticAlias(BaseModel):
    id: int = Field(alias="user_id")
    name: str


class _PydanticValidationAlias(BaseModel):
    id: int = Field(validation_alias="user_id")
    name: str


class _PydanticConstrained(BaseModel):
    id: int = Field(gt=0)
    name: str


class _PydanticPrivateAttr(BaseModel):
    id: int
    name: str
    _internal: int = PrivateAttr(default=0)


class _PydanticAnnotated(BaseModel):
    id: Annotated[int, "meta"]
    name: str


@dataclass(kw_only=True)
class _DcKwOnly:
    id: int
    name: str


@dataclass
class _DcInitFalse:
    id: int
    name: str
    computed: int = field(init=False, default=1)


@dataclass
class _DcTrailingFactory:
    id: int
    name: str
    tags: list[str] = field(default_factory=list)


@dataclass
class _DcNonTrailingFactory:
    id: int
    tags: list[str] = field(default_factory=list)
    name: str = "anon"


@dataclass
class _DcCustomInit:
    id: int
    name: str

    def __init__(self, id: int, name: str) -> None:
        self.id = id
        self.name = name


@pydantic_dataclass
class _PydanticDc:
    id: int
    name: str


@attrs.define
class _AttrsInitFalse:
    id: int
    name: str
    computed: int = attrs.field(init=False, default=1)


@attrs.define
class _AttrsAlias:
    id: int = attrs.field(alias="user_id")
    name: str = "x"


@attrs.define
class _AttrsLeadingUnderscore:
    _id: int
    name: str


@attrs.define
class _AttrsConverter:
    id: int = attrs.field(converter=int)
    name: str = "x"


@attrs.define
class _AttrsValidator:
    id: int = attrs.field(validator=attrs.validators.instance_of(int))
    name: str = "x"


@attrs.define(kw_only=True)
class _AttrsKwOnly:
    id: int
    name: str


@attrs.define
class _AttrsAnnotated:
    id: Annotated[int, "meta"]
    name: str


@attrs.define
class _AttrsUnionAnnotated:
    id: Annotated[int, "meta"] | None
    name: str


@attrs.define
class _AttrsDecimalField:
    id: int
    amount: Decimal


@attrs.define
class _AttrsUuidField:
    id: int
    token: UUID


@attrs.define
class _AttrsPostInit:
    id: int
    name: str

    def __attrs_post_init__(self) -> None:
        self.name = self.name.upper()


@attrs.define
class _AttrsCustomInit:
    id: int
    name: str

    def __init__(self, id: int, name: str) -> None:
        self.id = id
        self.name = name


@attrs.define
class _AttrsFactoryDefault:
    id: int
    label: str = attrs.field(factory=lambda: "generated")


@attrs.define
class _AttrsRejectNegative:
    id: int
    name: str

    def __setattr__(self, name: str, value: Any) -> None:
        if name == "id" and isinstance(value, int) and value < 0:
            msg = "id must be non-negative"
            raise ValueError(msg)
        super().__setattr__(name, value)


def test_schema_barrel_exports_and_compiled_codec_slots() -> None:
    """Thin schema barrel preserves public exports and compiled classes declare __slots__."""
    expected_exports = {
        "DataT",
        "NUMPY_INSTALLED",
        "ValueT",
        "_DEFAULT_TYPE_DECODERS",
        "_TUPLE_HYDRATE_FALLBACK",
        "_convert_numpy_recursive",
        "_convert_numpy_to_list",
        "_default_msgspec_deserializer",
        "_is_list_type_target",
        "_reset_schema_caches",
        "to_schema",
        "to_value_type",
        "transform_dict_keys",
        "try_hydrate_tuple_row",
        "try_hydrate_tuple_row_to_msgspec",
        "try_hydrate_tuple_rows",
        "try_hydrate_tuple_rows_to_msgspec",
    }
    assert expected_exports.issubset(set(schema_utils.__all__))
    if not is_compiled():
        assert hasattr(AttrsCodec, "__slots__")
        assert hasattr(TupleHydrator, "__slots__")
        assert hasattr(SchemaConverterRegistry, "__slots__")
    assert isinstance(ATTRS_CODEC, AttrsCodec)
    assert isinstance(TUPLE_HYDRATOR, TupleHydrator)
    assert isinstance(SCHEMA_CONVERTER_REGISTRY, SchemaConverterRegistry)


@pytest.mark.parametrize(
    "schema_type",
    [
        pytest.param(_FlatMsgspec, id="msgspec"),
        pytest.param(_FlatPydantic, id="pydantic"),
        pytest.param(_FlatDataclass, id="dataclass"),
        pytest.param(_FlatAttrs, id="attrs_define"),
        pytest.param(_FrozenAttrs, id="attrs_frozen"),
    ],
)
def test_try_hydrate_tuple_rows_and_row_happy_paths(schema_type: type[Any]) -> None:
    """Unified tuple hydration constructs exact, reordered, and defaulted rows across all four libraries."""
    rows = [(1, "Alice", 9.5), (2, "Bob", None)]
    hydrated_batch = try_hydrate_tuple_rows(rows, ["id", "name", "score"], schema_type)
    assert hydrated_batch == [schema_type(id=1, name="Alice", score=9.5), schema_type(id=2, name="Bob", score=None)]

    hydrated_single = try_hydrate_tuple_row((1, "Alice", 9.5), ["id", "name", "score"], schema_type)
    assert hydrated_single == schema_type(id=1, name="Alice", score=9.5)

    reordered_batch = try_hydrate_tuple_rows([("Cara", 3), ("Dan", 4)], ["name", "id"], schema_type)
    assert reordered_batch == [schema_type(id=3, name="Cara", score=None), schema_type(id=4, name="Dan", score=None)]

    reordered_single = try_hydrate_tuple_row(("Cara", 3), ["name", "id"], schema_type)
    assert reordered_single == schema_type(id=3, name="Cara", score=None)

    assert try_hydrate_tuple_rows([], ["id", "name", "score"], schema_type) == []
    assert try_hydrate_tuple_row({"id": 1, "name": "Alice"}, ["id", "name"], schema_type) is _TUPLE_HYDRATE_FALLBACK


@pytest.mark.parametrize(
    ("schema_type", "columns", "row", "expected"),
    [
        pytest.param(_AttrsArity1, ["a"], (1,), _AttrsArity1(1), id="arity_1"),
        pytest.param(_AttrsArity2, ["a", "b"], (1, "x"), _AttrsArity2(1, "x"), id="arity_2"),
        pytest.param(
            _AttrsArity4, ["a", "b", "c", "d"], (1, "x", 2.5, True), _AttrsArity4(1, "x", 2.5, True), id="arity_4"
        ),
        pytest.param(
            _AttrsArity5,
            ["a", "b", "c", "d", "e"],
            (1, "x", 2.5, False, b"ok"),
            _AttrsArity5(1, "x", 2.5, False, b"ok"),
            id="arity_5",
        ),
        pytest.param(
            _AttrsArity6,
            ["a", "b", "c", "d", "e", "f"],
            (1, "x", 2.5, True, b"ok", None),
            _AttrsArity6(1, "x", 2.5, True, b"ok", None),
            id="arity_6",
        ),
    ],
)
def test_attrs_tuple_hydration_arities(
    schema_type: type[Any], columns: list[str], row: tuple[Any, ...], expected: Any
) -> None:
    """AttrsCodec specialized exact-arity paths hydrate arities 1 through 6+."""
    assert try_hydrate_tuple_rows([row], columns, schema_type) == [expected]
    assert try_hydrate_tuple_row(row, columns, schema_type) == expected


@pytest.mark.parametrize(
    "unsupported_type", [pytest.param(_SampleTypedDict, id="typed_dict"), pytest.param(int, id="plain_int")]
)
def test_try_hydrate_tuple_unsupported_schema_types_fall_back(unsupported_type: type[Any]) -> None:
    """Unsupported schema types return None/sentinel for empty and non-empty rows."""
    assert try_hydrate_tuple_rows([], ["id", "name"], unsupported_type) is None
    assert try_hydrate_tuple_rows([(1, "Alice")], ["id", "name"], unsupported_type) is None
    assert try_hydrate_tuple_row((1, "Alice"), ["id", "name"], unsupported_type) is _TUPLE_HYDRATE_FALLBACK


def test_msgspec_legacy_helpers_stay_msgspec_only() -> None:
    """Legacy msgspec-specific hydration wrappers still accept msgspec and reject other libraries."""
    assert try_hydrate_tuple_rows_to_msgspec([(1, "Ada", None)], ["id", "name", "score"], _FlatMsgspec) == [
        _FlatMsgspec(1, "Ada", None)
    ]
    assert try_hydrate_tuple_row_to_msgspec((1, "Ada", None), ["id", "name", "score"], _FlatMsgspec) == _FlatMsgspec(
        1, "Ada", None
    )
    assert try_hydrate_tuple_rows_to_msgspec([(1, "Ada", None)], ["id", "name", "score"], _FlatPydantic) is None
    assert (
        try_hydrate_tuple_row_to_msgspec((1, "Ada", None), ["id", "name", "score"], _FlatPydantic)
        is _TUPLE_HYDRATE_FALLBACK
    )


@pytest.mark.parametrize(
    ("model_cls", "columns", "row"),
    [
        pytest.param(_PydanticPostInit, ["id", "name"], (1, "alice"), id="model_post_init"),
        pytest.param(_PydanticCustomInit, ["id", "name"], (1, "alice"), id="custom_init"),
        pytest.param(_PydanticExtraForbid, ["id", "name", "extra"], (1, "alice", "x"), id="extra_forbid_with_extra"),
        pytest.param(_PydanticExtraAllow, ["id", "name"], (1, "alice"), id="extra_allow"),
        pytest.param(_PydanticDefaultFactory, ["id"], (1,), id="default_factory_omitted"),
        pytest.param(_PydanticFieldValidator, ["id", "name"], (1, " alice "), id="field_validator"),
        pytest.param(_PydanticModelValidator, ["id", "name"], (1, "alice"), id="model_validator"),
        pytest.param(_PydanticComputedField, ["id", "name"], (1, "alice"), id="computed_field"),
        pytest.param(_PydanticRoot, ["id", "name"], (1, "alice"), id="root_model"),
        pytest.param(_PydanticAlias, ["user_id", "name"], (1, "alice"), id="alias"),
        pytest.param(_PydanticValidationAlias, ["user_id", "name"], (1, "alice"), id="validation_alias"),
        pytest.param(_PydanticConstrained, ["id", "name"], (1, "alice"), id="field_gt_constraint"),
        pytest.param(_PydanticPrivateAttr, ["id", "name"], (1, "alice"), id="private_attr"),
        pytest.param(_PydanticAnnotated, ["id", "name"], (1, "alice"), id="annotated"),
    ],
)
def test_pydantic_unsafe_options_reject_tuple_hydration(
    model_cls: type[BaseModel], columns: list[str], row: tuple[Any, ...]
) -> None:
    """Pydantic v2 models with unsafe options or decorators always fall back cleanly."""
    assert try_hydrate_tuple_rows([row], columns, model_cls) is None
    assert try_hydrate_tuple_row(row, columns, model_cls) is _TUPLE_HYDRATE_FALLBACK


def test_pydantic_extra_forbid_exact_and_fresh_fields_set() -> None:
    """Pydantic extra='forbid' succeeds on exact columns and gives each row a fresh __pydantic_fields_set__."""
    hydrated = try_hydrate_tuple_rows([(1, "Alice"), (2, "Bob")], ["id", "name"], _PydanticExtraForbid)
    assert hydrated == [_PydanticExtraForbid(id=1, name="Alice"), _PydanticExtraForbid(id=2, name="Bob")]
    assert hydrated is not None
    assert hydrated[0].__pydantic_fields_set__ is not hydrated[1].__pydantic_fields_set__
    hydrated[0].__pydantic_fields_set__.discard("name")
    assert "name" in hydrated[1].__pydantic_fields_set__

    with_factory_present = try_hydrate_tuple_row((1, "explicit"), ["id", "name"], _PydanticDefaultFactory)
    assert with_factory_present == _PydanticDefaultFactory(id=1, name="explicit")


@pytest.mark.parametrize(
    ("dc_cls", "columns", "row"),
    [
        pytest.param(_DcKwOnly, ["id", "name"], (1, "Alice"), id="kw_only"),
        pytest.param(_DcInitFalse, ["id", "name"], (1, "Alice"), id="init_false"),
        pytest.param(_DcNonTrailingFactory, ["id"], (1,), id="non_trailing_default_factory"),
        pytest.param(_DcCustomInit, ["id", "name"], (1, "Alice"), id="custom_init"),
        pytest.param(_PydanticDc, ["id", "name"], (1, "Alice"), id="pydantic_dataclass"),
        pytest.param(_FlatDataclass, ["id", "name", "extra"], (1, "Alice", "x"), id="extra_column"),
        pytest.param(_FlatDataclass, ["id", "id"], (1, 2), id="duplicate_columns"),
        pytest.param(_FlatDataclass, ["id"], (1,), id="missing_required"),
    ],
)
def test_dataclass_unsafe_options_reject_tuple_hydration(
    dc_cls: type[Any], columns: list[str], row: tuple[Any, ...]
) -> None:
    """Dataclasses with unsafe options, extra columns, or duplicate columns fall back."""
    assert try_hydrate_tuple_rows([row], columns, dc_cls) is None
    assert try_hydrate_tuple_row(row, columns, dc_cls) is _TUPLE_HYDRATE_FALLBACK


def test_dataclass_trailing_default_factory_omitted_creates_fresh_instances() -> None:
    """Dataclasses with a trailing default_factory omit that argument so each row gets a fresh default."""
    rows = try_hydrate_tuple_rows([(1, "Alice"), (2, "Bob")], ["id", "name"], _DcTrailingFactory)
    assert rows == [_DcTrailingFactory(1, "Alice", []), _DcTrailingFactory(2, "Bob", [])]
    assert rows is not None
    assert rows[0].tags is not rows[1].tags


@pytest.mark.parametrize(
    ("attrs_cls", "columns", "row"),
    [
        pytest.param(_AttrsInitFalse, ["id", "name"], (1, "Alice"), id="init_false"),
        pytest.param(_AttrsAlias, ["user_id", "name"], (1, "Alice"), id="explicit_alias"),
        pytest.param(_AttrsLeadingUnderscore, ["id", "name"], (1, "Alice"), id="leading_underscore_alias"),
        pytest.param(_AttrsConverter, ["id", "name"], (1, "Alice"), id="converter"),
        pytest.param(_AttrsValidator, ["id", "name"], (1, "Alice"), id="validator"),
        pytest.param(_AttrsKwOnly, ["id", "name"], (1, "Alice"), id="kw_only"),
        pytest.param(_AttrsAnnotated, ["id", "name"], (1, "Alice"), id="annotated"),
        pytest.param(_AttrsUnionAnnotated, ["id", "name"], (1, "Alice"), id="union_annotated"),
        pytest.param(_AttrsDecimalField, ["id", "amount"], (1, Decimal("1.5")), id="decimal_non_primitive"),
        pytest.param(
            _AttrsUuidField, ["id", "token"], (1, UUID("550e8400-e29b-41d4-a716-446655440000")), id="uuid_non_primitive"
        ),
        pytest.param(_AttrsPostInit, ["id", "name"], (1, "Alice"), id="post_init"),
        pytest.param(_AttrsCustomInit, ["id", "name"], (1, "Alice"), id="custom_init"),
        pytest.param(_AttrsFactoryDefault, ["id"], (1,), id="factory_default_omitted"),
        pytest.param(_FlatAttrs, ["id", "id"], (1, 2), id="duplicate_columns"),
        pytest.param(_FlatAttrs, ["id"], (1,), id="missing_required"),
    ],
)
def test_attrs_unsafe_options_reject_tuple_hydration(
    attrs_cls: type[Any], columns: list[str], row: tuple[Any, ...]
) -> None:
    """Attrs classes violating flat primitive invariants fall back cleanly."""
    assert try_hydrate_tuple_rows([row], columns, attrs_cls) is None
    assert try_hydrate_tuple_row(row, columns, attrs_cls) is _TUPLE_HYDRATE_FALLBACK


def test_attrs_class_validation_error_preserved_on_flat_path() -> None:
    """Type mismatches and unexpected constructor failures preserve cattrs.ClassValidationError."""
    with pytest.raises(cattrs.ClassValidationError):
        try_hydrate_tuple_rows([("not-an-int", "Alice", None)], ["id", "name", "score"], _FlatAttrs)

    assert try_hydrate_tuple_row(("not-an-int", "Alice", None), ["id", "name", "score"], _FlatAttrs) is (
        _TUPLE_HYDRATE_FALLBACK
    )

    coerced_rows = try_hydrate_tuple_rows([(True, "Alice", 5)], ["id", "name", "score"], _FlatAttrs)
    assert coerced_rows == [_FlatAttrs(id=1, name="Alice", score=5.0)]
    assert coerced_rows is not None
    assert type(coerced_rows[0].id) is int
    assert type(coerced_rows[0].score) is float

    assert try_hydrate_tuple_rows([(1, "Alice")], ["id", "name"], _AttrsRejectNegative) == [
        _AttrsRejectNegative(1, "Alice")
    ]
    with pytest.raises(cattrs.ClassValidationError):
        try_hydrate_tuple_rows([(-1, "Alice")], ["id", "name"], _AttrsRejectNegative)

    assert try_hydrate_tuple_row((-1, "Alice"), ["id", "name"], _AttrsRejectNegative) is _TUPLE_HYDRATE_FALLBACK
    with pytest.raises(cattrs.ClassValidationError):
        to_schema({"id": -1, "name": "Alice"}, schema_type=_AttrsRejectNegative)


def test_attrs_modified_global_converter_disables_flat_tuple_hydration(monkeypatch: pytest.MonkeyPatch) -> None:
    """Custom structure hooks or forbid_extra_keys on cattrs.global_converter disable direct cls(*row)."""
    custom = cattrs.Converter()
    custom.register_structure_hook(_FlatAttrs, lambda d, t: t(id=d["id"] + 100, name=d["name"], score=None))
    try:
        with monkeypatch.context() as patch:
            patch.setattr(cattrs, "global_converter", custom)
            patch.setattr(cattrs, "structure", custom.structure)
            patch.setattr(cattrs, "unstructure", custom.unstructure)
            _reset_schema_caches()

            assert try_hydrate_tuple_rows([(1, "Alice", None)], ["id", "name", "score"], _FlatAttrs) is None
            assert (
                try_hydrate_tuple_row((1, "Alice", None), ["id", "name", "score"], _FlatAttrs)
                is _TUPLE_HYDRATE_FALLBACK
            )
            assert to_schema({"id": 1, "name": "Alice", "score": None}, schema_type=_FlatAttrs) == _FlatAttrs(
                id=101, name="Alice", score=None
            )
    finally:
        _reset_schema_caches()

    assert try_hydrate_tuple_row((1, "Alice", None), ["id", "name", "score"], _FlatAttrs) == _FlatAttrs(
        id=1, name="Alice", score=None
    )


@requires_patchable_internals
def test_attrs_without_cattrs_hydrates_exact_and_rejects_extra_columns(monkeypatch: pytest.MonkeyPatch) -> None:
    """When cattrs is unavailable, AttrsCodec hydrates exact tuples and falls back on extra columns."""
    monkeypatch.setattr(sqlspec_typing, "CATTRS_INSTALLED", False)
    _reset_schema_caches()
    try:
        assert try_hydrate_tuple_rows([(1, "Alice", 9.5)], ["id", "name", "score"], _FlatAttrs) == [
            _FlatAttrs(id=1, name="Alice", score=9.5)
        ]
        assert try_hydrate_tuple_row((1, "Alice", 9.5), ["id", "name", "score"], _FlatAttrs) == _FlatAttrs(
            id=1, name="Alice", score=9.5
        )
        assert (
            try_hydrate_tuple_rows([(1, "Alice", 9.5, "extra")], ["id", "name", "score", "extra"], _FlatAttrs) is None
        )
        assert (
            try_hydrate_tuple_row((1, "Alice", 9.5, "extra"), ["id", "name", "score", "extra"], _FlatAttrs)
            is _TUPLE_HYDRATE_FALLBACK
        )
        existing = _FlatAttrs(id=2, name="Bob", score=1.0)
        assert to_schema(existing, schema_type=_FlatAttrs) is existing
        assert to_schema([{"id": 3, "name": "Cara"}], schema_type=_FlatAttrs) == [_FlatAttrs(id=3, name="Cara")]
    finally:
        monkeypatch.undo()
        _reset_schema_caches()


@requires_patchable_internals
def test_attrs_codec_caches_callables_by_dependency_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """AttrsCodec caches cattrs/attrs callables across calls and refreshes after reset_dependency_cache."""
    _reset_schema_caches()
    assert to_schema({"id": 1, "name": "Alice", "score": None}, schema_type=_FlatAttrs) == _FlatAttrs(
        id=1, name="Alice", score=None
    )

    calls: list[tuple[str, str]] = []
    real_import_optional_attr = schema_attrs.import_optional_attr

    def spy_import_optional_attr(module_name: str, attr: str) -> Any:
        calls.append((module_name, attr))
        return real_import_optional_attr(module_name, attr)

    monkeypatch.setattr(schema_attrs, "import_optional_attr", spy_import_optional_attr)
    assert to_schema({"id": 2, "name": "Bob", "score": 2.0}, schema_type=_FlatAttrs) == _FlatAttrs(
        id=2, name="Bob", score=2.0
    )
    assert calls == []

    reset_dependency_cache()
    assert to_schema({"id": 3, "name": "Cara", "score": 3.0}, schema_type=_FlatAttrs) == _FlatAttrs(
        id=3, name="Cara", score=3.0
    )
    assert ("cattrs", "structure") in calls
    assert ("cattrs", "unstructure") in calls
    assert ("attrs", "asdict") in calls


def test_concurrent_schema_cache_eviction_and_reset_stress() -> None:
    """Multi-threaded schema conversion, tuple hydration, >1024 eviction, and cache resets stay consistent."""
    _reset_schema_caches()
    total_types = 1100
    attrs_types = [
        attrs.make_class(f"DynAttrs{idx}", {"id": attrs.field(type=int), "name": attrs.field(type=str)})
        for idx in range(total_types)
    ]
    dc_types = [make_dataclass(f"DynDc{idx}", [("id", int), ("name", str)]) for idx in range(total_types)]

    def worker(worker_id: int) -> int:
        processed = 0
        for idx in range(worker_id, total_types, 8):
            attrs_cls = attrs_types[idx]
            dc_cls = dc_types[idx]
            hydrated_attrs = try_hydrate_tuple_rows([(idx, f"a{idx}")], ["id", "name"], attrs_cls)
            assert hydrated_attrs == [attrs_cls(idx, f"a{idx}")]
            hydrated_dc = try_hydrate_tuple_row((idx, f"d{idx}"), ["id", "name"], dc_cls)
            assert hydrated_dc == dc_cls(idx, f"d{idx}")
            converted = to_schema({"id": idx, "name": f"c{idx}"}, schema_type=attrs_cls)
            assert converted == attrs_cls(idx, f"c{idx}")
            if idx % 275 == 0:
                _reset_schema_caches()
            processed += 1
        return processed

    with ThreadPoolExecutor(max_workers=8) as pool:
        counts = list(pool.map(worker, range(8)))

    assert sum(counts) == total_types
    assert len(SCHEMA_CONVERTER_REGISTRY._cache) <= 1024
    assert len(TUPLE_HYDRATOR._kind_cache) <= 1024
    assert len(ATTRS_CODEC._plan_cache) <= 1024
    _reset_schema_caches()
    assert len(SCHEMA_CONVERTER_REGISTRY._cache) == 0
    assert len(TUPLE_HYDRATOR._kind_cache) == 0
    assert len(ATTRS_CODEC._plan_cache) == 0
