"""Regression tests for the lazy typing hubs."""

import ast
import json
import pickle
import subprocess
import sys
from pathlib import Path
from types import UnionType
from typing import Annotated, Any, ForwardRef, Union, get_args, get_origin, get_type_hints

import pytest

import sqlspec
import sqlspec.typing as public_typing
from sqlspec import StatementParameters
from sqlspec import _typing as private_typing
from sqlspec.core import StatementFilter
from sqlspec.utils.module_loader import OptionalDependencyFlag


def test_typing_hubs_expose_all_public_names_in_dir() -> None:
    """dir() should cover the full public surface of both typing modules."""
    assert set(public_typing.__all__).issubset(set(dir(public_typing)))
    assert set(private_typing.__all__).issubset(set(dir(private_typing)))


def test_typing_hubs_resolve_all_public_exports() -> None:
    """Every public name should be resolvable through getattr()."""
    for name in public_typing.__all__:
        getattr(public_typing, name)

    for name in private_typing.__all__:
        getattr(private_typing, name)


def test_lazy_exports_cache_the_first_resolved_object(monkeypatch) -> None:
    """First access should resolve once and subsequent accesses should reuse the cached object."""
    sentinel = object()
    calls: list[tuple[str, str, object]] = []

    def fake_resolve(module_name: str, attr_name: str, fallback: object) -> object:
        calls.append((module_name, attr_name, fallback))
        return sentinel

    monkeypatch.delitem(public_typing.__dict__, "BaseModel", raising=False)
    monkeypatch.delitem(private_typing.__dict__, "BaseModel", raising=False)
    monkeypatch.setattr(private_typing, "resolve_optional_attr", fake_resolve)

    assert getattr(private_typing, "BaseModel") is sentinel
    assert getattr(private_typing, "BaseModel") is sentinel
    assert getattr(public_typing, "BaseModel") is sentinel
    assert getattr(public_typing, "BaseModel") is sentinel
    assert calls == [("pydantic", "BaseModel", private_typing.BaseModelStub)]


def test_lazy_exports_preserve_missing_dependency_shim_identity(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing optional dependencies should expose one stable shim through both hubs."""

    def missing_dependency(_module_name: str, _attr_name: str, fallback: object) -> object:
        return fallback

    monkeypatch.delitem(public_typing.__dict__, "ArrowTable", raising=False)
    monkeypatch.delitem(private_typing.__dict__, "ArrowTable", raising=False)
    monkeypatch.setattr(private_typing, "resolve_optional_attr", missing_dependency)

    private_arrow_table = getattr(private_typing, "ArrowTable")
    public_arrow_table = getattr(public_typing, "ArrowTable")

    assert private_arrow_table is private_typing.ArrowTableResult
    assert public_arrow_table is private_arrow_table
    assert getattr(private_typing, "ArrowTable") is private_arrow_table
    assert getattr(public_typing, "ArrowTable") is public_arrow_table


@pytest.mark.parametrize("export_name", ("Span", "Tracer", "Counter", "Gauge", "Histogram"))
def test_observability_fallbacks_preserve_public_class_names(monkeypatch: pytest.MonkeyPatch, export_name: str) -> None:
    """Laziness should not change the observable identity of fallback classes."""

    def missing_dependency(_module_name: str, _attr_name: str, fallback: object) -> object:
        return fallback

    monkeypatch.delitem(public_typing.__dict__, export_name, raising=False)
    monkeypatch.delitem(private_typing.__dict__, export_name, raising=False)
    monkeypatch.setattr(private_typing, "resolve_optional_attr", missing_dependency)

    fallback = getattr(public_typing, export_name)

    assert fallback is getattr(private_typing, export_name)
    assert fallback.__name__ == export_name
    assert fallback.__qualname__ == export_name
    assert repr(fallback) == f"<class 'sqlspec._typing.{export_name}'>"
    assert pickle.loads(pickle.dumps(fallback)) is fallback


@pytest.mark.parametrize(
    ("export_name", "stub_name"),
    (("cattrs_structure", "cattrs_structure_stub"), ("cattrs_unstructure", "cattrs_unstructure_stub")),
)
def test_cattrs_fallbacks_preserve_public_function_identity(
    monkeypatch: pytest.MonkeyPatch, export_name: str, stub_name: str
) -> None:
    """Missing cattrs exports should retain their advertised function identity."""

    def missing_dependency(_module_name: str, _attr_name: str, fallback: object) -> object:
        return fallback

    monkeypatch.delitem(public_typing.__dict__, export_name, raising=False)
    monkeypatch.delitem(private_typing.__dict__, export_name, raising=False)
    monkeypatch.delattr(private_typing, stub_name)
    monkeypatch.setattr(private_typing, "resolve_optional_attr", missing_dependency)

    fallback = getattr(public_typing, export_name)

    assert fallback is getattr(private_typing, export_name)
    assert fallback.__name__ == export_name
    assert fallback.__qualname__ == export_name
    assert repr(fallback).startswith(f"<function {export_name} at ")
    assert pickle.loads(pickle.dumps(fallback)) is fallback


def test_get_type_adapter_resolves_lazy_pydantic_exports(monkeypatch: pytest.MonkeyPatch) -> None:
    """The helper should resolve lazy globals explicitly for normal and fail-fast adapters."""
    created: list[object] = []

    class FakeTypeAdapter:
        def __init__(self, annotation: object) -> None:
            created.append(annotation)

    class FakeFailFast:
        pass

    monkeypatch.setattr(private_typing, "TypeAdapter", FakeTypeAdapter)
    monkeypatch.setattr(private_typing, "FailFast", FakeFailFast)
    public_typing.get_type_adapter.cache_clear()
    monkeypatch.setattr(public_typing, "PYDANTIC_USE_FAILFAST", False)

    assert isinstance(public_typing.get_type_adapter(str), FakeTypeAdapter)
    assert created == [str]

    public_typing.get_type_adapter.cache_clear()
    monkeypatch.setattr(public_typing, "PYDANTIC_USE_FAILFAST", True)
    assert isinstance(public_typing.get_type_adapter(int), FakeTypeAdapter)
    assert get_args(created[-1])[0] is int
    assert isinstance(get_args(created[-1])[1], FakeFailFast)


def test_get_type_adapter_cache_maxsize() -> None:
    """get_type_adapter should keep an LRU cache of 1024 entries."""
    assert public_typing.get_type_adapter.cache_info().maxsize == 1024


def test_fresh_import_avoids_eager_json_codecs_and_untouched_flags() -> None:
    """Importing typing hubs in a fresh subprocess avoids stdlib json, lazy codecs, and untouched flags."""
    probe_code = (
        "import sys\n"
        "import sqlspec._typing as pt\n"
        "import sqlspec.typing as pub\n"
        "assert 'json' not in sys.modules, 'json was eagerly imported'\n"
        "lazy_msgspec = (\n"
        "    'msgspec_asdict', 'msgspec_cursor_decode', 'msgspec_cursor_encode',\n"
        "    'msgspec_is_struct', 'msgspec_is_struct_type', 'msgspec_json_decode', 'msgspec_to_builtins',\n"
        ")\n"
        "for key in lazy_msgspec:\n"
        "    assert key not in vars(pt), f'{key} was eagerly populated in sqlspec._typing'\n"
        "untouched = (\n"
        "    'ALLOYDB_CONNECTOR_INSTALLED', 'ATTRS_INSTALLED', 'CATTRS_INSTALLED',\n"
        "    'CLOUD_SQL_CONNECTOR_INSTALLED', 'FSSPEC_INSTALLED', 'IBM_DB_INSTALLED',\n"
        "    'LITESTAR_INSTALLED', 'MSGSPEC_INSTALLED', 'NUMPY_INSTALLED', 'OBSTORE_INSTALLED',\n"
        "    'OPENTELEMETRY_INSTALLED', 'ORJSON_INSTALLED', 'PANDAS_INSTALLED', 'PG8000_INSTALLED',\n"
        "    'PGVECTOR_INSTALLED', 'POLARS_INSTALLED', 'PROMETHEUS_INSTALLED', 'PYARROW_INSTALLED',\n"
        "    'PYDANTIC_INSTALLED', 'PYDRDA_INSTALLED',\n"
        ")\n"
        "for flag in untouched:\n"
        "    assert flag not in vars(pt), f'{flag} was eagerly created in sqlspec._typing'\n"
        "    assert flag not in vars(pub), f'{flag} was eagerly bound in sqlspec.typing'\n"
    )
    completed = subprocess.run([sys.executable, "-c", probe_code], capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


def test_fresh_import_without_msgspec_avoids_json_and_msgspec_submodules() -> None:
    """When msgspec is absent, importing typing hubs loads none of json, msgspec.json, or msgspec.inspect."""
    probe_code = (
        "import sys\n"
        "from importlib.abc import MetaPathFinder\n"
        "class _BlockMsgspec(MetaPathFinder):\n"
        "    def find_spec(self, fullname, path, target=None):\n"
        "        if fullname == 'msgspec' or fullname.startswith('msgspec.'):\n"
        "            raise ModuleNotFoundError(fullname)\n"
        "        return None\n"
        "sys.meta_path.insert(0, _BlockMsgspec())\n"
        "import sqlspec._typing as pt\n"
        "import sqlspec.typing as pub\n"
        "for forbidden in ('json', 'msgspec', 'msgspec.json', 'msgspec.inspect'):\n"
        "    assert forbidden not in sys.modules, f'{forbidden} was eagerly imported'\n"
        "assert 'PYDANTIC_INSTALLED' not in vars(pt)\n"
        "assert 'PYDANTIC_INSTALLED' not in vars(pub)\n"
        "assert 'msgspec_json_decode' not in vars(pt)\n"
        "assert 'msgspec_cursor_decode' not in vars(pt)\n"
        "assert 'msgspec_cursor_encode' not in vars(pt)\n"
    )
    completed = subprocess.run([sys.executable, "-c", probe_code], capture_output=True, text=True, check=False)
    assert completed.returncode == 0, completed.stderr or completed.stdout


@pytest.mark.parametrize(
    "flag_name", ("ATTRS_INSTALLED", "PYDANTIC_INSTALLED", "PYARROW_INSTALLED", "CLOUD_SQL_CONNECTOR_INSTALLED")
)
def test_lazy_dependency_flags_resolve_and_cache_across_both_hubs(
    monkeypatch: pytest.MonkeyPatch, flag_name: str
) -> None:
    """Dependency flags should be created lazily on first access and shared across hubs."""
    monkeypatch.delitem(public_typing.__dict__, flag_name, raising=False)
    monkeypatch.delitem(private_typing.__dict__, flag_name, raising=False)

    public_flag = getattr(public_typing, flag_name)
    private_flag = getattr(private_typing, flag_name)

    assert isinstance(public_flag, OptionalDependencyFlag)
    assert public_flag is private_flag
    assert vars(public_typing)[flag_name] is public_flag
    assert vars(private_typing)[flag_name] is private_flag


@pytest.mark.parametrize(
    ("first_attr", "second_attr"),
    (("msgspec_cursor_decode", "msgspec_json_decode"), ("msgspec_json_decode", "msgspec_cursor_decode")),
)
def test_msgspec_decoders_share_single_lazy_decoder_instance(
    monkeypatch: pytest.MonkeyPatch, first_attr: str, second_attr: str
) -> None:
    """msgspec_cursor_decode and msgspec_json_decode should share one lazily created Decoder."""
    monkeypatch.delitem(private_typing.__dict__, "msgspec_cursor_decode", raising=False)
    monkeypatch.delitem(private_typing.__dict__, "msgspec_json_decode", raising=False)

    first = getattr(private_typing, first_attr)
    second = getattr(private_typing, second_attr)

    assert first is second
    assert getattr(first, "__self__", None) is not None
    assert first.__self__ is second.__self__
    assert first(b'{"k":1}') == {"k": 1}


@pytest.mark.parametrize(
    ("first_attr", "second_attr"),
    (("msgspec_cursor_decode", "msgspec_json_decode"), ("msgspec_json_decode", "msgspec_cursor_decode")),
)
def test_msgspec_codec_fallback_parity_when_msgspec_json_blocked(
    monkeypatch: pytest.MonkeyPatch, first_attr: str, second_attr: str
) -> None:
    """When msgspec.json cannot be imported, lazy codecs fall back to stdlib JSON helpers."""
    monkeypatch.setitem(sys.modules, "msgspec.json", None)
    monkeypatch.delitem(private_typing.__dict__, "msgspec_cursor_decode", raising=False)
    monkeypatch.delitem(private_typing.__dict__, "msgspec_json_decode", raising=False)
    monkeypatch.delitem(private_typing.__dict__, "msgspec_cursor_encode", raising=False)

    first = getattr(private_typing, first_attr)
    second = getattr(private_typing, second_attr)
    encoder = getattr(private_typing, "msgspec_cursor_encode")

    assert first is (private_typing._stdlib_cursor_decode if first_attr == "msgspec_cursor_decode" else json.loads)
    assert second is (private_typing._stdlib_cursor_decode if second_attr == "msgspec_cursor_decode" else json.loads)
    assert encoder is private_typing._stdlib_cursor_encode

    payload = {"b": "café", "a": 1}
    encoded = encoder(payload)
    assert encoded == '{"a":1,"b":"café"}'.encode()
    assert private_typing.msgspec_cursor_decode(encoded) == payload
    assert private_typing.msgspec_json_decode(encoded) == payload


def test_stdlib_cursor_encode_preserves_raw_utf8_parity() -> None:
    """_stdlib_cursor_encode should emit raw UTF-8 matching msgspec deterministic JSON output."""
    payload: dict[str, Any] = {"z": "café", "a": "東京", "m": "🚀"}
    stdlib_bytes = private_typing._stdlib_cursor_encode(payload)

    assert b"\\u" not in stdlib_bytes
    assert "café".encode() in stdlib_bytes
    assert "東京".encode() in stdlib_bytes
    assert "🚀".encode() in stdlib_bytes
    assert private_typing._stdlib_cursor_decode(stdlib_bytes) == payload

    monkeypatch_ready_encoder = private_typing.msgspec_cursor_encode
    assert stdlib_bytes == monkeypatch_ready_encoder(payload)


@pytest.mark.parametrize(
    ("kwargs", "expected_required"),
    (
        ({"name": "x"}, True),
        ({"name": "x", "default": None}, False),
        ({"name": "x", "default": 0}, False),
        ({"name": "x", "default": ""}, False),
        ({"name": "x", "default_factory": list}, False),
    ),
)
def test_field_info_stub_required_uses_nodefault_sentinel(kwargs: dict[str, Any], expected_required: bool) -> None:
    """FieldInfoStub.required distinguishes explicit None/falsy defaults from omitted defaults."""
    field_info = private_typing.FieldInfoStub(**kwargs)
    assert field_info.required is expected_required


def test_base_model_stub_pydantic_v2_parity() -> None:
    """BaseModelStub exposes Pydantic v2 class attributes and model lifecycle methods."""
    assert private_typing.BaseModelStub.model_fields == {}
    assert private_typing.BaseModelStub.model_config == {}
    assert private_typing.BaseModelStub.__pydantic_fields__ == {}
    assert private_typing.BaseModelStub.__pydantic_complete__ is True
    assert private_typing.BaseModelStub.__pydantic_validator__ is None
    assert private_typing.BaseModelStub.__pydantic_serializer__ is None
    assert private_typing.BaseModelStub.__pydantic_decorators__ is None

    validated = private_typing.BaseModelStub.model_validate(
        {"name": "alice", "count": 2}, strict=False, extra="ignore", by_alias=True, by_name=True
    )
    assert validated.model_dump(mode="python", by_alias=True, fallback=str) == {"name": "alice", "count": 2}
    assert json.loads(validated.model_dump_json(indent=2, by_alias=False, fallback=str)) == {
        "name": "alice",
        "count": 2,
    }
    assert private_typing.BaseModelStub.model_validate(validated) is validated

    from_json = private_typing.BaseModelStub.model_validate_json(b'{"name": "bob"}', by_alias=True, by_name=True)
    assert from_json.model_dump() == {"name": "bob"}

    constructed = private_typing.BaseModelStub.model_construct({"name"}, name="carol", role="admin")
    assert constructed.model_dump() == {"name": "carol", "role": "admin"}
    assert constructed.__pydantic_fields_set__ == {"name"}

    assert private_typing.BaseModelStub.model_rebuild() is None
    assert private_typing.BaseModelStub.model_rebuild(force=True) is True
    constructed.model_post_init(None)
    assert constructed.model_dump() == {"name": "carol", "role": "admin"}


def test_type_adapter_stub_pydantic_v2_parity() -> None:
    """TypeAdapterStub exposes Pydantic v2 slots and validate/dump methods."""
    adapter = private_typing.TypeAdapterStub(dict[str, int])
    assert adapter.core_schema is None
    assert adapter.serializer is None
    assert adapter.validator is None

    value = {"a": 1}
    assert adapter.validate_python(value, by_alias=True, by_name=True) is value
    assert adapter.validate_json(b'{"a": 1}', by_alias=True, by_name=True) == value
    assert adapter.dump_python(value, mode="json", by_alias=True, fallback=str) is value
    dumped_bytes = adapter.dump_json(value, indent=None, by_alias=False, fallback=str)
    assert isinstance(dumped_bytes, bytes)
    assert json.loads(dumped_bytes) == value


@pytest.mark.parametrize(
    "export_name", ("msgspec_asdict", "msgspec_is_struct", "msgspec_is_struct_type", "msgspec_to_builtins")
)
def test_lazy_msgspec_helpers_resolve_and_fallback_to_none(monkeypatch: pytest.MonkeyPatch, export_name: str) -> None:
    """Lazy msgspec helper exports resolve on demand and fall back to None when msgspec is unavailable."""
    monkeypatch.delitem(private_typing.__dict__, export_name, raising=False)
    resolved = getattr(private_typing, export_name)
    assert callable(resolved)
    assert vars(private_typing)[export_name] is resolved

    monkeypatch.delitem(private_typing.__dict__, export_name, raising=False)
    monkeypatch.setattr(private_typing, "resolve_optional_attr", lambda _m, _a, fallback: fallback)
    assert getattr(private_typing, export_name) is None


def test_statement_parameters_supports_runtime_union_and_get_type_hints() -> None:
    """StatementParameters composes at runtime with | and resolves via get_type_hints."""
    public_alias: Any = sqlspec.StatementParameters
    module_alias: Any = public_typing.StatementParameters

    assert public_alias is module_alias
    assert not isinstance(public_alias, str)
    assert get_origin(public_alias) in (UnionType, Union)

    left_union = public_alias | StatementFilter
    right_union = StatementFilter | public_alias
    typing_union = module_alias | StatementFilter

    assert StatementFilter in get_args(left_union)
    assert StatementFilter in get_args(right_union)
    assert typing_union == left_union

    def execute_quoted(*parameters: "StatementParameters | StatementFilter") -> None:
        return None

    def execute_direct(*parameters: StatementParameters | StatementFilter) -> None:
        return None

    quoted_hints = get_type_hints(execute_quoted)
    direct_hints = get_type_hints(execute_direct)

    assert quoted_hints["parameters"] == left_union
    assert direct_hints["parameters"] == left_union


def test_statement_parameters_compatible_with_msgspec_and_litestar() -> None:
    """StatementParameters works with msgspec inspection/conversion and Litestar signatures."""
    pytest.importorskip("msgspec")
    pytest.importorskip("litestar")
    import msgspec
    from litestar import Litestar, get, post
    from litestar.di import NamedDependency
    from litestar.params import Body, FromQuery
    from litestar.testing import TestClient
    from litestar.utils.signature import ParsedSignature

    from sqlspec.extensions.litestar.handlers import _build_di_provider

    public_alias: Any = sqlspec.StatementParameters
    composed = public_alias | StatementFilter

    assert msgspec.inspect.type_info(public_alias) is not None
    assert msgspec.inspect.type_info(composed) is not None
    assert "anyOf" in msgspec.json.schema(public_alias)

    for sample in ({"a": 1}, [1, 2], (1, 2), 42, "text", None):
        assert msgspec.convert(sample, public_alias) == sample

    class Payload(msgspec.Struct):
        params: StatementParameters | StatementFilter = None

    assert msgspec.convert({"params": {"a": 1}}, Payload).params == {"a": 1}
    assert msgspec.convert({"params": 42}, Payload).params == 42

    def execute_quoted(*parameters: "StatementParameters | StatementFilter") -> None:
        return None

    parsed = ParsedSignature.from_fn(execute_quoted, {})
    assert parsed.parameters["parameters"].annotation == composed

    @post("/params")
    async def post_params(data: Annotated[StatementParameters, Body()]) -> dict[str, Any]:
        return {"received": data}

    def dep_fn(params: FromQuery[StatementParameters] = None) -> str:
        return type(params).__name__

    @get(
        "/dep",
        dependencies={"resolved": _build_di_provider(dep_fn, key="resolved", kind="named", sync_to_thread=False)},
    )
    async def get_dep(resolved: NamedDependency[str]) -> str:
        return resolved

    app = Litestar(route_handlers=[post_params, get_dep])
    schema = app.openapi_schema
    assert schema.paths is not None
    assert "/params" in schema.paths
    assert "/dep" in schema.paths

    with TestClient(app=app) as client:
        for payload in ({"a": 1}, [1, 2], 42):
            response = client.post("/params", json=payload)
            assert response.status_code == 201
            assert response.json() == {"received": payload}
        dep_response = client.get("/dep")
        assert dep_response.status_code == 200
        assert dep_response.text == "NoneType"


@pytest.mark.repo_meta
def test_no_stringified_module_type_aliases() -> None:
    """No public or internal module defines a stringified TypeAlias."""
    repo_root = Path(__file__).resolve().parents[2]
    string_aliases: list[str] = []
    for module_path in sorted((repo_root / "sqlspec").rglob("*.py")):
        source = module_path.read_text(encoding="utf-8")
        if "TypeAlias" not in source:
            continue
        tree = ast.parse(source, filename=str(module_path))
        for node in tree.body:
            if (
                isinstance(node, ast.AnnAssign)
                and isinstance(node.target, ast.Name)
                and "TypeAlias" in ast.unparse(node.annotation)
                and isinstance(node.value, ast.Constant)
                and isinstance(node.value.value, str)
            ):
                relative = module_path.relative_to(repo_root)
                string_aliases.append(f"{relative}:{node.lineno}:{node.target.id}")

    assert string_aliases == []


def test_all_module_type_aliases_are_runtime_objects_and_msgspec_safe() -> None:
    """Runtime payload type aliases resolve cleanly and work with msgspec and Litestar."""
    from sqlspec import config as config_module
    from sqlspec.builder import _factory as factory_module
    from sqlspec.core import parameters as parameters_module
    from sqlspec.core.parameters import _types as parameter_types_module
    from sqlspec.observability import DiagnosticsPayload
    from sqlspec.storage.pipeline import StorageTelemetry

    runtime_aliases: tuple[Any, ...] = (
        parameters_module.ParameterMapping,
        parameters_module.ParameterSequence,
        parameters_module.ParameterPayload,
        parameter_types_module.ConvertedParameters,
        parameter_types_module.PositionalParameterOutput,
        parameter_types_module.NamedParameterOutput,
        DiagnosticsPayload,
        config_module.ReplicaItemInput,
        config_module.ReplicaGroupInput,
        config_module.ReplicasInput,
        factory_module.ColumnLike,
        factory_module.OrderBySpec,
    )
    for alias in runtime_aliases:
        assert not isinstance(alias, str)
        assert not isinstance(alias | StatementFilter, str)
        assert not isinstance(StatementFilter | alias, str)

        def accept(value: Any) -> None:
            return None

        accept.__annotations__ = {"value": alias, "return": None}
        assert get_type_hints(accept)["value"] == alias

    for builder_alias in (factory_module.ColumnLike, factory_module.OrderBySpec):
        assert all(not isinstance(arg, ForwardRef) for arg in get_args(builder_alias))

    pytest.importorskip("msgspec")
    import msgspec

    msgspec_safe_types: tuple[Any, ...] = (
        StatementParameters,
        parameters_module.ParameterMapping,
        parameters_module.ParameterSequence,
        parameters_module.ParameterPayload,
        parameter_types_module.ConvertedParameters,
        parameter_types_module.PositionalParameterOutput,
        parameter_types_module.NamedParameterOutput,
        DiagnosticsPayload,
        StorageTelemetry,
    )
    for tp in msgspec_safe_types:
        assert msgspec.inspect.type_info(tp) is not None
        assert msgspec.json.schema(tp) is not None

    pytest.importorskip("litestar")
    from litestar import Litestar, get
    from litestar.testing import TestClient

    @get("/diagnostics")
    async def get_diagnostics() -> DiagnosticsPayload:
        return {"queries": 1.0, "storage_bridge.recent_jobs": [{"destination": "local://test.parquet"}]}

    @get("/telemetry")
    async def get_telemetry() -> StorageTelemetry:
        return {"destination": "local://test.parquet", "extra": {"rows": 1}}

    app = Litestar(route_handlers=[get_diagnostics, get_telemetry])
    schema = app.openapi_schema
    assert schema.paths is not None
    assert "/diagnostics" in schema.paths
    assert "/telemetry" in schema.paths

    with TestClient(app=app) as client:
        diag_response = client.get("/diagnostics")
        assert diag_response.status_code == 200
        assert diag_response.json() == {
            "queries": 1.0,
            "storage_bridge.recent_jobs": [{"destination": "local://test.parquet"}],
        }
        telemetry_response = client.get("/telemetry")
        assert telemetry_response.status_code == 200
        assert telemetry_response.json() == {"destination": "local://test.parquet", "extra": {"rows": 1}}
