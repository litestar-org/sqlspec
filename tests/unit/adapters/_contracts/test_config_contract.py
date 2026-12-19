"""Registry-driven configuration, core, driver, and type-converter contracts for all 27 adapters."""

import ast
import asyncio
import inspect
import subprocess
import sys
import textwrap
import types
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock, MagicMock

import pytest

import sqlspec.adapters
from sqlspec.config import DatabaseConfigProtocol, ExtensionConfigs
from sqlspec.core import DriverParameterProfile, StatementConfig
from sqlspec.core.capabilities import TypeCoercionCapabilities
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import ImproperConfigurationError, SQLParsingError, SQLSpecError
from tests.unit.adapters._contracts._registry import (
    ADAPTER_SPEC_BY_NAME,
    ADAPTER_SPECS,
    AdapterSpec,
    AdapterVariantSpec,
    all_config_variants,
    load_adapter_attr,
    load_adapter_module,
    type_converter_specs,
)

__all__ = ()

_ALL_ADAPTERS = tuple(ADAPTER_SPECS)
_ALL_VARIANTS = all_config_variants()
_TYPE_CONVERTER_SPECS = type_converter_specs()


def _adapter_dirs_on_disk() -> set[str]:
    adapters_root = Path(sqlspec.adapters.__file__).parent
    return {p.name for p in adapters_root.iterdir() if p.is_dir() and not p.name.startswith("_")}


def _core_defined_functions(adapter_name: str) -> set[str]:
    adapters_root = Path(sqlspec.adapters.__file__).parent
    core_path = adapters_root / adapter_name / "core.py"
    tree = ast.parse(core_path.read_text(encoding="utf-8"))
    return {node.name for node in tree.body if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))}


@pytest.mark.repo_meta
def test_registry_covers_every_adapter_package_on_disk() -> None:
    """Every non-private package under sqlspec/adapters/ must be registered in ADAPTER_SPECS."""
    on_disk = _adapter_dirs_on_disk()
    registered = set(ADAPTER_SPEC_BY_NAME)
    assert registered == on_disk
    assert len(ADAPTER_SPECS) == len(registered)


@pytest.mark.repo_meta
@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_registry_capability_flags_match_disk_modules(spec: AdapterSpec) -> None:
    """Boolean capability flags in AdapterSpec stay synchronized with modules on disk."""
    adapter_dir = Path(sqlspec.adapters.__file__).parent / spec.name
    assert (adapter_dir / "pool.py").exists() is spec.has_pool
    assert (adapter_dir / "tenant.py").exists() is spec.has_tenant
    assert (adapter_dir / "litestar" / "store.py").exists() is spec.has_litestar_store
    assert (adapter_dir / "events" / "store.py").exists() is spec.has_events_store
    assert (adapter_dir / "data_dictionary.py").exists() is spec.has_data_dictionary
    assert (adapter_dir / "migrations.py").exists() is spec.has_migrations
    assert (adapter_dir / "type_converter.py").exists() is spec.has_type_converter

    core_funcs = _core_defined_functions(spec.name)
    assert ("execute_cache_hit" in core_funcs) is spec.has_cache_hit_executor
    assert ("execute_raw_select_hit" in core_funcs) is spec.has_raw_select_executor
    assert ("execute_many_cache_hit" in core_funcs) is spec.has_execute_many_hit_executor


@pytest.mark.repo_meta
@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_registry_enumerates_every_concrete_config_class(spec: AdapterSpec) -> None:
    """Every concrete DatabaseConfigProtocol subclass defined in config.py is registered."""
    config_module = load_adapter_module(spec.name, "config")
    discovered = sorted(
        obj.__name__
        for _, obj in inspect.getmembers(config_module)
        if isinstance(obj, type)
        and not isinstance(obj, (types.GenericAlias, types.UnionType))
        and issubclass(obj, DatabaseConfigProtocol)
        and obj is not DatabaseConfigProtocol
        and not inspect.isabstract(obj)
        and obj.__module__ == config_module.__name__
    )
    assert sorted(spec.config_classes) == discovered


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_config_default_initialization_and_metadata(variant: AdapterVariantSpec) -> None:
    """Every adapter Config supports zero-arg construction with consistent dialect, mode, and driver wiring."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    driver_cls = load_adapter_attr(variant.adapter, "driver", variant.driver_class)

    config = config_cls()

    assert config.is_async is variant.is_async
    assert config.supports_connection_pooling is variant.supports_connection_pooling
    assert config.driver_type is driver_cls
    assert isinstance(config.statement_config, StatementConfig)
    assert config.statement_config.dialect == variant.dialect
    assert config.extension_config == {}
    assert isinstance(config.driver_features, dict)


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_config_declares_explicit_type_coercion_capabilities(variant: AdapterVariantSpec) -> None:
    """Every concrete Config explicitly defines its own TypeCoercionCapabilities."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)

    assert "type_coercion_capabilities" in config_cls.__dict__, (
        f"{config_cls.__name__} does not explicitly declare type_coercion_capabilities"
    )
    caps = config_cls.type_coercion_capabilities
    assert isinstance(caps, TypeCoercionCapabilities)
    assert caps is not DatabaseConfigProtocol.type_coercion_capabilities


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_config_preserves_extension_config_and_multiple_extensions(variant: AdapterVariantSpec) -> None:
    """Every adapter Config stores arbitrary single and multi-extension configuration mappings."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    extension_config = cast(
        "ExtensionConfigs",
        {
            "litestar": {"session_key": f"{variant.adapter}_session", "commit_mode": "manual"},
            "custom_extension": {"setting": 42},
        },
    )

    config = config_cls(extension_config=extension_config)

    assert config.extension_config == extension_config
    litestar_settings = cast("dict[str, Any]", config.extension_config["litestar"])
    assert litestar_settings["session_key"] == f"{variant.adapter}_session"


@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_core_create_mapped_exception_signature_is_uniform(spec: AdapterSpec) -> None:
    """Every adapter core.create_mapped_exception matches its declared signature contract."""
    core_module = load_adapter_module(spec.name, "core")

    signature = inspect.signature(core_module.create_mapped_exception)

    if spec.create_mapped_exception_accepts_logger:
        assert tuple(signature.parameters) == ("error", "logger")
        assert signature.parameters["error"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
        assert signature.parameters["logger"].kind is inspect.Parameter.KEYWORD_ONLY
        assert signature.parameters["logger"].default is None
    else:
        assert tuple(signature.parameters) == ("error",)
        assert signature.parameters["error"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD


@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_core_apply_driver_features_signature_and_return_shape(spec: AdapterSpec) -> None:
    """Every adapter core.apply_driver_features accepts (statement_config, driver_features) and returns a 2-tuple."""
    core_module = load_adapter_module(spec.name, "core")
    statement_config = StatementConfig()

    signature = inspect.signature(core_module.apply_driver_features)
    expected_params = ("statement_config", "driver_features", *spec.apply_driver_features_extra_params)
    assert tuple(signature.parameters) == expected_params
    for extra_param in spec.apply_driver_features_extra_params:
        assert signature.parameters[extra_param].default is not inspect.Parameter.empty

    if spec.strict_driver_features:
        resolved_config, features = core_module.apply_driver_features(statement_config, None)
        assert isinstance(resolved_config, StatementConfig)
        assert isinstance(features, dict)
        with pytest.raises(ImproperConfigurationError):
            core_module.apply_driver_features(statement_config, {"custom_flag": "enabled"})
    else:
        resolved_config, features = core_module.apply_driver_features(statement_config, {"custom_flag": "enabled"})
        assert isinstance(resolved_config, StatementConfig)
        assert isinstance(features, dict)
        assert features["custom_flag"] == "enabled"


@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_core_profile_and_statement_config_builders(spec: AdapterSpec) -> None:
    """Every adapter core exports a valid DriverParameterProfile and StatementConfig factory."""
    core_module = load_adapter_module(spec.name, "core")

    profile = core_module.build_profile()
    assert isinstance(profile, DriverParameterProfile)
    assert isinstance(core_module.driver_profile, DriverParameterProfile)

    builder = getattr(core_module, spec.statement_config_builder)
    assert callable(builder)
    if spec.has_default_statement_config:
        assert isinstance(core_module.default_statement_config, StatementConfig)
        built = builder()
    else:
        built = builder("sqlite")
    assert isinstance(built, StatementConfig)


def test_duckdb_create_mapped_exception_accepts_standard_shape() -> None:
    """DuckDB exception mapping accepts the standard single-argument call shape."""
    create_mapped_exception = load_adapter_attr("duckdb", "core", "create_mapped_exception")

    class ParserException(Exception):
        pass

    mapped = create_mapped_exception(ParserException("syntax error"))
    assert isinstance(mapped, SQLParsingError)


def test_arrow_odbc_create_mapped_exception_accepts_standard_shape() -> None:
    """Arrow ODBC exception mapping accepts the standard (error, logger=None) call shape."""
    create_mapped_exception = load_adapter_attr("arrow_odbc", "core", "create_mapped_exception")

    mapped = create_mapped_exception(Exception("Native error: 102 Incorrect syntax near 'FROM'"), logger=None)
    assert isinstance(mapped, SQLParsingError)


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_driver_inheritance_and_data_dictionary_wiring(variant: AdapterVariantSpec) -> None:
    """Every adapter driver subclasses the matching base class and exposes its declared DataDictionary."""
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    driver_cls = load_adapter_attr(variant.adapter, "driver", variant.driver_class)
    dd_cls = load_adapter_attr(variant.adapter, "data_dictionary", variant.data_dictionary_class)

    expected_base = AsyncDriverAdapterBase if variant.is_async else SyncDriverAdapterBase
    assert issubclass(driver_cls, expected_base)

    config = config_cls()
    driver = driver_cls(
        connection=SimpleNamespace(),
        statement_config=config.statement_config,
        driver_features=dict(config.driver_features),
    )
    assert isinstance(driver.data_dictionary, dd_cls)


@pytest.mark.anyio
@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
async def test_driver_exception_handler_application_error_boundary(variant: AdapterVariantSpec) -> None:
    """Every adapter exception handler follows its declared boundary for non-driver ValueError exceptions."""
    spec = ADAPTER_SPEC_BY_NAME[variant.adapter]
    config_cls = load_adapter_attr(variant.adapter, "config", variant.config_class)
    driver_cls = load_adapter_attr(variant.adapter, "driver", variant.driver_class)

    config = config_cls()
    driver = driver_cls(
        connection=SimpleNamespace(),
        statement_config=config.statement_config,
        driver_features=dict(config.driver_features),
    )
    error = ValueError("application domain error")
    handler = driver.handle_database_exceptions()

    if spec.maps_generic_exceptions:
        with handler:
            raise error
        assert isinstance(handler.pending_exception, SQLSpecError)
        return

    if variant.is_async:
        with pytest.raises(ValueError) as exc_info:
            async with handler:
                raise error
    else:
        with pytest.raises(ValueError) as exc_info:
            with handler:
                raise error

    assert exc_info.value is error


@pytest.mark.parametrize("spec", _TYPE_CONVERTER_SPECS, ids=lambda s: s.name)
def test_type_converter_public_exports_resolve(spec: AdapterSpec) -> None:
    """Every adapter shipping type_converter.py exposes a non-empty __all__ tuple with valid symbols."""
    module = load_adapter_module(spec.name, "type_converter")
    exports = getattr(module, "__all__", None)
    assert isinstance(exports, tuple)
    assert len(exports) > 0
    for name in exports:
        assert hasattr(module, name), f"{spec.name}.type_converter missing exported symbol {name!r}"


def test_adapter_configs_import_without_optional_cloud_extras() -> None:
    """Adapter config imports must not require optional cloud connector or storage extras."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(
                """
                import importlib.abc
                import sys

                class MissingCloudExtras(importlib.abc.MetaPathFinder):
                    def find_spec(self, fullname, path=None, target=None):
                        if fullname.startswith((
                            "google.cloud.sql.connector",
                            "google.cloud.alloydb.connector",
                            "google.cloud.bigquery_storage",
                        )):
                            raise ModuleNotFoundError(fullname)
                        return None

                sys.meta_path.insert(0, MissingCloudExtras())

                from sqlspec.adapters.asyncpg import AsyncpgConfig
                from sqlspec.adapters.bigquery import BigQueryConfig
                from sqlspec.adapters.psycopg import PsycopgAsyncConfig, PsycopgSyncConfig
                from sqlspec.adapters.pymysql import PyMysqlConfig

                for config in (
                    AsyncpgConfig, BigQueryConfig, PsycopgAsyncConfig,
                    PsycopgSyncConfig, PyMysqlConfig,
                ):
                    config()
                """
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr


@pytest.mark.parametrize("adapter", ["psycopg", "cockroach_psycopg"])
def test_sync_standalone_connection_initialization_failure_closes_connection(
    adapter: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Standalone sync connections are closed if user configure hooks raise during creation."""
    module = load_adapter_module(adapter, "config")
    config_type = module.PsycopgSyncConfig if adapter == "psycopg" else module.CockroachPsycopgSyncConfig
    connection_type = module.PsycopgConnection if adapter == "psycopg" else module.psycopg_crdb.CrdbConnection
    connection = MagicMock()
    error = ValueError("initialization failed")
    monkeypatch.setattr(connection_type, "connect", MagicMock(return_value=connection))
    config = config_type(connection_config={"configure": MagicMock(side_effect=error)})

    with pytest.raises(ValueError, match="initialization failed") as exc:
        config.create_connection()

    assert exc.value is error
    connection.close.assert_called_once_with()


@pytest.mark.anyio
@pytest.mark.parametrize("adapter", ["asyncpg", "cockroach_asyncpg", "psycopg", "cockroach_psycopg"])
@pytest.mark.parametrize("cancelled", [False, True])
async def test_async_standalone_connection_initialization_failure_closes_connection(
    adapter: str, cancelled: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Standalone async connections are closed if init/configure hooks fail or are cancelled."""
    module = load_adapter_module(adapter, "config")
    connection = AsyncMock()
    error: BaseException = asyncio.CancelledError() if cancelled else ValueError("initialization failed")
    hook = AsyncMock(side_effect=error)
    if adapter in {"asyncpg", "cockroach_asyncpg"}:
        config_type = module.AsyncpgConfig if adapter == "asyncpg" else module.CockroachAsyncpgConfig
        monkeypatch.setattr(module, "asyncpg_connect", AsyncMock(return_value=connection))
        config = config_type(connection_config={"init": hook})
    else:
        config_type = module.PsycopgAsyncConfig if adapter == "psycopg" else module.CockroachPsycopgAsyncConfig
        connection_type = (
            module.PsycopgAsyncConnection if adapter == "psycopg" else module.psycopg_crdb.AsyncCrdbConnection
        )
        monkeypatch.setattr(connection_type, "connect", AsyncMock(return_value=connection))
        config = config_type(connection_config={"configure": hook})

    with pytest.raises(type(error)) as exc:
        await config.create_connection()

    assert exc.value is error
    connection.close.assert_awaited_once_with()
