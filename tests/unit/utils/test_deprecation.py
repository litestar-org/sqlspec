"""Tests for sqlspec.utils.deprecation module.

Tests deprecation warning utilities including decorator and warning functions.
"""

import inspect
import warnings
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, cast

import pytest

import sqlspec.core as core_pkg
import sqlspec.core.cache as core_cache
import sqlspec.core.sqlcommenter as sqlcommenter_mod
import sqlspec.utils.schema as schema_pkg
import sqlspec.utils.schema._hydration as schema_hydration
from sqlspec.builder._ddl import CreateMaterializedView
from sqlspec.core.result._base import SQLResult
from sqlspec.core.sqlcommenter import append_wire_sqlcomment
from sqlspec.core.statement import SQL
from sqlspec.core.type_converter import BaseInputConverter
from sqlspec.driver._common import DataDictionaryMixin
from sqlspec.utils import type_guards
from sqlspec.utils.arrow_helpers import ensure_arrow_table
from sqlspec.utils.concurrency._portal import PortalManager
from sqlspec.utils.deprecation import deprecated, warn_deprecation


def test_warn_deprecation_basic() -> None:
    """Test basic deprecation warning."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)
        warn_deprecation(version="1.0.0", deprecated_name="test_func", kind="function")

        assert len(warning_list) == 1
        warning = warning_list[0]
        assert warning.category is DeprecationWarning
        message = str(warning.message)
        assert "deprecated function 'test_func'" in message
        assert "Deprecated in SQLSpec 1.0.0" in message


def test_warn_deprecation_all_parameters() -> None:
    """Test deprecation warning with all parameters."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)
        warn_deprecation(
            version="1.0.0",
            deprecated_name="old_func",
            kind="function",
            removal_in="2.0.0",
            alternative="new_func",
            info="Additional info",
        )

        assert len(warning_list) == 1
        message = str(warning_list[0].message)
        assert "deprecated function 'old_func'" in message
        assert "removed in 2.0.0" in message
        assert "Use 'new_func' instead" in message
        assert "Additional info" in message


def test_warn_deprecation_pending() -> None:
    """Test pending deprecation warning."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)
        warn_deprecation(version="1.0.0", deprecated_name="future_func", kind="function", pending=True)

        assert len(warning_list) == 1
        warning = warning_list[0]
        assert warning.category is PendingDeprecationWarning
        assert "function awaiting deprecation" in str(warning.message)


@pytest.mark.parametrize(
    ("kind", "expected_prefix"),
    [
        ("function", "Call to"),
        ("method", "Call to"),
        ("import", "Import of"),
        ("class", "Use of"),
        ("property", "Use of"),
        ("attribute", "Use of"),
        ("parameter", "Use of"),
        ("classmethod", "Use of"),
    ],
)
def test_warn_deprecation_kinds(kind: str, expected_prefix: str) -> None:
    """Test different deprecation kinds produce correct message prefixes."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)
        warn_deprecation(version="1.0.0", deprecated_name="test_item", kind=kind)  # type: ignore[arg-type]

        assert len(warning_list) == 1
        message = str(warning_list[0].message)
        assert message.startswith(expected_prefix)


def test_deprecated_decorator_basic() -> None:
    """Test deprecated decorator basic functionality."""

    @deprecated(version="1.0.0")
    def test_function() -> str:
        return "result"

    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)
        result = test_function()

        assert result == "result"
        assert len(warning_list) == 1
        assert "deprecated function 'test_function'" in str(warning_list[0].message)


def test_deprecated_decorator_preserves_metadata() -> None:
    """Test deprecated decorator preserves function metadata."""

    @deprecated(version="1.0.0")
    def documented_function(param: int) -> str:
        """Test docstring.

        Args:
            param: Test parameter.

        Returns:
            Test result.
        """
        return str(param)

    assert documented_function.__name__ == "documented_function"
    assert "Test docstring" in (documented_function.__doc__ or "")


def test_deprecated_decorator_with_exception() -> None:
    """Test deprecated decorator works when decorated function raises."""

    @deprecated(version="1.0.0")
    def failing_function() -> None:
        raise ValueError("Test error")

    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)

        with pytest.raises(ValueError, match="Test error"):
            failing_function()

        assert len(warning_list) == 1
        assert "deprecated function" in str(warning_list[0].message)


def test_deprecation_warning_stacklevel() -> None:
    """Test that deprecation warnings have correct stack level."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        warnings.simplefilter("ignore", ResourceWarning)

        def wrapper_function() -> int:
            warn_deprecation(version="1.0.0", deprecated_name="test", kind="function")
            return inspect.currentframe().f_lineno - 1  # type: ignore[union-attr]

        call_line = wrapper_function()

        assert len(warning_list) == 1
        warning = warning_list[0]
        assert warning.filename == __file__
        assert warning.lineno == call_line


@dataclass
class _DeprecatedTestDataclass:
    name: str
    age: int


class _MinimalDataDictionary(DataDictionaryMixin):
    dialect = "generic"

    def __init__(self) -> None:
        self._version_cache: dict[int, Any] = {}
        self._version_fetch_attempted: set[int] = set()
        self._connection_version_cache: Any = None
        self._fallback_connection_versions: dict[int, tuple[object, Any]] = {}
        self._fallback_driver_versions: Any = None


@pytest.mark.parametrize(
    ("module", "name"),
    [
        (core_pkg, "create_cache_key"),
        (core_cache, "create_cache_key"),
        (sqlcommenter_mod, "SQLCommenterAttributes"),
        (schema_pkg, "try_hydrate_tuple_row_to_msgspec"),
        (schema_pkg, "try_hydrate_tuple_rows_to_msgspec"),
        (schema_hydration, "try_hydrate_tuple_row_to_msgspec"),
        (schema_hydration, "try_hydrate_tuple_rows_to_msgspec"),
        (schema_hydration, "_warn_deprecated_msgspec_hydrator"),
        (type_guards, "_warn_deprecated_type_guard"),
        (type_guards, "expression_has_limit"),
        (type_guards, "extract_dataclass_fields"),
        (type_guards, "extract_dataclass_items"),
        (type_guards, "get_initial_expression"),
        (type_guards, "get_literal_parent"),
        (type_guards, "get_msgspec_rename_config"),
        (type_guards, "get_node_expressions"),
        (type_guards, "get_node_this"),
        (type_guards, "get_param_style_and_name"),
        (type_guards, "has_array_interface"),
        (type_guards, "has_dtype_str"),
        (type_guards, "has_expressions_attribute"),
        (type_guards, "has_parent_attribute"),
        (type_guards, "has_this_attribute"),
        (type_guards, "has_typecode"),
        (type_guards, "has_typecode_and_len"),
        (type_guards, "has_with_method"),
        (type_guards, "is_attrs_instance_with_field"),
        (type_guards, "is_attrs_instance_without_field"),
        (type_guards, "is_copy_statement"),
        (type_guards, "is_dataclass_with_field"),
        (type_guards, "is_dataclass_without_field"),
        (type_guards, "is_dict_with_field"),
        (type_guards, "is_dict_without_field"),
        (type_guards, "is_dto_data"),
        (type_guards, "is_msgspec_struct_with_field"),
        (type_guards, "is_msgspec_struct_without_field"),
        (type_guards, "is_number_literal"),
        (type_guards, "is_pydantic_model_with_field"),
        (type_guards, "is_pydantic_model_without_field"),
        (type_guards, "is_schema"),
        (type_guards, "is_schema_or_dict"),
        (type_guards, "is_schema_or_dict_with_field"),
        (type_guards, "is_schema_or_dict_without_field"),
        (type_guards, "is_schema_with_field"),
        (type_guards, "is_schema_without_field"),
        (type_guards, "is_string_literal"),
        (type_guards, "is_typed_parameter"),
        (type_guards, "supports_arrow_results"),
        (type_guards, "supports_async_delete"),
    ],
)
def test_removed_080_symbols_are_absent(module: Any, name: str) -> None:
    """Symbols removed in SQLSpec 0.80.0 are absent from module attributes and __all__."""
    assert not hasattr(module, name)
    if hasattr(module, "__all__"):
        assert name not in module.__all__


def _call_append_wire_sqlcomment() -> str:
    return append_wire_sqlcomment("SELECT 1", attributes={"db_driver": "sqlite"})


def _call_base_input_converter_init() -> BaseInputConverter:
    return BaseInputConverter()


def _call_base_input_converter_convert_params() -> dict[str, Any] | None:
    class _SubConverter(BaseInputConverter):
        pass

    return _SubConverter().convert_params({"id": 1})


def _call_ensure_arrow_table() -> None:
    with pytest.raises(TypeError, match="Expected an Arrow Table"):
        ensure_arrow_table("not-a-table")


def _call_sql_result_add_statement_result() -> int:
    parent = SQLResult(statement=SQL("SELECT 1"), operation_type="SCRIPT")
    child = SQLResult(statement=SQL("SELECT 1"), rows_affected=1)
    parent.add_statement_result(child)
    return parent.total_statements


def _call_data_dictionary_get_cached_version() -> tuple[bool, Any]:
    return _MinimalDataDictionary().get_cached_version(123)


def _call_create_materialized_view_refresh_mode() -> str | None:
    builder = CreateMaterializedView("mv_items").as_select("SELECT 1")
    assert builder.refresh_mode("FAST") is builder
    return builder._refresh_mode


def _call_portal_manager_get_instance() -> PortalManager:
    return PortalManager.get_instance()


@pytest.mark.parametrize(
    ("invoker", "expected_name", "expected_alternative"),
    [
        (_call_append_wire_sqlcomment, "append_wire_sqlcomment", "format_wire_sqlcomment"),
        (_call_base_input_converter_init, "BaseInputConverter", None),
        (_call_base_input_converter_convert_params, "BaseInputConverter.convert_params", None),
        (_call_ensure_arrow_table, "ensure_arrow_table", None),
        (_call_sql_result_add_statement_result, "SQLResult.add_statement_result", None),
        (_call_data_dictionary_get_cached_version, "DataDictionaryMixin.get_cached_version", None),
        (_call_create_materialized_view_refresh_mode, "CreateMaterializedView.refresh_mode", None),
        (_call_portal_manager_get_instance, "PortalManager.get_instance", "PortalManager()"),
    ],
)
def test_new_080_deprecations_warn_removal_in_081(
    invoker: Any, expected_name: str, expected_alternative: str | None
) -> None:
    """Newly deprecated APIs emit DeprecationWarning naming 0.80.0 and 0.81.0."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        invoker()

    deprecations = [item for item in caught if issubclass(item.category, DeprecationWarning)]
    assert len(deprecations) == 1
    message = str(deprecations[0].message)
    assert f"'{expected_name}'" in message
    assert "0.80.0" in message
    assert "0.81.0" in message
    if expected_alternative is not None:
        assert expected_alternative in message


def test_base_input_converter_subclass_init_and_dd_internal_fallback_stay_quiet() -> None:
    """Subclassing BaseInputConverter and internal DataDictionaryMixin cache fallback emit no warnings."""

    class _SubConverter(BaseInputConverter):
        pass

    dd = _MinimalDataDictionary()
    plain_driver = SimpleNamespace()
    dd.cache_version(id(plain_driver), None)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert isinstance(_SubConverter(), BaseInputConverter)
        assert dd._get_driver_cached_version(plain_driver) == (True, None)

    assert [item for item in caught if issubclass(item.category, DeprecationWarning)] == []


def test_active_type_guards_emit_zero_deprecation_warnings() -> None:
    """Internally used type_guards exports remain warning-free during normal execution."""
    sample = _DeprecatedTestDataclass("ada", 42)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert type_guards.dataclass_to_dict(cast("Any", sample)) == {"name": "ada", "age": 42}
        assert type_guards.is_dict({"k": 1}) is True
        assert type_guards.is_dataclass(sample) is True
        assert type_guards.is_dataclass_instance(sample) is True
        assert type_guards.resolve_row_format([(1,)]) == "tuple"
        assert type_guards.has_rowcount(SimpleNamespace(rowcount=1)) is True
        assert type_guards.has_sqlstate(SimpleNamespace(sqlstate="23505")) is True

    deprecations = [item for item in caught if issubclass(item.category, DeprecationWarning)]
    assert deprecations == []
