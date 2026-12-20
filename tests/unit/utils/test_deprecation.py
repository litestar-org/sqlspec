"""Tests for sqlspec.utils.deprecation module.

Tests deprecation warning utilities including decorator and warning functions.
"""

import inspect
import warnings
from dataclasses import dataclass
from types import SimpleNamespace
from typing import Any, cast

import msgspec
import pytest

from sqlspec.core.cache import create_cache_key
from sqlspec.utils import type_guards
from sqlspec.utils.deprecation import deprecated, warn_deprecation
from sqlspec.utils.schema import try_hydrate_tuple_row_to_msgspec, try_hydrate_tuple_rows_to_msgspec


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


class _DeprecatedTestStruct(msgspec.Struct):
    id: int
    name: str


def test_create_cache_key_emits_0780_deprecation_warning() -> None:
    """create_cache_key emits a 0.78.0 DeprecationWarning while returning the formatted key."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        default_key = create_cache_key("statement", "abc")
        dialect_key = create_cache_key("statement", "abc", "postgres")

    assert default_key == "statement:default:abc"
    assert dialect_key == "statement:postgres:abc"
    deprecations = [item for item in caught if issubclass(item.category, DeprecationWarning)]
    assert len(deprecations) == 2
    for warning in deprecations:
        message = str(warning.message)
        assert "create_cache_key" in message
        assert "0.77.0" in message
        assert "0.78.0" in message


def test_msgspec_tuple_hydrator_wrappers_emit_0780_deprecation_warning() -> None:
    """try_hydrate_tuple_row*_to_msgspec emit 0.78.0 DeprecationWarnings while hydrating rows."""
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        single = try_hydrate_tuple_row_to_msgspec((1, "Ada"), ["id", "name"], _DeprecatedTestStruct)
        batch = try_hydrate_tuple_rows_to_msgspec([(1, "Ada")], ["id", "name"], _DeprecatedTestStruct)

    assert single == _DeprecatedTestStruct(1, "Ada")
    assert batch == [_DeprecatedTestStruct(1, "Ada")]
    deprecations = [item for item in caught if issubclass(item.category, DeprecationWarning)]
    assert len(deprecations) == 2
    messages = [str(item.message) for item in deprecations]
    assert "try_hydrate_tuple_row_to_msgspec" in messages[0]
    assert "try_hydrate_tuple_row" in messages[0]
    assert "0.78.0" in messages[0]
    assert "try_hydrate_tuple_rows_to_msgspec" in messages[1]
    assert "try_hydrate_tuple_rows" in messages[1]
    assert "0.78.0" in messages[1]


@pytest.mark.parametrize(
    ("name", "args", "expected"),
    [
        ("expression_has_limit", (None,), False),
        ("extract_dataclass_fields", (_DeprecatedTestDataclass("a", 1),), None),
        ("extract_dataclass_items", (_DeprecatedTestDataclass("a", 1),), (("name", "a"), ("age", 1))),
        ("get_initial_expression", (SimpleNamespace(initial_expression="init"),), "init"),
        ("get_literal_parent", (SimpleNamespace(parent="p"),), "p"),
        ("get_msgspec_rename_config", (_DeprecatedTestStruct,), None),
        ("get_node_expressions", (SimpleNamespace(expressions=[1]),), [1]),
        ("get_node_this", (SimpleNamespace(this="x"),), "x"),
        ("get_param_style_and_name", (SimpleNamespace(style="qmark", name="id"),), ("qmark", "id")),
        ("has_array_interface", (SimpleNamespace(__array__=lambda: None),), True),
        ("has_dtype_str", (SimpleNamespace(str="<i8"),), True),
        ("has_expressions_attribute", (SimpleNamespace(expressions=[]),), True),
        ("has_parent_attribute", (SimpleNamespace(parent=None),), True),
        ("has_this_attribute", (SimpleNamespace(this=None),), True),
        ("has_typecode", (SimpleNamespace(typecode="i"),), True),
        ("has_typecode_and_len", (SimpleNamespace(typecode="i", __len__=lambda: 0),), True),
        ("has_with_method", (object(),), False),
        ("is_attrs_instance_with_field", (object(), "x"), False),
        ("is_attrs_instance_without_field", (object(), "x"), False),
        ("is_copy_statement", (None,), False),
        ("is_dataclass_with_field", (_DeprecatedTestDataclass("a", 1), "name"), True),
        ("is_dataclass_without_field", (_DeprecatedTestDataclass("a", 1), "missing"), True),
        ("is_dict_with_field", ({"name": "a"}, "name"), True),
        ("is_dict_without_field", ({"name": "a"}, "missing"), True),
        ("is_dto_data", (object(),), False),
        ("is_msgspec_struct_with_field", (_DeprecatedTestStruct, "name"), True),
        ("is_msgspec_struct_without_field", (_DeprecatedTestStruct, "missing"), True),
        ("is_number_literal", (SimpleNamespace(is_number=True),), True),
        ("is_pydantic_model_with_field", (object(), "name"), False),
        ("is_pydantic_model_without_field", (object(), "name"), False),
        ("is_schema", (_DeprecatedTestDataclass("a", 1),), True),
        ("is_schema_or_dict", ({"name": "a"},), True),
        ("is_schema_or_dict_with_field", ({"name": "a"}, "name"), True),
        ("is_schema_or_dict_without_field", ({"name": "a"}, "missing"), True),
        ("is_schema_with_field", (_DeprecatedTestDataclass("a", 1), "name"), True),
        ("is_schema_without_field", (_DeprecatedTestDataclass("a", 1), "missing"), True),
        ("is_string_literal", (SimpleNamespace(is_string=True),), True),
        ("is_typed_parameter", (object(),), False),
        ("supports_arrow_results", (object(),), False),
        ("supports_async_delete", (object(),), False),
    ],
)
def test_deprecated_type_guards_emit_single_0780_warning(name: str, args: tuple[Any, ...], expected: Any) -> None:
    """Every deprecated type_guards helper emits a single 0.78.0 warning and preserves behavior."""
    func = getattr(type_guards, name)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = func(*args)

    if name == "extract_dataclass_fields":
        assert tuple(field.name for field in result) == ("name", "age")
    else:
        assert result == expected

    deprecations = [item for item in caught if issubclass(item.category, DeprecationWarning)]
    assert len(deprecations) == 1
    message = str(deprecations[0].message)
    assert f"'{name}'" in message
    assert "0.77.0" in message
    assert "0.78.0" in message


def test_active_type_guards_emit_zero_deprecation_warnings() -> None:
    """Internally used type_guards exports remain warning-free during normal execution."""
    sample = _DeprecatedTestDataclass("ada", 42)
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        assert type_guards.dataclass_to_dict(cast("Any", sample)) == {"name": "ada", "age": 42}
        assert type_guards.is_dict({"k": 1}) is True
        assert type_guards.is_dataclass(sample) is True
        assert type_guards.is_dataclass_instance(sample) is True
        assert type_guards.is_msgspec_struct(_DeprecatedTestStruct) is True
        assert type_guards.resolve_row_format([(1,)]) == "tuple"
        assert type_guards.has_rowcount(SimpleNamespace(rowcount=1)) is True
        assert type_guards.has_sqlstate(SimpleNamespace(sqlstate="23505")) is True

    deprecations = [item for item in caught if issubclass(item.category, DeprecationWarning)]
    assert deprecations == []
