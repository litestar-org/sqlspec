"""Characterization tests for null parameter literal replacement payloads."""

from collections import UserDict, UserList
from types import MappingProxyType

from sqlglot import parse_one

from sqlspec.core.parameters import replace_null_parameters_with_literals


def test_replace_null_parameters_preserves_custom_sequence_batch_for_is_many() -> None:
    """Custom Sequence batch payloads materialize to a list when is_many is True."""
    expr = parse_one("INSERT INTO items (id, name) VALUES (?, ?)")
    batch = UserList([(1, "a"), (2, "b")])

    transformed, params = replace_null_parameters_with_literals(expr, batch, is_many=True)

    assert transformed is expr
    assert params == [(1, "a"), (2, "b")]
    assert isinstance(params, list)


def test_replace_null_parameters_preserves_empty_custom_mapping_and_sequence() -> None:
    """Empty non-dict Mappings and non-list Sequences keep concrete empty containers."""
    expr = parse_one("SELECT 1")

    _, mapping_proxy_params = replace_null_parameters_with_literals(expr, MappingProxyType({}))
    _, user_dict_params = replace_null_parameters_with_literals(expr, UserDict())
    _, user_list_params = replace_null_parameters_with_literals(expr, UserList())
    _, range_params = replace_null_parameters_with_literals(expr, range(0))
    _, none_params = replace_null_parameters_with_literals(expr, None)

    assert mapping_proxy_params == {}
    assert user_dict_params == {}
    assert user_list_params == []
    assert range_params == []
    assert none_params is None
