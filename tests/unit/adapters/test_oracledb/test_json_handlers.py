"""Unit tests for Oracle native JSON type handlers."""

import inspect
from functools import partial
from unittest.mock import Mock

import oracledb
import pytest

from sqlspec.adapters.oracledb._json_handlers import (
    chain_input_handler,
    chain_output_handler,
    json_converter_in_blob,
    json_converter_in_clob,
    json_converter_out_blob,
    json_converter_out_clob,
    json_input_type_handler,
    json_output_type_handler,
    register_json_handlers,
)
from sqlspec.adapters.oracledb.data_dictionary import resolve_oracle_connection_major


def _mock_cursor_with_major(major: int | None) -> Mock:
    """Build a cursor mock whose connection carries the given Oracle major version."""
    cursor = Mock()
    connection = Mock()
    connection._sqlspec_oracle_major = major
    cursor.connection = connection
    return cursor


def _mock_metadata(type_code: object, type_name: str = "", *, is_json: bool = False, is_oson: bool = False) -> Mock:
    """Build a column-metadata mock matching python-oracledb's FetchInfo."""
    metadata = Mock()
    metadata.type_code = type_code
    metadata.type_name = type_name
    metadata.is_json = is_json
    metadata.is_oson = is_oson
    return metadata


def test_json_converter_in_clob_serialises_dict() -> None:
    """CLOB inconverter should serialise dict to a JSON string."""
    payload = {"foo": "bar", "n": 42}
    result = json_converter_in_clob(payload)

    assert isinstance(result, str)
    assert "foo" in result
    assert "bar" in result


def test_json_converter_in_clob_serialises_list() -> None:
    """CLOB inconverter should serialise list to a JSON string."""
    payload = [{"a": 1}, {"b": 2}]
    result = json_converter_in_clob(payload)

    assert isinstance(result, str)
    assert "a" in result and "b" in result


def test_json_converter_in_blob_serialises_dict_to_bytes() -> None:
    """BLOB inconverter should serialise dict to UTF-8 bytes."""
    payload = {"foo": "bar"}
    result = json_converter_in_blob(payload)

    assert isinstance(result, bytes)
    assert b"foo" in result and b"bar" in result


def test_json_converter_out_clob_parses_string() -> None:
    """CLOB outconverter should parse JSON string back to dict."""
    raw = '{"foo": "bar"}'
    result = json_converter_out_clob(raw)

    assert result == {"foo": "bar"}


def test_json_converter_out_blob_parses_bytes() -> None:
    """BLOB outconverter should parse JSON bytes back to dict."""
    raw = b'{"foo": "bar"}'
    result = json_converter_out_blob(raw)

    assert result == {"foo": "bar"}


def test_json_converter_out_clob_handles_none() -> None:
    """CLOB outconverter should pass None through."""
    assert json_converter_out_clob(None) is None


def test_json_converter_out_blob_handles_none() -> None:
    """BLOB outconverter should pass None through."""
    assert json_converter_out_blob(None) is None


def test_input_handler_returns_none_for_non_json_value() -> None:
    """Input handler should not claim ints, strings, or bytes."""
    cursor = _mock_cursor_with_major(21)

    assert json_input_type_handler(cursor, 42, 1) is None
    assert json_input_type_handler(cursor, "plain string", 1) is None
    assert json_input_type_handler(cursor, b"raw bytes", 1) is None
    assert json_input_type_handler(cursor, None, 1) is None


def test_input_handler_routes_dict_to_db_type_json_on_21c_plus() -> None:
    """Dict bound on Oracle 21c+ should use DB_TYPE_JSON."""
    import oracledb

    cursor = _mock_cursor_with_major(21)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"foo": "bar"}, 5)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_JSON, arraysize=5)


def test_resolve_oracle_connection_major_falls_back_to_connection_version() -> None:
    """Pool wrappers without the cached attribute still expose the server version."""
    connection = Mock(spec=["version"])
    connection.version = "18.0.0.0.0"

    assert resolve_oracle_connection_major(connection) == 18


def test_input_handler_routes_dict_to_db_type_blob_on_19c() -> None:
    """Dict bound on Oracle 19c-20c should use DB_TYPE_BLOB with textual-JSON inconverter."""
    import oracledb

    cursor = _mock_cursor_with_major(19)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"foo": "bar"}, 3)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_BLOB, arraysize=3, inconverter=json_converter_in_blob)


def test_input_handler_routes_dict_to_db_type_blob_on_12c() -> None:
    """Dict bound on Oracle 12c uses DB_TYPE_BLOB: textual JSON in an IS JSON BLOB is valid from 12.1.0.2."""
    import oracledb

    cursor = _mock_cursor_with_major(12)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"foo": "bar"}, 2)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_BLOB, arraysize=2, inconverter=json_converter_in_blob)


def test_input_handler_routes_dict_to_db_type_clob_on_11g() -> None:
    """Dict bound on Oracle 11g (<12c) uses DB_TYPE_CLOB with json_converter_in_clob."""
    import oracledb

    cursor = _mock_cursor_with_major(11)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"foo": "bar"}, 4)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_CLOB, arraysize=4, inconverter=json_converter_in_clob)


def test_input_handler_respects_compatible_major_on_21c() -> None:
    """Oracle 21c with COMPATIBLE=19.0.0 must route JSON to DB_TYPE_BLOB instead of DB_TYPE_JSON."""
    cursor = _mock_cursor_with_major(21)
    cursor.connection._sqlspec_oracle_compatible_major = 19
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"foo": "bar"}, 1)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_BLOB, arraysize=1, inconverter=json_converter_in_blob)


def test_input_handler_defaults_to_db_type_json_when_major_unknown() -> None:
    """When server version is unknown (None), default to DB_TYPE_JSON (21c+ assumption)."""
    cursor = _mock_cursor_with_major(None)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"foo": "bar"}, 1)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_JSON, arraysize=1)


def test_input_handler_routes_list() -> None:
    """list[dict] should be claimed by the JSON handler."""
    cursor = _mock_cursor_with_major(21)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, [{"a": 1}], 1)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_JSON, arraysize=1)


def test_input_handler_claims_empty_list_and_mixed_list() -> None:
    """Empty list [] and mixed numeric/non-numeric list [1, 'two'] must be claimed by JSON handler."""
    cursor = _mock_cursor_with_major(21)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    assert json_input_type_handler(cursor, [], 1) is cursor_var
    assert json_input_type_handler(cursor, [1, "two", {"k": "v"}], 1) is cursor_var
    assert cursor.var.call_count == 2
    cursor.var.assert_called_with(oracledb.DB_TYPE_JSON, arraysize=1)


def test_input_handler_does_not_claim_list_of_floats() -> None:
    """list[float] (vector embedding) MUST NOT be claimed by JSON handler."""
    cursor = _mock_cursor_with_major(21)

    assert json_input_type_handler(cursor, [0.1, 0.2, 0.3], 1) is None


def test_input_handler_does_not_claim_tuple_of_floats() -> None:
    """tuple[float, ...] (vector embedding) MUST NOT be claimed by JSON handler."""
    cursor = _mock_cursor_with_major(21)

    assert json_input_type_handler(cursor, (0.1, 0.2, 0.3), 1) is None


def test_input_handler_claims_tuple_of_dicts() -> None:
    """tuple[dict, ...] should be claimed (it's a JSON-shaped payload)."""
    import oracledb

    cursor = _mock_cursor_with_major(21)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, ({"a": 1}, {"b": 2}), 1)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_JSON, arraysize=1)


def test_output_handler_short_circuits_db_type_json() -> None:
    """Native JSON columns return dict directly via python-oracledb; no conversion needed."""
    import oracledb

    cursor = Mock()
    metadata = _mock_metadata(oracledb.DB_TYPE_JSON, type_name="JSON")

    assert json_output_type_handler(cursor, metadata) is None


def test_output_handler_claims_blob_is_json() -> None:
    """BLOB columns marked as JSON should be parsed via the blob outconverter."""
    import oracledb

    cursor = Mock()
    cursor.arraysize = 100
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)
    metadata = _mock_metadata(oracledb.DB_TYPE_BLOB, type_name="BLOB", is_json=True)

    result = json_output_type_handler(cursor, metadata)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_LONG_RAW, arraysize=100, outconverter=json_converter_out_blob)


def test_output_handler_claims_clob_is_json() -> None:
    """CLOB columns marked as JSON should be parsed via the clob outconverter."""
    import oracledb

    cursor = Mock()
    cursor.arraysize = 50
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)
    metadata = _mock_metadata(oracledb.DB_TYPE_CLOB, type_name="CLOB", is_json=True)

    result = json_output_type_handler(cursor, metadata)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_LONG, arraysize=50, outconverter=json_converter_out_clob)


def test_output_handler_claims_varchar2_is_json() -> None:
    """VARCHAR2 columns marked as JSON should be parsed via the clob outconverter."""
    import oracledb

    cursor = Mock()
    cursor.arraysize = 7
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)
    metadata = _mock_metadata(oracledb.DB_TYPE_VARCHAR, type_name="VARCHAR2", is_json=True)

    result = json_output_type_handler(cursor, metadata)

    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_VARCHAR, arraysize=7, outconverter=json_converter_out_clob)


def test_output_handler_claims_blob_is_oson() -> None:
    """BLOB columns marked as OSON should decode through connection.decode_oson."""
    import oracledb

    cursor = Mock()
    cursor.arraysize = 33
    connection = Mock()
    connection.decode_oson = Mock(return_value={"decoded": True})
    cursor.connection = connection
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)
    metadata = _mock_metadata(oracledb.DB_TYPE_BLOB, type_name="BLOB", is_oson=True)

    result = json_output_type_handler(cursor, metadata)

    assert result is cursor_var
    cursor.var.assert_called_once_with(
        oracledb.DB_TYPE_LONG_RAW, arraysize=33, outconverter=cursor.var.call_args.kwargs["outconverter"]
    )
    outconverter = cursor.var.call_args.kwargs["outconverter"]
    assert len(inspect.signature(outconverter).parameters) == 1
    assert outconverter(b"\x01\x02") == {"decoded": True}
    connection.decode_oson.assert_called_once_with(b"\x01\x02")


def test_output_handler_prefers_oson_when_blob_metadata_is_json_and_oson() -> None:
    """OSON BLOB metadata can also report is_json; decode_oson must win."""
    import oracledb

    cursor = Mock()
    cursor.arraysize = 34
    connection = Mock()
    connection.decode_oson = Mock(return_value={"decoded": "oson"})
    cursor.connection = connection
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)
    metadata = _mock_metadata(oracledb.DB_TYPE_BLOB, type_name="BLOB", is_json=True, is_oson=True)

    result = json_output_type_handler(cursor, metadata)

    assert result is cursor_var
    cursor.var.assert_called_once_with(
        oracledb.DB_TYPE_LONG_RAW, arraysize=34, outconverter=cursor.var.call_args.kwargs["outconverter"]
    )
    outconverter = cursor.var.call_args.kwargs["outconverter"]
    assert outconverter(b"\x01\x02") == {"decoded": "oson"}
    connection.decode_oson.assert_called_once_with(b"\x01\x02")


def test_output_handler_ignores_plain_blob() -> None:
    """BLOB columns without JSON in type_name should not be claimed."""
    import oracledb

    cursor = Mock()
    metadata = _mock_metadata(oracledb.DB_TYPE_BLOB, type_name="BLOB")

    assert json_output_type_handler(cursor, metadata) is None


def test_output_handler_ignores_plain_clob() -> None:
    """CLOB columns without JSON in type_name should not be claimed."""
    import oracledb

    cursor = Mock()
    metadata = _mock_metadata(oracledb.DB_TYPE_CLOB, type_name="CLOB")

    assert json_output_type_handler(cursor, metadata) is None


def test_output_handler_ignores_varchar2() -> None:
    """VARCHAR2 columns without JSON metadata should not be claimed."""
    import oracledb

    cursor = Mock()
    metadata = _mock_metadata(oracledb.DB_TYPE_VARCHAR, type_name="VARCHAR2")

    assert json_output_type_handler(cursor, metadata) is None


def test_output_handler_ignores_non_json_metadata() -> None:
    """Columns without JSON metadata should be ignored."""
    import oracledb

    cursor = Mock()
    metadata = _mock_metadata(oracledb.DB_TYPE_BLOB, type_name="BLOB", is_json=False, is_oson=False)

    assert json_output_type_handler(cursor, metadata) is None


def test_register_json_handlers_no_existing() -> None:
    """register_json_handlers should install both input and output handlers."""
    connection = Mock()
    connection.inputtypehandler = None
    connection.outputtypehandler = None

    register_json_handlers(connection)

    assert connection.inputtypehandler is not None
    assert connection.outputtypehandler is not None


def test_register_json_handlers_chains_existing() -> None:
    """register_json_handlers should wrap any existing handlers, not overwrite them."""
    existing_input = Mock(return_value=None)
    existing_output = Mock(return_value=None)

    connection = Mock()
    connection.inputtypehandler = existing_input
    connection.outputtypehandler = existing_output

    register_json_handlers(connection)

    assert connection.inputtypehandler is not existing_input
    assert connection.outputtypehandler is not existing_output


def test_input_handler_chain_falls_back_for_non_json_value() -> None:
    """The chained input handler should defer to the existing handler for non-dict/list values."""
    fallback = Mock(return_value="from_fallback")
    connection = Mock()
    connection.inputtypehandler = fallback
    connection.outputtypehandler = None

    register_json_handlers(connection)

    cursor = _mock_cursor_with_major(21)
    result = connection.inputtypehandler(cursor, "not-json", 1)

    fallback.assert_called_once_with(cursor, "not-json", 1)
    assert result == "from_fallback"


def test_input_handler_chain_prioritises_json() -> None:
    """The chained input handler should claim dict before falling through."""
    import oracledb

    fallback = Mock()
    connection = Mock()
    connection.inputtypehandler = fallback
    connection.outputtypehandler = None

    register_json_handlers(connection)

    cursor = _mock_cursor_with_major(21)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = connection.inputtypehandler(cursor, {"foo": "bar"}, 1)

    fallback.assert_not_called()
    assert result is cursor_var
    cursor.var.assert_called_once_with(oracledb.DB_TYPE_JSON, arraysize=1)


def test_output_handler_chain_falls_back_for_non_json_column() -> None:
    """The chained output handler should defer to existing for non-JSON columns."""
    import oracledb

    fallback = Mock(return_value="from_fallback")
    connection = Mock()
    connection.inputtypehandler = None
    connection.outputtypehandler = fallback

    register_json_handlers(connection)

    cursor = Mock()
    metadata = _mock_metadata(oracledb.DB_TYPE_VARCHAR, type_name="VARCHAR2")
    result = connection.outputtypehandler(cursor, metadata)

    fallback.assert_called_once_with(cursor, metadata)
    assert result == "from_fallback"


def test_output_handler_chain_prioritises_blob_is_json() -> None:
    """The chained output handler should claim BLOB-IS-JSON before falling through."""
    import oracledb

    fallback = Mock()
    connection = Mock()
    connection.inputtypehandler = None
    connection.outputtypehandler = fallback

    register_json_handlers(connection)

    cursor = Mock()
    cursor.arraysize = 10
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)
    metadata = _mock_metadata(oracledb.DB_TYPE_BLOB, type_name="BLOB", is_json=True)

    result = connection.outputtypehandler(cursor, metadata)

    fallback.assert_not_called()
    assert result is cursor_var


def test_module_exports_required_symbols() -> None:
    """The __all__ for _json_handlers must export the public surface."""
    from sqlspec.adapters.oracledb import _json_handlers  # pyright: ignore[reportPrivateUsage]

    assert "register_json_handlers" in _json_handlers.__all__
    assert "json_input_type_handler" in _json_handlers.__all__
    assert "json_output_type_handler" in _json_handlers.__all__
    assert "json_converter_in_blob" in _json_handlers.__all__
    assert "json_converter_in_clob" in _json_handlers.__all__
    assert "json_converter_out_blob" in _json_handlers.__all__
    assert "json_converter_out_clob" in _json_handlers.__all__
    assert "json_converter_out_oson" in _json_handlers.__all__


def test_roundtrip_clob() -> None:
    """Dict → CLOB inconverter → CLOB outconverter → original dict."""
    payload = {"foo": "bar", "n": 42, "nested": {"x": [1, 2, 3]}}

    serialised = json_converter_in_clob(payload)
    parsed = json_converter_out_clob(serialised)

    assert parsed == payload


def test_roundtrip_blob() -> None:
    """Dict → BLOB inconverter → BLOB outconverter → original dict."""
    payload = {"foo": "bar", "n": 42, "nested": {"x": [1, 2, 3]}}

    serialised = json_converter_in_blob(payload)
    parsed = json_converter_out_blob(serialised)

    assert parsed == payload


def test_roundtrip_clob_list() -> None:
    """list[dict] → CLOB inconverter → CLOB outconverter → original list."""
    payload: list[dict[str, int]] = [{"a": 1}, {"b": 2}, {"c": 3}]

    serialised = json_converter_in_clob(payload)
    parsed = json_converter_out_clob(serialised)

    assert parsed == payload


@pytest.mark.parametrize("major", [12, 19, 21, 23])
def test_input_handler_dispatch_table(major: int) -> None:
    """Across all supported server majors, dict binding succeeds and produces a cursor.var call."""
    cursor = _mock_cursor_with_major(major)
    cursor_var = Mock()
    cursor.var = Mock(return_value=cursor_var)

    result = json_input_type_handler(cursor, {"k": "v"}, 1)

    assert result is cursor_var
    assert cursor.var.call_count == 1


def test_generic_chained_input_handler_fallback() -> None:
    fallback = Mock(return_value="fallback")
    inner = Mock(return_value=None)
    handler = chain_input_handler(inner, fallback)

    assert handler(Mock(), "value", 1) == "fallback"
    inner.assert_called_once()
    fallback.assert_called_once()


def test_generic_chained_output_handler_claim() -> None:
    fallback = Mock()
    inner = Mock(return_value="claimed")
    handler = chain_output_handler(inner, fallback)

    assert handler(Mock(), Mock()) == "claimed"
    fallback.assert_not_called()


def test_chained_handlers_are_signature_introspectable() -> None:
    """python-oracledb selects its calling convention via ``inspect.signature(handler)``.

    A compiled ``__call__`` object raises ``ValueError`` there, forcing the legacy
    6-argument call and breaking every fetch. The chained handlers must therefore be
    ``inspect.signature``-introspectable with the exact parameter counts oracledb keys on
    (2 -> new ``(cursor, metadata)`` output convention; non-2 -> input convention).
    """
    output_handler = chain_output_handler(Mock(return_value=None), None)
    assert len(inspect.signature(output_handler).parameters) == 2

    input_handler = chain_input_handler(Mock(return_value=None), None)
    assert len(inspect.signature(input_handler).parameters) == 3


@pytest.mark.parametrize("direction", ["input", "output"])
def test_handler_registration_preserves_unrelated_partial(direction: str) -> None:
    inner = Mock(return_value="claimed")
    fallback = partial(Mock(return_value="fallback"), inner)
    factory = chain_input_handler if direction == "input" else chain_output_handler
    arguments = (Mock(), "value", 1) if direction == "input" else (Mock(), Mock())

    handler = factory(inner, fallback)

    assert handler(*arguments) == "claimed"
    inner.assert_called_once_with(*arguments)


@pytest.mark.parametrize("direction", ["input", "output"])
def test_handler_registration_is_idempotent(direction: str) -> None:
    inner = Mock(return_value=None)
    fallback = Mock(return_value="fallback")
    factory = chain_input_handler if direction == "input" else chain_output_handler
    arguments = (Mock(), "value", 1) if direction == "input" else (Mock(), Mock())
    handler = factory(inner, factory(inner, fallback))

    assert handler(*arguments) == "fallback"
    inner.assert_called_once_with(*arguments)
    fallback.assert_called_once_with(*arguments)


def test_oracle_11g_uses_clob_instead_of_blob_binding() -> None:
    """Oracle 11g reports uses_blob()=False and routes JSON payloads through DB_TYPE_CLOB."""
    from sqlspec.adapters.oracledb.core import _OracleJsonBindingState

    cursor = _mock_cursor_with_major(11)
    cursor.connection.version = "11.2.0.4"
    cursor.connection._sqlspec_oracle_compatible_major = 11
    state = _OracleJsonBindingState(cursor.connection, None)
    assert state.uses_blob() is False

    json_input_type_handler(cursor, {"a": 1}, 1)
    assert cursor.var.call_args.args[0] is oracledb.DB_TYPE_CLOB
