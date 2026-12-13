"""Unit tests for SQLite custom type handlers."""

import json
from unittest.mock import patch


def test_json_adapter_dict_default_serializer() -> None:
    """Test JSON adapter with dict using default json.dumps."""
    from sqlspec.adapters.sqlite.type_converter import json_adapter

    data = {"key": "value", "count": 42}
    result = json_adapter(data)

    assert isinstance(result, str)
    assert json.loads(result) == data


def test_json_adapter_list_default_serializer() -> None:
    """Test JSON adapter with list using default json.dumps."""
    from sqlspec.adapters.sqlite.type_converter import json_adapter

    data = [1, 2, 3, "four"]
    result = json_adapter(data)

    assert isinstance(result, str)
    assert json.loads(result) == data


def test_register_type_handlers_default() -> None:
    """Test register_type_handlers registers adapters and converters."""
    from sqlspec.adapters.sqlite.type_converter import register_type_handlers

    with patch("sqlite3.register_adapter") as mock_adapter, patch("sqlite3.register_converter") as mock_converter:
        register_type_handlers()

        assert mock_adapter.call_count == 2
        mock_converter.assert_called_once()


def test_unregister_type_handlers_is_noop() -> None:
    """Test unregister_type_handlers executes without error."""
    from sqlspec.adapters.sqlite.type_converter import unregister_type_handlers

    unregister_type_handlers()


def test_sqlite_config_does_not_register_type_handlers_by_default() -> None:
    import sqlspec.adapters.sqlite.config as config_mod

    register_mock = patch.object(config_mod, "register_type_handlers")
    with register_mock as mock_register:
        config = config_mod.SqliteConfig(connection_config={"database": ":memory:"})
        config._create_pool()  # pyright: ignore[reportPrivateUsage]

    mock_register.assert_not_called()


def test_julian_conversions_match_hoisted_epoch() -> None:
    """Verify datetime_to_julian and julian_to_datetime use hoisted epoch."""
    from datetime import UTC, datetime

    from sqlspec.adapters.sqlite.core import _UNIX_EPOCH, datetime_to_julian, julian_to_datetime

    now = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)
    julian = datetime_to_julian(now)
    assert julian is not None
    recovered = julian_to_datetime(julian)
    assert recovered is not None
    assert recovered == now
    assert datetime_to_julian(_UNIX_EPOCH) == 2440587.5


def test_json_converter_bytes_fast_path_and_custom_deserializer() -> None:
    """Default json_converter passes raw bytes directly while custom deserializers receive str."""
    from sqlspec.adapters.sqlite.type_converter import json_converter
    from sqlspec.utils.serializers._json import from_json

    seen: list[object] = []

    def custom_deserializer(value: str) -> object:
        seen.append(type(value))
        return json.loads(value)

    raw = b'{"k": "v"}'
    assert json_converter(raw) == {"k": "v"}
    assert json_converter(raw, deserializer=from_json) == {"k": "v"}
    assert json_converter(raw, deserializer=custom_deserializer) == {"k": "v"}
    assert seen == [str]
