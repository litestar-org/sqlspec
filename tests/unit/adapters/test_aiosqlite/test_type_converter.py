"""Unit tests for the aiosqlite-local SQLite type converter copy."""

import datetime as dt
import json
from decimal import Decimal
from typing import Any
from unittest.mock import MagicMock, patch
from uuid import UUID

import pytest

from sqlspec.adapters.aiosqlite.type_converter import json_adapter, json_converter
from sqlspec.adapters.sqlite.type_converter import json_adapter as sqlite_json_adapter
from sqlspec.utils.serializers import to_json


def test_import_is_from_aiosqlite_not_sqlite() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import register_type_handlers

    assert callable(register_type_handlers)


def test_aiosqlite_module_is_independent_of_sqlite_module() -> None:
    import sqlspec.adapters.aiosqlite.type_converter as aio_mod
    import sqlspec.adapters.sqlite.type_converter as sql_mod

    assert aio_mod is not sql_mod


def test_json_adapter_dict_default_serializer() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import json_adapter

    data = {"key": "value", "count": 42}
    result = json_adapter(data)

    assert isinstance(result, str)
    assert json.loads(result) == data


def test_json_adapter_list_default_serializer() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import json_adapter

    data = [1, 2, 3, "four"]
    result = json_adapter(data)

    assert isinstance(result, str)
    assert json.loads(result) == data


def test_json_adapter_custom_serializer() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import json_adapter

    called_with = []

    def custom_serializer(value: object) -> str:
        called_with.append(value)
        return json.dumps(value)

    data = {"x": 1}
    result = json_adapter(data, serializer=custom_serializer)

    assert result == json.dumps(data)
    assert called_with == [data]


def test_json_converter_default_deserializer() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import json_converter

    data = {"key": "value"}
    result = json_converter(json.dumps(data).encode("utf-8"))

    assert result == data


def test_register_type_handlers_calls_sqlite3_apis() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import register_type_handlers

    with patch("sqlite3.register_adapter") as mock_adapter, patch("sqlite3.register_converter") as mock_converter:
        register_type_handlers()

    assert mock_adapter.call_count == 2
    mock_converter.assert_called_once()


def test_register_type_handlers_with_custom_serializers() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import register_type_handlers

    def custom_serializer(value: object) -> str:
        return json.dumps(value)

    def custom_deserializer(value: str) -> object:
        return json.loads(value)

    with patch("sqlite3.register_adapter"), patch("sqlite3.register_converter"):
        register_type_handlers(json_serializer=custom_serializer, json_deserializer=custom_deserializer)


def test_unregister_type_handlers_is_noop() -> None:
    from sqlspec.adapters.aiosqlite.type_converter import unregister_type_handlers

    unregister_type_handlers()


@pytest.mark.anyio
async def test_aiosqlite_config_does_not_register_type_handlers_by_default() -> None:
    import sqlspec.adapters.aiosqlite.config as config_mod

    with patch.object(config_mod, "register_type_handlers") as mock_register:
        config = config_mod.AiosqliteConfig(connection_config={"database": ":memory:"})
        pool = await config._create_pool()  # pyright: ignore[reportPrivateUsage]
        await pool.close()

    mock_register.assert_not_called()


def test_aiosqlite_config_uses_aiosqlite_type_converter() -> None:
    import sqlspec.adapters.aiosqlite.config as config_mod
    import sqlspec.adapters.sqlite.type_converter as sqlite_type_converter

    aio_mock = MagicMock()
    sqlite_mock = MagicMock()

    with (
        patch.object(config_mod, "register_type_handlers", aio_mock),
        patch.object(sqlite_type_converter, "register_type_handlers", sqlite_mock),
    ):
        config = config_mod.AiosqliteConfig(driver_features={"enable_custom_adapters": True})
        config._register_type_adapters()  # pyright: ignore[reportPrivateUsage]

    aio_mock.assert_called_once()
    sqlite_mock.assert_not_called()


def test_aiosqlite_json_converter_fast_path_and_custom_deserializer() -> None:
    """aiosqlite json_converter supports default bytes decoding and custom str deserializers."""
    from sqlspec.adapters.aiosqlite.type_converter import json_converter
    from sqlspec.utils.serializers._json import from_json

    seen: list[object] = []

    def custom_deserializer(value: str) -> object:
        seen.append(type(value))
        return json.loads(value)

    raw = b'{"k": 1}'
    assert json_converter(raw) == {"k": 1}
    assert json_converter(raw, deserializer=from_json) == {"k": 1}
    assert json_converter(raw, deserializer=custom_deserializer) == {"k": 1}
    assert seen == [str]


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param({1: "a"}, {"1": "a"}, id="int-key"),
        pytest.param({True: 1, None: 2}, {"true": 1, "null": 2}, id="bool-and-none-keys"),
        pytest.param({False: 0, None: "x"}, {"false": 0, "null": "x"}, id="false-and-none-keys"),
        pytest.param({1.5: "f"}, {"1.5": "f"}, id="float-key"),
        pytest.param({"outer": {1: "a", 2: {3: "b"}}}, {"outer": {"1": "a", "2": {"3": "b"}}}, id="nested-int-keys"),
        pytest.param([{1: "a"}, {2.5: "b"}], [{"1": "a"}, {"2.5": "b"}], id="list-of-non-string-key-dicts"),
    ],
)
def test_json_adapter_non_string_keys_fallback(payload: Any, expected: Any) -> None:
    """Default aiosqlite json_adapter handles non-string dict keys via to_json fallback."""
    result = json_adapter(payload)

    assert isinstance(result, str)
    assert result == to_json(payload)
    assert json.loads(result) == expected
    assert json_converter(result.encode("utf-8")) == expected


@pytest.mark.parametrize(
    ("payload", "expected"),
    [
        pytest.param(
            {
                "amount": Decimal("12.5"),
                "id": UUID("12345678-1234-5678-1234-567812345678"),
                "at": dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC),
            },
            {"amount": 12.5, "id": "12345678-1234-5678-1234-567812345678", "at": "2026-01-15T10:30:00Z"},
            id="string-keys-custom-types",
        ),
        pytest.param({1: Decimal("12.5")}, {"1": 12.5}, id="int-key-decimal"),
        pytest.param(
            {True: UUID("12345678-1234-5678-1234-567812345678")},
            {"true": "12345678-1234-5678-1234-567812345678"},
            id="bool-key-uuid",
        ),
        pytest.param(
            {None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC)},
            {"null": "2026-01-15T10:30:00Z"},
            id="none-key-datetime",
        ),
        pytest.param(
            {
                1.5: Decimal("3.25"),
                2: UUID("12345678-1234-5678-1234-567812345678"),
                None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC),
            },
            {"1.5": 3.25, "2": "12345678-1234-5678-1234-567812345678", "null": "2026-01-15T10:30:00Z"},
            id="mixed-non-string-keys-custom-types",
        ),
        pytest.param(
            {"nested": {1: Decimal("9.75"), None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC)}},
            {"nested": {"1": 9.75, "null": "2026-01-15T10:30:00Z"}},
            id="nested-non-string-keys-custom-types",
        ),
    ],
)
def test_json_adapter_default_type_encoders_with_non_string_keys(payload: Any, expected: Any) -> None:
    """Default aiosqlite json_adapter preserves DEFAULT_TYPE_ENCODERS on fast and fallback paths."""
    result = json_adapter(payload)

    assert isinstance(result, str)
    assert result == to_json(payload)
    assert json.loads(result) == expected
    assert json_converter(result.encode("utf-8")) == expected


@pytest.mark.parametrize(
    ("payload", "expected", "expected_literal"),
    [
        pytest.param({"drink": "cafe\u0301"}, {"drink": "cafe\u0301"}, "cafe\u0301", id="fast-path-combining-accent"),
        pytest.param(
            {"greeting": "日本語", "icon": "🚀"},
            {"greeting": "日本語", "icon": "🚀"},
            "日本語",
            id="fast-path-japanese-and-emoji",
        ),
        pytest.param({1: "cafe\u0301"}, {"1": "cafe\u0301"}, "cafe\u0301", id="fallback-int-key-combining-accent"),
        pytest.param(
            {True: "日本語", None: "🚀"},
            {"true": "日本語", "null": "🚀"},
            "🚀",
            id="fallback-bool-none-keys-japanese-and-emoji",
        ),
        pytest.param(
            {"nested": {1: "cafe\u0301 日本語 🚀"}},
            {"nested": {"1": "cafe\u0301 日本語 🚀"}},
            "cafe\u0301 日本語 🚀",
            id="fallback-nested-int-key-utf8",
        ),
    ],
)
def test_json_adapter_preserves_utf8_without_ascii_escaping(payload: Any, expected: Any, expected_literal: str) -> None:
    """Default aiosqlite json_adapter keeps non-ASCII UTF-8 unescaped on both serialization paths."""
    result = json_adapter(payload)

    assert isinstance(result, str)
    assert expected_literal in result
    assert "\\u" not in result
    assert result == to_json(payload)
    assert json.loads(result) == expected
    assert json_converter(result.encode("utf-8")) == expected


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"key": "value"}, id="string-key-dict"),
        pytest.param({1: "a"}, id="int-key-dict"),
        pytest.param([1, "cafe\u0301"], id="list-payload"),
    ],
)
def test_json_adapter_custom_serializer_authoritative(payload: Any) -> None:
    """Explicit custom serializer is invoked directly and its output is returned verbatim."""
    seen: list[Any] = []

    def custom_serializer(value: Any) -> str:
        seen.append(value)
        return f"custom:{len(value)}"

    result = json_adapter(payload, serializer=custom_serializer)

    assert result == f"custom:{len(payload)}"
    assert seen == [payload]


def test_json_adapter_custom_serializer_propagates_error() -> None:
    """Explicit custom serializer errors propagate without falling back."""

    def strict_serializer(_value: Any) -> str:
        msg = "custom serializer rejected payload"
        raise TypeError(msg)

    with pytest.raises(TypeError, match="custom serializer rejected payload"):
        json_adapter({1: "a"}, serializer=strict_serializer)


@pytest.mark.parametrize(
    "payload",
    [
        pytest.param({"key": "value", "drink": "cafe\u0301"}, id="string-key-utf8"),
        pytest.param({1: "a"}, id="int-key"),
        pytest.param({True: 1, None: 2}, id="bool-and-none-keys"),
        pytest.param({1.5: "f"}, id="float-key"),
        pytest.param({"nested": {1: "日本語", 2: "🚀"}}, id="nested-int-key-utf8"),
        pytest.param(
            {
                1: Decimal("12.5"),
                2: UUID("12345678-1234-5678-1234-567812345678"),
                None: dt.datetime(2026, 1, 15, 10, 30, 0, tzinfo=dt.UTC),
            },
            id="non-string-keys-default-type-encoders",
        ),
    ],
)
def test_json_adapter_matches_sqlite_parity(payload: Any) -> None:
    """aiosqlite json_adapter produces identical JSON output to sqlite json_adapter."""
    assert json_adapter(payload) == sqlite_json_adapter(payload)
