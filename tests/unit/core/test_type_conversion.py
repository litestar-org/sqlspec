"""Tests for centralized scalar conversion helpers."""

import uuid
from collections.abc import Callable
from datetime import UTC, date, datetime, time, timedelta, timezone
from decimal import Decimal
from uuid import UUID

import pytest

import sqlspec.utils.serializers._json as json_serialization
from sqlspec.core import (
    convert_decimal,
    convert_iso_date,
    convert_iso_datetime,
    convert_iso_time,
    convert_json,
    convert_uuid,
    format_datetime_rfc3339,
    parse_datetime_rfc3339,
)
from sqlspec.core.type_converter import build_nested_decimal_normalizer, build_uuid_coercions
from sqlspec.typing import UUID_UTILS_INSTALLED


def test_convert_uuid() -> None:
    """Test UUID conversion function."""
    uuid_str = "123e4567-e89b-12d3-a456-426614174000"
    result = convert_uuid(uuid_str)
    assert isinstance(result, UUID)
    assert str(result) == uuid_str


def test_convert_iso_datetime() -> None:
    """Test ISO datetime conversion."""
    dt_str = "2023-12-25T10:30:00Z"
    result = convert_iso_datetime(dt_str)
    assert isinstance(result, datetime)


def test_convert_iso_datetime_with_space() -> None:
    """Test ISO datetime with space separator."""
    dt_str = "2023-12-25 10:30:00"
    result = convert_iso_datetime(dt_str)
    assert isinstance(result, datetime)


def test_convert_iso_date() -> None:
    """Test ISO date conversion."""
    date_str = "2023-12-25"
    result = convert_iso_date(date_str)
    assert isinstance(result, date)


def test_convert_iso_time() -> None:
    """Test ISO time conversion."""
    time_str = "10:30:00"
    result = convert_iso_time(time_str)
    assert isinstance(result, time)


def test_convert_json() -> None:
    """Test JSON conversion."""
    json_str = '{"key": "value"}'
    result = convert_json(json_str)
    assert isinstance(result, dict)
    assert result["key"] == "value"


def test_convert_json_avoids_serializer_dispatch(monkeypatch: pytest.MonkeyPatch) -> None:
    """JSON coercion should not bounce through serializer selection."""

    def fail_get_default_serializer() -> None:
        raise AssertionError("convert_json should not call serializer selection")

    monkeypatch.setattr(json_serialization, "get_default_serializer", fail_get_default_serializer)

    result = convert_json('{"key": "value"}')

    assert result == {"key": "value"}


def test_convert_decimal() -> None:
    """Test decimal conversion."""
    decimal_str = "123.456"
    result = convert_decimal(decimal_str)
    assert isinstance(result, Decimal)
    assert result == Decimal("123.456")


def test_format_datetime_rfc3339() -> None:
    """Test RFC 3339 datetime formatting."""
    dt = datetime(2023, 12, 25, 10, 30, 0, tzinfo=UTC)
    formatted = format_datetime_rfc3339(dt)
    assert formatted == "2023-12-25T10:30:00+00:00"


def test_format_datetime_rfc3339_naive() -> None:
    """Test RFC 3339 formatting with naive datetime."""
    dt = datetime(2023, 12, 25, 10, 30, 0)
    formatted = format_datetime_rfc3339(dt)
    assert "+00:00" in formatted or "Z" in formatted


def test_parse_datetime_rfc3339() -> None:
    """Test RFC 3339 datetime parsing."""
    dt_str = "2023-12-25T10:30:00+00:00"
    parsed = parse_datetime_rfc3339(dt_str)
    assert isinstance(parsed, datetime)
    assert parsed.year == 2023


def test_parse_datetime_rfc3339_z_suffix() -> None:
    """Test RFC 3339 parsing with Z suffix."""
    dt_str = "2023-12-25T10:30:00Z"
    parsed = parse_datetime_rfc3339(dt_str)
    assert isinstance(parsed, datetime)
    assert parsed.year == 2023


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        ("2023-12-25T10:30:00Z", datetime(2023, 12, 25, 10, 30, tzinfo=UTC)),
        (
            "2023-12-25T10:30:00.123456+05:30",
            datetime(2023, 12, 25, 10, 30, 0, 123456, tzinfo=timezone(timedelta(hours=5, minutes=30))),
        ),
        ("2023-12-25T10:30:00-04:00", datetime(2023, 12, 25, 10, 30, tzinfo=timezone(timedelta(hours=-4)))),
    ],
)
def test_parse_datetime_rfc3339_preserves_timezone_and_precision(value: str, expected: datetime) -> None:
    """RFC3339 parsing preserves the represented instant, offset, and microseconds."""
    parsed = parse_datetime_rfc3339(value)

    assert parsed == expected
    assert parsed.utcoffset() == expected.utcoffset()
    assert parsed.microsecond == expected.microsecond


def test_datetime_round_trip() -> None:
    """Test datetime formatting and parsing round trip."""
    original = datetime(2023, 12, 25, 10, 30, 0, tzinfo=UTC)
    formatted = format_datetime_rfc3339(original)
    parsed = parse_datetime_rfc3339(formatted)

    assert abs((original - parsed).total_seconds()) < 1


def test_invalid_uuid() -> None:
    """Test invalid UUID handling."""
    invalid_uuid = "not-a-valid-uuid"
    with pytest.raises(ValueError):
        convert_uuid(invalid_uuid)


def test_invalid_datetime() -> None:
    """Test invalid datetime handling."""
    invalid_dt = "not-a-valid-datetime"
    with pytest.raises(ValueError):
        convert_iso_datetime(invalid_dt)


def test_invalid_json() -> None:
    """Test invalid JSON handling."""
    invalid_json = "not valid json"
    with pytest.raises((ValueError, Exception)):
        convert_json(invalid_json)


@pytest.mark.parametrize("parser", [convert_iso_datetime, parse_datetime_rfc3339])
@pytest.mark.parametrize("value", ["2024-01-15Z", "20240115Z", "2024-W03-1Z"])
def test_date_only_string_with_z_is_midnight_utc(parser: Callable[[str], datetime], value: str) -> None:
    """Date-only ISO strings with a Z designator parse to midnight UTC."""
    assert parser(value) == datetime(2024, 1, 15, tzinfo=UTC)


def test_convert_json_supports_bytes() -> None:
    """convert_json decodes both UTF-8 bytes and strings without intermediate decode."""
    assert convert_json(b'{"id": 1, "name": "Alice"}') == {"id": 1, "name": "Alice"}
    assert convert_json('{"id": 2}') == {"id": 2}


def test_nested_decimal_normalizer_preserves_identity_when_unchanged() -> None:
    """Unchanged nested payloads should keep their existing container identities."""
    normalizer = build_nested_decimal_normalizer(mode="float")
    payload = {"items": [1, {"value": "x"}], "meta": ("a", None)}

    normalized = normalizer(payload)

    assert normalized is payload
    assert normalized["items"] is payload["items"]
    assert normalized["items"][1] is payload["items"][1]
    assert normalized["meta"] is payload["meta"]


def test_nested_decimal_normalizer_copies_only_changed_branch() -> None:
    """Nested normalization should allocate only along branches containing Decimal values."""
    normalizer = build_nested_decimal_normalizer(mode="float")
    payload = {"changed": [1, {"value": Decimal("1.5")}], "unchanged": ("a", {"flag": True})}

    normalized = normalizer(payload)

    assert normalized == {"changed": [1, {"value": 1.5}], "unchanged": ("a", {"flag": True})}
    assert normalized is not payload
    assert normalized["changed"] is not payload["changed"]
    assert normalized["changed"][1] is not payload["changed"][1]
    assert normalized["unchanged"] is payload["unchanged"]


def test_nested_decimal_normalizer_supports_sequence_subclasses() -> None:
    """Sequence subclasses should still resolve through the dispatcher cache."""

    class DecimalList(list):
        pass

    normalizer = build_nested_decimal_normalizer(mode="float")
    payload = {"items": DecimalList([Decimal("1.5"), "x"])}

    normalized = normalizer(payload)

    assert normalized == {"items": [1.5, "x"]}


@pytest.mark.skipif(not UUID_UTILS_INSTALLED, reason="uuid_utils not installed")
def test_build_uuid_coercions_default_returns_str() -> None:
    """Default mode converts uuid_utils.UUID to str."""
    import uuid_utils

    coercions = build_uuid_coercions()
    assert uuid_utils.UUID in coercions

    u = uuid_utils.uuid7()
    result = coercions[type(u)](u)
    assert isinstance(result, str)
    assert result == str(u)


@pytest.mark.skipif(not UUID_UTILS_INSTALLED, reason="uuid_utils not installed")
def test_build_uuid_coercions_native_returns_stdlib_uuid() -> None:
    """Native mode converts uuid_utils.UUID to uuid.UUID via .bytes."""
    import uuid_utils

    coercions = build_uuid_coercions(native=True)
    assert uuid_utils.UUID in coercions

    u = uuid_utils.uuid7()
    result = coercions[type(u)](u)
    assert type(result) is uuid.UUID
    assert str(result) == str(u)


def test_build_uuid_coercions_includes_stdlib_uuid_when_not_native() -> None:
    """Standard library uuid.UUID should be included in coercions when native=False."""
    coercions = build_uuid_coercions(native=False)
    assert uuid.UUID in coercions
    assert coercions[uuid.UUID] is str


def test_build_uuid_coercions_excludes_stdlib_uuid_when_native() -> None:
    """Standard library uuid.UUID should NOT be included in coercions when native=True."""
    assert uuid.UUID not in build_uuid_coercions(native=True)


@pytest.mark.skipif(not UUID_UTILS_INSTALLED, reason="uuid_utils not installed")
def test_build_uuid_coercions_includes_uuid_utils_when_installed() -> None:
    """uuid_utils.UUID should be included in coercions when installed."""
    import uuid_utils

    coercions_default = build_uuid_coercions(native=False)
    assert uuid_utils.UUID in coercions_default

    coercions_native = build_uuid_coercions(native=True)
    assert uuid_utils.UUID in coercions_native


@pytest.mark.skipif(not UUID_UTILS_INSTALLED, reason="uuid_utils not installed")
def test_build_uuid_coercions_preserves_uuid_value() -> None:
    """Round-trip through native coercion preserves the UUID value."""
    import uuid_utils

    coercions = build_uuid_coercions(native=True)
    u = uuid_utils.uuid7()
    stdlib_uuid = coercions[type(u)](u)
    assert stdlib_uuid.bytes == u.bytes
    assert stdlib_uuid.int == u.int
