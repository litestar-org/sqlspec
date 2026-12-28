"""Tests for sqlspec.utils.uuids module.

Tests UUID and Nano ID generation utilities including optional acceleration
via uuid-utils and fastnanoid packages.
"""

import subprocess
import sys
import uuid as stdlib_uuid
import warnings
from collections.abc import Callable
from uuid import UUID

import pytest

import sqlspec.utils.uuids as uuids_module
from sqlspec import typing as public_typing
from sqlspec.utils.uuids import (
    NAMESPACE_DNS,
    NAMESPACE_OID,
    NAMESPACE_URL,
    NAMESPACE_X500,
    NANOID_INSTALLED,
    UUID_UTILS_INSTALLED,
    nanoid,
    uuid3,
    uuid4,
    uuid5,
    uuid6,
    uuid7,
    uuid_from_bytes,
    uuid_from_int,
    uuid_from_string,
)


def test_uuids_flags_are_single_sourced_from_facade() -> None:
    """Verify uuids re-exports lazy OptionalDependencyFlag instances from the typing facade rather than bools."""
    assert UUID_UTILS_INSTALLED is public_typing.UUID_UTILS_INSTALLED
    assert NANOID_INSTALLED is public_typing.NANOID_INSTALLED
    assert not isinstance(UUID_UTILS_INSTALLED, bool)
    assert not isinstance(NANOID_INSTALLED, bool)


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(lambda: uuid3("test-name"), id="uuid3"),
        pytest.param(uuid4, id="uuid4"),
        pytest.param(lambda: uuid5("test-name"), id="uuid5"),
        pytest.param(uuid6, id="uuid6"),
        pytest.param(uuid7, id="uuid7"),
    ],
)
def test_uuid_generators_return_valid_uuid_like(factory: Callable[[], UUID]) -> None:
    """Verify every UUID generator returns a valid UUID-like object."""
    assert _is_uuid_like(factory())


def test_uuid_construction_helpers_return_stdlib_uuid() -> None:
    """Central constructors preserve the public and driver-compatible UUID type."""
    expected = UUID("12345678-1234-5678-1234-567812345678")

    assert uuid_from_string(str(expected)) == expected
    assert uuid_from_bytes(expected.bytes) == expected
    assert uuid_from_int(expected.int) == expected
    assert type(uuid_from_string(str(expected))) is UUID
    assert type(uuid_from_bytes(expected.bytes)) is UUID
    assert type(uuid_from_int(expected.int)) is UUID


@pytest.mark.parametrize(
    "formatter",
    [
        pytest.param(str, id="canonical"),
        pytest.param(lambda u: u.hex, id="hex"),
        pytest.param(lambda u: f"{{{u}}}", id="braced"),
        pytest.param(lambda u: f"urn:uuid:{u}", id="urn"),
    ],
)
def test_uuid_from_string_formats(formatter: Callable[[UUID], str]) -> None:
    """Verify uuid_from_string parses standard string formats into stdlib UUID instances."""
    expected = UUID("12345678-1234-5678-1234-567812345678")
    result = uuid_from_string(formatter(expected))
    assert result == expected
    assert type(result) is UUID


def test_uuid_from_string_uses_stdlib_directly_without_importing_uuid_utils() -> None:
    """String parsing rejects invalid input and constructs stdlib UUID without importing uuid_utils."""
    with pytest.raises(ValueError):
        uuid_from_string("not-a-uuid")

    script = """
import sys
from uuid import UUID
from sqlspec.utils.uuids import uuid_from_string

parsed = uuid_from_string("12345678-1234-5678-1234-567812345678")
assert type(parsed) is UUID
assert "uuid_utils" not in sys.modules
assert "fastnanoid" not in sys.modules
"""
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_accelerated_uuid_helpers_return_stdlib_uuid_instances() -> None:
    """The public return annotation is truthful when uuid-utils accelerates generation."""
    results = (uuid3("test-name"), uuid4(), uuid5("test-name"), uuid6(), uuid7())
    assert all(type(result) is UUID for result in results)


def test_nanoid_returns_valid_string() -> None:
    """Test nanoid returns a valid string."""
    result = nanoid()
    assert isinstance(result, str)
    assert len(result) > 0


@pytest.mark.parametrize("fn", [uuid3, uuid5], ids=["uuid3", "uuid5"])
def test_name_based_uuid_deterministic(fn: Callable[..., UUID]) -> None:
    """Verify name-based UUID generators produce identical output for the same input."""
    name = "deterministic-test"
    assert str(fn(name)) == str(fn(name))


@pytest.mark.parametrize("fn", [uuid3, uuid5], ids=["uuid3", "uuid5"])
def test_name_based_uuid_default_namespace(fn: Callable[..., UUID]) -> None:
    """Verify name-based UUID generators default to NAMESPACE_DNS."""
    name = "test-namespace"
    assert str(fn(name)) == str(fn(name, namespace=NAMESPACE_DNS))


@pytest.mark.parametrize("fn", [uuid3, uuid5], ids=["uuid3", "uuid5"])
def test_name_based_uuid_custom_namespace(fn: Callable[..., UUID]) -> None:
    """Verify name-based UUID generators differentiate output by namespace."""
    name = "test-custom"
    assert str(fn(name, namespace=NAMESPACE_DNS)) != str(fn(name, namespace=NAMESPACE_URL))


@pytest.mark.parametrize("fn", [uuid3, uuid5], ids=["uuid3", "uuid5"])
def test_name_based_uuid_different_names(fn: Callable[..., UUID]) -> None:
    """Verify name-based UUID generators produce different UUIDs for different names."""
    assert str(fn("name-one")) != str(fn("name-two"))


def test_uuid4_uniqueness() -> None:
    """Test uuid4 produces different UUIDs on different calls."""
    results = [str(uuid4()) for _ in range(100)]
    assert len(set(results)) == len(results)


def test_nanoid_uniqueness() -> None:
    """Test nanoid produces different IDs on different calls."""
    results = [nanoid() for _ in range(100)]
    assert len(set(results)) == len(results)


@pytest.mark.parametrize(
    ("factory", "expected_version"),
    [
        pytest.param(lambda: uuid3("test-version"), 3, id="uuid3"),
        pytest.param(uuid4, 4, id="uuid4"),
        pytest.param(lambda: uuid5("test-version"), 5, id="uuid5"),
    ],
)
def test_uuid_standard_versions(factory: Callable[[], UUID], expected_version: int) -> None:
    """Verify standard UUID helpers emit their expected RFC 4122 version numbers."""
    assert factory().version == expected_version


@pytest.mark.parametrize(
    ("fn_name", "expected_version"), [pytest.param("uuid6", 6, id="uuid6"), pytest.param("uuid7", 7, id="uuid7")]
)
def test_time_ordered_uuid_version(fn_name: str, expected_version: int) -> None:
    """Verify uuid6 and uuid7 emit versions 6 and 7 when time-ordered generation is available."""
    if not UUID_UTILS_INSTALLED and not hasattr(stdlib_uuid, fn_name):
        pytest.skip(f"Time-ordered UUID v{expected_version} generation not available")

    assert getattr(uuids_module, fn_name)().version == expected_version


def test_namespace_constants_exported_and_standard() -> None:
    """Test all namespace constants are UUID-like and match standard RFC 4122 values."""
    assert _is_uuid_like(NAMESPACE_DNS)
    assert _is_uuid_like(NAMESPACE_URL)
    assert _is_uuid_like(NAMESPACE_OID)
    assert _is_uuid_like(NAMESPACE_X500)
    assert str(NAMESPACE_DNS) == "6ba7b810-9dad-11d1-80b4-00c04fd430c8"
    assert str(NAMESPACE_URL) == "6ba7b811-9dad-11d1-80b4-00c04fd430c8"
    assert str(NAMESPACE_OID) == "6ba7b812-9dad-11d1-80b4-00c04fd430c8"
    assert str(NAMESPACE_X500) == "6ba7b814-9dad-11d1-80b4-00c04fd430c8"


@pytest.mark.parametrize(
    "flag", [pytest.param(UUID_UTILS_INSTALLED, id="uuid-utils"), pytest.param(NANOID_INSTALLED, id="fastnanoid")]
)
def test_optional_dependency_flags_bool_coercible(flag: object) -> None:
    """Verify optional dependency flags are non-None and coerce to bool."""
    assert flag is not None
    assert isinstance(bool(flag), bool)


def test_uuid_utils_module_cache_is_lazy_until_first_use() -> None:
    """uuid_utils is not imported on module import and caches lazily on first generation call."""
    script = """
import sys
import sqlspec.utils.uuids as _uuids

assert "uuid_utils" not in sys.modules
assert "fastnanoid" not in sys.modules
assert _uuids._uuid_utils_mod is _uuids._UNSET
assert _uuids._fastnanoid_mod is _uuids._UNSET

_ = _uuids.uuid4()
module = _uuids._uuid_utils_mod
assert bool(_uuids.UUID_UTILS_INSTALLED) == (module is not None)
assert module is None or hasattr(module, "uuid4")
assert "fastnanoid" not in sys.modules
"""
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_fastnanoid_module_cache_is_lazy_until_first_use() -> None:
    """fastnanoid is not imported on module import and caches lazily on first nanoid call."""
    script = """
import sys
import sqlspec.utils.uuids as _uuids

assert "uuid_utils" not in sys.modules
assert "fastnanoid" not in sys.modules
assert _uuids._fastnanoid_mod is _uuids._UNSET

_ = _uuids.nanoid()
module = _uuids._fastnanoid_mod
assert bool(_uuids.NANOID_INSTALLED) == (module is not None)
assert module is None or callable(getattr(module, "generate", None))
assert "uuid_utils" not in sys.modules
"""
    completed = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_uuid4_reads_cached_uuid_utils_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """uuid4() reads the import-time uuid_utils module cache."""
    expected = UUID("12345678-1234-4234-9234-123456789abc")

    class FakeUuidUtils:
        @staticmethod
        def uuid4() -> UUID:
            return expected

    monkeypatch.setattr(uuids_module, "_uuid_utils_mod", FakeUuidUtils())

    assert uuids_module.uuid4() == expected


def test_nanoid_reads_cached_fastnanoid_module(monkeypatch: pytest.MonkeyPatch) -> None:
    """nanoid() reads the import-time fastnanoid module cache."""

    class FakeFastNanoid:
        @staticmethod
        def generate() -> str:
            return "cached-nanoid"

    monkeypatch.setattr(uuids_module, "_fastnanoid_mod", FakeFastNanoid())

    assert uuids_module.nanoid() == "cached-nanoid"


@pytest.mark.parametrize("fn", [uuid3, uuid5], ids=["uuid3", "uuid5"])
def test_name_based_uuid_with_all_namespaces(fn: Callable[..., UUID]) -> None:
    """Verify name-based UUID generators produce distinct values for all standard namespaces."""
    namespaces = [NAMESPACE_DNS, NAMESPACE_URL, NAMESPACE_OID, NAMESPACE_X500]
    results = [str(fn("namespace-test", namespace=ns)) for ns in namespaces]
    assert len(set(results)) == len(namespaces)


@pytest.mark.parametrize(
    ("fn", "expected_version"), [pytest.param(uuid3, 3, id="uuid3"), pytest.param(uuid5, 5, id="uuid5")]
)
def test_name_based_uuid_with_custom_uuid_namespace(fn: Callable[..., UUID], expected_version: int) -> None:
    """Verify name-based UUID generators accept a custom stdlib UUID namespace."""
    custom_namespace = UUID("12345678-1234-1234-1234-123456789abc")
    result = fn("custom-namespace-test", namespace=custom_namespace)
    assert _is_uuid_like(result)
    assert result.version == expected_version


@pytest.mark.parametrize(
    ("fn", "expected_version"), [pytest.param(uuid3, 3, id="uuid3"), pytest.param(uuid5, 5, id="uuid5")]
)
@pytest.mark.parametrize("name", [pytest.param("", id="empty"), pytest.param("test-unicode-name", id="unicode")])
def test_name_based_uuid_empty_and_unicode_names(fn: Callable[..., UUID], expected_version: int, name: str) -> None:
    """Verify name-based UUID generators accept empty and unicode names."""
    result = fn(name)
    assert _is_uuid_like(result)
    assert result.version == expected_version


@pytest.mark.skipif(not NANOID_INSTALLED, reason="fastnanoid not installed")
def test_nanoid_format_with_fastnanoid() -> None:
    """Test nanoid returns a 21-character URL-safe string when fastnanoid is installed."""
    result = nanoid()
    valid_chars = set("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-")
    assert len(result) == 21
    assert all(c in valid_chars for c in result)


@pytest.mark.skipif(bool(UUID_UTILS_INSTALLED), reason="Test requires uuid-utils NOT installed")
@pytest.mark.parametrize("fn_name", ["uuid6", "uuid7"])
def test_time_ordered_uuid_warning_without_uuid_utils(fn_name: str) -> None:
    """Test uuid6 and uuid7 emit a UserWarning when uuid-utils and native support are missing."""
    if hasattr(stdlib_uuid, fn_name):
        pytest.skip(f"Python 3.14+ has native {fn_name} support")

    fn = getattr(uuids_module, fn_name)
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        fn()

        assert len(warning_list) == 1
        warning = warning_list[0]
        assert warning.category is UserWarning
        assert "uuid-utils not installed" in str(warning.message)
        assert "pip install sqlspec[uuid]" in str(warning.message)


@pytest.mark.skipif(bool(NANOID_INSTALLED), reason="Test requires fastnanoid NOT installed")
def test_nanoid_warning_without_fastnanoid() -> None:
    """Test nanoid emits warning when fastnanoid is not installed."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        nanoid()

        assert len(warning_list) == 1
        warning = warning_list[0]
        assert warning.category is UserWarning
        assert "fastnanoid not installed" in str(warning.message)
        assert "pip install sqlspec[nanoid]" in str(warning.message)


@pytest.mark.skipif(bool(UUID_UTILS_INSTALLED), reason="Test requires uuid-utils NOT installed")
@pytest.mark.parametrize("fn_name", ["uuid6", "uuid7"])
def test_time_ordered_uuid_warning_each_call(fn_name: str) -> None:
    """Test uuid6 and uuid7 emit a warning per call when uuid-utils and native support are missing."""
    if hasattr(stdlib_uuid, fn_name):
        pytest.skip(f"Python 3.14+ has native {fn_name} support")

    fn = getattr(uuids_module, fn_name)
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        fn()
        fn()
        fn()

        assert len(warning_list) == 3


@pytest.mark.skipif(bool(NANOID_INSTALLED), reason="Test requires fastnanoid NOT installed")
def test_nanoid_warning_each_call() -> None:
    """Test nanoid emits warning per call when fastnanoid is not installed."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        nanoid()
        nanoid()
        nanoid()

        assert len(warning_list) == 3


@pytest.mark.skipif(bool(UUID_UTILS_INSTALLED), reason="Test requires uuid-utils NOT installed")
@pytest.mark.parametrize("fn", [uuid6, uuid7], ids=["uuid6", "uuid7"])
def test_time_ordered_uuid_fallback_returns_uuid4(fn: Callable[[], UUID]) -> None:
    """Test uuid6 and uuid7 fall back to uuid4 when uuid-utils is not installed."""
    assert fn().version == 4


@pytest.mark.skipif(bool(NANOID_INSTALLED), reason="Test requires fastnanoid NOT installed")
def test_nanoid_fallback_returns_32_char_hex() -> None:
    """Test nanoid fallback returns 32-character UUID hex string."""
    result = nanoid()
    assert len(result) == 32
    assert all(c in "0123456789abcdef" for c in result)


@pytest.mark.parametrize("fn_name", ["uuid6", "uuid7"])
def test_time_ordered_uuid_no_warning_with_time_ordered_generation(fn_name: str) -> None:
    """Test uuid6 and uuid7 emit no warning when time-ordered generation is available."""
    if not UUID_UTILS_INSTALLED and not hasattr(stdlib_uuid, fn_name):
        pytest.skip(f"Time-ordered {fn_name} generation not available")

    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        getattr(uuids_module, fn_name)()

        uuid_warnings = [w for w in warning_list if "uuid-utils" in str(w.message)]
        assert len(uuid_warnings) == 0


@pytest.mark.skipif(not NANOID_INSTALLED, reason="fastnanoid not installed")
def test_nanoid_no_warning_with_fastnanoid() -> None:
    """Test nanoid does not emit warning when fastnanoid is installed."""
    with warnings.catch_warnings(record=True) as warning_list:
        warnings.simplefilter("always")
        nanoid()

        nanoid_warnings = [w for w in warning_list if "fastnanoid" in str(w.message)]
        assert len(nanoid_warnings) == 0


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(lambda: uuid3("test"), id="uuid3"),
        pytest.param(lambda: uuid5("test"), id="uuid5"),
        pytest.param(uuid4, id="uuid4"),
        pytest.param(uuid6, id="uuid6"),
        pytest.param(uuid7, id="uuid7"),
    ],
)
def test_uuid_representations(factory: Callable[[], UUID]) -> None:
    """Verify every UUID generator exposes valid string, hex, and 16-byte representations."""
    result = factory()
    str_result = str(result)
    hex_result = result.hex
    assert len(str_result) == 36
    assert str_result.count("-") == 4
    assert len(hex_result) == 32
    assert all(c in "0123456789abcdef" for c in hex_result)
    assert len(result.bytes) == 16


@pytest.mark.parametrize(
    "factory",
    [
        pytest.param(uuid4, id="uuid4"),
        pytest.param(lambda: uuid3("test-roundtrip"), id="uuid3"),
        pytest.param(lambda: uuid5("test-roundtrip"), id="uuid5"),
    ],
)
def test_uuid_roundtrip_through_string(factory: Callable[[], UUID]) -> None:
    """Verify generated UUIDs round-trip cleanly through their string representation."""
    original = factory()
    assert str(original) == str(UUID(str(original)))


@pytest.mark.parametrize(
    ("fn", "expected"),
    [
        pytest.param(uuid3, "6fa459ea-ee8a-3ca4-894e-db77e160355e", id="uuid3"),
        pytest.param(uuid5, "886313e1-3b8a-5372-9b90-0c9aee199e5d", id="uuid5"),
    ],
)
def test_name_based_uuid_produces_known_uuid(fn: Callable[..., UUID], expected: str) -> None:
    """Validate uuid3 and uuid5 match RFC 4122 reference digests regardless of acceleration."""
    assert str(fn("python.org", namespace=NAMESPACE_DNS)) == expected


@pytest.mark.parametrize("use_accelerated", [True, False], ids=["uuid-utils-available", "stdlib-fallback"])
def test_uuid_backend_availability_paths(monkeypatch: pytest.MonkeyPatch, use_accelerated: bool) -> None:
    """UUID helpers route through uuid_utils.compat when available and fall back to stdlib."""
    compat_calls: list[str] = []
    sample_uuid = UUID("12345678-1234-4234-8234-123456789abc")

    class _FakeCompat:
        @staticmethod
        def uuid3(ns: UUID, name: str) -> UUID:
            compat_calls.append(f"uuid3:{name}")
            return sample_uuid

        @staticmethod
        def uuid4() -> UUID:
            compat_calls.append("uuid4")
            return sample_uuid

        @staticmethod
        def uuid5(ns: UUID, name: str) -> UUID:
            compat_calls.append(f"uuid5:{name}")
            return sample_uuid

        @staticmethod
        def uuid6() -> UUID:
            compat_calls.append("uuid6")
            return sample_uuid

        @staticmethod
        def uuid7() -> UUID:
            compat_calls.append("uuid7")
            return sample_uuid

    monkeypatch.setattr(uuids_module, "UUID_UTILS_INSTALLED", use_accelerated)
    monkeypatch.setattr(uuids_module, "_uuid_utils_mod", _FakeCompat() if use_accelerated else None)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        parsed = uuids_module.uuid_from_string(str(sample_uuid))
        v3 = uuids_module.uuid3("item")
        v4 = uuids_module.uuid4()
        v5 = uuids_module.uuid5("item")
        v6 = uuids_module.uuid6()
        v7 = uuids_module.uuid7()

    assert all(type(value) is UUID for value in (parsed, v3, v4, v5, v6, v7))
    assert parsed == sample_uuid
    if use_accelerated:
        assert compat_calls == ["uuid3:item", "uuid4", "uuid5:item", "uuid6", "uuid7"]
        assert caught == []
    else:
        assert compat_calls == []
        assert v3.version == 3
        assert v4.version == 4
        assert v5.version == 5
        if not hasattr(stdlib_uuid, "uuid6"):
            assert any("uuid-utils not installed" in str(w.message) for w in caught)


@pytest.mark.parametrize(
    ("use_accelerated", "expected_len"),
    [(True, 21), (False, 32)],
    ids=["fastnanoid-available", "stdlib-uuid4-hex-fallback"],
)
def test_nanoid_backend_availability_paths(
    monkeypatch: pytest.MonkeyPatch, use_accelerated: bool, expected_len: int
) -> None:
    """nanoid() routes through fastnanoid when available and warns on stdlib fallback."""

    class _FakeFastNanoid:
        @staticmethod
        def generate() -> str:
            return "A" * 21

    monkeypatch.setattr(uuids_module, "NANOID_INSTALLED", use_accelerated)
    monkeypatch.setattr(uuids_module, "_fastnanoid_mod", _FakeFastNanoid() if use_accelerated else None)

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        result = uuids_module.nanoid()

    assert len(result) == expected_len
    if use_accelerated:
        assert result == "A" * 21
        assert caught == []
    else:
        assert any("fastnanoid not installed" in str(w.message) for w in caught)


def _is_uuid_like(obj: object) -> bool:
    """Check if object has UUID-like interface."""
    return (
        hasattr(obj, "version")
        and hasattr(obj, "hex")
        and hasattr(obj, "bytes")
        and hasattr(obj, "int")
        and len(str(obj)) == 36
        and str(obj).count("-") == 4
    )
