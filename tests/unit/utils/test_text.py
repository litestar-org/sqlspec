"""Tests for sqlspec.utils.text module.

Tests text processing utilities including email validation, slugification,
camelCase conversion, and snake_case conversion.
"""

import re

import pytest

from sqlspec.exceptions import AmbiguousIdentifierError
from sqlspec.utils import text as text_utils
from sqlspec.utils.text import (
    camelize,
    normalize_identifier,
    resolve_catalog_identifier,
    sanitize_single_line,
    slugify,
    snake_case,
    split_qualified_identifier,
)


def test_slugify_basic() -> None:
    """Test basic slugify functionality."""
    assert slugify("Hello World") == "hello-world"
    assert slugify("Test String") == "test-string"
    assert slugify("Multiple   Spaces") == "multiple-spaces"


def test_slugify_special_characters() -> None:
    """Test slugify with special characters."""
    assert slugify("Hello, World!") == "hello-world"
    assert slugify("Test@#$%") == "test"
    assert slugify("Special---Characters") == "special-characters"


def test_slugify_unicode() -> None:
    """Test slugify with unicode characters."""
    assert slugify("Héllo Wörld", allow_unicode=False) == "hello-world"
    assert slugify("Héllo Wörld", allow_unicode=True) == "héllo-wörld"


def test_slugify_custom_separator() -> None:
    """Test slugify with custom separator."""
    assert slugify("Hello World", separator="_") == "hello_world"
    assert slugify("Test String", separator=".") == "test.string"
    assert slugify("Multiple   Spaces", separator="") == "multiplespaces"


def test_slugify_edge_cases() -> None:
    """Test slugify with edge cases."""
    assert slugify("") == ""
    assert slugify("---") == ""
    assert slugify("   ") == ""
    assert slugify("test---string") == "test-string"

    assert slugify("!@#$%^&*()") == ""
    assert slugify("Version 2.0.1") == "version-2-0-1"

    assert slugify("  spaced text  ") == "spaced-text"

    assert slugify("word!!!word") == "word-word"

    assert slugify("Åccénted Tëxt", allow_unicode=False) == "accented-text"
    assert slugify("Unicode 世界 Text", allow_unicode=False) == "unicode-text"


def test_camelize_basic() -> None:
    """Test basic camelize functionality."""
    assert camelize("hello_world") == "helloWorld"
    assert camelize("test_string") == "testString"
    assert camelize("single") == "single"


def test_camelize_edge_cases() -> None:
    """Test camelize with edge cases."""
    assert camelize("") == ""
    assert camelize("_") == ""
    assert camelize("multiple_underscore_words") == "multipleUnderscoreWords"


def test_camelize_caching() -> None:
    """Test that camelize uses LRU cache."""

    camelize.cache_clear()

    result1 = camelize("test_string")
    assert result1 == "testString"

    result2 = camelize("test_string")
    assert result2 == "testString"

    cache_info = camelize.cache_info()
    assert cache_info.hits >= 1


def test_snake_case_basic() -> None:
    """Test basic snake_case functionality."""
    assert snake_case("HelloWorld") == "hello_world"
    assert snake_case("testString") == "test_string"
    assert snake_case("single") == "single"


def test_snake_case_camel_and_pascal() -> None:
    """Test snake_case with CamelCase and PascalCase."""
    assert snake_case("CamelCaseString") == "camel_case_string"
    assert snake_case("PascalCaseExample") == "pascal_case_example"
    assert snake_case("mixedCaseString") == "mixed_case_string"


def test_snake_case_acronyms() -> None:
    """Test snake_case correctly handles acronyms."""
    assert snake_case("HTTPRequest") == "http_request"
    assert snake_case("XMLParser") == "xml_parser"
    assert snake_case("URLPath") == "url_path"
    assert snake_case("HTTPSConnection") == "https_connection"


def test_snake_case_with_numbers() -> None:
    """Test snake_case with numbers."""
    assert snake_case("Python3IsGreat") == "python3_is_great"
    assert snake_case("Version2Update") == "version2_update"
    assert snake_case("Test123String") == "test123_string"


def test_snake_case_separators() -> None:
    """Test snake_case with different separators."""
    assert snake_case("hello-world") == "hello_world"
    assert snake_case("hello world") == "hello_world"
    assert snake_case("hello.world") == "hello_world"
    assert snake_case("hello@world") == "hello_world"


def test_snake_case_edge_cases() -> None:
    """Test snake_case with edge cases."""
    assert snake_case("") == ""
    assert snake_case("_") == ""
    assert snake_case("__") == ""
    assert snake_case("test__string") == "test_string"
    assert snake_case("_test_") == "test"

    assert snake_case("!!!") == ""
    assert snake_case("...") == ""
    assert snake_case("___") == ""
    assert snake_case("---") == ""

    assert snake_case("X") == "x"
    assert snake_case("1") == "1"
    assert snake_case("_") == ""

    assert snake_case("   ") == ""


def test_snake_case_unicode_handling() -> None:
    """Test snake_case with Unicode characters."""
    assert snake_case("helloMörld") == "hello_mörld"
    assert snake_case("café") == "café"
    assert snake_case("naïveApproach") == "naïve_approach"


def test_snake_case_numbers_and_special_handling() -> None:
    """Test snake_case with numbers and special character combinations."""

    assert snake_case("version2Point0") == "version2_point0"
    assert snake_case("catch22Exception") == "catch22_exception"

    assert snake_case("file_name-v2.txt") == "file_name_v2_txt"
    assert snake_case("my@email.com") == "my_email_com"


def test_snake_case_caching() -> None:
    """Test that snake_case uses LRU cache."""

    snake_case.cache_clear()

    result1 = snake_case("TestString")
    assert result1 == "test_string"

    result2 = snake_case("TestString")
    assert result2 == "test_string"

    cache_info = snake_case.cache_info()
    assert cache_info.hits >= 1


def test_text_utilities_integration() -> None:
    """Test integration of text utilities."""

    original = "Hello World Test"
    snake_cased = snake_case(original)
    assert snake_cased == "hello_world_test"

    camelized = camelize(snake_cased)
    assert camelized == "helloWorldTest"

    slugified = slugify(original)
    assert slugified == "hello-world-test"


@pytest.mark.parametrize(
    ("dialect", "identifier", "expected"),
    [
        ("postgres", "MyApp", "myapp"),
        ("postgresql", "MyApp", "myapp"),
        ("cockroachdb", "MyApp", "myapp"),
        ("oracle", "myapp", "MYAPP"),
        ("oracle", "MYAPP", "MYAPP"),
        ("oracle", "MixedCase", "MixedCase"),
        ("db2", "orders", "ORDERS"),
        ("db2", "Orders", "Orders"),
        ("db2", "ORDERS", "ORDERS"),
        ("sqlite", "MixedCase", "MixedCase"),
    ],
)
def test_normalize_identifier_applies_dialect_case_rules(dialect: str, identifier: str, expected: str) -> None:
    assert normalize_identifier(identifier, dialect) == expected


@pytest.mark.parametrize(
    ("dialect", "identifier", "expected"),
    [
        ("postgres", '"MixedCase"', "MixedCase"),
        ("oracle", '"MixedCase"', "MixedCase"),
        ("db2", '"orders"', "orders"),
        ("mysql", "`MixedCase`", "MixedCase"),
    ],
)
def test_normalize_identifier_preserves_explicitly_quoted_identifiers(
    dialect: str, identifier: str, expected: str
) -> None:
    assert normalize_identifier(identifier, dialect) == expected


@pytest.mark.parametrize(
    ("identifier", "expected"),
    [
        ("schema.table", ("schema", "table")),
        ('"schema.with.dot"."table.with.dot"', ("schema.with.dot", "table.with.dot")),
        ('"schema""quote"."table""quote"', ('schema"quote', 'table"quote')),
        ("[schema.with.dot].[table]]name]", ("schema.with.dot", "table]name")),
        ("`project.dataset.table`", ("project.dataset.table",)),
        ("dataset.`table.with.dot`", ("dataset", "table.with.dot")),
        ('ord"ers', ('ord"ers',)),
        ("app.ord`ers", ("app", "ord`ers")),
    ],
)
def test_split_qualified_identifier_respects_quoted_dots(identifier: str, expected: tuple[str, ...]) -> None:
    assert split_qualified_identifier(identifier) == expected


@pytest.mark.parametrize(
    "input_string,expected_snake,expected_camel",
    [
        ("simple", "simple", "simple"),
        ("SimpleTest", "simple_test", "simpleTest"),
        ("HTTPSConnection", "https_connection", "httpsConnection"),
        ("XMLHttpRequest", "xml_http_request", "xmlHttpRequest"),
        ("test_string", "test_string", "testString"),
        ("", "", ""),
        ("A", "a", "a"),
        ("AB", "ab", "ab"),
        ("ABC", "abc", "abc"),
    ],
    ids=[
        "simple_word",
        "pascal_case",
        "https_acronym",
        "xml_acronym",
        "already_snake",
        "empty_string",
        "single_char",
        "two_chars",
        "three_chars",
    ],
)
def test_text_transformations_parametrized(input_string: str, expected_snake: str, expected_camel: str) -> None:
    """Test various text transformations with parametrized inputs."""
    assert snake_case(input_string) == expected_snake

    snake_version = snake_case(input_string) if "_" not in input_string else input_string
    assert camelize(snake_version) == expected_camel


def test_text_functions_boundary_conditions() -> None:
    """Test text functions with boundary conditions."""

    long_string = "a" * 1000
    assert len(slugify(long_string)) == len(long_string)
    assert len(snake_case("A" * 1000)) == 1000

    assert slugify("A") == "a"
    assert snake_case("A") == "a"
    assert camelize("a") == "a"

    assert slugify("123") == "123"
    assert snake_case("123") == "123"


def test_performance_text_utilities() -> None:
    """Test performance characteristics of text utilities."""

    test_strings = ["TestString", "AnotherTest", "HTTPSConnection"] * 10

    for test_string in test_strings:
        snake_result = snake_case(test_string)
        camel_result = camelize(snake_result)

        assert isinstance(snake_result, str)
        assert isinstance(camel_result, str)

    snake_cache_info = snake_case.cache_info()
    camel_cache_info = camelize.cache_info()

    assert snake_cache_info.hits > 0
    assert camel_cache_info.hits > 0


@pytest.mark.parametrize(
    ("requested", "candidates", "expected"),
    [
        ("ORDERS", ["orders", "ORDERS"], "ORDERS"),
        ("ORDERS", ["orders"], "orders"),
        ("ORDERS", ["customers"], None),
        ("ORDERS", [], None),
    ],
    ids=["exact-wins", "unique-case-insensitive", "no-match", "empty-catalog"],
)
def test_resolve_catalog_identifier(requested: str, candidates: list[str], expected: str | None) -> None:
    assert resolve_catalog_identifier(requested, candidates) == expected


def test_resolve_catalog_identifier_rejects_ambiguous_case_insensitive_matches() -> None:
    with pytest.raises(AmbiguousIdentifierError, match="Orders"):
        resolve_catalog_identifier("ORDERS", ["orders", "Orders", "orders"])


_SAFE_TOKEN = re.compile(r"[A-Za-z0-9._-]+")


def test_sanitize_single_line_keeps_trimmed_first_line() -> None:
    assert sanitize_single_line("  abc-1 \r\nInjected: yes", max_length=32, pattern=_SAFE_TOKEN) == "abc-1"


def test_sanitize_single_line_truncates_before_matching() -> None:
    assert sanitize_single_line("abcdefgh", max_length=4, pattern=_SAFE_TOKEN) == "abcd"


def test_sanitize_single_line_rejects_values_outside_pattern() -> None:
    assert sanitize_single_line("abc def", max_length=32, pattern=_SAFE_TOKEN) == ""
    assert sanitize_single_line("\nabc", max_length=32, pattern=_SAFE_TOKEN) == ""


@pytest.mark.parametrize(
    "sample",
    [
        "",
        "_",
        "___",
        "a",
        "A",
        "foo",
        "fooBar",
        "fooBar_",
        "__hello__",
        "a---",
        "FooBar",
        "camelCase",
        "userID",
        "HTTPResponse",
        "getHTTPResponseCode",
        "user2FAEnabled",
        "foo-bar.baz@qux quux",
        "foo!@#Bar",
        "FOO!Bar",
        "FOO!bar",
        "  --foo__bar--  ",
        "XML2JSONParser",
        "v2Beta1API",
        "already_snake",
        "already_snake_case",
        "123ABCdef",
        "12345",
        "foo\tbar\nbaz\x1cqux",
        "O'Brien",
        "can'tStopWon'tStop",
        ".-@ ",
        "!@#$%^&*()",
    ],
)
def test_snake_case_dual_mode_parity(sample: str) -> None:
    """Native ASCII scanner (vec[u8]/StringWriter and bytearray fallback) matches the regex pipeline."""
    native = text_utils._snake_case_ascii_native(sample)  # pyright: ignore[reportPrivateUsage]
    regex = text_utils._snake_case_ascii_regex(sample)  # pyright: ignore[reportPrivateUsage]
    fallback = text_utils._snake_case_ascii_bytearray(sample)  # pyright: ignore[reportPrivateUsage]
    assert native == regex
    assert fallback == native
    snake_case.cache_clear()
    assert snake_case(sample) == native


def test_text_pure_python_fallback_without_librt() -> None:
    """utils/text.py imports and converts ASCII strings cleanly when librt is absent."""
    import subprocess
    import sys
    from importlib.machinery import EXTENSION_SUFFIXES

    if (text_utils.__file__ or "").endswith(tuple(EXTENSION_SUFFIXES)):
        pytest.skip("Fallback import path only applies to interpreted modules")

    script = (
        "import sys; "
        "sys.modules['librt'] = None; "
        "sys.modules['librt.strings'] = None; "
        "sys.modules['librt.vecs'] = None; "
        "from sqlspec.utils import text as text_mod; "
        "assert text_mod._HAS_LIBRT_TEXT is False; "
        "assert text_mod._snake_case_ascii_native('getHTTPResponseCode') == 'get_http_response_code'; "
        "assert text_mod._snake_case_ascii_native('___') == ''"
    )
    subprocess.run([sys.executable, "-c", script], check=True)


@pytest.mark.parametrize(
    ("sample", "expected"),
    [("helloMörld", "hello_mörld"), ("caféBar", "cafébar"), ("naïveApproach_", "naïve_approach")],
)
def test_snake_case_non_ascii_parity(sample: str, expected: str) -> None:
    """Non-ASCII inputs route through the Unicode regex path cleanly."""
    snake_case.cache_clear()
    assert snake_case(sample) == expected
