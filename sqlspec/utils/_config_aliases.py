"""Lightweight shared helpers for connection alias and option normalization."""

import re
from typing import Any, Final

from sqlspec.exceptions import ImproperConfigurationError

__all__ = (
    "DEFAULT_FALSE_VALUES",
    "DEFAULT_TRUE_VALUES",
    "ODBC_KEY_PATTERN",
    "ODBC_PUNCTUATION",
    "ODBC_SPECIAL_CHARS",
    "format_odbc_value",
    "parse_bool_option",
    "pop_alias",
)

DEFAULT_TRUE_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes", "on"})
DEFAULT_FALSE_VALUES: Final[frozenset[str]] = frozenset({"0", "false", "no", "off"})
ODBC_KEY_PATTERN: Final[re.Pattern[str]] = re.compile(r"\A[A-Za-z][A-Za-z0-9_]*\Z")
ODBC_SPECIAL_CHARS: Final[frozenset[str]] = frozenset({";", "{", "}", "="})
ODBC_PUNCTUATION: Final[str] = "[]{}(),;?*=!@"
_MIN_BRACED_LEN: Final[int] = 2


def pop_alias(
    config: "dict[str, Any]",
    aliases: "tuple[str, ...]",
    *,
    option_name: "str | None" = None,
    strict: bool = False,
    error_prefix: str = "Conflicting connection aliases",
) -> Any:
    """Pop every alias key from ``config`` and return the first non-``None`` value.

    Falsy values such as ``0``, ``False``, and ``""`` are preserved and never skipped.
    Every listed key is removed even when a prior alias already supplied a value.

    Args:
        config: Mutable connection configuration dictionary.
        aliases: Ordered tuple of alias keys in precedence order.
        option_name: Logical option name included in conflict errors when ``strict`` is ``True``.
        strict: Raise ``ValueError`` when two aliases carry differing non-``None`` values.
        error_prefix: Prefix for the ``ValueError`` message when ``strict`` is ``True``.

    Returns:
        The first non-``None`` value found across ``aliases``, or ``None`` when all are unset.

    Raises:
        ValueError: When ``strict`` is ``True`` and two aliases carry different non-``None`` values.
    """
    found_key: str | None = None
    found_value: Any = None
    has_value = False
    for alias in aliases:
        value = config.pop(alias, None)
        if value is None:
            continue
        if not has_value:
            found_key = alias
            found_value = value
            has_value = True
        elif strict and value != found_value:
            label = option_name or found_key
            msg = f"{error_prefix} for {label}: {found_key} and {alias}."
            raise ValueError(msg)
    return found_value


def parse_bool_option(
    key: str,
    value: str,
    *,
    error_message: "str | None" = None,
    true_values: "frozenset[str]" = DEFAULT_TRUE_VALUES,
    false_values: "frozenset[str]" = DEFAULT_FALSE_VALUES,
) -> bool:
    """Parse a boolean connection or DSN query string value.

    Args:
        key: Parameter name used in the default error message.
        value: Raw text value.
        error_message: Optional custom message raised on unrecognized text.
        true_values: Lowercase tokens accepted as ``True``.
        false_values: Lowercase tokens accepted as ``False``.

    Returns:
        The parsed boolean value.

    Raises:
        ImproperConfigurationError: When ``value`` is not a recognized boolean token.
    """
    lowered = value.strip().lower()
    if lowered in true_values:
        return True
    if lowered in false_values:
        return False
    msg = error_message if error_message is not None else f"Connection parameter {key!r} must be a boolean"
    raise ImproperConfigurationError(msg)


def format_odbc_value(
    key: str,
    value: Any,
    *,
    key_label: str = "ODBC connection parameter",
    bool_true: str = "yes",
    bool_false: str = "no",
    extra_special: str = "",
    preserve_braced_driver: bool = False,
) -> str:
    """Validate an ODBC/CLI keyword and format its value using MS-ODBCSTR brace escaping.

    Args:
        key: ODBC/CLI keyword name.
        value: Raw parameter value.
        key_label: Human-readable label for validation errors.
        bool_true: String emitted for ``True``.
        bool_false: String emitted for ``False``.
        extra_special: Additional delimiter characters that trigger brace escaping.
        preserve_braced_driver: Keep already brace-wrapped ``Driver`` values untouched.

    Returns:
        Escaped value text suitable for ``KEY=value;`` concatenation.

    Raises:
        ImproperConfigurationError: When the key is invalid or the value contains control characters.
    """
    if "\x00" in key or "\r" in key or "\n" in key or ODBC_KEY_PATTERN.fullmatch(key) is None:
        msg = f"Invalid {key_label} key: {key!r}."
        raise ImproperConfigurationError(msg)
    text = (bool_true if value else bool_false) if isinstance(value, bool) else str(value)
    if "\x00" in text or "\r" in text or "\n" in text:
        msg = f"{key_label} {key!r} contains disallowed control characters."
        raise ImproperConfigurationError(msg)
    if not text:
        return ""
    if (
        preserve_braced_driver
        and key.lower() == "driver"
        and len(text) >= _MIN_BRACED_LEN
        and text[0] == "{"
        and text[-1] == "}"
        and "}" not in text[1:-1].replace("}}", "")
    ):
        return text
    if text != text.strip() or any(ch in ODBC_SPECIAL_CHARS or ch in extra_special for ch in text):
        return "{" + text.replace("}", "}}") + "}"
    return text
