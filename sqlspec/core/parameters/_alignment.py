"""Parameter alignment and validation helpers."""

from collections.abc import Mapping, Sequence
from typing import Any, Final, cast

import sqlspec.exceptions
from sqlspec.core.parameters._types import _NAMED_STYLES, ParameterProfile, ParameterStyle

__all__ = (
    "EXECUTE_MANY_MIN_ROWS",
    "collect_null_parameter_ordinals",
    "looks_like_execute_many",
    "normalize_parameter_key",
    "validate_parameter_alignment",
)

EXECUTE_MANY_MIN_ROWS: Final[int] = 2


def normalize_parameter_key(key: Any) -> "tuple[str, int | str]":
    """Normalize a parameter key into an ``(kind, value)`` tuple.

    Args:
        key: Key supplied by the caller (index, name, or adapter-specific token).

    Returns:
        Tuple identifying the key type and canonical value for alignment checks.
    """
    if isinstance(key, bool):
        return ("named", str(key))
    if isinstance(key, str):
        stripped_numeric = key.removeprefix("$")
        if stripped_numeric.isascii() and stripped_numeric.isdigit():
            parsed_index = int(stripped_numeric)
            if parsed_index > 0:
                return ("index", parsed_index - 1)
        return ("named", key)
    if isinstance(key, int):
        if key > 0:
            return ("index", key - 1)
        return ("index", key)
    return ("named", str(key))


def looks_like_execute_many(parameters: Any) -> bool:
    """Return ``True`` when the payload resembles an ``execute_many`` structure.

    Args:
        parameters: Potential parameter payload to inspect.

    Returns:
        ``True`` if the payload appears to be a sequence of parameter sets.
    """
    if not _is_sequence_like(parameters) or len(parameters) < EXECUTE_MANY_MIN_ROWS:
        return False
    for entry in parameters:
        entry_type = type(entry)
        if entry_type is list or entry_type is tuple or entry_type is dict:
            continue
        if not (_is_sequence_like(entry) or isinstance(entry, Mapping)):
            return False
    return True


def collect_null_parameter_ordinals(parameters: Any, profile: "ParameterProfile") -> "set[int]":
    """Identify placeholder ordinals whose provided values are ``None``.

    Args:
        parameters: Parameter payload supplied by the caller.
        profile: Metadata describing detected placeholders.

    Returns:
        Set of ordinal indices corresponding to ``None`` values.
    """
    if parameters is None:
        return set()

    null_positions: set[int] = set()
    param_type = type(parameters)

    if param_type is list or param_type is tuple:
        for index, value in enumerate(parameters):
            if value is None:
                null_positions.add(index)
        return null_positions

    if param_type is dict or isinstance(parameters, Mapping):
        name_lookup: dict[str, list[int]] = {}
        for parameter in profile.parameters:
            if parameter.name:
                name_lookup.setdefault(parameter.name, []).append(parameter.ordinal)
                stripped_name = parameter.name.lstrip("@")
                if stripped_name != parameter.name:
                    name_lookup.setdefault(stripped_name, []).append(parameter.ordinal)
                at_name = f"@{stripped_name}"
                if at_name != parameter.name:
                    name_lookup.setdefault(at_name, []).append(parameter.ordinal)
            if parameter.placeholder_text and parameter.placeholder_text != parameter.name:
                name_lookup.setdefault(parameter.placeholder_text, []).append(parameter.ordinal)

        for key, value in parameters.items():
            if value is not None:
                continue
            key_kind, normalized_key = normalize_parameter_key(key)
            if key_kind == "index" and isinstance(normalized_key, int):
                null_positions.add(normalized_key)
                continue
            if key_kind == "named":
                ordinals = name_lookup.get(str(normalized_key))
                if ordinals is not None:
                    null_positions.update(ordinals)
        return null_positions

    if _is_sequence_like(parameters):
        for index, value in enumerate(parameters):
            if value is None:
                null_positions.add(index)
        return null_positions

    return null_positions


def validate_parameter_alignment(
    parameter_profile: "ParameterProfile | None", parameters: Any, *, is_many: bool = False
) -> None:
    """Ensure provided parameters align with detected placeholders.

    Args:
        parameter_profile: Placeholder metadata extracted from the statement.
        parameters: Parameter payload the adapter will execute with.
        is_many: Whether the call explicitly targets ``execute_many``.

    Raises:
        SQLSpecError: If counts or identifiers differ between placeholders and payload.
    """
    profile = parameter_profile or ParameterProfile.empty()
    if profile.total_count == 0:
        return

    simple_pos = profile._simple_positional_count
    expected_named = profile._expected_named_keys

    if is_many:
        if parameters is None:
            msg = "Parameter count mismatch: expected parameter sets for execute_many."
            raise sqlspec.exceptions.SQLSpecError(msg)
        param_type = type(parameters)
        if param_type is not list and param_type is not tuple and not _is_sequence_like(parameters):
            msg = "Parameter count mismatch: expected sequence of parameter sets for execute_many."
            raise sqlspec.exceptions.SQLSpecError(msg)
        if len(parameters) == 0:
            return
        if simple_pos >= 0:
            all_pos_match = True
            for param_set in parameters:
                row_type = type(param_set)
                if (row_type is not tuple and row_type is not list) or len(param_set) != simple_pos:
                    all_pos_match = False
                    break
            if all_pos_match:
                return
        elif expected_named is not None:
            all_named_match = True
            for param_set in parameters:
                if type(param_set) is not dict or param_set.keys() != expected_named:
                    all_named_match = False
                    break
            if all_named_match:
                return
        expected_identifiers = _expected_identifiers(profile)
        expected_count = len(expected_identifiers)
        named_identifier_aliases = _named_identifier_aliases(profile)
        for index, param_set in enumerate(parameters):
            actual_identifiers, actual_count = _collect_actual_identifiers(param_set)
            _check_parameter_identifiers(
                expected_identifiers,
                expected_count,
                actual_identifiers,
                actual_count,
                named_identifier_aliases,
                batch_index=index,
            )
        return

    param_type = type(parameters)
    if simple_pos >= 0:
        if (param_type is list or param_type is tuple) and len(parameters) == simple_pos:
            return
    elif expected_named is not None and param_type is dict and parameters.keys() == expected_named:
        return

    expected_identifiers = _expected_identifiers(profile)
    actual_identifiers, actual_count = _collect_actual_identifiers(parameters)
    expected_count = len(expected_identifiers)
    _check_parameter_identifiers(
        expected_identifiers, expected_count, actual_identifiers, actual_count, _named_identifier_aliases(profile)
    )


def _expected_identifiers(parameter_profile: "ParameterProfile") -> "set[tuple[str, int | str]]":
    identifiers: set[tuple[str, int | str]] = set()
    parameters = parameter_profile.parameters
    if not parameters:
        return identifiers

    styles = {p.style for p in parameters}
    has_mixed_positional_styles = len(styles) > 1 and any(
        s in styles for s in {ParameterStyle.QMARK, ParameterStyle.POSITIONAL_PYFORMAT}
    )

    for parameter in parameters:
        style = parameter.style
        name = parameter.name
        if style in _NAMED_STYLES:
            identifiers.add(("named", name or f"param_{parameter.ordinal}"))
        elif style in {ParameterStyle.NUMERIC, ParameterStyle.POSITIONAL_COLON}:
            if has_mixed_positional_styles:
                identifiers.add(("index", parameter.ordinal))
            elif name and name.isascii() and name.isdigit():
                identifiers.add(("index", int(name) - 1))
            else:
                identifiers.add(("index", parameter.ordinal))
        else:
            identifiers.add(("index", parameter.ordinal))
    return identifiers


def _collect_actual_identifiers(parameters: Any) -> "tuple[set[tuple[str, int | str]], int]":
    if parameters is None:
        return set(), 0
    param_type = type(parameters)
    if param_type is list or param_type is tuple:
        count = len(parameters)
        identifiers = {("index", cast("int | str", index)) for index in range(count)}
        return identifiers, count
    if param_type is dict or isinstance(parameters, Mapping):
        mapping_identifiers = {normalize_parameter_key(key) for key in parameters}
        return mapping_identifiers, len(parameters)
    if _is_sequence_like(parameters):
        count = len(parameters)
        identifiers = {("index", cast("int | str", index)) for index in range(count)}
        return identifiers, count
    identifiers = {("index", cast("int | str", 0))}
    return identifiers, 1


def _named_identifier_aliases(parameter_profile: "ParameterProfile") -> "dict[str, str]":
    aliases: dict[str, str] = {}
    for parameter in parameter_profile.parameters:
        if parameter.style not in _NAMED_STYLES or not parameter.name:
            continue
        aliases[parameter.placeholder_text] = parameter.name
    return aliases


def _apply_identifier_aliases(
    identifiers: "set[tuple[str, int | str]]", aliases: "dict[str, str]"
) -> "set[tuple[str, int | str]]":
    if not aliases:
        return identifiers

    normalized: set[tuple[str, int | str]] = set()
    for kind, value in identifiers:
        if kind == "named":
            normalized.add((kind, aliases.get(str(value), value)))
        else:
            normalized.add((kind, value))
    return normalized


def _format_identifiers(identifiers: "set[tuple[str, int | str]]") -> str:
    if not identifiers:
        return "[]"
    formatted: list[str] = []
    for identifier in sorted(identifiers, key=_identifier_sort_key):
        kind, value = identifier
        if kind == "named":
            formatted.append(str(value))
        elif isinstance(value, int):
            formatted.append(str(value + 1))
        else:
            formatted.append(str(value))
    return "[" + ", ".join(formatted) + "]"


def _identifier_sort_key(item: "tuple[str, int | str]") -> "tuple[str, str]":
    return item[0], str(item[1])


def _normalize_indexes(expected: "set[tuple[str, int | str]]", actual: "set[tuple[str, int | str]]") -> bool:
    """Allow positional payloads to satisfy generated param_N identifiers."""

    if not expected or not actual:
        return False

    expected_named = {value for kind, value in expected if kind == "named"}
    actual_indexes = {value for kind, value in actual if kind == "index"}

    if not expected_named or not actual_indexes:
        return False

    normalized_expected: set[int] = set()
    for name in expected_named:
        if not isinstance(name, str) or not name.startswith("param_"):
            return False
        suffix = name[6:]
        if not suffix.isascii() or not suffix.isdigit():
            return False
        normalized_expected.add(int(suffix))

    if not all(isinstance(index, int) for index in actual_indexes):
        return False

    normalized_actual = {int(index) for index in actual_indexes}
    return normalized_actual == normalized_expected


def _check_parameter_identifiers(
    expected_identifiers: "set[tuple[str, int | str]]",
    expected_count: int,
    actual_identifiers: "set[tuple[str, int | str]]",
    actual_count: int,
    named_identifier_aliases: "dict[str, str]",
    batch_index: "int | None" = None,
) -> None:
    prefix = "Parameter count mismatch"
    if batch_index is not None:
        prefix = f"{prefix} in batch {batch_index}"

    if actual_count == 0:
        msg = f"{prefix}: expected {expected_count} parameters, received 0."
        raise sqlspec.exceptions.SQLSpecError(msg)

    if expected_count != actual_count:
        msg = f"{prefix}: {actual_count} parameters provided but {expected_count} placeholders detected."
        raise sqlspec.exceptions.SQLSpecError(msg)

    normalized_actual_identifiers = _apply_identifier_aliases(actual_identifiers, named_identifier_aliases)
    identifiers_match = expected_identifiers == normalized_actual_identifiers or _normalize_indexes(
        expected_identifiers, normalized_actual_identifiers
    )

    if not identifiers_match:
        msg = (
            f"{prefix}: expected identifiers {_format_identifiers(expected_identifiers)}, "
            f"received {_format_identifiers(actual_identifiers)}."
        )
        raise sqlspec.exceptions.SQLSpecError(msg)


def _is_sequence_like(value: Any) -> bool:
    value_type = type(value)
    if value_type is list or value_type is tuple:
        return True
    if value_type is dict or value_type is str or value_type is bytes or value_type is bytearray:
        return False
    return isinstance(value, Sequence) and not isinstance(value, (str, bytes, bytearray))
