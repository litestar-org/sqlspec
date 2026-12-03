"""ORDER BY item construction that defers NULL placement to the database."""

import itertools
import re
from typing import Any, Final, Literal, cast

from sqlglot import Dialect, exp
from sqlglot.dialects.postgres import Postgres
from sqlglot.generator import Generator
from sqlglot.tokenizer_core import TokenType

__all__ = (
    "NullsPlacement",
    "apply_direction",
    "apply_order_modifier",
    "default_nulls",
    "has_default_nulls",
    "has_explicit_nulls",
    "ordered",
    "parse_nulls_placement",
    "parse_order_modifier",
    "parse_order_tuple_modifiers",
)

NullsPlacement = Literal["first", "last"]

_DEFAULT_NULLS_ARG: Final[str] = "sqlspec_default_nulls"
_EXPLICIT_NULLS_ARG: Final[str] = "sqlspec_explicit_nulls"
_ORDER_TUPLE_DIRECTION_AND_NULLS: Final[int] = 2
_ORDER_MODIFIER_RE: Final["re.Pattern[str]"] = re.compile(
    r"^(?:(?P<direction>asc|desc)(?:\s+nulls\s+(?P<dir_nulls>first|last))?|nulls\s+(?P<only_nulls>first|last))$",
    re.IGNORECASE,
)


def has_default_nulls(expression: exp.Expr) -> bool:
    """Check whether an ORDER BY item uses database-default NULL placement.

    Args:
        expression: Expression to inspect.

    Returns:
        Whether the item uses database-default NULL placement.
    """
    return isinstance(expression, exp.Ordered) and _DEFAULT_NULLS_ARG in expression.meta


def has_explicit_nulls(expression: exp.Expr) -> bool:
    """Check whether SQLSpec explicitly requested NULL placement.

    Args:
        expression: Expression to inspect.

    Returns:
        Whether the ordering has an explicit placement marker.
    """
    return isinstance(expression, exp.Ordered) and _EXPLICIT_NULLS_ARG in expression.meta


def ordered(expression: exp.Expr, *, desc: "bool | None" = None, nulls: "NullsPlacement | None" = None) -> exp.Ordered:
    """Build an ORDER BY item with optional NULL placement.

    Args:
        expression: Expression to order by.
        desc: Descending, ascending, or omitted direction.
        nulls: Explicit placement, or None for the database default.

    Returns:
        The ordering expression.
    """
    if nulls is not None:
        node = exp.Ordered(this=expression, desc=desc, nulls_first=nulls == "first")
        node.meta[_EXPLICIT_NULLS_ARG] = True
        return node
    node = exp.Ordered(this=expression, desc=desc, nulls_first=not desc)
    node.meta[_DEFAULT_NULLS_ARG] = True
    return node


def default_nulls(item: exp.Ordered, source: str, dialect: str | None = None) -> exp.Ordered:
    """Mark parsed ordering as database-default unless its source requests placement.

    Args:
        item: Parsed ordering expression to mutate.
        source: Original ORDER BY item text.
        dialect: Dialect used to parse the source text.

    Returns:
        The same ordering expression.
    """
    tokens = Dialect.get_or_raise(dialect).tokenize(source) if "NULLS" in source.upper() else []
    explicit_nulls = False
    depth = 0
    for token, following in itertools.pairwise(tokens):
        if token.token_type in (TokenType.L_PAREN, TokenType.L_BRACKET):
            depth += 1
        elif token.token_type in (TokenType.R_PAREN, TokenType.R_BRACKET):
            depth -= 1
        elif (
            depth == 0
            and token.token_type == TokenType.VAR
            and token.text.upper() == "NULLS"
            and following.token_type in (TokenType.VAR, TokenType.FIRST)
            and following.text.upper() in ("FIRST", "LAST")
        ):
            explicit_nulls = True
            break
    if explicit_nulls:
        item.meta[_EXPLICIT_NULLS_ARG] = True
    else:
        item.set("nulls_first", not item.args.get("desc"))
        item.meta[_DEFAULT_NULLS_ARG] = True
    return item


def parse_nulls_placement(value: "str | None") -> "NullsPlacement | None":
    """Normalize an explicit NULLS placement value.

    Accepts ``"first"``, ``"last"``, ``"nulls first"``, and ``"nulls last"``
    case-insensitively, or ``None``.

    Args:
        value: Raw NULLS placement string, or None.

    Returns:
        Normalized ``"first"`` or ``"last"``, or None.

    Raises:
        ValueError: If the value is not a recognized NULLS placement.
    """
    if value is None:
        return None
    if not isinstance(value, str):
        msg = f"Invalid NULLS placement {value!r}: expected 'first' or 'last'."
        raise TypeError(msg)
    normalized = " ".join(value.strip().lower().split())
    if normalized in {"first", "nulls first"}:
        return "first"
    if normalized in {"last", "nulls last"}:
        return "last"
    msg = f"Invalid NULLS placement {value!r}: expected 'first' or 'last'."
    raise ValueError(msg)


def parse_order_modifier(value: str) -> "tuple[bool | None, NullsPlacement | None] | None":
    """Parse a standalone sort-direction or NULLS-placement modifier string.

    Matches unquoted ``ASC``, ``DESC``, ``NULLS FIRST``, ``NULLS LAST``, and
    combined ``ASC|DESC NULLS FIRST|LAST`` tokens (case-insensitive). Quoted
    identifiers, qualified names, and column-plus-direction strings return ``None``.

    Args:
        value: Candidate modifier string.

    Returns:
        ``(desc, nulls)`` pair when ``value`` is a standalone modifier, else None.
    """
    match = _ORDER_MODIFIER_RE.fullmatch(value.strip())
    if match is None:
        return None
    direction = match.group("direction")
    nulls_text = match.group("dir_nulls") or match.group("only_nulls")
    desc: bool | None = None if direction is None else direction.lower() == "desc"
    nulls: NullsPlacement | None = None if nulls_text is None else cast("NullsPlacement", nulls_text.lower())
    return desc, nulls


def parse_order_tuple_modifiers(modifiers: "tuple[Any, ...]") -> "tuple[bool | None, NullsPlacement | None]":
    """Parse direction and NULLS modifiers from a tuple ORDER BY item.

    Accepts the trailing elements of ``(column, direction)`` or
    ``(column, direction, nulls)`` tuples.

    Args:
        modifiers: Tuple elements following the column expression.

    Returns:
        Normalized ``(desc, nulls)`` pair.

    Raises:
        ValueError: If tuple length or modifier values are invalid.
    """
    if len(modifiers) == 1:
        spec = modifiers[0]
        if spec is None:
            return None, None
        if not isinstance(spec, str):
            msg = (
                f"Invalid ORDER BY direction {spec!r}: expected 'asc', 'desc', 'nulls first', "
                "'nulls last', or a combination such as 'desc nulls last'."
            )
            raise TypeError(msg)
        parsed = parse_order_modifier(spec)
        if parsed is None:
            msg = (
                f"Invalid ORDER BY direction {spec!r}: expected 'asc', 'desc', 'nulls first', "
                "'nulls last', or a combination such as 'desc nulls last'."
            )
            raise ValueError(msg)
        return parsed

    if len(modifiers) == _ORDER_TUPLE_DIRECTION_AND_NULLS:
        direction_spec, nulls_spec = modifiers
        parsed_desc: bool | None = None
        parsed_nulls: NullsPlacement | None = None
        if direction_spec is not None:
            if not isinstance(direction_spec, str):
                msg = f"Invalid ORDER BY direction {direction_spec!r}: expected 'asc' or 'desc'."
                raise TypeError(msg)
            parsed_dir = parse_order_modifier(direction_spec)
            if parsed_dir is None:
                msg = f"Invalid ORDER BY direction {direction_spec!r}: expected 'asc' or 'desc'."
                raise ValueError(msg)
            parsed_desc, parsed_nulls = parsed_dir
        explicit_nulls = parse_nulls_placement(nulls_spec)
        if parsed_nulls is not None and explicit_nulls is not None:
            msg = f"Conflicting NULLS placement in ORDER BY tuple: {direction_spec!r} and {nulls_spec!r}."
            raise ValueError(msg)
        return parsed_desc, explicit_nulls if explicit_nulls is not None else parsed_nulls

    msg = "ORDER BY tuple must be (column, direction) or (column, direction, nulls)."
    raise ValueError(msg)


def apply_order_modifier(
    item: exp.Expr, *, desc: "bool | None" = None, nulls: "NullsPlacement | None" = None
) -> exp.Expr:
    """Attach an explicit per-item sort direction or NULLS placement to an ORDER BY item.

    Copies an existing ``exp.Ordered`` node before mutating it so caller-owned AST nodes
    stay unchanged, and raises if the item already declares a direction or NULL placement
    being overwritten.

    Args:
        item: Parsed ORDER BY target expression.
        desc: Explicit descending flag, ascending flag, or None.
        nulls: Explicit NULL placement, or None.

    Returns:
        Updated ordering expression.

    Raises:
        ValueError: If the item already specifies a direction or NULL placement.
    """
    if desc is None and nulls is None:
        return item
    if not isinstance(item, exp.Ordered):
        return ordered(item, desc=desc, nulls=nulls)
    node = item.copy()
    if desc is not None and node.args.get("desc") is not None:
        msg = "ORDER BY item already specifies a sort direction."
        raise ValueError(msg)
    if nulls is not None and has_explicit_nulls(node):
        msg = "ORDER BY item already specifies NULL placement."
        raise ValueError(msg)
    if desc is not None:
        node.set("desc", desc)
        if nulls is None and has_default_nulls(node):
            node.set("nulls_first", not desc)
    if nulls is not None:
        node.set("nulls_first", nulls == "first")
        node.meta.pop(_DEFAULT_NULLS_ARG, None)
        node.meta[_EXPLICIT_NULLS_ARG] = True
    return node


def apply_direction(item: exp.Expr, desc: bool, nulls: "NullsPlacement | None" = None) -> exp.Expr:
    """Apply direction and optional NULL placement without nesting ordering expressions.

    Args:
        item: Expression to order. Existing Ordered nodes are mutated in place.
        desc: Whether to add descending order when no direction is present.
        nulls: Optional default NULL placement applied when none is explicitly set.

    Returns:
        The same Ordered node, or a wrapped expression when direction or NULL placement is added.
    """
    if not isinstance(item, exp.Ordered):
        if desc or nulls is not None:
            return ordered(item, desc=True if desc else None, nulls=nulls)
        return item
    if desc and item.args.get("desc") is None:
        item.set("desc", True)
        if nulls is None and has_default_nulls(item):
            item.set("nulls_first", False)
    if nulls is not None and not has_explicit_nulls(item):
        item.set("nulls_first", nulls == "first")
        item.meta.pop(_DEFAULT_NULLS_ARG, None)
        item.meta[_EXPLICIT_NULLS_ARG] = True
    return item


def _ordered_sql(generator: Generator, expression: exp.Ordered) -> str:
    explicit_postgres = has_explicit_nulls(expression) and isinstance(generator.dialect, Postgres)
    if not has_default_nulls(expression) and not explicit_postgres:
        return generator.ordered_sql(expression)
    desc = expression.args.get("desc")
    this = generator.sql(expression, "this")
    direction = " DESC" if desc else (" ASC" if desc is False else "")
    with_fill = generator.sql(expression, "with_fill")
    placement = (" NULLS FIRST" if expression.args.get("nulls_first") else " NULLS LAST") if explicit_postgres else ""
    return f"{this}{direction}{placement}{' ' + with_fill if with_fill else ''}"


def _generator_classes(root: "type[Generator]") -> "list[type[Generator]]":
    classes = [root]
    for subclass in root.__subclasses__():
        classes.extend(_generator_classes(subclass))
    return classes


def _register_ordered_transform() -> None:
    try:
        from sqlglot.generator import _DISPATCH_CACHE  # pyright: ignore[reportPrivateUsage,reportPrivateImportUsage]
    except ImportError:
        dispatch_cache = None
    else:
        dispatch_cache = _DISPATCH_CACHE
    for generator_class in _generator_classes(Generator):
        if exp.Ordered not in generator_class.TRANSFORMS:
            generator_class.TRANSFORMS[exp.Ordered] = _ordered_sql
            if dispatch_cache is not None:
                dispatch_cache.pop(generator_class, None)


_register_ordered_transform()
