"""Statement hashing utilities for cache key generation.

Provides hashing functions for SQL statements, expressions, parameters,
filters, and AST sub-expressions.
"""

import hashlib
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, final

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.core._ordering import has_default_nulls, has_explicit_nulls
from sqlspec.core.parameters._types import TypedParameter
from sqlspec.utils.type_guards import is_expression

if TYPE_CHECKING:
    from collections.abc import Sequence

    from librt.strings import BytesWriter

    from sqlspec.core.filters import StatementFilter
    from sqlspec.core.statement import SQL

try:
    from librt.strings import BytesWriter

    _HAS_LIBRT_STRINGS = True
except ImportError:
    _HAS_LIBRT_STRINGS = False

__all__ = (
    "hash_expression",
    "hash_expression_node",
    "hash_filters",
    "hash_optimized_expression",
    "hash_parameters",
    "hash_sql_statement",
)


_HASH_SIMPLE_TYPES: Final[frozenset[type]] = frozenset({str, int, bool, float, type(None)})
_DIGEST_HEADER_CACHE_LIMIT: Final[int] = 2048
_PAIR_ARG_COUNT: Final[int] = 2
_ARG_COUNT_HEADER_LIMIT: Final[int] = 32
_LIST_LEN_HEADER_LIMIT: Final[int] = 64
_STR_LEN_HEADER_LIMIT: Final[int] = 128
_EXPR_TYPE_HEADERS: dict[type, bytes] = {}
_VALUE_TYPE_HEADERS: dict[type, bytes] = {}
_ARG_COUNT_HEADERS: Final[tuple[bytes, ...]] = tuple(f"A{i};".encode("ascii") for i in range(_ARG_COUNT_HEADER_LIMIT))
_LIST_LEN_HEADERS: Final[tuple[bytes, ...]] = tuple(f"L{i};".encode("ascii") for i in range(_LIST_LEN_HEADER_LIMIT))
_STR_LEN_HEADERS: Final[tuple[bytes, ...]] = tuple(f"S{i}:".encode("ascii") for i in range(_STR_LEN_HEADER_LIMIT))
_PARAM_SIG_LEN_HEADERS: Final[tuple[bytes, ...]] = tuple(
    f"|P{i};".encode("ascii") for i in range(_ARG_COUNT_HEADER_LIMIT)
)
_BYTE_DEFAULT_NULLS: Final[int] = ord("d")
_BYTE_EXPLICIT_NULLS: Final[int] = ord("x")
_BYTE_INT_PREFIX: Final[int] = ord("I")
_BYTE_SEMICOLON: Final[int] = ord(";")
_BOOL_TRUE_BYTES: Final[bytes] = b"BT"
_BOOL_FALSE_BYTES: Final[bytes] = b"BF"
_DEFAULT_DIALECT_BYTES: Final[bytes] = b"|DS7:default"


def hash_expression(expr: "exp.Expr | None", _seen: "set[int] | None" = None) -> int:
    """Generate hash from AST structure.

    Args:
        expr: SQLGlot Expression to hash
        _seen: Set of active ancestor object IDs to handle circular references

    Returns:
        Hash of the AST structure
    """
    if expr is None:
        return hash(None)

    if _seen is None:
        _seen = set()

    expr_id = id(expr)
    if expr_id in _seen:
        return hash(expr_id)

    _seen.add(expr_id)
    expr_type = type(expr)
    components: list[Any] = [expr_type.__name__]

    if isinstance(expr, exp.Expression):
        args = expr.args
        arg_count = len(args)
        if arg_count == 1:
            key, value = next(iter(args.items()))
            components.append(key)
            components.append(
                hash_expression(value, _seen)
                if isinstance(value, exp.Expr)
                else (hash(value) if type(value) in _HASH_SIMPLE_TYPES else _hash_value(value, _seen))
            )
        elif arg_count == _PAIR_ARG_COUNT:
            it = iter(args.items())
            k1, v1 = next(it)
            k2, v2 = next(it)
            if k1 > k2:
                k1, v1, k2, v2 = k2, v2, k1, v1
            components.append(k1)
            components.append(
                hash_expression(v1, _seen)
                if isinstance(v1, exp.Expr)
                else (hash(v1) if type(v1) in _HASH_SIMPLE_TYPES else _hash_value(v1, _seen))
            )
            components.append(k2)
            components.append(
                hash_expression(v2, _seen)
                if isinstance(v2, exp.Expr)
                else (hash(v2) if type(v2) in _HASH_SIMPLE_TYPES else _hash_value(v2, _seen))
            )
        elif arg_count > _PAIR_ARG_COUNT:
            for key, value in sorted(args.items()):
                components.append(key)
                components.append(
                    hash_expression(value, _seen)
                    if isinstance(value, exp.Expr)
                    else (hash(value) if type(value) in _HASH_SIMPLE_TYPES else _hash_value(value, _seen))
                )
        if expr_type is exp.Ordered:
            if has_default_nulls(expr):
                components.append("default_nulls")
            if has_explicit_nulls(expr):
                components.append("explicit_nulls")
    else:
        components.append(hash(expr.sql(copy=False)))

    _seen.remove(expr_id)
    return hash(tuple(components))


def hash_parameters(
    positional_parameters: "list[Any] | None" = None,
    named_parameters: "dict[str, Any] | None" = None,
    original_parameters: Any | None = None,
) -> int:
    """Generate hash for SQL parameters.

    Args:
        positional_parameters: List of positional parameters
        named_parameters: Dictionary of named parameters
        original_parameters: Original parameters (for execute_many)

    Returns:
        Combined hash of all parameters
    """
    param_hash = 0

    if positional_parameters:
        hashable_parameters: list[tuple[Any, Any]] = []
        for param in positional_parameters:
            param_type = type(param)
            if param_type in _HASH_SIMPLE_TYPES:
                hashable_parameters.append((param, "primitive"))
            elif param_type is TypedParameter or isinstance(param, TypedParameter):
                if isinstance(param.value, (list, dict)):
                    hashable_parameters.append((repr(param.value), param.original_type))
                else:
                    hashable_parameters.append((param.value, param.original_type))
            elif param_type is list or param_type is dict or isinstance(param, (list, dict)):
                hashable_parameters.append((repr(param), "unhashable"))
            else:
                try:
                    hash(param)
                    hashable_parameters.append((param, "primitive"))
                except TypeError:
                    hashable_parameters.append((repr(param), "unhashable_repr"))

        param_hash ^= hash(tuple(hashable_parameters))

    if named_parameters:
        hashable_items: list[tuple[str, tuple[Any, Any]]] = []
        for key, value in sorted(named_parameters.items()):
            value_type = type(value)
            if value_type in _HASH_SIMPLE_TYPES:
                hashable_items.append((key, (value, "primitive")))
            elif value_type is TypedParameter or isinstance(value, TypedParameter):
                if isinstance(value.value, (list, dict)):
                    hashable_items.append((key, (repr(value.value), value.original_type)))
                else:
                    hashable_items.append((key, (value.value, value.original_type)))
            elif value_type is list or value_type is dict or isinstance(value, (list, dict)):
                hashable_items.append((key, (repr(value), "unhashable")))
            else:
                try:
                    hash(value)
                    hashable_items.append((key, (value, "primitive")))
                except TypeError:
                    hashable_items.append((key, (repr(value), "unhashable_repr")))
        param_hash ^= hash(tuple(hashable_items))

    if original_parameters is not None:
        if isinstance(original_parameters, list):
            param_hash ^= hash(("original_count", len(original_parameters)))
            if original_parameters:
                sample_hash = hash(repr(original_parameters))
                param_hash ^= hash(("original_sample", sample_hash))
        else:
            param_hash ^= hash(("original", repr(original_parameters)))

    return param_hash


def hash_filters(filters: "Sequence[StatementFilter] | None" = None) -> int:
    """Generate hash for statement filters.

    Args:
        filters: List of statement filters

    Returns:
        Hash of the filters
    """
    if not filters:
        return 0

    return hash(tuple(f.get_cache_key() for f in filters))


def hash_sql_statement(statement: "SQL") -> str:
    """Generate cache key for a SQL statement.

    Args:
        statement: SQL statement object

    Returns:
        Cache key string
    """
    stmt_expr = statement._get_shared_expression()
    expr_hash = hash_expression(stmt_expr) if is_expression(stmt_expr) else hash(statement.raw_sql)

    param_hash = hash_parameters(
        positional_parameters=statement.positional_parameters,
        named_parameters=statement.named_parameters,
        original_parameters=statement.original_parameters,
    )

    filter_hash = hash_filters(statement.filters)

    state_components = [
        expr_hash,
        param_hash,
        filter_hash,
        hash(statement.dialect),
        hash(statement.is_many),
        hash(statement.is_script),
        hash(statement.statement_config),
    ]

    return f"sql:{hash(tuple(state_components))}"


def hash_expression_node(node: "exp.Expr", include_children: bool = True, dialect: str | None = None) -> str:
    """Generate cache key for an expression node.

    Args:
        node: The expression node to hash
        include_children: Whether to include child nodes in the hash
        dialect: SQL dialect for context-aware hashing

    Returns:
        Cache key string for the expression node
    """
    if include_children:
        node_hash = hash_expression(node)
    else:
        components: list[Any] = [type(node).__name__]
        if isinstance(node, exp.Expression):
            for key, value in sorted(node.args.items()):
                if not isinstance(value, (list, exp.Expr)):
                    components.extend((key, hash(value)))
        node_hash = hash(tuple(components))

    dialect_part = f":{dialect}" if dialect else ""
    return f"expr{dialect_part}:{node_hash}"


def hash_optimized_expression(
    expr: "exp.Expr",
    dialect: "str | None",
    schema: "dict[str, Any] | None" = None,
    optimizer_settings: "dict[str, Any] | None" = None,
) -> str:
    """Generate cache key for optimized expressions.

    Creates a key that includes expression structure, dialect, schema
    context, and optimizer settings.

    Args:
        expr: The unoptimized expression
        dialect: Optimizer dialect, or None for generic SQL
        schema: Schema information
        optimizer_settings: Additional optimizer configuration

    Returns:
        Cache key string for the optimized expression
    """

    return f"opt:{_expression_cache_fingerprint(expr, dialect=dialect, schema=schema, settings=optimizer_settings)}"


def _expression_cache_fingerprint(
    expr: "exp.Expr",
    *,
    parameter_signature: "tuple[str, ...]" = (),
    dialect: Any = None,
    schema: Any = None,
    settings: Any = None,
) -> str:
    """Return a 128-bit single-pass digest over an expression AST and cache metadata."""
    payload = (
        _build_fingerprint_bytes_writer(expr, parameter_signature, dialect, schema, settings)
        if _HAS_LIBRT_STRINGS
        else _build_fingerprint_chunks(expr, parameter_signature, dialect, schema, settings)
    )
    return hashlib.blake2b(payload, digest_size=16).hexdigest()


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class _ArgKey:
    """Marks an argument name on the digest work stack."""

    __slots__ = ("header",)

    def __init__(self, name: str) -> None:
        self.header = b"K" + name.encode() + b";"


_ARG_KEY_CACHE: dict[str, _ArgKey] = {}
_COMMENTS_ARG_KEY: Final[_ArgKey] = _ArgKey("comments")


def _get_arg_key(name: str) -> _ArgKey:
    key = _ArgKey(name)
    if len(_ARG_KEY_CACHE) < _DIGEST_HEADER_CACHE_LIMIT:
        _ARG_KEY_CACHE[name] = key
    return key


def _get_expr_type_header(node_type: type) -> bytes:
    header = b"E" + node_type.__name__.encode() + b";"
    if len(_EXPR_TYPE_HEADERS) < _DIGEST_HEADER_CACHE_LIMIT:
        _EXPR_TYPE_HEADERS[node_type] = header
    return header


def _get_value_type_header(node_type: type) -> bytes:
    header = b"V" + node_type.__name__.encode() + b":"
    if len(_VALUE_TYPE_HEADERS) < _DIGEST_HEADER_CACHE_LIMIT:
        _VALUE_TYPE_HEADERS[node_type] = header
    return header


def _push_expression_args(node: "exp.Expression", stack: "list[Any]") -> int:
    arg_key_cache = _ARG_KEY_CACHE
    pending = len(stack)
    comments = node.comments
    if comments:
        stack.append(comments)
        stack.append(_COMMENTS_ARG_KEY)
    args = node.args
    arg_len = len(args)
    if arg_len == 1:
        name, value = next(iter(args.items()))
        if value is not None:
            stack.append(value)
            cached_key = arg_key_cache.get(name)
            stack.append(cached_key if cached_key is not None else _get_arg_key(name))
    elif arg_len == _PAIR_ARG_COUNT:
        it = iter(args.items())
        k1, v1 = next(it)
        k2, v2 = next(it)
        if k1 < k2:
            k1, v1, k2, v2 = k2, v2, k1, v1
        if v1 is not None:
            stack.append(v1)
            cached_key = arg_key_cache.get(k1)
            stack.append(cached_key if cached_key is not None else _get_arg_key(k1))
        if v2 is not None:
            stack.append(v2)
            cached_key = arg_key_cache.get(k2)
            stack.append(cached_key if cached_key is not None else _get_arg_key(k2))
    elif arg_len > _PAIR_ARG_COUNT:
        for name in sorted(args, reverse=True):
            value = args[name]
            if value is None:
                continue
            stack.append(value)
            cached_key = arg_key_cache.get(name)
            stack.append(cached_key if cached_key is not None else _get_arg_key(name))
    return (len(stack) - pending) >> 1


def _push_dict_items(node: "dict[Any, Any]", stack: "list[Any]") -> None:
    arg_key_cache = _ARG_KEY_CACHE
    for key in sorted(node, key=repr, reverse=True):
        stack.append(node[key])
        key_repr = repr(key)
        cached_key = arg_key_cache.get(key_repr)
        stack.append(cached_key if cached_key is not None else _get_arg_key(key_repr))


def _build_fingerprint_bytes_writer(
    expr: "exp.Expr", parameter_signature: "tuple[str, ...]", dialect: Any, schema: Any, settings: Any
) -> bytes:
    """Stream an expression AST and cache metadata into a single ``BytesWriter``."""
    writer = BytesWriter()
    _write_expression_ast(writer, expr)
    _write_fingerprint_metadata(writer, parameter_signature, dialect, schema, settings)
    return writer.getvalue()


def _write_expression_ast(writer: "BytesWriter", expr: "exp.Expr") -> None:
    ordinals: dict[int, int] = {}
    stack: list[Any] = [expr]
    arg_count_headers = _ARG_COUNT_HEADERS
    list_len_headers = _LIST_LEN_HEADERS
    str_len_headers = _STR_LEN_HEADERS
    expr_headers = _EXPR_TYPE_HEADERS
    value_headers = _VALUE_TYPE_HEADERS
    while stack:
        node = stack.pop()
        if isinstance(node, _ArgKey):
            writer.write(node.header)
            continue
        node_type = type(node)
        if node_type is str:
            encoded: bytes = node.encode("utf-8", "surrogatepass")
            enc_len = len(encoded)
            writer.write(str_len_headers[enc_len] if enc_len < _STR_LEN_HEADER_LIMIT else b"S%d:" % enc_len)
            writer.write(encoded)
            continue
        if node_type is bool:
            writer.write(_BOOL_TRUE_BYTES if node else _BOOL_FALSE_BYTES)
            continue
        if node_type is int:
            writer.append(_BYTE_INT_PREFIX)
            writer.write(str(node).encode("ascii"))
            writer.append(_BYTE_SEMICOLON)
            continue
        if isinstance(node, exp.Expression):
            node_id = id(node)
            first_visit = ordinals.get(node_id)
            if first_visit is not None:
                writer.write(b"R%d;" % first_visit)
                continue
            ordinals[node_id] = len(ordinals)
            header = expr_headers.get(node_type)
            writer.write(header if header is not None else _get_expr_type_header(node_type))
            if node_type is exp.Ordered:
                if has_default_nulls(node):
                    writer.append(_BYTE_DEFAULT_NULLS)
                if has_explicit_nulls(node):
                    writer.append(_BYTE_EXPLICIT_NULLS)
            pushed_pairs = _push_expression_args(node, stack)
            writer.write(
                arg_count_headers[pushed_pairs] if pushed_pairs < _ARG_COUNT_HEADER_LIMIT else b"A%d;" % pushed_pairs
            )
            continue
        if node_type is list or node_type is tuple:
            seq_len = len(node)
            writer.write(list_len_headers[seq_len] if seq_len < _LIST_LEN_HEADER_LIMIT else b"L%d;" % seq_len)
            if seq_len:
                stack.extend(node[::-1])
            continue
        if node_type is dict or isinstance(node, dict):
            writer.write(b"M%d;" % len(node))
            _push_dict_items(node, stack)
            continue
        if isinstance(node, exp.Expr):
            node_id = id(node)
            first_visit = ordinals.get(node_id)
            if first_visit is not None:
                writer.write(b"R%d;" % first_visit)
                continue
            ordinals[node_id] = len(ordinals)
            header = expr_headers.get(node_type)
            writer.write(header if header is not None else _get_expr_type_header(node_type))
            _write_digest_text(writer, node.sql(copy=False))
            continue
        v_header = value_headers.get(node_type)
        writer.write(v_header if v_header is not None else _get_value_type_header(node_type))
        _write_digest_text(writer, repr(node))


def _write_fingerprint_metadata(
    writer: "BytesWriter", parameter_signature: "tuple[str, ...]", dialect: Any, schema: Any, settings: Any
) -> None:
    sig_len = len(parameter_signature)
    writer.write(_PARAM_SIG_LEN_HEADERS[sig_len] if sig_len < _ARG_COUNT_HEADER_LIMIT else b"|P%d;" % sig_len)
    for param_name in parameter_signature:
        _write_digest_text(writer, param_name)

    if dialect is None:
        writer.write(_DEFAULT_DIALECT_BYTES)
    else:
        writer.write(b"|D")
        _write_digest_text(writer, dialect if type(dialect) is str else str(dialect))

    if schema is None:
        writer.write(b"|CN")
    else:
        writer.write(b"|C")
        _write_digest_text(writer, repr(_freeze_cache_value(schema)))

    if settings is None:
        writer.write(b"|TN")
    else:
        writer.write(b"|T")
        _write_digest_text(writer, repr(_freeze_cache_value(settings)))


def _write_digest_text(writer: "BytesWriter", text: str) -> None:
    encoded = text.encode("utf-8", "surrogatepass")
    enc_len = len(encoded)
    writer.write(_STR_LEN_HEADERS[enc_len] if enc_len < _STR_LEN_HEADER_LIMIT else b"S%d:" % enc_len)
    writer.write(encoded)


def _build_fingerprint_chunks(
    expr: "exp.Expr", parameter_signature: "tuple[str, ...]", dialect: Any, schema: Any, settings: Any
) -> bytes:
    """Stream an expression AST and cache metadata into ``list[bytes]`` chunks."""
    chunks: list[bytes] = []
    _append_expression_ast(chunks, expr)
    _append_fingerprint_metadata(chunks, parameter_signature, dialect, schema, settings)
    return b"".join(chunks)


def _append_expression_ast(chunks: "list[bytes]", expr: "exp.Expr") -> None:
    append = chunks.append
    ordinals: dict[int, int] = {}
    stack: list[Any] = [expr]
    arg_count_headers = _ARG_COUNT_HEADERS
    list_len_headers = _LIST_LEN_HEADERS
    str_len_headers = _STR_LEN_HEADERS
    expr_headers = _EXPR_TYPE_HEADERS
    value_headers = _VALUE_TYPE_HEADERS
    while stack:
        node = stack.pop()
        if isinstance(node, _ArgKey):
            append(node.header)
            continue
        node_type = type(node)
        if node_type is str:
            encoded: bytes = node.encode("utf-8", "surrogatepass")
            enc_len = len(encoded)
            append(str_len_headers[enc_len] if enc_len < _STR_LEN_HEADER_LIMIT else b"S%d:" % enc_len)
            append(encoded)
            continue
        if node_type is bool:
            append(_BOOL_TRUE_BYTES if node else _BOOL_FALSE_BYTES)
            continue
        if node_type is int:
            append(b"I" + str(node).encode("ascii") + b";")
            continue
        if isinstance(node, exp.Expression):
            node_id = id(node)
            first_visit = ordinals.get(node_id)
            if first_visit is not None:
                append(b"R%d;" % first_visit)
                continue
            ordinals[node_id] = len(ordinals)
            header = expr_headers.get(node_type)
            append(header if header is not None else _get_expr_type_header(node_type))
            if node_type is exp.Ordered:
                if has_default_nulls(node):
                    append(b"d")
                if has_explicit_nulls(node):
                    append(b"x")
            pushed_pairs = _push_expression_args(node, stack)
            append(
                arg_count_headers[pushed_pairs] if pushed_pairs < _ARG_COUNT_HEADER_LIMIT else b"A%d;" % pushed_pairs
            )
            continue
        if node_type is list or node_type is tuple:
            seq_len = len(node)
            append(list_len_headers[seq_len] if seq_len < _LIST_LEN_HEADER_LIMIT else b"L%d;" % seq_len)
            if seq_len:
                stack.extend(node[::-1])
            continue
        if node_type is dict or isinstance(node, dict):
            append(b"M%d;" % len(node))
            _push_dict_items(node, stack)
            continue
        if isinstance(node, exp.Expr):
            node_id = id(node)
            first_visit = ordinals.get(node_id)
            if first_visit is not None:
                append(b"R%d;" % first_visit)
                continue
            ordinals[node_id] = len(ordinals)
            header = expr_headers.get(node_type)
            append(header if header is not None else _get_expr_type_header(node_type))
            _append_digest_text(chunks, node.sql(copy=False))
            continue
        v_header = value_headers.get(node_type)
        append(v_header if v_header is not None else _get_value_type_header(node_type))
        _append_digest_text(chunks, repr(node))


def _append_fingerprint_metadata(
    chunks: "list[bytes]", parameter_signature: "tuple[str, ...]", dialect: Any, schema: Any, settings: Any
) -> None:
    append = chunks.append
    sig_len = len(parameter_signature)
    append(_PARAM_SIG_LEN_HEADERS[sig_len] if sig_len < _ARG_COUNT_HEADER_LIMIT else b"|P%d;" % sig_len)
    for param_name in parameter_signature:
        _append_digest_text(chunks, param_name)

    if dialect is None:
        append(_DEFAULT_DIALECT_BYTES)
    else:
        append(b"|D")
        _append_digest_text(chunks, dialect if type(dialect) is str else str(dialect))

    if schema is None:
        append(b"|CN")
    else:
        append(b"|C")
        _append_digest_text(chunks, repr(_freeze_cache_value(schema)))

    if settings is None:
        append(b"|TN")
    else:
        append(b"|T")
        _append_digest_text(chunks, repr(_freeze_cache_value(settings)))


def _append_digest_text(chunks: "list[bytes]", text: str) -> None:
    encoded = text.encode("utf-8", "surrogatepass")
    enc_len = len(encoded)
    chunks.append(_STR_LEN_HEADERS[enc_len] if enc_len < _STR_LEN_HEADER_LIMIT else b"S%d:" % enc_len)
    chunks.append(encoded)


def _freeze_cache_value(value: Any) -> Any:
    if isinstance(value, Mapping):
        items = [(key, _freeze_cache_value(item)) for key, item in value.items()]
        return tuple(sorted(items, key=lambda pair: repr(pair[0])))
    if isinstance(value, (list, tuple)):
        return tuple([_freeze_cache_value(item) for item in value])
    if isinstance(value, (set, frozenset)):
        return tuple(sorted([_freeze_cache_value(item) for item in value], key=repr))
    try:
        hash(value)
    except TypeError:
        return repr(value)
    return value


def _hash_value(value: Any, _seen: "set[int]") -> int:
    """Hash different value types.

    Args:
        value: Value to hash (can be Expression, list, dict, or primitive)
        _seen: Set of active ancestor object IDs to handle circular references

    Returns:
        Hash of the value
    """
    if isinstance(value, exp.Expr):
        return hash_expression(value, _seen)
    value_type = type(value)
    if value_type in _HASH_SIMPLE_TYPES:
        return hash(value)
    if value_type is list or value_type is tuple:
        return hash(
            tuple([
                hash_expression(item, _seen)
                if isinstance(item, exp.Expr)
                else (hash(item) if type(item) in _HASH_SIMPLE_TYPES else _hash_value(item, _seen))
                for item in value
            ])
        )
    if isinstance(value, dict):
        items = sorted([(k, _hash_value(v, _seen)) for k, v in value.items()])
        return hash(tuple(items))
    if isinstance(value, (list, tuple)):
        return hash(tuple([_hash_value(v, _seen) for v in value]))

    return hash(value)
