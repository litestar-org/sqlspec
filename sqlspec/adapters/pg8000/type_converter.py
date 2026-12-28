"""PostgreSQL OID-to-Arrow type mapping, JSON codecs, and pgvector registration for pg8000."""

import contextlib
from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.adapters.pg8000._typing import Pg8000DatabaseError
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_optional
from sqlspec.utils.serializers._json import from_json, to_json

if TYPE_CHECKING:
    from collections.abc import Callable

__all__ = (
    "JSONB_OID",
    "JSON_OID",
    "PG8000_OID_TOKENS",
    "register_json_codecs",
    "register_pgvector",
    "resolve_column_types",
)

JSON_OID: Final[int] = 114
JSONB_OID: Final[int] = 3802
PG8000_OID_TOKENS: Final[dict[int, str]] = {
    16: "bool",
    17: "binary",
    19: "string",
    20: "int64",
    21: "int16",
    23: "int32",
    25: "string",
    114: "string",
    700: "float32",
    701: "float64",
    1042: "string",
    1043: "string",
    1082: "date",
    1083: "time",
    1114: "timestamp",
    1184: "timestamptz",
    1186: "duration",
    1700: "decimal",
    2950: "string",
    3802: "string",
}

_MIN_PAIR_LEN: Final[int] = 2
_PGVECTOR_OID_QUERY: Final[str] = (
    "SELECT typname, oid FROM pg_type "
    "WHERE oid IN (to_regtype('vector'), to_regtype('halfvec'), to_regtype('sparsevec'))"
)

logger: Final = get_logger(__name__)


def resolve_column_types(description: Any) -> "dict[str, str] | None":
    """Map pg8000 cursor column OIDs to neutral Arrow type tokens.

    Accepts DB-API 7-tuples ``(name, type_oid, ...)`` returned by
    ``pg8000.dbapi.Cursor.description`` as well as column objects exposing
    ``.name`` and ``.type_code`` attributes.

    Args:
        description: Cursor description sequence or ``None``.

    Returns:
        Mapping of column names to neutral Arrow type tokens, or ``None`` when
        ``description`` is empty or contains no recognized OIDs.
    """
    if not description:
        return None
    column_types: dict[str, str] = {}
    for col in description:
        col_name = getattr(col, "name", None)
        type_code = getattr(col, "type_code", None)
        if (col_name is None or type_code is None) and isinstance(col, (tuple, list)) and len(col) >= _MIN_PAIR_LEN:
            if col_name is None:
                col_name = col[0]
            if type_code is None:
                type_code = col[1]
        if not isinstance(col_name, str) or isinstance(type_code, bool) or not isinstance(type_code, int):
            continue
        token = PG8000_OID_TOKENS.get(type_code)
        if token is not None:
            column_types[col_name] = token
    return column_types or None


def register_json_codecs(
    connection: Any,
    *,
    json_serializer: "Callable[[Any], str]" = to_json,
    json_deserializer: "Callable[[str], Any]" = from_json,
) -> None:
    """Register JSON and JSONB input/output codecs on a pg8000 connection.

    In ``pg8000``, ``register_in_adapter(oid, fn)`` decodes PostgreSQL OIDs into
    Python objects and ``register_out_adapter(typ, fn)`` encodes Python values
    into PostgreSQL text.

    Args:
        connection: pg8000 DB-API connection.
        json_serializer: Serializer used to encode Python ``dict`` values.
        json_deserializer: Deserializer used to decode PostgreSQL JSON/JSONB text.
    """
    register_in = getattr(connection, "register_in_adapter", None)
    if callable(register_in):
        register_in(JSON_OID, json_deserializer)
        register_in(JSONB_OID, json_deserializer)
    register_out = getattr(connection, "register_out_adapter", None)
    if callable(register_out):
        register_out(dict, json_serializer)


def register_pgvector(connection: Any) -> None:
    """Lazily register pgvector codecs on a pg8000 DB-API connection.

    Probes PostgreSQL ``pg_type`` using a DB-API cursor rather than
    ``pgvector.pg8000.register_vector`` because ``pgvector`` relies on
    ``pg8000.native.Connection.run()``. Rolls back the implicit transaction when
    ``autocommit`` is disabled so the connection returns to an idle state.

    Args:
        connection: pg8000 DB-API connection.
    """
    pgvector_module = import_optional("pgvector")
    if pgvector_module is None:
        return

    register_in = getattr(connection, "register_in_adapter", None)
    register_out = getattr(connection, "register_out_adapter", None)
    cursor_factory = getattr(connection, "cursor", None)
    if not callable(register_in) or not callable(register_out) or not callable(cursor_factory):
        return

    cursor: Any = None
    rows: Any = ()
    try:
        cursor = cursor_factory()
        cursor.execute(_PGVECTOR_OID_QUERY)
        rows = cursor.fetchall() or ()
    except (ValueError, TypeError, Pg8000DatabaseError) as error:
        if _is_missing_vector_error(error):
            return
        logger.warning("Unexpected error during pgvector registration: %s", error)
        return
    except Exception:
        logger.exception("Failed to register pgvector for pg8000")
        return
    finally:
        if cursor is not None:
            with contextlib.suppress(Exception):
                cursor.close()
        if not getattr(connection, "autocommit", False):
            rollback = getattr(connection, "rollback", None)
            if callable(rollback):
                with contextlib.suppress(Exception):
                    rollback()

    type_info: dict[str, int] = {}
    for row in rows:
        if (
            isinstance(row, (tuple, list))
            and len(row) >= _MIN_PAIR_LEN
            and isinstance(row[0], str)
            and isinstance(row[1], int)
            and not isinstance(row[1], bool)
        ):
            type_info[row[0]] = row[1]

    vector_oid = type_info.get("vector")
    vector_cls = getattr(pgvector_module, "Vector", None)
    if vector_oid is None or vector_cls is None:
        return

    try:
        register_out(vector_cls, _encode_pgvector_text)
        register_in(vector_oid, vector_cls.from_text)

        numpy_module = import_optional("numpy")
        if numpy_module is not None:
            ndarray_cls = getattr(numpy_module, "ndarray", None)
            if ndarray_cls is not None:
                register_out(ndarray_cls, _make_numpy_vector_encoder(vector_cls))

        halfvec_oid = type_info.get("halfvec")
        half_vector_cls = getattr(pgvector_module, "HalfVector", None)
        if halfvec_oid is not None and half_vector_cls is not None:
            register_out(half_vector_cls, _encode_pgvector_text)
            register_in(halfvec_oid, half_vector_cls.from_text)

        sparsevec_oid = type_info.get("sparsevec")
        sparse_vector_cls = getattr(pgvector_module, "SparseVector", None)
        if sparsevec_oid is not None and sparse_vector_cls is not None:
            register_out(sparse_vector_cls, _encode_pgvector_text)
            register_in(sparsevec_oid, sparse_vector_cls.from_text)
    except (ValueError, TypeError, Pg8000DatabaseError) as error:
        if _is_missing_vector_error(error):
            return
        logger.warning("Unexpected error during pgvector registration: %s", error)
    except Exception:
        logger.exception("Failed to register pgvector for pg8000")


def _encode_pgvector_text(value: Any) -> str:
    """Serialize a pgvector value object to PostgreSQL text format."""
    return cast("str", value.to_text())


def _make_numpy_vector_encoder(vector_cls: Any) -> "Callable[[Any], str]":
    """Build an output adapter encoding NumPy arrays via ``pgvector.Vector``."""

    def _encode(value: Any) -> str:
        return cast("str", vector_cls(value).to_text())

    return _encode


def _is_missing_vector_error(error: Exception) -> bool:
    """Return True when an exception indicates pgvector types are absent from the database."""
    if error.args and isinstance(error.args[0], dict):
        payload = error.args[0]
        if payload.get("C") == "42704":
            return True
        raw_message = payload.get("M")
        if isinstance(raw_message, str):
            lowered_payload_msg = raw_message.lower()
            if (
                "vector type not found" in lowered_payload_msg
                or 'type "vector" does not exist' in lowered_payload_msg
                or "vector type does not exist" in lowered_payload_msg
            ):
                return True
    message = str(error).lower()
    return (
        "vector type not found" in message
        or 'type "vector" does not exist' in message
        or "vector type does not exist" in message
    )
