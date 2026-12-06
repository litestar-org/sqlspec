"""PostgreSQL ADK configuration, DDL, identifier, and query helpers for pg8000."""

import contextlib
import re
import struct
from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, Final, Literal, NotRequired, cast

from sqlspec.adapters.pg8000.core import build_postgres_storage_params_sql, extract_error_response
from sqlspec.config import ADKConfig
from sqlspec.core.config_runtime import is_postgres_extension_active, resolve_postgres_extension_state
from sqlspec.core.statement import StatementConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.text import quote_identifier, split_qualified_identifier

if TYPE_CHECKING:
    import datetime as dt
    from collections.abc import Iterator, Sequence

__all__ = (
    "Pg8000ADKConfig",
    "adk_config_from",
    "app_states_table_ddl",
    "atomic_write",
    "decode_json_state",
    "decode_postgres_vector",
    "encode_jsonb",
    "events_query",
    "events_table_ddl",
    "format_ddl_identifier",
    "format_dml_identifier",
    "is_undefined_table_error",
    "memory_table_ddl",
    "metadata_table_ddl",
    "postgres_event_index_statements",
    "postgres_memory_extensions",
    "postgres_memory_index_statements",
    "postgres_session_index_statements",
    "refresh_pg8000_config_extension_flags",
    "rollback_if_needed",
    "scope_where_clause",
    "scoped_state_queries",
    "session_list_query",
    "sessions_table_ddl",
    "user_states_table_ddl",
)

_SIMPLE_LOWER_IDENTIFIER: Final[re.Pattern[str]] = re.compile(r"\A[a-z_][a-z0-9_]*\Z")
_PGVECTOR_BINARY_HEADER_BYTES: Final[int] = 4
_PGVECTOR_FLOAT32_BYTES: Final[int] = 4
_UNDEFINED_TABLE_SQLSTATE: Final[str] = "42P01"

_ADK_SESSIONS_TABLE_DDL_TEMPLATE: Final[str] = ",\n            {0}"

_ADK_SESSIONS_TABLE_DDL_TEMPLATE_2: Final[str] = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            id VARCHAR(128) PRIMARY KEY,\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL{1},\n"
    "            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,\n"
    "            create_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
    "        ){2};\n"
    "\n"
    "        {3}\n"
    "        "
)

_ADK_EVENTS_TABLE_DDL_TEMPLATE: Final[str] = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            id VARCHAR(128) PRIMARY KEY,\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL,\n"
    "            session_id VARCHAR(128) NOT NULL,\n"
    "            invocation_id VARCHAR(256),\n"
    "            timestamp TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            event_data JSONB NOT NULL{1},\n"
    "            FOREIGN KEY (session_id) REFERENCES {2}(id) ON DELETE CASCADE\n"
    "        ){3};\n"
    "\n"
    "        {4}\n"
    "        "
)

_ADK_APP_STATES_TABLE_DDL_TEMPLATE: Final[str] = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            app_name VARCHAR(128) PRIMARY KEY,\n"
    "            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,\n"
    "            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP\n"
    "        ){1};\n"
    "        "
)

_ADK_USER_STATES_TABLE_DDL_TEMPLATE: Final[str] = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL,\n"
    "            state JSONB NOT NULL DEFAULT '{{}}'::jsonb,\n"
    "            update_time TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            PRIMARY KEY (app_name, user_id)\n"
    "        ){1};\n"
    "        "
)

_ADK_METADATA_TABLE_DDL_TEMPLATE: Final[str] = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            key VARCHAR(128) PRIMARY KEY,\n"
    "            value VARCHAR(512) NOT NULL\n"
    "        );\n"
    "        "
)

_ADK_MEMORY_TABLE_DDL_TEMPLATE_2: Final[str] = (
    "\n"
    "        CREATE TABLE IF NOT EXISTS {0} (\n"
    "            id VARCHAR(128) PRIMARY KEY,\n"
    "            session_id VARCHAR(128) NOT NULL,\n"
    "            app_name VARCHAR(128) NOT NULL,\n"
    "            user_id VARCHAR(128) NOT NULL,\n"
    "            scope VARCHAR(16) NOT NULL DEFAULT 'user',\n"
    "            event_id VARCHAR(128) NOT NULL,\n"
    "            author VARCHAR(256){1},\n"
    "            timestamp TIMESTAMPTZ NOT NULL,\n"
    "            embedding VECTOR({2}),\n"
    "            content_json JSONB NOT NULL,\n"
    "            content_text TEXT NOT NULL,\n"
    "            metadata_json JSONB,\n"
    "            inserted_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,\n"
    "            UNIQUE (app_name, user_id, event_id)\n"
    "        );\n"
    "\n"
    "        {3}\n"
    "        "
)


class Pg8000ADKConfig(ADKConfig):
    """Pg8000-specific ADK extension settings.

    Use these keys inside ``extension_config["adk"]`` with the pg8000 ADK stores.
    """

    enable_event_generated_columns: NotRequired[bool]
    """Create PostgreSQL generated columns and indexes for common ADK event JSON paths."""

    enable_covering_indexes: NotRequired[bool]
    """Add PostgreSQL INCLUDE columns to ADK event replay indexes."""

    fillfactor: NotRequired[int]
    """Table fillfactor. Defaults to 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Optional event-table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Optional event-table autovacuum analyze scale factor."""

    vector_index_type: NotRequired[Literal["hnsw", "ivfflat", "scann"]]
    """Vector index algorithm for memory embeddings ('hnsw', 'ivfflat', 'scann'). Default: 'hnsw'."""

    vector_dimensions: NotRequired[int]
    """Dimensionality of embedding vectors (e.g. 768 for gemini-embedding-001 with MRL). Default: 768."""

    enable_bm25: NotRequired[bool]
    """Enable native BM25 full-text indexing. Requires the pg_textsearch extension. Default: False."""

    scann_num_leaves: NotRequired[int]
    """Number of partition leaves (clusters) for ScaNN tree quantization. Default: 100."""

    scann_quantizer: NotRequired[str]
    """Quantization method for ScaNN index ('SQ8', 'FP32'). Default: 'SQ8'."""


def format_ddl_identifier(table_name: str) -> str:
    """Format a potentially qualified table name for DDL matching PostgreSQL folding rules.

    Args:
        table_name: Unqualified or schema-qualified PostgreSQL table name.

    Returns:
        DDL-safe identifier with simple lowercase segments unquoted and mixed-case
        or special segments double-quoted.
    """
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=False)
    if not parts:
        return quote_identifier(table_name)
    return ".".join(_format_identifier_part(part) for part in parts)


def format_dml_identifier(table_name: str) -> str:
    """Format a potentially qualified table name with every segment double-quoted for DML.

    Args:
        table_name: Unqualified or schema-qualified PostgreSQL table name.

    Returns:
        DML-safe identifier with every segment quoted via ``quote_identifier`` and joined by ``"."``.
    """
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=False)
    if not parts:
        return quote_identifier(table_name)
    return ".".join(quote_identifier(part) for part in parts)


def encode_jsonb(value: Any) -> "str | None":
    """Serialize a Python value for binding into a PostgreSQL ``%s::jsonb`` parameter.

    Already-serialized JSON strings pass through unchanged without double-encoding.

    Args:
        value: ``None``, a pre-serialized JSON string, or a JSON-serializable Python value.

    Returns:
        JSON string representation, or ``None`` when ``value`` is ``None``.
    """
    if value is None:
        return None
    if isinstance(value, str):
        return value
    return to_json(value)


def decode_json_state(raw: Any) -> "dict[str, Any]":
    """Normalize a PostgreSQL JSONB state value into a Python dictionary.

    Args:
        raw: Raw state value returned by pg8000 (``str``, ``Mapping``, or other).

    Returns:
        Dictionary representation of the decoded JSON object, or an empty dict.
    """
    if isinstance(raw, str):
        decoded = from_json(raw)
        return dict(decoded) if isinstance(decoded, Mapping) else {}
    if isinstance(raw, Mapping):
        return dict(raw)
    return {}


def decode_postgres_vector(raw_embedding: Any) -> "list[float] | None":
    """Normalize a PostgreSQL ``vector`` column value into ``list[float]``.

    Supports ``None``, pgvector binary wire payloads (big-endian ``>hh`` header
    followed by ``>{dim}f`` float32 elements), UTF-8 text payloads such as
    ``"[0.1, 0.2]"`` or ``"[]"``, objects exposing ``.to_list()``, and numeric sequences.

    Args:
        raw_embedding: Raw embedding value returned by pg8000.

    Returns:
        Decoded list of floats, or ``None`` if input is ``None``.
    """
    if raw_embedding is None:
        return None
    if isinstance(raw_embedding, (bytes, bytearray, memoryview)):
        buf = bytes(raw_embedding)
        if len(buf) >= _PGVECTOR_BINARY_HEADER_BYTES:
            dim, unused = struct.unpack_from(">hh", buf, 0)
            if unused == 0 and dim >= 0 and len(buf) == _PGVECTOR_BINARY_HEADER_BYTES + _PGVECTOR_FLOAT32_BYTES * dim:
                return list(struct.unpack_from(f">{dim}f", buf, _PGVECTOR_BINARY_HEADER_BYTES))
        raw_embedding = buf.decode("utf-8")
    if isinstance(raw_embedding, str):
        stripped = raw_embedding.strip().strip("[]").strip()
        if not stripped:
            return []
        return [float(part) for part in stripped.split(",") if part.strip()]
    to_list_fn = getattr(raw_embedding, "to_list", None)
    if callable(to_list_fn):
        return [float(v) for v in cast("Sequence[Any]", to_list_fn())]
    return [float(v) for v in raw_embedding]


def is_undefined_table_error(exc: BaseException) -> bool:
    """Return ``True`` when ``exc`` indicates PostgreSQL SQLSTATE ``42P01`` (undefined table).

    Inspects pg8000 ErrorResponse dictionaries (``exc.args[0]["C"]``), an explicit
    ``sqlstate`` attribute, and finally missing-relation error text when no
    conflicting SQLSTATE is attached, avoiding false positives on ``42703``
    undefined-column errors.

    Args:
        exc: Exception raised during PostgreSQL query execution.

    Returns:
        ``True`` if the exception denotes a missing relation, otherwise ``False``.
    """
    response = extract_error_response(exc)
    sqlstate = response.get("C")
    if sqlstate:
        return sqlstate == _UNDEFINED_TABLE_SQLSTATE
    attr_sqlstate = getattr(exc, "sqlstate", None)
    if isinstance(attr_sqlstate, str) and attr_sqlstate:
        return attr_sqlstate == _UNDEFINED_TABLE_SQLSTATE
    error_msg = str(exc).lower()
    if "42p01" in error_msg:
        return True
    if "42703" in error_msg or "of relation" in error_msg:
        return False
    return "relation" in error_msg and "does not exist" in error_msg


def rollback_if_needed(conn: Any) -> None:
    """Roll back a non-autocommit connection, suppressing secondary rollback errors.

    Args:
        conn: pg8000 connection instance or compatible test double.
    """
    if getattr(conn, "autocommit", False):
        return
    rollback = getattr(conn, "rollback", None)
    if callable(rollback):
        with contextlib.suppress(Exception):
            rollback()


@contextlib.contextmanager
def atomic_write(conn: Any) -> "Iterator[None]":
    """Execute multi-statement writes atomically, temporarily suspending autocommit if enabled.

    When ``conn.autocommit`` is ``True``, disables autocommit for the block, commits on
    normal exit, rolls back on exception, and restores ``conn.autocommit = True`` on exit.
    When ``conn.autocommit`` is ``False``, commits on normal exit and rolls back on exception.

    Args:
        conn: pg8000 connection instance or compatible test double.

    Yields:
        Control to the multi-statement write block inside the transaction.
    """
    was_autocommit = bool(getattr(conn, "autocommit", False))
    if was_autocommit:
        conn.autocommit = False
    try:
        yield
        conn.commit()
    except BaseException:
        rollback_if_needed(conn)
        raise
    finally:
        if was_autocommit:
            conn.autocommit = True


def adk_config_from(config: Any) -> Pg8000ADKConfig:
    """Return pg8000 ADK extension settings from ``config.extension_config["adk"]``.

    Args:
        config: Database configuration exposing an optional ``extension_config`` mapping.

    Returns:
        Pg8000 ADK configuration dictionary, or an empty dictionary when unset.
    """
    extension_config = getattr(config, "extension_config", {})
    if not isinstance(extension_config, dict):
        return {}
    adk_config = extension_config.get("adk", {})
    if not isinstance(adk_config, dict):
        return {}
    return cast("Pg8000ADKConfig", adk_config)


def sessions_table_ddl(session_table: str, owner_id_column_ddl: "str | None", adk_config: Pg8000ADKConfig) -> str:
    """Build PostgreSQL DDL for the ADK sessions table and companion indexes.

    Args:
        session_table: Unqualified or schema-qualified sessions table name.
        owner_id_column_ddl: Optional owner ID column DDL fragment.
        adk_config: Pg8000 ADK extension configuration mapping.

    Returns:
        Complete PostgreSQL DDL script for the sessions table and its indexes.
    """
    owner_id_line = _ADK_SESSIONS_TABLE_DDL_TEMPLATE.format(owner_id_column_ddl) if owner_id_column_ddl else ""
    indexes_sql = "\n        ".join(postgres_session_index_statements(session_table))
    return _ADK_SESSIONS_TABLE_DDL_TEMPLATE_2.format(
        format_ddl_identifier(session_table),
        owner_id_line,
        build_postgres_storage_params_sql(adk_config, default_fillfactor=80, section="adk"),
        indexes_sql,
    )


def events_table_ddl(events_table: str, session_table: str, adk_config: Pg8000ADKConfig) -> str:
    """Build PostgreSQL DDL for the ADK events table and companion indexes.

    Args:
        events_table: Unqualified or schema-qualified events table name.
        session_table: Referenced sessions table name.
        adk_config: Pg8000 ADK extension configuration mapping.

    Returns:
        Complete PostgreSQL DDL script for the events table and its indexes.
    """
    generated_columns, _ = _postgres_event_ddl_options(adk_config)
    indexes_sql = "\n        ".join(postgres_event_index_statements(adk_config, events_table))
    return _ADK_EVENTS_TABLE_DDL_TEMPLATE.format(
        format_ddl_identifier(events_table),
        generated_columns,
        format_ddl_identifier(session_table),
        build_postgres_storage_params_sql(adk_config, include_autovacuum=True, default_fillfactor=80, section="adk"),
        indexes_sql,
    )


def app_states_table_ddl(app_state_table: str, adk_config: Pg8000ADKConfig) -> str:
    """Build PostgreSQL DDL for the ADK application state table.

    Args:
        app_state_table: Unqualified or schema-qualified app state table name.
        adk_config: Pg8000 ADK extension configuration mapping.

    Returns:
        PostgreSQL ``CREATE TABLE`` statement for application-scoped state.
    """
    return _ADK_APP_STATES_TABLE_DDL_TEMPLATE.format(
        format_ddl_identifier(app_state_table),
        build_postgres_storage_params_sql(adk_config, default_fillfactor=80, section="adk"),
    )


def user_states_table_ddl(user_state_table: str, adk_config: Pg8000ADKConfig) -> str:
    """Build PostgreSQL DDL for the ADK user state table.

    Args:
        user_state_table: Unqualified or schema-qualified user state table name.
        adk_config: Pg8000 ADK extension configuration mapping.

    Returns:
        PostgreSQL ``CREATE TABLE`` statement for user-scoped state.
    """
    return _ADK_USER_STATES_TABLE_DDL_TEMPLATE.format(
        format_ddl_identifier(user_state_table),
        build_postgres_storage_params_sql(adk_config, default_fillfactor=80, section="adk"),
    )


def metadata_table_ddl(metadata_table: str) -> str:
    """Build PostgreSQL DDL for the ADK internal metadata table.

    Args:
        metadata_table: Unqualified or schema-qualified metadata table name.

    Returns:
        PostgreSQL ``CREATE TABLE`` statement for ADK metadata.
    """
    return _ADK_METADATA_TABLE_DDL_TEMPLATE.format(format_ddl_identifier(metadata_table))


def memory_table_ddl(
    memory_table: str,
    owner_id_column_ddl: "str | None",
    vector_dimensions: int,
    *,
    use_fts: bool,
    enable_bm25: bool,
    vector_index_type: str,
    scann_num_leaves: int,
    scann_quantizer: str,
) -> str:
    """Build PostgreSQL DDL for the ADK memory table and companion indexes.

    Args:
        memory_table: Unqualified or schema-qualified memory table name.
        owner_id_column_ddl: Optional owner ID column DDL fragment.
        vector_dimensions: Embedding vector dimensionality for ``VECTOR(n)``.
        use_fts: Whether to include a PostgreSQL GIN full-text index.
        enable_bm25: Whether to include a ``pg_textsearch`` BM25 index.
        vector_index_type: Vector index algorithm (``'hnsw'``, ``'ivfflat'``, or ``'scann'``).
        scann_num_leaves: Partition leaf count for ScaNN indexes.
        scann_quantizer: Quantizer algorithm for ScaNN indexes (``'SQ8'`` or ``'FP32'``).

    Returns:
        Complete PostgreSQL DDL script for the memory table and its indexes.
    """
    owner_id_line = _ADK_SESSIONS_TABLE_DDL_TEMPLATE.format(owner_id_column_ddl) if owner_id_column_ddl else ""
    indexes_sql = "\n        ".join(
        postgres_memory_index_statements(
            memory_table, use_fts, enable_bm25, vector_index_type, scann_num_leaves, scann_quantizer
        )
    )
    return _ADK_MEMORY_TABLE_DDL_TEMPLATE_2.format(
        format_ddl_identifier(memory_table), owner_id_line, vector_dimensions, indexes_sql
    )


def postgres_session_index_statements(session_table: str) -> list[str]:
    """Return guarded companion index DDL statements for the ADK session table.

    Args:
        session_table: Unqualified or schema-qualified sessions table name.

    Returns:
        List of ``CREATE INDEX IF NOT EXISTS`` statements.
    """
    session_sql = format_ddl_identifier(session_table)
    idx_app_user = _format_ddl_index_name(session_table, "app_user")
    idx_update_time = _format_ddl_index_name(session_table, "update_time")
    idx_state = _format_ddl_index_name(session_table, "state")
    return [
        f"CREATE INDEX IF NOT EXISTS {idx_app_user} ON {session_sql}(app_name, user_id);",
        f"CREATE INDEX IF NOT EXISTS {idx_update_time} ON {session_sql}(update_time DESC);",
        f"CREATE INDEX IF NOT EXISTS {idx_state} ON {session_sql} USING GIN (state) WHERE state != '{{}}'::jsonb;",
    ]


def postgres_event_index_statements(adk_config: Pg8000ADKConfig, events_table: str) -> list[str]:
    """Return guarded companion index DDL statements for the ADK events table.

    Args:
        adk_config: Pg8000 ADK extension configuration mapping.
        events_table: Unqualified or schema-qualified events table name.

    Returns:
        List of ``CREATE INDEX IF NOT EXISTS`` statements.
    """
    _, covering_columns = _postgres_event_ddl_options(adk_config)
    events_sql = format_ddl_identifier(events_table)
    idx_session = _format_ddl_index_name(events_table, "session")
    idx_app_timestamp = _format_ddl_index_name(events_table, "app_timestamp")
    indexes = [
        f"CREATE INDEX IF NOT EXISTS {idx_session} ON {events_sql}(session_id, timestamp ASC){covering_columns};",
        f"CREATE INDEX IF NOT EXISTS {idx_app_timestamp} ON {events_sql}(app_name, timestamp ASC);",
    ]
    if adk_config.get("enable_event_generated_columns", False):
        idx_author_gc = _format_ddl_index_name(events_table, "author_gc")
        idx_node_path_gc = _format_ddl_index_name(events_table, "node_path_gc")
        indexes.extend([
            f"CREATE INDEX IF NOT EXISTS {idx_author_gc} ON {events_sql}(session_id, author_gc, timestamp ASC);",
            f"CREATE INDEX IF NOT EXISTS {idx_node_path_gc} ON {events_sql}(session_id, node_path_gc, timestamp ASC);",
        ])
    return indexes


def postgres_memory_index_statements(
    memory_table: str,
    use_fts: bool,
    enable_bm25: bool,
    vector_index_type: str,
    scann_num_leaves: int,
    scann_quantizer: str,
) -> list[str]:
    """Return guarded companion index DDL statements for the ADK memory table.

    Args:
        memory_table: Unqualified or schema-qualified memory table name.
        use_fts: Whether to include a PostgreSQL GIN full-text index.
        enable_bm25: Whether to include a ``pg_textsearch`` BM25 index.
        vector_index_type: Vector index algorithm (``'hnsw'``, ``'ivfflat'``, or ``'scann'``).
        scann_num_leaves: Partition leaf count for ScaNN indexes.
        scann_quantizer: Quantizer algorithm for ScaNN indexes (``'SQ8'`` or ``'FP32'``).

    Returns:
        List of ``CREATE INDEX IF NOT EXISTS`` statements.

    Raises:
        ImproperConfigurationError: If ``vector_index_type``, ``scann_num_leaves``,
            or ``scann_quantizer`` is invalid.
    """
    memory_sql = format_ddl_identifier(memory_table)
    idx_app_scope = _format_ddl_index_name(memory_table, "app_scope_user_time")
    idx_scope = _format_ddl_index_name(memory_table, "scope")
    idx_session = _format_ddl_index_name(memory_table, "session")
    indexes: list[str] = [
        f"CREATE INDEX IF NOT EXISTS {idx_app_scope} ON {memory_sql}(app_name, scope, user_id, timestamp DESC);",
        f"CREATE INDEX IF NOT EXISTS {idx_scope} ON {memory_sql}(app_name, scope);",
        f"CREATE INDEX IF NOT EXISTS {idx_session} ON {memory_sql}(session_id);",
    ]

    if use_fts:
        idx_fts = _format_ddl_index_name(memory_table, "fts")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_fts} ON {memory_sql} USING GIN (to_tsvector('english', content_text));"
        )

    if enable_bm25:
        idx_bm25 = _format_ddl_index_name(memory_table, "bm25")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_bm25} ON {memory_sql} USING bm25 (content_text) WITH (text_config='english');"
        )

    if vector_index_type == "scann":
        if not isinstance(scann_num_leaves, int) or isinstance(scann_num_leaves, bool) or scann_num_leaves <= 0:
            msg = "extension_config['adk']['scann_num_leaves'] must be a positive integer"
            raise ImproperConfigurationError(msg)
        if scann_quantizer not in {"SQ8", "FP32"}:
            msg = "extension_config['adk']['scann_quantizer'] must be 'SQ8' or 'FP32'"
            raise ImproperConfigurationError(msg)
        idx_scann = _format_ddl_index_name(memory_table, "scann")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_scann} ON {memory_sql} USING scann (embedding) WITH (num_leaves = {scann_num_leaves}, quantizer = '{scann_quantizer}');"
        )
    elif vector_index_type == "ivfflat":
        idx_ivfflat = _format_ddl_index_name(memory_table, "ivfflat")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_ivfflat} ON {memory_sql} USING ivfflat (embedding vector_cosine_ops);"
        )
    elif vector_index_type == "hnsw":
        idx_hnsw = _format_ddl_index_name(memory_table, "hnsw")
        indexes.append(
            f"CREATE INDEX IF NOT EXISTS {idx_hnsw} ON {memory_sql} USING hnsw (embedding vector_cosine_ops);"
        )
    else:
        msg = f"Invalid vector_index_type '{vector_index_type}'. Must be one of: hnsw, ivfflat, scann"
        raise ImproperConfigurationError(msg)

    return indexes


def postgres_memory_extensions(*, enable_bm25: bool) -> list[tuple[str, str]]:
    """Return PostgreSQL extension name and DDL pairs required by ADK memory.

    Args:
        enable_bm25: Whether ``pg_textsearch`` is required in addition to ``vector``.

    Returns:
        List of ``(extension_name, create_extension_ddl)`` tuples.
    """
    extensions = [("vector", "CREATE EXTENSION IF NOT EXISTS vector")]
    if enable_bm25:
        extensions.append(("pg_textsearch", "CREATE EXTENSION IF NOT EXISTS pg_textsearch"))
    return extensions


def refresh_pg8000_config_extension_flags(config: Any, installed_extensions: set[str]) -> bool:
    """Refresh cached PostgreSQL extension flags on a ``Pg8000Config`` instance.

    Args:
        config: ``Pg8000Config`` instance (or compatible test double).
        installed_extensions: Set of newly installed PostgreSQL extension names.

    Returns:
        ``True`` if ``pgvector`` is active after refreshing extension state, otherwise ``False``.
    """
    statement_config = getattr(config, "statement_config", None)
    driver_features = getattr(config, "driver_features", None)
    if not isinstance(statement_config, StatementConfig) or not isinstance(driver_features, dict):
        return False

    detected = set(installed_extensions)
    existing_active = driver_features.get("active_extensions")
    if isinstance(existing_active, (set, frozenset, list, tuple)):
        detected.update(str(ext) for ext in existing_active)

    base_stmt_cfg = (
        statement_config.replace(dialect="postgres")
        if statement_config.dialect in {"pgvector", "pg_textsearch", "paradedb"}
        else statement_config
    )
    config.statement_config, config._pgvector_available, config._paradedb_available = resolve_postgres_extension_state(
        base_stmt_cfg, driver_features, detected
    )
    config._pg_textsearch_available = is_postgres_extension_active(driver_features, "pg_textsearch")
    config._pg_textsearch_probe_error = None
    return bool(config._pgvector_available)


def session_list_query(
    session_table: str,
    app_name: str,
    user_id: "str | None",
    column: str,
    direction: str,
    limit: "int | None",
    offset: int,
) -> "tuple[str, tuple[Any, ...]]":
    """Build the bounded ADK session-list query and parameter tuple.

    Args:
        session_table: Unqualified or schema-qualified sessions table name.
        app_name: Application namespace filter.
        user_id: Optional user identifier filter.
        column: Normalized sort column (``'create_time'`` or ``'update_time'``).
        direction: Normalized sort direction (``'ASC'`` or ``'DESC'``).
        limit: Optional page size limit.
        offset: Pagination offset used when ``limit`` is provided.

    Returns:
        Tuple of ``(sql, params)``.
    """
    params: list[Any] = [app_name]
    user_filter = ""
    if user_id is not None:
        params.append(user_id)
        user_filter = " AND user_id = %s"

    page_clause = ""
    if limit is not None:
        params.extend((limit, offset))
        page_clause = " LIMIT %s OFFSET %s"

    column_sql = "create_time" if column == "create_time" else "update_time"
    direction_sql = "DESC" if direction == "DESC" else "ASC"
    table_sql = format_dml_identifier(session_table)

    query = (
        "\n"
        "    SELECT id, app_name, user_id, state, create_time, update_time\n"
        f"    FROM {table_sql}\n"
        f"    WHERE app_name = %s{user_filter}\n"
        f"    ORDER BY {column_sql} {direction_sql}, id {direction_sql}{page_clause}\n"
        "    "
    )
    return query, tuple(params)


def events_query(
    events_table: str,
    session_table: str,
    app_name: str,
    user_id: str,
    session_id: str,
    after_timestamp: "dt.datetime | None",
    limit: "int | None",
) -> "tuple[str, tuple[Any, ...]]":
    """Build the parameterized ADK session events query and parameter tuple.

    Args:
        events_table: Unqualified or schema-qualified events table name.
        session_table: Unqualified or schema-qualified sessions table name.
        app_name: Application namespace filter.
        user_id: User identifier filter.
        session_id: Session identifier filter.
        after_timestamp: Optional lower bound for ``e.timestamp``.
        limit: Optional maximum row count (orders descending when set).

    Returns:
        Tuple of ``(sql, params)``.
    """
    where_clauses = ["s.app_name = %s", "s.user_id = %s", "s.id = %s"]
    params: list[Any] = [app_name, user_id, session_id]

    if after_timestamp is not None:
        where_clauses.append("e.timestamp > %s")
        params.append(after_timestamp)

    where_clause = " AND ".join(where_clauses)
    if limit is not None:
        order_clause = "ORDER BY e.timestamp DESC, e.id DESC LIMIT %s"
        params.append(limit)
    else:
        order_clause = "ORDER BY e.timestamp ASC, e.id ASC"

    events_sql = format_dml_identifier(events_table)
    session_sql = format_dml_identifier(session_table)
    query = (
        "\n"
        "        SELECT e.id, e.session_id, e.invocation_id, e.timestamp, e.event_data, s.app_name, s.user_id\n"
        f"        FROM {events_sql} e\n"
        f"        JOIN {session_sql} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id\n"
        f"        WHERE {where_clause}\n"
        f"        {order_clause}\n"
        "        "
    )
    return query, tuple(params)


def scoped_state_queries(table: str, key_columns: "tuple[str, ...]") -> "tuple[str, str, str, str]":
    """Build parameterized pg8000 queries for reading, ensuring, locking, and updating scoped state.

    JSONB state placeholders use ``%s::jsonb`` for pg8000 text-to-JSONB binding compatibility.

    Args:
        table: Unqualified or schema-qualified scoped state table name.
        key_columns: Primary key column names identifying a state row.

    Returns:
        Tuple of ``(select_sql, ensure_sql, lock_sql, update_sql)``.
    """
    table_sql = format_dml_identifier(table)
    where_clause = " AND ".join(f"{quote_identifier(col)} = %s" for col in key_columns)
    cols = ", ".join([
        *(quote_identifier(col) for col in key_columns),
        quote_identifier("state"),
        quote_identifier("update_time"),
    ])
    placeholders = ", ".join([*("%s" for _ in key_columns), "%s::jsonb"])
    conflict_cols = ", ".join(quote_identifier(col) for col in key_columns)

    select_sql = f"SELECT state FROM {table_sql} WHERE {where_clause}"
    ensure_sql = (
        f"INSERT INTO {table_sql} ({cols}) VALUES ({placeholders}, CURRENT_TIMESTAMP) "
        f"ON CONFLICT ({conflict_cols}) DO NOTHING"
    )
    lock_sql = f"SELECT state FROM {table_sql} WHERE {where_clause} FOR UPDATE"
    update_sql = f"UPDATE {table_sql} SET state = %s::jsonb, update_time = CURRENT_TIMESTAMP WHERE {where_clause}"
    return select_sql, ensure_sql, lock_sql, update_sql


def scope_where_clause(
    app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
) -> "tuple[str, tuple[Any, ...]]":
    """Build the SQL ``WHERE`` fragment and parameters for ADK memory scope filtering.

    Args:
        app_name: Application namespace.
        user_id: User identifier.
        scope_filter: Requested scope filter (``'all'``, ``'user'``, or ``'app'``).

    Returns:
        Tuple of ``(where_sql, params)``.
    """
    if scope_filter == "all":
        return "app_name = %s AND ((scope = 'user' AND user_id = %s) OR scope = 'app')", (app_name, user_id)
    if scope_filter == "user":
        return "app_name = %s AND scope = 'user' AND user_id = %s", (app_name, user_id)
    return "app_name = %s AND scope = 'app'", (app_name,)


def _format_ddl_index_name(table_name: str, suffix: str) -> str:
    parts = split_qualified_identifier(table_name, quote_chars='"', allow_bracket_quotes=False)
    slug = "_".join(parts) if parts else table_name.replace(".", "_")
    return _format_identifier_part(f"idx_{slug}_{suffix}")


def _format_identifier_part(part: str) -> str:
    if _SIMPLE_LOWER_IDENTIFIER.fullmatch(part) is not None:
        return part
    return quote_identifier(part)


def _postgres_event_ddl_options(adk_config: Pg8000ADKConfig) -> "tuple[str, str]":
    generated_columns = ""
    if adk_config.get("enable_event_generated_columns", False):
        generated_columns = (
            ",\n"
            "            author_gc VARCHAR(256) GENERATED ALWAYS AS (event_data->>'author') STORED,\n"
            "            node_path_gc TEXT GENERATED ALWAYS AS (event_data->'node_info'->>'path') STORED"
        )

    covering_columns = ""
    if adk_config.get("enable_covering_indexes", False):
        covering_columns = " INCLUDE (invocation_id)"

    return generated_columns, covering_columns
