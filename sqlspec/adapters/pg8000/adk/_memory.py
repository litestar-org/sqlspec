"""Pg8000 ADK memory store for PostgreSQL vector, FTS, and BM25 search."""

from collections.abc import Mapping
from typing import TYPE_CHECKING, Any, ClassVar, Literal

from sqlspec.adapters.pg8000.adk._sql import (
    decode_json_state,
    decode_postgres_vector,
    encode_jsonb,
    format_ddl_identifier,
    format_dml_identifier,
    is_undefined_table_error,
    memory_table_ddl,
    postgres_memory_extensions,
    postgres_memory_index_statements,
    refresh_pg8000_config_extension_flags,
    rollback_if_needed,
    scope_where_clause,
)
from sqlspec.adapters.pg8000.type_converter import register_pgvector
from sqlspec.core.config_runtime import is_postgres_extension_active
from sqlspec.exceptions import ImproperConfigurationError, MigrationError, SQLSpecError
from sqlspec.extensions.adk.memory.store import BaseSyncADKMemoryStore
from sqlspec.utils.logging import get_logger
from sqlspec.utils.text import quote_identifier

if TYPE_CHECKING:
    from collections.abc import Sequence

    from sqlspec.adapters.pg8000.config import Pg8000Config
    from sqlspec.extensions.adk.memory._types import StoredMemory

__all__ = ("Pg8000ADKMemoryStore",)

logger = get_logger("sqlspec.adapters.pg8000.adk.memory")


class Pg8000ADKMemoryStore(BaseSyncADKMemoryStore["Pg8000Config"]):
    """PostgreSQL ADK memory store backed by the synchronous pg8000 driver.

    Supports pgvector similarity search, pg_textsearch BM25 hybrid reciprocal
    rank fusion, PostgreSQL full-text search, and simple substring fallback.
    """

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pg8000"
    _max_table_name_parts: ClassVar[int] = 2

    def __init__(self, config: "Pg8000Config", *, read_config: "Pg8000Config | None" = None) -> None:
        """Initialize the pg8000 ADK memory store.

        Args:
            config: Pg8000 database configuration.
            read_config: Optional compatible configuration for pure reads.
        """
        super().__init__(config, read_config=read_config)

    def create_tables(self) -> None:
        """Create the memory table and companion indexes if they do not exist."""
        if not self._enabled:
            return

        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        with self._config.provide_session() as driver:
            if self._enable_bm25:
                self._ensure_pg_textsearch_available()
            driver.execute_script(self._memory_table_ddl())
            driver.commit()

    def prepare_reconcile_sync(self, driver: Any) -> None:
        """Validate memory index settings and install PostgreSQL extensions before target DDL.

        Args:
            driver: Active synchronous pg8000 migration driver.

        Raises:
            ImproperConfigurationError: If vector index settings are invalid.
            MigrationError: If installing a required PostgreSQL extension fails.
        """
        if not self._enabled:
            return
        postgres_memory_index_statements(
            self._memory_table,
            self._use_fts,
            self._enable_bm25,
            self._vector_index_type,
            self._scann_num_leaves,
            self._scann_quantizer,
        )
        for ext_name, statement in postgres_memory_extensions(enable_bm25=self._enable_bm25):
            try:
                driver.execute_script(statement)
            except SQLSpecError as exc:
                msg = f"Failed to install required PostgreSQL extension '{ext_name}' during ADK reconciliation: {exc}"
                raise MigrationError(msg) from exc

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Ensure memory companion indexes exist on the migration driver without committing.

        Args:
            driver: Active synchronous pg8000 migration driver.
        """
        if not self._enabled:
            return
        for statement in postgres_memory_index_statements(
            self._memory_table,
            self._use_fts,
            self._enable_bm25,
            self._vector_index_type,
            self._scann_num_leaves,
            self._scann_quantizer,
        ):
            driver.execute_script(statement)

    def finalize_reconcile_sync(self, driver: Any) -> None:
        """Refresh Pg8000Config extension flags and register pgvector codecs after DDL succeeds.

        Args:
            driver: Active synchronous pg8000 migration driver.
        """
        if not self._enabled:
            return
        installed = {name for name, _ in postgres_memory_extensions(enable_bm25=self._enable_bm25)}
        pgvector_ready = refresh_pg8000_config_extension_flags(self._config, installed)
        connection = getattr(driver, "connection", None)
        if pgvector_ready and connection is not None:
            register_pgvector(connection)

    def insert_memory_entries(self, entries: "list[StoredMemory]", owner_id: "object | None" = None) -> int:
        """Bulk insert memory entries deduplicated by ``(app_name, user_id, event_id)``.

        Args:
            entries: Memory records to persist.
            owner_id: Optional owner identifier bound when ``owner_id_column`` is configured.

        Returns:
            Number of newly inserted rows.

        Raises:
            RuntimeError: If the memory store is disabled.
        """
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        if not entries:
            return 0

        table_sql = format_dml_identifier(self._memory_table)
        if self._owner_id_column_name:
            owner_col_sql = quote_identifier(self._owner_id_column_name)
            query = f"""
            INSERT INTO {table_sql} (
                id, session_id, app_name, user_id, scope, event_id, author,
                {owner_col_sql}, timestamp, embedding, content_json, content_text,
                metadata_json, inserted_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s::float8[]::vector, %s::jsonb, %s, %s::jsonb, %s
            )
            ON CONFLICT DO NOTHING
            """
        else:
            query = f"""
            INSERT INTO {table_sql} (
                id, session_id, app_name, user_id, scope, event_id, author,
                timestamp, embedding, content_json, content_text, metadata_json, inserted_at
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s, %s::float8[]::vector, %s::jsonb, %s, %s::jsonb, %s
            )
            ON CONFLICT DO NOTHING
            """

        inserted_count = 0
        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                for entry in entries:
                    if self._owner_id_column_name:
                        cur.execute(query, _build_insert_params_with_owner(entry, owner_id))
                    else:
                        cur.execute(query, _build_insert_params(entry))
                    if cur.rowcount and cur.rowcount > 0:
                        inserted_count += cur.rowcount
                conn.commit()
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()

        return inserted_count

    def search_entries(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: "int | None" = None,
        scope_filter: Literal["all", "user", "app"] = "all",
        embedding: "Sequence[float] | None" = None,
    ) -> "list[StoredMemory]":
        """Search memory entries using hybrid RRF, vector similarity, FTS, or ILIKE matching.

        Args:
            query: Text search query string.
            app_name: Application namespace filter.
            user_id: User identifier filter.
            limit: Maximum results to return; defaults to ``max_results``.
            scope_filter: Scope restriction (``'all'``, ``'user'``, or ``'app'``).
            embedding: Optional dense embedding vector for semantic search.

        Returns:
            Matching ``StoredMemory`` records, or an empty list when the table does
            not exist or the query is blank without an embedding.

        Raises:
            RuntimeError: If the memory store is disabled.
        """
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        has_query = bool(query and query.strip())
        if not has_query and embedding is None:
            return []

        effective_limit = limit if limit is not None else self._max_results

        try:
            if embedding is not None and self._enable_bm25 and has_query:
                return self._search_entries_hybrid(
                    query, app_name, user_id, effective_limit, scope_filter, embedding, read=True
                )
            if embedding is not None:
                return self._search_entries_vector(
                    app_name, user_id, effective_limit, scope_filter, embedding, read=True
                )
            if self._use_fts:
                try:
                    return self._search_entries_fts(query, app_name, user_id, effective_limit, scope_filter, read=True)
                except Exception as exc:
                    if is_undefined_table_error(exc):
                        raise
                    logger.warning("FTS search failed; falling back to simple search: %s", exc)
            return self._search_entries_simple(query, app_name, user_id, effective_limit, scope_filter, read=True)
        except Exception as exc:
            if is_undefined_table_error(exc):
                return []
            raise

    def delete_entries_by_session(self, session_id: str, app_name: str, user_id: str) -> int:
        """Delete memory entries for a specific session.

        Args:
            session_id: Session identifier to delete entries for.
            app_name: Application namespace that owns the entries.
            user_id: User identifier that owns the entries.

        Returns:
            Number of deleted rows.

        Raises:
            RuntimeError: If the memory store is disabled.
        """
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        table_sql = format_dml_identifier(self._memory_table)
        sql = f"DELETE FROM {table_sql} WHERE session_id = %s AND app_name = %s AND user_id = %s"
        params = (session_id, app_name, user_id)

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                conn.commit()
                deleted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()
        return deleted

    def delete_entries_older_than(self, days: int, app_name: "str | None" = None, scope: "str | None" = None) -> int:
        """Delete memory entries older than the specified retention window.

        Args:
            days: Retention window in days.
            app_name: Optional application namespace filter.
            scope: Optional visibility scope filter.

        Returns:
            Number of deleted rows.

        Raises:
            RuntimeError: If the memory store is disabled.
            TypeError: If ``days`` is not an integer.
        """
        if not self._enabled:
            msg = "Memory store is disabled"
            raise RuntimeError(msg)

        if isinstance(days, bool) or not isinstance(days, int):
            msg = "days must be an integer"
            raise TypeError(msg)

        clauses: list[str] = ["inserted_at < CURRENT_TIMESTAMP - (%s * INTERVAL '1 day')"]
        params: list[Any] = [days]
        if app_name is not None:
            clauses.append("app_name = %s")
            params.append(app_name)
        if scope is not None:
            clauses.append("scope = %s")
            params.append(scope)

        table_sql = format_dml_identifier(self._memory_table)
        where_sql = " AND ".join(clauses)
        sql = f"DELETE FROM {table_sql} WHERE {where_sql}"

        with self._config.provide_connection() as conn:
            cur = conn.cursor()
            try:
                cur.execute(sql, tuple(params))
                conn.commit()
                deleted = cur.rowcount if cur.rowcount and cur.rowcount > 0 else 0
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()
        return deleted

    def _memory_table_ddl(self) -> str:
        """Get PostgreSQL CREATE TABLE SQL for memory entries."""
        return memory_table_ddl(
            self._memory_table,
            self._owner_id_column_ddl,
            self._vector_dimensions,
            use_fts=self._use_fts,
            enable_bm25=self._enable_bm25,
            vector_index_type=self._vector_index_type,
            scann_num_leaves=self._scann_num_leaves,
            scann_quantizer=self._scann_quantizer,
        )

    def _drop_memory_table_sql(self) -> "list[str]":
        """Get PostgreSQL DROP TABLE SQL statements."""
        return [f"DROP TABLE IF EXISTS {format_ddl_identifier(self._memory_table)}"]

    def _ensure_pg_textsearch_available(self) -> None:
        ensure_fn = getattr(self._config, "_ensure_pg_textsearch_available", None)
        if callable(ensure_fn):
            ensure_fn()
            return
        driver_features = getattr(self._config, "driver_features", {})
        if isinstance(driver_features, Mapping) and is_postgres_extension_active(
            dict(driver_features), "pg_textsearch"
        ):
            return
        msg = "ADK memory enable_bm25 requires the pg_textsearch PostgreSQL extension"
        raise ImproperConfigurationError(msg)

    def _search_entries_hybrid(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float]",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = scope_where_clause(app_name, user_id, scope_filter)
        candidate_limit = max(limit * 2, 50)
        table_sql = format_dml_identifier(self._memory_table)
        sql = f"""
            WITH vector_matches AS (
                SELECT id, RANK() OVER (ORDER BY embedding <=> %s::float8[]::vector) AS rank_vec
                FROM {table_sql}
                WHERE {where_scope} AND embedding IS NOT NULL
                LIMIT %s
            ),
            text_matches AS (
                SELECT id, RANK() OVER (ORDER BY content_text <@> %s) AS rank_txt
                FROM {table_sql}
                WHERE {where_scope}
                LIMIT %s
            )
            SELECT m.*, (COALESCE(1.0 / (60 + v.rank_vec), 0.0) + COALESCE(1.0 / (60 + t.rank_txt), 0.0)) AS rrf_score
            FROM {table_sql} m
            LEFT JOIN vector_matches v ON m.id = v.id
            LEFT JOIN text_matches t ON m.id = t.id
            WHERE v.id IS NOT NULL OR t.id IS NOT NULL
            ORDER BY rrf_score DESC, m.timestamp DESC
            LIMIT %s
        """
        embedding_param = [float(v) for v in embedding]
        params = (embedding_param, *scope_params, candidate_limit, query, *scope_params, candidate_limit, limit)
        with self._provide_replica_connection(primary=not read) as conn:
            self._ensure_pg_textsearch_available()
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                rows = _rows_from_cursor(cur)
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()
        return _rows_to_records(rows)

    def _search_entries_vector(
        self,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"],
        embedding: "Sequence[float]",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = scope_where_clause(app_name, user_id, scope_filter)
        table_sql = format_dml_identifier(self._memory_table)
        sql = f"""
            SELECT * FROM {table_sql}
            WHERE {where_scope} AND embedding IS NOT NULL
            ORDER BY embedding <=> %s::float8[]::vector ASC, timestamp DESC
            LIMIT %s
        """
        embedding_param = [float(v) for v in embedding]
        params = (*scope_params, embedding_param, limit)
        with self._provide_replica_connection(primary=not read) as conn:
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                rows = _rows_from_cursor(cur)
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()
        return _rows_to_records(rows)

    def _search_entries_fts(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = scope_where_clause(app_name, user_id, scope_filter)
        table_sql = format_dml_identifier(self._memory_table)
        sql = f"""
            SELECT id, session_id, app_name, user_id, scope, event_id, author,
             timestamp, content_json, content_text, metadata_json, inserted_at, embedding,
             ts_rank(to_tsvector('english', content_text), plainto_tsquery('english', %s)) as rank
            FROM {table_sql}
            WHERE {where_scope}
             AND to_tsvector('english', content_text) @@ plainto_tsquery('english', %s)
            ORDER BY rank DESC, timestamp DESC
            LIMIT %s
        """
        params = (query, *scope_params, query, limit)
        with self._provide_replica_connection(primary=not read) as conn:
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                rows = _rows_from_cursor(cur)
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()
        return _rows_to_records(rows)

    def _search_entries_simple(
        self,
        query: str,
        app_name: str,
        user_id: str,
        limit: int,
        scope_filter: Literal["all", "user", "app"] = "all",
        *,
        read: bool = False,
    ) -> "list[StoredMemory]":
        where_scope, scope_params = scope_where_clause(app_name, user_id, scope_filter)
        table_sql = format_dml_identifier(self._memory_table)
        sql = f"""
            SELECT id, session_id, app_name, user_id, scope, event_id, author,
             timestamp, content_json, content_text, metadata_json, inserted_at, embedding
            FROM {table_sql}
            WHERE {where_scope}
             AND content_text ILIKE %s
            ORDER BY timestamp DESC
            LIMIT %s
        """
        pattern = f"%{query}%"
        params = (*scope_params, pattern, limit)
        with self._provide_replica_connection(primary=not read) as conn:
            cur = conn.cursor()
            try:
                cur.execute(sql, params)
                rows = _rows_from_cursor(cur)
            except Exception:
                rollback_if_needed(conn)
                raise
            finally:
                cur.close()
        return _rows_to_records(rows)

    @staticmethod
    def _decode_row(row: "Mapping[str, Any]") -> "StoredMemory":
        """Decode a single pg8000 row mapping into a ``StoredMemory`` record."""
        return _decode_row(row)


def _rows_from_cursor(cur: Any) -> "list[dict[str, Any]]":
    rows = cur.fetchall()
    if not rows:
        return []
    first = rows[0]
    if isinstance(first, Mapping):
        return [dict(row) for row in rows]
    description = getattr(cur, "description", None)
    if not description:
        return []
    columns = [col[0] for col in description]
    return [dict(zip(columns, row, strict=False)) for row in rows]


def _build_insert_params(entry: "StoredMemory") -> "tuple[object, ...]":
    raw_embedding = entry.get("embedding")
    embedding_val = [float(v) for v in raw_embedding] if raw_embedding is not None else None
    return (
        entry["id"],
        entry["session_id"],
        entry["app_name"],
        entry["user_id"],
        entry.get("scope", "user"),
        entry["event_id"],
        entry.get("author"),
        entry["timestamp"],
        embedding_val,
        encode_jsonb(entry["content_json"]),
        entry["content_text"],
        encode_jsonb(entry.get("metadata_json")),
        entry["inserted_at"],
    )


def _build_insert_params_with_owner(entry: "StoredMemory", owner_id: "object | None") -> "tuple[object, ...]":
    raw_embedding = entry.get("embedding")
    embedding_val = [float(v) for v in raw_embedding] if raw_embedding is not None else None
    return (
        entry["id"],
        entry["session_id"],
        entry["app_name"],
        entry["user_id"],
        entry.get("scope", "user"),
        entry["event_id"],
        entry.get("author"),
        owner_id,
        entry["timestamp"],
        embedding_val,
        encode_jsonb(entry["content_json"]),
        entry["content_text"],
        encode_jsonb(entry.get("metadata_json")),
        entry["inserted_at"],
    )


def _decode_row(row: "Mapping[str, Any]") -> "StoredMemory":
    raw_content = row["content_json"]
    content_json = decode_json_state(raw_content) if isinstance(raw_content, str) else raw_content
    raw_metadata = row["metadata_json"]
    metadata_json = decode_json_state(raw_metadata) if isinstance(raw_metadata, str) else raw_metadata
    return {
        "id": row["id"],
        "session_id": row["session_id"],
        "app_name": row["app_name"],
        "user_id": row["user_id"],
        "scope": row.get("scope", "user"),
        "event_id": row["event_id"],
        "author": row["author"],
        "timestamp": row["timestamp"],
        "content_json": content_json,
        "content_text": row["content_text"],
        "metadata_json": metadata_json,
        "inserted_at": row["inserted_at"],
        "embedding": decode_postgres_vector(row.get("embedding")),
    }


def _rows_to_records(rows: "Sequence[Mapping[str, Any]]") -> "list[StoredMemory]":
    return [_decode_row(row) for row in rows]
