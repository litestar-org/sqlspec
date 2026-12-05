"""Pure Db2 DDL builders, query/DML builders, catalog probes, and row codecs for pydrda ADK stores."""

import datetime as dt
from collections.abc import Sequence
from typing import TYPE_CHECKING, Any, Final, Literal, cast

from sqlspec.adapters.pydrda.core import INDEX_EXISTS_SQL, TABLE_EXISTS_SQL, extract_sqlstate, split_db2_table_name
from sqlspec.adapters.pydrda.type_converter import to_db_timestamp, utc_now
from sqlspec.extensions.adk import StoredEvent, StoredSession
from sqlspec.extensions.adk.memory import StoredMemory
from sqlspec.migrations.schema import SchemaTarget, metadata_has_index
from sqlspec.utils.serializers import from_json, to_json
from sqlspec.utils.text import quote_identifier

if TYPE_CHECKING:
    from sqlspec.adapters.pydrda.driver import PydrdaAsyncDriver, PydrdaSyncDriver

__all__ = (
    "INDEX_EXISTS_SQL",
    "JSON_COLUMN_TYPE",
    "MAX_STATE_MERGE_ATTEMPTS",
    "MISSING_OBJECT_SQLSTATE",
    "TABLE_EXISTS_SQL",
    "app_states_table_ddl",
    "build_db2_scope_where",
    "create_index_sql",
    "create_missing_async",
    "create_missing_sync",
    "created_session_record",
    "datetime_value",
    "db2_schema_target",
    "delete_session_events_sql",
    "delete_session_sql",
    "drop_table_sql",
    "event_insert_params",
    "event_record_from_row",
    "events_index_specs",
    "events_query",
    "events_table_ddl",
    "extract_sqlstate",
    "insert_event_sql",
    "insert_session_sql",
    "insert_state_sql",
    "is_table_missing",
    "json_dict",
    "memory_exists_sql",
    "memory_index_specs",
    "memory_insert_params",
    "memory_insert_row",
    "memory_insert_sql",
    "memory_record_from_row",
    "memory_retention_statements",
    "memory_row_key",
    "memory_search_statement",
    "memory_session_delete_statements",
    "memory_table_ddl",
    "metadata_select_sql",
    "metadata_table_ddl",
    "metadata_value",
    "optional_json_dict",
    "raise_session_not_found",
    "reconcile_db2_indexes_async",
    "reconcile_db2_indexes_sync",
    "require_memory_enabled",
    "retention_statements",
    "select_app_state_sql",
    "select_state_for_update_sql",
    "select_user_state_sql",
    "session_insert_params",
    "session_list_query",
    "session_ownership_sql",
    "session_record_from_row",
    "session_select_sql",
    "sessions_index_specs",
    "sessions_table_ddl",
    "split_db2_table_name",
    "to_db_timestamp",
    "touch_session_sql",
    "update_session_state_sql",
    "update_state_sql",
    "upsert_metadata_sql",
    "upsert_state_sql",
    "user_states_table_ddl",
    "utc_now",
    "validate_event_belongs_to_session",
)

JSON_COLUMN_TYPE: Final[str] = "CLOB(1M)"
MISSING_OBJECT_SQLSTATE: Final[str] = "42704"
MAX_STATE_MERGE_ATTEMPTS: Final[int] = 8


def sessions_table_ddl(table: str, owner_id_column_ddl: str | None) -> str:
    """Return the Db2 CREATE TABLE statement for ADK sessions."""
    owner_line = f",\n    {owner_id_column_ddl}" if owner_id_column_ddl else ""
    prefix = _constraint_prefix(table)
    return f"""
CREATE TABLE {table} (
    id VARCHAR(128) NOT NULL,
    app_name VARCHAR(128) NOT NULL,
    user_id VARCHAR(128) NOT NULL{owner_line},
    state {JSON_COLUMN_TYPE} NOT NULL,
    create_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
    update_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
    CONSTRAINT pk_{prefix}_id PRIMARY KEY (id)
)
"""


def sessions_index_specs(table: str) -> list[tuple[str, str, str]]:
    """Return companion index specifications for the ADK sessions table."""
    prefix = _constraint_prefix(table)
    return [(f"idx_{prefix}_app_user", table, "app_name, user_id"), (f"idx_{prefix}_update_time", table, "update_time")]


def events_table_ddl(table: str, session_table: str) -> str:
    """Return the Db2 CREATE TABLE statement for ADK events."""
    prefix = _constraint_prefix(table)
    return f"""
CREATE TABLE {table} (
    id VARCHAR(128) NOT NULL,
    app_name VARCHAR(128) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    session_id VARCHAR(128) NOT NULL,
    invocation_id VARCHAR(256) NOT NULL,
    timestamp TIMESTAMP NOT NULL,
    event_data {JSON_COLUMN_TYPE} NOT NULL,
    CONSTRAINT pk_{prefix}_id PRIMARY KEY (id),
    CONSTRAINT fk_{prefix}_session FOREIGN KEY (session_id)
        REFERENCES {session_table}(id) ON DELETE CASCADE
)
"""


def events_index_specs(table: str) -> list[tuple[str, str, str]]:
    """Return companion index specifications for the ADK events table."""
    prefix = _constraint_prefix(table)
    return [
        (f"idx_{prefix}_scope", table, "app_name, user_id, session_id, timestamp"),
        (f"idx_{prefix}_session", table, "session_id, timestamp"),
        (f"idx_{prefix}_invocation", table, "invocation_id"),
        (f"idx_{prefix}_timestamp", table, "timestamp"),
        (f"idx_{prefix}_app_timestamp", table, "app_name, timestamp"),
    ]


def app_states_table_ddl(table: str) -> str:
    """Return the Db2 CREATE TABLE statement for ADK app-scoped state."""
    prefix = _constraint_prefix(table)
    return f"""
CREATE TABLE {table} (
    app_name VARCHAR(128) NOT NULL,
    state {JSON_COLUMN_TYPE} NOT NULL,
    update_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
    CONSTRAINT pk_{prefix}_app_name PRIMARY KEY (app_name)
)
"""


def user_states_table_ddl(table: str) -> str:
    """Return the Db2 CREATE TABLE statement for ADK user-scoped state."""
    prefix = _constraint_prefix(table)
    return f"""
CREATE TABLE {table} (
    app_name VARCHAR(128) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    state {JSON_COLUMN_TYPE} NOT NULL,
    update_time TIMESTAMP NOT NULL DEFAULT CURRENT TIMESTAMP,
    CONSTRAINT pk_{prefix}_app_user PRIMARY KEY (app_name, user_id)
)
"""


def metadata_table_ddl(table: str) -> str:
    """Return the Db2 CREATE TABLE statement for ADK metadata using a quoted KEY column."""
    prefix = _constraint_prefix(table)
    return f"""
CREATE TABLE {table} (
    "KEY" VARCHAR(128) NOT NULL,
    value VARCHAR(512) NOT NULL,
    CONSTRAINT pk_{prefix}_key PRIMARY KEY ("KEY")
)
"""


def create_index_sql(table: str, index_name: str, columns: str) -> str:
    """Return the Db2 CREATE INDEX statement, schema-qualified when the table is qualified."""
    schema, _ = split_db2_table_name(table)
    if schema is not None:
        return f"CREATE INDEX {quote_identifier(schema)}.{quote_identifier(index_name.upper())} ON {table} ({columns})"
    return f"CREATE INDEX {index_name} ON {table} ({columns})"


def insert_event_sql(table: str) -> str:
    """Return the INSERT statement for an ADK event row."""
    return f"""
    INSERT INTO {table} (
        id, app_name, user_id, session_id, invocation_id, timestamp, event_data
    )
    VALUES (?, ?, ?, ?, ?, ?, ?)
    """


def upsert_state_sql(table: str, key_columns: tuple[str, ...]) -> str:
    """Return a Db2 MERGE statement upserting scoped ADK state."""
    source_values = ", ".join("CAST(? AS VARCHAR(128))" for _ in key_columns)
    source_columns = ", ".join((*key_columns, "state", "update_time"))
    match_clause = " AND ".join(f"target.{column} = source.{column}" for column in key_columns)
    insert_values = ", ".join(f"source.{column}" for column in (*key_columns, "state", "update_time"))
    return f"""
    MERGE INTO {table} AS target
    USING (VALUES ({source_values}, CAST(? AS {JSON_COLUMN_TYPE}), CAST(? AS TIMESTAMP))) AS source ({source_columns})
    ON ({match_clause})
    WHEN MATCHED THEN
        UPDATE SET state = source.state, update_time = source.update_time
    WHEN NOT MATCHED THEN
        INSERT ({source_columns})
        VALUES ({insert_values})
    """


def select_state_for_update_sql(table: str, key_columns: tuple[str, ...]) -> str:
    """Return a Db2 SELECT FOR UPDATE WITH RS statement locking a scoped state row."""
    where_clause = " AND ".join(f"{column} = ?" for column in key_columns)
    return f"SELECT state FROM {table} WHERE {where_clause} FETCH FIRST 1 ROWS ONLY FOR UPDATE WITH RS"


def insert_state_sql(table: str, key_columns: tuple[str, ...]) -> str:
    """Return a typed Db2 INSERT statement for a scoped state row."""
    columns = ", ".join((*key_columns, "state", "update_time"))
    key_casts = ", ".join("CAST(? AS VARCHAR(128))" for _ in key_columns)
    return f"INSERT INTO {table} ({columns}) VALUES ({key_casts}, CAST(? AS {JSON_COLUMN_TYPE}), CAST(? AS TIMESTAMP))"


def update_state_sql(table: str, key_columns: tuple[str, ...]) -> str:
    """Return a typed Db2 UPDATE statement for a scoped state row."""
    where_clause = " AND ".join(f"{column} = ?" for column in key_columns)
    return f"UPDATE {table} SET state = CAST(? AS {JSON_COLUMN_TYPE}), update_time = CAST(? AS TIMESTAMP) WHERE {where_clause}"


def upsert_metadata_sql(table: str) -> str:
    """Return a Db2 MERGE statement upserting an ADK metadata key/value pair."""
    return f"""
    MERGE INTO {table} AS target
    USING (VALUES (CAST(? AS VARCHAR(128)), CAST(? AS VARCHAR(512)))) AS source ("KEY", value)
    ON (target."KEY" = source."KEY")
    WHEN MATCHED THEN
        UPDATE SET value = source.value
    WHEN NOT MATCHED THEN
        INSERT ("KEY", value)
        VALUES (source."KEY", source.value)
    """


def events_query(
    events_table: str,
    session_table: str,
    app_name: str,
    user_id: str,
    session_id: str,
    after_timestamp: dt.datetime | None,
    limit: int | None,
) -> tuple[str, tuple[Any, ...]]:
    """Return the scoped events query and bound parameters."""
    params: list[Any] = [app_name, user_id, session_id]
    after_clause = ""
    if after_timestamp is not None:
        after_clause = " AND e.timestamp > ?"
        params.append(to_db_timestamp(after_timestamp))
    limit_clause = f" FETCH FIRST {int(limit)} ROWS ONLY" if limit is not None else ""
    order_by = "ORDER BY e.timestamp DESC, e.id DESC" if limit is not None else "ORDER BY e.timestamp ASC, e.id ASC"
    sql = f"""
    SELECT e.id, e.app_name, e.user_id, e.session_id, e.invocation_id, e.timestamp, e.event_data
    FROM {events_table} e
    JOIN {session_table} s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id
    WHERE s.app_name = ? AND s.user_id = ? AND s.id = ?{after_clause}
    {order_by}{limit_clause}
    """
    return sql, tuple(params)


def event_insert_params(event_record: StoredEvent) -> tuple[Any, ...]:
    """Return positional Db2 parameters for inserting a StoredEvent."""
    return (
        event_record["id"],
        event_record["app_name"],
        event_record["user_id"],
        event_record["session_id"],
        event_record["invocation_id"],
        to_db_timestamp(event_record["timestamp"]),
        to_json(event_record["event_data"]),
    )


def session_record_from_row(row: Any) -> StoredSession:
    """Decode a database mapping row into a StoredSession."""
    return StoredSession(
        id=str(row["id"]),
        app_name=str(row["app_name"]),
        user_id=str(row["user_id"]),
        state=json_dict(row["state"]),
        create_time=datetime_value(row["create_time"]),
        update_time=datetime_value(row["update_time"]),
    )


def session_select_sql(table: str) -> str:
    """Return the single-session SELECT statement."""
    return f"""
    SELECT id, app_name, user_id, state, create_time, update_time
    FROM {table}
    WHERE app_name = ? AND user_id = ? AND id = ?
    FETCH FIRST 1 ROWS ONLY
    """


def event_record_from_row(row: Any) -> StoredEvent:
    """Decode a database mapping row into a StoredEvent."""
    return StoredEvent(
        id=str(row["id"]),
        app_name=str(row["app_name"]),
        user_id=str(row["user_id"]),
        session_id=str(row["session_id"]),
        invocation_id=str(row["invocation_id"]),
        timestamp=datetime_value(row["timestamp"]),
        event_data=json_dict(row["event_data"]),
    )


def memory_insert_params(entry: StoredMemory) -> tuple[Any, ...]:
    """Return base positional Db2 parameters for inserting a StoredMemory."""
    return (
        entry["id"],
        entry["session_id"],
        entry["app_name"],
        entry["user_id"],
        entry.get("scope", "user"),
        entry["event_id"],
        entry["author"],
        to_db_timestamp(entry["timestamp"]),
        to_json(entry["content_json"]),
        entry["content_text"],
        to_json(entry["metadata_json"]) if entry["metadata_json"] is not None else None,
        to_db_timestamp(entry["inserted_at"]),
    )


def memory_record_from_row(row: Any) -> StoredMemory:
    """Decode a database mapping row into a StoredMemory."""
    return StoredMemory(
        id=str(row["id"]),
        session_id=str(row["session_id"]),
        app_name=str(row["app_name"]),
        user_id=str(row["user_id"]),
        scope=str(row["scope"] or "user"),
        event_id=str(row["event_id"]),
        author=cast("str | None", row["author"]),
        timestamp=datetime_value(row["timestamp"]),
        content_json=json_dict(row["content_json"]),
        content_text=str(row["content_text"] or ""),
        metadata_json=optional_json_dict(row["metadata_json"]),
        inserted_at=datetime_value(row["inserted_at"]),
        embedding=None,
    )


def json_dict(value: Any) -> dict[str, Any]:
    """Decode a Db2 CLOB/string/bytes JSON column into a Python dictionary."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return cast("dict[str, Any]", value)
    if isinstance(value, bytearray):
        value = bytes(value)
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, str):
        return cast("dict[str, Any]", from_json(value))
    return cast("dict[str, Any]", from_json(str(value)))


def optional_json_dict(value: Any) -> dict[str, Any] | None:
    """Decode a nullable Db2 JSON column, returning None when NULL."""
    if value is None:
        return None
    return json_dict(value)


def datetime_value(value: Any) -> dt.datetime:
    """Decode a Db2 timestamp value as an aware UTC datetime.

    Naive datetimes and ISO text without an offset are taken to be UTC.

    Args:
        value: ``datetime``, or ISO-8601 text as ``str`` or ``bytes``.

    Returns:
        The aware UTC datetime.

    Raises:
        TypeError: When the value is of any other type.
    """
    if isinstance(value, dt.datetime):
        if value.tzinfo is None:
            return value.replace(tzinfo=dt.UTC)
        return value.astimezone(dt.UTC)
    if isinstance(value, bytearray):
        value = bytes(value)
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    if isinstance(value, str):
        normalized = value.replace("Z", "+00:00")
        parsed = dt.datetime.fromisoformat(normalized)
        if parsed.tzinfo is None:
            return parsed.replace(tzinfo=dt.UTC)
        return parsed.astimezone(dt.UTC)
    msg = f"Unsupported Db2 timestamp value: {type(value).__name__}"
    raise TypeError(msg)


def is_table_missing(exc: BaseException) -> bool:
    """Return whether an error reports an undefined object (SQLSTATE 42704)."""
    return extract_sqlstate(exc) == MISSING_OBJECT_SQLSTATE


def validate_event_belongs_to_session(event_record: StoredEvent, app_name: str, user_id: str, session_id: str) -> None:
    """Raise ValueError when an event's scope does not match the target session."""
    if (event_record["app_name"], event_record["user_id"], event_record["session_id"]) != (
        app_name,
        user_id,
        session_id,
    ):
        msg = (
            "event_record scope "
            f"({event_record['app_name']!r}, {event_record['user_id']!r}, {event_record['session_id']!r}) "
            f"does not match ({app_name!r}, {user_id!r}, {session_id!r})"
        )
        raise ValueError(msg)


def raise_session_not_found(session_id: str) -> None:
    """Raise ValueError indicating the session vanished during an atomic append."""
    msg = f"Session {session_id} not found during append_event_and_update_state."
    raise ValueError(msg)


def build_db2_scope_where(
    app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"]
) -> tuple[str, tuple[Any, ...]]:
    """Build the Db2 WHERE predicate and parameters for memory scope filtering."""
    if scope_filter == "all":
        return "app_name = ? AND ((scope = 'user' AND user_id = ?) OR scope = 'app')", (app_name, user_id)
    if scope_filter == "user":
        return "app_name = ? AND scope = 'user' AND user_id = ?", (app_name, user_id)
    return "app_name = ? AND scope = 'app'", (app_name,)


def session_list_query(
    session_table: str, app_name: str, user_id: str | None, column: str, direction: str, limit: int | None, offset: int
) -> tuple[str, tuple[Any, ...]]:
    """Return the bounded session-list query and its bound values."""
    params: list[Any] = [app_name]
    where_clause = "app_name = ?"
    if user_id is not None:
        params.append(user_id)
        where_clause = f"{where_clause} AND user_id = ?"

    page_clause = ""
    if limit is not None:
        params.extend((offset, limit))
        page_clause = "\n            OFFSET ? ROWS FETCH NEXT ? ROWS ONLY"

    sql = f"""
    SELECT id, app_name, user_id, state, create_time, update_time
    FROM {session_table}
    WHERE {where_clause}
    ORDER BY {column} {direction}, id {direction}{page_clause}
    """
    return sql, tuple(params)


def drop_table_sql(table: str) -> str:
    """Return a DROP TABLE statement for the given table."""
    return f"DROP TABLE {table}"


def create_missing_sync(
    driver: "PydrdaSyncDriver", probe_sql: str, name: str, ddl: str, table: str | None = None
) -> None:
    """Run ``ddl`` unless the catalog probe finds the object.

    Object names are written unquoted in the DDL, so they are probed by their upper-folded
    catalog name.

    Args:
        driver: Session driver.
        probe_sql: ``TABLE_EXISTS_SQL`` or ``INDEX_EXISTS_SQL``.
        name: Unquoted table or index name.
        ddl: Statement creating the object.
        table: Optional owning table name to derive index schema qualification.
    """
    schema, object_name = _catalog_names(name)
    if table is not None:
        table_schema, _ = split_db2_table_name(table)
        if table_schema is not None:
            schema = table_schema
    if driver.select_one_or_none(probe_sql, (schema, object_name)) is None:
        driver.execute(ddl)


async def create_missing_async(
    driver: "PydrdaAsyncDriver", probe_sql: str, name: str, ddl: str, table: str | None = None
) -> None:
    """Run ``ddl`` unless the catalog probe finds the object, on an async driver.

    Args:
        driver: Async session driver.
        probe_sql: ``TABLE_EXISTS_SQL`` or ``INDEX_EXISTS_SQL``.
        name: Unquoted table or index name.
        ddl: Statement creating the object.
        table: Optional owning table name to derive index schema qualification.
    """
    schema, object_name = _catalog_names(name)
    if table is not None:
        table_schema, _ = split_db2_table_name(table)
        if table_schema is not None:
            schema = table_schema
    if await driver.select_one_or_none(probe_sql, (schema, object_name)) is None:
        await driver.execute(ddl)


def db2_schema_target(table: str, ddl: str) -> SchemaTarget:
    """Build a Db2 SchemaTarget with catalog-folded schema and table metadata."""
    schema, table_name = split_db2_table_name(table)
    return SchemaTarget.from_ddl(table_name, ddl, schema=schema, dialect="db2")


def reconcile_db2_indexes_sync(driver: Any, index_specs: Sequence[tuple[str, str, str]]) -> None:
    """Probe Db2 index metadata once per table and create absent companion indexes without committing."""
    indexes_by_table: dict[tuple[str | None, str], list[Any]] = {}
    for index_name, index_table, columns in index_specs:
        schema, table = split_db2_table_name(index_table)
        cache_key = (schema, table)
        rows = indexes_by_table.get(cache_key)
        if rows is None:
            rows = list(driver.data_dictionary.get_indexes(driver, table=table, schema=schema))
            indexes_by_table[cache_key] = rows
        if not metadata_has_index(rows, table, index_name, schema_name=schema):
            driver.execute(create_index_sql(index_table, index_name, columns))


async def reconcile_db2_indexes_async(driver: Any, index_specs: Sequence[tuple[str, str, str]]) -> None:
    """Probe Db2 index metadata once per table and create absent companion indexes on an async driver."""
    indexes_by_table: dict[tuple[str | None, str], list[Any]] = {}
    for index_name, index_table, columns in index_specs:
        schema, table = split_db2_table_name(index_table)
        cache_key = (schema, table)
        rows = indexes_by_table.get(cache_key)
        if rows is None:
            rows = list(await driver.data_dictionary.get_indexes(driver, table=table, schema=schema))
            indexes_by_table[cache_key] = rows
        if not metadata_has_index(rows, table, index_name, schema_name=schema):
            await driver.execute(create_index_sql(index_table, index_name, columns))


def insert_session_sql(table: str, owner_column_name: str | None) -> str:
    """Return the INSERT statement for an ADK session row."""
    owner_column = f", {owner_column_name}" if owner_column_name else ""
    owner_param = ", ?" if owner_column_name else ""
    return f"""
    INSERT INTO {table} (
        id, app_name, user_id{owner_column}, state, create_time, update_time
    )
    VALUES (?, ?, ?{owner_param}, ?, ?, ?)
    """


def session_insert_params(
    session_id: str, app_name: str, user_id: str, state: dict[str, Any], has_owner: bool, owner_id: Any
) -> tuple[Any, ...]:
    """Return positional Db2 parameters for inserting an ADK session."""
    now = utc_now()
    if has_owner:
        return (session_id, app_name, user_id, owner_id, to_json(state), now, now)
    return (session_id, app_name, user_id, to_json(state), now, now)


def created_session_record(row: dict[str, Any] | None) -> StoredSession:
    """Decode a newly inserted session row or raise RuntimeError if absent."""
    if row is None:
        msg = "Failed to fetch created session"
        raise RuntimeError(msg)
    return session_record_from_row(row)


def touch_session_sql(table: str) -> str:
    """Return the UPDATE statement advancing a session's update_time."""
    return f"""
    UPDATE {table}
    SET update_time = ?
    WHERE app_name = ? AND user_id = ? AND id = ?
    """


def update_session_state_sql(table: str) -> str:
    """Return the UPDATE statement replacing a session's state and update_time."""
    return f"""
    UPDATE {table}
    SET state = ?, update_time = ?
    WHERE app_name = ? AND user_id = ? AND id = ?
    """


def session_ownership_sql(table: str) -> str:
    """Return the SELECT 1 ownership verification statement for a session."""
    return f"SELECT 1 FROM {table} WHERE id = ? AND app_name = ? AND user_id = ? FETCH FIRST 1 ROWS ONLY"


def delete_session_events_sql(table: str) -> str:
    """Return the DELETE statement removing all events for a session."""
    return f"DELETE FROM {table} WHERE app_name = ? AND user_id = ? AND session_id = ?"


def delete_session_sql(table: str) -> str:
    """Return the DELETE statement removing a session row."""
    return f"DELETE FROM {table} WHERE app_name = ? AND user_id = ? AND id = ?"


def retention_statements(
    table: str, column: str, cutoff: dt.datetime, app_name: str | None
) -> tuple[str, str, tuple[Any, ...]]:
    """Return the count and delete statements for rows older than ``cutoff`` and their parameters."""
    where_sql = f"{column} < ?"
    params: list[Any] = [to_db_timestamp(cutoff)]
    if app_name is not None:
        where_sql += " AND app_name = ?"
        params.append(app_name)
    return (
        f"SELECT COUNT(*) AS row_count FROM {table} WHERE {where_sql}",
        f"DELETE FROM {table} WHERE {where_sql}",
        tuple(params),
    )


def select_app_state_sql(table: str) -> str:
    """Return the SELECT statement fetching app-scoped state."""
    return f"SELECT state FROM {table} WHERE app_name = ? FETCH FIRST 1 ROWS ONLY"


def select_user_state_sql(table: str) -> str:
    """Return the SELECT statement fetching user-scoped state."""
    return f"""
    SELECT state
    FROM {table}
    WHERE app_name = ? AND user_id = ?
    FETCH FIRST 1 ROWS ONLY
    """


def metadata_select_sql(table: str) -> str:
    """Return the SELECT statement fetching an ADK metadata entry."""
    return f'SELECT value FROM {table} WHERE "KEY" = ? FETCH FIRST 1 ROWS ONLY'


def metadata_value(row: dict[str, Any] | None) -> str | None:
    """Extract the string value from a metadata row, or None when absent."""
    if row is None:
        return None
    value = row["value"]
    return str(value) if value is not None else None


def memory_table_ddl(table: str, owner_id_column_ddl: str | None) -> str:
    """Return the Db2 CREATE TABLE statement for ADK memory entries."""
    owner_line = f",\n    {owner_id_column_ddl}" if owner_id_column_ddl else ""
    prefix = _constraint_prefix(table)
    return f"""
CREATE TABLE {table} (
    id VARCHAR(128) NOT NULL,
    session_id VARCHAR(128) NOT NULL,
    app_name VARCHAR(128) NOT NULL,
    user_id VARCHAR(128) NOT NULL,
    scope VARCHAR(16) NOT NULL DEFAULT 'user',
    event_id VARCHAR(128) NOT NULL,
    author VARCHAR(256),
    timestamp TIMESTAMP NOT NULL,
    content_json {JSON_COLUMN_TYPE} NOT NULL,
    content_text CLOB(1M) NOT NULL,
    metadata_json {JSON_COLUMN_TYPE},
    inserted_at TIMESTAMP NOT NULL{owner_line},
    CONSTRAINT pk_{prefix}_id PRIMARY KEY (id),
    CONSTRAINT uq_{prefix}_event UNIQUE (app_name, user_id, event_id)
)
"""


def memory_index_specs(table: str) -> list[tuple[str, str, str]]:
    """Return companion index specifications for the ADK memory table."""
    prefix = _constraint_prefix(table)
    return [
        (f"idx_{prefix}_scope", table, "app_name, user_id, scope, timestamp"),
        (f"idx_{prefix}_session", table, "session_id, timestamp"),
        (f"idx_{prefix}_inserted", table, "inserted_at"),
    ]


def memory_exists_sql(table: str) -> str:
    """Return the SELECT statement checking whether a memory entry already exists."""
    return f"SELECT id FROM {table} WHERE app_name = ? AND user_id = ? AND event_id = ? FETCH FIRST 1 ROWS ONLY"


def memory_row_key(row: dict[str, Any]) -> tuple[str, str, str]:
    """Extract the (app_name, user_id, event_id) key handling Db2 upper- or lower-case keys."""
    app_val = row["app_name"] if "app_name" in row else row["APP_NAME"]
    user_val = row["user_id"] if "user_id" in row else row["USER_ID"]
    event_val = row["event_id"] if "event_id" in row else row["EVENT_ID"]
    return (str(app_val), str(user_val), str(event_val))


def memory_insert_sql(table: str, owner_column_name: str | None) -> str:
    """Return the INSERT statement for an ADK memory entry."""
    owner_column = f", {owner_column_name}" if owner_column_name else ""
    owner_param = ", ?" if owner_column_name else ""
    return f"""
    INSERT INTO {table} (
        id, session_id, app_name, user_id, scope, event_id, author,
        timestamp, content_json, content_text, metadata_json, inserted_at{owner_column}
    )
    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?{owner_param})
    """


def memory_insert_row(entry: StoredMemory, has_owner: bool, owner_id: object) -> tuple[Any, ...]:
    """Return positional Db2 parameters for inserting a memory entry with optional owner_id."""
    params = memory_insert_params(entry)
    return (*params, owner_id) if has_owner else params


def memory_search_statement(
    table: str, query: str, app_name: str, user_id: str, scope_filter: Literal["all", "user", "app"], limit: int
) -> tuple[str, tuple[Any, ...]]:
    """Return the case-insensitive Db2 memory search query using LOCATE and FETCH FIRST."""
    where_scope, scope_params = build_db2_scope_where(app_name, user_id, scope_filter)
    sql = f"""
    SELECT id, session_id, app_name, user_id, scope, event_id, author,
           timestamp, content_json, content_text, metadata_json, inserted_at
    FROM {table}
    WHERE {where_scope}
      AND LOCATE(LOWER(CAST(? AS VARCHAR(4000))), LOWER(content_text)) > 0
    ORDER BY timestamp DESC
    FETCH FIRST {int(limit)} ROWS ONLY
    """
    return sql, (*scope_params, query)


def memory_session_delete_statements(
    table: str, session_id: str, app_name: str, user_id: str
) -> tuple[str, str, tuple[Any, ...]]:
    """Return count and delete statements removing memory rows for a session."""
    clauses = ["session_id = ?", "app_name = ?", "user_id = ?"]
    params: list[Any] = [session_id, app_name, user_id]
    where_sql = " AND ".join(clauses)
    return (
        f"SELECT COUNT(*) AS row_count FROM {table} WHERE {where_sql}",
        f"DELETE FROM {table} WHERE {where_sql}",
        tuple(params),
    )


def memory_retention_statements(
    table: str, days: int, app_name: str | None, scope: str | None
) -> tuple[str, str, tuple[Any, ...]]:
    """Return count and delete statements removing memory rows older than ``days``."""
    clauses = ["inserted_at < ?"]
    params: list[Any] = [utc_now() - dt.timedelta(days=days)]
    if app_name is not None:
        clauses.append("app_name = ?")
        params.append(app_name)
    if scope is not None:
        clauses.append("scope = ?")
        params.append(scope)
    where_sql = " AND ".join(clauses)
    return (
        f"SELECT COUNT(*) AS row_count FROM {table} WHERE {where_sql}",
        f"DELETE FROM {table} WHERE {where_sql}",
        tuple(params),
    )


def require_memory_enabled(enabled: bool) -> None:
    """Raise RuntimeError when memory storage is disabled."""
    if not enabled:
        msg = "Memory store is disabled"
        raise RuntimeError(msg)


def _constraint_prefix(table: str) -> str:
    """Return a dot-free identifier prefix for constraint and index names."""
    return table.replace(".", "_").replace('"', "")


def _catalog_names(name: str) -> tuple[str | None, str]:
    """Return the catalog schema and name of an ADK table or index."""
    return split_db2_table_name(name)
