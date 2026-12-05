"""IBM Db2 DRDA (pydrda) ADK stores for Google Agent Development Kit session and memory storage."""

import contextlib
import datetime as dt
from typing import TYPE_CHECKING, Any, ClassVar, cast

from sqlspec.adapters.pydrda.adk._memory import PydrdaAsyncADKMemoryStore, PydrdaSyncADKMemoryStore
from sqlspec.adapters.pydrda.adk._sql import (
    INDEX_EXISTS_SQL,
    MAX_STATE_MERGE_ATTEMPTS,
    TABLE_EXISTS_SQL,
    app_states_table_ddl,
    create_index_sql,
    create_missing_async,
    create_missing_sync,
    created_session_record,
    db2_schema_target,
    delete_session_events_sql,
    delete_session_sql,
    drop_table_sql,
    event_insert_params,
    event_record_from_row,
    events_index_specs,
    events_query,
    events_table_ddl,
    insert_event_sql,
    insert_session_sql,
    insert_state_sql,
    is_table_missing,
    json_dict,
    metadata_select_sql,
    metadata_table_ddl,
    metadata_value,
    raise_session_not_found,
    reconcile_db2_indexes_async,
    reconcile_db2_indexes_sync,
    retention_statements,
    select_app_state_sql,
    select_state_for_update_sql,
    select_user_state_sql,
    session_insert_params,
    session_list_query,
    session_ownership_sql,
    session_record_from_row,
    session_select_sql,
    sessions_index_specs,
    sessions_table_ddl,
    touch_session_sql,
    update_session_state_sql,
    update_state_sql,
    upsert_metadata_sql,
    upsert_state_sql,
    user_states_table_ddl,
    utc_now,
    validate_event_belongs_to_session,
)
from sqlspec.adapters.pydrda.config import PydrdaAsyncConfig, PydrdaSyncConfig
from sqlspec.adapters.pydrda.migrations import build_guarded_drop_table
from sqlspec.exceptions import DeadlockError, SerializationConflictError, SQLSpecError, UniqueViolationError
from sqlspec.extensions.adk import (
    BaseAsyncADKStore,
    BaseSyncADKStore,
    SessionOrderBy,
    StoredEvent,
    StoredSession,
    normalize_session_list_options,
)
from sqlspec.extensions.adk.converters import merge_scoped_state
from sqlspec.utils.serializers import to_json

if TYPE_CHECKING:
    from sqlspec.adapters.pydrda.driver import PydrdaAsyncDriver, PydrdaSyncDriver
    from sqlspec.migrations.schema import DropStatement, SchemaTarget

__all__ = ("PydrdaAsyncADKMemoryStore", "PydrdaAsyncADKStore", "PydrdaSyncADKMemoryStore", "PydrdaSyncADKStore")


class _PydrdaADKStoreMixin:
    """Table layout, index, drop, upsert, and event-query builders shared by the pydrda ADK session stores."""

    __slots__ = ()

    _max_table_name_parts: ClassVar[int] = 2

    if TYPE_CHECKING:
        _session_table: str
        _events_table: str
        _app_state_table: str
        _user_state_table: str
        _metadata_table: str
        _owner_id_column_ddl: str | None

    def downgrade_drops(self) -> "list[DropStatement]":
        """Return catalog-probed drops for the ADK tables in FK-safe order."""
        tables = (
            self._metadata_table,
            self._user_state_table,
            self._app_state_table,
            self._events_table,
            self._session_table,
        )
        return [build_guarded_drop_table(table, drop_table_sql(table)) for table in tables]

    def _table_specs(self) -> list[tuple[str, str]]:
        """Return each ADK table name with the DDL that creates it, in creation order."""
        return [
            (self._session_table, sessions_table_ddl(self._session_table, self._owner_id_column_ddl)),
            (self._events_table, events_table_ddl(self._events_table, self._session_table)),
            (self._app_state_table, app_states_table_ddl(self._app_state_table)),
            (self._user_state_table, user_states_table_ddl(self._user_state_table)),
            (self._metadata_table, metadata_table_ddl(self._metadata_table)),
        ]

    def _index_specs(self) -> list[tuple[str, str, str]]:
        return [*sessions_index_specs(self._session_table), *events_index_specs(self._events_table)]

    def _drop_app_states_table_sql(self) -> str:
        return drop_table_sql(self._app_state_table)

    def _drop_user_states_table_sql(self) -> str:
        return drop_table_sql(self._user_state_table)

    def _drop_metadata_table_sql(self) -> str:
        return drop_table_sql(self._metadata_table)

    def _drop_tables_sql(self) -> list[str]:
        return [
            self._drop_metadata_table_sql(),
            self._drop_user_states_table_sql(),
            self._drop_app_states_table_sql(),
            drop_table_sql(self._events_table),
            drop_table_sql(self._session_table),
        ]

    def _upsert_app_state_sql(self) -> str:
        return upsert_state_sql(self._app_state_table, ("app_name",))

    def _upsert_user_state_sql(self) -> str:
        return upsert_state_sql(self._user_state_table, ("app_name", "user_id"))

    def _select_app_state_for_update_sql(self) -> str:
        return select_state_for_update_sql(self._app_state_table, ("app_name",))

    def _select_user_state_for_update_sql(self) -> str:
        return select_state_for_update_sql(self._user_state_table, ("app_name", "user_id"))

    def _insert_app_state_sql(self) -> str:
        return insert_state_sql(self._app_state_table, ("app_name",))

    def _update_app_state_sql(self) -> str:
        return update_state_sql(self._app_state_table, ("app_name",))

    def _insert_user_state_sql(self) -> str:
        return insert_state_sql(self._user_state_table, ("app_name", "user_id"))

    def _update_user_state_sql(self) -> str:
        return update_state_sql(self._user_state_table, ("app_name", "user_id"))

    def _upsert_metadata_sql(self) -> str:
        return upsert_metadata_sql(self._metadata_table)

    def _events_query(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: dt.datetime | None = None,
        limit: int | None = None,
    ) -> tuple[str, tuple[Any, ...]]:
        return events_query(
            self._events_table, self._session_table, app_name, user_id, session_id, after_timestamp, limit
        )


class PydrdaSyncADKStore(_PydrdaADKStoreMixin, BaseSyncADKStore[PydrdaSyncConfig]):
    """Synchronous IBM Db2 DRDA (pydrda) ADK session/event store."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"
    connector_name: ClassVar[str] = "pydrda"

    def create_tables(self) -> None:
        """Create the ADK tables and indexes the Db2 catalog does not list."""
        if not self.create_schema_enabled:
            self.reconcile_schema()
            return

        with self._config.provide_session() as driver:
            for table, ddl in self._table_specs():
                create_missing_sync(driver, TABLE_EXISTS_SQL, table, ddl)
            for index_name, index_table, columns in self._index_specs():
                create_missing_sync(
                    driver,
                    INDEX_EXISTS_SQL,
                    index_name,
                    create_index_sql(index_table, index_name, columns),
                    table=index_table,
                )
            driver.commit()

    def create_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None = None,
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Create a new ADK session and optionally merge scoped state deltas."""
        session_state = dict(state)
        params = session_insert_params(
            session_id, app_name, user_id, session_state, self._owner_id_column_name is not None, owner_id
        )
        has_deltas = bool(app_state_delta or user_state_delta)
        max_attempts = MAX_STATE_MERGE_ATTEMPTS if has_deltas else 1
        for attempt in range(max_attempts):
            scoped_started = False
            with self._config.provide_session(transaction=True) as driver:
                try:
                    driver.execute(insert_session_sql(self._session_table, self._owner_id_column_name), params)
                    row = driver.select_one_or_none(
                        session_select_sql(self._session_table), (app_name, user_id, session_id)
                    )
                    scoped_started = True
                    current_app_state = (
                        self._apply_state_delta(
                            driver,
                            self._select_app_state_for_update_sql(),
                            self._insert_app_state_sql(),
                            self._update_app_state_sql(),
                            (app_name,),
                            app_state_delta,
                        )
                        if app_state_delta
                        else self._select_state(driver, select_app_state_sql(self._app_state_table), (app_name,))
                    )
                    current_user_state = (
                        self._apply_state_delta(
                            driver,
                            self._select_user_state_for_update_sql(),
                            self._insert_user_state_sql(),
                            self._update_user_state_sql(),
                            (app_name, user_id),
                            user_state_delta,
                        )
                        if user_state_delta
                        else self._select_state(
                            driver, select_user_state_sql(self._user_state_table), (app_name, user_id)
                        )
                    )
                    driver.commit()
                except (DeadlockError, SerializationConflictError, UniqueViolationError) as exc:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                    if (
                        (not isinstance(exc, UniqueViolationError) or scoped_started)
                        and has_deltas
                        and attempt + 1 < max_attempts
                    ):
                        continue
                    raise
                except Exception:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                    raise
                else:
                    record = created_session_record(row)
                    record["state"] = merge_scoped_state(record["state"], current_app_state, current_user_state)
                    return record
        msg = f"Failed to merge scoped state during create_session after {max_attempts} attempts."
        raise SerializationConflictError(msg)

    def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: int | dt.timedelta | None = None
    ) -> StoredSession | None:
        """Return a scoped session or None if absent."""
        should_renew = self._is_renewal_requested(renew_for)
        try:
            with self._provide_replica_session(primary=renew_for is not None) as driver:
                if should_renew:
                    driver.execute(touch_session_sql(self._session_table), (utc_now(), app_name, user_id, session_id))
                row = driver.select_one_or_none(
                    session_select_sql(self._session_table), (app_name, user_id, session_id)
                )
                if should_renew:
                    driver.commit()
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return None
            raise
        return session_record_from_row(row) if row is not None else None

    def update_session_state(self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]) -> None:
        """Replace a session durable state."""
        self._execute(
            update_session_state_sql(self._session_table),
            (to_json(state), utc_now(), app_name, user_id, session_id),
            commit=True,
        )

    def list_sessions(
        self,
        app_name: str,
        user_id: str | None = None,
        *,
        order_by: SessionOrderBy = "update_time",
        descending: bool = True,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[StoredSession]:
        """List ADK sessions for an application, optionally scoped to a user."""
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return []

        sql, params = session_list_query(
            self._session_table, app_name, user_id, column, direction, page_limit, page_offset
        )
        try:
            rows = self._execute_fetchall(sql, params, read=True)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return []
            raise
        return [session_record_from_row(row) for row in rows]

    def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete a session and its associated events atomically inside one transaction."""
        with self._config.provide_session(transaction=True) as driver:
            try:
                driver.execute(delete_session_events_sql(self._events_table), (app_name, user_id, session_id))
                driver.execute(delete_session_sql(self._session_table), (app_name, user_id, session_id))
                driver.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    driver.rollback()
                raise

    def append_event(self, event_record: StoredEvent) -> None:
        """Append an event after verifying session ownership."""
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        with self._config.provide_session() as driver:
            row = driver.select_one_or_none(session_ownership_sql(self._session_table), (session_id, app_name, user_id))
            if row is None:
                driver.rollback()
                msg = f"Session {session_id} not found for app={app_name!r}, user={user_id!r}"
                raise ValueError(msg)
            driver.execute(insert_event_sql(self._events_table), event_insert_params(event_record))
            driver.commit()

    def append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Atomically append an event and update durable session/scoped state."""
        validate_event_belongs_to_session(event_record, app_name, user_id, session_id)
        session_state = dict(state)
        has_deltas = bool(app_state_delta or user_state_delta)
        max_attempts = MAX_STATE_MERGE_ATTEMPTS if has_deltas else 1
        for attempt in range(max_attempts):
            scoped_started = False
            with self._config.provide_session(transaction=True) as driver:
                try:
                    driver.execute(
                        update_session_state_sql(self._session_table),
                        (to_json(session_state), utc_now(), app_name, user_id, session_id),
                    )
                    row = driver.select_one_or_none(
                        session_select_sql(self._session_table), (app_name, user_id, session_id)
                    )
                    if row is None:
                        raise_session_not_found(session_id)
                    driver.execute(insert_event_sql(self._events_table), event_insert_params(event_record))
                    scoped_started = True
                    merged_app_state = (
                        self._apply_state_delta(
                            driver,
                            self._select_app_state_for_update_sql(),
                            self._insert_app_state_sql(),
                            self._update_app_state_sql(),
                            (app_name,),
                            app_state_delta,
                        )
                        if app_state_delta
                        else None
                    )
                    merged_user_state = (
                        self._apply_state_delta(
                            driver,
                            self._select_user_state_for_update_sql(),
                            self._insert_user_state_sql(),
                            self._update_user_state_sql(),
                            (app_name, user_id),
                            user_state_delta,
                        )
                        if user_state_delta
                        else None
                    )
                    driver.commit()
                except (DeadlockError, SerializationConflictError, UniqueViolationError) as exc:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                    if (
                        (not isinstance(exc, UniqueViolationError) or scoped_started)
                        and has_deltas
                        and attempt + 1 < max_attempts
                    ):
                        continue
                    raise
                except Exception:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                    raise
                else:
                    record = session_record_from_row(row)
                    record["state"] = merge_scoped_state(record["state"], merged_app_state, merged_user_state)
                    return record
        msg = f"Failed to merge scoped state during append_event_and_update_state after {max_attempts} attempts."
        raise SerializationConflictError(msg)

    def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: dt.datetime | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        """Return events for a scoped session ordered by event timestamp."""
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            msg = "limit must be non-negative"
            raise ValueError(msg)
        if limit == 0:
            return []
        sql, params = self._events_query(app_name, user_id, session_id, after_timestamp, limit)
        try:
            rows = self._execute_fetchall(sql, params, read=True)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return []
            raise
        if limit is not None:
            rows = list(reversed(rows))
        return [event_record_from_row(row) for row in rows]

    def delete_expired_events(self, before: dt.datetime, app_name: str | None = None) -> int:
        """Delete events older than before using transactional count-then-delete."""
        return self._delete_counted(*retention_statements(self._events_table, "timestamp", before, app_name))

    def delete_idle_sessions(self, updated_before: dt.datetime, app_name: str | None = None) -> int:
        """Delete sessions whose update_time is older than updated_before using transactional count-then-delete."""
        return self._delete_counted(*retention_statements(self._session_table, "update_time", updated_before, app_name))

    def delete_idle_user_states(self, updated_before: dt.datetime, app_name: str | None = None) -> int:
        """Delete user state rows whose update_time is older than updated_before using transactional count-then-delete."""
        return self._delete_counted(
            *retention_statements(self._user_state_table, "update_time", updated_before, app_name)
        )

    def get_app_state(self, app_name: str) -> dict[str, Any] | None:
        """Return app-scoped state."""
        row = self._fetch_scoped_row(select_app_state_sql(self._app_state_table), (app_name,))
        return json_dict(row["state"]) if row is not None else None

    def get_user_state(self, app_name: str, user_id: str) -> dict[str, Any] | None:
        """Return user-scoped state."""
        row = self._fetch_scoped_row(select_user_state_sql(self._user_state_table), (app_name, user_id))
        return json_dict(row["state"]) if row is not None else None

    def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        """Insert or update app-scoped state."""
        self._execute(self._upsert_app_state_sql(), (app_name, to_json(state), utc_now()), commit=True)

    def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        """Insert or update user-scoped state."""
        self._execute(self._upsert_user_state_sql(), (app_name, user_id, to_json(state), utc_now()), commit=True)

    def get_metadata(self, key: str) -> str | None:
        """Return a metadata value."""
        return metadata_value(self._fetch_scoped_row(metadata_select_sql(self._metadata_table), (key,)))

    def set_metadata(self, key: str, value: str) -> None:
        """Set a metadata key-value pair."""
        self._execute(self._upsert_metadata_sql(), (key, value), commit=True)

    def get_schema_targets_sync(self, driver: Any) -> "list[SchemaTarget]":
        """Return Db2 session-store SchemaTarget definitions without opening a session."""
        del driver
        return self._schema_targets()

    def reconcile_companion_objects_sync(self, driver: Any) -> None:
        """Create missing Db2 ADK session and event indexes without committing."""
        reconcile_db2_indexes_sync(driver, self._index_specs())

    def _sessions_table_ddl(self) -> str:
        """Return Db2 DDL for the sessions table."""
        return sessions_table_ddl(self._session_table, self._owner_id_column_ddl)

    def _events_table_ddl(self) -> str:
        """Return Db2 DDL for the events table."""
        return events_table_ddl(self._events_table, self._session_table)

    def _app_states_table_ddl(self) -> str:
        """Return Db2 DDL for the app-scoped state table."""
        return app_states_table_ddl(self._app_state_table)

    def _user_states_table_ddl(self) -> str:
        """Return Db2 DDL for the user-scoped state table."""
        return user_states_table_ddl(self._user_state_table)

    def _metadata_table_ddl(self) -> str:
        """Return Db2 DDL for the ADK metadata table."""
        return metadata_table_ddl(self._metadata_table)

    def _schema_targets(self) -> "list[SchemaTarget]":
        """Build Db2 SchemaTarget definitions for all ADK session tables."""
        ddl_targets = (
            (self._session_table, self._sessions_table_ddl()),
            (self._events_table, self._events_table_ddl()),
            (self._app_state_table, self._app_states_table_ddl()),
            (self._user_state_table, self._user_states_table_ddl()),
            (self._metadata_table, self._metadata_table_ddl()),
        )
        return [db2_schema_target(table, ddl) for table, ddl in ddl_targets]

    def _fetch_scoped_row(self, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
        """Read one row, treating a missing table as no row."""
        try:
            return self._execute_fetchone(sql, params)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return None
            raise

    def _select_state(self, driver: "PydrdaSyncDriver", sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
        try:
            row = driver.select_one_or_none(sql, params)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return None
            raise
        return json_dict(row["state"]) if row is not None else None

    def _apply_state_delta(
        self,
        driver: "PydrdaSyncDriver",
        lock_sql: str,
        insert_sql: str,
        update_sql: str,
        key_params: tuple[Any, ...],
        delta: dict[str, Any],
    ) -> dict[str, Any]:
        row = driver.select_one_or_none(lock_sql, key_params)
        if row is None:
            merged = dict(delta)
            driver.execute(insert_sql, (*key_params, to_json(merged), utc_now()))
            return merged
        existing = json_dict(row["state"])
        merged = {**existing, **delta}
        driver.execute(update_sql, (to_json(merged), utc_now(), *key_params))
        return merged

    def _delete_counted(self, count_sql: str, delete_sql: str, params: tuple[Any, ...]) -> int:
        """Count matching rows before deleting inside one transaction when pyDRDA returns rowcount -1."""
        try:
            with self._config.provide_session(transaction=True) as driver:
                try:
                    counted = int(driver.select_value(count_sql, params) or 0)
                    result = driver.execute(delete_sql, params)
                    driver.commit()
                except Exception:
                    with contextlib.suppress(Exception):
                        driver.rollback()
                    raise
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return 0
            raise
        return int(result.rows_affected) if result.rows_affected >= 0 else counted

    def _execute_fetchone(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        with self._config.provide_session() as driver:
            return driver.select_one_or_none(sql, params)

    def _execute_fetchall(self, sql: str, params: tuple[Any, ...] = (), *, read: bool = False) -> list[dict[str, Any]]:
        with self._provide_replica_session(primary=not read) as driver:
            return cast("list[dict[str, Any]]", driver.select(sql, params))

    def _execute(self, sql: str, params: tuple[Any, ...] = (), *, commit: bool = False) -> int:
        with self._config.provide_session() as driver:
            result = driver.execute(sql, params)
            if commit:
                driver.commit()
            return int(result.rows_affected)


class PydrdaAsyncADKStore(_PydrdaADKStoreMixin, BaseAsyncADKStore[PydrdaAsyncConfig]):
    """Asynchronous IBM Db2 DRDA (pydrda) ADK session/event store."""

    __slots__ = ()

    adapter_name: ClassVar[str | None] = "pydrda"
    connector_name: ClassVar[str] = "pydrda"

    async def create_tables(self) -> None:
        """Create the ADK tables and indexes the Db2 catalog does not list."""
        if not self.create_schema_enabled:
            await self.reconcile_schema()
            return

        async with self._config.provide_session() as driver:
            for table, ddl in self._table_specs():
                await create_missing_async(driver, TABLE_EXISTS_SQL, table, ddl)
            for index_name, index_table, columns in self._index_specs():
                await create_missing_async(
                    driver,
                    INDEX_EXISTS_SQL,
                    index_name,
                    create_index_sql(index_table, index_name, columns),
                    table=index_table,
                )
            await driver.commit()

    async def create_session(
        self,
        session_id: str,
        app_name: str,
        user_id: str,
        state: dict[str, Any],
        owner_id: Any | None = None,
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Create a new ADK session and optionally merge scoped state deltas."""
        session_state = dict(state)
        params = session_insert_params(
            session_id, app_name, user_id, session_state, self._owner_id_column_name is not None, owner_id
        )
        has_deltas = bool(app_state_delta or user_state_delta)
        max_attempts = MAX_STATE_MERGE_ATTEMPTS if has_deltas else 1
        for attempt in range(max_attempts):
            scoped_started = False
            async with self._config.provide_session(transaction=True) as driver:
                try:
                    await driver.execute(insert_session_sql(self._session_table, self._owner_id_column_name), params)
                    row = await driver.select_one_or_none(
                        session_select_sql(self._session_table), (app_name, user_id, session_id)
                    )
                    scoped_started = True
                    current_app_state = (
                        await self._apply_state_delta(
                            driver,
                            self._select_app_state_for_update_sql(),
                            self._insert_app_state_sql(),
                            self._update_app_state_sql(),
                            (app_name,),
                            app_state_delta,
                        )
                        if app_state_delta
                        else await self._select_state(driver, select_app_state_sql(self._app_state_table), (app_name,))
                    )
                    current_user_state = (
                        await self._apply_state_delta(
                            driver,
                            self._select_user_state_for_update_sql(),
                            self._insert_user_state_sql(),
                            self._update_user_state_sql(),
                            (app_name, user_id),
                            user_state_delta,
                        )
                        if user_state_delta
                        else await self._select_state(
                            driver, select_user_state_sql(self._user_state_table), (app_name, user_id)
                        )
                    )
                    await driver.commit()
                except (DeadlockError, SerializationConflictError, UniqueViolationError) as exc:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                    if (
                        (not isinstance(exc, UniqueViolationError) or scoped_started)
                        and has_deltas
                        and attempt + 1 < max_attempts
                    ):
                        continue
                    raise
                except Exception:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                    raise
                else:
                    record = created_session_record(row)
                    record["state"] = merge_scoped_state(record["state"], current_app_state, current_user_state)
                    return record
        msg = f"Failed to merge scoped state during create_session after {max_attempts} attempts."
        raise SerializationConflictError(msg)

    async def get_session(
        self, app_name: str, user_id: str, session_id: str, *, renew_for: int | dt.timedelta | None = None
    ) -> StoredSession | None:
        """Return a scoped session or None if absent."""
        should_renew = self._is_renewal_requested(renew_for)
        try:
            async with self._provide_replica_session(primary=renew_for is not None) as driver:
                if should_renew:
                    await driver.execute(
                        touch_session_sql(self._session_table), (utc_now(), app_name, user_id, session_id)
                    )
                row = await driver.select_one_or_none(
                    session_select_sql(self._session_table), (app_name, user_id, session_id)
                )
                if should_renew:
                    await driver.commit()
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return None
            raise
        return session_record_from_row(row) if row is not None else None

    async def update_session_state(self, app_name: str, user_id: str, session_id: str, state: dict[str, Any]) -> None:
        """Replace a session durable state."""
        await self._execute(
            update_session_state_sql(self._session_table),
            (to_json(state), utc_now(), app_name, user_id, session_id),
            commit=True,
        )

    async def list_sessions(
        self,
        app_name: str,
        user_id: str | None = None,
        *,
        order_by: SessionOrderBy = "update_time",
        descending: bool = True,
        limit: int | None = None,
        offset: int | None = None,
    ) -> list[StoredSession]:
        """List ADK sessions for an application, optionally scoped to a user."""
        column, direction, page_limit, page_offset = normalize_session_list_options(order_by, descending, limit, offset)
        if page_limit == 0:
            return []

        sql, params = session_list_query(
            self._session_table, app_name, user_id, column, direction, page_limit, page_offset
        )
        try:
            rows = await self._execute_fetchall(sql, params, read=True)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return []
            raise
        return [session_record_from_row(row) for row in rows]

    async def delete_session(self, app_name: str, user_id: str, session_id: str) -> None:
        """Delete a session and its associated events atomically inside one transaction."""
        async with self._config.provide_session(transaction=True) as driver:
            try:
                await driver.execute(delete_session_events_sql(self._events_table), (app_name, user_id, session_id))
                await driver.execute(delete_session_sql(self._session_table), (app_name, user_id, session_id))
                await driver.commit()
            except Exception:
                with contextlib.suppress(Exception):
                    await driver.rollback()
                raise

    async def append_event(self, event_record: StoredEvent) -> None:
        """Append an event after verifying session ownership."""
        app_name = event_record["app_name"]
        user_id = event_record["user_id"]
        session_id = event_record["session_id"]
        async with self._config.provide_session() as driver:
            row = await driver.select_one_or_none(
                session_ownership_sql(self._session_table), (session_id, app_name, user_id)
            )
            if row is None:
                await driver.rollback()
                msg = f"Session {session_id} not found for app={app_name!r}, user={user_id!r}"
                raise ValueError(msg)
            await driver.execute(insert_event_sql(self._events_table), event_insert_params(event_record))
            await driver.commit()

    async def append_event_and_update_state(
        self,
        event_record: StoredEvent,
        app_name: str,
        user_id: str,
        session_id: str,
        state: dict[str, Any],
        *,
        app_state_delta: dict[str, Any] | None = None,
        user_state_delta: dict[str, Any] | None = None,
    ) -> StoredSession:
        """Atomically append an event and update durable session/scoped state."""
        validate_event_belongs_to_session(event_record, app_name, user_id, session_id)
        session_state = dict(state)
        has_deltas = bool(app_state_delta or user_state_delta)
        max_attempts = MAX_STATE_MERGE_ATTEMPTS if has_deltas else 1
        for attempt in range(max_attempts):
            scoped_started = False
            async with self._config.provide_session(transaction=True) as driver:
                try:
                    await driver.execute(
                        update_session_state_sql(self._session_table),
                        (to_json(session_state), utc_now(), app_name, user_id, session_id),
                    )
                    row = await driver.select_one_or_none(
                        session_select_sql(self._session_table), (app_name, user_id, session_id)
                    )
                    if row is None:
                        raise_session_not_found(session_id)
                    await driver.execute(insert_event_sql(self._events_table), event_insert_params(event_record))
                    scoped_started = True
                    merged_app_state = (
                        await self._apply_state_delta(
                            driver,
                            self._select_app_state_for_update_sql(),
                            self._insert_app_state_sql(),
                            self._update_app_state_sql(),
                            (app_name,),
                            app_state_delta,
                        )
                        if app_state_delta
                        else None
                    )
                    merged_user_state = (
                        await self._apply_state_delta(
                            driver,
                            self._select_user_state_for_update_sql(),
                            self._insert_user_state_sql(),
                            self._update_user_state_sql(),
                            (app_name, user_id),
                            user_state_delta,
                        )
                        if user_state_delta
                        else None
                    )
                    await driver.commit()
                except (DeadlockError, SerializationConflictError, UniqueViolationError) as exc:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                    if (
                        (not isinstance(exc, UniqueViolationError) or scoped_started)
                        and has_deltas
                        and attempt + 1 < max_attempts
                    ):
                        continue
                    raise
                except Exception:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                    raise
                else:
                    record = session_record_from_row(row)
                    record["state"] = merge_scoped_state(record["state"], merged_app_state, merged_user_state)
                    return record
        msg = f"Failed to merge scoped state during append_event_and_update_state after {max_attempts} attempts."
        raise SerializationConflictError(msg)

    async def get_events(
        self,
        app_name: str,
        user_id: str,
        session_id: str,
        after_timestamp: dt.datetime | None = None,
        limit: int | None = None,
    ) -> list[StoredEvent]:
        """Return events for a scoped session ordered by event timestamp."""
        if limit is not None and (isinstance(limit, bool) or limit < 0):
            msg = "limit must be non-negative"
            raise ValueError(msg)
        if limit == 0:
            return []
        sql, params = self._events_query(app_name, user_id, session_id, after_timestamp, limit)
        try:
            rows = await self._execute_fetchall(sql, params, read=True)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return []
            raise
        if limit is not None:
            rows = list(reversed(rows))
        return [event_record_from_row(row) for row in rows]

    async def delete_expired_events(self, before: dt.datetime, app_name: str | None = None) -> int:
        """Delete events older than before using transactional count-then-delete."""
        return await self._delete_counted(*retention_statements(self._events_table, "timestamp", before, app_name))

    async def delete_idle_sessions(self, updated_before: dt.datetime, app_name: str | None = None) -> int:
        """Delete sessions whose update_time is older than updated_before using transactional count-then-delete."""
        return await self._delete_counted(
            *retention_statements(self._session_table, "update_time", updated_before, app_name)
        )

    async def delete_idle_user_states(self, updated_before: dt.datetime, app_name: str | None = None) -> int:
        """Delete user state rows whose update_time is older than updated_before using transactional count-then-delete."""
        return await self._delete_counted(
            *retention_statements(self._user_state_table, "update_time", updated_before, app_name)
        )

    async def get_app_state(self, app_name: str) -> dict[str, Any] | None:
        """Return app-scoped state."""
        row = await self._fetch_scoped_row(select_app_state_sql(self._app_state_table), (app_name,))
        return json_dict(row["state"]) if row is not None else None

    async def get_user_state(self, app_name: str, user_id: str) -> dict[str, Any] | None:
        """Return user-scoped state."""
        row = await self._fetch_scoped_row(select_user_state_sql(self._user_state_table), (app_name, user_id))
        return json_dict(row["state"]) if row is not None else None

    async def upsert_app_state(self, app_name: str, state: dict[str, Any]) -> None:
        """Insert or update app-scoped state."""
        await self._execute(self._upsert_app_state_sql(), (app_name, to_json(state), utc_now()), commit=True)

    async def upsert_user_state(self, app_name: str, user_id: str, state: dict[str, Any]) -> None:
        """Insert or update user-scoped state."""
        await self._execute(self._upsert_user_state_sql(), (app_name, user_id, to_json(state), utc_now()), commit=True)

    async def get_metadata(self, key: str) -> str | None:
        """Return a metadata value."""
        return metadata_value(await self._fetch_scoped_row(metadata_select_sql(self._metadata_table), (key,)))

    async def set_metadata(self, key: str, value: str) -> None:
        """Set a metadata key-value pair."""
        await self._execute(self._upsert_metadata_sql(), (key, value), commit=True)

    async def get_schema_targets_async(self, driver: Any) -> "list[SchemaTarget]":
        """Return Db2 session-store SchemaTarget definitions without opening a session."""
        del driver
        return await self._schema_targets()

    async def reconcile_companion_objects_async(self, driver: Any) -> None:
        """Create missing Db2 ADK session and event indexes without committing."""
        await reconcile_db2_indexes_async(driver, self._index_specs())

    async def _sessions_table_ddl(self) -> str:
        """Return Db2 DDL for the sessions table."""
        return sessions_table_ddl(self._session_table, self._owner_id_column_ddl)

    async def _events_table_ddl(self) -> str:
        """Return Db2 DDL for the events table."""
        return events_table_ddl(self._events_table, self._session_table)

    async def _app_states_table_ddl(self) -> str:
        """Return Db2 DDL for the app-scoped state table."""
        return app_states_table_ddl(self._app_state_table)

    async def _user_states_table_ddl(self) -> str:
        """Return Db2 DDL for the user-scoped state table."""
        return user_states_table_ddl(self._user_state_table)

    async def _metadata_table_ddl(self) -> str:
        """Return Db2 DDL for the ADK metadata table."""
        return metadata_table_ddl(self._metadata_table)

    async def _schema_targets(self) -> "list[SchemaTarget]":
        """Build Db2 SchemaTarget definitions for all ADK session tables."""
        ddl_targets = (
            (self._session_table, await self._sessions_table_ddl()),
            (self._events_table, await self._events_table_ddl()),
            (self._app_state_table, await self._app_states_table_ddl()),
            (self._user_state_table, await self._user_states_table_ddl()),
            (self._metadata_table, await self._metadata_table_ddl()),
        )
        return [db2_schema_target(table, ddl) for table, ddl in ddl_targets]

    async def _fetch_scoped_row(self, sql: str, params: tuple[Any, ...]) -> dict[str, Any] | None:
        """Read one row, treating a missing table as no row."""
        try:
            async with self._config.provide_session() as driver:
                return await driver.select_one_or_none(sql, params)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return None
            raise

    async def _select_state(
        self, driver: "PydrdaAsyncDriver", sql: str, params: tuple[Any, ...]
    ) -> dict[str, Any] | None:
        try:
            row = await driver.select_one_or_none(sql, params)
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return None
            raise
        return json_dict(row["state"]) if row is not None else None

    async def _apply_state_delta(
        self,
        driver: "PydrdaAsyncDriver",
        lock_sql: str,
        insert_sql: str,
        update_sql: str,
        key_params: tuple[Any, ...],
        delta: dict[str, Any],
    ) -> dict[str, Any]:
        row = await driver.select_one_or_none(lock_sql, key_params)
        if row is None:
            merged = dict(delta)
            await driver.execute(insert_sql, (*key_params, to_json(merged), utc_now()))
            return merged
        existing = json_dict(row["state"])
        merged = {**existing, **delta}
        await driver.execute(update_sql, (to_json(merged), utc_now(), *key_params))
        return merged

    async def _delete_counted(self, count_sql: str, delete_sql: str, params: tuple[Any, ...]) -> int:
        """Count matching rows before deleting inside one transaction when pyDRDA returns rowcount -1."""
        try:
            async with self._config.provide_session(transaction=True) as driver:
                try:
                    counted = int(await driver.select_value(count_sql, params) or 0)
                    result = await driver.execute(delete_sql, params)
                    await driver.commit()
                except Exception:
                    with contextlib.suppress(Exception):
                        await driver.rollback()
                    raise
        except SQLSpecError as exc:
            if is_table_missing(exc):
                return 0
            raise
        return int(result.rows_affected) if result.rows_affected >= 0 else counted

    async def _execute_fetchall(
        self, sql: str, params: tuple[Any, ...] = (), *, read: bool = False
    ) -> list[dict[str, Any]]:
        async with self._provide_replica_session(primary=not read) as driver:
            return cast("list[dict[str, Any]]", await driver.select(sql, params))

    async def _execute(self, sql: str, params: tuple[Any, ...] = (), *, commit: bool = False) -> int:
        async with self._config.provide_session() as driver:
            result = await driver.execute(sql, params)
            if commit:
                await driver.commit()
            return int(result.rows_affected)
