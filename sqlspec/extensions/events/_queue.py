"""Table-backed queue implementation for EventChannel."""

import asyncio
import math
import time
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from functools import partial
from typing import TYPE_CHECKING, Any, ClassVar, Final, cast, final

from sqlspec.core.statement import SQL, StatementConfig
from sqlspec.exceptions import EventChannelError, ImproperConfigurationError, with_cause
from sqlspec.extensions.events._hints import EventRuntimeHints, get_runtime_hints, resolve_adapter_name
from sqlspec.extensions.events._models import EventMessage
from sqlspec.extensions.events._names import normalize_queue_table_name
from sqlspec.extensions.events._payload import coerce_dict, coerce_optional_dict, parse_event_timestamp
from sqlspec.extensions.events.primitives import claim_verified, lock_clause, row_limit_clause, select_limit_prefix
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers._json import from_json
from sqlspec.utils.sync_tools import exit_async_context
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Sequence
    from contextlib import AbstractAsyncContextManager, AbstractContextManager
    from threading import Event

    from sqlspec.config import DatabaseConfigProtocol
    from sqlspec.driver._async import AsyncDriverAdapterBase
    from sqlspec.driver._sync import SyncDriverAdapterBase

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("AsyncTableEventQueue", "SyncTableEventQueue", "build_queue_backend")

logger: Final = get_logger("sqlspec.events.queue")


_PENDING_STATUS: Final = "pending"
_LEASED_STATUS: Final = "leased"
_ACKED_STATUS: Final = "acked"
_FAILED_STATUS: Final = "failed"
_DEFAULT_TABLE: Final = "sqlspec_event_queue"
_MAX_TRACKED_LEASES: Final = 10_000


class _BaseTableEventQueue:
    """Base class with shared SQL generation and hydration logic."""

    __slots__ = (
        "_ack_statement",
        "_acked_cleanup_statement",
        "_claim_statement",
        "_cleanup_on_ack",
        "_config",
        "_delete_by_id_statement",
        "_dialect",
        "_fail_statement",
        "_insert_statement",
        "_lease_lock",
        "_lease_seconds",
        "_leases",
        "_max_attempts",
        "_max_claim_attempts",
        "_nack_statement",
        "_retention_seconds",
        "_retry_backoff_seconds",
        "_runtime",
        "_select_by_id_statement",
        "_select_claimable_by_id_statement",
        "_select_for_update",
        "_select_statement",
        "_statement_config",
        "_supports_reliable_rowcount",
        "_table_name",
        "_use_run_in_transaction",
    )

    def __init__(
        self,
        config: "DatabaseConfigProtocol[Any, Any, Any]",
        *,
        queue_table: str | None = None,
        lease_seconds: int | None = None,
        retention_seconds: int | None = None,
        select_for_update: bool | None = None,
        skip_locked: bool | None = None,
        cleanup_on_ack: bool = True,
        use_run_in_transaction: bool = False,
        max_attempts: int = 5,
        retry_backoff_seconds: float = 1.0,
    ) -> None:
        if isinstance(max_attempts, bool) or max_attempts < 1:
            msg = "max_attempts must be at least 1"
            raise ImproperConfigurationError(msg)
        if (
            isinstance(retry_backoff_seconds, bool)
            or not math.isfinite(retry_backoff_seconds)
            or retry_backoff_seconds < 0
        ):
            msg = "retry_backoff_seconds must be a finite non-negative number"
            raise ImproperConfigurationError(msg)
        self._config = config
        self._statement_config = config.statement_config
        self._runtime = config.get_observability_runtime()
        self._dialect = str(self._statement_config.dialect or "").lower() if self._statement_config else ""
        self._lease_lock = _Lock()
        self._leases: dict[str, tuple[str, datetime]] = {}
        self._table_name = normalize_queue_table_name(queue_table or _DEFAULT_TABLE)
        self._lease_seconds = 30 if lease_seconds is None else lease_seconds
        self._retention_seconds = 86_400 if retention_seconds is None else retention_seconds
        self._max_attempts = int(max_attempts)
        self._retry_backoff_seconds = float(retry_backoff_seconds)
        self._max_claim_attempts = 5
        self._select_for_update = bool(select_for_update)
        self._cleanup_on_ack = bool(cleanup_on_ack)
        self._supports_reliable_rowcount = bool(getattr(config, "supports_reliable_rowcount", True))
        self._use_run_in_transaction = bool(use_run_in_transaction)
        self._insert_statement = self._insert_sql()
        self._select_statement = self._select_sql(self._select_for_update, bool(skip_locked))
        self._select_by_id_statement = self._select_by_id_sql()
        self._select_claimable_by_id_statement = self._select_claimable_by_id_sql()
        self._claim_statement = self._claim_sql()
        self._ack_statement = self._ack_sql()
        self._nack_statement = self._nack_sql()
        self._fail_statement = self._fail_sql()
        self._acked_cleanup_statement = self._cleanup_sql()
        self._delete_by_id_statement = self._delete_by_id_sql()

    @property
    def statement_config(self) -> "StatementConfig":
        return self._statement_config

    def _insert_sql(self) -> str:
        columns = "event_id, channel, payload_json, metadata_json, status, available_at, lease_expires_at, attempts, created_at"
        if self._dialect == "snowflake":
            values = ":event_id, :channel, PARSE_JSON(:payload_json), PARSE_JSON(:metadata_json), :status, :available_at, :lease_expires_at, :attempts, :created_at"
            return f"INSERT INTO {self._table_name} ({columns}) SELECT {values}"
        values = ":event_id, :channel, :payload_json, :metadata_json, :status, :available_at, :lease_expires_at, :attempts, :created_at"
        return f"INSERT INTO {self._table_name} ({columns}) VALUES ({values})"

    def _normalize_queue_row(self, row: "dict[str, Any] | None") -> "dict[str, Any] | None":
        if row is None or self._dialect != "snowflake":
            return row
        return {key.lower(): value for key, value in row.items()}

    def _select_sql(self, select_for_update: bool, skip_locked: bool) -> str:
        top_clause = select_limit_prefix(self._dialect, 1)
        limit_clause = "" if self._uses_oracle_locking_select(select_for_update) else self._row_limit_clause()
        base = (
            f"SELECT {top_clause}event_id, channel, payload_json, metadata_json, attempts, available_at, "
            f"lease_expires_at, created_at FROM {self._table_name} "
            "WHERE channel = :channel AND available_at <= :available_cutoff "
            "AND (status = :pending_status OR (status = :leased_status "
            "AND (lease_expires_at IS NULL OR lease_expires_at <= :lease_cutoff))) "
            "AND attempts < :max_attempts ORDER BY created_at ASC, event_id ASC"
        )
        locking_clause = lock_clause(
            select_for_update=select_for_update, skip_locked=skip_locked, dialect=self._dialect
        )
        return base + limit_clause + locking_clause

    def _select_by_id_sql(self) -> str:
        top_clause = select_limit_prefix(self._dialect, 1)
        limit_clause = self._row_limit_clause()
        base = f"SELECT {top_clause}event_id, channel, status, payload_json, metadata_json, attempts, available_at, lease_expires_at, created_at FROM {self._table_name} WHERE event_id = :event_id"
        return base + limit_clause

    def _select_claimable_by_id_sql(self) -> str:
        top_clause = select_limit_prefix(self._dialect, 1)
        limit_clause = self._row_limit_clause()
        base = (
            f"SELECT {top_clause}event_id, channel, payload_json, metadata_json, attempts, available_at, "
            f"lease_expires_at, created_at FROM {self._table_name} "
            "WHERE event_id = :event_id AND channel = :channel AND available_at <= :available_cutoff "
            "AND (status = :pending_status OR (status = :leased_status "
            "AND (lease_expires_at IS NULL OR lease_expires_at <= :lease_cutoff))) "
            "AND attempts < :max_attempts"
        )
        return base + limit_clause

    def _row_limit_clause(self) -> str:
        return row_limit_clause(self._dialect, 1)

    def _uses_oracle_locking_select(self, select_for_update: bool | None = None) -> bool:
        locking_enabled = self._select_for_update if select_for_update is None else select_for_update
        return bool(locking_enabled) and "oracle" in self._dialect

    def _next_empty_poll_delay(self, channel: str, poll_interval: "float | None") -> float:
        """Record and return the bounded empty-poll delay for a channel."""
        _ = channel
        if poll_interval is None or poll_interval <= 0:
            return 0.0
        delay = poll_interval
        self._runtime.record_metric("events.poll.backoff", delay)
        return delay

    def _claim_sql(self) -> str:
        return (
            f"UPDATE {self._table_name} SET status = :claimed_status, lease_expires_at = :lease_expires_at, "
            "attempts = attempts + 1 WHERE event_id = :event_id "
            "AND (status = :pending_status OR (status = :leased_status "
            "AND (lease_expires_at IS NULL OR lease_expires_at <= :lease_reentry_cutoff))) "
            "AND channel = :channel AND available_at <= :available_cutoff AND attempts < :max_attempts"
        )

    def _ack_sql(self) -> str:
        return (
            f"UPDATE {self._table_name} SET status = :acked, acknowledged_at = :acked_at "
            f"WHERE {self._owned_lease_predicate()}"
        )

    def _nack_sql(self) -> str:
        return (
            f"UPDATE {self._table_name} SET status = :pending, lease_expires_at = NULL, "
            f"available_at = :available_at WHERE {self._owned_lease_predicate()}"
        )

    def _fail_sql(self) -> str:
        return (
            f"UPDATE {self._table_name} SET status = :failed_status, lease_expires_at = NULL "
            f"WHERE {self._owned_lease_predicate()}"
        )

    def _cleanup_sql(self) -> str:
        return f"DELETE FROM {self._table_name} WHERE status = :acked AND acknowledged_at IS NOT NULL AND acknowledged_at <= :cutoff"

    def _delete_by_id_sql(self) -> str:
        return f"DELETE FROM {self._table_name} WHERE {self._owned_lease_predicate()}"

    @staticmethod
    def _owned_lease_predicate() -> str:
        return (
            "event_id = :event_id AND channel = :channel AND status = :leased_status "
            "AND lease_expires_at = :lease_expires_at"
        )

    def _record_lease(self, event_id: str, channel: str, leased_until: "datetime") -> None:
        """Remember the lease this queue instance holds for a claimed event."""
        with self._lease_lock:
            self._leases.pop(event_id, None)
            if len(self._leases) >= _MAX_TRACKED_LEASES:
                self._leases.pop(next(iter(self._leases)))
            self._leases[event_id] = (channel, leased_until)

    def _claimed_event(self, row: "dict[str, Any]", leased_until: "datetime") -> EventMessage:
        event = self._hydrate_event(row, leased_until, increment_attempts=True)
        self._record_lease(event.event_id, event.channel, leased_until)
        return event

    def _peek_lease(self, event_id: str) -> "tuple[str, datetime] | None":
        with self._lease_lock:
            return self._leases.get(event_id)

    def _release_lease(self, event_id: str, expected_lease: "tuple[str, datetime]") -> None:
        with self._lease_lock:
            if self._leases.get(event_id) == expected_lease:
                self._leases.pop(event_id, None)

    def _requires_row_verification(self, rows_affected: "int | None") -> bool:
        """Return whether a zero, negative, or missing rowcount needs post-write row inspection."""
        if rows_affected is None or rows_affected < 0:
            return True
        return rows_affected == 0 and not self._supports_reliable_rowcount

    def _owned_row(self, row: "dict[str, Any] | None", lease: "tuple[str, datetime]") -> "dict[str, Any] | None":
        """Return the row when it still carries the unexpired leased status claimed by this instance."""
        channel, leased_until = lease
        if (
            row is None
            or row.get("channel") != channel
            or row.get("status") != _LEASED_STATUS
            or leased_until <= self._utcnow()
            or not claim_verified(row, leased_until)
        ):
            return None
        return row

    @staticmethod
    def _owned_write_applied(
        row: "dict[str, Any] | None", leased_until: "datetime", *, expected_status: "str | None"
    ) -> bool:
        """Return whether a lease-guarded write that reported no reliable rowcount took effect.

        Args:
            row: The event row read after the write, or ``None`` when it no longer exists.
            leased_until: The lease this instance held.
            expected_status: Expected target status after update, or ``None`` after deletion.

        Returns:
            ``True`` when the stored row matches the expected post-write state.
        """
        if expected_status is None:
            return row is None
        if row is None or row.get("status") != expected_status:
            return False
        lease_value = row.get("lease_expires_at")
        if expected_status == _ACKED_STATUS:
            return lease_value is not None and parse_event_timestamp(lease_value) == leased_until
        return lease_value is None

    @staticmethod
    def _owned_parameters(row: "dict[str, Any]") -> "dict[str, Any]":
        return {
            "event_id": row["event_id"],
            "channel": row["channel"],
            "leased_status": _LEASED_STATUS,
            "lease_expires_at": row["lease_expires_at"],
        }

    def _candidate_parameters(self, channel: str, current_time: "datetime") -> "dict[str, Any]":
        return {
            "channel": channel,
            "available_cutoff": current_time,
            "pending_status": _PENDING_STATUS,
            "leased_status": _LEASED_STATUS,
            "lease_cutoff": current_time,
            "max_attempts": self._max_attempts,
        }

    def _claim_parameters(self, row: "dict[str, Any]", now: "datetime", leased_until: "datetime") -> "dict[str, Any]":
        return {
            "claimed_status": _LEASED_STATUS,
            "lease_expires_at": leased_until,
            "event_id": row["event_id"],
            "pending_status": _PENDING_STATUS,
            "leased_status": _LEASED_STATUS,
            "lease_reentry_cutoff": now,
            "channel": row["channel"],
            "available_cutoff": now,
            "max_attempts": self._max_attempts,
        }

    @staticmethod
    def _utcnow() -> "datetime":
        return datetime.now(UTC)

    def _lease_deadline(self, now: "datetime") -> "datetime":
        """Return the lease expiry for a claim made at ``now``, rounded up to a whole second.

        The stored lease doubles as the claimer's ownership token, so it must read back exactly as
        written. Whole seconds survive every backend's timestamp binding, including drivers that bind
        datetimes with millisecond or second precision.
        """
        deadline = now + timedelta(seconds=self._lease_seconds)
        if deadline.microsecond:
            deadline = deadline.replace(microsecond=0) + timedelta(seconds=1)
        return deadline

    @classmethod
    def _batch_insert_parameters(
        cls, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]"
    ) -> "tuple[list[str], list[dict[str, Any]]]":
        now = cls._utcnow()
        event_ids: list[str] = []
        records: list[dict[str, Any]] = []
        for index, (channel, payload, metadata) in enumerate(events):
            event_id = uuid4().hex
            event_ids.append(event_id)
            records.append({
                "event_id": event_id,
                "channel": channel,
                "payload_json": payload,
                "metadata_json": metadata,
                "status": _PENDING_STATUS,
                "available_at": now,
                "lease_expires_at": None,
                "attempts": 0,
                "created_at": now + timedelta(microseconds=index),
            })
        return event_ids, records

    @staticmethod
    def _hydrate_event(
        row: "dict[str, Any]", lease_expires_at: "datetime | None", *, increment_attempts: bool = False
    ) -> EventMessage:
        payload_raw = row.get("payload_json")
        metadata_raw = row.get("metadata_json")
        payload_obj: object
        if isinstance(payload_raw, dict):
            payload_obj = payload_raw
        elif payload_raw is not None:
            payload_obj = from_json(payload_raw)
        else:
            payload_obj = {}
        metadata_obj: Any | None
        if isinstance(metadata_raw, dict):
            metadata_obj = metadata_raw
        elif metadata_raw is not None:
            metadata_obj = from_json(metadata_raw)
        else:
            metadata_obj = None
        payload_value = coerce_dict(payload_obj)
        metadata_value = coerce_optional_dict(metadata_obj)
        available_at = parse_event_timestamp(row.get("available_at"))
        created_at = parse_event_timestamp(row.get("created_at"))
        lease_value = lease_expires_at or row.get("lease_expires_at")
        lease_at = parse_event_timestamp(lease_value) if lease_value is not None else None
        attempts = int(row.get("attempts", 0)) + (1 if increment_attempts else 0)
        return EventMessage(
            event_id=row["event_id"],
            channel=row["channel"],
            payload=payload_value,
            metadata=metadata_value,
            attempts=attempts,
            available_at=available_at,
            lease_expires_at=lease_at,
            created_at=created_at,
        )


@final
class SyncTableEventQueue(_BaseTableEventQueue):
    """Sync table queue implementation."""

    __slots__ = ()

    supports_sync: ClassVar[bool] = True
    supports_async: ClassVar[bool] = False
    backend_name: ClassVar[str] = "poll_queue"

    def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        event_id = uuid4().hex
        now = self._utcnow()
        self._execute(
            self._insert_statement,
            {
                "event_id": event_id,
                "channel": channel,
                "payload_json": payload,
                "metadata_json": metadata,
                "status": _PENDING_STATUS,
                "available_at": now,
                "lease_expires_at": None,
                "attempts": 0,
                "created_at": now,
            },
        )
        self._runtime.increment_metric("events.publish")
        return event_id

    def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Bulk-insert independent events in one transaction."""
        if not events:
            return []
        event_ids, records = self._batch_insert_parameters(events)
        session_ctx = (
            _provide_session(self._config, read_only=True)
            if self._use_run_in_transaction
            else self._config.provide_session(transaction=True)
        )
        with cast("AbstractContextManager[SyncDriverAdapterBase]", session_ctx) as driver:
            if self._dialect == "snowflake":
                with driver.transaction():
                    self._execute_many_with_driver(driver, records)
            elif self._use_run_in_transaction:
                run_in_tx = getattr(driver, "run_in_transaction", None)
                if callable(run_in_tx):
                    run_in_tx(partial(self._execute_many_with_driver, records=records))
                else:
                    self._execute_many_with_driver(driver, records)
                    driver.commit()
            else:
                self._execute_many_with_driver(driver, records)
                driver.commit()
        self._runtime.increment_metric("events.publisher.session")
        self._runtime.increment_metric("events.publisher.statement")
        self._runtime.increment_metric("events.publish", len(records))
        return event_ids

    def dequeue(
        self, channel: str, poll_interval: float | None = None, *, stop_event: "Event | None" = None
    ) -> "EventMessage | None":
        attempt = 0
        while attempt < self._max_claim_attempts:
            attempt += 1
            row: dict[str, Any] | None = None
            if self._select_for_update:
                event = self._claim_locked_candidate(channel)
                if event is not None:
                    return event
            else:
                row = self._fetch_candidate(channel)
            if row is None:
                self._runtime.increment_metric("events.poll.empty")
                delay = self._next_empty_poll_delay(channel, poll_interval)
                if delay > 0:
                    if stop_event is None:
                        time.sleep(delay)
                    else:
                        stop_event.wait(delay)
                return None
            now = self._utcnow()
            leased_until = self._lease_deadline(now)
            rows_affected = self._execute(self._claim_statement, self._claim_parameters(row, now, leased_until))
            claimed = rows_affected is not None and rows_affected > 0
            if not claimed and self._requires_row_verification(rows_affected):
                claimed = claim_verified(self._fetch_by_event_id(row["event_id"]), leased_until)
            if claimed:
                return self._hydrate_claimed_event(row, leased_until)
        return None

    def dequeue_by_event_id(self, event_id: str, channel: str) -> "EventMessage | None":
        now = self._utcnow()
        row = self._fetch_claimable_by_event_id(event_id, channel, now)
        if row is None:
            return None
        now = self._utcnow()
        leased_until = self._lease_deadline(now)
        rows_affected = self._execute(self._claim_statement, self._claim_parameters(row, now, leased_until))
        claimed = rows_affected is not None and rows_affected > 0
        if not claimed and self._requires_row_verification(rows_affected):
            claimed = claim_verified(self._fetch_by_event_id(row["event_id"]), leased_until)
        if claimed:
            return self._hydrate_claimed_event(row, leased_until)
        return None

    def ack(self, event_id: str) -> bool:
        lease = self._peek_lease(event_id)
        if lease is None:
            self._runtime.increment_metric("events.ack.unowned")
            return False
        row = self._owned_row(self._fetch_by_event_id(event_id), lease)
        if row is None:
            self._release_lease(event_id, lease)
            self._runtime.increment_metric("events.ack.unowned")
            return False
        owned = self._owned_parameters(row)
        now = self._utcnow()
        deletes_row = self._cleanup_on_ack and self._retention_seconds <= 0
        if deletes_row:
            rows_affected = self._execute(self._delete_by_id_statement, owned)
            expected_status: str | None = None
        else:
            rows_affected = self._execute(self._ack_statement, {**owned, "acked": _ACKED_STATUS, "acked_at": now})
            expected_status = _ACKED_STATUS
        confirmed = self._owned_write_confirmed(event_id, rows_affected, lease[1], expected_status=expected_status)
        self._release_lease(event_id, lease)
        if not confirmed:
            self._runtime.increment_metric("events.ack.unowned")
            return False
        if self._cleanup_on_ack and self._retention_seconds > 0:
            self._cleanup(now)
        self._runtime.increment_metric("events.ack")
        return True

    def nack(self, event_id: str) -> bool:
        lease = self._peek_lease(event_id)
        if lease is None:
            self._runtime.increment_metric("events.nack.unowned")
            return False
        row = self._owned_row(self._fetch_by_event_id(event_id), lease)
        if row is None:
            self._release_lease(event_id, lease)
            self._runtime.increment_metric("events.nack.unowned")
            return False
        owned = self._owned_parameters(row)
        attempts = int(row["attempts"])
        if attempts >= self._max_attempts:
            rows_affected = self._execute(self._fail_statement, {**owned, "failed_status": _FAILED_STATUS})
            expected_status = _FAILED_STATUS
        else:
            now = self._utcnow()
            delay = self._retry_backoff_seconds * (2 ** max(0, attempts - 1))
            rows_affected = self._execute(
                self._nack_statement,
                {**owned, "pending": _PENDING_STATUS, "available_at": now + timedelta(seconds=delay)},
            )
            expected_status = _PENDING_STATUS
        confirmed = self._owned_write_confirmed(event_id, rows_affected, lease[1], expected_status=expected_status)
        self._release_lease(event_id, lease)
        if not confirmed:
            self._runtime.increment_metric("events.nack.unowned")
            return False
        self._runtime.increment_metric("events.nack")
        return True

    def shutdown(self) -> None:
        """Shutdown the backend (no-op for table queue)."""

    def _hydrate_claimed_event(self, row: "dict[str, Any]", leased_until: "datetime") -> EventMessage:
        try:
            return self._claimed_event(row, leased_until)
        except (EventChannelError, ValueError, TypeError, LookupError) as exc:
            event_id = row.get("event_id")
            channel = row.get("channel")
            if isinstance(event_id, str) and isinstance(channel, str):
                self._record_lease(event_id, channel, leased_until)
                with suppress(Exception):
                    self.nack(event_id)
            msg = f"Failed to decode claimed event {event_id!r}"
            raise with_cause(EventChannelError(msg), exc) from exc

    def _owned_write_confirmed(
        self, event_id: str, rows_affected: "int | None", leased_until: "datetime", *, expected_status: "str | None"
    ) -> bool:
        if rows_affected is not None and rows_affected > 0:
            return True
        if not self._requires_row_verification(rows_affected):
            return False
        return self._owned_write_applied(
            self._fetch_by_event_id(event_id), leased_until, expected_status=expected_status
        )

    def _cleanup(self, reference: "datetime") -> None:
        cutoff = reference - timedelta(seconds=self._retention_seconds)
        self._execute(self._acked_cleanup_statement, {"acked": _ACKED_STATUS, "cutoff": cutoff})

    def _fetch_candidate(self, channel: str) -> "dict[str, Any] | None":
        """Fetch the next candidate event row, using a read-only session when unlocked."""
        current_time = self._utcnow()
        self._runtime.increment_metric("events.poll.query")
        with cast(
            "AbstractContextManager[SyncDriverAdapterBase]",
            _provide_session(self._config, read_only=not self._select_for_update),
        ) as driver:
            row = driver.select_one_or_none(
                SQL(
                    self._select_statement,
                    self._candidate_parameters(channel, current_time),
                    statement_config=self._statement_config,
                )
            )
            return self._normalize_queue_row(row)

    def _fetch_by_event_id(self, event_id: str) -> "dict[str, Any] | None":
        with cast(
            "AbstractContextManager[SyncDriverAdapterBase]", _provide_session(self._config, read_only=True)
        ) as driver:
            row = driver.select_one_or_none(
                SQL(self._select_by_id_statement, {"event_id": event_id}, statement_config=self._statement_config)
            )
            return self._normalize_queue_row(row)

    def _fetch_claimable_by_event_id(self, event_id: str, channel: str, now: "datetime") -> "dict[str, Any] | None":
        parameters = self._candidate_parameters(channel, now)
        parameters["event_id"] = event_id
        with cast(
            "AbstractContextManager[SyncDriverAdapterBase]", _provide_session(self._config, read_only=True)
        ) as driver:
            row = driver.select_one_or_none(
                SQL(self._select_claimable_by_id_statement, parameters, statement_config=self._statement_config)
            )
            return self._normalize_queue_row(row)

    def _execute(self, sql: str, parameters: "dict[str, Any]") -> "int | None":
        session_ctx = (
            _provide_session(self._config, read_only=True)
            if self._use_run_in_transaction
            else self._config.provide_session(transaction=True)
        )
        with cast("AbstractContextManager[SyncDriverAdapterBase]", session_ctx) as driver:
            if self._use_run_in_transaction:
                run_in_tx = getattr(driver, "run_in_transaction", None)
                if callable(run_in_tx):
                    return cast(
                        "int | None", run_in_tx(partial(self._execute_with_driver, sql=sql, parameters=parameters))
                    )
            rows_affected = self._execute_with_driver(driver, sql, parameters)
            driver.commit()
            return rows_affected

    def _claim_locked_candidate(self, channel: str) -> "EventMessage | None":
        current_time = self._utcnow()
        claimed_row: dict[str, Any] | None = None
        claimed_leased_until: datetime | None = None
        with cast(
            "AbstractContextManager[SyncDriverAdapterBase]", self._config.provide_session(transaction=True)
        ) as driver:
            try:
                row = self._fetch_candidate_with_driver(driver, channel, current_time)
                if row is None:
                    driver.rollback()
                    return None
                now = self._utcnow()
                leased_until = self._lease_deadline(now)
                rows_affected = self._execute_with_driver(
                    driver, self._claim_statement, self._claim_parameters(row, now, leased_until)
                )
                claimed = rows_affected is not None and rows_affected > 0
                if not claimed and self._requires_row_verification(rows_affected):
                    verify_row = driver.select_one_or_none(
                        SQL(
                            self._select_by_id_statement,
                            {"event_id": row["event_id"]},
                            statement_config=self._statement_config,
                        )
                    )
                    verify_row = self._normalize_queue_row(verify_row)
                    claimed = claim_verified(verify_row, leased_until)
                if not claimed:
                    driver.rollback()
                    return None
                driver.commit()
                claimed_row = row
                claimed_leased_until = leased_until
            except Exception:
                with suppress(Exception):
                    driver.rollback()
                raise
        if claimed_row is None or claimed_leased_until is None:
            return None
        return self._hydrate_claimed_event(claimed_row, claimed_leased_until)

    def _fetch_candidate_with_driver(
        self, driver: "SyncDriverAdapterBase", channel: str, current_time: "datetime"
    ) -> "dict[str, Any] | None":
        statement = SQL(
            self._select_statement,
            self._candidate_parameters(channel, current_time),
            statement_config=self._statement_config,
        )
        if self._uses_oracle_locking_select():
            return self._fetch_oracle_candidate_with_driver(driver, statement)
        return self._normalize_queue_row(driver.select_one_or_none(statement))

    def _fetch_oracle_candidate_with_driver(
        self, driver: "SyncDriverAdapterBase", statement: "SQL"
    ) -> "dict[str, Any] | None":
        from sqlspec.adapters.oracledb.core import collect_sync_rows

        oracle_driver = cast("Any", driver)
        sql, prepared_parameters = oracle_driver._compiled_sql(statement, self._statement_config)
        with oracle_driver.with_cursor(oracle_driver.connection) as cursor:
            cursor.execute(sql, prepared_parameters or {})
            row = cursor.fetchone()
            if row is None:
                return None
            column_names, requires_lob_coercion = oracle_driver._resolve_row_metadata(cursor.description)
            rows, column_names = collect_sync_rows(
                [row],
                cursor.description,
                oracle_driver.driver_features,
                column_names=column_names,
                requires_lob_coercion=requires_lob_coercion,
            )
        if not rows:
            return None
        return dict(zip(column_names, rows[0], strict=False))

    def _execute_many_with_driver(self, driver: "SyncDriverAdapterBase", records: "list[dict[str, Any]]") -> None:
        driver.execute_many(self._insert_statement, records, statement_config=self._statement_config)

    def _execute_with_driver(
        self, driver: "SyncDriverAdapterBase", sql: str, parameters: "dict[str, Any]"
    ) -> "int | None":
        result = driver.execute(SQL(sql, parameters, statement_config=self._statement_config))
        return result.rows_affected


@final
class AsyncTableEventQueue(_BaseTableEventQueue):
    """Async table queue implementation."""

    __slots__ = ()

    supports_sync: ClassVar[bool] = False
    supports_async: ClassVar[bool] = True
    backend_name: ClassVar[str] = "poll_queue"

    async def publish(self, channel: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None" = None) -> str:
        event_id = uuid4().hex
        now = self._utcnow()
        await self._execute(
            self._insert_statement,
            {
                "event_id": event_id,
                "channel": channel,
                "payload_json": payload,
                "metadata_json": metadata,
                "status": _PENDING_STATUS,
                "available_at": now,
                "lease_expires_at": None,
                "attempts": 0,
                "created_at": now,
            },
        )
        self._runtime.increment_metric("events.publish")
        return event_id

    async def publish_many(self, events: "Sequence[tuple[str, dict[str, Any], dict[str, Any] | None]]") -> list[str]:
        """Bulk-insert independent events in one transaction."""
        if not events:
            return []
        event_ids, records = self._batch_insert_parameters(events)
        session_ctx = (
            _provide_session(self._config, read_only=True)
            if self._use_run_in_transaction
            else self._config.provide_session(transaction=True)
        )
        session = cast("AbstractAsyncContextManager[AsyncDriverAdapterBase]", session_ctx)
        driver = await session.__aenter__()
        publish_error: BaseException | None = None
        try:
            if self._use_run_in_transaction:
                run_in_tx = cast("Any", getattr(driver, "run_in_transaction", None))
                if callable(run_in_tx):
                    await cast("Any", run_in_tx)(partial(self._execute_many_with_driver, records=records))
                else:
                    await self._execute_many_with_driver(driver, records)
                    await driver.commit()
            else:
                await self._execute_many_with_driver(driver, records)
                await driver.commit()
        except BaseException as exc:
            publish_error = exc
        await exit_async_context(session, publish_error)
        self._runtime.increment_metric("events.publisher.session")
        self._runtime.increment_metric("events.publisher.statement")
        self._runtime.increment_metric("events.publish", len(records))
        return event_ids

    async def dequeue(self, channel: str, poll_interval: float | None = None) -> "EventMessage | None":
        attempt = 0
        while attempt < self._max_claim_attempts:
            attempt += 1
            row: dict[str, Any] | None = None
            if self._select_for_update:
                event = await self._claim_locked_candidate(channel)
                if event is not None:
                    return event
            else:
                row = await self._fetch_candidate(channel)
            if row is None:
                self._runtime.increment_metric("events.poll.empty")
                delay = self._next_empty_poll_delay(channel, poll_interval)
                if delay > 0:
                    await asyncio.sleep(delay)
                return None
            now = self._utcnow()
            leased_until = self._lease_deadline(now)
            rows_affected = await self._execute(self._claim_statement, self._claim_parameters(row, now, leased_until))
            claimed = rows_affected is not None and rows_affected > 0
            if not claimed and self._requires_row_verification(rows_affected):
                claimed = claim_verified(await self._fetch_by_event_id(row["event_id"]), leased_until)
            if claimed:
                return await self._hydrate_claimed_event(row, leased_until)
        return None

    async def dequeue_by_event_id(self, event_id: str, channel: str) -> "EventMessage | None":
        now = self._utcnow()
        row = await self._fetch_claimable_by_event_id(event_id, channel, now)
        if row is None:
            return None
        now = self._utcnow()
        leased_until = self._lease_deadline(now)
        rows_affected = await self._execute(self._claim_statement, self._claim_parameters(row, now, leased_until))
        claimed = rows_affected is not None and rows_affected > 0
        if not claimed and self._requires_row_verification(rows_affected):
            claimed = claim_verified(await self._fetch_by_event_id(row["event_id"]), leased_until)
        if claimed:
            return await self._hydrate_claimed_event(row, leased_until)
        return None

    async def ack(self, event_id: str) -> bool:
        lease = self._peek_lease(event_id)
        if lease is None:
            self._runtime.increment_metric("events.ack.unowned")
            return False
        row = self._owned_row(await self._fetch_by_event_id(event_id), lease)
        if row is None:
            self._release_lease(event_id, lease)
            self._runtime.increment_metric("events.ack.unowned")
            return False
        owned = self._owned_parameters(row)
        now = self._utcnow()
        deletes_row = self._cleanup_on_ack and self._retention_seconds <= 0
        if deletes_row:
            rows_affected = await self._execute(self._delete_by_id_statement, owned)
            expected_status: str | None = None
        else:
            rows_affected = await self._execute(self._ack_statement, {**owned, "acked": _ACKED_STATUS, "acked_at": now})
            expected_status = _ACKED_STATUS
        confirmed = await self._owned_write_confirmed(
            event_id, rows_affected, lease[1], expected_status=expected_status
        )
        self._release_lease(event_id, lease)
        if not confirmed:
            self._runtime.increment_metric("events.ack.unowned")
            return False
        if self._cleanup_on_ack and self._retention_seconds > 0:
            await self._cleanup(now)
        self._runtime.increment_metric("events.ack")
        return True

    async def nack(self, event_id: str) -> bool:
        lease = self._peek_lease(event_id)
        if lease is None:
            self._runtime.increment_metric("events.nack.unowned")
            return False
        row = self._owned_row(await self._fetch_by_event_id(event_id), lease)
        if row is None:
            self._release_lease(event_id, lease)
            self._runtime.increment_metric("events.nack.unowned")
            return False
        owned = self._owned_parameters(row)
        attempts = int(row["attempts"])
        if attempts >= self._max_attempts:
            rows_affected = await self._execute(self._fail_statement, {**owned, "failed_status": _FAILED_STATUS})
            expected_status = _FAILED_STATUS
        else:
            now = self._utcnow()
            delay = self._retry_backoff_seconds * (2 ** max(0, attempts - 1))
            rows_affected = await self._execute(
                self._nack_statement,
                {**owned, "pending": _PENDING_STATUS, "available_at": now + timedelta(seconds=delay)},
            )
            expected_status = _PENDING_STATUS
        confirmed = await self._owned_write_confirmed(
            event_id, rows_affected, lease[1], expected_status=expected_status
        )
        self._release_lease(event_id, lease)
        if not confirmed:
            self._runtime.increment_metric("events.nack.unowned")
            return False
        self._runtime.increment_metric("events.nack")
        return True

    async def shutdown(self) -> None:
        """Shutdown the backend (no-op for table queue)."""

    async def _hydrate_claimed_event(self, row: "dict[str, Any]", leased_until: "datetime") -> EventMessage:
        decode_error: Exception | None = None
        try:
            return self._claimed_event(row, leased_until)
        except (EventChannelError, ValueError, TypeError, LookupError) as exc:
            decode_error = exc
        event_id = row.get("event_id")
        channel = row.get("channel")
        if isinstance(event_id, str) and isinstance(channel, str):
            self._record_lease(event_id, channel, leased_until)
            with suppress(Exception):
                await self.nack(event_id)
        msg = f"Failed to decode claimed event {event_id!r}"
        raise with_cause(EventChannelError(msg), decode_error) from decode_error

    async def _owned_write_confirmed(
        self, event_id: str, rows_affected: "int | None", leased_until: "datetime", *, expected_status: "str | None"
    ) -> bool:
        if rows_affected is not None and rows_affected > 0:
            return True
        if not self._requires_row_verification(rows_affected):
            return False
        return self._owned_write_applied(
            await self._fetch_by_event_id(event_id), leased_until, expected_status=expected_status
        )

    async def _cleanup(self, reference: "datetime") -> None:
        cutoff = reference - timedelta(seconds=self._retention_seconds)
        await self._execute(self._acked_cleanup_statement, {"acked": _ACKED_STATUS, "cutoff": cutoff})

    async def _fetch_candidate(self, channel: str) -> "dict[str, Any] | None":
        """Fetch the next candidate event row, using a read-only session when unlocked."""
        current_time = self._utcnow()
        self._runtime.increment_metric("events.poll.query")
        return await self._select_queue_row(
            SQL(
                self._select_statement,
                self._candidate_parameters(channel, current_time),
                statement_config=self._statement_config,
            ),
            read_only=not self._select_for_update,
        )

    async def _select_queue_row(self, statement: SQL, *, read_only: bool) -> "dict[str, Any] | None":
        """Run one row lookup in its own session and return the normalized row."""
        session = cast(
            "AbstractAsyncContextManager[AsyncDriverAdapterBase]", _provide_session(self._config, read_only=read_only)
        )
        driver = await session.__aenter__()
        select_error: BaseException | None = None
        row: Any = None
        try:
            row = await driver.select_one_or_none(statement)
        except BaseException as exc:
            select_error = exc
        await exit_async_context(session, select_error)
        return self._normalize_queue_row(row)

    async def _fetch_by_event_id(self, event_id: str) -> "dict[str, Any] | None":
        return await self._select_queue_row(
            SQL(self._select_by_id_statement, {"event_id": event_id}, statement_config=self._statement_config),
            read_only=True,
        )

    async def _fetch_claimable_by_event_id(
        self, event_id: str, channel: str, now: "datetime"
    ) -> "dict[str, Any] | None":
        parameters = self._candidate_parameters(channel, now)
        parameters["event_id"] = event_id
        return await self._select_queue_row(
            SQL(self._select_claimable_by_id_statement, parameters, statement_config=self._statement_config),
            read_only=True,
        )

    async def _execute(self, sql: str, parameters: "dict[str, Any]") -> "int | None":
        session_ctx = (
            _provide_session(self._config, read_only=True)
            if self._use_run_in_transaction
            else self._config.provide_session(transaction=True)
        )
        session = cast("AbstractAsyncContextManager[AsyncDriverAdapterBase]", session_ctx)
        driver = await session.__aenter__()
        execute_error: BaseException | None = None
        rows_affected: int | None = 0
        try:
            run_in_tx = (
                cast("Any", getattr(driver, "run_in_transaction", None)) if self._use_run_in_transaction else None
            )
            if callable(run_in_tx):
                rows_affected = cast(
                    "int | None",
                    await cast("Any", run_in_tx)(partial(self._execute_with_driver, sql=sql, parameters=parameters)),
                )
            else:
                rows_affected = await self._execute_with_driver(driver, sql, parameters)
                await driver.commit()
        except BaseException as exc:
            execute_error = exc
        await exit_async_context(session, execute_error)
        return rows_affected

    async def _claim_locked_candidate(self, channel: str) -> "EventMessage | None":
        current_time = self._utcnow()
        session = cast(
            "AbstractAsyncContextManager[AsyncDriverAdapterBase]", self._config.provide_session(transaction=True)
        )
        driver = await session.__aenter__()
        claim_error: BaseException | None = None
        claimed_pair: tuple[dict[str, Any], datetime] | None = None
        try:
            claimed_pair = await self._claim_candidate_with_driver(driver, channel, current_time)
        except BaseException as exc:
            claim_error = exc
        if isinstance(claim_error, Exception):
            with suppress(Exception):
                await driver.rollback()
        await exit_async_context(session, claim_error)
        if claimed_pair is None:
            return None
        return await self._hydrate_claimed_event(claimed_pair[0], claimed_pair[1])

    async def _claim_candidate_with_driver(
        self, driver: "AsyncDriverAdapterBase", channel: str, current_time: "datetime"
    ) -> "tuple[dict[str, Any], datetime] | None":
        """Select, claim and commit one candidate on the given session, or roll back when none is claimed."""
        row = await self._fetch_candidate_with_driver(driver, channel, current_time)
        if row is None:
            await driver.rollback()
            return None
        now = self._utcnow()
        leased_until = self._lease_deadline(now)
        rows_affected = await self._execute_with_driver(
            driver, self._claim_statement, self._claim_parameters(row, now, leased_until)
        )
        claimed = rows_affected is not None and rows_affected > 0
        if not claimed and self._requires_row_verification(rows_affected):
            verify_row = await driver.select_one_or_none(
                SQL(
                    self._select_by_id_statement, {"event_id": row["event_id"]}, statement_config=self._statement_config
                )
            )
            verify_row = self._normalize_queue_row(verify_row)
            claimed = claim_verified(verify_row, leased_until)
        if not claimed:
            await driver.rollback()
            return None
        await driver.commit()
        return row, leased_until

    async def _fetch_candidate_with_driver(
        self, driver: "AsyncDriverAdapterBase", channel: str, current_time: "datetime"
    ) -> "dict[str, Any] | None":
        statement = SQL(
            self._select_statement,
            self._candidate_parameters(channel, current_time),
            statement_config=self._statement_config,
        )
        if self._uses_oracle_locking_select():
            return await self._fetch_oracle_candidate_with_driver(driver, statement)
        return self._normalize_queue_row(await driver.select_one_or_none(statement))

    async def _fetch_oracle_candidate_with_driver(
        self, driver: "AsyncDriverAdapterBase", statement: "SQL"
    ) -> "dict[str, Any] | None":
        from sqlspec.adapters.oracledb.core import collect_async_rows

        oracle_driver = cast("Any", driver)
        sql, prepared_parameters = oracle_driver._compiled_sql(statement, self._statement_config)
        cursor_context = oracle_driver.with_cursor(oracle_driver.connection)
        cursor = await cursor_context.__aenter__()
        fetch_error: BaseException | None = None
        rows: list[Any] = []
        column_names: list[str] = []
        try:
            await cursor.execute(sql, prepared_parameters or {})
            row = await cursor.fetchone()
            if row is not None:
                column_names, requires_lob_coercion = oracle_driver._resolve_row_metadata(cursor.description)
                rows, column_names = await collect_async_rows(
                    [row],
                    cursor.description,
                    oracle_driver.driver_features,
                    column_names=column_names,
                    requires_lob_coercion=requires_lob_coercion,
                )
        except BaseException as exc:
            fetch_error = exc
        await exit_async_context(cursor_context, fetch_error)
        if not rows:
            return None
        return dict(zip(column_names, rows[0], strict=False))

    async def _execute_many_with_driver(
        self, driver: "AsyncDriverAdapterBase", records: "list[dict[str, Any]]"
    ) -> None:
        await driver.execute_many(self._insert_statement, records, statement_config=self._statement_config)

    async def _execute_with_driver(
        self, driver: "AsyncDriverAdapterBase", sql: str, parameters: "dict[str, Any]"
    ) -> "int | None":
        result = await driver.execute(SQL(sql, parameters, statement_config=self._statement_config))
        return result.rows_affected


def build_queue_backend(
    config: "DatabaseConfigProtocol[Any, Any, Any]",
    extension_settings: "dict[str, Any] | None" = None,
    *,
    adapter_name: "str | None" = None,
    hints: "EventRuntimeHints | None" = None,
) -> "SyncTableEventQueue | AsyncTableEventQueue":
    """Build a table queue backend using adapter hints and extension overrides."""
    settings = dict(extension_settings or {})
    resolved_adapter = adapter_name or resolve_adapter_name(config)
    runtime_hints = hints or get_runtime_hints(resolved_adapter, config)
    kwargs: dict[str, Any] = {
        "queue_table": settings.get("queue_table"),
        "lease_seconds": int(_setting_or(settings, "lease_seconds", runtime_hints.lease_seconds)),
        "retention_seconds": int(_setting_or(settings, "retention_seconds", runtime_hints.retention_seconds)),
        "select_for_update": bool(_setting_or(settings, "select_for_update", runtime_hints.select_for_update)),
        "skip_locked": bool(_setting_or(settings, "skip_locked", runtime_hints.skip_locked)),
        "cleanup_on_ack": bool(_setting_or(settings, "cleanup_on_ack", runtime_hints.cleanup_on_ack)),
        "use_run_in_transaction": bool(
            _setting_or(settings, "use_run_in_transaction", runtime_hints.use_run_in_transaction)
        ),
        "max_attempts": int(_setting_or(settings, "max_attempts", 5)),
        "retry_backoff_seconds": float(_setting_or(settings, "retry_backoff_seconds", 1.0)),
    }
    if config.is_async:
        return AsyncTableEventQueue(config, **kwargs)
    return SyncTableEventQueue(config, **kwargs)


def _provide_session(config: Any, *, read_only: bool = False) -> Any:
    """Open a session, passing ``transaction=False`` for read-only work when transactional by default."""
    if read_only and getattr(config, "_DEFAULT_SESSION_TRANSACTION", False) is True:
        return config.provide_session(transaction=False)
    return config.provide_session()


def _setting_or(settings: "dict[str, Any]", key: str, default: Any) -> Any:
    """Return the configured value for ``key``, or ``default`` when it is missing or ``None``."""
    value = settings.get(key)
    return default if value is None else value
