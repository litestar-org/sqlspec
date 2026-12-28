# pyright: reportPrivateUsage=false
"""Unit tests for table-queue claim verification on rowcount-blind drivers.

Some drivers (arrow-odbc) cannot report rows affected and return zero for
every DML statement. The table queue must confirm claim ownership through the
persisted lease token instead of trusting the zero rowcount.
"""

from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import AsyncMock

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.aiosqlite.events.store import AiosqliteEventQueueStore
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.adapters.sqlite.events.store import SqliteEventQueueStore
from sqlspec.core import StatementConfig
from sqlspec.extensions.events import AsyncTableEventQueue, SyncTableEventQueue
from tests.conftest import requires_interpreted

_QUEUE_TABLE = "evq_claims"


def _create_sync_claim_queue(tmp_path: Any) -> "tuple[SqliteConfig, SyncTableEventQueue]":
    config = SqliteConfig(
        connection_config={"database": str(tmp_path / "claims.db")},
        extension_config={"events": {"queue_table": _QUEUE_TABLE}},
    )
    store = SqliteEventQueueStore(config)
    with config.provide_session() as driver:
        for statement in store.create_statements():
            driver.execute_script(statement)
    return config, SyncTableEventQueue(config, queue_table=_QUEUE_TABLE)


async def _create_async_claim_queue(tmp_path: Any) -> "tuple[AiosqliteConfig, AsyncTableEventQueue]":
    config = AiosqliteConfig(
        connection_config={"database": str(tmp_path / "claims_async.db")},
        extension_config={"events": {"queue_table": _QUEUE_TABLE}},
    )
    store = AiosqliteEventQueueStore(config)
    async with config.provide_session() as driver:
        for statement in store.create_statements():
            await driver.execute_script(statement)
    return config, AsyncTableEventQueue(config, queue_table=_QUEUE_TABLE)


def test_sync_dequeue_delivers_when_rows_affected_unreported(tmp_path: Any, monkeypatch: Any) -> None:
    """A successful claim UPDATE reported as zero rows still delivers the event."""
    config, queue = _create_sync_claim_queue(tmp_path)
    queue._supports_reliable_rowcount = False
    try:
        event_id = queue.publish("alerts", {"type": "alert"})
        original = SyncTableEventQueue._execute_with_driver

        def _zero_reporting(self: Any, driver: Any, sql: str, parameters: "dict[str, Any]") -> int:
            original(self, driver, sql, parameters)
            return 0

        monkeypatch.setattr(SyncTableEventQueue, "_execute_with_driver", _zero_reporting)
        event = queue.dequeue("alerts")
        assert event is not None
        assert event.event_id == event_id
        assert queue.dequeue("alerts") is None
    finally:
        config.close_pool()


def test_sync_dequeue_by_event_id_delivers_when_rows_affected_unreported(tmp_path: Any, monkeypatch: Any) -> None:
    """dequeue_by_event_id verifies claim ownership when the rowcount is zero."""
    config, queue = _create_sync_claim_queue(tmp_path)
    queue._supports_reliable_rowcount = False
    try:
        event_id = queue.publish("alerts", {"type": "alert"})
        original = SyncTableEventQueue._execute_with_driver

        def _zero_reporting(self: Any, driver: Any, sql: str, parameters: "dict[str, Any]") -> int:
            original(self, driver, sql, parameters)
            return 0

        monkeypatch.setattr(SyncTableEventQueue, "_execute_with_driver", _zero_reporting)
        event = queue.dequeue_by_event_id(event_id, "alerts")
        assert event is not None
        assert event.event_id == event_id
    finally:
        config.close_pool()


@requires_interpreted
@pytest.mark.parametrize("reported_rowcount", [0, -1], ids=["zero", "unknown-negative"])
def test_sync_dequeue_ignores_claim_owned_by_other_consumer(
    tmp_path: Any, monkeypatch: Any, reported_rowcount: int
) -> None:
    """A zero or negative rowcount with a foreign lease token is a genuinely lost claim."""
    config, queue = _create_sync_claim_queue(tmp_path)
    try:
        queue.publish("alerts", {"type": "alert"})
        original = SyncTableEventQueue._execute_with_driver
        rival_lease = queue._utcnow() + timedelta(seconds=300)

        def _rival_claim(self: Any, driver: Any, sql: str, parameters: "dict[str, Any]") -> int | None:
            if sql == self._claim_statement:
                original(self, driver, sql, {**parameters, "lease_expires_at": rival_lease})
                return reported_rowcount
            return original(self, driver, sql, parameters)

        monkeypatch.setattr(SyncTableEventQueue, "_execute_with_driver", _rival_claim)
        assert queue.dequeue("alerts") is None
    finally:
        config.close_pool()


async def test_async_dequeue_delivers_when_rows_affected_unreported(tmp_path: Any, monkeypatch: Any) -> None:
    """The async queue verifies claims through the lease token as well."""
    config, queue = await _create_async_claim_queue(tmp_path)
    queue._supports_reliable_rowcount = False
    try:
        event_id = await queue.publish("alerts", {"type": "alert"})
        original = AsyncTableEventQueue._execute_with_driver

        async def _zero_reporting(self: Any, driver: Any, sql: str, parameters: "dict[str, Any]") -> int:
            await original(self, driver, sql, parameters)
            return 0

        monkeypatch.setattr(AsyncTableEventQueue, "_execute_with_driver", _zero_reporting)
        event = await queue.dequeue("alerts")
        assert event is not None
        assert event.event_id == event_id
        assert await queue.dequeue("alerts") is None
    finally:
        await config.close_pool()


@pytest.mark.parametrize("reported_rowcount", [0, -1], ids=["zero", "unknown-negative"])
async def test_async_locked_candidate_verifies_claim_when_rowcount_unreported(reported_rowcount: int) -> None:
    """Locking async queues (FOR UPDATE) verify claim ownership when UPDATE reports zero or negative rows."""
    now = datetime(2026, 11, 11, 12, 0, tzinfo=UTC)
    candidate_row: dict[str, Any] = {
        "event_id": "evt-locked-1",
        "channel": "alerts",
        "payload_json": {"type": "alert"},
        "metadata_json": None,
        "attempts": 0,
        "available_at": now,
        "lease_expires_at": None,
        "created_at": now,
    }

    async def execute_claim(stmt: Any) -> Any:
        candidate_row["lease_expires_at"] = stmt.named_parameters["lease_expires_at"]
        return SimpleNamespace(rows_affected=reported_rowcount)

    driver = SimpleNamespace(
        select_one_or_none=AsyncMock(return_value=candidate_row),
        execute=AsyncMock(side_effect=execute_claim),
        commit=AsyncMock(),
        rollback=AsyncMock(),
    )

    @asynccontextmanager
    async def provide_session(*_args: Any, **_kwargs: Any) -> AsyncGenerator[Any, None]:
        yield driver

    config_stub = SimpleNamespace(
        statement_config=StatementConfig(dialect="postgres"),
        extension_config={"events": {"queue_table": _QUEUE_TABLE, "lease_seconds": 30}},
        supports_reliable_rowcount=reported_rowcount != 0,
        provide_session=provide_session,
        get_observability_runtime=lambda: SimpleNamespace(increment_metric=lambda *_a, **_k: None),
    )
    queue = AsyncTableEventQueue(
        cast("Any", config_stub), queue_table=_QUEUE_TABLE, select_for_update=True, skip_locked=True
    )
    claimed = await queue.dequeue("alerts")
    assert getattr(claimed, "event_id", None) == "evt-locked-1"
    driver.commit.assert_awaited_once()
    assert driver.select_one_or_none.await_count == 2


@requires_interpreted
def test_claim_update_binds_channel_availability_and_max_attempts_and_verifies_unfiltered(
    tmp_path: Any, monkeypatch: Any
) -> None:
    """Claim UPDATE binds channel, available_cutoff, and max_attempts while post-claim verification uses unfiltered _select_by_id_statement."""
    config, queue = _create_sync_claim_queue(tmp_path)
    queue._supports_reliable_rowcount = False
    try:
        event_id = queue.publish("alerts", {"type": "alert"})
        captured_claims: list[dict[str, Any]] = []
        captured_selects: list[str] = []
        original_execute = SyncTableEventQueue._execute_with_driver
        original_fetch_by_id = SyncTableEventQueue._fetch_by_event_id

        def _capture_claim(self: Any, driver: Any, sql: str, parameters: "dict[str, Any]") -> int:
            if sql == self._claim_statement:
                captured_claims.append(dict(parameters))
            original_execute(self, driver, sql, parameters)
            return 0

        def _capture_verify(self: Any, target_id: str) -> "dict[str, Any] | None":
            captured_selects.append(self._select_by_id_statement)
            return original_fetch_by_id(self, target_id)

        monkeypatch.setattr(SyncTableEventQueue, "_execute_with_driver", _capture_claim)
        monkeypatch.setattr(SyncTableEventQueue, "_fetch_by_event_id", _capture_verify)

        claimed = queue.dequeue_by_event_id(event_id, "alerts")
        assert claimed is not None
        assert len(captured_claims) == 1
        assert captured_claims[0]["channel"] == "alerts"
        assert "available_cutoff" in captured_claims[0]
        assert captured_claims[0]["max_attempts"] == 5
        assert captured_selects == [queue._select_by_id_statement]
        assert "attempts < :max_attempts" not in queue._select_by_id_statement
    finally:
        config.close_pool()
