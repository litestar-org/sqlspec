"""Psqlpy LISTEN/NOTIFY and hybrid event backends."""

# pyright: reportPrivateUsage=false

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.adapters.psqlpy.events._hub import PsqlpyListenerHub
from sqlspec.core import SQL
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.events import AsyncTableEventQueue, build_queue_backend
from sqlspec.extensions.events._postgres import (
    BasePostgresHybridBackend,
    BasePostgresNotifyBackend,
    extract_batch_size,
    extract_event_id,
    extract_marker_id,
    parse_notify_payload,
    validate_listener_pool_capacity,
)
from sqlspec.utils.adapters import resolve_adapter_name
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers import to_json

if TYPE_CHECKING:
    from sqlspec.adapters.psqlpy.config import PsqlpyConfig

__all__ = ("PsqlpyEventsBackend", "PsqlpyHybridEventsBackend", "create_event_backend")

logger: Final = get_logger("sqlspec.adapters.psqlpy.events.backend")
_parse_notify_payload = parse_notify_payload
_extract_event_id = extract_event_id
_extract_batch_size = extract_batch_size
_extract_marker_id = extract_marker_id


class PsqlpyEventsBackend(BasePostgresNotifyBackend):
    """Native LISTEN/NOTIFY backend for psqlpy adapters."""

    __slots__ = ()

    def __init__(self, config: "PsqlpyConfig") -> None:
        if resolve_adapter_name(config) != "psqlpy":
            msg = "Psqlpy events backend requires a Psqlpy adapter"
            raise ImproperConfigurationError(msg)
        super().__init__(config, logger=logger, adapter_name="psqlpy")

    def _build_hub(self) -> PsqlpyListenerHub:
        return PsqlpyListenerHub(self._config, self.backend_name)

    async def _publish_notify(self, channel: str, encoded_payload: str) -> None:
        async with self._config.provide_session() as driver:
            await driver.execute_script(SQL("SELECT pg_notify($1, $2)", channel, encoded_payload))
            await driver.commit()

    async def _publish_notify_many(self, envelopes: list[tuple[str, str]]) -> None:
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                await driver.execute_many("SELECT pg_notify($1, $2)", envelopes)
            except BaseException:
                await driver.rollback()
                raise
            await driver.commit()


class PsqlpyHybridEventsBackend(BasePostgresHybridBackend):
    """Durable hybrid backend combining queue storage with LISTEN/NOTIFY wakeups."""

    __slots__ = ()

    def __init__(self, config: "PsqlpyConfig", queue: "AsyncTableEventQueue") -> None:
        if resolve_adapter_name(config) != "psqlpy":
            msg = "Psqlpy hybrid backend requires a Psqlpy adapter"
            raise ImproperConfigurationError(msg)
        super().__init__(config, queue, logger=logger, adapter_name="psqlpy")

    def _build_hub(self) -> PsqlpyListenerHub:
        return PsqlpyListenerHub(self._config, self.backend_name)

    async def _publish_durable(
        self, channel: str, event_id: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None"
    ) -> None:
        now = datetime.now(UTC)
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                await driver.execute(
                    SQL(
                        self._queue._insert_statement,
                        {
                            "event_id": event_id,
                            "channel": channel,
                            "payload_json": payload,
                            "metadata_json": metadata,
                            "status": "pending",
                            "available_at": now,
                            "lease_expires_at": None,
                            "attempts": 0,
                            "created_at": now,
                        },
                        statement_config=self._queue._statement_config,
                    )
                )
                await driver.execute_script(SQL("SELECT pg_notify($1, $2)", channel, to_json({"event_id": event_id})))
                await driver.commit()
            except BaseException:
                await driver.rollback()
                raise

    async def _publish_durable_many(self, records: list[Any], markers: list[tuple[str, str]]) -> None:
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                await driver.execute_many(
                    self._queue._insert_statement, records, statement_config=self._queue._statement_config
                )
                await driver.execute_many("SELECT pg_notify($1, $2)", markers)
            except BaseException:
                await driver.rollback()
                raise
            await driver.commit()


def create_event_backend(
    config: "PsqlpyConfig", backend_name: str, extension_settings: "dict[str, Any]"
) -> PsqlpyEventsBackend | PsqlpyHybridEventsBackend | None:
    """EventChannel factory for the native psqlpy backend."""
    if backend_name in {"notify", "notify_queue"}:
        _validate_listener_pool_capacity(config)
    match backend_name:
        case "notify":
            try:
                return PsqlpyEventsBackend(config)
            except ImproperConfigurationError:
                return None
        case "notify_queue":
            queue = cast("AsyncTableEventQueue", build_queue_backend(config, extension_settings, adapter_name="psqlpy"))
            try:
                return PsqlpyHybridEventsBackend(config, queue)
            except ImproperConfigurationError:
                return None
        case _:
            return None


def _validate_listener_pool_capacity(config: "PsqlpyConfig") -> None:
    validate_listener_pool_capacity(config, pool_size_key="max_db_pool_size")
