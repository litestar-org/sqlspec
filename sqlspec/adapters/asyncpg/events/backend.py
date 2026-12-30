"""Native and hybrid PostgreSQL backends for EventChannel."""

# pyright: reportPrivateUsage=false

from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Final, cast

from sqlspec.adapters.asyncpg.events._hub import AsyncpgListenerHub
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
from sqlspec.utils.logging import get_logger
from sqlspec.utils.serializers import to_json

if TYPE_CHECKING:
    from sqlspec.adapters.asyncpg.config import AsyncpgConfig

__all__ = ("AsyncpgEventsBackend", "AsyncpgHybridEventsBackend", "create_event_backend")

logger: Final = get_logger("sqlspec.events.postgres")
_parse_notify_payload = parse_notify_payload
_extract_event_id = extract_event_id
_extract_batch_size = extract_batch_size
_extract_marker_id = extract_marker_id


class AsyncpgHybridEventsBackend(BasePostgresHybridBackend):
    """Hybrid backend combining durable queue with LISTEN/NOTIFY wakeups."""

    __slots__ = ()

    def __init__(self, config: "AsyncpgConfig", queue: "AsyncTableEventQueue") -> None:
        if not config.is_async:
            msg = "Asyncpg hybrid backend requires an async adapter"
            raise ImproperConfigurationError(msg)
        super().__init__(config, queue, logger=logger, adapter_name="asyncpg")

    def _build_hub(self) -> AsyncpgListenerHub:
        return AsyncpgListenerHub(self._config, self.backend_name)

    async def _publish_durable(
        self, channel: str, event_id: str, payload: "dict[str, Any]", metadata: "dict[str, Any] | None"
    ) -> None:
        now = datetime.now(UTC)
        raw_features = getattr(self._config, "driver_features", None)
        driver_features = raw_features if isinstance(raw_features, dict) else {}
        encode_json = not driver_features.get("enable_json_codecs", True)
        payload_value: Any = to_json(payload) if encode_json else payload
        metadata_value: Any = (to_json(metadata) if encode_json else metadata) if metadata is not None else None
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                await driver.execute(
                    SQL(
                        self._queue._insert_statement,
                        {
                            "event_id": event_id,
                            "channel": channel,
                            "payload_json": payload_value,
                            "metadata_json": metadata_value,
                            "status": "pending",
                            "available_at": now,
                            "lease_expires_at": None,
                            "attempts": 0,
                            "created_at": now,
                        },
                        statement_config=self._queue._statement_config,
                    )
                )
                await driver.execute(SQL("SELECT pg_notify($1, $2)", channel, to_json({"event_id": event_id})))
            except BaseException:
                await driver.rollback()
                raise
            await driver.commit()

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


class AsyncpgEventsBackend(BasePostgresNotifyBackend):
    """Native LISTEN/NOTIFY backend backed by a persistent listener hub."""

    __slots__ = ()

    def __init__(self, config: "AsyncpgConfig") -> None:
        if not config.is_async:
            msg = "AsyncpgEventsBackend requires an async adapter"
            raise ImproperConfigurationError(msg)
        super().__init__(config, logger=logger, adapter_name="asyncpg")

    def _build_hub(self) -> AsyncpgListenerHub:
        return AsyncpgListenerHub(self._config, self.backend_name)

    async def _publish_notify(self, channel: str, encoded_payload: str) -> None:
        async with self._config.provide_session() as driver:
            await driver.execute(SQL("SELECT pg_notify($1, $2)", channel, encoded_payload))

    async def _publish_notify_many(self, envelopes: list[tuple[str, str]]) -> None:
        async with self._config.provide_session() as driver:
            await driver.begin()
            try:
                await driver.execute_many("SELECT pg_notify($1, $2)", envelopes)
            except BaseException:
                await driver.rollback()
                raise
            await driver.commit()


def create_event_backend(
    config: "AsyncpgConfig", backend_name: str, extension_settings: "dict[str, Any]"
) -> AsyncpgEventsBackend | AsyncpgHybridEventsBackend | None:
    """EventChannel factory for the native backend."""
    if backend_name in {"notify", "notify_queue"}:
        _validate_listener_pool_capacity(config)
    match backend_name:
        case "notify":
            try:
                return AsyncpgEventsBackend(config)
            except ImproperConfigurationError:
                return None
        case "notify_queue":
            queue_backend = cast(
                "AsyncTableEventQueue", build_queue_backend(config, extension_settings, adapter_name="asyncpg")
            )
            try:
                return AsyncpgHybridEventsBackend(config, queue_backend)
            except ImproperConfigurationError:
                return None
        case _:
            return None


def _validate_listener_pool_capacity(config: "AsyncpgConfig") -> None:
    validate_listener_pool_capacity(config, pool_size_key="max_size")
