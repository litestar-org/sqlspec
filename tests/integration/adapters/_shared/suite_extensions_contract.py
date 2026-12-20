"""Shared extension contracts: ADK stores, Litestar stores, events queue, LISTEN/NOTIFY, and Postgres extensions."""

from datetime import timedelta

import pytest

from tests.integration.adapters._shared._adk_cases import AdkStoreCaseContext, adk_store_params_with
from tests.integration.adapters._shared._events_cases import EventsCaseContext, ListenNotifyCaseContext
from tests.integration.adapters._shared._postgres_extension_cases import (
    PostgresExtensionCaseContext,
    async_postgres_extension_params_with,
    sync_postgres_extension_params_with,
)
from tests.integration.adapters._shared._store_cases import StoreCaseContext
from tests.integration.adapters._shared.adk_behaviors import (
    assert_adk_append_and_get_events_contract,
    assert_adk_append_event_and_update_state_contract,
    assert_adk_concurrent_state_merge_contract,
    assert_adk_create_tables_idempotent_contract,
    assert_adk_delete_session_cascade_contract,
    assert_adk_get_events_filtering_contract,
    assert_adk_get_nonexistent_session_contract,
    assert_adk_list_sessions_contract,
    assert_adk_list_sessions_default_order_contract,
    assert_adk_list_sessions_filtering_precedes_paging_contract,
    assert_adk_list_sessions_option_validation_contract,
    assert_adk_list_sessions_ordering_contract,
    assert_adk_list_sessions_paging_contract,
    assert_adk_owner_id_column_contract,
    assert_adk_reads_empty_when_tables_missing_contract,
    assert_adk_session_round_trip_contract,
    assert_adk_update_session_state_contract,
)
from tests.integration.adapters._shared.behaviors.events import (
    assert_async_events_queue_attempts_contract,
    assert_async_events_queue_channel_filter_contract,
    assert_async_events_queue_lifecycle_contract,
    assert_async_events_queue_metadata_contract,
    assert_async_events_queue_multiple_messages_contract,
    assert_async_events_queue_nack_contract,
    assert_async_events_queue_telemetry_contract,
    assert_async_listen_notify_delivery_contract,
    assert_sync_events_queue_attempts_contract,
    assert_sync_events_queue_channel_filter_contract,
    assert_sync_events_queue_lifecycle_contract,
    assert_sync_events_queue_metadata_contract,
    assert_sync_events_queue_multiple_messages_contract,
    assert_sync_events_queue_nack_contract,
    assert_sync_events_queue_telemetry_contract,
    assert_sync_listen_notify_delivery_contract,
)
from tests.integration.adapters._shared.postgres_extension_behaviors import (
    assert_async_paradedb_pgvector_contract,
    assert_async_paradedb_search_contract,
    assert_async_pgvector_contract,
    assert_async_postgres_extension_detection_contract,
    assert_sync_paradedb_pgvector_contract,
    assert_sync_paradedb_search_contract,
    assert_sync_pgvector_contract,
    assert_sync_postgres_extension_detection_contract,
)
from tests.integration.adapters._shared.store_behaviors import (
    assert_store_cleanup_contract,
    assert_store_concurrent_access_contract,
    assert_store_context_manager_contract,
    assert_store_create_table_contract,
    assert_store_delete_all_contract,
    assert_store_delete_contract,
    assert_store_delete_nonexistent_contract,
    assert_store_exists_contract,
    assert_store_expiration_int_contract,
    assert_store_expiration_timedelta_contract,
    assert_store_expiration_zero_contract,
    assert_store_expires_in_contract,
    assert_store_expires_in_expired_contract,
    assert_store_get_nonexistent_contract,
    assert_store_large_data_contract,
    assert_store_litestar_registry_contract,
    assert_store_no_expiration_contract,
    assert_store_renew_for_contract,
    assert_store_renew_for_non_positive_contract,
    assert_store_set_and_get_contract,
    assert_store_set_string_value_contract,
    assert_store_upsert_contract,
    assert_store_upsert_expiration_change_contract,
)

_EVENTS_QUEUE_FAMILIES = frozenset({"db2", "duckdb", "mssql", "mysql", "oracle", "postgres", "pydrda", "sqlite"})
_POSTGRES_ONLY_FAMILIES = frozenset({"postgres"})

TEST_FAMILIES: dict[str, frozenset[str]] = {
    "test_sync_events_queue_lifecycle_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_lifecycle_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_events_queue_channel_filter_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_channel_filter_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_events_queue_metadata_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_metadata_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_events_queue_attempts_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_attempts_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_events_queue_telemetry_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_telemetry_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_events_queue_multiple_messages_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_multiple_messages_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_events_queue_nack_contract": _EVENTS_QUEUE_FAMILIES,
    "test_async_events_queue_nack_contract": _EVENTS_QUEUE_FAMILIES,
    "test_sync_listen_notify_delivery_contract": _POSTGRES_ONLY_FAMILIES,
    "test_async_listen_notify_delivery_contract": _POSTGRES_ONLY_FAMILIES,
    "test_sync_pgvector_detection_contract": _POSTGRES_ONLY_FAMILIES,
    "test_async_pgvector_detection_contract": _POSTGRES_ONLY_FAMILIES,
    "test_sync_pgvector_contract": _POSTGRES_ONLY_FAMILIES,
    "test_async_pgvector_contract": _POSTGRES_ONLY_FAMILIES,
    "test_sync_paradedb_detection_contract": _POSTGRES_ONLY_FAMILIES,
    "test_async_paradedb_detection_contract": _POSTGRES_ONLY_FAMILIES,
    "test_sync_paradedb_search_contract": _POSTGRES_ONLY_FAMILIES,
    "test_async_paradedb_search_contract": _POSTGRES_ONLY_FAMILIES,
    "test_sync_paradedb_pgvector_contract": _POSTGRES_ONLY_FAMILIES,
    "test_async_paradedb_pgvector_contract": _POSTGRES_ONLY_FAMILIES,
}


async def test_adk_create_tables_idempotent_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Creating ADK tables twice is a safe no-op."""
    await assert_adk_create_tables_idempotent_contract(adk_store_case.make_store)


async def test_adk_session_round_trip_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Sessions persist empty and populated state through a round-trip."""
    await assert_adk_session_round_trip_contract(adk_store_case.make_store)


async def test_adk_get_nonexistent_session_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Reading a missing session returns None."""
    await assert_adk_get_nonexistent_session_contract(adk_store_case.make_store)


async def test_adk_update_session_state_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """update_session_state replaces the durable session state."""
    await assert_adk_update_session_state_contract(adk_store_case.make_store)


async def test_adk_list_sessions_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """list_sessions filters by app and optional user."""
    await assert_adk_list_sessions_contract(adk_store_case.make_store)


async def test_adk_list_sessions_default_order_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """The default listing stays recent-first and unbounded."""
    await assert_adk_list_sessions_default_order_contract(adk_store_case.make_store)


async def test_adk_list_sessions_ordering_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Both order columns sort in both directions and stay a stable total order."""
    await assert_adk_list_sessions_ordering_contract(adk_store_case.make_store)


async def test_adk_list_sessions_paging_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Finite pages partition the ordered listing without overlaps or gaps."""
    await assert_adk_list_sessions_paging_contract(adk_store_case.make_store)


async def test_adk_list_sessions_filtering_precedes_paging_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """User and app filtering narrow the result set before the page is taken."""
    await assert_adk_list_sessions_filtering_precedes_paging_contract(adk_store_case.make_store)


async def test_adk_list_sessions_option_validation_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """A zero limit answers empty and invalid options raise before any query runs."""
    await assert_adk_list_sessions_option_validation_contract(adk_store_case.make_store)


async def test_adk_delete_session_cascade_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Deleting a session removes the session and its events."""
    await assert_adk_delete_session_cascade_contract(adk_store_case.make_store)


async def test_adk_append_and_get_events_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Appended events round-trip through get_events."""
    await assert_adk_append_and_get_events_contract(adk_store_case.make_store)


@pytest.mark.parametrize(
    "adk_capability_store_case", adk_store_params_with("supports_atomic_state_update"), indirect=True
)
async def test_adk_append_event_and_update_state_contract(adk_capability_store_case: AdkStoreCaseContext) -> None:
    """Atomic append updates state and stores the event together."""
    assert adk_capability_store_case.case.supports_atomic_state_update
    await assert_adk_append_event_and_update_state_contract(adk_capability_store_case.make_store)


@pytest.mark.parametrize(
    "adk_capability_store_case", adk_store_params_with("supports_atomic_state_update"), indirect=True
)
async def test_adk_concurrent_state_merge_contract(adk_capability_store_case: AdkStoreCaseContext) -> None:
    """Concurrent scoped state delta appends preserve every disjoint key."""
    assert adk_capability_store_case.case.supports_atomic_state_update
    await assert_adk_concurrent_state_merge_contract(adk_capability_store_case.make_store)


async def test_adk_get_events_filtering_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """get_events honors after_timestamp and limit."""
    await assert_adk_get_events_filtering_contract(adk_store_case.make_store)


async def test_adk_reads_empty_when_tables_missing_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """Read paths return None/empty when the ADK tables do not exist."""
    await assert_adk_reads_empty_when_tables_missing_contract(adk_store_case.make_store)


async def test_adk_owner_id_column_contract(adk_store_case: AdkStoreCaseContext) -> None:
    """ADK stores parse, create, and persist configured owner_id_column values."""
    await assert_adk_owner_id_column_contract(adk_store_case.make_store)


async def test_store_create_table_contract(store_case: StoreCaseContext) -> None:
    """Stores expose the configured session table name."""
    await assert_store_create_table_contract(store_case.store)


async def test_store_set_and_get_contract(store_case: StoreCaseContext) -> None:
    """Stores round-trip byte payloads through set and get."""
    await assert_store_set_and_get_contract(store_case.store)


async def test_store_get_nonexistent_contract(store_case: StoreCaseContext) -> None:
    """Stores return None for a missing key."""
    await assert_store_get_nonexistent_contract(store_case.store)


async def test_store_set_string_value_contract(store_case: StoreCaseContext) -> None:
    """Stores coerce string values to bytes."""
    await assert_store_set_string_value_contract(store_case.store)


async def test_store_delete_contract(store_case: StoreCaseContext) -> None:
    """Stores remove a stored key on delete."""
    await assert_store_delete_contract(store_case.store)


async def test_store_delete_nonexistent_contract(store_case: StoreCaseContext) -> None:
    """Deleting a missing key is a no-op."""
    await assert_store_delete_nonexistent_contract(store_case.store)


async def test_store_expiration_int_contract(store_case: StoreCaseContext) -> None:
    """Stores expire entries after an integer-second TTL."""
    await assert_store_expiration_int_contract(store_case.store)


async def test_store_expiration_timedelta_contract(store_case: StoreCaseContext) -> None:
    """Stores expire entries after a timedelta TTL."""
    await assert_store_expiration_timedelta_contract(store_case.store)


@pytest.mark.parametrize(
    "expires_in", [pytest.param(0, id="zero-int"), pytest.param(timedelta(0), id="zero-timedelta")]
)
async def test_store_expiration_zero_contract(store_case: StoreCaseContext, expires_in: int | timedelta) -> None:
    """Stores expire zero-TTL entries immediately rather than persisting without expiration."""
    await assert_store_expiration_zero_contract(store_case.store, expires_in)


async def test_store_no_expiration_contract(store_case: StoreCaseContext) -> None:
    """Entries without a TTL persist and report no expiry."""
    await assert_store_no_expiration_contract(store_case.store)


async def test_store_expires_in_contract(store_case: StoreCaseContext) -> None:
    """expires_in reports the remaining TTL window."""
    await assert_store_expires_in_contract(store_case.store)


async def test_store_expires_in_expired_contract(store_case: StoreCaseContext) -> None:
    """expires_in reports zero for an expired entry."""
    await assert_store_expires_in_expired_contract(store_case.store)


async def test_store_cleanup_contract(store_case: StoreCaseContext) -> None:
    """delete_expired removes only expired entries."""
    await assert_store_cleanup_contract(store_case.store)


async def test_store_upsert_contract(store_case: StoreCaseContext) -> None:
    """Re-setting a key replaces the stored value."""
    await assert_store_upsert_contract(store_case.store)


async def test_store_upsert_expiration_change_contract(store_case: StoreCaseContext) -> None:
    """Re-setting a key updates its expiration window."""
    await assert_store_upsert_expiration_change_contract(store_case.store)


async def test_store_renew_for_contract(store_case: StoreCaseContext) -> None:
    """get with renew_for extends the expiration window."""
    await assert_store_renew_for_contract(store_case.store)


@pytest.mark.parametrize("renew_for", [pytest.param(0, id="zero-int"), pytest.param(timedelta(0), id="zero-timedelta")])
async def test_store_renew_for_non_positive_contract(store_case: StoreCaseContext, renew_for: int | timedelta) -> None:
    """get with zero renew_for returns data without altering the expiry window."""
    await assert_store_renew_for_non_positive_contract(store_case.store, renew_for)


async def test_store_large_data_contract(store_case: StoreCaseContext) -> None:
    """Stores round-trip payloads larger than 1MB."""
    if not store_case.case.supports_large_data:
        pytest.skip(f"{store_case.case.id} does not support >1MB parameterized LOB writes")
    await assert_store_large_data_contract(store_case.store)


async def test_store_delete_all_contract(store_case: StoreCaseContext) -> None:
    """delete_all removes every stored entry."""
    await assert_store_delete_all_contract(store_case.store)


async def test_store_exists_contract(store_case: StoreCaseContext) -> None:
    """exists reflects presence of a key."""
    await assert_store_exists_contract(store_case.store)


async def test_store_context_manager_contract(store_case: StoreCaseContext) -> None:
    """Stores support async context-manager usage."""
    await assert_store_context_manager_contract(store_case.store)


async def test_store_litestar_registry_contract(store_case: StoreCaseContext) -> None:
    """Stores satisfy Litestar's Store protocol and StoreRegistry registration."""
    await assert_store_litestar_registry_contract(store_case.store)


async def test_store_concurrent_access_contract(store_case: StoreCaseContext) -> None:
    """Stores serve concurrent reads and, when supported, concurrent writes cleanly."""
    await assert_store_concurrent_access_contract(
        store_case.store, concurrent_writes=store_case.case.supports_concurrent_writes
    )


def test_sync_events_queue_lifecycle_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends publish, consume, ack, and persist status."""
    assert_sync_events_queue_lifecycle_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_lifecycle_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends publish, consume, ack, and persist status."""
    await assert_async_events_queue_lifecycle_contract(async_events_case.make_config, async_events_case.case)


def test_sync_events_queue_channel_filter_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends deliver only events for the requested channel."""
    assert_sync_events_queue_channel_filter_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_channel_filter_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends deliver only events for the requested channel."""
    await assert_async_events_queue_channel_filter_contract(async_events_case.make_config, async_events_case.case)


def test_sync_events_queue_metadata_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends preserve metadata through publish and consume."""
    assert_sync_events_queue_metadata_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_metadata_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends preserve metadata through publish and consume."""
    await assert_async_events_queue_metadata_contract(async_events_case.make_config, async_events_case.case)


def test_sync_events_queue_attempts_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends increment the attempts counter on dequeue."""
    assert_sync_events_queue_attempts_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_attempts_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends increment the attempts counter on dequeue."""
    await assert_async_events_queue_attempts_contract(async_events_case.make_config, async_events_case.case)


def test_sync_events_queue_telemetry_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends record publish and ack telemetry counters."""
    assert_sync_events_queue_telemetry_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_telemetry_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends record publish and ack telemetry counters."""
    await assert_async_events_queue_telemetry_contract(async_events_case.make_config, async_events_case.case)


def test_sync_events_queue_multiple_messages_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends deliver every queued message on a channel exactly once."""
    assert_sync_events_queue_multiple_messages_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_multiple_messages_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends deliver every queued message on a channel exactly once."""
    await assert_async_events_queue_multiple_messages_contract(async_events_case.make_config, async_events_case.case)


def test_sync_events_queue_nack_contract(sync_events_case: EventsCaseContext) -> None:
    """Sync queue backends return nacked events to a redeliverable pending state."""
    assert_sync_events_queue_nack_contract(sync_events_case.make_config, sync_events_case.case)


async def test_async_events_queue_nack_contract(async_events_case: EventsCaseContext) -> None:
    """Async queue backends return nacked events to a redeliverable pending state."""
    await assert_async_events_queue_nack_contract(async_events_case.make_config, async_events_case.case)


def test_sync_listen_notify_delivery_contract(sync_listen_notify_case: ListenNotifyCaseContext) -> None:
    """Sync native LISTEN/NOTIFY backends deliver payloads and metadata."""
    assert_sync_listen_notify_delivery_contract(sync_listen_notify_case.make_config, sync_listen_notify_case.case)


async def test_async_listen_notify_delivery_contract(async_listen_notify_case: ListenNotifyCaseContext) -> None:
    """Async native LISTEN/NOTIFY backends deliver payloads and metadata."""
    await assert_async_listen_notify_delivery_contract(
        async_listen_notify_case.make_config, async_listen_notify_case.case
    )


@pytest.mark.parametrize("sync_postgres_extension_case", sync_postgres_extension_params_with("pgvector"), indirect=True)
def test_sync_pgvector_detection_contract(sync_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Sync pgvector configs detect the extension and promote the first session dialect."""
    assert_sync_postgres_extension_detection_contract(
        sync_postgres_extension_case.config, sync_postgres_extension_case.driver, sync_postgres_extension_case.case
    )


@pytest.mark.parametrize(
    "async_postgres_extension_case", async_postgres_extension_params_with("pgvector"), indirect=True
)
async def test_async_pgvector_detection_contract(async_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Async pgvector configs detect the extension and promote the first session dialect."""
    await assert_async_postgres_extension_detection_contract(
        async_postgres_extension_case.config, async_postgres_extension_case.driver, async_postgres_extension_case.case
    )


@pytest.mark.parametrize("sync_postgres_extension_case", sync_postgres_extension_params_with("pgvector"), indirect=True)
def test_sync_pgvector_contract(sync_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Sync pgvector drivers execute distance operators and vector builder expressions."""
    assert_sync_pgvector_contract(sync_postgres_extension_case.driver, sync_postgres_extension_case.case)


@pytest.mark.parametrize(
    "async_postgres_extension_case", async_postgres_extension_params_with("pgvector"), indirect=True
)
async def test_async_pgvector_contract(async_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Async pgvector drivers execute distance operators and vector builder expressions."""
    await assert_async_pgvector_contract(async_postgres_extension_case.driver, async_postgres_extension_case.case)


@pytest.mark.parametrize("sync_postgres_extension_case", sync_postgres_extension_params_with("paradedb"), indirect=True)
def test_sync_paradedb_detection_contract(sync_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Sync ParadeDB configs detect pgvector plus pg_search and promote the first session dialect."""
    assert_sync_postgres_extension_detection_contract(
        sync_postgres_extension_case.config, sync_postgres_extension_case.driver, sync_postgres_extension_case.case
    )


@pytest.mark.parametrize(
    "async_postgres_extension_case", async_postgres_extension_params_with("paradedb"), indirect=True
)
async def test_async_paradedb_detection_contract(async_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Async ParadeDB configs detect pgvector plus pg_search and promote the first session dialect."""
    await assert_async_postgres_extension_detection_contract(
        async_postgres_extension_case.config, async_postgres_extension_case.driver, async_postgres_extension_case.case
    )


@pytest.mark.parametrize("sync_postgres_extension_case", sync_postgres_extension_params_with("paradedb"), indirect=True)
def test_sync_paradedb_search_contract(sync_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Sync ParadeDB drivers execute BM25 and pdb query helper searches."""
    assert_sync_paradedb_search_contract(sync_postgres_extension_case.driver, sync_postgres_extension_case.case)


@pytest.mark.parametrize(
    "async_postgres_extension_case", async_postgres_extension_params_with("paradedb"), indirect=True
)
async def test_async_paradedb_search_contract(async_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Async ParadeDB drivers execute BM25 and pdb query helper searches."""
    await assert_async_paradedb_search_contract(
        async_postgres_extension_case.driver, async_postgres_extension_case.case
    )


@pytest.mark.parametrize("sync_postgres_extension_case", sync_postgres_extension_params_with("paradedb"), indirect=True)
def test_sync_paradedb_pgvector_contract(sync_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Sync ParadeDB drivers keep pgvector distance operators available."""
    assert_sync_paradedb_pgvector_contract(sync_postgres_extension_case.driver, sync_postgres_extension_case.case)


@pytest.mark.parametrize(
    "async_postgres_extension_case", async_postgres_extension_params_with("paradedb"), indirect=True
)
async def test_async_paradedb_pgvector_contract(async_postgres_extension_case: PostgresExtensionCaseContext) -> None:
    """Async ParadeDB drivers keep pgvector distance operators available."""
    await assert_async_paradedb_pgvector_contract(
        async_postgres_extension_case.driver, async_postgres_extension_case.case
    )


__all__ = (
    "TEST_FAMILIES",
    "test_adk_append_and_get_events_contract",
    "test_adk_append_event_and_update_state_contract",
    "test_adk_concurrent_state_merge_contract",
    "test_adk_create_tables_idempotent_contract",
    "test_adk_delete_session_cascade_contract",
    "test_adk_get_events_filtering_contract",
    "test_adk_get_nonexistent_session_contract",
    "test_adk_list_sessions_contract",
    "test_adk_list_sessions_default_order_contract",
    "test_adk_list_sessions_filtering_precedes_paging_contract",
    "test_adk_list_sessions_option_validation_contract",
    "test_adk_list_sessions_ordering_contract",
    "test_adk_list_sessions_paging_contract",
    "test_adk_owner_id_column_contract",
    "test_adk_reads_empty_when_tables_missing_contract",
    "test_adk_session_round_trip_contract",
    "test_adk_update_session_state_contract",
    "test_async_events_queue_attempts_contract",
    "test_async_events_queue_channel_filter_contract",
    "test_async_events_queue_lifecycle_contract",
    "test_async_events_queue_metadata_contract",
    "test_async_events_queue_multiple_messages_contract",
    "test_async_events_queue_nack_contract",
    "test_async_events_queue_telemetry_contract",
    "test_async_listen_notify_delivery_contract",
    "test_async_paradedb_detection_contract",
    "test_async_paradedb_pgvector_contract",
    "test_async_paradedb_search_contract",
    "test_async_pgvector_contract",
    "test_async_pgvector_detection_contract",
    "test_store_cleanup_contract",
    "test_store_concurrent_access_contract",
    "test_store_context_manager_contract",
    "test_store_create_table_contract",
    "test_store_delete_all_contract",
    "test_store_delete_contract",
    "test_store_delete_nonexistent_contract",
    "test_store_exists_contract",
    "test_store_expiration_int_contract",
    "test_store_expiration_timedelta_contract",
    "test_store_expiration_zero_contract",
    "test_store_expires_in_contract",
    "test_store_expires_in_expired_contract",
    "test_store_get_nonexistent_contract",
    "test_store_large_data_contract",
    "test_store_litestar_registry_contract",
    "test_store_no_expiration_contract",
    "test_store_renew_for_contract",
    "test_store_renew_for_non_positive_contract",
    "test_store_set_and_get_contract",
    "test_store_set_string_value_contract",
    "test_store_upsert_contract",
    "test_store_upsert_expiration_change_contract",
    "test_sync_events_queue_attempts_contract",
    "test_sync_events_queue_channel_filter_contract",
    "test_sync_events_queue_lifecycle_contract",
    "test_sync_events_queue_metadata_contract",
    "test_sync_events_queue_multiple_messages_contract",
    "test_sync_events_queue_nack_contract",
    "test_sync_events_queue_telemetry_contract",
    "test_sync_listen_notify_delivery_contract",
    "test_sync_paradedb_detection_contract",
    "test_sync_paradedb_pgvector_contract",
    "test_sync_paradedb_search_contract",
    "test_sync_pgvector_contract",
    "test_sync_pgvector_detection_contract",
)
