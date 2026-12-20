"""Behavior helpers for shared Litestar session-store contract tests."""

import asyncio
from datetime import UTC, datetime, timedelta
from typing import Any


async def _expire_store_keys(store: Any, *keys: str) -> None:
    """Backdate ``expires_at`` for the given keys so database expiry queries observe expiration immediately."""
    past = datetime.now(UTC) - timedelta(seconds=60)
    config = store.config
    dialect = getattr(store, "_dialect", None)
    if dialect is not None and callable(getattr(dialect, "update_expires_at", None)):
        if config.is_async:
            async with config.provide_session() as driver:
                for key in keys:
                    sql, params = dialect.update_expires_at(key, past)
                    await driver.execute(sql, params)
                await driver.commit()
        else:
            with config.provide_session() as driver:
                for key in keys:
                    sql, params = dialect.update_expires_at(key, past)
                    driver.execute(sql, params)
                driver.commit()
        return

    encoder = getattr(store, "_encode_expires_at", None) or getattr(store, "_encode_session_expires_at", None)
    encoded_past = encoder(past) if callable(encoder) else past
    update_sql = f"UPDATE {store.table_name} SET expires_at = :expires_at WHERE session_id = :session_id"
    if config.is_async:
        async with config.provide_session() as driver:
            for key in keys:
                await driver.execute(update_sql, {"expires_at": encoded_past, "session_id": key})
            await driver.commit()
    else:
        with config.provide_session() as driver:
            for key in keys:
                driver.execute(update_sql, {"expires_at": encoded_past, "session_id": key})
            driver.commit()


async def assert_store_create_table_contract(store: Any) -> None:
    """Stores expose the configured session table name."""
    assert store.table_name == "litestar_contract_sessions"


async def assert_store_set_and_get_contract(store: Any) -> None:
    """Stores round-trip byte payloads through set and get."""
    payload = b"test session data"
    await store.set("session_123", payload)
    assert await store.get("session_123") == payload


async def assert_store_get_nonexistent_contract(store: Any) -> None:
    """Stores return None for a missing key."""
    assert await store.get("nonexistent") is None


async def assert_store_set_string_value_contract(store: Any) -> None:
    """Stores coerce string values to bytes."""
    await store.set("session_str", "string data")
    assert await store.get("session_str") == b"string data"


async def assert_store_delete_contract(store: Any) -> None:
    """Stores remove a stored key on delete."""
    await store.set("session_to_delete", b"data")
    assert await store.exists("session_to_delete")
    await store.delete("session_to_delete")
    assert not await store.exists("session_to_delete")
    assert await store.get("session_to_delete") is None


async def assert_store_delete_nonexistent_contract(store: Any) -> None:
    """Deleting a missing key is a no-op."""
    await store.delete("nonexistent")


async def assert_store_expiration_int_contract(store: Any) -> None:
    """Stores expire entries after an integer-second TTL."""
    await store.set("expiring_session", b"data", expires_in=60)
    assert await store.exists("expiring_session")
    await store.set("expiring_session", b"data", expires_in=1)
    remaining = await store.expires_in("expiring_session")
    assert remaining is not None
    assert remaining <= 1
    await _expire_store_keys(store, "expiring_session")
    assert await store.get("expiring_session") is None
    assert not await store.exists("expiring_session")


async def assert_store_expiration_timedelta_contract(store: Any) -> None:
    """Stores expire entries after a timedelta TTL."""
    await store.set("expiring_session", b"data", expires_in=timedelta(seconds=60))
    assert await store.exists("expiring_session")
    await store.set("expiring_session", b"data", expires_in=timedelta(seconds=1))
    remaining = await store.expires_in("expiring_session")
    assert remaining is not None
    assert remaining <= 1
    await _expire_store_keys(store, "expiring_session")
    assert await store.get("expiring_session") is None


async def assert_store_expiration_zero_contract(store: Any, expires_in: int | timedelta) -> None:
    """Stores expire zero-TTL entries immediately rather than persisting without expiration."""
    await store.set("zero_session", b"data", expires_in=expires_in)
    assert not await store.exists("zero_session")
    assert await store.expires_in("zero_session") == 0
    assert await store.get("zero_session") is None

    await store.set("zero_overwrite", b"live")
    assert await store.get("zero_overwrite") == b"live"
    await store.set("zero_overwrite", b"expired", expires_in=expires_in)
    assert not await store.exists("zero_overwrite")
    assert await store.get("zero_overwrite") is None

    await store.set("zero_cleanup", b"data", expires_in=expires_in)
    assert await store.delete_expired() >= 1


async def assert_store_renew_for_non_positive_contract(store: Any, renew_for: int | timedelta) -> None:
    """get with zero or negative renew_for returns data without altering the expiry window."""
    await store.set("session_non_positive_renew", b"data", expires_in=10)
    expires_before = await store.expires_in("session_non_positive_renew")
    assert expires_before is not None
    assert await store.get("session_non_positive_renew", renew_for=renew_for) == b"data"
    expires_after = await store.expires_in("session_non_positive_renew")
    assert expires_after is not None
    assert 0 < expires_after <= 10


async def assert_store_no_expiration_contract(store: Any) -> None:
    """Entries without a TTL persist and report no expiry."""
    await store.set("permanent_session", b"data")
    assert await store.expires_in("permanent_session") is None
    assert await store.exists("permanent_session")


async def assert_store_expires_in_contract(store: Any) -> None:
    """expires_in reports the remaining TTL window."""
    await store.set("timed_session", b"data", expires_in=10)
    expires_in = await store.expires_in("timed_session")
    assert expires_in is not None
    assert 8 <= expires_in <= 10


async def assert_store_expires_in_expired_contract(store: Any) -> None:
    """expires_in reports zero for an expired entry."""
    await store.set("expired_session", b"data", expires_in=60)
    await _expire_store_keys(store, "expired_session")
    assert await store.expires_in("expired_session") == 0


async def assert_store_cleanup_contract(store: Any) -> None:
    """delete_expired removes only expired entries."""
    await store.set("active_session", b"data", expires_in=60)
    await store.set("expired_session_1", b"data", expires_in=60)
    await store.set("expired_session_2", b"data", expires_in=60)
    await store.set("permanent_session", b"data")
    await _expire_store_keys(store, "expired_session_1", "expired_session_2")
    assert await store.delete_expired() == 2
    assert await store.exists("active_session")
    assert await store.exists("permanent_session")
    assert not await store.exists("expired_session_1")
    assert not await store.exists("expired_session_2")


async def assert_store_upsert_contract(store: Any) -> None:
    """Re-setting a key replaces the stored value."""
    await store.set("session_upsert", b"original data")
    assert await store.get("session_upsert") == b"original data"
    await store.set("session_upsert", b"updated data")
    assert await store.get("session_upsert") == b"updated data"


async def assert_store_upsert_expiration_change_contract(store: Any) -> None:
    """Re-setting a key updates its expiration window."""
    await store.set("session_exp", b"data", expires_in=60)
    expires_in = await store.expires_in("session_exp")
    assert expires_in is not None
    assert expires_in > 50
    await store.set("session_exp", b"data", expires_in=10)
    expires_in = await store.expires_in("session_exp")
    assert expires_in is not None
    assert expires_in <= 10


async def assert_store_renew_for_contract(store: Any) -> None:
    """get with renew_for extends the expiration window."""
    await store.set("session_renew", b"data", expires_in=5)
    expires_before = await store.expires_in("session_renew")
    assert expires_before is not None
    assert expires_before <= 5
    assert await store.get("session_renew", renew_for=10) == b"data"
    expires_after = await store.expires_in("session_renew")
    assert expires_after is not None
    assert expires_after > 8


async def assert_store_large_data_contract(store: Any) -> None:
    """Stores round-trip payloads larger than 1MB."""
    large_data = b"x" * (1024 * 1024 + 100)
    await store.set("large_session", large_data)
    result = await store.get("large_session")
    assert result == large_data
    assert result is not None
    assert len(result) > 1024 * 1024


async def assert_store_delete_all_contract(store: Any) -> None:
    """delete_all removes every stored entry."""
    await store.set("session1", b"data1")
    await store.set("session2", b"data2")
    await store.set("session3", b"data3")
    assert await store.exists("session1")
    await store.delete_all()
    assert not await store.exists("session1")
    assert not await store.exists("session2")
    assert not await store.exists("session3")


async def assert_store_exists_contract(store: Any) -> None:
    """exists reflects presence of a key."""
    assert not await store.exists("test_session")
    await store.set("test_session", b"data")
    assert await store.exists("test_session")


async def assert_store_context_manager_contract(store: Any) -> None:
    """Stores support async context-manager usage."""
    async with store:
        await store.set("ctx_session", b"data")
    assert await store.get("ctx_session") == b"data"


async def assert_store_litestar_registry_contract(store: Any) -> None:
    """Stores satisfy Litestar's nominal Store interface and StoreRegistry registration."""
    from litestar.stores.base import Store
    from litestar.stores.registry import StoreRegistry

    registry = StoreRegistry()
    assert isinstance(store, Store)
    registry.register("sessions", store)
    assert registry.get("sessions") is store

    async with store as value:
        assert value is None


async def assert_store_concurrent_access_contract(store: Any, *, concurrent_writes: bool = False) -> None:
    """Stores serve concurrent reads and, when supported, concurrent writes cleanly."""
    if concurrent_writes:
        await asyncio.gather(*(store.set(f"conc_session_{idx}", f"data_{idx}".encode()) for idx in range(10)))
    else:
        for idx in range(10):
            await store.set(f"conc_session_{idx}", f"data_{idx}".encode())

    results = await asyncio.gather(*(store.get(f"conc_session_{idx}") for idx in range(10)))
    for idx, result in enumerate(results):
        assert result == f"data_{idx}".encode()
