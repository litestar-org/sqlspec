"""Behavior helpers for shared ADK session/event store contract tests."""

import asyncio
from collections.abc import Awaitable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from inspect import isawaitable, iscoroutinefunction
from typing import Any, TypeVar, cast

from sqlspec.extensions.adk import StoredEvent, StoredSession

T = TypeVar("T")


async def _resolve(result: T | Awaitable[T]) -> T:
    if isawaitable(result):
        return await result
    return result


async def _aclose(config: Any) -> None:
    await _resolve(config.close_pool())


def _event(app_name: str, user_id: str, session_id: str, index: int, when: datetime) -> StoredEvent:
    return {
        "id": f"event-{session_id}-{index}",
        "app_name": app_name,
        "user_id": user_id,
        "session_id": session_id,
        "invocation_id": f"inv-{index}",
        "timestamp": when,
        "event_data": {
            "id": f"event-{session_id}-{index}",
            "invocation_id": f"inv-{index}",
            "author": "user",
            "timestamp": when.timestamp(),
            "content": {"parts": [{"text": f"hello-{index}"}]},
        },
    }


async def assert_adk_create_tables_idempotent_contract(make_store: Any) -> None:
    """Creating ADK tables twice is a safe no-op."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        await _resolve(store.create_tables())
        assert await _resolve(store.get_session("app", "user", "missing")) is None
    finally:
        await _aclose(config)


async def assert_adk_session_round_trip_contract(make_store: Any) -> None:
    """Sessions persist empty and populated state as JSON through a round-trip."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        empty = await _resolve(store.create_session("session-empty", "app", "user", {}))
        assert empty["state"] == {}

        created = await _resolve(
            store.create_session("session-state", "app", "user", {"turn": 1, "nested": {"a": [1, 2]}})
        )
        fetched = await _resolve(store.get_session("app", "user", "session-state"))
        assert created["state"] == {"turn": 1, "nested": {"a": [1, 2]}}
        assert fetched is not None
        assert fetched["state"] == {"turn": 1, "nested": {"a": [1, 2]}}
    finally:
        await _aclose(config)


async def assert_adk_get_nonexistent_session_contract(make_store: Any) -> None:
    """Reading a missing session returns None."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        assert await _resolve(store.get_session("app", "user", "nope")) is None
    finally:
        await _aclose(config)


async def assert_adk_update_session_state_contract(make_store: Any) -> None:
    """update_session_state replaces the durable session state."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        await _resolve(store.create_session("session-update", "app", "user", {"count": 0}))
        await _resolve(store.update_session_state("app", "user", "session-update", {"count": 5}))
        fetched = await _resolve(store.get_session("app", "user", "session-update"))
        assert fetched is not None
        assert fetched["state"] == {"count": 5}
    finally:
        await _aclose(config)


async def assert_adk_list_sessions_contract(make_store: Any) -> None:
    """list_sessions filters by app and optional user for tenant isolation."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        await _resolve(store.create_session("s1", "app", "user-a", {}))
        await _resolve(store.create_session("s2", "app", "user-a", {}))
        await _resolve(store.create_session("s3", "app", "user-b", {}))
        await _resolve(store.create_session("s4", "other", "user-a", {}))

        app_sessions = await _resolve(store.list_sessions("app"))
        assert {row["id"] for row in app_sessions} == {"s1", "s2", "s3"}

        user_sessions = await _resolve(store.list_sessions("app", "user-a"))
        assert {row["id"] for row in user_sessions} == {"s1", "s2"}

        assert await _resolve(store.list_sessions("empty-app")) == []
    finally:
        await _aclose(config)


async def assert_adk_delete_session_cascade_contract(make_store: Any) -> None:
    """Deleting a session removes the session and its events."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        session_id = "session-delete"
        await _resolve(store.create_session(session_id, "app", "user", {}))
        await _resolve(
            store.append_event(_event("app", "user", session_id, 0, datetime(2026, 5, 10, 12, 0, tzinfo=UTC)))
        )

        await _resolve(store.delete_session("app", "user", session_id))
        assert await _resolve(store.get_session("app", "user", session_id)) is None
        assert await _resolve(store.get_events("app", "user", session_id)) == []
    finally:
        await _aclose(config)


async def assert_adk_append_and_get_events_contract(make_store: Any) -> None:
    """Appended events round-trip through get_events."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        session_id = "session-events"
        await _resolve(store.create_session(session_id, "app", "user", {}))
        await _resolve(
            store.append_event(_event("app", "user", session_id, 1, datetime(2026, 5, 10, 12, 0, tzinfo=UTC)))
        )

        events = await _resolve(store.get_events("app", "user", session_id))
        assert len(events) == 1
        assert events[0]["id"] == f"event-{session_id}-1"
        assert events[0]["app_name"] == "app"
        assert events[0]["user_id"] == "user"
        assert events[0]["invocation_id"] == "inv-1"
        assert events[0]["event_data"]["content"] == {"parts": [{"text": "hello-1"}]}
    finally:
        await _aclose(config)


async def assert_adk_append_event_and_update_state_contract(make_store: Any) -> None:
    """Atomic append merges deltas into state and stores the event in one round-trip."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        session_id = "session-atomic"
        created = await _resolve(
            store.create_session(
                session_id,
                "app",
                "user",
                {"turn": 0},
                app_state_delta={"app:seed": "keep"},
                user_state_delta={"user:seed": "keep"},
            )
        )
        assert created["state"] == {"turn": 0, "app:seed": "keep", "user:seed": "keep"}

        updated = await _resolve(
            store.append_event_and_update_state(
                _event("app", "user", session_id, 1, datetime(2026, 5, 10, 12, 0, tzinfo=UTC)),
                "app",
                "user",
                session_id,
                {"turn": 1},
                app_state_delta={"app:theme": "dark"},
                user_state_delta={"user:locale": "en-US"},
            )
        )
        assert updated["state"] == {
            "turn": 1,
            "app:seed": "keep",
            "app:theme": "dark",
            "user:seed": "keep",
            "user:locale": "en-US",
        }

        session = await _resolve(store.get_session("app", "user", session_id))
        events = await _resolve(store.get_events("app", "user", session_id))
        assert session is not None
        assert session["state"] == {"turn": 1}
        assert len(events) == 1
        assert events[0]["invocation_id"] == "inv-1"
        assert await _resolve(store.get_app_state("app")) == {"app:seed": "keep", "app:theme": "dark"}
        assert await _resolve(store.get_user_state("app", "user")) == {"user:seed": "keep", "user:locale": "en-US"}
    finally:
        await _aclose(config)


async def assert_adk_concurrent_state_merge_contract(make_store: Any) -> None:
    """Concurrent scoped delta merges preserve every disjoint app and user key."""
    config, store = make_store()
    worker_count = 8
    try:
        await _resolve(store.create_tables())
        for idx in range(worker_count):
            await _resolve(store.create_session(f"session-merge-{idx}", "app", "user", {"session_idx": idx}))
        base = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)

        def _append_sync(idx: int) -> StoredSession:
            return cast(
                "StoredSession",
                store.append_event_and_update_state(
                    _event("app", "user", f"session-merge-{idx}", idx, base + timedelta(seconds=idx)),
                    "app",
                    "user",
                    f"session-merge-{idx}",
                    {"session_idx": idx, "done": True},
                    app_state_delta={f"app:k_{idx}": idx},
                    user_state_delta={f"user:u_{idx}": idx},
                ),
            )

        if iscoroutinefunction(store.append_event_and_update_state):
            results = list(
                await asyncio.gather(
                    *(
                        store.append_event_and_update_state(
                            _event("app", "user", f"session-merge-{idx}", idx, base + timedelta(seconds=idx)),
                            "app",
                            "user",
                            f"session-merge-{idx}",
                            {"session_idx": idx, "done": True},
                            app_state_delta={f"app:k_{idx}": idx},
                            user_state_delta={f"user:u_{idx}": idx},
                        )
                        for idx in range(worker_count)
                    )
                )
            )
        else:
            loop = asyncio.get_running_loop()
            with ThreadPoolExecutor(max_workers=worker_count) as executor:
                results = list(
                    await asyncio.gather(
                        *(loop.run_in_executor(executor, _append_sync, idx) for idx in range(worker_count))
                    )
                )

        assert len(results) == worker_count
        app_state = await _resolve(store.get_app_state("app"))
        user_state = await _resolve(store.get_user_state("app", "user"))
        assert app_state == {f"app:k_{idx}": idx for idx in range(worker_count)}
        assert user_state == {f"user:u_{idx}": idx for idx in range(worker_count)}
    finally:
        await _aclose(config)


async def assert_adk_get_events_filtering_contract(make_store: Any) -> None:
    """get_events honors after_timestamp and returns newest limit events chronologically."""
    config, store = make_store()
    try:
        await _resolve(store.create_tables())
        session_id = "session-filter"
        await _resolve(store.create_session(session_id, "app", "user", {}))
        base = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
        for index in range(3):
            await _resolve(
                store.append_event(_event("app", "user", session_id, index, base + timedelta(seconds=index)))
            )

        events = await _resolve(
            store.get_events("app", "user", session_id, after_timestamp=base + timedelta(milliseconds=500), limit=1)
        )
        assert len(events) == 1
        assert events[0]["invocation_id"] == "inv-2"

        recent_two = await _resolve(store.get_events("app", "user", session_id, limit=2))
        assert [item["invocation_id"] for item in recent_two] == ["inv-1", "inv-2"]

        assert await _resolve(store.get_events("app", "user", session_id, limit=0)) == []
    finally:
        await _aclose(config)


async def assert_adk_reads_empty_when_tables_missing_contract(make_store: Any) -> None:
    """Read paths return None/empty when the ADK tables do not exist."""
    config, store = make_store()
    try:
        assert await _resolve(store.get_session("app", "user", "missing")) is None
        assert await _resolve(store.list_sessions("app")) == []
        assert await _resolve(store.list_sessions("app", "user")) == []
        assert await _resolve(store.get_events("app", "user", "session-x")) == []
        assert await _resolve(store.get_app_state("app")) is None
        assert await _resolve(store.get_user_state("app", "user")) is None
    finally:
        await _aclose(config)


_LIST_ORDER_SESSION_IDS = ("s-c", "s-a", "s-d", "s-b")
"""Creation order deliberately differs from id order so both sort keys are observable."""


async def _seed_list_order_sessions(store: Any) -> None:
    """Create the ordering fixture: four sessions for user-a and one each for the other scopes."""
    await _resolve(store.create_tables())
    for session_id in _LIST_ORDER_SESSION_IDS:
        await _resolve(store.create_session(session_id, "app", "user-a", {}))
    await _resolve(store.create_session("s-other-user", "app", "user-b", {}))
    await _resolve(store.create_session("s-other-app", "other", "user-a", {}))


async def _session_ids(store: Any, **options: Any) -> "list[str]":
    rows = await _resolve(store.list_sessions("app", "user-a", **options))
    return [row["id"] for row in rows]


async def assert_adk_list_sessions_default_order_contract(make_store: Any) -> None:
    """The default listing stays recent-first and unbounded."""
    config, store = make_store()
    try:
        await _seed_list_order_sessions(store)

        rows = await _resolve(store.list_sessions("app", "user-a"))
        update_times = [row["update_time"] for row in rows]

        assert {row["id"] for row in rows} == set(_LIST_ORDER_SESSION_IDS)
        assert update_times == sorted(update_times, reverse=True)
        assert [row["id"] for row in rows] == await _session_ids(store, order_by="update_time", descending=True)
    finally:
        await _aclose(config)


async def assert_adk_list_sessions_ordering_contract(make_store: Any) -> None:
    """Both order columns sort in both directions and stay a stable total order."""
    config, store = make_store()
    try:
        await _seed_list_order_sessions(store)

        for order_by in ("create_time", "update_time"):
            ascending = await _session_ids(store, order_by=order_by, descending=False)
            descending = await _session_ids(store, order_by=order_by, descending=True)

            assert sorted(ascending) == sorted(_LIST_ORDER_SESSION_IDS)
            assert descending == list(reversed(ascending))
            assert ascending == await _session_ids(store, order_by=order_by, descending=False)
    finally:
        await _aclose(config)


async def assert_adk_list_sessions_paging_contract(make_store: Any) -> None:
    """Finite pages partition the ordered listing without overlaps or gaps."""
    config, store = make_store()
    try:
        await _seed_list_order_sessions(store)

        for order_by in ("create_time", "update_time"):
            for descending in (True, False):
                options = {"order_by": order_by, "descending": descending}
                everything = await _session_ids(store, **options)
                first = await _session_ids(store, limit=2, offset=0, **options)
                second = await _session_ids(store, limit=2, offset=2, **options)

                assert first + second == everything
                assert not set(first) & set(second)
                assert await _session_ids(store, limit=2, offset=len(everything), **options) == []
                assert await _session_ids(store, limit=10, offset=1, **options) == everything[1:]
    finally:
        await _aclose(config)


async def assert_adk_list_sessions_filtering_precedes_paging_contract(make_store: Any) -> None:
    """User and app filtering narrow the result set before the page is taken."""
    config, store = make_store()
    try:
        await _seed_list_order_sessions(store)

        app_page = await _resolve(store.list_sessions("app", limit=10, offset=0))
        user_page = await _resolve(store.list_sessions("app", "user-b", limit=10, offset=0))

        assert {row["id"] for row in app_page} == {*_LIST_ORDER_SESSION_IDS, "s-other-user"}
        assert [row["id"] for row in user_page] == ["s-other-user"]
        assert await _resolve(store.list_sessions("app", "user-b", limit=1, offset=1)) == []
    finally:
        await _aclose(config)


async def assert_adk_list_sessions_option_validation_contract(make_store: Any) -> None:
    """A zero limit answers empty and invalid options raise before any query runs."""
    config, store = make_store()
    try:
        await _seed_list_order_sessions(store)

        assert await _resolve(store.list_sessions("app", "user-a", limit=0)) == []
        assert await _resolve(store.list_sessions("app", "user-a", limit=0, offset=2)) == []

        for options in (
            {"order_by": "id"},
            {"order_by": "state"},
            {"limit": -1},
            {"offset": -1, "limit": 5},
            {"limit": True},
            {"offset": False, "limit": 5},
            {"offset": 1},
        ):
            try:
                await _resolve(store.list_sessions("app", "user-a", **options))
            except ValueError:
                continue
            raise AssertionError(f"list_sessions accepted invalid options: {options}")
    finally:
        await _aclose(config)


async def assert_adk_owner_id_column_contract(make_store: Any) -> None:
    """ADK stores parse, create, and persist optional owner_id_column definitions cleanly."""
    default_config, default_store = make_store()
    try:
        assert default_store.owner_id_column_name is None
        assert default_store.owner_id_column_ddl is None
        await _resolve(default_store.create_tables())
        plain = await _resolve(default_store.create_session("session-no-owner", "app", "user", {"k": "v"}))
        assert plain["id"] == "session-no-owner"
    finally:
        await _aclose(default_config)

    owner_ddl = "tenant_id INTEGER"
    config, store = make_store(owner_id_column=owner_ddl)
    try:
        assert store.owner_id_column_name == "tenant_id"
        assert store.owner_id_column_ddl == owner_ddl

        ddl_builder = getattr(store, "_sessions_table_ddl", None)
        if callable(ddl_builder):
            ddl = await _resolve(ddl_builder())
            assert isinstance(ddl, str)
            assert owner_ddl in ddl

        await _resolve(store.create_tables())

        first = await _resolve(store.create_session("session-owner-1", "app", "user", {"tenant": "one"}, owner_id=1))
        second = await _resolve(store.create_session("session-owner-2", "app", "user", {"tenant": "two"}, owner_id=2))
        without_value = await _resolve(store.create_session("session-owner-none", "app", "user", {"tenant": "none"}))

        assert first["state"] == {"tenant": "one"}
        assert second["state"] == {"tenant": "two"}
        assert without_value["id"] == "session-owner-none"

        fetched_first = await _resolve(store.get_session("app", "user", "session-owner-1"))
        fetched_second = await _resolve(store.get_session("app", "user", "session-owner-2"))
        assert fetched_first is not None
        assert fetched_second is not None
        assert fetched_first["state"] == {"tenant": "one"}
        assert fetched_second["state"] == {"tenant": "two"}

        query = f"SELECT tenant_id FROM {store.session_table} WHERE id = :session_id"
        if getattr(config, "is_async", False):
            async with config.provide_session() as driver:
                stored_owner = await driver.select_value(query, session_id="session-owner-1")
        else:
            with config.provide_session() as driver:
                stored_owner = driver.select_value(query, session_id="session-owner-1")
        assert int(stored_owner) == 1
    finally:
        await _aclose(config)
