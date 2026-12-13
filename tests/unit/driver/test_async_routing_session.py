"""Async routing, lazy streams, and cancellation through real aiosqlite."""

import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.base import SQLSpec
from sqlspec.core import StatementStack
from sqlspec.core.cache import StatementCacheHolder
from sqlspec.core.filters import LimitOffsetFilter
from sqlspec.core.result._base import SQLResult
from sqlspec.driver._common import _CLOSED_CONNECTION, CommonDriverAttributesMixin
from sqlspec.driver._routing import AsyncRoutingSession
from sqlspec.driver._stream import AsyncRowStream
from sqlspec.exceptions import ImproperConfigurationError, ReplicaUnavailableError, RoutingContextError, SQLSpecError
from sqlspec.utils.routing import DEFAULT_BIND_KEY, RoutingContext, RoutingContextPayload, RoutingEntry
from tests.conftest import is_compiled
from tests.unit.driver.test_sync_routing_session import seed_routing_databases


@pytest.fixture
async def async_routing_config(tmp_path: Path) -> AsyncIterator[AiosqliteConfig]:
    primary, replica = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(connection_config={"database": primary}, replicas=[{"database": replica}], bind_key="shop")
    try:
        yield config
    finally:
        await config.close_pool()


async def test_async_idle_read_primary_pin_and_closed(async_routing_config: AiosqliteConfig) -> None:
    async with RoutingContext.scope(), async_routing_config.provide_routing_session() as session:
        assert session.primary_session is None
        assert session.replica_session is None
        await session.commit()
        assert await session.select_value("SELECT origin FROM notes WHERE id=:id", id=1) == "replica"
        leaked_replica = session.replica_session
        assert leaked_replica is not None
        await session.execute("INSERT INTO notes VALUES (:id,:origin)", {"id": 4, "origin": "new"})
        leaked_primary = session.primary_session
        assert leaked_primary is not None
        await session.commit()
        assert session.pinned_to_primary
        assert cast(RoutingEntry, RoutingContext.get_entry("shop")).pinned_by_write
        assert await session.fetch_value("SELECT origin FROM notes WHERE id=1") == "primary"
    assert session.primary_session is None
    assert session.replica_session is None
    assert leaked_replica.connection is _CLOSED_CONNECTION
    assert leaked_primary.connection is _CLOSED_CONNECTION
    with pytest.raises(SQLSpecError, match="closed"):
        await session.select("SELECT 1")


async def test_async_stream_is_lazy_typed_and_native(async_routing_config: AiosqliteConfig) -> None:
    @dataclass
    class Note:
        origin: str

    async with AsyncRoutingSession(async_routing_config) as session:
        stream = session.select_stream("SELECT origin FROM notes ORDER BY id", schema_type=Note, chunk_size=2)
        assert isinstance(stream, AsyncRowStream)
        assert session.primary_session is None
        assert session.replica_session is None
        async with stream:
            rows = [row async for row in stream]
        assert rows == [Note("replica")] * 3
        assert session.primary_session is None
        async with session.fetch_stream("SELECT id FROM notes WHERE id=1") as aliases:
            assert [row async for row in aliases] == [{"id": 1}]
        with pytest.raises(ValueError, match="chunk_size"):
            session.select_stream("SELECT 1", chunk_size=0)


async def test_async_replica_transaction_conflict_and_locking_stream(async_routing_config: AiosqliteConfig) -> None:
    async with AsyncRoutingSession(async_routing_config) as session:
        async with session.transaction():
            primary = session.primary_session
            with RoutingContext.replica(), pytest.raises(RoutingContextError):
                await session.select_value("SELECT 1")
            with RoutingContext.replica(), pytest.raises(RoutingContextError):
                async with session.select_stream("SELECT 1") as stream:
                    await anext(stream)
            assert session.primary_session is primary
            assert session.replica_session is None
        with RoutingContext.replica(), pytest.raises(RoutingContextError):
            async with session.select_stream("SELECT * FROM notes FOR UPDATE") as stream:
                await anext(stream)
        assert session.replica_session is None


async def test_async_replica_refuses_write_batch_and_transaction(async_routing_config: AiosqliteConfig) -> None:
    async with AsyncRoutingSession(async_routing_config) as session:
        with RoutingContext.replica():
            with pytest.raises(RoutingContextError):
                await session.execute_many("INSERT INTO notes VALUES (?,?)", [(4, "new")])
            with pytest.raises(RoutingContextError):
                await session.begin()
            with pytest.raises(RoutingContextError):
                await session.execute("DELETE FROM notes")
        assert session.primary_session is None
        assert session.replica_session is None


async def test_async_cancellation_rolls_back_primary_and_releases_checkouts(
    async_routing_config: AiosqliteConfig,
) -> None:
    with pytest.raises(asyncio.CancelledError):
        async with AsyncRoutingSession(async_routing_config) as session:
            await session.select_value("SELECT origin FROM notes WHERE id=1")
            await session.begin()
            await session.execute("INSERT INTO notes VALUES (4,'cancelled')")
            raise asyncio.CancelledError
    async with async_routing_config.provide_session() as primary:
        assert await primary.select_value("SELECT count(*) FROM notes") == 3


async def test_async_stack_registry_and_dictionary(async_routing_config: AiosqliteConfig) -> None:
    registry = SQLSpec()
    config = registry.add_config(async_routing_config)
    async with registry.provide_routing_session(config) as session:
        assert session.primary_session is None
        pure = StatementStack().push_execute("SELECT 1")
        assert len(await session.execute_stack(pure)) == 1
        assert session.primary_session is None
        tables = await session.data_dictionary.get_tables(session)
        assert "notes" in [table["table_name"] for table in tables]
        mixed = pure.push_execute("INSERT INTO notes VALUES (4,'new')")
        assert len(await session.execute_stack(mixed)) == 2
        await session.rollback()
    with pytest.raises(ImproperConfigurationError):
        AsyncRoutingSession(config, tenant="tenant", bypass_tenant=True)


@pytest.mark.parametrize(
    ("method", "args", "domain"),
    [
        ("get_schemas", (), "schemas"),
        ("get_objects", (), "objects"),
        ("get_table_details", ("notes",), "tables"),
        ("get_constraints", ("notes",), "constraints"),
        ("get_views", (), "views"),
        ("get_routines", (), "routines"),
        ("get_privileges", (), "privileges"),
        ("get_dependencies", (), "dependencies"),
        ("get_sequences", (), "sequences"),
        ("get_types", (), "types"),
    ],
)
async def test_async_dictionary_domains_use_primary(
    async_routing_config: AiosqliteConfig, method: str, args: tuple[str, ...], domain: str
) -> None:
    async with AsyncRoutingSession(async_routing_config) as session:
        result = await getattr(session.data_dictionary, method)(session, *args)
        assert result.domain == domain
        assert session.pinned_to_primary
        assert session.replica_session is None


async def test_async_dictionary_schema_ddl_profile_and_capabilities(async_routing_config: AiosqliteConfig) -> None:
    async with AsyncRoutingSession(async_routing_config) as session:
        dictionary = session.data_dictionary
        profile = await dictionary.get_metadata_capabilities(session, domains=["tables", "columns"])
        assert profile.dialect == "sqlite"
        system = await dictionary.get_system_metadata_capabilities(session, domains=["sessions"])
        assert [item.domain for item in system] == ["sessions"]
        metadata = await dictionary.get_system_metadata(session, "sessions")
        assert metadata.request.domain == "sessions"
        columns = await dictionary.get_columns(session, "notes")
        assert [column["column_name"] for column in columns] == ["id", "origin"]
        assert await dictionary.get_indexes(session, "notes") == []
        assert await dictionary.get_foreign_keys(session, "notes") == []
        version = await dictionary.get_version(session)
        assert str(version).startswith("3.")
        assert await dictionary.get_feature_flag(session, "nonexistent_feature") is False
        assert await dictionary.get_optimal_type(session, "text") == "TEXT"
        ddl = await dictionary.get_ddl(session, "notes")
        assert "CREATE TABLE" in str(ddl.ddl).upper()
        object_ddl = await dictionary.get_object_ddl(session, "notes")
        assert object_ddl.ddl == ddl.ddl
        schema = await dictionary.get_schema_ddl(session, exclude_tables=())
        assert schema.domain == "ddl"
        profiles = await dictionary.get_table_profile(session, "notes", sample_size=2)
        assert {profile.column_name for profile in profiles} == {"id", "origin"}
        assert all(profile.row_count == 3 for profile in profiles)
        inferred = await dictionary.infer_table_ddl_from_data(session, "notes", target_table="notes_copy")
        assert "notes_copy" in str(inferred.ddl)


async def test_async_single_pool_aliases_and_savepoints(tmp_path: Path) -> None:
    primary, _ = seed_routing_databases(tmp_path)
    config = AiosqliteConfig(connection_config={"database": primary})

    @dataclass
    class Note:
        origin: str

    try:
        async with AsyncRoutingSession(config) as session:
            assert session.is_async is True
            assert await session.select("SELECT origin FROM notes WHERE id=1", schema_type=Note) == [Note("primary")]
            assert await session.select_one("SELECT origin FROM notes WHERE id=1", schema_type=Note) == Note("primary")
            assert await session.select_one_or_none("SELECT id FROM notes WHERE id=99") is None
            assert await session.fetch_value_or_none("SELECT id FROM notes WHERE id=99") is None
            assert (await session.fetch_with_total("SELECT id FROM notes"))[1] == 3
            assert session.replica_session is None
            await session.begin()
            await session.create_savepoint("before")
            await session.execute_many("INSERT INTO notes VALUES (?,?)", [(4, "new")])
            await session.rollback_to_savepoint("before")
            await session.release_savepoint("before")
            await session.execute_script("INSERT INTO notes VALUES (5,'script');")
            await session.rollback()
            assert await session.select_value("SELECT count(*) FROM notes") == 3
            await session.aclose()
    finally:
        await config.close_pool()


@pytest.mark.parametrize("use_registry", [False, True])
async def test_async_max_size_one_primary_pool_reuses_held_primary_on_auto_fallback(
    tmp_path: Path, use_registry: bool
) -> None:
    primary_db, _ = seed_routing_databases(tmp_path)
    events: list[str] = []

    async def on_connect(_conn: object) -> None:
        events.append("connect")

    def on_start(_driver: object) -> None:
        events.append("start")

    def on_end(_driver: object) -> None:
        events.append("end")

    def on_destroy(_conn: object) -> None:
        events.append("destroy")

    primary = AiosqliteConfig(
        connection_config={"database": primary_db, "pool_size": 1, "connect_timeout": 0.2},
        replicas=[{"database": str(tmp_path / "missing" / "reader.db")}],
        driver_features={
            "on_connection_create": on_connect,
            "on_session_start": on_start,
            "on_session_end": on_end,
            "on_connection_destroy": on_destroy,
        },
    )
    registry = SQLSpec() if use_registry else None
    if registry is not None:
        registry.add_config(primary)
    try:
        cm = registry.provide_routing_session(primary) if registry is not None else primary.provide_routing_session()
        async with cm as session:
            with RoutingContext.primary():
                assert (
                    await asyncio.wait_for(session.select_value("SELECT origin FROM notes WHERE id=1"), timeout=2)
                    == "primary"
                )
            orig_primary = session.primary_session
            assert orig_primary is not None
            assert len(cast("Any", session._stack)._exit_callbacks) == 1

            assert (
                await asyncio.wait_for(session.select_value("SELECT origin FROM notes WHERE id=1"), timeout=2)
                == "primary"
            )
            assert session.primary_session is orig_primary
            assert session.replica_session is orig_primary
            assert len(cast("Any", session._stack)._exit_callbacks) == 1

            with RoutingContext.replica(), pytest.raises(ReplicaUnavailableError):
                await asyncio.wait_for(session.select_value("SELECT origin FROM notes WHERE id=1"), timeout=2)
            assert session.primary_session is orig_primary
            assert session.replica_session is None
            assert orig_primary.connection is not _CLOSED_CONNECTION

            with RoutingContext.scope(
                RoutingContextPayload({DEFAULT_BIND_KEY: RoutingEntry("auto", causal_token="lsn-2")})
            ):
                assert (
                    await asyncio.wait_for(session.select_value("SELECT origin FROM notes WHERE id=1"), timeout=2)
                    == "primary"
                )
            assert session.replica_session is orig_primary
            assert len(cast("Any", session._stack)._exit_callbacks) == 1

            stream = session.select_stream("SELECT id FROM notes ORDER BY id", chunk_size=1)
            await stream.__aenter__()
            assert await anext(stream) == {"id": 1}
            with pytest.raises(RoutingContextError, match="stream"):
                await session.execute("INSERT INTO notes VALUES (99, 'blocked')")
            await stream.aclose()

            await session.execute("INSERT INTO notes VALUES (4, 'after_reuse')")
            await session.commit()
            assert await session.select_value("SELECT count(*) FROM notes") == 4
        assert orig_primary.connection is _CLOSED_CONNECTION
        expected_count = 1 if use_registry else 0
        assert events.count("start") == expected_count
        assert events.count("end") == expected_count
        assert events.count("connect") == 1
        assert events.count("destroy") == expected_count
    finally:
        await primary.close_pool()


@pytest.mark.parametrize("constraint_key", ["read_only_session", "enable_follower_reads"])
async def test_async_primary_fallback_does_not_reuse_when_read_constraints_are_configured(
    tmp_path: Path, constraint_key: str
) -> None:
    primary_db, _ = seed_routing_databases(tmp_path)
    primary = AiosqliteConfig(
        connection_config={"database": primary_db, "pool_size": 1, "connect_timeout": 0.1},
        replicas=[{"database": str(tmp_path / "missing" / "reader.db")}],
        driver_features={constraint_key: True},
    )
    try:
        async with primary.provide_routing_session() as session:
            with RoutingContext.primary():
                assert await session.select_value("SELECT origin FROM notes WHERE id=1") == "primary"
            with pytest.raises(Exception) as exc_info:
                await asyncio.wait_for(session.select_value("SELECT origin FROM notes WHERE id=1"), timeout=2)
            assert "Timeout" in type(exc_info.value).__name__ or "timeout" in str(exc_info.value).lower()
    finally:
        await primary.close_pool()


async def test_async_routing_lazy_preparer_on_idle_session(async_routing_config: AiosqliteConfig) -> None:
    async with AsyncRoutingSession(async_routing_config) as session:
        assert session._preparer is None
    assert session._preparer is None

    async with AsyncRoutingSession(async_routing_config) as session:
        assert session._preparer is None
        assert session.storage_capabilities() == async_routing_config.storage_capabilities()
        assert session._preparer is not None


@pytest.mark.parametrize(
    ("method_name", "expected"),
    [
        ("execute", [{"origin": "replica"}]),
        ("select", [{"origin": "replica"}]),
        ("select_one", {"origin": "replica"}),
        ("select_one_or_none", {"origin": "replica"}),
        ("select_value", "replica"),
        ("select_value_or_none", "replica"),
        ("fetch", [{"origin": "replica"}]),
        ("fetch_one", {"origin": "replica"}),
        ("fetch_one_or_none", {"origin": "replica"}),
        ("fetch_value", "replica"),
        ("fetch_value_or_none", "replica"),
    ],
)
async def test_async_routing_call1_cache_population_and_call2_raw_l1_passthrough(
    async_routing_config: AiosqliteConfig, monkeypatch: pytest.MonkeyPatch, method_name: str, expected: Any
) -> None:
    query = "SELECT origin FROM notes WHERE id = ?"
    holder = async_routing_config.driver_features["_statement_cache_holder"]
    assert isinstance(holder, StatementCacheHolder)
    assert holder.query_cache.get(query) is None

    async with AsyncRoutingSession(async_routing_config) as session:
        first_result = await getattr(session, method_name)(query, 1)
        assert (first_result.get_data() if isinstance(first_result, SQLResult) else first_result) == expected
        assert session.primary_session is None
        replica = session.replica_session
        assert replica is not None

        cached = holder.query_cache.get(query)
        assert cached is not None
        assert cached.operation_profile.is_read_only is True
        assert replica._stmt_cache.get(query) is not None

        prepare_calls: list[Any] = []
        if not is_compiled():
            original_prepare = CommonDriverAttributesMixin.prepare_statement

            def spy_prepare(driver_self: Any, statement: Any, *args: Any, **kwargs: Any) -> Any:
                prepare_calls.append(statement)
                return original_prepare(driver_self, statement, *args, **kwargs)

            monkeypatch.setattr(CommonDriverAttributesMixin, "prepare_statement", spy_prepare)
            if method_name != "execute":
                monkeypatch.setattr(
                    type(replica),
                    "build_cached_select_result",
                    lambda *_a, **_kw: pytest.fail("warm raw select hit must not allocate CachedSelectResult"),
                )

        second_result = await getattr(session, method_name)(query, 2)
        assert (second_result.get_data() if isinstance(second_result, SQLResult) else second_result) == expected
        assert prepare_calls == []

    async with AsyncRoutingSession(async_routing_config) as warm_session:
        assert warm_session._preparer is None
        third_result = await getattr(warm_session, method_name)(query, 3)
        assert (third_result.get_data() if isinstance(third_result, SQLResult) else third_result) == expected
        assert warm_session._preparer is None
        assert warm_session.primary_session is None
        prepare_calls.clear()
        fourth_result = await getattr(warm_session, method_name)(query, 1)
        assert (fourth_result.get_data() if isinstance(fourth_result, SQLResult) else fourth_result) == expected
        assert warm_session._preparer is None
        assert prepare_calls == []


async def test_async_routing_cached_write_enforcement_and_pinning(
    async_routing_config: AiosqliteConfig, monkeypatch: pytest.MonkeyPatch
) -> None:
    insert_sql = "INSERT INTO notes VALUES (?, ?)"
    holder = async_routing_config.driver_features["_statement_cache_holder"]
    assert isinstance(holder, StatementCacheHolder)

    async with AsyncRoutingSession(async_routing_config) as warmup:
        await warmup.execute(insert_sql, (4, "warm"))
        await warmup.commit()

    cached = holder.query_cache.get(insert_sql)
    assert cached is not None
    assert cached.operation_profile.is_read_only is False

    prepare_calls: list[Any] = []
    if not is_compiled():
        original_prepare = CommonDriverAttributesMixin.prepare_statement

        def spy_prepare(driver_self: Any, statement: Any, *args: Any, **kwargs: Any) -> Any:
            prepare_calls.append(statement)
            return original_prepare(driver_self, statement, *args, **kwargs)

        monkeypatch.setattr(CommonDriverAttributesMixin, "prepare_statement", spy_prepare)

    with RoutingContext.scope():
        async with AsyncRoutingSession(async_routing_config) as session:
            with RoutingContext.replica(), pytest.raises(RoutingContextError):
                await session.execute(insert_sql, (5, "blocked"))
            assert session.primary_session is None
            assert session.replica_session is None
            assert session._preparer is None

            await session.execute(insert_sql, (5, "cached_write"))
            await session.commit()
            assert session.pinned_to_primary is True
            assert cast("RoutingEntry", RoutingContext.get_entry("shop")).pinned_by_write is True
            assert session._preparer is None
            assert prepare_calls == []


async def test_async_routing_filter_override_and_closed_session_bypass_raw_cache(
    async_routing_config: AiosqliteConfig,
) -> None:
    list_sql = "SELECT id, origin FROM notes"
    override_sql = "SELECT origin FROM notes WHERE id = 2"
    custom_config = async_routing_config.statement_config.replace(enable_caching=False)
    holder = async_routing_config.driver_features["_statement_cache_holder"]
    assert isinstance(holder, StatementCacheHolder)

    async with AsyncRoutingSession(async_routing_config) as session:
        assert len(await session.select(list_sql)) == 3
        assert holder.query_cache.get(list_sql) is not None

        limited = await session.select(list_sql, LimitOffsetFilter(limit=1, offset=0))
        assert len(limited) == 1
        assert limited[0]["origin"] == "replica"

        override_value = await session.select_value(override_sql, statement_config=custom_config)
        assert override_value == "replica"
        assert holder.query_cache.get(override_sql) is None
        assert session._cached_raw_read_only(list_sql, (), custom_config, {}) is None

    with pytest.raises(SQLSpecError, match="Routing session is closed"):
        await session.select(list_sql)
