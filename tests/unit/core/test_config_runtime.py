"""Unit tests for sqlspec.core.config_runtime."""

import asyncio
import threading
import time
from typing import Any, ClassVar

import pytest
from sqlglot import parse_one

import sqlspec.dialects.postgres  # noqa: F401
from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
from sqlspec.core.config_runtime import (
    build_postgres_extension_probe_names,
    is_postgres_extension_active,
    resolve_postgres_extension_state,
)
from sqlspec.core.statement import StatementConfig, get_default_config


def test_build_postgres_extension_probe_names_pg_textsearch() -> None:
    features = {"enable_pgvector": True, "enable_paradedb": True, "enable_pg_textsearch": True}
    probes = build_postgres_extension_probe_names(features)
    assert probes == ["vector", "pg_search", "pg_textsearch"]


def test_resolve_postgres_extension_state_active_extensions() -> None:
    features: dict[str, Any] = {"enable_pgvector": True, "enable_pg_textsearch": True}
    config = StatementConfig(dialect="postgres")
    detected = {"vector", "pg_textsearch"}

    updated_config, pgvector_avail, paradedb_avail = resolve_postgres_extension_state(config, features, detected)

    assert pgvector_avail is True
    assert paradedb_avail is False
    assert updated_config.dialect == "pg_textsearch"
    assert "active_extensions" in features
    assert features["active_extensions"] == {"vector", "pg_textsearch"}
    assert is_postgres_extension_active(features, "pg_textsearch") is True
    assert is_postgres_extension_active(features, "vector") is True
    assert is_postgres_extension_active(features, "pg_search") is False


@pytest.mark.parametrize(
    ("detected", "expected_dialect"),
    [
        (set(), "postgres"),
        ({"vector"}, "pgvector"),
        ({"pg_search"}, "paradedb"),
        ({"pg_textsearch"}, "pg_textsearch"),
        ({"vector", "pg_search"}, "paradedb"),
        ({"vector", "pg_textsearch"}, "pg_textsearch"),
        ({"pg_search", "pg_textsearch"}, "paradedb"),
        ({"vector", "pg_search", "pg_textsearch"}, "paradedb"),
    ],
)
def test_enabled_extension_combinations_promoted_dialect_and_active_extensions(
    detected: set[str], expected_dialect: str
) -> None:
    """Verify dialect promotion hierarchy and active extension recording for all combinations."""
    features: dict[str, Any] = {"enable_pgvector": True, "enable_paradedb": True, "enable_pg_textsearch": True}
    config, pgv_avail, pdb_avail = resolve_postgres_extension_state(
        StatementConfig(dialect="postgres"), features, detected
    )
    assert config.dialect == expected_dialect
    assert features["active_extensions"] == detected
    assert pgv_avail is ("vector" in detected)
    assert pdb_avail is ("pg_search" in detected)
    assert is_postgres_extension_active(features, "pg_textsearch") is ("pg_textsearch" in detected)
    assert is_postgres_extension_active(features, "vector") is ("vector" in detected)
    assert is_postgres_extension_active(features, "pg_search") is ("pg_search" in detected)

    expressions = ["1"]
    if config.dialect == "paradedb":
        expressions.append("content @@@ 'query'")
        expressions.append("embedding <=> '[1,2,3]'")
    elif config.dialect == "pg_textsearch":
        expressions.append("content <@> 'query'")
        expressions.append("embedding <=> '[1,2,3]'")
    elif config.dialect == "pgvector":
        expressions.append("embedding <=> '[1,2,3]'")

    query = "SELECT " + ", ".join(expressions) + " FROM documents"
    rendered = parse_one(query, read=config.dialect).sql(dialect=config.dialect)
    for part in expressions[1:]:
        op = part.split()[1]
        assert op in rendered


def test_resolve_postgres_extension_state_preserves_explicit_dialect() -> None:
    """Verify an explicit non-postgres dialect is preserved even when other extensions are detected."""
    features: dict[str, Any] = {"enable_pgvector": True, "enable_paradedb": True, "enable_pg_textsearch": True}
    config = StatementConfig(dialect="pg_textsearch")
    detected = {"vector", "pg_search", "pg_textsearch"}

    updated_config, pgv_avail, pdb_avail = resolve_postgres_extension_state(config, features, detected)

    assert updated_config.dialect == "pg_textsearch"
    assert pgv_avail is True
    assert pdb_avail is True
    assert features["active_extensions"] == detected
    assert is_postgres_extension_active(features, "pg_textsearch") is True


def test_get_default_config_is_cached() -> None:
    """Verify repeated calls to ``get_default_config`` return the same cached instance."""
    config1 = get_default_config()
    config2 = get_default_config()

    assert config1 is config2


def test_default_config_immutability_check() -> None:
    """Verify mutations to the shared cached default config are visible across calls and restored afterward."""
    config1 = get_default_config()
    original_parsing = config1.enable_parsing

    try:
        config1.enable_parsing = not original_parsing
        config2 = get_default_config()
        assert config2.enable_parsing == config1.enable_parsing
    finally:
        config1.enable_parsing = original_parsing


def test_sync_config_create_pool_double_checks_under_lock_for_concurrent_threads() -> None:
    """Concurrent SyncDatabaseConfig.create_pool calls create primary and replica pools once under _pool_lock."""
    primary_creations = 0
    replica_creations = 0
    barrier = threading.Barrier(2)

    class _SyncReplica(SyncDatabaseConfig[Any, Any, Any]):
        driver_type: ClassVar[Any] = object
        _session_factory_class: ClassVar[Any] = object
        _session_context_class: ClassVar[Any] = object
        _connection_context_class: ClassVar[Any] = object

        def _create_pool(self) -> Any:
            nonlocal replica_creations
            time.sleep(0.02)
            replica_creations += 1
            return object()

        def _close_pool(self) -> None:
            self.connection_instance = None

    class _SyncPrimary(SyncDatabaseConfig[Any, Any, Any]):
        driver_type: ClassVar[Any] = object
        _session_factory_class: ClassVar[Any] = object
        _session_context_class: ClassVar[Any] = object
        _connection_context_class: ClassVar[Any] = object

        def _create_pool(self) -> Any:
            nonlocal primary_creations
            assert self._pool_lock.locked()
            time.sleep(0.02)
            primary_creations += 1
            return object()

        def _close_pool(self) -> None:
            self.connection_instance = None

    replica = _SyncReplica()
    primary = _SyncPrimary(replicas=[replica])
    results: list[Any] = []
    errors: list[BaseException] = []

    def _worker() -> None:
        try:
            barrier.wait(timeout=2.0)
            results.append(primary.create_pool())
        except BaseException as exc:
            errors.append(exc)

    t1 = threading.Thread(target=_worker)
    t2 = threading.Thread(target=_worker)
    t1.start()
    t2.start()
    t1.join(timeout=3.0)
    t2.join(timeout=3.0)

    assert errors == []
    assert len(results) == 2
    assert results[0] is results[1]
    assert primary_creations == 1
    assert replica_creations == 1
    assert primary._replica_pools_initialized is True


async def test_async_config_create_pool_double_checks_under_lock_for_concurrent_tasks() -> None:
    """Concurrent AsyncDatabaseConfig.create_pool calls create primary and replica pools once under _pool_lock."""
    primary_creations = 0
    replica_creations = 0

    class _AsyncReplica(AsyncDatabaseConfig[Any, Any, Any]):
        driver_type: ClassVar[Any] = object
        _session_factory_class: ClassVar[Any] = object
        _session_context_class: ClassVar[Any] = object
        _connection_context_class: ClassVar[Any] = object

        async def _create_pool(self) -> Any:
            nonlocal replica_creations
            await asyncio.sleep(0.02)
            replica_creations += 1
            return object()

        async def _close_pool(self) -> None:
            self.connection_instance = None

    class _AsyncPrimary(AsyncDatabaseConfig[Any, Any, Any]):
        driver_type: ClassVar[Any] = object
        _session_factory_class: ClassVar[Any] = object
        _session_context_class: ClassVar[Any] = object
        _connection_context_class: ClassVar[Any] = object

        async def _create_pool(self) -> Any:
            nonlocal primary_creations
            assert self._pool_lock.locked()
            await asyncio.sleep(0.02)
            primary_creations += 1
            return object()

        async def _close_pool(self) -> None:
            self.connection_instance = None

    replica = _AsyncReplica()
    primary = _AsyncPrimary(replicas=[replica])

    p1, p2 = await asyncio.gather(primary.create_pool(), primary.create_pool())

    assert p1 is p2
    assert primary_creations == 1
    assert replica_creations == 1
    assert primary._replica_pools_initialized is True
