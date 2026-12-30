# pyright: reportPrivateImportUsage = false, reportPrivateUsage = false
"""Unit tests for the SQLSpec cache system.

This module tests the caching system. Tests cover:

1. CacheKey - Immutable cache keys
2. CacheStats - Cache statistics tracking and monitoring
3. LRUCache - Main LRU cache implementation with TTL support
4. NamespacedCache - Namespace-based cache with zero-copy views
5. Cache management functions - Global cache management and configuration
6. Thread safety - Concurrent access and operations
7. Performance characteristics - O(1) operations and memory efficiency

The cache system provides thread-safe caching with LRU eviction,
TTL-based expiration, and statistics tracking for monitoring
across the entire SQLSpec system.
"""

import gc
import logging
import threading
import weakref
from collections import OrderedDict
from collections.abc import Callable
from typing import Any, cast
from unittest.mock import MagicMock

import pytest

import sqlspec.core._pipeline as pipeline_module
import sqlspec.core.cache as cache_module
import sqlspec.core.hashing as hashing_module
import sqlspec.core.parameters._processor as processor_module
import sqlspec.core.parameters._transformers as transformers_module
from sqlspec.core import (
    CacheConfig,
    CacheKey,
    CacheStats,
    LRUCache,
    NamespacedCache,
    OperationProfile,
    ParameterProfile,
    ProcessedState,
    StatementConfig,
    clear_all_caches,
    get_cache,
    get_cache_config,
    get_cache_statistics,
    get_default_cache,
    log_cache_stats,
    reset_stats_only,
    update_cache_config,
)
from tests.conftest import requires_patchable_internals


def test_cache_hash_pipeline_exports_are_additive() -> None:
    """Public export alignment is additive for documented helper surfaces."""
    for name in (
        "CacheConfig",
        "clear_all_caches",
        "get_cache_statistics",
        "log_cache_stats",
        "reset_stats_only",
        "update_cache_config",
    ):
        assert name in cache_module.__all__
    assert "hash_filters" in hashing_module.__all__
    assert "configure_statement_pipeline_cache" in pipeline_module.__all__


def test_cache_key_creation_and_immutability() -> None:
    """Test CacheKey creation and immutable behavior."""
    key_data = ("test", "key", 123)
    cache_key = CacheKey(key_data)

    assert cache_key.key_data == key_data
    assert isinstance(cache_key.key_data, tuple)

    original_data = cache_key.key_data
    assert original_data == key_data
    assert cache_key.key_data is original_data


def test_cache_key_hashing_consistency() -> None:
    """Test that CacheKey hashing is consistent and cached."""
    key_data = ("test", "hash", 456)
    cache_key1 = CacheKey(key_data)
    cache_key2 = CacheKey(key_data)

    assert hash(cache_key1) == hash(cache_key2)

    assert hash(cache_key1) == hash(cache_key1)


def test_cache_key_equality_comparison() -> None:
    """Test CacheKey equality comparison with short-circuit evaluation."""
    key_data1 = ("test", "equality", 789)
    key_data2 = ("test", "equality", 789)
    key_data3 = ("different", "key", 789)

    cache_key1 = CacheKey(key_data1)
    cache_key2 = CacheKey(key_data2)
    cache_key3 = CacheKey(key_data3)

    assert cache_key1 == cache_key2
    assert cache_key1 is not cache_key2

    assert cache_key1 != cache_key3

    assert cache_key1 != "not_a_cache_key"
    assert cache_key1 != 123


def test_cache_key_string_representation() -> None:
    """Test CacheKey string representation."""
    key_data = ("test", "repr", 999)
    cache_key = CacheKey(key_data)

    repr_str = repr(cache_key)
    assert "CacheKey" in repr_str
    assert str(key_data) in repr_str


def test_cache_stats_initialization() -> None:
    """Test CacheStats initialization with zero values."""
    stats = CacheStats()

    assert stats.hits == 0
    assert stats.misses == 0
    assert stats.evictions == 0
    assert stats.total_operations == 0
    assert stats.memory_usage == 0


def test_cache_stats_hit_rate_calculation() -> None:
    """Test hit rate and miss rate calculations."""
    stats = CacheStats()

    assert stats.hit_rate == 0.0
    assert stats.miss_rate == 100.0

    stats.record_hit()
    stats.record_hit()
    stats.record_miss()

    assert stats.hits == 2
    assert stats.misses == 1
    assert stats.total_operations == 3
    assert stats.hit_rate == pytest.approx(66.67, rel=1e-2)
    assert stats.miss_rate == pytest.approx(33.33, rel=1e-2)


def test_cache_stats_operations_recording() -> None:
    """Test recording of cache operations."""
    stats = CacheStats()

    stats.record_hit()
    stats.record_hit()
    assert stats.hits == 2
    assert stats.total_operations == 2

    stats.record_miss()
    assert stats.misses == 1
    assert stats.total_operations == 3

    stats.record_eviction()
    assert stats.evictions == 1
    assert stats.total_operations == 3


def test_cache_stats_reset() -> None:
    """Test resetting cache statistics."""
    stats = CacheStats()

    stats.record_hit()
    stats.record_miss()
    stats.record_eviction()

    stats.reset()
    assert stats.hits == 0
    assert stats.misses == 0
    assert stats.evictions == 0
    assert stats.total_operations == 0
    assert stats.memory_usage == 0


def test_cache_stats_string_representation() -> None:
    """Test CacheStats string representation."""
    stats = CacheStats()
    stats.record_hit()
    stats.record_miss()

    repr_str = repr(stats)
    assert "CacheStats" in repr_str
    assert "hit_rate=" in repr_str
    assert "hits=1" in repr_str
    assert "misses=1" in repr_str


def test_lru_cache_initialization() -> None:
    """Test LRUCache initialization with default parameters."""
    cache = LRUCache()

    assert len(cache) == 0
    assert cache.is_empty() is True
    assert len(cache) == 0


def test_lru_cache_uses_non_reentrant_lock() -> None:
    """LRUCache, QueryCache, StatementCacheHolder, and module locks are non-reentrant _Lock instances."""
    cache = LRUCache()
    query_cache = cache_module.QueryCache()
    holder = cache_module.StatementCacheHolder(StatementConfig())
    expected_lock_type = type(cache_module._Lock())

    for lock in (
        cache._lock,
        query_cache._lock,
        holder._lock,
        holder._execute_many_cache._lock,
        cache_module._cache_lock,
        cache_module._holders_lock,
    ):
        assert isinstance(lock, expected_lock_type)
        assert lock.acquire(blocking=False) is True
        try:
            assert lock.acquire(blocking=False) is False
        finally:
            lock.release()


def test_cache_lock_works_with_threading_condition() -> None:
    """_Lock instances interoperate with threading.Condition wait/notify."""
    condition = threading.Condition(cast("Any", cache_module._Lock()))
    ready = False

    def notifier() -> None:
        nonlocal ready
        with condition:
            ready = True
            condition.notify()

    worker = threading.Thread(target=notifier)
    with condition:
        worker.start()
        assert condition.wait_for(lambda: ready, timeout=5.0) is True
    worker.join(timeout=5.0)
    assert not worker.is_alive()


@requires_patchable_internals
def test_cache_pure_python_fallback_without_librt() -> None:
    """Cache lock and clock fall back cleanly to stdlib when librt is absent."""
    import subprocess
    import sys

    script = (
        "import sys, threading\n"
        "sys.modules['librt'] = None\n"
        "sys.modules['librt.threading'] = None\n"
        "sys.modules['librt.time'] = None\n"
        "import sqlspec.core.cache as cache_mod\n"
        "c = cache_mod.LRUCache(max_size=4, ttl_seconds=60)\n"
        "k = cache_mod.CacheKey(('fb', 1))\n"
        "c.put(k, 'ok')\n"
        "assert c.get(k) == 'ok'\n"
        "assert cache_mod._Lock is threading.Lock\n"
        "cond = threading.Condition(cache_mod._Lock())\n"
        "with cond:\n"
        "    pass\n"
    )
    subprocess.run([sys.executable, "-c", script], check=True)


def test_lru_cache_basic_operations() -> None:
    """Test basic cache operations - get, put, delete."""
    cache = LRUCache(max_size=3)
    key1 = CacheKey(("test", 1))
    key2 = CacheKey(("test", 2))

    cache.put(key1, "value1")
    assert cache.get(key1) == "value1"
    assert len(cache) == 1
    assert not cache.is_empty()

    assert cache.get(key2) is None

    assert cache.delete(key1) is True
    assert cache.get(key1) is None
    assert cache.delete(key1) is False
    assert len(cache) == 0


def test_lru_cache_lru_eviction() -> None:
    """Test LRU eviction policy when cache exceeds max size."""
    cache = LRUCache(max_size=2)
    key1 = CacheKey(("test", 1))
    key2 = CacheKey(("test", 2))
    key3 = CacheKey(("test", 3))

    cache.put(key1, "value1")
    cache.put(key2, "value2")
    assert len(cache) == 2

    cache.put(key3, "value3")
    assert len(cache) == 2
    assert cache.get(key1) is None
    assert cache.get(key2) == "value2"
    assert cache.get(key3) == "value3"


def test_lru_cache_lru_ordering() -> None:
    """Test that LRU ordering is maintained correctly."""
    cache = LRUCache(max_size=3)
    key1 = CacheKey(("test", 1))
    key2 = CacheKey(("test", 2))
    key3 = CacheKey(("test", 3))
    key4 = CacheKey(("test", 4))

    cache.put(key1, "value1")
    cache.put(key2, "value2")
    cache.put(key3, "value3")

    cache.get(key1)

    cache.put(key4, "value4")

    assert cache.get(key1) == "value1"
    assert cache.get(key2) is None
    assert cache.get(key3) == "value3"
    assert cache.get(key4) == "value4"


def test_lru_cache_update_existing_key() -> None:
    """Test updating value for existing cache key."""
    cache = LRUCache()
    key = CacheKey(("test", "update"))

    cache.put(key, "original")
    assert cache.get(key) == "original"
    assert len(cache) == 1

    cache.put(key, "updated")
    assert cache.get(key) == "updated"
    assert len(cache) == 1


def _expire_entry(cache: LRUCache, key: CacheKey, seconds: float = 2.0) -> None:
    """Backdate a stored cache entry timestamp to force deterministic TTL expiration."""
    value, created_at = cache._cache[key]
    cache._cache[key] = (value, created_at - seconds)


def test_lru_cache_ttl_expiration() -> None:
    """Test TTL-based cache expiration."""
    cache = LRUCache(max_size=10, ttl_seconds=1)
    key = CacheKey(("test", "ttl"))

    cache.put(key, "expires_soon")
    assert cache.get(key) == "expires_soon"
    assert key in cache

    _expire_entry(cache, key)

    assert cache.get(key) is None
    assert key not in cache


def test_lru_cache_contains_operation() -> None:
    """Test __contains__ operation with TTL consideration."""
    cache = LRUCache(ttl_seconds=1)
    key = CacheKey(("test", "contains"))

    assert key not in cache

    cache.put(key, "test_value")
    assert key in cache

    _expire_entry(cache, key)
    assert key not in cache


def test_lru_cache_clear_operation() -> None:
    """Test clearing all cache entries."""
    cache = LRUCache()
    key1 = CacheKey(("test", 1))
    key2 = CacheKey(("test", 2))

    cache.put(key1, "value1")
    cache.put(key2, "value2")
    assert len(cache) == 2

    cache.clear()
    assert len(cache) == 0
    assert cache.is_empty()
    assert cache.get(key1) is None
    assert cache.get(key2) is None


def test_lru_cache_statistics_tracking() -> None:
    """Test cache statistics tracking during operations."""
    cache = LRUCache(max_size=2)
    key1 = CacheKey(("test", 1))
    key2 = CacheKey(("test", 2))
    key3 = CacheKey(("test", 3))

    stats = cache.get_stats()
    assert stats.hits == 0
    assert stats.misses == 0

    cache.get(key1)
    stats = cache.get_stats()
    assert stats.misses == 1
    assert stats.hits == 0

    cache.put(key1, "value1")
    cache.get(key1)
    stats = cache.get_stats()
    assert stats.hits == 1
    assert stats.misses == 1

    cache.put(key2, "value2")
    cache.put(key3, "value3")
    stats = cache.get_stats()
    assert stats.evictions == 1


def test_namespaced_cache_statement_operations() -> None:
    """Test NamespacedCache statement namespace operations."""
    cache = get_cache()

    cache_key = "SELECT * FROM users WHERE id = ?"
    compiled_sql = "SELECT * FROM users WHERE id = $1"
    parameters = ["param1"]
    cache_value = (compiled_sql, parameters)

    cache.put_statement(cache_key, cache_value)

    result = cache.get_statement(cache_key)
    assert result is not None
    assert result[0] == compiled_sql
    assert result[1] == parameters

    cache.delete_statement(cache_key)
    assert cache.get_statement(cache_key) is None


def test_namespaced_cache_expression_operations() -> None:
    """Test NamespacedCache expression namespace operations."""
    cache = get_cache()

    sql = "SELECT * FROM users WHERE id = 1"
    dialect = "postgresql"
    cache_key = f"{sql}::{dialect}"
    mock_expression = MagicMock()
    mock_expression.sql.return_value = sql

    cache.put_expression(cache_key, mock_expression)

    result = cache.get_expression(cache_key)
    assert result is mock_expression

    result_missing = cache.get_expression("missing_key")
    assert result_missing is None


def test_namespaced_cache_additional_namespaces() -> None:
    """Test NamespacedCache optimized, builder, and file namespaces."""
    cache = get_cache()

    cache_key = "shared-key"
    optimized_value = MagicMock()
    builder_value = MagicMock()
    file_value = MagicMock()

    cache.put_optimized(cache_key, optimized_value)
    cache.put_builder(cache_key, builder_value)
    cache.put_file(cache_key, file_value)

    assert cache.get_optimized(cache_key) is optimized_value
    assert cache.get_builder(cache_key) is builder_value
    assert cache.get_file(cache_key) is file_value

    cache.delete_optimized(cache_key)
    assert cache.get_optimized(cache_key) is None
    assert cache.get_builder(cache_key) is builder_value
    assert cache.get_file(cache_key) is file_value


def test_namespaced_cache_delete_external_api_smoke() -> None:
    """Deletion helpers are external API and delete each namespace key."""
    cache = NamespacedCache(CacheConfig())
    namespaces = ("statement", "expression", "optimized", "builder", "file")

    for namespace in namespaces:
        put = getattr(cache, f"put_{namespace}")
        get = getattr(cache, f"get_{namespace}")
        delete = getattr(cache, f"delete_{namespace}")

        put("stable-key", f"{namespace}-value", "sqlite")
        assert get("stable-key", "sqlite") == f"{namespace}-value"
        assert delete("stable-key", "sqlite") is True
        assert get("stable-key", "sqlite") is None
        assert delete("stable-key", "sqlite") is False


def test_filters_view_external_api_smoke() -> None:
    """FiltersView methods are external API and remain callable."""
    filters = [
        cache_module.Filter("status", "eq", "active"),
        cache_module.Filter("status", "neq", "deleted"),
        cache_module.Filter("name", "like", "a"),
    ]
    view = cache_module.FiltersView(filters)

    assert len(view) == 3
    assert list(view) == filters
    assert view.get_by_field("status") == filters[:2]
    assert view.has_field("name") is True
    assert view.has_field("missing") is False
    assert len(view.to_canonical()) == 3


def test_namespaced_cache_respects_config_flags() -> None:
    """Test that cache config flags disable namespaces."""
    original_config = get_cache_config()

    try:
        update_cache_config(
            CacheConfig(sql_cache_enabled=False, fragment_cache_enabled=False, optimized_cache_enabled=False)
        )
        cache = get_cache()

        cache.put_statement("stmt", "value")
        cache.put_builder("builder", "value")
        cache.put_expression("expr", "value")
        cache.put_file("file", "value")
        cache.put_optimized("opt", "value")

        assert cache.get_statement("stmt") is None
        assert cache.get_builder("builder") is None
        assert cache.get_expression("expr") is None
        assert cache.get_file("file") is None
        assert cache.get_optimized("opt") is None
    finally:
        update_cache_config(original_config)


def test_namespaced_cache_respects_compiled_flag() -> None:
    """Test that compiled_cache_enabled disables all namespaces."""
    original_config = get_cache_config()

    try:
        update_cache_config(CacheConfig(compiled_cache_enabled=False))
        cache = get_cache()

        cache.put_statement("stmt", "value")
        cache.put_expression("expr", "value")
        cache.put_builder("builder", "value")
        cache.put_file("file", "value")
        cache.put_optimized("opt", "value")

        assert cache.get_statement("stmt") is None
        assert cache.get_expression("expr") is None
        assert cache.get_builder("builder") is None
        assert cache.get_file("file") is None
        assert cache.get_optimized("opt") is None
    finally:
        update_cache_config(original_config)


def test_get_default_cache_singleton() -> None:
    """Test that get_default_cache returns the same instance."""
    cache1 = get_default_cache()
    cache2 = get_default_cache()

    assert cache1 is cache2
    assert isinstance(cache1, LRUCache)


def test_get_cache_singleton() -> None:
    """Test that get_cache returns the same instance."""
    cache1 = get_cache()
    cache2 = get_cache()

    assert cache1 is cache2
    assert isinstance(cache1, NamespacedCache)


def test_clear_all_caches_function() -> None:
    """Test clearing all global cache instances."""

    default_cache = get_default_cache()
    multi_cache = get_cache()

    test_key = CacheKey(("test",))
    default_cache.put(test_key, "test_value")
    multi_cache.put_statement("key1", "value1")

    assert len(default_cache) > 0
    assert multi_cache.get_statement("key1") == "value1"

    clear_all_caches()

    assert len(default_cache) == 0
    assert multi_cache.get_statement("key1") is None


def test_get_cache_statistics_function() -> None:
    """Test getting statistics from all cache instances."""

    get_default_cache()
    get_cache()

    stats_dict = get_cache_statistics()

    assert isinstance(stats_dict, dict)
    assert "default" in stats_dict
    assert "namespaced" in stats_dict

    for stats in stats_dict.values():
        assert isinstance(stats, CacheStats)


def test_cache_config_initialization() -> None:
    """Test CacheConfig initialization with defaults."""
    config = CacheConfig()

    assert config.compiled_cache_enabled is True
    assert config.sql_cache_enabled is True
    assert config.fragment_cache_enabled is True
    assert config.optimized_cache_enabled is True
    assert config.sql_cache_size == 1000
    assert config.fragment_cache_size == 5000
    assert config.optimized_cache_size == 2000


def test_cache_config_custom_values() -> None:
    """Test CacheConfig with custom values."""
    config = CacheConfig(sql_cache_enabled=False, fragment_cache_size=10000, optimized_cache_enabled=False)

    assert config.sql_cache_enabled is False
    assert config.fragment_cache_size == 10000
    assert config.optimized_cache_enabled is False

    assert config.compiled_cache_enabled is True
    assert config.sql_cache_size == 1000


def test_get_cache_config_singleton() -> None:
    """Test that get_cache_config returns the same instance."""
    config1 = get_cache_config()
    config2 = get_cache_config()

    assert config1 is config2
    assert isinstance(config1, CacheConfig)


def test_update_cache_config_function() -> None:
    """Test updating global cache configuration."""
    original_config = get_cache_config()

    try:
        new_config = CacheConfig(sql_cache_size=9999, fragment_cache_enabled=False)

        update_cache_config(new_config)

        current_config = get_cache_config()
        assert current_config is new_config
        assert current_config.sql_cache_size == 9999
        assert current_config.fragment_cache_enabled is False

    finally:
        update_cache_config(original_config)


def test_namespaced_cache_namespace_isolation() -> None:
    """Test that different namespaces in NamespacedCache are isolated."""
    cache = get_cache()

    cache.put_statement("key1", "value1")
    cache.put_expression("key1", "value2")
    cache.put_builder("key1", "value3")

    assert cache.get_statement("key1") == "value1"
    assert cache.get_expression("key1") == "value2"
    assert cache.get_builder("key1") == "value3"

    cache.delete_statement("key1")
    assert cache.get_statement("key1") is None
    assert cache.get_expression("key1") == "value2"
    assert cache.get_builder("key1") == "value3"


def test_get_cache_statistics_aggregation() -> None:
    """Test cache statistics aggregation."""
    reset_stats_only()

    stats = get_cache_statistics()
    assert isinstance(stats, dict)
    assert "default" in stats
    assert "namespaced" in stats


def test_reset_stats_only_function_preserves_entries() -> None:
    """Test resetting cache statistics without evicting entries."""
    default_cache = get_default_cache()
    multi_cache = get_cache()

    test_key = CacheKey(("test",))
    default_cache.put(test_key, "cached")
    multi_cache.put_statement("key", "cached")
    default_cache.get(test_key)
    multi_cache.get_statement("key")

    reset_stats_only()

    default_stats = default_cache.get_stats()
    multi_stats = multi_cache.get_stats()

    assert default_stats.hits == 0
    assert default_stats.misses == 0
    assert multi_stats.hits == 0
    assert multi_stats.misses == 0
    assert test_key in default_cache
    assert multi_cache.get_statement("key") == "cached"


def test_clear_all_caches_clears_entries() -> None:
    """Test clearing all cache entries."""
    default_cache = get_default_cache()
    multi_cache = get_cache()

    test_key = CacheKey(("clear-all",))
    default_cache.put(test_key, "cached")
    multi_cache.put_statement("clear-all-key", "cached")

    clear_all_caches()

    assert test_key not in default_cache
    assert multi_cache.get_statement("clear-all-key") is None


def test_log_cache_stats_function(caplog: pytest.LogCaptureFixture) -> None:
    """Test logging cache statistics."""
    reset_stats_only()
    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")

    log_cache_stats()

    records = [record for record in caplog.records if record.name == "sqlspec.cache" and record.msg == "cache.stats"]
    assert len(records) == 1
    extra_fields = getattr(records[0], "extra_fields", {})
    assert isinstance(extra_fields, dict)
    stats = extra_fields.get("stats")
    assert isinstance(stats, dict)
    assert "default" in stats
    assert "namespaced" in stats


def test_namespaced_cache_interface() -> None:
    """Test namespaced cache interface."""
    cache = get_cache()
    cache_key = "test_cache_key"
    cache_value = ("SELECT * FROM users WHERE id = $1", [1])

    cache.put_statement(cache_key, cache_value, "postgres")

    result = cache.get_statement(cache_key, "postgres")
    assert result == cache_value

    result_none = cache.get_statement("non_existent_key", "postgres")
    assert result_none is None


def test_lru_cache_thread_safety() -> None:
    """Test LRUCache thread safety with concurrent operations."""
    cache = LRUCache(max_size=100)
    results = []
    errors = []

    def worker(thread_id: int) -> None:
        try:
            for i in range(50):
                key = CacheKey((thread_id, i))
                cache.put(key, thread_id * 1000 + i)
                value = cache.get(key)
                results.append(value)
        except Exception as e:
            errors.append(e)

    threads = []
    for tid in range(5):
        thread = threading.Thread(target=worker, args=(tid,))
        threads.append(thread)
        thread.start()

    for thread in threads:
        thread.join()

    assert len(errors) == 0, f"Thread safety errors: {errors}"
    assert len(results) > 0


def test_cache_statistics_thread_safety() -> None:
    """Test cache statistics thread safety."""
    cache = LRUCache()
    errors = []

    def stats_worker() -> None:
        try:
            for i in range(100):
                key = CacheKey((f"thread_stats_{i}",))
                cache.get(key)
                cache.put(key, f"value_{i}")
                cache.get(key)
        except Exception as e:
            errors.append(e)

    threads = []
    for _ in range(3):
        thread = threading.Thread(target=stats_worker)
        threads.append(thread)
        thread.start()

    for thread in threads:
        thread.join()

    assert len(errors) == 0

    stats = cache.get_stats()
    assert stats.hits > 0
    assert stats.misses > 0
    assert stats.total_operations > 0


def test_cache_key_performance_with_large_data() -> None:
    """Test CacheKey performance with large key data."""
    large_key_data = tuple(range(1000))
    cache_key = CacheKey(large_key_data)

    assert cache_key.key_data == large_key_data
    assert isinstance(hash(cache_key), int)


def test_lru_cache_zero_max_size() -> None:
    """Test LRUCache with zero max size (no caching)."""
    cache = LRUCache(max_size=0)
    key = CacheKey(("test",))

    cache.put(key, "test_value")

    assert cache.get(key) is None
    assert len(cache) == 0


def test_lru_cache_very_short_ttl() -> None:
    """Test LRUCache with very short TTL."""
    cache = LRUCache(ttl_seconds=1)
    key = CacheKey(("test", "short_ttl"))

    cache.put(key, "expires_quickly")
    assert cache.get(key) == "expires_quickly"

    _expire_entry(cache, key)

    assert cache.get(key) is None


@pytest.mark.parametrize("cache_size,num_items", [(10, 15), (100, 50), (1, 10)])
def test_lru_cache_various_sizes(cache_size: int, num_items: int) -> None:
    """Test LRUCache with various size configurations."""
    cache = LRUCache(max_size=cache_size)

    for i in range(num_items):
        key = CacheKey((i,))
        cache.put(key, i)

    assert len(cache) <= cache_size

    if num_items > cache_size:
        assert len(cache) == cache_size

        early_key = CacheKey((0,))
        assert cache.get(early_key) is None


def test_cache_with_none_values() -> None:
    """Test cache behavior with None values."""
    cache = LRUCache()
    key = CacheKey(("none_test",))

    cache.put(key, None)

    result = cache.get(key)
    assert result is None
    assert key in cache

    missing_key = CacheKey(("not_in_cache",))
    missing_result = cache.get(missing_key)
    assert missing_result is None
    assert missing_key not in cache


def test_lru_cache_namespace_parameter() -> None:
    """Test LRUCache accepts namespace parameter."""
    cache = LRUCache(max_size=10, namespace="test_namespace")
    assert cache._namespace == "test_namespace"

    cache_no_namespace = LRUCache(max_size=10)
    assert cache_no_namespace._namespace is None


def test_lru_cache_logs_include_namespace(caplog: pytest.LogCaptureFixture) -> None:
    """Test that cache logs include namespace when provided."""
    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")

    cache = LRUCache(max_size=10, namespace="statement")
    key = CacheKey(("test", "namespace_log"))

    cache.get(key)

    miss_records = [r for r in caplog.records if r.getMessage() == "cache.miss"]
    assert len(miss_records) >= 1
    record = miss_records[-1]
    assert record.__dict__["extra_fields"]["cache_namespace"] == "statement"
    assert "cache_size" in record.__dict__["extra_fields"]


def test_lru_cache_logs_hit_with_namespace(caplog: pytest.LogCaptureFixture) -> None:
    """Test that cache hit logs include namespace."""
    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")

    cache = LRUCache(max_size=10, namespace="expression")
    key = CacheKey(("test", "hit_log"))

    cache.put(key, "test_value")
    cache.get(key)

    hit_records = [r for r in caplog.records if r.getMessage() == "cache.hit"]
    assert len(hit_records) >= 1
    record = hit_records[-1]
    assert record.__dict__["extra_fields"]["cache_namespace"] == "expression"


def test_lru_cache_logs_eviction_with_namespace(caplog: pytest.LogCaptureFixture) -> None:
    """Test that cache eviction logs include namespace."""
    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")

    cache = LRUCache(max_size=1, namespace="builder")
    key1 = CacheKey(("test", 1))
    key2 = CacheKey(("test", 2))

    cache.put(key1, "value1")
    cache.put(key2, "value2")

    evict_records = [r for r in caplog.records if r.getMessage() == "cache.evict"]
    assert len(evict_records) >= 1
    record = evict_records[-1]
    assert record.__dict__["extra_fields"]["cache_namespace"] == "builder"
    assert record.__dict__["extra_fields"]["reason"] == "max_size"


def test_lru_cache_logs_without_namespace(caplog: pytest.LogCaptureFixture) -> None:
    """Test that cache logs work when namespace is None."""
    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")

    cache = LRUCache(max_size=10)
    key = CacheKey(("test", "no_namespace"))

    cache.get(key)

    miss_records = [r for r in caplog.records if r.getMessage() == "cache.miss"]
    assert len(miss_records) >= 1
    record = miss_records[-1]
    assert record.__dict__["extra_fields"]["cache_namespace"] is None


def test_namespaced_cache_passes_namespace_to_lru_cache() -> None:
    """Test that NamespacedCache passes correct namespace to internal LRUCache instances."""
    config = CacheConfig()
    cache = NamespacedCache(config)

    expected_namespaces = ["statement", "builder", "expression", "file", "optimized"]
    for namespace in expected_namespaces:
        internal_cache = cache._caches[namespace]
        assert internal_cache._namespace == namespace, (
            f"Expected namespace '{namespace}' but got '{internal_cache._namespace}'"
        )


def test_statement_cache_holder_keeps_shared_parameter_validator_cache() -> None:
    """Building a holder leaves the statement config's shared parameter validator cache enabled."""
    statement_config = StatementConfig()
    validator = statement_config.parameter_validator
    validator.extract_parameters("SELECT :value")
    configured_size = validator.cache_stats()["max_size"]

    cache_module.StatementCacheHolder(statement_config, max_size=2)
    validator.extract_parameters("SELECT :value")

    stats = validator.cache_stats()
    assert configured_size > 0
    assert stats["max_size"] == configured_size
    assert stats["size"] == 1
    assert stats["hits"] == 1


def test_l1_statement_cache_holder_lifecycle_and_statistics_coordination() -> None:
    """L1 StatementCacheHolder and QueryCache coordinate with global cache lifecycle functions."""
    holder = cache_module.StatementCacheHolder(StatementConfig(), max_size=2)
    op_profile = OperationProfile(returns_rows=True, modifies_rows=False)
    param_profile = ParameterProfile()
    entry1 = cache_module.CachedQuery(
        compiled_sql="SELECT $1",
        parameter_profile=param_profile,
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=1,
        processed_state=ProcessedState(compiled_sql="SELECT $1", execution_parameters=[], operation_type="SELECT"),
    )
    entry2 = cache_module.CachedQuery(
        compiled_sql="SELECT $1, $2",
        parameter_profile=param_profile,
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=2,
        processed_state=ProcessedState(compiled_sql="SELECT $1, $2", execution_parameters=[], operation_type="SELECT"),
    )
    entry3 = cache_module.CachedQuery(
        compiled_sql="SELECT $1, $2, $3",
        parameter_profile=param_profile,
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=3,
        processed_state=ProcessedState(
            compiled_sql="SELECT $1, $2, $3", execution_parameters=[], operation_type="SELECT"
        ),
    )

    reset_stats_only()
    assert holder.query_cache.get("SELECT :a") is None
    holder.query_cache.set("SELECT :a", entry1)
    assert holder.query_cache.get("SELECT :a") is entry1
    holder.query_cache.set("SELECT :a, :b", entry2)
    holder.query_cache.set("SELECT :a, :b, :c", entry3)

    stats = get_cache_statistics()
    assert "query" in stats
    assert stats["query"].hits >= 1
    assert stats["query"].misses >= 1
    assert stats["query"].evictions >= 1

    reset_stats_only()
    stats_after_reset = get_cache_statistics()
    assert stats_after_reset["query"].hits == 0
    assert stats_after_reset["query"].misses == 0
    assert stats_after_reset["query"].evictions == 0
    assert holder.query_cache.get("SELECT :a, :b, :c") is entry3

    clear_all_caches()
    assert len(holder.query_cache) == 0


def test_cached_query_positional_passthrough_numeric_and_positional_colon() -> None:
    """Numeric ($1, $2) and positional colon (:1) styles set positional_passthrough when contiguous."""
    from sqlspec.core.parameters import ParameterInfo, ParameterStyle

    op_profile = OperationProfile(returns_rows=True, modifies_rows=False)
    numeric_profile = ParameterProfile([
        ParameterInfo(name="1", style=ParameterStyle.NUMERIC, position=0, ordinal=1, placeholder_text="$1"),
        ParameterInfo(name="2", style=ParameterStyle.NUMERIC, position=8, ordinal=2, placeholder_text="$2"),
    ])
    numeric_cached = cache_module.CachedQuery(
        compiled_sql="SELECT $1, $2",
        parameter_profile=numeric_profile,
        input_named_parameters=("1", "2"),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=2,
        processed_state=ProcessedState(compiled_sql="SELECT $1, $2", execution_parameters=[], operation_type="SELECT"),
    )
    assert numeric_cached.positional_passthrough is True

    colon_profile = ParameterProfile([
        ParameterInfo(name="1", style=ParameterStyle.POSITIONAL_COLON, position=7, ordinal=1, placeholder_text=":1")
    ])
    colon_cached = cache_module.CachedQuery(
        compiled_sql="SELECT :1",
        parameter_profile=colon_profile,
        input_named_parameters=("1",),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=1,
        processed_state=ProcessedState(compiled_sql="SELECT :1", execution_parameters=[], operation_type="SELECT"),
    )
    assert colon_cached.positional_passthrough is True

    gapped_cached = cache_module.CachedQuery(
        compiled_sql="SELECT $1, $3",
        parameter_profile=numeric_profile,
        input_named_parameters=("1", "3"),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=2,
        processed_state=ProcessedState(compiled_sql="SELECT $1, $3", execution_parameters=[], operation_type="SELECT"),
    )
    assert gapped_cached.positional_passthrough is False

    named_profile = ParameterProfile([
        ParameterInfo(name="id", style=ParameterStyle.NAMED_COLON, position=7, ordinal=1, placeholder_text=":id")
    ])
    named_cached = cache_module.CachedQuery(
        compiled_sql="SELECT :id",
        parameter_profile=named_profile,
        input_named_parameters=("id",),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=op_profile,
        param_count=1,
        processed_state=ProcessedState(compiled_sql="SELECT :id", execution_parameters=[], operation_type="SELECT"),
    )
    assert named_cached.positional_passthrough is False


def test_statement_pipeline_epoch_invalidates_frozen_config_cache_on_reset() -> None:
    """StatementPipelineRegistry.reset() advances the epoch so frozen StatementConfig drops stale pipeline."""
    from sqlspec.core._pipeline import StatementPipelineRegistry

    registry = StatementPipelineRegistry()
    cfg = StatementConfig()
    registry.compile(cfg, "SELECT 1", None)
    first_pipeline = cfg._cached_pipeline
    first_epoch = cfg._cached_pipeline_epoch
    assert first_pipeline is not None
    assert first_epoch > 0

    registry.compile(cfg, "SELECT 2", None)
    assert cfg._cached_pipeline is first_pipeline

    registry.reset()
    assert cfg._cached_pipeline is None
    assert cfg._cached_pipeline_epoch == 0

    registry.compile(cfg, "SELECT 1", None)
    assert cfg._cached_pipeline is not None
    assert cfg._cached_pipeline is not first_pipeline
    assert cfg._cached_pipeline_epoch > first_epoch


def test_cache_node_removed_and_lru_backed_by_ordered_dict() -> None:
    """CacheNode is removed and LRUCache uses OrderedDict entries."""
    assert not hasattr(cache_module, "CacheNode")
    assert not hasattr(cache_module, "CACHE_NODE_SLOTS")

    cache = LRUCache(max_size=4)
    assert isinstance(cache._cache, OrderedDict)


@pytest.mark.parametrize("promote_via", ["put", "put_raw"])
def test_lru_cache_put_promotes_recency_below_capacity(promote_via: str) -> None:
    """Updating an existing key via put/put_raw promotes recency even when len(cache) < max_size."""
    cache = LRUCache(max_size=3, ttl_seconds=None)
    use_raw = promote_via.endswith("_raw")
    k1: object = "k1" if use_raw else CacheKey(("k1",))
    k2: object = "k2" if use_raw else CacheKey(("k2",))
    k3: object = "k3" if use_raw else CacheKey(("k3",))
    k4: object = "k4" if use_raw else CacheKey(("k4",))

    if use_raw:
        cache.put_raw(k1, "v1")
        cache.put_raw(k2, "v2")
    else:
        assert isinstance(k1, CacheKey)
        assert isinstance(k2, CacheKey)
        cache.put(k1, "v1")
        cache.put(k2, "v2")

    assert len(cache) == 2

    if promote_via == "put":
        assert isinstance(k1, CacheKey)
        cache.put(k1, "v1_updated")
    else:
        cache.put_raw(k1, "v1_updated")

    if use_raw:
        cache.put_raw(k3, "v3")
        cache.put_raw(k4, "v4")
        assert cache.get_raw(k2) is None
        assert cache.get_raw(k1) == "v1_updated"
        assert cache.get_raw(k3) == "v3"
        assert cache.get_raw(k4) == "v4"
    else:
        assert isinstance(k1, CacheKey)
        assert isinstance(k2, CacheKey)
        assert isinstance(k3, CacheKey)
        assert isinstance(k4, CacheKey)
        cache.put(k3, "v3")
        cache.put(k4, "v4")
        assert cache.get(k2) is None
        assert cache.get(k1) == "v1_updated"
        assert cache.get(k3) == "v3"
        assert cache.get(k4) == "v4"


@pytest.mark.parametrize("use_raw", [False, True])
def test_lru_cache_get_skips_promotion_below_capacity_and_promotes_at_capacity(use_raw: bool) -> None:
    """get/get_raw skip recency promotion below capacity and promote once capacity is reached."""
    cache = LRUCache(max_size=3, ttl_seconds=None)
    k1: Any = "k1" if use_raw else CacheKey(("k1",))
    k2: Any = "k2" if use_raw else CacheKey(("k2",))
    k3: Any = "k3" if use_raw else CacheKey(("k3",))
    k4: Any = "k4" if use_raw else CacheKey(("k4",))

    if use_raw:
        cache.put_raw(k1, "v1")
        cache.put_raw(k2, "v2")
        assert cache.get_raw(k1) == "v1"
        cache.put_raw(k3, "v3")
        cache.put_raw(k4, "v4")
        assert cache.get_raw(k1) is None
        assert cache.get_raw(k2) == "v2"
        assert cache.get_raw(k3) == "v3"
        assert cache.get_raw(k4) == "v4"
    else:
        cache.put(k1, "v1")
        cache.put(k2, "v2")
        assert cache.get(k1) == "v1"
        cache.put(k3, "v3")
        cache.put(k4, "v4")
        assert cache.get(k1) is None
        assert cache.get(k2) == "v2"
        assert cache.get(k3) == "v3"
        assert cache.get(k4) == "v4"

    full_cache = LRUCache(max_size=3, ttl_seconds=None)
    if use_raw:
        full_cache.put_raw(k1, "v1")
        full_cache.put_raw(k2, "v2")
        full_cache.put_raw(k3, "v3")
        assert full_cache.get_raw(k1) == "v1"
        full_cache.put_raw(k4, "v4")
        assert full_cache.get_raw(k2) is None
        assert full_cache.get_raw(k1) == "v1"
        assert full_cache.get_raw(k3) == "v3"
        assert full_cache.get_raw(k4) == "v4"
    else:
        full_cache.put(k1, "v1")
        full_cache.put(k2, "v2")
        full_cache.put(k3, "v3")
        assert full_cache.get(k1) == "v1"
        full_cache.put(k4, "v4")
        assert full_cache.get(k2) is None
        assert full_cache.get(k1) == "v1"
        assert full_cache.get(k3) == "v3"
        assert full_cache.get(k4) == "v4"


@requires_patchable_internals
def test_lru_cache_get_raw_lock_free_below_capacity_and_gates_debug_logging(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """LRUCache.get_raw skips locking below capacity, locks at capacity, and gates DEBUG logging."""
    cache = LRUCache(max_size=3, ttl_seconds=None, namespace="statement")
    counting_lock = _CountingLock()
    object.__setattr__(cache, "_lock", counting_lock)

    log_calls = 0
    real_log = cache_module.log_with_context

    def spy_log(*args: Any, **kwargs: Any) -> None:
        nonlocal log_calls
        log_calls += 1
        real_log(*args, **kwargs)

    monkeypatch.setattr(cache_module, "log_with_context", spy_log)
    caplog.set_level(logging.INFO, logger="sqlspec.cache")

    cache.put_raw("k1", "v1")
    cache.put_raw("k2", "v2")
    counting_lock.acquires = 0

    assert cache.get_raw("missing") is None
    assert cache.get_raw("k1") == "v1"
    assert cache.get_raw("k2") == "v2"
    assert counting_lock.acquires == 0
    assert log_calls == 0

    cache.put_raw("k3", "v3")
    counting_lock.acquires = 0
    assert cache.get_raw("k1") == "v1"
    assert counting_lock.acquires == 1
    assert log_calls == 0

    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")
    assert cache.get_raw("k2") == "v2"
    assert log_calls == 1

    assert cache.get_raw("absent") is None
    assert cache.delete_raw("k3") is True
    counting_lock.acquires = 0
    assert cache.get_raw("k1") == "v1"
    assert counting_lock.acquires == 0

    cache.put_raw("k3", "v3")
    cache.clear()
    cache.put_raw("k1", "v1")
    counting_lock.acquires = 0
    assert cache.get_raw("k1") == "v1"
    assert counting_lock.acquires == 0


@requires_patchable_internals
def test_lru_cache_at_capacity_single_lookup_and_ttl_expiry_resets_flag(monkeypatch: pytest.MonkeyPatch) -> None:
    """LRUCache.get_raw performs one backing lookup at capacity and drops back below capacity on TTL expiry."""
    now = [100.0]
    monkeypatch.setattr(cache_module, "_now", lambda: now[0])
    cache = LRUCache(max_size=2, ttl_seconds=5, namespace="statement")

    class CountingOrderedDict(OrderedDict[Any, tuple[Any, float]]):
        def __init__(self) -> None:
            super().__init__()
            self.get_calls = 0

        def get(self, key: Any, default: Any = None) -> Any:
            self.get_calls += 1
            return super().get(key, default)

    backing = CountingOrderedDict()
    object.__setattr__(cache, "_cache", backing)
    cache.put_raw("k1", "v1")
    cache.put_raw("k2", "v2")
    assert cache._at_capacity is True

    backing.get_calls = 0
    assert cache.get_raw("k1") == "v1"
    assert backing.get_calls == 1

    now[0] = 110.0
    assert cache.get_raw("k2") is None
    assert cache._at_capacity is False
    assert cache.get_stats().evictions == 1


@requires_patchable_internals
def test_lru_cache_ttl_expiry_updates_stats_and_removes_key(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Expired entries return None, increment misses and evictions, and are removed from storage."""
    now = [100.0]
    monkeypatch.setattr(cache_module, "_now", lambda: now[0])
    caplog.set_level(logging.DEBUG, logger="sqlspec.cache")

    cache = LRUCache(max_size=4, ttl_seconds=5, namespace="statement")
    key = CacheKey(("expiring",))
    cache.put(key, "payload")

    assert key in cache
    assert cache.get(key) == "payload"
    stats = cache.get_stats()
    assert stats.hits == 1
    assert stats.misses == 0
    assert stats.evictions == 0

    now[0] = 106.0
    assert key not in cache
    assert cache.get(key) is None
    assert len(cache) == 0
    assert stats.hits == 1
    assert stats.misses == 1
    assert stats.evictions == 1
    assert stats.total_operations == 2

    assert cache.get(key) is None
    assert stats.misses == 2
    assert stats.evictions == 1

    evict_records = [r for r in caplog.records if r.getMessage() == "cache.evict"]
    assert len(evict_records) >= 1
    assert evict_records[-1].__dict__["extra_fields"]["reason"] == "expired"


def test_lru_cache_ttl_none_skips_clock_calls(monkeypatch: pytest.MonkeyPatch) -> None:
    """LRUCache with ttl_seconds=None performs put, get, and contains without invoking _now."""

    def fail_clock() -> float:
        msg = "_now must not be called when ttl_seconds is None"
        raise AssertionError(msg)

    monkeypatch.setattr(cache_module, "_now", fail_clock)

    cache = LRUCache(max_size=4, ttl_seconds=None)
    key = CacheKey(("no_ttl",))
    cache.put(key, "value")
    assert key in cache
    assert cache.get(key) == "value"
    assert cache.delete(key) is True


@pytest.mark.parametrize("namespace", ["statement", "builder", "expression", "file", "optimized"])
def test_namespaced_cache_dialect_isolation_and_direct_storage(namespace: str) -> None:
    """NamespacedCache isolates dialects without _enabled_flags or CacheKey wrapper allocation."""
    cache = NamespacedCache(CacheConfig())
    assert not hasattr(cache, "_enabled_flags")
    assert "_enabled_flags" not in getattr(NamespacedCache, "__slots__", ())

    put = getattr(cache, f"put_{namespace}")
    get = getattr(cache, f"get_{namespace}")
    delete = getattr(cache, f"delete_{namespace}")

    put("same_key", "default_val")
    put("same_key", "pg_val", dialect="postgres")
    put("same_key", "sqlite_val", dialect="sqlite")

    assert get("same_key") == "default_val"
    assert get("same_key", dialect="postgres") == "pg_val"
    assert get("same_key", dialect="sqlite") == "sqlite_val"

    raw_keys = set(cache._caches[namespace]._cache.keys())
    assert raw_keys == {"same_key", ("postgres", "same_key"), ("sqlite", "same_key")}

    assert delete("same_key", dialect="postgres") is True
    assert get("same_key", dialect="postgres") is None
    assert get("same_key") == "default_val"
    assert get("same_key", dialect="sqlite") == "sqlite_val"


@pytest.mark.parametrize("dialect", [None, "postgres", "sqlite"])
def test_namespaced_cache_builder_accepts_tuple_and_str_keys(dialect: str | None) -> None:
    """Builder cache supports hashable structural tuple keys alongside string keys."""
    cache = NamespacedCache(CacheConfig())
    tuple_key = ("select", ("users",), ("id", "name"), (("active", True),))
    str_key = "SELECT id, name FROM users"

    cache.put_builder(tuple_key, "tuple_payload", dialect=dialect)
    cache.put_builder(str_key, "str_payload", dialect=dialect)

    assert cache.get_builder(tuple_key, dialect=dialect) == "tuple_payload"
    assert cache.get_builder(str_key, dialect=dialect) == "str_payload"
    assert cache.get_builder(tuple_key, dialect="duckdb") is None

    assert cache.delete_builder(tuple_key, dialect=dialect) is True
    assert cache.get_builder(tuple_key, dialect=dialect) is None
    assert cache.get_builder(str_key, dialect=dialect) == "str_payload"
    assert cache.delete_builder(str_key, dialect=dialect) is True
    assert cache.get_builder(str_key, dialect=dialect) is None


@pytest.mark.parametrize(
    ("config", "disabled_attrs", "enabled_attrs"),
    [
        (
            CacheConfig(sql_cache_enabled=False),
            ("_statement_cache", "_builder_cache"),
            ("_expression_cache", "_file_cache", "_optimized_cache"),
        ),
        (
            CacheConfig(compiled_cache_enabled=False),
            ("_statement_cache", "_builder_cache", "_expression_cache", "_file_cache", "_optimized_cache"),
            (),
        ),
        (
            CacheConfig(fragment_cache_enabled=False, optimized_cache_enabled=False),
            ("_expression_cache", "_file_cache", "_optimized_cache"),
            ("_statement_cache", "_builder_cache"),
        ),
    ],
)
def test_namespaced_cache_disabled_flags_set_direct_fields_none(
    config: CacheConfig, disabled_attrs: tuple[str, ...], enabled_attrs: tuple[str, ...]
) -> None:
    """Disabled namespaces set their direct cache slots to None while keeping _caches operational."""
    cache = NamespacedCache(config)
    assert not hasattr(cache, "_enabled_flags")

    for attr in disabled_attrs:
        assert getattr(cache, attr) is None
    for attr in enabled_attrs:
        assert isinstance(getattr(cache, attr), LRUCache)

    cache.put_statement("s", "v")
    cache.put_builder(("b",), "v")
    cache.put_expression("e", "v")
    cache.put_file("f", "v")
    cache.put_optimized("o", "v")

    if "_statement_cache" in disabled_attrs:
        assert cache.get_statement("s") is None
        assert cache.delete_statement("s") is False
        assert cache.get_builder(("b",)) is None
        assert cache.delete_builder(("b",)) is False
    else:
        assert cache.get_statement("s") == "v"
        assert cache.get_builder(("b",)) == "v"

    assert isinstance(cache.get_stats(), CacheStats)
    cache.clear()


def test_get_cache_statistics_does_not_instantiate_singletons() -> None:
    """get_cache_statistics returns default, namespaced, and query keys without creating singletons."""
    orig_default, orig_namespaced = cache_module.get_cache_instances()
    cache_module.set_cache_instances(None, None)

    try:
        stats = get_cache_statistics()
        assert set(stats.keys()) == {"default", "namespaced", "query"}
        for stat in stats.values():
            assert isinstance(stat, CacheStats)
        assert stats["default"].total_operations == 0
        assert stats["namespaced"].total_operations == 0
        assert cache_module.get_cache_instances() == (None, None)
    finally:
        cache_module.set_cache_instances(orig_default, orig_namespaced)


def test_query_cache_mru_stats_and_clear_semantics() -> None:
    """QueryCache tracks MRU hits, misses, evictions, and clears _last_item."""
    qcache = cache_module.QueryCache(max_size=2)
    e1 = _make_cached_query("SELECT 1")
    e2 = _make_cached_query("SELECT 2")
    e3 = _make_cached_query("SELECT 3")

    assert qcache.get("SELECT 1") is None
    qcache.set("SELECT 1", e1)
    assert qcache._last_item == ("SELECT 1", e1)
    assert qcache.get("SELECT 1") is e1

    qcache.set("SELECT 2", e2)
    assert qcache._last_item == ("SELECT 2", e2)
    assert qcache.get("SELECT 1") is e1
    assert qcache._last_item == ("SELECT 1", e1)

    qcache.set("SELECT 3", e3)
    assert qcache.get("SELECT 2") is None

    stats = qcache.get_stats()
    assert stats.hits == 2
    assert stats.misses == 2
    assert stats.evictions == 1
    assert stats.total_operations == 4

    replacement = _make_cached_query("SELECT 4")
    qcache.set("SELECT 1", replacement)
    assert qcache.get("SELECT 1") is replacement
    assert qcache.get("SELECT 3") is e3
    assert qcache.get("SELECT 1") is replacement
    qcache.clear()
    assert qcache._last_item is None
    assert len(qcache) == 0
    assert qcache.get("SELECT 1") is None
    assert qcache.get("SELECT 3") is None


@requires_patchable_internals
def test_query_cache_replacement_during_lookup_cannot_restore_stale_entry() -> None:
    """Interleave a replacement between the backing lookup and MRU promotion."""
    cache = cache_module.QueryCache(max_size=2)
    original = _make_cached_query("SELECT 1")
    replacement = _make_cached_query("SELECT 2")

    class ReplacingCache(OrderedDict[str, cache_module.CachedQuery]):
        def get(self, key: str, default: Any = None) -> Any:
            entry = super().get(key, default)
            if entry is original:
                cache.set(key, replacement)
            return entry

    cache._cache = ReplacingCache()
    cache.set("query", original)
    cache.set("other", replacement)
    cache.get("query")
    assert cache._cache["query"] is replacement
    assert cache.get("query") is replacement


def test_query_cache_concurrent_get_set_clear_no_torn_reads_or_resurrection() -> None:
    """Concurrent get, set, and clear threads see zero torn reads and zero stale resurrection."""
    qcache = cache_module.QueryCache(max_size=8)
    entries = {f"SELECT {i}": _make_cached_query(f"SELECT {i}") for i in range(12)}
    sql_keys = tuple(entries.keys())
    errors: list[BaseException] = []
    stop_event = threading.Event()

    def writer(offset: int) -> None:
        try:
            for step in range(400):
                key = sql_keys[(step + offset) % len(sql_keys)]
                qcache.set(key, entries[key])
        except BaseException as exc:
            errors.append(exc)

    def reader(offset: int) -> None:
        try:
            idx = offset
            while not stop_event.is_set():
                key = sql_keys[idx % len(sql_keys)]
                result = qcache.get(key)
                if result is not None and result.compiled_sql != key:
                    msg = f"Torn read: expected {key!r}, got {result.compiled_sql!r}"
                    raise AssertionError(msg)
                idx += 1
        except BaseException as exc:
            errors.append(exc)

    def clearer() -> None:
        try:
            for _ in range(80):
                qcache.clear()
        except BaseException as exc:
            errors.append(exc)

    readers = [threading.Thread(target=reader, args=(i,)) for i in range(3)]
    writers = [threading.Thread(target=writer, args=(i,)) for i in range(2)]
    clear_thread = threading.Thread(target=clearer)

    for thread in readers:
        thread.start()
    for thread in writers:
        thread.start()
    clear_thread.start()

    for thread in writers:
        thread.join()
    clear_thread.join()
    stop_event.set()
    for thread in readers:
        thread.join()

    assert not errors

    for _ in range(40):
        qcache.set("SELECT 0", entries["SELECT 0"])
        qcache.set("SELECT 1", entries["SELECT 1"])
        barrier = threading.Barrier(4)
        race_errors: list[BaseException] = []

        def race_reader(target_sql: str) -> None:
            try:
                barrier.wait()
                for _ in range(100):
                    res = qcache.get(target_sql)
                    if res is not None and res.compiled_sql != target_sql:
                        msg = f"Torn read during clear race: {res.compiled_sql!r} != {target_sql!r}"
                        raise AssertionError(msg)
            except BaseException as exc:
                race_errors.append(exc)

        def race_clearer() -> None:
            try:
                barrier.wait()
                qcache.clear()
            except BaseException as exc:
                race_errors.append(exc)

        race_threads = [
            threading.Thread(target=race_reader, args=("SELECT 0",)),
            threading.Thread(target=race_reader, args=("SELECT 1",)),
            threading.Thread(target=race_reader, args=("SELECT 0",)),
            threading.Thread(target=race_clearer),
        ]
        for thread in race_threads:
            thread.start()
        for thread in race_threads:
            thread.join()

        assert not race_errors
        assert len(qcache) == 0
        assert qcache._last_item is None
        assert qcache.get("SELECT 0") is None
        assert qcache.get("SELECT 1") is None


def _make_cached_query(sql: str) -> cache_module.CachedQuery:
    return cache_module.CachedQuery(
        compiled_sql=sql,
        parameter_profile=ParameterProfile(),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts={},
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
        param_count=0,
        processed_state=ProcessedState(compiled_sql=sql, execution_parameters=[], operation_type="SELECT"),
    )


def test_statement_cache_holder_weak_registry_releases_on_gc() -> None:
    """Dead StatementCacheHolder instances are automatically released from _statement_cache_holders."""
    clear_all_caches()
    gc.collect()
    baseline = len(cache_module._statement_cache_holders)

    def _create_holder_weakref() -> "weakref.ref[object]":
        holder = cache_module.StatementCacheHolder(StatementConfig(), max_size=4)
        holder.query_cache.set("SELECT 1", _make_cached_query("SELECT 1"))
        assert len(cache_module._statement_cache_holders) == baseline + 1
        return weakref.ref(holder)

    holder_ref = _create_holder_weakref()
    gc.collect()

    assert holder_ref() is None
    assert len(cache_module._statement_cache_holders) == baseline


def test_statement_cache_holder_weak_registry_keeps_over_128_live_holders() -> None:
    """More than 128 live holders remain tracked and are all cleared by clear_all_caches."""
    clear_all_caches()
    gc.collect()
    baseline = len(cache_module._statement_cache_holders)
    statement_config = StatementConfig()
    cached_query = _make_cached_query("SELECT 1")

    def _build_holders() -> "list[cache_module.StatementCacheHolder]":
        holders = [cache_module.StatementCacheHolder(statement_config, max_size=2) for _ in range(160)]
        for item in holders:
            item.query_cache.set("SELECT 1", cached_query)
        return holders

    live_holders = _build_holders()
    assert len(cache_module._statement_cache_holders) == baseline + 160

    clear_all_caches()

    assert all(len(item.query_cache) == 0 for item in live_holders)
    live_holders.clear()
    gc.collect()
    assert len(cache_module._statement_cache_holders) == baseline


def test_statement_cache_holder_gc_during_global_cache_ops_safe() -> None:
    """Concurrent garbage collection during global cache operations does not deadlock."""
    clear_all_caches()
    gc.collect()
    baseline = len(cache_module._statement_cache_holders)
    statement_config = StatementConfig()
    cached_query = _make_cached_query("SELECT 1")
    start_barrier = threading.Barrier(2)
    stop_event = threading.Event()
    errors: list[BaseException] = []

    def _churn_holders() -> None:
        try:
            start_barrier.wait(timeout=5.0)
            for _ in range(16):
                batch = [cache_module.StatementCacheHolder(statement_config, max_size=2) for _ in range(8)]
                for holder in batch:
                    holder.query_cache.set("SELECT 1", cached_query)
                batch.clear()
                gc.collect(0)
        except BaseException as exc:
            errors.append(exc)
        finally:
            stop_event.set()

    worker = threading.Thread(target=_churn_holders)
    worker.start()
    start_barrier.wait(timeout=5.0)
    iteration = 0
    while not stop_event.is_set() or iteration < 12:
        mode = iteration % 3
        if mode == 0:
            clear_all_caches()
        elif mode == 1:
            reset_stats_only()
        else:
            stats = get_cache_statistics()
            assert "query" in stats
        iteration += 1
        if stop_event.is_set() and iteration >= 12:
            break

    worker.join(timeout=10.0)
    assert not worker.is_alive()
    assert errors == []
    gc.collect()
    assert len(cache_module._statement_cache_holders) == baseline


def test_clear_all_caches_clears_rebind_and_type_coercion_caches() -> None:
    """clear_all_caches also clears _REBIND_PROCESSORS, type coercion, and NULL-pruning caches."""
    cfg = StatementConfig()
    processor_module.get_rebind_processor(cfg.parameter_converter, cfg.parameter_validator)
    fallbacks = processor_module.type_coercion_fallbacks({dict: str})
    dispatcher = processor_module.type_coercion_dispatcher(fallbacks)
    if hasattr(processor_module, "_get_passthrough_types"):
        processor_module._get_passthrough_types({dict: str}, dispatcher)
    transformers_module.build_null_pruning_transform(dialect="postgres")

    assert len(processor_module._REBIND_PROCESSORS) >= 1
    if hasattr(processor_module, "_TYPE_COERCION_FALLBACKS_CACHE"):
        assert len(processor_module._TYPE_COERCION_FALLBACKS_CACHE) >= 1
    if hasattr(processor_module, "_TYPE_COERCION_PASSTHROUGH"):
        assert len(processor_module._TYPE_COERCION_PASSTHROUGH) >= 1
    assert len(processor_module._TYPE_COERCION_DISPATCHERS) >= 1
    assert len(processor_module._TYPE_COERCION_DISPATCHERS_BY_ID) >= 1
    assert len(transformers_module._NULL_PRUNING_TRANSFORMS) >= 1

    clear_all_caches()

    assert len(processor_module._REBIND_PROCESSORS) == 0
    if hasattr(processor_module, "_TYPE_COERCION_FALLBACKS_CACHE"):
        assert len(processor_module._TYPE_COERCION_FALLBACKS_CACHE) == 0
    if hasattr(processor_module, "_TYPE_COERCION_PASSTHROUGH"):
        assert len(processor_module._TYPE_COERCION_PASSTHROUGH) == 0
    assert len(processor_module._TYPE_COERCION_DISPATCHERS) == 0
    assert len(processor_module._TYPE_COERCION_DISPATCHERS_BY_ID) == 0
    assert len(transformers_module._NULL_PRUNING_TRANSFORMS) == 0


def test_clear_all_caches_clears_downstream_internal_caches_and_caps_default_configs() -> None:
    """clear_all_caches clears splitter, sqlcommenter, hashing, builder config, and driver passthrough caches."""
    import sqlspec.builder._base as builder_base
    import sqlspec.core.hashing as hashing_module
    import sqlspec.core.sqlcommenter as sqlcommenter_module
    import sqlspec.driver._common as driver_common

    sqlcommenter_module._quote_component("hello world/test")
    hashing_module._get_arg_key("cache_test_key")
    builder_base.QueryBuilder._get_default_statement_config("sqlite")
    driver_common.parameter_values_need_processing(("abc",), {int: str})

    assert len(sqlcommenter_module._QUOTE_CACHE) >= 1
    assert len(hashing_module._ARG_KEY_CACHE) >= 1
    assert len(builder_base._DEFAULT_STATEMENT_CONFIG_CACHE) >= 1
    assert len(driver_common._PASSTHROUGH_TYPES_CACHE) >= 1

    clear_all_caches()

    assert len(sqlcommenter_module._QUOTE_CACHE) == 0
    assert len(hashing_module._ARG_KEY_CACHE) == 0
    assert len(builder_base._DEFAULT_STATEMENT_CONFIG_CACHE) == 0
    assert len(driver_common._PASSTHROUGH_TYPES_CACHE) == 0

    _ = tuple(
        builder_base.QueryBuilder._get_default_statement_config(f"dialect_{idx}")
        for idx in range(builder_base._DEFAULT_STATEMENT_CONFIG_CACHE_LIMIT + 5)
    )
    assert len(builder_base._DEFAULT_STATEMENT_CONFIG_CACHE) <= builder_base._DEFAULT_STATEMENT_CONFIG_CACHE_LIMIT
    clear_all_caches()


@requires_patchable_internals
def test_query_cache_alternating_queries_lock_free_below_capacity_and_lru_at_capacity() -> None:
    """Alternating 2-query hits skip locking and _last_item mutation below capacity, then preserve LRU at capacity."""
    qcache = cache_module.QueryCache(max_size=4)
    counting_lock = _CountingLock()
    object.__setattr__(qcache, "_lock", counting_lock)

    e1 = _make_cached_query("SELECT 1")
    e2 = _make_cached_query("SELECT 2")
    e3 = _make_cached_query("SELECT 3")
    e4 = _make_cached_query("SELECT 4")
    e5 = _make_cached_query("SELECT 5")

    qcache.set("SELECT 1", e1)
    qcache.set("SELECT 2", e2)
    initial_last_item = qcache._last_item
    assert initial_last_item == ("SELECT 2", e2)
    counting_lock.acquires = 0

    for _ in range(50):
        assert qcache.get("SELECT 1") is e1
        assert qcache.get("SELECT 2") is e2

    assert counting_lock.acquires == 0
    assert qcache._last_item is initial_last_item
    assert qcache.get_stats().hits == 100

    qcache.set("SELECT 3", e3)
    qcache.set("SELECT 4", e4)
    assert len(qcache) == 4
    counting_lock.acquires = 0

    assert qcache.get("SELECT 1") is e1
    assert counting_lock.acquires == 1
    assert qcache._last_item == ("SELECT 1", e1)

    qcache.set("SELECT 5", e5)
    assert qcache.get("SELECT 2") is None
    assert qcache.get("SELECT 1") is e1
    assert qcache.get("SELECT 3") is e3
    assert qcache.get("SELECT 4") is e4
    assert qcache.get("SELECT 5") is e5


@requires_patchable_internals
def test_query_cache_below_capacity_clear_or_replace_during_lookup_never_leaves_stale_last_item() -> None:
    """Interleaved clear or replacement during a below-capacity lookup never overwrites _last_item with a stale entry."""
    qcache = cache_module.QueryCache(max_size=8)
    original = _make_cached_query("SELECT 1")
    replacement = _make_cached_query("SELECT 1 /* v2 */")
    other = _make_cached_query("SELECT 2")
    action = ["replace"]

    class InterleavingCache(OrderedDict[str, cache_module.CachedQuery]):
        def get(self, key: str, default: Any = None) -> Any:
            entry = super().get(key, default)
            if entry is original:
                if action[0] == "replace":
                    qcache.set(key, replacement)
                elif action[0] == "clear":
                    qcache.clear()
            return entry

    qcache._cache = InterleavingCache()
    qcache.set("SELECT 1", original)
    qcache.set("SELECT 2", other)
    qcache.get("SELECT 1")
    assert qcache._last_item == ("SELECT 1", replacement)
    assert qcache.get("SELECT 1") is replacement

    qcache.clear()
    action[0] = "clear"
    qcache.set("SELECT 1", original)
    qcache.set("SELECT 2", other)
    qcache.get("SELECT 1")
    assert qcache._last_item is None
    assert len(qcache) == 0
    assert qcache.get("SELECT 1") is None


@requires_patchable_internals
@pytest.mark.parametrize("interleave_action", ["none", "replace", "clear"])
def test_query_cache_below_capacity_promotes_on_second_consecutive_hit(interleave_action: str) -> None:
    """Two consecutive below-capacity hits promote into _last_item under the lock without storing stale entries."""
    qcache = cache_module.QueryCache(max_size=8)
    counting_lock = _CountingLock()
    object.__setattr__(qcache, "_lock", counting_lock)

    original = _make_cached_query("SELECT 1")
    replacement = _make_cached_query("SELECT 1 /* v2 */")
    other = _make_cached_query("SELECT 2")

    qcache.set("SELECT 1", original)
    qcache.set("SELECT 2", other)
    initial_last = qcache._last_item
    counting_lock.acquires = 0

    assert qcache.get("SELECT 1") is original
    assert counting_lock.acquires == 0
    assert qcache._last_item is initial_last

    if interleave_action == "replace":
        counting_lock.on_next_enter = lambda: qcache.set("SELECT 1", replacement)
    elif interleave_action == "clear":
        counting_lock.on_next_enter = qcache.clear

    assert qcache.get("SELECT 1") is original
    if interleave_action == "none":
        assert counting_lock.acquires == 1
        assert qcache._last_item == ("SELECT 1", original)
        counting_lock.acquires = 0
        assert qcache.get("SELECT 1") is original
        assert qcache.get("SELECT 1") is original
        assert counting_lock.acquires == 0
        qcache.get("SELECT 2")
        qcache.reset_stats()
        qcache.get("SELECT 2")
        assert counting_lock.acquires == 0
        assert qcache._last_item == ("SELECT 1", original)
    elif interleave_action == "replace":
        assert counting_lock.acquires == 2
        assert qcache._last_item == ("SELECT 1", replacement)
        assert qcache.get("SELECT 1") is replacement
    else:
        assert counting_lock.acquires == 2
        assert qcache._last_item is None
        assert len(qcache) == 0


def test_statement_cache_holder_execute_many_cache_slot_and_lifecycle() -> None:
    """StatementCacheHolder exposes a dedicated _execute_many_cache isolated from query_cache."""
    if hasattr(cache_module.StatementCacheHolder, "__slots__"):
        assert "_execute_many_cache" in cache_module.StatementCacheHolder.__slots__
    holder = cache_module.StatementCacheHolder(StatementConfig(), max_size=2)
    assert isinstance(holder._execute_many_cache, cache_module.QueryCache)

    sql = "INSERT INTO items (id) VALUES (:id)"
    single_entry = _make_cached_query("INSERT INTO items (id) VALUES (?)")
    many_entry = _make_cached_query("INSERT INTO items (id) VALUES (?)")

    reset_stats_only()
    assert holder.get_execute_many(sql) is None
    holder.query_cache.set(sql, single_entry)
    holder.set_execute_many(sql, many_entry)

    assert holder.query_cache.get(sql) is single_entry
    assert holder.get_execute_many(sql) is many_entry
    assert holder._execute_many_cache.get(sql) is many_entry
    assert holder.query_cache.get(f"\x00many:{sql}") is None

    stats = get_cache_statistics()["query"]
    assert stats.hits >= 3
    assert stats.misses >= 2

    reset_stats_only()
    assert holder._execute_many_cache.get_stats().total_operations == 0
    assert holder.get_execute_many(sql) is many_entry

    holder.clear()
    assert len(holder._execute_many_cache) == 0
    assert holder.get_execute_many(sql) is None


@requires_patchable_internals
def test_statement_cache_holder_lru_helpers_lock_only_at_capacity() -> None:
    """StatementCacheHolder unified LRU helpers skip locking below capacity and lock move_to_end at capacity."""
    from sqlspec.core.statement import SQL

    holder = cache_module.StatementCacheHolder(StatementConfig(), max_size=2)
    counting_lock = _CountingLock()
    object.__setattr__(holder, "_lock", counting_lock)

    s1, s2, s3 = SQL("SELECT 1"), SQL("SELECT 2"), SQL("SELECT 3")
    holder.set_statement("q1", s1)
    holder.set_row_count_hint("q1", 10)
    holder.set_bulk_insert_sql("q1", ("t1", "c1"))
    counting_lock.acquires = 0

    assert holder.get_statement("q1") is s1
    assert holder.get_row_count_hint("q1") == 10
    assert holder.get_bulk_insert_sql("q1") == ("t1", "c1")
    assert counting_lock.acquires == 0

    holder.set_statement("q2", s2)
    holder.set_row_count_hint("q2", 20)
    holder.set_bulk_insert_sql("q2", ("t2", "c2"))
    counting_lock.acquires = 0

    assert holder.get_statement("q1") is s1
    assert holder.get_row_count_hint("q1") == 10
    assert holder.get_bulk_insert_sql("q1") == ("t1", "c1")
    assert counting_lock.acquires == 3

    holder.set_statement("q3", s3)
    holder.set_row_count_hint("q3", 30)
    holder.set_bulk_insert_sql("q3", ("t3", "c3"))

    assert holder.get_statement("q2") is None
    assert holder.get_statement("q1") is s1
    assert holder.get_row_count_hint("q2") is None
    assert holder.get_row_count_hint("q1") == 10
    assert holder.get_bulk_insert_sql("q2") is None
    assert holder.get_bulk_insert_sql("q1") == ("t1", "c1")


def test_statement_cache_holder_multithreaded_at_capacity_no_corruption() -> None:
    """Multi-threaded get/set/clear at capacity never raises RuntimeError or corrupts OrderedDict state."""
    from sqlspec.core.statement import SQL

    holder = cache_module.StatementCacheHolder(StatementConfig(), max_size=4)
    keys = tuple(f"SELECT {i}" for i in range(12))
    stmts = {key: SQL(key) for key in keys}
    queries = {key: _make_cached_query(key) for key in keys}
    errors: list[BaseException] = []
    barrier = threading.Barrier(7)

    def worker(worker_id: int) -> None:
        try:
            barrier.wait()
            for step in range(400):
                key = keys[(step + worker_id) % len(keys)]
                holder.set_statement(key, stmts[key])
                stmt = holder.get_statement(key)
                if stmt is not None and stmt.raw_sql != key:
                    msg = f"Unexpected statement {stmt.raw_sql!r} for {key!r}"
                    raise AssertionError(msg)
                holder.set_row_count_hint(key, step)
                holder.get_row_count_hint(key)
                holder.set_bulk_insert_sql(key, (key, "col"))
                bulk = holder.get_bulk_insert_sql(key)
                if bulk is not None and bulk[0] != key:
                    msg = f"Unexpected bulk entry {bulk!r} for {key!r}"
                    raise AssertionError(msg)
                holder.set_execute_many(key, queries[key])
                many = holder.get_execute_many(key)
                if many is not None and many.compiled_sql != key:
                    msg = f"Unexpected execute_many entry {many.compiled_sql!r} for {key!r}"
                    raise AssertionError(msg)
        except BaseException as exc:
            errors.append(exc)

    def clearer() -> None:
        try:
            barrier.wait()
            for _ in range(40):
                holder.clear()
        except BaseException as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(6)]
    threads.append(threading.Thread(target=clearer))
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert errors == []
    for internal_cache in (holder._statement_cache, holder._row_count_hints, holder._bulk_insert_sql):
        assert len(internal_cache) <= 4
        forward = list(internal_cache.keys())
        backward = list(reversed(internal_cache.keys()))
        assert len(forward) == len(backward) == len(internal_cache)
        assert forward == list(reversed(backward))
    assert len(holder._execute_many_cache) <= 4


class _CountingLock:
    """Lock wrapper counting acquisitions with an optional one-shot pre-acquire hook."""

    def __init__(self) -> None:
        self._inner = threading.Lock()
        self.acquires = 0
        self.on_next_enter: Callable[[], None] | None = None

    def __enter__(self) -> bool:
        self.acquires += 1
        hook = self.on_next_enter
        if hook is not None:
            self.on_next_enter = None
            hook()
        return self._inner.__enter__()

    def __exit__(self, *args: Any) -> None:
        self._inner.__exit__(*args)


@pytest.mark.parametrize(
    ("parameter_casts", "expected"),
    [
        ({}, False),
        ({1: "INT"}, False),
        ({1: "TEXT", 2: "UUID"}, False),
        ({1: "JSON"}, True),
        ({1: "INT", 2: "JSONB"}, True),
        ({1: "TYPE.JSON"}, True),
        ({1: "TYPE.JSONB"}, True),
    ],
)
def test_cached_query_has_json_cast(parameter_casts: dict[int, str], expected: bool) -> None:
    sql = "SELECT $1"
    entry = cache_module.CachedQuery(
        compiled_sql=sql,
        parameter_profile=ParameterProfile(),
        input_named_parameters=(),
        applied_wrap_types=False,
        parameter_casts=parameter_casts,
        operation_type="SELECT",
        operation_profile=OperationProfile(returns_rows=True, modifies_rows=False),
        param_count=len(parameter_casts),
        processed_state=ProcessedState(compiled_sql=sql, execution_parameters=[], operation_type="SELECT"),
    )
    assert entry.has_json_cast is expected
