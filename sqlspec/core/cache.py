"""Caching system for SQL statement processing.

This module provides a caching system with LRU eviction and TTL support for
SQL statement processing and SQLGlot expression caching.

Components:
    - CacheKey: Immutable cache key
    - LRUCache: LRU + TTL cache implementation
    - NamespacedCache: Namespace-aware cache wrapper for statement processing
"""

import logging
import sys
from collections import OrderedDict
from typing import TYPE_CHECKING, Any, Final, TypeVar, final
from weakref import WeakSet

from mypy_extensions import mypyc_attr

from sqlspec.core._pipeline import (
    configure_statement_pipeline_cache,
    get_statement_pipeline_metrics,
    reset_statement_pipeline_cache,
)
from sqlspec.core.parameters._processor import (
    ParameterProcessor,
    clear_rebind_processor_cache,
    clear_type_coercion_caches,
)
from sqlspec.core.parameters._transformers import clear_null_pruning_transform_cache
from sqlspec.core.parameters._types import ParameterStyle
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.type_guards import has_field_name, has_filter_attributes

if TYPE_CHECKING:
    from collections.abc import Iterator, Mapping

    import sqlglot.expressions as exp

    from sqlspec.core.compiler import OperationProfile, OperationType
    from sqlspec.core.parameters._types import ParameterProfile
    from sqlspec.core.statement import SQL, ProcessedState, StatementConfig

try:
    from librt.threading import Lock as _Lock
    from librt.time import time as _now
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]
    from time import time as _now


__all__ = (
    "STMT_CACHE_MAX_SIZE",
    "CacheConfig",
    "CacheKey",
    "CacheStats",
    "CachedQuery",
    "CachedStatement",
    "FiltersView",
    "LRUCache",
    "NamespacedCache",
    "QueryCache",
    "StatementCacheHolder",
    "clear_all_caches",
    "create_cache_key",
    "get_cache",
    "get_cache_config",
    "get_cache_instances",
    "get_cache_statistics",
    "get_default_cache",
    "get_pipeline_metrics",
    "log_cache_stats",
    "reset_pipeline_registry",
    "reset_stats_only",
    "resolve_statement_cache_size",
    "set_cache_instances",
    "update_cache_config",
)

logger = get_logger("sqlspec.cache")

DEFAULT_MAX_SIZE: Final = 10000
DEFAULT_TTL_SECONDS: Final = 3600
STMT_CACHE_MAX_SIZE: Final[int] = 1024
_CACHED_NAMED_STYLES: Final[frozenset[str]] = frozenset((
    ParameterStyle.NAMED_COLON.value,
    ParameterStyle.NAMED_AT.value,
    ParameterStyle.NAMED_DOLLAR.value,
    ParameterStyle.NAMED_PYFORMAT.value,
))
_POSITIONAL_NUMBERED_STYLES: Final[frozenset[str]] = frozenset((
    ParameterStyle.NUMERIC.value,
    ParameterStyle.POSITIONAL_COLON.value,
))
_DEFAULT_PASSTHROUGH_TYPES: Final[tuple[type, ...]] = (str, int, float, bool, bytes, type(None))
_JSON_CAST_NAMES: Final[frozenset[str]] = frozenset(("JSON", "JSONB", "TYPE.JSON", "TYPE.JSONB"))
_GIL_ENABLED_PROBE: Final[Any] = getattr(sys, "_is_gil_enabled", None)
_IS_FREE_THREADED: Final[bool] = callable(_GIL_ENABLED_PROBE) and not bool(_GIL_ENABLED_PROBE())
_V = TypeVar("_V")


LRU_CACHE_SLOTS: Final = ("_at_capacity", "_cache", "_lock", "_max_size", "_ttl", "_stats", "_namespace")
CACHE_STATS_SLOTS: Final = ("hits", "misses", "evictions", "total_operations", "memory_usage")


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class CacheKey:
    """Immutable cache key.

    Args:
        key_data: Tuple of hashable values that uniquely identify the cached item
    """

    __slots__ = ("_hash", "_key_data")

    def __init__(self, key_data: "tuple[Any, ...]") -> None:
        """Initialize cache key.

        Args:
            key_data: Tuple of hashable values for the cache key
        """
        self._key_data: Final[tuple[Any, ...]] = key_data
        self._hash: Final[int] = hash(key_data)

    def __hash__(self) -> int:
        """Return cached hash value."""
        return self._hash

    def __eq__(self, other: object) -> bool:
        """Equality comparison."""
        if type(other) is not CacheKey:
            return False
        other_key = other
        if self._hash != other_key._hash:
            return False
        return self._key_data == other_key._key_data

    def __repr__(self) -> str:
        """String representation of the cache key."""
        return f"CacheKey({self._key_data!r})"

    def __reduce__(self) -> "tuple[type[CacheKey], tuple[tuple[Any, ...]]]":
        """Reconstruct via the public constructor for pickle and copy compatibility on compiled builds."""
        return (CacheKey, (self._key_data,))

    @property
    def key_data(self) -> "tuple[Any, ...]":
        """Get the key data tuple."""
        return self._key_data


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class CacheStats:
    """Cache statistics tracking.

    Tracks cache metrics including hit rates, evictions, and memory usage.
    """

    __slots__ = CACHE_STATS_SLOTS

    def __init__(self) -> None:
        """Initialize cache statistics."""
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.total_operations = 0
        self.memory_usage = 0

    def __repr__(self) -> str:
        """String representation of cache statistics."""
        return (
            f"CacheStats(hit_rate={self.hit_rate:.1f}%, "
            f"hits={self.hits}, misses={self.misses}, "
            f"evictions={self.evictions}, ops={self.total_operations})"
        )

    @property
    def hit_rate(self) -> float:
        """Calculate cache hit rate as percentage."""
        total = self.hits + self.misses
        return (self.hits / total * 100) if total > 0 else 0.0

    @property
    def miss_rate(self) -> float:
        """Calculate cache miss rate as percentage."""
        return 100.0 - self.hit_rate

    def record_hit(self) -> None:
        """Record a cache hit."""
        self.hits += 1
        self.total_operations += 1

    def record_miss(self) -> None:
        """Record a cache miss."""
        self.misses += 1
        self.total_operations += 1

    def record_eviction(self) -> None:
        """Record a cache eviction."""
        self.evictions += 1

    def reset(self) -> None:
        """Reset all statistics."""
        self.hits = 0
        self.misses = 0
        self.evictions = 0
        self.total_operations = 0
        self.memory_usage = 0


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class LRUCache:
    """Cache with LRU eviction and TTL support.

    Args:
        max_size: Maximum number of items to cache (LRU eviction when exceeded)
        ttl_seconds: Time-to-live in seconds (None for no expiration)
    """

    __slots__ = LRU_CACHE_SLOTS

    def __init__(
        self,
        max_size: int = DEFAULT_MAX_SIZE,
        ttl_seconds: int | None = DEFAULT_TTL_SECONDS,
        namespace: str | None = None,
    ) -> None:
        """Initialize LRU cache.

        Args:
            max_size: Maximum number of cache entries
            ttl_seconds: Time-to-live in seconds (None for no expiration)
            namespace: Optional namespace identifier for logging context
        """
        self._cache: Final[OrderedDict[Any, tuple[Any, float]]] = OrderedDict()
        self._lock: Final = _Lock()
        self._max_size: Final[int] = max_size
        self._ttl: Final[int | None] = ttl_seconds
        self._stats: Final[CacheStats] = CacheStats()
        self._namespace: Final[str | None] = namespace
        self._at_capacity: bool = False

    def __len__(self) -> int:
        """Get current cache size."""
        return len(self._cache)

    def __contains__(self, key: CacheKey) -> bool:
        """Check if key exists in cache."""
        with self._lock:
            entry = self._cache.get(key)
            if entry is None:
                return False

            ttl = self._ttl
            return not (ttl is not None and (_now() - entry[1]) > ttl)

    def get(self, key: CacheKey) -> Any | None:
        """Get value from cache.

        Args:
            key: Cache key to lookup

        Returns:
            Cached value or None if not found or expired
        """
        return self.get_raw(key)

    def get_raw(self, key: Any) -> Any | None:
        """Get value from cache using a raw hashable key.

        Skips locking and LRU recency promotion on misses and non-expired hits
        while below capacity. At capacity or on TTL expiration, synchronizes
        under ``_lock`` before mutating the backing ``OrderedDict``.

        Args:
            key: Hashable cache key to lookup

        Returns:
            Cached value or None if not found or expired
        """
        stats = self._stats
        cache = self._cache
        ttl = self._ttl
        expired_entry: tuple[Any, float] | None = None

        if not _IS_FREE_THREADED and not self._at_capacity:
            entry = cache.get(key)
            if entry is None:
                stats.misses += 1
                stats.total_operations += 1
                if logger.isEnabledFor(logging.DEBUG):
                    log_with_context(
                        logger, logging.DEBUG, "cache.miss", cache_namespace=self._namespace, cache_size=len(cache)
                    )
                return None

            if ttl is None or (_now() - entry[1]) <= ttl:
                stats.hits += 1
                stats.total_operations += 1
                if logger.isEnabledFor(logging.DEBUG):
                    log_with_context(
                        logger, logging.DEBUG, "cache.hit", cache_namespace=self._namespace, cache_size=len(cache)
                    )
                return entry[0]

            expired_entry = entry

        log_event = "cache.hit"
        log_reason: str | None = None
        log_cache_size = 0
        result: Any | None = None
        debug_enabled = logger.isEnabledFor(logging.DEBUG)

        with self._lock:
            current = cache.get(key)
            if current is None:
                stats.misses += 1
                stats.total_operations += 1
                log_event = "cache.miss"
                if debug_enabled:
                    log_cache_size = len(cache)
            elif (expired_entry is not None and current[0] is expired_entry[0] and current[1] == expired_entry[1]) or (
                ttl is not None and (_now() - current[1]) > ttl
            ):
                del cache[key]
                log_cache_size = len(cache)
                self._at_capacity = log_cache_size >= self._max_size
                stats.misses += 1
                stats.total_operations += 1
                stats.evictions += 1
                log_event = "cache.evict"
                log_reason = "expired"
            else:
                if self._at_capacity:
                    cache.move_to_end(key)
                stats.hits += 1
                stats.total_operations += 1
                result = current[0]
                if debug_enabled:
                    log_cache_size = len(cache)

        if debug_enabled:
            if log_reason is not None:
                log_with_context(
                    logger,
                    logging.DEBUG,
                    log_event,
                    cache_namespace=self._namespace,
                    cache_size=log_cache_size,
                    reason=log_reason,
                )
            else:
                log_with_context(
                    logger, logging.DEBUG, log_event, cache_namespace=self._namespace, cache_size=log_cache_size
                )
        return result

    def put(self, key: CacheKey, value: Any) -> None:
        """Put value in cache.

        Args:
            key: Cache key
            value: Value to cache
        """
        self.put_raw(key, value)

    def put_raw(self, key: Any, value: Any) -> None:
        """Put value in cache using a raw hashable key.

        Args:
            key: Hashable cache key
            value: Value to cache
        """
        max_size = self._max_size
        if max_size <= 0:
            return

        evicted = False
        log_cache_size = 0
        now = _now() if self._ttl is not None else 0.0
        cache = self._cache

        with self._lock:
            if key in cache:
                cache[key] = (value, now)
                cache.move_to_end(key)
                return

            cache[key] = (value, now)
            cache_len = len(cache)
            if cache_len > max_size:
                cache.popitem(last=False)
                self._stats.record_eviction()
                evicted = True
                cache_len = len(cache)
                log_cache_size = cache_len
            self._at_capacity = cache_len >= max_size

        if evicted and logger.isEnabledFor(logging.DEBUG):
            log_with_context(
                logger,
                logging.DEBUG,
                "cache.evict",
                cache_namespace=self._namespace,
                cache_size=log_cache_size,
                reason="max_size",
            )

    def delete(self, key: CacheKey) -> bool:
        """Delete entry from cache.

        Args:
            key: Cache key to delete

        Returns:
            True if key was found and deleted, False otherwise
        """
        return self.delete_raw(key)

    def delete_raw(self, key: Any) -> bool:
        """Delete entry from cache using a raw hashable key.

        Args:
            key: Hashable cache key to delete

        Returns:
            True if key was found and deleted, False otherwise
        """
        with self._lock:
            removed = self._cache.pop(key, None) is not None
            if removed:
                self._at_capacity = len(self._cache) >= self._max_size
            return removed

    def clear(self) -> None:
        """Clear all cache entries."""
        with self._lock:
            self._cache.clear()
            self._at_capacity = False
            self._stats.reset()

    def is_empty(self) -> bool:
        """Check if cache is empty."""
        return not self._cache

    def get_stats(self) -> CacheStats:
        """Get cache statistics."""
        return self._stats


_default_cache: LRUCache | None = None
_cache_lock = _Lock()
_cache_config_lock = _Lock()
_statement_cache_holders: "WeakSet[StatementCacheHolder]" = WeakSet()
_holders_lock = _Lock()


def get_default_cache() -> LRUCache:
    """Get the default LRU cache instance.

    Returns:
        Singleton default cache instance
    """
    global _default_cache
    cache = _default_cache
    if cache is None:
        with _cache_lock:
            cache = _default_cache
            if cache is None:
                config = get_cache_config()
                cache = LRUCache(config.sql_cache_size)
                _default_cache = cache
    return cache


def get_cache_instances() -> "tuple[LRUCache | None, NamespacedCache | None]":
    """Return the current cache instances.

    Returns:
        Tuple of (default_cache, namespaced_cache).
    """
    return _default_cache, _namespaced_cache


def set_cache_instances(default_cache: "LRUCache | None", namespaced_cache: "NamespacedCache | None") -> None:
    """Replace cache instances for tests and diagnostics.

    Args:
        default_cache: Default cache instance or None.
        namespaced_cache: Namespaced cache instance or None.
    """
    global _default_cache, _namespaced_cache
    with _cache_lock:
        _default_cache = default_cache
        _namespaced_cache = namespaced_cache


def clear_all_caches() -> None:
    """Clear all L1 driver statement caches and L2 global caches."""
    default_cache = _default_cache
    if default_cache is not None:
        default_cache.clear()
    namespaced_cache = _namespaced_cache
    if namespaced_cache is not None:
        namespaced_cache.clear()
    reset_statement_pipeline_cache()
    clear_rebind_processor_cache()
    clear_type_coercion_caches()
    clear_null_pruning_transform_cache()
    splitter_mod = sys.modules.get("sqlspec.core.splitter")
    if splitter_mod is not None:
        splitter_mod.clear_splitter_caches()
    sqlcommenter_mod = sys.modules.get("sqlspec.core.sqlcommenter")
    if sqlcommenter_mod is not None:
        sqlcommenter_mod.clear_sqlcommenter_cache()
    hashing_mod = sys.modules.get("sqlspec.core.hashing")
    if hashing_mod is not None:
        hashing_mod.clear_hashing_caches()
    builder_base_mod = sys.modules.get("sqlspec.builder._base")
    if builder_base_mod is not None:
        builder_base_mod.clear_default_statement_config_cache()
    driver_common_mod = sys.modules.get("sqlspec.driver._common")
    if driver_common_mod is not None:
        driver_common_mod.clear_passthrough_types_cache()
    serializers_schema_mod = sys.modules.get("sqlspec.utils.serializers._schema")
    if serializers_schema_mod is not None:
        serializers_schema_mod.reset_serializer_cache()
    with _holders_lock:
        holders = list(_statement_cache_holders)
    for holder in holders:
        holder.clear()


def reset_stats_only() -> None:
    """Reset cache statistics without evicting cached entries."""
    default_cache = _default_cache
    if default_cache is not None:
        default_cache.get_stats().reset()
    namespaced_cache = _namespaced_cache
    if namespaced_cache is not None:
        for cache in namespaced_cache._caches.values():
            cache.get_stats().reset()
    with _holders_lock:
        holders = list(_statement_cache_holders)
    for holder in holders:
        holder.query_cache.reset_stats()
        holder._execute_many_cache.reset_stats()


def get_cache_statistics() -> "dict[str, CacheStats]":
    """Get statistics from all cache instances.

    Returns:
        Dictionary mapping cache type to statistics
    """
    default_cache = _default_cache
    namespaced_cache = _namespaced_cache
    stats: dict[str, CacheStats] = {
        "default": default_cache.get_stats() if default_cache is not None else CacheStats(),
        "namespaced": namespaced_cache.get_stats() if namespaced_cache is not None else CacheStats(),
    }
    query_stats = CacheStats()
    with _holders_lock:
        holders = list(_statement_cache_holders)
    for holder in holders:
        for query_cache in (holder.query_cache, holder._execute_many_cache):
            holder_stats = query_cache.get_stats()
            query_stats.hits += holder_stats.hits
            query_stats.misses += holder_stats.misses
            query_stats.evictions += holder_stats.evictions
            query_stats.total_operations += holder_stats.total_operations
            query_stats.memory_usage += holder_stats.memory_usage
    stats["query"] = query_stats
    return stats


_global_cache_config: "CacheConfig | None" = None


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class CacheConfig:
    """Global cache configuration for SQLSpec."""

    __slots__ = (
        "compiled_cache_enabled",
        "fragment_cache_enabled",
        "fragment_cache_size",
        "optimized_cache_enabled",
        "optimized_cache_size",
        "sql_cache_enabled",
        "sql_cache_size",
    )

    def __init__(
        self,
        *,
        compiled_cache_enabled: bool = True,
        sql_cache_enabled: bool = True,
        fragment_cache_enabled: bool = True,
        optimized_cache_enabled: bool = True,
        sql_cache_size: int = 1000,
        fragment_cache_size: int = 5000,
        optimized_cache_size: int = 2000,
    ) -> None:
        """Initialize cache configuration.

        Args:
            compiled_cache_enabled: Master switch for namespaced caches and compiled SQL caching.
            sql_cache_enabled: Enable statement and builder caching.
            fragment_cache_enabled: Enable expression, parameter, and file caching.
            optimized_cache_enabled: Enable optimized expression caching.
            sql_cache_size: Maximum statement/builder cache entries.
            fragment_cache_size: Maximum expression/parameter/file cache entries.
            optimized_cache_size: Maximum optimized cache entries.
        """
        self.compiled_cache_enabled: bool = compiled_cache_enabled
        self.sql_cache_enabled: bool = sql_cache_enabled
        self.fragment_cache_enabled: bool = fragment_cache_enabled
        self.optimized_cache_enabled: bool = optimized_cache_enabled
        self.sql_cache_size: int = sql_cache_size
        self.fragment_cache_size: int = fragment_cache_size
        self.optimized_cache_size: int = optimized_cache_size


def get_cache_config() -> CacheConfig:
    """Get the global cache configuration.

    Returns:
        Current global cache configuration instance
    """
    global _global_cache_config
    config = _global_cache_config
    if config is None:
        with _cache_config_lock:
            config = _global_cache_config
            if config is None:
                config = CacheConfig()
                _configure_pipeline_cache(config)
                _global_cache_config = config
    return config


def update_cache_config(config: CacheConfig) -> None:
    """Update the global cache configuration.

    Clears all existing caches when configuration changes.

    Args:
        config: New cache configuration to apply globally
    """
    logger = get_logger("sqlspec.cache")
    log_with_context(
        logger,
        logging.DEBUG,
        "cache.config.updated",
        compiled_cache_enabled=config.compiled_cache_enabled,
        sql_cache_enabled=config.sql_cache_enabled,
        fragment_cache_enabled=config.fragment_cache_enabled,
        optimized_cache_enabled=config.optimized_cache_enabled,
        sql_cache_size=config.sql_cache_size,
        fragment_cache_size=config.fragment_cache_size,
        optimized_cache_size=config.optimized_cache_size,
    )

    global _default_cache, _global_cache_config, _namespaced_cache
    with _cache_lock:
        with _cache_config_lock:
            _configure_pipeline_cache(config)
            _global_cache_config = config
        default_cache = _default_cache
        namespaced_cache = _namespaced_cache
        _default_cache = None
        _namespaced_cache = None

    if default_cache is not None:
        default_cache.clear()
    if namespaced_cache is not None:
        namespaced_cache.clear()
    with _holders_lock:
        holders = list(_statement_cache_holders)
    for holder in holders:
        holder.clear()

    log_with_context(
        logger,
        logging.DEBUG,
        "cache.config.cleared",
        compiled_cache_enabled=config.compiled_cache_enabled,
        sql_cache_enabled=config.sql_cache_enabled,
        fragment_cache_enabled=config.fragment_cache_enabled,
        optimized_cache_enabled=config.optimized_cache_enabled,
    )


def log_cache_stats() -> None:
    """Log cache statistics."""
    logger = get_logger("sqlspec.cache")
    stats = get_cache_statistics()
    stats_summary = {
        name: {
            "hits": stat.hits,
            "misses": stat.misses,
            "evictions": stat.evictions,
            "total_operations": stat.total_operations,
            "memory_usage": stat.memory_usage,
        }
        for name, stat in stats.items()
    }
    log_with_context(logger, logging.DEBUG, "cache.stats", stats=stats_summary)


@mypyc_attr(allow_interpreted_subclasses=False)
class CachedStatement:
    """Immutable cached statement result.

    This class stores compiled SQL and parameters in an immutable format
    that can be safely shared between different parts of the system without
    risk of mutation. List parameters are preserved for execute_many operations
    where drivers require list type.
    """

    __slots__ = (
        "_source_guard",
        "applied_wrap_types",
        "compiled_sql",
        "expression",
        "input_named_parameters",
        "parameter_profile",
        "parameters",
    )

    def __init__(
        self,
        compiled_sql: str,
        parameters: "tuple[Any, ...] | list[Any] | dict[str, Any] | None",
        expression: "exp.Expr | None",
        input_named_parameters: "tuple[str, ...] | None" = None,
        parameter_profile: "ParameterProfile | None" = None,
        applied_wrap_types: bool = False,
        _source_guard: "tuple[Any, ...] | None" = None,
    ) -> None:
        self._source_guard = _source_guard
        self.applied_wrap_types = applied_wrap_types
        self.compiled_sql = compiled_sql
        self.expression = expression
        self.input_named_parameters = input_named_parameters or ()
        self.parameter_profile = parameter_profile
        self.parameters = parameters

    def __repr__(self) -> str:
        return (
            "CachedStatement("
            f"compiled_sql={self.compiled_sql!r}, "
            f"parameters={self.parameters!r}, "
            f"expression={self.expression!r}, "
            f"input_named_parameters={self.input_named_parameters!r}, "
            f"parameter_profile={self.parameter_profile!r}, "
            f"applied_wrap_types={self.applied_wrap_types!r})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CachedStatement):
            return False
        return (
            self.compiled_sql == other.compiled_sql
            and self.parameters == other.parameters
            and self.expression == other.expression
            and self.input_named_parameters == other.input_named_parameters
            and self.parameter_profile == other.parameter_profile
            and self.applied_wrap_types == other.applied_wrap_types
        )

    def __hash__(self) -> int:
        return hash((
            self.compiled_sql,
            self.parameters,
            self.expression,
            self.input_named_parameters,
            self.parameter_profile,
            self.applied_wrap_types,
        ))


def create_cache_key(namespace: str, key: str, dialect: str | None = None) -> str:
    """Create optimized cache key using string concatenation.

    .. deprecated:: 0.77.0
        Will be removed in SQLSpec 0.80.0.

    Args:
        namespace: Cache namespace name.
        key: Base cache key.
        dialect: SQL dialect (optional).

    Returns:
        Optimized cache key string.
    """
    from sqlspec.utils.deprecation import warn_deprecation

    warn_deprecation(
        version="0.77.0",
        deprecated_name="create_cache_key",
        kind="function",
        removal_in="0.80.0",
        alternative="NamespacedCache",
    )
    return f"{namespace}:{dialect or 'default'}:{key}"


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class NamespacedCache:
    """Single cache with namespace isolation.

    Uses per-namespace LRU caches sized by CacheConfig to keep memory usage
    predictable while avoiding stringly-typed cache access.
    """

    __slots__ = (
        "_builder_cache",
        "_caches",
        "_config",
        "_expression_cache",
        "_file_cache",
        "_optimized_cache",
        "_statement_cache",
    )

    def __init__(self, config: "CacheConfig | None" = None, ttl_seconds: int | None = DEFAULT_TTL_SECONDS) -> None:
        """Initialize namespaced cache.

        Args:
            config: Cache configuration to apply.
            ttl_seconds: Time-to-live in seconds (None for no expiration).
        """
        cfg = config or get_cache_config()
        self._config: Final[CacheConfig] = cfg
        statement_cache = LRUCache(cfg.sql_cache_size, ttl_seconds, namespace="statement")
        builder_cache = LRUCache(cfg.sql_cache_size, ttl_seconds, namespace="builder")
        expression_cache = LRUCache(cfg.fragment_cache_size, ttl_seconds, namespace="expression")
        file_cache = LRUCache(cfg.fragment_cache_size, ttl_seconds, namespace="file")
        optimized_cache = LRUCache(cfg.optimized_cache_size, ttl_seconds, namespace="optimized")
        self._caches: Final[dict[str, LRUCache]] = {
            "statement": statement_cache,
            "builder": builder_cache,
            "expression": expression_cache,
            "file": file_cache,
            "optimized": optimized_cache,
        }
        compiled_ok = bool(cfg.compiled_cache_enabled)
        self._statement_cache: Final[LRUCache | None] = (
            statement_cache if (compiled_ok and cfg.sql_cache_enabled) else None
        )
        self._builder_cache: Final[LRUCache | None] = builder_cache if (compiled_ok and cfg.sql_cache_enabled) else None
        self._expression_cache: Final[LRUCache | None] = (
            expression_cache if (compiled_ok and cfg.fragment_cache_enabled) else None
        )
        self._file_cache: Final[LRUCache | None] = file_cache if (compiled_ok and cfg.fragment_cache_enabled) else None
        self._optimized_cache: Final[LRUCache | None] = (
            optimized_cache if (compiled_ok and cfg.optimized_cache_enabled) else None
        )

    def get_statement(self, key: str, dialect: str | None = None) -> Any | None:
        """Get cached statement data.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            Cached value or None if not found.
        """
        cache = self._statement_cache
        if cache is None:
            return None
        return cache.get_raw(key if dialect is None else (dialect, key))

    def put_statement(self, key: str, value: Any, dialect: str | None = None) -> None:
        """Cache compiled statement data.

        Args:
            key: Cache key.
            value: Value to cache.
            dialect: Optional SQL dialect.
        """
        cache = self._statement_cache
        if cache is None:
            return
        cache.put_raw(key if dialect is None else (dialect, key), value)

    def delete_statement(self, key: str, dialect: str | None = None) -> bool:
        """Delete cached statement data.

        External/extension API: not called internally.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            True when the key was found and deleted.
        """
        cache = self._statement_cache
        if cache is None:
            return False
        return cache.delete_raw(key if dialect is None else (dialect, key))

    def get_expression(self, key: str, dialect: str | None = None) -> Any | None:
        """Get cached expression data.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            Cached value or None if not found.
        """
        cache = self._expression_cache
        if cache is None:
            return None
        return cache.get_raw(key if dialect is None else (dialect, key))

    def put_expression(self, key: str, value: Any, dialect: str | None = None) -> None:
        """Cache parsed expression data.

        Args:
            key: Cache key.
            value: Value to cache.
            dialect: Optional SQL dialect.
        """
        cache = self._expression_cache
        if cache is None:
            return
        cache.put_raw(key if dialect is None else (dialect, key), value)

    def delete_expression(self, key: str, dialect: str | None = None) -> bool:
        """Delete cached expression data.

        External/extension API: not called internally.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            True when the key was found and deleted.
        """
        cache = self._expression_cache
        if cache is None:
            return False
        return cache.delete_raw(key if dialect is None else (dialect, key))

    def get_optimized(self, key: str, dialect: str | None = None) -> Any | None:
        """Get cached optimized expression data.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            Cached value or None if not found.
        """
        cache = self._optimized_cache
        if cache is None:
            return None
        return cache.get_raw(key if dialect is None else (dialect, key))

    def put_optimized(self, key: str, value: Any, dialect: str | None = None) -> None:
        """Cache optimized expression data.

        Args:
            key: Cache key.
            value: Value to cache.
            dialect: Optional SQL dialect.
        """
        cache = self._optimized_cache
        if cache is None:
            return
        cache.put_raw(key if dialect is None else (dialect, key), value)

    def delete_optimized(self, key: str, dialect: str | None = None) -> bool:
        """Delete cached optimized expression data.

        External/extension API: not called internally.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            True when the key was found and deleted.
        """
        cache = self._optimized_cache
        if cache is None:
            return False
        return cache.delete_raw(key if dialect is None else (dialect, key))

    def get_builder(self, key: str | tuple[Any, ...], dialect: str | None = None) -> Any | None:
        """Get cached builder statement data.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            Cached value or None if not found.
        """
        cache = self._builder_cache
        if cache is None:
            return None
        return cache.get_raw(key if dialect is None else (dialect, key))

    def put_builder(self, key: str | tuple[Any, ...], value: Any, dialect: str | None = None) -> None:
        """Cache builder statement data.

        Args:
            key: Cache key.
            value: Value to cache.
            dialect: Optional SQL dialect.
        """
        cache = self._builder_cache
        if cache is None:
            return
        cache.put_raw(key if dialect is None else (dialect, key), value)

    def delete_builder(self, key: str | tuple[Any, ...], dialect: str | None = None) -> bool:
        """Delete cached builder statement data.

        External/extension API: not called internally.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            True when the key was found and deleted.
        """
        cache = self._builder_cache
        if cache is None:
            return False
        return cache.delete_raw(key if dialect is None else (dialect, key))

    def get_file(self, key: str, dialect: str | None = None) -> Any | None:
        """Get cached SQL file data.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            Cached value or None if not found.
        """
        cache = self._file_cache
        if cache is None:
            return None
        return cache.get_raw(key if dialect is None else (dialect, key))

    def put_file(self, key: str, value: Any, dialect: str | None = None) -> None:
        """Cache SQL file data.

        Args:
            key: Cache key.
            value: Value to cache.
            dialect: Optional SQL dialect.
        """
        cache = self._file_cache
        if cache is None:
            return
        cache.put_raw(key if dialect is None else (dialect, key), value)

    def delete_file(self, key: str, dialect: str | None = None) -> bool:
        """Delete cached SQL file data.

        External/extension API: not called internally.

        Args:
            key: Cache key.
            dialect: Optional SQL dialect.

        Returns:
            True when the key was found and deleted.
        """
        cache = self._file_cache
        if cache is None:
            return False
        return cache.delete_raw(key if dialect is None else (dialect, key))

    def clear(self) -> None:
        """Clear all cache entries."""
        for cache in self._caches.values():
            cache.clear()

    def get_stats(self) -> CacheStats:
        """Get cache statistics."""
        aggregated = CacheStats()
        for cache in self._caches.values():
            stats = cache.get_stats()
            aggregated.hits += stats.hits
            aggregated.misses += stats.misses
            aggregated.evictions += stats.evictions
            aggregated.total_operations += stats.total_operations
            aggregated.memory_usage += stats.memory_usage
        return aggregated


_namespaced_cache: NamespacedCache | None = None


def get_cache() -> NamespacedCache:
    """Get the namespaced cache instance.

    Returns:
        Singleton namespaced cache instance
    """
    global _namespaced_cache
    cache = _namespaced_cache
    if cache is None:
        with _cache_lock:
            cache = _namespaced_cache
            if cache is None:
                cache = NamespacedCache(get_cache_config())
                _namespaced_cache = cache
    return cache


@mypyc_attr(allow_interpreted_subclasses=False)
class Filter:
    """Immutable filter that can be safely shared."""

    __slots__ = ("field_name", "operation", "value")

    def __init__(self, field_name: str, operation: str, value: Any) -> None:
        if not field_name:
            msg = "Field name cannot be empty"
            raise ValueError(msg)
        if not operation:
            msg = "Operation cannot be empty"
            raise ValueError(msg)
        self.field_name = field_name
        self.operation = operation
        self.value = value

    def __repr__(self) -> str:
        return f"Filter(field_name={self.field_name!r}, operation={self.operation!r}, value={self.value!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, Filter):
            return False
        return self.field_name == other.field_name and self.operation == other.operation and self.value == other.value

    def __hash__(self) -> int:
        return hash((self.field_name, self.operation, self.value))


@mypyc_attr(allow_interpreted_subclasses=False)
class FiltersView:
    """Read-only view of filters without copying.

    Provides zero-copy access to filters with methods for querying,
    iteration, and canonical representation generation.

    Note:
        `FiltersView` and its `to_canonical` method operate on lightweight
        `Filter` records (field_name, operation, value) for cache key generation.
        This is distinct from `StatementFilter` canonicalization in
        `sqlspec.core.filters.canonicalize_filters`, which handles full SQL
        AST statement filter objects.
    """

    __slots__ = ("_filters_ref",)

    def __init__(self, filters: "list[Any]") -> None:
        """Initialize filters view.

        Args:
            filters: List of filters (will be referenced, not copied)
        """
        self._filters_ref = filters

    def __len__(self) -> int:
        """Get number of filters."""
        return len(self._filters_ref)

    def __iter__(self) -> "Iterator[Any]":
        """Iterate over filters."""
        return iter(self._filters_ref)

    def get_by_field(self, field_name: str) -> "list[Any]":
        """Get all filters for a specific field.

        External/extension API: not called internally.

        Args:
            field_name: Field name to filter by

        Returns:
            List of filters matching the field name
        """
        return [f for f in self._filters_ref if has_field_name(f) and f.field_name == field_name]

    def has_field(self, field_name: str) -> bool:
        """Check if any filter exists for a field.

        External/extension API: not called internally.

        Args:
            field_name: Field name to check

        Returns:
            True if field has filters
        """
        return any(has_field_name(f) and f.field_name == field_name for f in self._filters_ref)

    def to_canonical(self) -> "tuple[Any, ...]":
        """Create canonical representation for cache keys.

        External/extension API: not called internally.

        Returns:
            Canonical tuple representation of filters
        """
        filter_objects: set[Filter] = set()
        for f in self._filters_ref:
            if isinstance(f, Filter):
                filter_objects.add(f)
            elif has_filter_attributes(f):
                filter_objects.add(Filter(f.field_name, f.operation, f.value))

        return tuple(sorted(filter_objects, key=FiltersView._filter_sort_key))

    @staticmethod
    def _filter_sort_key(filter_obj: "Filter") -> "tuple[str, str, str]":
        return filter_obj.field_name, filter_obj.operation, str(filter_obj.value)


def get_pipeline_metrics() -> "list[dict[str, Any]]":
    """Return metrics for the shared statement pipeline cache when enabled."""

    return get_statement_pipeline_metrics()


def reset_pipeline_registry() -> None:
    """Clear shared statement pipeline caches and metrics."""

    reset_statement_pipeline_cache()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class CachedQuery:
    """Cached query metadata for fast-path execution."""

    compiled_sql: Final[str]
    parameter_profile: "Final[ParameterProfile]"
    input_named_parameters: "Final[tuple[str, ...]]"
    applied_wrap_types: Final[bool]
    parameter_casts: "Final[dict[int, str]]"
    has_json_cast: Final[bool]
    operation_type: "Final[OperationType]"
    operation_profile: "Final[OperationProfile]"
    param_count: Final[int]
    processed_state: "Final[ProcessedState]"
    needs_style_remap: Final[bool]
    positional_passthrough: Final[bool]
    simple_wire_fast_path: Final[bool]
    _sql_hash: "str | None"

    __slots__ = (
        "_sql_hash",
        "applied_wrap_types",
        "compiled_sql",
        "has_json_cast",
        "input_named_parameters",
        "needs_style_remap",
        "operation_profile",
        "operation_type",
        "param_count",
        "parameter_casts",
        "parameter_profile",
        "positional_passthrough",
        "processed_state",
        "simple_wire_fast_path",
    )

    def __init__(
        self,
        compiled_sql: str,
        parameter_profile: "ParameterProfile",
        input_named_parameters: "tuple[str, ...]",
        applied_wrap_types: bool,
        parameter_casts: "dict[int, str]",
        operation_type: "OperationType",
        operation_profile: "OperationProfile",
        param_count: int,
        processed_state: "ProcessedState",
        needs_style_remap: bool | None = None,
        positional_passthrough: bool | None = None,
        simple_wire_fast_path: bool = False,
    ) -> None:
        self.compiled_sql = compiled_sql
        self.parameter_profile = parameter_profile
        self.input_named_parameters = input_named_parameters
        self.applied_wrap_types = applied_wrap_types
        self.parameter_casts = parameter_casts
        found_json_cast = False
        if parameter_casts:
            for cast_name in parameter_casts.values():
                if cast_name in _JSON_CAST_NAMES:
                    found_json_cast = True
                    break
        self.has_json_cast = found_json_cast
        self.operation_type = operation_type
        self.operation_profile = operation_profile
        self.param_count = param_count
        self.processed_state = processed_state
        remap_needed = (
            bool(_CACHED_NAMED_STYLES.intersection(parameter_profile.styles))
            if needs_style_remap is None
            else needs_style_remap
        )
        self.needs_style_remap = remap_needed
        if positional_passthrough is not None:
            resolved_positional_passthrough = positional_passthrough
        elif applied_wrap_types or remap_needed:
            resolved_positional_passthrough = False
        elif not input_named_parameters or (
            bool(parameter_profile.styles)
            and _POSITIONAL_NUMBERED_STYLES.issuperset(parameter_profile.styles)
            and len(input_named_parameters) == param_count
            and input_named_parameters == tuple(str(i) for i in range(1, param_count + 1))
        ):
            resolved_positional_passthrough = True
        else:
            resolved_positional_passthrough = False
        self.positional_passthrough = resolved_positional_passthrough
        self.simple_wire_fast_path = simple_wire_fast_path and resolved_positional_passthrough
        self._sql_hash = None


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class QueryCache:
    """LRU cache for compiled query metadata (L1 per-config fast-path cache)."""

    __slots__ = (
        "_at_capacity",
        "_cache",
        "_evictions",
        "_hits",
        "_last_item",
        "_lock",
        "_max_size",
        "_misses",
        "_prev_hit",
        "_prev_sql",
    )

    def __init__(self, max_size: int = STMT_CACHE_MAX_SIZE) -> None:
        self._cache: OrderedDict[str, CachedQuery] = OrderedDict()
        self._lock: Final = _Lock()
        self._max_size: Final[int] = max_size
        self._at_capacity: bool = False
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._last_item: tuple[str, CachedQuery] | None = None
        self._prev_sql: str | None = None
        self._prev_hit: int = -1

    def __len__(self) -> int:
        with self._lock:
            return len(self._cache)

    def get(self, sql: str) -> "CachedQuery | None":
        """Return the cached entry for ``sql`` and mark it most recently used.

        Repeated hits on ``_last_item``, misses, and alternating below-capacity
        hits avoid locking and tuple allocation. Two consecutive below-capacity
        hits on the same non-last query promote it into ``_last_item`` under the
        writer lock after verifying entry identity, keeping the ``_last_item``
        fast path free of extra writes and safe against concurrent replacement
        or ``clear()``. At capacity, a hit verifies entry identity under the
        writer lock before promoting in LRU order and updating ``_last_item``.
        """
        if _IS_FREE_THREADED:
            with self._lock:
                last = self._last_item
                if last is not None and last[0] == sql:
                    self._hits += 1
                    return last[1]
                cache = self._cache
                entry = cache.get(sql)
                if entry is None:
                    self._misses += 1
                    return None
                prev_hits = self._hits
                hits = prev_hits + 1
                self._hits = hits
                if not self._at_capacity:
                    if self._prev_sql != sql or self._prev_hit != prev_hits:
                        self._prev_sql = sql
                        self._prev_hit = hits
                        return entry
                    self._prev_sql = None
                    self._prev_hit = -1
                if cache.get(sql) is entry:
                    if self._at_capacity:
                        cache.move_to_end(sql)
                    self._last_item = (sql, entry)
                return entry
        last = self._last_item
        if last is not None and last[0] == sql:
            self._hits += 1
            return last[1]
        cache = self._cache
        entry = cache.get(sql)
        if entry is None:
            self._misses += 1
            return None
        prev_hits = self._hits
        hits = prev_hits + 1
        self._hits = hits
        if not self._at_capacity:
            if self._prev_sql != sql or self._prev_hit != prev_hits:
                self._prev_sql = sql
                self._prev_hit = hits
                return entry
            self._prev_sql = None
            self._prev_hit = -1
        with self._lock:
            if cache.get(sql) is entry:
                if self._at_capacity:
                    cache.move_to_end(sql)
                self._last_item = (sql, entry)
        return entry

    def set(self, sql: str, entry: "CachedQuery") -> None:
        if self._max_size <= 0:
            return
        with self._lock:
            cache = self._cache
            if sql in cache:
                cache.move_to_end(sql)
            elif len(cache) >= self._max_size:
                cache.popitem(last=False)
                self._evictions += 1
            cache[sql] = entry
            self._at_capacity = len(cache) >= self._max_size
            self._last_item = (sql, entry)
            self._prev_sql = None
            self._prev_hit = -1

    def get_stats(self) -> CacheStats:
        """Return cache hit/miss/eviction statistics for this L1 query cache."""
        stats = CacheStats()
        stats.hits = self._hits
        stats.misses = self._misses
        stats.evictions = self._evictions
        stats.total_operations = self._hits + self._misses
        return stats

    def reset_stats(self) -> None:
        """Reset hit, miss, and eviction counters without clearing cached entries."""
        self._hits = 0
        self._misses = 0
        self._evictions = 0
        self._prev_sql = None
        self._prev_hit = -1

    def clear(self) -> None:
        """Clear all cached entries and reset statistics."""
        with self._lock:
            self._cache.clear()
            self._at_capacity = False
            self._last_item = None
            self.reset_stats()


@final
@mypyc_attr(allow_interpreted_subclasses=False, weakrefs=True)
class StatementCacheHolder:
    """Shared per-config holder for statement caches, rebind processor, and execution hints."""

    statement_config: "Final[StatementConfig]"
    max_size: "Final[int]"
    query_cache: "Final[QueryCache]"
    _execute_many_cache: "Final[QueryCache]"
    rebind_processor: "Final[ParameterProcessor]"
    passthrough_types: "Final[set[type]]"
    _statement_cache: "Final[OrderedDict[str, SQL]]"
    _row_count_hints: "Final[OrderedDict[str, int]]"
    _bulk_insert_sql: "Final[OrderedDict[str, tuple[str, str]]]"

    __slots__ = (
        "__weakref__",
        "_bulk_insert_sql",
        "_execute_many_cache",
        "_lock",
        "_row_count_hints",
        "_statement_cache",
        "max_size",
        "passthrough_types",
        "query_cache",
        "rebind_processor",
        "statement_config",
    )

    def __init__(self, statement_config: "StatementConfig", max_size: int = STMT_CACHE_MAX_SIZE) -> None:
        self.statement_config = statement_config
        self.max_size = max_size
        self.query_cache = QueryCache(max_size)
        self._execute_many_cache = QueryCache(max_size)
        self.rebind_processor = ParameterProcessor(
            converter=statement_config.parameter_converter,
            validator=statement_config.parameter_validator,
            cache_max_size=0,
        )
        self._statement_cache = OrderedDict()
        self._row_count_hints = OrderedDict()
        self._bulk_insert_sql = OrderedDict()
        self._lock: Final = _Lock()
        self.passthrough_types = StatementCacheHolder._seed_passthrough_types(
            statement_config.parameter_config.type_coercion_map
        )
        with _holders_lock:
            _statement_cache_holders.add(self)

    def get_statement(self, sql: str) -> "SQL | None":
        """Retrieve a cached SQL object, promoting under ``_lock`` only at capacity."""
        return self._get_lru(self._statement_cache, sql)

    def set_statement(self, sql: str, stmt: "SQL", max_size: int | None = None) -> None:
        """Store a prepared SQL object in the bounded LRU cache."""
        self._set_lru(self._statement_cache, sql, stmt, max_size)

    def get_row_count_hint(self, compiled_sql: str) -> int | None:
        """Return the last observed row count for a compiled SQL string."""
        return self._get_lru(self._row_count_hints, compiled_sql)

    def set_row_count_hint(self, compiled_sql: str, row_count: int) -> None:
        """Record the observed row count for a compiled SQL string."""
        self._set_lru(self._row_count_hints, compiled_sql, row_count)

    def get_bulk_insert_sql(self, compiled_sql: str) -> "tuple[str, str] | None":
        """Return cached (table_sql, columns_sql) fragments."""
        return self._get_lru(self._bulk_insert_sql, compiled_sql)

    def set_bulk_insert_sql(self, compiled_sql: str, entry: "tuple[str, str]") -> None:
        """Cache (table_sql, columns_sql) fragments for a bulk INSERT statement."""
        self._set_lru(self._bulk_insert_sql, compiled_sql, entry)

    def get_execute_many(self, sql: str) -> "CachedQuery | None":
        """Retrieve a cached execute_many query entry by raw SQL string."""
        return self._execute_many_cache.get(sql)

    def set_execute_many(self, sql: str, entry: "CachedQuery") -> None:
        """Store an execute_many query entry by raw SQL string."""
        self._execute_many_cache.set(sql, entry)

    def clear(self) -> None:
        """Clear all cached entries."""
        self.query_cache.clear()
        self._execute_many_cache.clear()
        with self._lock:
            self._statement_cache.clear()
            self._row_count_hints.clear()
            self._bulk_insert_sql.clear()

    @staticmethod
    def _seed_passthrough_types(type_coercion_map: "dict[type, Any] | None") -> "set[type]":
        """Build the initial set of parameter types proven safe to pass without conversion."""
        if not type_coercion_map:
            return set(_DEFAULT_PASSTHROUGH_TYPES)
        seeded: set[type] = set()
        map_keys = tuple(type_coercion_map.keys())
        for candidate in _DEFAULT_PASSTHROUGH_TYPES:
            if candidate in type_coercion_map:
                continue
            overridden = False
            for key in map_keys:
                if isinstance(key, type):
                    try:
                        if issubclass(candidate, key):
                            overridden = True
                            break
                    except TypeError:
                        continue
            if not overridden:
                seeded.add(candidate)
        return seeded

    def _get_lru(self, cache: "OrderedDict[str, _V]", key: str) -> "_V | None":
        """Retrieve a value from ``cache``, promoting under ``_lock`` only at capacity."""
        entry = cache.get(key)
        if entry is None:
            return None
        if len(cache) >= self.max_size:
            with self._lock:
                if cache.get(key) is entry and len(cache) >= self.max_size:
                    cache.move_to_end(key)
        return entry

    def _set_lru(self, cache: "OrderedDict[str, _V]", key: str, value: "_V", max_size: int | None = None) -> None:
        """Store a value in ``cache`` under ``_lock`` with bounded LRU eviction."""
        effective_max = self.max_size if max_size is None else max_size
        if effective_max <= 0:
            return
        with self._lock:
            if key in cache:
                cache.move_to_end(key)
            else:
                while len(cache) >= effective_max:
                    cache.popitem(last=False)
            cache[key] = value


def resolve_statement_cache_size(driver_features: "Mapping[str, object] | None") -> int:
    """Resolve the statement cache capacity from driver_features."""
    if not driver_features:
        return STMT_CACHE_MAX_SIZE
    cache_size = driver_features.get("sqlspec_statement_cache_size", STMT_CACHE_MAX_SIZE)
    if isinstance(cache_size, int):
        return max(0, cache_size)
    if isinstance(cache_size, str):
        try:
            return max(0, int(cache_size))
        except ValueError:
            return STMT_CACHE_MAX_SIZE
    return STMT_CACHE_MAX_SIZE


def _configure_pipeline_cache(config: "CacheConfig") -> None:
    compiled_cache_enabled = config.compiled_cache_enabled and config.sql_cache_enabled
    fragment_cache_enabled = config.compiled_cache_enabled and config.fragment_cache_enabled
    cache_size = config.sql_cache_size if compiled_cache_enabled else 0
    parse_cache_size = config.fragment_cache_size if fragment_cache_enabled else 0
    configure_statement_pipeline_cache(
        cache_size=cache_size, parse_cache_size=parse_cache_size, cache_enabled=compiled_cache_enabled
    )
