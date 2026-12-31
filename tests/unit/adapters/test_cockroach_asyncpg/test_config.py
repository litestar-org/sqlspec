"""Unit tests for CockroachDB AsyncPG configuration.

Tests cover:
- CockroachAsyncpgConfig initialization and defaults
- Driver feature propagation (retry, follower reads, JSON serializers)
- Connection config normalization
"""

import inspect
from typing import Any, NotRequired, cast, get_args, get_origin
from unittest.mock import AsyncMock, MagicMock, patch

import asyncpg
import asyncpg.connect_utils
import pytest

from sqlspec.adapters.cockroach_asyncpg import (
    CockroachAsyncpgConfig,
    CockroachAsyncpgConnectionConfig,
    CockroachAsyncpgDriver,
    CockroachAsyncpgDriverFeatures,
    CockroachAsyncpgPoolConfig,
    CockroachAsyncpgRetryConfig,
    build_connection_config,
)
from sqlspec.adapters.cockroach_asyncpg.adk.store import CockroachAsyncpgADKMemoryStore, CockroachAsyncpgADKStore
from sqlspec.adapters.cockroach_asyncpg.data_dictionary import CockroachAsyncpgDataDictionary
from sqlspec.adapters.cockroach_asyncpg.litestar.store import CockroachAsyncpgStore
from sqlspec.adapters.cockroach_asyncpg.tenant import CockroachAsyncpgRLSStrategy, CockroachAsyncpgTenantLease
from sqlspec.config import AsyncDatabaseConfig
from sqlspec.core import SQL, StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ImproperConfigurationError


def test_cockroach_asyncpg_native_storage_defaults_off() -> None:
    config = CockroachAsyncpgConfig()
    assert config.driver_features["enable_native_storage"] is False


def test_cockroach_asyncpg_native_storage_options_reach_driver() -> None:
    options = {"nullas": "NULL", "nullif": "NULL", "skip": 0}
    config = CockroachAsyncpgConfig(
        driver_features={"enable_native_storage": True, "native_storage_csv_options": options}
    )
    driver = config.driver_type(connection=cast("Any", object()), driver_features=config.driver_features)
    assert driver.driver_features["enable_native_storage"] is True
    assert driver.driver_features["native_storage_csv_options"] == options


@pytest.mark.parametrize(
    "options",
    [None, [], {"invalid": "fragment"}, {"nullas": 1}, {"nullif": None}, {"skip": -1}, {"skip": True}, {"skip": "1"}],
)
def test_cockroach_asyncpg_native_storage_rejects_invalid_csv_options(options: Any) -> None:
    with pytest.raises(ImproperConfigurationError, match="native_storage_csv_options"):
        CockroachAsyncpgConfig(driver_features={"native_storage_csv_options": options})


@pytest.mark.parametrize("options", [{}, {"skip": 1}, {"nullas": ""}, {"nullif": ""}])
def test_cockroach_asyncpg_native_storage_preserves_explicit_csv_options(options: dict[str, Any]) -> None:
    config = CockroachAsyncpgConfig(driver_features={"native_storage_csv_options": options})
    assert config.driver_features["native_storage_csv_options"] == options


def test_cockroach_asyncpg_config_default_initialization() -> None:
    """Config should initialize with sensible defaults."""
    config = CockroachAsyncpgConfig()
    assert config.connection_config is not None
    assert config.statement_config is not None
    assert config.driver_features is not None


def test_cockroach_asyncpg_config_auto_retry_enabled_by_default() -> None:
    """Auto retry should be enabled by default."""
    config = CockroachAsyncpgConfig()
    assert config.driver_features.get("enable_auto_retry") is True


def test_cockroach_asyncpg_config_retry_config_extraction() -> None:
    """Retry config should be extractable from driver features."""
    config = CockroachAsyncpgConfig(driver_features={"max_retries": 5, "retry_delay_base_ms": 100.0})
    retry_config = CockroachAsyncpgRetryConfig.from_features(config.driver_features)
    assert retry_config.max_retries == 5
    assert retry_config.base_delay_ms == 100.0


def test_cockroach_asyncpg_config_disable_auto_retry() -> None:
    """Auto retry can be explicitly disabled."""
    config = CockroachAsyncpgConfig(driver_features={"enable_auto_retry": False})
    assert config.driver_features.get("enable_auto_retry") is False


def test_cockroach_asyncpg_config_follower_reads_configuration() -> None:
    """Follower reads settings should be stored in driver features."""
    config = CockroachAsyncpgConfig(driver_features={"enable_follower_reads": True, "default_staleness": "'-10s'"})
    assert config.driver_features.get("enable_follower_reads") is True
    assert config.driver_features.get("default_staleness") == "'-10s'"


def test_cockroach_asyncpg_config_json_serializer_propagation() -> None:
    """JSON serializers should propagate to statement config."""

    def custom_serializer(obj: object) -> str:
        return f"custom:{obj}"

    def custom_deserializer(s: str) -> object:
        return {"parsed": s}

    config = CockroachAsyncpgConfig(
        driver_features={"json_serializer": custom_serializer, "json_deserializer": custom_deserializer}
    )
    param_config = config.statement_config.parameter_config
    assert param_config.json_serializer is custom_serializer
    assert param_config.json_deserializer is custom_deserializer


def test_cockroach_asyncpg_config_connection_config_dict_normalization() -> None:
    """Connection config dict should be normalized."""
    config = CockroachAsyncpgConfig(connection_config={"host": "localhost", "port": 26257, "database": "testdb"})
    assert config.connection_config["host"] == "localhost"
    assert config.connection_config["port"] == 26257


def test_cockroach_asyncpg_config_dsn_in_connection_config() -> None:
    """DSN string should be accepted in connection config."""
    config = CockroachAsyncpgConfig(connection_config={"dsn": "postgresql://user:pass@localhost:26257/testdb"})
    assert "dsn" in config.connection_config


def test_cockroach_asyncpg_config_bind_key_configuration() -> None:
    """Bind key should be stored for multi-database setups."""
    config = CockroachAsyncpgConfig(bind_key="cockroach_primary")
    assert config.bind_key == "cockroach_primary"


def test_cockroach_asyncpg_connection_config_describes_current_asyncpg_connect_keys() -> None:
    """Typed config should include current asyncpg connection keywords."""
    annotations = CockroachAsyncpgConnectionConfig.__annotations__

    assert annotations["service"] is not None
    assert annotations["servicefile"] is not None
    assert annotations["timeout"] is not None
    assert annotations["target_session_attrs"] is not None
    assert annotations["krbsrvname"] is not None
    assert annotations["gsslib"] is not None

    target_session_attrs_annotation = cast("Any", annotations["target_session_attrs"])
    assert get_origin(target_session_attrs_annotation) is NotRequired
    assert set(get_args(get_args(target_session_attrs_annotation)[0])) == {
        "any",
        "primary",
        "standby",
        "read-write",
        "read-only",
        "prefer-standby",
    }

    gsslib_annotation = cast("Any", annotations["gsslib"])
    assert get_origin(gsslib_annotation) is NotRequired
    assert set(get_args(get_args(gsslib_annotation)[0])) == {"gssapi", "sspi"}


def test_cockroach_asyncpg_pool_config_describes_current_asyncpg_pool_keys() -> None:
    """Typed pool config should include asyncpg pool-only keywords."""
    annotations = CockroachAsyncpgPoolConfig.__annotations__

    assert annotations["connect"] is not None
    assert annotations["reset"] is not None
    assert annotations["loop"] is not None
    assert annotations["connection_class"] is not None
    assert annotations["record_class"] is not None


async def test_cockroach_asyncpg_create_pool_forwards_current_asyncpg_config_keys() -> None:
    """Pool creation should pass through current asyncpg connection and pool keywords."""

    async def reset(connection: object) -> None:
        _ = connection

    async def connect_factory(**_: Any) -> object:
        return object()

    loop = object()
    connection_class = object()
    record_class = object()
    pool = object()
    config = CockroachAsyncpgConfig(
        connection_config={
            "connect": connect_factory,
            "host": "localhost",
            "port": 26257,
            "database": "defaultdb",
            "service": "cockroach",
            "servicefile": "/tmp/pg_service.conf",
            "timeout": 3.5,
            "target_session_attrs": "read-write",
            "krbsrvname": "postgres",
            "gsslib": "gssapi",
            "reset": reset,
            "loop": loop,
            "connection_class": connection_class,
            "record_class": record_class,
        }
    )

    with patch(
        "sqlspec.adapters.cockroach_asyncpg.config.asyncpg_create_pool", new=AsyncMock(return_value=pool)
    ) as mock:
        result = await config._create_pool()

    assert result is pool
    await_args = mock.await_args
    assert await_args is not None
    kwargs = await_args.kwargs
    assert kwargs["service"] == "cockroach"
    assert kwargs["servicefile"] == "/tmp/pg_service.conf"
    assert kwargs["timeout"] == 3.5
    assert kwargs["target_session_attrs"] == "read-write"
    assert kwargs["krbsrvname"] == "postgres"
    assert kwargs["gsslib"] == "gssapi"
    assert kwargs["connect"] is connect_factory
    assert kwargs["reset"] is reset
    assert kwargs["loop"] is loop
    assert kwargs["connection_class"] is connection_class
    assert kwargs["record_class"] is record_class
    assert kwargs["init"] == config._init_connection


async def test_cockroach_asyncpg_config_init_connection_registers_json_codecs_before_user_hook() -> None:
    """Connection init should install JSON codecs before user callbacks."""
    events: list[str] = []

    async def user_hook(connection: object) -> None:
        events.append("user")

    async def register_json(connection: object, **_: object) -> None:
        events.append("json")

    config = CockroachAsyncpgConfig(driver_features={"on_connection_create": user_hook})
    connection = AsyncMock()
    with patch(
        "sqlspec.adapters.cockroach_asyncpg.config.register_json_codecs",
        new=AsyncMock(side_effect=register_json),
        create=True,
    ) as register_mock:
        await config._init_connection(connection)
    register_mock.assert_awaited_once()
    assert events == ["json", "user"]


async def test_cockroach_asyncpg_config_init_connection_skips_json_codecs_when_disabled() -> None:
    """Disabling JSON codecs should preserve the user callback."""
    events: list[str] = []

    async def user_hook(connection: object) -> None:
        events.append("user")

    config = CockroachAsyncpgConfig(driver_features={"enable_json_codecs": False, "on_connection_create": user_hook})
    connection = AsyncMock()
    with patch(
        "sqlspec.adapters.cockroach_asyncpg.config.register_json_codecs", new_callable=AsyncMock, create=True
    ) as register_mock:
        await config._init_connection(connection)
    register_mock.assert_not_awaited()
    assert events == ["user"]


async def test_cockroach_asyncpg_init_connection_registers_pgvector_when_enabled() -> None:
    config = CockroachAsyncpgConfig(driver_features={"enable_pgvector": True})
    connection = AsyncMock()
    with (
        patch("sqlspec.adapters.cockroach_asyncpg.config.register_json_codecs", new_callable=AsyncMock, create=True),
        patch(
            "sqlspec.adapters.cockroach_asyncpg.config.register_pgvector_support", new_callable=AsyncMock, create=True
        ) as register_pgvector,
    ):
        await config._init_connection(connection)
    register_pgvector.assert_awaited_once_with(connection)


async def test_cockroach_asyncpg_init_connection_skips_pgvector_by_default() -> None:
    config = CockroachAsyncpgConfig()
    connection = AsyncMock()
    with (
        patch("sqlspec.adapters.cockroach_asyncpg.config.register_json_codecs", new_callable=AsyncMock, create=True),
        patch(
            "sqlspec.adapters.cockroach_asyncpg.config.register_pgvector_support", new_callable=AsyncMock, create=True
        ) as register_pgvector,
    ):
        await config._init_connection(connection)
    register_pgvector.assert_not_awaited()


def test_cockroach_asyncpg_provide_session_uses_lazy_lambda() -> None:
    config = CockroachAsyncpgConfig()
    session_config = config.provide_session()._statement_config
    assert callable(session_config)


def test_cockroach_asyncpg_provide_session_reflects_post_construction_dialect_change() -> None:
    config = CockroachAsyncpgConfig()
    context = config.provide_session()
    config.statement_config = StatementConfig(dialect="pgvector")
    session_config = context._statement_config
    assert callable(session_config)
    assert session_config().dialect == "pgvector"


def test_cockroach_asyncpg_driver_features_typed_dict_accepts_retry_features() -> None:
    """TypedDict should accept all retry-related features."""
    features: CockroachAsyncpgDriverFeatures = {
        "enable_auto_retry": True,
        "max_retries": 5,
        "retry_delay_base_ms": 50.0,
        "retry_delay_max_ms": 3000.0,
        "enable_retry_logging": True,
    }
    assert features["enable_auto_retry"] is True
    assert features["max_retries"] == 5


def test_cockroach_asyncpg_driver_features_typed_dict_accepts_follower_read_features() -> None:
    """TypedDict should accept follower read features."""
    features: CockroachAsyncpgDriverFeatures = {"enable_follower_reads": True, "default_staleness": "'-5s'"}
    assert features["enable_follower_reads"] is True
    assert features["default_staleness"] == "'-5s'"


def test_cockroach_asyncpg_driver_features_typed_dict_accepts_json_features() -> None:
    """TypedDict should accept JSON codec features."""

    def serializer_fn(x: object) -> str:
        return str(x)

    def deserializer_fn(x: str) -> object:
        return x

    features: CockroachAsyncpgDriverFeatures = {
        "json_serializer": serializer_fn,
        "json_deserializer": deserializer_fn,
        "enable_json_codecs": True,
    }
    assert features["enable_json_codecs"] is True


def test_cockroach_asyncpg_driver_features_typed_dict_accepts_event_features() -> None:
    """TypedDict should accept event backend features."""
    features: CockroachAsyncpgDriverFeatures = {"enable_events": True, "events_backend": "poll_queue"}
    assert features["enable_events"] is True
    assert features["events_backend"] == "poll_queue"


async def test_create_connection_consumes_no_pool_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """A standalone connection must not be taken out of the pool."""
    sentinel = MagicMock()
    connect = AsyncMock(return_value=sentinel)
    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.asyncpg_connect", connect)
    monkeypatch.setattr(CockroachAsyncpgConfig, "_init_connection", AsyncMock())
    config = CockroachAsyncpgConfig(connection_config={"host": "localhost", "min_size": 1, "max_size": 1})

    connection = await config.create_connection()

    assert connection is sentinel
    assert config.connection_instance is None
    assert "min_size" not in connect.call_args.kwargs
    assert "max_size" not in connect.call_args.kwargs


async def test_cockroach_asyncpg_chains_user_init_with_internal_init(monkeypatch: pytest.MonkeyPatch) -> None:
    """User-supplied connection_config['init'] runs after internal codec and hook initialization."""
    events: list[str] = []

    async def internal_hook(_conn: Any) -> None:
        events.append("internal_hook")

    async def user_init(_conn: Any) -> None:
        events.append("user_init")

    sentinel = AsyncMock()
    connect = AsyncMock(return_value=sentinel)
    create_pool = AsyncMock(return_value=MagicMock())
    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.asyncpg_connect", connect)
    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.asyncpg_create_pool", create_pool)
    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.register_json_codecs", AsyncMock())

    config = CockroachAsyncpgConfig(
        connection_config={"host": "localhost", "init": user_init},
        driver_features={"on_connection_create": internal_hook},
    )

    await config.create_connection()
    assert events == ["internal_hook", "user_init"]

    events.clear()
    await config._create_pool()
    chained_init = create_pool.call_args.kwargs["init"]
    await chained_init(sentinel)
    assert events == ["internal_hook", "user_init"]


def test_build_connection_config_resolves_aliases() -> None:
    """build_connection_config should map conninfo/url to dsn, dbname/db to database, and username to user."""
    cfg = build_connection_config({
        "url": "postgresql://usr:pwd@host.internal:26257/main",
        "dbname": "override_db",
        "username": "override_usr",
    })
    assert cfg["dsn"] == "postgresql://usr:pwd@host.internal:26257/main"
    assert cfg["database"] == "override_db"
    assert cfg["user"] == "override_usr"
    assert "url" not in cfg
    assert "dbname" not in cfg
    assert "username" not in cfg


def test_cockroach_asyncpg_config_normalizes_aliases() -> None:
    """CockroachAsyncpgConfig should normalize aliases in connection_config."""
    config = CockroachAsyncpgConfig(
        connection_config={
            "conninfo": "postgresql://localhost:26257/test",
            "dbname": "target_db",
            "username": "target_user",
        }
    )
    assert config.connection_config["dsn"] == "postgresql://localhost:26257/test"
    assert config.connection_config["database"] == "target_db"
    assert config.connection_config["user"] == "target_user"
    assert "conninfo" not in config.connection_config
    assert "dbname" not in config.connection_config
    assert "username" not in config.connection_config


def test_cockroach_asyncpg_build_connection_config_cluster_and_extra() -> None:
    """build_connection_config should route cluster to server_settings.options and flatten extra."""
    cfg = build_connection_config({
        "host": "localhost",
        "cluster": "brave-hippo-42",
        "server_settings": {"application_name": "sqlspec"},
        "extra": {"statement_cache_size": 0},
    })
    assert cfg["server_settings"] == {"application_name": "sqlspec", "options": "--cluster=brave-hippo-42"}
    assert cfg["statement_cache_size"] == 0
    assert "cluster" not in cfg
    assert "extra" not in cfg


def test_cockroach_asyncpg_preserves_on_connection_create_in_driver_features() -> None:
    """CockroachAsyncpgConfig should preserve on_connection_create in driver_features."""

    async def _hook(_conn: Any) -> None:
        return None

    config = CockroachAsyncpgConfig(driver_features={"on_connection_create": _hook})
    assert config.driver_features["on_connection_create"] is _hook


def test_cockroach_asyncpg_retry_config_rejects_negative_values() -> None:
    """CockroachAsyncpgRetryConfig.from_features should reject negative values."""
    with pytest.raises(ImproperConfigurationError, match="max_retries"):
        CockroachAsyncpgRetryConfig.from_features({"max_retries": -1})
    with pytest.raises(ImproperConfigurationError, match="base_delay_ms"):
        CockroachAsyncpgRetryConfig.from_features({"retry_delay_base_ms": -5.0})
    with pytest.raises(ImproperConfigurationError, match="max_delay_ms"):
        CockroachAsyncpgRetryConfig.from_features({"retry_delay_max_ms": -10.0})


async def test_cockroach_asyncpg_follower_read_auto_transaction_commits_and_rolls_back(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Auto-started follower-read transactions must commit after read and rollback on error."""
    in_tx = False

    def _in_tx(_self: Any) -> bool:
        return in_tx

    async def _begin(_self: Any) -> None:
        nonlocal in_tx
        in_tx = True

    async def _commit(_self: Any) -> None:
        nonlocal in_tx
        in_tx = False

    async def _rollback(_self: Any) -> None:
        nonlocal in_tx
        in_tx = False

    monkeypatch.setattr(CockroachAsyncpgDriver, "_connection_in_transaction", _in_tx)
    monkeypatch.setattr(CockroachAsyncpgDriver, "begin", _begin)
    monkeypatch.setattr(CockroachAsyncpgDriver, "commit", _commit)
    monkeypatch.setattr(CockroachAsyncpgDriver, "rollback", _rollback)

    conn = MagicMock()
    conn.fetch = AsyncMock(return_value=[])
    driver = CockroachAsyncpgDriver(
        connection=conn, driver_features={"enable_follower_reads": True, "default_staleness": "'-10s'"}
    )
    stmt = SQL("SELECT 1")
    await driver.dispatch_execute(conn, stmt)
    assert in_tx is False

    conn.fetch = AsyncMock(side_effect=RuntimeError("boom"))
    with pytest.raises(RuntimeError, match="boom"):
        await driver.dispatch_execute(conn, stmt)
    assert in_tx is False


async def test_cockroach_asyncpg_adk_memory_insert_12_and_13_placeholders() -> None:
    """CockroachAsyncpgADKMemoryStore.insert_memory_entries must bind 12 or 13 placeholders inside a transaction."""
    executed: list[tuple[str, tuple[Any, ...]]] = []

    class _FakeTx:
        async def __aenter__(self) -> None:
            return None

        async def __aexit__(self, *_args: Any) -> None:
            return None

    class _FakeConn:
        def transaction(self) -> _FakeTx:
            return _FakeTx()

        async def execute(self, sql: str, *args: Any) -> str:
            executed.append((sql, args))
            return "INSERT 0 1"

    class _FakeCtx:
        async def __aenter__(self) -> _FakeConn:
            return _FakeConn()

        async def __aexit__(self, *_args: Any) -> None:
            return None

    config = CockroachAsyncpgConfig(extension_config={"adk": {"enable_memory": True}})
    monkeypatch_conn = MagicMock(return_value=_FakeCtx())
    object.__setattr__(config, "provide_connection", monkeypatch_conn)
    store = CockroachAsyncpgADKMemoryStore(config)
    entry: Any = {
        "id": "m1",
        "session_id": "s1",
        "app_name": "app",
        "user_id": "u1",
        "scope": "user",
        "event_id": "e1",
        "author": "user",
        "timestamp": "2026-01-01T00:00:00Z",
        "content_json": {},
        "content_text": "hello",
        "metadata_json": None,
        "inserted_at": "2026-01-01T00:00:00Z",
    }
    count = await store.insert_memory_entries([entry])
    assert count == 1
    assert "$12" in executed[0][0]
    assert "$13" not in executed[0][0]
    assert len(executed[0][1]) == 12

    executed.clear()
    config_with_owner = CockroachAsyncpgConfig(
        extension_config={"adk": {"enable_memory": True, "owner_id_column": "tenant_id UUID"}}
    )
    object.__setattr__(config_with_owner, "provide_connection", monkeypatch_conn)
    store_with_owner = CockroachAsyncpgADKMemoryStore(config_with_owner)
    count_owner = await store_with_owner.insert_memory_entries([entry], owner_id="t1")
    assert count_owner == 1
    assert "$13" in executed[0][0]
    assert len(executed[0][1]) == 13


async def test_cockroach_asyncpg_adk_locality_validation_and_schema_qualified_ddl() -> None:
    """ADK and Litestar stores must validate LOCALITY clauses and sanitize schema-qualified index names."""
    bad_config = CockroachAsyncpgConfig(extension_config={"adk": {"table_locality": "GLOBAL; DROP TABLE users"}})
    bad_store = CockroachAsyncpgADKStore(bad_config)
    with pytest.raises(ImproperConfigurationError, match="LOCALITY"):
        await bad_store._sessions_table_ddl()

    good_config = CockroachAsyncpgConfig(extension_config={"adk": {"table_locality": "REGIONAL BY ROW AS region"}})
    adk_store = CockroachAsyncpgADKStore(good_config)
    adk_store._session_table = "tenant_a.adk_sessions"
    ddl = await adk_store._sessions_table_ddl()
    assert "idx_tenant_a_adk_sessions_app_user" in ddl
    assert "LOCALITY REGIONAL BY ROW AS region" in ddl

    litestar_store = CockroachAsyncpgStore(good_config)
    litestar_store._table_name = "tenant_a.litestar_sessions"
    assert "idx_tenant_a_litestar_sessions_expires_at" in litestar_store._table_ddl()


async def test_cockroach_asyncpg_follower_read_only_for_readonly_statements() -> None:
    """CockroachAsyncpgDriver should not begin follower-read transactions for modifying operations."""
    in_tx = False

    async def _in_tx() -> bool:
        return in_tx

    async def _begin(self: Any) -> None:
        nonlocal in_tx
        in_tx = True

    with (
        patch.object(CockroachAsyncpgDriver, "_connection_in_transaction", _in_tx),
        patch.object(CockroachAsyncpgDriver, "begin", _begin),
    ):
        conn = MagicMock()
        conn.fetch = AsyncMock(return_value=[])
        driver = CockroachAsyncpgDriver(
            connection=conn, driver_features={"enable_follower_reads": True, "default_staleness": "'-10s'"}
        )
        modifying_stmt = SQL("INSERT INTO users (name) VALUES ('alice') RETURNING id")
        await driver.dispatch_execute(conn, modifying_stmt)
        assert in_tx is False


async def test_cockroach_asyncpg_begin_follower_read_failure_handling() -> None:
    """Failing SET TRANSACTION in begin() must rollback and raise mapped exception."""
    conn = MagicMock()
    conn.is_in_transaction.return_value = False
    tx = AsyncMock()
    conn.transaction.return_value = tx
    conn.execute = AsyncMock(side_effect=RuntimeError("syntax error in staleness"))

    driver = CockroachAsyncpgDriver(
        connection=conn, driver_features={"enable_follower_reads": True, "default_staleness": "'-10s'"}
    )
    with pytest.raises(Exception):
        await driver.begin()
    assert driver._transaction is None
    tx.rollback.assert_awaited_once()


async def test_cockroach_asyncpg_select_stream_follower_reads() -> None:
    """select_stream on a SELECT query with follower reads emits the staleness clause and closes."""
    executed_statements: list[str] = []
    conn = MagicMock()
    conn.is_in_transaction.return_value = False
    tx = AsyncMock()
    conn.transaction.return_value = tx

    async def fake_execute(query: str, *args: Any, **kwargs: Any) -> str:
        executed_statements.append(query)
        return "OK"

    conn.execute = AsyncMock(side_effect=fake_execute)

    cursor_mock = AsyncMock()
    cursor_mock.fetch = AsyncMock(side_effect=[[{"id": 1}], []])
    conn.cursor = AsyncMock(return_value=cursor_mock)

    driver = CockroachAsyncpgDriver(
        connection=conn, driver_features={"enable_follower_reads": True, "default_staleness": "'-10s'"}
    )
    stream = driver.dispatch_select_stream(SQL("SELECT id FROM users"), chunk_size=10)
    assert stream is not None
    rows = [row async for row in stream]
    assert rows == [{"id": 1}]
    assert any("AS OF SYSTEM TIME '-10s'" in s for s in executed_statements)
    tx.commit.assert_awaited()


async def test_cockroach_asyncpg_get_columns_and_indexes_by_table() -> None:
    """CockroachAsyncpgDataDictionary executes by_table query when table is specified."""
    from sqlspec.adapters.cockroach_asyncpg.data_dictionary import CockroachAsyncpgDataDictionary

    calls: list[tuple[Any, dict[str, Any]]] = []
    driver = MagicMock()

    async def fake_select(query: Any, **kwargs: Any) -> list[Any]:
        calls.append((query, kwargs))
        return []

    driver.select = AsyncMock(side_effect=fake_select)
    dd = CockroachAsyncpgDataDictionary()

    await dd.get_columns(driver, table="users", schema=None)
    assert len(calls) == 1
    assert calls[0][1]["table_name"] == "users"
    assert calls[0][1]["schema_name"] is None

    calls.clear()
    await dd.get_indexes(driver, table="users", schema=None)
    assert len(calls) == 1
    assert calls[0][1]["table_name"] == "users"
    assert calls[0][1]["schema_name"] is None


def test_cockroach_asyncpg_data_dictionary_asyncpg_isolation_and_driver_caching() -> None:
    """CockroachAsyncpgDataDictionary stays independent of the asyncpg adapter and is cached per driver."""
    driver = CockroachAsyncpgDriver(connection=cast("Any", MagicMock()))
    first_dd = driver.data_dictionary
    assert isinstance(first_dd, CockroachAsyncpgDataDictionary)
    assert driver.data_dictionary is first_dd


async def test_cockroach_asyncpg_cache_hit_with_cursor() -> None:
    """CockroachAsyncpgDriver executes cached queries directly on connection via _execute_cache_hit."""
    conn = MagicMock()
    conn.fetch = AsyncMock(return_value=[{"val": 42}])
    conn.execute = AsyncMock(return_value="UPDATE 1")

    driver = CockroachAsyncpgDriver(cast("Any", conn))
    res1 = await driver.execute("SELECT 42")
    assert res1.data == [{"val": 42}]

    res2 = await driver.execute("SELECT 42")
    assert res2.data == [{"val": 42}]
    assert conn.fetch.call_count == 2

    upd1 = await driver.execute("UPDATE t SET x = 1")
    assert upd1.rows_affected == 1

    upd2 = await driver.execute("UPDATE t SET x = 1")
    assert upd2.rows_affected == 1
    assert conn.execute.call_count == 2


def test_cockroach_asyncpg_connection_config_forwards_timeouts_to_server_settings() -> None:
    """Timeout and buffer options validate as non-negative int milliseconds and move into server_settings."""
    annotations = CockroachAsyncpgConnectionConfig.__annotations__
    assert annotations["statement_timeout"] == NotRequired[int]
    assert annotations["idle_in_transaction_session_timeout"] == NotRequired[int]
    assert annotations["results_buffer_size"] == NotRequired[int]

    built = build_connection_config({
        "dsn": "postgresql://localhost:26257/defaultdb",
        "results_buffer_size": 4096,
        "statement_timeout": 2500,
        "idle_in_transaction_session_timeout": 0,
    })
    assert "results_buffer_size" not in built
    assert "statement_timeout" not in built
    assert "idle_in_transaction_session_timeout" not in built
    assert built["server_settings"] == {
        "results_buffer_size": "4096",
        "statement_timeout": "2500",
        "idle_in_transaction_session_timeout": "0",
    }

    for key in ("results_buffer_size", "statement_timeout", "idle_in_transaction_session_timeout"):
        for invalid in (-1, True, False, 1.5, "2500"):
            with pytest.raises(ImproperConfigurationError, match=key):
                build_connection_config({key: invalid})
        unset_built = build_connection_config({key: None})
        assert key not in unset_built
        assert "server_settings" not in unset_built


async def test_cockroach_asyncpg_create_pool_does_not_leak_server_setting_timeouts() -> None:
    """Pool creation passes timeout settings inside server_settings rather than top-level asyncpg kwargs."""
    pool = object()
    config = CockroachAsyncpgConfig(
        connection_config={
            "host": "localhost",
            "statement_timeout": 2500,
            "idle_in_transaction_session_timeout": 5000,
            "results_buffer_size": 8192,
        }
    )
    with patch(
        "sqlspec.adapters.cockroach_asyncpg.config.asyncpg_create_pool", new=AsyncMock(return_value=pool)
    ) as mock:
        await config._create_pool()

    assert mock.await_args is not None
    kwargs = mock.await_args.kwargs
    assert "statement_timeout" not in kwargs
    assert "idle_in_transaction_session_timeout" not in kwargs
    assert "results_buffer_size" not in kwargs
    assert kwargs["server_settings"] == {
        "results_buffer_size": "8192",
        "statement_timeout": "2500",
        "idle_in_transaction_session_timeout": "5000",
    }


def test_cockroach_asyncpg_localizes_core_helpers() -> None:
    """CockroachAsyncpgConfig and driver use localized cockroach_asyncpg.core helpers rather than asyncpg.core."""
    from sqlspec.adapters.asyncpg import core as asyncpg_core
    from sqlspec.adapters.cockroach_asyncpg import config as cockroach_config
    from sqlspec.adapters.cockroach_asyncpg import core as cockroach_core
    from sqlspec.adapters.cockroach_asyncpg import driver as cockroach_driver

    assert cockroach_config.default_statement_config is cockroach_core.default_statement_config
    assert cockroach_config.default_statement_config is not asyncpg_core.default_statement_config
    assert cockroach_config.register_json_codecs is cockroach_core.register_json_codecs
    assert cockroach_config.register_pgvector_support is cockroach_core.register_pgvector_support
    assert cockroach_driver.driver_profile is cockroach_core.driver_profile
    assert cockroach_driver.driver_profile is not asyncpg_core.driver_profile


async def test_cockroach_asyncpg_litestar_store_uses_fetch_without_fetchrow() -> None:
    """CockroachAsyncpgStore queries via _fetch_one / conn.fetch without requiring fetchrow."""
    from datetime import UTC, datetime, timedelta

    expires = datetime.now(UTC) + timedelta(minutes=5)
    conn = MagicMock(spec=["fetch", "execute"])
    conn.fetch = AsyncMock(
        side_effect=[[{"data": b"payload", "expires_at": expires}], [{"?column?": 1}], [{"expires_at": expires}]]
    )
    conn.execute = AsyncMock(return_value="UPDATE 1")

    class _Ctx:
        async def __aenter__(self) -> Any:
            return conn

        async def __aexit__(self, *_args: Any) -> None:
            return None

    config = CockroachAsyncpgConfig(connection_config={"dsn": "postgresql://localhost:26257/db"})
    with patch.object(config, "provide_connection", return_value=_Ctx()):
        store = CockroachAsyncpgStore(config)
        assert await store.get("sess-1", renew_for=60) == b"payload"
        assert await store.exists("sess-1") is True
        remaining = await store.expires_in("sess-1")
        assert remaining is not None and remaining > 0
    assert conn.fetch.await_count == 3


async def test_cockroach_asyncpg_execute_native_storage_under_active_exception() -> None:
    """_execute_native_storage inside active except block does not pollute pending exception."""
    conn = MagicMock()
    conn.fetch = AsyncMock(return_value=[{"rows": 1}])
    driver = CockroachAsyncpgDriver(cast("Any", conn))

    try:
        raise ValueError("outer error")
    except ValueError:
        rows = await driver._execute_native_storage("SELECT 1", [])
        assert rows == [{"rows": 1}]


@pytest.mark.parametrize("shorthand", [True, "default", "rls"])
def test_tenant_shorthand_and_facade(shorthand: Any) -> None:
    from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgRLSStrategy
    from sqlspec.adapters.cockroach_asyncpg.tenant import CockroachAsyncpgRLSStrategy as Implementation

    config = CockroachAsyncpgConfig(driver_features={"tenant_strategy": shorthand})
    assert isinstance(config.driver_features["tenant_strategy"], CockroachAsyncpgRLSStrategy)
    assert config.driver_features["pooler_mode"] == "session"
    assert CockroachAsyncpgRLSStrategy is Implementation


@pytest.mark.parametrize("disabled", [False, None])
def test_tenant_disabled_preserves_pooler_mode(disabled: Any) -> None:
    config = CockroachAsyncpgConfig(driver_features={"tenant_strategy": disabled, "pooler_mode": "transaction"})
    assert config.driver_features["tenant_strategy"] is None
    assert config.driver_features["pooler_mode"] == "transaction"


@pytest.mark.parametrize("mode", ["transaction", "statement", "auto"])
def test_tenant_rejects_non_session_pooler(mode: str) -> None:
    with pytest.raises(ImproperConfigurationError, match="session"):
        CockroachAsyncpgConfig(driver_features={"tenant_strategy": True, "pooler_mode": mode})


@pytest.mark.parametrize(
    "kwargs",
    [
        {"variable_keys": {"region": "APP.CURRENT_TENANT_ID"}},
        {"variable_keys": {"region": "app.scope", "role": "APP.SCOPE"}},
        {"variable_keys": {"schema": "search_path"}, "schema_resolver": lambda _: "tenant_a"},
    ],
)
def test_tenant_constructor_rejects_owned_target_collision(kwargs: dict[str, Any]) -> None:
    from sqlspec.adapters.cockroach_asyncpg.tenant import CockroachAsyncpgRLSStrategy

    with pytest.raises(ImproperConfigurationError):
        CockroachAsyncpgRLSStrategy(**kwargs)


@pytest.mark.parametrize("provider", ["provide_session", "provide_connection"])
@pytest.mark.parametrize("cleanup_failure", [False, True])
async def test_tenant_provider_applies_structural_strategy_and_disposes(provider: str, cleanup_failure: bool) -> None:
    from dataclasses import dataclass

    from sqlspec.core.tenant import TenantLeaseState
    from sqlspec.exceptions import TenantCleanupError
    from sqlspec.utils.tenant import TenantContext, TenantContextPayload

    calls: list[str] = []

    @dataclass
    class Strategy:
        label: str

        async def checkout(self, connection: Any, payload: TenantContextPayload) -> TenantLeaseState:
            calls.append("checkout:" + payload.tenant_id)
            return TenantLeaseState(payload)

        async def checkin(self, connection: Any, state: TenantLeaseState) -> None:
            calls.append("checkin:" + state.payload.tenant_id)
            if cleanup_failure:
                raise RuntimeError("reset")

    connection = MagicMock()
    connection.is_in_transaction.return_value = True
    connection.execute = AsyncMock(side_effect=lambda *args: calls.append("rollback"))
    connection.terminate.side_effect = lambda: calls.append("terminate")
    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=connection)
    pool.release = AsyncMock(side_effect=lambda conn, **_kwargs: calls.append("release"))
    strategy = Strategy("custom")
    config = CockroachAsyncpgConfig(connection_instance=pool, driver_features={"tenant_strategy": strategy})
    assert config.driver_features["tenant_strategy"] is strategy

    async def invoke() -> None:
        with TenantContext.scope("a"):
            async with getattr(config, provider)():
                pass

    if cleanup_failure:
        with pytest.raises(TenantCleanupError):
            await invoke()
        assert calls == ["checkout:a", "rollback", "checkin:a", "terminate", "release"]
    else:
        await invoke()
        assert calls == ["checkout:a", "rollback", "checkin:a", "release"]


@pytest.mark.parametrize("provider", ["provide_session", "provide_connection"])
async def test_tenant_missing_context_never_acquires(provider: str) -> None:
    from sqlspec.exceptions import TenantContextError

    pool = MagicMock()
    pool.acquire = AsyncMock()
    config = CockroachAsyncpgConfig(connection_instance=pool, driver_features={"tenant_strategy": True})
    with pytest.raises(TenantContextError):
        async with getattr(config, provider)():
            pass
    pool.acquire.assert_not_called()
    with pytest.raises(ImproperConfigurationError):
        await config.create_connection()


async def test_tenant_disposal_tolerates_an_already_terminated_proxy() -> None:
    from asyncpg import InterfaceError

    from sqlspec.core.tenant import TenantLeaseState
    from sqlspec.exceptions import TenantCleanupError
    from sqlspec.utils.tenant import TenantContext, TenantContextPayload

    class Strategy:
        async def checkout(self, connection: Any, payload: TenantContextPayload) -> TenantLeaseState:
            return TenantLeaseState(payload)

        async def checkin(self, connection: Any, state: TenantLeaseState) -> None:
            raise RuntimeError("reset")

    connection = MagicMock()
    connection.is_in_transaction.return_value = False
    connection.terminate.side_effect = InterfaceError("already released")
    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=connection)
    pool.release = AsyncMock()
    config = CockroachAsyncpgConfig(connection_instance=pool, driver_features={"tenant_strategy": Strategy()})
    with TenantContext.scope("a"), pytest.raises(TenantCleanupError):
        async with config.provide_connection():
            pass
    pool.release.assert_awaited_once()
    assert pool.release.call_args.args == (connection,)
    assert pool.release.call_args.kwargs["timeout"] > 0


@pytest.mark.parametrize("stage", ["statement", "prepare"])
async def test_tenant_session_entry_failure_releases_once(stage: str) -> None:
    from sqlspec.adapters.cockroach_asyncpg import CockroachAsyncpgSessionContext

    error = RuntimeError(stage)
    connection = MagicMock()
    release = AsyncMock()

    def statement() -> Any:
        if stage == "statement":
            raise error
        return CockroachAsyncpgConfig().statement_config

    def prepare(driver: Any) -> Any:
        raise error

    context = CockroachAsyncpgSessionContext(
        acquire_connection=AsyncMock(return_value=connection),
        release_connection=release,
        statement_config=statement,
        driver_features={},
        prepare_driver=prepare,
    )
    with pytest.raises(RuntimeError) as raised:
        async with context:
            pass
    assert raised.value is error
    release.assert_awaited_once()
    assert release.call_args.args == (connection,)
    assert release.call_args.kwargs["exc_val"] is error


@pytest.mark.parametrize("source", ["init", "setup"])
def test_cockroach_asyncpg_tenant_pool_callbacks_require_baseline(source: str) -> None:
    with pytest.raises(ImproperConfigurationError, match="tenant_session_baseline"):
        CockroachAsyncpgConfig(connection_config={source: object()}, driver_features={"tenant_strategy": True})
    cfg = CockroachAsyncpgConfig(
        connection_config={source: object()},
        driver_features={"tenant_strategy": True, "tenant_session_baseline": {"timezone": "UTC"}},
    )
    assert cfg.driver_features["tenant_session_baseline"] == {"timezone": "UTC"}


def test_cockroach_asyncpg_tenant_on_connection_create_defaults_baseline_and_has_local_module() -> None:
    async def hook(_conn: Any) -> None:
        return None

    cfg = CockroachAsyncpgConfig(driver_features={"tenant_strategy": True, "on_connection_create": hook})
    assert cfg.driver_features["tenant_session_baseline"] == {}
    assert CockroachAsyncpgConfig.tenant_lease_type is CockroachAsyncpgTenantLease
    assert CockroachAsyncpgRLSStrategy.__module__ == "sqlspec.adapters.cockroach_asyncpg.tenant"
    assert CockroachAsyncpgTenantLease.__module__ == "sqlspec.adapters.cockroach_asyncpg.tenant"


@pytest.mark.parametrize("config_type", [CockroachAsyncpgConfig])
def test_replicas_true_selects_single_pool_follower_reads(config_type: Any) -> None:
    config = config_type(replicas=True)
    assert not config.has_replicas
    assert config.supports_read_routing
    assert config.driver_features["enable_follower_reads"] is True
    assert config.driver_features["default_staleness"] == "follower_read_timestamp()"


async def test_provide_session_detaches_driver_on_exit() -> None:
    connection = AsyncMock()
    connection.is_in_transaction = lambda: False
    pool = AsyncMock()
    pool.acquire.return_value = connection
    config = CockroachAsyncpgConfig(connection_instance=cast("Any", pool))
    async with config.provide_session() as session:
        assert session.connection is connection
    assert session.connection is _CLOSED_CONNECTION


def test_cockroach_asyncpg_derive_pool_overrides_dsn_and_aliases() -> None:
    """Derived replica configs replace primary DSN, database, and user aliases cleanly."""
    primary = CockroachAsyncpgConfig(
        connection_config={"dsn": "postgresql://primary:26257/rw", "database": "rw_db", "user": "rw_user"}
    )
    derived = primary.derive_pool(url="postgresql://replica:26257/ro", dbname="ro_db", username="ro_user")
    assert derived.connection_config["dsn"] == "postgresql://replica:26257/ro"
    assert "url" not in derived.connection_config
    assert derived.connection_config["database"] == "ro_db"
    assert derived.connection_config["user"] == "ro_user"


@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
async def test_cockroach_asyncpg_replica_connection_rollback_error_handling(body_raises: bool) -> None:
    """Caller exceptions are preserved if cleanup rollback fails; clean exits propagate rollback failure."""
    connection = object()
    session = AsyncMock()
    session.connection = connection
    session.begin = AsyncMock()
    session.rollback = AsyncMock(side_effect=RuntimeError("rollback boom"))

    class _FakeSessionCtx:
        async def __aenter__(self) -> Any:
            return session

        async def __aexit__(self, *args: Any) -> None:
            return None

    config = CockroachAsyncpgConfig(connection_config={"dsn": "postgresql://localhost:26257/db"})
    expected_exc = ValueError if body_raises else RuntimeError
    with pytest.raises(expected_exc, match="body boom" if body_raises else "rollback boom"):
        async with config._replica_connection(_FakeSessionCtx()) as conn:  # pyright: ignore[reportPrivateUsage]
            assert conn is connection
            if body_raises:
                raise ValueError("body boom")


@pytest.mark.parametrize("failure_stage", ["pool", "acquire"])
async def test_cockroach_asyncpg_read_replica_failover_maps_driver_errors(
    failure_stage: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """CockroachAsyncpg pool creation and acquire errors map to DatabaseConnectionError for replica failover."""

    class _FakeTx:
        def __init__(self, conn: "_GoodConn") -> None:
            self._conn = conn

        async def start(self) -> None:
            self._conn._in_tx = True

        async def commit(self) -> None:
            self._conn._in_tx = False

        async def rollback(self) -> None:
            self._conn._in_tx = False

    class _GoodConn:
        def __init__(self) -> None:
            self._in_tx = False

        def is_in_transaction(self) -> bool:
            return self._in_tx

        def transaction(self) -> _FakeTx:
            return _FakeTx(self)

        async def execute(self, query: str, *args: Any) -> str:
            _ = query, args
            return "OK"

    good_conn = _GoodConn()
    good_pool = AsyncMock()
    good_pool.acquire = AsyncMock(return_value=good_conn)
    good_pool.release = AsyncMock()
    bad_pool = AsyncMock()
    bad_pool.acquire = AsyncMock(side_effect=asyncpg.InterfaceError("closed"))

    async def fake_create_pool(**kwargs: Any) -> Any:
        if "bad" in str(kwargs.get("dsn", "")):
            if failure_stage == "pool":
                raise asyncpg.CannotConnectNowError("replica unavailable")
            return bad_pool
        return good_pool

    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.asyncpg_create_pool", fake_create_pool)
    config = CockroachAsyncpgConfig(
        connection_config={"dsn": "postgresql://primary:26257/db"},
        replicas=["postgresql://bad:26257/db", "postgresql://good:26257/db"],
    )
    async with config.provide_replica_connection() as conn:
        assert conn is good_conn
    async with config.provide_replica_session() as reader:
        assert reader.connection is good_conn


def test_cockroach_asyncpg_replica_and_dsn_override_clear_inherited_endpoints() -> None:
    """String replicas and dsn overrides drop inherited field-based primary endpoints."""
    primary = CockroachAsyncpgConfig(
        connection_config={"host": "primary", "port": 26257, "database": "rw", "user": "u", "password": "pw"},
        replicas=["postgresql://ro:ropw@replica:26258/ro_db"],
    )
    derived = primary.derive_pool(dsn="postgresql://ro:ropw@replica:26258/ro_db")
    replica = primary.replica_groups["default"].configs[0]

    parse_args = asyncpg.connect_utils._parse_connect_arguments  # type: ignore[attr-defined]
    parse_defaults: dict[str, Any] = dict.fromkeys(inspect.signature(parse_args).parameters)
    parse_defaults.update({
        "statement_cache_size": 100,
        "max_cached_statement_lifetime": 300,
        "max_cacheable_statement_size": 307200,
    })
    for cfg in (derived, replica):
        assert cfg.connection_config["dsn"] == "postgresql://ro:ropw@replica:26258/ro_db"
        for stale_key in ("host", "port", "database", "user", "password"):
            assert stale_key not in cfg.connection_config
        addrs, params, _ = parse_args(**{**parse_defaults, **build_connection_config(cfg.connection_config)})
        assert addrs == [("replica", 26258)]
        assert params.database == "ro_db"
        assert params.user == "ro"


async def test_cockroach_asyncpg_none_filtering_timeout_scheme_and_derived_port(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """cockroach_asyncpg filters None, maps connect_timeout, rewrites cockroachdb://, and preserves DSN port."""
    built = build_connection_config({
        "dsn": None,
        "url": "cockroachdb://u:p@h1:26257/db",
        "connect_timeout": 4.0,
        "application_name": None,
        "default_transaction_use_follower_reads": None,
        "results_buffer_size": None,
        "statement_timeout": None,
        "idle_in_transaction_session_timeout": None,
    })
    assert built["dsn"] == "postgresql://u:p@h1:26257/db"
    assert built["timeout"] == 4.0
    assert "connect_timeout" not in built
    assert "server_settings" not in built

    derived = CockroachAsyncpgConfig(connection_config={"dsn": "postgresql://u:p@h1:26257/db"}).derive_pool(host="h2")
    assert derived.connection_config["port"] == 26257

    captured_connect: dict[str, Any] = {}
    captured_pool: dict[str, Any] = {}

    async def fake_connect(**kwargs: Any) -> Any:
        captured_connect.update(kwargs)
        return AsyncMock()

    async def fake_create_pool(**kwargs: Any) -> Any:
        captured_pool.update(kwargs)
        return MagicMock()

    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.asyncpg_connect", fake_connect)
    monkeypatch.setattr("sqlspec.adapters.cockroach_asyncpg.config.asyncpg_create_pool", fake_create_pool)
    monkeypatch.setattr(CockroachAsyncpgConfig, "_init_connection", AsyncMock())
    cfg = CockroachAsyncpgConfig(
        connection_config={"host": "h1", "statement_cache_size": None, "extra": {"init_size": 1}}
    )
    await cfg.create_connection()
    await cfg._create_pool()
    assert "statement_cache_size" not in captured_connect
    assert "statement_cache_size" not in captured_pool
    assert "init_size" not in captured_connect


def test_cockroach_asyncpg_inherits_base_provide_pool() -> None:
    """CockroachAsyncpgConfig inherits the locked AsyncDatabaseConfig.provide_pool implementation."""
    assert CockroachAsyncpgConfig.provide_pool is AsyncDatabaseConfig.provide_pool


def test_cockroach_asyncpg_cluster_precedence_and_non_string_rejection() -> None:
    """Cluster updates replace prior --cluster= flags, top-level keys beat server_settings, and non-strings fail."""
    primary = CockroachAsyncpgConfig(
        connection_config={
            "host": "h1",
            "cluster": "old-cluster",
            "application_name": "app-top",
            "default_transaction_use_follower_reads": True,
            "server_settings": {
                "application_name": "app-nested",
                "default_transaction_use_follower_reads": "off",
                "options": "-c lock_timeout=100 --cluster=stale",
            },
        }
    )
    assert primary.connection_config["server_settings"]["application_name"] == "app-top"
    assert primary.connection_config["server_settings"]["default_transaction_use_follower_reads"] == "on"
    assert primary.connection_config["server_settings"]["options"] == "-c lock_timeout=100 --cluster=old-cluster"

    derived = primary.derive_pool(cluster="new-cluster")
    assert derived.connection_config["server_settings"]["options"] == "-c lock_timeout=100 --cluster=new-cluster"
    assert "init_size" in CockroachAsyncpgPoolConfig.__annotations__


@pytest.mark.parametrize("bad_cluster", [True, False, 123])
def test_cockroach_asyncpg_rejects_non_string_cluster(bad_cluster: Any) -> None:
    """Non-string cluster values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="cluster must be a string"):
        build_connection_config({"cluster": bad_cluster})


def test_cockroach_asyncpg_derive_pool_extra_dsn_none_and_multihost_ports() -> None:
    """derive_pool handles extra DSN/timeout overrides, dsn=None, and multi-host port reconciliation."""
    primary = CockroachAsyncpgConfig(
        connection_config={"host": ["h1", "h2"], "port": [26257, 26258], "user": "u", "database": "d", "timeout": 9.0}
    )
    single_child = primary.derive_pool(host="h3")
    assert single_child.connection_config["host"] == "h3"
    assert "port" not in single_child.connection_config

    timeout_child = primary.derive_pool(extra={"connect_timeout": 3.0})
    assert timeout_child.connection_config["timeout"] == 3.0

    none_dsn_child = primary.derive_pool(dsn=None)
    assert none_dsn_child.connection_config["user"] == "u"
    assert none_dsn_child.connection_config["database"] == "d"

    dsn_child = primary.derive_pool(extra={"dsn": "cockroachdb://reader/ro"})
    assert dsn_child.connection_config["dsn"] == "postgresql://reader/ro"
    assert "host" not in dsn_child.connection_config
    assert "port" not in dsn_child.connection_config
    assert "user" not in dsn_child.connection_config

    top_dsn_child = primary.derive_pool(
        dsn="cockroachdb://user@reader/ro", extra={"host": "stale_extra", "dbname": "stale_db", "command_timeout": 12.0}
    )
    assert top_dsn_child.connection_config["dsn"] == "postgresql://user@reader/ro"
    assert top_dsn_child.connection_config["command_timeout"] == 12.0
    assert "host" not in top_dsn_child.connection_config
    assert "database" not in top_dsn_child.connection_config
