"""Asyncmy configuration tests covering statement config builders."""

import asyncio
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import asyncmy
import pytest

import sqlspec.adapters.asyncmy.config as asyncmy_config_module
from sqlspec.adapters.asyncmy._typing import AsyncmyDictCursor, AsyncmyRawCursor
from sqlspec.adapters.asyncmy.config import (
    AsyncmyConfig,
    AsyncmyDriverFeatures,
    AsyncmyPoolParams,
    AsyncmySessionContext,
    _pool_config,
    _split_pool_config,
    build_connection_config,
)
from sqlspec.adapters.asyncmy.core import build_statement_config, default_statement_config
from sqlspec.config import AsyncDatabaseConfig
from sqlspec.core import StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, OperationalError


def test_build_default_statement_config_custom_serializers() -> None:
    """Custom serializers should propagate into the parameter configuration."""

    def serializer(_: object) -> str:
        return "serialized"

    def deserializer(_: str) -> object:
        return {"value": "deserialized"}

    statement_config = build_statement_config(json_serializer=serializer, json_deserializer=deserializer)

    parameter_config = statement_config.parameter_config
    assert parameter_config.json_serializer is serializer
    assert parameter_config.json_deserializer is deserializer


def test_asyncmy_config_applies_driver_feature_serializers() -> None:
    """Driver features should mutate the Asyncmy statement configuration."""

    def serializer(_: object) -> str:
        return "feature"

    def deserializer(_: str) -> object:
        return {"feature": True}

    config = AsyncmyConfig(driver_features={"json_serializer": serializer, "json_deserializer": deserializer})

    parameter_config = config.statement_config.parameter_config
    assert parameter_config.json_serializer is serializer
    assert parameter_config.json_deserializer is deserializer


def test_asyncmy_connection_params_type_modern_driver_options() -> None:
    """Typed connection params should include current asyncmy connection options."""
    from sqlspec.adapters.asyncmy.config import AsyncmyConnectionParams

    expected_options = {
        "auth_plugin_map",
        "binary_prefix",
        "client_flag",
        "conv",
        "cursor_cls",
        "db",
        "max_allowed_packet",
        "program_name",
        "read_timeout",
        "server_public_key",
        "use_unicode",
    }

    assert expected_options <= set(AsyncmyConnectionParams.__annotations__)
    assert "cursor_class" in AsyncmyConnectionParams.__annotations__


def test_asyncmy_cursor_cls_is_canonical_and_cursor_class_is_compatibility_alias() -> None:
    """The legacy cursor_class key should normalize to upstream cursor_cls."""
    config = AsyncmyConfig(connection_config={"cursor_class": AsyncmyDictCursor})

    assert config.connection_config["cursor_cls"] is AsyncmyDictCursor
    assert "cursor_class" not in config.connection_config


def test_asyncmy_cursor_cls_and_cursor_class_conflict_raises() -> None:
    """Conflicting cursor aliases should not silently choose one."""
    with pytest.raises(ImproperConfigurationError, match="cursor_cls"):
        AsyncmyConfig(connection_config={"cursor_cls": object, "cursor_class": AsyncmyDictCursor})


@pytest.mark.parametrize(
    ("connection_config", "enabled"),
    [
        ({}, False),
        ({"local_infile": False}, False),
        ({"allow_local_infile": False}, False),
        ({"local_infile": False, "allow_local_infile": False}, False),
        ({"local_infile": True}, True),
        ({"allow_local_infile": True}, True),
        ({"local_infile": True, "allow_local_infile": False}, True),
        ({"local_infile": False, "allow_local_infile": True}, True),
        ({"local_infile": True, "allow_local_infile": True}, True),
    ],
)
def test_local_infile_aliases_enable_native_bulk(connection_config: dict[str, bool], enabled: bool) -> None:
    config = AsyncmyConfig(connection_config=connection_config)
    assert config.connection_config["local_infile"] is enabled
    assert "allow_local_infile" not in config.connection_config
    assert config.driver_features["enable_local_infile_bulk_load"] is enabled


@pytest.mark.parametrize("flag", ["local_infile", "allow_local_infile"])
def test_local_infile_explicit_bulk_disable(flag: str) -> None:
    config = AsyncmyConfig(connection_config={flag: True}, driver_features={"enable_local_infile_bulk_load": False})
    assert config.connection_config["local_infile"] is True
    assert config.driver_features["enable_local_infile_bulk_load"] is False


@pytest.mark.parametrize("connection_config", [{}, {"local_infile": False}, {"allow_local_infile": False}])
def test_bulk_load_requires_connection_opt_in(connection_config: dict[str, bool]) -> None:
    with pytest.raises(ImproperConfigurationError, match="local_infile=True"):
        AsyncmyConfig(connection_config=connection_config, driver_features={"enable_local_infile_bulk_load": True})


async def test_asyncmy_create_pool_normalizes_connection_and_pool_kwargs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool-only and SQLSpec-only settings should not leak into asyncmy connection kwargs."""
    import sqlspec.adapters.asyncmy.config as config_mod

    captured_connection_kwargs: dict[str, Any] = {}
    captured_pool_kwargs: dict[str, Any] = {}
    auth_plugin_map = {"mysql_clear_password": object}
    conv = {str: str}
    ssl_config = {"ca": "/tmp/ca.pem", "check_hostname": True}

    async def fake_create_pool(
        *, minsize: int = 1, maxsize: int = 10, echo: bool = False, pool_recycle: int = 3600, **kwargs: Any
    ) -> object:
        captured_pool_kwargs.update({
            "minsize": minsize,
            "maxsize": maxsize,
            "echo": echo,
            "pool_recycle": pool_recycle,
        })
        captured_connection_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(config_mod.asyncmy, "create_pool", fake_create_pool)

    config = AsyncmyConfig(
        connection_config={
            "allow_local_infile": True,
            "auth_plugin_map": auth_plugin_map,
            "charset": "utf8mb4",
            "conv": conv,
            "cursor_class": AsyncmyDictCursor,
            "db": "legacy_db",
            "echo": True,
            "local_infile": True,
            "maxsize": 8,
            "minsize": 2,
            "pool_recycle": 120,
            "read_timeout": 5.5,
            "ssl": ssl_config,
        }
    )

    await config._create_pool()  # pyright: ignore[reportPrivateUsage]

    assert captured_pool_kwargs == {"minsize": 2, "maxsize": 8, "echo": True, "pool_recycle": 120}
    assert captured_connection_kwargs["auth_plugin_map"] is auth_plugin_map
    assert captured_connection_kwargs["charset"] == "utf8mb4"
    assert captured_connection_kwargs["conv"] is conv
    assert captured_connection_kwargs["cursor_cls"] is AsyncmyDictCursor
    assert captured_connection_kwargs["database"] == "legacy_db"
    assert "db" not in captured_connection_kwargs
    assert captured_connection_kwargs["local_infile"] is True
    assert captured_connection_kwargs["read_timeout"] == 5.5
    assert captured_connection_kwargs["ssl"] is ssl_config
    assert "allow_local_infile" not in captured_connection_kwargs
    assert "cursor_class" not in captured_connection_kwargs
    assert "minsize" not in captured_connection_kwargs
    assert "maxsize" not in captured_connection_kwargs
    assert "pool_recycle" not in captured_connection_kwargs


def test_asyncmy_typing_all_exports_pool_and_dict_cursor() -> None:
    """AsyncmyPool and AsyncmyDictCursor must be present in _typing.__all__."""
    from sqlspec.adapters.asyncmy import _typing

    assert "AsyncmyPool" in _typing.__all__
    assert "AsyncmyDictCursor" in _typing.__all__


def test_asyncmy_typing_pool_is_importable() -> None:
    """AsyncmyPool must be importable from sqlspec.adapters.asyncmy._typing."""
    from sqlspec.adapters.asyncmy._typing import AsyncmyPool

    assert AsyncmyPool is not None


def test_asyncmy_typing_dict_cursor_is_importable() -> None:
    """AsyncmyDictCursor must be importable from sqlspec.adapters.asyncmy._typing."""
    from sqlspec.adapters.asyncmy._typing import AsyncmyDictCursor

    assert AsyncmyDictCursor is not None


def test_asyncmy_config_imports_pool_from_typing_not_vendor() -> None:
    """AsyncmyPool in config module must be the same object as _typing.AsyncmyPool."""
    import sqlspec.adapters.asyncmy.config as config_mod
    from sqlspec.adapters.asyncmy._typing import AsyncmyPool

    assert config_mod.AsyncmyPool is AsyncmyPool


def test_asyncmy_provide_pool_return_annotation_is_asyncmy_pool() -> None:
    """provide_pool must be annotated with AsyncmyPool, not the raw Pool alias."""
    from sqlspec.adapters.asyncmy.config import AsyncmyConfig

    assert AsyncmyConfig.provide_pool.__annotations__.get("return") == "AsyncmyPool"


def test_driver_profile_name_matches_registry_key() -> None:
    """driver_profile.name must equal the registry key 'asyncmy'."""
    from sqlspec.adapters.asyncmy.core import driver_profile

    assert driver_profile.name == "asyncmy"


def test_stmt_cache_size_is_opt_in_by_default() -> None:
    """stmt_cache_size must remain opt-in so unbuffered cursors (SSCursor/SSDictCursor) work by default."""
    config = AsyncmyConfig(connection_config={"host": "localhost"})

    assert "stmt_cache_size" not in config.connection_config


def test_stmt_cache_size_reaches_the_connection_kwargs() -> None:
    """A declared cache size must survive the pool/connection split."""
    config = AsyncmyConfig(connection_config={"host": "localhost", "stmt_cache_size": 64, "maxsize": 4})

    pool_kwargs, connection_kwargs = _split_pool_config(config.connection_config)

    assert connection_kwargs["stmt_cache_size"] == 64
    assert "stmt_cache_size" not in pool_kwargs


def test_stmt_cache_size_reaches_the_pool_configuration() -> None:
    """The pool forwards unrecognized keys to connect, so it must carry the value too."""
    config = AsyncmyConfig(connection_config={"host": "localhost", "stmt_cache_size": 64})

    assert _pool_config(config.connection_config)["stmt_cache_size"] == 64


async def test_create_connection_consumes_no_pool_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """A standalone connection must not be taken out of the pool."""
    sentinel = MagicMock()
    connect = AsyncMock(return_value=sentinel)
    monkeypatch.setattr("sqlspec.adapters.asyncmy.config.asyncmy.connect", connect)
    config = AsyncmyConfig(connection_config={"host": "localhost", "minsize": 1, "maxsize": 1})

    connection = await config.create_connection()

    assert connection is sentinel
    assert config.connection_instance is None
    assert "minsize" not in connect.call_args.kwargs
    assert "maxsize" not in connect.call_args.kwargs


async def test_create_connection_runs_the_connection_hook(monkeypatch: pytest.MonkeyPatch) -> None:
    """The creation hook the pool applies must also run on the standalone path."""
    seen: list[object] = []
    sentinel = MagicMock()

    async def _hook(connection: object) -> None:
        seen.append(connection)

    monkeypatch.setattr("sqlspec.adapters.asyncmy.config.asyncmy.connect", AsyncMock(return_value=sentinel))
    config = AsyncmyConfig(connection_config={"host": "localhost"}, driver_features={"on_connection_create": _hook})

    await config.create_connection()

    assert seen == [sentinel]


def test_build_connection_config_parses_url_dsn() -> None:
    """DSN URLs should be parsed into individual connection parameters."""
    cfg = build_connection_config({"dsn": "mysql://testuser:secret@remotehost:3307/appdb"})
    assert "dsn" not in cfg
    assert cfg["user"] == "testuser"
    assert cfg["password"] == "secret"
    assert cfg["host"] == "remotehost"
    assert cfg["port"] == 3307
    assert cfg["database"] == "appdb"


def test_build_connection_config_discrete_args_override_dsn() -> None:
    """Discrete keyword arguments should override values parsed from the DSN."""
    cfg = build_connection_config({
        "dsn": "mysql://dsnuser:dsnpass@dsnhost:3307/dsndb",
        "user": "override_user",
        "port": 3308,
        "database": "override_db",
    })
    assert "dsn" not in cfg
    assert cfg["user"] == "override_user"
    assert cfg["password"] == "dsnpass"
    assert cfg["host"] == "dsnhost"
    assert cfg["port"] == 3308
    assert cfg["database"] == "override_db"


def test_build_connection_config_normalizes_aliases() -> None:
    """Username and db aliases should normalize to user and database."""
    cfg = build_connection_config({"username": "alias_user", "db": "alias_db"})
    assert "username" not in cfg
    assert "db" not in cfg
    assert cfg["user"] == "alias_user"
    assert cfg["database"] == "alias_db"


def test_asyncmy_config_with_dsn_applies_to_connection_kwargs() -> None:
    """AsyncmyConfig with DSN must pop DSN and populate connection kwargs."""
    config = AsyncmyConfig(connection_config={"dsn": "mysql://user1:pass1@dbhost:3306/production"})
    assert "dsn" not in config.connection_config
    _pool_kw, conn_kwargs = _split_pool_config(config.connection_config)
    assert "dsn" not in conn_kwargs
    assert conn_kwargs["user"] == "user1"
    assert conn_kwargs["password"] == "pass1"
    assert conn_kwargs["host"] == "dbhost"
    assert conn_kwargs["database"] == "production"


def test_asyncmy_config_driver_features_initialization() -> None:
    """AsyncmyConfig initializes driver_features without redundant copying."""
    config = AsyncmyConfig(connection_config={"local_infile": True}, driver_features={"json_serializer": str})
    assert config.driver_features["json_serializer"] is str
    assert config.driver_features["enable_local_infile_bulk_load"] is True


async def test_asyncmy_create_connection_closes_socket_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_connection closes the standalone connection if _ensure_connection raises."""
    from unittest.mock import AsyncMock, MagicMock

    import sqlspec.adapters.asyncmy.config as config_mod

    mock_conn = MagicMock()
    mock_conn.close = MagicMock()
    monkeypatch.setattr(config_mod.asyncmy, "connect", AsyncMock(return_value=mock_conn))

    config = AsyncmyConfig(
        connection_config={"host": "localhost", "database": "test"},
        driver_features={"on_connection_create": AsyncMock(side_effect=RuntimeError("hook error"))},
    )

    with pytest.raises(RuntimeError, match="hook error"):
        await config.create_connection()

    assert mock_conn.close.called


def test_asyncmy_config_capability_flags() -> None:
    """AsyncmyConfig declares accurate native Arrow/Parquet capabilities as False."""
    assert AsyncmyConfig.supports_native_arrow_export is False
    assert AsyncmyConfig.supports_native_parquet_export is False
    assert AsyncmyConfig.supports_native_arrow_import is False
    assert AsyncmyConfig.supports_native_parquet_import is False


def test_conversion_capabilities_require_pyarrow(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(AsyncmyConfig, "_dependency_available", staticmethod(lambda _: False))

    capabilities = AsyncmyConfig().storage_capabilities()

    assert capabilities["arrow_import_enabled"] is False
    assert capabilities["arrow_export_enabled"] is False
    assert capabilities["parquet_import_enabled"] is False
    assert capabilities["parquet_export_enabled"] is False


async def test_asyncmy_session_context_initialization() -> None:
    """AsyncmySessionContext enters and exits using AsyncmyDriver without circular imports."""
    mock_conn = MagicMock()
    acquire = AsyncMock(return_value=mock_conn)
    release = AsyncMock()

    ctx = AsyncmySessionContext(
        acquire_connection=acquire,
        release_connection=release,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    async with ctx as driver:
        assert driver.connection is mock_conn
    assert release.called
    assert driver.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        await driver.execute("SELECT 1")


def test_asyncmyconfig_replica_shorthands_preserve_overrides() -> None:
    from sqlspec.adapters.asyncmy.config import AsyncmyConfig

    config = AsyncmyConfig(
        connection_config={"host": "writer", "user": "writer", "database": "app"},
        replicas=["mysql://reader:pw@replica:3307/reporting", "standby:3308"],
    )
    replicas = config.replica_groups["default"].configs
    assert replicas[0].connection_config["host"] == "replica"
    assert replicas[0].connection_config["port"] == 3307
    assert replicas[0].connection_config["user"] == "reader"
    assert replicas[0].connection_config.get("database", replicas[0].connection_config.get("db")) == "reporting"
    assert replicas[1].connection_config["host"] == "standby"
    assert replicas[1].connection_config["port"] == 3308
    assert "init_command" not in replicas[0].connection_config
    assert "read_only" not in replicas[0].connection_config
    assert replicas[0]._read_only is True
    assert config.connection_config["host"] == "writer"


def test_asyncmyconfig_derive_alias_overrides_replace_inherited_values() -> None:
    from sqlspec.adapters.asyncmy.config import AsyncmyConfig

    config = AsyncmyConfig(connection_config={"host": "writer", "user": "writer", "password": "old", "database": "app"})
    derived = config.derive_pool(username="reader", passwd="new", database="reporting")
    assert derived.connection_config["user"] == "reader"
    assert derived.connection_config["password"] == "new"
    assert derived.connection_config.get("database", derived.connection_config.get("db")) == "reporting"
    assert config.connection_config["user"] == "writer"


def test_asyncmyconfig_explicit_read_write_replica_preserves_init_command() -> None:
    from sqlspec.adapters.asyncmy.config import AsyncmyConfig

    config = AsyncmyConfig(replicas=[{"host": "replica", "read_only": False, "init_command": "SET @probe = 1"}])
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"
    assert "read_only" not in replica.connection_config


def test_asyncmyconfig_replica_readonly_is_idempotent_and_validates_endpoints() -> None:
    from sqlspec.adapters.asyncmy.config import AsyncmyConfig
    from sqlspec.exceptions import ImproperConfigurationError

    config = AsyncmyConfig(
        connection_config={"init_command": "set session transaction read only"}, replicas=["mariadb://replica:3307"]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "set session transaction read only"
    with pytest.raises(ImproperConfigurationError):
        AsyncmyConfig(replicas=True)
    with pytest.raises(ImproperConfigurationError):
        AsyncmyConfig(replicas=["postgres://replica"])
    with pytest.raises(ImproperConfigurationError):
        AsyncmyConfig(replicas=[""])


@pytest.mark.parametrize("override_key", ["dsn", "url", "connection_string"])
def test_asyncmyconfig_dsn_override_replaces_inherited_primary_endpoint(override_key: str) -> None:
    """Supplying a DSN override clears inherited primary endpoint parameters."""
    primary = AsyncmyConfig(
        connection_config={"dsn": "mysql://u1:p1@pri:3306/d1", "unix_socket": "/tmp/pri.sock"},
        replicas=[{override_key: "mysql://u2:p2@rep2:3308/d2"}],
    )
    replica = primary.replica_groups["default"].configs[0]
    override_kwargs: dict[str, Any] = {override_key: "mysql://u3:p3@rep3:3309/d3"}
    derived = primary.derive_pool(**override_kwargs)

    assert replica.connection_config["user"] == "u2"
    assert replica.connection_config["password"] == "p2"
    assert replica.connection_config["host"] == "rep2"
    assert replica.connection_config["port"] == 3308
    assert replica.connection_config["database"] == "d2"
    assert "unix_socket" not in replica.connection_config
    assert derived.connection_config["user"] == "u3"
    assert derived.connection_config["password"] == "p3"
    assert derived.connection_config["host"] == "rep3"
    assert derived.connection_config["port"] == 3309
    assert derived.connection_config["database"] == "d3"
    assert "unix_socket" not in derived.connection_config
    assert primary.connection_config["host"] == "pri"
    assert primary.connection_config["database"] == "d1"


async def test_provide_session_detaches_driver_on_exit() -> None:
    mock_conn = MagicMock(closed=False, get_autocommit=MagicMock(return_value=True), rollback=AsyncMock())
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=mock_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx))
    config = AsyncmyConfig(connection_instance=pool)

    async with config.provide_session() as session:
        assert session.connection is mock_conn

    assert session.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        await session.execute("SELECT 1")


async def test_provide_session_releases_and_detaches_when_prepare_driver_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    mock_conn = MagicMock(closed=False, get_autocommit=MagicMock(return_value=True), rollback=AsyncMock())
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=mock_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx))
    config = AsyncmyConfig(connection_instance=pool)
    seen: list[Any] = []

    def fail_prepare(_self: Any, driver: Any) -> Any:
        seen.append(driver)
        raise RuntimeError("prepare boom")

    monkeypatch.setattr(AsyncmyConfig, "_prepare_driver", fail_prepare)

    with pytest.raises(RuntimeError, match="prepare boom"):
        async with config.provide_session():
            pass

    acquire_ctx.__aexit__.assert_awaited_once()
    assert seen[0].connection is _CLOSED_CONNECTION


def _make_asyncmy_mock_conn() -> MagicMock:
    cursor = MagicMock(execute=AsyncMock(), close=AsyncMock())
    return MagicMock(
        closed=False,
        get_autocommit=MagicMock(return_value=True),
        rollback=AsyncMock(),
        cursor=MagicMock(return_value=cursor),
    )


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc", "expected_mapped"),
    [
        (asyncmy.errors.OperationalError(1040, "Too many connections"), DatabaseConnectionError),
        (asyncmy.errors.InterfaceError("Socket lost"), DatabaseConnectionError),
        (asyncmy.errors.OperationalError("Server lost"), OperationalError),
    ],
)
async def test_asyncmy_read_replica_failover_maps_driver_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc: Exception, expected_mapped: type[Exception]
) -> None:
    """Replica pool creation and acquire errors map to failover-eligible SQLSpec exceptions."""
    healthy_conn = _make_asyncmy_mock_conn()
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=healthy_conn), __aexit__=AsyncMock(return_value=None))
    healthy_pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx), close=MagicMock(), wait_closed=AsyncMock())

    async def fake_create_pool(**kwargs: Any) -> Any:
        if kwargs.get("host") == "r1":
            raise driver_exc
        return healthy_pool

    monkeypatch.setattr(asyncmy_config_module.asyncmy, "create_pool", fake_create_pool)
    config = AsyncmyConfig(connection_config={"host": "writer", "user": "app", "database": "db"}, replicas=["r1", "r2"])
    async with getattr(config, method)() as acquired:
        conn = acquired if method == "provide_replica_connection" else acquired.connection
        assert conn is healthy_conn

    failing_only = AsyncmyConfig(connection_config={"host": "r1", "user": "app", "database": "db"})
    with pytest.raises(expected_mapped) as exc_info:
        async with failing_only.provide_connection():
            pass
    assert exc_info.value.__cause__ is driver_exc


async def test_asyncmy_on_connection_create_runtime_error_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """User hook RuntimeError during acquisition propagates without triggering replica failover."""
    hook_conn = _make_asyncmy_mock_conn()
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=hook_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx), close=MagicMock(), wait_closed=AsyncMock())
    monkeypatch.setattr(asyncmy_config_module.asyncmy, "create_pool", AsyncMock(return_value=pool))
    attempted: list[str] = []

    async def failing_hook(_conn: Any) -> None:
        attempted.append("called")
        raise RuntimeError("hook boom")

    config = AsyncmyConfig(
        connection_config={"host": "writer", "user": "app", "database": "db"},
        driver_features={"on_connection_create": failing_hook},
        replicas=["r1", "r2"],
    )
    with pytest.raises(RuntimeError, match="hook boom"):
        async with config.provide_replica_session():
            pass
    assert attempted == ["called"]


@pytest.mark.parametrize("read_only", [True, False])
async def test_asyncmy_replica_applies_session_read_only_without_mutating_init_command(
    monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    """Read-only replicas execute SET SESSION TRANSACTION READ ONLY once before user hook."""
    events: list[str] = []
    cursor = MagicMock(execute=AsyncMock(side_effect=lambda sql: events.append(f"sql:{sql}")), close=AsyncMock())
    replica_conn = MagicMock(
        closed=False,
        get_autocommit=MagicMock(return_value=True),
        rollback=AsyncMock(),
        cursor=MagicMock(return_value=cursor),
    )
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=replica_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx), close=MagicMock(), wait_closed=AsyncMock())
    monkeypatch.setattr(asyncmy_config_module.asyncmy, "create_pool", AsyncMock(return_value=pool))

    async def on_create(_conn: Any) -> None:
        events.append("hook")

    config = AsyncmyConfig(
        connection_config={"host": "writer", "init_command": "SET @probe = 1"},
        driver_features={"on_connection_create": on_create},
        replicas=[{"host": "reader", "read_only": read_only}],
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"

    async with config.provide_replica_session():
        pass
    async with config.provide_replica_session():
        pass

    expected = ["sql:SET SESSION TRANSACTION READ ONLY", "hook"] if read_only else ["hook"]
    assert events == expected


async def test_asyncmy_disables_multi_statements_once_and_after_reset() -> None:
    """Default AsyncmyConfig sends COM_SET_OPTION off once per connection and again after reset."""
    from sqlspec.adapters.asyncmy.config import _COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF, _reset_session

    conn = MagicMock(closed=False, _execute_command=AsyncMock(), read_packet=AsyncMock(), _read_ok_packet=AsyncMock())
    config = AsyncmyConfig(connection_config={"host": "localhost", "db": "test"})

    await config._ensure_connection(conn)
    await config._ensure_connection(conn)
    assert conn._execute_command.await_count == 1
    assert conn._execute_command.await_args.args == (_COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF)
    assert conn.read_packet.await_count == 1

    await _reset_session(config, conn)
    assert conn._execute_command.await_count == 3
    assert conn._execute_command.await_args_list[2].args == (_COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF)


async def test_asyncmy_preserves_explicit_multi_statements_client_flag() -> None:
    """Explicit CLIENT.MULTI_STATEMENTS opt-in skips COM_SET_OPTION multi-statement disabling."""
    conn = MagicMock(closed=False, _execute_command=AsyncMock(), read_packet=AsyncMock())
    config = AsyncmyConfig(connection_config={"host": "localhost", "db": "test", "client_flag": 1 << 16})

    await config._ensure_connection(conn)
    conn._execute_command.assert_not_awaited()


def test_asyncmy_pool_params_custom_statement_config_and_driver_features() -> None:
    """Asyncmy PoolParams, custom StatementConfig, and default/partial driver features initialize cleanly."""
    pool_parameters: AsyncmyPoolParams = {"host": "localhost", "port": 3306, "minsize": 5, "maxsize": 20, "echo": True}
    features: AsyncmyDriverFeatures = {"json_serializer": lambda value: str(value)}

    custom_statement_config = StatementConfig(dialect="custom")
    config = AsyncmyConfig(
        connection_config={"host": "localhost", "port": 3306, "database": "test_db", "custom": "value"},
        statement_config=custom_statement_config,
        driver_features={},
    )
    partial_config = AsyncmyConfig(connection_config=pool_parameters, driver_features=features)

    assert config.connection_config["custom"] == "value"
    assert config.statement_config.dialect == "custom"
    assert callable(config.driver_features["json_serializer"])
    assert callable(config.driver_features["json_deserializer"])
    assert partial_config.driver_features["json_serializer"] is features["json_serializer"]


@pytest.mark.parametrize("connected", [False, True])
async def test_asyncmy_reset_and_rollback_check_connected_attribute(connected: bool) -> None:
    """_reset_session and _rollback_before_release respect .connected on connections lacking .closed."""
    from types import SimpleNamespace

    from sqlspec.adapters.asyncmy.config import _reset_session, _rollback_before_release

    execute_command = AsyncMock()
    read_ok_packet = AsyncMock()
    rollback = AsyncMock()
    read_packet = AsyncMock()
    conn = SimpleNamespace(
        connected=connected,
        _execute_command=execute_command,
        _read_ok_packet=read_ok_packet,
        read_packet=read_packet,
        rollback=rollback,
        get_autocommit=lambda: False,
        close=lambda: None,
    )
    config = AsyncmyConfig(connection_config={"host": "localhost", "db": "test"})

    await _rollback_before_release(conn)
    await _reset_session(config, conn)

    if connected:
        rollback.assert_awaited_once()
        assert execute_command.await_count >= 1
        read_ok_packet.assert_awaited_once()
    else:
        rollback.assert_not_awaited()
        execute_command.assert_not_awaited()
        read_ok_packet.assert_not_awaited()


def test_asyncmy_alias_option_file_and_dsn_validation() -> None:
    """build_connection_config pops all DSN aliases, maps passwd, and skips defaults for option files."""
    cfg = build_connection_config({
        "dsn": None,
        "url": "mysql://dsn_u:dsn_p@dsn_h:3307/dsn_db?socket=/tmp/mysql.sock",
        "connection_string": "mysql://ignored:ignored@ignored/ignored",
        "passwd": "explicit_password",
    })
    assert "dsn" not in cfg
    assert "url" not in cfg
    assert "connection_string" not in cfg
    assert "passwd" not in cfg
    assert cfg["password"] == "explicit_password"
    assert cfg["unix_socket"] == "/tmp/mysql.sock"

    opt_cfg = build_connection_config({"read_default_file": "/etc/my.cnf"})
    assert "host" not in opt_cfg
    assert "port" not in opt_cfg
    assert "charset" not in opt_cfg

    with pytest.raises(ImproperConfigurationError, match="write_timeout"):
        build_connection_config({"dsn": "mysql://u:p@h/db?write_timeout=5"})
    with pytest.raises(ImproperConfigurationError, match="ssl_mode"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl_mode=REQUIRED"})


async def test_asyncmy_provide_pool_delegates_to_locked_base(monkeypatch: pytest.MonkeyPatch) -> None:
    """AsyncmyConfig.provide_pool delegates through AsyncDatabaseConfig.provide_pool."""
    created = 0
    pool = MagicMock()

    async def _create_pool(**_kwargs: Any) -> Any:
        nonlocal created
        created += 1
        await asyncio.sleep(0.01)
        return pool

    config = AsyncmyConfig(connection_config={"host": "localhost"})
    monkeypatch.setattr(asyncmy_config_module.asyncmy, "create_pool", _create_pool)
    assert AsyncmyConfig.provide_pool is not AsyncDatabaseConfig.provide_pool
    results = await asyncio.gather(config.provide_pool(), config.provide_pool())
    assert created == 1
    assert results[0] is pool
    assert results[1] is pool


def test_asyncmy_preserves_autocommit_none_across_normalization_and_pool_split() -> None:
    """Explicit autocommit=None means server default and survives extra merge and pool splitting."""
    cfg = build_connection_config({"autocommit": None, "extra": {"autocommit": True}})
    assert "autocommit" in cfg
    assert cfg["autocommit"] is None

    pool_kwargs, connection_kwargs = _split_pool_config(cfg)
    assert "autocommit" not in pool_kwargs
    assert "autocommit" in connection_kwargs
    assert connection_kwargs["autocommit"] is None

    merged = _pool_config(cfg)
    assert "autocommit" in merged
    assert merged["autocommit"] is None


def test_asyncmy_connection_params_include_asyncmy_030_kwargs_and_nullable_autocommit() -> None:
    """AsyncmyConnectionParams covers asyncmy 0.3.0 connection kwargs and allows autocommit=None."""
    from sqlspec.adapters.asyncmy.config import AsyncmyConnectionParams

    expected = {"allow_public_key_retrieval", "enable_cleartext_plugin", "password_creator", "query_callback", "sock"}
    assert expected <= set(AsyncmyConnectionParams.__annotations__)
    assert "None" in str(AsyncmyConnectionParams.__annotations__["autocommit"])


@pytest.mark.parametrize(
    ("key", "raw", "expected"),
    [
        ("allow_public_key_retrieval", "true", True),
        ("allow_public_key_retrieval", "false", False),
        ("enable_cleartext_plugin", "true", True),
        ("enable_cleartext_plugin", "false", False),
    ],
)
def test_asyncmy_dsn_parses_new_bool_flags(key: str, raw: str, expected: bool) -> None:
    """New asyncmy 0.3.0 boolean flags parse from DSN query strings as actual booleans."""
    cfg = build_connection_config({"dsn": f"mysql://u:p@h/db?{key}={raw}"})
    assert cfg[key] is expected


@pytest.mark.parametrize("key", ["allow_public_key_retrieval", "enable_cleartext_plugin"])
def test_asyncmy_dsn_rejects_invalid_new_bool_flags(key: str) -> None:
    """Invalid boolean tokens for new asyncmy DSN flags raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match=key):
        build_connection_config({"dsn": f"mysql://u:p@h/db?{key}=maybe"})


def test_asyncmy_derive_pool_explicit_dsn_ignores_extra_endpoint_keys() -> None:
    """derive_pool keeps an explicit top-level dsn ahead of endpoint keys in extra."""
    parent = AsyncmyConfig(connection_config={"dsn": "mysql://writer_u@writer/rw"})
    derived = parent.derive_pool(
        dsn="mysql://reader_u@reader/ro",
        extra={"host": "stale_extra", "database": "stale_db", "user": "stale_u", "port": 3307, "connect_timeout": 15},
    )
    resolved = build_connection_config(derived.connection_config)
    assert resolved["host"] == "reader"
    assert resolved["database"] == "ro"
    assert resolved["user"] == "reader_u"
    assert resolved["port"] == 3306
    assert resolved["connect_timeout"] == 15

    alias_extra = parent.derive_pool(dsn="mysql://reader_u@reader/ro", extra={"db": "stale_db", "username": "stale_u"})
    alias_resolved = build_connection_config(alias_extra.connection_config)
    assert alias_resolved["database"] == "ro"
    assert alias_resolved["user"] == "reader_u"


@pytest.mark.parametrize(
    ("canonical_key", "parent_val", "alias_key", "alias_val"),
    [
        ("database", "old_db", "db", "new_db"),
        ("user", "old_u", "username", "new_u"),
        ("password", "old_pw", "passwd", "new_pw"),
        ("local_infile", False, "allow_local_infile", True),
        ("cursor_cls", AsyncmyRawCursor, "cursor_class", AsyncmyDictCursor),
    ],
)
def test_asyncmy_derive_pool_extra_aliases_override_parent_canonical_key(
    canonical_key: str, parent_val: Any, alias_key: str, alias_val: Any
) -> None:
    """derive_pool extra alias overrides clear the inherited parent canonical key."""
    parent = AsyncmyConfig(connection_config={"host": "db.internal", canonical_key: parent_val})
    derived = parent.derive_pool(connection_config_overrides={"extra": {alias_key: alias_val}})
    resolved = build_connection_config(derived.connection_config)
    assert resolved[canonical_key] == alias_val
    assert alias_key not in resolved
