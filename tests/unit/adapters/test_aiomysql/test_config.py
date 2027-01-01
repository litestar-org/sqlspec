"""aiomysql configuration tests covering statement config builders."""

from ssl import PROTOCOL_TLS_CLIENT, SSLContext
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import aiomysql
import pytest

from sqlspec.adapters.aiomysql._typing import AiomysqlCursor, AiomysqlDictCursor, AiomysqlRawCursor
from sqlspec.adapters.aiomysql.config import (
    AiomysqlConfig,
    AiomysqlConnectionParams,
    AiomysqlDriverFeatures,
    AiomysqlPoolParams,
    build_connection_config,
)
from sqlspec.adapters.aiomysql.core import build_statement_config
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


def test_aiomysql_config_applies_driver_feature_serializers() -> None:
    """Driver features should mutate the aiomysql statement configuration."""

    def serializer(_: object) -> str:
        return "feature"

    def deserializer(_: str) -> object:
        return {"feature": True}

    config = AiomysqlConfig(driver_features={"json_serializer": serializer, "json_deserializer": deserializer})

    parameter_config = config.statement_config.parameter_config
    assert parameter_config.json_serializer is serializer
    assert parameter_config.json_deserializer is deserializer


def test_aiomysql_signature_namespace_exposes_pool_type() -> None:
    """DI signature namespace must expose AiomysqlPool so Litestar route handlers can type-hint the pool.

    Parity check against asyncmy, which registers AsyncmyPool for the same reason.
    """
    namespace = AiomysqlConfig().get_signature_namespace()
    assert "AiomysqlPool" in namespace, "AiomysqlPool missing from DI namespace (parity gap vs asyncmy)"
    assert namespace["AiomysqlPool"] is aiomysql.Pool


def test_aiomysql_connection_kwargs_normalize_cursor_alias_and_omit_pool_only_keys() -> None:
    """Connection kwargs should use upstream names and exclude pool-only settings."""
    config = AiomysqlConfig(
        connection_config={
            "cursor_class": AiomysqlDictCursor,
            "minsize": 2,
            "maxsize": 8,
            "pool_recycle": 30,
            "local_infile": True,
            "allow_local_infile": True,
        }
    )

    connect_kwargs = config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]

    assert connect_kwargs["cursorclass"] is AiomysqlDictCursor
    assert "cursor_class" not in connect_kwargs
    assert "minsize" not in connect_kwargs
    assert "maxsize" not in connect_kwargs
    assert "pool_recycle" not in connect_kwargs
    assert connect_kwargs["local_infile"] is True
    assert "enable_local_infile" not in connect_kwargs
    assert "allow_local_infile" not in connect_kwargs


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
    config = AiomysqlConfig(connection_config=connection_config)
    assert config.connection_config["local_infile"] is enabled
    assert "allow_local_infile" not in config.connection_config
    assert config.driver_features["enable_local_infile_bulk_load"] is enabled
    kwargs = config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]
    assert kwargs["local_infile"] is enabled
    assert "allow_local_infile" not in kwargs


@pytest.mark.parametrize("flag", ["local_infile", "allow_local_infile"])
def test_local_infile_explicit_bulk_disable(flag: str) -> None:
    config = AiomysqlConfig(connection_config={flag: True}, driver_features={"enable_local_infile_bulk_load": False})
    assert config.connection_config["local_infile"] is True
    assert config.driver_features["enable_local_infile_bulk_load"] is False


def test_aiomysql_connection_kwargs_default_local_infile_disabled() -> None:
    """LOAD DATA LOCAL INFILE should stay disabled unless explicitly enabled."""
    config = AiomysqlConfig()

    connect_kwargs = config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]

    assert connect_kwargs["local_infile"] is False


def test_aiomysql_connection_kwargs_prefers_canonical_cursorclass() -> None:
    """The upstream cursorclass key should win over the compatibility alias."""
    config = AiomysqlConfig(connection_config={"cursorclass": AiomysqlRawCursor, "cursor_class": AiomysqlDictCursor})

    connect_kwargs = config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]

    assert connect_kwargs["cursorclass"] is AiomysqlRawCursor
    assert "cursor_class" not in connect_kwargs


def test_aiomysql_connection_kwargs_maps_safe_pymysql_aliases() -> None:
    """PyMySQL-compatible database and password aliases should map to aiomysql names."""
    config = AiomysqlConfig(connection_config={"database": "app", "passwd": "secret"})

    connect_kwargs = config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]

    assert connect_kwargs["db"] == "app"
    assert connect_kwargs["password"] == "secret"
    assert "database" not in connect_kwargs
    assert "passwd" not in connect_kwargs


def test_aiomysql_connection_kwargs_forwards_supported_current_options() -> None:
    """Current supported aiomysql connection options should stay typed and routed."""
    conv = {1: int}
    ssl_context = SSLContext(PROTOCOL_TLS_CLIENT)
    config = AiomysqlConfig(
        connection_config={
            "charset": "utf8mb4",
            "use_unicode": False,
            "conv": conv,
            "ssl": ssl_context,
            "client_flag": 123,
            "auth_plugin": "mysql_clear_password",
            "program_name": "sqlspec",
            "server_public_key": "public-key",
            "autocommit": None,
            "connect_timeout": 5.5,
        }
    )

    connect_kwargs = config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]

    assert connect_kwargs["charset"] == "utf8mb4"
    assert connect_kwargs["use_unicode"] is False
    assert connect_kwargs["conv"] is conv
    assert connect_kwargs["ssl"] is ssl_context
    assert connect_kwargs["client_flag"] == 123
    assert connect_kwargs["auth_plugin"] == "mysql_clear_password"
    assert connect_kwargs["program_name"] == "sqlspec"
    assert connect_kwargs["server_public_key"] == "public-key"
    assert connect_kwargs["autocommit"] is None
    assert connect_kwargs["connect_timeout"] == 5.5


async def test_aiomysql_create_pool_forwards_sanitized_pool_kwargs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pool creation should receive normalized connection kwargs plus pool-only settings."""
    seen_kwargs: dict[str, object] = {}

    async def fake_create_pool(**kwargs: object) -> object:
        seen_kwargs.update(kwargs)
        return MagicMock()

    monkeypatch.setattr(aiomysql, "create_pool", fake_create_pool)
    config = AiomysqlConfig(
        connection_config={
            "cursor_class": AiomysqlDictCursor,
            "allow_local_infile": True,
            "local_infile": True,
            "minsize": 2,
            "maxsize": 8,
            "pool_recycle": 30,
        }
    )

    await config._create_pool()  # pyright: ignore[reportPrivateUsage]

    assert seen_kwargs["cursorclass"] is AiomysqlDictCursor
    assert seen_kwargs["local_infile"] is True
    assert seen_kwargs["minsize"] == 2
    assert seen_kwargs["maxsize"] == 8
    assert seen_kwargs["pool_recycle"] == 30
    assert "cursor_class" not in seen_kwargs
    assert "enable_local_infile" not in seen_kwargs


async def test_aiomysql_cursor_omits_class_arg_when_unset() -> None:
    """AiomysqlCursor with cursor_class=None must call conn.cursor() without args.

    aiomysql's Connection.cursor(*cursors) rejects None via issubclass(None, Cursor),
    so passing None-as-positional is a runtime TypeError. This test locks in the
    omit-when-unset behavior.
    """
    raw_cursor = MagicMock()
    raw_cursor.close = AsyncMock()
    connection = MagicMock()
    connection.cursor = AsyncMock(return_value=raw_cursor)

    async with AiomysqlCursor(connection) as cursor:
        assert cursor is raw_cursor

    connection.cursor.assert_awaited_once_with()


async def test_aiomysql_cursor_forwards_class_arg_when_set() -> None:
    """AiomysqlCursor with cursor_class=AiomysqlRawCursor must forward it.

    First-party store code passes the tuple cursor class explicitly so that a
    user-configured cursor_class=DictCursor on AiomysqlConfig doesn't break
    positional row access in ADK/Litestar/Events stores.
    """
    raw_cursor = MagicMock()
    raw_cursor.close = AsyncMock()
    connection = MagicMock()
    connection.cursor = AsyncMock(return_value=raw_cursor)

    async with AiomysqlCursor(connection, cursor_class=AiomysqlRawCursor) as cursor:
        assert cursor is raw_cursor

    connection.cursor.assert_awaited_once_with(AiomysqlRawCursor)


async def test_create_connection_consumes_no_pool_slot(monkeypatch: pytest.MonkeyPatch) -> None:
    """A standalone connection must not be taken out of the pool."""
    sentinel = MagicMock()
    connect = AsyncMock(return_value=sentinel)
    monkeypatch.setattr("sqlspec.adapters.aiomysql.config.aiomysql.connect", connect)
    config = AiomysqlConfig(connection_config={"host": "localhost", "minsize": 1, "maxsize": 1})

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

    monkeypatch.setattr("sqlspec.adapters.aiomysql.config.aiomysql.connect", AsyncMock(return_value=sentinel))
    config = AiomysqlConfig(connection_config={"host": "localhost"}, driver_features={"on_connection_create": _hook})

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
    assert cfg["db"] == "appdb"


def test_build_connection_config_discrete_args_override_dsn() -> None:
    """Discrete keyword arguments should override values parsed from the DSN."""
    cfg = build_connection_config({
        "dsn": "mysql://dsnuser:dsnpass@dsnhost:3307/dsndb",
        "user": "override_user",
        "port": 3308,
        "db": "override_db",
    })
    assert "dsn" not in cfg
    assert cfg["user"] == "override_user"
    assert cfg["password"] == "dsnpass"
    assert cfg["host"] == "dsnhost"
    assert cfg["port"] == 3308
    assert cfg["db"] == "override_db"


def test_build_connection_config_normalizes_aliases() -> None:
    """Username and database aliases should map to user and db."""
    cfg = build_connection_config({"username": "alias_user", "database": "alias_db"})
    assert "username" not in cfg
    assert "database" not in cfg
    assert cfg["user"] == "alias_user"
    assert cfg["db"] == "alias_db"


def test_aiomysql_config_with_dsn_applies_to_connection_kwargs() -> None:
    """AiomysqlConfig with DSN must pop DSN and populate connection kwargs."""
    config = AiomysqlConfig(connection_config={"dsn": "mysql://user1:pass1@dbhost:3306/production"})
    assert "dsn" not in config.connection_config
    kwargs = config._connection_kwargs()
    assert "dsn" not in kwargs
    assert kwargs["user"] == "user1"
    assert kwargs["password"] == "pass1"
    assert kwargs["host"] == "dbhost"
    assert kwargs["db"] == "production"


async def test_aiomysql_create_connection_closes_socket_on_error(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_connection closes the standalone connection if _ensure_connection raises."""
    from unittest.mock import AsyncMock, MagicMock

    import aiomysql

    mock_conn = MagicMock()
    mock_conn.close = MagicMock()
    monkeypatch.setattr(aiomysql, "connect", AsyncMock(return_value=mock_conn))

    config = AiomysqlConfig(
        connection_config={"host": "localhost", "db": "test"},
        driver_features={"on_connection_create": AsyncMock(side_effect=RuntimeError("hook error"))},
    )

    with pytest.raises(RuntimeError, match="hook error"):
        await config.create_connection()

    assert mock_conn.close.called


def test_aiomysqlconfig_replica_shorthands_preserve_overrides() -> None:
    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

    config = AiomysqlConfig(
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


def test_aiomysqlconfig_derive_alias_overrides_replace_inherited_values() -> None:
    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

    config = AiomysqlConfig(
        connection_config={"host": "writer", "user": "writer", "password": "old", "database": "app"}
    )
    derived = config.derive_pool(username="reader", passwd="new", database="reporting")
    assert derived.connection_config["user"] == "reader"
    assert derived.connection_config["password"] == "new"
    assert derived.connection_config.get("database", derived.connection_config.get("db")) == "reporting"
    assert config.connection_config["user"] == "writer"


def test_aiomysqlconfig_explicit_read_write_replica_preserves_init_command() -> None:
    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

    config = AiomysqlConfig(replicas=[{"host": "replica", "read_only": False, "init_command": "SET @probe = 1"}])
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"
    assert "read_only" not in replica.connection_config


def test_aiomysqlconfig_replica_readonly_is_idempotent_and_validates_endpoints() -> None:
    from sqlspec.adapters.aiomysql.config import AiomysqlConfig

    config = AiomysqlConfig(
        connection_config={"init_command": "set session transaction read only"}, replicas=["mariadb://replica:3307"]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "set session transaction read only"
    with pytest.raises(ImproperConfigurationError):
        AiomysqlConfig(replicas=True)
    with pytest.raises(ImproperConfigurationError):
        AiomysqlConfig(replicas=["postgres://replica"])
    with pytest.raises(ImproperConfigurationError):
        AiomysqlConfig(replicas=[""])


@pytest.mark.parametrize("override_key", ["dsn", "url", "connection_string"])
def test_aiomysqlconfig_dsn_override_replaces_inherited_primary_endpoint(override_key: str) -> None:
    """Supplying a DSN override clears inherited primary endpoint parameters."""
    primary = AiomysqlConfig(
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
    assert replica.connection_config["db"] == "d2"
    assert "unix_socket" not in replica.connection_config
    assert derived.connection_config["user"] == "u3"
    assert derived.connection_config["password"] == "p3"
    assert derived.connection_config["host"] == "rep3"
    assert derived.connection_config["port"] == 3309
    assert derived.connection_config["db"] == "d3"
    assert "unix_socket" not in derived.connection_config
    assert primary.connection_config["host"] == "pri"
    assert primary.connection_config["db"] == "d1"


async def test_provide_session_detaches_driver_on_exit() -> None:
    mock_conn = MagicMock(closed=False, get_autocommit=MagicMock(return_value=True), rollback=AsyncMock())
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=mock_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx))
    config = AiomysqlConfig(connection_instance=pool)

    async with config.provide_session() as session:
        assert session.connection is mock_conn

    assert session.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        await session.execute("SELECT 1")


async def test_provide_session_releases_and_detaches_when_prepare_driver_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    mock_conn = MagicMock(closed=False, get_autocommit=MagicMock(return_value=True), rollback=AsyncMock())
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=mock_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx))
    config = AiomysqlConfig(connection_instance=pool)
    seen: list[Any] = []

    def fail_prepare(_self: Any, driver: Any) -> Any:
        seen.append(driver)
        raise RuntimeError("prepare boom")

    monkeypatch.setattr(AiomysqlConfig, "_prepare_driver", fail_prepare)

    with pytest.raises(RuntimeError, match="prepare boom"):
        async with config.provide_session():
            pass

    acquire_ctx.__aexit__.assert_awaited_once()
    assert seen[0].connection is _CLOSED_CONNECTION


def _make_aiomysql_mock_conn() -> MagicMock:
    cursor = MagicMock(execute=AsyncMock(), close=AsyncMock())
    return MagicMock(
        closed=False,
        get_autocommit=MagicMock(return_value=True),
        rollback=AsyncMock(),
        cursor=AsyncMock(return_value=cursor),
    )


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc", "expected_mapped"),
    [
        (aiomysql.OperationalError(1040, "Too many connections"), DatabaseConnectionError),
        (aiomysql.InterfaceError("Socket lost"), DatabaseConnectionError),
        (aiomysql.OperationalError("Server lost"), OperationalError),
    ],
)
async def test_aiomysql_read_replica_failover_maps_driver_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc: Exception, expected_mapped: type[Exception]
) -> None:
    """Replica pool creation and acquire errors map to failover-eligible SQLSpec exceptions."""
    healthy_conn = _make_aiomysql_mock_conn()
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=healthy_conn), __aexit__=AsyncMock(return_value=None))
    healthy_pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx), close=MagicMock(), wait_closed=AsyncMock())

    async def fake_create_pool(**kwargs: Any) -> Any:
        if kwargs.get("host") == "r1":
            raise driver_exc
        return healthy_pool

    monkeypatch.setattr(aiomysql, "create_pool", fake_create_pool)
    config = AiomysqlConfig(
        connection_config={"host": "writer", "user": "app", "database": "db"}, replicas=["r1", "r2"]
    )
    async with getattr(config, method)() as acquired:
        conn = acquired if method == "provide_replica_connection" else acquired.connection
        assert conn is healthy_conn

    failing_only = AiomysqlConfig(connection_config={"host": "r1", "user": "app", "database": "db"})
    with pytest.raises(expected_mapped) as exc_info:
        async with failing_only.provide_connection():
            pass
    assert exc_info.value.__cause__ is driver_exc


async def test_aiomysql_on_connection_create_runtime_error_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """User hook RuntimeError during acquisition propagates without triggering replica failover."""
    hook_conn = _make_aiomysql_mock_conn()
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=hook_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx), close=MagicMock(), wait_closed=AsyncMock())
    monkeypatch.setattr(aiomysql, "create_pool", AsyncMock(return_value=pool))
    attempted: list[str] = []

    async def failing_hook(_conn: Any) -> None:
        attempted.append("called")
        raise RuntimeError("hook boom")

    config = AiomysqlConfig(
        connection_config={"host": "writer", "user": "app", "database": "db"},
        driver_features={"on_connection_create": failing_hook},
        replicas=["r1", "r2"],
    )
    with pytest.raises(RuntimeError, match="hook boom"):
        async with config.provide_replica_session():
            pass
    assert attempted == ["called"]


@pytest.mark.parametrize("read_only", [True, False])
async def test_aiomysql_replica_applies_session_read_only_without_mutating_init_command(
    monkeypatch: pytest.MonkeyPatch, read_only: bool
) -> None:
    """Read-only replicas execute SET SESSION TRANSACTION READ ONLY once before user hook."""
    events: list[str] = []
    cursor = MagicMock(execute=AsyncMock(side_effect=lambda sql: events.append(f"sql:{sql}")), close=AsyncMock())
    replica_conn = MagicMock(
        closed=False,
        get_autocommit=MagicMock(return_value=True),
        rollback=AsyncMock(),
        cursor=AsyncMock(return_value=cursor),
    )
    acquire_ctx = MagicMock(__aenter__=AsyncMock(return_value=replica_conn), __aexit__=AsyncMock(return_value=None))
    pool = MagicMock(acquire=MagicMock(return_value=acquire_ctx), close=MagicMock(), wait_closed=AsyncMock())
    monkeypatch.setattr(aiomysql, "create_pool", AsyncMock(return_value=pool))

    async def on_create(_conn: Any) -> None:
        events.append("hook")

    config = AiomysqlConfig(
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


async def test_aiomysql_disables_multi_statements_once_and_after_reset() -> None:
    """Default AiomysqlConfig sends COM_SET_OPTION off once per connection and again after reset."""
    from sqlspec.adapters.aiomysql.config import _COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF, _reset_session

    conn = MagicMock(closed=False, _execute_command=AsyncMock(), _read_packet=AsyncMock(), _read_ok_packet=AsyncMock())
    config = AiomysqlConfig(connection_config={"host": "localhost", "db": "test"})

    await config._ensure_connection(conn)
    await config._ensure_connection(conn)
    assert conn._execute_command.await_count == 1
    assert conn._execute_command.await_args.args == (_COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF)
    assert conn._read_packet.await_count == 1

    await _reset_session(config, conn)
    assert conn._execute_command.await_count == 3
    assert conn._execute_command.await_args_list[2].args == (_COM_SET_OPTION, _MYSQL_OPTION_MULTI_STATEMENTS_OFF)


async def test_aiomysql_preserves_explicit_multi_statements_client_flag() -> None:
    """Explicit CLIENT.MULTI_STATEMENTS opt-in skips COM_SET_OPTION multi-statement disabling."""
    conn = MagicMock(closed=False, _execute_command=AsyncMock(), _read_packet=AsyncMock())
    config = AiomysqlConfig(connection_config={"host": "localhost", "db": "test", "client_flag": 1 << 16})

    await config._ensure_connection(conn)
    conn._execute_command.assert_not_awaited()


def test_aiomysql_typed_dict_and_custom_statement_config() -> None:
    """Aiomysql TypedDicts, custom StatementConfig, and default driver features initialize cleanly."""
    connection_parameters: AiomysqlConnectionParams = {
        "host": "localhost",
        "port": 3306,
        "user": "test_user",
        "password": "test_password",
        "db": "test_db",
    }
    pool_parameters: AiomysqlPoolParams = {"host": "localhost", "port": 3306, "minsize": 5, "maxsize": 20, "echo": True}
    features: AiomysqlDriverFeatures = {"json_serializer": lambda value: str(value)}

    custom_statement_config = StatementConfig(dialect="custom")
    config = AiomysqlConfig(
        connection_config={**connection_parameters, "custom": "value"},
        statement_config=custom_statement_config,
        driver_features={},
    )
    partial_config = AiomysqlConfig(connection_config=pool_parameters, driver_features=features)

    assert config.connection_config["custom"] == "value"
    assert config.statement_config.dialect == "custom"
    assert callable(config.driver_features["json_serializer"])
    assert callable(config.driver_features["json_deserializer"])
    assert partial_config.driver_features["json_serializer"] is features["json_serializer"]


def test_aiomysql_alias_option_file_and_dsn_validation() -> None:
    """build_connection_config pops all DSN aliases, preserves passwd over DSN, and skips defaults for my.cnf."""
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
    assert cfg["host"] == "dsn_h"
    assert cfg["password"] == "explicit_password"
    assert cfg["unix_socket"] == "/tmp/mysql.sock"
    assert "socket" not in cfg

    opt_cfg = build_connection_config({"read_default_file": "/etc/my.cnf"})
    assert "host" not in opt_cfg
    assert "port" not in opt_cfg
    assert "charset" not in opt_cfg

    with pytest.raises(ImproperConfigurationError, match="ssl_mode"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl_mode=REQUIRED"})
    with pytest.raises(ImproperConfigurationError, match="ssl"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl=true"})


def test_aiomysql_inherits_base_provide_pool() -> None:
    """AiomysqlConfig inherits the locked AsyncDatabaseConfig.provide_pool implementation."""
    assert AiomysqlConfig.provide_pool is AsyncDatabaseConfig.provide_pool


def test_aiomysql_port_none_defaults_and_is_not_forwarded() -> None:
    """Explicit port=None defaults to 3306 normally and is stripped when read_default_file is set."""
    default_cfg = build_connection_config({"port": None})
    assert default_cfg["port"] == 3306

    opt_cfg = build_connection_config({"read_default_file": "/etc/my.cnf", "port": None})
    assert "port" not in opt_cfg

    config = AiomysqlConfig(connection_config={"read_default_file": "/etc/my.cnf", "port": None})
    assert "port" not in config._connection_kwargs()  # pyright: ignore[reportPrivateUsage]


def test_aiomysql_read_default_group_requires_read_default_file() -> None:
    """read_default_group without read_default_file raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="read_default_file"):
        build_connection_config({"read_default_group": "app"})


def test_aiomysql_connection_params_declares_extra() -> None:
    """AiomysqlConnectionParams declares the extra fallback mapping field."""
    assert "extra" in AiomysqlConnectionParams.__annotations__


def test_aiomysql_derive_pool_explicit_dsn_ignores_extra_endpoint_keys() -> None:
    """derive_pool keeps an explicit top-level dsn ahead of endpoint keys in extra."""
    parent = AiomysqlConfig(connection_config={"dsn": "mysql://writer_u@writer/rw"})
    derived = parent.derive_pool(
        dsn="mysql://reader_u@reader/ro",
        extra={"host": "stale_extra", "database": "stale_db", "user": "stale_u", "port": 3307, "connect_timeout": 15},
    )
    resolved = build_connection_config(derived.connection_config)
    assert resolved["host"] == "reader"
    assert resolved["db"] == "ro"
    assert resolved["user"] == "reader_u"
    assert resolved["port"] == 3306
    assert resolved["connect_timeout"] == 15

    alias_extra = parent.derive_pool(
        dsn="mysql://reader_u@reader/ro", extra={"database": "stale_db", "username": "stale_u"}
    )
    alias_resolved = build_connection_config(alias_extra.connection_config)
    assert alias_resolved["db"] == "ro"
    assert alias_resolved["user"] == "reader_u"


@pytest.mark.parametrize(
    ("canonical_key", "parent_val", "alias_key", "alias_val"),
    [
        ("db", "old_db", "database", "new_db"),
        ("user", "old_u", "username", "new_u"),
        ("password", "old_pw", "passwd", "new_pw"),
        ("local_infile", False, "allow_local_infile", True),
    ],
)
def test_aiomysql_derive_pool_extra_aliases_override_parent_canonical_key(
    canonical_key: str, parent_val: Any, alias_key: str, alias_val: Any
) -> None:
    """derive_pool extra alias overrides clear the inherited parent canonical key."""
    parent = AiomysqlConfig(connection_config={"host": "db.internal", canonical_key: parent_val})
    derived = parent.derive_pool(connection_config_overrides={"extra": {alias_key: alias_val}})
    resolved = build_connection_config(derived.connection_config)
    assert resolved[canonical_key] == alias_val
    assert alias_key not in resolved
