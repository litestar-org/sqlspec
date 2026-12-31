"""Unit tests for mysql-connector configuration modernization."""

import asyncio
import subprocess
import sys
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any
from unittest.mock import AsyncMock, MagicMock

import mysql.connector.errors as mc_errors
import pytest
from mysql.connector.constants import ClientFlag
from mysql.connector.conversion import MySQLConverter
from mysql.connector.cursor import MySQLCursor

import sqlspec.adapters.mysqlconnector.config as mysqlconnector_config_module
from sqlspec.adapters.mysqlconnector._typing import MysqlConnectorAsyncCursor, MysqlConnectorSyncCursor
from sqlspec.adapters.mysqlconnector.config import (
    MysqlConnectorAsyncConfig,
    MysqlConnectorAsyncConnectionParams,
    MysqlConnectorDriverFeatures,
    MysqlConnectorPoolParams,
    MysqlConnectorSyncConfig,
    MysqlConnectorSyncConnectionParams,
    build_connection_config,
)
from sqlspec.core import StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import (
    ConnectionTimeoutError,
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
)

if TYPE_CHECKING:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorCursorParams, MysqlConnectorFailoverTarget


async def test_async_create_pool_uses_native_pool(monkeypatch: pytest.MonkeyPatch) -> None:
    native_pool = pytest.importorskip("mysql.connector.aio.pooling").MySQLConnectionPool
    initialize = AsyncMock()
    monkeypatch.setattr(native_pool, "initialize_pool", initialize)
    config = MysqlConnectorAsyncConfig(connection_config={"pool_name": "sqlspec", "pool_size": 2})

    pool = await config.create_pool()

    assert isinstance(pool, native_pool)
    initialize.assert_awaited_once_with()


def test_sync_config_uses_connector_python_host_default_and_disables_local_infile() -> None:
    """SQLSpec should preserve the driver host default and close the local infile gate."""
    config = MysqlConnectorSyncConfig()

    assert config.connection_config["host"] == "localhost"
    assert config.connection_config["port"] == 3306
    assert config.connection_config["allow_local_infile"] is False


def test_async_config_uses_connector_python_host_default_and_disables_local_infile() -> None:
    """The async config should use the same connection defaults as sync."""
    config = MysqlConnectorAsyncConfig()

    assert config.connection_config["host"] == "localhost"
    assert config.connection_config["port"] == 3306
    assert config.connection_config["allow_local_infile"] is False


def test_acquire_sync_connection_lazily_creates_pool_once(monkeypatch: "pytest.MonkeyPatch") -> None:
    """_acquire_sync_connection routes through the SQLSpec pool (created once) and never leaks pool kwargs into connect()."""
    from sqlspec.adapters.mysqlconnector import config as cfg_module

    created_pools: list[Any] = []
    connect_calls: list[dict[str, Any]] = []

    class _FakePool:
        def __init__(self, **kwargs: Any) -> None:
            self.init_kwargs = kwargs
            created_pools.append(self)

        def get_connection(self) -> Any:
            return MagicMock()

    def _fake_connect(**kwargs: Any) -> Any:
        connect_calls.append(kwargs)
        return MagicMock()

    monkeypatch.setattr(cfg_module, "MysqlConnectorConnectionPool", _FakePool)
    monkeypatch.setattr(cfg_module.mysql.connector, "connect", _fake_connect)

    config = MysqlConnectorSyncConfig(
        connection_config={"pool_name": "sqlspec", "pool_size": 3, "pool_reset_session": True}
    )

    first = config._acquire_sync_connection()
    second = config._acquire_sync_connection()

    assert len(created_pools) == 1
    assert config.connection_instance is created_pools[0]
    assert first is not None
    assert second is not None
    for call in connect_calls:
        assert "pool_name" not in call
        assert "pool_size" not in call
        assert "pool_reset_session" not in call


@pytest.mark.parametrize("config_cls", [MysqlConnectorSyncConfig, MysqlConnectorAsyncConfig])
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
def test_local_infile_aliases_enable_native_bulk(
    config_cls: type[Any], connection_config: dict[str, bool], enabled: bool
) -> None:
    config = config_cls(connection_config=connection_config)
    assert config.connection_config["allow_local_infile"] is enabled
    assert "local_infile" not in config.connection_config
    assert config.driver_features["enable_local_infile_bulk_load"] is enabled


@pytest.mark.parametrize("config_cls", [MysqlConnectorSyncConfig, MysqlConnectorAsyncConfig])
@pytest.mark.parametrize("flag", ["local_infile", "allow_local_infile"])
def test_local_infile_explicit_bulk_disable(config_cls: type[Any], flag: str) -> None:
    config = config_cls(connection_config={flag: True}, driver_features={"enable_local_infile_bulk_load": False})
    assert config.connection_config["allow_local_infile"] is True
    assert config.driver_features["enable_local_infile_bulk_load"] is False


def test_sync_connection_params_type_accepts_modern_connector_options() -> None:
    """Connection params should type the current Connector/Python sync option surface."""
    failover: list[MysqlConnectorFailoverTarget] = [
        {"host": "primary.example.com", "port": 3306},
        {"host": "replica.example.com", "port": 3307, "database": "analytics"},
    ]
    params: MysqlConnectorSyncConnectionParams = {
        "user": "scott",
        "password1": "mfa-1",
        "password2": "mfa-2",
        "password3": "mfa-3",
        "openid_token_file": "/var/run/token.jwt",
        "auth_plugin": "authentication_openid_connect_client",
        "webauthn_callback": "pkg.module.callback",
        "conn_attrs": {"program_name": "sqlspec-tests"},
        "init_command": "SET sql_mode='TRADITIONAL'",
        "use_unicode": True,
        "collation": "utf8mb4_0900_ai_ci",
        "time_zone": "+00:00",
        "sql_mode": "TRADITIONAL",
        "get_warnings": True,
        "raise_on_warnings": True,
        "connect_timeout": 5,
        "read_timeout": 30,
        "write_timeout": 30,
        "client_flags": [ClientFlag.FOUND_ROWS, -ClientFlag.LONG_FLAG],
        "buffered": True,
        "raw": False,
        "consume_results": True,
        "tls_versions": ["TLSv1.2", "TLSv1.3"],
        "tls_ciphersuites": ["TLS_AES_256_GCM_SHA384"],
        "ssl_disabled": False,
        "ssl_cipher": "DHE-RSA-AES256-SHA",
        "force_ipv6": True,
        "dns_srv": False,
        "kerberos_auth_mode": "GSSAPI",
        "krb_service_principal": "ldap/db.example.com@EXAMPLE.COM",
        "oci_config_file": "/home/app/.oci/config",
        "oci_config_profile": "DEFAULT",
        "compress": True,
        "converter_class": MySQLConverter,
        "converter_str_fallback": True,
        "failover": failover,
        "option_files": ["/etc/mysql/my.cnf"],
        "option_groups": ["client", "connector_python"],
        "allow_local_infile": False,
        "allow_local_infile_in_path": "/srv/imports",
    }

    assert params["client_flags"] == [ClientFlag.FOUND_ROWS, -ClientFlag.LONG_FLAG]
    assert params["failover"] is failover
    assert params["converter_class"] is MySQLConverter


def test_async_connection_params_type_accepts_modern_connector_options() -> None:
    """Async params should mirror supported Connector/Python connect kwargs."""
    params: MysqlConnectorAsyncConnectionParams = {
        "host": "db.example.com",
        "username": "scott",
        "passwd": "tiger",
        "db": "app",
        "read_timeout": 10,
        "write_timeout": 10,
        "client_flags": (ClientFlag.SSL,),
        "allow_local_infile": False,
        "raw": True,
        "consume_results": True,
        "dns_srv": True,
    }

    assert params["client_flags"] == (ClientFlag.SSL,)
    assert params["allow_local_infile"] is False


def test_pool_params_keep_pool_fields_and_modern_connection_fields() -> None:
    """Pool params should retain pool-specific keys while accepting connect kwargs."""
    params: MysqlConnectorPoolParams = {
        "pool_name": "sqlspec",
        "pool_size": 3,
        "pool_reset_session": False,
        "failover": ({"host": "replica.example.com"},),
        "client_flags": [ClientFlag.FOUND_ROWS],
    }

    assert params["pool_size"] == 3
    assert params["failover"] == ({"host": "replica.example.com"},)


def test_cursor_params_type_accepts_connector_cursor_options() -> None:
    """Driver features should expose cursor kwargs SQLSpec forwards itself."""
    cursor_params: MysqlConnectorCursorParams = {
        "buffered": True,
        "raw": True,
        "dictionary": False,
        "prepared": True,
        "cursor_class": MySQLCursor,
    }
    features: MysqlConnectorDriverFeatures = {"cursor_options": cursor_params}

    assert features["cursor_options"]["prepared"] is True
    assert features["cursor_options"]["cursor_class"] is MySQLCursor


def test_sync_cursor_context_passes_cursor_options() -> None:
    """Sync cursor wrappers should forward SQLSpec-owned cursor kwargs."""
    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value = cursor

    with MysqlConnectorSyncCursor(connection, {"prepared": True, "raw": True}) as entered:
        assert entered is cursor

    connection.cursor.assert_called_once_with(prepared=True, raw=True)


async def test_async_cursor_context_passes_cursor_options() -> None:
    """Async cursor wrappers should forward SQLSpec-owned cursor kwargs."""
    connection = AsyncMock()
    cursor = AsyncMock()
    connection.cursor.return_value = cursor

    async with MysqlConnectorAsyncCursor(connection, {"prepared": True, "raw": True}) as entered:
        assert entered is cursor

    connection.cursor.assert_awaited_once_with(prepared=True, raw=True)


def test_sync_create_connection_forwards_local_infile_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connection creation should forward mysql-connector's local infile gate."""
    calls: list[dict[str, Any]] = []
    connection = MagicMock()

    def connect(**kwargs: Any) -> MagicMock:
        calls.append(kwargs)
        return connection

    monkeypatch.setattr("sqlspec.adapters.mysqlconnector.config.mysql.connector.connect", connect)
    MysqlConnectorSyncConfig(connection_config={"allow_local_infile": True}).create_connection()

    assert calls[0]["allow_local_infile"] is True
    assert "local_infile" not in calls[0]


async def test_async_create_connection_forwards_local_infile_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Async connection creation should forward mysql-connector's local infile gate."""
    calls: list[dict[str, Any]] = []
    connection = AsyncMock()

    async def connect(**kwargs: Any) -> AsyncMock:
        calls.append(kwargs)
        return connection

    monkeypatch.setattr("sqlspec.adapters.mysqlconnector.config.mysqlconnector_aio.connect", connect)

    config = MysqlConnectorAsyncConfig(connection_config={"allow_local_infile": True})
    await config.create_connection()

    assert calls[0]["allow_local_infile"] is True
    assert "local_infile" not in calls[0]


def test_sync_create_connection_passes_local_infile_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    """Connection creation should pass the local infile gate explicitly to the driver."""
    calls: list[dict[str, Any]] = []
    connection = MagicMock()

    def connect(**kwargs: Any) -> MagicMock:
        calls.append(kwargs)
        return connection

    monkeypatch.setattr("sqlspec.adapters.mysqlconnector.config.mysql.connector.connect", connect)
    MysqlConnectorSyncConfig().create_connection()

    assert calls[0]["allow_local_infile"] is False


def test_sync_create_connection_applies_autocommit(monkeypatch: pytest.MonkeyPatch) -> None:
    """The sync connector exposes autocommit as a property; it must be set directly."""
    connection: Any = SimpleNamespace(autocommit=None)
    monkeypatch.setattr("sqlspec.adapters.mysqlconnector.config.mysql.connector.connect", lambda **_kwargs: connection)
    config = MysqlConnectorSyncConfig(connection_config={"host": "localhost", "autocommit": True})

    assert config.create_connection() is connection
    assert connection.autocommit is True


async def test_async_create_connection_applies_autocommit(monkeypatch: pytest.MonkeyPatch) -> None:
    """The async connector exposes set_autocommit; it must be awaited directly."""
    recorded: list[bool] = []

    async def _set_autocommit(value: bool) -> None:
        recorded.append(value)

    connection = SimpleNamespace(set_autocommit=_set_autocommit)

    async def _connect(**_kwargs: object) -> SimpleNamespace:
        return connection

    monkeypatch.setattr("sqlspec.adapters.mysqlconnector.config.mysqlconnector_aio.connect", _connect)
    config = MysqlConnectorAsyncConfig(connection_config={"host": "localhost", "autocommit": False})

    assert await config.create_connection() is connection
    assert recorded == [False]


def test_build_connection_config_parses_url_dsn() -> None:
    """DSN URLs should be parsed into individual connection parameters."""
    cfg = build_connection_config({
        "dsn": "mysql://testuser:secret@remotehost:3307/appdb?ssl_disabled=true&connect_timeout=15"
    })
    assert "dsn" not in cfg
    assert cfg["user"] == "testuser"
    assert cfg["password"] == "secret"
    assert cfg["host"] == "remotehost"
    assert cfg["port"] == 3307
    assert cfg["database"] == "appdb"
    assert cfg["ssl_disabled"] is True
    assert "connect_timeout" not in cfg
    assert cfg["connection_timeout"] == 15


def test_build_connection_config_discrete_args_override_dsn() -> None:
    """Discrete keyword arguments should override values parsed from the DSN."""
    cfg = build_connection_config({
        "dsn": "mysql://dsnuser:dsnpass@dsnhost:3307/dsndb",
        "user": "override_user",
        "port": 3308,
    })
    assert "dsn" not in cfg
    assert cfg["user"] == "override_user"
    assert cfg["password"] == "dsnpass"
    assert cfg["host"] == "dsnhost"
    assert cfg["port"] == 3308
    assert cfg["database"] == "dsndb"


def test_build_connection_config_parses_key_value_dsn() -> None:
    """Key-value semicolon separated DSNs should be parsed."""
    cfg = build_connection_config({"dsn": "user=kvuser;password=kvpass;host=kvhost;database=kvdb;port=3309"})
    assert "dsn" not in cfg
    assert cfg["user"] == "kvuser"
    assert cfg["password"] == "kvpass"
    assert cfg["host"] == "kvhost"
    assert cfg["database"] == "kvdb"
    assert cfg["port"] == 3309


def test_sync_config_with_dsn_does_not_forward_dsn_to_connect(monkeypatch: pytest.MonkeyPatch) -> None:
    """MysqlConnectorSyncConfig with DSN must pop DSN and pass parsed params to connect()."""
    calls: list[dict[str, Any]] = []
    fake_conn = MagicMock()

    def connect(**kwargs: Any) -> MagicMock:
        calls.append(kwargs)
        return fake_conn

    monkeypatch.setattr("sqlspec.adapters.mysqlconnector.config.mysql.connector.connect", connect)
    config = MysqlConnectorSyncConfig(
        connection_config={"dsn": "mysql://user1:pass1@dbhost:3306/production", "raise_on_warnings": True}
    )
    conn = config.create_connection()

    assert conn is fake_conn
    assert len(calls) == 1
    assert "dsn" not in calls[0]
    assert calls[0]["user"] == "user1"
    assert calls[0]["password"] == "pass1"
    assert calls[0]["host"] == "dbhost"
    assert calls[0]["database"] == "production"
    assert calls[0]["raise_on_warnings"] is True


def test_build_connection_config_normalizes_aliases() -> None:
    """Username and db aliases should map to user and database."""
    cfg = build_connection_config({"username": "alias_user", "db": "alias_db"})
    assert "username" not in cfg
    assert "db" not in cfg
    assert cfg["user"] == "alias_user"
    assert cfg["database"] == "alias_db"


@pytest.mark.parametrize("failure", [RuntimeError("hook failed"), asyncio.CancelledError()])
async def test_async_connection_closes_when_initialization_fails(
    monkeypatch: pytest.MonkeyPatch, failure: BaseException
) -> None:
    from sqlspec.adapters.mysqlconnector import config as config_module

    connection = MagicMock()
    connection.set_autocommit = AsyncMock()
    connection.close = AsyncMock()
    monkeypatch.setattr(config_module.mysqlconnector_aio, "connect", AsyncMock(return_value=connection))
    config = MysqlConnectorAsyncConfig(driver_features={"on_connection_create": AsyncMock(side_effect=failure)})

    with pytest.raises(type(failure)):
        await config.create_connection()

    connection.close.assert_awaited_once()


@pytest.mark.parametrize("reset_session, calls", [(True, 2), (False, 1)])
async def test_async_pool_reinitializes_reset_sessions(reset_session: bool, calls: int) -> None:
    physical = MagicMock()
    connection = MagicMock(_cnx=physical)
    connection.close = AsyncMock()
    pool = MagicMock(get_connection=AsyncMock(return_value=connection))
    hook = AsyncMock()
    config = MysqlConnectorAsyncConfig(
        connection_config={"pool_reset_session": reset_session},
        connection_instance=pool,
        driver_features={"on_connection_create": hook},
    )
    assert await config._acquire_async_connection() is connection
    assert await config._acquire_async_connection() is connection
    assert hook.await_count == calls


@pytest.mark.parametrize("failure", [RuntimeError("hook failed"), asyncio.CancelledError()])
async def test_async_pool_returns_connection_after_hook_failure(failure: BaseException) -> None:
    connection = MagicMock()
    connection.close = AsyncMock()
    config = MysqlConnectorAsyncConfig(
        connection_instance=MagicMock(get_connection=AsyncMock(return_value=connection)),
        driver_features={"on_connection_create": AsyncMock(side_effect=failure)},
    )
    with pytest.raises(type(failure)):
        await config._acquire_async_connection()
    connection.close.assert_awaited_once()


async def test_async_pool_unavailable_preserves_standalone_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.adapters.mysqlconnector import config as config_module
    from sqlspec.exceptions import ImproperConfigurationError

    monkeypatch.setattr(config_module, "MysqlConnectorAsyncPool", None)
    connection = MagicMock(close=AsyncMock())
    monkeypatch.setattr(config_module.mysqlconnector_aio, "connect", AsyncMock(return_value=connection))
    assert await MysqlConnectorAsyncConfig()._acquire_async_connection() is connection
    with pytest.raises(ImproperConfigurationError, match=r"9\.4"):
        await MysqlConnectorAsyncConfig(connection_config={"pool_size": 2})._acquire_async_connection()


def test_sync_config_imports_without_native_async_pooling() -> None:
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            """
import importlib.abc
import sys
import mysql.connector.aio

sys.modules.pop("mysql.connector.aio.pooling", None)

class MissingAsyncPool(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname, path, target=None):
        if fullname == "mysql.connector.aio.pooling":
            raise ModuleNotFoundError(fullname, name=fullname)
        return None

sys.meta_path.insert(0, MissingAsyncPool())
from sqlspec.adapters.mysqlconnector import MysqlConnectorSyncConfig
assert MysqlConnectorSyncConfig().connection_config["host"] == "localhost"
""",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stderr


def test_sync_create_pool_preserves_zero_pool_size(monkeypatch: pytest.MonkeyPatch) -> None:
    """MysqlConnectorSyncConfig._create_pool must preserve explicit pool_size=0."""
    from sqlspec.adapters.mysqlconnector import config as cfg_module

    pool_kwargs: list[dict[str, Any]] = []

    class _FakePool:
        def __init__(self, **kwargs: Any) -> None:
            pool_kwargs.append(kwargs)

    monkeypatch.setattr(cfg_module, "MysqlConnectorConnectionPool", _FakePool)
    config = MysqlConnectorSyncConfig(connection_config={"pool_size": 0})
    config._create_pool()

    assert len(pool_kwargs) == 1
    assert pool_kwargs[0]["pool_size"] == 0


def test_charset_defaults_to_utf8mb4() -> None:
    assert MysqlConnectorSyncConfig().connection_config["charset"] == "utf8mb4"
    assert MysqlConnectorAsyncConfig().connection_config["charset"] == "utf8mb4"


def test_sync_close_pool_drains_cnx_queue() -> None:
    import queue
    from typing import cast

    conn1 = MagicMock()
    conn2 = MagicMock()
    cnx_queue: queue.Queue[Any] = queue.Queue()
    cnx_queue.put_nowait(conn1)
    cnx_queue.put_nowait(conn2)
    fake_pool = SimpleNamespace(_cnx_queue=cnx_queue)
    config = MysqlConnectorSyncConfig(connection_instance=cast("Any", fake_pool))

    config.close_pool()

    conn1.close.assert_called_once()
    conn2.close.assert_called_once()
    assert config.connection_instance is None


@pytest.mark.parametrize("pool_reset_session", [False, True])
def test_sync_connection_context_rolls_back_when_autocommit_disabled(pool_reset_session: bool) -> None:
    pooled_conn = MagicMock(autocommit=False, in_transaction=False)
    fake_pool = MagicMock(get_connection=MagicMock(return_value=pooled_conn))
    config = MysqlConnectorSyncConfig(
        connection_config={"pool_reset_session": pool_reset_session}, connection_instance=fake_pool
    )

    with config.provide_connection() as conn:
        assert conn is pooled_conn

    pooled_conn.rollback.assert_called_once()
    pooled_conn.close.assert_called_once()


def test_mysqlconnector_async_config_initialization_order() -> None:
    """MysqlConnectorAsyncConfig normalizes connection_config before super().__init__."""
    config = MysqlConnectorAsyncConfig(connection_config={"allow_local_infile": True, "database": "db1"})
    assert config.connection_config["allow_local_infile"] is True
    assert config.connection_config["database"] == "db1"


def test_mysqlconnector_async_config_inherited_methods() -> None:
    """MysqlConnectorAsyncConfig provides connection and session via AsyncDatabaseConfig inheritance."""
    config = MysqlConnectorAsyncConfig(connection_config={"allow_local_infile": True, "database": "db1"})
    conn_ctx = config.provide_connection()
    assert conn_ctx is not None
    session_ctx = config.provide_session()
    assert session_ctx is not None


def test_mysqlconnectorsyncconfig_replica_shorthands_preserve_overrides() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorSyncConfig

    config = MysqlConnectorSyncConfig(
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


def test_mysqlconnectorsyncconfig_derive_alias_overrides_replace_inherited_values() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorSyncConfig

    config = MysqlConnectorSyncConfig(
        connection_config={"host": "writer", "user": "writer", "password": "old", "database": "app"}
    )
    derived = config.derive_pool(username="reader", passwd="new", db="reporting")
    assert derived.connection_config["user"] == "reader"
    assert derived.connection_config["password"] == "new"
    assert derived.connection_config.get("database", derived.connection_config.get("db")) == "reporting"
    assert config.connection_config["user"] == "writer"


def test_mysqlconnectorsyncconfig_explicit_read_write_replica_preserves_init_command() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorSyncConfig

    config = MysqlConnectorSyncConfig(
        replicas=[{"host": "replica", "read_only": False, "init_command": "SET @probe = 1"}]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"
    assert "read_only" not in replica.connection_config


def test_mysqlconnectorasyncconfig_replica_shorthands_preserve_overrides() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorAsyncConfig

    config = MysqlConnectorAsyncConfig(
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


def test_mysqlconnectorasyncconfig_derive_alias_overrides_replace_inherited_values() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorAsyncConfig

    config = MysqlConnectorAsyncConfig(
        connection_config={"host": "writer", "user": "writer", "password": "old", "database": "app"}
    )
    derived = config.derive_pool(username="reader", passwd="new", db="reporting")
    assert derived.connection_config["user"] == "reader"
    assert derived.connection_config["password"] == "new"
    assert derived.connection_config.get("database", derived.connection_config.get("db")) == "reporting"
    assert config.connection_config["user"] == "writer"


def test_mysqlconnectorasyncconfig_explicit_read_write_replica_preserves_init_command() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorAsyncConfig

    config = MysqlConnectorAsyncConfig(
        replicas=[{"host": "replica", "read_only": False, "init_command": "SET @probe = 1"}]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"
    assert "read_only" not in replica.connection_config


def test_mysqlconnectorsyncconfig_replica_readonly_is_idempotent_and_validates_endpoints() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorSyncConfig
    from sqlspec.exceptions import ImproperConfigurationError

    config = MysqlConnectorSyncConfig(
        connection_config={"init_command": "set session transaction read only"}, replicas=["mariadb://replica:3307"]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "set session transaction read only"
    with pytest.raises(ImproperConfigurationError):
        MysqlConnectorSyncConfig(replicas=True)
    with pytest.raises(ImproperConfigurationError):
        MysqlConnectorSyncConfig(replicas=["postgres://replica"])
    with pytest.raises(ImproperConfigurationError):
        MysqlConnectorSyncConfig(replicas=[""])


def test_mysqlconnector_derived_pools_own_distinct_native_names_and_readonly_state() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorSyncConfig

    primary = MysqlConnectorSyncConfig(
        connection_config={"pool_name": "primary", "pool_reset_session": True}, replicas=["reader"]
    )
    derived = primary.derive_pool()
    assert derived.connection_config.get("pool_name") is None
    assert primary.derive_pool(pool_name="other").connection_config["pool_name"] == "other"
    reader = primary.replica_groups["default"].configs[0]
    assert reader.connection_config.get("pool_name") is None
    assert reader.connection_config["pool_reset_session"] is False
    assert primary.connection_config["pool_reset_session"] is True


def test_mysqlconnectorasyncconfig_replica_readonly_is_idempotent_and_validates_endpoints() -> None:
    from sqlspec.adapters.mysqlconnector.config import MysqlConnectorAsyncConfig
    from sqlspec.exceptions import ImproperConfigurationError

    config = MysqlConnectorAsyncConfig(
        connection_config={"init_command": "set session transaction read only"}, replicas=["mariadb://replica:3307"]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "set session transaction read only"
    with pytest.raises(ImproperConfigurationError):
        MysqlConnectorAsyncConfig(replicas=True)
    with pytest.raises(ImproperConfigurationError):
        MysqlConnectorAsyncConfig(replicas=["postgres://replica"])
    with pytest.raises(ImproperConfigurationError):
        MysqlConnectorAsyncConfig(replicas=[""])


@pytest.mark.parametrize("config_cls", [MysqlConnectorSyncConfig, MysqlConnectorAsyncConfig])
@pytest.mark.parametrize("override_key", ["dsn", "url", "connection_string"])
def test_mysqlconnector_dsn_override_replaces_inherited_primary_endpoint(
    config_cls: type[MysqlConnectorSyncConfig] | type[MysqlConnectorAsyncConfig], override_key: str
) -> None:
    """Supplying a DSN override clears inherited primary endpoint parameters."""
    primary = config_cls(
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


def test_sync_provide_session_detaches_driver_on_exit() -> None:
    pooled_conn = MagicMock(autocommit=True, in_transaction=False)
    fake_pool = MagicMock(get_connection=MagicMock(return_value=pooled_conn))
    config = MysqlConnectorSyncConfig(connection_instance=fake_pool)

    with config.provide_session() as session:
        assert session.connection is pooled_conn

    assert session.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        session.execute("SELECT 1")


async def test_async_provide_session_detaches_driver_on_exit() -> None:
    pooled_conn = MagicMock(autocommit=True, in_transaction=False, close=AsyncMock(), rollback=AsyncMock())
    fake_pool = MagicMock(get_connection=AsyncMock(return_value=pooled_conn))
    config = MysqlConnectorAsyncConfig(connection_instance=fake_pool)

    async with config.provide_session() as session:
        assert session.connection is pooled_conn

    assert session.connection is _CLOSED_CONNECTION
    with pytest.raises(ImproperConfigurationError, match="already closed"):
        await session.execute("SELECT 1")


def test_sync_provide_session_releases_and_detaches_when_prepare_driver_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    pooled_conn = MagicMock(autocommit=True, in_transaction=False)
    fake_pool = MagicMock(get_connection=MagicMock(return_value=pooled_conn))
    config = MysqlConnectorSyncConfig(connection_instance=fake_pool)
    seen: list[Any] = []

    def fail_prepare(driver: Any) -> Any:
        seen.append(driver)
        raise RuntimeError("prepare boom")

    monkeypatch.setattr(config, "_prepare_driver", fail_prepare)

    with pytest.raises(RuntimeError, match="prepare boom"), config.provide_session():
        pass

    pooled_conn.close.assert_called_once()
    assert seen[0].connection is _CLOSED_CONNECTION


async def test_async_provide_session_releases_and_detaches_when_prepare_driver_fails(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pooled_conn = MagicMock(autocommit=True, in_transaction=False, close=AsyncMock(), rollback=AsyncMock())
    fake_pool = MagicMock(get_connection=AsyncMock(return_value=pooled_conn))
    config = MysqlConnectorAsyncConfig(connection_instance=fake_pool)
    seen: list[Any] = []

    def fail_prepare(driver: Any) -> Any:
        seen.append(driver)
        raise RuntimeError("prepare boom")

    monkeypatch.setattr(config, "_prepare_driver", fail_prepare)

    with pytest.raises(RuntimeError, match="prepare boom"):
        async with config.provide_session():
            pass

    pooled_conn.close.assert_awaited_once()
    assert seen[0].connection is _CLOSED_CONNECTION


def test_mysqlconnector_async_derived_pools_own_distinct_native_names_and_readonly_state() -> None:
    primary = MysqlConnectorAsyncConfig(
        connection_config={"pool_name": "primary", "pool_reset_session": True}, replicas=["reader"]
    )
    derived = primary.derive_pool()
    assert derived.connection_config.get("pool_name") is None
    assert primary.derive_pool(pool_name="other").connection_config["pool_name"] == "other"
    reader = primary.replica_groups["default"].configs[0]
    assert reader.connection_config.get("pool_name") is None
    assert reader.connection_config["pool_reset_session"] is False
    assert primary.connection_config["pool_reset_session"] is True


def _make_mysqlconnector_async_mock_conn() -> MagicMock:
    cursor = MagicMock(execute=AsyncMock(), close=AsyncMock())
    return MagicMock(
        autocommit=True,
        in_transaction=False,
        _cnx=MagicMock(unread_result=False),
        cursor=AsyncMock(return_value=cursor),
        close=AsyncMock(),
        rollback=AsyncMock(),
    )


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc", "expected_mapped"),
    [
        (mc_errors.PoolError("pool exhausted"), ConnectionTimeoutError),
        (mc_errors.InterfaceError("lost"), DatabaseConnectionError),
        (mc_errors.OperationalError(errno=2003, msg="Can't connect"), DatabaseConnectionError),
        (mc_errors.OperationalError(errno=1205, msg="Lock wait timeout"), OperationalError),
    ],
)
def test_mysqlconnector_sync_read_replica_failover_maps_driver_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc: Exception, expected_mapped: type[Exception]
) -> None:
    """Sync pool creation and acquire errors map to SQLSpec errors and fail over replicas."""
    healthy_conn = MagicMock(
        autocommit=True,
        in_transaction=False,
        _cnx=MagicMock(unread_result=False),
        close=MagicMock(),
        rollback=MagicMock(),
    )

    def fake_pool(**kwargs: Any) -> Any:
        if kwargs.get("host") == "r1":
            raise driver_exc
        return MagicMock(get_connection=MagicMock(return_value=healthy_conn))

    monkeypatch.setattr(mysqlconnector_config_module, "MysqlConnectorConnectionPool", fake_pool)
    config = MysqlConnectorSyncConfig(
        connection_config={"host": "writer", "user": "app", "database": "db"}, replicas=["r1", "r2"]
    )
    with getattr(config, method)() as acquired:
        conn = acquired if method == "provide_replica_connection" else acquired.connection
        assert conn is healthy_conn

    failing_only = MysqlConnectorSyncConfig(connection_config={"host": "r1", "user": "app", "database": "db"})
    with pytest.raises(expected_mapped) as exc_info, failing_only.provide_connection():
        pass
    assert exc_info.value.__cause__ is driver_exc


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc", "expected_mapped"),
    [
        (mc_errors.PoolError("pool exhausted"), ConnectionTimeoutError),
        (mc_errors.InterfaceError("lost"), DatabaseConnectionError),
        (mc_errors.OperationalError(errno=1040, msg="Too many connections"), DatabaseConnectionError),
    ],
)
async def test_mysqlconnector_async_read_replica_failover_maps_driver_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc: Exception, expected_mapped: type[Exception]
) -> None:
    """Async pool creation and acquire errors map to SQLSpec errors and fail over replicas."""
    healthy_conn = _make_mysqlconnector_async_mock_conn()

    def fake_async_pool(**kwargs: Any) -> Any:
        if kwargs.get("host") == "r1":
            return MagicMock(initialize_pool=AsyncMock(side_effect=driver_exc), close_pool=AsyncMock())
        return MagicMock(initialize_pool=AsyncMock(), get_connection=AsyncMock(return_value=healthy_conn))

    monkeypatch.setattr(mysqlconnector_config_module, "MysqlConnectorAsyncPool", fake_async_pool)
    config = MysqlConnectorAsyncConfig(
        connection_config={"host": "writer", "user": "app", "database": "db"}, replicas=["r1", "r2"]
    )
    async with getattr(config, method)() as acquired:
        conn = acquired if method == "provide_replica_connection" else acquired.connection
        assert conn is healthy_conn

    failing_only = MysqlConnectorAsyncConfig(connection_config={"host": "r1", "user": "app", "database": "db"})
    with pytest.raises(expected_mapped) as exc_info:
        async with failing_only.provide_connection():
            pass
    assert exc_info.value.__cause__ is driver_exc


def test_mysqlconnector_sync_hook_runtime_error_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """User hook RuntimeError propagates through sync provide_replica_session without failover."""
    hook_conn = MagicMock(
        autocommit=True,
        in_transaction=False,
        _cnx=MagicMock(unread_result=False),
        close=MagicMock(),
        rollback=MagicMock(),
    )
    monkeypatch.setattr(
        mysqlconnector_config_module,
        "MysqlConnectorConnectionPool",
        lambda **_kwargs: MagicMock(get_connection=MagicMock(return_value=hook_conn)),
    )

    def failing_hook(_conn: Any) -> None:
        raise RuntimeError("hook boom")

    config = MysqlConnectorSyncConfig(
        connection_config={"host": "writer"},
        driver_features={"on_connection_create": failing_hook},
        replicas=["r1", "r2"],
    )
    with pytest.raises(RuntimeError, match="hook boom"), config.provide_replica_session():
        pass
    hook_conn.close.assert_called_once()


@pytest.mark.parametrize(("pool_reset_session", "expected_calls"), [(False, 1), (True, 2)])
def test_mysqlconnector_sync_replica_session_read_only_across_checkouts(
    monkeypatch: pytest.MonkeyPatch, pool_reset_session: bool, expected_calls: int
) -> None:
    """Sync replicas set read-only before hook and re-apply it on checkout when pool_reset_session is enabled."""
    events: list[str] = []
    raw_cnx = MagicMock(unread_result=False)
    cursor = MagicMock(execute=MagicMock(side_effect=lambda sql: events.append(f"sql:{sql}")), close=MagicMock())
    replica_conn = MagicMock(
        autocommit=True,
        in_transaction=False,
        _cnx=raw_cnx,
        cursor=MagicMock(return_value=cursor),
        close=MagicMock(),
        rollback=MagicMock(),
    )
    monkeypatch.setattr(
        mysqlconnector_config_module,
        "MysqlConnectorConnectionPool",
        lambda **_kwargs: MagicMock(get_connection=MagicMock(return_value=replica_conn)),
    )

    config = MysqlConnectorSyncConfig(
        connection_config={"host": "writer", "init_command": "SET @probe = 1"},
        driver_features={"on_connection_create": lambda _c: events.append("hook")},
        replicas=[{"host": "reader", "pool_reset_session": pool_reset_session}],
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"

    with config.provide_replica_session():
        pass
    with config.provide_replica_session():
        pass

    assert events == ["sql:SET SESSION TRANSACTION READ ONLY", "hook"] * expected_calls


@pytest.mark.parametrize(("pool_reset_session", "expected_calls"), [(False, 1), (True, 2)])
async def test_mysqlconnector_async_replica_session_read_only_across_checkouts(
    monkeypatch: pytest.MonkeyPatch, pool_reset_session: bool, expected_calls: int
) -> None:
    """Async replicas set read-only before hook and re-apply it on checkout when pool_reset_session is enabled."""
    events: list[str] = []
    raw_cnx = MagicMock(unread_result=False)
    cursor = MagicMock(execute=AsyncMock(side_effect=lambda sql: events.append(f"sql:{sql}")), close=AsyncMock())
    replica_conn = MagicMock(
        autocommit=True,
        in_transaction=False,
        _cnx=raw_cnx,
        cursor=AsyncMock(return_value=cursor),
        close=AsyncMock(),
        rollback=AsyncMock(),
    )
    monkeypatch.setattr(
        mysqlconnector_config_module,
        "MysqlConnectorAsyncPool",
        lambda **_kwargs: MagicMock(initialize_pool=AsyncMock(), get_connection=AsyncMock(return_value=replica_conn)),
    )

    async def on_create(_conn: Any) -> None:
        events.append("hook")

    config = MysqlConnectorAsyncConfig(
        connection_config={"host": "writer", "init_command": "SET @probe = 1"},
        driver_features={"on_connection_create": on_create},
        replicas=[{"host": "reader", "pool_reset_session": pool_reset_session}],
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"

    async with config.provide_replica_session():
        pass
    async with config.provide_replica_session():
        pass

    assert events == ["sql:SET SESSION TRANSACTION READ ONLY", "hook"] * expected_calls


@pytest.mark.parametrize(
    ("autocommit", "in_transaction", "expected_rollback"), [(False, False, 1), (True, False, 0), (True, True, 1)]
)
async def test_mysqlconnector_async_rollback_and_close_handles_async_autocommit_property(
    autocommit: bool, in_transaction: bool, expected_rollback: int
) -> None:
    """Async connection release avoids sync .autocommit ProgrammingError and respects active transactions."""

    class _FakeAsyncConnection:
        def __init__(self) -> None:
            self._autocommit = autocommit
            self.in_transaction = in_transaction
            self.rollback = AsyncMock()
            self.close = AsyncMock()

        @property
        def autocommit(self) -> bool:
            raise mc_errors.ProgrammingError(
                "The use of async properties are not supported by Python. "
                "Use `await get_autocommit()` to get the autocommit instead"
            )

    conn = _FakeAsyncConnection()
    await mysqlconnector_config_module._rollback_before_release_async(conn, None)

    assert conn.rollback.await_count == expected_rollback
    conn.close.assert_awaited_once()


@pytest.mark.parametrize(("autocommit", "expected_rollback"), [(False, 1), (True, 0)])
async def test_mysqlconnector_async_rollback_and_close_falls_back_to_get_autocommit(
    autocommit: bool, expected_rollback: int
) -> None:
    """Async connection release falls back to get_autocommit when _autocommit is absent."""

    class _FakeAsyncConnectionNoAttr:
        def __init__(self) -> None:
            self.in_transaction = False
            self.get_autocommit = AsyncMock(return_value=autocommit)
            self.rollback = AsyncMock()
            self.close = AsyncMock()

        @property
        def autocommit(self) -> bool:
            raise mc_errors.ProgrammingError("Use `await get_autocommit()` instead")

    conn = _FakeAsyncConnectionNoAttr()
    await mysqlconnector_config_module._rollback_before_release_async(conn, None)

    conn.get_autocommit.assert_awaited_once()
    assert conn.rollback.await_count == expected_rollback
    conn.close.assert_awaited_once()


def test_mysqlconnector_custom_statement_config_and_driver_feature_serializers() -> None:
    """MysqlConnector honors custom StatementConfig and custom JSON driver features."""

    def custom_serializer(data: object) -> str:
        return str(data)

    def custom_deserializer(data: str) -> object:
        return data

    features: MysqlConnectorDriverFeatures = {
        "json_serializer": custom_serializer,
        "json_deserializer": custom_deserializer,
    }
    custom_statement_config = StatementConfig(dialect="custom")
    config = MysqlConnectorSyncConfig(
        connection_config={"host": "localhost", "port": 3306},
        statement_config=custom_statement_config,
        driver_features=features,
    )

    assert config.statement_config.dialect == "custom"
    assert config.driver_features["json_serializer"] is custom_serializer
    assert config.driver_features["json_deserializer"] is custom_deserializer


def test_mysqlconnector_alias_option_files_and_async_force_ipv6() -> None:
    """MysqlConnector maps aliases/option files, skips defaults for option files, and keeps force_ipv6 sync-only."""
    assert "force_ipv6" in MysqlConnectorSyncConnectionParams.__annotations__
    assert "force_ipv6" not in MysqlConnectorAsyncConnectionParams.__annotations__

    cfg = build_connection_config({
        "dsn": None,
        "url": "mysql://dsn_u:dsn_p@dsn_h:3307/dsn_db?socket=/tmp/mysql.sock&connect_timeout=7",
        "connection_string": "mysql://ignored:ignored@ignored/ignored",
        "passwd": "explicit_password",
    })
    assert "dsn" not in cfg
    assert "url" not in cfg
    assert "connection_string" not in cfg
    assert "passwd" not in cfg
    assert "connect_timeout" not in cfg
    assert cfg["password"] == "explicit_password"
    assert cfg["connection_timeout"] == 7
    assert cfg["unix_socket"] == "/tmp/mysql.sock"

    opt_cfg = build_connection_config({"read_default_file": "/etc/my.cnf", "read_default_group": "app"})
    assert opt_cfg["option_files"] == "/etc/my.cnf"
    assert opt_cfg["option_groups"] == "app"
    assert "read_default_file" not in opt_cfg
    assert "read_default_group" not in opt_cfg
    assert "host" not in opt_cfg
    assert "port" not in opt_cfg
    assert "charset" not in opt_cfg
    assert "allow_local_infile" not in opt_cfg

    with pytest.raises(ImproperConfigurationError, match="ssl_mode"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl_mode=REQUIRED"})
    with pytest.raises(ImproperConfigurationError, match="ssl"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl=true"})


@pytest.mark.parametrize("timeout_key", ["connection_timeout", "connect_timeout", "read_timeout", "write_timeout"])
@pytest.mark.parametrize("bad_value", [1.5, 5.0, -1, True, False, "5"])
def test_mysqlconnector_rejects_non_int_or_negative_timeouts(timeout_key: str, bad_value: Any) -> None:
    """mysql-connector timeouts must be non-negative integers."""
    with pytest.raises(ImproperConfigurationError, match="non-negative integer"):
        build_connection_config({timeout_key: bad_value})


@pytest.mark.parametrize(
    ("query", "expected_key", "expected_value"),
    [
        ("read_timeout=5", "read_timeout", 5),
        ("write_timeout=0", "write_timeout", 0),
        ("connect_timeout=12", "connection_timeout", 12),
    ],
)
def test_mysqlconnector_dsn_coerces_integral_timeouts_to_int(
    query: str, expected_key: str, expected_value: int
) -> None:
    """Integer-valued DSN timeout strings are coerced to int for mysql-connector."""
    cfg = build_connection_config({"dsn": f"mysql://u:p@h/db?{query}"})
    assert cfg[expected_key] == expected_value
    assert type(cfg[expected_key]) is int


@pytest.mark.parametrize("query", ["read_timeout=1.5", "write_timeout=-2", "connection_timeout=0.5"])
def test_mysqlconnector_dsn_rejects_fractional_or_negative_timeouts(query: str) -> None:
    """Fractional or negative DSN timeouts raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="non-negative integer"):
        build_connection_config({"dsn": f"mysql://u:p@h/db?{query}"})


def test_mysqlconnector_dns_srv_port_handling() -> None:
    """dns_srv=True omits default port and rejects an explicit port from dict or DSN."""
    cfg = build_connection_config({"host": "_mysql._tcp.example.com", "dns_srv": True})
    assert "port" not in cfg

    dsn_cfg = build_connection_config({"dsn": "mysql://u:p@srv.example.com/db?dns_srv=true"})
    assert "port" not in dsn_cfg

    with pytest.raises(ImproperConfigurationError, match="dns_srv"):
        build_connection_config({"host": "srv.example.com", "dns_srv": True, "port": 3306})
    with pytest.raises(ImproperConfigurationError, match="dns_srv"):
        build_connection_config({"dsn": "mysql://u:p@srv.example.com:3307/db?dns_srv=true"})


def test_mysqlconnector_derive_overrides_option_file_aliases() -> None:
    """derive_pool normalizes read_default_file and read_default_group overrides over inherited option keys."""
    primary = MysqlConnectorSyncConfig(connection_config={"option_files": "/etc/a.cnf", "option_groups": "client"})
    derived = primary.derive_pool(read_default_file="/etc/b.cnf", read_default_group="app")
    assert derived.connection_config["option_files"] == "/etc/b.cnf"
    assert derived.connection_config["option_groups"] == "app"
    assert "read_default_file" not in derived.connection_config
    assert "read_default_group" not in derived.connection_config


def test_mysqlconnector_sync_create_pool_rejects_failover() -> None:
    """Sync MySQLConnectionPool rejects failover and directs callers to replicas=."""
    config = MysqlConnectorSyncConfig(connection_config={"failover": [{"host": "r1"}]})
    with pytest.raises(ImproperConfigurationError, match="replicas="):
        config._create_pool()


@pytest.mark.parametrize(
    ("query", "key", "expected"),
    [
        ("client_flags=2048", "client_flags", 2048),
        ("client_flags=2048,-2", "client_flags", [2048, -2]),
        ("tls_versions=TLSv1.2,TLSv1.3", "tls_versions", ["TLSv1.2", "TLSv1.3"]),
        (
            "tls_ciphersuites=TLS_AES_256_GCM_SHA384,TLS_CHACHA20_POLY1305_SHA256",
            "tls_ciphersuites",
            ["TLS_AES_256_GCM_SHA384", "TLS_CHACHA20_POLY1305_SHA256"],
        ),
    ],
)
def test_mysqlconnector_dsn_parses_client_flags_and_tls_lists(query: str, key: str, expected: Any) -> None:
    """DSN client_flags, tls_versions, and tls_ciphersuites parse into native driver types."""
    cfg = build_connection_config({"dsn": f"mysql://u:p@h/db?{query}"})
    assert cfg[key] == expected


@pytest.mark.parametrize("query", ["client_flags=abc", "client_flags=,", "tls_versions=,", "tls_ciphersuites=,"])
def test_mysqlconnector_dsn_rejects_malformed_flags_or_tls_lists(query: str) -> None:
    """Malformed DSN client_flags or TLS list values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config({"dsn": f"mysql://u:p@h/db?{query}"})


@pytest.mark.parametrize("connection_config", [{"option_groups": ["app"]}, {"read_default_group": "app"}])
def test_mysqlconnector_option_groups_requires_option_files(connection_config: dict[str, Any]) -> None:
    """option_groups without option_files raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="option_files"):
        build_connection_config(connection_config)


@pytest.mark.parametrize("tls_config", [{"ssl_ca": "/ca.pem"}, {"ssl_disabled": True, "ssl_ca": "/ca.pem"}])
def test_mysqlconnector_sync_accepts_ssl_ca_without_client_cert_pair(tls_config: dict[str, Any]) -> None:
    """Sync mysql-connector allows ssl_ca-only TLS and ssl_disabled=True with ssl_ca."""
    config = MysqlConnectorSyncConfig(connection_config=tls_config)
    assert config.connection_config["ssl_ca"] == "/ca.pem"
    if "ssl_disabled" in tls_config:
        assert config.connection_config["ssl_disabled"] is True


@pytest.mark.parametrize(
    "tls_config",
    [
        {"ssl_ca": "/ca.pem"},
        {"ssl_cert": "/cert.pem"},
        {"ssl_key": "/key.pem"},
        {"ssl_ca": "/ca.pem", "ssl_cert": "/cert.pem"},
        {"ssl_ca": "/ca.pem", "ssl_key": "/key.pem"},
        {"ssl_disabled": True, "ssl_ca": "/ca.pem"},
    ],
)
def test_mysqlconnector_async_rejects_incomplete_tls_tuple(tls_config: dict[str, Any]) -> None:
    """Async mysql-connector rejects ssl_ca/ssl_cert/ssl_key without both ssl_cert and ssl_key."""
    with pytest.raises(ImproperConfigurationError, match="ssl_cert"):
        MysqlConnectorAsyncConfig(connection_config=tls_config)


@pytest.mark.parametrize(
    "tls_config",
    [
        {"ssl_cert": "/cert.pem", "ssl_key": "/key.pem"},
        {"ssl_ca": "/ca.pem", "ssl_cert": "/cert.pem", "ssl_key": "/key.pem"},
    ],
)
def test_mysqlconnector_async_accepts_complete_tls_pair(tls_config: dict[str, Any]) -> None:
    """Async mysql-connector accepts configurations that supply both ssl_cert and ssl_key."""
    config = MysqlConnectorAsyncConfig(connection_config=tls_config)
    assert config.connection_config["ssl_cert"] == "/cert.pem"
    assert config.connection_config["ssl_key"] == "/key.pem"


def test_mysqlconnector_typeddict_webauthn_and_int_timeouts() -> None:
    """webauthn_callback takes one str argument and timeout annotations are int."""
    from collections.abc import Callable
    from typing import NotRequired, get_args, get_type_hints

    hints = get_type_hints(MysqlConnectorSyncConnectionParams, include_extras=True)
    webauthn_inner = get_args(hints["webauthn_callback"])[0]
    assert Callable[[str], None] in get_args(webauthn_inner)
    assert str in get_args(webauthn_inner)
    assert hints["connection_timeout"] == NotRequired[int]
    assert hints["connect_timeout"] == NotRequired[int]
    assert hints["read_timeout"] == NotRequired[int]
    assert hints["write_timeout"] == NotRequired[int]


@pytest.mark.parametrize("config_cls", [MysqlConnectorSyncConfig, MysqlConnectorAsyncConfig])
def test_mysqlconnector_derive_pool_explicit_dsn_ignores_extra_endpoint_keys(config_cls: type[Any]) -> None:
    """derive_pool keeps an explicit top-level dsn ahead of endpoint keys in extra."""
    parent = config_cls(connection_config={"dsn": "mysql://writer_u@writer/rw"})
    derived = parent.derive_pool(
        dsn="mysql://reader_u@reader/ro",
        extra={
            "host": "stale_extra",
            "database": "stale_db",
            "user": "stale_u",
            "port": 3307,
            "connection_timeout": 15,
        },
    )
    resolved = build_connection_config(derived.connection_config)
    assert resolved["host"] == "reader"
    assert resolved["database"] == "ro"
    assert resolved["user"] == "reader_u"
    assert resolved["port"] == 3306
    assert resolved["connection_timeout"] == 15

    alias_extra = parent.derive_pool(dsn="mysql://reader_u@reader/ro", extra={"db": "stale_db", "username": "stale_u"})
    alias_resolved = build_connection_config(alias_extra.connection_config)
    assert alias_resolved["database"] == "ro"
    assert alias_resolved["user"] == "reader_u"


@pytest.mark.parametrize("config_cls", [MysqlConnectorSyncConfig, MysqlConnectorAsyncConfig])
@pytest.mark.parametrize(
    ("canonical_key", "parent_val", "alias_key", "alias_val"),
    [
        ("connection_timeout", 5, "connect_timeout", 30),
        ("database", "old_db", "db", "new_db"),
        ("user", "old_u", "username", "new_u"),
        ("password", "old_pw", "passwd", "new_pw"),
        ("option_files", "/old.cnf", "read_default_file", "/new.cnf"),
        ("allow_local_infile", False, "local_infile", True),
    ],
)
def test_mysqlconnector_derive_pool_extra_aliases_override_parent_canonical_key(
    config_cls: type[Any], canonical_key: str, parent_val: Any, alias_key: str, alias_val: Any
) -> None:
    """derive_pool extra alias overrides clear the inherited parent canonical key."""
    parent = config_cls(connection_config={"host": "db.internal", canonical_key: parent_val})
    derived = parent.derive_pool(connection_config_overrides={"extra": {alias_key: alias_val}})
    resolved = build_connection_config(derived.connection_config)
    assert resolved[canonical_key] == alias_val
    assert alias_key not in resolved
