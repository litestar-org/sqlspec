"""PyMySQL adapter configuration tests."""

import math
import ssl
import threading
from collections.abc import Mapping
from typing import Any, NotRequired, get_args, get_origin, get_type_hints
from unittest.mock import MagicMock

import pymysql
import pytest

import sqlspec.adapters.pymysql.pool as _pymysql_pool
from sqlspec.adapters.pymysql._typing import PyMysqlMySQLError
from sqlspec.adapters.pymysql.config import (
    PyMysqlConfig,
    PyMysqlConnectionParams,
    PyMysqlDriverFeatures,
    PyMysqlPoolParams,
    build_connection_config,
)
from sqlspec.adapters.pymysql.core import create_mapped_exception
from sqlspec.adapters.pymysql.pool import PyMysqlConnectionPool
from sqlspec.core import StatementConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, OperationalError


def _unwrap_not_required(annotation: object) -> object:
    if get_origin(annotation) is NotRequired:
        return get_args(annotation)[0]
    return annotation


def test_connection_params_type_current_pymysql_options() -> None:
    """Connection params should cover current PyMySQL connection kwargs."""
    expected_keys = {
        "host",
        "user",
        "password",
        "database",
        "port",
        "unix_socket",
        "charset",
        "collation",
        "sql_mode",
        "read_default_file",
        "read_default_group",
        "conv",
        "use_unicode",
        "client_flag",
        "cursorclass",
        "init_command",
        "connect_timeout",
        "read_timeout",
        "write_timeout",
        "autocommit",
        "allow_local_infile",
        "local_infile",
        "max_allowed_packet",
        "defer_connect",
        "auth_plugin_map",
        "bind_address",
        "binary_prefix",
        "program_name",
        "server_public_key",
        "ssl",
        "ssl_ca",
        "ssl_cert",
        "ssl_disabled",
        "ssl_key",
        "ssl_key_password",
        "ssl_verify_cert",
        "ssl_verify_identity",
        "extra",
    }

    assert expected_keys <= set(PyMysqlConnectionParams.__annotations__)


def test_ssl_connection_param_accepts_ssl_context_and_mapping() -> None:
    """The ssl parameter should accept both SSLContext and mapping-style config."""
    ssl_annotation = _unwrap_not_required(get_type_hints(PyMysqlConnectionParams, include_extras=True)["ssl"])
    ssl_args = set(get_args(ssl_annotation))

    assert ssl.SSLContext in ssl_args
    assert any(get_origin(arg) in {dict, Mapping} or arg in {dict, Mapping} for arg in ssl_args)


def test_create_pool_defaults_local_infile_off() -> None:
    """LOAD DATA LOCAL INFILE must be disabled unless explicitly opted in."""
    config = PyMysqlConfig(connection_config={})
    pool = config._create_pool()

    assert pool._connection_parameters["local_infile"] is False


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
    config = PyMysqlConfig(connection_config=connection_config)
    assert config.connection_config["local_infile"] is enabled
    assert "allow_local_infile" not in config.connection_config
    assert config.driver_features["enable_local_infile_bulk_load"] is enabled
    pool = config._create_pool()
    assert pool._connection_parameters["local_infile"] is enabled
    assert "allow_local_infile" not in pool._connection_parameters


@pytest.mark.parametrize("flag", ["local_infile", "allow_local_infile"])
def test_local_infile_explicit_bulk_disable(flag: str) -> None:
    config = PyMysqlConfig(connection_config={flag: True}, driver_features={"enable_local_infile_bulk_load": False})
    assert config.connection_config["local_infile"] is True
    assert config.driver_features["enable_local_infile_bulk_load"] is False


def test_create_pool_preserves_ssl_context_and_flat_tls_options() -> None:
    """SSLContext works without flat TLS keys and rejects mixing with flat ssl_* options."""
    context = ssl.create_default_context()
    clean_config = PyMysqlConfig(connection_config={"ssl": context, "ssl_disabled": False})
    clean_pool = clean_config._create_pool()
    assert clean_pool._connection_parameters["ssl"] is context
    assert clean_pool._connection_parameters["ssl_disabled"] is False

    with pytest.raises(ImproperConfigurationError, match="cannot combine"):
        PyMysqlConfig(
            connection_config={
                "ssl": context,
                "ssl_ca": "/certs/ca.pem",
                "ssl_cert": "/certs/client.pem",
                "ssl_key": "/certs/client-key.pem",
                "ssl_key_password": "secret",
                "ssl_verify_cert": True,
                "ssl_verify_identity": True,
                "ssl_disabled": False,
            }
        )


@pytest.mark.parametrize(
    ("overrides", "expected_mode", "expected_hostname", "expected_cafile"),
    [
        ({"ssl_ca": "/certs/ca.pem"}, ssl.CERT_REQUIRED, True, "/certs/ca.pem"),
        ({"ssl_ca": "/certs/ca.pem", "ssl": {"cipher": "HIGH"}}, ssl.CERT_REQUIRED, True, "/certs/ca.pem"),
        ({"ssl_ca": "/certs/ca.pem", "ssl_verify_cert": True}, ssl.CERT_REQUIRED, False, "/certs/ca.pem"),
        (
            {"ssl_ca": "/certs/ca.pem", "ssl_verify_cert": True, "ssl_verify_identity": True},
            ssl.CERT_REQUIRED,
            True,
            "/certs/ca.pem",
        ),
        ({"ssl_cert": "/certs/client.pem", "ssl_key": "/certs/client.key"}, ssl.CERT_REQUIRED, True, None),
    ],
)
def test_pymysql_flat_tls_normalizes_to_verifying_ssl_context(
    monkeypatch: pytest.MonkeyPatch,
    overrides: dict[str, Any],
    expected_mode: ssl.VerifyMode,
    expected_hostname: bool,
    expected_cafile: str | None,
) -> None:
    """Flat TLS options normalize into a verifying SSLContext and strip flat keys."""
    captured: list[tuple[str | None, str | None]] = []
    real_create_default_context = ssl.create_default_context

    class _FakeContext:
        def __init__(self) -> None:
            self.check_hostname = True
            self.verify_mode = ssl.CERT_REQUIRED
            self.options = 0
            self.loaded_cert: tuple[str, str | None, str | None] | None = None
            self.cipher: str | None = None

        def load_cert_chain(self, certfile: str, keyfile: str | None = None, password: str | None = None) -> None:
            self.loaded_cert = (certfile, keyfile, password)

        def set_ciphers(self, cipher: str) -> None:
            self.cipher = cipher

    def _fake_create_default_context(*, cafile: str | None = None, capath: str | None = None) -> _FakeContext:
        captured.append((cafile, capath))
        return _FakeContext()

    monkeypatch.setattr(ssl, "create_default_context", _fake_create_default_context)
    cfg = build_connection_config(overrides)
    monkeypatch.setattr(ssl, "create_default_context", real_create_default_context)

    ctx = cfg["ssl"]
    assert isinstance(ctx, _FakeContext)
    assert captured == [(expected_cafile, None)]
    assert ctx.verify_mode == expected_mode
    assert ctx.check_hostname is expected_hostname
    assert "ssl_ca" not in cfg
    assert "ssl_cert" not in cfg
    assert "ssl_key" not in cfg
    assert "ssl_verify_cert" not in cfg
    assert "ssl_verify_identity" not in cfg


def test_pymysql_option_file_ssl_with_verify_cert_false_sets_cert_none(
    tmp_path: Any, monkeypatch: pytest.MonkeyPatch
) -> None:
    """read_default_file ssl-* settings combined with ssl_verify_cert=False produce CERT_NONE."""
    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("", encoding="utf-8")
    my_cnf = tmp_path / "my.cnf"
    my_cnf.write_text(f"[client]\nssl-ca={ca_file}\n", encoding="utf-8")
    real_create_default_context = ssl.create_default_context
    captured: list[str | None] = []

    def _fake_create_default_context(*, cafile: str | None = None, capath: str | None = None) -> ssl.SSLContext:
        captured.append(cafile)
        return real_create_default_context()

    monkeypatch.setattr(ssl, "create_default_context", _fake_create_default_context)
    cfg = build_connection_config({"read_default_file": str(my_cnf), "ssl_verify_cert": False})

    ctx = cfg["ssl"]
    assert isinstance(ctx, ssl.SSLContext)
    assert captured == [str(ca_file)]
    assert ctx.check_hostname is False
    assert ctx.verify_mode == ssl.CERT_NONE
    assert "ssl_verify_cert" not in cfg


@pytest.mark.parametrize("bad_ssl", [True, "true", 1, 0, ""])
def test_pymysql_rejects_scalar_ssl_values(bad_ssl: Any) -> None:
    """Non-mapping, non-SSLContext, non-False ssl values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="PyMySQL parameter 'ssl'"):
        build_connection_config({"ssl": bad_ssl})


@pytest.mark.parametrize("allowed_ssl", [False, None])
def test_pymysql_allows_false_or_none_ssl(allowed_ssl: bool | None) -> None:
    """Explicit ssl=False and ssl=None remain accepted."""
    cfg = build_connection_config({"ssl": allowed_ssl})
    assert cfg["ssl"] is allowed_ssl


def test_pymysql_strips_connect_timeout_none() -> None:
    """Explicit connect_timeout=None is dropped so PyMySQL does not fail comparing int and None."""
    cfg = build_connection_config({"connect_timeout": None})
    assert "connect_timeout" not in cfg


@pytest.mark.parametrize("timeout_key", ["connect_timeout", "read_timeout", "write_timeout"])
@pytest.mark.parametrize("bad_value", [0, -1, -0.5, True, False, math.nan, math.inf])
def test_pymysql_rejects_invalid_timeouts(timeout_key: str, bad_value: Any) -> None:
    """Non-positive, boolean, and non-finite timeout values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match=timeout_key):
        build_connection_config({timeout_key: bad_value})


def test_pymysql_rejects_connect_timeout_above_driver_limit() -> None:
    """connect_timeout above PyMySQL's 31536000 second bound raises ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="31536000"):
        build_connection_config({"connect_timeout": 31536001})


def test_charset_defaults_to_utf8mb4() -> None:
    """Bulk load already assumes utf8mb4, so the connection must agree by default."""
    assert PyMysqlConfig().connection_config["charset"] == "utf8mb4"


def test_explicit_charset_is_preserved() -> None:
    """The default must not override a caller's choice."""
    assert PyMysqlConfig(connection_config={"charset": "latin1"}).connection_config["charset"] == "latin1"


def test_ssl_connection_error_maps_to_a_connection_error() -> None:
    """An SSL handshake failure must not surface as a generic error."""
    mapped = create_mapped_exception(PyMysqlMySQLError(2026, "SSL connection error"))

    assert isinstance(mapped, DatabaseConnectionError)


def test_pool_close_closes_connections_opened_on_other_threads() -> None:
    """close() must reach connections opened by worker threads, not just the caller's."""
    created: list[MagicMock] = []

    def _factory() -> MagicMock:
        connection = MagicMock()
        created.append(connection)
        return connection

    pool = PyMysqlConnectionPool({"host": "localhost"}, connection_factory=_factory)
    barrier = threading.Barrier(3)

    def _open() -> None:
        pool.acquire()
        barrier.wait()

    workers = [threading.Thread(target=_open) for _ in range(2)]
    for worker in workers:
        worker.start()
    barrier.wait()
    for worker in workers:
        worker.join()

    assert len(created) == 2

    pool.close()

    assert [connection.close.call_count for connection in created] == [1, 1]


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
    """Username and db aliases should map to user and database."""
    cfg = build_connection_config({"username": "alias_user", "db": "alias_db"})
    assert "username" not in cfg
    assert "db" not in cfg
    assert cfg["user"] == "alias_user"
    assert cfg["database"] == "alias_db"


def test_pymysql_config_with_dsn_applies_to_connection_parameters() -> None:
    """PyMysqlConfig with DSN must pop DSN and populate connection parameters."""
    config = PyMysqlConfig(connection_config={"dsn": "mysql://user1:pass1@dbhost:3306/production"})
    assert "dsn" not in config.connection_config
    assert config.connection_config["user"] == "user1"
    assert config.connection_config["password"] == "pass1"
    assert config.connection_config["host"] == "dbhost"
    assert config.connection_config["database"] == "production"

    pool = config._create_pool()
    assert "dsn" not in pool._connection_parameters
    assert pool._connection_parameters["user"] == "user1"
    assert pool._connection_parameters["password"] == "pass1"
    assert pool._connection_parameters["host"] == "dbhost"
    assert pool._connection_parameters["database"] == "production"


def test_pool_discards_connection_after_rollback_failure() -> None:
    broken = MagicMock(server_status=1, get_autocommit=MagicMock(return_value=False))
    broken.rollback.side_effect = RuntimeError("rollback failed")
    replacement = MagicMock(server_status=0, get_autocommit=MagicMock(return_value=True))
    factory = MagicMock(side_effect=[broken, replacement])
    pool = PyMysqlConnectionPool({}, connection_factory=factory)
    try:
        connection = pool.acquire()
        with pytest.raises(RuntimeError, match="rollback failed"):
            pool.release(connection)
        broken.close.assert_called_once()
        assert pool.acquire() is replacement
    finally:
        pool.close()


def test_pool_checked_out_tracks_acquire_and_release_and_retires_unbuffered() -> None:
    conn = MagicMock(server_status=0, unbuffered_active=False)
    unbuffered_conn = MagicMock(server_status=0, unbuffered_active=True)
    factory = MagicMock(side_effect=[conn, unbuffered_conn])
    pool = PyMysqlConnectionPool({}, connection_factory=factory)
    try:
        assert pool.checked_out() == 0
        acquired: Any = pool.acquire()
        assert acquired is conn
        assert pool.checked_out() == 1
        pool.release(acquired)
        assert pool.checked_out() == 0

        acquired.unbuffered_active = True
        reacquired: Any = pool.acquire()
        assert reacquired is acquired
        pool.release(reacquired)
        acquired.close.assert_called_once()
        assert pool.checked_out() == 0
    finally:
        pool.close()


@pytest.mark.parametrize("failure_stage", ["read_only", "hook"])
def test_pool_new_connection_closes_connection_when_initialization_raises(failure_stage: str) -> None:
    raw_conn = MagicMock(server_status=0)
    if failure_stage == "read_only":
        raw_conn.cursor.return_value.__enter__.return_value.execute.side_effect = RuntimeError("hook boom")

    def _bad_hook(_conn: object) -> None:
        raise RuntimeError("hook boom")

    pool = PyMysqlConnectionPool(
        {}, on_connection_create=_bad_hook, connection_factory=lambda: raw_conn, read_only=failure_stage == "read_only"
    )
    try:
        with pytest.raises(RuntimeError, match="hook boom"):
            pool.acquire()
        raw_conn.close.assert_called_once()
    finally:
        pool.close()


def test_pool_prunes_dead_thread_connections() -> None:
    """PyMysqlConnectionPool closes and prunes connections when worker threads die."""
    import threading

    pool = PyMysqlConnectionPool({}, connection_factory=lambda: MagicMock(server_status=0))

    def _worker() -> None:
        pool.acquire()

    t = threading.Thread(target=_worker)
    t.start()
    t.join()

    assert pool.size() == 0


def test_pool_get_connection_keeps_connection_on_exception() -> None:
    """get_connection keeps healthy connection in pool when caller exception occurs."""
    raw_conn = MagicMock(server_status=0)
    pool = PyMysqlConnectionPool({}, connection_factory=lambda: raw_conn)
    try:
        with pytest.raises(ValueError, match="caller error"):
            with pool.get_connection() as conn:
                assert conn is raw_conn
                raise ValueError("caller error")
        assert not raw_conn.close.called
        assert pool.size() == 1
    finally:
        pool.close()


def test_pool_health_check_bypassed_when_interval_zero() -> None:
    """health check is bypassed when health_check_interval is 0."""
    raw_conn = MagicMock(server_status=0)
    pool = PyMysqlConnectionPool({}, health_check_interval=0, connection_factory=lambda: raw_conn)
    try:
        pool.acquire()
        assert not raw_conn.ping.called
    finally:
        pool.close()


def test_pymysqlconfig_replica_shorthands_preserve_overrides() -> None:
    from sqlspec.adapters.pymysql.config import PyMysqlConfig

    config = PyMysqlConfig(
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


def test_pymysqlconfig_derive_alias_overrides_replace_inherited_values() -> None:
    from sqlspec.adapters.pymysql.config import PyMysqlConfig

    config = PyMysqlConfig(connection_config={"host": "writer", "user": "writer", "password": "old", "database": "app"})
    derived = config.derive_pool(username="reader", passwd="new", db="reporting")
    assert derived.connection_config["user"] == "reader"
    assert derived.connection_config["password"] == "new"
    assert derived.connection_config.get("database", derived.connection_config.get("db")) == "reporting"
    assert config.connection_config["user"] == "writer"


def test_pymysqlconfig_explicit_read_write_replica_preserves_init_command() -> None:
    from sqlspec.adapters.pymysql.config import PyMysqlConfig

    config = PyMysqlConfig(replicas=[{"host": "replica", "read_only": False, "init_command": "SET @probe = 1"}])
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "SET @probe = 1"
    assert "read_only" not in replica.connection_config
    assert replica._read_only is False


def test_pymysqlconfig_replica_readonly_is_idempotent_and_validates_endpoints() -> None:
    from sqlspec.adapters.pymysql.config import PyMysqlConfig
    from sqlspec.exceptions import ImproperConfigurationError

    config = PyMysqlConfig(
        connection_config={"init_command": "set session transaction read only"}, replicas=["mariadb://replica:3307"]
    )
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["init_command"] == "set session transaction read only"
    with pytest.raises(ImproperConfigurationError):
        PyMysqlConfig(replicas=True)
    with pytest.raises(ImproperConfigurationError):
        PyMysqlConfig(replicas=["postgres://replica"])
    with pytest.raises(ImproperConfigurationError):
        PyMysqlConfig(replicas=[""])


@pytest.mark.parametrize("override_key", ["dsn", "url", "connection_string"])
def test_pymysqlconfig_dsn_override_replaces_inherited_primary_endpoint(override_key: str) -> None:
    """Supplying a DSN override clears inherited primary endpoint parameters."""
    primary = PyMysqlConfig(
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


def test_provide_session_detaches_driver_on_exit() -> None:
    raw_conn = MagicMock(server_status=0)
    pool = PyMysqlConnectionPool({}, connection_factory=lambda: raw_conn)
    config = PyMysqlConfig(connection_instance=pool)
    try:
        with config.provide_session() as session:
            assert session.connection is raw_conn

        assert session.connection is _CLOSED_CONNECTION
        with pytest.raises(ImproperConfigurationError, match="already closed"):
            session.execute("SELECT 1")
    finally:
        pool.close()


def test_provide_session_releases_and_detaches_when_prepare_driver_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    raw_conn = MagicMock(server_status=0, get_autocommit=MagicMock(return_value=True))
    pool = PyMysqlConnectionPool({}, connection_factory=lambda: raw_conn)
    config = PyMysqlConfig(connection_instance=pool)
    seen: list[Any] = []

    def fail_prepare(driver: Any) -> Any:
        seen.append(driver)
        raise RuntimeError("prepare boom")

    monkeypatch.setattr(config, "_prepare_driver", fail_prepare)
    try:
        with pytest.raises(RuntimeError, match="prepare boom"), config.provide_session():
            pass

        assert pool.checked_out() == 0
        assert seen[0].connection is _CLOSED_CONNECTION
    finally:
        pool.close()


def test_pymysql_pool_close_resets_checked_out() -> None:
    raw_conn = MagicMock(server_status=0, get_autocommit=MagicMock(return_value=True))
    pool = PyMysqlConnectionPool({}, connection_factory=lambda: raw_conn)
    pool.acquire()
    assert pool.checked_out() == 1
    pool.close()
    assert pool.checked_out() == 0


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc", "expected_mapped"),
    [
        (PyMysqlMySQLError(1040, "Too many connections"), DatabaseConnectionError),
        (pymysql.err.InterfaceError("Socket lost"), DatabaseConnectionError),
        (pymysql.err.OperationalError("Server lost"), OperationalError),
    ],
)
def test_pymysql_read_replica_failover_maps_driver_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc: Exception, expected_mapped: type[Exception]
) -> None:
    """Connection errors map at config boundaries and fail over read replicas."""
    healthy_conn = MagicMock(server_status=0, get_autocommit=MagicMock(return_value=True))

    def fake_connect(**kwargs: Any) -> Any:
        if kwargs.get("host") == "r1":
            raise driver_exc
        return healthy_conn

    monkeypatch.setattr(_pymysql_pool, "_pymysql_connect", fake_connect)
    config = PyMysqlConfig(connection_config={"host": "writer", "user": "app", "database": "db"}, replicas=["r1", "r2"])
    try:
        with getattr(config, method)() as acquired:
            conn = acquired if method == "provide_replica_connection" else acquired.connection
            assert conn is healthy_conn

        failing_only = PyMysqlConfig(connection_config={"host": "r1", "user": "app", "database": "db"})
        with pytest.raises(expected_mapped) as exc_info:
            with failing_only.provide_connection():
                pass
        assert exc_info.value.__cause__ is driver_exc
        failing_only.close_pool()
    finally:
        config.close_pool()


def test_pymysql_on_connection_create_runtime_error_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """User hook RuntimeError propagates through provide_replica_session without failover."""
    hook_conn = MagicMock(server_status=0, get_autocommit=MagicMock(return_value=True))
    monkeypatch.setattr(_pymysql_pool, "_pymysql_connect", lambda **_kwargs: hook_conn)
    attempted: list[str] = []

    def failing_hook(_conn: Any) -> None:
        attempted.append("called")
        raise RuntimeError("hook boom")

    config = PyMysqlConfig(
        connection_config={"host": "writer", "user": "app", "database": "db"},
        driver_features={"on_connection_create": failing_hook},
        replicas=["r1", "r2"],
    )
    try:
        with pytest.raises(RuntimeError, match="hook boom"), config.provide_replica_session():
            pass
        assert attempted == ["called"]
        hook_conn.close.assert_called_once()
    finally:
        config.close_pool()


def test_pymysql_pool_params_custom_statement_config_and_driver_features() -> None:
    """PyMySQL PoolParams, custom StatementConfig, and DriverFeatures initialize cleanly."""
    pool_parameters: PyMysqlPoolParams = {"host": "localhost", "port": 3306, "pool_recycle_seconds": 60}
    features: PyMysqlDriverFeatures = {
        "json_serializer": lambda value: str(value),
        "json_deserializer": lambda raw: raw,
    }
    custom_statement_config = StatementConfig(dialect="custom")

    config = PyMysqlConfig(
        connection_config=pool_parameters, statement_config=custom_statement_config, driver_features=features
    )

    assert config.connection_config["pool_recycle_seconds"] == 60
    assert config.statement_config.dialect == "custom"
    assert config.driver_features["json_serializer"] is features["json_serializer"]
    assert config.driver_features["json_deserializer"] is features["json_deserializer"]


def test_pymysql_tls_option_files_aliases_and_dsn_validation(tmp_path: Any) -> None:
    """PyMySQL verifies TLS without ssl_ca, preserves option-file defaults/SSL, and validates DSN query keys."""
    cfg_identity = build_connection_config({"ssl_verify_identity": True})
    ctx_identity = cfg_identity["ssl"]
    assert isinstance(ctx_identity, ssl.SSLContext)
    assert ctx_identity.verify_mode == ssl.CERT_REQUIRED
    assert ctx_identity.check_hostname is True
    assert "ssl_verify_identity" not in cfg_identity

    cfg_cert = build_connection_config({"ssl_verify_cert": True})
    ctx_cert = cfg_cert["ssl"]
    assert isinstance(ctx_cert, ssl.SSLContext)
    assert ctx_cert.verify_mode == ssl.CERT_REQUIRED
    assert ctx_cert.check_hostname is False

    with pytest.raises(ImproperConfigurationError, match="ssl_verify_identity"):
        build_connection_config({"ssl_verify_identity": True, "ssl_verify_cert": False})

    ca_file = tmp_path / "ca.pem"
    ca_file.write_text("", encoding="utf-8")
    my_cnf = tmp_path / "my.cnf"
    my_cnf.write_text(f"[client]\nhost=from-cnf\nport=3309\nssl-ca={ca_file}\n", encoding="utf-8")
    opt_cfg = build_connection_config({"read_default_file": str(my_cnf)})
    assert "host" not in opt_cfg
    assert "port" not in opt_cfg
    assert "charset" not in opt_cfg

    alias_cfg = build_connection_config({
        "dsn": None,
        "url": "mysql://dsn_u:dsn_p@dsn_h:3307/dsn_db?socket=/tmp/mysql.sock",
        "connection_string": "mysql://ignored:ignored@ignored/ignored",
        "passwd": "explicit_password",
    })
    assert "dsn" not in alias_cfg
    assert "url" not in alias_cfg
    assert "connection_string" not in alias_cfg
    assert "passwd" not in alias_cfg
    assert alias_cfg["password"] == "explicit_password"
    assert alias_cfg["unix_socket"] == "/tmp/mysql.sock"

    with pytest.raises(ImproperConfigurationError, match="ssl_mode"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl_mode=VERIFY_IDENTITY"})
    with pytest.raises(ImproperConfigurationError, match="ssl"):
        build_connection_config({"dsn": "mysql://u:p@h/db?ssl=true"})


def test_pymysql_derive_pool_explicit_dsn_ignores_extra_endpoint_keys() -> None:
    """derive_pool keeps an explicit top-level dsn ahead of endpoint keys in extra."""
    parent = PyMysqlConfig(connection_config={"dsn": "mysql://writer_u@writer/rw"})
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
    ],
)
def test_pymysql_derive_pool_extra_aliases_override_parent_canonical_key(
    canonical_key: str, parent_val: Any, alias_key: str, alias_val: Any
) -> None:
    """derive_pool extra alias overrides clear the inherited parent canonical key."""
    parent = PyMysqlConfig(connection_config={"host": "db.internal", canonical_key: parent_val})
    derived = parent.derive_pool(connection_config_overrides={"extra": {alias_key: alias_val}})
    resolved = build_connection_config(derived.connection_config)
    assert resolved[canonical_key] == alias_val
    assert alias_key not in resolved
