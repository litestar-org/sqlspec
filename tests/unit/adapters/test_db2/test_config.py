"""Tests for IBM Db2 database configuration."""

import asyncio
from datetime import datetime, timedelta, timezone
from typing import Any, cast

import pytest

from sqlspec.adapters.db2 import Db2AsyncConfig as ExportedDb2AsyncConfig
from sqlspec.adapters.db2.config import (
    Db2AsyncConfig,
    Db2AsyncConnectionContext,
    Db2AsyncPoolParams,
    Db2ConnectionParams,
    Db2DriverFeatures,
    Db2PoolParams,
    Db2SyncConfig,
    Db2SyncConnectionContext,
)
from sqlspec.adapters.db2.core import (
    _ODBC_KEY_PATTERN,
    IMPLICIT_UPPER_COLUMN_PATTERN,
    _parse_db2_dsn,
    build_connection_config,
    build_dsn_string,
)
from sqlspec.adapters.db2.driver import Db2AsyncDriver, Db2SyncDriver
from sqlspec.adapters.db2.migrations import Db2AsyncMigrationTracker, Db2SyncMigrationTracker
from sqlspec.adapters.db2.pool import Db2AsyncConnectionPool, Db2SyncConnectionPool
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, ImproperConfigurationError
from tests.unit.adapters.test_db2._fakes import (
    DriverMode,
    FakeDb2AsyncConnection,
    FakeDb2Connection,
    FakeDb2Cursor,
    FakeDb2OperationalError,
    FakeIbmDbDbiModule,
    FakeIbmDbModule,
    db2_error,
)

FakeModules = tuple[FakeIbmDbModule, FakeIbmDbDbiModule]


@pytest.mark.parametrize("mode", ["Sync", "Async"])
def test_connection_signature_namespace_preserves_native_types(mode: str) -> None:
    native = pytest.importorskip("ibm_db_dbi")
    config = Db2SyncConfig() if mode == "Sync" else Db2AsyncConfig()
    connection_type = native.Connection if mode == "Sync" else native.AsyncConnection
    cursor_type = native.Cursor if mode == "Sync" else native.AsyncCursor
    namespace = config.get_signature_namespace()

    assert config.connection_type is connection_type
    assert namespace[f"Db2{mode}Connection"] is connection_type
    assert namespace["Db2RawCursor" if mode == "Sync" else "Db2AsyncRawCursor"] is cursor_type


def test_parse_db2_dsn_cli_format() -> None:
    """Known CLI keywords map to canonical connection keys."""
    dsn = "DATABASE=mytestdb;HOSTNAME=127.0.0.1;PORT=50000;PROTOCOL=TCPIP;UID=db2admin;PWD=secretpass;"

    parsed = _parse_db2_dsn(dsn)

    assert parsed == {
        "database": "mytestdb",
        "hostname": "127.0.0.1",
        "port": 50000,
        "protocol": "TCPIP",
        "user": "db2admin",
        "password": "secretpass",
    }


def test_url_dsn_parsing() -> None:
    """URL DSNs decode credentials and map query keywords like keyword DSNs."""
    parsed = _parse_db2_dsn("db2://u:p%3Bx@h:50001/d?Security=SSL&ClientApplName=svc&autocommit=false")

    assert parsed["user"] == "u"
    assert parsed["password"] == "p;x"
    assert parsed["hostname"] == "h"
    assert parsed["port"] == 50001
    assert parsed["database"] == "d"
    assert parsed["security"] == "SSL"
    assert parsed["autocommit"] is False
    assert parsed["extra"] == {"ClientApplName": "svc"}


def test_braced_dsn_value_parses() -> None:
    """A braced DSN value keeps its semicolons."""
    parsed = _parse_db2_dsn("PWD={a;b};DATABASE=d")

    assert parsed["password"] == "a;b"
    assert parsed["database"] == "d"


def test_dsn_security_keywords_are_preserved() -> None:
    """TLS and schema keywords from a DSN reach the rendered connection string."""
    config = Db2SyncConfig(
        connection_config={
            "dsn": "DATABASE=d;HOSTNAME=h;PORT=50001;SECURITY=SSL;SSLServerCertificate=/c.arm;CURRENTSCHEMA=APP"
        }
    )

    rendered = config.get_connection_string()

    assert "SECURITY=SSL;" in rendered
    assert "SSLSERVERCERTIFICATE=/c.arm;" in rendered
    assert "CURRENTSCHEMA=APP;" in rendered
    assert rendered.startswith("DATABASE=d;HOSTNAME=h;PORT=50001;PROTOCOL=TCPIP;")


def test_dsn_unknown_keywords_move_to_extra() -> None:
    """Keywords SQLSpec does not model survive verbatim through ``extra``."""
    config = Db2SyncConfig(connection_config={"dsn": "DATABASE=d;ClientApplName=svc;"})

    assert config.connection_config["extra"] == {"ClientApplName": "svc"}
    assert config.get_connection_string() == "DATABASE=d;ClientApplName=svc;"


def test_explicit_keys_override_dsn_values() -> None:
    """Explicit parameters and ``extra`` entries win over values parsed from the DSN."""
    config = Db2SyncConfig(
        connection_config={
            "dsn": "DATABASE=from_dsn;UID=dsn_user;ClientApplName=dsn_app;",
            "user": "explicit_user",
            "extra": {"CLIENTAPPLNAME": "explicit_app"},
        }
    )

    assert config.connection_config["database"] == "from_dsn"
    assert config.connection_config["user"] == "explicit_user"
    assert config.connection_config["extra"] == {"CLIENTAPPLNAME": "explicit_app"}


def test_password_with_semicolon_is_brace_escaped(fake_ibm_db: FakeModules) -> None:
    """A password containing ``;`` is braced so the driver receives one ``PWD`` keyword."""
    _, fake_module = fake_ibm_db
    config = Db2SyncConfig(connection_config={"database": "d", "user": "u", "password": "p;x"})

    config.create_connection()

    dsn, user, password, host, database, _ = fake_module.connect_calls[0]
    assert "PWD={p;x};" in dsn
    assert dsn.count("PWD=") == 1
    assert (user, password, host, database) == ("", "", "", "")


@pytest.mark.parametrize("schema", ["APP", "SQLSPEC;SEMICOLON", "Mixed Case"])
async def test_schema_dsn_roundtrip_is_applied_before_creation_hook(
    db2_mode: DriverMode, fake_ibm_db: FakeModules, schema: str
) -> None:
    """Schema values reach SQL as one bound value instead of CLI keyword fragments."""
    _, fake_module = fake_ibm_db
    cursor = FakeDb2Cursor()
    native_connection = FakeDb2Connection(cursors=[cursor])
    fake_module.pending_connections.append(native_connection)
    hook_observations: list[tuple[list[tuple[str, Any]], str | None]] = []
    source = db2_mode.config(
        connection_config={"database": "d", "user": "u", "password": "p;x", "current_schema": schema}
    )
    config = db2_mode.config(
        connection_config={"dsn": source.get_connection_string()},
        driver_features={
            "on_connection_create": lambda _: hook_observations.append((
                list(cursor.executed),
                native_connection.current_schema,
            ))
        },
    )
    expected = [("SET CURRENT SCHEMA = ?", (schema,))]

    assert config.get_connection_string() == source.get_connection_string()
    connection = await config.create_connection() if db2_mode.is_async else config.create_connection()
    try:
        assert cursor.executed == expected
        assert hook_observations == [(expected, schema)]
        assert cursor.closed
        assert not native_connection.closed
        assert fake_module.connect_calls[0][:5] == ("DATABASE=d;UID=u;PWD={p;x};", "", "", "", "")
    finally:
        if db2_mode.is_async:
            await connection.close()
            await config.close_pool()
        else:
            connection.close()
            config.close_pool()


@pytest.mark.parametrize("failure", ["execute", "close", "setter", "execute-and-close", "cancel-and-close"])
async def test_schema_initialization_failure_closes_connection_and_preserves_error(
    db2_mode: DriverMode, fake_ibm_db: FakeModules, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    """Schema initialization never hands an uninitialized or cancelled connection to the hook."""
    _, fake_module = fake_ibm_db
    primary: BaseException = (
        asyncio.CancelledError("schema cancelled")
        if failure == "cancel-and-close"
        else RuntimeError("schema initialization failed")
    )
    cursor = FakeDb2Cursor(error=primary if failure in {"execute", "execute-and-close", "cancel-and-close"} else None)
    native_connection = FakeDb2Connection(cursors=[cursor])
    fake_module.pending_connections.append(native_connection)
    hook_calls: list[object] = []

    def close_cursor() -> None:
        cursor.closed = True
        raise primary if failure == "close" else RuntimeError("schema cursor close failed")

    def set_schema(_: str) -> bool:
        raise primary

    original_close = native_connection.close

    def close_connection() -> None:
        original_close()
        raise RuntimeError("connection close failed")

    if failure in {"close", "execute-and-close", "cancel-and-close"}:
        monkeypatch.setattr(cursor, "close", close_cursor)
    if failure == "setter":
        monkeypatch.setattr(native_connection, "set_current_schema", set_schema)
    monkeypatch.setattr(native_connection, "close", close_connection)
    config = db2_mode.config(
        connection_config={"database": "d", "current_schema": "SQLSPEC;SEMICOLON"},
        driver_features={"on_connection_create": hook_calls.append},
    )
    try:
        with pytest.raises(type(primary)) as caught:
            if db2_mode.is_async:
                await config.create_connection()
            else:
                config.create_connection()
        assert caught.value is primary
        assert cursor.closed
        assert native_connection.closed
        assert hook_calls == []
    finally:
        if db2_mode.is_async:
            await config.close_pool()
        else:
            config.close_pool()


@pytest.mark.parametrize(
    ("value", "rendered"),
    [("a{b", "{a{b}"), (" padded", "{ padded}"), (True, "1"), (False, "0"), ("plain", "plain")],
    ids=["open-brace", "edge-space", "true", "false", "plain"],
)
def test_cli_values_are_quoted_when_needed(value: "str | bool", rendered: str) -> None:
    """Values with CLI punctuation or edge whitespace are braced; booleans render as 1/0."""
    dsn = build_dsn_string({"database": "d", "extra": {"Opt": value}})

    assert dsn == f"DATABASE=d;Opt={rendered};"


@pytest.mark.parametrize("raw_password", ["p}x", "p}a;ss=word}"])
def test_value_with_closing_brace_uses_ms_odbcstr_escaping_and_roundtrips(raw_password: str) -> None:
    """Closing braces inside Db2 CLI values escape as doubled braces and round-trip cleanly."""
    config = Db2SyncConfig(connection_config={"database": "d", "password": raw_password})
    rendered = config.get_connection_string()
    assert f"PWD={{{raw_password.replace('}', '}}')}}};" in rendered
    reparsed = Db2SyncConfig(connection_config={"dsn": rendered})
    assert reparsed.connection_config["password"] == raw_password


@pytest.mark.parametrize(
    "bad_config",
    [
        {"database": "d", "password": "bad\x00pwd"},
        {"database": "d", "password": "bad\npwd"},
        {"dsn": "DATABASE=d;\r\nUID=u;"},
    ],
)
def test_control_characters_in_db2_config_are_rejected(bad_config: "dict[str, Any]") -> None:
    """Control characters in Db2 CLI values or DSNs raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        Db2SyncConfig(connection_config=bad_config)


def test_invalid_extra_keyword_is_rejected() -> None:
    """Keywords outside the CLI keyword grammar are rejected."""
    with pytest.raises(ImproperConfigurationError):
        Db2SyncConfig(connection_config={"database": "d", "extra": {"A;B": "1"}})


@pytest.mark.parametrize(
    ("keyword", "expected_param"),
    [("security", "security"), ("AUTOCOMMIT", "autocommit"), ("READONLY", "read_only"), ("READ_ONLY", "read_only")],
)
def test_extra_cannot_shadow_a_modeled_keyword(keyword: str, expected_param: str) -> None:
    """Keywords with a dedicated parameter must be configured through that parameter."""
    with pytest.raises(
        ImproperConfigurationError,
        match=f"Db2 connection keyword {keyword!r} must be configured with the {expected_param!r} parameter",
    ):
        Db2SyncConfig(connection_config={"database": "d", "extra": {keyword: "SSL"}})


@pytest.mark.parametrize("connection_config", [{}, {"hostname": "h"}], ids=["empty", "host-only"])
def test_database_is_required(connection_config: "dict[str, Any]") -> None:
    """A configuration without a database name is rejected."""
    with pytest.raises(ImproperConfigurationError):
        Db2SyncConfig(connection_config=connection_config)


@pytest.mark.parametrize(
    "connection_config",
    [
        {"dsn": "DATABASE=d;AUTOCOMMIT=maybe"},
        {"database": "d", "port": "fifty"},
        {"database": "d", "port": True},
        {"database": "d", "extra": ["ClientApplName"]},
        {"dsn": 42},
    ],
    ids=["autocommit-text", "port-text", "port-bool", "extra-list", "dsn-int"],
)
def test_invalid_parameter_values_are_rejected(connection_config: "dict[str, Any]") -> None:
    """Values of the wrong type are rejected instead of being rendered."""
    with pytest.raises(ImproperConfigurationError):
        Db2SyncConfig(connection_config=connection_config)


def test_url_dsn_without_credentials_uses_cataloged_alias() -> None:
    """A URL with only a database path connects to a cataloged alias with no host defaults."""
    config = Db2SyncConfig(connection_config={"dsn": "db2:///SAMPLE?AutoCommit=1"})

    assert config.connection_config == {"database": "SAMPLE", "autocommit": True}


def test_host_defaults_apply_only_with_hostname() -> None:
    """Port and protocol defaults apply only to TCP/IP connections."""
    assert Db2SyncConfig(connection_config={"database": "d"}).get_connection_string() == "DATABASE=d;"
    assert (
        Db2SyncConfig(connection_config={"database": "d", "hostname": "h"}).get_connection_string()
        == "DATABASE=d;HOSTNAME=h;PORT=50000;PROTOCOL=TCPIP;"
    )


@pytest.mark.parametrize("alias", ["db", "host", "server", "username", "uid", "pwd", "url", "connection_string"])
def test_alias_keys_are_rejected(alias: str) -> None:
    """Only canonical connection keys are accepted."""
    with pytest.raises(ImproperConfigurationError, match="Unsupported Db2 connection parameter"):
        Db2SyncConfig(connection_config={"database": "d", alias: "value"})


def test_canonical_keys_render_in_order() -> None:
    """Every modeled parameter renders under its CLI keyword; autocommit is never rendered."""
    config = Db2SyncConfig(
        connection_config={
            "database": "d",
            "hostname": "h",
            "port": "50001",
            "protocol": "TCPIP",
            "user": "u",
            "password": "p",
            "current_schema": "APP",
            "security": "SSL",
            "ssl_server_certificate": "/c.arm",
            "authentication": "SERVER_ENCRYPT",
            "connect_timeout": 5,
            "autocommit": False,
            "pool_recycle_seconds": 60,
            "health_check_interval": 5.0,
            "extra": {"ClientApplName": "svc"},
        }
    )

    assert config.get_connection_string() == (
        "DATABASE=d;HOSTNAME=h;PORT=50001;PROTOCOL=TCPIP;UID=u;PWD=p;CURRENTSCHEMA=APP;SECURITY=SSL;"
        "SSLSERVERCERTIFICATE=/c.arm;AUTHENTICATION=SERVER_ENCRYPT;CONNECTTIMEOUT=5;ClientApplName=svc;"
    )
    assert config.connection_config["port"] == 50001


async def test_db2_config_defaults(db2_mode: DriverMode) -> None:
    """Sync and async configs share capabilities and pick the driver and tracker of their mode."""
    config = db2_mode.config(connection_config={"database": "SAMPLE"})

    assert config.connection_config == {"database": "SAMPLE"}
    assert config.driver_type is (Db2AsyncDriver if db2_mode.is_async else Db2SyncDriver)
    assert config.migration_tracker_type is (Db2AsyncMigrationTracker if db2_mode.is_async else Db2SyncMigrationTracker)
    assert config.supports_transactional_ddl is True
    assert config.supports_migration_schemas is True
    assert config.supports_native_row_streaming is True
    assert config.supports_native_arrow_export is True
    assert config.type_coercion_capabilities.datetime_binding == "native"
    assert config.type_coercion_capabilities.uuid_binding == "text"


def test_db2_config_provide_pool_and_create_connection(fake_ibm_db: FakeModules) -> None:
    """The pool opens connections through ibm_db_dbi and runs the creation hook."""
    _, fake_module = fake_ibm_db
    connection = FakeDb2Connection()
    fake_module.pending_connections.append(connection)
    hook_calls: list[Any] = []

    config = Db2SyncConfig(
        connection_config={"database": "TESTDB", "pool_recycle_seconds": 60, "health_check_interval": 5.0},
        driver_features={"on_connection_create": hook_calls.append},
    )

    pool = config.provide_pool()
    assert isinstance(pool, Db2SyncConnectionPool)
    assert pool._recycle_seconds == 60

    conn = config.create_connection()
    assert cast(object, conn) is connection
    assert fake_module.connect_calls[0][0] == "DATABASE=TESTDB;"
    assert hook_calls == [connection]

    config._close_pool()
    assert config.connection_instance is None


def test_db2_config_signature_namespace() -> None:
    """Verify exported symbols in signature namespace for dependency injection."""
    config = Db2SyncConfig(connection_config={"database": "d"})
    namespace = config.get_signature_namespace()
    assert namespace["Db2SyncConfig"] is Db2SyncConfig
    assert namespace["Db2SyncConnectionContext"] is Db2SyncConnectionContext
    assert namespace["Db2ConnectionParams"] is Db2ConnectionParams
    assert namespace["Db2SyncConnectionPool"] is Db2SyncConnectionPool
    assert namespace["Db2SyncDriver"] is Db2SyncDriver
    assert namespace["Db2DriverFeatures"] is Db2DriverFeatures
    assert namespace["Db2PoolParams"] is Db2PoolParams


async def test_db2_config_event_runtime_hints(db2_mode: DriverMode) -> None:
    """Sync and async configs report the same event channel runtime hints."""
    hints = db2_mode.config(connection_config={"database": "d"}).get_event_runtime_hints()

    assert hints.poll_interval == 0.25
    assert hints.lease_seconds == 5


def test_db2_async_config_signature_namespace() -> None:
    """The async config registers its own types for dependency injection."""
    namespace = Db2AsyncConfig(connection_config={"database": "d"}).get_signature_namespace()

    assert namespace["Db2AsyncConfig"] is Db2AsyncConfig
    assert namespace["Db2AsyncConnectionContext"] is Db2AsyncConnectionContext
    assert namespace["Db2AsyncConnectionPool"] is Db2AsyncConnectionPool
    assert namespace["Db2AsyncDriver"] is Db2AsyncDriver
    assert namespace["Db2AsyncPoolParams"] is Db2AsyncPoolParams
    assert ExportedDb2AsyncConfig is Db2AsyncConfig


async def test_async_config_pool_params_are_applied(fake_ibm_db: FakeModules) -> None:
    """Pool sizing, timeout, recycle and health-check settings reach the async pool, not the DSN."""
    _, fake_module = fake_ibm_db
    hook_calls: list[Any] = []

    async def hook(connection: Any) -> None:
        hook_calls.append(connection)

    config = Db2AsyncConfig(
        connection_config={
            "database": "TESTDB",
            "max_size": 1,
            "acquire_timeout": 0.05,
            "pool_recycle_seconds": 60,
            "health_check_interval": 5.0,
        },
        driver_features={"on_connection_create": hook},
    )
    assert config.get_connection_string() == "DATABASE=TESTDB;"
    pool = await config.provide_pool()
    try:
        assert isinstance(pool, Db2AsyncConnectionPool)
        assert (pool._recycle_seconds, pool._health_check_interval) == (60, 5.0)
        held = await pool.acquire()
        with pytest.raises(ConnectionTimeoutError, match=r"0\.05s"):
            await pool.acquire()
        assert fake_module.connect_calls[0][0] == "DATABASE=TESTDB;"
        assert hook_calls == [held]
        await pool.release(held)
    finally:
        await config.close_pool()
    assert config.connection_instance is None


async def test_async_provide_session_yields_async_driver(fake_ibm_db: FakeModules) -> None:
    """Async sessions hand out an async driver over a pooled connection, return it on exit, and detach the driver."""
    config = Db2AsyncConfig(connection_config={"database": "TESTDB"})
    try:
        async with config.provide_session() as driver:
            assert isinstance(driver, Db2AsyncDriver)
            assert isinstance(driver.connection, FakeDb2AsyncConnection)
            session_connection = driver.connection
            pool = await config.provide_pool()
            assert pool.checked_out() == 1
        assert driver.connection is _CLOSED_CONNECTION
        assert pool.checked_out() == 0
        async with config.provide_connection() as connection:
            assert connection is session_connection
    finally:
        await config.close_pool()


@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
async def test_db2_provide_session_detaches_driver_on_exit(
    db2_mode: DriverMode, fake_ibm_db: FakeModules, body_raises: bool
) -> None:
    """Db2 sync and async provide_session contexts detach the driver on clean and error exit."""
    _ = fake_ibm_db
    config = db2_mode.config(connection_config={"database": "TESTDB"})
    session: Any = None
    try:
        if db2_mode.is_async:
            if body_raises:
                with pytest.raises(RuntimeError, match="db2 body error"):
                    async with config.provide_session() as session:
                        raise RuntimeError("db2 body error")
            else:
                async with config.provide_session() as session:
                    pass
        elif body_raises:
            with pytest.raises(RuntimeError, match="db2 body error"), config.provide_session() as session:
                raise RuntimeError("db2 body error")
        else:
            with config.provide_session() as session:
                pass
        assert session.connection is _CLOSED_CONNECTION
    finally:
        if db2_mode.is_async:
            await config.close_pool()
        else:
            config.close_pool()


async def test_async_create_connection_is_standalone(fake_ibm_db: FakeModules) -> None:
    """``create_connection`` opens a caller-owned connection outside the pool's accounting."""
    _, fake_module = fake_ibm_db
    connection = FakeDb2Connection()
    fake_module.pending_connections.append(connection)
    config = Db2AsyncConfig(connection_config={"database": "TESTDB"})
    try:
        created = await config.create_connection()

        assert isinstance(created, FakeDb2AsyncConnection)
        assert created.sync_connection is connection
        assert connection.autocommit is True
        assert (await config.provide_pool()).size() == 0
    finally:
        await config.close_pool()
    assert connection.closed is False


@pytest.mark.parametrize(
    "connection_config",
    [
        {"database": "d", "port": 0},
        {"database": "d", "port": -1},
        {"database": "d", "port": 65536},
        {"database": "d", "connect_timeout": -1},
    ],
    ids=["port-zero", "port-negative", "port-too-high", "negative-timeout"],
)
def test_out_of_range_port_and_timeout_are_rejected(connection_config: "dict[str, Any]") -> None:
    """Port outside 1..65535 and negative connect_timeout are rejected."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(connection_config)


def test_build_connection_config_strips_async_pool_keys() -> None:
    """build_connection_config accepts Db2AsyncPoolParams and strips max_size and acquire_timeout."""
    normalized = build_connection_config({"database": "SAMPLE", "max_size": 5, "acquire_timeout": 10.0})

    assert normalized == {"database": "SAMPLE"}


async def test_config_driver_features_defaults_and_events_extension(db2_mode: DriverMode) -> None:
    """Driver features default enable_events and events_backend and wire extension_config['events']."""
    default_config = db2_mode.config(connection_config={"database": "SAMPLE"})
    assert default_config.driver_features["enable_events"] is True
    assert default_config.driver_features["events_backend"] == "poll_queue"

    explicit_events = db2_mode.config(
        connection_config={"database": "SAMPLE"},
        driver_features={"enable_events": True, "events_backend": "poll_queue"},
    )
    assert explicit_events.extension_config["events"]["backend"] == "poll_queue"

    disabled_events = db2_mode.config(
        connection_config={"database": "SAMPLE"},
        driver_features={"enable_events": False},
        extension_config={"events": {"backend": "poll_queue"}},
    )
    assert "events" not in disabled_events.extension_config


async def test_statement_config_coerces_aware_datetime_to_naive_utc(db2_mode: DriverMode) -> None:
    """The Db2 statement parameter profile coerces timezone-aware datetimes to naive UTC."""
    config = db2_mode.config(connection_config={"database": "SAMPLE"})
    type_coercion_map = config.statement_config.parameter_config.type_coercion_map
    assert datetime in type_coercion_map

    aware = datetime(2026, 9, 24, 14, 30, tzinfo=timezone(timedelta(hours=2)))
    coerced = type_coercion_map[datetime](aware)
    assert coerced == datetime(2026, 9, 24, 12, 30)
    assert coerced.tzinfo is None


@pytest.mark.parametrize("config_type", [Db2SyncConfig, Db2AsyncConfig])
@pytest.mark.parametrize(
    "replicas",
    [
        True,
        "standby:50001",
        "db2://reader:secret@standby:50001/ro",
        {"hostname": "standby"},
        "DATABASE=ro;HOSTNAME=standby;PORT=50001;READONLY=1;",
    ],
)
def test_hadr_replica_shorthands_and_dsn_clone(config_type: Any, replicas: Any) -> None:
    def hook(connection: Any) -> None:
        pass

    parent = config_type(
        connection_config={"hostname": "primary", "database": "app"},
        driver_features={"on_connection_create": hook},
        replicas=replicas,
    )
    replica = parent.replica_groups["default"].configs[0]
    assert replica.connection_config["read_only"] is True
    assert "READONLY" not in replica.get_connection_string().upper()
    derived = parent.derive_pool(dsn="DATABASE=other;HOSTNAME=other-standby;PORT=50002;")
    assert derived.connection_config["database"] == "other"
    assert derived.connection_config["hostname"] == "other-standby"
    assert parent.connection_config["hostname"] == "primary"


def test_read_only_dsn_tokens_are_cli_options_not_keywords() -> None:
    config = Db2SyncConfig(connection_config={"dsn": "DATABASE=app;READ_ONLY=yes;"})
    assert config.connection_config["read_only"] is True
    assert config.get_connection_string() == "DATABASE=app;"


@pytest.mark.parametrize("config_type", [Db2SyncConfig, Db2AsyncConfig])
@pytest.mark.parametrize(
    "replicas",
    [
        {"read_only": False},
        "DATABASE=ro;HOSTNAME=standby;READONLY=0;",
        {"dsn": "DATABASE=ro;HOSTNAME=standby;READ_ONLY=0;"},
    ],
)
def test_hadr_replica_preserves_explicit_read_only_mode(config_type: Any, replicas: Any) -> None:
    config = config_type(connection_config={"database": "app", "hostname": "primary"}, replicas=replicas)
    replica = config.replica_groups["default"].configs[0]
    assert replica.connection_config["read_only"] is False


@pytest.mark.parametrize("config_type", [Db2SyncConfig, Db2AsyncConfig])
async def test_hadr_config_passes_independent_native_attributes(config_type: Any, fake_ibm_db: FakeModules) -> None:
    _, module = fake_ibm_db
    options = {999: 42}
    config = config_type(connection_config={"database": "app", "conn_options": options}, replicas=True)
    replica = config.replica_groups["default"].configs[0]
    if config.is_async:
        async with replica.provide_session():
            pass
        async with config.provide_session():
            pass
        await config.close_pool()
    else:
        with replica.provide_session():
            pass
        with config.provide_session():
            pass
        config.close_pool()
    assert module.connect_calls[0][5] == {999: 42, module.SQL_ATTR_AUTOCOMMIT: module.SQL_AUTOCOMMIT_ON, 101: 1}
    assert module.connect_calls[1][5] == {999: 42, module.SQL_ATTR_AUTOCOMMIT: module.SQL_AUTOCOMMIT_ON}
    assert options == {999: 42}


@pytest.mark.parametrize("config_type", [Db2SyncConfig, Db2AsyncConfig])
def test_hadr_clone_replacement_dsn_controls_native_mode(config_type: Any) -> None:
    parent = config_type(
        connection_config={"database": "app", "hostname": "primary", "autocommit": True, "read_only": False}
    )
    replica = parent.derive_pool(dsn="DATABASE=standby;HOSTNAME=reader;AUTOCOMMIT=0;READONLY=1;")
    assert replica.connection_config["autocommit"] is False
    assert replica.connection_config["read_only"] is True
    assert parent.connection_config["autocommit"] is True
    assert parent.connection_config["read_only"] is False


@pytest.mark.parametrize("config_type", [Db2SyncConfig, Db2AsyncConfig])
@pytest.mark.parametrize("method", ["provide_connection", "provide_session"])
async def test_db2_config_provide_maps_acquire_driver_error(
    config_type: Any, method: str, fake_ibm_db: FakeModules
) -> None:
    """Db2 provide_connection and provide_session map native acquire failures to DatabaseConnectionError."""
    _, module = fake_ibm_db
    native = db2_error(-30081, "08001", "A communication error", FakeDb2OperationalError)
    module.connect_errors.append(native)
    config = config_type(connection_config={"database": "TESTDB"})
    try:
        with pytest.raises(DatabaseConnectionError) as exc_info:
            if config.is_async:
                async with getattr(config, method)():
                    pass
            else:
                with getattr(config, method)():
                    pass
        assert exc_info.value.__cause__ is native
    finally:
        if config.is_async:
            await config.close_pool()
        else:
            config.close_pool()


def test_db2_identifier_patterns_reject_trailing_newline() -> None:
    """Db2 identifier patterns reject trailing newlines."""
    assert IMPLICIT_UPPER_COLUMN_PATTERN.match("COL\n") is None
    assert _ODBC_KEY_PATTERN.match("HOSTNAME\n") is None
    with pytest.raises(ImproperConfigurationError, match="keyword"):
        build_dsn_string({"extra": {"KEY\n": "val"}})


@pytest.mark.parametrize("config_type", [Db2SyncConfig, Db2AsyncConfig])
async def test_db2_create_connection_maps_native_driver_error(config_type: Any, fake_ibm_db: FakeModules) -> None:
    """Db2 create_connection maps native driver failures directly to DatabaseConnectionError."""
    _, module = fake_ibm_db
    native = db2_error(-30081, "08001", "A communication error", FakeDb2OperationalError)
    module.connect_errors.append(native)
    config = config_type(connection_config={"database": "TESTDB"})
    try:
        with pytest.raises(DatabaseConnectionError) as exc_info:
            if config.is_async:
                await config.create_connection()
            else:
                config.create_connection()
        assert exc_info.value.__cause__ is native
    finally:
        if config.is_async:
            await config.close_pool()
        else:
            config.close_pool()


@pytest.mark.parametrize(
    ("spec_input", "expected_overrides"),
    [
        ("[::1]", {"hostname": "::1", "read_only": True}),
        ("[::1]:50001", {"hostname": "::1", "port": 50001, "read_only": True}),
    ],
)
def test_db2_replica_overrides_accepts_ipv6_brackets(spec_input: str, expected_overrides: dict[str, Any]) -> None:
    """_build_db2_replica_overrides preserves IPv6 hostnames with or without an explicit port."""
    from sqlspec.adapters.db2.config import _build_db2_replica_overrides

    result = _build_db2_replica_overrides(spec_input, {"database": "SAMPLE"})
    assert result["connection_config_overrides"] == expected_overrides


@pytest.mark.parametrize("bad_spec", [False, "[::1", "[::1]:abc", "db.local:notaport", "[]:50000"])
def test_db2_replica_overrides_rejects_false_and_malformed_endpoints(bad_spec: Any) -> None:
    """_build_db2_replica_overrides raises ImproperConfigurationError for False or invalid endpoints."""
    from sqlspec.adapters.db2.config import _build_db2_replica_overrides

    with pytest.raises(ImproperConfigurationError):
        _build_db2_replica_overrides(bad_spec, {"database": "SAMPLE"})


def test_db2_derive_pool_override_extra_keeps_extra_nested_and_rejects_modeled_keys() -> None:
    """derive_pool keeps unmodeled extra keywords nested and rejects modeled keys in extra."""
    parent = Db2SyncConfig(
        connection_config={"database": "SAMPLE", "hostname": "primary.internal", "extra": {"ClientApplName": "A"}}
    )
    derived = parent.derive_pool(connection_config_overrides={"extra": {"ClientApplName": "B"}})
    assert derived.connection_config["extra"] == {"ClientApplName": "B"}

    with pytest.raises(ImproperConfigurationError, match="must be configured with the 'port' parameter"):
        parent.derive_pool(connection_config_overrides={"extra": {"port": 50001}})


@pytest.mark.parametrize(
    "bad_dsn",
    [
        "ibm_db_sa://u:SecretCanary99@host:50000/mydb",
        "db2+pydrda://u:SecretCanary99@host:50000/mydb",
        "postgres://u:SecretCanary99@host:5432/mydb",
        "db2://u:SecretCanary99@host:50000/mydb#frag",
        "db2://u:SecretCanary99@host:0/mydb",
        "db2://u:SecretCanary99@host:70000/mydb",
        "db2://u:SecretCanary99@host:notaport/mydb",
        "db2://u:SecretCanary99@host:50000/mydb?ssl_mode=verify-full",
        "db2://u:SecretCanary99@host:50000/mydb?bad-key=1",
    ],
)
def test_db2_url_dsn_rejects_bad_schemes_fragments_ports_and_query_keys(bad_dsn: str) -> None:
    """Invalid URL DSNs fail with ImproperConfigurationError and never leak credentials."""
    with pytest.raises(ImproperConfigurationError) as exc_info:
        build_connection_config({"dsn": bad_dsn})
    assert "SecretCanary99" not in str(exc_info.value)


@pytest.mark.parametrize("config_cls", [Db2SyncConfig, Db2AsyncConfig])
def test_db2_rejects_unknown_key_even_when_none(config_cls: Any) -> None:
    """Unknown keys are validated before stripping None values."""
    with pytest.raises(ImproperConfigurationError, match="bogus"):
        build_connection_config({"database": "SAMPLE", "bogus": None})
    with pytest.raises(ImproperConfigurationError, match="bogus"):
        config_cls(connection_config={"database": "SAMPLE", "bogus": None})


@pytest.mark.parametrize("async_key", ["max_size", "acquire_timeout"])
@pytest.mark.parametrize("value", [5, None])
def test_db2_sync_config_rejects_async_pool_keys(async_key: str, value: Any) -> None:
    """Db2SyncConfig rejects async-only pool parameters even when set to None."""
    with pytest.raises(ImproperConfigurationError, match="Async-only"):
        Db2SyncConfig(connection_config={"database": "SAMPLE", async_key: value})


@pytest.mark.parametrize(
    ("spec_input", "expected_read_only"),
    [
        ({"hostname": "standby", "read_only": None}, True),
        ({"dsn": "DATABASE=ro;HOSTNAME=standby;READONLY=0;", "read_only": None}, False),
    ],
)
def test_db2_replica_overrides_treats_none_read_only_as_unset(
    spec_input: dict[str, Any], expected_read_only: bool
) -> None:
    """_build_db2_replica_overrides applies standby default or DSN read_only when override is None."""
    from sqlspec.adapters.db2.config import _build_db2_replica_overrides

    result = _build_db2_replica_overrides(spec_input, {"database": "SAMPLE"})
    assert result["connection_config_overrides"]["read_only"] is expected_read_only
