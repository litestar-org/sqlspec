"""Unit tests for pydrda core config normalization, exception mapping, schema helpers, and fakes."""

import inspect
import logging
from typing import Any

import drda
import pytest

from sqlspec.adapters.pydrda._typing import PydrdaDisconnectByPeer
from sqlspec.adapters.pydrda.core import (
    INDEX_EXISTS_SQL,
    TABLE_EXISTS_SQL,
    build_connect_kwargs,
    build_connection_config,
    build_set_schema_sql,
    create_mapped_exception,
    extract_sqlstate,
    resolve_connection_overrides,
    split_db2_table_name,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    NotNullViolationError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SQLParsingError,
    SQLSpecError,
    UniqueViolationError,
)
from tests.unit.adapters.test_pydrda._fakes import (
    DiagnosticAttributeError,
    FakeDrdaAioModule,
    FakeDrdaModule,
    FakePydrdaAsyncConnection,
    FakePydrdaAsyncCursor,
    FakePydrdaConnection,
    FakePydrdaCursor,
    FakePydrdaDisconnectByPeer,
    FakePydrdaError,
    db2_description,
    pydrda_error,
)

pytestmark = pytest.mark.xdist_group("pydrda")


@pytest.mark.parametrize(
    ("sqlcode", "sqlstate", "expected_type"),
    [
        (-803, "23505", UniqueViolationError),
        (-530, "23503", ForeignKeyViolationError),
        (-407, "23502", NotNullViolationError),
        (-545, "23513", CheckViolationError),
        (-911, "40001", DeadlockError),
        (-913, "57033", DeadlockError),
        (-551, "42501", PermissionDeniedError),
        (-30081, "08001", DatabaseConnectionError),
        (-900, "08003", DatabaseConnectionError),
        (-30082, "08004", DatabaseConnectionError),
        (-952, "57014", QueryTimeoutError),
        (-433, "22001", DataError),
        (-302, "22003", DataError),
        (-180, "22007", DataError),
        (-801, "22012", DataError),
        (-104, "42601", SQLParsingError),
        (-204, "42704", SQLParsingError),
        (-206, "42703", SQLParsingError),
        (-601, "42710", SQLParsingError),
        (-440, "42884", SQLParsingError),
        (-817, "25006", ReadOnlyTransactionError),
    ],
)
def test_structured_pydrda_error_mapping(sqlcode: int, sqlstate: str, expected_type: type[SQLSpecError]) -> None:
    """Structured ``drda.Error`` instances map to the expected SQLSpec exception with cause."""
    err = FakePydrdaError(sqlcode, sqlstate, "simulated drda failure")
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, expected_type)
    assert sqlstate in str(mapped)
    assert mapped.__cause__ is err


@pytest.mark.parametrize(
    ("sqlstate", "expected_type"),
    [
        ("23505", UniqueViolationError),
        ("23503", ForeignKeyViolationError),
        ("23502", NotNullViolationError),
        ("23513", CheckViolationError),
        ("40001", DeadlockError),
        ("57033", DeadlockError),
        ("42501", PermissionDeniedError),
        ("08001", DatabaseConnectionError),
        ("08003", DatabaseConnectionError),
        ("08004", DatabaseConnectionError),
        ("57014", QueryTimeoutError),
        ("22001", DataError),
        ("22003", DataError),
        ("22007", DataError),
        ("22012", DataError),
        ("42601", SQLParsingError),
        ("42703", SQLParsingError),
        ("42704", SQLParsingError),
        ("42710", SQLParsingError),
        ("42884", SQLParsingError),
        ("25006", ReadOnlyTransactionError),
    ],
)
def test_sqlstate_attribute_mapping(sqlstate: str, expected_type: type[SQLSpecError]) -> None:
    """Exceptions exposing ``sqlstate`` map directly and preserve ``__cause__``."""
    err = DiagnosticAttributeError("simulated error", sqlstate=sqlstate)
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, expected_type)
    assert f"Db2 SQLSTATE {sqlstate}" in str(mapped)
    assert mapped.__cause__ is err


@pytest.mark.parametrize(
    ("message", "expected_type"),
    [
        ("SQLSTATE=23505 duplicate key value", UniqueViolationError),
        ("DRDA failure SQLSTATE: 40001 deadlock", DeadlockError),
        ("Connection failed state=08001", DatabaseConnectionError),
        ("Statement canceled SQLSTATE=57014", QueryTimeoutError),
    ],
)
def test_sqlstate_embedded_in_message(message: str, expected_type: type[SQLSpecError]) -> None:
    """SQLSTATE tokens embedded in plain exception messages are extracted and mapped."""
    err = RuntimeError(message)
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, expected_type)
    assert mapped.__cause__ is err


@pytest.mark.parametrize(
    ("sqlcode", "expected_type"),
    [
        (-803, UniqueViolationError),
        (-530, ForeignKeyViolationError),
        (-532, ForeignKeyViolationError),
        (-407, NotNullViolationError),
        (-545, CheckViolationError),
        (-551, PermissionDeniedError),
        (-552, PermissionDeniedError),
        (-900, DatabaseConnectionError),
        (-1042, DatabaseConnectionError),
        (-30081, DatabaseConnectionError),
        (-104, SQLParsingError),
        (-204, SQLParsingError),
        (-206, SQLParsingError),
        (-440, SQLParsingError),
        (-601, SQLParsingError),
        (-302, DataError),
        (-433, DataError),
        (-952, QueryTimeoutError),
        (-30082, PermissionDeniedError),
        (-911, DeadlockError),
        (-913, DeadlockError),
        (-817, ReadOnlyTransactionError),
        (-1773, ReadOnlyTransactionError),
        (-1776, ReadOnlyTransactionError),
        ("SQL0803N", UniqueViolationError),
        ("SQL1042C", DatabaseConnectionError),
        ("SQL30082N", PermissionDeniedError),
        ("-803", UniqueViolationError),
    ],
)
def test_sqlcode_mapping_without_sqlstate(sqlcode: int | str, expected_type: type[SQLSpecError]) -> None:
    """Integer and string SQLCODE diagnostics map cleanly when SQLSTATE is absent."""
    err = DiagnosticAttributeError("sqlcode failure", error_code=sqlcode)
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, expected_type)
    assert "Db2 SQLCODE" in str(mapped)
    assert mapped.__cause__ is err


@pytest.mark.parametrize(
    ("sqlcode", "sqlstate", "reason", "expected_type", "expected_snippet"),
    [
        (-911, "40001", 68, QueryTimeoutError, "lock timeout"),
        (-913, "57033", 68, QueryTimeoutError, "lock timeout"),
        (-911, "40001", 2, DeadlockError, "transaction was rolled back"),
        (-913, "57033", None, DeadlockError, "statement was rolled back"),
    ],
)
def test_rollback_reason_code_disambiguates_timeout_and_deadlock(
    sqlcode: int, sqlstate: str, reason: int | None, expected_type: type[SQLSpecError], expected_snippet: str
) -> None:
    """Reason code 68 maps rollback codes to ``QueryTimeoutError``; otherwise ``DeadlockError``."""
    err = pydrda_error(sqlcode, sqlstate, "Rollback occurred.", reason=reason)
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, expected_type)
    assert expected_snippet in str(mapped)
    assert mapped.__cause__ is err


def test_undefined_object_with_connection_in_name_maps_to_parsing_error() -> None:
    """SQLSTATE 42704 / SQLCODE -204 maps to ``SQLParsingError`` even if text mentions connection."""
    err = pydrda_error(-204, "42704", '"DB2INST1.CONNECTION_LOG" is an undefined name.')
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, SQLParsingError)
    assert mapped.__cause__ is err


@pytest.mark.parametrize(
    "err",
    [
        FakePydrdaDisconnectByPeer("peer closed socket"),
        PydrdaDisconnectByPeer("drda disconnect"),
        ConnectionResetError("connection reset by peer"),
        BrokenPipeError("broken pipe"),
        TimeoutError("socket timed out"),
        OSError("low-level io failure"),
    ],
)
def test_disconnect_by_peer_and_oserror_map_to_connection_error(err: BaseException) -> None:
    """``DisconnectByPeer`` and ``OSError`` subclasses map directly to ``DatabaseConnectionError``."""
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, DatabaseConnectionError)
    assert "Db2 DRDA connection lost" in str(mapped)
    assert mapped.__cause__ is err


def test_leading_colon_sqlstate_in_operational_error_maps_to_connection_error() -> None:
    """Leading ``<SQLSTATE>:<message>`` payloads from pydrda map to ``DatabaseConnectionError``."""
    err = drda.OperationalError("08003:Lost connection")
    assert extract_sqlstate(err) == "08003"
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, DatabaseConnectionError)
    assert "Db2 SQLSTATE 08003" in str(mapped)
    assert mapped.__cause__ is err

    non_code_err = RuntimeError("Error: plain text prefix")
    assert extract_sqlstate(non_code_err) is None


def test_extract_sqlstate_traverses_cause_chain_and_handles_cycles() -> None:
    """``extract_sqlstate`` inspects attributes, message text, ``__cause__``, and breaks cycles."""
    inner = FakePydrdaError(-803, "23505", "duplicate key")
    outer = SQLSpecError("wrapped error without state")
    outer.__cause__ = inner
    assert extract_sqlstate(outer) == "23505"

    state_attr_err = DiagnosticAttributeError("no sqlstate", state="42704")
    assert extract_sqlstate(state_attr_err) == "42704"

    cycle_a = RuntimeError("no state a")
    cycle_b = RuntimeError("no state b")
    cycle_a.__cause__ = cycle_b
    cycle_b.__cause__ = cycle_a
    assert extract_sqlstate(cycle_a) is None


def test_unmapped_error_fallback_and_logger(caplog: pytest.LogCaptureFixture) -> None:
    """Unmapped Db2 errors fall back to ``SQLSpecError`` with cause and optional debug logging."""
    logger = logging.getLogger("test.pydrda.exceptions")
    err = FakePydrdaError(-9999, "99999", "unmapped diagnostic")
    with caplog.at_level(logging.DEBUG, logger=logger.name):
        mapped = create_mapped_exception(err, logger=logger)
    assert type(mapped) is SQLSpecError
    assert mapped.__cause__ is err
    assert "99999" in caplog.text


def test_create_mapped_exception_signature_matches_adapter_contract() -> None:
    """``create_mapped_exception`` matches the uniform ``(error, *, logger=None)`` contract."""
    sig = inspect.signature(create_mapped_exception)
    params = list(sig.parameters.values())
    assert len(params) == 2
    assert params[0].name == "error"
    assert params[1].name == "logger"
    assert params[1].kind is inspect.Parameter.KEYWORD_ONLY
    assert params[1].default is None


@pytest.mark.parametrize("scheme", ["pydrda", "db2"])
def test_build_connection_config_parses_drda_dsn_and_overrides(scheme: str) -> None:
    """DRDA URL DSNs decode credentials/query options and explicit dict keys win."""
    dsn = (
        f"{scheme}://test-user:p%3Bx@db.local:50001/TESTDB"
        "?use_ssl=true&ssl_client_cert_path=/etc/ssl/ca.pem&autocommit=false&timeout=5.5&current_schema=APP"
    )
    config = build_connection_config({"dsn": dsn, "max_size": 10, "acquire_timeout": 5.0, "user": None})

    assert config == {
        "host": "db.local",
        "port": 50001,
        "database": "TESTDB",
        "user": "test-user",
        "password": "p;x",
        "use_ssl": True,
        "ssl_client_cert_path": "/etc/ssl/ca.pem",
        "autocommit": False,
        "timeout": 5.5,
        "current_schema": "APP",
    }

    overridden = build_connection_config({"dsn": dsn, "port": 50002, "autocommit": True, "current_schema": "PROD"})
    assert overridden["port"] == 50002
    assert overridden["autocommit"] is True
    assert overridden["current_schema"] == "PROD"


def test_build_connect_kwargs_filters_non_transport_keys() -> None:
    """``build_connect_kwargs`` returns only arguments accepted by ``drda.connect``."""
    kwargs = build_connect_kwargs({
        "dsn": "pydrda://test-user:test-token-placeholder@db.local:50001/TESTDB?use_ssl=true&autocommit=false&timeout=7.5&current_schema=APP&ssl_client_cert_path=/etc/ssl/ca.pem",
        "pool_recycle_seconds": 300,
        "health_check_interval": 30,
        "max_size": 8,
        "acquire_timeout": 10.0,
    })

    assert kwargs == {
        "host": "db.local",
        "database": "TESTDB",
        "port": 50001,
        "use_ssl": True,
        "user": "test-user",
        "password": "test-token-placeholder",
        "ssl_client_cert_path": "/etc/ssl/ca.pem",
        "timeout": 7.5,
    }


def test_build_connect_kwargs_defaults_and_omits_absent_optionals() -> None:
    """Minimal host/database config applies port/use_ssl defaults and omits unset optional kwargs."""
    kwargs = build_connect_kwargs({"host": "db.internal", "database": "SAMPLE"})
    assert kwargs == {"host": "db.internal", "database": "SAMPLE", "port": 50000, "use_ssl": False}


def test_resolve_connection_overrides_replaces_dsn_and_endpoint_cleanly() -> None:
    """Override resolution clears stale inherited endpoints in both DSN and host/port directions."""
    base = {
        "host": "primary.local",
        "port": 50001,
        "database": "PRIMARYDB",
        "user": "primary-user",
        "use_ssl": True,
        "autocommit": False,
    }
    dsn_override = resolve_connection_overrides(base, {"dsn": "pydrda://replica.local:50002/REPLICADB?autocommit=true"})
    normalized_dsn = build_connection_config(dsn_override)
    assert normalized_dsn == {
        "host": "replica.local",
        "port": 50002,
        "database": "REPLICADB",
        "use_ssl": False,
        "autocommit": True,
    }

    dsn_base = {"dsn": "pydrda://primary.local:50001/PRIMARYDB", "autocommit": False}
    endpoint_override = resolve_connection_overrides(dsn_base, {"host": "replica.local", "database": "REPLICADB"})
    assert "dsn" not in endpoint_override
    normalized_endpoint = build_connection_config(endpoint_override)
    assert normalized_endpoint == {
        "host": "replica.local",
        "port": 50000,
        "database": "REPLICADB",
        "use_ssl": False,
        "autocommit": False,
    }


@pytest.mark.parametrize(
    "invalid_config",
    [
        {"hostname": "h", "database": "d"},
        {"host": "h", "database": "d", "protocol": "TCPIP"},
        {"host": "h", "database": "d", "conn_options": {}},
        {"host": "h", "database": "d", "extra": {"FOO": "BAR"}},
        {"host": "h", "database": "d", "read_only": True},
        {"dsn": "DATABASE=d;HOSTNAME=h;PORT=50000;"},
        {"dsn": "postgres://h/d"},
        {"dsn": "pydrda://h/d\n"},
        {"dsn": "pydrda://h/d\r"},
        {"dsn": "pydrda://h/d\x00"},
        {"dsn": "pydrda://h/d#frag"},
        {"dsn": "pydrda://h/d/extra"},
        {"dsn": "pydrda://h/d?protocol=TCPIP"},
        {"dsn": "pydrda://h/d?use_ssl=maybe"},
        {"dsn": "pydrda://h/d?timeout=abc"},
        {"dsn": "pydrda://h:notaport/d"},
        {"host": "h", "database": "d", "port": True},
        {"host": "h", "database": "d", "port": 0},
        {"host": "h", "database": "d", "port": 65536},
        {"host": "h", "database": "d", "port": "50000"},
        {"host": "h", "database": "d", "timeout": True},
        {"host": "h", "database": "d", "timeout": 0},
        {"host": "h", "database": "d", "timeout": -1.5},
        {"host": "h", "database": "d", "timeout": float("nan")},
        {"host": "h", "database": "d", "timeout": float("inf")},
        {"host": "h", "database": "d", "use_ssl": "true"},
        {"host": "h", "database": "d", "autocommit": 1},
        {"host": "h", "database": "d", "current_schema": "   "},
        {"host": "", "database": "d"},
        {"host": "h", "database": " "},
        {"database": "d"},
        {"host": "h"},
    ],
)
def test_build_connection_config_rejects_invalid_inputs(invalid_config: dict[str, Any]) -> None:
    """Unsupported keys, CLI DSNs, bad schemes, bad ranges, and missing endpoints raise."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(invalid_config)


@pytest.mark.parametrize(
    ("schema", "expected_sql"), [("app", 'SET CURRENT SCHEMA "APP"'), ('"Mixed"', 'SET CURRENT SCHEMA "Mixed"')]
)
def test_build_set_schema_sql_valid(schema: str, expected_sql: str) -> None:
    """``build_set_schema_sql`` folds unquoted names and preserves double-quoted case."""
    assert build_set_schema_sql(schema) == expected_sql


@pytest.mark.parametrize("blank_schema", ["", " ", "   ", '""'])
def test_build_set_schema_sql_rejects_blank(blank_schema: str) -> None:
    """Blank schema identifiers raise ``ImproperConfigurationError``."""
    with pytest.raises(ImproperConfigurationError):
        build_set_schema_sql(blank_schema)


@pytest.mark.parametrize(
    ("raw_name", "expected"),
    [
        ('app."Users"', ("APP", "Users")),
        ("app.users", ("APP", "USERS")),
        ('"Mixed".items', ("Mixed", "ITEMS")),
        ("users", (None, "USERS")),
        ('"MixedCase"', (None, "MixedCase")),
    ],
)
def test_split_db2_table_name(raw_name: str, expected: tuple[str | None, str]) -> None:
    """``split_db2_table_name`` upper-folds unquoted segments and preserves double-quoted ones."""
    assert split_db2_table_name(raw_name) == expected


def test_syscat_probe_constants() -> None:
    """``TABLE_EXISTS_SQL`` and ``INDEX_EXISTS_SQL`` probe Db2 SYSCAT views with CURRENT SCHEMA."""
    assert "SYSCAT.TABLES" in TABLE_EXISTS_SQL
    assert "CURRENT SCHEMA" in TABLE_EXISTS_SQL
    assert "SYSCAT.INDEXES" in INDEX_EXISTS_SQL
    assert "CURRENT SCHEMA" in INDEX_EXISTS_SQL


def test_fake_sync_connection_reproduces_pydrda_quirks() -> None:
    """Fake sync stand-ins reproduce quirk F6, ``-N`` executemany rowcount, query routing, and UOW."""
    cursor = FakePydrdaCursor(rows=[(1,)], description=db2_description("id", '"Mixed"'))
    conn = FakePydrdaConnection(cursors=[cursor])
    module = FakeDrdaModule(connections=[conn])

    opened = module.connect(host="db.local", database="TESTDB")
    assert module.connect_calls == [{"host": "db.local", "database": "TESTDB"}]
    cur = opened.cursor()

    cur.execute("SELECT 1 FROM SYSIBM.SYSDUMMY1")
    assert cur.query_flags[-1] is True
    assert cur.description is not None
    assert [col[0] for col in cur.description] == ["ID", "Mixed"]
    assert cur.fetchall() == [(1,)]
    assert opened.uncommitted_writes == 0

    cur.executemany("INSERT INTO T VALUES (?)", [(1,), (2,), (3,)])
    assert cur.rowcount == -3
    assert opened.in_transaction is True
    assert opened.uncommitted_writes == 3
    opened.commit()
    assert opened.commits == 1
    assert opened.in_transaction is False
    assert opened.uncommitted_writes == 0

    opened.close()
    assert opened.is_connect() is True
    assert opened.sock.fileno() == -1


async def test_fake_async_connection_reproduces_pydrda_quirks() -> None:
    """Fake async stand-ins keep ``cursor()`` synchronous and toggle writer ``is_closing()`` on close."""
    cursor = FakePydrdaAsyncCursor(rows=[(42,)], description=db2_description("val"))
    conn = FakePydrdaAsyncConnection(cursors=[cursor])
    aio_module = FakeDrdaAioModule(connections=[conn])

    opened = await aio_module.connect(host="db.local", database="TESTDB")
    assert not inspect.iscoroutinefunction(opened.cursor)
    cur = opened.cursor()
    await cur.execute("VALUES (42)")
    assert cur.query_flags[-1] is True
    assert await cur.fetchone() == (42,)

    await cur.executemany("DELETE FROM T WHERE ID = ?", [(1,), (2,)])
    assert cur.rowcount == -2
    assert opened.uncommitted_writes == 2
    await opened.rollback()
    assert opened.rollbacks == 1
    assert opened.uncommitted_writes == 0

    assert opened.is_connect() is True
    assert opened.sock._writer is not None
    assert opened.sock._writer.is_closing() is False
    await opened.close()
    assert opened.sock._writer.is_closing() is True
    assert opened.is_connect() is False
