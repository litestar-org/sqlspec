"""Unit tests for pg8000 DSN/config normalization, SQLSTATE mapping, retry classification, and fakes."""

import inspect
import io
import ssl
import sys
import types
from types import MappingProxyType
from typing import Any

import pytest

from sqlspec.adapters.pg8000._typing import (
    Pg8000DatabaseError,
    Pg8000DataError,
    Pg8000IntegrityError,
    Pg8000InterfaceError,
    Pg8000OperationalError,
    Pg8000ProgrammingError,
)
from sqlspec.adapters.pg8000.core import (
    DEFAULT_CONNECTOR_RETRY_COUNT,
    DEFAULT_CONNECTOR_RETRY_DELAY,
    DEFAULT_CONNECTOR_RETRY_MAX_DELAY,
    build_connection_config,
    calculate_connector_backoff_seconds,
    create_mapped_exception,
    extract_error_response,
    is_transient_connector_error,
    merge_derive_overrides,
    parse_pg8000_dsn,
    parse_pg8000_replica_shorthand,
)
from sqlspec.exceptions import (
    CheckViolationError,
    ConnectionTimeoutError,
    DatabaseConnectionError,
    DataError,
    DeadlockError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    MissingDependencyError,
    NotNullViolationError,
    OperationalError,
    OperationCancelledError,
    PermissionDeniedError,
    QueryTimeoutError,
    ReadOnlyTransactionError,
    SerializationConflictError,
    SQLParsingError,
    SQLSpecError,
    TransactionError,
    UniqueViolationError,
)
from tests.unit.adapters.test_pg8000._fakes import FakePg8000Connection, FakePg8000Module, make_pg_database_error

__all__ = ()


@pytest.mark.parametrize(
    ("dsn", "expected"),
    [
        (
            "postgresql://alice:s%23cret@db.internal:5433/app?application_name=svc&timeout=5",
            {
                "user": "alice",
                "password": "s#cret",
                "host": "db.internal",
                "port": 5433,
                "database": "app",
                "application_name": "svc",
                "timeout": 5.0,
            },
        ),
        (
            "postgres://bob@localhost/metrics?connect_timeout=2.5&replication=database",
            {"user": "bob", "host": "localhost", "database": "metrics", "timeout": 2.5, "replication": "database"},
        ),
        (
            "postgresql+pg8000://u:p%23w@db.internal:5433/app?application_name=svc&timeout=5",
            {
                "user": "u",
                "password": "p#w",
                "host": "db.internal",
                "port": 5433,
                "database": "app",
                "application_name": "svc",
                "timeout": 5.0,
            },
        ),
        (
            "postgresql:///app?host=/var/run/postgresql/.s.PGSQL.5432&options=-csearch_path=public",
            {
                "database": "app",
                "unix_sock": "/var/run/postgresql/.s.PGSQL.5432",
                "startup_params": {"options": "-csearch_path=public"},
            },
        ),
        (
            "postgresql:///app?unix_sock=/cloudsql/p:r:i/.s.PGSQL.5432&search_path=tenant",
            {
                "database": "app",
                "unix_sock": "/cloudsql/p:r:i/.s.PGSQL.5432",
                "startup_params": {"search_path": "tenant"},
            },
        ),
    ],
)
def test_parse_pg8000_dsn_valid(dsn: str, expected: dict[str, Any]) -> None:
    """Valid PostgreSQL DSNs parse credentials, endpoints, and query options."""
    assert parse_pg8000_dsn(dsn) == expected


@pytest.mark.parametrize(
    "invalid_dsn",
    [
        "",
        "   ",
        "mysql://user:pass@localhost:3306/db",
        "sqlite:///tmp/test.db",
        "postgresql://localhost:notaport/app",
        "postgresql://localhost:99999/app",
        "postgresql://localhost:0/app",
        "postgresql://localhost/app?timeout=notanumber",
        "postgresql://localhost/app?connect_timeout=-1",
        "postgresql://localhost/app?timeout=nan",
    ],
)
def test_parse_pg8000_dsn_rejects_invalid_inputs(invalid_dsn: str) -> None:
    """Unsupported schemes, invalid ports, or invalid timeouts raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        parse_pg8000_dsn(invalid_dsn)


def test_build_connection_config_dsn_and_explicit_precedence() -> None:
    """Explicit keys override values extracted from a DSN."""
    result = build_connection_config({
        "dsn": "postgresql+pg8000://u:p%23w@db.internal:5433/app?application_name=svc&timeout=5",
        "port": 6432,
    })

    assert result["user"] == "u"
    assert result["password"] == "p#w"
    assert result["host"] == "db.internal"
    assert result["port"] == 6432
    assert result["database"] == "app"
    assert result["application_name"] == "svc"
    assert result["timeout"] == 5.0
    assert result["tcp_keepalive"] is True
    assert result["autocommit"] is False
    assert "dsn" not in result


@pytest.mark.parametrize(
    ("raw_config", "expected_user", "expected_db"),
    [
        ({"username": "u", "dbname": "d"}, "u", "d"),
        ({"username": "u", "db": "d2"}, "u", "d2"),
        ({"user": "canon", "username": "alias", "database": "main", "dbname": "other"}, "canon", "main"),
    ],
)
def test_build_connection_config_aliases(raw_config: dict[str, Any], expected_user: str, expected_db: str) -> None:
    """Username and database aliases normalize with canonical keys taking precedence."""
    result = build_connection_config(raw_config)

    assert result["user"] == expected_user
    assert result["database"] == expected_db
    assert result["host"] == "localhost"
    assert result["port"] == 5432
    assert "username" not in result
    assert "dbname" not in result
    assert "db" not in result


@pytest.mark.parametrize(
    "raw_config",
    [
        {"username": "u", "dbname": "d", "bogus": 1},
        {"unknown_flag": True},
        {"extra": ["not", "a", "mapping"]},
        {"extra": "invalid"},
        {"dsn": 12345},
    ],
)
def test_build_connection_config_rejects_invalid_keys_and_extra(raw_config: dict[str, Any]) -> None:
    """Unknown top-level keys, non-mapping extra, and non-string DSNs raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(raw_config)


def test_build_connection_config_merges_extra_without_overriding_explicit() -> None:
    """Extra mapping values apply without clobbering explicit keys."""
    result = build_connection_config({
        "host": "explicit.internal",
        "extra": MappingProxyType({"host": "ignored.internal", "application_name": "from-extra"}),
    })

    assert result["host"] == "explicit.internal"
    assert result["application_name"] == "from-extra"
    assert "extra" not in result


@pytest.mark.parametrize(
    "transport_config",
    [{"unix_sock": "/var/run/postgresql/.s.PGSQL.5432"}, {"sock": object()}, {"connection_creator": lambda: None}],
)
def test_build_connection_config_skips_tcp_defaults_for_non_tcp_transports(transport_config: dict[str, Any]) -> None:
    """Unix sockets, pre-opened sockets, and custom creators omit default host and port."""
    result = build_connection_config(transport_config)

    assert "host" not in result
    assert "port" not in result
    assert result["tcp_keepalive"] is True
    assert result["autocommit"] is False


def test_merge_derive_overrides_strips_stale_endpoint_keys_on_new_dsn() -> None:
    """Passing a new DSN strips inherited endpoint identity keys while preserving non-endpoint options."""
    base = {
        "host": "primary.internal",
        "port": 5432,
        "user": "primary_user",
        "password": "test-token-placeholder",
        "database": "primary_db",
        "unix_sock": "/tmp/primary.sock",
        "tcp_keepalive": True,
        "pool_recycle_seconds": 600,
    }
    merged = merge_derive_overrides(base, {"dsn": "postgresql://replica.internal:5433/replica_db", "username": "ro"})

    assert merged["dsn"] == "postgresql://replica.internal:5433/replica_db"
    assert merged["user"] == "ro"
    assert merged["tcp_keepalive"] is True
    assert merged["pool_recycle_seconds"] == 600
    assert "host" not in merged
    assert "port" not in merged
    assert "password" not in merged
    assert "database" not in merged
    assert "unix_sock" not in merged
    assert "username" not in merged


def test_merge_derive_overrides_replaces_aliases() -> None:
    """Alias overrides replace inherited canonical user and database values cleanly."""
    base = {"host": "db.internal", "user": "old_user", "database": "old_db"}
    merged = merge_derive_overrides(base, {"username": "new_user", "dbname": "new_db"})

    assert merged == {"host": "db.internal", "user": "new_user", "database": "new_db"}


@pytest.mark.parametrize(
    ("spec", "expected"),
    [
        (
            "postgresql://ro.internal:5432/app",
            {"connection_config_overrides": {"dsn": "postgresql://ro.internal:5432/app"}},
        ),
        ("postgres://ro.internal/app", {"connection_config_overrides": {"dsn": "postgres://ro.internal/app"}}),
        (
            "postgresql+pg8000://ro.internal/app",
            {"connection_config_overrides": {"dsn": "postgresql+pg8000://ro.internal/app"}},
        ),
        ("ro.internal", {"connection_config_overrides": {"host": "ro.internal"}}),
        (
            {"connection_config_overrides": {"host": "ro2.internal"}},
            {"connection_config_overrides": {"host": "ro2.internal"}},
        ),
    ],
)
def test_parse_pg8000_replica_shorthand_valid(spec: str | dict[str, Any], expected: dict[str, Any]) -> None:
    """Replica shorthand maps PostgreSQL URLs to dsn overrides and hostnames to host overrides."""
    assert parse_pg8000_replica_shorthand(spec) == expected


@pytest.mark.parametrize("invalid_spec", [True, False, "", "   ", "mysql://ro.internal/app"])
def test_parse_pg8000_replica_shorthand_rejects_invalid(invalid_spec: Any) -> None:
    """Boolean, blank, or non-PostgreSQL replica specs raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        parse_pg8000_replica_shorthand(invalid_spec)


def test_create_mapped_exception_uniform_signature() -> None:
    """create_mapped_exception adheres to the uniform (error, *, logger=None) contract."""
    signature = inspect.signature(create_mapped_exception)

    assert tuple(signature.parameters) == ("error", "logger")
    assert signature.parameters["error"].kind is inspect.Parameter.POSITIONAL_OR_KEYWORD
    assert signature.parameters["logger"].kind is inspect.Parameter.KEYWORD_ONLY
    assert signature.parameters["logger"].default is None


def test_extract_error_response_reads_mapping_and_ignores_non_mapping() -> None:
    """extract_error_response normalizes ErrorResponse dicts and returns empty dict otherwise."""
    err = make_pg_database_error("23505", "duplicate key", detail="Key (id)=(1) already exists.", hint="Use UPSERT.")
    assert extract_error_response(err) == {
        "S": "ERROR",
        "C": "23505",
        "M": "duplicate key",
        "D": "Key (id)=(1) already exists.",
        "H": "Use UPSERT.",
    }
    assert extract_error_response(Pg8000DatabaseError("plain message")) == {}
    assert extract_error_response(Pg8000DatabaseError()) == {}


@pytest.mark.parametrize(
    ("sqlstate", "message", "expected_cls"),
    [
        ("23505", "duplicate key value", UniqueViolationError),
        ("23503", "violates foreign key constraint", ForeignKeyViolationError),
        ("23502", "null value in column", NotNullViolationError),
        ("23514", "violates check constraint", CheckViolationError),
        ("23P01", "exclusion constraint violated", IntegrityError),
        ("40001", "could not serialize access", SerializationConflictError),
        ("40P01", "deadlock detected", DeadlockError),
        ("40003", "statement completion unknown", TransactionError),
        ("42601", "syntax error at or near SELECT", SQLParsingError),
        ("42501", "permission denied for table", PermissionDeniedError),
        ("42P01", "relation does not exist", SQLParsingError),
        ("22P02", "invalid input syntax for type integer", DataError),
        ("25006", "cannot execute INSERT in a read-only transaction", ReadOnlyTransactionError),
        ("25P02", "current transaction is aborted", TransactionError),
        ("55P03", "could not obtain lock on row", QueryTimeoutError),
        ("57014", "canceling statement due to statement timeout", QueryTimeoutError),
        ("57014", "canceling statement due to user request", OperationCancelledError),
        ("57014", "terminated by backend", OperationCancelledError),
        ("57P01", "terminating connection due to administrator command", ConnectionTimeoutError),
        ("57P03", "the database system is starting up", ConnectionTimeoutError),
        ("08006", "connection failure", DatabaseConnectionError),
    ],
)
def test_create_mapped_exception_sqlstate_mapping(
    sqlstate: str, message: str, expected_cls: type[SQLSpecError]
) -> None:
    """PostgreSQL ErrorResponse SQLSTATE codes map to exact SQLSpec exceptions with details and cause."""
    raw_error = make_pg_database_error(sqlstate, message, detail="extra detail", hint="helpful hint")
    mapped = create_mapped_exception(raw_error, logger=None)

    assert type(mapped) is expected_cls
    assert sqlstate in str(mapped)
    assert message in str(mapped)
    assert "extra detail" in str(mapped)
    assert "helpful hint" in str(mapped)
    assert mapped.__cause__ is raw_error


@pytest.mark.parametrize(
    ("raw_error", "expected_cls"),
    [
        (TimeoutError("socket timed out"), ConnectionTimeoutError),
        (Pg8000InterfaceError("connection is closed"), DatabaseConnectionError),
        (OSError("broken pipe"), DatabaseConnectionError),
        (Pg8000DataError("bad data"), DataError),
        (Pg8000IntegrityError("integrity failed"), IntegrityError),
        (Pg8000ProgrammingError("bad syntax"), SQLParsingError),
        (Pg8000OperationalError("server error"), OperationalError),
        (RuntimeError("unexpected failure"), SQLSpecError),
    ],
)
def test_create_mapped_exception_non_sqlstate_errors(
    raw_error: BaseException, expected_cls: type[SQLSpecError]
) -> None:
    """Non-SQLSTATE driver and transport errors map to the expected SQLSpec exception classes."""
    mapped = create_mapped_exception(raw_error)

    assert type(mapped) is expected_cls
    assert mapped.__cause__ is raw_error


def test_create_mapped_exception_reads_sqlstate_attribute_fallback() -> None:
    """Errors exposing a .sqlstate attribute without an ErrorResponse dict still map by SQLSTATE."""

    class _SqlstateError(Exception):
        sqlstate = "23505"

    raw_error = _SqlstateError("duplicate key")
    mapped = create_mapped_exception(raw_error)

    assert type(mapped) is UniqueViolationError
    assert mapped.__cause__ is raw_error


@pytest.mark.parametrize(
    ("error", "expected"),
    [
        (TimeoutError("connect timed out"), True),
        (ConnectionResetError("peer reset"), True),
        (make_pg_database_error("23505", "dup"), False),
        (Pg8000InterfaceError("connection is closed"), False),
        (ImproperConfigurationError("bad config"), False),
        (MissingDependencyError(package="cloud-sql"), False),
        (ValueError("bad value"), False),
        (TypeError("bad type"), False),
        (KeyError("missing"), False),
        (RuntimeError("opaque error"), False),
    ],
)
def test_is_transient_connector_error_builtins_and_pg8000(error: BaseException, expected: bool) -> None:
    """Transient transport errors retry while permanent config and pg8000 driver errors fail fast."""
    assert is_transient_connector_error(error) is expected


@pytest.mark.parametrize(
    ("status_name", "expected"),
    [
        ("UNAVAILABLE", True),
        ("DEADLINE_EXCEEDED", True),
        ("RESOURCE_EXHAUSTED", True),
        ("ABORTED", True),
        ("StatusCode.UNAVAILABLE", True),
        ("PERMISSION_DENIED", False),
        ("UNAUTHENTICATED", False),
        ("NOT_FOUND", False),
        ("INVALID_ARGUMENT", False),
    ],
)
def test_is_transient_connector_error_grpc_status_codes(status_name: str, expected: bool) -> None:
    """gRPC status codes on callable .code() or .grpc_status_code classify transient vs permanent."""

    class _GrpcError(Exception):
        def __init__(self, status: str) -> None:
            super().__init__(status)
            self._status = status

        def code(self) -> str:
            return self._status

    assert is_transient_connector_error(_GrpcError(status_name)) is expected


def test_is_transient_connector_error_cloud_sql_alloydb_and_google_modules(monkeypatch: pytest.MonkeyPatch) -> None:
    """Loaded optional Cloud SQL, AlloyDB, API Core, Auth, and aiohttp modules classify without eager imports."""
    cloud_sql_mod = types.ModuleType("google.cloud.sql.connector.exceptions")

    class _ClosedCloudSqlError(Exception):
        pass

    class _ResourceExhaustedError(Exception):
        def __init__(self, message: str, raw_error: BaseException | None = None) -> None:
            super().__init__(message)
            self.raw_error = raw_error

    setattr(cloud_sql_mod, "ClosedConnectorError", _ClosedCloudSqlError)
    setattr(cloud_sql_mod, "ResourceExhaustedError", _ResourceExhaustedError)

    alloydb_mod = types.ModuleType("google.cloud.alloydb.connector.exceptions")

    class _ClosedAlloyDbError(Exception):
        pass

    class _IpTypeNotFoundError(Exception):
        pass

    class _AlloyDbRefreshError(Exception):
        pass

    setattr(alloydb_mod, "ClosedConnectorError", _ClosedAlloyDbError)
    setattr(alloydb_mod, "IPTypeNotFoundError", _IpTypeNotFoundError)
    setattr(alloydb_mod, "RefreshError", _AlloyDbRefreshError)

    api_core_mod = types.ModuleType("google.api_core.exceptions")

    class _ServiceUnavailable(Exception):
        pass

    class _PermissionDenied(Exception):
        pass

    class _RetryError(Exception):
        def __init__(self, message: str, cause: BaseException | None = None) -> None:
            super().__init__(message)
            self.cause = cause

    setattr(api_core_mod, "ServiceUnavailable", _ServiceUnavailable)
    setattr(api_core_mod, "PermissionDenied", _PermissionDenied)
    setattr(api_core_mod, "RetryError", _RetryError)

    auth_mod = types.ModuleType("google.auth.exceptions")

    class _TransportError(Exception):
        pass

    class _DefaultCredentialsError(Exception):
        pass

    class _AuthRefreshError(Exception):
        def __init__(self, message: str, *, retryable: bool = False) -> None:
            super().__init__(message)
            self.retryable = retryable

    setattr(auth_mod, "TransportError", _TransportError)
    setattr(auth_mod, "DefaultCredentialsError", _DefaultCredentialsError)
    setattr(auth_mod, "RefreshError", _AuthRefreshError)

    aiohttp_mod = types.ModuleType("aiohttp")

    class _ClientResponseError(Exception):
        def __init__(self, status: int) -> None:
            super().__init__(str(status))
            self.status = status

    class _ClientSSLError(Exception):
        pass

    class _ServerTimeoutError(Exception):
        pass

    setattr(aiohttp_mod, "ClientResponseError", _ClientResponseError)
    setattr(aiohttp_mod, "ClientSSLError", _ClientSSLError)
    setattr(aiohttp_mod, "ServerTimeoutError", _ServerTimeoutError)

    monkeypatch.setitem(sys.modules, "google.cloud.sql.connector.exceptions", cloud_sql_mod)
    monkeypatch.setitem(sys.modules, "google.cloud.alloydb.connector.exceptions", alloydb_mod)
    monkeypatch.setitem(sys.modules, "google.api_core.exceptions", api_core_mod)
    monkeypatch.setitem(sys.modules, "google.auth.exceptions", auth_mod)
    monkeypatch.setitem(sys.modules, "aiohttp", aiohttp_mod)

    assert is_transient_connector_error(_ClosedCloudSqlError("closed")) is False
    assert is_transient_connector_error(_ResourceExhaustedError("busy")) is True
    assert is_transient_connector_error(_ResourceExhaustedError("busy", _PermissionDenied("denied"))) is False

    assert is_transient_connector_error(_ClosedAlloyDbError("closed")) is False
    assert is_transient_connector_error(_IpTypeNotFoundError("no private ip")) is False
    alloydb_transient = _AlloyDbRefreshError("refresh timed out")
    alloydb_transient.__cause__ = _ServiceUnavailable("503")
    assert is_transient_connector_error(alloydb_transient) is True
    alloydb_permanent = _AlloyDbRefreshError("refresh denied")
    alloydb_permanent.__cause__ = _PermissionDenied("403")
    assert is_transient_connector_error(alloydb_permanent) is False

    assert is_transient_connector_error(_ServiceUnavailable("503")) is True
    assert is_transient_connector_error(_PermissionDenied("403")) is False
    assert is_transient_connector_error(_RetryError("retry", _ServiceUnavailable("503"))) is True
    assert is_transient_connector_error(_RetryError("retry", _PermissionDenied("403"))) is False

    assert is_transient_connector_error(_TransportError("timeout")) is True
    assert is_transient_connector_error(_DefaultCredentialsError("missing creds")) is False
    assert is_transient_connector_error(_AuthRefreshError("retry", retryable=True)) is True
    assert is_transient_connector_error(_AuthRefreshError("invalid_grant", retryable=False)) is False

    assert is_transient_connector_error(_ClientResponseError(503)) is True
    assert is_transient_connector_error(_ClientResponseError(429)) is True
    assert is_transient_connector_error(_ClientResponseError(403)) is False
    assert is_transient_connector_error(_ClientSSLError("tls mismatch")) is False
    assert is_transient_connector_error(_ServerTimeoutError("timed out")) is True


@pytest.mark.parametrize(
    ("attempt", "base_delay", "max_delay", "expected_min", "expected_max"),
    [
        (0, 0.0, 5.0, 0.0, 0.0),
        (0, 0.5, 0.0, 0.0, 0.0),
        (0, DEFAULT_CONNECTOR_RETRY_DELAY, DEFAULT_CONNECTOR_RETRY_MAX_DELAY, 0.25, 0.5),
        (2, DEFAULT_CONNECTOR_RETRY_DELAY, DEFAULT_CONNECTOR_RETRY_MAX_DELAY, 1.0, 2.0),
        (10, DEFAULT_CONNECTOR_RETRY_DELAY, DEFAULT_CONNECTOR_RETRY_MAX_DELAY, 2.5, 5.0),
    ],
)
def test_calculate_connector_backoff_seconds(
    attempt: int, base_delay: float, max_delay: float, expected_min: float, expected_max: float
) -> None:
    """Backoff returns zero on non-positive bounds and stays inside [capped/2, capped]."""
    assert DEFAULT_CONNECTOR_RETRY_COUNT == 3
    delay = calculate_connector_backoff_seconds(attempt, base_delay, max_delay)

    assert expected_min <= delay <= expected_max


def test_fake_pg8000_models_lazy_begin_double_close_copy_and_codecs() -> None:
    """Shared pg8000 test fakes faithfully model lazy-begin, double-close, COPY streams, and codecs."""
    fake_mod = FakePg8000Module()
    conn = fake_mod.connect(user="alice", database="app")
    assert isinstance(conn, FakePg8000Connection)
    assert conn.autocommit is False
    assert conn._in_transaction is False
    assert conn._usock is not None

    conn.queue_result(rows=[(1, "alpha")], columns=[("id", 23), ("name", 25)], rowcount=1)
    cursor = conn.cursor()
    cursor.execute("SELECT id, name FROM items WHERE id = %s", (1,))
    assert conn._in_transaction is True
    assert cursor.description == [("id", 23, None, None, None, None, None), ("name", 25, None, None, None, None, None)]
    assert cursor.fetchall() == ([1, "alpha"],)

    copy_in = io.BytesIO(b"1,alpha\n2,beta\n")
    cursor.execute("COPY items FROM STDIN WITH (FORMAT csv)", stream=copy_in)
    assert conn.copy_in_payloads == [b"1,alpha\n2,beta\n"]

    conn.copy_out_chunks = [b"1,alpha\n"]
    copy_out = io.BytesIO()
    cursor.execute("COPY items TO STDOUT WITH (FORMAT csv)", stream=copy_out)
    assert copy_out.getvalue() == b"1,alpha\n"

    conn.register_in_adapter(114, lambda value: value)
    conn.register_out_adapter(dict, lambda value: str(value))
    assert 114 in conn.pg_types
    assert dict in conn.py_types

    conn.rollback()
    assert conn._in_transaction is False

    conn.close()
    assert conn._usock is None
    with pytest.raises(Pg8000InterfaceError, match="connection is closed"):
        conn.close()


def test_parse_pg8000_dsn_ssl_socket_plus_and_blank_password(tmp_path: Any) -> None:
    """parse_pg8000_dsn translates TLS/libpq params, socket dirs, and preserves + and blank password."""
    sock_dir = tmp_path / "pgsock"
    sock_dir.mkdir()
    parsed = parse_pg8000_dsn(
        f"postgresql:///mydb?host={sock_dir}&port=5433&user=alice&password=a+b&dbname=app&sslmode=disable"
    )
    assert parsed["unix_sock"] == f"{sock_dir}/.s.PGSQL.5433"
    assert parsed["port"] == 5433
    assert parsed["user"] == "alice"
    assert parsed["password"] == "a+b"
    assert parsed["database"] == "app"
    assert parsed["ssl_context"] is False
    assert "startup_params" not in parsed

    blank_pw = parse_pg8000_dsn("postgresql://alice@localhost/mydb?password=")
    assert blank_pw["password"] == ""

    verify_full = parse_pg8000_dsn("postgresql://alice@localhost/mydb?sslmode=verify-full")
    ctx = verify_full["ssl_context"]
    assert isinstance(ctx, ssl.SSLContext)
    assert ctx.verify_mode == ssl.CERT_REQUIRED
    assert ctx.check_hostname is True

    ssl_bool = parse_pg8000_dsn("postgresql://alice@localhost/mydb?ssl=false")
    assert ssl_bool["ssl_context"] is False

    dir_unix_sock = parse_pg8000_dsn(f"postgresql:///mydb?unix_sock={sock_dir}")
    assert dir_unix_sock["unix_sock"] == f"{sock_dir}/.s.PGSQL.5432"


@pytest.mark.parametrize(
    "bad_dsn",
    [
        "postgresql://alice@localhost/mydb?target_session_attrs=read-write",
        "postgresql://alice@localhost/mydb?passfile=/tmp/pgpass",
        "postgresql://alice@localhost/mydb?service=prod",
        "postgresql://alice@localhost/mydb?sslmode=bogus",
        "postgresql://alice@localhost/mydb?sslkey=/tmp/client.key",
    ],
)
def test_parse_pg8000_dsn_rejects_unsupported_libpq_and_bad_ssl(bad_dsn: str) -> None:
    """parse_pg8000_dsn rejects unsupported libpq query keys and invalid TLS options."""
    with pytest.raises(ImproperConfigurationError):
        parse_pg8000_dsn(bad_dsn)
