"""arrow-odbc configuration surface: connection string merging, encoding, pooling, SQLSTATE."""

from types import MappingProxyType
from typing import TYPE_CHECKING, Any, cast

import pytest

from sqlspec.utils.module_loader import import_optional

if import_optional("arrow_odbc") is None:
    pytest.skip("arrow_odbc native library unavailable", allow_module_level=True)

from arrow_odbc import TextEncoding

if TYPE_CHECKING:

    class ArrowOdbcError(Exception):
        pass

else:
    from arrow_odbc import Error as ArrowOdbcError

import sqlspec.adapters.arrow_odbc.config as arrow_odbc_config
import sqlspec.core.cache as cache_module
from sqlspec.adapters.arrow_odbc import (
    ArrowOdbcConfig,
    ArrowOdbcDriver,
    apply_driver_features,
    build_connection_config,
    build_statement_config,
    resolve_dialect_from_dbms_name,
)
from sqlspec.adapters.arrow_odbc.core import _extract_sqlstate, create_mapped_exception
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    IntegrityError,
    PermissionDeniedError,
    QueryTimeoutError,
    SQLParsingError,
)


class _RecordingConnection:
    def __init__(self) -> None:
        self.read_kwargs: list[dict[str, Any]] = []

    def read_arrow_batches(self, **kwargs: Any) -> None:
        self.read_kwargs.append(kwargs)


def test_connection_string_keeps_extra_options() -> None:
    """An explicit connection string must not discard the other declared options."""
    connection_string, _ = build_connection_config({
        "connection_string": "DSN=analytics;",
        "extra": {"ApplicationIntent": "ReadOnly"},
    })

    assert "DSN=analytics;" in connection_string
    assert "ApplicationIntent=ReadOnly" in connection_string


def test_connection_string_keeps_explicit_odbc_fields() -> None:
    """Individual ODBC fields supplied alongside a connection string must survive."""
    connection_string, _ = build_connection_config({"connection_string": "DSN=analytics", "database": "reporting"})

    assert "DSN=analytics" in connection_string
    assert "Database=reporting" in connection_string


def test_explicit_field_outranks_the_same_option_inside_the_connection_string() -> None:
    """Explicit field replaces matching option inside connection string with key deduplication."""
    connection_string, _ = build_connection_config({"connection_string": "Database=prod", "database": "staging"})

    assert "Database=staging" in connection_string
    assert "Database=prod" not in connection_string
    assert connection_string.lower().count("database=") == 1


def test_build_connection_config_merges_port_with_connection_string_server() -> None:
    """Discrete port must be attached to the server defined in connection_string for SQL Server."""
    connection_string, _ = build_connection_config(
        {"connection_string": "Server=host;UID=u;PWD=p;", "port": 1433}, dialect="mssql"
    )

    assert "Server=host,1433" in connection_string


def test_build_connection_config_discrete_server_overrides_connection_string() -> None:
    """Discrete server must override server in connection_string for SQL Server."""
    connection_string, _ = build_connection_config(
        {"connection_string": "Server=oldhost;UID=u;PWD=p;", "server": "newhost", "port": 14333}, dialect="mssql"
    )

    assert "Server=newhost,14333" in connection_string
    assert "oldhost" not in connection_string


def test_an_already_braced_value_is_not_quoted_again() -> None:
    """The braced driver spelling is the usual one and must reach the driver manager intact."""
    connection_string, _ = build_connection_config({"driver": "{ODBC Driver 18 for SQL Server}", "server": "db"})

    assert "Driver={ODBC Driver 18 for SQL Server};" in connection_string


def test_a_value_needing_quotes_is_braced() -> None:
    """A value carrying ODBC punctuation cannot be read as the start of another keyword."""
    connection_string, _ = build_connection_config({"driver": "PostgreSQL Unicode(x64)", "server": "db"})

    assert "Driver={PostgreSQL Unicode(x64)};" in connection_string


def test_closing_brace_in_non_credential_option_uses_ms_odbcstr_doubling() -> None:
    """Closing braces inside non-credential ODBC attributes escape as doubled braces."""
    connection_string, _ = build_connection_config({"driver": "d", "extra": {"APP": "my}app;v=1"}})

    assert "APP={my}}app;v=1};" in connection_string


@pytest.mark.parametrize(("user_key", "pwd_key"), [("uid", "pwd"), ("user", "password"), ("username", "PWD")])
def test_credentials_route_to_out_of_band_connect_kwargs(user_key: str, pwd_key: str) -> None:
    """Discrete user and password aliases normalize into out-of-band connect_kwargs."""
    connection_string, connect_kwargs = build_connection_config({
        "driver": "PostgreSQL Unicode",
        "server": "db.internal",
        user_key: "svc_user",
        pwd_key: "p;a}s=s",
    })

    assert "UID=" not in connection_string
    assert "PWD=" not in connection_string
    assert connect_kwargs["user"] == "svc_user"
    assert connect_kwargs["password"] == "p;a}s=s"


def test_discrete_credentials_strip_inline_uid_pwd_from_connection_string() -> None:
    """Discrete credential overrides remove inline UID/PWD from connection_string."""
    connection_string, connect_kwargs = build_connection_config({
        "connection_string": "Driver={PostgreSQL Unicode};Server=db;UID=inline_u;PWD=inline_p;",
        "uid": "override_u",
        "pwd": "override_p",
    })

    assert "UID=" not in connection_string
    assert "PWD=" not in connection_string
    assert connect_kwargs["user"] == "override_u"
    assert connect_kwargs["password"] == "override_p"


@pytest.mark.parametrize(
    "bad_params",
    [
        {"driver": "d", "pwd": "bad\x00pwd"},
        {"driver": "d", "uid": "bad\nuid"},
        {"driver": "d", "extra": {"Bad;Key": "1"}},
        {"connection_string": "DSN=analytics;\r\nUID=x;"},
    ],
)
def test_invalid_odbc_keys_and_control_chars_are_rejected(bad_params: dict[str, Any]) -> None:
    """Invalid ODBC parameter keys and control characters raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_params)


def test_connection_string_alone_is_unchanged() -> None:
    """With no other fields the connection string is passed through as given."""
    connection_string, _ = build_connection_config({"connection_string": "DSN=analytics;"})

    assert connection_string == "DSN=analytics;"


def test_connect_kwargs_still_survive_a_connection_string() -> None:
    """Connect keyword arguments are separate from the connection string."""
    _, connect_kwargs = build_connection_config({"connection_string": "DSN=analytics;", "user": "svc"})

    assert connect_kwargs["user"] == "svc"


def test_payload_text_encoding_reaches_read_arrow_batches() -> None:
    """The encoding is a read parameter, so it must be threaded through the read call."""
    connection = _RecordingConnection()
    driver = ArrowOdbcDriver(
        connection=cast("Any", connection), driver_features={"payload_text_encoding": TextEncoding.UTF16}
    )

    driver._read_arrow_batches("SELECT 1", None, 100)  # pyright: ignore[reportPrivateUsage]

    assert connection.read_kwargs[0]["payload_text_encoding"] is TextEncoding.UTF16


def test_payload_text_encoding_is_omitted_when_unset() -> None:
    """Leaving the feature unset must not override the driver's own default."""
    connection = _RecordingConnection()
    driver = ArrowOdbcDriver(connection=cast("Any", connection))

    driver._read_arrow_batches("SELECT 1", None, 100)  # pyright: ignore[reportPrivateUsage]

    assert "payload_text_encoding" not in connection.read_kwargs[0]


def test_driver_pooling_is_enabled_once_per_process(monkeypatch: pytest.MonkeyPatch) -> None:
    """The upstream switch is process-global and must be called exactly once."""
    calls: list[str] = []
    monkeypatch.setattr(arrow_odbc_config, "_DRIVER_POOLING_ENABLED", False)
    monkeypatch.setattr(arrow_odbc_config, "enable_odbc_connection_pooling", lambda: calls.append("enabled"))

    arrow_odbc_config._apply_driver_pooling(True)  # pyright: ignore[reportPrivateUsage]
    arrow_odbc_config._apply_driver_pooling(True)  # pyright: ignore[reportPrivateUsage]

    assert calls == ["enabled"]


def test_a_later_config_that_declines_pooling_does_not_disturb_it(monkeypatch: pytest.MonkeyPatch) -> None:
    """Declining is the default, so it must not fail or undo another config's opt-in."""
    calls: list[str] = []
    monkeypatch.setattr(arrow_odbc_config, "_DRIVER_POOLING_ENABLED", False)
    monkeypatch.setattr(arrow_odbc_config, "enable_odbc_connection_pooling", lambda: calls.append("enabled"))

    arrow_odbc_config._apply_driver_pooling(True)  # pyright: ignore[reportPrivateUsage]
    arrow_odbc_config._apply_driver_pooling(False)  # pyright: ignore[reportPrivateUsage]

    assert calls == ["enabled"]


def test_driver_pooling_defaults_to_off(monkeypatch: pytest.MonkeyPatch) -> None:
    """Without the feature the upstream switch is never touched."""
    calls: list[str] = []
    monkeypatch.setattr(arrow_odbc_config, "_DRIVER_POOLING_ENABLED", False)
    monkeypatch.setattr(arrow_odbc_config, "enable_odbc_connection_pooling", lambda: calls.append("enabled"))

    arrow_odbc_config._apply_driver_pooling(False)  # pyright: ignore[reportPrivateUsage]

    assert calls == []


def test_enable_driver_pooling_is_a_declared_feature() -> None:
    assert (
        "enable_pooling"
        in ArrowOdbcConfig(
            connection_config={"dsn": "analytics"}, driver_features={"enable_pooling": False}
        ).driver_features
    )


@pytest.mark.parametrize(
    ("sqlstate", "expected"),
    [("23000", IntegrityError), ("22001", DataError), ("08001", DatabaseConnectionError), ("42S02", SQLParsingError)],
)
def test_sqlstate_classes_map_to_sqlspec_exceptions(sqlstate: str, expected: type[Exception]) -> None:
    """Non-SQL-Server ODBC drivers report SQLSTATE, not native error numbers."""
    mapped = create_mapped_exception(Exception(f"State: {sqlstate}, Message: driver reported a failure"))

    assert isinstance(mapped, expected)


@pytest.mark.parametrize(
    "message", ["Constraint failed: duplicate key value is (40001).", "Column 'TOTAL' has a size of 53000 bytes"]
)
def test_a_five_character_token_in_prose_is_not_read_as_a_sqlstate(message: str) -> None:
    """Only the driver's own State field carries a SQLSTATE, so prose must not be mined for one."""
    assert _extract_sqlstate(message) is None


def test_non_mssql_connection_config_keeps_separate_port_keyword() -> None:
    """Non-SQL-Server dialects emit separate Server and Port keywords instead of Server=host,port."""
    connection_string, _ = build_connection_config({
        "driver": "PostgreSQL Unicode",
        "server": "pg.internal",
        "port": 5432,
        "database": "app",
    })

    assert "Server=pg.internal;" in connection_string
    assert "Port=5432;" in connection_string
    assert "Server=pg.internal,5432" not in connection_string


def test_mssql_inferred_connection_config_uses_comma_port_syntax() -> None:
    """SQL Server drivers combine server and port with a comma when dialect is inferred."""
    connection_string, _ = build_connection_config({"driver": "FreeTDS", "server": "sql.internal", "port": 1433})

    assert "Server=sql.internal,1433" in connection_string
    assert "Port=" not in connection_string


@pytest.mark.parametrize(
    ("dbms_name", "expected_dialect"), [("FreeTDS", "mssql"), ("libtdsodbc.so", "mssql"), ("psqlodbcw.so", "postgres")]
)
def test_resolve_dialect_from_dbms_name_recognizes_common_odbc_drivers(dbms_name: str, expected_dialect: str) -> None:
    assert resolve_dialect_from_dbms_name(dbms_name) == expected_dialect


def test_config_reads_extra_options_and_preserves_driver_over_dsn() -> None:
    """ArrowOdbcConfig inspects extra for connection_string/autocommit and prioritizes driver over dsn."""
    config = ArrowOdbcConfig(
        connection_config={
            "extra": {"connection_string": "Driver={PostgreSQL Unicode};Server=localhost;", "autocommit": False}
        }
    )
    assert config.statement_config.dialect == "postgres"
    assert config.driver_features["connection_autocommit"] is False

    driver_and_dsn = ArrowOdbcConfig(connection_config={"driver": "ODBC Driver 18 for SQL Server", "dsn": "analytics"})
    assert driver_and_dsn.driver_features["dbms_name"] == "ODBC Driver 18 for SQL Server"
    assert driver_and_dsn.statement_config.dialect == "tsql"


@pytest.mark.parametrize(
    ("error_text", "expected_type"),
    [
        ("State: 23514, Native error: 0, Message: violates check constraint", CheckViolationError),
        ("State: 42501, Native error: 0, Message: permission denied for table items", PermissionDeniedError),
        ("State: HYT00, Native error: 0, Message: timeout expired", QueryTimeoutError),
        ("State: HYT01, Native error: 0, Message: connection timeout expired", DatabaseConnectionError),
        ("State: 42000, Native error: 229, Message: [SQL Server]SELECT permission was denied", PermissionDeniedError),
        (
            "State: 42000, Native error: 230, Message: [SQL Server]SELECT permission was denied on column",
            PermissionDeniedError,
        ),
        (
            "State: 23000, Native error: 547, Message: [SQL Server]The INSERT statement conflicted with the CHECK constraint",
            CheckViolationError,
        ),
        (
            "State: 23000, Native error: 547, Message: [SQL Server]The INSERT statement conflicted with the FOREIGN KEY constraint",
            ForeignKeyViolationError,
        ),
    ],
)
def test_create_mapped_exception_specific_sqlstates_and_native_codes(
    error_text: str, expected_type: type[Exception]
) -> None:
    mapped = create_mapped_exception(Exception(error_text))
    assert isinstance(mapped, expected_type)


def test_apply_driver_features_applies_json_serializers_to_explicit_statement_config() -> None:
    """Custom JSON serializers in driver_features apply even when statement_config is explicitly provided."""

    def custom_serializer(value: Any) -> str:
        return f"custom:{value}"

    def custom_deserializer(raw: str) -> dict[str, str]:
        return {"decoded": raw}

    explicit_statement_config = build_statement_config(dialect="postgres")

    updated_config, _ = apply_driver_features(
        explicit_statement_config, {"json_serializer": custom_serializer, "json_deserializer": custom_deserializer}
    )
    assert updated_config.parameter_config.json_serializer is custom_serializer
    assert updated_config.parameter_config.json_deserializer is custom_deserializer

    config = ArrowOdbcConfig(
        connection_config={"dsn": "pg"},
        statement_config=explicit_statement_config,
        driver_features={"json_serializer": custom_serializer, "json_deserializer": custom_deserializer},
    )
    assert config.statement_config.parameter_config.json_serializer is custom_serializer
    assert config.statement_config.parameter_config.json_deserializer is custom_deserializer


def test_create_connection_wraps_driver_pooling_failure_in_improper_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Failures inside _apply_driver_pooling during create_connection raise ImproperConfigurationError."""
    monkeypatch.setattr(arrow_odbc_config, "_DRIVER_POOLING_ENABLED", False)

    def broken_pooling() -> None:
        msg = "ODBC environment already initialized"
        raise RuntimeError(msg)

    monkeypatch.setattr(arrow_odbc_config, "enable_odbc_connection_pooling", broken_pooling)
    config = ArrowOdbcConfig(connection_config={"dsn": "analytics"}, driver_features={"enable_pooling": True})

    with pytest.raises(ImproperConfigurationError, match="Could not configure arrow-odbc connection"):
        config.create_connection()


def test_driver_features_chunk_size_default() -> None:
    """ArrowOdbcConfig defaults chunk_size to 65536 matching documentation."""
    config = ArrowOdbcConfig()
    assert config.driver_features["chunk_size"] == 65_536


def test_replica_derivation_recomputes_implicit_connection_properties() -> None:
    primary = ArrowOdbcConfig(
        connection_config={"driver": "ODBC Driver 18 for SQL Server", "server": "writer", "database": "app"}
    )
    replica = primary.derive_pool(driver="PostgreSQL Unicode", server="reader", database="reader_app")
    assert replica.statement_config.dialect == "postgres"
    assert "PostgreSQL Unicode" in replica.driver_features["connection_string"]
    assert "reader" in replica.driver_features["connection_string"]
    assert primary.statement_config.dialect == "tsql"


def test_replica_read_intent_shorthand_requires_sql_server_database() -> None:
    primary = ArrowOdbcConfig(
        connection_config={"driver": "ODBC Driver 18 for SQL Server", "server": "listener", "database": "app"},
        replicas=True,
    )
    reader = primary.replica_groups["default"].configs[0]
    assert "ApplicationIntent=ReadOnly" in reader.driver_features["connection_string"]
    with pytest.raises(ImproperConfigurationError):
        ArrowOdbcConfig(connection_config={"driver": "PostgreSQL Unicode", "server": "reader"}, replicas=True)


@pytest.mark.parametrize(
    "message",
    (
        "[25006] read-only transaction",
        "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server] read-only; Native error: 3906",
        "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server] read-only; Native error: 3908",
        "[Microsoft][ODBC Driver 18 for SQL Server][SQL Server] read-only; Native error: 978",
    ),
)
def test_replica_write_errors_map_to_read_only_transaction(message: str) -> None:
    from sqlspec.adapters.arrow_odbc.core import create_mapped_exception
    from sqlspec.exceptions import ReadOnlyTransactionError

    error = Exception(message)
    mapped = create_mapped_exception(error)
    assert isinstance(mapped, ReadOnlyTransactionError)
    assert mapped.__cause__ is error


def test_replica_odbc_connection_string_shorthand_replaces_inherited_endpoint() -> None:
    primary = ArrowOdbcConfig(
        connection_config={"driver": "ODBC Driver 18 for SQL Server", "server": "writer", "database": "app"},
        replicas=["Driver={PostgreSQL Unicode};Server=reader;Database=reader_app;"],
    )
    reader = primary.replica_groups["default"].configs[0]
    assert reader.statement_config.dialect == "postgres"
    assert "Server=reader" in reader.driver_features["connection_string"]
    assert "ODBC Driver 18" not in reader.driver_features["connection_string"]


def test_replica_derivation_preserves_explicit_statement_and_hook() -> None:
    from sqlspec.core import StatementConfig

    def hook(connection: Any) -> None:
        return None

    explicit = StatementConfig(dialect="oracle")
    primary = ArrowOdbcConfig(
        connection_config={"driver": "PostgreSQL Unicode", "server": "writer"},
        statement_config=explicit,
        driver_features={"on_connection_create": hook, "chunk_size": 123},
    )
    reader = primary.derive_pool(server="reader")
    assert reader.statement_config.dialect == "oracle"
    assert reader.driver_features["chunk_size"] == 123
    assert reader._user_connection_hook is hook


@pytest.mark.parametrize("entry", ["provide_connection", "provide_session"])
@pytest.mark.parametrize("autocommit", [False, True], ids=["autocommit-off", "autocommit-on"])
def test_arrow_odbc_caller_connection_instance_rolled_back_and_preserved(entry: str, autocommit: bool) -> None:
    """Caller-supplied connection_instance is rolled back when autocommit=False, never closed, and detached per session."""

    class _CallerConnection:
        def __init__(self) -> None:
            self.rollbacks = 0
            self.closed = False

        def rollback(self) -> None:
            self.rollbacks += 1

        def close(self) -> None:
            self.closed = True

    stub = _CallerConnection()
    config = ArrowOdbcConfig(
        connection_config={"dsn": "analytics", "autocommit": autocommit}, connection_instance=cast("Any", stub)
    )
    with getattr(config, entry)() as first:
        if entry == "provide_session":
            assert first.connection is stub
    if entry == "provide_session":
        assert first.connection is _CLOSED_CONNECTION

    with getattr(config, entry)() as second:
        if entry == "provide_session":
            assert second.connection is stub
    if entry == "provide_session":
        assert second.connection is _CLOSED_CONNECTION

    assert stub.closed is False
    assert stub.rollbacks == (0 if autocommit else 2)


def test_arrow_odbc_owned_connection_closed_and_session_rolls_back_active_transaction(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Owned connections close on exit and ArrowOdbcSessionContext rolls back active transactions and detaches."""

    class _OwnedConnection:
        def __init__(self) -> None:
            self.executed: list[str] = []
            self.rollbacks = 0
            self.closed = False

        def execute(self, query: str, parameters: Any = None, **_kwargs: Any) -> None:
            _ = parameters
            self.executed.append(query)

        def rollback(self) -> None:
            self.rollbacks += 1

        def close(self) -> None:
            self.closed = True

    owned = _OwnedConnection()
    monkeypatch.setattr(arrow_odbc_config, "arrow_odbc_connect", lambda *_a, **_kw: owned)
    config = ArrowOdbcConfig(connection_config={"dsn": "analytics", "autocommit": True})

    with config.provide_session() as session:
        session.begin()

    assert owned.executed == ["BEGIN", "ROLLBACK"]
    assert owned.closed is True
    assert session.connection is _CLOSED_CONNECTION


def test_arrow_odbc_session_failed_rollback_preserves_mapped_error_on_connection_instance() -> None:
    """Failed driver rollback on a caller connection_instance propagates the mapped error and detaches the driver."""

    class _FakeArrowOdbcError(ArrowOdbcError):
        def __init__(self, message: str) -> None:
            Exception.__init__(self, message)

    class _FailingCallerConnection:
        def __init__(self) -> None:
            self.rollbacks = 0

        def rollback(self) -> None:
            self.rollbacks += 1
            raise _FakeArrowOdbcError("State: 08003, Native error: 0, Message: connection lost")

    caller = _FailingCallerConnection()
    config = ArrowOdbcConfig(
        connection_config={"dsn": "analytics", "autocommit": False}, connection_instance=cast("Any", caller)
    )
    with pytest.raises(DatabaseConnectionError), config.provide_session() as session:
        session.begin()

    assert caller.rollbacks == 1
    assert session.connection is _CLOSED_CONNECTION


@pytest.mark.parametrize("method", ["provide_connection", "provide_session"])
def test_arrow_odbc_config_provide_maps_native_connect_error(monkeypatch: pytest.MonkeyPatch, method: str) -> None:
    """create_connection, provide_connection, and provide_session map native arrow-odbc connect failures."""

    class _FakeArrowOdbcError(ArrowOdbcError):
        def __init__(self, message: str) -> None:
            Exception.__init__(self, message)

    native = _FakeArrowOdbcError("State: 08001, Native error: 0, Message: Unable to connect")

    def failing_connect(*_args: Any, **_kwargs: Any) -> Any:
        raise native

    monkeypatch.setattr(arrow_odbc_config, "arrow_odbc_connect", failing_connect)
    config = ArrowOdbcConfig(connection_config={"dsn": "analytics"})

    with pytest.raises(DatabaseConnectionError) as cfg_exc:
        config.create_connection()
    assert cfg_exc.value.__cause__ is native

    with pytest.raises(DatabaseConnectionError) as mapped_exc:
        with getattr(config, method)():
            pass
    assert mapped_exc.value.__cause__ is native


def test_create_connection_maps_native_hook_error_after_close(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_connection closes the raw ODBC connection and maps native ArrowOdbcError from hooks."""

    class _FakeArrowOdbcError(ArrowOdbcError):
        def __init__(self, message: str) -> None:
            Exception.__init__(self, message)

    close_calls = 0

    class _CreatedConnection:
        def close(self) -> None:
            nonlocal close_calls
            close_calls += 1

    native = _FakeArrowOdbcError("State: 08001, Native error: 0, Message: Hook lost connection")

    def failing_hook(_conn: Any) -> None:
        raise native

    monkeypatch.setattr(arrow_odbc_config, "arrow_odbc_connect", lambda *_a, **_kw: _CreatedConnection())
    config = ArrowOdbcConfig(
        connection_config={"dsn": "analytics"}, driver_features={"on_connection_create": failing_hook}
    )

    with pytest.raises(DatabaseConnectionError) as exc_info:
        config.create_connection()

    assert exc_info.value.__cause__ is native
    assert close_calls == 1


@pytest.mark.parametrize(
    ("hook_error", "expected_match"),
    [
        (RuntimeError("hook failed"), "hook failed"),
        (ImproperConfigurationError("invalid session setup"), "invalid session setup"),
    ],
    ids=["runtime-error", "improper-config"],
)
def test_create_connection_closes_connection_when_hook_raises(
    monkeypatch: pytest.MonkeyPatch, hook_error: Exception, expected_match: str
) -> None:
    """create_connection closes the raw ODBC connection if on_connection_create raises."""
    close_calls = 0

    class _CreatedConnection:
        def close(self) -> None:
            nonlocal close_calls
            close_calls += 1

    def failing_hook(_conn: Any) -> None:
        raise hook_error

    monkeypatch.setattr(arrow_odbc_config, "arrow_odbc_connect", lambda *_a, **_kw: _CreatedConnection())
    config = ArrowOdbcConfig(
        connection_config={"dsn": "analytics"}, driver_features={"on_connection_create": failing_hook}
    )

    with pytest.raises(ImproperConfigurationError, match=expected_match):
        config.create_connection()

    assert close_calls == 1


@pytest.mark.parametrize(
    ("params", "dialect", "expected"),
    [
        (
            {"driver": "ODBC Driver 18 for SQL Server", "server": "a", "host": "b", "database": "d", "port": 1433},
            "mssql",
            "Driver=ODBC Driver 18 for SQL Server;Server=a,1433;Database=d;",
        ),
        (
            {
                "connection_string": "Driver={ODBC Driver 18 for SQL Server};",
                "server": "a",
                "host": "b",
                "database": "d",
                "port": 1433,
            },
            "mssql",
            "Driver={ODBC Driver 18 for SQL Server};Server=a,1433;Database=d;",
        ),
        (
            {"driver": "PostgreSQL Unicode", "server": "a", "host": "b", "database": "d", "port": 5432},
            "postgres",
            "Driver=PostgreSQL Unicode;Server=a;Port=5432;Database=d;",
        ),
        (
            {"driver": "ODBC Driver 18 for SQL Server", "host": "b", "database": "d", "port": 1433},
            "mssql",
            "Driver=ODBC Driver 18 for SQL Server;Server=b,1433;Database=d;",
        ),
        (
            {"connection_string": "Driver={ODBC Driver 18 for SQL Server};Server=old;", "host": "b", "port": 1433},
            "mssql",
            "Driver={ODBC Driver 18 for SQL Server};Server=b,1433;",
        ),
    ],
)
def test_server_takes_precedence_over_host_alias(params: dict[str, Any], dialect: str, expected: str) -> None:
    """Explicit server wins over the host alias without duplicating or overwriting Server."""
    connection_string, _ = build_connection_config(params, dialect=dialect)

    assert connection_string == expected


def test_arrow_odbc_session_reuses_config_statement_config_and_holder(monkeypatch: pytest.MonkeyPatch) -> None:
    """Repeated ArrowOdbcConfig.provide_session calls reuse statement_config and StatementCacheHolder."""
    monkeypatch.setattr(arrow_odbc_config, "arrow_odbc_connect", lambda *_a, **_kw: _RecordingConnection())
    config = ArrowOdbcConfig(connection_config={"driver": "ODBC Driver 18 for SQL Server", "server": "localhost"})
    expected_holder = config.driver_features["_statement_cache_holder"]

    with config.provide_session() as driver_a:
        assert driver_a.statement_config is config.statement_config
        assert driver_a._cache_holder is expected_holder

    with config.provide_session() as driver_b:
        assert driver_b.statement_config is config.statement_config
        assert driver_b._cache_holder is expected_holder


def test_arrow_odbc_derive_pool_preserves_storage_capabilities_and_holder() -> None:
    """ArrowOdbcConfig.derive_pool preserves storage_capabilities and attaches a matching holder."""
    config = ArrowOdbcConfig(connection_config={"dsn": "analytics"})
    derived = config.derive_pool()
    holder = derived.driver_features.get("_statement_cache_holder")

    assert "storage_capabilities" in derived.driver_features
    assert isinstance(holder, cache_module.StatementCacheHolder)
    assert holder.statement_config is derived.statement_config


@pytest.mark.parametrize(
    ("params", "dialect", "expected_conn_str", "expected_kwargs"),
    [
        (
            {
                "server": "primary",
                "uid": "top_user",
                "login_timeout": 5,
                "extra": {"Server": "fallback", "user": "fallback_user", "login_timeout_sec": 20, "App": "demo"},
            },
            "mssql",
            "Server=primary;APP=demo;",
            {"user": "top_user", "login_timeout_sec": 5},
        ),
        (
            {
                "hostname": "db2-primary",
                "database": "SAMPLE",
                "uid": "top_db2",
                "extra": {"server": "db2-fallback", "user": "fallback_db2", "CurrentSchema": "ANALYTICS"},
            },
            "db2",
            "Hostname=db2-primary;Protocol=TCPIP;Database=SAMPLE;CurrentSchema=ANALYTICS;",
            {"user": "top_db2"},
        ),
    ],
)
def test_arrow_odbc_extra_canonical_precedence(
    params: dict[str, Any], dialect: str, expected_conn_str: str, expected_kwargs: dict[str, Any]
) -> None:
    """Explicit top-level keys beat extra aliases across both SQL Server and Db2 dialects."""
    conn_str, kwargs = build_connection_config(
        MappingProxyType({**params, "extra": MappingProxyType(params["extra"])}), dialect=dialect
    )
    assert conn_str == expected_conn_str
    assert kwargs == expected_kwargs

    with pytest.raises(ImproperConfigurationError, match="must be a mapping"):
        build_connection_config({"server": "primary", "extra": "invalid"}, dialect=dialect)


def test_arrow_odbc_entra_id_routes_to_connect_kwargs_and_skips_none() -> None:
    """entra_id is forwarded to arrow_odbc.connect instead of being serialized into the ODBC string."""
    conn_str, kwargs = build_connection_config({
        "driver": "ODBC Driver 18 for SQL Server",
        "server": "sql.internal",
        "entra_id": "eyJ.token.val",
        "autocommit": None,
        "login_timeout_sec": None,
        "login_timeout": 11,
    })
    assert "entra_id" not in conn_str
    assert kwargs == {"entra_id": "eyJ.token.val", "login_timeout_sec": 11}


def test_arrow_odbc_braced_server_port_merge_and_custom_braced_value() -> None:
    """Braced Server values are unbraced before appending port, and braced extras are not double-wrapped."""
    conn_str, _ = build_connection_config(
        {"connection_string": "Server={my;host};", "port": 1433, "extra": {"Custom": "{a;b}"}}, dialect="mssql"
    )
    assert "Server={my;host,1433};" in conn_str
    assert "Custom={a;b};" in conn_str
    assert "{{" not in conn_str


def test_arrow_odbc_connection_params_declare_port_and_application_intent() -> None:
    """ArrowOdbcConnectionParams declares port and application_intent fields."""
    from sqlspec.adapters.arrow_odbc.config import ArrowOdbcConnectionParams

    assert "port" in ArrowOdbcConnectionParams.__annotations__
    assert "application_intent" in ArrowOdbcConnectionParams.__annotations__


@pytest.mark.parametrize(
    ("raw_config", "expected_conn_str"),
    [
        (
            {"driver": "ODBC Driver 18 for SQL Server", "host": "top.local", "extra": {"Server": "fb.local"}},
            "Driver=ODBC Driver 18 for SQL Server;Server=top.local;",
        ),
        (
            {"driver": "ODBC Driver 18 for SQL Server", "encrypt": "strict", "extra": {"Encrypt": "no"}},
            "Driver=ODBC Driver 18 for SQL Server;Encrypt=strict;",
        ),
        (
            {"driver": "ODBC Driver 18 for SQL Server", "encrypt": "strict", "Encrypt": "no"},
            "Driver=ODBC Driver 18 for SQL Server;Encrypt=strict;",
        ),
        (
            {"driver": "ODBC Driver 18 for SQL Server", "server": "top.local", "extra": {"Driver": "PostgreSQL"}},
            "Driver=ODBC Driver 18 for SQL Server;Server=top.local;",
        ),
    ],
)
def test_arrow_odbc_config_extra_precedence_and_dedup(raw_config: dict[str, Any], expected_conn_str: str) -> None:
    """ArrowOdbcConfig keeps top-level aliases over extra case variants and never duplicates ODBC keys."""
    original = dict(raw_config)
    original_extra = dict(raw_config["extra"]) if isinstance(raw_config.get("extra"), dict) else None
    config = ArrowOdbcConfig(connection_config=raw_config)
    conn_str, _ = build_connection_config(config.connection_config)
    assert conn_str == expected_conn_str
    assert conn_str.lower().count("encrypt=") <= 1
    assert raw_config == original
    if original_extra is not None:
        assert raw_config["extra"] == original_extra


def test_arrow_odbc_derive_pool_routes_connection_string_and_feature_keys_correctly() -> None:
    """derive_pool keeps connection_string in connection_config and routes unset feature keys to driver_features."""
    primary = ArrowOdbcConfig(
        connection_config={
            "driver": "ODBC Driver 18 for SQL Server",
            "server": "writer",
            "database": "app",
            "encrypt": "strict",
            "trust_server_certificate": True,
            "trusted_connection": False,
            "application_intent": "ReadWrite",
            "extra": {"WSID": "box1"},
        }
    )
    replaced = primary.derive_pool(connection_string="Driver={PostgreSQL Unicode};Server=reader;")
    assert replaced.connection_config == {"connection_string": "Driver={PostgreSQL Unicode};Server=reader;"}
    assert replaced.driver_features["connection_string"] == "Driver={PostgreSQL Unicode};Server=reader;"
    assert replaced.statement_config.dialect == "postgres"

    featured = primary.derive_pool(payload_text_encoding=TextEncoding.UTF16, enable_pooling=True)
    assert featured.driver_features["payload_text_encoding"] is TextEncoding.UTF16
    assert featured.driver_features["enable_pooling"] is True
    assert "payload_text_encoding" not in featured.connection_config
    assert "enable_pooling" not in featured.connection_config
    assert "payload_text_encoding" not in featured.driver_features["connection_string"]
    assert "enable_pooling" not in featured.driver_features["connection_string"]


@pytest.mark.parametrize(
    ("parent_cfg", "overrides", "dropped_key"),
    [
        ({"driver": "PostgreSQL Unicode", "login_timeout_sec": 10}, {"login_timeout": 25}, "login_timeout_sec"),
        ({"driver": "PostgreSQL Unicode", "user": "old_u"}, {"uid": "new_u"}, "user"),
        ({"driver": "PostgreSQL Unicode", "password": "old_p"}, {"pwd": "new_p"}, "password"),
        ({"driver": "PostgreSQL Unicode", "server": "old_s"}, {"host": "new_s"}, "server"),
        ({"driver": "PostgreSQL Unicode", "database": "old_d"}, {"db": "new_d"}, "database"),
    ],
)
def test_arrow_odbc_derive_pool_clears_peer_aliases(
    parent_cfg: dict[str, Any], overrides: dict[str, Any], dropped_key: str
) -> None:
    """derive_pool clears inherited peer aliases across ODBC connection and connect kwarg groups."""
    derived = ArrowOdbcConfig(connection_config=parent_cfg).derive_pool(**overrides)
    assert dropped_key not in derived.connection_config


def test_arrow_odbc_db2_dbms_name_and_entra_id_rejection() -> None:
    """__init__ forwards dbms_name dialect hint to build_connection_config and rejects entra_id on Db2."""
    config = ArrowOdbcConfig(
        connection_config={"host": "db2.internal", "database": "SAMPLE"}, driver_features={"dbms_name": "Db2"}
    )
    assert config.driver_features["connection_string"] == "Hostname=db2.internal;Protocol=TCPIP;Database=SAMPLE;"
    with pytest.raises(ImproperConfigurationError, match="entra_id"):
        ArrowOdbcConfig(
            connection_config={"host": "db2.internal", "database": "SAMPLE", "entra_id": "tok"},
            driver_features={"dbms_name": "Db2"},
        )
    with pytest.raises(ImproperConfigurationError, match="entra_id"):
        build_connection_config({"host": "db2.internal", "database": "SAMPLE", "entra_id": "tok"}, dialect="db2")


def test_arrow_odbc_derive_pool_connection_string_ignores_extra_endpoint_keys() -> None:
    """derive_pool keeps an explicit connection_string ahead of stale endpoint keys in extra."""
    parent = ArrowOdbcConfig(connection_config={"server": "writer", "database": "rw"})
    derived = parent.derive_pool(
        connection_string="Server=reader;Database=ro", extra={"server": "stale", "database": "stale_db"}
    )
    conn_str, _ = build_connection_config(derived.connection_config)
    assert conn_str == "Server=reader;Database=ro"

    aliased = parent.derive_pool(server="reader", extra={"host": "stale_host"})
    aliased_str, _ = build_connection_config(aliased.connection_config)
    assert "Server=reader;" in aliased_str
    assert "stale_host" not in aliased_str

    from_extra = parent.derive_pool(extra={"host": "new_host"})
    extra_str, _ = build_connection_config(from_extra.connection_config)
    assert "Server=new_host;" in extra_str
