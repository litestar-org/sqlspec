"""Unit tests for mssql_python adapter core helpers."""

from types import MappingProxyType
from typing import Any

import pytest
from mssql_python import Error as MssqlPythonError

import sqlspec.adapters.mssql_python.core as mssql_core
from sqlspec.adapters.mssql_python._typing import MSSQL_PYTHON_MODULE
from sqlspec.adapters.mssql_python.core import (
    build_connection_config,
    build_insert_statement,
    create_mapped_exception,
    extract_error_number,
    format_identifier,
    validate_bulk_identifier,
)
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    ForeignKeyViolationError,
    ImproperConfigurationError,
    NotNullViolationError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    UniqueViolationError,
)
from sqlspec.utils.config_tools import parse_odbc_connection_string


def test_build_connection_config_uses_supplied_connection_string() -> None:
    """A pre-built ODBC connection string should pass through unchanged."""
    connection_string, kwargs = build_connection_config({
        "connection_string": "Server=localhost;Database=tempdb;",
        "timeout": 15,
        "native_uuid": True,
    })

    assert connection_string == "Server=localhost;Database=tempdb;"
    assert kwargs == {"timeout": 15, "native_uuid": True}


def test_build_connection_config_from_parts_formats_odbc_options() -> None:
    """Connection parts should be formatted into a semicolon-delimited ODBC string."""
    connection_string, kwargs = build_connection_config({
        "server": "localhost",
        "port": 1433,
        "database": "app",
        "uid": "sa",
        "pwd": "secret",
        "encrypt": False,
        "trust_server_certificate": True,
        "autocommit": True,
    })

    assert connection_string == (
        "Server=localhost,1433;Database=app;UID=sa;PWD=secret;Encrypt=no;TrustServerCertificate=yes;"
    )
    assert kwargs == {"autocommit": True}


def test_build_connection_config_no_duplicate_uid() -> None:
    """Passing both 'uid' and 'user' produces exactly one UID= option."""
    connection_string, _ = build_connection_config({"server": "srv", "uid": "user1", "user": "user2"})

    assert connection_string.count("UID=") == 1
    assert "UID=user1" in connection_string
    assert "user=user2" not in connection_string


def test_build_connection_config_no_duplicate_pwd() -> None:
    """Passing both 'pwd' and 'password' produces exactly one PWD= option."""
    connection_string, _ = build_connection_config({"server": "srv", "pwd": "secret1", "password": "secret2"})

    assert connection_string.count("PWD=") == 1
    assert "PWD=secret1" in connection_string
    assert "password=secret2" not in connection_string


def test_create_mapped_exception_extracts_sql_server_error_number() -> None:
    """SQL Server native error numbers should map to specific SQLSpec exceptions."""
    exc = MSSQL_PYTHON_MODULE.IntegrityError(
        "23000",
        "[23000] [Microsoft][ODBC Driver 18 for SQL Server][SQL Server]Violation of UNIQUE KEY constraint. (2627)",
    )

    mapped = create_mapped_exception(exc)

    assert isinstance(mapped, UniqueViolationError)
    assert "2627" in str(mapped)


def test_create_mapped_exception_falls_back_for_connection_errors() -> None:
    """Known connection error numbers should map to DatabaseConnectionError."""
    exc = MSSQL_PYTHON_MODULE.OperationalError(
        "08001",
        "[08001] [Microsoft][ODBC Driver 18 for SQL Server]Named Pipes Provider: "
        "Could not open a connection to SQL Server (53)",
    )

    mapped = create_mapped_exception(exc)

    assert isinstance(mapped, DatabaseConnectionError)


@pytest.mark.parametrize(
    ("message", "expected_type", "expected_detail"),
    [
        (
            'The INSERT statement conflicted with the FOREIGN KEY constraint "FK_Orders_Customers". (547)',
            ForeignKeyViolationError,
            "foreign key constraint violation",
        ),
        (
            'The UPDATE statement conflicted with the CHECK constraint "CK_Employee_Salary". (547)',
            CheckViolationError,
            "check constraint violation",
        ),
        (
            'The UPDATE statement conflicted with the check constraint "CK_Employee_Salary". (547)',
            CheckViolationError,
            "check constraint violation",
        ),
        (
            'The DELETE statement conflicted with constraint "Unknown_Constraint". (547)',
            ForeignKeyViolationError,
            "foreign key constraint violation",
        ),
    ],
)
def test_create_mapped_exception_disambiguates_547_check_vs_foreign_key(
    message: str, expected_type: type[Exception], expected_detail: str
) -> None:
    """SQL Server 547 distinguishes CHECK from foreign-key constraint violations."""
    mapped = create_mapped_exception(Exception(message))

    assert isinstance(mapped, expected_type)
    assert expected_detail in str(mapped)


@pytest.mark.parametrize(
    ("message", "expected_type"),
    [
        ("Violation of UNIQUE KEY constraint. Cannot insert duplicate key", UniqueViolationError),
        (
            "Cannot insert the value NULL into column 'required_field'; column does not allow nulls",
            NotNullViolationError,
        ),
        ("The INSERT statement conflicted with the CHECK constraint", CheckViolationError),
        ("The INSERT statement conflicted with the FOREIGN KEY constraint", ForeignKeyViolationError),
    ],
)
def test_create_mapped_exception_classifies_constraint_messages_without_error_numbers(
    message: str, expected_type: type[Exception]
) -> None:
    """Constraint messages remain classifiable when the driver omits SQL Server error numbers."""
    mapped = create_mapped_exception(MSSQL_PYTHON_MODULE.IntegrityError("23000", message))

    assert isinstance(mapped, expected_type)


def test_build_connection_config_requires_server_when_missing_connection_string() -> None:
    """Part-based configuration should fail fast without a server."""
    with pytest.raises(ValueError, match="server"):
        build_connection_config({"database": "app"})


def test_build_connection_config_merges_discrete_database_into_connection_string() -> None:
    """Discrete database field must be appended when not present in connection_string."""
    connection_string, _ = build_connection_config({
        "connection_string": "Server=host;UID=u;PWD=p;",
        "database": "sales",
    })

    assert "Database=sales" in connection_string
    assert "Server=host" in connection_string
    assert "UID=u" in connection_string
    assert "PWD=p" in connection_string


def test_build_connection_config_discrete_field_overrides_existing_in_connection_string() -> None:
    """Discrete fields must override existing keys in connection_string without duplicates."""
    connection_string, _ = build_connection_config({
        "connection_string": "Server=host;Database=master;UID=u;PWD=p;",
        "database": "sales",
    })

    assert "Database=sales" in connection_string
    assert "Database=master" not in connection_string
    assert connection_string.lower().count("database=") == 1


def test_build_connection_config_merges_port_with_connection_string_server() -> None:
    """Discrete port must be attached to the server defined in connection_string."""
    connection_string, _ = build_connection_config({"connection_string": "Server=host;UID=u;PWD=p;", "port": 1433})

    assert "Server=host,1433" in connection_string


def test_build_connection_config_merges_extra_options_into_connection_string() -> None:
    """Discrete extra dictionary options must be merged into connection_string."""
    connection_string, _ = build_connection_config({
        "connection_string": "Server=host;UID=u;PWD=p;",
        "extra": {"ApplicationIntent": "ReadOnly"},
    })

    assert "ApplicationIntent=ReadOnly" in connection_string


def test_build_connection_config_merges_boolean_options() -> None:
    """Discrete boolean flags must override connection_string options with ODBC yes/no."""
    connection_string, _ = build_connection_config({"connection_string": "Server=host;Encrypt=yes;", "encrypt": False})

    assert "Encrypt=no" in connection_string
    assert "Encrypt=yes" not in connection_string
    assert connection_string.lower().count("encrypt=") == 1


def test_build_connection_config_discrete_server_overrides_connection_string() -> None:
    """Discrete server must override server from connection_string."""
    connection_string, _ = build_connection_config({
        "connection_string": "Server=oldhost;UID=u;PWD=p;",
        "server": "newhost",
        "port": 14333,
    })

    assert "Server=newhost,14333" in connection_string
    assert "oldhost" not in connection_string


def test_build_connection_config_braced_values_and_trailing_options() -> None:
    """Braced values with escaped closing braces and unquoted trailing options must be preserved."""
    connection_string, _ = build_connection_config({
        "connection_string": "Driver={ODBC Driver 18 for SQL Server};PWD={p}}wd};Server=myhost",
        "database": "sales",
    })

    assert "Driver={ODBC Driver 18 for SQL Server}" in connection_string
    assert "PWD={p}}wd}" in connection_string
    assert "Server=myhost" in connection_string
    assert "Database=sales" in connection_string


def test_build_connection_config_extra_dict_and_arbitrary_options() -> None:
    """Extra dict None values must be ignored, and arbitrary unmapped config keys must be merged."""
    connection_string, _ = build_connection_config({
        "connection_string": "Server=myhost;",
        "extra": {"ApplicationIntent": "ReadOnly", "IgnoredOption": None},
        "CustomParam": "custom_val",
        "IgnoredParam": None,
    })

    assert "ApplicationIntent=ReadOnly" in connection_string
    assert "CustomParam=custom_val" in connection_string
    assert "IgnoredOption" not in connection_string
    assert "IgnoredParam" not in connection_string


def test_parse_odbc_connection_string_edge_cases() -> None:
    """Parser handles leading/duplicate semicolons and empty values, and rejects malformed segments."""
    parsed = parse_odbc_connection_string("; ;Server=host; ;Key= ;Driver={ODBC Driver} ;EmptyKey=  ")
    parsed_dict = dict(parsed)

    assert parsed_dict["Server"] == "host"
    assert parsed_dict["Key"] == ""
    assert parsed_dict["Driver"] == "{ODBC Driver}"
    assert parsed_dict["EmptyKey"] == ""
    assert parse_odbc_connection_string("Server=host;  ") == [("Server", "host")]

    with pytest.raises(ImproperConfigurationError, match="unclosed"):
        parse_odbc_connection_string("Incomplete={no_close")
    with pytest.raises(ImproperConfigurationError, match="missing '='"):
        parse_odbc_connection_string("DanglingToken")


def test_build_connection_config_extra_precedence_and_mapping() -> None:
    """Explicit top-level keys beat extra case-insensitively, and connect kwargs in extra are routed."""
    connection_string, connect_kwargs = build_connection_config(
        MappingProxyType({
            "server": "primary.internal",
            "extra": MappingProxyType({
                "Server": "fallback.internal",
                "host": "alias-fallback.internal",
                "autocommit": True,
                "PacketSize": 4096,
            }),
        })
    )

    assert connection_string.count("Server=") == 1
    assert "Server=primary.internal;" in connection_string
    assert "PacketSize=4096;" in connection_string
    assert connect_kwargs == {"autocommit": True}

    with pytest.raises(ImproperConfigurationError, match="must be a mapping"):
        build_connection_config({"server": "primary.internal", "extra": "not-a-mapping"})


def test_extract_error_number_from_attribute() -> None:
    """extract_error_number retrieves native integer attribute 'number' and skips 0."""

    class CustomError(Exception):
        number = 2627

    class ZeroError(Exception):
        number = 0

    assert extract_error_number(CustomError("duplicate key")) == 2627
    assert extract_error_number(ZeroError("Msg 2627, Level 14, State 1")) == 2627
    assert extract_error_number(ZeroError("Plain error")) is None


def test_extract_error_number_from_args_tuple() -> None:
    """extract_error_number extracts integer from exception args and skips 0."""
    assert extract_error_number(Exception(1205, "Deadlock found")) == 1205
    assert extract_error_number(Exception(0, "Msg 1205, Level 13, State 1")) == 1205


def test_extract_error_number_from_string_regex() -> None:
    """extract_error_number parses error numbers formatted as (1205) or error 1205."""
    assert extract_error_number(Exception("Transaction was deadlocked on lock resources (1205)")) == 1205
    assert extract_error_number(Exception("Msg 4712, Level 16, State 1")) == 4712
    assert extract_error_number(Exception("No numbers here")) is None


def test_extract_error_number_from_nested_tuple() -> None:
    """extract_error_number extracts integer from nested tuple args."""
    assert extract_error_number(Exception((2627, b"Violation of UNIQUE KEY constraint"))) == 2627
    assert extract_error_number(Exception((0, "Msg 1222, Level 16, State 51"))) == 1222


@pytest.mark.parametrize(
    ("code", "expected_type"),
    [
        (102, SQLParsingError),
        (105, SQLParsingError),
        (156, SQLParsingError),
        (207, SQLParsingError),
        (208, SQLParsingError),
        (241, DataError),
        (242, DataError),
        (245, DataError),
        (2628, DataError),
        (8115, DataError),
        (8152, DataError),
        (1222, QueryTimeoutError),
        (3960, SerializationConflictError),
        (229, PermissionDeniedError),
        (230, PermissionDeniedError),
        (262, PermissionDeniedError),
    ],
)
def test_create_mapped_exception_maps_expanded_sql_server_error_codes(
    code: int, expected_type: type[Exception]
) -> None:
    """Expanded SQL Server error codes map to their specific SQLSpec exception types."""
    mapped = create_mapped_exception(Exception(code, f"SQL Server failure ({code})"))
    assert isinstance(mapped, expected_type)


def test_build_connection_config_forwards_unmapped_kwargs_without_connection_string() -> None:
    """Unmapped non-ODBC kwargs should be forwarded to connect_kwargs when building from discrete parts."""
    connection_string, connect_kwargs = build_connection_config({
        "server": "localhost",
        "database": "app",
        "attrs_before": {1256: b"token"},
    })

    assert connection_string == "Server=localhost;Database=app;"
    assert connect_kwargs == {"attrs_before": {1256: b"token"}}


def test_format_identifier_and_build_insert_statement() -> None:
    """Verify format_identifier bracket quotes and build_insert_statement builds qmark placeholders."""
    assert format_identifier("dbo.users") == "[dbo].[users]"
    assert (
        build_insert_statement("dbo.users", ["id", "name"]) == "INSERT INTO [dbo].[users] ([id], [name]) VALUES (?, ?)"
    )


def test_create_mapped_exception_maps_odbc_sqlstate() -> None:
    """ODBC SQLSTATEs map to appropriate SQLSpec exception types."""
    err = MssqlPythonError("Communication link failure", "08S01")
    mapped = create_mapped_exception(err)
    assert isinstance(mapped, DatabaseConnectionError)

    err_timeout = MssqlPythonError("Query timeout expired", "HYT00")
    mapped_timeout = create_mapped_exception(err_timeout)
    assert isinstance(mapped_timeout, QueryTimeoutError)


@pytest.mark.parametrize("code", [3906, 3908, 978, 976])
def test_ag_error_mapping_retains_native_cause(code: int) -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError, ReplicaUnavailableError

    native = Exception(code, "Availability group replica rejected request")
    mapped = create_mapped_exception(native)
    assert isinstance(mapped, ReplicaUnavailableError if code == 976 else ReadOnlyTransactionError)
    assert mapped.__cause__ is native


def test_ag_read_only_sqlstate_maps_without_numeric_code() -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError

    native = Exception("request rejected", "25006")
    mapped = create_mapped_exception(native)
    assert isinstance(mapped, ReadOnlyTransactionError)
    assert mapped.__cause__ is native


@pytest.mark.parametrize(
    ("raw_pwd", "expected_pwd_token"),
    [
        ("p;w=d", "PWD={p;w=d};"),
        ("p}a;ss}word", "PWD={p}}a;ss}}word};"),
        ("  padded  ", "PWD={  padded  };"),
        ("plain_secret", "PWD=plain_secret;"),
    ],
)
def test_build_connection_config_escapes_ms_odbcstr_values_and_roundtrips(
    raw_pwd: str, expected_pwd_token: str
) -> None:
    """Delimiter-bearing ODBC parameter values use MS-ODBCSTR brace escaping."""
    connection_string, _ = build_connection_config({
        "server": "localhost",
        "uid": "sa",
        "pwd": raw_pwd,
        "extra": {"packet size": 8192},
    })
    assert expected_pwd_token in connection_string
    assert "PacketSize=8192;" in connection_string
    parsed = dict(parse_odbc_connection_string(connection_string))
    raw_parsed_pwd = parsed["PWD"]
    if raw_parsed_pwd.startswith("{") and raw_parsed_pwd.endswith("}"):
        raw_parsed_pwd = raw_parsed_pwd[1:-1].replace("}}", "}")
    assert raw_parsed_pwd == raw_pwd


@pytest.mark.parametrize(
    "bad_params",
    [
        {"server": "localhost", "pwd": "bad\x00pwd"},
        {"server": "localhost", "pwd": "bad\npwd"},
        {"server": "localhost", "pwd": "bad\rpwd"},
        {"server": "localhost", "extra": {"PWD=x;Trusted_Connection": "yes"}},
        {"server": "localhost", "extra": {"123bad": "val"}},
        {"server": "localhost", "extra": {"Server\n": "localhost"}},
        {"connection_string": "Server=localhost;\nUID=sa;"},
    ],
)
def test_build_connection_config_rejects_invalid_keys_and_control_chars(bad_params: dict[str, object]) -> None:
    """Invalid ODBC keywords and NUL/CR/LF control characters raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_params)


@pytest.mark.parametrize(
    ("pattern_name", "value"), [("_ODBC_KEY_PATTERN", "Server\n"), ("_UNQUOTED_TSQL_IDENTIFIER_PATTERN", "users\n")]
)
def test_mssql_identifier_patterns_reject_trailing_newline(pattern_name: str, value: str) -> None:
    """Identifier regexes use full-string anchors so trailing newlines never match."""
    pattern = getattr(mssql_core, pattern_name)
    assert pattern.match(value) is None
    assert pattern.fullmatch(value) is None


@pytest.mark.parametrize(
    "valid_identifier", ["users", "dbo.users", "[dbo].[users]", "[my]]table]", '"dbo.schema"."orders.table"']
)
def test_validate_bulk_identifier_accepts_valid_identifiers(valid_identifier: str) -> None:
    """Valid 1- and 2-part T-SQL identifiers pass bulk identifier validation."""
    assert validate_bulk_identifier(valid_identifier, allow_schema=True) == valid_identifier


@pytest.mark.parametrize(
    "invalid_identifier", ["", "   ", "dbo.", ".users", "a.b.c", "users\x00", "[unclosed", "[bad]mid]", "bad;table"]
)
def test_validate_bulk_identifier_rejects_malformed_identifiers(invalid_identifier: str) -> None:
    """Malformed or multi-catalog bulk identifiers raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        validate_bulk_identifier(invalid_identifier, allow_schema=True)


@pytest.mark.parametrize(
    ("message", "expected_readonly"),
    [
        ("Violation of PRIMARY KEY constraint. The duplicate key value is (25006).", False),
        ("[25006] transaction is read-only", True),
        ("SQLSTATE=25006 transaction is read-only", True),
    ],
)
def test_mssql_python_anchored_25006_matching(message: str, expected_readonly: bool) -> None:
    """Unanchored 25006 values in constraint messages do not map to ReadOnlyTransactionError."""
    from sqlspec.exceptions import ReadOnlyTransactionError

    mapped = create_mapped_exception(Exception(message))
    assert isinstance(mapped, ReadOnlyTransactionError) is expected_readonly


@pytest.mark.parametrize(
    ("identifier", "expected"), [('[a""b]', '[a""b]'), ('"a]]b"', "[a]]]]b]"), ("[my]]table]", "[my]]table]")]
)
def test_mssql_python_quote_bracket_identifier_preserves_other_quote_doubling(identifier: str, expected: str) -> None:
    """quote_bracket_identifier only unescapes the delimiter pair wrapping the identifier."""
    assert mssql_core.quote_bracket_identifier(identifier) == expected


def test_mssql_python_resolve_column_names_hits_cache_across_distinct_descriptions() -> None:
    """resolve_column_names reuses cached results for distinct description tuples with equal names."""
    cache: dict[tuple[str, ...], list[str]] = {}
    first = mssql_core.resolve_column_names([("id",), ("name",)], cache)
    second = mssql_core.resolve_column_names([("id",), ("name",)], cache)
    assert first == ["id", "name"]
    assert second is first


@pytest.mark.parametrize(
    ("params", "expected_server"),
    [
        ({"server": "::1", "port": 14330}, "Server=::1,14330;"),
        ({"server": "[::1]", "port": 14330}, "Server=[::1],14330;"),
        ({"server": "tcp:sql.example.com", "port": 14330}, "Server=tcp:sql.example.com,14330;"),
        ({"connection_string": "Server={db.example.com};Database=app;", "port": 14330}, "Server=db.example.com,14330;"),
    ],
)
def test_build_connection_config_appends_port_for_ipv6_tcp_and_braced_server(
    params: dict[str, Any], expected_server: str
) -> None:
    """build_connection_config handles IPv6, tcp: prefixes, and braced Server values without double bracing."""
    conn_str, _ = build_connection_config(params)
    assert expected_server in conn_str


@pytest.mark.parametrize("bad_port", [True, False, 0, 70000, "abc"])
def test_build_connection_config_rejects_invalid_port(bad_port: Any) -> None:
    """Invalid port values fail validation instead of being appended verbatim."""
    with pytest.raises(ImproperConfigurationError):
        build_connection_config({"server": "sql.example.com", "port": bad_port})


def test_build_connection_config_separates_command_timeout_and_forwards_retry_policy() -> None:
    """command_timeout stays out of connect_kwargs and retry_policy forwards as a connect kwarg."""
    sentinel = object()
    conn_str, connect_kwargs = build_connection_config({
        "server": "sql.example.com",
        "timeout": 10,
        "command_timeout": 30,
        "retry_policy": sentinel,
        "app": "my service",
        "vector_type_support": "V1",
    })
    assert connect_kwargs == {"timeout": 10, "retry_policy": sentinel}
    assert "command_timeout" not in conn_str
    assert "APP={my service};" in conn_str
    assert "VectorTypeSupport=v1;" in conn_str


def test_build_connection_config_command_timeout_does_not_become_login_timeout() -> None:
    """Supplying only command_timeout leaves connect(timeout=...) unset."""
    conn_str, connect_kwargs = build_connection_config({"server": "sql.example.com", "command_timeout": 45})
    assert "timeout" not in connect_kwargs
    assert "command_timeout" not in conn_str


def test_build_connection_config_rejects_invalid_vector_type_support() -> None:
    """Invalid VectorTypeSupport values raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="VectorTypeSupport"):
        build_connection_config({"server": "sql.example.com", "vector_type_support": "v9"})
