"""pymssql core helper tests."""

import datetime as dt
from decimal import Decimal
from typing import Any
from uuid import UUID

import pymssql
import pytest
from pymssql import _mssql

from sqlspec.adapters.pymssql.core import (
    build_connection_config,
    build_describe_first_result_set_sql,
    build_insert_statement,
    collect_rows,
    create_mapped_exception,
    default_statement_config,
    describe_tsql_column_types,
    driver_profile,
    extract_error_number,
    format_identifier,
    has_literal_percent,
    map_tsql_type_to_arrow_token,
    normalize_execute_many_parameters,
    normalize_execute_parameters,
    prepare_execute_many_statement,
    prepare_execution_statement,
    quote_bracket_identifier,
    resolve_column_types,
)
from sqlspec.core import SQL, ParameterStyle
from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    ForeignKeyViolationError,
    NotNullViolationError,
    PermissionDeniedError,
    QueryTimeoutError,
    SerializationConflictError,
    SQLParsingError,
    UniqueViolationError,
)


def test_profile_uses_tsql_and_pyformat_execution() -> None:
    """The pymssql profile should compile T-SQL to pyformat placeholders."""
    parameter_config = default_statement_config.parameter_config

    assert default_statement_config.dialect == "tsql"
    assert driver_profile.default_execution_style is ParameterStyle.POSITIONAL_PYFORMAT
    supported_execution_styles = driver_profile.supported_execution_styles
    assert supported_execution_styles is not None
    assert ParameterStyle.POSITIONAL_PYFORMAT in supported_execution_styles
    assert ParameterStyle.NAMED_PYFORMAT not in supported_execution_styles
    assert parameter_config.default_execution_parameter_style is ParameterStyle.POSITIONAL_PYFORMAT
    supported_execution_parameter_styles = parameter_config.supported_execution_parameter_styles
    assert supported_execution_parameter_styles is not None
    assert ParameterStyle.POSITIONAL_PYFORMAT in supported_execution_parameter_styles
    assert ParameterStyle.NAMED_PYFORMAT not in supported_execution_parameter_styles


def test_statement_config_compiles_qmark_input_to_percent_s() -> None:
    """Qmark input should execute as positional pyformat for pymssql."""
    statement = SQL("SELECT * FROM dbo.users WHERE id = ?", 3, statement_config=default_statement_config)

    compiled_sql, parameters = statement.compile()

    assert "WHERE id = %s" in compiled_sql
    assert parameters in ([3], (3,))


def test_statement_config_compiles_named_pyformat_input_to_positional() -> None:
    """Named pyformat input should compile to pymssql's supported positional style."""
    statement = SQL(
        "SELECT * FROM dbo.users WHERE id = %(user_id)s", {"user_id": 3}, statement_config=default_statement_config
    )

    compiled_sql, parameters = statement.compile()

    assert "WHERE id = %s" in compiled_sql
    assert parameters in ([3], (3,))


def test_format_identifier_and_insert_statement_use_tsql_identifiers() -> None:
    """Generated DML helpers should quote T-SQL identifiers and use %s placeholders."""
    assert format_identifier("dbo.users") == "[dbo].[users]"
    assert format_identifier("[sales].[order]]items]") == "[sales].[order]]items]"
    assert build_insert_statement("dbo.users", ["id", "display_name"]) == (
        "INSERT INTO [dbo].[users] ([id], [display_name]) VALUES (%s, %s)"
    )


@pytest.mark.parametrize(
    ("message", "expected_type"),
    [
        ("Violation of UNIQUE KEY constraint (2627)", UniqueViolationError),
        ("Cannot open database requested by the login (4060)", DatabaseConnectionError),
    ],
)
def test_create_mapped_exception_maps_tsql_error_numbers(message: str, expected_type: type[Exception]) -> None:
    """SQL Server error numbers should map to SQLSpec exceptions."""
    exc = create_mapped_exception(Exception(message))

    assert isinstance(exc, expected_type)
    assert "SQL Server error" in str(exc)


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
    ("error", "expected_type"),
    [
        (Exception(2627, b"Violation of UNIQUE KEY constraint"), UniqueViolationError),
        (Exception("Cannot insert the value NULL; column does not allow nulls"), NotNullViolationError),
        (Exception("The INSERT statement conflicted with the CHECK constraint"), CheckViolationError),
        (Exception("The INSERT statement conflicted with the FOREIGN KEY constraint"), ForeignKeyViolationError),
    ],
)
def test_create_mapped_exception_classifies_native_constraint_shapes(
    error: Exception, expected_type: type[Exception]
) -> None:
    """Native pymssql argument and message shapes map to specific constraint exceptions."""
    assert isinstance(create_mapped_exception(error), expected_type)


def test_normalize_execute_many_parameters_passes_through() -> None:
    """normalize_execute_many_parameters returns the batch payload unchanged."""
    assert normalize_execute_many_parameters([]) == []

    rows: list[tuple[Any, ...]] = [(1,), (2,)]
    assert normalize_execute_many_parameters(rows) is rows


def test_extract_error_number() -> None:
    """extract_error_number detects error number from attribute, tuple, or regex."""

    class AttributeException(Exception):
        number = 2627

    class BoolAttributeException(Exception):
        number = True

    class ZeroAttributeException(Exception):
        number = 0

    assert extract_error_number(AttributeException("duplicate key")) == 2627
    assert extract_error_number(BoolAttributeException("Msg 2627, Level 14")) == 2627
    assert extract_error_number(ZeroAttributeException("Msg 2627, Level 14")) == 2627
    assert extract_error_number(ZeroAttributeException("Plain error")) is None
    assert extract_error_number(Exception(True, "Msg 1205, Level 13")) == 1205
    assert extract_error_number(Exception(0, "Msg 1205, Level 13")) == 1205
    assert extract_error_number(Exception(1205, "Deadlock found")) == 1205
    assert extract_error_number(Exception("Violation of UNIQUE KEY constraint (2627)")) == 2627
    assert extract_error_number(Exception("Plain error")) is None


def test_collect_rows_preserves_list_identity() -> None:
    """collect_rows avoids copying when the input rows are already a list."""
    input_rows = [(1, "Alice"), (2, "Bob")]
    description = [("id",), ("name",)]
    rows, column_names, row_format = collect_rows(input_rows, description)

    assert rows is input_rows
    assert column_names == ["id", "name"]
    assert row_format == "tuple"


def test_normalize_execute_parameters_preserves_tuples() -> None:
    """normalize_execute_parameters passes tuples through directly."""
    params = (1, "Alice")
    assert normalize_execute_parameters(params) is params


def test_extract_error_number_from_nested_tuple() -> None:
    """extract_error_number extracts integer from nested tuple args."""
    assert extract_error_number(Exception((2627, b"Violation of UNIQUE KEY constraint"))) == 2627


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


@pytest.mark.parametrize(
    ("sql", "params", "expected_sql", "expected_params", "expected_rendered"),
    [
        (
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%'",
            (),
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%'",
            None,
            None,
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%'",
            None,
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%'",
            None,
            None,
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%' AND 1 = %s",
            (1,),
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%' AND 1 = %(_sqlspec_p0)s",
            {"_sqlspec_p0": 1},
            b"SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%s3://%' AND 1 = 1",
        ),
        (
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%' AND 1 = %s",
            (1,),
            "SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%' AND 1 = %(_sqlspec_p0)s",
            {"_sqlspec_p0": 1},
            b"SELECT COUNT(*) AS c FROM t WHERE t.v LIKE '%data%' AND 1 = 1",
        ),
        (
            "SELECT '100% done' AS v, %s AS p",
            (1,),
            "SELECT '100% done' AS v, %s AS p",
            (1,),
            b"SELECT '100% done' AS v, 1 AS p",
        ),
        (
            "SELECT * FROM dbo.items WHERE discount LIKE '50%' AND category = %s",
            ("books",),
            "SELECT * FROM dbo.items WHERE discount LIKE '50%' AND category = %s",
            ("books",),
            b"SELECT * FROM dbo.items WHERE discount LIKE '50%' AND category = N'books'",
        ),
        (
            "SELECT '%(other)s' AS a, '%(count)d' AS b, %s AS c",
            ("books",),
            "SELECT '%(other)s' AS a, '%(count)d' AS b, %s AS c",
            ("books",),
            b"SELECT '%(other)s' AS a, '%(count)d' AS b, N'books' AS c",
        ),
        (
            "SELECT 'C:\\%s' AS p, %s AS v, 'x' AS q",
            ("a",),
            "SELECT 'C:\\%s' AS p, %(_sqlspec_p0)s AS v, 'x' AS q",
            {"_sqlspec_p0": "a"},
            b"SELECT 'C:\\%s' AS p, N'a' AS v, 'x' AS q",
        ),
        (
            "SELECT id FROM dbo.items WHERE id = %s",
            (42,),
            "SELECT id FROM dbo.items WHERE id = %s",
            (42,),
            b"SELECT id FROM dbo.items WHERE id = 42",
        ),
    ],
    ids=[
        "no-params-s3",
        "none-params-data",
        "like-s3-with-param",
        "like-data-with-param",
        "percent-done",
        "like-50",
        "literal-named-placeholder",
        "tsql-backslash",
        "fast-path",
    ],
)
def test_prepare_execution_statement_handles_literal_percent(
    sql: str, params: Any, expected_sql: str, expected_params: Any, expected_rendered: "bytes | None"
) -> None:
    """prepare_execution_statement omits empty params and binds by name when literal % is present."""
    validator = default_statement_config.parameter_validator
    prepared_sql, prepared_params = prepare_execution_statement(sql, params, validator)
    assert prepared_sql == expected_sql
    assert prepared_params == expected_params
    if expected_rendered is not None:
        assert _mssql.substitute_params(prepared_sql, prepared_params) == expected_rendered


def test_prepare_execute_many_statement_rewrites_literal_percent_batches() -> None:
    """prepare_execute_many_statement converts positional rows to dicts when SQL contains literal %."""
    validator = default_statement_config.parameter_validator
    sql = "INSERT INTO [dbo].[sales_%s] ([label], [amount]) VALUES (%s, %s)"
    prepared_sql, prepared_rows = prepare_execute_many_statement(sql, [("a", 1), ("b", 2)], validator)
    assert prepared_sql == "INSERT INTO [dbo].[sales_%s] ([label], [amount]) VALUES (%(_sqlspec_p0)s, %(_sqlspec_p1)s)"
    assert prepared_rows == [{"_sqlspec_p0": "a", "_sqlspec_p1": 1}, {"_sqlspec_p0": "b", "_sqlspec_p1": 2}]
    assert (
        _mssql.substitute_params(prepared_sql, prepared_rows[0])
        == b"INSERT INTO [dbo].[sales_%s] ([label], [amount]) VALUES (N'a', 1)"
    )


def test_has_literal_percent_detects_literals_without_scanning_plain_queries() -> None:
    """has_literal_percent flags literal %s/%d tokens and keeps bare % on the positional fast path."""
    validator = default_statement_config.parameter_validator
    assert not has_literal_percent("SELECT [id] FROM [t] WHERE [name] LIKE '50%' AND [cat] = %s", ("books",), validator)
    assert has_literal_percent("SELECT [id] FROM [t] WHERE [name] LIKE '%s3://%' AND [cat] = %s", ("books",), validator)
    assert has_literal_percent("SELECT [id] FROM [t] WHERE [name] LIKE '%data%' AND [cat] = %s", ("books",), validator)
    assert not has_literal_percent("SELECT '%(other)s' AS x, %s AS y", ("books",), validator)
    assert not has_literal_percent("SELECT [id] FROM [t] WHERE [cat] = %s", ("books",), validator)
    assert not has_literal_percent("SELECT [id] FROM [t] WHERE [name] LIKE '%s3://%'", (), validator)


def test_build_connection_config_merges_extra_mapping() -> None:
    """build_connection_config pops and merges the extra mapping without overriding explicit keys."""
    cfg = build_connection_config({
        "server": "sql.local",
        "timeout": 10,
        "extra": {"timeout": 99, "appname": "analytics", "ignored": None},
    })
    assert cfg["server"] == "sql.local"
    assert cfg["timeout"] == 10
    assert cfg["appname"] == "analytics"
    assert "extra" not in cfg
    assert "ignored" not in cfg


def test_freetds_error_code_mapping() -> None:
    """FreeTDS 20000-series codes and InterfaceError map to appropriate SQLSpec errors."""

    class InterfaceError(Exception):
        pass

    assert isinstance(create_mapped_exception(Exception(20003, "DBPROCESS is dead")), QueryTimeoutError)
    assert isinstance(
        create_mapped_exception(Exception(20002, "Adaptive Server connection failed")), DatabaseConnectionError
    )
    assert isinstance(create_mapped_exception(Exception(20009, "Server is unavailable")), DatabaseConnectionError)
    assert isinstance(create_mapped_exception(Exception(20047, "Connection closed")), DatabaseConnectionError)
    assert isinstance(create_mapped_exception(InterfaceError("Connection broken")), DatabaseConnectionError)


def test_prepare_execution_statement_avoids_existing_prefix_collision() -> None:
    """prepare_execution_statement chooses a non-colliding parameter prefix when rewriting."""
    validator = default_statement_config.parameter_validator
    sql = "SELECT '%(_sqlspec_p0)s' AS tag, '%s3://%' AS url, %s AS val"
    prepared_sql, prepared_params = prepare_execution_statement(sql, ("books",), validator)
    assert prepared_sql == "SELECT '%(_sqlspec_p0)s' AS tag, '%s3://%' AS url, %(__sqlspec_p0)s AS val"
    assert prepared_params == {"__sqlspec_p0": "books"}


def test_quote_bracket_identifier() -> None:
    """quote_bracket_identifier cleanly handles nested quotes and brackets."""
    assert quote_bracket_identifier("users") == "[users]"
    assert quote_bracket_identifier("[users]") == "[users]"
    assert quote_bracket_identifier('"users"') == "[users]"
    assert quote_bracket_identifier('user"name') == '[user"name]'
    assert quote_bracket_identifier("[user]]name]") == "[user]]name]"
    assert quote_bracket_identifier("user]name") == "[user]]name]"


@pytest.mark.parametrize("code", (3906, 3908, 978, 976))
def test_replica_error_mapping_preserves_native_cause(code: int) -> None:
    from sqlspec.adapters.pymssql.core import create_mapped_exception
    from sqlspec.exceptions import ReadOnlyTransactionError, ReplicaUnavailableError

    error = Exception(code, b"SQL Server availability group error")
    mapped = create_mapped_exception(error)
    assert isinstance(mapped, ReplicaUnavailableError if code == 976 else ReadOnlyTransactionError)
    assert mapped.__cause__ is error


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        (None, None),
        ([], None),
        ([("id",), ("name",)], None),
        (
            [
                ("label", pymssql.STRING, None, None, None, None, True),
                ("seen_at", pymssql.BINARY, None, None, None, None, True),
                ("attempts", pymssql.NUMBER, None, None, None, None, True),
                ("created_at", pymssql.DATETIME, None, None, None, None, True),
                ("amount", pymssql.DECIMAL, None, None, None, None, True),
                ("exact_dec", pymssql.DECIMAL, None, None, 10, 2, True),
            ],
            {
                "label": "string",
                "seen_at": "null",
                "attempts": "null",
                "created_at": "timestamp",
                "amount": "decimal",
                "exact_dec": "decimal(10,2)",
            },
        ),
        (
            [("a", 1), ("b", 2), ("c", 3), ("d", 4), ("e", 5)],
            {"a": "string", "b": "null", "c": "null", "d": "timestamp", "e": "decimal"},
        ),
        ([("bad_bool", True), ("bad_none", None), ("unknown", 99), ("", pymssql.STRING)], None),
    ],
    ids=["none", "empty", "one-tuples", "real-dbapi-types", "plain-ints", "ignored-entries"],
)
def test_resolve_column_types_handles_unhashable_dbapi_types(
    description: list[tuple[Any, ...]] | None, expected: dict[str, str] | None
) -> None:
    """resolve_column_types maps real unhashable pymssql DBAPIType objects and guards short tuples."""
    assert resolve_column_types(description) == expected


@pytest.mark.parametrize(
    ("system_type_name", "expected"),
    [
        ("bit", "bool"),
        ("tinyint", "int16"),
        ("smallint", "int16"),
        ("int", "int32"),
        ("bigint", "int64"),
        ("real", "float32"),
        ("float", "float64"),
        ("decimal(10, 2)", "decimal(10,2)"),
        ("numeric(18,0)", "decimal(18,0)"),
        ("decimal", "decimal"),
        ("decimal(99,2)", "decimal"),
        ("money", "decimal(19,4)"),
        ("smallmoney", "decimal(10,4)"),
        ("date", "date"),
        ("time(7)", "time"),
        ("datetime", "timestamp"),
        ("datetime2(7)", "timestamp"),
        ("smalldatetime", "timestamp"),
        ("datetimeoffset(7)", "null"),
        ("binary(16)", "binary"),
        ("varbinary(max)", "binary"),
        ("image", "binary"),
        ("rowversion", "binary"),
        ("timestamp", "binary"),
        ("uniqueidentifier", "null"),
        ("sql_variant", "null"),
        ("nvarchar(50)", "string"),
        ("varchar(max)", "string"),
        ("xml", "string"),
        ("sysname", "string"),
        ("geography", None),
        ("", None),
    ],
)
def test_map_tsql_type_to_arrow_token(system_type_name: str, expected: str | None) -> None:
    """map_tsql_type_to_arrow_token translates SQL Server system_type_name strings to Arrow tokens."""
    assert map_tsql_type_to_arrow_token(system_type_name) == expected


@pytest.mark.parametrize(
    ("sql", "parameters", "expected"),
    [
        ("SELECT CAST(NULL AS DATETIME2) AS seen_at", None, ("SELECT CAST(NULL AS DATETIME2) AS seen_at", None)),
        (
            "SELECT CAST(NULL AS INT) AS n WHERE id = %s AND flag = %s AND tag = %s",
            (42, True, "abc"),
            (
                "SELECT CAST(NULL AS INT) AS n WHERE id = @_sqlspec_d0 AND flag = @_sqlspec_d1 AND tag = @_sqlspec_d2",
                "@_sqlspec_d0 bigint, @_sqlspec_d1 bit, @_sqlspec_d2 nvarchar(max)",
            ),
        ),
        (
            "SELECT @_sqlspec_d0 AS existing WHERE ts = %s AND u = %s AND d = %s",
            (dt.datetime(2026, 1, 1, 12, 0), UUID("12345678-1234-5678-1234-567812345678"), Decimal("1.5")),
            (
                "SELECT @_sqlspec_d0 AS existing WHERE ts = @__sqlspec_d0 AND u = @__sqlspec_d1 AND d = @__sqlspec_d2",
                "@__sqlspec_d0 datetime2(7), @__sqlspec_d1 uniqueidentifier, @__sqlspec_d2 decimal(38, 9)",
            ),
        ),
        (
            "SELECT @_SQLSPEC_D0 AS existing WHERE id = %s",
            (7,),
            ("SELECT @_SQLSPEC_D0 AS existing WHERE id = @__sqlspec_d0", "@__sqlspec_d0 bigint"),
        ),
        (
            "SELECT CAST(NULL AS FLOAT) AS f WHERE a = %(k)s AND b = %(k)s",
            {"k": 1.5},
            ("SELECT CAST(NULL AS FLOAT) AS f WHERE a = @_sqlspec_d0 AND b = @_sqlspec_d0", "@_sqlspec_d0 float"),
        ),
        ("SELECT CAST(NULL AS INT) AS n WHERE id = %s", (1, 2), None),
        ("SELECT 1", (1,), None),
    ],
    ids=[
        "parameterless",
        "positional",
        "prefix-collision-and-types",
        "prefix-collision-case-insensitive",
        "named-repeated",
        "count-mismatch",
        "extra-params",
    ],
)
def test_build_describe_first_result_set_sql(
    sql: str, parameters: Any, expected: tuple[str, str | None] | None
) -> None:
    """build_describe_first_result_set_sql rewrites bindings to non-colliding T-SQL variables."""
    assert (
        build_describe_first_result_set_sql(sql, parameters, default_statement_config.parameter_validator) == expected
    )


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        (
            [("seen_at", "datetime2(7)"), ("attempts", "int"), ("raw", "timestamp")],
            {"seen_at": "timestamp", "attempts": "int32", "raw": "binary"},
        ),
        (
            [{"name": "seen_at", "system_type_name": "date"}, {"name": "uid", "system_type_name": "uniqueidentifier"}],
            {"seen_at": "date", "uid": "null"},
        ),
        ([("dup", "int"), ("dup", "geography"), ("keep", "float")], {"keep": "float64"}),
        ([("dup", "int"), ("dup", None)], {}),
        ([("bad",), ("", "int"), (123, "int"), "malformed", {"name": None, "system_type_name": "int"}], {}),
    ],
    ids=["tuple-rows", "mapping-rows", "duplicate-later-unmapped", "duplicate-later-none", "malformed-rows"],
)
def test_describe_tsql_column_types_parses_cursor_rows(rows: list[Any], expected: dict[str, str]) -> None:
    """describe_tsql_column_types handles tuple/dict rows, skips invalid entries, and applies last-column-wins."""

    class _DescribeCursor:
        def __init__(self, scripted: list[Any]) -> None:
            self._scripted = scripted
            self.calls: list[tuple[str, Any]] = []

        def execute(self, sql: str, params: Any = None) -> None:
            self.calls.append((sql, params))

        def fetchall(self) -> list[Any]:
            return self._scripted

    cursor = _DescribeCursor(rows)
    assert (
        describe_tsql_column_types(cursor, "SELECT 1", None, default_statement_config.parameter_validator) == expected
    )
    assert len(cursor.calls) == 1


@pytest.mark.parametrize(
    ("message", "expected_readonly"),
    [
        ("Violation of PRIMARY KEY constraint. The duplicate key value is (25006).", False),
        ("[25006] transaction is read-only", True),
        ("SQLSTATE=25006 transaction is read-only", True),
    ],
)
def test_pymssql_anchored_25006_matching(message: str, expected_readonly: bool) -> None:
    """Unanchored 25006 values in constraint messages do not map to ReadOnlyTransactionError."""
    from sqlspec.exceptions import ReadOnlyTransactionError

    mapped = create_mapped_exception(Exception(message))
    assert isinstance(mapped, ReadOnlyTransactionError) is expected_readonly


@pytest.mark.parametrize("enabled", [False, True])
def test_pymssql_apply_driver_features_wires_enable_uuid_conversion(enabled: bool) -> None:
    """enable_uuid_conversion toggles UUID coercions on the resulting StatementConfig."""
    from sqlspec.adapters.pymssql.core import apply_driver_features

    updated, features = apply_driver_features(default_statement_config, {"enable_uuid_conversion": enabled})
    assert features["enable_uuid_conversion"] is enabled
    assert (UUID in updated.parameter_config.type_coercion_map) is enabled


def test_pymssql_resolve_column_names_hits_cache_across_distinct_descriptions() -> None:
    """resolve_column_names reuses cached results for distinct description tuples with equal names."""
    from sqlspec.adapters.pymssql.core import resolve_column_names

    cache: dict[tuple[Any, ...], list[str]] = {}
    first = resolve_column_names([("id",), ("name",)], cache)
    second = resolve_column_names([("id",), ("name",)], cache)
    assert first == ["id", "name"]
    assert second is first


@pytest.mark.parametrize(
    ("raw_config", "expected_server", "expected_port"),
    [
        ({"server": "sql\\SQLEXPRESS"}, "sql\\SQLEXPRESS", None),
        ({"server": "sql.example.com,14330"}, "sql.example.com", 14330),
        ({"server": "sql.example.com:14330"}, "sql.example.com", 14330),
        ({"server": "::1"}, "::1", None),
        ({"server": "::1", "port": 14330}, "[::1]:14330", 14330),
        ({"server": "[::1]", "port": 14330}, "[::1]:14330", 14330),
        ({"server": "[::1]:14330"}, "[::1]:14330", 14330),
        ({"server": "sql.example.com"}, "sql.example.com", 1433),
    ],
)
def test_build_connection_config_normalizes_server_and_port(
    raw_config: dict[str, Any], expected_server: str, expected_port: int | None
) -> None:
    """build_connection_config normalizes host,port, IPv6, and named-instance targets without spurious defaults."""
    cfg = build_connection_config(raw_config)
    assert cfg["server"] == expected_server
    assert cfg.get("port") == expected_port


@pytest.mark.parametrize(
    "bad_config",
    [
        {"server": "host\\a\\b"},
        {"server": "sql.example.com", "port": True},
        {"server": "sql.example.com", "port": 0},
        {"server": "sql.example.com", "port": 70000},
        {"server": "[::1"},
    ],
)
def test_build_connection_config_rejects_invalid_server_or_port(bad_config: dict[str, Any]) -> None:
    """Malformed instance strings and invalid ports fail fast with ImproperConfigurationError."""
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError):
        build_connection_config(bad_config)


def test_build_connection_config_deterministic_alias_precedence_and_none_handling() -> None:
    """Canonical aliases win regardless of insertion order and None never overwrites valid aliases."""
    assert build_connection_config({"server": "canonical", "host": "alias"})["server"] == "canonical"
    assert build_connection_config({"host": "alias", "server": "canonical"})["server"] == "canonical"
    assert build_connection_config({"server": "real", "host": None})["server"] == "real"
    assert build_connection_config({"server": None, "host": "fallback"})["server"] == "fallback"
    assert build_connection_config({"db": "alias_db", "database": "real_db"})["database"] == "real_db"
    assert build_connection_config({"username": "alias_u", "user": "real_u"})["user"] == "real_u"
