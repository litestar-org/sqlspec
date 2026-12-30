import time

import pytest

from sqlspec.exceptions import (
    CheckViolationError,
    DatabaseConnectionError,
    DataError,
    ForeignKeyViolationError,
    IntegrityError,
    NotFoundError,
    NotNullViolationError,
    OperationalError,
    SQLFileNotFoundError,
    SQLSpecError,
    SQLStatementNotFoundError,
    StackExecutionError,
    TransactionError,
    UniqueViolationError,
    redact_connection_secrets,
)


def test_new_exception_hierarchy() -> None:
    """Test new exception classes inherit correctly."""
    assert issubclass(UniqueViolationError, IntegrityError)
    assert issubclass(ForeignKeyViolationError, IntegrityError)
    assert issubclass(CheckViolationError, IntegrityError)
    assert issubclass(NotNullViolationError, IntegrityError)
    assert issubclass(DatabaseConnectionError, SQLSpecError)
    assert issubclass(TransactionError, SQLSpecError)
    assert issubclass(DataError, SQLSpecError)
    assert issubclass(OperationalError, SQLSpecError)
    assert issubclass(SQLStatementNotFoundError, SQLFileNotFoundError)


def test_exception_instantiation() -> None:
    """Test exceptions can be instantiated with messages."""
    exc = UniqueViolationError("Duplicate key")
    assert str(exc) == "Duplicate key"
    assert isinstance(exc, Exception)


def test_exception_chaining() -> None:
    """Test exceptions support chaining with 'from'."""
    try:
        try:
            raise ValueError("Original error")
        except ValueError as e:
            raise UniqueViolationError("Mapped error") from e
    except UniqueViolationError as exc:
        assert exc.__cause__ is not None
        assert isinstance(exc.__cause__, ValueError)


def test_stack_execution_error_includes_context() -> None:
    base = StackExecutionError(
        2,
        "SELECT * FROM users",
        ValueError("boom"),
        adapter="asyncpg",
        mode="continue-on-error",
        native_pipeline=False,
        downgrade_reason="operator_override",
    )
    detail = str(base)
    assert "operation 2" in detail
    assert "asyncpg" in detail
    assert "pipeline=disabled" in detail
    assert "boom" in detail


def test_sqlspec_error_single_arg_populates_args() -> None:
    """Test single positional arg is stored in both args and detail."""
    exc = SQLSpecError("test message")
    assert exc.args == ("test message",)
    assert exc.detail == "test message"


def test_sqlspec_error_multiple_args_all_preserved() -> None:
    """Test multiple args are all stored in args tuple."""
    exc = SQLSpecError("first", "second", "third")
    assert exc.args == ("first", "second", "third")
    assert exc.detail == "first"


def test_sqlspec_error_explicit_detail_separate() -> None:
    """Test explicit detail kwarg is separate from args."""
    exc = SQLSpecError("arg1", detail="explicit detail")
    assert exc.args == ("explicit detail", "arg1")
    assert exc.detail == "explicit detail"


def test_sqlspec_error_detail_only() -> None:
    """Test detail-only initialization."""
    exc = SQLSpecError(detail="detail only")
    assert exc.args == ("detail only",)
    assert exc.detail == "detail only"


def test_sqlspec_error_empty() -> None:
    """Test empty initialization."""
    exc = SQLSpecError()
    assert exc.args == ()
    assert exc.detail == ""


def test_sqlspec_error_str_no_duplication() -> None:
    """Test str() does not duplicate when detail matches args[0]."""
    exc = SQLSpecError("message")
    assert str(exc) == "message"


def test_sqlspec_error_str_multiple_args() -> None:
    """Test str() joins multiple args correctly."""
    exc = SQLSpecError("first", "second")
    assert str(exc) == "first second"


def test_sqlspec_error_str_explicit_detail_appended() -> None:
    """Test str() appends explicit detail that differs from args."""
    exc = SQLSpecError("arg", detail="extra")
    assert str(exc) == "extra arg"


def test_sqlspec_error_str_detail_only() -> None:
    """Test str() with only detail."""
    exc = SQLSpecError(detail="only detail")
    assert str(exc) == "only detail"


def test_sqlspec_error_str_empty() -> None:
    """Test str() with no args or detail."""
    exc = SQLSpecError()
    assert str(exc) == ""


def test_sqlspec_error_standard_exception_compatibility() -> None:
    """Test standard Python exception patterns work."""
    exc = SQLSpecError("error message")
    assert exc.args[0] == "error message"
    (message,) = exc.args
    assert message == "error message"
    assert bool(exc.args)


def test_subclass_inherits_args_behavior() -> None:
    """Test subclasses inherit correct args behavior."""
    exc = NotFoundError("item not found")
    assert exc.args == ("item not found",)
    assert exc.detail == "item not found"
    assert str(exc) == "item not found"


def test_sql_statement_not_found_exposes_lookup_context() -> None:
    """Test SQLStatementNotFoundError exposes bounded lookup context."""
    exc = SQLStatementNotFoundError(name="missing-query", normalized_name="missing_query", query_count=12)
    assert isinstance(exc, SQLFileNotFoundError)
    assert exc.name == "missing-query"
    assert exc.path is None
    assert exc.normalized_name == "missing_query"
    assert exc.query_count == 12
    assert (
        str(exc)
        == "SQL statement 'missing-query' not found. 12 SQL statements are loaded. Use list_queries() to inspect available statement names."
    )


def test_stack_execution_error_preserves_args() -> None:
    """Test StackExecutionError correctly populates args."""
    original = ValueError("boom")
    exc = StackExecutionError(operation_index=2, sql="SELECT * FROM users", original_error=original, adapter="asyncpg")
    assert len(exc.args) == 1
    assert "operation 2" in exc.args[0]
    assert exc.args[0] == exc.detail


def test_root_exports_and_typing_stubs_contracts() -> None:
    """Test sqlspec.__all__ includes config and observability and _typing/protocols contracts hold."""
    import sqlspec
    from sqlspec._typing import _Metric, convert_stub
    from sqlspec.exceptions import SQLFragmentNotFoundError
    from sqlspec.protocols import AsyncDataDictionaryProtocol, SyncDataDictionaryProtocol

    assert "config" in sqlspec.__all__
    assert "observability" in sqlspec.__all__
    sentinel = object()
    assert convert_stub(sentinel, dict) is sentinel
    metric = _Metric("m", "doc", exemplar_fn=lambda: None)
    assert metric is not None
    assert getattr(SyncDataDictionaryProtocol, "_is_runtime_protocol", False) is True
    assert getattr(AsyncDataDictionaryProtocol, "_is_runtime_protocol", False) is True
    frag_err = SQLFragmentNotFoundError("frag", "frag", 0)
    assert isinstance(frag_err, SQLStatementNotFoundError)
    assert isinstance(frag_err, SQLFileNotFoundError)
    custom_file_err = SQLFileNotFoundError("q.sql", message="custom file error")
    assert str(custom_file_err) == "custom file error"


@pytest.mark.parametrize(
    ("name", "parent"),
    [
        ("ReadOnlyTransactionError", "TransactionError"),
        ("ReplicaUnavailableError", "OperationalError"),
        ("RoutingContextError", "ImproperConfigurationError"),
    ],
)
def test_routing_exception_contract(name: str, parent: str) -> None:
    from sqlspec import exceptions

    error_type = getattr(exceptions, name)
    cause = ValueError("native failure")
    with pytest.raises(getattr(exceptions, parent)) as caught:
        raise error_type("routing failed", detail="replica") from cause
    assert "routing failed" in str(caught.value)
    assert caught.value.detail == "replica"
    assert caught.value.__cause__ is cause


def test_read_only_sqlstate_mapping() -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError, UniqueViolationError, map_sqlstate_to_exception

    assert map_sqlstate_to_exception("25006") is ReadOnlyTransactionError
    assert map_sqlstate_to_exception("23505") is UniqueViolationError


@pytest.mark.parametrize(
    ("raw", "expected", "secret"),
    [
        (
            'missing "=" after "cockroachdb://admin:MyS3cr3tP4ss@127.0.0.1:26257/db" in connection info string',
            'missing "=" after "cockroachdb://admin:<redacted>@127.0.0.1:26257/db" in connection info string',
            "MyS3cr3tP4ss",
        ),
        (
            "postgresql+psycopg://:OnlySecret@db.internal:5432/app",
            "postgresql+psycopg://:<redacted>@db.internal:5432/app",
            "OnlySecret",
        ),
        (
            "postgresql://admin:p@ss/w0rd@db.internal:5432/app",
            "postgresql://admin:<redacted>@db.internal:5432/app",
            "p@ss/w0rd",
        ),
        (
            'DPY-4018: cannot parse connect string "user/secretpass@localhost:1521/svc"',
            'DPY-4018: cannot parse connect string "user/<redacted>@localhost:1521/svc"',
            "secretpass",
        ),
        ("Server=h;PWD={my;sec}}ret};Database=app", "Server=h;PWD=<redacted>;Database=app", "sec}}ret"),
        ("Server=h;PWD=my secret pass;Database=app", "Server=h;PWD=<redacted>;Database=app", "my secret pass"),
        (
            "https://adb.example.com/api?token=dapiSECRET123&other=1",
            "https://adb.example.com/api?token=<redacted>&other=1",
            "dapiSECRET123",
        ),
        (
            "connect failed with sslpassword=TlsPass99 and wallet_password='Wal let99'",
            "connect failed with sslpassword=<redacted> and wallet_password=<redacted>",
            "TlsPass99",
        ),
        (
            "connect failed with entra_id=eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9",
            "connect failed with entra_id=<redacted>",
            "eyJhbGciOiJSUzI1NiIsInR5cCI6IkpXVCJ9",
        ),
        ("connect failed with logdata=Domain\\User:Secret!", "connect failed with logdata=<redacted>", "Secret!"),
        (
            "{'password': 'QuotedSecretValue', 'host': 'db'}",
            "{'password': '<redacted>', 'host': 'db'}",
            "QuotedSecretValue",
        ),
        ('{"access_token": "Esc\\"apedToken99"}', '{"access_token": "<redacted>"}', "Esc"),
        (
            "Authorization: Bearer abcdefghijklmnop123456 failed",
            "Authorization: Bearer <redacted> failed",
            "abcdefghijklmnop123456",
        ),
        (
            "oracle.net.wallet_password=NestedSecret;adbc.snowflake.sql.client_option.auth_token=Tok99",
            "oracle.net.wallet_password=<redacted>;adbc.snowflake.sql.client_option.auth_token=<redacted>",
            "NestedSecret",
        ),
        ("password=a,S host=h", "password=<redacted> host=h", "a,S"),
        ("password=a&S host=h", "password=<redacted> host=h", "a&S"),
        ("PWD=ab'S;Server=h", "PWD=<redacted>;Server=h", "ab'S"),
        ("PWD=a)S;Server=h", "PWD=<redacted>;Server=h", "a)S"),
        ("PWD=a<S;Server=h", "PWD=<redacted>;Server=h", "a<S"),
        ("PWD={a;S", "PWD=<redacted>", "a;S"),
        ("postgresql://u:a'S@h/db", "postgresql://u:<redacted>@h/db", "a'S"),
        ('cannot parse "u/a\'S@h:1521/s"', 'cannot parse "u/<redacted>@h:1521/s"', "a'S"),
        ("connect:u/S@h", "connect:u/<redacted>@h", "S"),
        ("authToken=CanaryTok99", "authToken=<redacted>", "CanaryTok99"),
        ("dbpassword=CanaryDbPwd99", "dbpassword=<redacted>", "CanaryDbPwd99"),
        ("SharedAccessKey=CanaryKey99", "SharedAccessKey=<redacted>", "CanaryKey99"),
        ("secret_access_key=CanarySec99", "secret_access_key=<redacted>", "CanarySec99"),
        ("AccountKey=CanaryAcct99;EndpointSuffix=core", "AccountKey=<redacted>;EndpointSuffix=core", "CanaryAcct99"),
        ("passcode=CanaryPin99", "passcode=<redacted>", "CanaryPin99"),
        ("access_key=CanaryAccess99", "access_key=<redacted>", "CanaryAccess99"),
        ("password='pa''CanaryTail99'", "password=<redacted>", "CanaryTail99"),
        ('{"password": "pa""CanaryJson99"}', '{"password": "<redacted>"}', "CanaryJson99"),
        ("{'password': 'pa''CanarySingle99'}", "{'password': '<redacted>'}", "CanarySingle99"),
    ],
)
def test_redact_connection_secrets_masks_credentials(raw: str, expected: str, secret: str) -> None:
    redacted = redact_connection_secrets(raw)

    assert redacted == expected
    assert secret not in redacted
    assert redact_connection_secrets(redacted) == redacted


@pytest.mark.parametrize("payload", ["a" * 200_000 + " ://", "a/b," * 50_000 + " @", "a=" * 100_000])
def test_redact_connection_secrets_linear_time(payload: str) -> None:
    start = time.perf_counter()
    redact_connection_secrets(payload)
    assert time.perf_counter() - start < 1.0


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "postgresql://user@localhost:5432/app",
        'password authentication failed for user "x"',
        "Access denied for user 'app'@'10.0.0.1' (using password: YES)",
        "syntax error at or near 'SELECT'",
        "Bearer short",
    ],
)
def test_redact_connection_secrets_preserves_non_secret_messages(raw: str) -> None:
    assert redact_connection_secrets(raw) == raw
