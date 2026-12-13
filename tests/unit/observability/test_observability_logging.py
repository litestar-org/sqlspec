"""Unit tests for observability logging helpers."""

import logging
from typing import Any

import pytest

from sqlspec import create_event, default_statement_observer
from sqlspec.observability import LoggingConfig, OTelConsoleFormatter, OTelJSONFormatter
from sqlspec.observability._observer import SQL_LOGGER_NAME, create_statement_observer


def test_logging_config_defaults() -> None:
    config = LoggingConfig()
    assert config.include_sql_hash is True
    assert config.sql_truncation_length == 2000
    assert config.parameter_truncation_count == 100
    assert config.include_trace_context is True
    assert config.include_driver_name is False


def test_logging_config_custom_values() -> None:
    config = LoggingConfig(
        include_sql_hash=False,
        sql_truncation_length=512,
        parameter_truncation_count=25,
        include_trace_context=False,
        include_driver_name=True,
    )
    assert config.include_sql_hash is False
    assert config.sql_truncation_length == 512
    assert config.parameter_truncation_count == 25
    assert config.include_trace_context is False
    assert config.include_driver_name is True


def test_logging_config_copy_and_equality() -> None:
    config = LoggingConfig(
        include_sql_hash=False,
        sql_truncation_length=128,
        parameter_truncation_count=10,
        include_trace_context=False,
        include_driver_name=True,
    )
    clone = config.copy()
    assert clone == config
    assert clone is not config
    assert clone.include_driver_name is True


def test_logging_config_equality_with_include_driver_name() -> None:
    """Test that include_driver_name is included in equality comparison."""
    config1 = LoggingConfig(include_driver_name=True)
    config2 = LoggingConfig(include_driver_name=False)
    assert config1 != config2


def test_logging_config_repr_includes_include_driver_name() -> None:
    """Test that repr includes include_driver_name."""
    config = LoggingConfig(include_driver_name=True)
    assert "include_driver_name=True" in repr(config)


def test_logging_config_unhashable() -> None:
    config = LoggingConfig()
    with pytest.raises(TypeError):
        hash(config)


def test_otel_console_formatter_orders_fields() -> None:
    formatter = OTelConsoleFormatter(datefmt="%Y-%m-%d")
    record = logging.LogRecord(
        name="sqlspec.observability",
        level=logging.INFO,
        pathname=__file__,
        lineno=10,
        msg="db.query",
        args=(),
        exc_info=None,
    )
    record.__dict__.update({
        "db.system": "sqlite",
        "db.operation": "SELECT",
        "trace_id": "trace",
        "span_id": "span",
        "correlation_id": "cid",
        "duration_ms": 12.5,
        "db.statement": "SELECT 1",
    })
    output = formatter.format(record)
    assert output.index("db.system=sqlite") < output.index("db.operation=SELECT")
    assert output.index("db.operation=SELECT") < output.index("trace_id=trace")
    assert output.index("trace_id=trace") < output.index("span_id=span")
    assert output.index("span_id=span") < output.index("correlation_id=cid")
    assert output.index("correlation_id=cid") < output.index("duration_ms=12.5")
    assert output.index("duration_ms=12.5") < output.index("db.statement=SELECT 1")


def test_otel_console_formatter_bool_values() -> None:
    formatter = OTelConsoleFormatter()
    record = logging.LogRecord(
        name="sqlspec.observability",
        level=logging.INFO,
        pathname=__file__,
        lineno=12,
        msg="db.query",
        args=(),
        exc_info=None,
    )
    record.__dict__["is_many"] = True
    output = formatter.format(record)
    assert "is_many=true" in output


def test_otel_json_formatter_includes_fields() -> None:
    formatter = OTelJSONFormatter()
    record = logging.LogRecord(
        name="sqlspec.observability",
        level=logging.INFO,
        pathname=__file__,
        lineno=14,
        msg="db.query",
        args=(),
        exc_info=None,
    )
    record.module = "test_module"
    record.funcName = "test_func"
    record.__dict__.update({"db.system": "sqlite", "db.operation": "SELECT"})
    output = formatter.format(record)
    assert '"db.system":"sqlite"' in output
    assert '"db.operation":"SELECT"' in output


def test_default_statement_observer_info_excludes_parameters(caplog) -> None:
    caplog.set_level(logging.INFO, logger="sqlspec.sql")

    event = create_event(
        sql="SELECT 1",
        parameters={"a": 1},
        driver="DummyDriver",
        adapter="DummyAdapter",
        bind_key=None,
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.001,
        correlation_id="cid-1",
        storage_backend=None,
        started_at=0.0,
    )

    default_statement_observer(event)

    record = caplog.records[-1]
    assert record.getMessage() == "SELECT"
    assert record.__dict__["db.statement"] == "SELECT 1"
    assert record.__dict__["db.statement.truncated"] is False
    assert record.__dict__["db.statement.length"] == len("SELECT 1")
    assert record.__dict__["db.statement.preview_length"] == len("SELECT 1")
    assert "sql_truncated" not in record.__dict__
    assert "sql_length" not in record.__dict__
    assert "sql_preview_length" not in record.__dict__
    assert record.parameters_type == "dict"
    assert record.parameters_size == 1
    assert "parameters" not in record.__dict__


def test_default_statement_observer_debug_includes_parameters_and_truncates(caplog) -> None:
    caplog.set_level(logging.DEBUG, logger="sqlspec.sql")

    long_sql = "SELECT " + ("x" * 5000)
    parameters = list(range(101))
    event = create_event(
        sql=long_sql,
        parameters=parameters,
        driver="DummyDriver",
        adapter="DummyAdapter",
        bind_key=None,
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.001,
        correlation_id="cid-2",
        storage_backend=None,
        started_at=0.0,
    )

    default_statement_observer(event)

    record = caplog.records[-1]
    assert record.getMessage() == "SELECT"
    assert record.__dict__["db.statement.truncated"] is True
    assert len(record.__dict__["db.statement"]) == 2000
    assert record.__dict__["db.statement.length"] == len(long_sql)
    assert record.__dict__["db.statement.preview_length"] == 2000
    assert "sql_truncated" not in record.__dict__
    assert "sql_length" not in record.__dict__
    assert "sql_preview_length" not in record.__dict__
    assert record.parameters_truncated is True
    assert isinstance(record.parameters, list)
    assert len(record.parameters) == 100


def test_sql_logger_name_constant() -> None:
    """Test that SQL_LOGGER_NAME constant is correctly defined."""
    assert SQL_LOGGER_NAME == "sqlspec.sql"


def test_sql_logs_use_dedicated_logger(caplog) -> None:
    """Test that SQL execution logs use the dedicated sqlspec.sql logger."""
    caplog.set_level(logging.INFO, logger="sqlspec.sql")

    event = create_event(
        sql="INSERT INTO users (name) VALUES (?)",
        parameters=["Alice"],
        driver="SqliteDriver",
        adapter="SqliteAdapter",
        bind_key="primary",
        operation="INSERT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.002,
        correlation_id="cid-3",
        storage_backend=None,
        started_at=0.0,
    )

    default_statement_observer(event)

    # Find the record from sqlspec.sql logger
    sql_records = [r for r in caplog.records if r.name == "sqlspec.sql"]
    assert len(sql_records) >= 1
    record = sql_records[-1]
    assert record.getMessage() == "INSERT"


def test_sql_log_message_is_operation_type(caplog) -> None:
    """Test that SQL log message is the operation type, not 'db.query'."""
    caplog.set_level(logging.INFO, logger="sqlspec.sql")

    operations = ["SELECT", "INSERT", "UPDATE", "DELETE", "DDL", "COPY"]

    for operation in operations:
        caplog.clear()
        event = create_event(
            sql=f"-- {operation} statement",
            parameters=None,
            driver="TestDriver",
            adapter="TestAdapter",
            bind_key=None,
            operation=operation,
            execution_mode=None,
            is_many=False,
            is_script=False,
            rows_affected=0,
            duration_s=0.001,
            correlation_id=None,
            storage_backend=None,
            started_at=0.0,
        )

        default_statement_observer(event)

        record = caplog.records[-1]
        assert record.getMessage() == operation, f"Expected message '{operation}' but got '{record.getMessage()}'"


def test_sql_log_driver_excluded_by_default(caplog) -> None:
    """Test that driver is NOT in logs by default."""
    caplog.set_level(logging.INFO, logger="sqlspec.sql")

    event = create_event(
        sql="SELECT 1",
        parameters=None,
        driver="AsyncpgDriver",
        adapter="AsyncpgAdapter",
        bind_key="primary",
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.001,
        correlation_id=None,
        storage_backend=None,
        started_at=0.0,
    )

    default_statement_observer(event)

    record = caplog.records[-1]
    # Driver should not be in the message
    assert "AsyncpgDriver" not in record.getMessage()
    # Driver should NOT be in extra fields by default
    assert "sqlspec.driver" not in record.__dict__
    # db.system should still be present
    assert "db.system" in record.__dict__


def test_sql_log_driver_included_when_enabled(caplog) -> None:
    """Test that driver IS in logs when include_driver_name=True."""
    caplog.set_level(logging.INFO, logger="sqlspec.sql")

    config = LoggingConfig(include_driver_name=True)
    observer = create_statement_observer(config)

    event = create_event(
        sql="SELECT 1",
        parameters=None,
        driver="AsyncpgDriver",
        adapter="AsyncpgAdapter",
        bind_key="primary",
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.001,
        correlation_id=None,
        storage_backend=None,
        started_at=0.0,
    )

    observer(event)

    record = caplog.records[-1]
    # Driver should not be in the message
    assert "AsyncpgDriver" not in record.getMessage()
    # Driver should be in extra fields when enabled
    assert record.__dict__["sqlspec.driver"] == "AsyncpgDriver"


def test_sql_log_bind_key_in_extra_fields(caplog) -> None:
    """Test that bind_key is in structured extra fields for multi-database correlation."""
    caplog.set_level(logging.INFO, logger="sqlspec.sql")

    event = create_event(
        sql="SELECT 1",
        parameters=None,
        driver="PsycopgDriver",
        adapter="PsycopgAdapter",
        bind_key="analytics_db",
        operation="SELECT",
        execution_mode=None,
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.001,
        correlation_id=None,
        storage_backend=None,
        started_at=0.0,
    )

    default_statement_observer(event)

    record = caplog.records[-1]
    assert record.__dict__["sqlspec.bind_key"] == "analytics_db"


def test_sql_logger_independent_configuration(caplog) -> None:
    """Test that sqlspec.sql can be configured independently from sqlspec root."""
    root_logger = logging.getLogger("sqlspec")
    sql_logger = logging.getLogger("sqlspec.sql")
    original_root_level = root_logger.level
    original_sql_level = sql_logger.level
    try:
        root_logger.setLevel(logging.WARNING)
        sql_logger.setLevel(logging.INFO)

        caplog.set_level(logging.INFO, logger="sqlspec.sql")

        event = create_event(
            sql="SELECT 1",
            parameters=None,
            driver="TestDriver",
            adapter="TestAdapter",
            bind_key=None,
            operation="SELECT",
            execution_mode=None,
            is_many=False,
            is_script=False,
            rows_affected=1,
            duration_s=0.001,
            correlation_id=None,
            storage_backend=None,
            started_at=0.0,
        )

        default_statement_observer(event)

        sql_records = [r for r in caplog.records if r.name == "sqlspec.sql"]
        assert len(sql_records) >= 1
    finally:
        root_logger.setLevel(original_root_level)
        sql_logger.setLevel(original_sql_level)


def test_otel_console_formatter_escapes_control_characters() -> None:
    """OTelConsoleFormatter escapes newlines, carriage returns, tabs, and C0/C1 control sequences."""
    formatter = OTelConsoleFormatter(datefmt="%Y-%m-%d")
    record = logging.LogRecord(
        name="sqlspec.observability",
        level=logging.INFO,
        pathname=__file__,
        lineno=42,
        msg="SELECT\r\nINFO fake\x1b[31m",
        args=(),
        exc_info=None,
    )
    record.__dict__.update({
        "correlation_id": "cid-1\nforged=true",
        "sqlspec.bind_key": "bind\tkey\x00\x7f\x85\x9b",
        "db.statement": "SELECT 'a\nb'",
    })

    output = formatter.format(record)

    assert "\n" not in output
    assert "\r" not in output
    assert "\t" not in output
    assert "\x1b" not in output
    assert "\x00" not in output
    assert "\x7f" not in output
    assert "\x85" not in output
    assert "\x9b" not in output
    assert r"SELECT\r\nINFO fake\x1b[31m" in output
    assert r"correlation_id=cid-1\nforged=true" in output
    assert r"sqlspec.bind_key=bind\tkey\x00\x7f\x85\x9b" in output
    assert r"db.statement=SELECT 'a\nb'" in output


class _TrackingCloudFormatter:
    """Minimal CloudLogFormatter spy that records formatting invocations."""

    __slots__ = ("calls",)

    def __init__(self) -> None:
        self.calls: list[tuple[str, str]] = []

    def format(
        self,
        level: str,
        message: str,
        *,
        correlation_id: str | None = None,
        trace_id: str | None = None,
        span_id: str | None = None,
        duration_ms: float | None = None,
        extra: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        _ = (correlation_id, trace_id, span_id, duration_ms, extra)
        self.calls.append((level, message))
        return {"severity": level, "sqlspec.tracked": True}


@pytest.mark.parametrize(("level", "expected_calls"), [(logging.WARNING, 0), (logging.ERROR, 0), (logging.INFO, 1)])
def test_statement_observer_guards_info_level_before_cloud_formatting(
    caplog: pytest.LogCaptureFixture, level: int, expected_calls: int
) -> None:
    """Statement observer exits early before cloud formatting when sqlspec.sql disables INFO."""
    sql_logger = logging.getLogger(SQL_LOGGER_NAME)
    original_level = sql_logger.level
    tracker = _TrackingCloudFormatter()
    observer = create_statement_observer(LoggingConfig(), cloud_formatter=tracker)
    event = create_event(
        sql="SELECT 1",
        parameters={"a": 1},
        driver="SqliteDriver",
        adapter="SqliteConfig",
        bind_key="primary",
        operation="SELECT",
        execution_mode="single",
        is_many=False,
        is_script=False,
        rows_affected=1,
        duration_s=0.001,
        correlation_id="test-token-placeholder",
        storage_backend=None,
        started_at=0.0,
    )
    try:
        sql_logger.setLevel(level)
        caplog.clear()
        with caplog.at_level(level, logger=SQL_LOGGER_NAME):
            observer(event)
        sql_records = [record for record in caplog.records if record.name == SQL_LOGGER_NAME]
        assert len(tracker.calls) == expected_calls
        assert len(sql_records) == expected_calls
    finally:
        sql_logger.setLevel(original_level)
