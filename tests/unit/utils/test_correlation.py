"""Tests for sqlspec.utils.correlation module.

Tests correlation ID tracking for distributed tracing across database operations.
Covers context management, thread safety, and logging integration.
"""

import asyncio
import logging
import threading
import uuid
from typing import Any

import pytest

from sqlspec.utils.correlation import (
    CorrelationContext,
    CorrelationExtractor,
    correlation_context,
    get_correlation_adapter,
)
from tests.conftest import requires_patchable_internals


def setup_function() -> None:
    """Clean up correlation context before each test."""
    CorrelationContext.clear()


def test_get_initial_state() -> None:
    """Test that initial correlation ID is None."""
    assert CorrelationContext.get() is None


def test_set_and_get() -> None:
    """Test setting and getting correlation ID."""
    test_id = "test-correlation-id"
    CorrelationContext.set(test_id)
    assert CorrelationContext.get() == test_id


def test_set_none_clears_id() -> None:
    """Test that setting None clears the correlation ID."""
    CorrelationContext.set("test-id")
    assert CorrelationContext.get() == "test-id"

    CorrelationContext.set(None)
    assert CorrelationContext.get() is None


def test_clear() -> None:
    """Test clear method."""
    CorrelationContext.set("test-id")
    assert CorrelationContext.get() == "test-id"

    CorrelationContext.clear()
    assert CorrelationContext.get() is None


def test_generate() -> None:
    """Test generate method creates valid UUID."""
    correlation_id = CorrelationContext.generate()
    assert isinstance(correlation_id, str)
    assert len(correlation_id) > 0

    uuid.UUID(correlation_id)


def test_generate_unique_ids() -> None:
    """Test that generate creates unique IDs."""
    id1 = CorrelationContext.generate()
    id2 = CorrelationContext.generate()
    assert id1 != id2


def test_context_manager_with_provided_id() -> None:
    """Test context manager with provided correlation ID."""
    test_id = "provided-id"

    with CorrelationContext.context(test_id) as context_id:
        assert context_id == test_id
        assert CorrelationContext.get() == test_id

    assert CorrelationContext.get() is None


def test_context_manager_with_generated_id() -> None:
    """Test context manager with auto-generated correlation ID."""
    with CorrelationContext.context() as context_id:
        assert isinstance(context_id, str)
        assert len(context_id) > 0
        assert CorrelationContext.get() == context_id

        uuid.UUID(context_id)

    assert CorrelationContext.get() is None


def test_context_manager_restores_previous_id() -> None:
    """Test that context manager restores previous correlation ID."""
    original_id = "original-id"
    CorrelationContext.set(original_id)

    with CorrelationContext.context("temporary-id") as temp_id:
        assert temp_id == "temporary-id"
        assert CorrelationContext.get() == "temporary-id"

    assert CorrelationContext.get() == original_id


def test_nested_context_managers() -> None:
    """Test nested context managers work correctly."""
    with CorrelationContext.context("outer") as outer_id:
        assert outer_id == "outer"
        assert CorrelationContext.get() == "outer"

        with CorrelationContext.context("inner") as inner_id:
            assert inner_id == "inner"
            assert CorrelationContext.get() == "inner"

        assert CorrelationContext.get() == "outer"

    assert CorrelationContext.get() is None


def test_context_manager_exception_handling() -> None:
    """Test that context manager restores state even on exceptions."""
    original_id = "original"
    CorrelationContext.set(original_id)

    try:
        with CorrelationContext.context("temp"):
            assert CorrelationContext.get() == "temp"
            raise ValueError("Test exception")
    except ValueError:
        pass

    assert CorrelationContext.get() == original_id


def test_to_dict_with_id() -> None:
    """Test to_dict method when correlation ID is set."""
    test_id = "test-id"
    CorrelationContext.set(test_id)

    result = CorrelationContext.to_dict()
    assert result == {"correlation_id": test_id}


def test_to_dict_without_id() -> None:
    """Test to_dict method when no correlation ID is set."""
    CorrelationContext.clear()
    result = CorrelationContext.to_dict()
    assert result == {}


def test_thread_safety() -> None:
    """Test that CorrelationContext is thread-safe."""
    results = {}

    def worker(thread_id: int) -> None:
        correlation_id = f"thread-{thread_id}"
        CorrelationContext.set(correlation_id)

        import time

        time.sleep(0.01)
        results[thread_id] = CorrelationContext.get()

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]

    for thread in threads:
        thread.start()

    for thread in threads:
        thread.join()

    for i in range(10):
        assert results[i] == f"thread-{i}"


def test_creates_logger_adapter() -> None:
    """Test that get_correlation_adapter creates a LoggerAdapter."""
    from logging import LoggerAdapter

    base_logger = logging.getLogger("test")
    adapter = get_correlation_adapter(base_logger)

    assert isinstance(adapter, LoggerAdapter)
    assert adapter.logger is base_logger


def test_adapter_adds_correlation_id() -> None:
    """Test that adapter adds correlation ID to log messages."""
    base_logger = logging.getLogger("test")
    adapter = get_correlation_adapter(base_logger)

    CorrelationContext.set("test-correlation")

    msg, kwargs = adapter.process("Test message", {})

    assert msg == "Test message"
    assert "extra" in kwargs
    assert kwargs["extra"]["correlation_id"] == "test-correlation"


def test_adapter_without_correlation_id() -> None:
    """Test adapter behavior when no correlation ID is set."""
    base_logger = logging.getLogger("test")
    adapter = get_correlation_adapter(base_logger)

    CorrelationContext.clear()

    msg, kwargs = adapter.process("Test message", {})

    assert msg == "Test message"

    extra = kwargs.get("extra", {})
    assert "correlation_id" not in extra


def test_adapter_preserves_existing_extra() -> None:
    """Test that adapter preserves existing extra fields."""
    base_logger = logging.getLogger("test")
    adapter = get_correlation_adapter(base_logger)

    CorrelationContext.set("test-id")

    existing_extra = {"user_id": 123, "action": "login"}
    msg, kwargs = adapter.process("Test message", {"extra": existing_extra})

    assert msg == "Test message"
    assert "extra" in kwargs

    extra = kwargs["extra"]
    assert extra["user_id"] == 123
    assert extra["action"] == "login"
    assert extra["correlation_id"] == "test-id"


def test_adapter_with_empty_extra() -> None:
    """Test adapter when extra is initially empty dict."""
    base_logger = logging.getLogger("test")
    adapter = get_correlation_adapter(base_logger)

    CorrelationContext.set("test-id")

    _msg, kwargs = adapter.process("Test message", {"extra": {}})

    assert kwargs["extra"]["correlation_id"] == "test-id"


def test_database_operation_simulation() -> None:
    """Test correlation tracking in simulated database operations."""

    def simulate_db_query(query: str) -> dict[str, Any]:
        """Simulate a database query with correlation logging."""
        correlation_id = CorrelationContext.get()
        return {"query": query, "correlation_id": correlation_id, "result": "success"}

    with CorrelationContext.context() as correlation_id:
        result1 = simulate_db_query("SELECT * FROM users")
        result2 = simulate_db_query("SELECT * FROM orders")

        assert result1["correlation_id"] == correlation_id
        assert result2["correlation_id"] == correlation_id
        assert result1["correlation_id"] == result2["correlation_id"]


def test_nested_operation_contexts() -> None:
    """Test nested operations maintain proper correlation context."""
    results = []

    def operation(name: str) -> None:
        results.append({"operation": name, "correlation_id": CorrelationContext.get()})

    with CorrelationContext.context("request-123") as outer_id:
        operation("outer-start")

        with CorrelationContext.context("sub-operation-456") as inner_id:
            operation("inner")
            assert inner_id != outer_id

        operation("outer-end")

    assert len(results) == 3
    assert results[0]["correlation_id"] == "request-123"
    assert results[1]["correlation_id"] == "sub-operation-456"
    assert results[2]["correlation_id"] == "request-123"


async def test_async_context_preservation() -> None:
    """Test that correlation context is preserved across async operations."""

    async def async_operation(delay: float) -> str:
        await asyncio.sleep(delay)
        return CorrelationContext.get() or "no-id"

    with CorrelationContext.context("async-test") as correlation_id:
        tasks = [async_operation(0.01), async_operation(0.02), async_operation(0.005)]

        results = await asyncio.gather(*tasks)

        assert all(result == correlation_id for result in results)


def test_logging_integration() -> None:
    """Test integration with actual logging system."""
    import io
    import logging

    logger = logging.getLogger("test_correlation")
    logger.setLevel(logging.INFO)

    log_stream = io.StringIO()
    handler = logging.StreamHandler(log_stream)
    logger.addHandler(handler)

    correlation_adapter = get_correlation_adapter(logger)

    try:
        with CorrelationContext.context("integration-test"):
            correlation_adapter.info("Test message with correlation")

        log_output = log_stream.getvalue()
        assert len(log_output) > 0

    finally:
        logger.removeHandler(handler)


def test_concurrent_contexts() -> None:
    """Test concurrent correlation contexts don't interfere."""
    import concurrent.futures

    def worker_with_context(worker_id: int) -> tuple[int, str | None]:
        correlation_id = f"worker-{worker_id}"
        with CorrelationContext.context(correlation_id):
            import time

            time.sleep(0.01)
            return worker_id, CorrelationContext.get()

    with concurrent.futures.ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(worker_with_context, i) for i in range(10)]
        results = [future.result() for future in futures]

    for worker_id, correlation_id in results:
        assert correlation_id == f"worker-{worker_id}"


def test_context_with_none_id_generates_uuid() -> None:
    """Test that passing None to context generates a UUID."""
    with CorrelationContext.context(None) as correlation_id:
        assert correlation_id is not None
        uuid.UUID(correlation_id)


def test_multiple_clear_calls() -> None:
    """Test that multiple clear calls don't cause issues."""
    CorrelationContext.set("test")
    CorrelationContext.clear()
    CorrelationContext.clear()
    CorrelationContext.clear()

    assert CorrelationContext.get() is None


def test_context_manager_with_empty_string() -> None:
    """Test context manager with empty string ID."""
    with CorrelationContext.context("") as correlation_id:
        assert correlation_id == ""
        assert CorrelationContext.get() == ""


def test_to_dict_consistency() -> None:
    """Test that to_dict is consistent with get."""

    CorrelationContext.clear()
    assert CorrelationContext.get() is None
    assert CorrelationContext.to_dict() == {}

    test_id = "consistency-test"
    CorrelationContext.set(test_id)
    assert CorrelationContext.get() == test_id
    assert CorrelationContext.to_dict() == {"correlation_id": test_id}


def test_context_var_isolation() -> None:
    """Test that context variables provide proper isolation."""

    def check_isolation() -> str | None:
        return CorrelationContext.get()

    CorrelationContext.set("main-thread")
    assert CorrelationContext.get() == "main-thread"

    result_container = []

    def thread_worker() -> None:
        result_container.append(check_isolation())

    thread = threading.Thread(target=thread_worker)
    thread.start()
    thread.join()

    assert result_container[0] is None

    assert CorrelationContext.get() == "main-thread"


@pytest.mark.parametrize(
    "test_id",
    [
        "simple-id",
        "complex-id-with-many-parts",
        "id_with_underscores",
        "123-numeric-id",
        "special!@#$%^",
        "unicode-café-test",
    ],
)
def test_various_correlation_id_formats(test_id: str) -> None:
    """Test that various correlation ID formats are handled correctly."""
    CorrelationContext.clear()

    with CorrelationContext.context(test_id) as context_id:
        assert context_id == test_id
        assert CorrelationContext.get() == test_id

        assert CorrelationContext.to_dict() == {"correlation_id": test_id}

    assert CorrelationContext.get() is None


def test_generate_produces_valid_uuids() -> None:
    """Test that generate method consistently produces valid UUIDs."""
    for _ in range(100):
        correlation_id = CorrelationContext.generate()
        assert isinstance(correlation_id, str)

        parsed_uuid = uuid.UUID(correlation_id)
        assert str(parsed_uuid) == correlation_id


def test_correlation_context_function_is_public() -> None:
    """correlation_context is a public helper that manages correlation IDs."""
    import sqlspec.utils.correlation as correlation_module

    assert "correlation_context" in correlation_module.__all__
    assert hasattr(correlation_module, "correlation_context")
    with correlation_context("request-id") as correlation_id:
        assert correlation_id == "request-id"
        assert CorrelationContext.get() == "request-id"
    assert CorrelationContext.get() is None


def test_correlation_context_with_generated_id() -> None:
    """correlation_context generates a UUID when called with no ID."""
    with correlation_context() as correlation_id:
        assert isinstance(correlation_id, str)
        assert len(correlation_id) > 0
        assert CorrelationContext.get() == correlation_id
        uuid.UUID(correlation_id)
    assert CorrelationContext.get() is None


def test_correlation_scope_reentry_raises() -> None:
    """Entering an already-active CorrelationScope raises RuntimeError and keeps outer state."""
    scope = CorrelationContext.context("outer-scope")
    with scope as active_id:
        assert active_id == "outer-scope"
        assert CorrelationContext.get() == "outer-scope"
        with pytest.raises(RuntimeError, match="already active"), scope:
            pass
    assert CorrelationContext.get() is None


@requires_patchable_internals
def test_correlation_scope_defers_generation(monkeypatch: pytest.MonkeyPatch) -> None:
    """CorrelationContext.context() defers UUID generation until __enter__."""
    calls: list[int] = []
    real_generate = CorrelationContext.generate

    def fake_generate() -> str:
        calls.append(1)
        return real_generate()

    monkeypatch.setattr(CorrelationContext, "generate", classmethod(lambda _cls: fake_generate()))
    scope = CorrelationContext.context()
    assert calls == []
    with scope as active_id:
        assert len(calls) == 1
        assert CorrelationContext.get() == active_id
    assert CorrelationContext.get() is None


def test_correlation_extractor_defaults_default_headers_tuple() -> None:
    """DEFAULT_HEADERS should contain expected correlation headers."""
    assert "x-request-id" in CorrelationExtractor.DEFAULT_HEADERS
    assert "x-correlation-id" in CorrelationExtractor.DEFAULT_HEADERS
    assert "traceparent" in CorrelationExtractor.DEFAULT_HEADERS
    assert "x-cloud-trace-context" in CorrelationExtractor.DEFAULT_HEADERS
    assert "x-amzn-trace-id" in CorrelationExtractor.DEFAULT_HEADERS
    assert "x-b3-traceid" in CorrelationExtractor.DEFAULT_HEADERS


def test_correlation_extractor_defaults_default_max_length() -> None:
    """Default max_length should be 128 characters."""
    extractor = CorrelationExtractor()
    long_value = "a" * 200
    headers = {"x-request-id": long_value}
    result = extractor.extract(lambda h: headers.get(h))
    assert len(result) == 128


def test_correlation_extractor_extraction_extracts_primary_header() -> None:
    """Should extract value from primary header."""
    extractor = CorrelationExtractor(primary_header="x-custom-id")
    headers = {"x-custom-id": "custom-123", "x-request-id": "request-456"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "custom-123"


def test_correlation_extractor_extraction_extracts_from_default_headers_in_order() -> None:
    """Should try headers in priority order."""
    extractor = CorrelationExtractor()
    headers = {"x-correlation-id": "corr-123"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "corr-123"


def test_correlation_extractor_extraction_extracts_traceparent_header() -> None:
    """Should extract from W3C traceparent header."""
    extractor = CorrelationExtractor()
    headers = {"traceparent": "00-trace123-span456-01"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "00-trace123-span456-01"


def test_correlation_extractor_extraction_extracts_cloud_trace_context() -> None:
    """Should extract from GCP x-cloud-trace-context header."""
    extractor = CorrelationExtractor()
    headers = {"x-cloud-trace-context": "trace123/span456;o=1"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "trace123/span456;o=1"


def test_correlation_extractor_extraction_extracts_amzn_trace_id() -> None:
    """Should extract from AWS x-amzn-trace-id header."""
    extractor = CorrelationExtractor()
    headers = {"x-amzn-trace-id": "Root=1-abc-def;Parent=xyz"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "Root=1-abc-def;Parent=xyz"


def test_correlation_extractor_extraction_extracts_b3_traceid() -> None:
    """Should extract from Zipkin x-b3-traceid header."""
    extractor = CorrelationExtractor()
    headers = {"x-b3-traceid": "b3trace123"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "b3trace123"


def test_correlation_extractor_extraction_additional_headers_are_checked() -> None:
    """Should check additional_headers when provided."""
    extractor = CorrelationExtractor(additional_headers=("x-my-custom-header",))
    headers = {"x-my-custom-header": "my-custom-value"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "my-custom-value"


def test_correlation_extractor_extraction_primary_header_takes_precedence() -> None:
    """Primary header should take precedence over defaults."""
    extractor = CorrelationExtractor(primary_header="x-primary")
    headers = {"x-primary": "primary-val", "x-request-id": "request-val"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "primary-val"


def test_correlation_extractor_extraction_disabling_auto_trace_headers() -> None:
    """Should not check default trace headers when auto_trace_headers=False."""
    extractor = CorrelationExtractor(auto_trace_headers=False)
    headers = {"x-amzn-trace-id": "aws-trace-123"}
    result = extractor.extract(lambda h: headers.get(h))
    assert result != "aws-trace-123"
    assert len(result) == 36


def test_correlation_extractor_sanitization_strips_whitespace() -> None:
    """Should strip leading/trailing whitespace."""
    extractor = CorrelationExtractor()
    headers = {"x-request-id": "  trimmed-value  "}
    result = extractor.extract(lambda h: headers.get(h))
    assert result == "trimmed-value"


def test_correlation_extractor_sanitization_truncates_long_values() -> None:
    """Should truncate values exceeding max_length."""
    extractor = CorrelationExtractor(max_length=10)
    headers = {"x-request-id": "this-is-a-very-long-correlation-id"}
    result = extractor.extract(lambda h: headers.get(h))
    assert len(result) == 10
    assert result == "this-is-a-"


def test_correlation_extractor_sanitization_custom_max_length() -> None:
    """Should respect custom max_length parameter."""
    extractor = CorrelationExtractor(max_length=50)
    long_value = "x" * 100
    headers = {"x-request-id": long_value}
    result = extractor.extract(lambda h: headers.get(h))
    assert len(result) == 50


def test_correlation_extractor_sanitization_empty_value_triggers_fallback() -> None:
    """Empty values should trigger UUID fallback."""
    extractor = CorrelationExtractor()
    headers = {"x-request-id": "   "}
    result = extractor.extract(lambda h: headers.get(h))
    assert len(result) == 36


def test_correlation_extractor_fallback_generates_uuid_when_no_headers_present() -> None:
    """Should generate UUID when no correlation headers found."""
    extractor = CorrelationExtractor()
    result = extractor.extract(lambda h: None)
    assert len(result) == 36
    assert result.count("-") == 4


def test_correlation_extractor_fallback_generated_uuid_is_valid_format() -> None:
    """Generated fallback should be valid UUID format."""
    extractor = CorrelationExtractor()
    result = extractor.extract(lambda h: None)
    parts = result.split("-")
    assert len(parts) == 5
    assert len(parts[0]) == 8
    assert len(parts[1]) == 4
    assert len(parts[2]) == 4
    assert len(parts[3]) == 4
    assert len(parts[4]) == 12


def test_correlation_extractor_fallback_each_extraction_generates_unique_uuid() -> None:
    """Each fallback extraction should generate unique UUID."""
    extractor = CorrelationExtractor()
    results = {extractor.extract(lambda h: None) for _ in range(10)}
    assert len(results) == 10


def test_correlation_extractor_equality_repr() -> None:
    """Should have informative repr."""
    extractor = CorrelationExtractor(primary_header="x-custom", max_length=64)
    repr_str = repr(extractor)
    assert "CorrelationExtractor" in repr_str
    assert "x-custom" in repr_str


def test_correlation_extractor_equality_equality_same_config() -> None:
    """Extractors with same config should be equal."""
    extractor1 = CorrelationExtractor(primary_header="x-test", max_length=100)
    extractor2 = CorrelationExtractor(primary_header="x-test", max_length=100)
    assert extractor1 == extractor2


def test_correlation_extractor_equality_equality_different_config() -> None:
    """Extractors with different config should not be equal."""
    extractor1 = CorrelationExtractor(primary_header="x-test")
    extractor2 = CorrelationExtractor(primary_header="x-other")
    assert extractor1 != extractor2


def test_correlation_extractor_equality_equality_different_type() -> None:
    """Comparison with non-CorrelationExtractor should return NotImplemented."""
    extractor = CorrelationExtractor()
    assert extractor.__eq__("not an extractor") is NotImplemented


def test_correlation_extractor_equality_hash_is_supported() -> None:
    """CorrelationExtractor should be hashable (immutable after init)."""
    extractor = CorrelationExtractor()
    h = hash(extractor)
    assert isinstance(h, int)


@pytest.mark.parametrize(
    "valid_value",
    [
        "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
        "105445aa7843bc8bf206b12000100000/1;o=1",
        "Root=1-5759e988-bd862e3fe1be46a994272793;Parent=53995c3f42cd8ad8;Sampled=1",
        "req_123:abc.def+45/6",
    ],
)
def test_correlation_extractor_preserves_standard_trace_headers(valid_value: str) -> None:
    """W3C, Cloud Trace, and AWS X-Ray trace formats pass allowlist validation unchanged."""
    extractor = CorrelationExtractor()
    headers = {"traceparent": valid_value}
    assert extractor.extract(headers.get) == valid_value


def test_correlation_extractor_truncates_at_line_break() -> None:
    """Values containing CR or LF are truncated before the first line break."""
    extractor = CorrelationExtractor()
    headers = {"x-request-id": "abc\r\nX-Other: 1"}
    assert extractor.extract(headers.get) == "abc"


@pytest.mark.parametrize("invalid_value", ["abc';--", "a b", "foo\xe9", "\r\nleading-newline"])
def test_correlation_extractor_falls_through_on_disallowed_characters(invalid_value: str) -> None:
    """Invalid characters advance to the next configured header or fall back to a generated UUID."""
    extractor = CorrelationExtractor()
    with_fallback = {"x-request-id": invalid_value, "x-correlation-id": "fallback-id-123"}
    assert extractor.extract(with_fallback.get) == "fallback-id-123"

    only_invalid = {"x-request-id": invalid_value}
    generated = extractor.extract(only_invalid.get)
    assert str(uuid.UUID(generated)) == generated
