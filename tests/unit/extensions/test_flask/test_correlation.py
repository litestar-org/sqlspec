"""Tests for Flask correlation ID handling."""

from typing import Any

import pytest

pytest.importorskip("flask")
from flask import Flask, g

from sqlspec import SQLSpec
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.extensions.flask import SQLSpecPlugin
from sqlspec.utils.correlation import CorrelationContext


def test_flask_correlation_extraction_extracts_correlation_from_header() -> None:
    """Should extract correlation ID from x-request-id header."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"flask": {"enable_correlation_middleware": True}}
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[str | None] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(getattr(g, "correlation_id", None))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-request-id": "flask-corr-123"})
        assert response.status_code == 200
        assert seen_correlation_id[0] == "flask-corr-123"


def test_flask_correlation_extraction_extracts_from_custom_header() -> None:
    """Should extract from custom correlation header."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={
            "flask": {"enable_correlation_middleware": True, "correlation_header": "x-custom-correlation"}
        },
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[str | None] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(getattr(g, "correlation_id", None))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-custom-correlation": "custom-123"})
        assert response.status_code == 200
        assert seen_correlation_id[0] == "custom-123"


def test_flask_correlation_extraction_generates_uuid_when_no_header() -> None:
    """Should generate UUID when no correlation header present."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"flask": {"enable_correlation_middleware": True}}
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[str | None] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(getattr(g, "correlation_id", None))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test")
        assert response.status_code == 200
        assert seen_correlation_id[0] is not None
        assert len(seen_correlation_id[0]) == 36


def test_flask_correlation_response_header_includes_correlation_in_response() -> None:
    """Should include X-Correlation-ID in response headers."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"flask": {"enable_correlation_middleware": True}}
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)

    @app.route("/test")
    def test_endpoint() -> str:
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-request-id": "response-corr-123"})
        assert response.headers.get("X-Correlation-ID") == "response-corr-123"


def test_flask_correlation_context_sets_correlation_context() -> None:
    """Should set CorrelationContext during request."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"flask": {"enable_correlation_middleware": True}}
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_context: list[str | None] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_context.append(CorrelationContext.get())
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-request-id": "context-test-123"})
        assert response.status_code == 200
        assert seen_context[0] == "context-test-123"


def test_flask_correlation_context_clears_correlation_context_after_request() -> None:
    """Should clear CorrelationContext after request completes."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"flask": {"enable_correlation_middleware": True}}
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)

    @app.route("/test")
    def test_endpoint() -> str:
        return "OK"

    with app.test_client() as client:
        client.get("/test", headers={"x-request-id": "cleared-test-123"})
        assert CorrelationContext.get() is None


def test_flask_correlation_disabled_no_correlation_when_disabled() -> None:
    """Should not set correlation ID when middleware disabled."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"}, extension_config={"flask": {"enable_correlation_middleware": False}}
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[bool] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(hasattr(g, "correlation_id"))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-request-id": "disabled-test-123"})
        assert response.status_code == 200
        assert seen_correlation_id[0] is False


def test_flask_correlation_is_enabled_by_default() -> None:
    """Correlation middleware is enabled by default, matching the other framework extensions."""
    sqlspec = SQLSpec()
    config = SqliteConfig(connection_config={"database": ":memory:"})
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[bool] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(hasattr(g, "correlation_id"))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-request-id": "default-test-123"})
        assert response.status_code == 200
        assert seen_correlation_id[0] is True


def test_flask_correlation_trace_headers_extracts_traceparent() -> None:
    """Should extract from W3C traceparent header."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"enable_correlation_middleware": True, "auto_trace_headers": True}},
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[str | None] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(getattr(g, "correlation_id", None))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"traceparent": "00-trace-span-01"})
        assert response.status_code == 200
        assert seen_correlation_id[0] == "00-trace-span-01"


def test_flask_correlation_trace_headers_disable_auto_trace_headers() -> None:
    """Should not check trace headers when disabled."""
    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"enable_correlation_middleware": True, "auto_trace_headers": False}},
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)
    seen_correlation_id: list[str | None] = []

    @app.route("/test")
    def test_endpoint() -> str:
        seen_correlation_id.append(getattr(g, "correlation_id", None))
        return "OK"

    with app.test_client() as client:
        response = client.get("/test", headers={"x-amzn-trace-id": "aws-trace-123"})
        assert response.status_code == 200
        assert seen_correlation_id[0] != "aws-trace-123"
        assert len(seen_correlation_id[0] or "") == 36


def test_flask_restores_outer_correlation_and_sqlcommenter_contexts() -> None:
    """Flask restores pre-existing CorrelationContext and SQLCommenterContext after request teardown."""
    from sqlspec.core.sqlcommenter import SQLCommenterContext

    sqlspec = SQLSpec()
    config = SqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"enable_correlation_middleware": True, "enable_sqlcommenter_middleware": True}},
    )
    sqlspec.add_config(config)
    app = Flask(__name__)
    SQLSpecPlugin(sqlspec, app)

    @app.route("/nested")
    def nested_endpoint() -> str:
        return "OK"

    outer_commenter = {"framework": "outer"}
    CorrelationContext.set("outer-corr-id")
    SQLCommenterContext.set(outer_commenter)
    try:
        with app.test_client() as client:
            resp = client.get("/nested", headers={"x-request-id": "inner-corr-id"})
            assert resp.status_code == 200
        assert CorrelationContext.get() == "outer-corr-id"
        assert SQLCommenterContext.get() is outer_commenter
    finally:
        CorrelationContext.clear()
        SQLCommenterContext.set(None)


def test_flask_init_app_unwinds_opened_pools_on_failure() -> None:
    """Flask init_app closes already-opened pools when a later config fails pool creation."""
    events: list[str] = []

    class _FirstConfig(SqliteConfig):
        def create_pool(self) -> Any:
            events.append("open-1")
            return object()

        def close_pool(self) -> None:
            events.append("close-1")

    class _SecondConfig(SqliteConfig):
        def create_pool(self) -> Any:
            events.append("open-2")
            msg = "flask pool failed"
            raise RuntimeError(msg)

    first = _FirstConfig(
        bind_key="first",
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"session_key": "s1", "connection_key": "c1"}},
    )
    second = _SecondConfig(
        bind_key="second",
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"session_key": "s2", "connection_key": "c2"}},
    )
    app = Flask(__name__)
    with pytest.raises(RuntimeError, match="flask pool failed"):
        SQLSpecPlugin([first, second], app)
    assert events == ["open-1", "open-2", "close-1"]


def test_flask_streamed_response_finalizes_lazy_connection_and_propagates_exc_info() -> None:
    """Flask installs stream finalizer for lazy connections and propagates generator exceptions to __exit__."""
    from collections.abc import Generator
    from contextlib import contextmanager

    from flask import Response, stream_with_context

    exit_types: list[type[BaseException] | None] = []
    rollbacks = 0

    class _FakeConn:
        def commit(self) -> None:
            msg = "should not commit on generator failure"
            raise AssertionError(msg)

        def rollback(self) -> None:
            nonlocal rollbacks
            rollbacks += 1

        def close(self) -> None:
            return None

    class _LazyTrackingConfig(SqliteConfig):
        @contextmanager
        def provide_connection(self, *_args: Any, **_kwargs: Any) -> Generator[Any, None, None]:
            try:
                yield _FakeConn()
            except BaseException as exc:
                exit_types.append(type(exc))
                raise
            else:
                exit_types.append(None)

    config = _LazyTrackingConfig(connection_config={"database": ":memory:"})
    app = Flask(__name__)
    plugin = SQLSpecPlugin(config, app)

    @app.route("/lazy-stream-fail")
    def lazy_stream_fail() -> Response:
        def generate() -> Generator[str, None, None]:
            plugin.get_connection()
            yield "part1"
            msg = "stream boom"
            raise RuntimeError(msg)

        return Response(stream_with_context(generate()), mimetype="text/plain")

    try:
        resp = app.test_client().get("/lazy-stream-fail", buffered=False)
        with pytest.raises(RuntimeError, match="stream boom"):
            list(resp.response)
        resp.close()
        assert rollbacks == 1
        assert exit_types == [RuntimeError]
    finally:
        plugin.shutdown()


def test_flask_streamed_response_commits_lazy_session_on_completion() -> None:
    """Flask commits lazily-opened stream_with_context sessions on normal generator completion."""
    from collections.abc import Generator
    from contextlib import contextmanager

    from flask import Response, stream_with_context

    exit_types: list[type[BaseException] | None] = []
    commits = 0
    rollbacks = 0

    class _FakeConn:
        def commit(self) -> None:
            nonlocal commits
            commits += 1

        def rollback(self) -> None:
            nonlocal rollbacks
            rollbacks += 1

        def close(self) -> None:
            return None

    class _LazyTrackingConfig(SqliteConfig):
        @contextmanager
        def provide_connection(self, *_args: Any, **_kwargs: Any) -> Generator[Any, None, None]:
            try:
                yield _FakeConn()
            except BaseException as exc:
                exit_types.append(type(exc))
                raise
            else:
                exit_types.append(None)

    config = _LazyTrackingConfig(connection_config={"database": ":memory:"})
    app = Flask(__name__)
    plugin = SQLSpecPlugin(config, app)

    @app.route("/lazy-stream-ok")
    def lazy_stream_ok() -> Response:
        def generate() -> Generator[str, None, None]:
            plugin.get_connection()
            yield "part1"
            yield "part2"

        return Response(stream_with_context(generate()), mimetype="text/plain")

    try:
        resp = app.test_client().get("/lazy-stream-ok", buffered=False)
        body = b"".join(resp.iter_encoded())
        resp.close()
        assert body == b"part1part2"
        assert commits == 1
        assert rollbacks == 0
        assert exit_types == [None]
    finally:
        plugin.shutdown()


def test_flask_after_request_rolls_back_remaining_configs_after_commit_failure() -> None:
    """When an earlier config's commit fails in Flask _after_request_handler, remaining configs roll back."""
    events: list[str] = []

    class _Conn:
        def __init__(self, name: str, *, fail_commit: bool = False) -> None:
            self._name = name
            self._fail_commit = fail_commit

        def commit(self) -> None:
            events.append(f"commit:{self._name}")
            if self._fail_commit:
                msg = f"commit failed:{self._name}"
                raise RuntimeError(msg)

        def rollback(self) -> None:
            events.append(f"rollback:{self._name}")

        def close(self) -> None:
            return None

    first = SqliteConfig(
        bind_key="first",
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"session_key": "s1", "connection_key": "c1"}},
    )
    second = SqliteConfig(
        bind_key="second",
        connection_config={"database": ":memory:"},
        extension_config={"flask": {"session_key": "s2", "connection_key": "c2"}},
    )
    app = Flask(__name__)
    plugin = SQLSpecPlugin([first, second], app)
    try:
        with app.test_request_context("/"):
            setattr(g, "c1", _Conn("first", fail_commit=True))
            setattr(g, "c2", _Conn("second"))
            response = app.response_class("ok", status=200)
            with pytest.raises(RuntimeError, match="commit failed:first"):
                plugin._after_request_handler(response)
        assert events == ["commit:first", "rollback:first", "rollback:second"]
    finally:
        plugin.shutdown()
