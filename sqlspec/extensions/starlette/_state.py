"""Internal configuration state models for the Starlette SQLSpec extension."""

from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal, final

from mypy_extensions import mypyc_attr

from sqlspec.config import DatabaseConfigProtocol
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions._web_common import (
    build_tenant_receipt_keys,
    has_tenant_strategy,
    should_auto_begin_on_write,
    should_commit_status,
    uses_request_routing,
    validate_commit_rollback_overlap,
)
from sqlspec.utils.routing import validate_routing_middleware_settings

__all__ = ("CommitMode", "SQLSpecConfigState")

CommitMode = Literal["manual", "autocommit", "autocommit_include_redirect"]


@final
@mypyc_attr(allow_interpreted_subclasses=False)
@dataclass(slots=True)
class SQLSpecConfigState:
    """Internal state for each database configuration.

    Tracks all configuration parameters needed for middleware and session management.
    """

    config: DatabaseConfigProtocol[Any, Any, Any]
    connection_key: str
    pool_key: str
    session_key: str
    commit_mode: CommitMode
    extra_commit_statuses: set[int] | None
    extra_rollback_statuses: set[int] | None
    disable_di: bool
    enable_correlation_middleware: bool = True
    correlation_header: str = "x-request-id"
    correlation_headers: tuple[str, ...] | None = None
    auto_trace_headers: bool = True
    enable_sqlcommenter_middleware: bool = True
    sqlcommenter_framework: str = "starlette"
    tenant_extractor: Callable[[Any], Any] | None = None
    tenant_receipt_keys: tuple[str, ...] = field(default=(), init=False, repr=False, compare=False)
    replica_session_key: str = "db_replica_session"
    replica_connection_key: str = "db_replica_connection"
    replica_pool_key: str = "db_replica_pool"
    routing_session_key: str | None = None
    default_routing_mode: str = "auto"
    enable_routing_middleware: bool = True
    routing_header: str | None = None
    primary_pin_cookie: str | None = None
    primary_pin_secret: str | bytes | None = field(default=None, repr=False)
    routing_header_bytes: bytes | None = field(default=None, init=False, repr=False, compare=False)
    is_async: bool = field(default=False, init=False, repr=False, compare=False)
    auto_begin_on_write: bool = field(default=False, init=False, repr=False, compare=False)
    has_tenant_strategy: bool = field(default=False, init=False, repr=False, compare=False)
    uses_request_routing: bool = field(default=False, init=False, repr=False, compare=False)
    session_instance_key: str = field(default="", init=False, repr=False, compare=False)
    deferred_session_key: str = field(default="", init=False, repr=False, compare=False)
    deferred_connection_key: str = field(default="", init=False, repr=False, compare=False)
    response_completion_key: str = field(default="", init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        """Validate transaction status overrides and precompute derived request state."""
        enable_routing, normalized_header, normalized_cookie, normalized_secret = validate_routing_middleware_settings(
            enable_routing_middleware=self.enable_routing_middleware,
            routing_header=self.routing_header,
            primary_pin_cookie=self.primary_pin_cookie,
            primary_pin_secret=self.primary_pin_secret,
        )
        self.enable_routing_middleware = enable_routing
        self.routing_header = normalized_header
        self.primary_pin_cookie = normalized_cookie
        self.primary_pin_secret = normalized_secret
        self.routing_header_bytes = normalized_header.lower().encode("ascii") if normalized_header is not None else None
        bind_key = getattr(self.config, "bind_key", None)
        receipt_inputs = (
            (self.session_key, self.connection_key, bind_key)
            if isinstance(bind_key, str) and bind_key
            else (self.session_key, self.connection_key)
        )
        self.tenant_receipt_keys = build_tenant_receipt_keys(receipt_inputs)
        self.is_async = bool(getattr(self.config, "is_async", False))
        self.auto_begin_on_write = should_auto_begin_on_write(self.config, self.commit_mode)
        self.has_tenant_strategy = has_tenant_strategy(self.config)
        self.uses_request_routing = uses_request_routing(self)
        self.session_instance_key = f"{self.session_key}_instance"
        self.deferred_session_key = f"{self.session_key}_deferred"
        self.deferred_connection_key = f"sqlspec_pending_connection_{self.connection_key}"
        self.response_completion_key = f"sqlspec_response_owner_{self.connection_key}"
        if self.tenant_extractor is not None and not callable(self.tenant_extractor):
            msg = "tenant_extractor must be callable"
            raise ImproperConfigurationError(msg)
        validate_commit_rollback_overlap(self.extra_commit_statuses, self.extra_rollback_statuses)

    def should_commit(self, status_code: int) -> bool:
        """Return whether a response status should trigger a commit."""
        return should_commit_status(
            status_code, self.commit_mode, self.extra_commit_statuses, self.extra_rollback_statuses
        )

    def should_rollback(self, status_code: int) -> bool:
        """Return whether a response status should trigger a rollback."""
        return not self.should_commit(status_code)
