"""Flask configuration state management."""

import inspect
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any, Literal, final

from mypy_extensions import mypyc_attr

from sqlspec.config import DatabaseConfigProtocol
from sqlspec.exceptions import ImproperConfigurationError, with_cause
from sqlspec.extensions._web_common import (
    build_tenant_receipt_keys,
    has_tenant_strategy,
    should_auto_begin_on_write,
    should_commit_status,
    uses_request_routing,
    validate_commit_rollback_overlap,
)
from sqlspec.utils.routing import validate_routing_middleware_settings
from sqlspec.utils.tenant._context import TenantExtractorValue

__all__ = ("FlaskConfigState",)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
@dataclass(slots=True)
class FlaskConfigState:
    """Internal state for each database configuration in Flask extension.

    Holds configuration, state keys, commit settings, and transaction logic.
    """

    config: DatabaseConfigProtocol[Any, Any, Any]
    connection_key: str
    session_key: str
    commit_mode: Literal["manual", "autocommit", "autocommit_include_redirect"]
    extra_commit_statuses: set[int] | None
    extra_rollback_statuses: set[int] | None
    is_async: bool
    disable_di: bool
    tenant_extractor: Callable[..., TenantExtractorValue] | None = None
    tenant_receipt_keys: tuple[str, ...] = field(default=(), init=False, repr=False, compare=False)
    extractor_takes_request: bool = field(default=False, init=False)
    enable_correlation_middleware: bool = True
    correlation_header: str = "x-request-id"
    correlation_headers: tuple[str, ...] | None = None
    auto_trace_headers: bool = True
    enable_sqlcommenter_middleware: bool = True
    replica_session_key: str = "db_replica_session"
    replica_connection_key: str = "db_replica_connection"
    routing_session_key: str | None = None
    default_routing_mode: str = "auto"
    enable_routing_middleware: bool = True
    routing_header: str | None = None
    primary_pin_cookie: str | None = None
    primary_pin_secret: str | bytes | None = field(default=None, repr=False)
    auto_begin_on_write: bool = field(default=False, init=False, repr=False, compare=False)
    has_tenant_strategy: bool = field(default=False, init=False, repr=False, compare=False)
    uses_request_routing: bool = field(default=False, init=False, repr=False, compare=False)
    session_cache_key: str = field(default="", init=False, repr=False, compare=False)
    portal_session_key: str = field(default="", init=False, repr=False, compare=False)
    connection_ctx_key: str = field(default="", init=False, repr=False, compare=False)
    tenant_payload_key: str = field(default="", init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        """Validate status configuration and precompute derived request state."""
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
        bind_key = getattr(self.config, "bind_key", None)
        receipt_inputs = (
            (self.session_key, self.connection_key, bind_key)
            if isinstance(bind_key, str) and bind_key
            else (self.session_key, self.connection_key)
        )
        self.tenant_receipt_keys = build_tenant_receipt_keys(receipt_inputs)
        self.auto_begin_on_write = should_auto_begin_on_write(self.config, self.commit_mode)
        self.has_tenant_strategy = has_tenant_strategy(self.config)
        self.uses_request_routing = uses_request_routing(self)
        self.session_cache_key = f"sqlspec_session_cache_{self.session_key}"
        self.portal_session_key = f"sqlspec_portal_session_{self.session_key}"
        self.connection_ctx_key = f"{self.connection_key}_ctx"
        self.tenant_payload_key = f"{self.connection_key}_tenant_payload"
        validate_commit_rollback_overlap(self.extra_commit_statuses, self.extra_rollback_statuses)
        self._validate_tenant_extractor()

    def should_commit(self, status_code: int) -> bool:
        """Determine if HTTP status code should trigger commit.

        Args:
            status_code: HTTP response status code.

        Returns:
            True if status should trigger commit, False otherwise.
        """
        return should_commit_status(
            status_code, self.commit_mode, self.extra_commit_statuses, self.extra_rollback_statuses
        )

    def should_rollback(self, status_code: int) -> bool:
        """Determine if HTTP status code should trigger rollback.

        Manual mode always rolls back uncommitted handler work, and autocommit
        modes roll back any status code that does not trigger a commit.

        Args:
            status_code: HTTP response status code.

        Returns:
            True if status should trigger rollback, False otherwise.
        """
        return not self.should_commit(status_code)

    def _validate_tenant_extractor(self) -> None:
        if self.tenant_extractor is None:
            return
        if not callable(self.tenant_extractor):
            msg = "Flask tenant_extractor must be callable"
            raise ImproperConfigurationError(msg)
        if inspect.iscoroutinefunction(self.tenant_extractor) or (
            not inspect.isroutine(self.tenant_extractor)
            and inspect.iscoroutinefunction(type(self.tenant_extractor).__call__)
        ):
            msg = "Flask tenant_extractor must be a synchronous callable"
            raise ImproperConfigurationError(msg)
        extractor_signature = inspect.signature(self.tenant_extractor)
        try:
            extractor_signature.bind()
        except TypeError:
            try:
                extractor_signature.bind(object())
            except TypeError as exc:
                msg = "Flask tenant_extractor must accept zero arguments or one request"
                raise with_cause(ImproperConfigurationError(msg), exc) from exc
            self.extractor_takes_request = True
