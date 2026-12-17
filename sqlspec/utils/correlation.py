"""Correlation ID tracking and HTTP header extraction for distributed tracing.

This module provides context-aware tracking and configurable header extraction
for correlation IDs across database operations and web frameworks.
"""

import re
from collections.abc import MutableMapping
from contextvars import ContextVar
from logging import Logger, LoggerAdapter
from typing import TYPE_CHECKING, Any, ClassVar, Final, final

from mypy_extensions import mypyc_attr

from sqlspec.utils.text import sanitize_single_line
from sqlspec.utils.uuids import uuid4

if TYPE_CHECKING:
    from collections.abc import Callable
    from contextvars import Token

__all__ = (
    "CorrelationContext",
    "CorrelationExtractor",
    "CorrelationScope",
    "correlation_context",
    "get_correlation_adapter",
)

correlation_id_var: Final[ContextVar[str | None]] = ContextVar("sqlspec_correlation_id", default=None)
_CORRELATION_VALUE_PATTERN: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9._:/=;+-]+$")


class CorrelationContext:
    """Context manager for correlation ID tracking.

    This class provides a context-aware way to track correlation IDs
    across async and sync operations.
    """

    _correlation_id: ClassVar["ContextVar[str | None]"] = correlation_id_var

    @classmethod
    def get(cls) -> str | None:
        """Get the current correlation ID.

        Returns:
            The current correlation ID or None if not set.
        """
        return cls._correlation_id.get()

    @classmethod
    def set(cls, correlation_id: str | None) -> None:
        """Set the correlation ID.

        Args:
            correlation_id: The correlation ID to set.
        """
        cls._correlation_id.set(correlation_id)

    @classmethod
    def generate(cls) -> str:
        """Generate a new correlation ID.

        Returns:
            A new UUID-based correlation ID.
        """
        return str(uuid4())

    @classmethod
    def context(cls, correlation_id: str | None = None) -> "CorrelationScope":
        """Create a context manager for a correlation ID scope.

        Args:
            correlation_id: The correlation ID to use. If None, generates a new one.

        Returns:
            A context manager yielding the active correlation ID.
        """
        return CorrelationScope(correlation_id, cls._correlation_id)

    @classmethod
    def clear(cls) -> None:
        """Clear the current correlation ID."""
        cls.set(None)

    @classmethod
    def to_dict(cls) -> "dict[str, Any]":
        """Get correlation context as a dictionary.

        Returns:
            Dictionary with correlation_id key if set.
        """
        correlation_id = cls.get()
        return {"correlation_id": correlation_id} if correlation_id else {}


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class CorrelationExtractor:
    """Extracts correlation IDs from HTTP request headers.

    This class provides configurable header extraction with:
        - Configurable primary header (highest priority)
        - Additional custom headers (middle priority)
        - Standard trace context headers as fallbacks
        - Automatic UUID generation when no header found
        - Input sanitization (max length, whitespace trimming)

    The extractor follows a priority order: primary header first, then
    configured headers, then trace context fallbacks (if enabled).
    """

    __slots__ = ("_headers", "_max_length")

    DEFAULT_HEADERS: ClassVar[tuple[str, ...]] = (
        "x-request-id",
        "x-correlation-id",
        "traceparent",
        "x-cloud-trace-context",
        "x-amzn-trace-id",
        "x-b3-traceid",
        "x-client-trace-id",
        "grpc-trace-bin",
    )
    """Default trace context headers to check as fallbacks."""

    DEFAULT_MAX_LENGTH: ClassVar[int] = 128
    """Maximum length for single-line log-safe correlation identifiers."""

    def __init__(
        self,
        *,
        primary_header: str = "x-request-id",
        additional_headers: tuple[str, ...] | None = None,
        auto_trace_headers: bool = True,
        max_length: int | None = None,
    ) -> None:
        """Initialize the correlation extractor.

        Args:
            primary_header: The primary header to check first. Defaults to "x-request-id".
            additional_headers: Additional headers to check after the primary header.
            auto_trace_headers: If True, include standard trace context headers as fallbacks.
            max_length: Maximum length for correlation IDs. Defaults to 128.
        """
        headers: list[str] = [primary_header.lower()]

        if additional_headers:
            headers.extend(h.lower() for h in additional_headers)

        if auto_trace_headers:
            headers.extend(self.DEFAULT_HEADERS)

        self._headers = tuple(dict.fromkeys(headers))
        self._max_length = max_length if max_length is not None else self.DEFAULT_MAX_LENGTH

    def __repr__(self) -> str:
        return f"CorrelationExtractor(headers={self._headers!r}, max_length={self._max_length!r})"

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, CorrelationExtractor):
            return NotImplemented
        return self._headers == other._headers and self._max_length == other._max_length

    def __hash__(self) -> int:
        return hash((self._headers, self._max_length))

    @property
    def headers(self) -> tuple[str, ...]:
        """Get the ordered tuple of headers to check."""
        return self._headers

    @property
    def max_length(self) -> int:
        """Get the maximum correlation ID length."""
        return self._max_length

    def extract(self, get_header: "Callable[[str], str | None]") -> str:
        """Extract correlation ID from headers or generate a new one.

        Iterates through configured headers in priority order and returns
        the first non-empty value found. If no header contains a value,
        generates a new UUID.

        Args:
            get_header: A callable that takes a header name (lowercase) and
                returns the header value or None.

        Returns:
            The extracted or generated correlation ID.
        """
        for header in self._headers:
            value = get_header(header)
            if value:
                cleaned = sanitize_single_line(value, max_length=self._max_length, pattern=_CORRELATION_VALUE_PATTERN)
                if cleaned:
                    return cleaned

        return CorrelationContext.generate()


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class CorrelationScope:
    """Native context manager that binds and restores a correlation ID."""

    __slots__ = ("_correlation_id", "_token", "_var")

    def __init__(self, correlation_id: "str | None", var: "ContextVar[str | None]" = correlation_id_var) -> None:
        self._correlation_id = correlation_id
        self._var = var
        self._token: Token[str | None] | None = None

    def __enter__(self) -> str:
        if self._token is not None:
            msg = "Correlation scope is already active"
            raise RuntimeError(msg)
        correlation_id = self._correlation_id
        if correlation_id is None:
            correlation_id = CorrelationContext.generate()
        self._token = self._var.set(correlation_id)
        return correlation_id

    def __exit__(self, exc_type: object, exc_val: object, exc_tb: object) -> None:
        token = self._token
        self._token = None
        if token is not None:
            self._var.reset(token)


def correlation_context(correlation_id: "str | None" = None) -> CorrelationScope:
    """Convenience context manager for correlation ID tracking.

    Args:
        correlation_id: Optional correlation ID. If None, generates a new one.

    Returns:
        A context manager yielding the active correlation ID.

    Example:
        .. code-block:: python

            with correlation_context() as correlation_id:
                logger.info(
                    "Processing request",
                    extra={"correlation_id": correlation_id},
                )
    """
    return CorrelationScope(correlation_id)


def get_correlation_adapter(logger: Logger | LoggerAdapter) -> LoggerAdapter:  # pyright: ignore
    """Get a logger adapter that automatically includes correlation ID."""
    return _CorrelationAdapter(logger, {})


@mypyc_attr(allow_interpreted_subclasses=True)
class _CorrelationAdapter(LoggerAdapter):  # pyright: ignore
    """Logger adapter that adds correlation ID to all logs."""

    def process(self, msg: str, kwargs: MutableMapping[str, Any]) -> "tuple[str, dict[str, Any]]":
        """Add correlation ID to the log record."""
        raw_extra = kwargs.get("extra")
        extra: dict[str, Any] = dict(raw_extra) if isinstance(raw_extra, MutableMapping) else {}

        if correlation_id := CorrelationContext.get():
            extra["correlation_id"] = correlation_id

        kwargs["extra"] = extra
        return msg, dict(kwargs)
