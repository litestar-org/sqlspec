"""Request-scoped routing directives and framework-independent ASGI middleware."""

import hashlib
import hmac
import time
from collections.abc import Awaitable, Callable, Mapping, MutableMapping
from contextvars import ContextVar, Token
from dataclasses import KW_ONLY, dataclass
from inspect import isawaitable
from math import isfinite
from types import MappingProxyType, TracebackType
from typing import Any, Final, Literal, TypeAlias, final

from mypy_extensions import mypyc_attr

from sqlspec.exceptions import ImproperConfigurationError, RoutingContextError
from sqlspec.utils.logging import get_logger

try:
    from librt.base64 import urlsafe_b64decode as _urlsafe_b64decode
    from librt.base64 import urlsafe_b64encode as _urlsafe_b64encode
except ImportError:
    from base64 import urlsafe_b64decode as _urlsafe_b64decode
    from base64 import urlsafe_b64encode as _urlsafe_b64encode

__all__ = (
    "DEFAULT_BIND_KEY",
    "RoutingContext",
    "RoutingContextPayload",
    "RoutingEntry",
    "RoutingMode",
    "RoutingScope",
    "SQLSpecRoutingMiddleware",
    "apply_request_routing_hints",
    "extract_asgi_routing_headers",
    "is_valid_routing_token",
    "sign_primary_pin",
    "validate_routing_middleware_settings",
    "verify_primary_pin",
)

RoutingMode: TypeAlias = Literal["auto", "primary", "replica"]
DEFAULT_BIND_KEY: Final[str] = "__default__"
_MAX_ROUTING_TOKEN_LENGTH: Final[int] = 256
_MAX_SIGNED_PIN_LENGTH: Final[int] = 1024
_SIGNED_PIN_PART_COUNT: Final[int] = 5
_MIN_PRINTABLE_ASCII: Final[int] = 32
_ASCII_DEL: Final[int] = 127
_COOKIE_HEADER_BYTES: Final[bytes] = b"cookie"
_COOKIE_HEADER_LEN: Final[int] = len(_COOKIE_HEADER_BYTES)
_ASGI_SCOPE_TYPES: Final[frozenset[str]] = frozenset({"http", "websocket"})
_EMPTY_ENTRIES: Final[Mapping[str, "RoutingEntry"]] = MappingProxyType({})
logger: Final = get_logger("sqlspec.routing")
_ROUTING_VAR: Final[ContextVar["RoutingContextPayload | None"]] = ContextVar("sqlspec_routing_context", default=None)
_REUSABLE_PRIMARY_SESSION_VAR: Final[ContextVar[tuple[Any, Any] | None]] = ContextVar(
    "sqlspec_routing_reusable_primary_session", default=None
)


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
@dataclass(frozen=True, slots=True)
class RoutingEntry:
    """Immutable routing directive for a logical database bind.

    Args:
        mode: Requested routing mode.
        replica_group: Optional replica group name.
        causal_token: Adapter-specific causal consistency token.
        max_staleness_seconds: Maximum configured replica staleness.
        pinned_by_write: Whether this directive follows a write.
    """

    mode: RoutingMode = "auto"
    _: KW_ONLY
    replica_group: str | None = None
    causal_token: str | None = None
    max_staleness_seconds: float | None = None
    pinned_by_write: bool = False

    def __post_init__(self) -> None:
        if self.mode not in {"auto", "primary", "replica"}:
            msg = f"Invalid routing mode {self.mode!r}"
            raise RoutingContextError(msg)
        if self.replica_group is not None and not _is_valid_routing_token(self.replica_group):
            msg = "replica_group must be a non-empty printable string of at most 256 characters"
            raise RoutingContextError(msg)
        if self.causal_token is not None and not _is_valid_routing_token(self.causal_token):
            msg = "causal_token must be a non-empty printable string of at most 256 characters"
            raise RoutingContextError(msg)
        if self.mode == "primary" and self.replica_group is not None and not self.pinned_by_write:
            msg = "replica_group cannot be combined with mode='primary'"
            raise RoutingContextError(msg)
        if self.max_staleness_seconds is not None and (
            not isfinite(self.max_staleness_seconds) or self.max_staleness_seconds < 0
        ):
            msg = "max_staleness_seconds must be finite and >= 0"
            raise RoutingContextError(msg)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class RoutingContextPayload:
    """Immutable snapshot of routing directives indexed by logical bind key."""

    __slots__ = ("_entries",)

    def __init__(self, entries: Mapping[str, RoutingEntry] | None = None) -> None:
        """Copy and freeze the supplied routing directives."""
        self._entries = MappingProxyType(dict(entries)) if entries else _EMPTY_ENTRIES

    @property
    def entries(self) -> Mapping[str, RoutingEntry]:
        """Return the immutable bind-to-directive mapping."""
        return self._entries

    def get(self, bind_key: str | None = None) -> RoutingEntry | None:
        """Resolve a bind directive, falling back to the default directive."""
        entries = self._entries
        if not entries:
            return None
        key = bind_key or DEFAULT_BIND_KEY
        entry = entries.get(key)
        if entry is not None or key == DEFAULT_BIND_KEY:
            return entry
        return entries.get(DEFAULT_BIND_KEY)

    def with_entry(self, bind_key: str | None, entry: RoutingEntry) -> "RoutingContextPayload":
        """Return a new payload replacing only the selected bind directive."""
        return RoutingContextPayload({**self._entries, _normalize_bind_key(bind_key): entry})

    def with_primary_pin(
        self, bind_key: str | None = None, *, causal_token: str | None = None
    ) -> "RoutingContextPayload":
        """Return a primary-pinned snapshot retaining the bind's causal metadata."""
        existing = self.get(bind_key)
        if (
            existing is not None
            and existing.mode == "primary"
            and existing.pinned_by_write
            and (causal_token is None or existing.causal_token == causal_token)
        ):
            return self
        old = existing or RoutingEntry()
        return self.with_entry(
            bind_key,
            RoutingEntry(
                "primary",
                replica_group=old.replica_group,
                causal_token=old.causal_token if causal_token is None else causal_token,
                max_staleness_seconds=old.max_staleness_seconds,
                pinned_by_write=True,
            ),
        )


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class RoutingScope:
    """Bind a routing snapshot for a synchronous or asynchronous block."""

    __slots__ = ("_payload", "_token")

    def __init__(self, payload: RoutingContextPayload | None) -> None:
        """Prepare a scope, inheriting current state when payload is omitted."""
        self._payload = payload
        self._token: Token[RoutingContextPayload | None] | None = None

    def __enter__(self) -> RoutingContextPayload:
        if self._token is not None:
            msg = "RoutingScope cannot be entered twice concurrently"
            raise RoutingContextError(msg)
        payload = self._payload if self._payload is not None else RoutingContext.current() or RoutingContextPayload()
        self._token = RoutingContext.set(payload)
        return payload

    def __exit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> None:
        if self._token is not None:
            RoutingContext.reset(self._token)
            self._token = None

    async def __aenter__(self) -> RoutingContextPayload:
        return self.__enter__()

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc_val: BaseException | None, exc_tb: TracebackType | None
    ) -> None:
        self.__exit__(exc_type, exc_val, exc_tb)


class RoutingContext:
    """Access routing directives and bind request-local consistency scopes."""

    __slots__ = ()

    @classmethod
    def current(cls) -> RoutingContextPayload | None:
        """Return the active routing snapshot, or None outside a scope."""
        return _ROUTING_VAR.get()

    @classmethod
    def get_entry(cls, bind_key: str | None = None) -> RoutingEntry | None:
        """Resolve the directive for a logical bind key."""
        payload = cls.current()
        return payload.get(bind_key) if payload is not None else None

    @classmethod
    def mark_write(cls, bind_key: str | None = None, *, causal_token: str | None = None) -> bool:
        """Pin an active scope to primary; return False for unscoped workers."""
        payload = cls.current()
        if payload is None:
            return False
        updated = payload.with_primary_pin(bind_key, causal_token=causal_token)
        if updated is not payload:
            cls.set(updated)
        return True

    @classmethod
    def set(cls, payload: RoutingContextPayload | None) -> Token[RoutingContextPayload | None]:
        """Bind a routing snapshot and return its restoration token."""
        return _ROUTING_VAR.set(payload)

    @classmethod
    def reset(cls, token: Token[RoutingContextPayload | None]) -> None:
        """Restore the snapshot associated with a previous binding token."""
        _ROUTING_VAR.reset(token)

    @classmethod
    def clear(cls) -> None:
        """Clear routing state in the current execution context."""
        _ROUTING_VAR.set(None)

    @classmethod
    def scope(cls, payload: RoutingContextPayload | None = None) -> RoutingScope:
        """Create a sync/async scope, inheriting current directives by default."""
        return RoutingScope(payload)

    @classmethod
    def primary(cls, bind_key: str | None = None, *, causal_token: str | None = None) -> RoutingScope:
        """Create a scope explicitly routing a bind to primary."""
        payload = cls.current() or RoutingContextPayload()
        return cls.scope(payload.with_entry(bind_key, RoutingEntry("primary", causal_token=causal_token)))

    @classmethod
    def replica(
        cls,
        bind_key: str | None = None,
        *,
        replica_group: str | None = None,
        causal_token: str | None = None,
        max_staleness_seconds: float | None = None,
    ) -> RoutingScope:
        """Create a scope requesting a replica with optional consistency bounds."""
        payload = cls.current() or RoutingContextPayload()
        return cls.scope(
            payload.with_entry(
                bind_key,
                RoutingEntry(
                    "replica",
                    replica_group=replica_group,
                    causal_token=causal_token,
                    max_staleness_seconds=max_staleness_seconds,
                ),
            )
        )

    @classmethod
    def auto(cls, bind_key: str | None = None) -> RoutingScope:
        """Create a scope allowing automatic routing for a bind."""
        payload = cls.current() or RoutingContextPayload()
        return cls.scope(payload.with_entry(bind_key, RoutingEntry()))

    @classmethod
    def _set_reusable_primary_session(cls, config: Any, driver: Any) -> Token[tuple[Any, Any] | None]:
        return _REUSABLE_PRIMARY_SESSION_VAR.set((config, driver))

    @classmethod
    def _reset_reusable_primary_session(cls, token: Token[tuple[Any, Any] | None]) -> None:
        _REUSABLE_PRIMARY_SESSION_VAR.reset(token)

    @classmethod
    def _current_reusable_primary_session(cls, config: Any) -> Any:
        active = _REUSABLE_PRIMARY_SESSION_VAR.get()
        if active is not None and active[0] is config:
            return active[1]
        return None


class SQLSpecRoutingMiddleware:
    """Bind ASGI request routing from cookies, headers, then a custom extractor."""

    __slots__ = (
        "_app",
        "_bind_key",
        "_extractor",
        "_primary_pin_cookie",
        "_primary_pin_secret",
        "_routing_header",
        "_strict_headers",
    )

    def __init__(
        self,
        app: Callable[..., Awaitable[None]],
        *,
        bind_key: str | None = None,
        routing_header: str | None = "x-sqlspec-routing",
        primary_pin_cookie: str | None = None,
        primary_pin_secret: str | bytes | None = None,
        strict_headers: bool = False,
        extractor: Callable[
            [MutableMapping[str, Any]],
            RoutingContextPayload | RoutingEntry | Awaitable[RoutingContextPayload | RoutingEntry | None] | None,
        ]
        | None = None,
    ) -> None:
        """Configure request routing hints and optional custom extraction."""
        _, normalized_header, normalized_cookie, normalized_secret = validate_routing_middleware_settings(
            enable_routing_middleware=True,
            routing_header=routing_header,
            primary_pin_cookie=primary_pin_cookie,
            primary_pin_secret=primary_pin_secret,
        )
        self._app = app
        self._bind_key = bind_key
        self._extractor = extractor
        self._routing_header = normalized_header.lower().encode("ascii") if normalized_header is not None else None
        self._primary_pin_cookie = normalized_cookie
        self._primary_pin_secret = normalized_secret
        self._strict_headers = strict_headers

    async def __call__(
        self,
        scope: MutableMapping[str, Any],
        receive: Callable[[], Awaitable[MutableMapping[str, Any]]],
        send: Callable[[MutableMapping[str, Any]], Awaitable[None]],
    ) -> None:
        if scope.get("type") not in _ASGI_SCOPE_TYPES:
            await self._app(scope, receive, send)
            return
        payload = RoutingContext.current() or RoutingContextPayload()
        cookie_header, routing_header_value = extract_asgi_routing_headers(
            scope, self._routing_header, include_cookies=self._primary_pin_cookie is not None
        )
        payload = apply_request_routing_hints(
            payload,
            bind_key=self._bind_key,
            routing_header_value=routing_header_value,
            cookie_header=cookie_header,
            primary_pin_cookie=self._primary_pin_cookie,
            primary_pin_secret=self._primary_pin_secret,
            strict_headers=self._strict_headers,
        )
        if self._extractor is not None:
            result = self._extractor(scope)
            if isawaitable(result):
                result = await result
            if isinstance(result, RoutingContextPayload):
                payload = result
            elif isinstance(result, RoutingEntry):
                payload = payload.with_entry(self._bind_key, result)
        token = RoutingContext.set(payload)
        try:
            await self._app(scope, receive, send)
        finally:
            RoutingContext.reset(token)


def sign_primary_pin(
    secret: str | bytes,
    *,
    ttl_seconds: float = 5.0,
    bind_key: str | None = None,
    causal_token: str | None = None,
    clock: Callable[[], float] = time.time,
) -> str:
    """Create an expiring HMAC-SHA256 primary pin cookie value bound to ``bind_key``.

    Args:
        secret: Shared HMAC secret key (non-empty ``str`` or ``bytes``).
        ttl_seconds: Positive finite lifetime in seconds before the pin expires.
        bind_key: Logical database bind key protected by this pin.
        causal_token: Optional adapter causal token (such as WAL LSN or GTID set).
        clock: Wall-clock epoch provider in seconds.

    Returns:
        Cookie-safe ASCII token verifiable with :func:`verify_primary_pin`.
    """
    secret_bytes = _normalize_secret(secret)
    if (
        isinstance(ttl_seconds, bool)
        or not isinstance(ttl_seconds, (int, float))
        or not isfinite(ttl_seconds)
        or ttl_seconds <= 0
    ):
        msg = "ttl_seconds must be a finite positive number"
        raise ImproperConfigurationError(msg)
    if bind_key is not None and not is_valid_routing_token(bind_key):
        msg = "bind_key must be a non-empty printable string of at most 256 characters"
        raise RoutingContextError(msg)
    if causal_token is not None and not is_valid_routing_token(causal_token):
        msg = "causal_token must be a non-empty printable string of at most 256 characters"
        raise RoutingContextError(msg)
    exp_ms = int((clock() + float(ttl_seconds)) * 1000)
    encoded_bind = _b64url_encode(_normalize_bind_key(bind_key).encode("utf-8"))
    encoded_causal = _b64url_encode(causal_token.encode("utf-8")) if causal_token is not None else ""
    body = f"v1.{exp_ms}.{encoded_bind}.{encoded_causal}"
    signature = _b64url_encode(hmac.new(secret_bytes, body.encode("ascii"), hashlib.sha256).digest())
    return f"{body}.{signature}"


def verify_primary_pin(
    token: Any, secret: str | bytes, *, bind_key: str | None = None, clock: Callable[[], float] = time.time
) -> tuple[bool, str | None]:
    """Verify an HMAC-signed primary pin cookie value and check expiration and bind key.

    Args:
        token: Raw cookie value supplied by the client; a missing or non-string value is invalid.
        secret: Shared HMAC secret key (non-empty ``str`` or ``bytes``).
        bind_key: Logical database bind key expected for this check.
        clock: Wall-clock epoch provider in seconds.

    Returns:
        Tuple ``(is_valid, causal_token)``; ``(False, None)`` when invalid or expired.
    """
    secret_bytes = _normalize_secret(secret)
    if not isinstance(token, str) or not token or len(token) > _MAX_SIGNED_PIN_LENGTH:
        return False, None
    try:
        token.encode("ascii")
    except UnicodeEncodeError:
        return False, None
    parts = token.split(".")
    if len(parts) != _SIGNED_PIN_PART_COUNT or parts[0] != "v1" or not parts[1].isdigit():
        return False, None
    body = f"{parts[0]}.{parts[1]}.{parts[2]}.{parts[3]}"
    expected_sig = _b64url_encode(hmac.new(secret_bytes, body.encode("ascii"), hashlib.sha256).digest())
    if not hmac.compare_digest(parts[4], expected_sig):
        return False, None
    if int(parts[1]) <= int(clock() * 1000):
        return False, None
    raw_bind = _b64url_decode(parts[2])
    if raw_bind is None:
        return False, None
    try:
        decoded_bind = raw_bind.decode("utf-8")
    except UnicodeDecodeError:
        return False, None
    if decoded_bind != _normalize_bind_key(bind_key):
        return False, None
    if not parts[3]:
        return True, None
    raw_causal = _b64url_decode(parts[3])
    if raw_causal is None:
        return False, None
    try:
        decoded_causal = raw_causal.decode("utf-8")
    except UnicodeDecodeError:
        return False, None
    if not is_valid_routing_token(decoded_causal):
        return False, None
    return True, decoded_causal


def validate_routing_middleware_settings(
    *,
    enable_routing_middleware: Any = True,
    routing_header: Any = None,
    primary_pin_cookie: Any = None,
    primary_pin_secret: Any = None,
) -> tuple[bool, str | None, str | None, bytes | None]:
    """Validate framework routing middleware options and normalize header, cookie, and secret values."""
    if not isinstance(enable_routing_middleware, bool):
        msg = "enable_routing_middleware must be a boolean"
        raise ImproperConfigurationError(msg)
    if routing_header is not None:
        if (
            not isinstance(routing_header, str)
            or not routing_header.strip()
            or not is_valid_routing_token(routing_header)
        ):
            msg = "routing_header must be None or a non-empty printable ASCII header name"
            raise ImproperConfigurationError(msg)
        try:
            routing_header.encode("ascii")
        except UnicodeEncodeError as exc:
            msg = "routing_header must be None or a non-empty printable ASCII header name"
            error = ImproperConfigurationError(msg)
            error.__cause__ = exc
            raise error from exc
    if primary_pin_cookie is not None and (
        not isinstance(primary_pin_cookie, str)
        or not primary_pin_cookie.strip()
        or not is_valid_routing_token(primary_pin_cookie)
    ):
        msg = "primary_pin_cookie must be None or a non-empty printable token"
        raise ImproperConfigurationError(msg)
    normalized_secret = _normalize_secret(primary_pin_secret) if primary_pin_secret is not None else None
    return enable_routing_middleware, routing_header, primary_pin_cookie, normalized_secret


def apply_request_routing_hints(
    payload: RoutingContextPayload,
    *,
    bind_key: str | None = None,
    routing_header_value: str | None = None,
    cookie_header: str | None = None,
    cookie_value: str | None = None,
    primary_pin_cookie: str | None = None,
    primary_pin_secret: str | bytes | None = None,
    strict_headers: bool = False,
) -> RoutingContextPayload:
    """Apply primary pin cookie and routing header hints onto a routing snapshot."""
    if primary_pin_cookie is not None:
        resolved_cookie = cookie_value
        if resolved_cookie is None and cookie_header is not None:
            resolved_cookie = _extract_cookie_value(cookie_header, primary_pin_cookie)
        if resolved_cookie:
            if primary_pin_secret is not None:
                verified, signed_causal = verify_primary_pin(resolved_cookie, primary_pin_secret, bind_key=bind_key)
                if verified:
                    payload = payload.with_primary_pin(bind_key, causal_token=signed_causal)
                else:
                    logger.debug("Ignoring unverified primary pin cookie")
            elif resolved_cookie in {"1", "true", "True"}:
                payload = payload.with_primary_pin(bind_key, causal_token=None)
            elif is_valid_routing_token(resolved_cookie):
                payload = payload.with_primary_pin(bind_key, causal_token=resolved_cookie)
            else:
                logger.debug("Ignoring invalid primary pin cookie %r", resolved_cookie)
    cleaned_header = routing_header_value.strip() if routing_header_value is not None else ""
    if cleaned_header:
        if cleaned_header == "primary":
            payload = payload.with_entry(bind_key, RoutingEntry("primary"))
        elif cleaned_header in {"auto", "replica"}:
            existing = payload.get(bind_key)
            if existing is None or not existing.pinned_by_write:
                payload = payload.with_entry(bind_key, RoutingEntry("auto" if cleaned_header == "auto" else "replica"))
        elif cleaned_header.startswith("replica:") and is_valid_routing_token(cleaned_header[8:]):
            existing = payload.get(bind_key)
            if existing is None or not existing.pinned_by_write:
                payload = payload.with_entry(bind_key, RoutingEntry("replica", replica_group=cleaned_header[8:]))
        elif strict_headers:
            msg = f"Invalid routing header {cleaned_header!r}"
            raise RoutingContextError(msg)
        else:
            logger.debug("Ignoring invalid routing header %r", cleaned_header)
    return payload


def is_valid_routing_token(value: str) -> bool:
    """Return whether a routing identifier or causal token meets printable length bounds."""
    return _is_valid_routing_token(value)


def extract_asgi_routing_headers(
    scope: Mapping[str, Any], routing_header_bytes: bytes | None, *, include_cookies: bool
) -> tuple[str | None, str]:
    """Extract Latin-1 cookie and routing header values from an ASGI scope."""
    if routing_header_bytes is None and not include_cookies:
        return None, ""
    cookie_len = _COOKIE_HEADER_LEN if include_cookies else -1
    routing_len = len(routing_header_bytes) if routing_header_bytes is not None else -1
    cookie_parts: list[str] = []
    routing_header_value = ""
    for raw_key, raw_value in scope.get("headers", ()):
        key_len = len(raw_key)
        if key_len == cookie_len and (raw_key == _COOKIE_HEADER_BYTES or raw_key.lower() == _COOKIE_HEADER_BYTES):
            cookie_parts.append(raw_value.decode("latin-1"))
            continue
        if key_len == routing_len and (raw_key == routing_header_bytes or raw_key.lower() == routing_header_bytes):
            routing_header_value = raw_value.decode("latin-1").strip()
    cookie_header = "; ".join(cookie_parts) if cookie_parts else None
    return cookie_header, routing_header_value


def _normalize_secret(secret: Any) -> bytes:
    if isinstance(secret, str):
        encoded = secret.encode("utf-8")
    elif isinstance(secret, bytes):
        encoded = secret
    else:
        msg = "primary_pin_secret must be a non-empty str or bytes"
        raise ImproperConfigurationError(msg)
    if not encoded:
        msg = "primary_pin_secret must be a non-empty str or bytes"
        raise ImproperConfigurationError(msg)
    return encoded


def _b64url_encode(raw: bytes) -> str:
    return _urlsafe_b64encode(raw).rstrip(b"=").decode("ascii")


def _b64url_decode(value: str) -> bytes | None:
    padding = "=" * ((-len(value)) % 4)
    try:
        return _urlsafe_b64decode((value + padding).encode("ascii"))
    except (ValueError, UnicodeEncodeError):
        return None


def _normalize_bind_key(bind_key: str | None) -> str:
    return bind_key or DEFAULT_BIND_KEY


def _is_valid_routing_token(value: str) -> bool:
    return 0 < len(value) <= _MAX_ROUTING_TOKEN_LENGTH and not any(
        ord(ch) < _MIN_PRINTABLE_ASCII or ord(ch) == _ASCII_DEL for ch in value
    )


def _split_cookie_segments(cookie_header: str) -> list[str]:
    segments: list[str] = []
    start = 0
    in_value = False
    value_leading = False
    in_quotes = False
    escaped = False
    for index, ch in enumerate(cookie_header):
        if in_quotes:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_quotes = False
            continue
        if in_value and value_leading:
            if ch in {" ", "\t"}:
                continue
            value_leading = False
            if ch == '"':
                in_quotes = True
                continue
        if not in_value and ch == "=":
            in_value = True
            value_leading = True
        elif ch == ";":
            segments.append(cookie_header[start:index])
            start = index + 1
            in_value = False
            value_leading = False
    segments.append(cookie_header[start:])
    return segments


def _extract_cookie_value(cookie_header: str, cookie_name: str) -> str | None:
    if not cookie_name or cookie_name not in cookie_header:
        return None
    from http.cookies import CookieError, SimpleCookie

    cookie = SimpleCookie()
    try:
        cookie.load(cookie_header)
    except CookieError:
        cookie = SimpleCookie()
    morsel = cookie.get(cookie_name)
    if morsel is not None:
        return morsel.value
    for part in _split_cookie_segments(cookie_header):
        name, separator, raw_value = part.partition("=")
        if not separator or name.strip() != cookie_name:
            continue
        value = raw_value.strip()
        if value.startswith('"') and value.endswith('"') and len(value) > 1:
            return value[1:-1]
        return value
    return None
