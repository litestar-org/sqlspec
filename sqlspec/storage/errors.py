"""Storage error normalization helpers."""

import errno
import logging
from typing import TYPE_CHECKING, Any, Final, NoReturn, TypeVar

from sqlspec.exceptions import (
    FileExistsInStorageError,
    FileNotFoundInStorageError,
    StorageOperationFailedError,
    with_cause,
)
from sqlspec.utils.logging import get_logger, log_with_context
from sqlspec.utils.serializers._json import from_json

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping

__all__ = (
    "StorageError",
    "execute_async_storage_operation",
    "execute_sync_storage_operation",
    "is_missing_error",
    "raise_storage_error",
)


logger: Final = get_logger(__name__)

T = TypeVar("T")


_NOT_FOUND_NAMES: Final[frozenset[str]] = frozenset({
    "NotFoundError",
    "ObjectNotFound",
    "NoSuchKey",
    "NoSuchBucket",
    "NoSuchFile",
})
_ALREADY_EXISTS_NAMES: Final[frozenset[str]] = frozenset({
    "AlreadyExistsError",
    "ObjectAlreadyExists",
    "PreconditionFailed",
    "PreconditionFailedError",
})
_HTTP_NOT_FOUND_CODES: Final[frozenset[int | str]] = frozenset({404, "404"})
_HTTP_PRECONDITION_FAILED_CODES: Final[frozenset[int | str]] = frozenset({412, "412"})


class StorageError:
    """Normalized view of a storage backend exception."""

    __slots__ = ("backend", "message", "operation", "original", "path", "retryable")

    def __init__(
        self, message: str, backend: str, operation: str, path: str | None, retryable: bool, original: Exception
    ) -> None:
        self.message = message
        self.backend = backend
        self.operation = operation
        self.path = path
        self.retryable = retryable
        self.original = original


def raise_storage_error(error: Exception, *, backend: str, operation: str, path: str | None) -> NoReturn:
    if isinstance(error, StorageOperationFailedError):
        raise error

    is_missing = is_missing_error(error)
    is_exists = False if is_missing else _is_exists_error(error)
    normalized = _storage_error(error, backend=backend, operation=operation, path=path)

    log_extra: Mapping[str, str | bool | None] = {
        "backend_type": backend,
        "operation": operation,
        "path": path,
        "exception_type": error.__class__.__name__,
        "retryable": normalized.retryable,
    }

    if is_missing:
        log_with_context(logger, logging.INFO, "storage.object.missing", **log_extra)
        raise with_cause(FileNotFoundInStorageError(normalized.message), error) from error

    if is_exists:
        log_with_context(logger, logging.INFO, "storage.object.exists", **log_extra)
        raise with_cause(FileExistsInStorageError(normalized.message), error) from error

    log_with_context(logger, logging.WARNING, "storage.operation.failed", **log_extra)
    raise with_cause(StorageOperationFailedError(normalized.message), error) from error


def execute_sync_storage_operation(func: "Callable[[], T]", *, backend: str, operation: str, path: str | None) -> T:
    try:
        return func()
    except Exception as error:
        raise_storage_error(error, backend=backend, operation=operation, path=path)


async def execute_async_storage_operation(
    func: "Callable[[], Awaitable[T]]", *, backend: str, operation: str, path: str | None
) -> T:
    try:
        return await func()
    except Exception as error:
        raise_storage_error(error, backend=backend, operation=operation, path=path)


def is_missing_error(error: Exception) -> bool:
    """Return whether a storage backend exception represents a missing object.

    Recognizes standard filesystem errors, backend not-found exception names,
    ``HttpError(code=404)``, and ``gcsfs`` batch-delete ``OSError`` payloads
    carrying HTTP 404 or ``notFound`` diagnostics.
    """
    if isinstance(error, (FileNotFoundError, FileNotFoundInStorageError)):
        return True

    if isinstance(error, OSError):
        if error.errno in {errno.ENOENT, errno.ENOTDIR}:
            return True
        if error.errno is None and _is_http_not_found_oserror(error):
            return True

    name = error.__class__.__name__
    if name in _NOT_FOUND_NAMES:
        return True
    return name == "HttpError" and getattr(error, "code", None) in _HTTP_NOT_FOUND_CODES


def _extract_gcs_error_target(error: OSError, marker_tokens: "tuple[str, ...]") -> "dict[str, Any] | None":
    message = str(error).strip()
    if not message:
        return None
    if not any(token in message for token in marker_tokens):
        return None
    brace_start = message.find("{")
    brace_end = message.rfind("}")
    if brace_start == -1 or brace_end <= brace_start:
        return None
    try:
        parsed = from_json(message[brace_start : brace_end + 1])
    except Exception:
        return None
    if not isinstance(parsed, dict):
        return None
    nested = parsed.get("error")
    return nested if isinstance(nested, dict) else parsed


def _is_gcs_error_match(target: "dict[str, Any]", codes: "frozenset[int | str]", reasons: "frozenset[str]") -> bool:
    if target.get("code") in codes:
        return True
    errors = target.get("errors")
    if isinstance(errors, list):
        for entry in errors:
            if isinstance(entry, dict) and entry.get("reason") in reasons:
                return True
    return False


def _is_http_not_found_oserror(error: OSError) -> bool:
    message = str(error).strip()
    if not message:
        return False
    if message.endswith(": 404"):
        return True
    target = _extract_gcs_error_target(error, ("404", "notFound"))
    if target is None:
        return False
    return _is_gcs_error_match(target, _HTTP_NOT_FOUND_CODES, frozenset({"notFound"}))


def _is_http_precondition_failed_oserror(error: OSError) -> bool:
    message = str(error).strip()
    if not message:
        return False
    if message.endswith(": 412"):
        return True
    target = _extract_gcs_error_target(error, ("412", "conditionNotMet", "preconditionFailed", "PreconditionFailed"))
    if target is None:
        return False
    return _is_gcs_error_match(
        target, _HTTP_PRECONDITION_FAILED_CODES, frozenset({"conditionNotMet", "preconditionFailed"})
    )


def _is_s3_or_gcs_precondition_error(error: BaseException) -> bool:
    name = error.__class__.__name__
    if name in _ALREADY_EXISTS_NAMES:
        return True
    if name == "HttpError" and getattr(error, "code", None) in _HTTP_PRECONDITION_FAILED_CODES:
        return True
    response = getattr(error, "response", None)
    if isinstance(response, dict):
        error_payload = response.get("Error")
        if isinstance(error_payload, dict) and error_payload.get("Code") == "PreconditionFailed":
            return True
        metadata = response.get("ResponseMetadata")
        if isinstance(metadata, dict) and metadata.get("HTTPStatusCode") in _HTTP_PRECONDITION_FAILED_CODES:
            return True
    return isinstance(error, OSError) and error.errno is None and _is_http_precondition_failed_oserror(error)


def _is_exists_error(error: Exception) -> bool:
    if isinstance(error, FileExistsError):
        return True

    if isinstance(error, OSError) and error.errno == errno.EEXIST:
        return True

    if _is_s3_or_gcs_precondition_error(error):
        return True

    cause = getattr(error, "__cause__", None)
    return isinstance(cause, BaseException) and _is_s3_or_gcs_precondition_error(cause)


def _is_retryable(error: Exception) -> bool:
    if isinstance(error, (ConnectionError, TimeoutError)):
        return True

    name = error.__class__.__name__
    return bool("Timeout" in name or "Temporary" in name)


def _storage_error(error: Exception, *, backend: str, operation: str, path: str | None) -> "StorageError":
    message = f"{backend} {operation} failed"
    if path:
        message = f"{message} for {path}"

    return StorageError(
        message=message, backend=backend, operation=operation, path=path, retryable=_is_retryable(error), original=error
    )
