import errno
from typing import NoReturn, get_type_hints

import pytest

from sqlspec.exceptions import FileExistsInStorageError, FileNotFoundInStorageError, StorageOperationFailedError
from sqlspec.storage.errors import (
    _storage_error,  # pyright: ignore[reportPrivateUsage]
    execute_sync_storage_operation,
    is_missing_error,
    raise_storage_error,
)


def test_raise_storage_error_is_typed_as_no_return() -> None:
    assert get_type_hints(raise_storage_error)["return"] is NoReturn


def test_raise_normalized_storage_error_for_missing_file() -> None:
    with pytest.raises(FileNotFoundInStorageError) as excinfo:
        raise_storage_error(FileNotFoundError("missing"), backend="local", operation="read_bytes", path="file.txt")

    assert "local read_bytes failed" in str(excinfo.value)


def test_storage_error_marks_retryable() -> None:
    normalized = _storage_error(
        TimeoutError("timed out"), backend="fsspec", operation="write_bytes", path="s3://bucket/key"
    )
    assert normalized.retryable is True


def test_execute_with_normalized_errors_wraps_generic_failure() -> None:
    def _boom() -> None:
        raise RuntimeError("boom")

    with pytest.raises(StorageOperationFailedError) as excinfo:
        execute_sync_storage_operation(_boom, backend="obstore", operation="write_bytes", path="object")

    assert "obstore write_bytes failed" in str(excinfo.value)


class AlreadyExistsError(Exception):
    """Synthetic backend already-exists exception matching obstore error naming."""


@pytest.mark.parametrize(
    "raw_error",
    [FileExistsError("already exists"), OSError(errno.EEXIST, "file exists"), AlreadyExistsError("object exists")],
)
def test_raise_normalized_storage_error_for_existing_object(raw_error: Exception) -> None:
    """Verify already-exists backend errors normalize to FileExistsInStorageError."""
    with pytest.raises(FileExistsInStorageError) as excinfo:
        raise_storage_error(raw_error, backend="local", operation="write_bytes", path="file.txt")

    assert "local write_bytes failed" in str(excinfo.value)
    assert excinfo.value.__cause__ is raw_error


def test_raise_storage_error_passes_through_file_exists_in_storage_error() -> None:
    """Verify FileExistsInStorageError is re-raised without re-wrapping."""
    existing = FileExistsInStorageError("already normalized")
    with pytest.raises(FileExistsInStorageError) as excinfo:
        raise_storage_error(existing, backend="local", operation="write_bytes", path="file.txt")

    assert excinfo.value is existing


class HttpError(Exception):
    """Synthetic gcsfs-style HttpError carrying a status code."""

    def __init__(self, code: int | str, message: str = "error") -> None:
        self.code = code
        super().__init__(message)


@pytest.mark.parametrize(
    "raw_error",
    [
        OSError(
            '{ "code": 404, "message": "The specified key does not exist.", "errors": [ { "reason": "notFound" } ] }'
        ),
        OSError('{"error": {"code": 404, "message": "No such object", "errors": [{"reason": "notFound"}]}}'),
        OSError('{"errors": [{"reason": "notFound"}]}'),
        OSError('Batch delete failed: {"code": "404", "message": "missing"}'),
        OSError("bucket/prefix/object.parquet: 404"),
        HttpError(404, "Not Found"),
        HttpError("404", "Not Found"),
    ],
    ids=[
        "gcsfs-rm-files-404-json",
        "gcs-error-envelope-404",
        "gcs-reason-not-found-only",
        "prefixed-404-json",
        "gcsfs-rm-files-text-404",
        "http-error-int-404",
        "http-error-str-404",
    ],
)
def test_raise_normalized_storage_error_for_gcsfs_not_found_payloads(raw_error: Exception) -> None:
    """Verify gcsfs batch delete 404 OSError payloads and HttpError(404) normalize to FileNotFoundInStorageError."""
    assert is_missing_error(raw_error) is True
    with pytest.raises(FileNotFoundInStorageError) as excinfo:
        raise_storage_error(raw_error, backend="fsspec", operation="delete", path="bucket/prefix/object.parquet")

    assert excinfo.value.__cause__ is raw_error


@pytest.mark.parametrize(
    "raw_error",
    [
        OSError('{ "code": 403, "message": "Forbidden", "errors": [ { "reason": "forbidden" } ] }'),
        OSError('{"code": 500, "message": "Internal error"}'),
        OSError("{not valid json 404}"),
        OSError(errno.EIO, '{"code": 404, "errors": [{"reason": "notFound"}]}'),
        HttpError(403, "Forbidden"),
    ],
    ids=["gcs-403-json", "gcs-500-json", "invalid-json-404", "errno-eio-with-404-text", "http-error-403"],
)
def test_non_404_oserror_and_http_error_remain_operation_failed(raw_error: Exception) -> None:
    """Verify non-404 OSErrors, malformed JSON, and POSIX errno errors do not normalize as missing."""
    assert is_missing_error(raw_error) is False
    with pytest.raises(StorageOperationFailedError) as excinfo:
        raise_storage_error(raw_error, backend="fsspec", operation="delete", path="bucket/prefix/object.parquet")

    assert not isinstance(excinfo.value, FileNotFoundInStorageError)
    assert excinfo.value.__cause__ is raw_error


class _S3PreconditionError(Exception):
    def __init__(self, response: dict[str, object]) -> None:
        self.response = response
        super().__init__("precondition failed")


def _wrap_cause(wrapper: Exception, cause: Exception) -> Exception:
    wrapper.__cause__ = cause
    return wrapper


@pytest.mark.parametrize(
    "raw_error",
    [
        _S3PreconditionError({"Error": {"Code": "PreconditionFailed"}}),
        _S3PreconditionError({"ResponseMetadata": {"HTTPStatusCode": 412}}),
        _wrap_cause(OSError("s3fs failed"), _S3PreconditionError({"Error": {"Code": "PreconditionFailed"}})),
        HttpError(412, "Precondition Failed"),
        HttpError("412", "Precondition Failed"),
        OSError('{"error": {"code": 412, "errors": [{"reason": "conditionNotMet"}]}}'),
        OSError("bucket/key: 412"),
    ],
    ids=[
        "s3-code-precondition-failed",
        "s3-http-412",
        "s3-wrapped-cause",
        "gcs-http-error-int-412",
        "gcs-http-error-str-412",
        "gcs-oserror-json-412",
        "gcs-oserror-suffix-412",
    ],
)
def test_raise_normalized_storage_error_for_precondition_conflicts(raw_error: Exception) -> None:
    """S3 PreconditionFailed and GCS HTTP 412 errors map to FileExistsInStorageError."""
    with pytest.raises(FileExistsInStorageError) as excinfo:
        raise_storage_error(raw_error, backend="fsspec", operation="write_bytes", path="bucket/key")

    assert excinfo.value.__cause__ is raw_error
