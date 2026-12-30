"""Exception hierarchy and SQLSTATE error mapping for SQLSpec."""

import re
from typing import Any, Final, TypeVar

__all__ = (
    "SQLSTATE_EXCEPTION_MAP",
    "AmbiguousIdentifierError",
    "CheckViolationError",
    "ConfigResolverError",
    "ConnectionTimeoutError",
    "DataError",
    "DatabaseConnectionError",
    "DeadlockError",
    "DialectNotSupportedError",
    "EventChannelError",
    "FileExistsInStorageError",
    "FileNotFoundInStorageError",
    "ForeignKeyViolationError",
    "ImproperConfigurationError",
    "IntegrityError",
    "InvalidCursorError",
    "MigrationError",
    "MissingDependencyError",
    "MultipleResultsFoundError",
    "NotFoundError",
    "NotNullViolationError",
    "OperationCancelledError",
    "OperationalError",
    "OutOfOrderMigrationError",
    "PermissionDeniedError",
    "QueryTimeoutError",
    "ReadOnlyTransactionError",
    "ReplicaUnavailableError",
    "RepositoryError",
    "RoutingContextError",
    "SQLBuilderError",
    "SQLConversionError",
    "SQLFileNotFoundError",
    "SQLFileParseError",
    "SQLFragmentNotFoundError",
    "SQLParsingError",
    "SQLSlotError",
    "SQLSpecError",
    "SQLStatementNotFoundError",
    "SerializationConflictError",
    "SquashValidationError",
    "StackExecutionError",
    "StorageCapabilityError",
    "StorageOperationFailedError",
    "StoragePathTraversalError",
    "TenantCleanupError",
    "TenantContextError",
    "TransactionError",
    "UniqueViolationError",
    "map_sqlstate_to_exception",
    "redact_connection_secrets",
    "with_cause",
)

ExceptionT = TypeVar("ExceptionT", bound=BaseException)

STACK_SQL_PREVIEW_LIMIT: Final[int] = 120


class SQLSpecError(Exception):
    """Base exception class for SQLSpec exceptions."""

    detail: str = ""

    def __init__(self, *args: Any, detail: str = "") -> None:
        """Initialize SQLSpecError.

        Args:
            *args: args are converted to :class:`str` before passing to :class:`Exception`
            detail: detail of the exception.
        """
        str_args = [str(arg) for arg in args if arg]
        if not detail:
            detail = str_args[0] if str_args else ""
        self.detail = detail
        if detail and detail not in str_args:
            str_args = [detail, *str_args]
        super().__init__(*str_args)

    def __repr__(self) -> str:
        if self.detail:
            return f"{self.__class__.__name__} - {self.detail}"
        return self.__class__.__name__

    def __str__(self) -> str:
        parts = list(self.args)
        if self.detail and self.detail not in self.args:
            parts.append(self.detail)
        return " ".join(parts).strip()


class TenantContextError(SQLSpecError, ValueError):
    """Raised when tenant identity is missing, invalid, or mismatched."""


class TenantCleanupError(SQLSpecError):
    """Raised when tenant cleanup fails and the connection is invalidated."""


class MissingDependencyError(SQLSpecError):
    """Raised when a required dependency is not installed."""

    def __init__(self, package: str, install_package: str | None = None, extra: str | None = None) -> None:
        super().__init__(
            f"Package {package!r} is not installed but required. You can install it by running "
            f"'pip install sqlspec[{extra or install_package or package}]' to install sqlspec with the required extra "
            f"or 'pip install {install_package or package}' to install the package separately"
        )


class EventChannelError(SQLSpecError):
    """Raised when event channel operations fail."""


class ConfigResolverError(SQLSpecError):
    """Exception raised when config resolution fails."""


class SQLParsingError(SQLSpecError):
    """Issues parsing SQL statements."""

    def __init__(self, message: str | None = None) -> None:
        if message is None:
            message = "Issues parsing SQL statement."
        super().__init__(message)


class SQLBuilderError(SQLSpecError):
    """Issues Building or Generating SQL statements."""

    def __init__(self, message: str | None = None) -> None:
        if message is None:
            message = "Issues building SQL statement."
        super().__init__(message)


class SQLConversionError(SQLSpecError):
    """Issues converting SQL statements."""

    def __init__(self, message: str | None = None) -> None:
        if message is None:
            message = "Issues converting SQL statement."
        super().__init__(message)


class ImproperConfigurationError(SQLSpecError):
    """Raised when configuration is invalid or incomplete."""


class DialectNotSupportedError(SQLBuilderError):
    """Raised when a SQL dialect does not support a specific feature."""


class RepositoryError(SQLSpecError):
    """Base repository exception type."""


class IntegrityError(RepositoryError):
    """Data integrity error."""


class NotFoundError(RepositoryError):
    """An identity does not exist."""


class MultipleResultsFoundError(RepositoryError):
    """A single database result was required but more than one were found."""


class UniqueViolationError(IntegrityError):
    """A unique constraint was violated."""


class ForeignKeyViolationError(IntegrityError):
    """A foreign key constraint was violated."""


class CheckViolationError(IntegrityError):
    """A check constraint was violated."""


class NotNullViolationError(IntegrityError):
    """A not-null constraint was violated."""


class DatabaseConnectionError(SQLSpecError):
    """Database connection error (invalid credentials, network failure, etc.)."""


class PermissionDeniedError(DatabaseConnectionError):
    """Database access denied due to insufficient privileges.

    Raised when:
        - User lacks privileges for the operation (SQLSTATE 42501)
        - Invalid credentials provided (SQLSTATE 28000/28P01)
        - Database access denied (MySQL 1044/1045/1142)
        - Oracle insufficient privileges (ORA-01031)
    """


class ConnectionTimeoutError(DatabaseConnectionError):
    """Database connection attempt timed out.

    Raised when:
        - TCP connection timeout to database server
        - DNS resolution timeout
        - SSL/TLS handshake timeout
        - Oracle connect timeout (ORA-12170)
    """


class TransactionError(SQLSpecError):
    """Transaction error (rollback, deadlock, serialization failure)."""


class ReadOnlyTransactionError(TransactionError):
    """A database rejected a write or locking operation in a read-only transaction."""


class SerializationConflictError(TransactionError):
    """Serialization conflict (SQLSTATE 40001) requiring retry."""


class DeadlockError(TransactionError):
    """Deadlock detected during transaction execution.

    Raised when:
        - PostgreSQL deadlock detected (SQLSTATE 40P01)
        - MySQL deadlock detected (Error 1213)
        - Oracle deadlock detected (ORA-00060)
        - SQLite database locked (SQLITE_LOCKED)

    Applications should typically retry the transaction when this error occurs.
    """


class InvalidCursorError(SQLSpecError):
    """Raised when a pagination cursor is malformed, tampered with, or mismatched."""


class DataError(SQLSpecError):
    """Invalid data type or format for database operation."""


class StackExecutionError(SQLSpecError):
    """Raised when a statement stack operation fails."""

    def __init__(
        self,
        operation_index: int,
        sql: str,
        original_error: Exception,
        *,
        adapter: str | None = None,
        mode: str = "fail-fast",
        native_pipeline: bool | None = None,
        downgrade_reason: str | None = None,
    ) -> None:
        """Initialize the stack execution error with a literal-redacted SQL preview.

        Imports ``redact_sql_literals`` at call time because ``sqlspec.exceptions`` is
        loaded while ``sqlspec.observability`` dependencies are still initializing.
        """
        from sqlspec.observability._common import redact_sql_literals

        pipeline_state = "enabled" if native_pipeline else "disabled"
        adapter_label = adapter or "unknown-adapter"
        redacted_sql = redact_sql_literals(sql, dialect=adapter)
        preview = " ".join(redacted_sql.strip().split())
        if len(preview) > STACK_SQL_PREVIEW_LIMIT:
            preview = f"{preview[: STACK_SQL_PREVIEW_LIMIT - 3]}..."
        detail = (
            f"Stack operation {operation_index} failed on {adapter_label} "
            f"(mode={mode}, pipeline={pipeline_state}) sql={preview}"
        )
        super().__init__(detail)
        self.operation_index = operation_index
        self.sql = sql
        self.original_error = original_error
        self.adapter = adapter
        self.mode = mode
        self.native_pipeline = native_pipeline
        self.downgrade_reason = downgrade_reason

    def __str__(self) -> str:
        base = super().__str__()
        return f"{base}: {self.original_error}" if self.original_error else base


class OperationalError(SQLSpecError):
    """Operational database error (timeout, disk full, resource limit)."""


class ReplicaUnavailableError(OperationalError):
    """No healthy replica is available and primary fallback is disabled."""


class RoutingContextError(ImproperConfigurationError):
    """Invalid routing mode, replica group, or primary-only operation."""


class QueryTimeoutError(OperationalError):
    """Query execution exceeded a timeout or deadline.

    Raised when:
        - Lock wait timeout exceeded (MySQL 1205)
        - Statement or service deadline exceeded
    """


class OperationCancelledError(OperationalError):
    """Database operation was explicitly cancelled by a caller or operator."""


class StorageOperationFailedError(SQLSpecError):
    """Raised when a storage backend operation fails."""


class StorageCapabilityError(SQLSpecError):
    """Raised when a requested storage bridge capability is unavailable."""

    def __init__(self, message: str, *, capability: str | None = None, remediation: str | None = None) -> None:
        parts = [message]
        if capability:
            parts.append(f"(capability: {capability})")
        if remediation:
            parts.append(remediation)
        detail = " ".join(parts)
        super().__init__(detail)
        self.capability = capability
        self.remediation = remediation


class FileNotFoundInStorageError(StorageOperationFailedError):
    """Raised when a file or object is not found in the storage backend."""


class FileExistsInStorageError(StorageOperationFailedError):
    """Raised when writing to an existing object with overwrite disabled."""


class StoragePathTraversalError(StorageOperationFailedError):
    """Raised when a storage path would resolve outside its backend root."""

    def __init__(self, path: str, root: str | None = None) -> None:
        detail = f"Storage path {path!r} resolves outside the backend root"
        if root:
            detail = f"{detail} {root!r}"
        super().__init__(detail)
        self.path = path
        self.root = root


class SQLFileNotFoundError(SQLSpecError):
    """Raised when a SQL file cannot be found."""

    def __init__(self, name: str, path: "str | None" = None, *, message: "str | None" = None) -> None:
        """Initialize the error.

        Args:
            name: Name of the SQL file.
            path: Optional path where the file was expected.
            message: Optional pre-formatted error message override.
        """
        resolved_message = (
            message
            if message is not None
            else (f"SQL file '{name}' not found at path: {path}" if path else f"SQL file '{name}' not found")
        )
        super().__init__(resolved_message)
        self.name = name
        self.path = path


class SQLStatementNotFoundError(SQLFileNotFoundError):
    """Raised when a named SQL statement is not loaded."""

    def __init__(self, name: str, normalized_name: str, query_count: int, *, message: "str | None" = None) -> None:
        """Initialize the error.

        Args:
            name: Name requested by the caller.
            normalized_name: Normalized statement name used for lookup.
            query_count: Number of SQL statements loaded in the registry.
            message: Optional pre-formatted error message override.
        """
        if message is not None:
            resolved_message = message
        elif query_count == 0:
            resolved_message = f"SQL statement '{name}' not found. No SQL statements are loaded."
        else:
            resolved_message = (
                f"SQL statement '{name}' not found. {query_count} SQL statements are loaded. "
                "Use list_queries() to inspect available statement names."
            )
        super().__init__(name, None, message=resolved_message)
        self.normalized_name = normalized_name
        self.query_count = query_count


class SQLFragmentNotFoundError(SQLStatementNotFoundError):
    """Raised when a SQL fragment named by an include or lookup is not loaded."""

    def __init__(self, name: str, normalized_name: str, fragment_count: int) -> None:
        """Initialize the error.

        Args:
            name: Fragment name requested by the caller or include marker.
            normalized_name: Normalized fragment name used for lookup.
            fragment_count: Number of SQL fragments loaded in the registry.
        """
        if fragment_count == 0:
            message = f"SQL fragment '{name}' not found. No SQL fragments are loaded."
        else:
            message = (
                f"SQL fragment '{name}' not found. {fragment_count} SQL fragments are loaded. "
                "Use list_fragments() to inspect available fragment names."
            )
        super().__init__(name, normalized_name, fragment_count, message=message)


class SQLFileParseError(SQLSpecError):
    """Raised when a SQL file cannot be parsed."""

    def __init__(self, name: str, path: str, original_error: "Exception", line: "int | None" = None) -> None:
        """Initialize the error.

        Args:
            name: Name of the SQL file.
            path: Path to the SQL file.
            original_error: The underlying parsing error.
            line: Optional 1-based line number where the error was detected.
        """
        message = f"Failed to parse SQL file '{name}' at {path}: {original_error}"
        if line is not None:
            message = f"{message} (line {line})"
        super().__init__(message)
        self.name = name
        self.path = path
        self.original_error = original_error
        self.line = line


class SQLSlotError(SQLSpecError):
    """Raised when a SQL statement slot is missing, unknown, or conflicts."""

    def __init__(self, statement: str, message: str) -> None:
        """Initialize the error.

        Args:
            statement: Name of the SQL statement whose slots could not be filled.
            message: Description of the slot problem.
        """
        super().__init__(f"SQL statement '{statement}': {message}")
        self.statement = statement


class MigrationError(SQLSpecError):
    """Base exception for migration-related errors."""


class AmbiguousIdentifierError(SQLSpecError):
    """An identifier has no exact catalog match and matches several names case-insensitively."""


class OutOfOrderMigrationError(MigrationError):
    """Raised when an out-of-order migration is detected in strict mode.

    Out-of-order migrations occur when a pending migration has a timestamp
    earlier than already-applied migrations, typically from late-merging branches.
    """


class SquashValidationError(MigrationError):
    """Raised when migration squash validation fails.

    Squash validation errors occur when:
        - Version range is invalid (start > end)
        - Gap detected in version sequence
        - Mixed migration types that cannot be squashed
        - Target file already exists
    """


SQLSTATE_CLASS_CODE_LEN: Final[int] = 2
_REDACTED: Final[str] = "<redacted>"
_MAX_BARE_ODBC_VALUE_LEN: Final[int] = 1024
_CREDENTIAL_KEY_SUFFIXES: Final[tuple[str, ...]] = (
    "password",
    "passwd",
    "pwd",
    "passphrase",
    "private_key",
    "token",
    "secret",
    "secret_access_key",
    "secret_key",
    "access_key",
    "accesskey",
    "account_key",
    "accountkey",
    "api_key",
    "apikey",
    "passcode",
    "entra_id",
    "logdata",
)
_NON_WS_RE: Final[re.Pattern[str]] = re.compile(r"\S+")
_KV_KEY_RE: Final[re.Pattern[str]] = re.compile(r"(?<![\w.])([\w.]+)\s*=\s*")
_QUOTED_MAP_KEY_RE: Final[re.Pattern[str]] = re.compile(
    r"(?<![\w.])([\w.]+)(['\"]?\s*:\s*)(?:\"(?:[^\"\\]|\\.|\"\")*\"|'(?:[^'\\]|\\.|'')*')"
)
_BEARER_VALUE_RE: Final[re.Pattern[str]] = re.compile(r"\b(Bearer\s+)[A-Za-z0-9\-._~+/=]{16,}", re.IGNORECASE)

SQLSTATE_EXCEPTION_MAP: Final[dict[str, type[SQLSpecError]]] = {
    "25006": ReadOnlyTransactionError,
    "23505": UniqueViolationError,
    "23503": ForeignKeyViolationError,
    "23502": NotNullViolationError,
    "23514": CheckViolationError,
    "40001": SerializationConflictError,
    "40P01": DeadlockError,
    "57014": OperationalError,
    "02": NotFoundError,
    "08": DatabaseConnectionError,
    "22": DataError,
    "23": IntegrityError,
    "28": PermissionDeniedError,
    "40": TransactionError,
    "42": SQLParsingError,
    "53": OperationalError,
    "54": OperationalError,
    "55": OperationalError,
    "57": OperationalError,
    "58": OperationalError,
}


def redact_connection_secrets(text: str) -> str:
    """Mask credentials inside connection error messages, DSNs, and headers.

    Masks URI userinfo, Oracle EZConnect ``user/password@`` segments, key-value
    secret assignments (including braced ODBC values with ``}}`` escapes and
    bare ODBC values terminated by ``;``), quoted mapping secret values, and
    long ``Bearer`` tokens. Note that URI passwords containing whitespace are
    not covered, and mapped exceptions still attach the original driver
    exception via ``__cause__`` when callers inspect it.

    Args:
        text: Error message or connection string text to sanitize.

    Returns:
        Text with matched secret values replaced by ``<redacted>``.
    """
    if not text:
        return text
    has_at = "@" in text
    has_eq = "=" in text
    has_colon = ":" in text
    has_bearer = "bearer" in text.lower()
    if not (has_at or has_eq or has_colon or has_bearer):
        return text
    redacted = text
    if has_at:
        redacted = _NON_WS_RE.sub(_mask_at_token, redacted)
    if "=" in redacted:
        redacted = _replace_kv_secrets(redacted)
    if ":" in redacted:
        redacted = _QUOTED_MAP_KEY_RE.sub(_replace_quoted_map_secret, redacted)
    if has_bearer:
        redacted = _BEARER_VALUE_RE.sub(r"\1<redacted>", redacted)
    return redacted


def with_cause(error: ExceptionT, cause: "BaseException | None") -> ExceptionT:
    """Attach ``cause`` to ``error`` as its direct cause and return ``error``.

    ``raise with_cause(error, cause) from cause`` sets ``__cause__`` on the exception itself
    instead of relying on the ``raise`` statement to apply its ``from`` clause. Passing
    ``None`` suppresses the implicit context, as ``from None`` does.

    Args:
        error: Exception about to be raised.
        cause: Exception that caused ``error``, or ``None`` to suppress the implicit context.

    Returns:
        ``error``, with ``__cause__`` set to ``cause``.
    """
    error.__cause__ = cause
    return error


def map_sqlstate_to_exception(sqlstate: str | None) -> type[SQLSpecError] | None:
    """Map a SQLSTATE code to a SQLSpec exception class.

    Checks in order of specificity:
        1. Exact 5-character match
        2. 2-character class match

    Args:
        sqlstate: 5-character SQLSTATE code

    Returns:
        Matching exception class or None if not mapped
    """
    if not sqlstate:
        return None

    exc_map = SQLSTATE_EXCEPTION_MAP

    if exc_class := exc_map.get(sqlstate):
        return exc_class

    if len(sqlstate) >= SQLSTATE_CLASS_CODE_LEN and (exc_class := exc_map.get(sqlstate[:SQLSTATE_CLASS_CODE_LEN])):
        return exc_class

    return None


def _mask_at_token(match: re.Match[str]) -> str:
    token = match.group(0)
    if "@" not in token:
        return token
    head, _, tail = token.rpartition("@")
    if not tail:
        return token
    scheme_sep = head.find("://")
    if scheme_sep != -1:
        userinfo = head[scheme_sep + 3 :]
        colon_idx = userinfo.find(":")
        slash_idx = userinfo.find("/")
        if colon_idx != -1 and (slash_idx == -1 or colon_idx < slash_idx) and colon_idx + 1 < len(userinfo):
            prefix = head[: scheme_sep + 3 + colon_idx + 1]
            return f"{prefix}{_REDACTED}@{tail}"
        return token
    slash_idx = head.find("/")
    if slash_idx > 0 and slash_idx + 1 < len(head) and (tail[0].isalnum() or tail[0] in "_["):
        prev = head[slash_idx - 1]
        if prev.isalnum() or prev in "_.$#":
            return f"{head[: slash_idx + 1]}{_REDACTED}@{tail}"
    return token


def _scan_braced_value_end(text: str, start: int) -> int:
    length = len(text)
    idx = start + 1
    while idx < length:
        if text[idx] == "}":
            if idx + 1 < length and text[idx + 1] == "}":
                idx += 2
                continue
            return idx + 1
        idx += 1
    return length


def _scan_quoted_value_end(text: str, start: int) -> int:
    quote = text[start]
    length = len(text)
    idx = start + 1
    while idx < length:
        ch = text[idx]
        if ch == "\\":
            idx += 2
            continue
        if ch == quote:
            if idx + 1 < length and text[idx + 1] == quote:
                idx += 2
                continue
            return idx + 1
        idx += 1
    return length


def _scan_kv_value_end(text: str, start: int, *, in_query: bool) -> int:
    length = len(text)
    if start >= length:
        return start
    if in_query:
        idx = start
        while idx < length and text[idx] != "&" and not text[idx].isspace():
            idx += 1
        return idx
    first = text[start]
    if first == "{":
        return _scan_braced_value_end(text, start)
    if first in {"'", '"'}:
        return _scan_quoted_value_end(text, start)
    semi_limit = min(length, start + _MAX_BARE_ODBC_VALUE_LEN + 1)
    semi_idx = text.find(";", start, semi_limit)
    if semi_idx != -1 and "\r" not in text[start:semi_idx] and "\n" not in text[start:semi_idx]:
        return semi_idx
    idx = start
    while idx < length and not text[idx].isspace():
        idx += 1
    return idx


def _replace_kv_secrets(text: str) -> str:
    parts: list[str] = []
    pos = 0
    while True:
        match = _KV_KEY_RE.search(text, pos)
        if match is None:
            parts.append(text[pos:])
            return "".join(parts)
        key = match.group(1)
        if not key.lower().endswith(_CREDENTIAL_KEY_SUFFIXES):
            parts.append(text[pos : match.end()])
            pos = match.end()
            continue
        val_start = match.end()
        in_query = match.start() > 0 and text[match.start() - 1] in "?&"
        val_end = _scan_kv_value_end(text, val_start, in_query=in_query)
        parts.append(text[pos:val_start])
        if val_end > val_start:
            parts.append(_REDACTED)
        pos = val_end


def _replace_quoted_map_secret(match: re.Match[str]) -> str:
    key = match.group(1)
    if not key.lower().endswith(_CREDENTIAL_KEY_SUFFIXES):
        return match.group(0)
    full = match.group(0)
    prefix = key + match.group(2)
    quote = full[len(prefix)]
    return f"{prefix}{quote}{_REDACTED}{quote}"


def _classify_timeout_or_cancellation(message: str) -> "type[OperationalError] | None":
    error_msg = message.lower()
    timeout_markers = ("timeout", "timed out", "deadline exceeded", "deadline_exceeded")
    if any(marker in error_msg for marker in timeout_markers):
        return QueryTimeoutError
    cancellation_markers = ("cancel", "interrupt")
    if any(marker in error_msg for marker in cancellation_markers):
        return OperationCancelledError
    return None
