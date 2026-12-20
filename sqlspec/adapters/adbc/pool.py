"""Exclusive ADBC connection clone pooling."""

import contextlib
import math
import threading
import time
from typing import TYPE_CHECKING, final

from mypy_extensions import mypyc_attr

from sqlspec.adapters.adbc._typing import AdbcNativeError
from sqlspec.adapters.adbc.core import create_mapped_exception
from sqlspec.driver._pool import SyncBoundedConnectionPool, _Lock
from sqlspec.exceptions import ConnectionTimeoutError, DatabaseConnectionError, ImproperConfigurationError, with_cause

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.adapters.adbc._typing import AdbcConnection, AdbcRawCursor

__all__ = ("AdbcConnectionPool",)


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class AdbcConnectionPool(SyncBoundedConnectionPool):
    """Own one original seed and bounded exclusive native clone leases.

    Native creation, cloning and cleanup run outside the bookkeeping condition.
    Failed cleanup retains ownership until a subsequent close retries it.
    """

    __slots__ = ("_clones", "_create_connection_fn", "_reservations", "_reset_mode", "_seed", "_seed_lock", "_state")

    def __init__(
        self,
        create_connection: "Callable[[], AdbcConnection]",
        *,
        max_size: object = 4,
        timeout: float = 30.0,
        reset_mode: str = "postgres",
    ) -> None:
        """Configure a lazy pool without opening any native connections."""
        if isinstance(max_size, bool) or not isinstance(max_size, int) or max_size <= 0:
            msg = "ADBC pool max_size must be a positive integer."
            raise ImproperConfigurationError(msg)
        if not math.isfinite(timeout) or timeout < 0:
            msg = "ADBC pool timeout must be finite and nonnegative."
            raise ImproperConfigurationError(msg)
        if reset_mode not in {"postgres", "rollback"}:
            msg = f"Unsupported ADBC pool reset mode: {reset_mode!r}."
            raise ImproperConfigurationError(msg)
        super().__init__(
            min_size=0,
            max_size=max_size,
            timeout=timeout,
            recycle_seconds=0,
            health_check_interval=0.0,
            allow_zero_timeout=True,
            enforce_fork_guard=True,
            validate_bounds=False,
        )
        self._create_connection_fn = create_connection
        self._reset_mode = reset_mode
        self._seed_lock = _Lock()
        self._seed: AdbcConnection | None = None
        self._clones: dict[int, tuple[AdbcConnection, str]] = {}
        self._reservations = 0
        self._state = "OPEN"

    @property
    def is_closed(self) -> bool:
        """Return whether every owned native resource has been closed."""
        self.check_pid()
        with self._condition:
            return self._state == "CLOSED"

    def size(self) -> int:
        """Return the number of tracked clones plus active reservations."""
        self.check_pid()
        with self._condition:
            return len(self._clones) + self._reservations

    def checked_out(self) -> int:
        """Return the number of active exclusive clone leases."""
        self.check_pid()
        with self._condition:
            return sum(1 for _, state in self._clones.values() if state == "active")

    def idle(self) -> int:
        """Return the number of idle reusable clones."""
        self.check_pid()
        with self._condition:
            return sum(1 for _, state in self._clones.values() if state == "idle")

    def acquire(self) -> "AdbcConnection":
        """Acquire an exclusive clone or wait up to the configured timeout."""
        self.check_pid()
        deadline = time.monotonic() + self._timeout
        with self._condition:
            while True:
                if self._state != "OPEN":
                    raise self._build_closed_error(during_acquire=False)
                for key, (connection, state) in self._clones.items():
                    if state == "idle":
                        self._clones[key] = (connection, "active")
                        return connection
                if len(self._clones) + self._reservations < self._max_size:
                    self._reservations += 1
                    break
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise self._build_timeout_error()
                self._condition.wait(min(remaining, threading.TIMEOUT_MAX))
        try:
            with self._seed_lock:
                if self._seed is None:
                    self._seed = self._create_connection_fn()
                try:
                    connection = self._seed.adbc_clone()
                except AdbcNativeError as exc:
                    raise with_cause(create_mapped_exception(exc), exc) from exc
        except BaseException:
            with self._condition:
                self._reservations -= 1
                self._condition.notify_all()
            with contextlib.suppress(BaseException):
                self._finish_close()
            raise
        with self._condition:
            self._reservations -= 1
            accepted = self._state == "OPEN"
            self._clones[id(connection)] = (connection, "active" if accepted else "closing")
            self._condition.notify_all()
        if not accepted:
            self._close_clone(connection)
            self._finish_close()
            raise self._build_closed_error(during_acquire=True)
        return connection

    def release(self, connection: "AdbcConnection", *, discard: bool = False) -> None:
        """Reset a successful lease for reuse, or evict it after failure/shutdown."""
        self.check_pid()
        with self._condition:
            entry = self._clones.get(id(connection))
            if entry is None or entry[0] is not connection or entry[1] != "active":
                msg = "Connection is not an active lease of this ADBC pool."
                raise DatabaseConnectionError(msg)
            reset = self._state == "OPEN" and not discard
            self._clones[id(connection)] = (connection, "resetting" if reset else "closing")
        try:
            if reset:
                self._reset_clone(connection)
            elif discard:
                connection.rollback()
        except BaseException:
            with self._condition:
                self._clones[id(connection)] = (connection, "closing")
            with contextlib.suppress(BaseException):
                self._close_clone(connection)
                self._finish_close()
            raise
        with self._condition:
            if reset and self._state == "OPEN":
                self._clones[id(connection)] = (connection, "idle")
                self._condition.notify_all()
                return
            self._clones[id(connection)] = (connection, "closing")
        self._close_clone(connection)
        self._finish_close()

    def close(self) -> bool:
        """Begin terminal drain and retry failed cleanup without closing active leases.

        Returns:
            True only when every owned clone and the original seed are closed.
        """
        self.check_pid()
        with self._condition:
            if self._state == "CLOSED":
                return True
            self._state = "DRAINING"
            closing = []
            for key, (connection, state) in self._clones.items():
                if state in {"idle", "quarantined"}:
                    self._clones[key] = (connection, "closing")
                    closing.append(connection)
            self._condition.notify_all()
        first_error: BaseException | None = None
        for connection in closing:
            try:
                self._close_clone(connection)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        try:
            self._finish_close()
        except BaseException as exc:
            if first_error is None:
                first_error = exc
        if first_error is not None:
            raise first_error
        with self._condition:
            return self._state == "CLOSED"

    def _build_fork_error(self) -> Exception:
        msg = "ADBC pools cannot be used after fork; create a new configuration in the child."
        return DatabaseConnectionError(msg)

    def _build_timeout_error(self) -> Exception:
        msg = "Timed out waiting for an exclusive ADBC connection."
        return ConnectionTimeoutError(msg)

    def _build_closed_error(self, *, during_acquire: bool = False) -> Exception:
        msg = (
            "ADBC pool closed during connection acquisition."
            if during_acquire
            else "ADBC pool is closed to new acquisitions."
        )
        return DatabaseConnectionError(msg)

    def _reset_clone(self, connection: "AdbcConnection") -> None:
        if self._reset_mode == "rollback":
            connection.rollback()
            return
        cursor: AdbcRawCursor | None = None
        first_error: BaseException | None = None
        try:
            connection.rollback()
            connection.adbc_connection.set_autocommit(True)
            cursor = connection.cursor()
            cursor.execute("DISCARD ALL")
        except BaseException as exc:
            first_error = exc
        finally:
            if cursor is not None:
                try:
                    cursor.close()
                except BaseException as exc:
                    if first_error is None:
                        first_error = exc
            try:
                connection.adbc_connection.set_autocommit(False)
            except BaseException as exc:
                if first_error is None:
                    first_error = exc
        if first_error is not None:
            raise first_error

    def _close_clone(self, connection: "AdbcConnection") -> None:
        try:
            connection.close()
        except BaseException:
            with self._condition:
                self._clones[id(connection)] = (connection, "quarantined")
                self._condition.notify_all()
            raise
        with self._condition:
            del self._clones[id(connection)]
            self._condition.notify_all()

    def _finish_close(self) -> None:
        with self._condition:
            if self._state != "DRAINING" or self._clones or self._reservations:
                return
        with self._seed_lock:
            with self._condition:
                if self._state != "DRAINING" or self._clones or self._reservations:
                    return
            if self._seed is not None:
                self._seed.close()
                self._seed = None
            with self._condition:
                self._state = "CLOSED"
                self._condition.notify_all()
