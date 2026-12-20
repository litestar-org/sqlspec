"""Sampling configuration for observability data.

This module provides sampling configuration to control the volume of
logs, metrics, and traces emitted by the observability system.
Sampling can significantly reduce cloud logging costs while maintaining
visibility into errors and slow queries.
"""

import secrets
import zlib
from typing import ClassVar, Final, final

from mypy_extensions import mypyc_attr

try:
    from librt.random import random as _random_float
except ImportError:
    from random import random as _random_float

__all__ = ("SamplingConfig",)

_PROCESS_SALT: Final[bytes] = secrets.token_bytes(16)
_PROCESS_SALT_CRC: Final[int] = zlib.crc32(_PROCESS_SALT)


@final
@mypyc_attr(allow_interpreted_subclasses=False, acyclic=True)
class SamplingConfig:
    """Configuration for log and metric sampling.

    Controls when observability data (logs, spans, metrics) is emitted.
    Supports both random and deterministic sampling modes, with
    force-sample conditions for errors and slow queries.

    Attributes:
        sample_rate: Probability of sampling (0.0 to 1.0). 1.0 means always sample.
        force_sample_on_error: If True, always sample when an error occurs.
        force_sample_slow_queries_ms: If set, always sample queries slower than this threshold.
        deterministic: If True, use per-process hash-based sampling salted with the
            process salt so identical correlation IDs yield repeatable decisions
            within the same process without cross-process correlation.
    """

    __slots__ = (
        "_slow_query_explicit",
        "deterministic",
        "force_sample_on_error",
        "force_sample_slow_queries_ms",
        "sample_rate",
    )

    DEFAULT_SAMPLE_RATE: ClassVar[float] = 1.0
    """Default sample rate (100% - sample everything)."""

    DEFAULT_SLOW_QUERY_THRESHOLD_MS: ClassVar[float] = 100.0
    """Default threshold in milliseconds for slow query detection."""

    HASH_MODULUS: ClassVar[int] = 10000
    """Modulus for deterministic hash-based sampling."""

    def __init__(
        self,
        *,
        sample_rate: float = 1.0,
        force_sample_on_error: bool = True,
        force_sample_slow_queries_ms: float | None = -1.0,
        deterministic: bool = True,
    ) -> None:
        """Initialize sampling configuration.

        Args:
            sample_rate: Probability of sampling (0.0 to 1.0). Values outside
                this range are clamped. Defaults to 1.0 (always sample).
            force_sample_on_error: If True, always sample when an error occurs.
                Defaults to True.
            force_sample_slow_queries_ms: If set, always sample queries that take
                longer than this threshold in milliseconds. Defaults to 100.0ms.
                Set to None to disable.
            deterministic: If True, use per-process hash-based sampling salted with the
                process salt so the same correlation ID is sampled consistently within
                the current process (not shared across separate processes). If False, use
                random sampling. Defaults to True.
        """
        self.sample_rate = max(0.0, min(1.0, sample_rate))
        self.force_sample_on_error = force_sample_on_error
        if force_sample_slow_queries_ms is not None and force_sample_slow_queries_ms < 0.0:
            self.force_sample_slow_queries_ms: float | None = self.DEFAULT_SLOW_QUERY_THRESHOLD_MS
            self._slow_query_explicit = False
        else:
            self.force_sample_slow_queries_ms = force_sample_slow_queries_ms
            self._slow_query_explicit = True
        self.deterministic = deterministic

    def __repr__(self) -> str:
        return (
            f"SamplingConfig(sample_rate={self.sample_rate!r}, "
            f"force_sample_on_error={self.force_sample_on_error!r}, "
            f"force_sample_slow_queries_ms={self.force_sample_slow_queries_ms!r}, "
            f"deterministic={self.deterministic!r})"
        )

    def __eq__(self, other: object) -> bool:
        if not isinstance(other, SamplingConfig):
            return NotImplemented
        return (
            self.sample_rate == other.sample_rate
            and self.force_sample_on_error == other.force_sample_on_error
            and self.force_sample_slow_queries_ms == other.force_sample_slow_queries_ms
            and self.deterministic == other.deterministic
        )

    def __hash__(self) -> int:
        msg = "SamplingConfig objects are mutable and unhashable"
        raise TypeError(msg)

    def should_sample(
        self,
        correlation_id: str | None = None,
        *,
        is_error: bool = False,
        duration_ms: float | None = None,
        force: bool = False,
    ) -> bool:
        """Determine if this request should be sampled.

        Evaluates force-sample conditions first (errors, slow queries, explicit force),
        then falls back to rate-based sampling.

        Args:
            correlation_id: The correlation ID for deterministic sampling.
                If None and deterministic=True, falls back to random sampling.
            is_error: Whether this request resulted in an error.
            duration_ms: Query duration in milliseconds, if known.
            force: Explicit force-sample flag from application code.

        Returns:
            True if the request should be sampled, False otherwise.
        """
        if force:
            return True

        if is_error and self.force_sample_on_error:
            return True

        if (
            duration_ms is not None
            and self.force_sample_slow_queries_ms is not None
            and duration_ms >= self.force_sample_slow_queries_ms
        ):
            return True

        if self.sample_rate >= 1.0:
            return True

        if self.sample_rate <= 0.0:
            return False

        if self.deterministic and correlation_id:
            hash_value = zlib.crc32(correlation_id.encode("utf-8"), _PROCESS_SALT_CRC) % self.HASH_MODULUS
            threshold = int(self.sample_rate * self.HASH_MODULUS)
            return hash_value < threshold

        return _random_float() < self.sample_rate  # noqa: S311

    def copy(self) -> "SamplingConfig":
        """Return a copy of the sampling configuration.

        Returns:
            A new SamplingConfig instance with the same values.
        """
        copied = SamplingConfig(
            sample_rate=self.sample_rate,
            force_sample_on_error=self.force_sample_on_error,
            force_sample_slow_queries_ms=self.force_sample_slow_queries_ms,
            deterministic=self.deterministic,
        )
        copied._slow_query_explicit = self._slow_query_explicit
        return copied
