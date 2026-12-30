"""Psycopg pgvector type handlers for vector data type support.

Provides automatic conversion between NumPy arrays and PostgreSQL vector types
via pgvector-python library. Supports both sync and async connections.

The optional pgvector.psycopg module is imported lazily on first registration
via ``import_optional`` and cached by Python's import loader.
"""

from typing import TYPE_CHECKING, Any, Final

from sqlspec.adapters.psycopg._typing import PsycopgProgrammingError as ProgrammingError
from sqlspec.adapters.psycopg._typing import psycopg_errors as errors
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_optional

if TYPE_CHECKING:
    from sqlspec.adapters.psycopg._typing import PsycopgConnection as Connection
    from sqlspec.adapters.psycopg._typing import PsycopgNativeAsyncConnection as AsyncConnection

__all__ = ("register_pgvector_async", "register_pgvector_sync")


logger: Final = get_logger(__name__)


def register_pgvector_sync(connection: "Connection[Any]") -> None:
    """Register pgvector type handlers on psycopg sync connection.

    Enables automatic conversion between NumPy arrays and PostgreSQL vector types
    using the pgvector-python library.

    Args:
        connection: Psycopg sync connection.
    """
    pgvector_psycopg = _pgvector_psycopg_module()
    if pgvector_psycopg is None:
        return

    try:
        pgvector_psycopg.register_vector(connection)
    except (ValueError, TypeError, ProgrammingError) as error:
        if _is_missing_vector_error(error):
            return
        logger.warning("Unexpected error during pgvector registration: %s", error)
    except Exception:
        logger.exception("Failed to register pgvector for psycopg sync")


async def register_pgvector_async(connection: "AsyncConnection[Any]") -> None:
    """Register pgvector type handlers on psycopg async connection.

    Enables automatic conversion between NumPy arrays and PostgreSQL vector types
    using the pgvector-python library.

    Args:
        connection: Psycopg async connection.
    """
    pgvector_psycopg = _pgvector_psycopg_module()
    if pgvector_psycopg is None:
        return

    try:
        register_vector_async = pgvector_psycopg.register_vector_async
        await register_vector_async(connection)
    except (ValueError, TypeError, ProgrammingError) as error:
        if _is_missing_vector_error(error):
            return
        logger.warning("Unexpected error during pgvector registration: %s", error)
    except Exception:
        logger.exception("Failed to register pgvector for psycopg async")


def _pgvector_psycopg_module() -> Any:
    """Return the ``pgvector.psycopg`` module when installed, otherwise ``None``."""
    return import_optional("pgvector.psycopg")


def _is_missing_vector_error(error: Exception) -> bool:
    """Check if error indicates missing vector type in database.

    Args:
        error: Exception to check.

    Returns:
        True if error indicates vector type not found.
    """
    message = str(error).lower()
    return (
        "vector type not found" in message
        or 'type "vector" does not exist' in message
        or "vector type does not exist" in message
        or isinstance(error, errors.UndefinedObject)
    )
