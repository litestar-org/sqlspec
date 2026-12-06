"""Unit tests for PG8000_INSTALLED typing flag and observability system mapping."""

import pytest

from sqlspec import _typing as private_typing
from sqlspec import typing as public_typing
from sqlspec.observability._common import resolve_db_system


def test_pg8000_installed_flag_parity() -> None:
    """Verify PG8000_INSTALLED is exported identically from private and public typing modules."""
    assert "PG8000_INSTALLED" in private_typing.__all__
    assert "PG8000_INSTALLED" in public_typing.__all__
    assert isinstance(bool(public_typing.PG8000_INSTALLED), bool)
    assert public_typing.PG8000_INSTALLED is private_typing.PG8000_INSTALLED


@pytest.mark.parametrize("identifier", ["pg8000", "Pg8000Driver", "Pg8000Config"])
def test_resolve_db_system_pg8000(identifier: str) -> None:
    """Verify observability maps pg8000 identifiers to postgresql."""
    assert resolve_db_system(identifier) == "postgresql"
