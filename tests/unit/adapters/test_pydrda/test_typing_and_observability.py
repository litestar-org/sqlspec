"""Tests for pydrda typing availability flags and observability db.system mapping."""

import sys

import pytest

import sqlspec._typing
import sqlspec.typing
from sqlspec.observability._common import resolve_db_system, resolve_effective_db_system
from sqlspec.utils.module_loader import reset_dependency_cache


@pytest.mark.parametrize("module", [sqlspec._typing, sqlspec.typing], ids=["private_typing", "public_typing"])
def test_pydrda_installed_is_exported(module: object) -> None:
    """PYDRDA_INSTALLED is declared in __all__ and exposed on both typing modules."""
    exported = getattr(module, "__all__", ())
    assert "PYDRDA_INSTALLED" in exported
    assert hasattr(module, "PYDRDA_INSTALLED")


def test_pydrda_installed_flag_is_lazy(monkeypatch: pytest.MonkeyPatch) -> None:
    """PYDRDA_INSTALLED re-evaluates drda availability lazily without eagerly importing drda."""
    try:
        with monkeypatch.context() as patch:
            patch.setitem(sys.modules, "drda", None)
            reset_dependency_cache("drda")
            assert bool(sqlspec.typing.PYDRDA_INSTALLED) is False
            assert bool(sqlspec._typing.PYDRDA_INSTALLED) is False

        with monkeypatch.context() as patch:
            patch.delitem(sys.modules, "drda", raising=False)
            reset_dependency_cache("drda")
            assert bool(sqlspec.typing.PYDRDA_INSTALLED) is True
            assert bool(sqlspec._typing.PYDRDA_INSTALLED) is True
            assert "drda" not in sys.modules
    finally:
        reset_dependency_cache("drda")


@pytest.mark.parametrize(
    "adapter_or_driver", ["pydrda", "PydrdaSyncDriver", "PydrdaAsyncDriver", "PydrdaSyncConfig", "PydrdaAsyncConfig"]
)
def test_resolve_db_system_maps_pydrda_to_db2(adapter_or_driver: str) -> None:
    """resolve_db_system maps pydrda adapter, config, and driver names to db2."""
    resolve_db_system.cache_clear()
    assert resolve_db_system(adapter_or_driver) == "db2"


@pytest.mark.parametrize(
    ("adapter", "driver"),
    [
        ("CustomConfig", "PydrdaSyncDriver"),
        ("CustomConfig", "PydrdaAsyncDriver"),
        ("PydrdaSyncConfig", None),
        ("PydrdaAsyncConfig", None),
    ],
)
def test_resolve_effective_db_system_maps_pydrda_to_db2(adapter: str, driver: str | None) -> None:
    """resolve_effective_db_system falls back to db2 for pydrda configs and drivers."""
    resolve_db_system.cache_clear()
    assert resolve_effective_db_system(adapter, driver=driver) == "db2"
