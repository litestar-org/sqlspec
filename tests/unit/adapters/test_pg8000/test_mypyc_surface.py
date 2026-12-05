"""Unit tests for pg8000 mypyc inventory, wheel smoke, and hashed requirements registration."""

import importlib
from pathlib import Path
from typing import Any

import pytest
from tools.scripts.export_hashed_requirements import REQUIREMENT_PROFILES
from tools.scripts.mypyc_inventory import (
    HOT_SURFACE_CLASSIFICATIONS,
    build_inventory,
    classify_module,
    load_mypyc_patterns,
    validate_inventory,
)
from tools.scripts.mypyc_smoke import (
    SDK_PROFILE_DEPENDENCIES,
    SMOKE_IMPORTS,
    SmokeImport,
    _discover_adapter_config_classes,
)

__all__ = (
    "test_discover_adapter_config_classes_allows_missing_pg8000_when_optional",
    "test_export_hashed_requirements_drivers_profile_includes_pg8000",
    "test_mypyc_inventory_classifies_pg8000_compiled_modules",
    "test_mypyc_inventory_classifies_pg8000_interpreted_modules",
    "test_mypyc_inventory_validates_and_counts_pg8000_adapter",
    "test_mypyc_smoke_registers_pg8000_entries",
    "test_mypyc_smoke_sdk_profile_includes_pg8000",
)

ROOT = Path(__file__).resolve().parents[4]


@pytest.mark.parametrize(
    "module_path",
    [
        "sqlspec/adapters/pg8000/core.py",
        "sqlspec/adapters/pg8000/pool.py",
        "sqlspec/adapters/pg8000/type_converter.py",
        "sqlspec/adapters/pg8000/driver.py",
        "sqlspec/adapters/pg8000/tenant.py",
    ],
)
def test_mypyc_inventory_classifies_pg8000_compiled_modules(module_path: str) -> None:
    """Verify all five pg8000 hot modules classify as compiled and compile_now."""
    include_patterns, exclude_patterns = load_mypyc_patterns(ROOT)
    assert classify_module(module_path, include_patterns, exclude_patterns) == "compiled"
    assert module_path in HOT_SURFACE_CLASSIFICATIONS
    assert HOT_SURFACE_CLASSIFICATIONS[module_path]["classification"] == "compile_now"


@pytest.mark.parametrize(
    "module_path",
    [
        "sqlspec/adapters/pg8000/config.py",
        "sqlspec/adapters/pg8000/data_dictionary.py",
        "sqlspec/adapters/pg8000/_typing.py",
        "sqlspec/adapters/pg8000/__init__.py",
    ],
)
def test_mypyc_inventory_classifies_pg8000_interpreted_modules(module_path: str) -> None:
    """Verify pg8000 config, data_dictionary, _typing, and __init__ stay interpreted."""
    include_patterns, exclude_patterns = load_mypyc_patterns(ROOT)
    assert classify_module(module_path, include_patterns, exclude_patterns) == "interpreted"


def test_mypyc_inventory_validates_and_counts_pg8000_adapter() -> None:
    """Verify inventory validation passes and driver shell count reflects 25 adapters."""
    assert validate_inventory(ROOT) == []
    inventory = build_inventory(ROOT)
    driver_shells = inventory["adapter_driver_shells"]
    assert driver_shells["count"] == 25
    assert "All 25 adapter driver shells" in driver_shells["reason"]
    assert "sqlspec/adapters/pg8000/driver.py" in driver_shells["modules"]


def test_mypyc_smoke_sdk_profile_includes_pg8000() -> None:
    """Verify pg8000 is listed alphabetically in SDK_PROFILE_DEPENDENCIES."""
    assert "pg8000" in SDK_PROFILE_DEPENDENCIES
    oracledb_index = SDK_PROFILE_DEPENDENCIES.index("oracledb")
    pg8000_index = SDK_PROFILE_DEPENDENCIES.index("pg8000")
    psqlpy_index = SDK_PROFILE_DEPENDENCIES.index("psqlpy")
    assert oracledb_index < pg8000_index < psqlpy_index


@pytest.mark.parametrize(
    "expected",
    [
        SmokeImport("pg8000_core", "sqlspec.adapters.pg8000.core", "build_connection_config", True, "pg8000"),
        SmokeImport("pg8000_pool", "sqlspec.adapters.pg8000.pool", "Pg8000ConnectionPool", True, "pg8000"),
        SmokeImport("pg8000_driver", "sqlspec.adapters.pg8000.driver", None, True, "pg8000"),
        SmokeImport("pg8000_tenant", "sqlspec.adapters.pg8000.tenant", None, True, "pg8000"),
    ],
    ids=["core", "pool", "driver", "tenant"],
)
def test_mypyc_smoke_registers_pg8000_entries(expected: SmokeImport) -> None:
    """Verify SMOKE_IMPORTS includes pg8000 core, pool, driver, and tenant entries."""
    assert expected in SMOKE_IMPORTS


def test_discover_adapter_config_classes_allows_missing_pg8000_when_optional(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify _discover_adapter_config_classes treats missing pg8000 as an optional skip."""
    real_import_module = importlib.import_module

    def fake_import_module(name: str, package: str | None = None) -> Any:
        if name == "sqlspec.adapters.pg8000.config":
            raise ModuleNotFoundError("No module named 'pg8000'", name="pg8000")
        return real_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", fake_import_module)

    skipped: list[str] = []
    discovered = _discover_adapter_config_classes(skipped=skipped, required_sdks=())
    assert any("sqlspec.adapters.pg8000.config" in item for item in skipped)
    assert all(not qualname.startswith("sqlspec.adapters.pg8000.config.") for qualname, _ in discovered)

    with pytest.raises(ModuleNotFoundError, match="pg8000"):
        _discover_adapter_config_classes(skipped=[], required_sdks=("pg8000",))


def test_export_hashed_requirements_drivers_profile_includes_pg8000() -> None:
    """Verify pg8000 is enrolled in the standard binary-wheel drivers profile."""
    drivers = REQUIREMENT_PROFILES["drivers"]
    assert "pg8000" in drivers
    assert drivers.index("oracledb") < drivers.index("pg8000") < drivers.index("psqlpy")
    assert "drivers-pg8000" not in REQUIREMENT_PROFILES
