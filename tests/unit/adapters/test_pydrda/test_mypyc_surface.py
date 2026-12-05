"""Unit tests for pydrda MyPyC inventory, smoke registry, and hashed requirement profiles."""

import importlib
from pathlib import Path
from typing import Any

import pytest
from tools.scripts.export_hashed_requirements import REQUIREMENT_PROFILES
from tools.scripts.mypyc_inventory import build_inventory, validate_inventory
from tools.scripts.mypyc_smoke import SDK_PROFILE_DEPENDENCIES, SMOKE_IMPORTS, _discover_adapter_config_classes

__all__ = ()

PROJECT_ROOT = Path(__file__).resolve().parents[4]

COMPILED_PYDRDA_MODULES: tuple[str, ...] = (
    "sqlspec/adapters/pydrda/core.py",
    "sqlspec/adapters/pydrda/driver.py",
    "sqlspec/adapters/pydrda/pool.py",
    "sqlspec/adapters/pydrda/tenant.py",
    "sqlspec/adapters/pydrda/type_converter.py",
)

INTERPRETED_PYDRDA_MODULES: tuple[str, ...] = (
    "sqlspec/adapters/pydrda/__init__.py",
    "sqlspec/adapters/pydrda/_typing.py",
    "sqlspec/adapters/pydrda/config.py",
    "sqlspec/adapters/pydrda/data_dictionary.py",
)

EXPECTED_SMOKE_IMPORTS: tuple[tuple[str, str, str | None], ...] = (
    ("pydrda_core", "sqlspec.adapters.pydrda.core", "build_connection_config"),
    ("pydrda_pool", "sqlspec.adapters.pydrda.pool", "PydrdaSyncConnectionPool"),
    ("pydrda_driver", "sqlspec.adapters.pydrda.driver", None),
    ("pydrda_tenant", "sqlspec.adapters.pydrda.tenant", None),
)


def test_mypyc_inventory_validates_and_counts_25_adapter_driver_shells() -> None:
    """mypyc_inventory validates cleanly and reports 25 compiled adapter driver shells."""
    assert validate_inventory(PROJECT_ROOT) == []

    inventory = build_inventory(PROJECT_ROOT)
    driver_shells = inventory["adapter_driver_shells"]
    assert driver_shells["count"] == 25
    assert "25" in driver_shells["reason"]
    assert "sqlspec/adapters/pydrda/driver.py" in driver_shells["modules"]


@pytest.mark.parametrize("module_path", COMPILED_PYDRDA_MODULES)
def test_mypyc_inventory_classifies_pydrda_hot_surfaces_as_compiled(module_path: str) -> None:
    """All five pydrda hot-path modules appear in compiled_modules and hot_surfaces."""
    inventory = build_inventory(PROJECT_ROOT)
    assert module_path in inventory["compiled_modules"]
    assert module_path in inventory["hot_surfaces"]
    assert inventory["hot_surfaces"][module_path]["status"] == "compiled"
    assert inventory["hot_surfaces"][module_path]["classification"] == "compile_now"


@pytest.mark.parametrize("module_path", INTERPRETED_PYDRDA_MODULES)
def test_mypyc_inventory_keeps_pydrda_boundary_modules_interpreted(module_path: str) -> None:
    """pydrda package boundary, typing, config, and data dictionary stay interpreted."""
    inventory = build_inventory(PROJECT_ROOT)
    assert module_path in inventory["interpreted_modules"]
    assert module_path not in inventory["compiled_modules"]


def test_mypyc_smoke_sdk_profile_includes_drda_in_sorted_order() -> None:
    """SDK_PROFILE_DEPENDENCIES includes drda in alphabetical order."""
    assert "drda" in SDK_PROFILE_DEPENDENCIES
    assert list(SDK_PROFILE_DEPENDENCIES) == sorted(SDK_PROFILE_DEPENDENCIES)


@pytest.mark.parametrize(("entry_name", "module_name", "attribute"), EXPECTED_SMOKE_IMPORTS)
def test_mypyc_smoke_imports_include_pydrda_entries(entry_name: str, module_name: str, attribute: str | None) -> None:
    """SMOKE_IMPORTS registers compiled pydrda core, pool, driver, and tenant entries."""
    smoke_by_name = {entry.name: entry for entry in SMOKE_IMPORTS}
    assert entry_name in smoke_by_name
    entry = smoke_by_name[entry_name]
    assert entry.module == module_name
    assert entry.attribute == attribute
    assert entry.require_compiled is True
    assert entry.optional_dependency == "drda"


def test_discover_adapter_config_classes_skips_missing_drda_unless_required(monkeypatch: pytest.MonkeyPatch) -> None:
    """Missing drda is collected in skipped when optional and raises when required."""
    real_import_module = importlib.import_module

    def fake_import_module(name: str, package: str | None = None) -> Any:
        if name == "sqlspec.adapters.pydrda.config":
            raise ModuleNotFoundError("No module named 'drda'", name="drda")
        return real_import_module(name, package)

    monkeypatch.setattr(importlib, "import_module", fake_import_module)

    skipped: list[str] = []
    discovered = _discover_adapter_config_classes(skipped=skipped)
    assert any("sqlspec.adapters.pydrda.config" in item and "drda" in item for item in skipped)
    assert all(not qualified.startswith("sqlspec.adapters.pydrda.config.") for qualified, _ in discovered)

    with pytest.raises(ModuleNotFoundError, match="drda"):
        _discover_adapter_config_classes(skipped=[], required_sdks=("drda",))


def test_hashed_requirements_define_sdist_pydrda_profiles() -> None:
    """pydrda is exported via sdist-compatible drivers-pydrda profiles rather than binary-only drivers."""
    assert "pydrda" not in REQUIREMENT_PROFILES["drivers"]
    assert REQUIREMENT_PROFILES["drivers-pydrda"] == ("pydrda",)
    assert REQUIREMENT_PROFILES["drivers-pydrda-build"] == ("setuptools",)


@pytest.mark.parametrize("workflow_relpath", (".github/workflows/test-build.yml", ".github/workflows/publish.yml"))
def test_wheel_workflows_wire_drivers_pydrda_without_only_binary(workflow_relpath: str) -> None:
    """Linux wheel smoke workflows export and install drivers-pydrda using build constraints."""
    workflow_text = (PROJECT_ROOT / workflow_relpath).read_text(encoding="utf-8")
    assert "--profile drivers-pydrda --profile drivers-pydrda-build" in workflow_text
    install_line = (
        "uv pip install --no-config --python test-mypyc --require-hashes "
        "--build-constraints .build-requirements/drivers-pydrda-build.txt "
        "-r .build-requirements/drivers-pydrda.txt"
    )
    assert install_line in workflow_text
