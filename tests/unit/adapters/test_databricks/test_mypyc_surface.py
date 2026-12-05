"""Unit tests for Databricks MyPyC inventory and wheel smoke registries."""

from pathlib import Path
from typing import Any

import pytest
from tools.scripts.mypyc_inventory import build_inventory, validate_inventory
from tools.scripts.mypyc_smoke import (
    SMOKE_IMPORTS,
    _adapter_config_construction_failure,
    _discover_adapter_config_classes,
)

from sqlspec.adapters.databricks.config import DatabricksConfig

PROJECT_ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture(scope="module")
def mypyc_inventory() -> dict[str, Any]:
    """Build the MyPyC surface inventory once for the module."""
    return build_inventory(PROJECT_ROOT)


def test_mypyc_inventory_validates_cleanly() -> None:
    """validate_inventory exits with zero errors for the repository."""
    assert validate_inventory(PROJECT_ROOT) == []


@pytest.mark.parametrize(
    "module_path",
    [
        "sqlspec/adapters/databricks/core.py",
        "sqlspec/adapters/databricks/pool.py",
        "sqlspec/adapters/databricks/type_converter.py",
        "sqlspec/adapters/databricks/driver.py",
        "sqlspec/adapters/databricks/migrations.py",
        "sqlspec/adapters/databricks/tenant.py",
        "sqlspec/data_dictionary/dialects/databricks/config.py",
    ],
)
def test_mypyc_inventory_classifies_databricks_compiled_modules(
    mypyc_inventory: dict[str, Any], module_path: str
) -> None:
    """Databricks compiled modules are classified as compile_now and compiled."""
    assert module_path in mypyc_inventory["compiled_modules"]
    assert module_path not in mypyc_inventory["interpreted_modules"]
    assert module_path in mypyc_inventory["hot_surfaces"]
    assert mypyc_inventory["hot_surfaces"][module_path]["status"] == "compiled"
    assert mypyc_inventory["hot_surfaces"][module_path]["classification"] == "compile_now"


@pytest.mark.parametrize(
    ("module_path", "expected_classification"),
    [
        ("sqlspec/adapters/databricks/__init__.py", None),
        ("sqlspec/adapters/databricks/_typing.py", None),
        ("sqlspec/adapters/databricks/config.py", "helper_split_first"),
        ("sqlspec/adapters/databricks/data_dictionary.py", "hard_block"),
        ("sqlspec/data_dictionary/dialects/databricks/dictionary.py", "hard_block"),
    ],
)
def test_mypyc_inventory_classifies_databricks_interpreted_modules(
    mypyc_inventory: dict[str, Any], module_path: str, expected_classification: str | None
) -> None:
    """Databricks package init, typing, and config shells remain interpreted."""
    assert module_path in mypyc_inventory["interpreted_modules"]
    assert module_path not in mypyc_inventory["compiled_modules"]
    if expected_classification is not None:
        assert module_path in mypyc_inventory["hot_surfaces"]
        assert mypyc_inventory["hot_surfaces"][module_path]["status"] == "interpreted"
        assert mypyc_inventory["hot_surfaces"][module_path]["classification"] == expected_classification


def test_mypyc_inventory_reports_databricks_in_adapter_driver_shells(mypyc_inventory: dict[str, Any]) -> None:
    """adapter_driver_shells includes Databricks and matches the discovered driver module count."""
    driver_shells = mypyc_inventory["adapter_driver_shells"]
    assert "sqlspec/adapters/databricks/driver.py" in driver_shells["modules"]
    assert driver_shells["count"] == len(driver_shells["modules"])
    assert driver_shells["status"] == "compiled"
    assert driver_shells["classification"] == "compile_now"


@pytest.mark.parametrize(
    ("entry_name", "module", "attribute"),
    [
        ("databricks_core", "sqlspec.adapters.databricks.core", "normalize_connection_params"),
        ("databricks_pool", "sqlspec.adapters.databricks.pool", "DatabricksConnectionPool"),
        ("databricks_driver", "sqlspec.adapters.databricks.driver", None),
        ("databricks_migrations", "sqlspec.adapters.databricks.migrations", "DatabricksSyncMigrationTracker"),
        ("databricks_tenant", "sqlspec.adapters.databricks.tenant", None),
    ],
)
def test_mypyc_smoke_imports_include_databricks_entries(entry_name: str, module: str, attribute: str | None) -> None:
    """SMOKE_IMPORTS registers compiled Databricks core, pool, driver, migrations, and tenant entries."""
    smoke_by_name = {entry.name: entry for entry in SMOKE_IMPORTS}
    assert entry_name in smoke_by_name
    entry = smoke_by_name[entry_name]
    assert entry.module == module
    assert entry.attribute == attribute
    assert entry.require_compiled is True
    assert entry.optional_dependency == "databricks.sql"


def test_mypyc_smoke_discovers_and_constructs_databricks_config() -> None:
    """Wheel smoke discovers DatabricksConfig lazily and constructs it with no arguments."""
    skipped: list[str] = []
    discovered = _discover_adapter_config_classes(skipped=skipped)
    qualified_name = "sqlspec.adapters.databricks.config.DatabricksConfig"
    assert (qualified_name, DatabricksConfig) in discovered
    assert not any("sqlspec.adapters.databricks.config" in item for item in skipped)
    assert _adapter_config_construction_failure(qualified_name, DatabricksConfig) is None
