"""Packaging metadata and Makefile shard verification for the pyDRDA adapter."""

import tomllib
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[4]
PYPROJECT_PATH = REPO_ROOT / "pyproject.toml"
MAKEFILE_PATH = REPO_ROOT / "Makefile"


def _load_pyproject() -> dict[str, object]:
    with PYPROJECT_PATH.open("rb") as handle:
        return tomllib.load(handle)


def test_pydrda_optional_dependency_registered() -> None:
    """Verify the pydrda extra declares pydrda>=0.6.4."""
    data = _load_pyproject()
    project = data["project"]
    assert isinstance(project, dict)
    optional_deps = project["optional-dependencies"]
    assert isinstance(optional_deps, dict)
    assert optional_deps["pydrda"] == ["pydrda>=0.6.4"]


def test_pydrda_pytest_marker_registered() -> None:
    """Verify the pydrda pytest marker is declared in pyproject.toml."""
    data = _load_pyproject()
    tool = data["tool"]
    assert isinstance(tool, dict)
    pytest_cfg = tool["pytest"]
    assert isinstance(pytest_cfg, dict)
    ini_options = pytest_cfg["ini_options"]
    assert isinstance(ini_options, dict)
    markers = ini_options["markers"]
    assert isinstance(markers, list)
    assert "pydrda: marks tests using pydrda" in markers


@pytest.mark.parametrize("module_pattern", ["drda", "drda.*"])
def test_pydrda_mypy_override_registered(module_pattern: str) -> None:
    """Verify drda and drda.* are listed under mypy ignore_missing_imports overrides."""
    data = _load_pyproject()
    tool = data["tool"]
    assert isinstance(tool, dict)
    mypy_cfg = tool["mypy"]
    assert isinstance(mypy_cfg, dict)
    overrides = mypy_cfg["overrides"]
    assert isinstance(overrides, list)
    matching = [
        override
        for override in overrides
        if isinstance(override, dict)
        and override.get("ignore_missing_imports") is True
        and isinstance(override.get("module"), list)
        and module_pattern in override["module"]
    ]
    assert matching


def test_pydrda_integration_shard_registered() -> None:
    """Verify SHARD_MSSQL_DB2 in Makefile includes tests/integration/adapters/pydrda."""
    content = MAKEFILE_PATH.read_text(encoding="utf-8")
    shard_lines = [line for line in content.splitlines() if line.startswith("SHARD_MSSQL_DB2 :=")]
    assert len(shard_lines) == 1
    assert "tests/integration/adapters/pydrda" in shard_lines[0]
