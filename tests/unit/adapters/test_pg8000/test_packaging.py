"""Unit tests for pg8000 packaging metadata and test shard coverage."""

import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[4]


def test_pyproject_optional_dependency_registered() -> None:
    """Verify sqlspec[pg8000] extra declares pg8000>=1.31.8."""
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    extras = data["project"]["optional-dependencies"]
    assert extras["pg8000"] == ["pg8000>=1.31.8"]


def test_pyproject_pytest_marker_registered() -> None:
    """Verify pg8000 pytest marker is registered."""
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    markers = data["tool"]["pytest"]["ini_options"]["markers"]
    assert "pg8000: marks tests using pg8000" in markers


def test_pyproject_mypy_override_registered() -> None:
    """Verify pg8000 modules have ignore_missing_imports overrides."""
    data = tomllib.loads((ROOT / "pyproject.toml").read_text(encoding="utf-8"))
    overrides = data["tool"]["mypy"]["overrides"]
    ignored_modules: set[str] = set()
    for override in overrides:
        if override.get("ignore_missing_imports") is True:
            modules = override.get("module", [])
            if isinstance(modules, str):
                ignored_modules.add(modules)
            else:
                ignored_modules.update(modules)
    assert "pg8000" in ignored_modules
    assert "pg8000.*" in ignored_modules


def test_makefile_postgres_shard_covers_pg8000() -> None:
    """Verify SHARD_POSTGRES_COCKROACH runs tests/integration/adapters/postgres."""
    makefile_text = (ROOT / "Makefile").read_text(encoding="utf-8")
    shard_lines = [line for line in makefile_text.splitlines() if line.startswith("SHARD_POSTGRES_COCKROACH")]
    assert shard_lines
    assert "tests/integration/adapters/postgres" in shard_lines[0]
