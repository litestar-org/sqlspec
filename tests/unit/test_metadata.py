"""Tests for static package metadata constants and import isolation."""

import subprocess
import sys
import tomllib
from pathlib import Path

import pytest

import sqlspec
from sqlspec import __metadata__ as sqlspec_metadata

PYPROJECT_PATH = Path(__file__).resolve().parents[2] / "pyproject.toml"


@pytest.mark.repo_meta
@pytest.mark.parametrize(("metadata_attr", "pyproject_key"), [("__version__", "version"), ("__project__", "name")])
def test_metadata_matches_pyproject(metadata_attr: str, pyproject_key: str) -> None:
    """Static metadata constants match authoritative pyproject.toml values."""
    pyproject = tomllib.loads(PYPROJECT_PATH.read_text(encoding="utf-8"))
    expected = pyproject["project"][pyproject_key]
    assert getattr(sqlspec_metadata, metadata_attr) == expected


def test_metadata_export_surface() -> None:
    """Metadata module exports expected names and matches root sqlspec.__version__."""
    assert sqlspec_metadata.__all__ == ("__project__", "__version__")
    assert sqlspec.__version__ == sqlspec_metadata.__version__


@pytest.mark.parametrize("forbidden_module", ["importlib.metadata", "email", "zipfile"])
def test_metadata_import_isolation(forbidden_module: str) -> None:
    """Importing sqlspec.__metadata__ in a fresh interpreter avoids packaging stdlib modules."""
    script = (
        "import sys; "
        "import sqlspec.__metadata__; "
        f"assert {forbidden_module!r} not in sys.modules, f'unexpectedly imported {forbidden_module}'"
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


def test_metadata_reload_preserves_version() -> None:
    """Reloading sqlspec keeps the static __version__ identical."""
    script = (
        "import importlib; "
        "import sqlspec; "
        "initial = sqlspec.__version__; "
        "importlib.reload(sqlspec); "
        "assert sqlspec.__version__ == initial"
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr
