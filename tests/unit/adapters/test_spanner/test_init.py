"""Tests for the Spanner adapter package boundary."""

import importlib
import subprocess
import sys

from sqlglot.dialects.dialect import Dialect


def test_importing_spanner_adapter_does_not_auto_import_dialects() -> None:
    """Importing the adapter package in a clean interpreter should not register dialects as a side effect."""
    script = (
        "import importlib, sys; "
        "importlib.import_module('sqlspec.adapters.spanner'); "
        "assert 'sqlspec.dialects' not in sys.modules"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_importing_dialect_subpackages_registers_dialects() -> None:
    """Importing the dialect subpackages registers them via sqlglot's metaclass."""
    postgres_dialects = importlib.import_module("sqlspec.dialects.postgres")
    spanner_dialects = importlib.import_module("sqlspec.dialects.spanner")

    assert Dialect.classes["pgvector"] is postgres_dialects.PGVector
    assert Dialect.classes["paradedb"] is postgres_dialects.ParadeDB
    assert Dialect.classes["spanner"] is spanner_dialects.Spanner
    assert Dialect.classes["spangres"] is spanner_dialects.Spangres


def test_dialect_names_resolve_through_entry_points() -> None:
    """sqlglot resolves sqlspec dialect names lazily via the entry-point group in a clean process."""
    script = (
        "from sqlglot.dialects.dialect import Dialect; "
        "assert 'spanner' not in Dialect.classes; "
        "assert 'pgvector' not in Dialect.classes; "
        "assert Dialect.get('spanner') is not None; "
        "assert Dialect.get('pgvector') is not None; "
        "assert 'spanner' in Dialect.classes; "
        "assert 'pgvector' in Dialect.classes"
    )
    completed = subprocess.run([sys.executable, "-c", script], check=False, capture_output=True, text=True)
    assert completed.returncode == 0, completed.stderr


def test_entry_point_resolution_preserves_in_process_dialect_identities() -> None:
    """Running entry-point resolution tests leaves in-process Dialect.classes identities intact."""
    postgres_dialects = importlib.import_module("sqlspec.dialects.postgres")
    spanner_dialects = importlib.import_module("sqlspec.dialects.spanner")
    before = {key: Dialect.classes[key] for key in ("pgvector", "paradedb", "spanner", "spangres")}

    test_dialect_names_resolve_through_entry_points()

    for key, expected_cls in before.items():
        assert Dialect.classes[key] is expected_cls
    assert Dialect.classes["spanner"] is spanner_dialects.Spanner
    assert Dialect.classes["spangres"] is spanner_dialects.Spangres
    assert Dialect.classes["pgvector"] is postgres_dialects.PGVector
    assert Dialect.classes["paradedb"] is postgres_dialects.ParadeDB
