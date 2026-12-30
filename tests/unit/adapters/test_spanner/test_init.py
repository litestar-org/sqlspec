"""Tests for the Spanner adapter package boundary."""

import importlib
import subprocess
import sys

import pytest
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


@pytest.mark.parametrize(
    ("export_name", "expected_module", "expected_attr"),
    [
        ("SpannerMutationGroups", "google.cloud.spanner_v1.batch", "MutationGroups"),
        ("SpannerAsyncMutationGroups", "google.cloud.spanner_v1._async.batch", "MutationGroups"),
        ("SpannerTransactionPingingPool", "google.cloud.spanner_v1.pool", "TransactionPingingPool"),
        ("SpannerAsyncTransactionPingingPool", "google.cloud.spanner_v1._async.pool", "TransactionPingingPool"),
        ("SpannerAsyncSession", "google.cloud.spanner_v1._async.session", "Session"),
        ("SpannerAsyncStreamedResultSet", "google.cloud.spanner_v1._async.streamed", "StreamedResultSet"),
    ],
)
def test_deprecated_spanner_typing_exports_warn(export_name: str, expected_module: str, expected_attr: str) -> None:
    """Deprecated Spanner typing re-exports emit DeprecationWarning and return the SDK symbol."""
    typing_module = importlib.import_module("sqlspec.adapters.spanner._typing")
    expected = getattr(importlib.import_module(expected_module), expected_attr)

    with pytest.warns(DeprecationWarning, match=export_name):
        resolved = getattr(typing_module, export_name)

    assert resolved is expected
