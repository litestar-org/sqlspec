"""Exercise DuckDB shutdown in a fresh interpreter to isolate native class changes."""

import subprocess
import sys

import pytest


def test_duckdb_shutdown_preserves_replaced_methods() -> None:
    pytest.importorskip("duckdb._relation")
    program = """
import atexit
import duckdb
from sqlspec import SQLSpec
from sqlspec.adapters.duckdb import DuckDBConfig

methods = duckdb._relation.CONNECTION_METHODS
connection = duckdb.DuckDBPyConnection
replacement = object()
connection.sql = replacement

@atexit.register
def verify():
    assert connection.sql is replacement
    assert all(vars(connection).get(name) is not method for name, method in methods.items())
    print("detached")

manager = SQLSpec()
config = manager.add_config(DuckDBConfig())
with manager.provide_connection(config) as conn:
    assert conn.execute("SELECT 1").fetchone() == (1,)
"""
    result = subprocess.run([sys.executable, "-c", program], check=True, capture_output=True, text=True)
    assert "detached" in result.stdout, result.stderr
    assert "nanobind: leaked" not in result.stderr
