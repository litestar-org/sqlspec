"""Exercise SQLSpec and application shutdown hooks in registration order."""

import subprocess
import sys

import pytest


def test_duckdb_shutdown_preserves_application_connections() -> None:
    """An earlier application hook can query DuckDB after SQLSpec drains its own pool."""
    pytest.importorskip("duckdb")
    program = """
import atexit
import duckdb

application_connection = duckdb.connect()

@atexit.register
def verify():
    try:
        assert pool.size() == 0
        assert application_connection.sql("SELECT 42").fetchall() == [(42,)]
        print("application query succeeded")
    finally:
        application_connection.close()

from sqlspec import SQLSpec
from sqlspec.adapters.duckdb import DuckDBConfig

manager = SQLSpec()
config = manager.add_config(DuckDBConfig())
pool = config.provide_pool()
with manager.provide_connection(config) as conn:
    assert conn.execute("SELECT 1").fetchone() == (1,)
assert pool.size() == 1
"""
    result = subprocess.run([sys.executable, "-c", program], check=True, capture_output=True, text=True, timeout=30)
    assert "application query succeeded" in result.stdout, result.stderr
