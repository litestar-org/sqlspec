"""Unit tests for Sybase and SQL Anywhere packaging, MyPyC inventory, and import boundaries."""

import subprocess
import sys


def test_importing_sybase_and_sqlanywhere_adapters_does_not_import_rich() -> None:
    """Importing sqlspec.adapters.sybase and sqlspec.adapters.sqlanywhere does not load rich."""
    script = (
        "import sys\n"
        "import sqlspec.adapters.sybase\n"
        "import sqlspec.adapters.sqlanywhere\n"
        "leaked = [name for name in ('rich',) if name in sys.modules]\n"
        "assert not leaked, f'Eagerly imported: {leaked}'\n"
    )
    subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=True)
