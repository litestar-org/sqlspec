"""Command-line entry point for executing SQLSpec via ``python -m sqlspec``."""

import sys

from sqlspec.exceptions import MissingDependencyError

__all__ = ("run_cli",)


def run_cli() -> None:  # pragma: no cover
    """SQLSpec CLI."""
    try:
        from sqlspec.cli import add_migration_commands as build_cli_interface
    except MissingDependencyError as exc:
        sys.stderr.write(f"{exc}\n")
        sys.stderr.flush()
        raise SystemExit(1) from None
    build_cli_interface()()


if __name__ == "__main__":  # pragma: no cover
    run_cli()
