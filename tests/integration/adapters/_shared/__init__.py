"""Reusable integration-test templates for database-family suites."""

from importlib import import_module
from typing import Any

_SUITE_MODULES = (
    "crud_contract",
    "data_transfer_contract",
    "extensions_contract",
    "lifecycle_contract",
    "metadata_contract",
    "migrations_contract",
    "queries_contract",
    "transactions_contract",
)


def install_shared_tests(namespace: dict[str, Any], family: str) -> None:
    """Install shared test templates into a database-family module.

    Args:
        namespace: The family test module globals receiving the test callables.
        family: Database family that owns the receiving module.
    """
    for module_name in _SUITE_MODULES:
        module = import_module(f"tests.integration.adapters._shared.suite_{module_name}")
        test_families: dict[str, frozenset[str]] = getattr(module, "TEST_FAMILIES", {})
        for name, value in vars(module).items():
            if not name.startswith("test_") or not callable(value):
                continue
            if family not in test_families.get(name, {family}):
                continue
            if name in namespace:
                msg = f"Duplicate shared test template: {name}"
                raise RuntimeError(msg)
            namespace[name] = value


__all__ = ("install_shared_tests",)
