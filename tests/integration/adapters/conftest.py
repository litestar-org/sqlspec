"""Database-family integration collection rules."""

from typing import TYPE_CHECKING

import pytest

from tests.integration.adapters._shared import (
    _FAMILY_ADAPTERS,
    _SHARED_TEST_FAMILIES,
    _case_family,
    _is_embedded_adbc_case,
)

if TYPE_CHECKING:
    from _pytest.nodes import Node

_WORKER_ISOLATED_FAMILIES: frozenset[str] = frozenset({"adbc", "duckdb", "sqlite"})
_FAMILY_XDIST_GROUPS: dict[str, str] = {
    "bigquery": "bigquery",
    "cockroach": "cockroach",
    "databricks": "databricks",
    "db2": "db2",
    "gizmosql": "gizmosql",
    "mssql": "mssql",
    "mysql": "mysql",
    "oracle": "oracle",
    "postgres": "postgres",
    "pydrda": "db2",
    "snowflake": "snowflake",
    "spanner": "spanner",
    "sqlanywhere": "sqlanywhere",
    "sybase": "sybase",
    "teradata": "teradata",
}
_PRESERVED_CONTAINER_XDIST_GROUPS: frozenset[str] = frozenset({
    "alloydb",
    "gizmosql_sqlite",
    "mariadb",
    "oracle_18c",
    "oracle_adb",
    "paradedb",
    "pgvector",
    "snowflake",
})


@pytest.hookimpl(tryfirst=True)
def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Keep shared cases in their family and normalize xdist grouping for worker-isolated vs shared backends."""
    retained: list[pytest.Item] = []
    deselected: list[pytest.Item] = []
    normalized_items: list[tuple[pytest.Item, str | None]] = []
    for item in items:
        item_family = next((part for part in item.path.parts if part in _SHARED_TEST_FAMILIES), None)
        target_group = _resolve_target_xdist_group(item, item_family) if item_family is not None else None
        if item.path.name != "test_shared.py" or item.path.parent.name not in _SHARED_TEST_FAMILIES:
            retained.append(item)
            if item_family is not None:
                normalized_items.append((item, target_group))
            continue
        family = item.path.parent.name
        is_shared_template = getattr(getattr(item, "obj", None), "__module__", "").startswith(
            "tests.integration.adapters._shared."
        )
        if not is_shared_template:
            retained.append(item)
            if item_family is not None:
                normalized_items.append((item, target_group))
            continue
        callspec = getattr(item, "callspec", None)
        values = () if callspec is None else callspec.params.values()
        case_families = {case_family for value in values if (case_family := _case_family(value)) is not None}
        keep = (
            any(_is_embedded_adbc_case(value) for value in values)
            if family == "adbc"
            else (family in case_families or (not case_families and family == "sqlite"))
        )
        if keep:
            retained.append(item)
            if item_family is not None:
                normalized_items.append((item, target_group))
        else:
            deselected.append(item)

    cleaned_nodes: set[Node] = set()
    for item, target_group in normalized_items:
        for node in item.listchain():
            if node not in cleaned_nodes:
                node.own_markers[:] = [mark for mark in node.own_markers if mark.name != "xdist_group"]
                cleaned_nodes.add(node)
        if target_group is not None:
            item.add_marker(pytest.mark.xdist_group(target_group))

    if deselected:
        config.hook.pytest_deselected(items=deselected)
    items[:] = retained


def _resolve_target_xdist_group(item: pytest.Item, item_family: str) -> str | None:
    for mark in item.iter_markers(name="xdist_group"):
        group_name = _xdist_group_name(mark)
        if group_name in _PRESERVED_CONTAINER_XDIST_GROUPS:
            return group_name
    if item_family in _WORKER_ISOLATED_FAMILIES:
        return None
    return _FAMILY_XDIST_GROUPS.get(item_family)


def _xdist_group_name(mark: pytest.Mark) -> str | None:
    if mark.args:
        return str(mark.args[0])
    if (name := mark.kwargs.get("name")) is not None:
        return str(name)
    return None


__all__ = (
    "_FAMILY_ADAPTERS",
    "_FAMILY_XDIST_GROUPS",
    "_PRESERVED_CONTAINER_XDIST_GROUPS",
    "_SHARED_TEST_FAMILIES",
    "_WORKER_ISOLATED_FAMILIES",
    "_case_family",
    "pytest_collection_modifyitems",
)
