"""Permanent two-tier AST architectural import boundary enforcement for SQLSpec.

Tier 1 inspects the full runtime AST (skipping ``if TYPE_CHECKING:`` blocks while
retaining ``else:`` branches) to enforce strict cross-adapter isolation,
cross-extension isolation, and the optional-dependency static import ban.

Tier 2 inspects the module-top-level eager AST (skipping ``def``, ``async def``,
and ``if TYPE_CHECKING:`` blocks) to enforce upward package-layer ordering with
exact-match allowlists for documented historical eager edges scheduled for
deferral in downstream cleanup tasks.
"""

import ast
from collections.abc import Iterator
from pathlib import Path

import pytest

import sqlspec

pytestmark = pytest.mark.repo_meta

_SOURCE_ROOT: Path = Path(sqlspec.__file__).resolve().parent

_PACKAGE_LAYERS: dict[str, int] = {
    "__metadata__": 0,
    "exceptions": 0,
    "protocols": 0,
    "_typing": 1,
    "typing": 1,
    "utils": 1,
    "observability": 2,
    "core": 2,
    "builder": 3,
    "dialects": 3,
    "data_dictionary": 4,
    "driver": 4,
    "storage": 5,
    "loader": 5,
    "service": 5,
    "config": 6,
    "migrations": 7,
    "base": 8,
    "extensions": 9,
    "adapters": 9,
    "cli": 10,
    "__main__": 11,
    "__init__": 11,
}

_ALLOWED_CROSS_ADAPTER_RUNTIME_IMPORTS: frozenset[tuple[str, str]] = frozenset({
    ("adapters/cockroach_asyncpg/driver.py", "sqlspec.adapters.asyncpg.driver"),
    ("adapters/cockroach_psycopg/driver.py", "sqlspec.adapters.psycopg.driver"),
})

_ALLOWED_CROSS_EXTENSION_RUNTIME_IMPORTS: frozenset[tuple[str, str]] = frozenset({
    ("extensions/fastapi/__init__.py", "sqlspec.extensions.starlette._utils"),
    ("extensions/fastapi/__init__.py", "sqlspec.extensions.starlette.middleware"),
    ("extensions/fastapi/extension.py", "sqlspec.extensions.starlette.extension"),
    ("extensions/litestar/channels.py", "sqlspec.extensions.events"),
    ("extensions/litestar/channels.py", "sqlspec.extensions.events._buffer"),
})

_GUARDED_OPTIONAL_RUNTIME_MODULES: frozenset[str] = frozenset({
    "anyio",
    "pgvector",
    "rloop",
    "uuid_utils",
    "uvloop",
    "winloop",
    "zuvloop",
})

_ALLOWED_EAGER_UPWARD_LAYER_IMPORTS: frozenset[tuple[str, str]] = frozenset({
    ("base.py", "sqlspec.extensions.events._channel"),
    ("builder/_base.py", "sqlspec.data_dictionary._registry"),
    ("builder/_base.py", "sqlspec.data_dictionary._types"),
    ("builder/_ddl.py", "sqlspec.data_dictionary._types"),
    ("config.py", "sqlspec.extensions.events"),
    ("config.py", "sqlspec.migrations.tracker"),
    ("config.py", "sqlspec.migrations.utils"),
    ("core/result/_base.py", "sqlspec.storage.pipeline"),
    ("driver/_async.py", "sqlspec.storage._ingest"),
    ("driver/_async.py", "sqlspec.storage.pipeline"),
    ("driver/_common.py", "sqlspec.storage._ingest"),
    ("driver/_common.py", "sqlspec.storage.pipeline"),
    ("driver/_sync.py", "sqlspec.storage._ingest"),
    ("driver/_sync.py", "sqlspec.storage.pipeline"),
    ("extensions/litestar/cli.py", "sqlspec.cli"),
    ("utils/fixtures.py", "sqlspec.core.parameters._types"),
    ("utils/fixtures.py", "sqlspec.core.type_converter"),
})


def _is_type_checking_guard(node: ast.If) -> bool:
    """Return True when an ``if`` statement guards a ``TYPE_CHECKING`` block."""
    test = node.test
    if isinstance(test, ast.Name) and test.id == "TYPE_CHECKING":
        return True
    return isinstance(test, ast.Attribute) and test.attr == "TYPE_CHECKING"


def _iter_import_nodes(tree: ast.Module, *, skip_function_defs: bool) -> Iterator[ast.Import | ast.ImportFrom]:
    """Yield AST import nodes from ``tree`` under either runtime or eager traversal rules."""

    def _walk_statements(statements: list[ast.stmt]) -> Iterator[ast.Import | ast.ImportFrom]:
        for stmt in statements:
            if skip_function_defs and isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                continue
            if isinstance(stmt, ast.If):
                if _is_type_checking_guard(stmt):
                    yield from _walk_statements(stmt.orelse)
                    continue
                yield from _walk_statements(stmt.body)
                yield from _walk_statements(stmt.orelse)
                continue
            if isinstance(stmt, (ast.Import, ast.ImportFrom)):
                yield stmt
                continue
            for attr in ("body", "orelse", "finalbody"):
                child_block = getattr(stmt, attr, None)
                if isinstance(child_block, list):
                    yield from _walk_statements(child_block)
            if isinstance(stmt, (ast.Try, ast.TryStar)):
                for handler in stmt.handlers:
                    yield from _walk_statements(handler.body)
            elif isinstance(stmt, ast.Match):
                for case in stmt.cases:
                    yield from _walk_statements(case.body)

    yield from _walk_statements(tree.body)


def _iter_runtime_imports(tree: ast.Module) -> Iterator[ast.Import | ast.ImportFrom]:
    """Yield all runtime import statements while skipping ``if TYPE_CHECKING:`` blocks."""
    return _iter_import_nodes(tree, skip_function_defs=False)


def _iter_eager_imports(tree: ast.Module) -> Iterator[ast.Import | ast.ImportFrom]:
    """Yield module-top-level eager imports while skipping function definitions and ``TYPE_CHECKING``."""
    return _iter_import_nodes(tree, skip_function_defs=True)


def _known_submodules() -> tuple[frozenset[str], frozenset[str], frozenset[str]]:
    """Return known top-level sqlspec layers, adapter package names, and public extension names."""
    top_layers = frozenset(_PACKAGE_LAYERS)
    adapters = frozenset(
        path.name for path in (_SOURCE_ROOT / "adapters").iterdir() if path.is_dir() and not path.name.startswith("__")
    )
    extensions = frozenset(
        path.name for path in (_SOURCE_ROOT / "extensions").iterdir() if path.is_dir() and not path.name.startswith("_")
    )
    return top_layers, adapters, extensions


def _resolved_import_targets(
    node: ast.Import | ast.ImportFrom,
    *,
    top_layers: frozenset[str],
    adapters: frozenset[str],
    extensions: frozenset[str],
) -> tuple[str, ...]:
    """Return canonical imported dotted module names represented by an AST import node."""
    if isinstance(node, ast.Import):
        return tuple(alias.name for alias in node.names)
    if node.module is None:
        return ()
    if node.module == "sqlspec":
        return tuple(f"sqlspec.{alias.name}" for alias in node.names if alias.name in top_layers)
    if node.module == "sqlspec.adapters":
        return tuple(f"sqlspec.adapters.{alias.name}" for alias in node.names if alias.name in adapters)
    if node.module == "sqlspec.extensions":
        return tuple(f"sqlspec.extensions.{alias.name}" for alias in node.names if alias.name in extensions)
    return (node.module,)


def _iter_source_asts() -> Iterator[tuple[str, ast.Module]]:
    """Parse and yield ``(relative_posix_path, ast_tree)`` for every Python file under ``sqlspec/``."""
    for path in sorted(_SOURCE_ROOT.rglob("*.py")):
        rel = path.relative_to(_SOURCE_ROOT).as_posix()
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        yield rel, tree


def test_all_top_level_sqlspec_packages_have_layer_ranks() -> None:
    """Every top-level module or subpackage in ``sqlspec/`` must declare a layer rank."""
    discovered = {
        path.name.removesuffix(".py")
        for path in _SOURCE_ROOT.iterdir()
        if (path.is_dir() and path.name != "__pycache__") or path.suffix == ".py"
    }
    unclassified = sorted(discovered - set(_PACKAGE_LAYERS))
    assert not unclassified, f"Register new top-level sqlspec package(s) in _PACKAGE_LAYERS: {unclassified}"


def test_cross_adapter_runtime_import_isolation() -> None:
    """Sibling adapters may not import one another at runtime outside the exact-match allowlist."""
    top_layers, adapters, extensions = _known_submodules()
    observed: set[tuple[str, str]] = set()
    for rel, tree in _iter_source_asts():
        if not rel.startswith("adapters/"):
            continue
        rel_parts = rel.split("/")
        if len(rel_parts) < 3:
            continue
        own_adapter = rel_parts[1]
        for node in _iter_runtime_imports(tree):
            for target in _resolved_import_targets(
                node, top_layers=top_layers, adapters=adapters, extensions=extensions
            ):
                if not target.startswith("sqlspec.adapters."):
                    continue
                target_parts = target.split(".")
                if len(target_parts) >= 3 and target_parts[2] != own_adapter:
                    observed.add((rel, target))

    unexpected = sorted(observed - _ALLOWED_CROSS_ADAPTER_RUNTIME_IMPORTS)
    stale = sorted(_ALLOWED_CROSS_ADAPTER_RUNTIME_IMPORTS - observed)
    assert not unexpected, f"Unexpected cross-adapter runtime import(s): {unexpected}"
    assert not stale, f"Stale cross-adapter allowlist entry(ies) can be removed: {stale}"


def test_cross_extension_runtime_import_isolation() -> None:
    """Sibling public extensions may not import one another at runtime outside the exact-match allowlist."""
    top_layers, adapters, extensions = _known_submodules()
    observed: set[tuple[str, str]] = set()
    for rel, tree in _iter_source_asts():
        if not rel.startswith("extensions/"):
            continue
        rel_parts = rel.split("/")
        if len(rel_parts) < 3 or rel_parts[1].startswith("_"):
            continue
        own_extension = rel_parts[1]
        for node in _iter_runtime_imports(tree):
            for target in _resolved_import_targets(
                node, top_layers=top_layers, adapters=adapters, extensions=extensions
            ):
                if not target.startswith("sqlspec.extensions."):
                    continue
                target_parts = target.split(".")
                if len(target_parts) >= 3 and not target_parts[2].startswith("_") and target_parts[2] != own_extension:
                    observed.add((rel, target))

    unexpected = sorted(observed - _ALLOWED_CROSS_EXTENSION_RUNTIME_IMPORTS)
    stale = sorted(_ALLOWED_CROSS_EXTENSION_RUNTIME_IMPORTS - observed)
    assert not unexpected, f"Unexpected cross-extension runtime import(s): {unexpected}"
    assert not stale, f"Stale cross-extension allowlist entry(ies) can be removed: {stale}"


def test_no_static_guarded_optional_runtime_imports() -> None:
    """Guarded optional dependencies must be loaded via module_loader rather than static runtime imports."""
    top_layers, adapters, extensions = _known_submodules()
    violations: list[str] = []
    for rel, tree in _iter_source_asts():
        for node in _iter_runtime_imports(tree):
            for target in _resolved_import_targets(
                node, top_layers=top_layers, adapters=adapters, extensions=extensions
            ):
                root_pkg = target.split(".", 1)[0]
                if root_pkg in _GUARDED_OPTIONAL_RUNTIME_MODULES:
                    violations.append(f"sqlspec/{rel}:{node.lineno} -> {target}")

    assert not violations, "Static runtime import(s) of guarded optional module(s):\n" + "\n".join(violations)


def test_package_layer_eager_import_ordering() -> None:
    """Module-top-level eager imports must follow bottom-to-top package layering outside the exact-match allowlist."""
    top_layers, adapters, extensions = _known_submodules()
    observed: set[tuple[str, str]] = set()
    for rel, tree in _iter_source_asts():
        src_layer = rel.split("/", 1)[0].removesuffix(".py")
        src_rank = _PACKAGE_LAYERS[src_layer]
        for node in _iter_eager_imports(tree):
            for target in _resolved_import_targets(
                node, top_layers=top_layers, adapters=adapters, extensions=extensions
            ):
                if not target.startswith("sqlspec."):
                    continue
                dst_layer = target.split(".")[1]
                dst_rank = _PACKAGE_LAYERS.get(dst_layer)
                if dst_rank is not None and src_rank < dst_rank:
                    observed.add((rel, target))

    unexpected = sorted(observed - _ALLOWED_EAGER_UPWARD_LAYER_IMPORTS)
    stale = sorted(_ALLOWED_EAGER_UPWARD_LAYER_IMPORTS - observed)
    assert not unexpected, f"Unexpected eager upward-layer import(s): {unexpected}"
    assert not stale, f"Stale eager upward-layer allowlist entry(ies) can be removed: {stale}"
