"""Postgres dialect generators for the PGVector, ParadeDB, and PGTextSearch extensions.

Extension happens through per-instance ``_dispatch`` overlays built by
``postgres_extension_dispatch``: sqlglot invokes dispatch handlers with explicit
``(generator, expression)`` arguments, so the callables stay statically compiled
without mutating ``PostgresGenerator.TRANSFORMS`` or subclassing ``sqlglot[c]``
generators.
"""

from collections.abc import Callable
from typing import Final

from sqlglot import exp
from sqlglot.generators.postgres import PostgresGenerator

from sqlspec.builder._vector_distance import (
    is_vector_distance_expression,
    render_vector_distance_bigquery,
    render_vector_distance_postgres,
    vector_distance_metric,
)
from sqlspec.dialects.postgres._operators import (
    _POSTGRES_EXTENSION_DIALECT_NAMES,
    is_postgres_extension_operator,
    postgres_extension_operator,
)

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = ("PGTextSearchGenerator", "PGVectorGenerator", "ParadeDBGenerator", "postgres_extension_dispatch")

_OVERLAY_CACHE_LOCK: Final = _Lock()
_overlay_cache: tuple[dict[type[exp.Expr], Callable[..., str]], dict[type[exp.Expr], Callable[..., str]]] | None = None


def postgres_extension_dispatch(
    base: dict[type[exp.Expr], Callable[..., str]],
) -> dict[type[exp.Expr], Callable[..., str]]:
    """Return a Postgres dispatch table overlaid with PostgreSQL extension operator rendering."""
    global _overlay_cache
    cache = _overlay_cache
    if cache is not None and cache[0] is base:
        return cache[1]
    with _OVERLAY_CACHE_LOCK:
        cache = _overlay_cache
        if cache is not None and cache[0] is base:
            return cache[1]
        overlay = {**base, exp.Operator: _build_operator_transform(base[exp.Operator])}
        _overlay_cache = (base, overlay)
        return overlay


def _build_operator_transform(base_transform: Callable[..., str]) -> Callable[[PostgresGenerator, exp.Operator], str]:
    """Build an ``exp.Operator`` dispatch handler delegating non-extension nodes to ``base_transform``."""

    def _operator_sql(generator: PostgresGenerator, expression: exp.Operator) -> str:
        dialect = generator.dialect
        dialect_class = getattr(dialect, "__class__", None)
        dialect_name = dialect_class.__name__ if dialect_class else None
        if dialect_name == "Spangres" and is_vector_distance_expression(expression):
            return render_vector_distance_bigquery(
                generator.sql(expression, "this"),
                generator.sql(expression, "expression"),
                vector_distance_metric(expression),
            )
        if dialect_name and dialect_name in _POSTGRES_EXTENSION_DIALECT_NAMES:
            if is_vector_distance_expression(expression):
                return render_vector_distance_postgres(
                    generator.sql(expression, "this"),
                    generator.sql(expression, "expression"),
                    vector_distance_metric(expression),
                )
            if is_postgres_extension_operator(expression):
                return (
                    f"{generator.sql(expression, 'this')} "
                    f"{postgres_extension_operator(expression)} "
                    f"{generator.sql(expression, 'expression')}"
                )
        return str(base_transform(generator, expression))

    return _operator_sql


PGTextSearchGenerator = PostgresGenerator  # pyright: ignore[reportAssignmentType]
PGVectorGenerator = PostgresGenerator  # pyright: ignore[reportAssignmentType]
ParadeDBGenerator = PostgresGenerator  # pyright: ignore[reportAssignmentType]
