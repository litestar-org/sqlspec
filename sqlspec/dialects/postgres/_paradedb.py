"""ParadeDB dialect extending PGVector with pg_search operators.

Adds support for ParadeDB pg_search operators (pg_search 0.18.0+):
    - @@@ : Full-text search / complex query expressions (BM25)
    - &&& : Match conjunction (all tokenized terms must match)
    - ||| : Match disjunction (any tokenized term matches)
    - === : Exact term match (no tokenization of the right-hand side)
    - ### : Exact phrase match (token order and position enforced)
    - ##  : Proximity match, any order (``'a' ## n ## 'b'``)
    - ##> : Ordered proximity match (left term must appear first)

Scoring and snippets are plain functions in ParadeDB (``pdb.score()``,
``pdb.snippet()``), not operators, so they need no dialect support.

Also supports pgvector distance operators independently. Registered with
sqlglot through the ``sqlglot.dialects`` entry-point group in
``pyproject.toml`` and by the ``Dialect`` metaclass on import.
"""

from typing import Any, Final

from sqlglot import generator
from sqlglot.dialects.postgres import Postgres
from sqlglot.generators.postgres import PostgresGenerator

from sqlspec.dialects.postgres._generators import ParadeDBGenerator, postgres_extension_dispatch
from sqlspec.dialects.postgres._operators import (
    PARADEDB_OPERATOR_TOKENS,
    PGVECTOR_OPERATOR_TOKENS,
    register_postgres_extension_operators,
)

__all__ = ("ParadeDB",)

_DISPATCH_ATTR: Final = "_dispatch"

register_postgres_extension_operators()


class ParadeDBTokenizer(Postgres.Tokenizer):
    """Tokenizer with ParadeDB search operators and pgvector distance operators."""

    KEYWORDS = {**Postgres.Tokenizer.KEYWORDS, **PARADEDB_OPERATOR_TOKENS, **PGVECTOR_OPERATOR_TOKENS}


class ParadeDB(Postgres):
    """ParadeDB dialect with pg_search and pgvector extension support."""

    Tokenizer = ParadeDBTokenizer
    Generator = ParadeDBGenerator

    def generator(self, **opts: Any) -> generator.Generator:
        """Return a Postgres generator whose dispatch table carries the extension operator handlers."""
        instance = PostgresGenerator(dialect=self, **opts)
        setattr(instance, _DISPATCH_ATTR, postgres_extension_dispatch(getattr(instance, _DISPATCH_ATTR)))
        return instance
