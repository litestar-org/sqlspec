"""TypedDict configuration definitions for the pg8000 ADK extension."""

from typing import Literal, NotRequired

from sqlspec.config import ADKConfig

__all__ = ("Pg8000ADKConfig",)


class Pg8000ADKConfig(ADKConfig):
    """Pg8000-specific ADK extension settings.

    Use these keys inside ``extension_config["adk"]`` with the pg8000 ADK stores.
    """

    enable_event_generated_columns: NotRequired[bool]
    """Create PostgreSQL generated columns and indexes for common ADK event JSON paths."""

    enable_covering_indexes: NotRequired[bool]
    """Add PostgreSQL INCLUDE columns to ADK event replay indexes."""

    fillfactor: NotRequired[int]
    """Table fillfactor. Defaults to 80."""

    autovacuum_vacuum_scale_factor: NotRequired[float]
    """Optional event-table autovacuum vacuum scale factor."""

    autovacuum_analyze_scale_factor: NotRequired[float]
    """Optional event-table autovacuum analyze scale factor."""

    vector_index_type: NotRequired[Literal["hnsw", "ivfflat", "scann"]]
    """Vector index algorithm for memory embeddings ('hnsw', 'ivfflat', 'scann'). Default: 'hnsw'."""

    vector_dimensions: NotRequired[int]
    """Dimensionality of embedding vectors (e.g. 768 for gemini-embedding-001 with MRL). Default: 768."""

    enable_bm25: NotRequired[bool]
    """Enable native BM25 full-text indexing. Requires the pg_textsearch extension. Default: False."""

    scann_num_leaves: NotRequired[int]
    """Number of partition leaves (clusters) for ScaNN tree quantization. Default: 100."""

    scann_quantizer: NotRequired[str]
    """Quantization method for ScaNN index ('SQ8', 'FP32'). Default: 'SQ8'."""
