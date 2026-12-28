"""Registry for data dictionary dialect configurations."""

import importlib
from typing import TYPE_CHECKING, Final

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import DialectConfig

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "ADAPTER_DIALECT_ALIASES",
    "get_dialect_config",
    "list_registered_dialects",
    "normalize_adapter_dialect_name",
    "normalize_dialect_mode",
    "normalize_dialect_name",
    "register_dialect",
)


_DIALECT_CONFIGS_LOCK: Final = _Lock()
_DIALECT_LOAD_LOCK: Final = _Lock()
_DIALECT_CONFIGS: dict[str, "DialectConfig"] = {}
_DIALECTS_LOADED: bool = False

_BUILTIN_DIALECT_MODULES: Final[dict[str, str]] = {
    "bigquery": "sqlspec.data_dictionary.dialects.bigquery.config",
    "cockroachdb": "sqlspec.data_dictionary.dialects.cockroachdb.config",
    "databricks": "sqlspec.data_dictionary.dialects.databricks.config",
    "db2": "sqlspec.data_dictionary.dialects.db2.config",
    "duckdb": "sqlspec.data_dictionary.dialects.duckdb.config",
    "mariadb": "sqlspec.data_dictionary.dialects.mysql.config",
    "mssql": "sqlspec.data_dictionary.dialects.mssql.config",
    "mysql": "sqlspec.data_dictionary.dialects.mysql.config",
    "oracle": "sqlspec.data_dictionary.dialects.oracle.config",
    "postgres": "sqlspec.data_dictionary.dialects.postgres.config",
    "snowflake": "sqlspec.data_dictionary.dialects.snowflake.config",
    "spanner": "sqlspec.data_dictionary.dialects.spanner.config",
    "sqlanywhere": "sqlspec.data_dictionary.dialects.sqlanywhere.config",
    "sqlite": "sqlspec.data_dictionary.dialects.sqlite.config",
    "sybase": "sqlspec.data_dictionary.dialects.sybase.config",
    "teradata": "sqlspec.data_dictionary.dialects.teradata.config",
}

DIALECT_ALIASES: Final[dict[str, str]] = {
    "postgresql": "postgres",
    "pg": "postgres",
    "cockroach": "cockroachdb",
    "tsql": "mssql",
    "sqlserver": "mssql",
    "ase": "sybase",
    "sa": "sqlanywhere",
    "sf": "snowflake",
    "vantage": "teradata",
    "dbx": "databricks",
    "databricks_sql": "databricks",
}

ADAPTER_DIALECT_ALIASES: Final[dict[str, str]] = {
    "aiomysql": "mysql",
    "aiosqlite": "sqlite",
    "asyncmy": "mysql",
    "asyncpg": "postgres",
    "cloudspanner": "spanner",
    "mssql_python": "mssql",
    "mysqlconnector": "mysql",
    "oracledb": "oracle",
    "psqlpy": "postgres",
    "psycopg": "postgres",
    "pymssql": "mssql",
    "pymysql": "mysql",
}

DIALECT_MODE_ALIASES: Final[dict[tuple[str, str], str]] = {
    ("spanner", "google_sql"): "googlesql",
    ("spanner", "google-sql"): "googlesql",
    ("spanner", "google"): "googlesql",
    ("spanner", "spanner_googlesql"): "googlesql",
    ("spanner", "postgres"): "postgresql",
    ("spanner", "pg"): "postgresql",
    ("spanner", "spangres"): "postgresql",
    ("spanner", "spanner_postgresql"): "postgresql",
}


def normalize_dialect_name(dialect: str) -> str:
    """Normalize dialect names to canonical registry keys.

    Args:
        dialect: Input dialect name.

    Returns:
        Canonical dialect key.
    """
    normalized = dialect.lower()
    return DIALECT_ALIASES.get(normalized, normalized)


def normalize_adapter_dialect_name(dialect: str | None) -> str:
    """Normalize an adapter package name or dialect name to a canonical registry key.

    Args:
        dialect: Adapter or dialect name; ``None`` or blank yields ``""``.

    Returns:
        Canonical dialect key.
    """
    raw = (dialect or "").strip().lower()
    if not raw:
        return ""
    return normalize_dialect_name(ADAPTER_DIALECT_ALIASES.get(raw, raw))


def normalize_dialect_mode(dialect: str, mode: str | None) -> str | None:
    """Normalize optional dialect mode names.

    Args:
        dialect: Canonical dialect name.
        mode: Optional dialect mode name.

    Returns:
        Canonical mode key, or None when no mode was provided.
    """
    if mode is None:
        return None
    normalized_dialect = normalize_dialect_name(dialect)
    normalized_mode = mode.lower()
    return DIALECT_MODE_ALIASES.get((normalized_dialect, normalized_mode), normalized_mode)


def register_dialect(config: "DialectConfig") -> None:
    """Register a dialect configuration using copy-on-write snapshot publication.

    Args:
        config: Dialect configuration to register.
    """
    global _DIALECT_CONFIGS
    with _DIALECT_CONFIGS_LOCK:
        updated = dict(_DIALECT_CONFIGS)
        updated[config.name] = config
        _DIALECT_CONFIGS = updated


def get_dialect_config(dialect: str) -> "DialectConfig":
    """Get configuration for a dialect, loading only the requested built-in dialect on demand.

    Args:
        dialect: Dialect name.

    Returns:
        DialectConfig for the requested dialect.

    Raises:
        ValueError: When the dialect is unknown.
    """
    normalized = normalize_dialect_name(dialect)
    config = _DIALECT_CONFIGS.get(normalized)
    if config is not None:
        return config
    module_path = _BUILTIN_DIALECT_MODULES.get(normalized)
    if module_path is not None:
        with _DIALECT_LOAD_LOCK:
            config = _DIALECT_CONFIGS.get(normalized)
            if config is None:
                importlib.import_module(module_path)
                config = _DIALECT_CONFIGS.get(normalized)
        if config is not None:
            return config
    _load_default_dialects()
    configs = _DIALECT_CONFIGS
    config = configs.get(normalized)
    if config is None:
        msg = f"Unknown dialect: {dialect}. Available: {', '.join(sorted(configs.keys()))}"
        raise ValueError(msg)
    return config


def list_registered_dialects() -> "list[str]":
    """Return registered dialect names.

    Returns:
        List of registered dialect names.
    """
    _load_default_dialects()
    return sorted(_DIALECT_CONFIGS.keys())


def _load_default_dialects() -> None:
    """Load built-in dialect configurations once under a dedicated load lock."""
    global _DIALECTS_LOADED
    if _DIALECTS_LOADED:
        return
    with _DIALECT_LOAD_LOCK:
        if _DIALECTS_LOADED:
            return
        dialects_module = importlib.import_module("sqlspec.data_dictionary.dialects")
        register_defaults = getattr(dialects_module, "register_default_dialects", None)
        if callable(register_defaults):
            register_defaults()
        _DIALECTS_LOADED = True
