"""Lazy dialect configuration exports and built-in dialect registration."""

from importlib import import_module
from typing import TYPE_CHECKING, Any, Final

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.bigquery.config import BIGQUERY_CONFIG
    from sqlspec.data_dictionary.dialects.cockroachdb.config import COCKROACHDB_CONFIG
    from sqlspec.data_dictionary.dialects.databricks.config import DATABRICKS_CONFIG
    from sqlspec.data_dictionary.dialects.db2.config import DB2_CONFIG
    from sqlspec.data_dictionary.dialects.duckdb.config import DUCKDB_CONFIG
    from sqlspec.data_dictionary.dialects.mssql.config import MSSQL_CONFIG
    from sqlspec.data_dictionary.dialects.mysql.config import MARIADB_CONFIG, MYSQL_CONFIG
    from sqlspec.data_dictionary.dialects.oracle.config import ORACLE_CONFIG
    from sqlspec.data_dictionary.dialects.postgres.config import POSTGRES_CONFIG
    from sqlspec.data_dictionary.dialects.snowflake.config import SNOWFLAKE_CONFIG
    from sqlspec.data_dictionary.dialects.spanner.config import SPANNER_CONFIG
    from sqlspec.data_dictionary.dialects.sqlanywhere.config import SQLANYWHERE_CONFIG
    from sqlspec.data_dictionary.dialects.sqlite.config import SQLITE_CONFIG
    from sqlspec.data_dictionary.dialects.sybase.config import SYBASE_CONFIG
    from sqlspec.data_dictionary.dialects.teradata.config import TERADATA_CONFIG

__all__ = (
    "BIGQUERY_CONFIG",
    "COCKROACHDB_CONFIG",
    "DATABRICKS_CONFIG",
    "DB2_CONFIG",
    "DUCKDB_CONFIG",
    "MARIADB_CONFIG",
    "MSSQL_CONFIG",
    "MYSQL_CONFIG",
    "ORACLE_CONFIG",
    "POSTGRES_CONFIG",
    "SNOWFLAKE_CONFIG",
    "SPANNER_CONFIG",
    "SQLANYWHERE_CONFIG",
    "SQLITE_CONFIG",
    "SYBASE_CONFIG",
    "TERADATA_CONFIG",
    "register_default_dialects",
)

_EXPORTS: Final[dict[str, tuple[str, str]]] = {
    "BIGQUERY_CONFIG": ("sqlspec.data_dictionary.dialects.bigquery.config", "BIGQUERY_CONFIG"),
    "COCKROACHDB_CONFIG": ("sqlspec.data_dictionary.dialects.cockroachdb.config", "COCKROACHDB_CONFIG"),
    "DATABRICKS_CONFIG": ("sqlspec.data_dictionary.dialects.databricks.config", "DATABRICKS_CONFIG"),
    "DB2_CONFIG": ("sqlspec.data_dictionary.dialects.db2.config", "DB2_CONFIG"),
    "DUCKDB_CONFIG": ("sqlspec.data_dictionary.dialects.duckdb.config", "DUCKDB_CONFIG"),
    "MARIADB_CONFIG": ("sqlspec.data_dictionary.dialects.mysql.config", "MARIADB_CONFIG"),
    "MSSQL_CONFIG": ("sqlspec.data_dictionary.dialects.mssql.config", "MSSQL_CONFIG"),
    "MYSQL_CONFIG": ("sqlspec.data_dictionary.dialects.mysql.config", "MYSQL_CONFIG"),
    "ORACLE_CONFIG": ("sqlspec.data_dictionary.dialects.oracle.config", "ORACLE_CONFIG"),
    "POSTGRES_CONFIG": ("sqlspec.data_dictionary.dialects.postgres.config", "POSTGRES_CONFIG"),
    "SNOWFLAKE_CONFIG": ("sqlspec.data_dictionary.dialects.snowflake.config", "SNOWFLAKE_CONFIG"),
    "SPANNER_CONFIG": ("sqlspec.data_dictionary.dialects.spanner.config", "SPANNER_CONFIG"),
    "SQLANYWHERE_CONFIG": ("sqlspec.data_dictionary.dialects.sqlanywhere.config", "SQLANYWHERE_CONFIG"),
    "SQLITE_CONFIG": ("sqlspec.data_dictionary.dialects.sqlite.config", "SQLITE_CONFIG"),
    "SYBASE_CONFIG": ("sqlspec.data_dictionary.dialects.sybase.config", "SYBASE_CONFIG"),
    "TERADATA_CONFIG": ("sqlspec.data_dictionary.dialects.teradata.config", "TERADATA_CONFIG"),
}

_DIALECT_CONFIG_MODULES: Final[tuple[str, ...]] = tuple(
    dict.fromkeys(module_path for module_path, _ in _EXPORTS.values())
)


def register_default_dialects() -> None:
    """Import every built-in dialect configuration module to register its dialect config."""
    for module_path in _DIALECT_CONFIG_MODULES:
        import_module(module_path)


def __getattr__(name: str) -> Any:
    target = _EXPORTS.get(name)
    if target is None:
        msg = f"module {__name__!r} has no attribute {name!r}"
        raise AttributeError(msg)
    module_path, attr_name = target
    value = getattr(import_module(module_path), attr_name)
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    return sorted(set(globals()) | set(_EXPORTS))
