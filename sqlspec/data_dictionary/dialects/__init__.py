"""Dialect configuration registrations."""

from sqlspec.data_dictionary.dialects.bigquery import BIGQUERY_CONFIG
from sqlspec.data_dictionary.dialects.cockroachdb import COCKROACHDB_CONFIG
from sqlspec.data_dictionary.dialects.databricks import DATABRICKS_CONFIG
from sqlspec.data_dictionary.dialects.db2 import DB2_CONFIG
from sqlspec.data_dictionary.dialects.duckdb import DUCKDB_CONFIG
from sqlspec.data_dictionary.dialects.mssql import MSSQL_CONFIG
from sqlspec.data_dictionary.dialects.mysql import MARIADB_CONFIG, MYSQL_CONFIG
from sqlspec.data_dictionary.dialects.oracle import ORACLE_CONFIG
from sqlspec.data_dictionary.dialects.postgres import POSTGRES_CONFIG
from sqlspec.data_dictionary.dialects.snowflake import SNOWFLAKE_CONFIG
from sqlspec.data_dictionary.dialects.spanner import SPANNER_CONFIG
from sqlspec.data_dictionary.dialects.sqlanywhere import SQLANYWHERE_CONFIG
from sqlspec.data_dictionary.dialects.sqlite import SQLITE_CONFIG
from sqlspec.data_dictionary.dialects.sybase import SYBASE_CONFIG
from sqlspec.data_dictionary.dialects.teradata import TERADATA_CONFIG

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
)
