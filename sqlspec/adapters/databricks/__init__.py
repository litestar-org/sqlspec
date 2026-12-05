"""Databricks SQL Warehouse adapter for SQLSpec."""

from sqlspec.adapters.databricks._typing import (
    DatabricksConnection,
    DatabricksCursor,
    DatabricksRawCursor,
    DatabricksSessionContext,
)
from sqlspec.adapters.databricks.config import (
    DatabricksConfig,
    DatabricksConnectionParams,
    DatabricksDriverFeatures,
    DatabricksPoolConnectionContext,
    DatabricksPoolParams,
)
from sqlspec.adapters.databricks.core import default_statement_config, driver_profile, normalize_connection_params
from sqlspec.adapters.databricks.data_dictionary import DatabricksSyncDataDictionary
from sqlspec.adapters.databricks.driver import DatabricksDriver, DatabricksExceptionHandler
from sqlspec.adapters.databricks.migrations import DatabricksSyncMigrationTracker
from sqlspec.adapters.databricks.pool import DatabricksConnectionPool
from sqlspec.adapters.databricks.tenant import DatabricksCatalogSchemaStrategy
from sqlspec.adapters.databricks.type_converter import DatabricksOutputConverter

__all__ = (
    "DatabricksCatalogSchemaStrategy",
    "DatabricksConfig",
    "DatabricksConnection",
    "DatabricksConnectionParams",
    "DatabricksConnectionPool",
    "DatabricksCursor",
    "DatabricksDriver",
    "DatabricksDriverFeatures",
    "DatabricksExceptionHandler",
    "DatabricksOutputConverter",
    "DatabricksPoolConnectionContext",
    "DatabricksPoolParams",
    "DatabricksRawCursor",
    "DatabricksSessionContext",
    "DatabricksSyncDataDictionary",
    "DatabricksSyncMigrationTracker",
    "default_statement_config",
    "driver_profile",
    "normalize_connection_params",
)
