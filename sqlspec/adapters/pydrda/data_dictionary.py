"""IBM Db2 database data dictionary implementation for pyDRDA."""

from typing import ClassVar

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary.dialects.db2 import dictionary as db2_dictionary
from sqlspec.data_dictionary.dialects.db2.config import DB2_CONFIG, Db2VersionInfo
from sqlspec.data_dictionary.dialects.db2.dictionary import (
    build_column_metadata,
    build_foreign_key_metadata,
    build_index_metadata,
    parse_db2_version,
)

__all__ = (
    "DB2_CONFIG",
    "Db2VersionInfo",
    "PydrdaAsyncDataDictionary",
    "PydrdaSyncDataDictionary",
    "build_column_metadata",
    "build_foreign_key_metadata",
    "build_index_metadata",
    "parse_db2_version",
)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class PydrdaSyncDataDictionary(db2_dictionary.Db2SyncDataDictionary):
    """IBM Db2 sync data dictionary for pyDRDA metadata reflection."""

    dialect: ClassVar[str] = "db2"


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class PydrdaAsyncDataDictionary(db2_dictionary.Db2AsyncDataDictionary):
    """IBM Db2 async data dictionary for pyDRDA metadata reflection."""

    dialect: ClassVar[str] = "db2"
