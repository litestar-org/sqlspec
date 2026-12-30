"""MariaDB dialect configuration."""

from typing import TYPE_CHECKING

from sqlspec.data_dictionary.dialects.mysql.config import MARIADB_CONFIG
from sqlspec.utils._lazy import lazy_exports

if TYPE_CHECKING:
    from sqlspec.data_dictionary.dialects.mariadb.dictionary import (
        MariaDBAsyncDataDictionary,
        MariaDBSyncDataDictionary,
    )

__all__ = ("MARIADB_CONFIG", "MariaDBAsyncDataDictionary", "MariaDBSyncDataDictionary")

_EXPORTS: dict[str, tuple[str, str]] = {
    "MariaDBAsyncDataDictionary": ("sqlspec.data_dictionary.dialects.mariadb.dictionary", "MariaDBAsyncDataDictionary"),
    "MariaDBSyncDataDictionary": ("sqlspec.data_dictionary.dialects.mariadb.dictionary", "MariaDBSyncDataDictionary"),
}


__getattr__, __dir__ = lazy_exports(__name__, globals(), _EXPORTS)
