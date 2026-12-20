"""Snowflake table-backed event queue schema."""

from typing import ClassVar

from sqlspec.adapters.snowflake.config import SnowflakeConfig
from sqlspec.extensions.events import BaseEventQueueStore

__all__ = ("SnowflakeEventQueueStore",)


class SnowflakeEventQueueStore(BaseEventQueueStore[SnowflakeConfig]):
    """Store queue payloads in VARIANT without secondary indexes."""

    __slots__ = ()
    dialect: ClassVar[str] = "snowflake"
    column_types = ("VARIANT", "VARIANT", "TIMESTAMP_TZ")
    timestamp_default = "CURRENT_TIMESTAMP()"
    create_index = False
