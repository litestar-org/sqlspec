"""PostgreSQL-specific data dictionary for metadata queries via pg8000."""

from typing import ClassVar

from mypy_extensions import mypyc_attr

from sqlspec.data_dictionary.dialects.postgres import PostgresSyncDataDictionary

__all__ = ("Pg8000DataDictionary",)


@mypyc_attr(allow_interpreted_subclasses=True, native_class=False)
class Pg8000DataDictionary(PostgresSyncDataDictionary):
    """PostgreSQL-specific sync data dictionary for pg8000."""

    dialect: ClassVar[str] = "postgres"
