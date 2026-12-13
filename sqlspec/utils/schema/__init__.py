"""Schema transformation utilities for converting data to various schema types."""

from sqlspec.typing import NUMPY_INSTALLED
from sqlspec.utils.schema._coercers import transform_dict_keys
from sqlspec.utils.schema._hydration import (
    DataT,
    ValueT,
    _reset_schema_caches,
    to_schema,
    to_value_type,
    try_hydrate_tuple_row,
    try_hydrate_tuple_row_to_msgspec,
    try_hydrate_tuple_rows,
    try_hydrate_tuple_rows_to_msgspec,
)
from sqlspec.utils.schema._msgspec import _DEFAULT_TYPE_DECODERS, _TUPLE_HYDRATE_FALLBACK, _default_msgspec_deserializer
from sqlspec.utils.schema._numpy import _convert_numpy_recursive, _convert_numpy_to_list, _is_list_type_target

__all__ = (
    "NUMPY_INSTALLED",
    "_DEFAULT_TYPE_DECODERS",
    "_TUPLE_HYDRATE_FALLBACK",
    "DataT",
    "ValueT",
    "_convert_numpy_recursive",
    "_convert_numpy_to_list",
    "_default_msgspec_deserializer",
    "_is_list_type_target",
    "_reset_schema_caches",
    "to_schema",
    "to_value_type",
    "transform_dict_keys",
    "try_hydrate_tuple_row",
    "try_hydrate_tuple_row_to_msgspec",
    "try_hydrate_tuple_rows",
    "try_hydrate_tuple_rows_to_msgspec",
)
