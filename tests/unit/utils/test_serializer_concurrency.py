"""Concurrent cache stress tests for serializer, schema, and type-guard caches."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import make_dataclass

import msgspec

from sqlspec.utils.schema import _reset_schema_caches, to_schema
from sqlspec.utils.serializers import reset_serializer_cache, schema_dump, to_json
from sqlspec.utils.type_guards import get_msgspec_rename_config


def test_concurrent_serializer_schema_and_rename_caches() -> None:
    """Concurrent writes and >1024-entry evictions never raise or corrupt cache state."""
    reset_serializer_cache()
    _reset_schema_caches()

    struct_types = [
        msgspec.defstruct(f"DynStruct{idx}", [("user_id", int), ("display_name", str)], rename="camel")
        for idx in range(1100)
    ]
    dc_types = [make_dataclass(f"DynDataclass{idx}", [("user_id", int), ("display_name", str)]) for idx in range(1100)]

    def worker(worker_id: int) -> int:
        processed = 0
        for idx in range(worker_id, len(struct_types), 8):
            struct_cls = struct_types[idx]
            dc_cls = dc_types[idx]
            converted = to_schema({"user_id": idx, "displayName": f"u{idx}"}, schema_type=struct_cls)
            dumped = schema_dump(converted, exclude_unset=False, wire_format=False)
            assert dumped == {"user_id": idx, "display_name": f"u{idx}"}
            dc_obj = dc_cls(user_id=idx, display_name=f"d{idx}")
            encoded_dc = to_json(dc_obj)
            assert f'"user_id":{idx}' in encoded_dc
            assert get_msgspec_rename_config(struct_cls) == "camel"
            processed += 1
        return processed

    with ThreadPoolExecutor(max_workers=8) as pool:
        counts = list(pool.map(worker, range(8)))

    assert sum(counts) == len(struct_types)
    reset_serializer_cache()
    _reset_schema_caches()
