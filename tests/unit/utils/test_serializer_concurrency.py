"""Concurrent cache stress tests for serializer, schema, and type-guard caches."""

from concurrent.futures import ThreadPoolExecutor
from dataclasses import make_dataclass

import msgspec
import pytest

from sqlspec.utils.schema import _reset_schema_caches, to_schema
from sqlspec.utils.serializers import (
    get_collection_serializer,
    reset_serializer_cache,
    schema_dump,
    serialize_collection,
    to_json,
)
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


def test_concurrent_serialize_collection_and_reset_serializer_cache_stress() -> None:
    """Concurrent serialize_collection calls and reset_serializer_cache loops stay consistent."""
    attrs = pytest.importorskip("attrs")
    pydantic = pytest.importorskip("pydantic")

    from sqlspec.utils.serializers._schema import MsgspecDumper

    reset_serializer_cache()

    struct_types = [
        msgspec.defstruct(f"StressStruct{idx}", [("item_id", int), ("label", str)], rename="camel") for idx in range(96)
    ]
    dc_types = [
        make_dataclass(f"StressDc{idx}", [("item_id", int), ("label", str)], slots=bool(idx % 2)) for idx in range(96)
    ]
    pyd_types = [pydantic.create_model(f"StressPyd{idx}", item_id=(int, ...), label=(str, ...)) for idx in range(48)]
    attrs_types = [
        attrs.make_class(f"StressAttrs{idx}", {"item_id": attrs.field(type=int), "label": attrs.field(type=str)})
        for idx in range(48)
    ]

    def dumper_worker(worker_id: int) -> int:
        completed = 0
        for idx in range(worker_id, len(struct_types), 6):
            struct_cls = struct_types[idx]
            dc_cls = dc_types[idx]
            pyd_cls = pyd_types[idx % len(pyd_types)]
            attrs_cls = attrs_types[idx % len(attrs_types)]

            struct_batch = [struct_cls(item_id=idx, label=f"s{idx}"), struct_cls(item_id=idx + 1, label=f"s{idx + 1}")]
            assert serialize_collection(struct_batch, exclude_unset=False, wire_format=False) == [
                {"item_id": idx, "label": f"s{idx}"},
                {"item_id": idx + 1, "label": f"s{idx + 1}"},
            ]
            assert serialize_collection(struct_batch, exclude_unset=False, wire_format=True) == [
                {"itemId": idx, "label": f"s{idx}"},
                {"itemId": idx + 1, "label": f"s{idx + 1}"},
            ]

            dc_batch = [dc_cls(item_id=idx, label=f"d{idx}"), dc_cls(item_id=idx + 1, label=f"d{idx + 1}")]
            assert serialize_collection(dc_batch, exclude_unset=False) == [
                {"item_id": idx, "label": f"d{idx}"},
                {"item_id": idx + 1, "label": f"d{idx + 1}"},
            ]

            pyd_batch = [pyd_cls(item_id=idx, label=f"p{idx}"), pyd_cls(item_id=idx + 1, label=f"p{idx + 1}")]
            assert serialize_collection(pyd_batch, exclude_unset=False) == [
                {"item_id": idx, "label": f"p{idx}"},
                {"item_id": idx + 1, "label": f"p{idx + 1}"},
            ]

            attrs_batch = [attrs_cls(item_id=idx, label=f"a{idx}"), attrs_cls(item_id=idx + 1, label=f"a{idx + 1}")]
            assert serialize_collection(attrs_batch, exclude_unset=False) == [
                {"item_id": idx, "label": f"a{idx}"},
                {"item_id": idx + 1, "label": f"a{idx + 1}"},
            ]

            mixed = [struct_batch[0], None, {"raw": idx}, dc_batch[0], pyd_batch[0], attrs_batch[0]]
            assert serialize_collection(mixed, exclude_unset=False, wire_format=False) == [
                {"item_id": idx, "label": f"s{idx}"},
                None,
                {"raw": idx},
                {"item_id": idx, "label": f"d{idx}"},
                {"item_id": idx, "label": f"p{idx}"},
                {"item_id": idx, "label": f"a{idx}"},
            ]
            completed += 1
        return completed

    def reset_worker() -> int:
        resets = 0
        for _ in range(40):
            reset_serializer_cache()
            resets += 1
        return resets

    with ThreadPoolExecutor(max_workers=8) as pool:
        dumper_futures = [pool.submit(dumper_worker, worker_id) for worker_id in range(6)]
        reset_futures = [pool.submit(reset_worker) for _ in range(2)]
        total_completed = sum(future.result(timeout=30) for future in dumper_futures)
        total_resets = sum(future.result(timeout=30) for future in reset_futures)

    assert total_completed == len(struct_types)
    assert total_resets == 80

    reset_serializer_cache()
    assert MsgspecDumper._plan_cache == {}
    pipeline = get_collection_serializer(
        struct_types[0](item_id=1, label="final"), exclude_unset=False, wire_format=False
    )
    assert getattr(pipeline, "_dump") is msgspec.structs.asdict
    reset_serializer_cache()
