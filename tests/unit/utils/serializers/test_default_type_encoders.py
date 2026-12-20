"""Tests for ``DEFAULT_TYPE_ENCODERS`` registry and MRO-walking enc_hook.

Mirrors ``advanced-alchemy`` test coverage adapted to sqlspec semantics:
- ``Decimal`` → ``float`` (project precedent), not ``str``.
- Unsupported objects raise ``TypeError`` instead of falling back to ``str``.
"""

import datetime as dt
import enum
import ipaddress
import json
import subprocess
import sys
import threading
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from decimal import Decimal
from pathlib import Path, PurePosixPath
from typing import Any

import pytest

from sqlspec.typing import MSGSPEC_INSTALLED, NUMPY_INSTALLED, ORJSON_INSTALLED, PYDANTIC_INSTALLED
from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS, from_jsonl, normalize_json_builtins, to_jsonl
from sqlspec.utils.serializers import _json as serializer_json
from sqlspec.utils.serializers._json import (
    JSONTypeEncoder,
    MsgspecSerializer,
    OrjsonSerializer,
    StandardLibSerializer,
    to_json,
)


def test_registry_is_public_dict() -> None:
    """DEFAULT_TYPE_ENCODERS is a public, non-empty dict mapping types to callables."""
    assert isinstance(DEFAULT_TYPE_ENCODERS, dict)
    assert DEFAULT_TYPE_ENCODERS
    for key, encoder in DEFAULT_TYPE_ENCODERS.items():
        assert isinstance(key, type)
        assert callable(encoder)


@pytest.mark.parametrize("operation", ["get", "getitem", "contains", "missing"])
def test_registry_point_lookups_do_not_import_unloaded_optional_packages(operation: str) -> None:
    """Point lookups on DEFAULT_TYPE_ENCODERS avoid importing optional packages not in sys.modules."""
    script = f"""
import sys
from pathlib import Path
from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS

operation = {operation!r}
if operation == "get":
    assert DEFAULT_TYPE_ENCODERS.get(Path) is str
elif operation == "getitem":
    assert DEFAULT_TYPE_ENCODERS[Path] is str
elif operation == "contains":
    assert Path in DEFAULT_TYPE_ENCODERS
else:
    assert DEFAULT_TYPE_ENCODERS.get(object) is None
    assert object not in DEFAULT_TYPE_ENCODERS
    assert "not-a-type" not in DEFAULT_TYPE_ENCODERS

for pkg in ("asyncpg", "numpy", "pydantic", "uuid_utils"):
    assert pkg not in sys.modules, f"unexpectedly imported {{pkg}}"
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not PYDANTIC_INSTALLED, reason="Pydantic is required")
def test_registry_point_lookup_loads_only_requested_optional_package() -> None:
    """Looking up an imported optional type registers its module without loading unrelated optional packages."""
    script = """
import sys
from pydantic import BaseModel
from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS

assert BaseModel in DEFAULT_TYPE_ENCODERS
assert DEFAULT_TYPE_ENCODERS.get(BaseModel) is DEFAULT_TYPE_ENCODERS[BaseModel]
for pkg in ("asyncpg", "numpy", "uuid_utils"):
    assert pkg not in sys.modules, f"unexpectedly imported {pkg}"
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not (PYDANTIC_INSTALLED and NUMPY_INSTALLED), reason="Pydantic and NumPy are required")
@pytest.mark.parametrize("operation", ["copy", "unpack", "equality", "repr", "or", "ror"])
def test_registry_dict_operations_load_optional_encoder_keys(operation: str) -> None:
    """Ordinary dict operations should include lazy optional encoder keys on first use."""
    script = f"""
import numpy as np
from pydantic import BaseModel

from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS

optional_keys = (BaseModel, np.ndarray, np.generic)
operation = {operation!r}
if operation == "copy":
    result = DEFAULT_TYPE_ENCODERS.copy()
    assert all(key in result for key in optional_keys)
elif operation == "unpack":
    result = {{**DEFAULT_TYPE_ENCODERS}}
    assert all(key in result for key in optional_keys)
elif operation == "equality":
    assert DEFAULT_TYPE_ENCODERS == DEFAULT_TYPE_ENCODERS
    raw_registry = dict.copy(DEFAULT_TYPE_ENCODERS)
    assert all(key in raw_registry for key in optional_keys)
elif operation == "repr":
    registry_repr = repr(DEFAULT_TYPE_ENCODERS)
    assert all(key.__name__ in registry_repr for key in optional_keys)
elif operation == "or":
    result = DEFAULT_TYPE_ENCODERS | {{}}
    assert all(key in result for key in optional_keys)
else:
    result = {{}} | DEFAULT_TYPE_ENCODERS
    assert all(key in result for key in optional_keys)
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not (PYDANTIC_INSTALLED and NUMPY_INSTALLED), reason="Pydantic and NumPy are required")
@pytest.mark.parametrize("mutation", ["override", "delete", "clear"])
def test_registry_mutations_load_optional_encoder_keys_first(mutation: str) -> None:
    """Mutations before the first read should not overwrite or resurrect user intent."""
    script = f"""
import numpy as np
from pydantic import BaseModel

from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS

mutation = {mutation!r}
if mutation == "override":
    override = lambda value: "override"
    DEFAULT_TYPE_ENCODERS[BaseModel] = override
    assert DEFAULT_TYPE_ENCODERS[BaseModel] is override
    assert np.ndarray in dict.copy(DEFAULT_TYPE_ENCODERS)
elif mutation == "delete":
    del DEFAULT_TYPE_ENCODERS[BaseModel]
    assert BaseModel not in dict.copy(DEFAULT_TYPE_ENCODERS)
    assert BaseModel not in DEFAULT_TYPE_ENCODERS
else:
    DEFAULT_TYPE_ENCODERS.clear()
    assert dict.copy(DEFAULT_TYPE_ENCODERS) == {{}}
    assert BaseModel not in DEFAULT_TYPE_ENCODERS
    assert np.ndarray not in DEFAULT_TYPE_ENCODERS
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


def test_registry_first_load_is_thread_safe(monkeypatch: pytest.MonkeyPatch) -> None:
    """Concurrent first readers should wait for the complete optional registry."""

    class NumpyArray:
        pass

    class NumpyGeneric:
        pass

    first_import_started = threading.Event()
    release_first_import = threading.Event()
    start_readers = threading.Barrier(3)
    registry = serializer_json._LazyTypeEncoders({})

    def import_optional_type(_module_name: str, attr_name: str) -> type:
        if attr_name == "ndarray":
            first_import_started.set()
            if not release_first_import.wait(timeout=5):
                pytest.fail("timed out waiting to release the first optional import")
            return NumpyArray
        return NumpyGeneric

    def copy_registry() -> dict[type, Any]:
        start_readers.wait(timeout=5)
        return registry.copy()

    monkeypatch.setattr(serializer_json, "NUMPY_INSTALLED", True)
    monkeypatch.setattr(serializer_json, "PYDANTIC_INSTALLED", False)
    monkeypatch.setattr(serializer_json, "import_optional_attr", import_optional_type)

    with ThreadPoolExecutor(max_workers=2) as executor:
        futures = [executor.submit(copy_registry) for _ in range(2)]
        start_readers.wait(timeout=5)
        assert first_import_started.wait(timeout=5)
        completed_before_release, _ = wait(futures, timeout=1, return_when=FIRST_COMPLETED)
        release_first_import.set()
        results = [future.result(timeout=5) for future in futures]

    assert not completed_before_release
    assert all(NumpyArray in result and NumpyGeneric in result for result in results)


def test_registry_retries_after_optional_registration_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """A failed optional registration should publish nothing and remain retryable."""

    class NumpyArray:
        pass

    class NumpyGeneric:
        pass

    attempts: list[str] = []
    fail_generic = True
    registry = serializer_json._LazyTypeEncoders({})

    def import_optional_type(_module_name: str, attr_name: str) -> type:
        nonlocal fail_generic
        attempts.append(attr_name)
        if attr_name == "ndarray":
            return NumpyArray
        if fail_generic:
            fail_generic = False
            msg = "generic import failed"
            raise ImportError(msg)
        return NumpyGeneric

    monkeypatch.setattr(serializer_json, "NUMPY_INSTALLED", True)
    monkeypatch.setattr(serializer_json, "PYDANTIC_INSTALLED", False)
    monkeypatch.setattr(serializer_json, "import_optional_attr", import_optional_type)

    with pytest.raises(ImportError, match="generic import failed"):
        registry.copy()

    assert registry._loaded is False
    assert dict.copy(registry) == {}

    loaded = registry.copy()

    assert registry._loaded is True
    assert NumpyArray in loaded
    assert NumpyGeneric in loaded
    assert attempts == ["ndarray", "generic", "ndarray", "generic"]


def test_registry_covers_required_types() -> None:
    """Registry covers every type listed in the AC."""
    required = {
        dt.datetime,
        dt.date,
        dt.time,
        dt.timedelta,
        Decimal,
        uuid.UUID,
        bytes,
        Path,
        ipaddress.IPv4Address,
        ipaddress.IPv4Interface,
        ipaddress.IPv4Network,
        ipaddress.IPv6Address,
        ipaddress.IPv6Interface,
        ipaddress.IPv6Network,
        set,
        frozenset,
        enum.Enum,
    }
    missing = required - set(DEFAULT_TYPE_ENCODERS.keys())
    assert not missing, f"missing required encoders: {missing}"


def test_registry_includes_purepath() -> None:
    """PurePath registration is required for non-OS-bound paths."""
    from pathlib import PurePath

    assert PurePath in DEFAULT_TYPE_ENCODERS


def test_decimal_encodes_to_float_not_str() -> None:
    """sqlspec diverges from AA: Decimal -> float, preserving historical JSON normalization behavior."""
    encoder = DEFAULT_TYPE_ENCODERS[Decimal]
    result = encoder(Decimal("19.99"))
    assert result == pytest.approx(19.99)
    assert isinstance(result, float)


def test_uuid_encodes_to_str() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[uuid.UUID]
    value = uuid.UUID("12345678-1234-5678-1234-567812345678")
    assert encoder(value) == str(value)


def test_set_encodes_to_list() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[set]
    assert sorted(encoder({1, 2, 3})) == [1, 2, 3]


def test_frozenset_encodes_to_list() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[frozenset]
    assert sorted(encoder(frozenset({1, 2, 3}))) == [1, 2, 3]


def test_bytes_encodes_to_utf8_string() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[bytes]
    assert encoder(b"hello") == "hello"


def test_ipv4_address_encodes_to_str() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[ipaddress.IPv4Address]
    assert encoder(ipaddress.IPv4Address("192.0.2.1")) == "192.0.2.1"


def test_ipv6_network_encodes_to_str() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[ipaddress.IPv6Network]
    assert encoder(ipaddress.IPv6Network("2001:db8::/32")) == "2001:db8::/32"


def test_path_encodes_to_str() -> None:
    encoder = DEFAULT_TYPE_ENCODERS[Path]
    assert encoder(Path("/tmp/foo")) == str(Path("/tmp/foo"))


def test_enum_encodes_to_value() -> None:
    class Color(enum.Enum):
        RED = "red"

    encoder = DEFAULT_TYPE_ENCODERS[enum.Enum]
    assert encoder(Color.RED) == "red"


@pytest.mark.skipif(not PYDANTIC_INSTALLED, reason="Pydantic not installed")
def test_pydantic_basemodel_registered() -> None:
    from pydantic import BaseModel

    assert BaseModel in DEFAULT_TYPE_ENCODERS


@pytest.mark.skipif(not NUMPY_INSTALLED, reason="NumPy not installed")
def test_numpy_types_registered() -> None:
    import numpy as np

    assert np.ndarray in DEFAULT_TYPE_ENCODERS
    assert np.generic in DEFAULT_TYPE_ENCODERS


def test_enc_hook_walks_mro_for_intenum() -> None:
    """IntEnum has no explicit registration; it must resolve via Enum on the MRO."""

    class HttpStatus(enum.IntEnum):
        OK = 200

    enc_hook = JSONTypeEncoder(DEFAULT_TYPE_ENCODERS)
    assert enc_hook(HttpStatus.OK) == 200


def test_enc_hook_resolves_subclass_of_enum() -> None:
    """Custom Enum subclasses should resolve via the Enum encoder."""

    class Currency(enum.Enum):
        USD = "USD"

    enc_hook = JSONTypeEncoder(DEFAULT_TYPE_ENCODERS)
    assert enc_hook(Currency.USD) == "USD"


def test_enc_hook_user_override_wins() -> None:
    """A user-supplied registry entry takes precedence over the default."""
    overrides = {**DEFAULT_TYPE_ENCODERS, dt.datetime: lambda _: "OVERRIDE"}
    enc_hook = JSONTypeEncoder(overrides)
    assert enc_hook(dt.datetime(2026, 1, 1)) == "OVERRIDE"


def test_enc_hook_raises_on_unknown_type() -> None:
    """Strict sqlspec semantics: no MRO match -> TypeError mentioning 'unsupported'."""
    enc_hook = JSONTypeEncoder(DEFAULT_TYPE_ENCODERS)
    with pytest.raises(TypeError, match="unsupported"):
        enc_hook(object())


@pytest.mark.skipif(not MSGSPEC_INSTALLED, reason="msgspec not installed")
def test_msgspec_serializer_accepts_type_encoders_override() -> None:
    """Constructor-level override: pass type_encoders to MsgspecSerializer."""

    class Point:
        def __init__(self, x: int, y: int) -> None:
            self.x = x
            self.y = y

    serializer = MsgspecSerializer(type_encoders={Point: lambda p: [p.x, p.y]})
    encoded = serializer.encode({"point": Point(1, 2)})
    assert json.loads(encoded) == {"point": [1, 2]}


@pytest.mark.skipif(not ORJSON_INSTALLED, reason="orjson not installed")
def test_orjson_serializer_accepts_type_encoders_override() -> None:
    class Point:
        def __init__(self, x: int, y: int) -> None:
            self.x = x
            self.y = y

    serializer = OrjsonSerializer(type_encoders={Point: lambda p: {"x": p.x, "y": p.y}})
    encoded = serializer.encode({"point": Point(3, 4)})
    assert json.loads(encoded) == {"point": {"x": 3, "y": 4}}


def test_stdlib_serializer_accepts_type_encoders_override() -> None:
    class Tag:
        def __init__(self, name: str) -> None:
            self.name = name

    serializer = StandardLibSerializer(type_encoders={Tag: lambda t: t.name})
    encoded = serializer.encode({"tag": Tag("vip")})
    assert json.loads(encoded) == {"tag": "vip"}


def test_offset_pagination_round_trip_via_dataclass_branch() -> None:
    """OffsetPagination is a dataclass; encoding goes through the dataclass tail probe."""
    from sqlspec.core import OffsetPagination

    page: OffsetPagination[int] = OffsetPagination(items=[1, 2, 3], limit=10, offset=0, total=3)
    assert json.loads(to_json(page)) == {"items": [1, 2, 3], "limit": 10, "offset": 0, "total": 3}


def test_purepath_subclass_resolves_via_mro() -> None:
    """PurePosixPath instance must resolve via PurePath registration on its MRO."""
    enc_hook = JSONTypeEncoder(DEFAULT_TYPE_ENCODERS)
    assert enc_hook(PurePosixPath("/etc/hosts")) == "/etc/hosts"


@pytest.mark.parametrize(
    ("value", "expected"),
    [
        (PurePosixPath("/var/log"), "/var/log"),
        (uuid.UUID("12345678-1234-5678-1234-567812345678"), "12345678-1234-5678-1234-567812345678"),
        (Decimal("2.5"), 2.5),
    ],
)
def test_json_type_encoder_exact_and_mro_dispatch(value: Any, expected: Any) -> None:
    """JSONTypeEncoder resolves exact matches before MRO base classes."""

    class BaseItem:
        def __init__(self, label: str) -> None:
            self.label = label

    class SubItem(BaseItem):
        pass

    class LeafItem(SubItem):
        pass

    encoder = JSONTypeEncoder({
        **DEFAULT_TYPE_ENCODERS,
        BaseItem: lambda item: f"base:{item.label}",
        SubItem: lambda item: f"sub:{item.label}",
    })
    assert encoder(value) == expected
    assert encoder(BaseItem("a")) == "base:a"
    assert encoder(SubItem("b")) == "sub:b"
    assert encoder(LeafItem("c")) == "sub:c"


def test_serializers_barrel_exports_jsonl_and_normalizer() -> None:
    """sqlspec.utils.serializers exports from_jsonl, to_jsonl, and normalize_json_builtins."""
    assert from_jsonl is serializer_json.from_jsonl
    assert to_jsonl is serializer_json.to_jsonl
    assert normalize_json_builtins is serializer_json.normalize_json_builtins

    rows = [{"id": 1, "amount": Decimal("4.25")}, {"id": 2, "amount": Decimal("5.50")}]
    encoded = to_jsonl(rows)
    assert from_jsonl(encoded) == [{"id": 1, "amount": 4.25}, {"id": 2, "amount": 5.5}]
    assert normalize_json_builtins(rows) == [{"id": 1, "amount": 4.25}, {"id": 2, "amount": 5.5}]


def test_behavioural_equivalence_battery() -> None:
    """The registry drives stdlib encoding through the MRO enc_hook.

    Uses ``StandardLibSerializer`` directly so every value flows through the
    registry (msgspec/orjson encode some of these natively before enc_hook is
    consulted).
    """
    serializer = StandardLibSerializer()
    payload = {
        "ts": dt.datetime(2026, 1, 1, tzinfo=dt.UTC),
        "d": dt.date(2026, 1, 1),
        "t": dt.time(12, 30, 0),
        "td": dt.timedelta(seconds=90),
        "dec": Decimal("1.5"),
        "uid": uuid.UUID("12345678-1234-5678-1234-567812345678"),
        "raw": b"abc",
        "p": Path("/tmp/x"),
        "ip": ipaddress.IPv4Address("10.0.0.1"),
        "s": {1, 2, 3},
    }

    decoded = json.loads(serializer.encode(payload))
    assert decoded["ts"] == "2026-01-01T00:00:00Z"
    assert decoded["d"] == "2026-01-01"
    assert decoded["t"] == "12:30:00"
    assert decoded["td"] == 90.0
    assert decoded["dec"] == pytest.approx(1.5)
    assert decoded["uid"] == "12345678-1234-5678-1234-567812345678"
    assert decoded["raw"] == "abc"
    assert decoded["p"] == str(Path("/tmp/x"))
    assert decoded["ip"] == "10.0.0.1"
    assert sorted(decoded["s"]) == [1, 2, 3]


def test_to_json_path_does_not_import_optional_encoder_modules() -> None:
    """Encoding Path or dataclasses via to_json must not import numpy, pydantic, asyncpg, or uuid_utils."""
    script = """
import json
import sys
from dataclasses import dataclass
from pathlib import Path

from sqlspec.utils.serializers import to_json

optional_mods = ("numpy", "pydantic", "asyncpg", "uuid_utils", "fastnanoid")
assert [m for m in optional_mods if m in sys.modules] == []

encoded_path = to_json({"p": Path("/tmp")})
assert json.loads(encoded_path) == {"p": "/tmp"}
assert [m for m in optional_mods if m in sys.modules] == []

@dataclass
class Box:
    label: str

encoded_box = to_json({"box": Box(label="ok")})
assert json.loads(encoded_box) == {"box": {"label": "ok"}}
assert [m for m in optional_mods if m in sys.modules] == []
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize("target", ["pydantic", "numpy", "uuid_utils"])
def test_to_json_loads_only_caller_imported_optional_module(target: str) -> None:
    """Encoding an optional-library value loads only that library's encoder without pulling siblings."""
    if target == "pydantic" and not PYDANTIC_INSTALLED:
        pytest.skip("pydantic not installed")
    if target == "numpy" and not NUMPY_INSTALLED:
        pytest.skip("numpy not installed")
    if target == "uuid_utils":
        pytest.importorskip("uuid_utils")

    if target == "pydantic":
        body = """
from pydantic import BaseModel

class Payload(BaseModel):
    identifier: int
    label: str

assert json.loads(to_json({"payload": Payload(identifier=1, label="alpha")})) == {
    "payload": {"identifier": 1, "label": "alpha"}
}
forbidden = ("numpy", "asyncpg", "uuid_utils", "fastnanoid")
"""
    elif target == "numpy":
        body = """
import numpy as np

assert json.loads(to_json({"arr": np.array([1, 2]), "scalar": np.int64(3)})) == {
    "arr": [1, 2],
    "scalar": 3,
}
forbidden = ("pydantic", "asyncpg", "uuid_utils", "fastnanoid")
"""
    else:
        body = """
import uuid_utils

value = uuid_utils.uuid4()
assert json.loads(to_json({"id": value})) == {"id": str(value)}
forbidden = ("numpy", "pydantic", "asyncpg", "fastnanoid")
"""

    script = f"""
import json
import sys

from sqlspec.utils.serializers import to_json
{body}
leaked = [m for m in forbidden if m in sys.modules]
assert leaked == [], f"unexpected optional modules loaded: {{leaked}}"
"""
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr


@pytest.mark.skipif(not (MSGSPEC_INSTALLED and PYDANTIC_INSTALLED), reason="msgspec and pydantic are required")
def test_msgspec_serializer_pydantic_raw_passthrough_and_overrides() -> None:
    """MsgspecSerializer uses msgspec.Raw for uncustomized Pydantic v2 while honoring overrides."""
    import msgspec
    from pydantic import BaseModel, ConfigDict

    class Payload(BaseModel):
        identifier: int
        label: str

    class CustomDumpPayload(BaseModel):
        identifier: int

        def model_dump(self, **kwargs: Any) -> dict[str, Any]:
            base = super().model_dump(**kwargs)
            base["custom"] = True
            return base

    class DeferredPayload(BaseModel):
        model_config = ConfigDict(defer_build=True)
        identifier: int

    payload = Payload(identifier=7, label="beta")
    serializer = MsgspecSerializer()
    assert json.loads(serializer.encode({"p": payload})) == {"p": {"identifier": 7, "label": "beta"}}
    assert serializer.decode_jsonl(serializer.encode_jsonl([{"p": payload}])) == [
        {"p": {"identifier": 7, "label": "beta"}}
    ]

    hook_result = serializer._msgspec_enc_hook(payload)
    assert isinstance(hook_result, msgspec.Raw)
    assert not isinstance(DEFAULT_TYPE_ENCODERS[BaseModel](payload), msgspec.Raw)
    assert normalize_json_builtins({"p": payload}) == {"p": {"identifier": 7, "label": "beta"}}

    base_override = MsgspecSerializer(type_encoders={BaseModel: lambda m: {"override": m.identifier}})
    assert json.loads(base_override.encode({"p": payload})) == {"p": {"override": 7}}

    sub_override = MsgspecSerializer(type_encoders={Payload: lambda m: f"sub:{m.label}"})
    assert json.loads(sub_override.encode({"p": payload})) == {"p": "sub:beta"}

    custom_dump = CustomDumpPayload(identifier=9)
    assert json.loads(serializer.encode({"p": custom_dump})) == {"p": {"identifier": 9, "custom": True}}

    incomplete = DeferredPayload.model_construct(identifier=3)
    assert json.loads(serializer.encode({"p": incomplete})) == {"p": {"identifier": 3}}
