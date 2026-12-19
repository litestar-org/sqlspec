"""Unit tests for tools/scripts/pgo_training.py and Makefile PGO compiler flags."""

import builtins
import importlib.util
import re
import sys
from pathlib import Path
from typing import Any

import pytest
from tools.scripts import pgo_training

__all__ = (
    "test_core_and_optional_workloads_execute_cleanly",
    "test_main_missing_optional_sdk",
    "test_main_propagates_non_optional_import_error",
    "test_makefile_pgo_local_flags",
    "test_optional_sdk_modules_contract",
    "test_pgo_training_covers_sqlite_builder_and_warm_many",
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_MAKEFILE_PATH = _REPO_ROOT / "Makefile"
_TIMING_LINE_RE = re.compile(r"^\s+([a-z0-9_]+):\s+(\d+\.\d{2}s|skipped \(.+\))$")
_HEAVY_UNRELATED_WORKLOADS: tuple[str, ...] = (
    "_train_text_transforms",
    "_train_schema_transforms",
    "_train_type_dispatch",
    "_train_hashable_keys",
    "_train_parameter_fingerprinting",
    "_train_parameter_parsing",
    "_train_builder_and_where",
    "_train_sqlite_sync",
    "_train_duckdb_sync",
    "_train_aiosqlite_async",
    "_train_routing_and_loader",
    "_train_adbc_sqlite",
)


def test_optional_sdk_modules_contract() -> None:
    """Optional PGO SDK modules include librt and msgspec and explicitly exclude orjson."""
    assert "librt" in pgo_training._OPTIONAL_SDK_MODULES
    assert "msgspec" in pgo_training._OPTIONAL_SDK_MODULES
    assert "orjson" not in pgo_training._OPTIONAL_SDK_MODULES


@pytest.mark.parametrize(
    ("missing_module", "workload_name"),
    [("librt", "librt_probe"), ("msgspec", "msgspec_serialization")],
    ids=["missing-librt", "missing-msgspec"],
)
@pytest.mark.parametrize("strict", [False, True], ids=["non-strict", "strict"])
def test_main_missing_optional_sdk(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    missing_module: str,
    workload_name: str,
    strict: bool,
) -> None:
    """Missing optional SDKs skip only their workload in default mode and fail under --strict."""
    _stub_heavy_unrelated_workloads(monkeypatch)
    _block_module_import(monkeypatch, missing_module)

    argv = ["--strict"] if strict else []
    if strict:
        with pytest.raises(RuntimeError, match=rf"workload {workload_name} requires {missing_module}"):
            pgo_training.main(argv)
        return

    pgo_training.main(argv)
    stdout = capsys.readouterr().out
    lines_by_name = _parse_workload_lines(stdout)

    assert f"  {workload_name}: skipped ({missing_module} not installed)" in stdout
    assert "PGO training complete in " in stdout
    for core_name in ("query_cache", "serialization", "filters_and_results", "splitters_hashing_storage_schemas"):
        assert core_name in lines_by_name
        assert not lines_by_name[core_name].startswith("skipped")


@pytest.mark.parametrize("argv", [[], ["--strict"]], ids=["non-strict", "strict"])
def test_main_propagates_non_optional_import_error(monkeypatch: pytest.MonkeyPatch, argv: list[str]) -> None:
    """Non-optional ModuleNotFoundError always propagates regardless of --strict."""
    _stub_heavy_unrelated_workloads(monkeypatch)

    def _raise_internal_import_error() -> None:
        msg = "No module named 'sqlspec._missing_internal_module'"
        raise ModuleNotFoundError(msg, name="sqlspec._missing_internal_module")

    monkeypatch.setattr(pgo_training, "_train_text_transforms", _raise_internal_import_error)

    with pytest.raises(ModuleNotFoundError, match=r"sqlspec\._missing_internal_module"):
        pgo_training.main(argv)


def test_core_and_optional_workloads_execute_cleanly(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Core and available optional workloads complete cleanly and emit observable timing lines."""
    pgo_training._train_query_cache()
    pgo_training._train_filters_and_results()
    msgspec_installed = importlib.util.find_spec("msgspec") is not None
    librt_installed = importlib.util.find_spec("librt") is not None
    if msgspec_installed:
        pgo_training._train_msgspec_serialization()
    if librt_installed:
        pgo_training._train_librt_probe()

    _stub_heavy_unrelated_workloads(monkeypatch)
    pgo_training.main([])
    stdout = capsys.readouterr().out
    lines_by_name = _parse_workload_lines(stdout)

    assert "PGO training complete in " in stdout
    for core_name in ("query_cache", "serialization", "filters_and_results", "splitters_hashing_storage_schemas"):
        assert core_name in lines_by_name
        assert lines_by_name[core_name].endswith("s")

    if msgspec_installed:
        assert lines_by_name["msgspec_serialization"].endswith("s")
    else:
        assert "skipped (msgspec not installed)" in lines_by_name["msgspec_serialization"]

    if librt_installed:
        assert lines_by_name["librt_probe"].endswith("s")
    else:
        assert "skipped (librt not installed)" in lines_by_name["librt_probe"]


@pytest.mark.repo_meta
def test_makefile_pgo_local_flags() -> None:
    """Makefile PGO_BASE_CFLAGS and pgo-local Stage 3 match Linux release PGO flags."""
    makefile_text = _MAKEFILE_PATH.read_text(encoding="utf-8")

    base_cflags_lines = [line for line in makefile_text.splitlines() if line.startswith("PGO_BASE_CFLAGS")]
    assert len(base_cflags_lines) == 1
    assert "-fvisibility=hidden" in base_cflags_lines[0]
    assert "-fno-plt" in base_cflags_lines[0]

    stage3_lines = [line for line in makefile_text.splitlines() if "-fprofile-use=$(PGO_DIR)" in line]
    assert len(stage3_lines) == 1
    assert "-fprofile-partial-training" in stage3_lines[0]


def test_pgo_training_covers_sqlite_builder_and_warm_many() -> None:
    """PGO training includes SqliteDriver raw SQL, select_one(sql.select(...)), and warm execute_many paths."""
    source = (_REPO_ROOT / "tools" / "scripts" / "pgo_training.py").read_text(encoding="utf-8")
    assert 'sql.select("id", "value").from_("test").where_eq("id", i % 100)' in source
    assert "INSERT OR REPLACE INTO test (id, value) VALUES (?, ?);" in source
    pgo_training._train_builder_and_where()


def _noop_workload() -> None:
    return None


def _stub_heavy_unrelated_workloads(monkeypatch: pytest.MonkeyPatch) -> None:
    for attr in _HEAVY_UNRELATED_WORKLOADS:
        monkeypatch.setattr(pgo_training, attr, _noop_workload)


def _block_module_import(monkeypatch: pytest.MonkeyPatch, blocked_root: str) -> None:
    for loaded_name in list(sys.modules):
        if loaded_name == blocked_root or loaded_name.startswith(f"{blocked_root}."):
            monkeypatch.delitem(sys.modules, loaded_name, raising=False)

    real_import = builtins.__import__

    def _guarded_import(
        name: str,
        globals_: dict[str, Any] | None = None,
        locals_: dict[str, Any] | None = None,
        fromlist: tuple[str, ...] = (),
        level: int = 0,
    ) -> Any:
        if name == blocked_root or name.startswith(f"{blocked_root}."):
            msg = f"No module named {blocked_root!r}"
            raise ModuleNotFoundError(msg, name=blocked_root)
        return real_import(name, globals_, locals_, fromlist, level)

    monkeypatch.setattr(builtins, "__import__", _guarded_import)


def _parse_workload_lines(stdout: str) -> dict[str, str]:
    parsed: dict[str, str] = {}
    for line in stdout.splitlines():
        match = _TIMING_LINE_RE.match(line)
        if match is not None:
            parsed[match.group(1)] = match.group(2)
    return parsed
