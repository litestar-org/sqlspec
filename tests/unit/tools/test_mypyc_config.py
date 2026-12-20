"""Unit tests for MyPyC packaging, custom build hook, and bumpversion configuration."""

import ast
import os
import tomllib
from pathlib import Path
from typing import Any

import pytest
from hatchling.builders.sdist import SdistBuilder
from hatchling.builders.wheel import WheelBuilder
from hatchling.plugin.manager import PluginManager
from tools.hatch_build import CustomBuildHook, patch_mypyc_misc_ops
from tools.scripts.mypyc_inventory import classify_module, list_sqlspec_modules, load_mypyc_patterns, validate_inventory

__all__ = (
    "test_bumpversion_tracks_static_metadata",
    "test_compiled_drivers_and_storage_avoid_record_batch_reader_from_batches",
    "test_compiled_wheel_metadata_emits_unconditional_librt",
    "test_custom_build_hook_installs_and_cleans_up_mypyc_shim",
    "test_custom_build_hook_noop_without_wheel_and_mypyc",
    "test_hatch_wheel_hook_configuration",
    "test_librt_dependency_declarations",
    "test_mypyc_inventory_and_schema_classifications",
    "test_mypyc_mypy_args_and_options",
    "test_patch_mypyc_misc_ops_replaces_three_arg_throw_once",
    "test_pure_python_wheel_metadata_omits_unconditional_librt",
    "test_sdist_includes_custom_build_hook_only",
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_PYPROJECT_DATA: dict[str, Any] = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))

pytestmark = pytest.mark.repo_meta


def test_librt_dependency_declarations() -> None:
    """librt>=0.17.0 is declared in mypyc and performance extras, never in core dependencies."""
    project = _PYPROJECT_DATA["project"]
    core_dependencies: list[str] = project["dependencies"]
    optional_dependencies: dict[str, list[str]] = project["optional-dependencies"]

    assert all(not dep.lower().startswith("librt") for dep in core_dependencies)
    assert "librt>=0.17.0" in optional_dependencies["mypyc"]
    assert "librt>=0.17.0" in optional_dependencies["performance"]


def test_hatch_wheel_hook_configuration() -> None:
    """Custom and mypyc wheel hooks stay opt-in and wire runtime metadata correctly."""
    hooks: dict[str, Any] = _PYPROJECT_DATA["tool"]["hatch"]["build"]["targets"]["wheel"]["hooks"]
    custom_hook: dict[str, Any] = hooks["custom"]
    mypyc_hook: dict[str, Any] = hooks["mypyc"]

    assert custom_hook["enable-by-default"] is False
    assert custom_hook["path"] == "tools/hatch_build.py"
    assert mypyc_hook["enable-by-default"] is False
    assert mypyc_hook["require-runtime-dependencies"] is True
    assert "mypyc" in mypyc_hook["require-runtime-features"]


def test_compiled_wheel_metadata_emits_unconditional_librt(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Compiled wheel builds activate both hooks and emit unconditional librt>=0.17.0 METADATA."""
    monkeypatch.setenv("HATCH_BUILD_HOOKS_ENABLE", "1")
    wb = WheelBuilder(str(_REPO_ROOT), plugin_manager=PluginManager())
    hook_config = wb.config.hook_config

    assert "mypyc" in hook_config
    assert "custom" in hook_config

    custom_plugin = wb.plugin_manager.build_hook.get("custom")
    assert custom_plugin is not None
    loaded_hook = custom_plugin(str(_REPO_ROOT), hook_config["custom"], wb.config, wb.metadata, str(tmp_path), "wheel")
    assert type(loaded_hook).__name__ == CustomBuildHook.__name__

    build_data: dict[str, Any] = {"build_hooks": tuple(hook_config), "dependencies": []}
    hook = CustomBuildHook(str(_REPO_ROOT), hook_config["custom"], wb.config, wb.metadata, str(tmp_path), "wheel")
    try:
        hook.initialize("standard", build_data)
        hook.initialize("standard", build_data)

        assert build_data["dependencies"] == ["librt>=0.17.0"]

        metadata = wb.config.core_metadata_constructor(wb.metadata, extra_dependencies=build_data["dependencies"])
        assert "\nRequires-Dist: librt>=0.17.0\n" in metadata
    finally:
        hook.finalize("standard", build_data, str(tmp_path / "out.whl"))


def test_pure_python_wheel_metadata_omits_unconditional_librt(monkeypatch: pytest.MonkeyPatch) -> None:
    """Pure-Python wheel builds leave build hooks disabled and omit unconditional librt METADATA."""
    monkeypatch.delenv("HATCH_BUILD_HOOKS_ENABLE", raising=False)
    monkeypatch.delenv("HATCH_BUILD_HOOK_ENABLE_MYPYC", raising=False)
    monkeypatch.delenv("HATCH_BUILD_HOOK_ENABLE_CUSTOM", raising=False)
    wb = WheelBuilder(str(_REPO_ROOT), plugin_manager=PluginManager())

    assert "mypyc" not in wb.config.hook_config
    assert "custom" not in wb.config.hook_config

    metadata = wb.config.core_metadata_constructor(wb.metadata, extra_dependencies=())
    assert "\nRequires-Dist: librt>=0.17.0\n" not in metadata


@pytest.mark.parametrize(
    ("target_name", "build_hooks"),
    [("wheel", ("custom",)), ("wheel", ()), ("sdist", ("custom", "mypyc")), ("sdist", ("mypyc",))],
)
def test_custom_build_hook_noop_without_wheel_and_mypyc(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, target_name: str, build_hooks: tuple[str, ...]
) -> None:
    """CustomBuildHook leaves dependencies untouched unless building a wheel with mypyc active."""
    monkeypatch.delenv("HATCH_BUILD_HOOKS_ENABLE", raising=False)
    wb = WheelBuilder(str(_REPO_ROOT), plugin_manager=PluginManager())
    hook = CustomBuildHook(
        str(_REPO_ROOT), {"path": "tools/hatch_build.py"}, wb.config, wb.metadata, str(tmp_path), target_name
    )

    build_data: dict[str, Any] = {"build_hooks": build_hooks, "dependencies": []}
    hook.initialize("standard", build_data)
    assert build_data["dependencies"] == []

    empty_build_data: dict[str, Any] = {"build_hooks": build_hooks}
    hook.initialize("standard", empty_build_data)
    assert "dependencies" not in empty_build_data


def test_mypyc_mypy_args_and_options() -> None:
    """MyPyC compiles with --follow-imports=silent, strip_asserts=true, and strict_dunder_typing off."""
    mypyc_hook: dict[str, Any] = _PYPROJECT_DATA["tool"]["hatch"]["build"]["targets"]["wheel"]["hooks"]["mypyc"]
    mypy_args: list[str] = mypyc_hook["mypy-args"]
    options: dict[str, Any] = mypyc_hook["options"]

    assert "--follow-imports=silent" in mypy_args
    assert "--follow-imports=skip" not in mypy_args
    assert options.get("strict_dunder_typing", False) is False
    assert options["strip_asserts"] is True
    assert options["multi_file"] is True
    assert options["opt_level"] == "3"


@pytest.mark.parametrize(
    ("module_path", "expected_status"),
    [
        ("sqlspec/utils/schema/_attrs.py", "compiled"),
        ("sqlspec/utils/schema/_coercers.py", "compiled"),
        ("sqlspec/utils/schema/_dataclass.py", "compiled"),
        ("sqlspec/utils/schema/_hydration.py", "compiled"),
        ("sqlspec/utils/schema/_msgspec.py", "compiled"),
        ("sqlspec/utils/schema/_numpy.py", "compiled"),
        ("sqlspec/utils/schema/_pydantic.py", "compiled"),
        ("sqlspec/utils/schema/__init__.py", "interpreted"),
        ("sqlspec/driver/_pool.py", "compiled"),
        ("sqlspec/driver/_wire.py", "compiled"),
        ("sqlspec/driver/_wire_arrow.py", "interpreted"),
        ("sqlspec/storage/_arrow_payload.py", "interpreted"),
        ("sqlspec/storage/_arrow_stream.py", "interpreted"),
        ("sqlspec/extensions/_web_common.py", "compiled"),
        ("sqlspec/extensions/_filter_providers.py", "compiled"),
        ("sqlspec/core/config_runtime.py", "compiled"),
    ],
)
def test_mypyc_inventory_and_schema_classifications(module_path: str, expected_status: str) -> None:
    """MyPyC inventory validates cleanly and classifies schema submodules and compiled helpers accurately."""
    assert validate_inventory(_REPO_ROOT) == []
    include_patterns, exclude_patterns = load_mypyc_patterns(_REPO_ROOT)
    assert classify_module(module_path, include_patterns, exclude_patterns) == expected_status


def test_bumpversion_tracks_static_metadata() -> None:
    """bump-my-version updates static sqlspec/__metadata__.py alongside pyproject.toml and uv.lock."""
    bumpversion_files: list[dict[str, Any]] = _PYPROJECT_DATA["tool"]["bumpversion"]["files"]
    metadata_entries = [entry for entry in bumpversion_files if entry.get("filename") == "sqlspec/__metadata__.py"]

    assert len(metadata_entries) == 1
    assert metadata_entries[0]["search"] == '__version__ = "{current_version}"'
    assert metadata_entries[0]["replace"] == '__version__ = "{new_version}"'


def test_sdist_includes_custom_build_hook_only() -> None:
    """Source distributions ship tools/hatch_build.py via force-include while excluding the rest of tools/."""
    sdist_config: dict[str, Any] = _PYPROJECT_DATA["tool"]["hatch"]["build"]["targets"]["sdist"]
    assert sdist_config["force-include"]["tools/hatch_build.py"] == "tools/hatch_build.py"

    sb = SdistBuilder(str(_REPO_ROOT), plugin_manager=PluginManager())
    included_paths = {f.distribution_path for f in sb.recurse_included_files()}

    assert "tools/hatch_build.py" in included_paths
    assert "tools/profiling.py" not in included_paths
    assert "hatch_build.py" not in included_paths


def test_patch_mypyc_misc_ops_replaces_three_arg_throw_once(tmp_path: Path) -> None:
    """patch_mypyc_misc_ops updates a copied misc_ops.c idempotently and skips forbidden roots."""
    original = (
        "        _m = PyObject_GetAttr(iter, mypyc_interned_str.throw_);\n"
        "        if (_m) {\n"
        "            _CPy_GetExcInfo(&type, &value, &traceback);\n"
        "            res = PyObject_CallFunctionObjArgs(_m, type, value, traceback, NULL);\n"
        "        }\n"
    )
    copy_path = tmp_path / "build" / "misc_ops.c"
    copy_path.parent.mkdir(parents=True)
    copy_path.write_text(original, encoding="utf-8")

    forbidden_dir = tmp_path / "site-packages" / "mypyc" / "lib-rt"
    forbidden_dir.mkdir(parents=True)
    forbidden_file = forbidden_dir / "misc_ops.c"
    forbidden_file.write_text(original, encoding="utf-8")

    assert patch_mypyc_misc_ops(forbidden_file, forbidden_root=forbidden_dir) is False
    assert forbidden_file.read_text(encoding="utf-8") == original

    assert patch_mypyc_misc_ops(copy_path, forbidden_root=forbidden_dir) is True
    patched = copy_path.read_text(encoding="utf-8")
    assert "PY_VERSION_HEX >= 0x030c0000" in patched
    assert "PyObject_CallOneArg(_m, value);" in patched
    assert patch_mypyc_misc_ops(copy_path, forbidden_root=forbidden_dir) is False


def test_custom_build_hook_installs_and_cleans_up_mypyc_shim(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """CustomBuildHook prepends a temporary PYTHONPATH shim during mypyc wheel builds and removes it on finalize."""
    monkeypatch.setenv("HATCH_BUILD_HOOKS_ENABLE", "1")
    monkeypatch.setenv("PYTHONPATH", "/existing/path")
    wb = WheelBuilder(str(_REPO_ROOT), plugin_manager=PluginManager())
    hook = CustomBuildHook(
        str(_REPO_ROOT), {"path": "tools/hatch_build.py"}, wb.config, wb.metadata, str(tmp_path), "wheel"
    )
    build_data: dict[str, Any] = {"build_hooks": ("custom", "mypyc"), "dependencies": []}

    hook.initialize("standard", build_data)
    active_pythonpath = os.environ["PYTHONPATH"]
    shim_entry = active_pythonpath.split(os.pathsep)[0]
    shim_dir = Path(shim_entry)
    assert active_pythonpath.endswith(f"{os.pathsep}/existing/path")
    assert (shim_dir / "sitecustomize.py").is_file()

    hook.initialize("standard", build_data)
    assert os.environ["PYTHONPATH"] == active_pythonpath

    hook.finalize("standard", build_data, str(tmp_path / "dist.whl"))
    assert os.environ["PYTHONPATH"] == "/existing/path"
    assert not shim_dir.exists()


def test_compiled_drivers_and_storage_avoid_record_batch_reader_from_batches() -> None:
    """Compiled adapter drivers, adapter cores, and storage modules must delegate RecordBatchReader.from_batches to interpreted helpers."""
    include_patterns, exclude_patterns = load_mypyc_patterns(_REPO_ROOT)
    violations: list[str] = []

    for module_path in list_sqlspec_modules(_REPO_ROOT):
        if classify_module(module_path, include_patterns, exclude_patterns) != "compiled":
            continue
        if not (
            module_path.endswith("/driver.py")
            or (module_path.startswith("sqlspec/adapters/") and module_path.endswith("/core.py"))
            or module_path.startswith("sqlspec/storage/")
        ):
            continue
        tree = ast.parse((_REPO_ROOT / module_path).read_text(encoding="utf-8"))
        violations.extend(
            f"{module_path}:{node.lineno}"
            for node in ast.walk(tree)
            if (
                isinstance(node, ast.Call)
                and isinstance(node.func, ast.Attribute)
                and node.func.attr == "from_batches"
                and isinstance(node.func.value, ast.Attribute)
                and node.func.value.attr == "RecordBatchReader"
            )
        )

    assert violations == []
