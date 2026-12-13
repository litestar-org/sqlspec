"""Hatchling build hook for compiled wheel runtime dependencies and MyPyC shims."""

import os
import shutil
import tempfile
from pathlib import Path
from typing import Any, Final

from hatchling.builders.config import BuilderConfig
from hatchling.builders.hooks.plugin.interface import BuildHookInterface

__all__ = ("CustomBuildHook", "patch_mypyc_misc_ops")

_LIBRT_REQUIREMENT: Final[str] = "librt>=0.17.0"
_LEGACY_YIELD_FROM_THROW: Final[str] = (
    "            res = PyObject_CallFunctionObjArgs(_m, type, value, traceback, NULL);"
)
_PATCHED_YIELD_FROM_THROW: Final[str] = """#if PY_VERSION_HEX >= 0x030c0000
            if (value != Py_None) {
                res = PyObject_CallOneArg(_m, value);
            } else {
                res = PyObject_CallFunctionObjArgs(_m, type, value, traceback, NULL);
            }
#else
            res = PyObject_CallFunctionObjArgs(_m, type, value, traceback, NULL);
#endif"""


def patch_mypyc_misc_ops(source_path: Path, *, forbidden_root: Path | None = None) -> bool:
    """Patch a copied MyPyC ``misc_ops.c`` to use single-argument ``throw(value)`` on Python 3.12+.

    Args:
        source_path: Path to a temporary build copy of ``misc_ops.c``.
        forbidden_root: Optional directory tree (such as installed ``mypyc/lib-rt``)
            that must never be modified in place.

    Returns:
        ``True`` when the file was updated, ``False`` otherwise.
    """
    if source_path.name != "misc_ops.c" or not source_path.is_file():
        return False

    resolved = source_path.resolve()
    if forbidden_root is not None and resolved.is_relative_to(forbidden_root.resolve()):
        return False

    content = resolved.read_text(encoding="utf-8")
    if "PY_VERSION_HEX >= 0x030c0000" in content or _LEGACY_YIELD_FROM_THROW not in content:
        return False

    resolved.write_text(content.replace(_LEGACY_YIELD_FROM_THROW, _PATCHED_YIELD_FROM_THROW, 1), encoding="utf-8")
    return True


def _build_sitecustomize_source() -> str:
    return f"""import importlib.util
import sys
from pathlib import Path

_THIS_DIR = str(Path(__file__).resolve().parent)
_LEGACY = {_LEGACY_YIELD_FROM_THROW!r}
_PATCHED = {_PATCHED_YIELD_FROM_THROW!r}


def _chain_existing_sitecustomize() -> None:
    original_path = list(sys.path)
    try:
        sys.path = [entry for entry in original_path if entry != _THIS_DIR]
        spec = importlib.util.find_spec("sitecustomize")
        if spec is not None and spec.loader is not None:
            module = importlib.util.module_from_spec(spec)
            spec.loader.exec_module(module)
    except Exception:
        pass
    finally:
        sys.path = original_path


def _patch_file(path: Path, forbidden_root: Path) -> None:
    if path.name != "misc_ops.c" or not path.is_file():
        return
    resolved = path.resolve()
    if resolved.is_relative_to(forbidden_root):
        return
    content = resolved.read_text(encoding="utf-8")
    if "PY_VERSION_HEX >= 0x030c0000" in content or _LEGACY not in content:
        return
    resolved.write_text(content.replace(_LEGACY, _PATCHED, 1), encoding="utf-8")


def _install_mypyc_wrapper() -> None:
    try:
        import mypyc.build as mypyc_build
    except Exception:
        return
    orig_mypycify = getattr(mypyc_build, "mypycify", None)
    if orig_mypycify is None or getattr(orig_mypycify, "_sqlspec_patched", False):
        return
    forbidden_root = Path(mypyc_build.include_dir()).resolve()

    def _wrapped_mypycify(*args: object, **kwargs: object) -> object:
        extensions = orig_mypycify(*args, **kwargs)
        for ext in extensions:
            for source in getattr(ext, "sources", ()):
                _patch_file(Path(str(source)), forbidden_root)
        return extensions

    _wrapped_mypycify._sqlspec_patched = True
    mypyc_build.mypycify = _wrapped_mypycify


_chain_existing_sitecustomize()
_install_mypyc_wrapper()
"""


class CustomBuildHook(BuildHookInterface[BuilderConfig]):
    """Inject ``librt`` metadata and patch temporary MyPyC runtime copies for compiled wheels."""

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self._shim_dir: Path | None = None
        self._previous_pythonpath: str | None = None
        self._shim_active: bool = False

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        """Append ``librt`` and activate the MyPyC runtime shim for compiled wheel builds.

        Args:
            version: Build version identifier passed by Hatchling.
            build_data: Mutable Hatchling build metadata dictionary for the artifact.
        """
        build_hooks = build_data.get("build_hooks") or ()
        if self.target_name != "wheel" or "mypyc" not in build_hooks:
            return

        dependencies = build_data.setdefault("dependencies", [])
        if _LIBRT_REQUIREMENT not in dependencies:
            dependencies.append(_LIBRT_REQUIREMENT)

        self._install_mypyc_runtime_shim()

    def finalize(self, version: str, build_data: dict[str, Any], artifact_path: str) -> None:
        """Remove the temporary MyPyC ``PYTHONPATH`` shim after building the wheel.

        Args:
            version: Build version identifier passed by Hatchling.
            build_data: Finalized Hatchling build metadata dictionary.
            artifact_path: Path to the built wheel artifact.
        """
        _ = (version, build_data, artifact_path)
        self._cleanup_mypyc_runtime_shim()

    def _install_mypyc_runtime_shim(self) -> None:
        if self._shim_active:
            return

        shim_dir = Path(tempfile.mkdtemp(prefix="sqlspec-mypyc-shim-"))
        (shim_dir / "sitecustomize.py").write_text(_build_sitecustomize_source(), encoding="utf-8")
        self._previous_pythonpath = os.environ.get("PYTHONPATH")
        os.environ["PYTHONPATH"] = (
            f"{shim_dir}{os.pathsep}{self._previous_pythonpath}" if self._previous_pythonpath else str(shim_dir)
        )
        self._shim_dir = shim_dir
        self._shim_active = True

    def _cleanup_mypyc_runtime_shim(self) -> None:
        if not self._shim_active:
            return

        if self._previous_pythonpath is None:
            os.environ.pop("PYTHONPATH", None)
        else:
            os.environ["PYTHONPATH"] = self._previous_pythonpath

        if self._shim_dir is not None:
            shutil.rmtree(self._shim_dir, ignore_errors=True)

        self._shim_dir = None
        self._previous_pythonpath = None
        self._shim_active = False
