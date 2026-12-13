"""Hatchling build hook for compiled wheel runtime dependencies."""

from typing import Any, Final

from hatchling.builders.config import BuilderConfig
from hatchling.builders.hooks.plugin.interface import BuildHookInterface

__all__ = ("CustomBuildHook",)

_LIBRT_REQUIREMENT: Final[str] = "librt>=0.17.0"


class CustomBuildHook(BuildHookInterface[BuilderConfig]):
    """Inject runtime ``librt`` dependency metadata for MyPyC-compiled wheels."""

    def initialize(self, version: str, build_data: dict[str, Any]) -> None:
        """Append the ``librt`` runtime requirement when building a MyPyC wheel.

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
