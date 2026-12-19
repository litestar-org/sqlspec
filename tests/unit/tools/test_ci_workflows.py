"""Tests that the CI workflows and Makefile describe the same integration shards."""

import re
from pathlib import Path
from typing import Any

import pytest
import yaml  # type: ignore[import-untyped]

__all__ = (
    "test_called_build_workflow_uses_its_own_concurrency_group",
    "test_full_ci_builds_wheels_after_tests_pass",
    "test_only_backends_values_match_across_ci_and_makefile",
    "test_shard_targets_match_across_ci_and_makefile",
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_WORKFLOWS_DIR = _REPO_ROOT / ".github" / "workflows"
_SHARDS: tuple[str, ...] = ("postgres-cockroach", "mysql-mariadb", "oracle", "mssql-db2", "cloud-adbc-storage")
_ONLY_BACKENDS_RE = re.compile(r"--only-backends=([a-z0-9,]+)")

pytestmark = pytest.mark.repo_meta


@pytest.mark.parametrize("shard", _SHARDS)
def test_shard_targets_match_across_ci_and_makefile(shard: str) -> None:
    """Pull request CI, Full CI, and the make target for a shard run the same test paths."""
    pr_targets = _pr_ci_shard_targets()[shard]

    assert _full_ci_shard_targets()[shard] == pr_targets
    assert _makefile_shard_targets()[shard] == pr_targets


def test_only_backends_values_match_across_ci_and_makefile() -> None:
    """Every backend allow-list used by one runner is used by the other two."""
    pr_values = _only_backends_values(_WORKFLOWS_DIR / "ci.yml")

    assert pr_values
    assert _only_backends_values(_WORKFLOWS_DIR / "ci-full.yml") == pr_values
    assert _only_backends_values(_REPO_ROOT / "Makefile") == pr_values


def test_full_ci_builds_wheels_after_tests_pass() -> None:
    """Full CI calls the build workflow from the same commit and only after unit and integration jobs."""
    job = _load_workflow("ci-full.yml")["jobs"]["test-build"]

    assert job["needs"] == ["test-unit", "test-integration"]
    assert job["uses"].endswith("/.github/workflows/test-build.yml")
    assert "@" not in job["uses"]


def test_called_build_workflow_uses_its_own_concurrency_group() -> None:
    """The build workflow cannot share a concurrency group with the workflow that calls it."""
    caller_group = _load_workflow("ci-full.yml")["concurrency"]["group"]
    called_group = _load_workflow("test-build.yml")["concurrency"]["group"]

    assert called_group != caller_group
    assert called_group.startswith("test-build-")


def _load_workflow(name: str) -> dict[Any, Any]:
    loaded = yaml.safe_load((_WORKFLOWS_DIR / name).read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def _pr_ci_shard_targets() -> dict[str, list[str]]:
    scope_job = _load_workflow("ci.yml")["jobs"]["ci-scope"]
    script = next(str(step["run"]) for step in scope_job["steps"] if step.get("id") == "scope")
    matches = re.findall(r'shard: "([^"]+)",.*?pytest_targets: "([^"]+)"', script, flags=re.DOTALL)
    return {shard: targets.split() for shard, targets in matches}


def _full_ci_shard_targets() -> dict[str, list[str]]:
    include = _load_workflow("ci-full.yml")["jobs"]["test-integration"]["strategy"]["matrix"]["include"]
    return {entry["shard"]: str(entry["pytest_targets"]).split() for entry in include}


def _makefile_shard_targets() -> dict[str, list[str]]:
    text = (_REPO_ROOT / "Makefile").read_text(encoding="utf-8")
    matches = re.findall(r"^SHARD_([A-Z0-9_]+) := (.+)$", text, flags=re.MULTILINE)
    return {name.lower().replace("_", "-"): targets.split() for name, targets in matches}


def _only_backends_values(path: Path) -> frozenset[str]:
    return frozenset(_ONLY_BACKENDS_RE.findall(path.read_text(encoding="utf-8")))
