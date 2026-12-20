"""Tests that the CI workflows, Makefile, and pyproject.toml maintain CI gate invariants."""

import re
import tomllib
from pathlib import Path
from typing import Any

import pytest
import yaml  # type: ignore[import-untyped]

__all__ = (
    "test_called_build_workflow_uses_its_own_concurrency_group",
    "test_canary_coverage_enforces_real_floors_and_matches_embedded_shard",
    "test_canary_mypyc_runs_compiled_unit_and_containerless_adbc_suites",
    "test_full_ci_builds_wheels_after_tests_pass",
    "test_full_ci_includes_non_blocking_free_threaded_314t_job",
    "test_local_wheel_installs_bypass_uv_cache",
    "test_only_backends_values_match_across_ci_and_makefile",
    "test_pyproject_enables_progressive_mypy_and_xdist_coverage_safety",
    "test_shard_targets_match_across_ci_and_makefile",
    "test_workflows_do_not_reference_anyio_plugin",
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_WORKFLOWS_DIR = _REPO_ROOT / ".github" / "workflows"
_WORKFLOW_NAMES: tuple[str, ...] = tuple(sorted(path.name for path in _WORKFLOWS_DIR.glob("*.yml")))
_LOCAL_WHEEL_WORKFLOWS: frozenset[str] = frozenset({"ci.yml", "publish.yml", "test-build.yml"})
_SHARDS: tuple[str, ...] = ("postgres-cockroach", "mysql-mariadb", "oracle", "mssql-db2", "cloud-adbc-storage")
_ONLY_BACKENDS_RE = re.compile(r"--only-backends=([a-z0-9,]+)")
_COV_FAIL_UNDER_RE = re.compile(r"--cov-fail-under=(\d+(?:\.\d+)?)")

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


def test_canary_mypyc_runs_compiled_unit_and_containerless_adbc_suites() -> None:
    """canary-mypyc verifies compiled unit suites and containerless embedded integration suites without ADBC skip flags."""
    steps = _load_workflow("ci.yml")["jobs"]["canary-mypyc"]["steps"]
    combined_run = "\n".join(str(step.get("run", "")) for step in steps)

    assert "EXTENSION_SUFFIXES" in combined_run
    assert "tests/unit/core/test_compiler.py" in combined_run
    assert "tests/unit/core/test_cache.py" in combined_run
    assert "tests/unit/driver/test_wire.py" in combined_run
    assert "tests/unit/builder/test_ddl_builder.py" in combined_run
    assert "tests/unit/docs" in combined_run
    assert '-m "not repo_meta"' in combined_run
    assert "tests/integration/adapters/sqlite" in combined_run
    assert "tests/integration/adapters/duckdb" in combined_run
    assert "tests/integration/adapters/adbc" in combined_run
    assert "tests/integration/cli" in combined_run
    assert "tests/integration/builder" in combined_run
    assert "tests/integration/migrations" in combined_run
    assert "--only-backends=sqlite,duckdb" in combined_run
    assert "--run-compiled-adbc" not in combined_run


def test_canary_coverage_enforces_real_floors_and_matches_embedded_shard() -> None:
    """Canary unit and embedded steps enforce non-zero coverage floors and cover SHARD_EMBEDDED."""
    canary_steps = _load_workflow("ci.yml")["jobs"]["test-canary"]["steps"]
    unit_step = next(step for step in canary_steps if step.get("id") == "pytest-unit")
    embedded_step = next(step for step in canary_steps if step.get("id") == "pytest-embedded")

    unit_run = str(unit_step["run"])
    embedded_run = str(embedded_step["run"])
    unit_floor_match = _COV_FAIL_UNDER_RE.search(unit_run)
    embedded_floor_match = _COV_FAIL_UNDER_RE.search(embedded_run)

    assert unit_floor_match is not None
    assert float(unit_floor_match.group(1)) > 0.0
    assert embedded_floor_match is not None
    assert float(embedded_floor_match.group(1)) >= 85.0

    embedded_targets = _makefile_shard_targets()["embedded"]
    for target in embedded_targets:
        assert target in embedded_run

    full_ci_embedded_step = next(
        step for step in _load_workflow("ci-full.yml")["jobs"]["test-unit"]["steps"] if "embedded" in str(step["name"])
    )
    for target in embedded_targets:
        assert target in str(full_ci_embedded_step["run"])

    combined_canary_run = "\n".join(str(step.get("run", "")) for step in canary_steps)
    assert "line-rate" in combined_canary_run
    assert "branch-rate" in combined_canary_run


def test_full_ci_includes_non_blocking_free_threaded_314t_job() -> None:
    """Full CI includes a non-blocking 3.14t free-threading job running with PYTHON_GIL=0."""
    job = _load_workflow("ci-full.yml")["jobs"]["test-free-threaded"]

    assert job["continue-on-error"] is True
    steps = job["steps"]
    combined_run = "\n".join(str(step.get("run", "")) for step in steps)
    gil_envs = [step.get("env", {}).get("PYTHON_GIL") for step in steps if isinstance(step.get("env"), dict)]

    assert "3.14t" in combined_run
    assert "editables" in combined_run
    assert "--only-binary :all:" in combined_run
    assert "tests/unit/core/test_free_threading.py" in combined_run
    assert "0" in gil_envs


def test_pyproject_enables_progressive_mypy_and_xdist_coverage_safety() -> None:
    """pyproject.toml enforces progressive mypy on _contracts/_shared and safe xdist coverage combining."""
    data = tomllib.loads((_REPO_ROOT / "pyproject.toml").read_text(encoding="utf-8"))

    cov_run = data["tool"]["coverage"]["run"]
    assert cov_run["branch"] is True
    assert cov_run["parallel"] is True
    assert cov_run["sigterm"] is True
    assert set(cov_run["concurrency"]) == {"multiprocessing", "thread"}

    overrides: list[dict[str, Any]] = data["tool"]["mypy"]["overrides"]
    contract_override = next(
        entry
        for entry in overrides
        if isinstance(entry.get("module"), list)
        and "tests.unit.adapters._contracts.*" in entry["module"]
        and "tests.integration.adapters._shared.*" in entry["module"]
    )
    assert contract_override["disallow_untyped_defs"] is True
    assert contract_override["warn_unused_ignores"] is True
    enabled_codes = {code.strip() for code in str(contract_override["enable_error_code"]).split(",")}
    assert {"no-untyped-def", "return-value", "unused-ignore"}.issubset(enabled_codes)


@pytest.mark.parametrize("workflow_name", _WORKFLOW_NAMES)
def test_local_wheel_installs_bypass_uv_cache(workflow_name: str) -> None:
    """Local --find-links wheel installs pass --no-cache so cached wheels at the same version are never reused."""
    install_lines = _find_links_install_lines(_WORKFLOWS_DIR / workflow_name)
    if workflow_name in _LOCAL_WHEEL_WORKFLOWS:
        assert install_lines
    assert [line for line in install_lines if "--no-cache" not in line.split()] == []


def test_workflows_do_not_reference_anyio_plugin() -> None:
    """CI workflows do not pass -p anyio or reference pytest-anyio."""
    for workflow_name in ("ci.yml", "ci-full.yml"):
        text = (_WORKFLOWS_DIR / workflow_name).read_text(encoding="utf-8")
        assert "-p anyio" not in text
        assert "pytest-anyio" not in text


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


def _find_links_install_lines(path: Path) -> list[str]:
    text = path.read_text(encoding="utf-8").replace("\\\n", " ")
    return [line.strip() for line in text.splitlines() if "uv pip install" in line and "--find-links" in line]
