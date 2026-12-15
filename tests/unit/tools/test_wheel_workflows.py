"""Unit tests verifying 3-OS PGO/LTO and MyPyC wheel workflow contracts."""

import re
from pathlib import Path
from typing import Any, cast

import pytest
import yaml  # type: ignore[import-untyped]

__all__ = (
    "test_cibw_linux_pgo_and_lto_contract",
    "test_cibw_macos_pgo_and_thinlto_contract",
    "test_cibw_os_flags_identical_across_workflows",
    "test_cibw_windows_ltcg_and_before_test_contract",
    "test_pgo_validate_three_os_matrix_and_windows_guards",
    "test_wheel_install_steps_isolate_runtime_mypyc",
    "test_wheel_workflows_defer_macos_until_linux_and_windows_pass",
    "test_workflow_security_pinning_and_permissions",
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_WORKFLOWS_DIR = _REPO_ROOT / ".github" / "workflows"
_SHA_PIN_RE = re.compile(r"^[^@\s]+@[0-9a-f]{40}$")

_WHEEL_WORKFLOW_JOBS: tuple[tuple[str, str], ...] = (
    ("publish.yml", "build-wheels-canary"),
    ("publish.yml", "build-wheels-mypyc"),
    ("publish.yml", "build-wheels-mypyc-macos"),
    ("test-build.yml", "build-wheels-canary"),
    ("test-build.yml", "build-wheels-mypyc"),
    ("test-build.yml", "build-wheels-mypyc-macos"),
    ("pgo-validate.yml", "validate-pgo"),
)

_FOLDED_WHEEL_TEST_WORKFLOWS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("publish.yml", ("build-wheels-canary", "build-wheels-mypyc", "build-wheels-mypyc-macos")),
    ("test-build.yml", ("build-wheels-canary", "build-wheels-mypyc", "build-wheels-mypyc-macos")),
)


@pytest.mark.parametrize(("workflow_name", "job_id"), _WHEEL_WORKFLOW_JOBS)
def test_cibw_linux_pgo_and_lto_contract(workflow_name: str, job_id: str) -> None:
    """Linux cibuildwheel PGO builds clean dirs, clear flags on pip installs, and enable hidden visibility and no-plt."""
    workflow = _load_workflow(workflow_name)
    env = _get_cibw_env(workflow, job_id)

    before_linux = str(env["CIBW_BEFORE_BUILD_LINUX"])
    env_linux = str(env["CIBW_ENVIRONMENT_LINUX"])

    assert (
        'CFLAGS="" LDFLAGS="" pip install --require-hashes -r "{project}/.build-requirements/build.txt"' in before_linux
    )
    assert (
        'CFLAGS="" LDFLAGS="" pip install --require-hashes -r "{project}/.build-requirements/pgo.txt"' in before_linux
    )
    assert 'rm -rf "$PGO_DIR" "$BUILD_DIR"' in before_linux
    assert 'mkdir -p "$PGO_DIR" "$BUILD_DIR"' in before_linux
    assert "-fvisibility=hidden" in before_linux
    assert "-fno-plt" in before_linux
    assert "-fprofile-generate=$PGO_DIR" in before_linux
    assert 'LDFLAGS="-Wl,-Bsymbolic-functions"' in before_linux
    assert "HATCH_BUILD_HOOKS_ENABLE=1" in before_linux
    assert 'HATCH_MYPYC_BUILD_DIR="$BUILD_DIR"' in before_linux
    assert 'PYTHONSAFEPATH=1 python "{project}/tools/scripts/pgo_training.py" --strict' in before_linux
    assert "find \"$PGO_DIR\" -name '*.gcda'" in before_linux
    assert 'rm -rf "$BUILD_DIR/build" "$BUILD_DIR/tmp"' in before_linux

    assert "HATCH_BUILD_HOOKS_ENABLE=1" in env_linux
    assert "HATCH_MYPYC_BUILD_DIR=/tmp/sqlspec-mypyc-build" in env_linux
    assert "-fvisibility=hidden" in env_linux
    assert "-fno-plt" in env_linux
    assert "-flto=auto" in env_linux
    assert "-fprofile-use=/tmp/sqlspec-pgo" in env_linux
    assert "-fprofile-partial-training" in env_linux
    assert "-fprofile-correction" in env_linux
    assert "-Wno-error=missing-profile" in env_linux
    assert "-Wno-error=coverage-mismatch" in env_linux
    assert 'LDFLAGS="-Wl,-Bsymbolic-functions -flto=auto"' in env_linux


@pytest.mark.parametrize(("workflow_name", "job_id"), _WHEEL_WORKFLOW_JOBS)
def test_cibw_macos_pgo_and_thinlto_contract(workflow_name: str, job_id: str) -> None:
    """macOS cibuildwheel runs 3-stage Clang PGO, verifies profraw files before merge, and links with ThinLTO dead_strip."""
    workflow = _load_workflow(workflow_name)
    env = _get_cibw_env(workflow, job_id)

    before_macos = str(env["CIBW_BEFORE_BUILD_MACOS"])
    env_macos = str(env["CIBW_ENVIRONMENT_MACOS"])

    assert (
        'CFLAGS="" LDFLAGS="" pip install --require-hashes -r "{project}/.build-requirements/build.txt"' in before_macos
    )
    assert (
        'CFLAGS="" LDFLAGS="" pip install --require-hashes -r "{project}/.build-requirements/pgo.txt"' in before_macos
    )
    assert 'rm -rf "$PGO_DIR" "$BUILD_DIR"' in before_macos
    assert 'mkdir -p "$PGO_DIR" "$BUILD_DIR"' in before_macos
    assert "-fvisibility=hidden" in before_macos
    assert "-fprofile-instr-generate=$PGO_DIR/default_%m_%p.profraw" in before_macos
    assert 'LDFLAGS="-fprofile-instr-generate"' in before_macos
    assert "HATCH_BUILD_HOOKS_ENABLE=1" in before_macos
    assert 'HATCH_MYPYC_BUILD_DIR="$BUILD_DIR"' in before_macos
    assert 'LLVM_PROFILE_FILE="$PGO_DIR/default_%m_%p.profraw"' in before_macos
    assert 'pgo_training.py" --strict' in before_macos

    profraw_check = 'test -n "$(find "$PGO_DIR" -name \'*.profraw\' -print -quit)"'
    profdata_merge = 'xcrun llvm-profdata merge -output="$PGO_DIR/default.profdata" "$PGO_DIR"/*.profraw'
    assert profraw_check in before_macos
    assert profdata_merge in before_macos
    assert before_macos.index(profraw_check) < before_macos.index(profdata_merge)
    assert 'rm -rf "$BUILD_DIR/build" "$BUILD_DIR/tmp"' in before_macos

    assert "HATCH_BUILD_HOOKS_ENABLE=1" in env_macos
    assert "HATCH_MYPYC_BUILD_DIR=/tmp/sqlspec-mypyc-build" in env_macos
    assert "-fvisibility=hidden" in env_macos
    assert "-flto=thin" in env_macos
    assert "-fprofile-instr-use=/tmp/sqlspec-pgo/default.profdata" in env_macos
    assert "-Wno-profile-instr-unprofiled" in env_macos
    assert "-Wno-profile-instr-out-of-date" in env_macos
    assert "-Wl,-dead_strip" in env_macos


@pytest.mark.parametrize(("workflow_name", "job_id"), _WHEEL_WORKFLOW_JOBS)
def test_cibw_windows_ltcg_and_before_test_contract(workflow_name: str, job_id: str) -> None:
    """Windows configures build.txt pre-install and MSVC /GL + /LTCG, and CIBW_BEFORE_TEST installs runtime-mypyc."""
    workflow = _load_workflow(workflow_name)
    env = _get_cibw_env(workflow, job_id)

    before_windows = str(env.get("CIBW_BEFORE_BUILD_WINDOWS") or env.get("CIBW_BEFORE_BUILD") or "")
    env_windows = str(env["CIBW_ENVIRONMENT_WINDOWS"])
    before_test = str(env["CIBW_BEFORE_TEST"])

    assert "--require-hashes" in before_windows
    assert "{project}/.build-requirements/build.txt" in before_windows
    assert "HATCH_BUILD_HOOKS_ENABLE=1" in env_windows
    assert "HATCH_MYPYC_BUILD_DIR=C:/b" in env_windows
    assert '_CL_="/GL /wd9025"' in env_windows
    assert 'LINK="/LTCG"' in env_windows

    assert "--require-hashes" in before_test
    assert "{project}/.build-requirements/runtime.txt" in before_test
    assert "{project}/.build-requirements/runtime-mypyc.txt" in before_test
    assert "{project}/.build-requirements/test.txt" in before_test


def test_cibw_os_flags_identical_across_workflows() -> None:
    """All three wheel workflows share identical Linux, macOS, Windows, and test cibuildwheel contracts."""
    shared_keys = (
        "CIBW_BEFORE_BUILD",
        "CIBW_BEFORE_BUILD_LINUX",
        "CIBW_ENVIRONMENT_LINUX",
        "CIBW_BEFORE_BUILD_MACOS",
        "CIBW_ENVIRONMENT_MACOS",
        "CIBW_ENVIRONMENT_WINDOWS",
        "CIBW_BEFORE_TEST",
        "CIBW_TEST_COMMAND",
    )
    envs = [_get_cibw_env(_load_workflow(name), job_id) for name, job_id in _WHEEL_WORKFLOW_JOBS]
    baseline = envs[0]
    for key in shared_keys:
        for env in envs[1:]:
            assert env[key] == baseline[key], f"Mismatch for {key}"


def test_pgo_validate_three_os_matrix_and_windows_guards() -> None:
    """pgo-validate.yml runs on Linux, macOS, and Windows with Defender exclusions, build.txt, and bash wheel listing."""
    workflow = _load_workflow("pgo-validate.yml")
    job = workflow["jobs"]["validate-pgo"]

    assert job["runs-on"] == "${{ matrix.os }}"
    assert job["timeout-minutes"] == 120
    assert job["strategy"]["fail-fast"] is False
    assert job["strategy"]["matrix"]["os"] == ["ubuntu-latest", "macos-latest", "windows-latest"]

    export_step = _get_step(job, "Export hashed requirements from uv.lock")
    assert "--profile runtime-mypyc" in str(export_step["run"])

    defender_step = _get_step(job, "Pre-warm Windows Defender exclusions")
    assert defender_step.get("if") == "matrix.os == 'windows-latest'"
    assert defender_step.get("shell") == "pwsh"
    assert "Add-MpPreference" in str(defender_step["run"])
    assert "C:\\b" in str(defender_step["run"])

    build_env = _get_cibw_env(workflow, "validate-pgo")
    assert build_env["CIBW_ARCHS_LINUX"] == "x86_64"
    assert build_env["CIBW_ARCHS_MACOS"] == "arm64"
    assert build_env["CIBW_ARCHS_WINDOWS"] == "AMD64"
    before_windows = str(build_env.get("CIBW_BEFORE_BUILD_WINDOWS") or build_env.get("CIBW_BEFORE_BUILD") or "")
    assert "{project}/.build-requirements/build.txt" in before_windows

    list_step = _get_step(job, "List built wheels")
    assert list_step.get("shell") == "bash"
    assert "ls -la wheelhouse/" in str(list_step["run"])


@pytest.mark.parametrize(("workflow_name", "mypyc_job_ids"), _FOLDED_WHEEL_TEST_WORKFLOWS)
def test_wheel_install_steps_isolate_runtime_mypyc(workflow_name: str, mypyc_job_ids: tuple[str, ...]) -> None:
    """Folded wheel verification installs runtime-mypyc.txt only for MyPyC wheels, never pure-Python wheels."""
    workflow = _load_workflow(workflow_name)
    assert "test-wheels" not in workflow["jobs"]

    standard_job = workflow["jobs"]["build-wheels-standard"]
    standard_export = _get_step(standard_job, "Export hashed requirements from uv.lock")
    assert "--profile runtime" in str(standard_export["run"])
    assert "runtime-mypyc" not in str(standard_export["run"])

    standard_step = _get_step(standard_job, "Test standard wheel installation")
    standard_run = str(standard_step["run"])
    assert ".build-requirements/runtime.txt" in standard_run
    assert "runtime-mypyc.txt" not in standard_run
    assert "librt" not in standard_run

    for job_id in mypyc_job_ids:
        mypyc_job = workflow["jobs"][job_id]
        export_step = _get_step(mypyc_job, "Export hashed requirements from uv.lock")
        export_run = str(export_step["run"])
        assert "--all" in export_run or "--profile runtime-mypyc" in export_run

        mypyc_step = _get_step(mypyc_job, "Test mypyc wheel installation")
        mypyc_run = str(mypyc_step["run"])
        assert ".build-requirements/runtime.txt" in mypyc_run
        assert ".build-requirements/runtime-mypyc.txt" in mypyc_run


@pytest.mark.parametrize("workflow_name", ("publish.yml", "test-build.yml"))
def test_wheel_workflows_defer_macos_until_linux_and_windows_pass(workflow_name: str) -> None:
    """MyPyC workflows build Linux canary first, non-macOS second, and macOS last."""
    workflow = _load_workflow(workflow_name)
    jobs = workflow["jobs"]

    canary = jobs["build-wheels-canary"]
    assert canary["runs-on"] == "ubuntu-latest"
    assert "strategy" not in canary
    assert "build-source" in canary["needs"]
    assert "build-wheels-standard" in canary["needs"]

    stage2 = jobs["build-wheels-mypyc"]
    assert "build-wheels-canary" in stage2["needs"]
    if workflow_name == "publish.yml":
        assert stage2["strategy"]["fail-fast"] is True
        assert stage2["strategy"]["matrix"]["os"] == ["ubuntu-latest", "ubuntu-24.04-arm", "windows-latest"]
        assert stage2["strategy"]["matrix"]["exclude"] == [{"os": "ubuntu-latest", "python-version": "3.14"}]
    else:
        assert stage2["runs-on"] == "windows-latest"

    macos = jobs["build-wheels-mypyc-macos"]
    assert macos["runs-on"] == "macos-latest"
    assert "build-wheels-canary" in macos["needs"]
    assert "build-wheels-mypyc" in macos["needs"]
    if workflow_name == "publish.yml":
        assert macos["strategy"]["fail-fast"] is True
        assert macos["strategy"]["max-parallel"] == 2
        assert macos["strategy"]["matrix"]["python-version"] == ["3.14", "3.11", "3.12", "3.13", "3.15"]

    full_ci = _load_workflow("ci-full.yml")
    assert full_ci["jobs"]["test-build"]["needs"] == ["test-unit", "test-integration"]


@pytest.mark.parametrize(("workflow_name", "_job_id"), _WHEEL_WORKFLOW_JOBS)
def test_workflow_security_pinning_and_permissions(workflow_name: str, _job_id: str) -> None:
    """Wheel workflows preserve contents: read permissions, 40-char SHA action pins, and persist-credentials: false."""
    workflow = _load_workflow(workflow_name)
    assert workflow.get("permissions") == {"contents": "read"}

    for job in workflow["jobs"].values():
        for step in job.get("steps", ()):
            uses = step.get("uses")
            if not isinstance(uses, str):
                continue
            assert _SHA_PIN_RE.match(uses), f"Unpinned action {uses!r} in {workflow_name}"
            if uses.startswith("actions/checkout@"):
                assert step.get("with", {}).get("persist-credentials") is False


def _load_workflow(name: str) -> dict[str, Any]:
    path = _WORKFLOWS_DIR / name
    loaded = yaml.safe_load(path.read_text(encoding="utf-8"))
    assert isinstance(loaded, dict)
    return loaded


def _get_step(job: dict[str, Any], step_name: str) -> dict[str, Any]:
    for step in job["steps"]:
        if isinstance(step, dict) and step.get("name") == step_name:
            return cast("dict[str, Any]", step)
    msg = f"Step {step_name!r} not found"
    raise AssertionError(msg)


def _get_cibw_env(workflow: dict[str, Any], job_id: str) -> dict[str, Any]:
    job = workflow["jobs"][job_id]
    for step in job["steps"]:
        if not isinstance(step, dict):
            continue
        run_cmd = str(step.get("run", ""))
        if "cibuildwheel" in run_cmd and isinstance(step.get("env"), dict):
            return cast("dict[str, Any]", step["env"])
    msg = f"cibuildwheel step not found in job {job_id!r}"
    raise AssertionError(msg)
