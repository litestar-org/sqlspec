"""Unit tests for tools/scripts/bench_subsystems.py CLI checks and metadata."""

import importlib.machinery
import io
import json
import math
import subprocess
import sys
import tokenize
import types
from pathlib import Path
from typing import Any

import click
import pytest
from click.testing import CliRunner
from tools.scripts import bench_compare, bench_subsystems

__all__ = (
    "test_bench_subsystems_has_no_inline_comments",
    "test_detect_compiled_suffix_detection",
    "test_git_head_sha_handles_success_and_failures",
    "test_isolated_python_help_exits_zero",
    "test_load_hot_path_profiler_fallback_on_missing_tools_package",
    "test_require_ancestor_rejects_git_failure_modes",
    "test_require_ancestor_rejects_option_like_and_blank_without_spawning_git",
    "test_require_compiled_cli_enforcement",
    "test_run_benchmarks_includes_sqlite_and_query_builder_workloads",
    "test_verify_ancestor_valid_passes_end_of_options_and_timeout",
    "test_write_json_results_metadata_schema",
)

_REPO_ROOT = Path(__file__).resolve().parents[3]
_SCRIPT_PATH = _REPO_ROOT / "tools" / "scripts" / "bench_subsystems.py"
_ALLOWED_COMMENT_PREFIXES = ("# type: ignore", "# pyright: ignore", "# noqa", "# pragma: no cover")


@pytest.mark.parametrize("ancestor_ref", ["HEAD", "parent"])
def test_verify_ancestor_valid_passes_end_of_options_and_timeout(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, ancestor_ref: str
) -> None:
    """Valid ancestors pass and invoke git with --end-of-options before the ref and a finite timeout."""
    commit_cmd = (
        "git",
        "-c",
        "user.name=Test User",
        "-c",
        "user.email=test@example.com",
        "-c",
        "commit.gpgsign=false",
        "commit",
        "-q",
        "--allow-empty",
        "-m",
    )
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    subprocess.run([*commit_cmd, "initial"], cwd=tmp_path, check=True)
    ancestor = "HEAD"
    if ancestor_ref == "parent":
        ancestor = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=tmp_path, check=True, capture_output=True, text=True
        ).stdout.strip()
        subprocess.run([*commit_cmd, "second"], cwd=tmp_path, check=True)

    real_run = subprocess.run
    captured_calls: list[tuple[list[str], dict[str, Any]]] = []

    def recording_run(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
        captured_calls.append((list(cmd), dict(kwargs)))
        return real_run(cmd, *args, **kwargs)

    monkeypatch.setattr(bench_subsystems.subprocess, "run", recording_run)

    bench_subsystems._verify_ancestor(ancestor, tmp_path)

    assert len(captured_calls) == 1
    cmd, kwargs = captured_calls[0]
    assert "--end-of-options" in cmd
    eoo_index = cmd.index("--end-of-options")
    assert cmd[eoo_index + 1] == ancestor
    assert cmd[eoo_index + 2] == "HEAD"
    timeout_val = kwargs.get("timeout")
    assert isinstance(timeout_val, (int, float))
    assert math.isfinite(timeout_val)
    assert timeout_val > 0


@pytest.mark.parametrize("bad_ancestor", ["", "   ", "--all", "-h", " --help"])
@pytest.mark.parametrize("with_json_output", [False, True])
def test_require_ancestor_rejects_option_like_and_blank_without_spawning_git(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, bad_ancestor: str, with_json_output: bool
) -> None:
    """Blank or option-like ancestor strings raise ClickException without spawning git or temp DBs."""

    def fail_run(*args: Any, **kwargs: Any) -> Any:
        msg = "subprocess.run must not be called for invalid ancestor arguments"
        raise AssertionError(msg)

    def fail_db() -> Path:
        msg = "_make_temp_db must not be called when --require-ancestor fails"
        raise AssertionError(msg)

    def fail_benchmarks(*args: Any, **kwargs: Any) -> Any:
        msg = "run_benchmarks must not be called when --require-ancestor fails"
        raise AssertionError(msg)

    monkeypatch.setattr(bench_subsystems.subprocess, "run", fail_run)
    monkeypatch.setattr(bench_subsystems, "_make_temp_db", fail_db)
    monkeypatch.setattr(bench_subsystems, "run_benchmarks", fail_benchmarks)

    with pytest.raises(click.ClickException):
        bench_subsystems._verify_ancestor(bad_ancestor, _REPO_ROOT)

    args = ["--require-ancestor", bad_ancestor]
    if with_json_output:
        args.extend(["--json-output", str(tmp_path / "out.json")])

    runner = CliRunner()
    result = runner.invoke(bench_subsystems.main, args)

    assert result.exit_code == 1
    assert "--require-ancestor" in result.output


@pytest.mark.parametrize("mode", ["non_ancestor", "unknown_ref", "timeout", "missing_git"])
@pytest.mark.parametrize("with_json_output", [False, True])
def test_require_ancestor_rejects_git_failure_modes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, mode: str, with_json_output: bool
) -> None:
    """Git non-ancestor, unknown ref, timeout, and missing executable all fail before benchmark setup."""

    def fail_db() -> Path:
        msg = "_make_temp_db must not be called when --require-ancestor fails"
        raise AssertionError(msg)

    def fail_benchmarks(*args: Any, **kwargs: Any) -> Any:
        msg = "run_benchmarks must not be called when --require-ancestor fails"
        raise AssertionError(msg)

    monkeypatch.setattr(bench_subsystems, "_make_temp_db", fail_db)
    monkeypatch.setattr(bench_subsystems, "run_benchmarks", fail_benchmarks)

    ancestor_arg = "HEAD"
    if mode == "unknown_ref":
        ancestor_arg = "0000000000000000000000000000000000000000"
    elif mode == "non_ancestor":

        def fake_non_ancestor(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, returncode=1, stdout="", stderr="")

        monkeypatch.setattr(bench_subsystems.subprocess, "run", fake_non_ancestor)
    elif mode == "timeout":

        def fake_timeout(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            raise subprocess.TimeoutExpired(cmd=cmd, timeout=10.0)

        monkeypatch.setattr(bench_subsystems.subprocess, "run", fake_timeout)
    elif mode == "missing_git":
        monkeypatch.setattr(bench_subsystems.shutil, "which", lambda _name: None)

    args = ["--require-ancestor", ancestor_arg]
    if with_json_output:
        args.extend(["--json-output", str(tmp_path / "out.json")])

    runner = CliRunner()
    result = runner.invoke(bench_subsystems.main, args)

    assert result.exit_code == 1


@pytest.mark.parametrize("mode", ["valid", "timeout", "os_error", "missing_git", "nonzero"])
def test_git_head_sha_handles_success_and_failures(monkeypatch: pytest.MonkeyPatch, mode: str) -> None:
    """_git_head_sha returns a short SHA on success and None on timeout, missing git, or error."""
    if mode == "valid":
        sha = bench_subsystems._git_head_sha(_REPO_ROOT)
        assert isinstance(sha, str)
        assert len(sha) >= 7
        return

    if mode == "timeout":

        def fake_timeout(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            raise subprocess.TimeoutExpired(cmd=cmd, timeout=10.0)

        monkeypatch.setattr(bench_subsystems.subprocess, "run", fake_timeout)
    elif mode == "os_error":

        def fake_os_error(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            msg = "git spawn failed"
            raise OSError(msg)

        monkeypatch.setattr(bench_subsystems.subprocess, "run", fake_os_error)
    elif mode == "missing_git":
        monkeypatch.setattr(bench_subsystems.shutil, "which", lambda _name: None)
    elif mode == "nonzero":

        def fake_nonzero(cmd: list[str], *args: Any, **kwargs: Any) -> subprocess.CompletedProcess[str]:
            return subprocess.CompletedProcess(cmd, returncode=128, stdout="", stderr="fatal")

        monkeypatch.setattr(bench_subsystems.subprocess, "run", fake_nonzero)

    assert bench_subsystems._git_head_sha(_REPO_ROOT) is None


def test_isolated_python_help_exits_zero() -> None:
    """Running bench_subsystems.py under python -I succeeds without tools on sys.path."""
    proc = subprocess.run(
        [sys.executable, "-I", str(_SCRIPT_PATH), "--help"],
        cwd=_REPO_ROOT,
        check=False,
        capture_output=True,
        text=True,
        timeout=15.0,
    )

    assert proc.returncode == 0, proc.stderr
    assert "--require-compiled" in proc.stdout
    assert "--require-ancestor" in proc.stdout


def test_load_hot_path_profiler_fallback_on_missing_tools_package(monkeypatch: pytest.MonkeyPatch) -> None:
    """_load_hot_path_profiler falls back to importlib.util when tools.profiling raises ModuleNotFoundError."""
    monkeypatch.setitem(sys.modules, "tools.profiling", None)
    monkeypatch.delitem(sys.modules, "_sqlspec_tools_profiling", raising=False)

    profiler_cls = bench_subsystems._load_hot_path_profiler()

    assert profiler_cls.__name__ == "HotPathProfiler"
    with profiler_cls() as profiler:
        assert hasattr(profiler, "print_report")


@pytest.mark.parametrize(
    ("module_file", "expected"),
    [
        ("/tmp/sqlspec/core/statement.py", False),
        (None, False),
        (f"/tmp/sqlspec/core/statement{importlib.machinery.EXTENSION_SUFFIXES[0]}", True),
    ],
)
def test_detect_compiled_suffix_detection(
    monkeypatch: pytest.MonkeyPatch, module_file: str | None, expected: bool
) -> None:
    """_detect_compiled checks sqlspec.core.statement.__file__ against extension suffixes."""
    fake_module = types.SimpleNamespace(__file__=module_file)
    monkeypatch.setitem(sys.modules, "sqlspec.core.statement", fake_module)

    assert bench_subsystems._detect_compiled() is expected


@pytest.mark.parametrize("compiled", [False, True])
@pytest.mark.parametrize("with_json_output", [False, True])
def test_require_compiled_cli_enforcement(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, compiled: bool, with_json_output: bool
) -> None:
    """--require-compiled fails before DB setup for interpreted builds and succeeds for compiled builds."""
    monkeypatch.setattr(bench_subsystems, "_detect_compiled", lambda: compiled)

    output_file = tmp_path / "subsystems.json"
    args = ["--require-compiled", "--require-ancestor", "HEAD", "--iterations", "1", "--warmup", "0"]
    if with_json_output:
        args.extend(["--json-output", str(output_file)])

    if not compiled:

        def fail_db() -> Path:
            msg = "_make_temp_db must not be called when --require-compiled fails"
            raise AssertionError(msg)

        def fail_benchmarks(*call_args: Any, **call_kwargs: Any) -> Any:
            msg = "run_benchmarks must not be called when --require-compiled fails"
            raise AssertionError(msg)

        monkeypatch.setattr(bench_subsystems, "_make_temp_db", fail_db)
        monkeypatch.setattr(bench_subsystems, "run_benchmarks", fail_benchmarks)

        result = CliRunner().invoke(bench_subsystems.main, args)

        assert result.exit_code == 1
        assert "mypyc-compiled" in result.output
        assert not output_file.exists()
        return

    fake_results = [
        {
            "name": "stub_case",
            "time_per_op_us": 1.25,
            "ops_per_sec": 800_000.0,
            "total_time": 0.00125,
            "iterations": 1,
            "description": "Stub case",
        }
    ]
    monkeypatch.setattr(bench_subsystems, "run_benchmarks", lambda *_a, **_kw: fake_results)
    monkeypatch.setattr(bench_subsystems, "print_results_table", lambda _r: None)

    result = CliRunner().invoke(bench_subsystems.main, args)

    assert result.exit_code == 0, result.output
    if with_json_output:
        payload = json.loads(output_file.read_text(encoding="utf-8"))
        assert payload["metadata"]["mypyc_compiled"] is True
        assert isinstance(payload["metadata"]["git_sha"], str)
        assert len(payload["metadata"]["git_sha"]) >= 7
        assert payload["included_cases"] == ["stub_case"]


@pytest.mark.parametrize(("mypyc_compiled", "git_sha"), [(True, "5f3b7057"), (False, None)])
def test_write_json_results_metadata_schema(tmp_path: Path, mypyc_compiled: bool, git_sha: str | None) -> None:
    """_write_json_results records mypyc_compiled and git_sha alongside existing metadata keys."""
    output_path = tmp_path / "results.json"
    sample_results = [
        {
            "name": "compile_cached",
            "time_per_op_us": 2.5,
            "ops_per_sec": 400_000.0,
            "total_time": 0.025,
            "iterations": 100,
            "description": "Cached compile",
        }
    ]

    bench_subsystems._write_json_results(
        sample_results,
        output_path,
        iterations=100,
        warmup=10,
        profile=False,
        mypyc_compiled=mypyc_compiled,
        git_sha=git_sha,
    )

    payload = json.loads(output_path.read_text(encoding="utf-8"))
    metadata = payload["metadata"]
    assert metadata["iterations"] == 100
    assert metadata["warmup"] == 10
    assert metadata["profile"] is False
    assert isinstance(metadata["timestamp"], str)
    assert metadata["mypyc_compiled"] is mypyc_compiled
    assert metadata["git_sha"] == git_sha
    environment = metadata["environment"]
    assert isinstance(environment, dict)
    assert set(bench_compare.STRICT_ENVIRONMENT_KEYS).issubset(environment.keys())
    assert isinstance(environment["python_version"], str)
    assert isinstance(environment["platform"], str)
    assert environment["cpu_count"] is None or isinstance(environment["cpu_count"], int)
    assert isinstance(environment["packages"], dict)
    assert environment["sqlglot_version"] == environment["packages"]["sqlglot"]
    assert isinstance(environment["driver_versions"]["sqlite3"], str)
    assert payload["included_cases"] == ["compile_cached"]
    assert payload["results"] == sample_results


@pytest.mark.repo_meta
def test_bench_subsystems_has_no_inline_comments() -> None:
    """tools/scripts/bench_subsystems.py contains zero non-directive inline # comments."""
    source = _SCRIPT_PATH.read_text(encoding="utf-8")
    disallowed = [
        (token.start[0], token.string)
        for token in tokenize.generate_tokens(io.StringIO(source).readline)
        if token.type == tokenize.COMMENT and not token.string.lstrip().startswith(_ALLOWED_COMMENT_PREFIXES)
    ]

    assert disallowed == []


def test_run_benchmarks_includes_sqlite_and_query_builder_workloads(tmp_path: Path) -> None:
    """run_benchmarks covers SqliteDriver raw SQL, QueryBuilder select_one, execute_many, and provide_session."""
    db_path = tmp_path / "bench.db"
    bench_subsystems._setup_test_table(db_path)

    results = bench_subsystems.run_benchmarks(db_path, iterations=2, warmup=1)
    names = {result["name"] for result in results}

    assert "SqliteDriver: select_one() raw SQL (warm)" in names
    assert "SqliteDriver: select_one(sql.select()) (warm)" in names
    assert "SqliteDriver: execute_many() 100 rows (warm)" in names
    assert "SqliteConfig: provide_session() + select_one() (warm)" in names
    for result in results:
        assert result["iterations"] >= 1
        assert result["time_per_op_us"] >= 0.0
