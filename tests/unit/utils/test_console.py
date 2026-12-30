"""Unit tests for ``sqlspec.utils._console`` lazy Rich and plain-text fallbacks."""

import builtins
import subprocess
import sys
from pathlib import Path
from typing import Any

import pytest

import sqlspec
from sqlspec.utils import _console as console_mod
from sqlspec.utils._console import Confirm, LazyConsole, Prompt, _PlainConsole, _strip_rich_markup, create_table, escape

_REPO_ROOT = Path(sqlspec.__file__).resolve().parents[1]


def _block_rich(monkeypatch: pytest.MonkeyPatch) -> None:
    real_import = builtins.__import__

    def _guarded_import(name: str, *args: Any, **kwargs: Any) -> Any:
        if name == "rich" or name.startswith("rich."):
            raise ModuleNotFoundError(name)
        return real_import(name, *args, **kwargs)

    monkeypatch.setattr(builtins, "__import__", _guarded_import)


def test_importing_console_module_avoids_rich_and_click() -> None:
    """Importing sqlspec.utils._console does not import rich or click."""
    proc = subprocess.run(
        [
            sys.executable,
            "-c",
            (
                "import sys; sys.path.insert(0, "
                f"{str(_REPO_ROOT)!r}); "
                "import sqlspec.utils._console; "
                "loaded = [m for m in ('rich', 'rich_click', 'click') if m in sys.modules]; "
                "assert not loaded, loaded"
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("[green]ok[/]", "ok"),
        ("[bold red]Error[/bold red]: bad value", "Error: bad value"),
        ("[0001, 0002]", "[0001, 0002]"),
        ("[Preview Mode - No changes made]", "[Preview Mode - No changes made]"),
        (r"\[red]literal", "[red]literal"),
        (r"\\[red]text", r"\text"),
        (r"\\\[red]text", r"\[red]text"),
        ("plain text", "plain text"),
    ],
)
def test_strip_rich_markup_matches_rich_rules(raw: str, expected: str) -> None:
    """Plain markup stripping removes tags while keeping escaped brackets and non-tags."""
    assert _strip_rich_markup(raw) == expected


@pytest.mark.parametrize("sample", ["[tool.sqlspec]", "[red]boom[/]", r"\[escaped]", "trailing\\", "plain"])
def test_escape_round_trips_through_plain_and_rich(sample: str) -> None:
    """escape() preserves text identically in both plain fallback and Rich markup rendering."""
    from rich.markup import render  # noqa: TID251

    escaped = escape(sample)
    assert _strip_rich_markup(escaped) == render(escaped).plain
    if sample != "trailing\\":
        assert render(escaped).plain == sample


def test_plain_console_prints_to_active_streams_and_honors_options(capsys: pytest.CaptureFixture[str]) -> None:
    """_PlainConsole reads sys.stdout/sys.stderr dynamically and supports sep, end, markup, and rule."""
    out_console = _PlainConsole()
    err_console = _PlainConsole(stderr=True)
    assert out_console.is_terminal is False

    out_console.print("[green]a[/]", "[blue]b[/]", sep=":", end="!\n", style="bold", emoji=False, soft_wrap=True)
    out_console.print("[red]raw[/]", markup=False)
    out_console.rule("[yellow]Section[/]", align="left")
    out_console.rule("")
    err_console.print("[red]err[/]", highlight=False)

    captured = capsys.readouterr()
    assert captured.out == "a:b!\n[red]raw[/]\nSection\n"
    assert captured.err == "err\n"


def test_lazy_console_falls_back_when_rich_missing(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """LazyConsole resolves to _PlainConsole when Rich cannot be imported."""
    _block_rich(monkeypatch)
    lazy = LazyConsole()
    assert lazy.is_terminal is False
    lazy.print("[yellow]fallback[/]")
    assert capsys.readouterr().out == "fallback\n"


def test_plain_table_aligns_columns_and_preserves_long_cells(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """create_table() falls back to an aligned text table without wrapping or truncating cells."""
    _block_rich(monkeypatch)
    long_path = "migrations/" + ("a_very_long_segment_" * 5) + "0001_init.sql"
    table = create_table(title="Migration List")
    table.add_column("Order", style="cyan", justify="right")
    table.add_column("Path", style="green")
    table.add_row("1", "[dim]" + long_path + "[/]")
    table.add_row("12", "short.sql")

    console_mod.create_console().print(table)
    output = capsys.readouterr().out
    lines = output.strip().splitlines()

    assert lines[0] == "Migration List"
    assert long_path in output
    assert "[dim]" not in output
    assert lines[3].startswith("    1  ")
    assert lines[4].startswith("   12  ")


@pytest.mark.parametrize(
    ("inputs", "default", "expected", "expect_retry"),
    [
        (["y"], ..., True, False),
        (["YES"], ..., True, False),
        (["n"], ..., False, False),
        (["No"], ..., False, False),
        ([""], True, True, False),
        ([""], False, False, False),
        (["", "y"], ..., True, True),
        (["maybe", "yes"], ..., True, True),
    ],
)
def test_confirm_ask_without_rich(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    inputs: list[str],
    default: Any,
    expected: bool,
    expect_retry: bool,
) -> None:
    """Confirm.ask handles y/n, defaults, and retries without Rich."""
    _block_rich(monkeypatch)
    answers = iter(inputs)
    monkeypatch.setattr(builtins, "input", lambda _prompt: next(answers))

    result = Confirm.ask("[bold]Continue?[/]", default=default)

    assert result is expected
    captured = capsys.readouterr().out
    assert ("Please enter y or n." in captured) is expect_retry


@pytest.mark.parametrize("exc_cls", [EOFError, KeyboardInterrupt])
def test_confirm_ask_propagates_interrupts_without_rich(
    monkeypatch: pytest.MonkeyPatch, exc_cls: type[BaseException]
) -> None:
    """Confirm.ask lets EOFError and KeyboardInterrupt propagate without Rich."""
    _block_rich(monkeypatch)

    def _raise(_prompt: str) -> str:
        raise exc_cls()

    monkeypatch.setattr(builtins, "input", _raise)
    with pytest.raises(exc_cls):
        Confirm.ask("Continue?")


def test_prompt_ask_without_rich(monkeypatch: pytest.MonkeyPatch) -> None:
    """Prompt.ask returns entered text or the default value when input is empty."""
    _block_rich(monkeypatch)
    answers = iter(["", "custom message"])
    monkeypatch.setattr(builtins, "input", lambda _prompt: next(answers))

    assert Prompt.ask("[cyan]Message[/]", default="default message") == "default message"
    assert Prompt.ask("Message") == "custom message"
