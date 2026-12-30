"""Lazy Rich console, prompt, and table helpers with plain-text fallbacks."""

import re
import sys
from typing import Any, ClassVar

__all__ = ("Confirm", "LazyConsole", "Prompt", "create_console", "create_table", "escape")

_RE_TAGS = re.compile(r"((\\*)\[([a-z#/@][^[]*?)])")
_RE_ESCAPE = re.compile(r"(\\*)(\[[a-z#/@][^[]*?])")


class _PlainTable:
    """Plain-text table fallback used when Rich is not installed."""

    __slots__ = ("_columns", "_rows", "_title")

    def __init__(self, title: str = "") -> None:
        self._title = title
        self._columns: list[tuple[str, str]] = []
        self._rows: list[list[str]] = []

    def add_column(self, header: str = "", *, style: str | None = None, justify: str = "left", **kwargs: Any) -> None:
        """Add a column definition to the plain-text table."""
        del style, kwargs
        self._columns.append((_strip_rich_markup(str(header)), justify))

    def add_row(self, *renderables: Any, **kwargs: Any) -> None:
        """Append a row of cell values to the plain-text table."""
        del kwargs
        self._rows.append([_strip_rich_markup(str(cell)) for cell in renderables])

    def __sqlspec_plain_render__(self) -> str:
        """Render the table with aligned columns and no wrapping or truncation."""
        if not self._columns and not self._rows:
            return self._title

        column_count = max([len(self._columns), *(len(row) for row in self._rows)], default=0)
        headers: list[str] = []
        justifies: list[str] = []
        for index in range(column_count):
            if index < len(self._columns):
                headers.append(self._columns[index][0])
                justifies.append(self._columns[index][1])
            else:
                headers.append("")
                justifies.append("left")

        widths = [len(header) for header in headers]
        for row in self._rows:
            for index, cell in enumerate(row):
                widths[index] = max(widths[index], len(cell))

        def _format_row(values: list[str]) -> str:
            cells: list[str] = []
            for index in range(column_count):
                text = values[index] if index < len(values) else ""
                width = widths[index]
                cells.append(text.rjust(width) if justifies[index] == "right" else text.ljust(width))
            return "  ".join(cells)

        lines: list[str] = []
        if self._title:
            lines.append(_strip_rich_markup(self._title))
        lines.append(_format_row(headers))
        lines.append("  ".join("-" * width for width in widths))
        lines.extend(_format_row(row) for row in self._rows)
        return "\n".join(lines)

    def __str__(self) -> str:
        return self.__sqlspec_plain_render__()


class _PlainConsole:
    """Plain stdout/stderr fallback used when Rich is not installed."""

    __slots__ = ("_stderr",)

    is_terminal: ClassVar[bool] = False

    def __init__(self, *, stderr: bool = False) -> None:
        self._stderr = stderr

    def print(self, *objects: Any, sep: str = " ", end: str = "\n", markup: bool = True, **kwargs: Any) -> None:
        """Write objects to stdout or stderr after stripping Rich markup."""
        del kwargs
        rendered: list[str] = []
        for obj in objects:
            plain_render = getattr(obj, "__sqlspec_plain_render__", None)
            if callable(plain_render):
                rendered.append(str(plain_render()))
            elif markup and isinstance(obj, str):
                rendered.append(_strip_rich_markup(obj))
            else:
                rendered.append(str(obj))
        stream = sys.stderr if self._stderr else sys.stdout
        stream.write(f"{sep.join(rendered)}{end}")
        stream.flush()

    def rule(self, title: Any = "", **kwargs: Any) -> None:
        """Write a non-empty section heading to stdout or stderr."""
        del kwargs
        cleaned = _strip_rich_markup(str(title)).strip() if title else ""
        if cleaned:
            stream = sys.stderr if self._stderr else sys.stdout
            stream.write(f"{cleaned}\n")
            stream.flush()


class LazyConsole:
    """Console proxy that defers importing Rich until first output."""

    __slots__ = ("_console", "_stderr", "print")

    def __init__(self, *, stderr: bool = False) -> None:
        self._console: Any = None
        self._stderr = stderr
        self.print = self._print

    @property
    def is_terminal(self) -> bool:
        """Whether the resolved console writes to an interactive terminal."""
        return bool(self._resolve().is_terminal)

    def rule(self, title: Any = "", **kwargs: Any) -> None:
        """Render a section heading through the resolved console."""
        self._resolve().rule(title, **kwargs)

    def __getattr__(self, name: str) -> Any:
        return getattr(self._resolve(), name)

    def _print(self, *args: Any, **kwargs: Any) -> None:
        self._resolve().print(*args, **kwargs)

    def _resolve(self) -> Any:
        if self._console is None:
            self._console = create_console(stderr=self._stderr)
        return self._console


class Confirm:
    """Lazy wrapper around ``rich.prompt.Confirm`` with an ``input()`` fallback."""

    __slots__ = ()

    @staticmethod
    def ask(prompt: Any = "", *, default: Any = ..., **kwargs: Any) -> bool:
        """Ask for a yes/no confirmation via Rich or standard input."""
        try:
            from rich.prompt import Confirm as RichConfirm  # noqa: TID251
        except ImportError:
            plain_prompt = _strip_rich_markup(str(prompt))
            resolved_default: bool | None = None if default is ... or default is None else bool(default)
            suffix = " [Y/n]: " if resolved_default is True else " [y/N]: " if resolved_default is False else " [y/n]: "
            while True:
                answer = input(f"{plain_prompt}{suffix}").strip().lower()
                if not answer and resolved_default is not None:
                    return resolved_default
                if answer in {"y", "yes"}:
                    return True
                if answer in {"n", "no"}:
                    return False
                sys.stdout.write("Please enter y or n.\n")
                sys.stdout.flush()
        return bool(RichConfirm.ask(prompt, default=default, **kwargs))


class Prompt:
    """Lazy wrapper around ``rich.prompt.Prompt`` with an ``input()`` fallback."""

    __slots__ = ()

    @staticmethod
    def ask(prompt: Any = "", *, default: Any = ..., **kwargs: Any) -> str:
        """Ask for a string value via Rich or standard input."""
        try:
            from rich.prompt import Prompt as RichPrompt  # noqa: TID251
        except ImportError:
            plain_prompt = _strip_rich_markup(str(prompt))
            resolved_default: Any = None if default is ... else default
            suffix = f" [{resolved_default}]: " if resolved_default is not None else ": "
            answer = input(f"{plain_prompt}{suffix}")
            if not answer and resolved_default is not None:
                return str(resolved_default)
            return answer
        return str(RichPrompt.ask(prompt, default=default, **kwargs))


def create_console(*, stderr: bool = False) -> Any:
    """Instantiate a Rich console when Rich is available, else a plain-text console."""
    try:
        from rich.console import Console  # noqa: TID251
    except ImportError:
        return _PlainConsole(stderr=stderr)
    return Console(stderr=stderr)


def create_table(title: str = "") -> Any:
    """Instantiate a Rich table when Rich is available, else a plain-text table."""
    try:
        from rich.table import Table  # noqa: TID251
    except ImportError:
        return _PlainTable(title=title)
    return Table(title=title)


def escape(markup: str) -> str:
    """Escape text so square brackets are not interpreted as Rich markup."""
    escaped = _RE_ESCAPE.sub(lambda match: f"{match.group(1)}{match.group(1)}\\{match.group(2)}", markup)
    if escaped.endswith("\\") and not escaped.endswith("\\\\"):
        return f"{escaped}\\"
    return escaped


def _strip_rich_markup(text: str) -> str:
    """Remove Rich markup tags while preserving escaped brackets and non-tag text."""
    parts: list[str] = []
    position = 0
    for match in _RE_TAGS.finditer(text):
        full_text, escapes, _tag_text = match.groups()
        start, end = match.span()
        if start > position:
            parts.append(text[position:start])
        if escapes:
            backslashes, is_escaped = divmod(len(escapes), 2)
            if backslashes:
                parts.append("\\" * backslashes)
            if is_escaped:
                parts.append(full_text[len(escapes) :])
        position = end
    if position < len(text):
        parts.append(text[position:])
    return "".join(parts)
