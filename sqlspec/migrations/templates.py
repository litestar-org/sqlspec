"""Migration template rendering and configuration utilities."""

import re
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Final

from sqlspec.exceptions import SQLSpecError, with_cause

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

__all__ = (
    "MigrationTemplateProfile",
    "MigrationTemplateSettings",
    "PythonTemplateDefinition",
    "SQLTemplateDefinition",
    "TemplateDescriptionHints",
    "TemplateValidationError",
    "build_template_settings",
    "escape_python_docstring",
    "sanitize_header_field",
)


class TemplateValidationError(SQLSpecError):
    """Raised when a migration template definition is invalid."""


@dataclass(slots=True)
class TemplateDescriptionHints:
    """Hints for extracting descriptions from rendered templates."""

    sql_keys: "tuple[str, ...]" = ("Description",)
    python_keys: "tuple[str, ...]" = ("Description",)


@dataclass(slots=True)
class SQLTemplateDefinition:
    """SQL migration template fragments."""

    header: str
    metadata: "list[str]" = field(default_factory=list)
    body: str = ""
    description_keys: "tuple[str, ...]" = ("Description",)

    def render(
        self,
        context: "Mapping[str, str]",
        *,
        up_sql: "str | Sequence[str] | None" = None,
        down_sql: "str | Sequence[str] | None" = None,
    ) -> str:
        """Render the SQL template using the supplied context."""

        sanitized_context = {key: sanitize_header_field(value) for key, value in context.items()}
        rendered_lines: list[str] = [_format_template(self.header, sanitized_context, "SQL")]
        rendered_lines.extend(_format_template(line, sanitized_context, "SQL") for line in self.metadata if line)
        if up_sql is not None or down_sql is not None:
            version = sanitized_context.get("version", "")
            up_statements = _normalize_sql_statements(up_sql)
            down_statements = _normalize_sql_statements(down_sql)
            body_lines: list[str] = [f"-- name: migrate-{version}-up"]
            if up_statements:
                body_lines.append("\n\n".join(up_statements))
            if down_statements:
                body_lines.extend(("", f"-- name: migrate-{version}-down", "\n\n".join(down_statements)))
            rendered_lines.extend(("", "\n".join(body_lines)))
        else:
            rendered_lines.extend(("", _format_template(self.body, sanitized_context, "SQL")))
        return "\n".join(_normalize_newlines(rendered_lines)).rstrip() + "\n"


@dataclass(slots=True)
class PythonTemplateDefinition:
    """Python migration template fragments."""

    docstring: str
    body: str
    imports: "list[str]" = field(default_factory=list)
    description_keys: "tuple[str, ...]" = ("Description",)

    def render(
        self,
        context: "Mapping[str, str]",
        *,
        up_sql: "str | Sequence[str] | None" = None,
        down_sql: "str | Sequence[str] | None" = None,
    ) -> str:
        """Render the Python template using the supplied context."""

        sanitized_context = {key: sanitize_header_field(value) for key, value in context.items()}
        docstring_content = escape_python_docstring(_format_template(self.docstring, sanitized_context, "Python"))
        docstring_block = f'"""{docstring_content}"""'
        rendered_lines: list[str] = [docstring_block, ""]
        rendered_lines.extend(self.imports)
        if self.imports:
            rendered_lines.append("")
        if up_sql is not None or down_sql is not None:
            up_statements = _normalize_sql_statements(up_sql)
            down_statements = _normalize_sql_statements(down_sql)
            py_lines: list[str] = [
                "def up(context: object | None = None) -> str | Iterable[str]:",
                '    """Apply the migration (upgrade)."""',
                "    return [",
            ]
            py_lines.extend(f"        {stmt!r}," for stmt in up_statements)
            py_lines.extend([
                "    ]",
                "",
                "def down(context: object | None = None) -> str | Iterable[str] | None:",
                '    """Reverse the migration."""',
            ])
            if down_statements:
                py_lines.append("    return [")
                py_lines.extend(f"        {stmt!r}," for stmt in down_statements)
                py_lines.append("    ]")
            else:
                py_lines.append("    return None")
            rendered_lines.append("\n".join(py_lines))
        else:
            rendered_lines.append(_format_template(self.body, sanitized_context, "Python"))
        return "\n".join(_normalize_newlines(rendered_lines)).rstrip() + "\n"


@dataclass(slots=True)
class MigrationTemplateProfile:
    """Concrete template profile selected via configuration."""

    name: str
    title: str
    sql: "SQLTemplateDefinition"
    python: "PythonTemplateDefinition"


@dataclass(slots=True)
class MigrationTemplateSettings:
    """Resolved template configuration for a migration command context."""

    default_format: str
    profile: "MigrationTemplateProfile"

    @property
    def description_hints(self) -> "TemplateDescriptionHints":
        """Expose description extraction hints derived from the active profile."""

        return TemplateDescriptionHints(
            sql_keys=self.profile.sql.description_keys, python_keys=self.profile.python.description_keys
        )

    def resolve_format(self, requested: str | None) -> str:
        """Resolve the effective file format to render."""

        format_choice = (requested or self.default_format or "sql").lower()
        if format_choice not in {"sql", "py"}:
            msg = f"Unsupported migration format '{format_choice}'"
            raise TemplateValidationError(msg)
        return format_choice


def build_template_settings(migration_config: dict[str, Any] | None) -> "MigrationTemplateSettings":
    """Build template settings from migration configuration."""

    config = migration_config or {}
    templates_config = config.get("templates") or {}
    default_format = str(config.get("default_format") or "sql").lower()
    if default_format not in {"sql", "py"}:
        default_format = "sql"
    title = str(config.get("title") or templates_config.get("title") or _DEFAULT_TITLE)
    sql_definition = _build_sql_definition(templates_config.get("sql"))
    python_definition = _build_python_definition(templates_config.get("py"))
    profile = MigrationTemplateProfile(name="default", title=title, sql=sql_definition, python=python_definition)
    return MigrationTemplateSettings(default_format=default_format, profile=profile)


def sanitize_header_field(value: str) -> str:
    """Fold control characters and line separators so comment header fields stay single-line.

    Removes NUL bytes and replaces every run of C0/C1 control characters, line separators, and
    paragraph separators with one space. The result is always one line under ``str.splitlines()``.

    Args:
        value: Raw header field text.

    Returns:
        The single-line, stripped field text.
    """
    return _HEADER_UNSAFE_PATTERN.sub(" ", value.replace("\x00", "")).strip()


def escape_python_docstring(text: str) -> str:
    """Escape backslashes and triple double-quotes inside a triple-quoted Python docstring."""
    cleaned = text.replace("\x00", "").replace("\\", "\\\\").replace('"""', '\\"\\"\\"')
    if cleaned.endswith('"'):
        preceding_backslashes = len(cleaned) - 1 - len(cleaned[:-1].rstrip("\\"))
        if preceding_backslashes % 2 == 0:
            return f'{cleaned[:-1]}\\"'
    return cleaned


def _build_sql_definition(overrides: Any) -> "SQLTemplateDefinition":
    if overrides is None:
        return _DEFAULT_SQL_TEMPLATE
    if not isinstance(overrides, dict):
        msg = "SQL template override must be a mapping"
        raise TemplateValidationError(msg)
    header = str(overrides.get("header") or _DEFAULT_SQL_TEMPLATE.header)
    metadata = _coerce_string_list(overrides.get("metadata"), _DEFAULT_SQL_TEMPLATE.metadata)
    body = str(overrides.get("body") or _DEFAULT_SQL_TEMPLATE.body)
    description = _coerce_string_list(overrides.get("description_key"), list(_DEFAULT_SQL_TEMPLATE.description_keys))
    description_keys = tuple(description) if description else _DEFAULT_SQL_TEMPLATE.description_keys
    return SQLTemplateDefinition(header=header, metadata=metadata, body=body, description_keys=description_keys)


def _build_python_definition(overrides: Any) -> "PythonTemplateDefinition":
    if overrides is None:
        return _DEFAULT_PY_TEMPLATE
    if not isinstance(overrides, dict):
        msg = "Python template override must be a mapping"
        raise TemplateValidationError(msg)
    docstring = str(overrides.get("docstring") or _DEFAULT_PY_TEMPLATE.docstring)
    body = str(overrides.get("body") or _DEFAULT_PY_TEMPLATE.body)
    imports = _coerce_string_list(overrides.get("imports"), _DEFAULT_PY_TEMPLATE.imports)
    description = _coerce_string_list(overrides.get("description_key"), list(_DEFAULT_PY_TEMPLATE.description_keys))
    description_keys = tuple(description) if description else _DEFAULT_PY_TEMPLATE.description_keys
    return PythonTemplateDefinition(docstring=docstring, body=body, imports=imports, description_keys=description_keys)


def _coerce_string_list(value: Any, default: "list[str]") -> "list[str]":
    if value is None:
        return list(default)
    if isinstance(value, str):
        return [line for line in value.splitlines() if line]
    if isinstance(value, (list, tuple)):
        return [str(item) for item in value if str(item)]
    msg = "Template list override must be a string or list"
    raise TemplateValidationError(msg)


def _normalize_newlines(lines: "list[str]") -> "list[str]":
    normalized: list[str] = [line.rstrip("\r") for line in lines]
    return normalized


def _normalize_sql_statements(statements: "str | Sequence[str] | None") -> "list[str]":
    if statements is None:
        return []
    if isinstance(statements, str):
        stripped = statements.strip()
        return [stripped] if stripped else []
    return [item.strip() for item in statements if item and item.strip()]


def _format_template(template: str, context: "Mapping[str, str]", template_kind: str) -> str:
    try:
        return template.format_map(context)
    except KeyError as exc:  # pragma: no cover
        missing = str(exc).strip("'")
        msg = f"Missing template variable '{missing}' in {template_kind} template"
        raise with_cause(TemplateValidationError(msg), exc) from exc
    except ValueError as exc:  # pragma: no cover
        msg = f"Invalid {template_kind} template fragment: {exc}"
        raise with_cause(TemplateValidationError(msg), exc) from exc


_HEADER_UNSAFE_PATTERN: Final[re.Pattern[str]] = re.compile("[\x01-\x1f\x7f-\x9f\u2028\u2029]+")
_DEFAULT_TITLE: Final = "SQLSpec Migration"

_DEFAULT_SQL_TEMPLATE: Final = SQLTemplateDefinition(
    header="-- {title}",
    metadata=[
        "-- Version: {version}",
        "-- Description: {description}",
        "-- Created: {created_at}",
        "-- Author: {author}",
    ],
    body=(
        "-- name: migrate-{version}-up\n"
        "CREATE TABLE placeholder (\n"
        "    id INTEGER PRIMARY KEY\n"
        ");\n\n"
        "-- name: migrate-{version}-down\n"
        "DROP TABLE placeholder;"
    ),
)

_DEFAULT_PY_TEMPLATE: Final = PythonTemplateDefinition(
    docstring=(
        "{title} - {message}\n"
        "Description: {description}\n"
        "Version: {version}\n"
        "Created: {created_at}\n"
        "Author: {author}\n\n"
        "Replace 'def' with 'async def' if you need awaitables. The optional"
        " context argument receives the SQLSpec migration context when provided."
    ),
    imports=["from collections.abc import Iterable"],
    body=(
        "def up(context: object | None = None) -> str | Iterable[str]:\n"
        '    """Apply the migration (upgrade)."""\n'
        '    return """\n'
        "    CREATE TABLE example (\n"
        "        id INTEGER PRIMARY KEY,\n"
        "        name TEXT NOT NULL\n"
        "    );\n"
        '    """\n\n'
        "def down(context: object | None = None) -> str | Iterable[str]:\n"
        '    """Reverse the migration."""\n'
        '    return "DROP TABLE example;"'
    ),
)
