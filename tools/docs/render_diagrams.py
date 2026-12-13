"""Pure-Python generator for theme-aware light and dark SQLSpec SVG architecture diagrams."""

import argparse
import html
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Final, Literal

__all__ = ("DIAGRAM_NAMES", "main", "render_all_diagrams", "render_diagram", "sync_diagrams")

ThemeName = Literal["light", "dark"]
AccentName = Literal["blue", "indigo", "gold", "emerald"]

DIAGRAM_NAMES: Final[tuple[str, ...]] = (
    "parameter-pipeline",
    "execution-architecture",
    "cache-fast-path",
    "arrow-storage-flow",
    "request-tenant-lifecycle",
    "sql-files-composition",
    "adk-events-architecture",
)

_SANS_FONT: Final[str] = "Inter, system-ui, -apple-system, sans-serif"
_MONO_FONT: Final[str] = "JetBrains Mono, ui-monospace, monospace"
_LONG_TITLE_CHARS: Final[int] = 24
_MED_TITLE_CHARS: Final[int] = 18
_WIDE_CARD_THRESHOLD: Final[int] = 220
_MED_CARD_THRESHOLD: Final[int] = 210
_NARROW_CARD_THRESHOLD: Final[int] = 190
_LONG_CODE_CHARS: Final[int] = 24
_MED_CODE_CHARS: Final[int] = 22
_COMPACT_CARD_HEIGHT: Final[int] = 96
_FIVE_NODE_PIPELINE_COUNT: Final[int] = 5


@dataclass(frozen=True, slots=True)
class _ThemePalette:
    """Color tokens aligned with docs/stylesheets/extra.css light and dark themes."""

    canvas: str
    surface: str
    border: str
    text: str
    muted: str
    arrow: str
    blue_fg: str
    blue_bg: str
    indigo_fg: str
    indigo_bg: str
    gold_fg: str
    gold_bg: str
    emerald_fg: str
    emerald_bg: str

    def accent_pair(self, accent: AccentName) -> tuple[str, str]:
        """Return (foreground, tint_background) hex colors for an accent token."""
        mapping: dict[AccentName, tuple[str, str]] = {
            "blue": (self.blue_fg, self.blue_bg),
            "indigo": (self.indigo_fg, self.indigo_bg),
            "gold": (self.gold_fg, self.gold_bg),
            "emerald": (self.emerald_fg, self.emerald_bg),
        }
        return mapping[accent]


@dataclass(frozen=True, slots=True)
class _DiagramNode:
    """Single card node rendered inside a diagram layout."""

    title: str
    subtitle: str
    code_line: str
    detail_line: str
    accent: AccentName


@dataclass(frozen=True, slots=True)
class _PipelineSpec:
    """Configuration for a horizontal single-row pipeline diagram."""

    aria_label: str
    title: str
    width: int
    height: int
    banner: str | None
    footer: str | None
    nodes: tuple[_DiagramNode, ...]
    bidirectional: bool = False


@dataclass(frozen=True, slots=True)
class _TrackSpec:
    """Configuration for one horizontal track inside a dual-track diagram."""

    label: str
    accent: AccentName
    nodes: tuple[_DiagramNode, ...]


@dataclass(frozen=True, slots=True)
class _DualTrackSpec:
    """Configuration for a two-row comparison or split-architecture diagram."""

    aria_label: str
    title: str
    width: int
    height: int
    footer: str | None
    top_track: _TrackSpec
    bottom_track: _TrackSpec


@dataclass(frozen=True, slots=True)
class _FaninSpec:
    """Configuration for a two-to-one-to-one fan-in composition diagram."""

    aria_label: str
    title: str
    width: int
    height: int
    footer: str | None
    top_input: _DiagramNode
    bottom_input: _DiagramNode
    middle_node: _DiagramNode
    output_node: _DiagramNode


_LIGHT_PALETTE: Final[_ThemePalette] = _ThemePalette(
    canvas="#ffffff",
    surface="#f8fafc",
    border="#cbd5e1",
    text="#0f172a",
    muted="#475569",
    arrow="#64748b",
    blue_fg="#1d4ed8",
    blue_bg="#eff6ff",
    indigo_fg="#4338ca",
    indigo_bg="#eef2ff",
    gold_fg="#b45309",
    gold_bg="#fffbeb",
    emerald_fg="#047857",
    emerald_bg="#ecfdf5",
)

_DARK_PALETTE: Final[_ThemePalette] = _ThemePalette(
    canvas="#0f172a",
    surface="#1e293b",
    border="#334155",
    text="#f1f5f9",
    muted="#94a3b8",
    arrow="#94a3b8",
    blue_fg="#60a5fa",
    blue_bg="#172554",
    indigo_fg="#818cf8",
    indigo_bg="#1e1b4b",
    gold_fg="#fbbf24",
    gold_bg="#451a03",
    emerald_fg="#34d399",
    emerald_bg="#064e3b",
)

_PALETTES: Final[dict[ThemeName, _ThemePalette]] = {"light": _LIGHT_PALETTE, "dark": _DARK_PALETTE}

_PIPELINE_SPECS: Final[dict[str, _PipelineSpec]] = {
    "parameter-pipeline": _PipelineSpec(
        aria_label="SQLSpec 4-stage parameter compilation and dialect conversion pipeline",
        title="Parameter Compilation & Dialect Conversion Pipeline",
        width=980,
        height=260,
        banner="Input SQL: SELECT * FROM users WHERE name = :name AND status = :status",
        footer="String literals ('strings'), -- comments, and ::casts stay untouched; bound args stay separated from SQL.",
        nodes=(
            _DiagramNode(
                title="1. Parse Parameters",
                subtitle="ParameterValidator lexer",
                code_line="tokens: :name, :status",
                detail_line="Skips strings, casts, comments",
                accent="blue",
            ),
            _DiagramNode(
                title="2. SQLGlot-Compatible",
                subtitle="Canonical placeholders",
                code_line="%s / ? / $1 -> :param",
                detail_line="Normalized for SQLGlot parser",
                accent="indigo",
            ),
            _DiagramNode(
                title="3. Normalize & Filter (SQLGlot)",
                subtitle="parse_one + StatementFilter",
                code_line="... LIMIT :limit OFFSET :offset",
                detail_line="AST transpile + filters",
                accent="gold",
            ),
            _DiagramNode(
                title="4. Apply Parameter Transforms",
                subtitle="Target style + coercion",
                code_line="$1 | ? | %s | :1 | @name",
                detail_line="+ coerced bound args",
                accent="emerald",
            ),
        ),
    ),
    "execution-architecture": _PipelineSpec(
        aria_label="SQLSpec query execution and compilation pipeline",
        title="SQLSpec Compilation & Execution Architecture",
        width=960,
        height=220,
        banner=None,
        footer="Every execution flows through SQLProcessor, driver-native session pools, and typed result mapping.",
        nodes=(
            _DiagramNode(
                title="Inputs",
                subtitle="Raw SQL / Builder / .sql",
                code_line="sql.select(...) / .sql",
                detail_line="Optional bound parameters",
                accent="blue",
            ),
            _DiagramNode(
                title="Compile & Cache",
                subtitle="SQLProcessor pipeline",
                code_line="StatementCacheHolder",
                detail_line="AST + placeholder plan",
                accent="indigo",
            ),
            _DiagramNode(
                title="Sync / Async Driver",
                subtitle="27 Database Adapters",
                code_line="provide_session()",
                detail_line="Pooling + transactions",
                accent="gold",
            ),
            _DiagramNode(
                title="Results",
                subtitle="Typed Rows & Arrow",
                code_line="SQLResult / ArrowResult",
                detail_line="msgspec / Pydantic / Arrow",
                accent="emerald",
            ),
        ),
    ),
    "arrow-storage-flow": _PipelineSpec(
        aria_label="Apache Arrow and object storage bidirectional pipeline",
        title="Apache Arrow & Object Storage Data Flow",
        width=940,
        height=220,
        banner=None,
        footer="Stream columnar batches between databases, StorageRegistry backends, and analytics frames.",
        bidirectional=True,
        nodes=(
            _DiagramNode(
                title="Database",
                subtitle="Native ADBC / DuckDB",
                code_line="select_to_arrow()",
                detail_line="Or row-to-Arrow fallback",
                accent="blue",
            ),
            _DiagramNode(
                title="Arrow RecordBatch",
                subtitle="PyArrow Table / Stream",
                code_line="load_from_arrow()",
                detail_line="Zero-copy columnar buffer",
                accent="indigo",
            ),
            _DiagramNode(
                title="StorageRegistry",
                subtitle="local / obstore / fsspec",
                code_line="read_arrow / write_arrow",
                detail_line="Sync & async pipelines",
                accent="gold",
            ),
            _DiagramNode(
                title="Frames & Files",
                subtitle="Polars / Pandas",
                code_line="Parquet / JSONL / IPC",
                detail_line="S3, GCS, Azure, local",
                accent="emerald",
            ),
        ),
    ),
    "request-tenant-lifecycle": _PipelineSpec(
        aria_label="Request-scoped multi-tenant connection lease lifecycle",
        title="Request-Scoped Tenant Isolation Lifecycle",
        width=980,
        height=220,
        banner=None,
        footer="Connections are leased per request, isolated at the database session boundary, and verified on checkin.",
        nodes=(
            _DiagramNode(
                title="HTTP Request",
                subtitle="Web framework route",
                code_line="X-Tenant-ID / JWT",
                detail_line="Middleware entry",
                accent="blue",
            ),
            _DiagramNode(
                title="Auth Lookup",
                subtitle="Unscoped pool read",
                code_line="bypass_tenant()",
                detail_line="Resolve tenant slug",
                accent="indigo",
            ),
            _DiagramNode(
                title="Tenant Lease",
                subtitle="Checkout + session set",
                code_line="SET LOCAL / USE",
                detail_line="Request-scoped lease",
                accent="gold",
            ),
            _DiagramNode(
                title="Isolated SQL",
                subtitle="Queries + Commit",
                code_line="Scoped execution",
                detail_line="Zero cross-tenant leak",
                accent="emerald",
            ),
            _DiagramNode(
                title="Reset & Checkin",
                subtitle="Verified cleanup",
                code_line="RESET ALL / rollback",
                detail_line="Return clean conn",
                accent="blue",
            ),
        ),
    ),
}

_DUAL_TRACK_SPECS: Final[dict[str, _DualTrackSpec]] = {
    "cache-fast-path": _DualTrackSpec(
        aria_label="Statement cache miss compilation path versus cache hit fast path",
        title="Statement & Parameter Cache Fast Path",
        width=920,
        height=260,
        footer="Repeat calls skip parameter extraction and SQLGlot AST parsing via per-driver MRU/LRU keys.",
        top_track=_TrackSpec(
            label="First Call (Cache Miss)",
            accent="gold",
            nodes=(
                _DiagramNode(
                    title="Parse Parameters",
                    subtitle="Extract placeholders",
                    code_line="ParameterValidator",
                    detail_line="Miss on cache key",
                    accent="blue",
                ),
                _DiagramNode(
                    title="SQLGlot AST + Filters",
                    subtitle="Parse & transform",
                    code_line="parse_one() + filter",
                    detail_line="Dialect rewrite",
                    accent="indigo",
                ),
                _DiagramNode(
                    title="StatementCacheHolder",
                    subtitle="Store compiled plan",
                    code_line="cache.put(key, plan)",
                    detail_line="Bounded LRU/MRU",
                    accent="gold",
                ),
                _DiagramNode(
                    title="Execute Cursor",
                    subtitle="Driver execution",
                    code_line="cursor.execute()",
                    detail_line="Return SQLResult",
                    accent="emerald",
                ),
            ),
        ),
        bottom_track=_TrackSpec(
            label="Repeat Call (Cache Hit)",
            accent="emerald",
            nodes=(
                _DiagramNode(
                    title="Lookup MRU / LRU Key",
                    subtitle="SQL + dialect + shape",
                    code_line="cache.get(key)",
                    detail_line="O(1) key match",
                    accent="emerald",
                ),
                _DiagramNode(
                    title="Rebind Parameters",
                    subtitle="Zero AST re-parse",
                    code_line="Cached transform",
                    detail_line="Coerce bound args",
                    accent="emerald",
                ),
                _DiagramNode(
                    title="Direct Cursor Execution",
                    subtitle="Precompiled SQL",
                    code_line="cursor.execute()",
                    detail_line="Fast-path result",
                    accent="emerald",
                ),
            ),
        ),
    ),
    "adk-events-architecture": _DualTrackSpec(
        aria_label="Google ADK persistence stores and Sync/AsyncEventChannel architecture",
        title="Google ADK Persistence & Event Channels",
        width=960,
        height=270,
        footer="Extension schemas converge automatically via ensure_schema_* reconcilers or versioned migrations.",
        top_track=_TrackSpec(
            label="Google ADK",
            accent="blue",
            nodes=(
                _DiagramNode(
                    title="ADK Runner",
                    subtitle="Agent turns & tools",
                    code_line="Session / Memory",
                    detail_line="Runtime calls",
                    accent="blue",
                ),
                _DiagramNode(
                    title="ADK Services",
                    subtitle="Session, Memory, Artifact",
                    code_line="SQLSpecADKService",
                    detail_line="Unified interface",
                    accent="indigo",
                ),
                _DiagramNode(
                    title="Adapter ADK Stores",
                    subtitle="Dialect-tuned SQL",
                    code_line="27 Adapter Stores",
                    detail_line="ensure_schema_adk",
                    accent="gold",
                ),
                _DiagramNode(
                    title="DB + StorageRegistry",
                    subtitle="Tables & binary blobs",
                    code_line="SQL + obstore/fsspec",
                    detail_line="Durable state",
                    accent="emerald",
                ),
            ),
        ),
        bottom_track=_TrackSpec(
            label="Events",
            accent="indigo",
            nodes=(
                _DiagramNode(
                    title="Publisher",
                    subtitle="Emit domain payload",
                    code_line="channel.publish()",
                    detail_line="Sync or async",
                    accent="blue",
                ),
                _DiagramNode(
                    title="EventChannel",
                    subtitle="Unified channel API",
                    code_line="Sync / AsyncChannel",
                    detail_line="ensure_schema_events",
                    accent="indigo",
                ),
                _DiagramNode(
                    title="Transport Backends",
                    subtitle="Native or table queue",
                    code_line="notify / queue / aq",
                    detail_line="poll_queue fallback",
                    accent="gold",
                ),
                _DiagramNode(
                    title="Consumer",
                    subtitle="At-least-once delivery",
                    code_line="listen() + ack / nack",
                    detail_line="Worker handler",
                    accent="emerald",
                ),
            ),
        ),
    ),
}

_FANIN_SPECS: Final[dict[str, _FaninSpec]] = {
    "sql-files-composition": _FaninSpec(
        aria_label="SQLFileLoader composition from fragments and slots into a cached SQL statement",
        title="SQLFileLoader Composition & Caching",
        width=920,
        height=240,
        footer="Fragments and named slots resolve once at load time into cached, parameterized SQL statements.",
        top_input=_DiagramNode(
            title="Named Fragment",
            subtitle="Reusable SQL partial",
            code_line="-- fragment: active_users",
            detail_line="/* include: active_users */",
            accent="blue",
        ),
        bottom_input=_DiagramNode(
            title="Parameterized Slot",
            subtitle="Safe default or override",
            code_line="-- slot: order_col = id",
            detail_line="/* slot: order_col */",
            accent="indigo",
        ),
        middle_node=_DiagramNode(
            title="SQLFileLoader",
            subtitle="Parse named queries",
            code_line="loader.get_sql(name)",
            detail_line="Resolve includes & slots",
            accent="gold",
        ),
        output_node=_DiagramNode(
            title="Cached SQL Statement",
            subtitle="Ready for driver execution",
            code_line="SQL(composed_sql)",
            detail_line="Shared StatementCache",
            accent="emerald",
        ),
    )
}


def render_diagram(name: str, theme: ThemeName) -> str:
    """Render one named architecture diagram in light or dark theme as an SVG string."""
    if theme not in _PALETTES:
        msg = f"Unsupported diagram theme {theme!r}; expected 'light' or 'dark'."
        raise ValueError(msg)
    palette = _PALETTES[theme]
    if name in _PIPELINE_SPECS:
        return _render_pipeline_diagram(_PIPELINE_SPECS[name], palette)
    if name in _DUAL_TRACK_SPECS:
        return _render_dual_track_diagram(_DUAL_TRACK_SPECS[name], palette)
    if name in _FANIN_SPECS:
        return _render_fanin_diagram(_FANIN_SPECS[name], palette)
    msg = f"Unknown diagram name {name!r}; expected one of {DIAGRAM_NAMES}."
    raise KeyError(msg)


def render_all_diagrams() -> dict[str, str]:
    """Render all 7 architecture diagrams in both light and dark themes."""
    rendered: dict[str, str] = {}
    themes: tuple[ThemeName, ...] = ("light", "dark")
    for name in DIAGRAM_NAMES:
        for theme in themes:
            rendered[f"{name}-{theme}.svg"] = render_diagram(name, theme)
    return rendered


def sync_diagrams(output_dir: Path = Path("docs/assets/diagrams"), *, check: bool = False) -> list[str]:
    """Write or verify all 14 generated SVG diagrams in output_dir."""
    expected = render_all_diagrams()
    issues: list[str] = []

    if check and not output_dir.is_dir():
        return [f"Missing diagram directory: {output_dir.as_posix()}"]

    if not check:
        output_dir.mkdir(parents=True, exist_ok=True)

    for filename, content in sorted(expected.items()):
        target = output_dir / filename
        if not target.is_file():
            issues.append(f"Missing diagram: {filename}")
            if not check:
                target.write_text(content, encoding="utf-8")
            continue
        existing = target.read_text(encoding="utf-8")
        if existing != content:
            issues.append(f"Stale diagram: {filename}")
            if not check:
                target.write_text(content, encoding="utf-8")

    if output_dir.is_dir():
        for candidate in sorted(output_dir.glob("*.svg")):
            if candidate.name not in expected:
                issues.append(f"Unexpected diagram: {candidate.name}")
                if not check:
                    candidate.unlink()

    return issues


def main(argv: Sequence[str] | None = None) -> int:
    """CLI entrypoint to generate or verify SQLSpec light/dark SVG diagrams."""
    parser = argparse.ArgumentParser(description="Generate or check light/dark SVG architecture diagrams.")
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=Path("docs/assets/diagrams"),
        help="Target directory for generated SVG files.",
    )
    parser.add_argument(
        "--check", action="store_true", help="Check whether existing SVG files match rendered output without writing."
    )
    args = parser.parse_args(argv)
    issues = sync_diagrams(output_dir=args.output_dir, check=args.check)
    if args.check and issues:
        for issue in issues:
            sys.stderr.write(f"{issue}\n")
        sys.stderr.write("Run `uv run --no-sync python -m tools.docs.render_diagrams` to regenerate SVG diagrams.\n")
        return 1
    return 0


def _svg_header(width: int, height: int, aria_label: str, title: str, palette: _ThemePalette) -> list[str]:
    """Build opening SVG element, title, arrowhead defs, and canvas background."""
    escaped_label = html.escape(aria_label, quote=True)
    escaped_title = html.escape(title, quote=True)
    return [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {width} {height}" role="img" aria-label="{escaped_label}">',
        f"  <title>{escaped_title}</title>",
        "  <defs>",
        (
            '    <marker id="arrow-end" viewBox="0 0 10 10" refX="8.5" refY="5" '
            'markerWidth="7" markerHeight="7" orient="auto-start-reverse">'
        ),
        f'      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{palette.arrow}"/>',
        "    </marker>",
        "  </defs>",
        f'  <rect x="0" y="0" width="{width}" height="{height}" rx="12" fill="{palette.canvas}"/>',
    ]


def _render_card(node: _DiagramNode, *, x: int, y: int, width: int, height: int, palette: _ThemePalette) -> list[str]:
    """Render a rounded architecture node card with top accent bar, subtitle, mono pill, and detail."""
    accent_fg, accent_bg = palette.accent_pair(node.accent)
    center_x = x + width // 2
    if len(node.title) > _LONG_TITLE_CHARS:
        title_size = 10.5 if width < _MED_CARD_THRESHOLD else 11.0
    elif len(node.title) > _MED_TITLE_CHARS and width < _NARROW_CARD_THRESHOLD:
        title_size = 11.5
    else:
        title_size = 12.5
    if len(node.code_line) > _LONG_CODE_CHARS and width < _WIDE_CARD_THRESHOLD:
        code_size = 9.5
    elif len(node.code_line) > _MED_CODE_CHARS:
        code_size = 10.0
    else:
        code_size = 11.0
    pill_x = x + 10
    pill_w = width - 20

    if height <= _COMPACT_CARD_HEIGHT:
        bar_y, bar_h = y + 7, 3
        title_y = y + 23
        sub_y = y + 37
        pill_y, pill_h, pill_text_dy = y + 44, 20, 14
        detail_y = y + height - 8
    else:
        bar_y, bar_h = y + 10, 4
        title_y = y + 32
        sub_y = y + 49
        pill_y, pill_h, pill_text_dy = y + 60, 26, 17
        detail_y = y + height - 15

    return [
        (
            f'  <rect x="{x}" y="{y}" width="{width}" height="{height}" rx="10" '
            f'fill="{palette.surface}" stroke="{palette.border}" stroke-width="1.25"/>'
        ),
        f'  <rect x="{x + 12}" y="{bar_y}" width="{width - 24}" height="{bar_h}" rx="2" fill="{accent_fg}"/>',
        (
            f'  <text x="{center_x}" y="{title_y}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="{title_size}" font-weight="700" fill="{palette.text}">'
            f"{html.escape(node.title, quote=True)}</text>"
        ),
        (
            f'  <text x="{center_x}" y="{sub_y}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="10" fill="{palette.muted}">{html.escape(node.subtitle, quote=True)}</text>'
        ),
        (
            f'  <rect x="{pill_x}" y="{pill_y}" width="{pill_w}" height="{pill_h}" rx="6" '
            f'fill="{accent_bg}" stroke="{accent_fg}" stroke-opacity="0.35" stroke-width="1"/>'
        ),
        (
            f'  <text x="{center_x}" y="{pill_y + pill_text_dy}" text-anchor="middle" font-family="{_MONO_FONT}" '
            f'font-size="{code_size}" font-weight="600" fill="{accent_fg}">'
            f"{html.escape(node.code_line, quote=True)}</text>"
        ),
        (
            f'  <text x="{center_x}" y="{detail_y}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="10" fill="{palette.muted}">{html.escape(node.detail_line, quote=True)}</text>'
        ),
    ]


def _render_connector(
    x1: int, y1: int, x2: int, y2: int, palette: _ThemePalette, *, bidirectional: bool = False
) -> str:
    """Render a crisp SVG connector line with optional bidirectional arrowhead."""
    start_attr = ' marker-start="url(#arrow-end)"' if bidirectional else ""
    return (
        f'  <line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" '
        f'stroke="{palette.arrow}" stroke-width="1.75" stroke-linecap="round"'
        f'{start_attr} marker-end="url(#arrow-end)"/>'
    )


def _render_pipeline_diagram(spec: _PipelineSpec, palette: _ThemePalette) -> str:
    """Render a single-row pipeline diagram with optional top SQL banner and footer note."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    lines.append(
        f'  <text x="{spec.width // 2}" y="28" text-anchor="middle" font-family="{_SANS_FONT}" '
        f'font-size="14" font-weight="700" fill="{palette.text}">{html.escape(spec.title, quote=True)}</text>'
    )

    if spec.banner is not None:
        banner_x = 18
        banner_w = spec.width - 36
        lines.extend([
            (
                f'  <rect x="{banner_x}" y="40" width="{banner_w}" height="32" rx="8" '
                f'fill="{palette.surface}" stroke="{palette.border}" stroke-width="1"/>'
            ),
            (
                f'  <text x="{spec.width // 2}" y="60" text-anchor="middle" font-family="{_MONO_FONT}" '
                f'font-size="11.5" font-weight="600" fill="{palette.blue_fg}">'
                f"{html.escape(spec.banner, quote=True)}</text>"
            ),
        ])
        card_y = 86
        card_h = 136
    else:
        card_y = 46
        card_h = 134

    count = len(spec.nodes)
    margin = 18
    gap = 18 if count >= _FIVE_NODE_PIPELINE_COUNT else 22
    usable_width = spec.width - 2 * margin - (count - 1) * gap
    card_w = usable_width // count
    total_row_w = count * card_w + (count - 1) * gap
    start_x = (spec.width - total_row_w) // 2
    arrow_y = card_y + card_h // 2

    for idx, node in enumerate(spec.nodes):
        card_x = start_x + idx * (card_w + gap)
        lines.extend(_render_card(node, x=card_x, y=card_y, width=card_w, height=card_h, palette=palette))
        if idx < count - 1:
            x1 = card_x + card_w + 3
            x2 = card_x + card_w + gap - 4
            lines.append(_render_connector(x1, arrow_y, x2, arrow_y, palette, bidirectional=spec.bidirectional))

    if spec.footer is not None:
        lines.append(
            f'  <text x="{spec.width // 2}" y="{spec.height - 14}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="11" fill="{palette.muted}">{html.escape(spec.footer, quote=True)}</text>'
        )

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_dual_track_diagram(spec: _DualTrackSpec, palette: _ThemePalette) -> str:
    """Render a two-row track diagram comparing or pairing parallel architecture flows."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    lines.append(
        f'  <text x="{spec.width // 2}" y="26" text-anchor="middle" font-family="{_SANS_FONT}" '
        f'font-size="14" font-weight="700" fill="{palette.text}">{html.escape(spec.title, quote=True)}</text>'
    )

    tracks = ((40, spec.top_track), (144, spec.bottom_track))
    label_w = 152
    left_margin = 16
    right_margin = 16
    nodes_start_x = left_margin + label_w + 14
    available_w = spec.width - nodes_start_x - right_margin
    card_h = 92
    gap = 18

    for row_y, track in tracks:
        accent_fg, accent_bg = palette.accent_pair(track.accent)
        lines.extend([
            (
                f'  <rect x="{left_margin}" y="{row_y + 18}" width="{label_w}" height="52" rx="8" '
                f'fill="{accent_bg}" stroke="{accent_fg}" stroke-opacity="0.45" stroke-width="1"/>'
            ),
            (
                f'  <text x="{left_margin + label_w // 2}" y="{row_y + 48}" text-anchor="middle" '
                f'font-family="{_SANS_FONT}" font-size="11" font-weight="700" fill="{accent_fg}">'
                f"{html.escape(track.label, quote=True)}</text>"
            ),
        ])
        count = len(track.nodes)
        card_w = (available_w - (count - 1) * gap) // count
        arrow_y = row_y + card_h // 2
        for idx, node in enumerate(track.nodes):
            card_x = nodes_start_x + idx * (card_w + gap)
            lines.extend(_render_card(node, x=card_x, y=row_y, width=card_w, height=card_h, palette=palette))
            if idx < count - 1:
                lines.append(
                    _render_connector(card_x + card_w + 3, arrow_y, card_x + card_w + gap - 4, arrow_y, palette)
                )

    if spec.footer is not None:
        lines.append(
            f'  <text x="{spec.width // 2}" y="{spec.height - 12}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="11" fill="{palette.muted}">{html.escape(spec.footer, quote=True)}</text>'
        )

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_fanin_diagram(spec: _FaninSpec, palette: _ThemePalette) -> str:
    """Render a two-input fan-in diagram converging into a loader and output statement."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    lines.append(
        f'  <text x="{spec.width // 2}" y="26" text-anchor="middle" font-family="{_SANS_FONT}" '
        f'font-size="14" font-weight="700" fill="{palette.text}">{html.escape(spec.title, quote=True)}</text>'
    )

    col_w = 248
    gap = 44
    start_x = (spec.width - (3 * col_w + 2 * gap)) // 2
    col1_x = start_x
    col2_x = col1_x + col_w + gap
    col3_x = col2_x + col_w + gap

    in_h = 86
    top_y = 38
    bot_y = 132
    mid_y = 76
    mid_h = 104

    lines.extend(_render_card(spec.top_input, x=col1_x, y=top_y, width=col_w, height=in_h, palette=palette))
    lines.extend(_render_card(spec.bottom_input, x=col1_x, y=bot_y, width=col_w, height=in_h, palette=palette))
    lines.extend(_render_card(spec.middle_node, x=col2_x, y=mid_y, width=col_w, height=mid_h, palette=palette))
    lines.extend(_render_card(spec.output_node, x=col3_x, y=mid_y, width=col_w, height=mid_h, palette=palette))

    mid_in_x = col2_x - 4
    mid_center_y = mid_y + mid_h // 2
    lines.append(_render_connector(col1_x + col_w + 3, top_y + in_h // 2, mid_in_x, mid_center_y - 14, palette))
    lines.append(_render_connector(col1_x + col_w + 3, bot_y + in_h // 2, mid_in_x, mid_center_y + 14, palette))
    lines.append(_render_connector(col2_x + col_w + 3, mid_center_y, col3_x - 4, mid_center_y, palette))

    if spec.footer is not None:
        lines.append(
            f'  <text x="{spec.width // 2}" y="{spec.height - 8}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="11" fill="{palette.muted}">{html.escape(spec.footer, quote=True)}</text>'
        )

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    raise SystemExit(main())
