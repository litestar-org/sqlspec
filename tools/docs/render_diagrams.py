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
_LONG_CODE_CHARS: Final[int] = 26
_WIDE_CARD_MIN: Final[int] = 260
_MEDIUM_CARD_MIN: Final[int] = 210
_COMPACT_CARD_HEIGHT: Final[int] = 94


@dataclass(frozen=True, slots=True)
class _ThemePalette:
    """Color tokens aligned with docs/stylesheets/extra.css light and dark themes."""

    canvas: str
    frame_border: str
    surface: str
    lane_bg: str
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
    step_badge: str | None = None


@dataclass(frozen=True, slots=True)
class _HubItem:
    """Compact item displayed inside a 3-column fan-in/fan-out architecture diagram."""

    title: str
    detail: str
    accent: AccentName
    mono_detail: bool = False
    step_badge: str | None = None


@dataclass(frozen=True, slots=True)
class _ArchitectureHubSpec:
    """Configuration for a 3-column fan-in -> core hub -> fan-out architecture overview."""

    aria_label: str
    title: str
    subtitle: str
    width: int
    height: int
    left_label: str
    center_label: str
    right_label: str
    inputs: tuple[_HubItem, _HubItem, _HubItem]
    core_steps: tuple[_HubItem, _HubItem, _HubItem]
    outputs: tuple[_HubItem, _HubItem, _HubItem]


@dataclass(frozen=True, slots=True)
class _PipelineSpec:
    """Configuration for a horizontal single-row pipeline diagram."""

    aria_label: str
    title: str
    width: int
    height: int
    footer: str | None
    nodes: tuple[_DiagramNode, ...]
    bidirectional: bool = False
    direction_top_label: str | None = None
    direction_bottom_label: str | None = None


@dataclass(frozen=True, slots=True)
class _SerpentineSpec:
    """Configuration for a spacious 2x2 stepped pipeline diagram with an input strip."""

    aria_label: str
    title: str
    width: int
    height: int
    input_tag: str
    input_sql: str
    footer: str
    nodes: tuple[_DiagramNode, _DiagramNode, _DiagramNode, _DiagramNode]


@dataclass(frozen=True, slots=True)
class _ScopedLifecycleSpec:
    """Configuration for a 2-row lifecycle diagram with a dashed session boundary."""

    aria_label: str
    title: str
    width: int
    height: int
    scope_label: str
    footer: str
    entry_nodes: tuple[_DiagramNode, _DiagramNode]
    scoped_nodes: tuple[_DiagramNode, _DiagramNode, _DiagramNode]


@dataclass(frozen=True, slots=True)
class _LaneSpec:
    """Configuration for one horizontal swimlane inside a dual-lane diagram."""

    eyebrow: str
    accent: AccentName
    nodes: tuple[_DiagramNode, ...]
    right_aligned: bool = False


@dataclass(frozen=True, slots=True)
class _DualLaneSpec:
    """Configuration for a two-lane stacked comparison or paired architecture diagram."""

    aria_label: str
    title: str
    width: int
    height: int
    footer: str
    top_lane: _LaneSpec
    bottom_lane: _LaneSpec


@dataclass(frozen=True, slots=True)
class _FaninSpec:
    """Configuration for a two-to-one-to-one fan-in composition diagram."""

    aria_label: str
    title: str
    width: int
    height: int
    footer: str
    top_input: _DiagramNode
    bottom_input: _DiagramNode
    middle_node: _DiagramNode
    output_node: _DiagramNode


_LIGHT_PALETTE: Final[_ThemePalette] = _ThemePalette(
    canvas="#ffffff",
    frame_border="#e2e8f0",
    surface="#f8fafc",
    lane_bg="#f8fafc",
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
    frame_border="#1e293b",
    surface="#162032",
    lane_bg="#111c2e",
    border="#334155",
    text="#f1f5f9",
    muted="#94a3b8",
    arrow="#94a3b8",
    blue_fg="#60a5fa",
    blue_bg="#172554",
    indigo_fg="#818cf8",
    indigo_bg="#1e1b4b",
    gold_fg="#fbbf24",
    gold_bg="#422006",
    emerald_fg="#34d399",
    emerald_bg="#064e3b",
)

_PALETTES: Final[dict[ThemeName, _ThemePalette]] = {"light": _LIGHT_PALETTE, "dark": _DARK_PALETTE}

_SERPENTINE_SPECS: Final[dict[str, _SerpentineSpec]] = {
    "parameter-pipeline": _SerpentineSpec(
        aria_label="SQLSpec 4-stage parameter compilation and dialect conversion pipeline",
        title="Parameter Compilation & Dialect Conversion Pipeline",
        width=860,
        height=396,
        input_tag="INPUT SQL",
        input_sql="SELECT * FROM users WHERE name = :name AND status = :status",
        footer="String literals ('strings'), -- comments, and ::casts stay untouched; bound args stay separated from SQL.",
        nodes=(
            _DiagramNode(
                title="1. Parse Parameters",
                subtitle="ParameterValidator lexer",
                code_line="tokens: :name, :status",
                detail_line="Skips strings, casts, comments",
                accent="blue",
                step_badge="1",
            ),
            _DiagramNode(
                title="2. SQLGlot-Compatible",
                subtitle="Canonical placeholders",
                code_line="%s / ? / $1  ->  :param",
                detail_line="Normalized for SQLGlot parser",
                accent="indigo",
                step_badge="2",
            ),
            _DiagramNode(
                title="3. Normalize & Filter (SQLGlot)",
                subtitle="parse_one + StatementFilter",
                code_line="... LIMIT :limit OFFSET :offset",
                detail_line="AST transpile & composable filters",
                accent="gold",
                step_badge="3",
            ),
            _DiagramNode(
                title="4. Apply Parameter Transforms",
                subtitle="Target wire style & type coercion",
                code_line="$1 | ? | %s | :1 | @name",
                detail_line="Wire SQL + coerced bound args",
                accent="emerald",
                step_badge="4",
            ),
        ),
    )
}

_HUB_SPECS: Final[dict[str, _ArchitectureHubSpec]] = {
    "execution-architecture": _ArchitectureHubSpec(
        aria_label="How SQLSpec connects raw SQL, SQL files, and builders through compilation, caching, and 27 adapters to typed models, Arrow, and storage",
        title="How SQLSpec Works",
        subtitle="Write SQL in any style, compile once for your database dialect, and read typed models or Arrow batches.",
        width=1200,
        height=392,
        left_label="WRITE SQL",
        center_label="SQLSPEC ENGINE",
        right_label="CONSUME RESULTS",
        inputs=(
            _HubItem(
                title="Raw SQL Strings",
                detail="SELECT * FROM users WHERE name = :name",
                accent="blue",
                mono_detail=True,
            ),
            _HubItem(
                title="Named .sql Files",
                detail="-- name: list_users  /  fragments & slots",
                accent="blue",
                mono_detail=True,
            ),
            _HubItem(
                title="Fluent Query Builder",
                detail='sql.select("id", "name").from_("users")',
                accent="blue",
                mono_detail=True,
            ),
        ),
        core_steps=(
            _HubItem(
                title="Compile & Rewrite",
                detail="Translate :name -> $1, ?, %s, @name + filters",
                accent="indigo",
                step_badge="1",
            ),
            _HubItem(
                title="Cache Statement Plan",
                detail="Compiled once per SQL shape; fast-path rebind",
                accent="gold",
                step_badge="2",
            ),
            _HubItem(
                title="Run on 27 Adapters",
                detail="Sync & async pools, transactions, tenant scopes",
                accent="emerald",
                step_badge="3",
            ),
        ),
        outputs=(
            _HubItem(
                title="Typed Python Models", detail="msgspec, Pydantic, dataclass, TypedDict, dict", accent="emerald"
            ),
            _HubItem(title="Arrow & DataFrames", detail="PyArrow tables, Polars, pandas batches", accent="emerald"),
            _HubItem(
                title="Storage & Extensions",
                detail="Parquet, obstore, Litestar, FastAPI, ADK, Events",
                accent="emerald",
            ),
        ),
    )
}

_PIPELINE_SPECS: Final[dict[str, _PipelineSpec]] = {
    "arrow-storage-flow": _PipelineSpec(
        aria_label="Apache Arrow and object storage bidirectional pipeline",
        title="Apache Arrow & Object Storage Data Flow",
        width=860,
        height=252,
        footer="Stream columnar batches bidirectionally between databases, StorageRegistry backends, and DataFrames.",
        bidirectional=True,
        direction_top_label="Export & Stream \u2192",
        direction_bottom_label="\u2190 Bulk Load & Ingest",
        nodes=(
            _DiagramNode(
                title="Database",
                subtitle="Native ADBC / DuckDB",
                code_line="select_to_arrow()",
                detail_line="Or row fallback",
                accent="blue",
            ),
            _DiagramNode(
                title="Arrow RecordBatch",
                subtitle="PyArrow Table / Stream",
                code_line="load_from_arrow()",
                detail_line="Zero-copy columnar",
                accent="indigo",
            ),
            _DiagramNode(
                title="StorageRegistry",
                subtitle="local / obstore / fsspec",
                code_line="read / write_arrow",
                detail_line="Sync & async pipes",
                accent="gold",
            ),
            _DiagramNode(
                title="Frames & Files",
                subtitle="Polars / pandas",
                code_line="Parquet / IPC / JSONL",
                detail_line="S3, GCS, Azure, local",
                accent="emerald",
            ),
        ),
    )
}

_SCOPED_LIFECYCLE_SPECS: Final[dict[str, _ScopedLifecycleSpec]] = {
    "request-tenant-lifecycle": _ScopedLifecycleSpec(
        aria_label="Request-scoped multi-tenant connection lease lifecycle",
        title="Request-Scoped Tenant Isolation Lifecycle",
        width=860,
        height=376,
        scope_label="DATABASE SESSION BOUNDARY",
        footer="Connections are leased per request, isolated at the database session boundary, and verified on checkin.",
        entry_nodes=(
            _DiagramNode(
                title="HTTP Request",
                subtitle="Web framework route entry",
                code_line="X-Tenant-ID / JWT claim",
                detail_line="Middleware extracts tenant context",
                accent="blue",
                step_badge="1",
            ),
            _DiagramNode(
                title="Auth Lookup",
                subtitle="Unscoped pool read",
                code_line="bypass_tenant()",
                detail_line="Resolve verified tenant slug & schema",
                accent="indigo",
                step_badge="2",
            ),
        ),
        scoped_nodes=(
            _DiagramNode(
                title="Tenant Lease",
                subtitle="Checkout + session set",
                code_line="SET LOCAL / USE",
                detail_line="Request-scoped lease",
                accent="gold",
                step_badge="3",
            ),
            _DiagramNode(
                title="Isolated SQL",
                subtitle="Queries & commit",
                code_line="Scoped execution",
                detail_line="Zero cross-tenant leak",
                accent="emerald",
                step_badge="4",
            ),
            _DiagramNode(
                title="Reset & Checkin",
                subtitle="Verified cleanup",
                code_line="RESET ALL / rollback",
                detail_line="Return clean conn",
                accent="blue",
                step_badge="5",
            ),
        ),
    )
}

_DUAL_LANE_SPECS: Final[dict[str, _DualLaneSpec]] = {
    "cache-fast-path": _DualLaneSpec(
        aria_label="Statement cache miss compilation path versus cache hit fast path",
        title="Statement & Parameter Cache Fast Path",
        width=860,
        height=374,
        footer="Repeat calls skip parameter extraction and SQLGlot AST parsing via per-driver MRU/LRU cache keys.",
        top_lane=_LaneSpec(
            eyebrow="FIRST CALL  ·  CACHE MISS",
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
                    title="SQLGlot AST",
                    subtitle="Parse & apply filters",
                    code_line="parse_one() + filter",
                    detail_line="Dialect rewrite",
                    accent="indigo",
                ),
                _DiagramNode(
                    title="Cache Plan",
                    subtitle="Store compiled plan",
                    code_line="cache.put(key, plan)",
                    detail_line="Bounded LRU / MRU",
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
        bottom_lane=_LaneSpec(
            eyebrow="REPEAT CALL  ·  CACHE HIT (SKIPS AST PARSE)",
            accent="emerald",
            right_aligned=True,
            nodes=(
                _DiagramNode(
                    title="Lookup Cache Key",
                    subtitle="SQL + dialect + shape",
                    code_line="cache.get(key)",
                    detail_line="O(1) MRU / LRU hit",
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
                    title="Execute Cursor",
                    subtitle="Precompiled SQL",
                    code_line="cursor.execute()",
                    detail_line="Fast-path SQLResult",
                    accent="emerald",
                ),
            ),
        ),
    ),
    "adk-events-architecture": _DualLaneSpec(
        aria_label="Google ADK persistence stores and Sync/AsyncEventChannel architecture",
        title="Google ADK Persistence & Event Channels",
        width=860,
        height=374,
        footer="Extension schemas converge automatically via ensure_schema_* reconcilers or versioned migrations.",
        top_lane=_LaneSpec(
            eyebrow="GOOGLE ADK PERSISTENCE",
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
                    title="Adapter Stores",
                    subtitle="Dialect-tuned SQL",
                    code_line="27 Adapter Stores",
                    detail_line="ensure_schema_adk",
                    accent="gold",
                ),
                _DiagramNode(
                    title="DB + Storage",
                    subtitle="Tables & binary blobs",
                    code_line="SQL + obstore/fsspec",
                    detail_line="Durable state",
                    accent="emerald",
                ),
            ),
        ),
        bottom_lane=_LaneSpec(
            eyebrow="TRANSACTIONAL EVENTS & QUEUES",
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
                    title="Transports",
                    subtitle="Native or table queue",
                    code_line="notify / queue / aq",
                    detail_line="poll_queue fallback",
                    accent="gold",
                ),
                _DiagramNode(
                    title="Consumer",
                    subtitle="At-least-once delivery",
                    code_line="listen() + ack/nack",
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
        width=860,
        height=290,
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
    if name in _HUB_SPECS:
        return _render_architecture_hub_diagram(_HUB_SPECS[name], palette)
    if name in _SERPENTINE_SPECS:
        return _render_serpentine_diagram(_SERPENTINE_SPECS[name], palette)
    if name in _PIPELINE_SPECS:
        return _render_pipeline_diagram(_PIPELINE_SPECS[name], palette)
    if name in _SCOPED_LIFECYCLE_SPECS:
        return _render_scoped_lifecycle_diagram(_SCOPED_LIFECYCLE_SPECS[name], palette)
    if name in _DUAL_LANE_SPECS:
        return _render_dual_lane_diagram(_DUAL_LANE_SPECS[name], palette)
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
    """Build opening SVG element, title, arrowhead marker, and bordered canvas."""
    escaped_label = html.escape(aria_label, quote=True)
    escaped_title = html.escape(title, quote=True)
    return [
        (
            f'<svg xmlns="http://www.w3.org/2000/svg" width="{width}" height="{height}" '
            f'viewBox="0 0 {width} {height}" role="img" aria-label="{escaped_label}">'
        ),
        f"  <title>{escaped_title}</title>",
        "  <defs>",
        (
            '    <marker id="arrow-end" viewBox="0 0 10 10" refX="8.5" refY="5" '
            'markerWidth="6.5" markerHeight="6.5" orient="auto-start-reverse">'
        ),
        f'      <path d="M 1 1.5 L 8.5 5 L 1 8.5 z" fill="{palette.arrow}"/>',
        "    </marker>",
        "  </defs>",
        (
            f'  <rect x="0.5" y="0.5" width="{width - 1}" height="{height - 1}" rx="14" '
            f'fill="{palette.canvas}" stroke="{palette.frame_border}" stroke-width="1"/>'
        ),
        (
            f'  <text x="26" y="32" font-family="{_SANS_FONT}" font-size="14.5" font-weight="700" '
            f'fill="{palette.text}">{escaped_title}</text>'
        ),
    ]


def _render_card(node: _DiagramNode, *, x: int, y: int, width: int, height: int, palette: _ThemePalette) -> list[str]:
    """Render a clean left-aligned architecture card with subtle accent rail and borderless code strip."""
    accent_fg, accent_bg = palette.accent_pair(node.accent)
    pad_x = 14
    content_x = x + pad_x + 4
    strip_x = x + pad_x
    strip_w = width - 2 * pad_x

    if len(node.title) > _LONG_TITLE_CHARS and width < _WIDE_CARD_MIN:
        title_size = 11.5
    elif width >= _WIDE_CARD_MIN:
        title_size = 13.0
    else:
        title_size = 12.2

    if len(node.code_line) > _LONG_CODE_CHARS and width < _WIDE_CARD_MIN:
        code_size = 10.2
    elif width >= _WIDE_CARD_MIN:
        code_size = 11.5
    elif width >= _MEDIUM_CARD_MIN:
        code_size = 10.8
    else:
        code_size = 10.3

    compact = height <= _COMPACT_CARD_HEIGHT
    if compact:
        title_y = y + 21
        sub_y = y + 36
        strip_y, strip_h, strip_text_dy = y + 44, 22, 15.0
        detail_y = y + height - 9
    else:
        title_y = y + 26
        sub_y = y + 43
        strip_y, strip_h, strip_text_dy = y + 53, 25, 16.5
        detail_y = y + height - 13

    lines = [
        (
            f'  <rect x="{x}" y="{y}" width="{width}" height="{height}" rx="10" '
            f'fill="{palette.surface}" stroke="{palette.border}" stroke-width="1"/>'
        ),
        (f'  <rect x="{x + 1}" y="{y + 10}" width="3.5" height="{height - 20}" rx="1.75" fill="{accent_fg}"/>'),
    ]

    title_x = content_x
    if node.step_badge is not None and not node.title[0].isdigit():
        badge_cx = content_x + 9
        badge_cy = title_y - 4
        lines.extend([
            f'  <circle cx="{badge_cx}" cy="{badge_cy}" r="9" fill="{accent_bg}"/>',
            (
                f'  <text x="{badge_cx}" y="{badge_cy + 3.5}" text-anchor="middle" font-family="{_SANS_FONT}" '
                f'font-size="10" font-weight="700" fill="{accent_fg}">{html.escape(node.step_badge, quote=True)}</text>'
            ),
        ])
        title_x = content_x + 24

    lines.extend([
        (
            f'  <text x="{title_x}" y="{title_y}" font-family="{_SANS_FONT}" '
            f'font-size="{title_size}" font-weight="700" fill="{palette.text}">'
            f"{html.escape(node.title, quote=True)}</text>"
        ),
        (
            f'  <text x="{content_x}" y="{sub_y}" font-family="{_SANS_FONT}" '
            f'font-size="10.5" fill="{palette.muted}">{html.escape(node.subtitle, quote=True)}</text>'
        ),
        f'  <rect x="{strip_x}" y="{strip_y}" width="{strip_w}" height="{strip_h}" rx="6" fill="{accent_bg}"/>',
        (
            f'  <text x="{strip_x + 9}" y="{strip_y + strip_text_dy}" font-family="{_MONO_FONT}" '
            f'font-size="{code_size}" font-weight="600" fill="{accent_fg}">'
            f"{html.escape(node.code_line, quote=True)}</text>"
        ),
        (
            f'  <text x="{content_x}" y="{detail_y}" font-family="{_SANS_FONT}" '
            f'font-size="10.2" fill="{palette.muted}">{html.escape(node.detail_line, quote=True)}</text>'
        ),
    ])
    return lines


def _render_connector(
    x1: int, y1: int, x2: int, y2: int, palette: _ThemePalette, *, bidirectional: bool = False
) -> str:
    """Render a crisp SVG connector line with optional bidirectional arrowhead."""
    start_attr = ' marker-start="url(#arrow-end)"' if bidirectional else ""
    return (
        f'  <line x1="{x1}" y1="{y1}" x2="{x2}" y2="{y2}" '
        f'stroke="{palette.arrow}" stroke-width="1.6" stroke-linecap="round"'
        f'{start_attr} marker-end="url(#arrow-end)"/>'
    )


def _render_path_connector(path_d: str, palette: _ThemePalette) -> str:
    """Render a smooth orthogonal SVG path connector with an end arrowhead."""
    return (
        f'  <path d="{path_d}" fill="none" stroke="{palette.arrow}" stroke-width="1.6" '
        f'stroke-linecap="round" stroke-linejoin="round" marker-end="url(#arrow-end)"/>'
    )


def _render_footer(width: int, height: int, footer: str | None, palette: _ThemePalette) -> list[str]:
    """Render an optional muted caption along the bottom edge."""
    if footer is None:
        return []
    return [
        (
            f'  <text x="26" y="{height - 15}" font-family="{_SANS_FONT}" font-size="11" '
            f'fill="{palette.muted}">{html.escape(footer, quote=True)}</text>'
        )
    ]


def _render_serpentine_diagram(spec: _SerpentineSpec, palette: _ThemePalette) -> str:
    """Render a spacious 2x2 stepped pipeline diagram with an input SQL header strip."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    margin = 26
    inner_w = spec.width - 2 * margin
    banner_y = 48
    banner_h = 34
    lines.extend([
        (
            f'  <rect x="{margin}" y="{banner_y}" width="{inner_w}" height="{banner_h}" rx="8" '
            f'fill="{palette.surface}" stroke="{palette.border}" stroke-width="1"/>'
        ),
        f'  <rect x="{margin + 8}" y="{banner_y + 7}" width="76" height="20" rx="5" fill="{palette.blue_bg}"/>',
        (
            f'  <text x="{margin + 46}" y="{banner_y + 20.5}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="9.5" font-weight="700" letter-spacing="0.4" fill="{palette.blue_fg}">'
            f"{html.escape(spec.input_tag, quote=True)}</text>"
        ),
        (
            f'  <text x="{margin + 98}" y="{banner_y + 21}" font-family="{_MONO_FONT}" font-size="12" '
            f'font-weight="600" fill="{palette.text}">{html.escape(spec.input_sql, quote=True)}</text>'
        ),
    ])

    col_gap = 40
    card_w = (inner_w - col_gap) // 2
    card_h = 104
    row1_y = 108
    row2_y = 248
    left_x = margin
    right_x = margin + card_w + col_gap

    lines.append(_render_connector(left_x + 46, banner_y + banner_h + 2, left_x + 46, row1_y - 4, palette))

    lines.extend(_render_card(spec.nodes[0], x=left_x, y=row1_y, width=card_w, height=card_h, palette=palette))
    lines.extend(_render_card(spec.nodes[1], x=right_x, y=row1_y, width=card_w, height=card_h, palette=palette))
    row1_mid_y = row1_y + card_h // 2
    lines.append(_render_connector(left_x + card_w + 4, row1_mid_y, right_x - 5, row1_mid_y, palette))

    turn_y = row1_y + card_h + (row2_y - (row1_y + card_h)) // 2
    r2_start_x = right_x + card_w // 2
    l2_target_x = left_x + card_w // 2
    lines.append(
        _render_path_connector(
            (
                f"M {r2_start_x} {row1_y + card_h + 2} "
                f"V {turn_y - 8} Q {r2_start_x} {turn_y} {r2_start_x - 8} {turn_y} "
                f"H {l2_target_x + 8} Q {l2_target_x} {turn_y} {l2_target_x} {turn_y + 8} "
                f"V {row2_y - 5}"
            ),
            palette,
        )
    )

    lines.extend(_render_card(spec.nodes[2], x=left_x, y=row2_y, width=card_w, height=card_h, palette=palette))
    lines.extend(_render_card(spec.nodes[3], x=right_x, y=row2_y, width=card_w, height=card_h, palette=palette))
    row2_mid_y = row2_y + card_h // 2
    lines.append(_render_connector(left_x + card_w + 4, row2_mid_y, right_x - 5, row2_mid_y, palette))

    lines.extend(_render_footer(spec.width, spec.height, spec.footer, palette))
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_pipeline_diagram(spec: _PipelineSpec, palette: _ThemePalette) -> str:
    """Render a clean single-row pipeline diagram with optional bidirectional rail labels."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    margin = 26
    gap = 26 if spec.bidirectional else 20
    count = len(spec.nodes)
    inner_w = spec.width - 2 * margin
    card_w = (inner_w - (count - 1) * gap) // count
    total_w = count * card_w + (count - 1) * gap
    start_x = (spec.width - total_w) // 2

    if spec.direction_top_label is not None:
        card_y = 74
        card_h = 114
        lines.append(
            f'  <text x="{spec.width // 2}" y="58" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="11" font-weight="600" fill="{palette.blue_fg}">'
            f"{html.escape(spec.direction_top_label, quote=True)}</text>"
        )
    else:
        card_y = 52
        card_h = 122

    arrow_y = card_y + card_h // 2
    for idx, node in enumerate(spec.nodes):
        card_x = start_x + idx * (card_w + gap)
        lines.extend(_render_card(node, x=card_x, y=card_y, width=card_w, height=card_h, palette=palette))
        if idx < count - 1:
            x_left = card_x + card_w + 3
            x_right = card_x + card_w + gap - 4
            if spec.bidirectional:
                lines.append(_render_connector(x_left, arrow_y - 7, x_right, arrow_y - 7, palette))
                lines.append(_render_connector(x_right, arrow_y + 7, x_left, arrow_y + 7, palette))
            else:
                lines.append(_render_connector(x_left, arrow_y, x_right, arrow_y, palette))

    if spec.direction_bottom_label is not None:
        lines.append(
            f'  <text x="{spec.width // 2}" y="{card_y + card_h + 22}" text-anchor="middle" '
            f'font-family="{_SANS_FONT}" font-size="11" font-weight="600" fill="{palette.emerald_fg}">'
            f"{html.escape(spec.direction_bottom_label, quote=True)}</text>"
        )

    lines.extend(_render_footer(spec.width, spec.height, spec.footer, palette))
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_scoped_lifecycle_diagram(spec: _ScopedLifecycleSpec, palette: _ThemePalette) -> str:
    """Render a two-row lifecycle diagram separating request entry from the dashed DB session scope."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    margin = 26
    inner_w = spec.width - 2 * margin
    entry_gap = 40
    entry_w = (inner_w - entry_gap) // 2
    entry_h = 104
    row1_y = 50

    left_x = margin
    right_x = margin + entry_w + entry_gap
    lines.extend(_render_card(spec.entry_nodes[0], x=left_x, y=row1_y, width=entry_w, height=entry_h, palette=palette))
    lines.extend(_render_card(spec.entry_nodes[1], x=right_x, y=row1_y, width=entry_w, height=entry_h, palette=palette))
    row1_mid_y = row1_y + entry_h // 2
    lines.append(_render_connector(left_x + entry_w + 4, row1_mid_y, right_x - 5, row1_mid_y, palette))

    scope_y = 186
    scope_h = 148
    scope_pad = 16
    scoped_gap = 20
    scoped_w = (inner_w - 2 * scope_pad - 2 * scoped_gap) // 3
    scoped_h = 102
    scoped_y = scope_y + 32

    badge_w = int(len(spec.scope_label) * 6.2 + 18)
    badge_x = margin + inner_w - scope_pad - badge_w
    lines.extend([
        (
            f'  <rect x="{margin}" y="{scope_y}" width="{inner_w}" height="{scope_h}" rx="12" '
            f'fill="{palette.lane_bg}" stroke="{palette.gold_fg}" stroke-opacity="0.45" '
            f'stroke-width="1.25" stroke-dasharray="5 4"/>'
        ),
        f'  <rect x="{badge_x}" y="{scope_y + 8}" width="{badge_w}" height="18" rx="4" fill="{palette.gold_bg}"/>',
        (
            f'  <text x="{badge_x + badge_w // 2}" y="{scope_y + 20.5}" text-anchor="middle" '
            f'font-family="{_SANS_FONT}" font-size="9.5" font-weight="700" letter-spacing="0.5" '
            f'fill="{palette.gold_fg}">{html.escape(spec.scope_label, quote=True)}</text>'
        ),
    ])

    turn_y = row1_y + entry_h + 16
    src_x = right_x + entry_w // 2
    first_scoped_x = margin + scope_pad
    dst_x = first_scoped_x + scoped_w // 2
    lines.append(
        _render_path_connector(
            (
                f"M {src_x} {row1_y + entry_h + 2} "
                f"V {turn_y - 6} Q {src_x} {turn_y} {src_x - 6} {turn_y} "
                f"H {dst_x + 6} Q {dst_x} {turn_y} {dst_x} {turn_y + 6} "
                f"V {scoped_y - 5}"
            ),
            palette,
        )
    )

    scoped_mid_y = scoped_y + scoped_h // 2
    for idx, node in enumerate(spec.scoped_nodes):
        card_x = first_scoped_x + idx * (scoped_w + scoped_gap)
        lines.extend(_render_card(node, x=card_x, y=scoped_y, width=scoped_w, height=scoped_h, palette=palette))
        if idx < len(spec.scoped_nodes) - 1:
            lines.append(
                _render_connector(
                    card_x + scoped_w + 3, scoped_mid_y, card_x + scoped_w + scoped_gap - 4, scoped_mid_y, palette
                )
            )

    lines.extend(_render_footer(spec.width, spec.height, spec.footer, palette))
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_dual_lane_diagram(spec: _DualLaneSpec, palette: _ThemePalette) -> str:
    """Render two cleanly framed horizontal swimlanes with top-left eyebrow labels."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    margin = 26
    lane_w = spec.width - 2 * margin
    lane_pad = 14
    lane_h = 136
    card_h = 92
    gap = 18
    lanes = ((48, spec.top_lane), (200, spec.bottom_lane))

    for lane_y, lane in lanes:
        accent_fg, accent_bg = palette.accent_pair(lane.accent)
        lines.extend([
            (
                f'  <rect x="{margin}" y="{lane_y}" width="{lane_w}" height="{lane_h}" rx="12" '
                f'fill="{palette.lane_bg}" stroke="{accent_fg}" stroke-opacity="0.32" stroke-width="1"/>'
            ),
            (
                f'  <rect x="{margin + lane_pad}" y="{lane_y + 10}" width="{min(len(lane.eyebrow) * 6.1 + 18, lane_w - 28):.0f}" '
                f'height="18" rx="4" fill="{accent_bg}"/>'
            ),
            (
                f'  <text x="{margin + lane_pad + 9}" y="{lane_y + 22.5}" font-family="{_SANS_FONT}" '
                f'font-size="9.5" font-weight="700" letter-spacing="0.5" fill="{accent_fg}">'
                f"{html.escape(lane.eyebrow, quote=True)}</text>"
            ),
        ])

        count = len(lane.nodes)
        inner_lane_w = lane_w - 2 * lane_pad
        card_w = (inner_lane_w - (count - 1) * gap) // count
        card_y = lane_y + 34
        arrow_y = card_y + card_h // 2
        row_total_w = count * card_w + (count - 1) * gap
        row_start_x = margin + lane_w - lane_pad - row_total_w if lane.right_aligned else margin + lane_pad

        for idx, node in enumerate(lane.nodes):
            card_x = row_start_x + idx * (card_w + gap)
            lines.extend(_render_card(node, x=card_x, y=card_y, width=card_w, height=card_h, palette=palette))
            if idx < count - 1:
                lines.append(
                    _render_connector(card_x + card_w + 3, arrow_y, card_x + card_w + gap - 4, arrow_y, palette)
                )

    lines.extend(_render_footer(spec.width, spec.height, spec.footer, palette))
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_fanin_diagram(spec: _FaninSpec, palette: _ThemePalette) -> str:
    """Render a two-input fan-in diagram with clean orthogonal bus connectors."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    margin = 26
    left_w = 262
    left_h = 90
    top_y = 50
    bottom_y = 158
    mid_x = 342
    mid_w = 224
    mid_h = 114
    mid_y = 92
    out_x = 610
    out_w = spec.width - out_x - margin
    out_h = 114
    out_y = 92

    lines.extend(_render_card(spec.top_input, x=margin, y=top_y, width=left_w, height=left_h, palette=palette))
    lines.extend(_render_card(spec.bottom_input, x=margin, y=bottom_y, width=left_w, height=left_h, palette=palette))
    lines.extend(_render_card(spec.middle_node, x=mid_x, y=mid_y, width=mid_w, height=mid_h, palette=palette))
    lines.extend(_render_card(spec.output_node, x=out_x, y=out_y, width=out_w, height=out_h, palette=palette))

    bus_x = margin + left_w + 26
    top_cy = top_y + left_h // 2
    bottom_cy = bottom_y + left_h // 2
    mid_cy = mid_y + mid_h // 2
    lines.extend([
        (
            f'  <path d="M {margin + left_w + 2} {top_cy} H {bus_x - 6} Q {bus_x} {top_cy} {bus_x} {top_cy + 6} '
            f'V {bottom_cy - 6} Q {bus_x} {bottom_cy} {bus_x - 6} {bottom_cy} H {margin + left_w + 2}" '
            f'fill="none" stroke="{palette.arrow}" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>'
        ),
        f'  <circle cx="{bus_x}" cy="{mid_cy}" r="3.5" fill="{palette.arrow}"/>',
        _render_connector(bus_x + 3, mid_cy, mid_x - 5, mid_cy, palette),
        _render_connector(mid_x + mid_w + 4, mid_cy, out_x - 5, mid_cy, palette),
    ])

    lines.extend(_render_footer(spec.width, spec.height, spec.footer, palette))
    lines.append("</svg>")
    return "\n".join(lines) + "\n"


def _render_hub_item(
    item: _HubItem, *, x: int, y: int, width: int, height: int, palette: _ThemePalette, fill: str
) -> list[str]:
    """Render a clean, legible card inside the 3-column architecture overview diagram."""
    accent_fg, accent_bg = palette.accent_pair(item.accent)
    content_x = x + 18
    title_y = y + 27
    detail_y = y + 50
    lines = [
        (
            f'  <rect x="{x}" y="{y}" width="{width}" height="{height}" rx="10" '
            f'fill="{fill}" stroke="{palette.border}" stroke-width="1"/>'
        ),
        f'  <rect x="{x + 1}" y="{y + 10}" width="4" height="{height - 20}" rx="2" fill="{accent_fg}"/>',
    ]

    title_x = content_x
    if item.step_badge is not None:
        badge_cx = content_x + 11
        badge_cy = title_y - 4.5
        lines.extend([
            f'  <circle cx="{badge_cx}" cy="{badge_cy}" r="10.5" fill="{accent_bg}"/>',
            (
                f'  <text x="{badge_cx}" y="{badge_cy + 4}" text-anchor="middle" font-family="{_SANS_FONT}" '
                f'font-size="11" font-weight="700" fill="{accent_fg}">'
                f"{html.escape(item.step_badge, quote=True)}</text>"
            ),
        ])
        title_x = content_x + 29

    lines.append(
        f'  <text x="{title_x}" y="{title_y}" font-family="{_SANS_FONT}" font-size="14" '
        f'font-weight="700" fill="{palette.text}">{html.escape(item.title, quote=True)}</text>'
    )

    if item.mono_detail:
        lines.append(
            f'  <text x="{content_x}" y="{detail_y}" font-family="{_MONO_FONT}" font-size="11.5" '
            f'font-weight="600" fill="{accent_fg}">{html.escape(item.detail, quote=True)}</text>'
        )
    else:
        lines.append(
            f'  <text x="{content_x}" y="{detail_y}" font-family="{_SANS_FONT}" font-size="12" '
            f'fill="{palette.muted}">{html.escape(item.detail, quote=True)}</text>'
        )
    return lines


def _render_architecture_hub_diagram(spec: _ArchitectureHubSpec, palette: _ThemePalette) -> str:
    """Render a 3-column fan-in -> core engine -> fan-out architecture overview diagram."""
    lines = _svg_header(spec.width, spec.height, spec.aria_label, spec.title, palette)
    lines.append(
        f'  <text x="26" y="55" font-family="{_SANS_FONT}" font-size="13" '
        f'fill="{palette.muted}">{html.escape(spec.subtitle, quote=True)}</text>'
    )

    margin = 28
    left_x = margin
    side_w = 316
    side_h = 68
    side_gap = 16
    side_ys = (112, 112 + side_h + side_gap, 112 + 2 * (side_h + side_gap))
    mid_cy = side_ys[1] + side_h // 2

    hub_w = 396
    hub_x = (spec.width - hub_w) // 2
    hub_y = 86
    hub_h = 278
    right_x = spec.width - margin - side_w

    lines.extend([
        (
            f'  <text x="{left_x + 2}" y="99" font-family="{_SANS_FONT}" font-size="11" font-weight="700" '
            f'letter-spacing="0.8" fill="{palette.blue_fg}">{html.escape(spec.left_label, quote=True)}</text>'
        ),
        (
            f'  <text x="{right_x + 2}" y="99" font-family="{_SANS_FONT}" font-size="11" font-weight="700" '
            f'letter-spacing="0.8" fill="{palette.emerald_fg}">{html.escape(spec.right_label, quote=True)}</text>'
        ),
        (
            f'  <rect x="{hub_x}" y="{hub_y}" width="{hub_w}" height="{hub_h}" rx="14" '
            f'fill="{palette.lane_bg}" stroke="#EDB641" stroke-opacity="0.75" stroke-width="1.5"/>'
        ),
        f'  <rect x="{hub_x + 16}" y="{hub_y + 13}" width="124" height="22" rx="5" fill="{palette.gold_bg}"/>',
        (
            f'  <text x="{hub_x + 78}" y="{hub_y + 28}" text-anchor="middle" font-family="{_SANS_FONT}" '
            f'font-size="10.5" font-weight="700" letter-spacing="0.6" fill="{palette.gold_fg}">'
            f"{html.escape(spec.center_label, quote=True)}</text>"
        ),
    ])

    for item, y in zip(spec.inputs, side_ys, strict=True):
        lines.extend(
            _render_hub_item(item, x=left_x, y=y, width=side_w, height=side_h, palette=palette, fill=palette.surface)
        )

    step_x = hub_x + 16
    step_w = hub_w - 32
    step_h = 64
    step_gap = 14
    step_ys = (hub_y + 45, hub_y + 45 + step_h + step_gap, hub_y + 45 + 2 * (step_h + step_gap))
    step_cx = step_x + step_w // 2
    for idx, (step, y) in enumerate(zip(spec.core_steps, step_ys, strict=True)):
        lines.extend(
            _render_hub_item(step, x=step_x, y=y, width=step_w, height=step_h, palette=palette, fill=palette.canvas)
        )
        if idx < len(step_ys) - 1:
            lines.append(_render_connector(step_cx, y + step_h + 2, step_cx, step_ys[idx + 1] - 4, palette))

    for item, y in zip(spec.outputs, side_ys, strict=True):
        lines.extend(
            _render_hub_item(item, x=right_x, y=y, width=side_w, height=side_h, palette=palette, fill=palette.surface)
        )

    left_bus_x = (left_x + side_w + hub_x) // 2
    top_cy = side_ys[0] + side_h // 2
    bot_cy = side_ys[2] + side_h // 2
    lines.extend([
        (
            f'  <path d="M {left_x + side_w + 2} {top_cy} H {left_bus_x - 7} '
            f"Q {left_bus_x} {top_cy} {left_bus_x} {top_cy + 7} "
            f'V {bot_cy - 7} Q {left_bus_x} {bot_cy} {left_bus_x - 7} {bot_cy} H {left_x + side_w + 2}" '
            f'fill="none" stroke="{palette.arrow}" stroke-width="1.6" stroke-linecap="round" stroke-linejoin="round"/>'
        ),
        (
            f'  <line x1="{left_x + side_w + 2}" y1="{mid_cy}" x2="{left_bus_x}" y2="{mid_cy}" '
            f'stroke="{palette.arrow}" stroke-width="1.6" stroke-linecap="round"/>'
        ),
        f'  <circle cx="{left_bus_x}" cy="{mid_cy}" r="3.5" fill="{palette.arrow}"/>',
        _render_connector(left_bus_x + 3, mid_cy, hub_x - 5, mid_cy, palette),
    ])

    right_bus_x = (hub_x + hub_w + right_x) // 2
    lines.extend([
        (
            f'  <line x1="{hub_x + hub_w + 2}" y1="{mid_cy}" x2="{right_bus_x}" y2="{mid_cy}" '
            f'stroke="{palette.arrow}" stroke-width="1.6" stroke-linecap="round"/>'
        ),
        f'  <circle cx="{right_bus_x}" cy="{mid_cy}" r="3.5" fill="{palette.arrow}"/>',
        _render_path_connector(
            (
                f"M {right_bus_x} {mid_cy} V {top_cy + 7} "
                f"Q {right_bus_x} {top_cy} {right_bus_x + 7} {top_cy} H {right_x - 5}"
            ),
            palette,
        ),
        _render_connector(right_bus_x + 3, mid_cy, right_x - 5, mid_cy, palette),
        _render_path_connector(
            (
                f"M {right_bus_x} {mid_cy} V {bot_cy - 7} "
                f"Q {right_bus_x} {bot_cy} {right_bus_x + 7} {bot_cy} H {right_x - 5}"
            ),
            palette,
        ),
    ])

    lines.append("</svg>")
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    raise SystemExit(main())
