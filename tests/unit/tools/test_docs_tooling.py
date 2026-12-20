"""Unit tests for SQLSpec documentation postbuild, SVG diagrams, and asset tooling."""

import ast
import json
import re
import sys
from html.parser import HTMLParser
from pathlib import Path
from typing import Any, Literal, cast
from xml.etree import ElementTree as ET

import pytest
from tools.docs.postbuild import compact_site_html, generate_llms_files
from tools.docs.render_diagrams import DIAGRAM_NAMES, render_all_diagrams, render_diagram, sync_diagrams
from tools.docs.render_diagrams import main as render_diagrams_main
from tools.docs.verify_docs_artifacts import BANNED_PHRASES

pytestmark = pytest.mark.repo_meta

__all__ = (
    "test_adapter_explorer_catalog_matches_live_ast_and_assets",
    "test_adapter_explorer_widget_contract",
    "test_checked_in_diagrams_are_up_to_date",
    "test_commit_mode_stepper_modes_statuses_and_postbuild",
    "test_commit_mode_stepper_widget_contract",
    "test_compact_site_html_handles_case_attributes_and_missing_dir",
    "test_compact_site_html_ignores_mismatched_closing_tags_in_script",
    "test_compact_site_html_preserves_pre_textarea_script_and_style",
    "test_ecosystem_logo_svg_inventory_and_xml_hygiene",
    "test_extra_css_defines_logo_grid_and_diagram_classes",
    "test_generate_llms_files_omits_html_widgets_and_inline_scripts",
    "test_parameter_pipeline_widget_compaction_and_llms_omission",
    "test_parameter_pipeline_widget_contract",
    "test_parameter_pipeline_widget_covers_controls_and_dialects",
    "test_render_all_diagrams_produces_valid_light_and_dark_svgs",
    "test_render_diagram_rejects_invalid_name_or_theme",
    "test_render_diagrams_cli_writes_checks_and_detects_staleness",
    "test_unused_root_assets_pruned_and_brand_assets_retained",
)

_EXPECTED_LOGO_SVGS: tuple[str, ...] = (
    "databases/adbc.svg",
    "databases/arrow-odbc.svg",
    "databases/bigquery.svg",
    "databases/cockroachdb.svg",
    "databases/databricks.svg",
    "databases/db2.svg",
    "databases/duckdb.svg",
    "databases/mariadb.svg",
    "databases/mssql.svg",
    "databases/mysql.svg",
    "databases/oracle.svg",
    "databases/postgresql.svg",
    "databases/snowflake.svg",
    "databases/spanner.svg",
    "databases/sqlanywhere.svg",
    "databases/sqlite.svg",
    "databases/sybase.svg",
    "databases/teradata.svg",
    "frameworks/dishka.svg",
    "frameworks/events.svg",
    "frameworks/fastapi.svg",
    "frameworks/flask.svg",
    "frameworks/google-adk.svg",
    "frameworks/litestar.svg",
    "frameworks/sanic.svg",
    "frameworks/starlette-dark.svg",
    "frameworks/starlette-light.svg",
    "observability/opentelemetry.svg",
    "observability/prometheus.svg",
    "storage/apache-arrow.svg",
    "storage/fsspec.svg",
    "storage/obstore.svg",
    "storage/pandas.svg",
    "storage/parquet.svg",
    "storage/polars.svg",
)
_EXPECTED_LOGO_COUNT = 35
_EXPECTED_DIAGRAM_COUNT = 14
_PRUNED_ROOT_ASSETS: tuple[str, ...] = (
    "badge-dark.svg",
    "badge-light.svg",
    "favicon-48x48.png",
    "favicon.png",
    "icon-gold.svg",
    "icon-navy.svg",
    "logo.png",
)
_RETAINED_BRAND_ASSETS: tuple[str, ...] = (
    "android-chrome-192x192.png",
    "android-chrome-512x512.png",
    "apple-touch-icon.png",
    "banner-inline-dark.svg",
    "banner-inline-light.svg",
    "favicon-16x16.png",
    "favicon-32x32.png",
    "favicon.ico",
    "favicon.svg",
    "logo.svg",
    "site.webmanifest",
)


def test_compact_site_html_preserves_pre_textarea_script_and_style(tmp_path: Path) -> None:
    """Verify compact_site_html trims outer indentation while keeping pre, textarea, script, and style verbatim."""
    html_file = tmp_path / "index.html"
    pre_block = "<pre><code>  def query():\n      return 1\n</code></pre>"
    textarea_block = '<textarea data-python-editor>\n    with spec.provide_session(config) as session:\n        session.execute("SELECT 1")\n</textarea>'
    script_block = "<script>\n  const render = (name) => {\n      return `<div>\n          ${name}\n      </div>`;\n  };\n</script>"
    style_block = "<style>\n  .widget {\n      display: grid;\n      gap: 8px;\n  }\n</style>"
    raw_html = (
        "<!doctype html>\n"
        "<html>\n"
        "  <body>\n"
        '    <div class="wrap">\n\n'
        "      <p>Hello</p>\n"
        f"      {pre_block}\n"
        f"      {textarea_block}\n"
        f"      {style_block}\n"
        f"      {script_block}\n"
        "    </div>\n"
        "  </body>\n"
        "</html>\n"
    )
    html_file.write_text(raw_html, encoding="utf-8")

    first_count = compact_site_html(tmp_path)
    compacted = html_file.read_text(encoding="utf-8")
    second_count = compact_site_html(tmp_path)

    assert first_count == 1
    assert second_count == 0
    assert '  <div class="wrap">' not in compacted
    assert "\n\n" not in compacted
    assert '\n<div class="wrap">\n<p>Hello</p>\n' in compacted
    assert pre_block in compacted
    assert textarea_block in compacted
    assert style_block in compacted
    assert script_block in compacted


def test_compact_site_html_ignores_mismatched_closing_tags_in_script(tmp_path: Path) -> None:
    """Verify literal closing tags inside a script block do not truncate preservation prematurely."""
    html_file = tmp_path / "widget.html"
    script_block = (
        "<script>\n"
        '  const close = "</style>";\n'
        '  const endPre = "</pre>";\n'
        '  const endTextarea = "</textarea>";\n'
        "  const markup = `\n"
        "      <span>kept</span>\n"
        "  `;\n"
        "</script>"
    )
    raw_html = f"  <section>\n    {script_block}\n    <p>After</p>\n  </section>\n"
    html_file.write_text(raw_html, encoding="utf-8")

    compacted_count = compact_site_html(tmp_path)
    compacted = html_file.read_text(encoding="utf-8")

    assert compacted_count == 1
    assert script_block in compacted
    assert "\n<p>After</p>\n</section>" in compacted


def test_compact_site_html_handles_case_attributes_and_missing_dir(tmp_path: Path) -> None:
    """Verify mixed-case attributes are preserved while prefix-similar tags are trimmed and missing dirs return 0."""
    missing_dir = tmp_path / "does-not-exist"
    assert compact_site_html(missing_dir) == 0

    html_file = tmp_path / "page.html"
    script_block = '<SCRIPT type="module">\n  export const x = 1;\n</script>'
    style_block = '<STYLE media="screen">\n  .box { color: #1d4ed8; }\n</STYLE>'
    raw_html = (
        "  <preface>\n"
        "    <section>\n"
        "      <span>trimmed</span>\n"
        "    </section>\n"
        "  </preface>\n"
        f"  {script_block}\n"
        f"  {style_block}\n"
    )
    html_file.write_text(raw_html, encoding="utf-8")

    compacted_count = compact_site_html(tmp_path)
    compacted = html_file.read_text(encoding="utf-8")

    assert compacted_count == 1
    assert "<preface>\n<section>\n<span>trimmed</span>\n</section>\n</preface>" in compacted
    assert script_block in compacted
    assert style_block in compacted


def test_generate_llms_files_omits_html_widgets_and_inline_scripts(tmp_path: Path) -> None:
    """Verify generate_llms_files omits included .html widgets and strips inline script/style blocks."""
    docs_dir = tmp_path / "docs"
    site_dir = tmp_path / "site"
    snippets_dir = docs_dir / "_snippets"
    snippets_dir.mkdir(parents=True)
    site_dir.mkdir(parents=True)

    (snippets_dir / "widget.html").write_text(
        "<div id='demo'>Widget</div><script>const secret = 1;</script>", encoding="utf-8"
    )
    (docs_dir / "index.md").write_text(
        "# Home\n\n"
        "Intro text.\n\n"
        '--8<-- "docs/_snippets/widget.html"\n\n'
        "<style>.inline { color: red; }</style>\n"
        "<script>console.log('inline');</script>\n",
        encoding="utf-8",
    )
    config_path = tmp_path / "zensical.toml"
    config_path.write_text(
        "[project]\n"
        'site_name = "SQLSpec Test"\n'
        'site_description = "Test docs"\n'
        'site_url = "https://sqlspec.dev/"\n'
        "nav = [\n"
        '  { "Home" = "index.md" },\n'
        "]\n",
        encoding="utf-8",
    )

    generate_llms_files(config_path=config_path, docs_dir=docs_dir, site_dir=site_dir)

    llms_full = (site_dir / "llms-full.txt").read_text(encoding="utf-8")
    assert "[Interactive HTML widget omitted; open https://sqlspec.dev/ in a browser.]" in llms_full
    assert "<script>" not in llms_full
    assert "<style>" not in llms_full
    assert "console.log" not in llms_full
    assert "Intro text." in llms_full


@pytest.mark.parametrize(("name", "theme"), [(name, theme) for name in DIAGRAM_NAMES for theme in ("light", "dark")])
def test_render_all_diagrams_produces_valid_light_and_dark_svgs(name: str, theme: Literal["light", "dark"]) -> None:
    """Verify render_all_diagrams emits all 14 XML-valid, theme-aware, offline-safe SVGs."""
    all_svgs = render_all_diagrams()
    expected_keys = {f"{item}-{mode}.svg" for item in DIAGRAM_NAMES for mode in ("light", "dark")}
    assert len(all_svgs) == 14
    assert set(all_svgs) == expected_keys

    svg_text = all_svgs[f"{name}-{theme}.svg"]
    root = ET.fromstring(svg_text)
    assert root.tag == "{http://www.w3.org/2000/svg}svg"
    assert root.attrib.get("viewBox")
    assert root.attrib.get("role") == "img"
    assert root.attrib.get("aria-label")
    assert root.find("{http://www.w3.org/2000/svg}title") is not None

    expected_canvas = "#ffffff" if theme == "light" else "#0f172a"
    assert f'fill="{expected_canvas}"' in svg_text
    assert not list(root.iter("{http://www.w3.org/2000/svg}script"))
    assert not list(root.iter("{http://www.w3.org/2000/svg}image"))
    stripped_xmlns = svg_text.replace('xmlns="http://www.w3.org/2000/svg"', "")
    assert "http://" not in stripped_xmlns
    assert "https://" not in stripped_xmlns

    if name == "parameter-pipeline":
        assert "1. Parse Parameters" in svg_text
        assert "2. SQLGlot-Compatible" in svg_text
        assert "3. Normalize &amp; Filter (SQLGlot)" in svg_text
        assert "4. Apply Parameter Transforms" in svg_text
        assert "WHERE name = :name AND status = :status" in svg_text


def test_render_diagram_rejects_invalid_name_or_theme() -> None:
    """Verify render_diagram raises KeyError for unknown names and ValueError for invalid themes."""
    with pytest.raises(KeyError):
        render_diagram("unknown-diagram", "light")
    with pytest.raises(ValueError):
        render_diagram("parameter-pipeline", cast("Literal['light', 'dark']", "sepia"))


def test_render_diagrams_cli_writes_checks_and_detects_staleness(tmp_path: Path) -> None:
    """Verify render_diagrams CLI detects missing, mutated, and unexpected SVGs and restores clean state."""
    target_dir = tmp_path / "diagrams"
    assert render_diagrams_main(["--check", "--output-dir", str(target_dir)]) == 1
    assert render_diagrams_main(["--output-dir", str(target_dir)]) == 0
    assert len(list(target_dir.glob("*.svg"))) == 14
    assert render_diagrams_main(["--check", "--output-dir", str(target_dir)]) == 0

    mutated = target_dir / "parameter-pipeline-light.svg"
    mutated.write_text(mutated.read_text(encoding="utf-8") + "\n", encoding="utf-8")
    assert render_diagrams_main(["--check", "--output-dir", str(target_dir)]) == 1

    extra = target_dir / "extra.svg"
    extra.write_text("<svg xmlns='http://www.w3.org/2000/svg'/>", encoding="utf-8")
    assert render_diagrams_main(["--check", "--output-dir", str(target_dir)]) == 1

    assert render_diagrams_main(["--output-dir", str(target_dir)]) == 0
    assert not extra.exists()
    assert render_diagrams_main(["--check", "--output-dir", str(target_dir)]) == 0


def test_checked_in_diagrams_are_up_to_date() -> None:
    """Verify checked-in SVG diagrams in docs/assets/diagrams match render_diagrams.py output."""
    assert sync_diagrams(Path("docs/assets/diagrams"), check=True) == []


@pytest.mark.parametrize("rel_svg", _EXPECTED_LOGO_SVGS)
def test_ecosystem_logo_svg_inventory_and_xml_hygiene(rel_svg: str) -> None:
    """Verify all 35 ecosystem SVGs exist, parse cleanly without external links, and match ATTRIBUTION.txt."""
    assets_dir = Path("docs/assets")
    logos_dir = assets_dir / "logos"
    actual_svgs = sorted(path.relative_to(logos_dir).as_posix() for path in logos_dir.rglob("*.svg"))
    assert len(actual_svgs) == _EXPECTED_LOGO_COUNT
    assert tuple(actual_svgs) == _EXPECTED_LOGO_SVGS
    assert not list(logos_dir.rglob("*.png"))
    assert not list(assets_dir.rglob("*.md"))

    attribution = logos_dir / "ATTRIBUTION.txt"
    assert attribution.is_file()
    attribution_text = attribution.read_text(encoding="utf-8")
    svg_path = logos_dir / rel_svg
    assert svg_path.name in attribution_text

    raw_svg = svg_path.read_text(encoding="utf-8")
    root = ET.fromstring(raw_svg)
    assert root.tag == "{http://www.w3.org/2000/svg}svg"
    assert root.attrib.get("viewBox")
    assert not list(root.iter("{http://www.w3.org/2000/svg}script"))
    assert not list(root.iter("{http://www.w3.org/2000/svg}image"))
    stripped_xmlns = raw_svg.replace('xmlns="http://www.w3.org/2000/svg"', "")
    assert "http://" not in stripped_xmlns
    assert "https://" not in stripped_xmlns
    assert "/home/" not in raw_svg
    assert "/scratch/" not in raw_svg
    assert "/Users/" not in raw_svg


def test_unused_root_assets_pruned_and_brand_assets_retained() -> None:
    """Verify unused root assets are deleted while borderless SVG logos and brand assets stay intact."""
    assets_dir = Path("docs/assets")
    assert all(not (assets_dir / name).exists() for name in _PRUNED_ROOT_ASSETS)
    assert all((assets_dir / name).is_file() for name in _RETAINED_BRAND_ASSETS)
    assert all(
        'x="8" y="8" width="240" height="240"' not in (assets_dir / brand).read_text(encoding="utf-8")
        for brand in ("logo.svg", "favicon.svg")
    )
    assert all(
        'class="badge-bg"' not in (assets_dir / brand).read_text(encoding="utf-8")
        for brand in ("logo.svg", "favicon.svg")
    )


def test_extra_css_defines_logo_grid_and_diagram_classes() -> None:
    """Verify docs/stylesheets/extra.css excludes logo cards from underlines and defines grid/diagram rules."""
    css_text = Path("docs/stylesheets/extra.css").read_text(encoding="utf-8")
    assert css_text.count(":not(.sqlspec-logo-card)") >= 2
    assert ".sqlspec-logo-grid" in css_text
    assert ".md-typeset a.sqlspec-logo-card" in css_text
    assert ".sqlspec-icon--mono" in css_text
    assert ".sqlspec-diagram" in css_text


def test_parameter_pipeline_widget_contract() -> None:
    """Verify parameter_pipeline_explorer.html obeys the zero-CDN widget contract."""
    text = _assert_zero_cdn_widget_contract(
        Path("tools/docs/includes/parameter_pipeline_explorer.html"), ".sqlspec-widget--pipeline"
    )
    assert 'id="sqlspec-parameter-pipeline-explorer"' in text


def test_parameter_pipeline_widget_covers_controls_and_dialects() -> None:
    """Verify parameter_pipeline_explorer.html covers all styles, filters, 8 adapters, and 4 stages."""
    text = Path("tools/docs/includes/parameter_pipeline_explorer.html").read_text(encoding="utf-8")
    for input_style in ("named", "qmark", "dollar", "pyformat"):
        assert f'data-input-style="{input_style}"' in text
    for filter_name in ("none", "limit", "search"):
        assert f'data-filter="{filter_name}"' in text
    for adapter in ("asyncpg", "psycopg", "sqlite", "oracledb", "mysql", "bigquery", "spanner", "mssql"):
        assert f'value="{adapter}"' in text
    for stage_label in (
        "Stage 1",
        "Stage 2",
        "Stage 3",
        "Stage 4",
        "Parse Parameters",
        "SQLGlot-Compatible SQL",
        "SQLGlot Normalize & Filter",
        "Wire SQL & Bound Args",
    ):
        assert stage_label in text
    assert "FETCH FIRST" in text
    assert "ORDER BY (SELECT NULL)" in text
    assert "20, 10" in text


def test_parameter_pipeline_widget_compaction_and_llms_omission(tmp_path: Path) -> None:
    """Verify parameter_pipeline_explorer.html survives compaction and is omitted from llms-full.txt."""
    _assert_widget_compaction_and_llms_omission(
        tmp_path, "tools/docs/includes/parameter_pipeline_explorer.html", "/guide/"
    )


def test_adapter_explorer_widget_contract(tmp_path: Path) -> None:
    """Verify adapter_explorer.html obeys the zero-CDN widget contract and postbuild rules."""
    text = _assert_zero_cdn_widget_contract(
        Path("tools/docs/includes/adapter_explorer.html"), ".sqlspec-widget--adapters"
    )
    assert 'id="sqlspec-adapter-explorer"' in text
    _assert_widget_compaction_and_llms_omission(tmp_path, "tools/docs/includes/adapter_explorer.html", "/databases/")


def test_adapter_explorer_catalog_matches_live_ast_and_assets() -> None:
    """Verify embedded 27-adapter JSON catalog matches live config.py ClassVars, SVG logos, and guide pages."""
    widget_text = Path("tools/docs/includes/adapter_explorer.html").read_text(encoding="utf-8")
    parser = _WidgetStructureParser()
    parser.feed(widget_text)
    parser.close()
    assert len(parser.catalog_chunks) == 1

    catalog: list[dict[str, Any]] = json.loads(parser.catalog_chunks[0])
    assert len(catalog) == 27

    before_modules = set(sys.modules)
    ast_flags = _parse_adapter_config_flags_via_ast(Path("sqlspec/adapters"))
    after_modules = set(sys.modules)
    assert after_modules == before_modules
    assert len(ast_flags) == 27

    by_id = {entry["id"]: entry for entry in catalog}
    assert set(by_id) == set(ast_flags)

    tenant_count = 0
    for adapter, expected in ast_flags.items():
        record = by_id[adapter]
        assert record["arrowExport"] is expected["supports_native_arrow_export"], adapter
        assert record["arrowImport"] is expected["supports_native_arrow_import"], adapter
        assert record["parquetExport"] is expected["supports_native_parquet_export"], adapter
        assert record["parquetImport"] is expected["supports_native_parquet_import"], adapter
        assert record["tenant"] is expected["supports_tenant_strategy"], adapter
        if record["tenant"]:
            tenant_count += 1

        icon_rel = str(record["icon"])
        assert icon_rel.startswith("../assets/logos/databases/"), adapter
        icon_file = (Path("docs/databases") / icon_rel).resolve()
        assert icon_file.is_file(), f"{adapter}: missing icon {icon_file}"

        guide_rel = str(record["guide"]).strip("/")
        guide_md = Path("docs/databases") / f"{guide_rel}.md"
        assert guide_md.is_file(), f"{adapter}: missing guide {guide_md}"

    assert tenant_count == 13


def test_commit_mode_stepper_widget_contract() -> None:
    """Verify commit_mode_stepper.html obeys the zero-CDN widget contract."""
    text = _assert_zero_cdn_widget_contract(
        Path("tools/docs/includes/commit_mode_stepper.html"), ".sqlspec-widget--commit"
    )
    assert 'id="sqlspec-commit-mode-stepper"' in text


def test_commit_mode_stepper_modes_statuses_and_postbuild(tmp_path: Path) -> None:
    """Verify commit_mode_stepper.html covers all commit modes, statuses, thresholds, and postbuild rules."""
    text = Path("tools/docs/includes/commit_mode_stepper.html").read_text(encoding="utf-8")
    for mode in ("autocommit", "autocommit_include_redirect", "manual"):
        assert f'data-commit-mode="{mode}"' in text
    for status_code in ("200", "302", "400", "500"):
        assert f'data-http-status="{status_code}"' in text
    assert "200 <= status < 300" in text
    assert "200 <= status < 400" in text
    _assert_widget_compaction_and_llms_omission(tmp_path, "tools/docs/includes/commit_mode_stepper.html", "/guide/")


class _WidgetStructureParser(HTMLParser):
    """Inspect static widget markup for headings and JSON catalog scripts."""

    def __init__(self) -> None:
        super().__init__(convert_charrefs=True)
        self.heading_tags: list[str] = []
        self.catalog_chunks: list[str] = []
        self._in_catalog: bool = False

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        if tag in {"h1", "h2", "h3", "h4"}:
            self.heading_tags.append(tag)
        if tag == "script":
            attr_map = dict(attrs)
            if attr_map.get("type") == "application/json" and "data-adapter-catalog" in attr_map:
                self._in_catalog = True

    def handle_data(self, data: str) -> None:
        if self._in_catalog:
            self.catalog_chunks.append(data)

    def handle_endtag(self, tag: str) -> None:
        if tag == "script" and self._in_catalog:
            self._in_catalog = False


def _assert_zero_cdn_widget_contract(widget_path: Path, expected_class: str) -> str:
    """Verify a documentation HTML widget meets zero-CDN, size, theme, heading, and safe-JS rules."""
    assert widget_path.is_file(), f"Missing widget file: {widget_path}"
    raw_bytes = widget_path.read_bytes()
    assert len(raw_bytes) <= 14_336, f"{widget_path} is {len(raw_bytes)} bytes (limit: 14336)"

    text = raw_bytes.decode("utf-8")
    lowered = text.lower()
    assert "http://" not in lowered
    assert "https://" not in lowered
    assert not re.search(r"<script\b[^>]*\bsrc=", lowered)
    assert not re.search(r"<link\b[^>]*\bhref=", lowered)
    assert expected_class in text
    assert '[data-md-color-scheme="slate"]' in text
    assert "html.dark" in text
    assert "max-width:720px" in text or "max-width: 720px" in text
    assert "dataset.initialized" in text
    assert 'aria-live="polite"' in text
    assert ".innerHTML" not in text

    for phrase in BANNED_PHRASES:
        assert phrase not in text

    parser = _WidgetStructureParser()
    parser.feed(text)
    parser.close()
    assert not parser.heading_tags, f"{widget_path} must not emit h1-h4 tags: {parser.heading_tags}"
    return text


def _assert_widget_compaction_and_llms_omission(tmp_path: Path, widget_rel_path: str, expected_url_suffix: str) -> None:
    """Verify compact_site_html preserves widget script/style and generate_llms_files omits the widget."""
    widget_text = Path(widget_rel_path).read_text(encoding="utf-8")
    site_dir = tmp_path / "site"
    site_dir.mkdir(parents=True)
    built_page = site_dir / "page.html"
    built_page.write_text(
        f"<!doctype html>\n<html>\n  <body>\n    {widget_text}\n  </body>\n</html>\n", encoding="utf-8"
    )

    compact_site_html(site_dir)
    compacted = built_page.read_text(encoding="utf-8")
    style_match = re.search(r"<style\b[^>]*>.*?</style>", widget_text, re.DOTALL)
    assert style_match is not None
    assert style_match.group(0) in compacted
    for script_match in re.finditer(r"<script\b[^>]*>.*?</script>", widget_text, re.DOTALL):
        assert script_match.group(0) in compacted

    docs_dir = tmp_path / "docs"
    docs_dir.mkdir(parents=True)
    target_widget = tmp_path / widget_rel_path
    target_widget.parent.mkdir(parents=True, exist_ok=True)
    target_widget.write_text(widget_text, encoding="utf-8")

    md_rel = "guide.md" if expected_url_suffix == "/guide/" else "databases/index.md"
    md_file = docs_dir / md_rel
    md_file.parent.mkdir(parents=True, exist_ok=True)
    md_file.write_text(f'# Guide\n\nIntro paragraph.\n\n--8<-- "{widget_rel_path}"\n', encoding="utf-8")

    config_path = tmp_path / "zensical.toml"
    config_path.write_text(
        '[project]\nsite_name = "SQLSpec Test"\nsite_url = "https://sqlspec.dev/"\n'
        f'nav = [\n  {{ "Guide" = "{md_rel}" }},\n]\n',
        encoding="utf-8",
    )

    llms_site = tmp_path / "llms_site"
    generate_llms_files(config_path=config_path, docs_dir=docs_dir, site_dir=llms_site)
    llms_full = (llms_site / "llms-full.txt").read_text(encoding="utf-8")
    assert (
        f"[Interactive HTML widget omitted; open https://sqlspec.dev{expected_url_suffix} in a browser.]" in llms_full
    )
    assert "<script" not in llms_full
    assert "<style" not in llms_full


def _parse_adapter_config_flags_via_ast(adapters_dir: Path) -> dict[str, dict[str, bool]]:
    """Parse adapter config.py ClassVar capability flags via ast.parse without importing drivers."""
    flag_keys: tuple[str, ...] = (
        "supports_native_arrow_export",
        "supports_native_arrow_import",
        "supports_native_parquet_export",
        "supports_native_parquet_import",
        "supports_tenant_strategy",
    )
    results: dict[str, dict[str, bool]] = {}
    for init_file in sorted(adapters_dir.glob("*/__init__.py")):
        adapter = init_file.parent.name
        flags: dict[str, bool] = dict.fromkeys(flag_keys, False)
        config_file = init_file.parent / "config.py"
        if config_file.is_file():
            tree = ast.parse(config_file.read_text(encoding="utf-8"), filename=str(config_file))
            for node in tree.body:
                if not isinstance(node, ast.ClassDef):
                    continue
                for stmt in node.body:
                    if (
                        isinstance(stmt, ast.AnnAssign)
                        and isinstance(stmt.target, ast.Name)
                        and stmt.target.id in flags
                        and isinstance(stmt.value, ast.Constant)
                        and isinstance(stmt.value.value, bool)
                    ):
                        flags[stmt.target.id] = flags[stmt.target.id] or stmt.value.value
                    elif (
                        isinstance(stmt, ast.Assign)
                        and isinstance(stmt.value, ast.Constant)
                        and isinstance(stmt.value.value, bool)
                    ):
                        for target in stmt.targets:
                            if isinstance(target, ast.Name) and target.id in flags:
                                flags[target.id] = flags[target.id] or stmt.value.value
        results[adapter] = flags
    return results
