"""Tests for filling SQL-file slots through ``get_sql(name, **slots)``."""

from pathlib import Path

import pytest
from sqlglot import exp

from sqlspec import SQLSpec
from sqlspec import loader as loader_module
from sqlspec.core import SQL, LimitOffsetFilter, ParameterDeclaration
from sqlspec.exceptions import SQLFileParseError, SQLSlotError
from sqlspec.loader import SlotDeclaration, SQLFileLoader
from tests.conftest import requires_patchable_internals

PLAIN_QUERY_SQL = """

-- name: plain_query
SELECT id FROM decision
"""


def _normalize(sql: str) -> str:
    return " ".join(sql.split())


@pytest.fixture
def loader(tmp_path: Path, effort_sql: str) -> SQLFileLoader:
    path = tmp_path / "effort.sql"
    path.write_text(effort_sql + PLAIN_QUERY_SQL)
    sql_loader = SQLFileLoader()
    sql_loader.load_sql(path)
    return sql_loader


def test_defaults_fill(loader: SQLFileLoader) -> None:
    stmt = loader.get_sql("list_efforts")

    assert "WHERE TRUE ORDER BY e.id" in _normalize(stmt.sql)
    assert "/* slot:" not in stmt.sql
    assert "/* include:" not in stmt.sql
    assert stmt.named_parameters == {}


def test_str_expression_sql_values(loader: SQLFileLoader) -> None:
    by_str = loader.get_sql("list_efforts", order_by="e.journey, e.id DESC")
    by_expression = loader.get_sql("count_efforts", predicates=exp.column("journey").eq("modernize"))
    by_sql = loader.get_sql("count_efforts", predicates=SQL("e.journey = 'lift'"))

    assert "WHERE TRUE ORDER BY e.journey, e.id DESC" in _normalize(by_str.sql)
    assert _normalize(by_expression.sql).endswith("WHERE journey = 'modernize'")
    assert _normalize(by_sql.sql).endswith("WHERE e.journey = 'lift'")


def test_expression_value_uses_dialect(tmp_path: Path) -> None:
    path = tmp_path / "users.sql"
    path.write_text("-- name: q\n-- dialect: mysql\nSELECT id FROM users WHERE /* slot: predicates */\n")
    sql_loader = SQLFileLoader()
    sql_loader.load_sql(path)

    stmt = sql_loader.get_sql("q", predicates=exp.column("name").ilike("%a%"))

    assert "LOWER(name) LIKE LOWER('%a%')" in stmt.sql


def test_sql_value_merges_parameters(loader: SQLFileLoader) -> None:
    stmt = loader.get_sql("list_efforts", predicates=SQL("e.journey = :journey", journey="modernize"))

    assert "WHERE e.journey = :journey ORDER BY e.id" in _normalize(stmt.sql)
    assert stmt.named_parameters == {"journey": "modernize"}


def test_sql_value_with_positional_parameters_raises(loader: SQLFileLoader) -> None:
    with pytest.raises(SQLSlotError, match="positional"):
        loader.get_sql("count_efforts", predicates=SQL("e.journey = ?", "modernize"))


def test_unsupported_value_type_raises(loader: SQLFileLoader) -> None:
    with pytest.raises(TypeError, match=r"slot .predicates. value must be"):
        loader.get_sql("count_efforts", predicates=42)


def test_missing_slot_raises(loader: SQLFileLoader) -> None:
    with pytest.raises(SQLSlotError, match="count_efforts") as exc_info:
        loader.get_sql("count_efforts")

    assert "predicates" in str(exc_info.value)
    assert exc_info.value.statement == "count_efforts"


@pytest.mark.parametrize("name", ["list_efforts", "plain_query"])
def test_unknown_slot_raises(loader: SQLFileLoader, name: str) -> None:
    with pytest.raises(SQLSlotError, match="limit_rows"):
        loader.get_sql(name, limit_rows="10")


def test_parameter_collision_raises(tmp_path: Path, loader: SQLFileLoader) -> None:
    path = tmp_path / "two.sql"
    path.write_text("-- name: two_slots\nSELECT id FROM t WHERE /* slot: first */ AND /* slot: second */\n")
    loader.load_sql(path)

    with pytest.raises(SQLSlotError, match="'p'"):
        loader.get_sql("two_slots", first=SQL("a = :p", p=1), second=SQL("b = :p", p=2))
    with pytest.raises(SQLSlotError, match="workspace_id"):
        loader.get_sql("count_efforts", predicates=SQL("e.workspace_id = :workspace_id", workspace_id="other"))


def test_param_check_runs_on_final_text(tmp_path: Path, loader: SQLFileLoader) -> None:
    path = tmp_path / "checked.sql"
    path.write_text("-- name: needs_journey\n-- param: journey str\nSELECT id FROM t WHERE /* slot: predicates */\n")
    loader.load_sql(path)

    assert "workspace_id" in loader.get_sql("count_efforts", predicates="TRUE").sql
    filled = loader.get_sql("needs_journey", predicates=SQL("journey = :journey", journey="lift"))
    assert filled.named_parameters == {"journey": "lift"}
    with pytest.raises(SQLFileParseError, match="journey"):
        loader.get_sql("needs_journey", predicates="TRUE")


def test_cache_only_default_form(loader: SQLFileLoader) -> None:
    default_form = loader.get_sql("list_efforts")

    assert loader.get_sql("list_efforts") is default_form
    filled = loader.get_sql("list_efforts", order_by="e.id")
    assert filled is not default_form
    assert loader.get_sql("list_efforts", order_by="e.id") is not filled
    assert loader.get_sql("list_efforts") is default_form
    assert loader.get_sql("plain_query") is loader.get_sql("plain_query")


def test_sqlspec_get_sql_forwards_slots(tmp_path: Path, effort_sql: str) -> None:
    path = tmp_path / "effort.sql"
    path.write_text(effort_sql)
    spec = SQLSpec()
    spec.load_sql_files(path)

    stmt = spec.get_sql("list_efforts", order_by="e.journey")

    assert "ORDER BY e.journey" in _normalize(stmt.sql)
    with pytest.raises(SQLSlotError, match="count_efforts"):
        spec.get_sql("count_efforts")


def test_add_named_sql_resolves_includes_and_fills_slots() -> None:
    sql_loader = SQLFileLoader()
    sql_loader.add_fragment("scoped", "t.workspace_id = :workspace_id")
    sql_loader.add_named_sql(
        "scoped_rows",
        "SELECT id FROM t WHERE /* include: scoped */ AND /* slot: predicates */",
        parameters=[ParameterDeclaration("workspace_id", "str")],
    )

    assert sql_loader.get_query_text("scoped_rows") == (
        "SELECT id FROM t WHERE t.workspace_id = :workspace_id AND /* slot: predicates */"
    )
    assert sql_loader.get_query_slots("scoped_rows") == (SlotDeclaration("predicates"),)
    with pytest.raises(SQLSlotError, match="predicates"):
        sql_loader.get_sql("scoped_rows")
    filled = sql_loader.get_sql("scoped_rows", predicates="t.id > 1")
    assert _normalize(filled.sql) == "SELECT id FROM t WHERE t.workspace_id = :workspace_id AND t.id > 1"


def test_sql_value_with_filters_raises(loader: SQLFileLoader) -> None:
    filtered = SQL("e.journey = :journey", LimitOffsetFilter(10, 0), journey="modernize")

    with pytest.raises(SQLSlotError, match="filters"):
        loader.get_sql("count_efforts", predicates=filtered)


def test_repeated_parameter_with_equal_value_is_not_a_collision(tmp_path: Path, loader: SQLFileLoader) -> None:
    path = tmp_path / "repeated.sql"
    path.write_text("-- name: repeated\nSELECT id FROM t WHERE /* slot: first */ OR /* slot: second */\n")
    loader.load_sql(path)
    shared = SQL("kind = :kind", kind="a")

    same_object = loader.get_sql("repeated", first=shared, second=shared)
    equal_values = loader.get_sql("repeated", first=shared, second=SQL("alt_kind = :kind", kind="a"))

    assert same_object.named_parameters == {"kind": "a"}
    assert _normalize(same_object.sql) == "SELECT id FROM t WHERE kind = :kind OR kind = :kind"
    assert equal_values.named_parameters == {"kind": "a"}
    with pytest.raises(SQLSlotError, match="'kind'"):
        loader.get_sql("repeated", first=shared, second=SQL("alt_kind = :kind", kind="b"))


def test_sql_value_slot_returns_compiled_expression(loader: SQLFileLoader) -> None:
    """Parameterized SQL slot values must still return a compiled SQL object with expression populated."""
    stmt = loader.get_sql("list_efforts", predicates=SQL("e.journey = :journey", journey="modernize"))

    assert stmt.expression is not None
    assert stmt.named_parameters == {"journey": "modernize"}


def test_reload_changed_files_preserves_multiple_namespaces(tmp_path: Path) -> None:
    """Reloading a changed SQL file loaded under multiple namespaces must preserve all namespaces."""
    sql_file = tmp_path / "shared_ns.sql"
    sql_file.write_text("-- name: fetch_val\nSELECT 1 AS val;\n")
    sql_loader = SQLFileLoader()
    sql_loader._load_single_file(sql_file, None)
    sql_loader._load_single_file(sql_file, "reporting")

    assert sql_loader.has_query("fetch_val")
    assert sql_loader.has_query("reporting.fetch_val")

    sql_file.write_text("-- name: fetch_val\nSELECT 2 AS val;\n")
    reloaded = sql_loader._reload_changed_files()

    assert str(sql_file) in reloaded
    assert sql_loader.has_query("fetch_val")
    assert sql_loader.has_query("reporting.fetch_val")
    assert "SELECT 2" in sql_loader.get_query_text("fetch_val")
    assert "SELECT 2" in sql_loader.get_query_text("reporting.fetch_val")


@requires_patchable_internals
def test_get_sql_fills_slots_without_comment_rescans_after_load(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Slotted queries scan comments once at load time and zero times across get_sql calls."""
    sql_file = tmp_path / "slotted.sql"
    sql_file.write_text(
        "-- name: search_items\n"
        "-- slot: order_by = i.id\n"
        "SELECT i.id, '/* slot: literal_fake */' AS marker, \"/* slot: ident_fake */\" AS col\n"
        "FROM items i\n"
        "-- /* slot: line_comment_fake */\n"
        "/* regular block comment */\n"
        "WHERE i.tenant_id = :tenant_id AND /* slot: predicates */\n"
        "ORDER BY /* slot: order_by */\n",
        encoding="utf-8",
    )

    scan_calls = 0
    real_scan = loader_module._scan_sql_comments

    def counting_scan(text: str) -> list[tuple[int, int, bool]]:
        nonlocal scan_calls
        scan_calls += 1
        return real_scan(text)

    monkeypatch.setattr(loader_module, "_scan_sql_comments", counting_scan)

    sql_loader = SQLFileLoader()
    sql_loader.load_sql(sql_file)
    assert scan_calls == 1

    named_stmt = sql_loader._queries["search_items"]
    assert named_stmt.declared_slots == (SlotDeclaration("order_by", "i.id"), SlotDeclaration("predicates", None))
    assert named_stmt.declared_slots == named_stmt.slots
    assert [slot_name for _, _, slot_name in named_stmt.slot_spans] == ["predicates", "order_by"]

    scan_calls = 0
    by_str = sql_loader.get_sql("search_items", predicates="i.active = TRUE", order_by="i.name DESC")
    by_expr = sql_loader.get_sql("search_items", predicates=exp.column("status").eq("open"))
    by_sql = sql_loader.get_sql("search_items", predicates=SQL("i.owner_id = :owner_id", owner_id=7))

    assert "WHERE i.tenant_id = :tenant_id AND i.active = TRUE ORDER BY i.name DESC" in _normalize(by_str.sql)
    assert "'/* slot: literal_fake */'" in by_str.sql
    assert "WHERE i.tenant_id = :tenant_id AND status = 'open' ORDER BY i.id" in _normalize(by_expr.sql)
    assert "WHERE i.tenant_id = :tenant_id AND i.owner_id = :owner_id ORDER BY i.id" in _normalize(by_sql.sql)
    assert by_sql.named_parameters == {"owner_id": 7}
    assert sql_loader.get_query_slots("search_items") == (
        SlotDeclaration("order_by", "i.id"),
        SlotDeclaration("predicates", None),
    )

    with pytest.raises(SQLSlotError, match="predicates"):
        sql_loader.get_sql("search_items")
    with pytest.raises(SQLSlotError, match="extra_slot"):
        sql_loader.get_sql("search_items", predicates="TRUE", extra_slot="1")
    with pytest.raises(SQLSlotError, match="tenant_id"):
        sql_loader.get_sql("search_items", predicates=SQL("i.tenant_id = :tenant_id", tenant_id=99))

    assert scan_calls == 0


@requires_patchable_internals
def test_get_sql_with_includes_caches_resolved_slot_spans(
    loader: SQLFileLoader, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Include-bearing slotted queries cache resolved slot spans and avoid comment rescans on subsequent calls."""
    default_stmt = loader.get_sql("list_efforts")
    assert "WHERE TRUE ORDER BY e.id" in _normalize(default_stmt.sql)

    scan_calls = 0
    real_scan = loader_module._scan_sql_comments

    def counting_scan(text: str) -> list[tuple[int, int, bool]]:
        nonlocal scan_calls
        scan_calls += 1
        return real_scan(text)

    monkeypatch.setattr(loader_module, "_scan_sql_comments", counting_scan)

    by_str = loader.get_sql("list_efforts", order_by="e.journey DESC")
    by_expr = loader.get_sql("list_efforts", predicates=exp.column("journey").eq("lift"))
    by_sql = loader.get_sql("list_efforts", predicates=SQL("e.journey = :journey", journey="modernize"))

    assert "ORDER BY e.journey DESC" in _normalize(by_str.sql)
    assert "WHERE journey = 'lift' ORDER BY e.id" in _normalize(by_expr.sql)
    assert "WHERE e.journey = :journey ORDER BY e.id" in _normalize(by_sql.sql)
    assert by_sql.named_parameters == {"journey": "modernize"}
    assert len(loader.get_query_slots("list_efforts")) == 2
    assert scan_calls == 0

    loader.add_fragment("extra_unused_fragment", "1 = 1")
    assert loader._resolved_slots == {}
    after_invalidation = loader.get_sql("list_efforts", order_by="e.id")
    assert "ORDER BY e.id" in _normalize(after_invalidation.sql)


@requires_patchable_internals
def test_parameterized_sql_slot_single_pass_handles_mixed_slots_and_collisions(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Single-pass slot substitution handles repeated markers, line comments, and placeholder collisions."""
    sql_file = tmp_path / "mixed.sql"
    sql_file.write_text(
        "-- name: mixed_slots\n"
        "-- slot: fallback = 1 = 1\n"
        "SELECT id FROM items\n"
        "WHERE /* slot: first */ AND /* slot: second */ AND /* slot: first */ AND /* slot: fallback */\n",
        encoding="utf-8",
    )
    sql_loader = SQLFileLoader()
    sql_loader.load_sql(sql_file)

    scan_calls = 0
    real_scan = loader_module._scan_sql_comments

    def counting_scan(text: str) -> list[tuple[int, int, bool]]:
        nonlocal scan_calls
        scan_calls += 1
        return real_scan(text)

    monkeypatch.setattr(loader_module, "_scan_sql_comments", counting_scan)

    stmt = sql_loader.get_sql(
        "mixed_slots",
        first=SQL("owner_id = :owner_id", owner_id=42),
        second="status = 'active' -- keep trailing comment safe",
    )
    assert (
        "WHERE owner_id = :owner_id AND status = 'active' -- keep trailing comment safe\n AND owner_id = :owner_id AND 1 = 1"
        in stmt.sql
    )
    assert stmt.named_parameters == {"owner_id": 42}

    with pytest.raises(SQLSlotError, match="owner_id"):
        sql_loader.get_sql(
            "mixed_slots", first=SQL("owner_id = :owner_id", owner_id=42), second="backup_owner = :owner_id"
        )

    assert scan_calls == 0
