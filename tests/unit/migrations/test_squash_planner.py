"""Unit tests for migration squash planning, validation, grouping, extraction, and content generation."""

import ast
from pathlib import Path
from typing import Any, Literal

import pytest

from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.data_dictionary import DDLResult, MetadataResult, ObjectIdentity
from sqlspec.exceptions import MigrationError, SquashValidationError
from sqlspec.migrations.context import MigrationContext
from sqlspec.migrations.runner import SyncMigrationRunner, extract_replaces_versions
from sqlspec.migrations.squash import (
    MigrationSquasher,
    SquashPlan,
    group_migrations_by_type,
    parse_version_range,
    schema_ddl_statements,
)
from sqlspec.migrations.templates import (
    MigrationTemplateProfile,
    MigrationTemplateSettings,
    PythonTemplateDefinition,
    SQLTemplateDefinition,
    build_template_settings,
)
from sqlspec.migrations.validation import (
    validate_extension_consistency,
    validate_squash_idempotency,
    validate_squash_range,
)


def _write_sql(path: Path, version: str, up_sql: str, down_sql: str | None = None) -> Path:
    parts = [f"-- name: migrate-{version}-up", up_sql]
    if down_sql is not None:
        parts.extend(["", f"-- name: migrate-{version}-down", down_sql])
    path.write_text("\n".join(parts) + "\n", encoding="utf-8")
    return path


def test_squash_plan_instantiation_and_source_versions(tmp_path: Path) -> None:
    """SquashPlan stores source migrations, target path, description, and source_versions."""
    plan = SquashPlan(
        source_migrations=[("0001", tmp_path / "0001_initial.sql"), ("0002", tmp_path / "0002_users.sql")],
        target_version="0001",
        target_path=tmp_path / "0001_release.sql",
        description="Release 1.0",
        source_versions=["0001", "0002"],
    )
    assert plan.target_version == "0001"
    assert plan.description == "Release 1.0"
    assert len(plan.source_migrations) == 2
    assert plan.source_versions == ["0001", "0002"]


def test_squash_validation_error_contract() -> None:
    """SquashValidationError inherits from MigrationError and preserves its message."""
    assert issubclass(SquashValidationError, MigrationError)
    error = SquashValidationError("Gap detected between versions 0002 and 0004")
    assert "Gap detected" in str(error)
    with pytest.raises(SquashValidationError, match="Invalid squash range"):
        raise SquashValidationError("Invalid squash range")


def test_migration_squasher_instantiation_and_defaults(tmp_path: Path) -> None:
    """MigrationSquasher defaults to concat strategy, accepts template settings, and rejects unknown strategies."""
    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(migrations_path=tmp_path, runner=runner)
    assert squasher.migrations_path == tmp_path
    assert squasher.runner is runner
    assert squasher.strategy == "concat"

    template_settings = build_template_settings({})
    custom_squasher = MigrationSquasher(migrations_path=tmp_path, runner=runner, template_settings=template_settings)
    assert custom_squasher.template_settings is template_settings

    plan = SquashPlan(
        source_migrations=[], target_version="0001", target_path=tmp_path / "x.sql", description="x", source_versions=[]
    )
    assert plan.strategy == "concat"
    with pytest.raises(SquashValidationError, match="Expected 'concat', 'ddl', or 'schema'"):
        MigrationSquasher(tmp_path, runner, strategy="fold")


def test_group_migrations_by_type_variants() -> None:
    """group_migrations_by_type groups consecutive SQL/Python runs and handles empty input."""
    assert group_migrations_by_type([]) == []

    all_sql = [("0001", Path("0001_a.sql")), ("0002", Path("0002_b.sql")), ("0003", Path("0003_c.sql"))]
    sql_groups = group_migrations_by_type(all_sql)
    assert len(sql_groups) == 1
    assert sql_groups[0][0] == "sql"
    assert len(sql_groups[0][1]) == 3

    all_py = [("0001", Path("0001_a.py")), ("0002", Path("0002_b.py"))]
    py_groups = group_migrations_by_type(all_py)
    assert len(py_groups) == 1
    assert py_groups[0][0] == "py"
    assert len(py_groups[0][1]) == 2

    alternating = [("0001", Path("0001_a.sql")), ("0002", Path("0002_b.py")), ("0003", Path("0003_c.sql"))]
    alt_groups = group_migrations_by_type(alternating)
    assert [kind for kind, _ in alt_groups] == ["sql", "py", "sql"]

    consecutive = [
        ("0001", Path("0001_a.sql")),
        ("0002", Path("0002_b.sql")),
        ("0003", Path("0003_c.py")),
        ("0004", Path("0004_d.py")),
    ]
    consec_groups = group_migrations_by_type(consecutive)
    assert [(kind, len(items)) for kind, items in consec_groups] == [("sql", 2), ("py", 2)]


def test_plan_squash_valid_partial_and_single_ranges(tmp_path: Path) -> None:
    """plan_squash builds plans for full, partial, and single-migration ranges using real files."""
    _write_sql(tmp_path / "0001_initial.sql", "0001", "CREATE TABLE t1 (id INT);")
    _write_sql(tmp_path / "0002_users.sql", "0002", "CREATE TABLE t2 (id INT);")
    _write_sql(tmp_path / "0003_posts.sql", "0003", "CREATE TABLE t3 (id INT);")
    _write_sql(tmp_path / "0004_comments.sql", "0004", "CREATE TABLE t4 (id INT);")

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)

    full_plans = squasher.plan_squash("0001", "0003", "release_1")
    assert len(full_plans) == 1
    assert full_plans[0].target_version == "0001"
    assert full_plans[0].description == "release_1"
    assert full_plans[0].source_versions == ["0001", "0002", "0003"]
    assert full_plans[0].target_path == tmp_path / "0001_release_1.sql"

    partial_plans = squasher.plan_squash("0002", "0003", "feature_users")
    assert len(partial_plans) == 1
    assert partial_plans[0].target_version == "0002"
    assert partial_plans[0].source_versions == ["0002", "0003"]

    single_plans = squasher.plan_squash("0001", "0001", "single")
    assert len(single_plans) == 1
    assert single_plans[0].source_versions == ["0001"]


def test_plan_squash_rejects_invalid_gap_and_missing_ranges(tmp_path: Path) -> None:
    """plan_squash rejects reversed, missing, and gapped ranges."""
    _write_sql(tmp_path / "0001_initial.sql", "0001", "CREATE TABLE t1 (id INT);")
    _write_sql(tmp_path / "0003_posts.sql", "0003", "CREATE TABLE t3 (id INT);")

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)

    with pytest.raises(SquashValidationError, match="Invalid range"):
        squasher.plan_squash("0003", "0001", "invalid")

    with pytest.raises(SquashValidationError, match="Gap detected"):
        squasher.plan_squash("0001", "0003", "with_gap")

    with pytest.raises(SquashValidationError, match="not found"):
        squasher.plan_squash("0001", "0005", "missing_end")


def test_plan_squash_mixed_sql_and_python_migrations(tmp_path: Path) -> None:
    """plan_squash emits single plans for homogeneous sets and sequential plans for mixed SQL/Python sets."""
    py_only_dir = tmp_path / "py_only"
    py_only_dir.mkdir()
    (py_only_dir / "0001_initial.py").write_text("def up():\n    return ['CREATE TABLE t1 (id INT);']\n")
    (py_only_dir / "0002_users.py").write_text("def up():\n    return ['CREATE TABLE t2 (id INT);']\n")
    py_plans = MigrationSquasher(py_only_dir, SyncMigrationRunner(py_only_dir)).plan_squash("0001", "0002", "release_1")
    assert len(py_plans) == 1
    assert py_plans[0].target_version == "0001"
    assert py_plans[0].target_path.suffix == ".py"

    mixed_dir = tmp_path / "mixed"
    mixed_dir.mkdir()
    _write_sql(mixed_dir / "0001_initial.sql", "0001", "CREATE TABLE t1 (id INT);")
    _write_sql(mixed_dir / "0002_users.sql", "0002", "CREATE TABLE t2 (id INT);")
    (mixed_dir / "0003_auth.py").write_text("def up():\n    return ['CREATE TABLE t3 (id INT);']\n")
    (mixed_dir / "0004_posts.py").write_text("def up():\n    return ['CREATE TABLE t4 (id INT);']\n")
    _write_sql(mixed_dir / "0005_comments.sql", "0005", "CREATE TABLE t5 (id INT);")

    mixed_plans = MigrationSquasher(mixed_dir, SyncMigrationRunner(mixed_dir)).plan_squash("0001", "0005", "release_1")
    assert len(mixed_plans) == 3
    assert [(p.target_version, p.target_path.suffix, p.source_versions) for p in mixed_plans] == [
        ("0001", ".sql", ["0001", "0002"]),
        ("0002", ".py", ["0003", "0004"]),
        ("0003", ".sql", ["0005"]),
    ]


def test_plan_squash_slugifies_descriptions_and_output_format(tmp_path: Path) -> None:
    """plan_squash slugifies spaces, mixed case, hyphens, empty strings, and explicit Python format."""
    _write_sql(tmp_path / "0001_test.sql", "0001", "SELECT 1;")
    squasher = MigrationSquasher(tmp_path, SyncMigrationRunner(tmp_path))

    assert (
        squasher.plan_squash("0001", "0001", "release with spaces")[0].target_path.name
        == "0001_release_with_spaces.sql"
    )
    assert squasher.plan_squash("0001", "0001", "release_v1_0_0")[0].target_path.name == "0001_release_v1_0_0.sql"
    assert squasher.plan_squash("0001", "0001", "release-v1-0-0")[0].target_path.name == "0001_release_v1_0_0.sql"
    assert (
        squasher.plan_squash("0001", "0001", "Version 1.0 Data Model")[0].target_path.name
        == "0001_version_1_0_data_model.sql"
    )
    assert squasher.plan_squash("0001", "0001", "MyRelease")[0].target_path.name == "0001_myrelease.sql"
    assert squasher.plan_squash("0001", "0001", "")[0].target_path.name == "0001_migration.sql"
    assert (
        squasher.plan_squash("0001", "0001", "Version 1.0", output_format="py")[0].target_path.name
        == "0001_version_1_0.py"
    )


def test_validate_squash_range_cases() -> None:
    """validate_squash_range validates ordering, bounds, gaps, timestamps, and mixed ranges."""
    migrations: list[tuple[str, Path]] = [
        ("0001", Path("0001_initial.sql")),
        ("0002", Path("0002_users.sql")),
        ("0003", Path("0003_posts.sql")),
        ("0004", Path("0004_comments.sql")),
    ]
    assert [v for v, _ in validate_squash_range(migrations, "0001", "0003")] == ["0001", "0002", "0003"]
    assert [v for v, _ in validate_squash_range(migrations, "0002", "0002")] == ["0002"]

    with pytest.raises(SquashValidationError, match="must be numeric"):
        validate_squash_range([("0001", Path("0001.sql"))], "bad", "0001")

    with pytest.raises(SquashValidationError, match="Invalid range"):
        validate_squash_range(migrations, "0003", "0001")

    with pytest.raises(SquashValidationError, match="Start version 0001 not found"):
        validate_squash_range(migrations[1:3], "0001", "0003")

    with pytest.raises(SquashValidationError, match="End version 0005 not found"):
        validate_squash_range(migrations[:2], "0001", "0005")

    with pytest.raises(SquashValidationError, match="Start version 0005 not found"):
        validate_squash_range([("0001", Path("0001.sql")), ("0010", Path("0010.sql"))], "0005", "0007")

    gapped = [("0001", Path("0001.sql")), ("0002", Path("0002.sql")), ("0004", Path("0004.sql"))]
    with pytest.raises(SquashValidationError, match=r"Gap detected.*0002.*0004"):
        validate_squash_range(gapped, "0001", "0004")
    assert [v for v, _ in validate_squash_range(gapped, "0001", "0004", allow_gaps=True)] == ["0001", "0002", "0004"]

    ts_migrations = [
        ("20251011120000", Path("20251011120000_init.sql")),
        ("20251012153000", Path("20251012153000_users.sql")),
        ("20251013090000", Path("20251013090000_posts.sql")),
    ]
    assert [v for v, _ in validate_squash_range(ts_migrations, "20251011120000", "20251013090000")] == [
        "20251011120000",
        "20251012153000",
        "20251013090000",
    ]

    mixed = [
        ("0001", Path("0001_init.sql")),
        ("0002", Path("0002_users.sql")),
        ("20251011120000", Path("20251011120000_posts.sql")),
    ]
    assert [v for v, _ in validate_squash_range(mixed, "0001", "20251011120000")] == ["0001", "0002", "20251011120000"]

    gapped_mixed = [
        ("0001", Path("0001_init.sql")),
        ("0003", Path("0003_users.sql")),
        ("20251011120000", Path("20251011120000_posts.sql")),
    ]
    with pytest.raises(SquashValidationError, match="Gap detected"):
        validate_squash_range(gapped_mixed, "0001", "20251011120000")


def test_validate_extension_consistency_and_idempotency(tmp_path: Path) -> None:
    """validate_extension_consistency enforces namespace purity and validate_squash_idempotency detects states."""
    validate_extension_consistency([("0001", Path("0001_a.sql")), ("0002", Path("0002_b.sql"))])
    validate_extension_consistency([
        ("ext_litestar_0001", Path("ext_litestar_0001_init.sql")),
        ("ext_litestar_0002", Path("ext_litestar_0002_tables.sql")),
    ])

    with pytest.raises(SquashValidationError, match=r"Cannot squash.*core.*extension"):
        validate_extension_consistency([
            ("0001", Path("0001_initial.sql")),
            ("ext_litestar_0001", Path("ext_litestar_0001_init.sql")),
        ])

    with pytest.raises(SquashValidationError, match=r"Cannot squash.*different extensions"):
        validate_extension_consistency([
            ("ext_litestar_0001", Path("ext_litestar_0001_init.sql")),
            ("ext_adk_0001", Path("ext_adk_0001_init.sql")),
        ])

    src1 = tmp_path / "0001_initial.sql"
    src2 = tmp_path / "0002_users.sql"
    target = tmp_path / "0001_squashed.sql"
    src1.write_text("-- m1")
    src2.write_text("-- m2")
    assert validate_squash_idempotency([src1, src2], target) == "ready"

    target.write_text("-- squashed")
    src2.unlink()
    assert validate_squash_idempotency([src1, src2], target) == "partial"

    src1.unlink()
    assert validate_squash_idempotency([src1, src2], target) == "already_squashed"


def test_parse_version_range_formats_and_errors() -> None:
    """parse_version_range handles ':', '..', '-', whitespace, timestamps, and rejects malformed ranges."""
    assert parse_version_range("1:7") == ("0001", "0007")
    assert parse_version_range("1..7") == ("0001", "0007")
    assert parse_version_range("1-7") == ("0001", "0007")
    assert parse_version_range("0001:0007") == ("0001", "0007")
    assert parse_version_range(" 1 : 7 ") == ("0001", "0007")
    assert parse_version_range("20251011120000:20251012153000") == ("20251011120000", "20251012153000")
    assert parse_version_range("20251011120000..20251012153000") == ("20251011120000", "20251012153000")
    assert parse_version_range("20251011120000-20251012153000") == ("20251011120000", "20251012153000")
    assert parse_version_range("1..20251012153000") == ("0001", "20251012153000")

    with pytest.raises(ValueError, match="Invalid VERSION_RANGE"):
        parse_version_range("1to7")


@pytest.mark.parametrize("range_str", ["1-", ":7", "1..", " - 7", "1: "])
def test_parse_version_range_rejects_missing_endpoint(range_str: str) -> None:
    """A range with an empty START or END fails instead of normalizing to version 0000."""
    with pytest.raises(ValueError, match="both START and END are required"):
        parse_version_range(range_str)


def test_extract_sql_ordering_multi_statement_and_missing_downs(tmp_path: Path) -> None:
    """extract_sql keeps UP order, reverses DOWN order, preserves multiple statements, and tolerates missing downs."""
    f1 = _write_sql(
        tmp_path / "0001_initial.sql",
        "0001",
        "CREATE TABLE users (id INT);\nCREATE INDEX idx_users ON users(id);",
        "DROP INDEX idx_users;\nDROP TABLE users;",
    )
    f2 = _write_sql(tmp_path / "0002_posts.sql", "0002", "CREATE TABLE posts (id INT);", "DROP TABLE posts;")
    f3 = _write_sql(tmp_path / "0003_no_down.sql", "0003", "CREATE TABLE tags (id INT);")

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)

    up_sql, down_sql = squasher.extract_sql([("0001", f1), ("0002", f2)])
    assert len(up_sql) == 2
    assert "CREATE TABLE users" in up_sql[0]
    assert "CREATE INDEX idx_users" in up_sql[0]
    assert "CREATE TABLE posts" in up_sql[1]
    assert "DROP TABLE posts" in down_sql[0]
    assert "DROP TABLE users" in down_sql[1]

    up_only, down_none = squasher.extract_sql([("0003", f3)])
    assert len(up_only) == 1
    assert down_none == []

    up_partial, down_partial = squasher.extract_sql([("0002", f2), ("0003", f3)])
    assert len(up_partial) == 2
    assert len(down_partial) == 1
    assert "DROP TABLE posts" in down_partial[0]


def test_extract_sql_handles_unicode_large_and_empty_python_migrations(tmp_path: Path) -> None:
    """extract_sql preserves Unicode, large SQL payloads, and empty/whitespace Python migrations."""
    unicode_sql = "CREATE TABLE users (name VARCHAR(100) DEFAULT '🎉 日本語 中文 العربية Ñoño');"
    f_uni = _write_sql(tmp_path / "0001_unicode.sql", "0001", unicode_sql)

    large_insert = "INSERT INTO data (value) VALUES " + ", ".join(f"({i})" for i in range(5000)) + ";"
    f_large = _write_sql(tmp_path / "0002_large.sql", "0002", large_insert)

    f_empty = tmp_path / "0003_empty.py"
    f_empty.write_text("def up():\n    return []\n", encoding="utf-8")

    f_ws = tmp_path / "0004_whitespace.py"
    f_ws.write_text('def up():\n    return ["   \\n\\n   "]\n', encoding="utf-8")

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)

    up_uni, _ = squasher.extract_sql([("0001", f_uni)])
    plan_uni = SquashPlan(
        source_migrations=[("0001", f_uni)],
        target_version="0001",
        target_path=tmp_path / "0001_out.sql",
        description="données_utilisateur",
        source_versions=["0001"],
    )
    content_uni = squasher.generate_squashed_content(plan_uni, up_uni, [])
    for token in ("🎉", "日本語", "中文", "العربية", "Ñoño", "données_utilisateur"):
        assert token in content_uni

    up_large, _ = squasher.extract_sql([("0002", f_large)])
    assert "(4999)" in up_large[0]

    up_empty, down_empty = squasher.extract_sql([("0003", f_empty)])
    assert up_empty == []
    assert down_empty == []
    content_empty = squasher.generate_squashed_content(plan_uni, up_empty, down_empty)
    assert "-- name: migrate-0001-up" in content_empty
    assert "Squashed from:" in content_empty

    up_ws, _ = squasher.extract_sql([("0004", f_ws)])
    content_ws = squasher.generate_squashed_content(plan_uni, up_ws, [])
    assert "-- name: migrate-0001-up" in content_ws


def test_extract_sql_async_loader_bridge(tmp_path: Path) -> None:
    """extract_sql bridges async Python migration up()/down() functions synchronously."""
    f1 = tmp_path / "0001_async_a.py"
    f1.write_text(
        "async def up():\n    return ['CREATE TABLE a (id INT);']\n\nasync def down():\n    return ['DROP TABLE a;']\n",
        encoding="utf-8",
    )
    f2 = tmp_path / "0002_async_b.py"
    f2.write_text(
        "async def up():\n    return ['CREATE TABLE b (id INT);']\n\nasync def down():\n    return ['DROP TABLE b;']\n",
        encoding="utf-8",
    )

    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plans = squasher.plan_squash("0001", "0002", "multi_async")
    up_sql, down_sql = squasher.extract_sql(plans[0].source_migrations)

    assert up_sql == ["CREATE TABLE a (id INT);", "CREATE TABLE b (id INT);"]
    assert down_sql == ["DROP TABLE b;", "DROP TABLE a;"]


def test_generate_squashed_content_sql_headers_and_templates(tmp_path: Path) -> None:
    """generate_squashed_content emits audit headers, handles empty downs, and honors custom templates."""
    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plan = SquashPlan(
        source_migrations=[
            ("0001", tmp_path / "0001_initial.sql"),
            ("0002", tmp_path / "0002_users.sql"),
            ("0003", tmp_path / "0003_posts.sql"),
        ],
        target_version="0001",
        target_path=tmp_path / "0001_release.sql",
        description="my-special_description.v1",
        source_versions=["0001", "0002", "0003"],
    )
    content = squasher.generate_squashed_content(
        plan,
        ["CREATE TABLE users (id INT);", "CREATE TABLE posts (id INT);"],
        ["DROP TABLE posts;", "DROP TABLE users;"],
    )
    assert "-- name: migrate-0001-up" in content
    assert "-- name: migrate-0001-down" in content
    assert "-- Description: my-special_description.v1" in content
    assert "Squashed from:" in content
    assert all(ver in content for ver in ("0001", "0002", "0003"))

    content_no_down = squasher.generate_squashed_content(plan, ["CREATE TABLE t (id INT);"], [])
    assert "-- name: migrate-0001-up" in content_no_down
    assert "-- name: migrate-0001-down" not in content_no_down

    sql_template = SQLTemplateDefinition(
        header="-- Custom Header: {title}", metadata=["-- Version: {version}"], body=""
    )
    profile = MigrationTemplateProfile(
        name="custom",
        title="Custom Migration",
        sql=sql_template,
        python=PythonTemplateDefinition(docstring="", body=""),
    )
    custom_squasher = MigrationSquasher(
        tmp_path, runner, template_settings=MigrationTemplateSettings(default_format="sql", profile=profile)
    )
    custom_content = custom_squasher.generate_squashed_content(plan, ["SELECT 1;"], [])
    assert "Custom" in custom_content
    assert "-- name: migrate-0001-up" in custom_content


def test_generate_python_squash_syntax_functions_and_escaping(tmp_path: Path) -> None:
    """generate_python_squash emits executable Python with docstring, type annotations, and escaped SQL."""
    runner = SyncMigrationRunner(tmp_path)
    squasher = MigrationSquasher(tmp_path, runner)
    plan = SquashPlan(
        source_migrations=[("0001", tmp_path / "0001_initial.sql"), ("0002", tmp_path / "0002_users.sql")],
        target_version="0001",
        target_path=tmp_path / "0001_release.py",
        description="release_v1",
        source_versions=["0001", "0002"],
    )

    up_sql = [
        "INSERT INTO users (name) VALUES ('John''s');",
        'UPDATE users SET name = "Test" WHERE id = 1;',
        "CREATE TABLE users (\n    id INT PRIMARY KEY,\n    name VARCHAR(100)\n);",
    ]
    down_sql = ["DROP TABLE posts;", "DROP TABLE users;"]
    content = squasher.generate_python_squash(plan, up_sql, down_sql)

    compile(content, "<string>", "exec")
    assert "Squashed from:" in content
    assert "release_v1" in content
    assert "def up() -> list[str]:" in content
    assert "def down() -> list[str]:" in content or "def down() -> list[str] | None:" in content

    namespace: dict[str, Any] = {}
    exec(content, namespace)
    up_result = namespace["up"]()
    down_result = namespace["down"]()
    assert "John''s" in up_result[0]
    assert "INT PRIMARY KEY" in up_result[2]
    assert down_result == ["DROP TABLE posts;", "DROP TABLE users;"]

    empty_down_content = squasher.generate_python_squash(plan, ["SELECT 1;"], [])
    empty_ns: dict[str, Any] = {}
    exec(empty_down_content, empty_ns)
    assert empty_ns["down"]() is None


@pytest.mark.parametrize(
    ("raw_text", "expected_snippet"),
    [
        ('Fix "users"\\path\nDROP TABLE users;', 'Fix "users"\\path DROP TABLE users;'),
        ('Ends with """triple""" and quote"', 'Ends with """triple""" and quote"'),
        ('Ends with """', 'Ends with """'),
        ("Unicode \\u1234 and\r\nC:\\dir\\\x00", "Unicode \\u1234 and C:\\dir\\"),
    ],
)
def test_generate_python_squash_escapes_docstring_and_headers(
    tmp_path: Path, raw_text: str, expected_snippet: str
) -> None:
    """Squashed Python output remains valid AST syntax and preserves sanitized single-line headers."""
    runner = SyncMigrationRunner(tmp_path)
    settings = MigrationTemplateSettings(
        default_format="py",
        profile=MigrationTemplateProfile(
            name="custom",
            title=raw_text,
            sql=SQLTemplateDefinition(header="-- {title}"),
            python=PythonTemplateDefinition(
                docstring="{title} - {message}\nDescription: {description}\nVersion: {version}",
                body="def up():\n    return []",
            ),
        ),
    )
    squasher = MigrationSquasher(tmp_path, runner, template_settings=settings)
    plan = SquashPlan(
        source_migrations=[("0001", tmp_path / "0001_test.sql")],
        target_version="0001",
        target_path=tmp_path / "0001_release.py",
        description=raw_text,
        source_versions=["0001"],
    )
    rendered = squasher.generate_python_squash(plan, ["SELECT 1;"], ["SELECT 2;"])
    module = ast.parse(rendered)
    module_doc = ast.get_docstring(module, clean=False) or ""
    assert expected_snippet in module_doc
    description_lines = [line for line in module_doc.splitlines() if line.startswith("Description: ")]
    assert len(description_lines) == 1
    assert expected_snippet in description_lines[0]

    py_rendered = settings.profile.python.render({
        "title": raw_text,
        "message": raw_text,
        "description": raw_text,
        "version": "0001",
        "created_at": "2026-01-01",
        "author": "tester",
    })
    py_module = ast.parse(py_rendered)
    py_doc = ast.get_docstring(py_module, clean=False) or ""
    assert expected_snippet in py_doc


@pytest.mark.parametrize(
    ("raw_text", "expected_snippet"),
    [
        ('Fix "users"\\path\nDROP TABLE users;', 'Fix "users"\\path DROP TABLE users;'),
        ("Title\r\nCREATE TABLE evil (id INT);\x00", "Title CREATE TABLE evil (id INT);"),
    ],
)
def test_sql_templates_and_squash_keep_headers_single_line(
    tmp_path: Path, raw_text: str, expected_snippet: str
) -> None:
    """SQL migration templates and squash output collapse line breaks and NUL bytes in headers."""
    profile = MigrationTemplateProfile(
        name="custom",
        title=raw_text,
        sql=SQLTemplateDefinition(
            header="-- {title}",
            metadata=["-- Version: {version}", "-- Description: {description}"],
            body="-- name: migrate-{version}-up\nSELECT 1;",
        ),
        python=PythonTemplateDefinition(docstring="{title}", body="def up():\n    return []"),
    )
    settings = MigrationTemplateSettings(default_format="sql", profile=profile)
    rendered_template = profile.sql.render({
        "title": raw_text,
        "version": "0001\nDROP TABLE x;",
        "description": raw_text,
    })
    assert all(
        line.startswith("-- ") for line in rendered_template.splitlines() if line.strip() and line != "SELECT 1;"
    )
    assert f"-- {expected_snippet}" in rendered_template
    assert f"-- Description: {expected_snippet}" in rendered_template

    squasher = MigrationSquasher(tmp_path, SyncMigrationRunner(tmp_path), template_settings=settings)
    plan = SquashPlan(
        source_migrations=[("0001", tmp_path / "0001_init.sql")],
        target_version="0001\nDROP TABLE x;",
        target_path=tmp_path / "0001_release.sql",
        description=raw_text,
        source_versions=["0001"],
        schema="app\nDROP TABLE y;",
    )
    squashed = squasher.generate_squashed_content(plan, ["SELECT 1;"], [])
    assert all(line.startswith("-- ") for line in squashed.splitlines() if line.strip() and line != "SELECT 1;")
    assert f"-- Description: {expected_snippet}" in squashed
    assert "-- schema: app DROP TABLE y;" in squashed
    assert "DROP TABLE x;" not in [ln.strip() for ln in squashed.splitlines() if not ln.startswith("-- ")]


def test_schema_ddl_statements_reads_ddl_and_refuses_missing_ddl() -> None:
    """schema_ddl_statements returns DDL text as-is and fails loudly for objects without DDL."""
    table = ObjectIdentity(name="Mixed Case", object_type="table")
    create = DDLResult(table, "supported", ddl='CREATE TABLE "Mixed Case" (id INTEGER)')
    drop = DDLResult(table, "supported", ddl='DROP TABLE IF EXISTS "Mixed Case";')

    assert schema_ddl_statements([create], [drop]) == (
        ['CREATE TABLE "Mixed Case" (id INTEGER);'],
        ['DROP TABLE IF EXISTS "Mixed Case";'],
    )
    with pytest.raises(SquashValidationError, match=r'no drop DDL for table "?Mixed Case'):
        schema_ddl_statements([create], [DDLResult(table, "unsupported")])


def test_extract_replaces_versions_headers_python_and_validation() -> None:
    """extract_replaces_versions parses SQL headers and Python __replaces__ while rejecting invalid versions."""
    header = "-- SQLSpec Migration\n\n-- Squashed from: 0001, 0002;\n-- name: migrate-0003-up\nSELECT 1;\n"
    body_comment = "-- name: migrate-0003-up\n-- Squashed from: 0001\nCREATE TABLE t (id INT);\n"
    prose_header = "-- Replaces: the legacy audit table\n-- name: migrate-0004-up\nSELECT 1;\n"
    after_statement = "CREATE TABLE t (id INT);\n-- Squashed from: 0001\n"

    assert extract_replaces_versions(header, ".sql") == ["0001", "0002"]
    assert extract_replaces_versions(body_comment, ".sql") == []
    assert extract_replaces_versions(prose_header, ".sql") == []
    assert extract_replaces_versions('"""Replaces: the old loader."""\n', ".py") == []
    assert extract_replaces_versions(after_statement, ".sql") == []

    attribute_wins = '"""Squashed from: 0001."""\n\n__replaces__ = ("0004", "0005")\n'
    body_only = '"""Plain migration."""\n\n# Replaces: 0001\ndef up():\n    return ["-- Replaces: 0002"]\n'
    assert extract_replaces_versions(attribute_wins, ".py") == ["0004", "0005"]
    assert extract_replaces_versions(body_only, ".py") == []

    with pytest.raises(MigrationError, match="'see ticket 12'"):
        extract_replaces_versions(
            "-- Squashed from: 0001, see ticket 12\n-- name: migrate-0002-up\nSELECT 1;\n", ".sql"
        )
    with pytest.raises(MigrationError, match="Invalid version '0001 0002"):
        extract_replaces_versions('"""Squashed from: 0001 0002."""\n', ".py")
    with pytest.raises(MigrationError, match="__replaces__"):
        extract_replaces_versions("__replaces__ = VERSIONS\n", ".py")


def test_schema_squash_unquotes_dotted_version_table_exclusion(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """MigrationSquasher unquotes dotted schema-qualified version table names before excluding from DDL."""
    seen_exclusions: list[tuple[str, ...]] = []
    config = SqliteConfig(connection_config={"database": ":memory:"})
    try:
        with config.provide_session() as driver:
            driver.execute("CREATE TABLE users (id INTEGER PRIMARY KEY)")
            orig_get_schema_ddl = driver.data_dictionary.get_schema_ddl

            def _spy_get_schema_ddl(
                drv: Any,
                *,
                exclude_tables: tuple[str, ...] = (),
                direction: Literal["create", "drop"] = "create",
                **kwargs: Any,
            ) -> MetadataResult:
                seen_exclusions.append(exclude_tables)
                return orig_get_schema_ddl(drv, exclude_tables=exclude_tables, direction=direction, **kwargs)

            monkeypatch.setattr(driver.data_dictionary, "get_schema_ddl", _spy_get_schema_ddl)
            context = MigrationContext.from_config(config)
            context.driver = driver
            runner = SyncMigrationRunner(tmp_path, context=context)
            squasher = MigrationSquasher(
                tmp_path, runner, strategy="schema", version_table='"audit.v1"."ddl.migrations"'
            )
            create_stmts, drop_stmts = squasher._extract_schema_ddl_from_context()
    finally:
        config.close_pool()

    assert seen_exclusions == [("ddl.migrations", "ddl.migrations_lock")] * 2
    assert any("users" in stmt for stmt in create_stmts)
    assert any("users" in stmt for stmt in drop_stmts)
