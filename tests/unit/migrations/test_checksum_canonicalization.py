"""Unit tests for canonicalized checksum computation."""

import hashlib
import re
from pathlib import Path

import pytest

import sqlspec.migrations.checksum as checksum_module
from sqlspec.exceptions import MigrationError
from sqlspec.migrations.checksum import (
    MigrationChecksums,
    canonicalize_python_sections,
    canonicalize_sql_sections,
    match_migration_checksums,
)
from sqlspec.migrations.runner import BaseMigrationRunner, SyncMigrationRunner
from sqlspec.migrations.utils import read_git_ref_migration_files
from tests.conftest import requires_patchable_internals


@pytest.fixture
def temp_migrations_dir(tmp_path: Path) -> Path:
    """Create temporary migrations directory."""
    migrations_dir = tmp_path / "migrations"
    migrations_dir.mkdir()
    return migrations_dir


def test_checksum_ignores_timestamp_version_in_up_header(temp_migrations_dir: Path) -> None:
    """Test the up header digest ignores a timestamp version number."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-20251011120000-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
"""
    second = """-- name: migrate-20260101000000-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_checksum_ignores_timestamp_version_in_down_header(temp_migrations_dir: Path) -> None:
    """Test the down header digest ignores a timestamp version number."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-20251011120000-down
DROP TABLE users;
"""
    second = """-- name: migrate-20260101000000-down
DROP TABLE users;
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_checksum_ignores_sequential_version_in_up_header(temp_migrations_dir: Path) -> None:
    """Test the up header digest ignores a sequential version number."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-0001-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
"""
    second = """-- name: migrate-0002-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_checksum_ignores_sequential_version_in_down_header(temp_migrations_dir: Path) -> None:
    """Test the down header digest ignores a sequential version number."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-0001-down
DROP TABLE users;
"""
    second = """-- name: migrate-0002-down
DROP TABLE users;
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_checksum_includes_actual_sql_content(temp_migrations_dir: Path) -> None:
    """Test checksum includes actual SQL statements."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    content1 = """-- name: migrate-20251011120000-up
CREATE TABLE users (id INTEGER);
"""

    content2 = """-- name: migrate-20251011120000-up
CREATE TABLE products (id INTEGER);
"""

    checksum1 = runner.calculate_checksum(content1)
    checksum2 = runner.calculate_checksum(content2)

    assert checksum1 != checksum2


def test_checksum_stable_after_version_conversion(temp_migrations_dir: Path) -> None:
    """Test checksum remains stable when converting timestamp to sequential."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    timestamp_content = """-- name: migrate-20251011120000-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

-- name: migrate-20251011120000-down
DROP TABLE users;
"""

    sequential_content = """-- name: migrate-0001-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);

-- name: migrate-0001-down
DROP TABLE users;
"""

    timestamp_checksum = runner.calculate_checksum(timestamp_content)
    sequential_checksum = runner.calculate_checksum(sequential_content)

    assert timestamp_checksum == sequential_checksum


def test_checksum_handles_multiple_query_headers(temp_migrations_dir: Path) -> None:
    """Test every migrate-* header in a file is normalized independently."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-20251011120000-up
CREATE TABLE users (id INTEGER);

-- name: migrate-20251011120000-down
DROP TABLE users;
"""
    second = """-- name: migrate-0007-up
CREATE TABLE users (id INTEGER);

-- name: migrate-0007-down
DROP TABLE users;
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_checksum_preserves_non_migration_name_headers(temp_migrations_dir: Path) -> None:
    """Test checksum preserves non-migrate query name headers."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    content1 = """-- name: get-users
SELECT * FROM users;
"""

    content2 = """
SELECT * FROM users;
"""

    checksum1 = runner.calculate_checksum(content1)
    checksum2 = runner.calculate_checksum(content2)

    assert checksum1 != checksum2


def test_checksum_handles_whitespace_variations(temp_migrations_dir: Path) -> None:
    """Test checksum handles variations in whitespace around name header."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    content1 = """-- name: migrate-20251011120000-up
CREATE TABLE users (id INTEGER);
"""

    content2 = """--    name:    migrate-20251011120000-up
CREATE TABLE users (id INTEGER);
"""

    content3 = """--name:migrate-20251011120000-up
CREATE TABLE users (id INTEGER);
"""

    checksum1 = runner.calculate_checksum(content1)
    checksum2 = runner.calculate_checksum(content2)
    checksum3 = runner.calculate_checksum(content3)

    assert checksum1 == checksum2 == checksum3


def test_checksum_handles_extension_versions(temp_migrations_dir: Path) -> None:
    """Test checksum excludes extension version headers."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    timestamp_content = """-- name: migrate-ext_litestar_20251011120000-up
CREATE TABLE sessions (id INTEGER);
"""

    sequential_content = """-- name: migrate-ext_litestar_0001-up
CREATE TABLE sessions (id INTEGER);
"""

    timestamp_checksum = runner.calculate_checksum(timestamp_content)
    sequential_checksum = runner.calculate_checksum(sequential_content)

    assert timestamp_checksum == sequential_checksum


def test_checksum_empty_file(temp_migrations_dir: Path) -> None:
    """Test checksum computation for empty file."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    checksum = runner.calculate_checksum("")

    assert isinstance(checksum, str)
    assert len(checksum) == 64


def test_checksum_only_headers(temp_migrations_dir: Path) -> None:
    """Test a file with only headers digests the same across version numbers."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-20251011120000-up
-- name: migrate-20251011120000-down
"""
    second = """-- name: migrate-0001-up
-- name: migrate-0001-down
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_checksum_ignores_plain_sql_comments(temp_migrations_dir: Path) -> None:
    """Plain SQL comments, extra whitespace, and empty semicolons do not change the digest."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    content1 = """-- name: migrate-20251011120000-up
-- This is a regular comment
/* block comment */
CREATE TABLE   users (
    id INTEGER
);;
"""

    content2 = """-- name: migrate-20251011120000-up
CREATE TABLE users (id INTEGER);
"""

    assert runner.calculate_checksum(content1) == runner.calculate_checksum(content2)


def test_checksum_case_sensitive(temp_migrations_dir: Path) -> None:
    """Test checksum is case-sensitive for SQL content."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    content1 = """-- name: migrate-20251011120000-up
CREATE TABLE users (id INTEGER);
"""

    content2 = """-- name: migrate-20251011120000-up
create table users (id integer);
"""

    checksum1 = runner.calculate_checksum(content1)
    checksum2 = runner.calculate_checksum(content2)

    assert checksum1 != checksum2


def test_checksum_detects_content_changes(temp_migrations_dir: Path) -> None:
    """Test checksum changes when SQL content is modified."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    original = """-- name: migrate-20251011120000-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL
);
"""

    modified = """-- name: migrate-20251011120000-up
CREATE TABLE users (
    id INTEGER PRIMARY KEY,
    name TEXT NOT NULL,
    email TEXT
);
"""

    original_checksum = runner.calculate_checksum(original)
    modified_checksum = runner.calculate_checksum(modified)

    assert original_checksum != modified_checksum


def test_checksum_regex_pattern_matches_correctly(temp_migrations_dir: Path) -> None:
    """Test only the real header is normalized, not text that mentions one."""
    runner = SyncMigrationRunner(temp_migrations_dir)

    first = """-- name: migrate-20251011120000-up
-- mentions migrate-20251011120000-up here
SELECT 'migrate-20251011120000-up' as text;
"""
    second = """-- name: migrate-0003-up
-- mentions migrate-20251011120000-up here
SELECT 'migrate-20251011120000-up' as text;
"""

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


@pytest.mark.parametrize(
    ("digest_mode", "content_variant", "uppercase", "expected"),
    [
        ("sha256", "same", False, True),
        ("sha256", "same", True, True),
        ("sha256", "renamed", False, True),
        ("sha256", "modified", False, False),
        ("md5", "same", False, True),
        ("md5", "same", True, True),
        ("md5", "renamed", False, True),
        ("md5", "modified", False, False),
        ("empty", "same", False, False),
        ("manual-stamp", "same", False, False),
        ("non-ascii", "same", False, False),
    ],
)
def test_verify_migration_checksum_supports_sha256_and_legacy_md5(
    tmp_path: Path, digest_mode: str, content_variant: str, uppercase: bool, expected: bool
) -> None:
    """Verify BaseMigrationRunner.verify_migration_checksum handles SHA-256, legacy MD5, and mismatches."""
    original_content = (
        "-- Version: 20251011120000\n-- name: migrate-20251011120000-up\nCREATE TABLE items (id INTEGER PRIMARY KEY);\n"
    )
    renamed_content = "-- Version: 0001\n-- name: migrate-0001-up\nCREATE TABLE items (id INTEGER PRIMARY KEY);\n"
    modified_content = (
        "-- Version: 0001\n-- name: migrate-0001-up\nCREATE TABLE items (id INTEGER PRIMARY KEY, label TEXT);\n"
    )

    runner = SyncMigrationRunner(tmp_path)
    canonical_original = BaseMigrationRunner._canonicalize_migration_content(original_content)  # pyright: ignore[reportPrivateUsage]
    if digest_mode == "sha256":
        recorded = runner.calculate_checksum(original_content)
        assert len(recorded) == 64
    elif digest_mode == "md5":
        recorded = hashlib.md5(canonical_original.encode("utf-8"), usedforsecurity=False).hexdigest()
        assert len(recorded) == 32
    elif digest_mode == "non-ascii":
        recorded = "foo\xe9"
    else:
        recorded = "" if digest_mode == "empty" else digest_mode

    if uppercase:
        recorded = recorded.upper()

    candidate_content = {"same": original_content, "renamed": renamed_content, "modified": modified_content}[
        content_variant
    ]

    assert BaseMigrationRunner.verify_migration_checksum(candidate_content, recorded) is expected


def test_canonicalization_keeps_injected_down_block(temp_migrations_dir: Path) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)
    original = "-- name: migrate-0002-up\nCREATE TABLE orders(id int);\n"
    tampered = (
        original
        + "-- name: migrate-0002_down\nDROP TABLE orders;\nDROP TABLE users;\n"
        + "CREATE TABLE tampered AS SELECT 1 AS up;\nSELECT 1 FROM tampered WHERE 0\n-up\n"
    )

    assert runner.calculate_checksum(original) != runner.calculate_checksum(tampered)


def test_canonicalization_keeps_python_version_assignment(temp_migrations_dir: Path) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)
    original = '"""Users."""\nimport os\n\ndef up(context=None):\n    return ["CREATE TABLE users(id int)"]\n'
    tampered = original.replace("\n\ndef", '\nversion: __import__("os").getcwd()\ndef', 1)

    assert runner.calculate_checksum(original) != runner.calculate_checksum(tampered)


def test_canonicalization_header_never_crosses_lines(temp_migrations_dir: Path) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)

    canonical = runner._canonicalize_migration_content("-- Version:\nDROP TABLE x;\n")  # pyright: ignore[reportPrivateUsage]

    assert "DROP TABLE x;" in canonical


def test_moving_down_header_changes_digest(temp_migrations_dir: Path) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)
    original = (
        "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\nCREATE TABLE b (id INT);\n"
        "-- name: migrate-0001-down\nDROP TABLE a;\n"
    )
    moved = (
        "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n"
        "-- name: migrate-0001-down\nCREATE TABLE b (id INT);\nDROP TABLE a;\n"
    )

    assert runner.calculate_checksum(original) != runner.calculate_checksum(moved)


@pytest.mark.parametrize(
    "edited_header",
    ["-- name: migrate-0001 x-down", "-- name: migrate-0009-down", "-- name: migrate-00-01-down"],
    ids=["space", "other-version", "extra-dash"],
)
def test_editing_down_header_changes_digest(temp_migrations_dir: Path, edited_header: str) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)
    original = "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n-- name: migrate-0001-down\nDROP TABLE a;\n"
    edited = original.replace("-- name: migrate-0001-down", edited_header)

    assert runner.calculate_checksum(original) != runner.calculate_checksum(edited)


def test_header_with_files_own_version_still_canonicalized(temp_migrations_dir: Path) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)
    first = "-- name: migrate-20251011120000-up\nSELECT 1;\n-- name: migrate-20251011120000-down\nSELECT 2;\n"
    second = "-- name: migrate-0001-up\nSELECT 1;\n-- name: migrate-0001-down\nSELECT 2;\n"

    assert runner.calculate_checksum(first) == runner.calculate_checksum(second)


def test_marker_digest_ignores_version_numbers(temp_migrations_dir: Path) -> None:
    runner = SyncMigrationRunner(temp_migrations_dir)

    assert runner.calculate_checksum("-- name: migrate-20251011120000-up\nSELECT 1;\n") == runner.calculate_checksum(
        "-- name: migrate-0001-up\nSELECT 1;\n"
    )
    assert runner.calculate_checksum("-- Version: 20251011120000\nSELECT 1;\n") == runner.calculate_checksum(
        "-- Version: 0001\nSELECT 1;\n"
    )


LEGACY_SQL = "-- Version: 0001\n-- name: migrate-0001-up\n\nCREATE TABLE a (id INT);\n-- name: migrate-0001-down\nDROP TABLE a;\n"
LEGACY_PY = '"""Migration.\n\nVersion: 0001\n"""\n\n\ndef up(context=None):\n    return ["CREATE TABLE a (id INT)"]\n'


@pytest.mark.parametrize(("content", "form"), [(LEGACY_SQL, "legacy"), (LEGACY_PY, "marker")], ids=["sql", "py"])
@pytest.mark.parametrize("digest", ["sha256", "md5"])
def test_legacy_sha256_and_md5_rows_still_verify(
    temp_migrations_dir: Path, content: str, form: str, digest: str
) -> None:
    old_pattern = r"^(?:--\s*name:\s*migrate-[^-]+-(?:up|down)|--\s*Version:\s*.*|Version:\s*.*)\s*$"
    legacy_text = re.sub(old_pattern, "", content, flags=re.MULTILINE | re.IGNORECASE)
    if digest == "sha256":
        recorded = hashlib.sha256(legacy_text.encode("utf-8")).hexdigest()
    else:
        recorded = hashlib.md5(legacy_text.encode("utf-8"), usedforsecurity=False).hexdigest()

    assert BaseMigrationRunner.verify_migration_checksum(content, recorded) is True
    assert BaseMigrationRunner.match_migration_checksum(content, recorded) == form


@pytest.mark.parametrize(("content", "kind"), [(LEGACY_SQL, "sql"), (LEGACY_PY, "py")], ids=["sql", "py"])
@pytest.mark.parametrize("md5_form", ["pre_067", "raw"])
def test_md5_checksum_with_version_header_and_raw_content_verify(content: str, kind: str, md5_form: str) -> None:
    """Pre-v0.67.0 (Version-retained) and pre-#128 (raw) MD5 checksums match as legacy and reject tampering."""
    _ = kind
    if md5_form == "pre_067":
        digest_input = re.sub(r"^--\s*name:\s*migrate-[^-]+-(?:up|down)\s*$", "", content, flags=re.MULTILINE)
    else:
        digest_input = content
    md5_checksum = hashlib.md5(digest_input.encode("utf-8"), usedforsecurity=False).hexdigest()
    sha256_same_input = hashlib.sha256(digest_input.encode("utf-8")).hexdigest()

    assert BaseMigrationRunner.match_migration_checksum(content, md5_checksum) == "legacy"
    assert BaseMigrationRunner.verify_migration_checksum(content, md5_checksum) is True
    assert BaseMigrationRunner.match_migration_checksum(content, md5_checksum.upper()) == "legacy"
    assert BaseMigrationRunner.match_migration_checksum(content, sha256_same_input) is None

    tampered_version = content.replace("Version: 0001", "Version: 0001 extra", 1)
    assert BaseMigrationRunner.match_migration_checksum(tampered_version, md5_checksum) is None

    tampered_body = content.replace("CREATE TABLE a (id INT)", "CREATE TABLE a (id INT, b TEXT)", 1)
    assert BaseMigrationRunner.match_migration_checksum(tampered_body, md5_checksum) is None


@pytest.mark.parametrize("md5_form", ["pre_067", "raw"])
@pytest.mark.parametrize(
    ("old_content", "new_content"),
    [
        (
            "-- Version: 20251011120000\n-- name: migrate-20251011120000-up\nCREATE TABLE a (id INT);\n",
            "-- Version: 0001\n-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n",
        ),
        (
            '"""Migration.\n\nVersion: 20251011120000\n"""\n\n\ndef up(context=None):\n    return ["CREATE TABLE a (id INT)"]\n',
            '"""Migration.\n\nVersion: 0001\n"""\n\n\ndef up(context=None):\n    return ["CREATE TABLE a (id INT)"]\n',
        ),
    ],
    ids=["sql", "py"],
)
def test_md5_checksum_matches_renamed_version_header(md5_form: str, old_content: str, new_content: str) -> None:
    """Renamed files match pre-v0.67.0 and raw MD5 checksums when previous_version is supplied."""
    digest_input = (
        re.sub(r"^--\s*name:\s*migrate-[^-]+-(?:up|down)\s*$", "", old_content, flags=re.MULTILINE)
        if md5_form == "pre_067"
        else old_content
    )
    md5_checksum = hashlib.md5(digest_input.encode("utf-8"), usedforsecurity=False).hexdigest()

    assert BaseMigrationRunner.match_migration_checksum(new_content, md5_checksum) is None
    assert (
        BaseMigrationRunner.match_migration_checksum(new_content, md5_checksum, previous_version="20251011120000")
        == "legacy"
    )
    assert (
        BaseMigrationRunner.match_migration_checksum(new_content, md5_checksum, previous_version="20251011999999")
        is None
    )


@pytest.mark.parametrize(
    ("dialect", "comment_line"),
    [
        ("postgres", "-- regular postgres note"),
        ("postgres", "/* block note */"),
        ("mysql", "# mysql hash note"),
        ("snowflake", "// snowflake slash note"),
    ],
    ids=["pg-line", "pg-block", "mysql-hash", "snowflake-slash"],
)
def test_content_only_checksum_drops_dialect_comments_and_empty_statements(dialect: str, comment_line: str) -> None:
    """Dialect-specific plain comments and extra semicolons do not alter content-only digests."""
    base = "-- name: migrate-0001-up\nCREATE TABLE items (id INT);\n-- name: migrate-0001-down\nDROP TABLE items;\n"
    decorated = (
        f"{comment_line}\n-- name: migrate-0001-up\n\nCREATE TABLE   items (\n  id INT\n);;;\n"
        f"-- name: migrate-0001-down\n{comment_line}\nDROP TABLE   items;;\n"
    )
    assert MigrationChecksums.from_content(base, dialect=dialect) == MigrationChecksums.from_content(
        decorated, dialect=dialect
    )


@pytest.mark.parametrize(
    ("dialect", "directive"),
    [
        ("postgres", "-- fragment: helper\n"),
        ("postgres", "-- dialect: postgres\n"),
        ("postgres", "-- param: id int\n"),
        ("postgres", "-- slot: extra = 1\n"),
        ("postgres", "-- transactional: false\n"),
        ("postgres", "-- schema: analytics\n"),
        ("postgres", "-- Squashed from: 0001, 0002\n"),
        ("postgres", "/* slot: extra */\n"),
        ("postgres", "/* include: helper */\n"),
        ("mysql", "/*!50001 SET @a = 1 */;\n"),
        ("oracle", "/*+ FULL(items) */\n"),
    ],
    ids=[
        "fragment",
        "dialect",
        "param",
        "slot-directive",
        "transactional",
        "schema",
        "squashed-from",
        "slot-marker",
        "include-marker",
        "mysql-executable",
        "optimizer-hint",
    ],
)
def test_content_only_checksum_keeps_directives_hints_and_executable_comments(dialect: str, directive: str) -> None:
    """Every keep-list directive, hint, and executable comment changes the content-only digest."""
    base = "-- name: migrate-0001-up\nSELECT 1;\n"
    with_directive = f"-- name: migrate-0001-up\n{directive}SELECT 1;\n"
    assert (
        MigrationChecksums.from_content(base, dialect=dialect).up
        != MigrationChecksums.from_content(with_directive, dialect=dialect).up
    )


def test_content_only_checksum_preserves_postgres_dollar_quoted_bodies() -> None:
    """Comments inside PostgreSQL dollar-quoted function bodies remain part of the digest."""
    first = (
        "-- name: migrate-0001-up\nCREATE FUNCTION f() RETURNS void AS $$ -- keep v1\nBEGIN END;$$ LANGUAGE plpgsql;\n"
    )
    second = (
        "-- name: migrate-0001-up\nCREATE FUNCTION f() RETURNS void AS $$ -- keep v2\nBEGIN END;$$ LANGUAGE plpgsql;\n"
    )
    assert (
        MigrationChecksums.from_content(first, dialect="postgres").up
        != MigrationChecksums.from_content(second, dialect="postgres").up
    )


def test_content_only_checksum_splits_sql_up_and_down_sections() -> None:
    """Editing the downgrade section changes only the down digest while keeping the up digest stable."""
    first = "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n-- name: migrate-0001-down\nDROP TABLE a;\n"
    second = "-- name: migrate-0001-up\nCREATE TABLE a (id INT);\n-- name: migrate-0001-down\nDROP TABLE IF EXISTS a;\n"
    first_digests = MigrationChecksums.from_content(first, dialect="postgres")
    second_digests = MigrationChecksums.from_content(second, dialect="postgres")
    assert first_digests.up == second_digests.up
    assert first_digests.down is not None
    assert second_digests.down is not None
    assert first_digests.down != second_digests.down


def test_content_only_checksum_python_ignores_comments_docstrings_and_splits_down() -> None:
    """Python checksums ignore comments, blank lines, and docstrings while separating down()."""
    base = '"""Initial."""\ndef up():\n    return ["CREATE TABLE a (id INT)"]\n\ndef down():\n    return ["DROP TABLE a"]\n'
    commented = (
        '"""Updated docstring.\n\nMore prose.\n"""\n# header comment\n\n'
        'def up():  # trailing\n    """Fn doc."""\n    return ["CREATE TABLE a (id INT)"]   \n\n\n'
        'def down():\n    return ["DROP TABLE a"]\n'
    )
    down_changed = (
        '"""Initial."""\ndef up():\n    return ["CREATE TABLE a (id INT)"]\n\n'
        'def down():\n    return ["DROP TABLE IF EXISTS a"]\n'
    )
    base_digests = MigrationChecksums.from_content(base, suffix=".py")
    commented_digests = MigrationChecksums.from_content(commented, suffix=".py")
    down_digests = MigrationChecksums.from_content(down_changed, suffix=".py")

    assert base_digests == commented_digests
    assert base_digests.up == down_digests.up
    assert base_digests.down != down_digests.down

    squashed_a = '"""Squashed from: 0001, 0002"""\ndef up():\n    return ["SELECT 1"]\n'
    squashed_b = '"""Squashed from: 0001, 0003"""\ndef up():\n    return ["SELECT 1"]\n'
    assert (
        MigrationChecksums.from_content(squashed_a, suffix=".py").up
        != MigrationChecksums.from_content(squashed_b, suffix=".py").up
    )

    broken_py = "def up(:\n    pass\n"
    broken_digests = MigrationChecksums.from_content(broken_py, suffix=".py")
    assert len(broken_digests.up) == 64
    assert broken_digests.down is None


@pytest.mark.parametrize(
    ("dialect", "suffix", "content", "expected_up", "expected_down"),
    [
        (
            "postgres",
            ".sql",
            "-- comment\n-- name: migrate-0001-up\nCREATE FUNCTION f() RETURNS void AS $$ -- keep\nBEGIN END;$$ LANGUAGE plpgsql;;\n-- name: migrate-0001-down\nDROP FUNCTION f();\n",
            "85118387a62635d02e954d4601b07c584c25798875914d3f5e6f661ef3e034ae",
            "fdc41ce4ec64800c1513b00f7a1e1adcb08ba043397fead47eb40aab4f7ebb3e",
        ),
        (
            "mysql",
            ".sql",
            "-- name: migrate-0001-up\n/*!50001 CREATE TABLE t (id INT) */; # comment\n-- name: migrate-0001-down\nDROP TABLE t;\n",
            "83916d478bb190de0776c748f6fa6ec3d091fd4a5bebf5e7d595673af820ee9f",
            "3e477efb5790890088df09e4961b144082078751b01aee0bcbe0a1b6875b991c",
        ),
        (
            "snowflake",
            ".sql",
            "// sf note\n-- name: migrate-0001-up\nCREATE TABLE t (id INT);\n-- name: migrate-0001-down\nDROP TABLE t;\n",
            "256cbf480b4e4f694e5654d10f0990e05fa6f5fbd3796e6312acf30e7d9c8ea2",
            "3e477efb5790890088df09e4961b144082078751b01aee0bcbe0a1b6875b991c",
        ),
        (
            None,
            ".py",
            '"""Doc."""\n# note\ndef up():\n    return ["CREATE TABLE t (id INT)"]\n\ndef down():\n    return ["DROP TABLE t"]\n',
            "e22c88d8052c8987f1a6effbda046df996e500594b2324989056ba62bf34cae9",
            "ac6f6bdaa092e55c449fefb5f6a7b289ed16c49c458688703b4adcbd686b2fdf",
        ),
    ],
    ids=["postgres-sql", "mysql-sql", "snowflake-sql", "python"],
)
def test_content_only_checksum_golden_digests(
    dialect: str | None, suffix: str, content: str, expected_up: str, expected_down: str
) -> None:
    """Fixed inputs map to fixed hex digests per dialect so tokenizer regressions fail CI."""
    digests = MigrationChecksums.from_content(content, suffix=suffix, dialect=dialect)
    assert digests.up == expected_up
    assert digests.down == expected_down


def test_content_only_checksum_preserves_oracle_inline_division_and_standalone_slash() -> None:
    """Oracle inline division stays in the digest while standalone / statement terminators are dropped."""
    div_a = "-- name: migrate-0001-up\nSELECT 10 / 2 FROM dual;\n"
    div_b = "-- name: migrate-0001-up\nSELECT 10 / 3 FROM dual;\n"
    assert (
        MigrationChecksums.from_content(div_a, dialect="oracle").up
        != MigrationChecksums.from_content(div_b, dialect="oracle").up
    )

    with_slash = "-- name: migrate-0001-up\nBEGIN\n  NULL;\nEND;\n/\n"
    without_slash = "-- name: migrate-0001-up\nBEGIN\n  NULL;\nEND;\n"
    assert (
        MigrationChecksums.from_content(with_slash, dialect="oracle").up
        == MigrationChecksums.from_content(without_slash, dialect="oracle").up
    )


def test_content_only_checksum_preserves_python_code_sharing_line_with_docstring() -> None:
    """A docstring sharing a line with executable code does not strip the executable statement."""
    first = '"""doc"""; SQL = "SELECT 1"\ndef up():\n    return [SQL]\n'
    second = '"""doc"""; SQL = "SELECT 2"\ndef up():\n    return [SQL]\n'
    assert (
        MigrationChecksums.from_content(first, suffix=".py").up
        != MigrationChecksums.from_content(second, suffix=".py").up
    )

    unicode_doc_v1 = '"""Migration \u2014 adds table"""  # note v1\ndef up():\n    return ["SELECT 1"]\n'
    unicode_doc_v2 = '"""Migration \u2014 updated text"""  # note v2\ndef up():\n    return ["SELECT 1"]\n'
    assert (
        MigrationChecksums.from_content(unicode_doc_v1, suffix=".py").up
        == MigrationChecksums.from_content(unicode_doc_v2, suffix=".py").up
    )


def test_match_migration_checksums_rejects_non_ascii_down_checksum() -> None:
    """Corrupted non-ASCII recorded_down_checksum reports a downgrade mismatch rather than passing."""
    content = "-- name: migrate-0001-up\nCREATE TABLE t (id INT);\n-- name: migrate-0001-down\nDROP TABLE t;\n"
    current = MigrationChecksums.from_content(content, dialect="postgres")
    result = match_migration_checksums(
        content, recorded_checksum=current.up, recorded_down_checksum="corrupted-\u00e9", dialect="postgres"
    )
    assert result.matched is False
    assert result.drift_section == "downgrade"


@pytest.mark.parametrize("bad_ref", ["", "   ", "-n", "--all"])
def test_read_git_ref_migration_files_rejects_empty_or_flag_refs(tmp_path: Path, bad_ref: str) -> None:
    """Empty or option-like git refs are rejected before running git commands."""
    with pytest.raises(MigrationError, match="Invalid git ref"):
        read_git_ref_migration_files(tmp_path, bad_ref)


@requires_patchable_internals
@pytest.mark.parametrize(
    ("suffix", "dialect", "content"),
    [
        (
            ".sql",
            "postgres",
            (
                "-- name: migrate-0001-up\n-- comment\nSELECT /*+ INDEX(u) */ id, name FROM users WHERE id = 1;\n\n"
                "-- name: migrate-0001-down\nDROP TABLE users;\n"
            ),
        ),
        (
            ".sql",
            "mysql",
            "-- name: migrate-0002-up\nSELECT /*!50001 SQL_NO_CACHE */ 'a,b', (1) FROM t;\nGO\nSELECT 2;\n",
        ),
        (
            ".py",
            None,
            (
                '"""Migration without hash comments.\n\nSquashed from: 0001, 0002\n"""\n'
                "def up():   \n    return ['SELECT 1']  \n\n"
                "def down():\n    return ['DROP TABLE t']\n"
            ),
        ),
        (
            ".py",
            None,
            (
                '"""Migration with # hash comments."""\n'
                "# leading comment\n"
                "def up():\n"
                "    sql = \"SELECT '# keep literal' FROM t\"  # trailing comment\n"
                "    return [sql]\n\n"
                "def migrate_down():\n"
                "    return ['DROP TABLE t']  # down comment\n"
            ),
        ),
    ],
    ids=["sql-postgres", "sql-mysql-batch", "py-no-hash", "py-with-hash"],
)
def test_checksum_string_writer_and_fallback_parity(
    monkeypatch: pytest.MonkeyPatch, suffix: str, dialect: str | None, content: str
) -> None:
    """StringWriter and list[str] fallback paths produce byte-identical canonical text and SHA-256 digests."""
    monkeypatch.setattr(checksum_module, "_HAS_LIBRT_STRINGS", False)
    fallback_digests = MigrationChecksums.from_content(content, suffix=suffix, dialect=dialect)
    fallback_sections = (
        canonicalize_python_sections(content)
        if suffix == ".py"
        else canonicalize_sql_sections(content, dialect=dialect)
    )

    monkeypatch.setattr(checksum_module, "_HAS_LIBRT_STRINGS", True)
    writer_digests = MigrationChecksums.from_content(content, suffix=suffix, dialect=dialect)
    writer_sections = (
        canonicalize_python_sections(content)
        if suffix == ".py"
        else canonicalize_sql_sections(content, dialect=dialect)
    )

    assert writer_digests == fallback_digests
    assert writer_sections == fallback_sections


@requires_patchable_internals
def test_python_checksum_skips_tokenize_when_no_hash_present(monkeypatch: pytest.MonkeyPatch) -> None:
    """Python canonicalization skips tokenize.generate_tokens when '#' is absent, and preserves '#' inside literals."""
    no_hash = '"""Doc."""\r\ndef up():  \r\n    return ["SELECT 1"]  \r\n\r\ndef down():\r\n    return ["SELECT 0"]\r\n'
    with_hash_literal = "def up():\n    return [\"SELECT '# inside'\"]  # strip me\n"

    real_generate_tokens = checksum_module.tokenize.generate_tokens
    calls = 0

    def counting_generate_tokens(*args: object, **kwargs: object) -> object:
        nonlocal calls
        calls += 1
        return real_generate_tokens(*args, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(checksum_module.tokenize, "generate_tokens", counting_generate_tokens)

    up_no_hash, down_no_hash = canonicalize_python_sections(no_hash)
    assert calls == 0
    assert up_no_hash == 'def up():\n    return ["SELECT 1"]'
    assert down_no_hash == 'def down():\n    return ["SELECT 0"]'

    up_hash, down_hash = canonicalize_python_sections(with_hash_literal)
    assert calls == 1
    assert up_hash == "def up():\n    return [\"SELECT '# inside'\"]"
    assert down_hash is None
