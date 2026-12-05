"""Unit tests for sqlspec.adapters.pg8000.type_converter and data_dictionary."""

import logging
import subprocess
import sys
import textwrap
import types
from typing import Any

import pytest

from sqlspec.adapters.pg8000._typing import Pg8000ProgrammingError
from sqlspec.data_dictionary.dialects.postgres import PostgresSyncDataDictionary
from sqlspec.utils.arrow_helpers import _ARROW_TOKEN_FACTORIES
from sqlspec.utils.serializers import from_json, to_json


class _ColumnDesc:
    """Column metadata double exposing DB-API name and type_code attributes."""

    __slots__ = ("name", "type_code")

    def __init__(self, name: str, type_code: int) -> None:
        self.name = name
        self.type_code = type_code


class _FakeVector:
    """Fake pgvector Vector type for codec registration tests."""

    __slots__ = ("values",)

    def __init__(self, values: Any) -> None:
        self.values = list(values)

    def to_text(self) -> str:
        return "[" + ",".join(str(item) for item in self.values) + "]"

    @classmethod
    def from_text(cls, value: str) -> "_FakeVector":
        stripped = value.strip("[]")
        parts = [float(item) for item in stripped.split(",")] if stripped else []
        return cls(parts)


class _FakeHalfVector(_FakeVector):
    """Fake pgvector HalfVector type."""

    __slots__ = ()


class _FakeSparseVector(_FakeVector):
    """Fake pgvector SparseVector type."""

    __slots__ = ()


class _FakeNDArray:
    """Fake numpy ndarray class."""

    __slots__ = ("items",)

    def __init__(self, items: list[float]) -> None:
        self.items = items

    def __iter__(self) -> Any:
        return iter(self.items)


class _FakePgvectorCursor:
    """Minimal DB-API cursor double for pgvector OID probing."""

    __slots__ = ("close_calls", "error", "executed_sql", "rows")

    def __init__(self, rows: list[tuple[str, int]] | None = None, *, error: Exception | None = None) -> None:
        self.rows = rows if rows is not None else []
        self.error = error
        self.executed_sql: list[str] = []
        self.close_calls = 0

    def execute(self, sql: str) -> None:
        self.executed_sql.append(sql)
        if self.error is not None:
            raise self.error

    def fetchall(self) -> list[tuple[str, int]]:
        return list(self.rows)

    def close(self) -> None:
        self.close_calls += 1


class _FakePg8000Connection:
    """Minimal pg8000 DB-API connection double tracking codec registrations and transactions."""

    __slots__ = (
        "autocommit",
        "cursor_calls",
        "error",
        "in_adapters",
        "last_cursor",
        "out_adapters",
        "rollback_calls",
        "rows",
    )

    def __init__(
        self, *, autocommit: bool = False, rows: list[tuple[str, int]] | None = None, error: Exception | None = None
    ) -> None:
        self.autocommit = autocommit
        self.rows = rows if rows is not None else []
        self.error = error
        self.in_adapters: dict[int, Any] = {}
        self.out_adapters: dict[type, Any] = {}
        self.cursor_calls = 0
        self.rollback_calls = 0
        self.last_cursor: _FakePgvectorCursor | None = None

    def register_in_adapter(self, oid: int, fn: Any) -> None:
        self.in_adapters[oid] = fn

    def register_out_adapter(self, typ: type, fn: Any) -> None:
        self.out_adapters[typ] = fn

    def cursor(self) -> _FakePgvectorCursor:
        self.cursor_calls += 1
        cursor = _FakePgvectorCursor(self.rows, error=self.error)
        self.last_cursor = cursor
        return cursor

    def rollback(self) -> None:
        self.rollback_calls += 1


def _make_fake_pgvector_module(*, include_optional: bool = True) -> types.ModuleType:
    module = types.ModuleType("pgvector")
    module.Vector = _FakeVector  # type: ignore[attr-defined]
    if include_optional:
        module.HalfVector = _FakeHalfVector  # type: ignore[attr-defined]
        module.SparseVector = _FakeSparseVector  # type: ignore[attr-defined]
    return module


def _make_fake_numpy_module() -> types.ModuleType:
    module = types.ModuleType("numpy")
    module.ndarray = _FakeNDArray  # type: ignore[attr-defined]
    return module


def test_oid_tokens_are_valid_arrow_token_factories() -> None:
    """Every token in PG8000_OID_TOKENS maps to a known neutral Arrow token factory."""
    from sqlspec.adapters.pg8000.type_converter import JSON_OID, JSONB_OID, PG8000_OID_TOKENS

    assert JSON_OID == 114
    assert JSONB_OID == 3802
    assert len(PG8000_OID_TOKENS) == 20
    for token in PG8000_OID_TOKENS.values():
        assert token in _ARROW_TOKEN_FACTORIES


@pytest.mark.parametrize(
    ("description", "expected"),
    [
        (None, None),
        ([], None),
        ((), None),
        ([("unknown_col", 99999, None, None, None, None, None)], None),
        (
            [
                ("id", 23, None, None, None, None, None),
                ("name", 25, None, None, None, None, None),
                ("ts", 1184, None, None, None, None, None),
                ("amt", 1700, None, None, None, None, None),
                ("uid", 2950, None, None, None, None, None),
                ("custom", 99999, None, None, None, None, None),
            ],
            {"id": "int32", "name": "string", "ts": "timestamptz", "amt": "decimal", "uid": "string"},
        ),
        (
            [_ColumnDesc("flag", 16), _ColumnDesc("raw", 17), _ColumnDesc("dur", 1186), _ColumnDesc("mystery", 99999)],
            {"flag": "bool", "raw": "binary", "dur": "duration"},
        ),
        (
            [
                ("small", 21, None, None, None, None, None),
                ("big", 20, None, None, None, None, None),
                ("f4", 700, None, None, None, None, None),
                ("f8", 701, None, None, None, None, None),
                ("d", 1082, None, None, None, None, None),
                ("t", 1083, None, None, None, None, None),
                ("ts_naive", 1114, None, None, None, None, None),
                ("j", 114, None, None, None, None, None),
                ("jb", 3802, None, None, None, None, None),
                ("bpchar", 1042, None, None, None, None, None),
                ("varchar", 1043, None, None, None, None, None),
                ("pgname", 19, None, None, None, None, None),
            ],
            {
                "small": "int16",
                "big": "int64",
                "f4": "float32",
                "f8": "float64",
                "d": "date",
                "t": "time",
                "ts_naive": "timestamp",
                "j": "string",
                "jb": "string",
                "bpchar": "string",
                "varchar": "string",
                "pgname": "string",
            },
        ),
        ([("bad_bool", True, None, None, None, None, None), ("short",)], None),
    ],
)
def test_resolve_column_types(description: Any, expected: dict[str, str] | None) -> None:
    """resolve_column_types maps 7-tuple and attribute descriptions to neutral Arrow tokens."""
    from sqlspec.adapters.pg8000.type_converter import resolve_column_types

    assert resolve_column_types(description) == expected


@pytest.mark.parametrize(("use_custom_codecs",), [(False,), (True,)])
def test_register_json_codecs(use_custom_codecs: bool) -> None:
    """register_json_codecs binds OIDs 114 and 3802 on in-adapters and dict on out-adapters."""
    from sqlspec.adapters.pg8000.type_converter import JSON_OID, JSONB_OID, register_json_codecs

    conn = _FakePg8000Connection()
    if use_custom_codecs:

        def _serializer(value: Any) -> str:
            return f"custom:{value}"

        def _deserializer(raw: str) -> dict[str, str]:
            return {"raw": raw}

        register_json_codecs(conn, json_serializer=_serializer, json_deserializer=_deserializer)
        assert conn.in_adapters == {JSON_OID: _deserializer, JSONB_OID: _deserializer}
        assert conn.out_adapters == {dict: _serializer}
    else:
        register_json_codecs(conn)
        assert conn.in_adapters == {JSON_OID: from_json, JSONB_OID: from_json}
        assert conn.out_adapters == {dict: to_json}


def test_register_json_codecs_skips_missing_hooks() -> None:
    """register_json_codecs safely ignores connections without adapter registration hooks."""
    from sqlspec.adapters.pg8000.type_converter import register_json_codecs

    bare_connection = object()
    register_json_codecs(bare_connection)


def test_register_pgvector_returns_quietly_when_package_missing(monkeypatch: pytest.MonkeyPatch) -> None:
    """register_pgvector does not open a cursor when pgvector is not installed."""
    import sqlspec.adapters.pg8000.type_converter as tc

    monkeypatch.setattr(tc, "import_optional", lambda _name: None)
    conn = _FakePg8000Connection(rows=[("vector", 16385)])

    tc.register_pgvector(conn)

    assert conn.cursor_calls == 0
    assert conn.rollback_calls == 0
    assert conn.in_adapters == {}
    assert conn.out_adapters == {}


@pytest.mark.parametrize(
    ("autocommit", "rows", "numpy_installed", "expected_in_oids", "expected_out_types"),
    [
        (
            False,
            [("vector", 16385), ("halfvec", 16386)],
            False,
            {16385: _FakeVector.from_text, 16386: _FakeHalfVector.from_text},
            {_FakeVector, _FakeHalfVector},
        ),
        (
            True,
            [("vector", 16385), ("halfvec", 16386), ("sparsevec", 16387)],
            True,
            {16385: _FakeVector.from_text, 16386: _FakeHalfVector.from_text, 16387: _FakeSparseVector.from_text},
            {_FakeVector, _FakeHalfVector, _FakeSparseVector, _FakeNDArray},
        ),
        (False, [("vector", 16385)], True, {16385: _FakeVector.from_text}, {_FakeVector, _FakeNDArray}),
    ],
)
def test_register_pgvector_registers_codecs_and_manages_transaction(
    monkeypatch: pytest.MonkeyPatch,
    autocommit: bool,
    rows: list[tuple[str, int]],
    numpy_installed: bool,
    expected_in_oids: dict[int, Any],
    expected_out_types: set[type],
) -> None:
    """register_pgvector probes pg_type via DB-API cursor, binds codecs, and rolls back when non-autocommit."""
    import sqlspec.adapters.pg8000.type_converter as tc

    fake_pgvector = _make_fake_pgvector_module()
    fake_numpy = _make_fake_numpy_module() if numpy_installed else None

    def _fake_import_optional(name: str) -> Any:
        if name == "pgvector":
            return fake_pgvector
        if name == "numpy":
            return fake_numpy
        return None

    monkeypatch.setattr(tc, "import_optional", _fake_import_optional)
    conn = _FakePg8000Connection(autocommit=autocommit, rows=rows)

    tc.register_pgvector(conn)

    assert conn.cursor_calls == 1
    assert conn.last_cursor is not None
    assert conn.last_cursor.close_calls == 1
    assert len(conn.last_cursor.executed_sql) == 1
    assert "to_regtype('vector')" in conn.last_cursor.executed_sql[0]
    assert conn.rollback_calls == (0 if autocommit else 1)
    assert conn.in_adapters == expected_in_oids
    assert set(conn.out_adapters.keys()) == expected_out_types
    assert conn.out_adapters[_FakeVector](_FakeVector([1, 2])) == "[1,2]"
    if numpy_installed:
        assert conn.out_adapters[_FakeNDArray](_FakeNDArray([3.0, 4.0])) == "[3.0,4.0]"


@pytest.mark.parametrize(
    ("rows", "error", "expected_log_level"),
    [
        ([], None, None),
        ([("halfvec", 16386)], None, None),
        ([], Pg8000ProgrammingError({"S": "ERROR", "C": "42704", "M": 'type "vector" does not exist'}), None),
        ([], ValueError("vector type not found in the database"), None),
        (
            [],
            Pg8000ProgrammingError({"S": "ERROR", "C": "42501", "M": "permission denied for table pg_type"}),
            logging.WARNING,
        ),
        ([], RuntimeError("unexpected cursor failure"), logging.ERROR),
    ],
)
def test_register_pgvector_handles_missing_extension_and_errors(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    rows: list[tuple[str, int]],
    error: Exception | None,
    expected_log_level: int | None,
) -> None:
    """register_pgvector stays quiet on missing extension and logs unexpected failures without raising."""
    import sqlspec.adapters.pg8000.type_converter as tc

    fake_pgvector = _make_fake_pgvector_module()
    monkeypatch.setattr(tc, "import_optional", lambda name: fake_pgvector if name == "pgvector" else None)
    conn = _FakePg8000Connection(autocommit=False, rows=rows, error=error)

    with caplog.at_level(logging.WARNING, logger="sqlspec.adapters.pg8000.type_converter"):
        tc.register_pgvector(conn)

    assert conn.cursor_calls == 1
    assert conn.last_cursor is not None
    assert conn.last_cursor.close_calls == 1
    assert conn.rollback_calls == 1
    assert conn.in_adapters == {}
    assert conn.out_adapters == {}
    if expected_log_level is None:
        assert caplog.records == []
    else:
        assert any(record.levelno == expected_log_level for record in caplog.records)


def test_data_dictionary_subclasses_shared_postgres_sync_dictionary() -> None:
    """Pg8000DataDictionary reuses PostgresSyncDataDictionary with postgres dialect."""
    import sqlspec.adapters.pg8000.data_dictionary as dd

    dictionary = dd.Pg8000DataDictionary()
    assert dd.__all__ == ("Pg8000DataDictionary",)
    assert isinstance(dictionary, PostgresSyncDataDictionary)
    assert dictionary.dialect == "postgres"


def test_modules_never_import_optional_extras_or_sibling_adapters() -> None:
    """Importing type_converter and data_dictionary never loads pyarrow, pgvector, numpy, or sibling adapters."""
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            textwrap.dedent(
                """
                import importlib.abc
                import sys

                BLOCKED = ("pyarrow", "pgvector", "numpy", "sqlspec.adapters.psycopg", "sqlspec.adapters.asyncpg", "sqlspec.adapters.psqlpy")

                class _BlockExtras(importlib.abc.MetaPathFinder):
                    def find_spec(self, fullname, path=None, target=None):
                        if any(fullname == prefix or fullname.startswith(prefix + ".") for prefix in BLOCKED):
                            raise ModuleNotFoundError(fullname)
                        return None

                sys.meta_path.insert(0, _BlockExtras())
                import sqlspec.adapters.pg8000.data_dictionary as dd
                import sqlspec.adapters.pg8000.type_converter as tc

                for prefix in BLOCKED:
                    assert prefix not in sys.modules, f"Unexpectedly imported {prefix}"
                assert dd.Pg8000DataDictionary.dialect == "postgres"
                assert tc.PG8000_OID_TOKENS[23] == "int32"
                """
            ),
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
