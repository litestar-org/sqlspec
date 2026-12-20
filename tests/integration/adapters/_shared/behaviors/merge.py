"""MERGE builder runtime, bulk-MERGE, and table-fixture MERGE contract behaviors."""

import contextlib
from decimal import Decimal
from pathlib import Path
from typing import Any, cast

import pytest

from sqlspec import SQLResult, sql
from sqlspec.exceptions import UniqueViolationError
from sqlspec.utils.fixtures import load_table_fixtures_sync
from sqlspec.utils.serializers import to_json
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _lower_keys,
    _pc_table,
    drop_dialect_table_async,
    drop_dialect_table_sync,
)


def _drop_merge_table_sync(driver: SyncContractDriver, case: DriverCase, table: str) -> None:
    if drop_dialect_table_sync(driver, case, table):
        if case.dialect != "oracle":
            driver.commit()
        return
    driver.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
    driver.commit()


async def _drop_merge_table_async(driver: AsyncContractDriver, case: DriverCase, table: str) -> None:
    if await drop_dialect_table_async(driver, case, table):
        if case.dialect != "oracle":
            await driver.commit()
        return
    await driver.execute(f"DROP TABLE IF EXISTS {table} CASCADE")
    await driver.commit()


def _merge_dialect(case: DriverCase) -> str:
    return case.dialect if case.dialect in {"db2", "oracle", "snowflake"} else "postgres"


def _merge_table_sql(case: DriverCase, table: str) -> str:
    if case.dialect == "oracle":
        return (
            f"CREATE TABLE {table} ("
            "id NUMBER PRIMARY KEY, "
            "name VARCHAR2(100) NOT NULL, "
            "price NUMBER(10, 2), "
            "stock NUMBER DEFAULT 0, "
            "category VARCHAR2(50)"
            ")"
        )
    if case.dialect == "db2":
        return (
            f"CREATE TABLE {table} ("
            "id INTEGER NOT NULL PRIMARY KEY, "
            "name VARCHAR(100) NOT NULL, "
            "price DECIMAL(10, 2), "
            "stock INTEGER DEFAULT 0, "
            "category VARCHAR(50)"
            ")"
        )
    return (
        f"CREATE TABLE {table} ("
        "id INTEGER PRIMARY KEY, "
        "name TEXT NOT NULL, "
        "price NUMERIC(10, 2), "
        "stock INTEGER DEFAULT 0, "
        "category TEXT"
        ")"
    )


def _merge_source(rows: list[dict[str, object]], case: DriverCase) -> object:
    return rows[0] if case.dialect == "oracle" and len(rows) == 1 else rows


def _merge_upsert_query(table: str, rows: list[dict[str, object]], case: DriverCase) -> object:
    return (
        sql
        .merge(dialect=_merge_dialect(case))
        .into(table, alias="t")
        .using(_merge_source(rows, case), alias="src")
        .on("t.id = src.id")
        .when_matched_then_update(
            name=sql.raw("src.name"),
            price=sql.raw("src.price"),
            stock=sql.raw("src.stock"),
            category=sql.raw("src.category"),
        )
        .when_not_matched_then_insert(
            id=sql.raw("src.id"),
            name=sql.raw("src.name"),
            price=sql.raw("src.price"),
            stock=sql.raw("src.stock"),
            category=sql.raw("src.category"),
        )
    )


def _merge_price(value: object) -> float | None:
    if value is None:
        return None
    assert isinstance(value, int | float | Decimal)
    return float(value)


def assert_sync_merge_contract(driver: object, case: DriverCase) -> None:
    """Assert sync MERGE updates, inserts, expressions, conditions, NULLs, and table sources."""
    if not case.supports_merge:
        pytest.skip(f"{case.id} does not support MERGE")
    sync_driver = cast("SyncContractDriver", driver)
    target = _pc_table(case, "merge")
    source = _pc_table(case, "merge_src")
    _drop_merge_table_sync(sync_driver, case, source)
    _drop_merge_table_sync(sync_driver, case, target)
    sync_driver.execute(_merge_table_sql(case, target))
    sync_driver.execute(_merge_table_sql(case, source))
    sync_driver.execute(
        f"INSERT INTO {target} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
        id=1,
        name="Existing Product",
        price=Decimal("19.99"),
        stock=10,
        category="old",
    )
    sync_driver.commit()
    try:
        result = sync_driver.execute(
            _merge_upsert_query(
                target,
                [{"id": 1, "name": "Updated Product", "price": Decimal("24.99"), "stock": 11, "category": "new"}],
                case,
            )
        )
        assert isinstance(result, SQLResult)
        row = _lower_keys(sync_driver.execute(f"SELECT name, price FROM {target} WHERE id = 1").get_data()[0])
        assert row["name"] == "Updated Product"
        assert _merge_price(row["price"]) == 24.99

        sync_driver.execute(
            _merge_upsert_query(
                target,
                [{"id": 2, "name": "Inserted Product", "price": Decimal("39.99"), "stock": 5, "category": "new"}],
                case,
            )
        )
        inserted = _lower_keys(sync_driver.execute(f"SELECT name, stock FROM {target} WHERE id = 2").get_data()[0])
        assert inserted["name"] == "Inserted Product"
        assert inserted["stock"] == 5

        sync_driver.execute(
            sql
            .merge(dialect=_merge_dialect(case))
            .into(target, alias="t")
            .using(_merge_source([{"id": 1, "additional": 5, "new_price": Decimal("5.00")}], case), alias="src")
            .on("t.id = src.id")
            .when_matched_then_update({"stock": sql.raw("t.stock + src.additional"), "price": sql.raw("src.new_price")})
        )
        expression = _lower_keys(sync_driver.execute(f"SELECT price, stock FROM {target} WHERE id = 1").get_data()[0])
        assert _merge_price(expression["price"]) == 5.0
        assert expression["stock"] == 16

        sync_driver.execute(
            _merge_upsert_query(
                target, [{"id": 1, "name": "Null Product", "price": None, "stock": None, "category": None}], case
            )
        )
        null_row = _lower_keys(
            sync_driver.execute(f"SELECT price, stock, category FROM {target} WHERE id = 1").get_data()[0]
        )
        assert null_row["price"] is None
        assert null_row["stock"] is None
        assert null_row["category"] is None

        sync_driver.execute(
            f"INSERT INTO {source} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
            id=1,
            name="Staged Update",
            price=Decimal("99.99"),
            stock=100,
            category="staged",
        )
        sync_driver.execute(
            f"INSERT INTO {source} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
            id=3,
            name="Staged Insert",
            price=Decimal("149.99"),
            stock=50,
            category="staged",
        )
        sync_driver.execute(
            sql
            .merge(dialect=_merge_dialect(case))
            .into(target, alias="t")
            .using(source, alias="s")
            .on("t.id = s.id")
            .when_matched_then_update(
                name=sql.raw("s.name"),
                price=sql.raw("s.price"),
                stock=sql.raw("s.stock"),
                category=sql.raw("s.category"),
            )
            .when_not_matched_then_insert(columns=["id", "name", "price", "stock", "category"])
        )
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {target}") == 3
        staged = _lower_keys(sync_driver.execute(f"SELECT name, stock FROM {target} WHERE id = 3").get_data()[0])
        assert staged["name"] == "Staged Insert"
        assert staged["stock"] == 50
    finally:
        _drop_merge_table_sync(sync_driver, case, source)
        _drop_merge_table_sync(sync_driver, case, target)


async def assert_async_merge_contract(driver: object, case: DriverCase) -> None:
    """Async mirror of assert_sync_merge_contract."""
    if not case.supports_merge:
        pytest.skip(f"{case.id} does not support MERGE")
    async_driver = cast("AsyncContractDriver", driver)
    target = _pc_table(case, "merge")
    source = _pc_table(case, "merge_src")
    await _drop_merge_table_async(async_driver, case, source)
    await _drop_merge_table_async(async_driver, case, target)
    await async_driver.execute(_merge_table_sql(case, target))
    await async_driver.execute(_merge_table_sql(case, source))
    await async_driver.execute(
        f"INSERT INTO {target} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
        id=1,
        name="Existing Product",
        price=Decimal("19.99"),
        stock=10,
        category="old",
    )
    await async_driver.commit()
    try:
        result = await async_driver.execute(
            _merge_upsert_query(
                target,
                [{"id": 1, "name": "Updated Product", "price": Decimal("24.99"), "stock": 11, "category": "new"}],
                case,
            )
        )
        assert isinstance(result, SQLResult)
        row = _lower_keys((await async_driver.execute(f"SELECT name, price FROM {target} WHERE id = 1")).get_data()[0])
        assert row["name"] == "Updated Product"
        assert _merge_price(row["price"]) == 24.99

        await async_driver.execute(
            _merge_upsert_query(
                target,
                [{"id": 2, "name": "Inserted Product", "price": Decimal("39.99"), "stock": 5, "category": "new"}],
                case,
            )
        )
        inserted = _lower_keys(
            (await async_driver.execute(f"SELECT name, stock FROM {target} WHERE id = 2")).get_data()[0]
        )
        assert inserted["name"] == "Inserted Product"
        assert inserted["stock"] == 5

        await async_driver.execute(
            sql
            .merge(dialect=_merge_dialect(case))
            .into(target, alias="t")
            .using(_merge_source([{"id": 1, "additional": 5, "new_price": Decimal("5.00")}], case), alias="src")
            .on("t.id = src.id")
            .when_matched_then_update({"stock": sql.raw("t.stock + src.additional"), "price": sql.raw("src.new_price")})
        )
        expression = _lower_keys(
            (await async_driver.execute(f"SELECT price, stock FROM {target} WHERE id = 1")).get_data()[0]
        )
        assert _merge_price(expression["price"]) == 5.0
        assert expression["stock"] == 16

        await async_driver.execute(
            _merge_upsert_query(
                target, [{"id": 1, "name": "Null Product", "price": None, "stock": None, "category": None}], case
            )
        )
        null_row = _lower_keys(
            (await async_driver.execute(f"SELECT price, stock, category FROM {target} WHERE id = 1")).get_data()[0]
        )
        assert null_row["price"] is None
        assert null_row["stock"] is None
        assert null_row["category"] is None

        await async_driver.execute(
            f"INSERT INTO {source} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
            id=1,
            name="Staged Update",
            price=Decimal("99.99"),
            stock=100,
            category="staged",
        )
        await async_driver.execute(
            f"INSERT INTO {source} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
            id=3,
            name="Staged Insert",
            price=Decimal("149.99"),
            stock=50,
            category="staged",
        )
        await async_driver.execute(
            sql
            .merge(dialect=_merge_dialect(case))
            .into(target, alias="t")
            .using(source, alias="s")
            .on("t.id = s.id")
            .when_matched_then_update(
                name=sql.raw("s.name"),
                price=sql.raw("s.price"),
                stock=sql.raw("s.stock"),
                category=sql.raw("s.category"),
            )
            .when_not_matched_then_insert(columns=["id", "name", "price", "stock", "category"])
        )
        assert await async_driver.select_value(f"SELECT COUNT(*) AS count FROM {target}") == 3
        staged = _lower_keys(
            (await async_driver.execute(f"SELECT name, stock FROM {target} WHERE id = 3")).get_data()[0]
        )
        assert staged["name"] == "Staged Insert"
        assert staged["stock"] == 50
    finally:
        await _drop_merge_table_async(async_driver, case, source)
        await _drop_merge_table_async(async_driver, case, target)


def _merge_bulk_rows(count: int, *, include_nulls: bool = False) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = [
        {
            "id": i,
            "name": f"Product {i}",
            "price": Decimal(f"{10 + i}.99"),
            "stock": i * 10,
            "category": "bulk" if i % 2 == 0 else "regular",
        }
        for i in range(1, count + 1)
    ]
    if include_nulls:
        rows.extend([
            {"id": count + 1, "name": "Null Price", "price": None, "stock": 10, "category": None},
            {"id": count + 2, "name": "Null Stock", "price": Decimal("30.99"), "stock": None, "category": "books"},
        ])
    return rows


def assert_sync_merge_bulk_contract(driver: object, case: DriverCase) -> None:
    """Assert sync bulk MERGE handles JSON/recordset source expansion, updates, inserts, and NULL values."""
    if not case.supports_merge_bulk:
        pytest.skip(f"{case.id} does not support bulk MERGE")
    sync_driver = cast("SyncContractDriver", driver)
    table = _pc_table(case, "mergebulk")
    _drop_merge_table_sync(sync_driver, case, table)
    sync_driver.execute(_merge_table_sql(case, table))
    sync_driver.commit()
    try:
        sync_driver.execute(_merge_upsert_query(table, _merge_bulk_rows(100), case))
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {table}") == 100
        assert sync_driver.select_value(f"SELECT COUNT(*) AS count FROM {table} WHERE category = 'bulk'") == 50

        sync_driver.execute(
            f"INSERT INTO {table} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
            id=200,
            name="Old Product",
            price=Decimal("5.00"),
            stock=100,
            category="old",
        )
        sync_driver.execute(
            _merge_upsert_query(
                table,
                [
                    {
                        "id": 200,
                        "name": "Updated Product",
                        "price": Decimal("15.00"),
                        "stock": 50,
                        "category": "updated",
                    },
                    {
                        "id": 201,
                        "name": "Inserted Product",
                        "price": Decimal("30.00"),
                        "stock": 10,
                        "category": "inserted",
                    },
                ],
                case,
            )
        )
        updated = _lower_keys(sync_driver.execute(f"SELECT name, category FROM {table} WHERE id = 200").get_data()[0])
        assert updated["name"] == "Updated Product"
        assert updated["category"] == "updated"

        sync_driver.execute(_merge_upsert_query(table, _merge_bulk_rows(10, include_nulls=True), case))
        null_row = _lower_keys(sync_driver.execute(f"SELECT price, category FROM {table} WHERE id = 11").get_data()[0])
        assert null_row["price"] is None
        assert null_row["category"] is None
    finally:
        _drop_merge_table_sync(sync_driver, case, table)


async def assert_async_merge_bulk_contract(driver: object, case: DriverCase) -> None:
    """Async mirror of assert_sync_merge_bulk_contract."""
    if not case.supports_merge_bulk:
        pytest.skip(f"{case.id} does not support bulk MERGE")
    async_driver = cast("AsyncContractDriver", driver)
    table = _pc_table(case, "mergebulk")
    await _drop_merge_table_async(async_driver, case, table)
    await async_driver.execute(_merge_table_sql(case, table))
    await async_driver.commit()
    try:
        await async_driver.execute(_merge_upsert_query(table, _merge_bulk_rows(100), case))
        assert await async_driver.select_value(f"SELECT COUNT(*) AS count FROM {table}") == 100
        assert await async_driver.select_value(f"SELECT COUNT(*) AS count FROM {table} WHERE category = 'bulk'") == 50

        await async_driver.execute(
            f"INSERT INTO {table} (id, name, price, stock, category) VALUES (:id, :name, :price, :stock, :category)",
            id=200,
            name="Old Product",
            price=Decimal("5.00"),
            stock=100,
            category="old",
        )
        await async_driver.execute(
            _merge_upsert_query(
                table,
                [
                    {
                        "id": 200,
                        "name": "Updated Product",
                        "price": Decimal("15.00"),
                        "stock": 50,
                        "category": "updated",
                    },
                    {
                        "id": 201,
                        "name": "Inserted Product",
                        "price": Decimal("30.00"),
                        "stock": 10,
                        "category": "inserted",
                    },
                ],
                case,
            )
        )
        updated = _lower_keys(
            (await async_driver.execute(f"SELECT name, category FROM {table} WHERE id = 200")).get_data()[0]
        )
        assert updated["name"] == "Updated Product"
        assert updated["category"] == "updated"

        await async_driver.execute(_merge_upsert_query(table, _merge_bulk_rows(10, include_nulls=True), case))
        null_row = _lower_keys(
            (await async_driver.execute(f"SELECT price, category FROM {table} WHERE id = 11")).get_data()[0]
        )
        assert null_row["price"] is None
        assert null_row["category"] is None
    finally:
        await _drop_merge_table_async(async_driver, case, table)


def _table_fixtures_merge_ddl(case: DriverCase, table: str) -> "tuple[str, str, str, bool]":
    if case.dialect == "oracle":
        create_sql = (
            f'CREATE TABLE "{table}" ('
            '"id" NUMBER(10) PRIMARY KEY, '
            '"scope_id" NUMBER(10) NOT NULL, '
            '"rule_key" VARCHAR2(64) NOT NULL, '
            '"enabled" NUMBER(1) NOT NULL, '
            '"created_at" VARCHAR2(32) NOT NULL, '
            'CONSTRAINT uq_fix_multi_scope_rule UNIQUE ("scope_id", "rule_key"))'
        )
        select_sql = f'SELECT "id", "scope_id", "rule_key", "enabled", "created_at" FROM "{table}" ORDER BY "id"'
        drop_sql = f'DROP TABLE "{table}"'
        return create_sql, select_sql, drop_sql, False
    if case.dialect == "db2":
        create_sql = (
            f'CREATE TABLE "{table}" ('
            '"id" INTEGER NOT NULL PRIMARY KEY, '
            '"scope_id" INTEGER NOT NULL, '
            '"rule_key" VARCHAR(64) NOT NULL, '
            '"enabled" SMALLINT NOT NULL, '
            '"created_at" VARCHAR(32) NOT NULL, '
            'CONSTRAINT uq_fix_multi_scope_rule UNIQUE ("scope_id", "rule_key"))'
        )
        select_sql = f'SELECT "id", "scope_id", "rule_key", "enabled", "created_at" FROM "{table}" ORDER BY "id"'
        drop_sql = f'DROP TABLE "{table}"'
        return create_sql, select_sql, drop_sql, False
    if case.dialect in {"postgres", "postgresql"}:
        create_sql = (
            f'CREATE TABLE "{table}" ('
            '"id" INTEGER PRIMARY KEY, '
            '"scope_id" INTEGER NOT NULL, '
            '"rule_key" VARCHAR(64) NOT NULL, '
            '"enabled" BOOLEAN NOT NULL, '
            '"created_at" VARCHAR(32) NOT NULL, '
            'CONSTRAINT uq_fix_multi_scope_rule UNIQUE ("scope_id", "rule_key"))'
        )
        select_sql = f'SELECT "id", "scope_id", "rule_key", "enabled", "created_at" FROM "{table}" ORDER BY "id"'
        drop_sql = f'DROP TABLE IF EXISTS "{table}"'
        return create_sql, select_sql, drop_sql, True
    create_sql = (
        f"CREATE TABLE [{table}] ("
        "id INT IDENTITY(1,1) PRIMARY KEY, "
        "scope_id INT NOT NULL, "
        "rule_key NVARCHAR(64) NOT NULL, "
        "enabled BIT NOT NULL, "
        "created_at NVARCHAR(32) NOT NULL, "
        "CONSTRAINT uq_fix_multi_scope_rule UNIQUE (scope_id, rule_key))"
    )
    select_sql = f"SELECT id, scope_id, rule_key, enabled, created_at FROM [{table}] ORDER BY id"
    drop_sql = f"DROP TABLE IF EXISTS [{table}]"
    return create_sql, select_sql, drop_sql, True


def assert_sync_table_fixtures_merge_contract(driver: object, case: DriverCase, tmp_path: Path) -> None:
    """Assert sync table-fixture MERGE handles single-key and multi-key conflict keys cleanly."""
    if not case.supports_table_fixtures_merge:
        pytest.skip(f"{case.id} does not opt into table-fixture MERGE contracts")
    sync_driver = cast("Any", driver)
    table = "FIXTURE_MULTI_RULES" if case.dialect in {"db2", "oracle"} else "fixture_multi_rules"
    create_sql, select_sql, drop_sql, uses_bool = _table_fixtures_merge_ddl(case, table)
    on_val: Any = True if uses_bool else 1
    off_val: Any = False if uses_bool else 0

    with contextlib.suppress(Exception):
        sync_driver.execute(drop_sql)
        sync_driver.commit()
    sync_driver.execute(create_sql)
    sync_driver.commit()
    conflict_spec = {table: (("id",), ("scope_id", "rule_key"))}
    try:
        (tmp_path / f"{table}.json").write_text(
            to_json([
                {"id": 1, "scope_id": 10, "rule_key": "alpha", "enabled": on_val, "created_at": "2026-01-01"},
                {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": on_val, "created_at": "2026-01-02"},
            ]),
            encoding="utf-8",
        )
        load_table_fixtures_sync(sync_driver, tmp_path, conflict_keys={table: "id"})

        (tmp_path / f"{table}.json").write_text(
            to_json([
                {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": off_val, "created_at": "2099-01-01"},
                {"id": 99, "scope_id": 10, "rule_key": "beta", "enabled": off_val, "created_at": "2099-01-02"},
                {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": on_val, "created_at": "2026-01-03"},
            ]),
            encoding="utf-8",
        )
        load_table_fixtures_sync(
            sync_driver, tmp_path, conflict_keys=conflict_spec, exclude_update_columns=["created_at"]
        )

        rows = sync_driver.select(select_sql)
        assert rows == [
            {"id": 1, "scope_id": 10, "rule_key": "alpha_renamed", "enabled": off_val, "created_at": "2026-01-01"},
            {"id": 2, "scope_id": 10, "rule_key": "beta", "enabled": off_val, "created_at": "2026-01-02"},
            {"id": 3, "scope_id": 10, "rule_key": "gamma", "enabled": on_val, "created_at": "2026-01-03"},
        ]

        if case.dialect == "oracle":
            (tmp_path / f"{table}.json").write_text(
                to_json([{"id": 1, "scope_id": 10, "rule_key": "beta", "enabled": on_val, "created_at": "2026-01-05"}]),
                encoding="utf-8",
            )
            with pytest.raises(UniqueViolationError):
                load_table_fixtures_sync(sync_driver, tmp_path, conflict_keys=conflict_spec)
    finally:
        with contextlib.suppress(Exception):
            sync_driver.execute(drop_sql)
            sync_driver.commit()


__all__ = (
    "assert_async_merge_bulk_contract",
    "assert_async_merge_contract",
    "assert_sync_merge_bulk_contract",
    "assert_sync_merge_contract",
    "assert_sync_table_fixtures_merge_contract",
)
