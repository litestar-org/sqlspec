"""CRUD, query, execute_many, statement stack, script, and exception contract behaviors."""

import contextlib
from typing import Any, cast

import pytest

from sqlspec import SQL, SQLResult, StackExecutionError, StatementConfig, StatementStack, sql
from sqlspec.core import CursorPagination
from sqlspec.core.filters import (
    CursorFilter,
    CursorKey,
    InCollectionFilter,
    LimitOffsetFilter,
    OrderByFilter,
    SearchFilter,
)
from sqlspec.driver import AsyncDriverAdapterBase, SyncDriverAdapterBase
from sqlspec.exceptions import SQLParsingError, SQLSpecError
from tests.integration.adapters._shared._assertions import assert_result_data, assert_sql_result
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared._inputs import ExceptionViolationCase, StatementInputCase
from tests.integration.adapters._shared._schema import ContractRow, ContractTable
from tests.integration.adapters._shared.behaviors._helpers import (
    AsyncContractDriver,
    SyncContractDriver,
    _assert_sql_result_rows_affected,
    _delete_by_name_sql,
    _execute_async,
    _execute_sync,
    _reports_execute_rows_affected,
    _seed_async,
    _seed_sync,
    _sqlglot_dialect,
    _update_value_sql,
    dispatch_async_extra_assertions,
    dispatch_sync_extra_assertions,
    drop_dialect_table_async,
    drop_dialect_table_sync,
    register_async_extra_assertion,
    register_sync_extra_assertion,
)


def _drop_violation_tables_sync(
    driver: SyncContractDriver, case: DriverCase, violation: ExceptionViolationCase
) -> None:
    if case.dialect == "db2":
        for table in violation.drop_tables:
            drop_dialect_table_sync(driver, case, table)
    else:
        driver.execute_script(violation.teardown_script)


async def _drop_violation_tables_async(
    driver: AsyncContractDriver, case: DriverCase, violation: ExceptionViolationCase
) -> None:
    if case.dialect == "db2":
        for table in violation.drop_tables:
            await drop_dialect_table_async(driver, case, table)
    else:
        await driver.execute_script(violation.teardown_script)


DRIVER_BASICS_SCOPE = "driver_basics"


DRIVER_BASICS_PROOF_KEY = "driver_basics:noop"


def _driver_basics_noop_proof(driver: object, case: DriverCase) -> None:
    """No-op proof demonstrating the hook fires in the live matrix without changing pass/fail."""


async def _driver_basics_noop_proof_async(driver: object, case: DriverCase) -> None:
    """No-op async proof demonstrating the hook fires in the live matrix without changing pass/fail."""


def assert_sync_driver_basics_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers run the CRUD lifecycle and expose result column metadata."""
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    assert_execute_rows = _reports_execute_rows_affected(case)

    insert_result = sync_driver.execute(table.insert_qmark_sql, ("basics", 1, None))
    if assert_execute_rows:
        assert_sql_result(insert_result, rows_affected=1)
    sync_driver.commit()

    selected = assert_sql_result(sync_driver.execute(table.select_by_name_qmark_sql, ("basics",)))
    assert selected.column_names == ["name", "value", "note"]
    assert selected.get_data()[0] == {"name": "basics", "value": 1, "note": None}

    update_result = sync_driver.execute(_update_value_sql(table), (2, "basics"))
    if assert_execute_rows:
        assert_sql_result(update_result, rows_affected=1)
    sync_driver.commit()
    updated = assert_sql_result(sync_driver.execute(table.select_by_name_qmark_sql, ("basics",)))
    assert updated.get_data()[0]["value"] == 2
    assert sync_driver.select_value(table.select_count_sql) == 1

    delete_result = sync_driver.execute(_delete_by_name_sql(table), ("basics",))
    if assert_execute_rows:
        assert_sql_result(delete_result, rows_affected=1)
    sync_driver.commit()
    assert sync_driver.select_value(table.select_count_sql) == 0

    dispatch_sync_extra_assertions(driver, case, DRIVER_BASICS_SCOPE)


async def assert_async_driver_basics_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers run the CRUD lifecycle and expose result column metadata."""
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    assert_execute_rows = _reports_execute_rows_affected(case)

    insert_result = await async_driver.execute(table.insert_qmark_sql, ("basics", 1, None))
    if assert_execute_rows:
        assert_sql_result(insert_result, rows_affected=1)
    await async_driver.commit()

    selected = assert_sql_result(await async_driver.execute(table.select_by_name_qmark_sql, ("basics",)))
    assert selected.column_names == ["name", "value", "note"]
    assert selected.get_data()[0] == {"name": "basics", "value": 1, "note": None}

    update_result = await async_driver.execute(_update_value_sql(table), (2, "basics"))
    if assert_execute_rows:
        assert_sql_result(update_result, rows_affected=1)
    await async_driver.commit()
    updated = assert_sql_result(await async_driver.execute(table.select_by_name_qmark_sql, ("basics",)))
    assert updated.get_data()[0]["value"] == 2
    assert await async_driver.select_value(table.select_count_sql) == 1

    delete_result = await async_driver.execute(_delete_by_name_sql(table), ("basics",))
    if assert_execute_rows:
        assert_sql_result(delete_result, rows_affected=1)
    await async_driver.commit()
    assert await async_driver.select_value(table.select_count_sql) == 0

    await dispatch_async_extra_assertions(driver, case, DRIVER_BASICS_SCOPE)


_FILTER_SEED_ROWS = (
    ContractRow("alpha", 10),
    ContractRow("beta", 20),
    ContractRow("gamma", 30),
    ContractRow("delta", 40),
    ContractRow("epsilon", 50),
)


_GROUPED_SEED_ROWS = (
    ContractRow("alpha", 10),
    ContractRow("beta", 20),
    ContractRow("gamma", 20),
    ContractRow("delta", 30),
    ContractRow("epsilon", 30),
)


def assert_sync_filter_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers apply OrderBy/LimitOffset, InCollection, and Search filters."""
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(sync_driver, _FILTER_SEED_ROWS, table, case)
    base = f"SELECT name, value FROM {table.name}"

    paged = sync_driver.execute(base, OrderByFilter("value", "desc"), LimitOffsetFilter(limit=2, offset=1))
    assert [row["name"] for row in paged.get_data()] == ["delta", "gamma"]

    in_collection = sync_driver.execute(base, InCollectionFilter("value", [20, 40]), OrderByFilter("value", "asc"))
    assert [row["name"] for row in in_collection.get_data()] == ["beta", "delta"]

    if case.supports_search_filter:
        searched = sync_driver.execute(base, SearchFilter("name", "lta"))
        assert [row["name"] for row in searched.get_data()] == ["delta"]


async def assert_async_filter_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers apply OrderBy/LimitOffset, InCollection, and Search filters."""
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(async_driver, _FILTER_SEED_ROWS, table, case)
    base = f"SELECT name, value FROM {table.name}"

    paged = await async_driver.execute(base, OrderByFilter("value", "desc"), LimitOffsetFilter(limit=2, offset=1))
    assert [row["name"] for row in paged.get_data()] == ["delta", "gamma"]

    in_collection = await async_driver.execute(
        base, InCollectionFilter("value", [20, 40]), OrderByFilter("value", "asc")
    )
    assert [row["name"] for row in in_collection.get_data()] == ["beta", "delta"]

    if case.supports_search_filter:
        searched = await async_driver.execute(base, SearchFilter("name", "lta"))
        assert [row["name"] for row in searched.get_data()] == ["delta"]


_CURSOR_SEED_ROWS = (
    ContractRow("alpha", 10, "x"),
    ContractRow("beta", 20, None),
    ContractRow("gamma", 20, "y"),
    ContractRow("delta", 30, None),
    ContractRow("epsilon", 30, "x"),
    ContractRow("zeta", 30, None),
    ContractRow("eta", 40, "z"),
)


_CURSOR_SCENARIOS = (
    (CursorKey("value", "desc"), CursorKey("name")),
    (CursorKey("note", nulls="last"), CursorKey("name")),
    (CursorKey("note", "desc", "first"), CursorKey("name", "desc")),
)


def _expected_cursor_order(rows: tuple[ContractRow, ...], keys: tuple[CursorKey, ...]) -> list[str]:
    ordered_rows = list(rows)
    for key in reversed(keys):
        non_null = [row for row in ordered_rows if getattr(row, key.field_name) is not None]
        null_rows = [row for row in ordered_rows if getattr(row, key.field_name) is None]
        non_null.sort(key=lambda row: getattr(row, key.field_name), reverse=key.sort_order == "desc")
        ordered_rows = null_rows + non_null if key.nulls == "first" else non_null + null_rows
    return [row.name for row in ordered_rows]


def _check_cursor_walk(
    forward_pages: list[CursorPagination[dict[str, Any]]],
    backward_pages: list[CursorPagination[dict[str, Any]]],
    expected: list[str],
) -> None:
    forward = [row["name"] for page in forward_pages for row in page.items]
    backward = [row["name"] for page in reversed(backward_pages) for row in page.items]
    assert forward == expected
    assert len(set(forward)) == len(forward)
    assert backward == expected[: -len(forward_pages[-1].items)]
    assert not forward_pages[0].has_previous
    assert forward_pages[-1].next_cursor is None
    assert backward_pages[-1].previous_cursor is None


def assert_sync_cursor_pagination_contract(driver: object, case: DriverCase) -> None:
    """Assert cursor ordering, nullable keys, and bidirectional page traversal."""
    cursor_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(cursor_driver, _CURSOR_SEED_ROWS, table, case)
    base = sql.select("name", "value", "note", dialect=_sqlglot_dialect(case)).from_(table.name)
    for keys in _CURSOR_SCENARIOS:
        forward_pages = []
        cursor = None
        for _ in range(len(_CURSOR_SEED_ROWS)):
            cursor_filter = CursorFilter(keys, 2, cursor)
            page = cursor_filter.build_page(cursor_driver.select(base, cursor_filter))
            forward_pages.append(page)
            cursor = page.next_cursor
            if cursor is None:
                break
        backward_pages = []
        cursor = forward_pages[-1].previous_cursor
        for _ in range(len(_CURSOR_SEED_ROWS)):
            if cursor is None:
                break
            cursor_filter = CursorFilter(keys, 2, cursor)
            page = cursor_filter.build_page(cursor_driver.select(base, cursor_filter))
            backward_pages.append(page)
            cursor = page.previous_cursor
        _check_cursor_walk(forward_pages, backward_pages, _expected_cursor_order(_CURSOR_SEED_ROWS, keys))
    if case.supports_grouped_subquery:
        grouped = (
            sql.select("value", "COUNT(*) AS c", dialect=_sqlglot_dialect(case)).from_(table.name).group_by("value")
        )
        groups: list[dict[str, Any]] = []
        cursor = None
        for _ in range(len(_CURSOR_SEED_ROWS)):
            cursor_filter = CursorFilter([CursorKey("value")], 2, cursor)
            page = cursor_filter.build_page(cursor_driver.select(grouped, cursor_filter))
            groups.extend(page.items)
            cursor = page.next_cursor
            if cursor is None:
                break
        assert [(row["value"], row["c"]) for row in groups] == [(10, 1), (20, 2), (30, 3), (40, 1)]


async def assert_async_cursor_pagination_contract(driver: object, case: DriverCase) -> None:
    """Assert cursor ordering, nullable keys, and bidirectional page traversal."""
    cursor_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(cursor_driver, _CURSOR_SEED_ROWS, table, case)
    base = sql.select("name", "value", "note", dialect=_sqlglot_dialect(case)).from_(table.name)
    for keys in _CURSOR_SCENARIOS:
        forward_pages = []
        cursor = None
        for _ in range(len(_CURSOR_SEED_ROWS)):
            cursor_filter = CursorFilter(keys, 2, cursor)
            page = cursor_filter.build_page(await cursor_driver.select(base, cursor_filter))
            forward_pages.append(page)
            cursor = page.next_cursor
            if cursor is None:
                break
        backward_pages = []
        cursor = forward_pages[-1].previous_cursor
        for _ in range(len(_CURSOR_SEED_ROWS)):
            if cursor is None:
                break
            cursor_filter = CursorFilter(keys, 2, cursor)
            page = cursor_filter.build_page(await cursor_driver.select(base, cursor_filter))
            backward_pages.append(page)
            cursor = page.previous_cursor
        _check_cursor_walk(forward_pages, backward_pages, _expected_cursor_order(_CURSOR_SEED_ROWS, keys))
    if case.supports_grouped_subquery:
        grouped = (
            sql.select("value", "COUNT(*) AS c", dialect=_sqlglot_dialect(case)).from_(table.name).group_by("value")
        )
        groups: list[dict[str, Any]] = []
        cursor = None
        for _ in range(len(_CURSOR_SEED_ROWS)):
            cursor_filter = CursorFilter([CursorKey("value")], 2, cursor)
            page = cursor_filter.build_page(await cursor_driver.select(grouped, cursor_filter))
            groups.extend(page.items)
            cursor = page.next_cursor
            if cursor is None:
                break
        assert [(row["value"], row["c"]) for row in groups] == [(10, 1), (20, 2), (30, 3), (40, 1)]


def assert_sync_complex_query_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers run grouped aggregation and correlated subquery selects."""
    if not case.supports_grouped_subquery:
        pytest.skip(f"{case.adapter} does not support grouped aggregation / correlated subqueries")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(sync_driver, _GROUPED_SEED_ROWS, table, case)

    grouped = sync_driver.execute(
        f"SELECT value, COUNT(*) AS count FROM {table.name} GROUP BY value HAVING COUNT(*) >= 2 ORDER BY value"
    )
    assert [(row["value"], row["count"]) for row in grouped.get_data()] == [(20, 2), (30, 2)]

    top = sync_driver.execute(
        f"SELECT name FROM {table.name} WHERE value = (SELECT MAX(value) FROM {table.name}) ORDER BY name"
    )
    assert [row["name"] for row in top.get_data()] == ["delta", "epsilon"]


async def assert_async_complex_query_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers run grouped aggregation and correlated subquery selects."""
    if not case.supports_grouped_subquery:
        pytest.skip(f"{case.adapter} does not support grouped aggregation / correlated subqueries")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(async_driver, _GROUPED_SEED_ROWS, table, case)

    grouped = await async_driver.execute(
        f"SELECT value, COUNT(*) AS count FROM {table.name} GROUP BY value HAVING COUNT(*) >= 2 ORDER BY value"
    )
    assert [(row["value"], row["count"]) for row in grouped.get_data()] == [(20, 2), (30, 2)]

    top = await async_driver.execute(
        f"SELECT name FROM {table.name} WHERE value = (SELECT MAX(value) FROM {table.name}) ORDER BY name"
    )
    assert [row["name"] for row in top.get_data()] == ["delta", "epsilon"]


def _set_operation_pagination_statements(case: DriverCase) -> tuple[tuple[SQL, list[int] | None], ...]:
    base = f"SELECT value FROM {case.table.name} UNION ALL SELECT value FROM {case.table.name}"
    config = StatementConfig(dialect=_sqlglot_dialect(case))
    ordered = SQL(base + " ORDER BY value", statement_config=config)
    unordered = SQL(base, statement_config=config)
    return (
        (ordered.limit(3).offset(2), [20, 20, 30]),
        (ordered.paginate(2, 3), [20, 30, 30]),
        (unordered.limit(3).offset(2), None),
        (unordered.paginate(2, 3), None),
    )


def _assert_set_operation_page(result: SQLResult, expected: list[int] | None) -> None:
    rows = result.get_data()
    assert len(rows) == 3
    if expected is not None:
        assert [row["value"] for row in rows] == expected


def assert_sync_set_operation_pagination_contract(driver: object, case: DriverCase) -> None:
    """Assert ordered and unordered set-operation pagination executes correctly."""
    sync_driver = cast("SyncContractDriver", driver)
    _seed_sync(sync_driver, _FILTER_SEED_ROWS, case.table, case)
    for statement, expected in _set_operation_pagination_statements(case):
        _assert_set_operation_page(sync_driver.execute(statement), expected)
    result = sync_driver.execute("SELECT value FROM " + case.table.name, LimitOffsetFilter(3, 1))
    assert len(result.get_data()) == 3


async def assert_async_set_operation_pagination_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers share the set-operation pagination contract."""
    async_driver = cast("AsyncContractDriver", driver)
    await _seed_async(async_driver, _FILTER_SEED_ROWS, case.table, case)
    for statement, expected in _set_operation_pagination_statements(case):
        _assert_set_operation_page(await async_driver.execute(statement), expected)
    result = await async_driver.execute("SELECT value FROM " + case.table.name, LimitOffsetFilter(3, 1))
    assert len(result.get_data()) == 3


STATEMENT_STACK_SCOPE = "statement_stack"


STATEMENT_STACK_PARITY_PROOF_KEY = "statement_stack:native_fallback_parity"


def assert_sync_statement_stack_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers execute a StatementStack sequentially with per-operation results."""
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    assert_execute_rows = _reports_execute_rows_affected(case)

    sync_driver.execute(table.delete_sql)
    sync_driver.commit()
    stack = (
        StatementStack()
        .push_execute(table.insert_qmark_sql, ("stack-one", 10, None))
        .push_execute(table.insert_qmark_sql, ("stack-two", 20, None))
        .push_execute(table.select_count_sql)
    )
    results = sync_driver.execute_stack(stack)
    sync_driver.commit()
    try:
        assert len(results) == 3
        if assert_execute_rows:
            assert results[0].rows_affected == 1
            assert results[1].rows_affected == 1
        count_result = results[2].result
        assert isinstance(count_result, SQLResult)
        assert count_result.get_data()[0]["count"] == 2
        dispatch_sync_extra_assertions(driver, case, STATEMENT_STACK_SCOPE)
    finally:
        sync_driver.execute(table.delete_sql)
        sync_driver.commit()


async def assert_async_statement_stack_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers execute a StatementStack sequentially with per-operation results."""
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    assert_execute_rows = _reports_execute_rows_affected(case)

    await async_driver.execute(table.delete_sql)
    await async_driver.commit()
    stack = (
        StatementStack()
        .push_execute(table.insert_qmark_sql, ("stack-one", 10, None))
        .push_execute(table.insert_qmark_sql, ("stack-two", 20, None))
        .push_execute(table.select_count_sql)
    )
    results = await async_driver.execute_stack(stack)
    await async_driver.commit()
    try:
        assert len(results) == 3
        if assert_execute_rows:
            assert results[0].rows_affected == 1
            assert results[1].rows_affected == 1
        count_result = results[2].result
        assert isinstance(count_result, SQLResult)
        assert count_result.get_data()[0]["count"] == 2
        await dispatch_async_extra_assertions(driver, case, STATEMENT_STACK_SCOPE)
    finally:
        await async_driver.execute(table.delete_sql)
        await async_driver.commit()


def _statement_stack_parity_input(table: ContractTable) -> StatementStack:
    return (
        StatementStack()
        .push_execute(table.insert_qmark_sql, ("parity-first", 10, None))
        .push_execute(table.insert_qmark_sql, (None, 20, None))
        .push_execute(table.insert_qmark_sql, ("parity-third", 30, None))
    )


def _sync_statement_stack_observation(
    driver: SyncContractDriver, case: DriverCase, *, fallback: bool, continue_on_error: bool
) -> "tuple[tuple[str, ...], type[Exception], int]":
    table = case.table
    driver.execute(table.delete_sql)
    driver.commit()
    stack_error: StackExecutionError | None = None
    try:
        stack = _statement_stack_parity_input(table)
        if continue_on_error:
            if fallback:
                results = SyncDriverAdapterBase.execute_stack(cast("Any", driver), stack, continue_on_error=True)
            else:
                driver_any = cast("Any", driver)
                prepared_operations = driver_any._prepare_pipeline_operations(stack)
                assert prepared_operations is not None
                results = driver_any._execute_stack_pipeline(stack, prepared_operations)
            assert len(results) == 3
            assert results[0].error is None
            assert results[2].error is None
            result_error = results[1].error
            assert isinstance(result_error, StackExecutionError)
            stack_error = result_error
        else:
            try:
                if fallback:
                    SyncDriverAdapterBase.execute_stack(cast("Any", driver), stack, continue_on_error=False)
                else:
                    driver_any = cast("Any", driver)
                    prepared_operations = driver_any._prepare_pipeline_operations(stack)
                    assert prepared_operations is not None
                    driver_any._execute_stack_pipeline(stack, prepared_operations)
            except StackExecutionError as exc:
                stack_error = exc
            else:
                msg = "fail-fast statement stack did not raise StackExecutionError"
                raise AssertionError(msg)

        driver.rollback()
        durable_rows = driver.execute(table.select_ordered_sql).get_data()
        assert stack_error is not None
        return tuple(row["name"] for row in durable_rows), type(stack_error), stack_error.operation_index
    finally:
        with contextlib.suppress(Exception):
            driver.rollback()
        driver.execute(table.delete_sql)
        driver.commit()


async def _async_statement_stack_observation(
    driver: AsyncContractDriver, case: DriverCase, *, fallback: bool, continue_on_error: bool
) -> "tuple[tuple[str, ...], type[Exception], int]":
    table = case.table
    await driver.execute(table.delete_sql)
    await driver.commit()
    stack_error: StackExecutionError | None = None
    try:
        stack = _statement_stack_parity_input(table)
        if continue_on_error:
            if fallback:
                results = await AsyncDriverAdapterBase.execute_stack(cast("Any", driver), stack, continue_on_error=True)
            elif case.native_stack_parity_mode == "psycopg":
                driver_any = cast("Any", driver)
                prepared_operations = driver_any._prepare_pipeline_operations(stack)
                assert prepared_operations is not None
                results = await driver_any._execute_stack_pipeline(stack, prepared_operations)
            else:
                results = await cast("Any", driver)._execute_stack_native(stack, continue_on_error=True)
            assert len(results) == 3
            assert results[0].error is None
            assert results[2].error is None
            result_error = results[1].error
            assert isinstance(result_error, StackExecutionError)
            stack_error = result_error
        else:
            try:
                if fallback:
                    await AsyncDriverAdapterBase.execute_stack(cast("Any", driver), stack, continue_on_error=False)
                elif case.native_stack_parity_mode == "psycopg":
                    driver_any = cast("Any", driver)
                    prepared_operations = driver_any._prepare_pipeline_operations(stack)
                    assert prepared_operations is not None
                    await driver_any._execute_stack_pipeline(stack, prepared_operations)
                else:
                    await cast("Any", driver)._execute_stack_native(stack, continue_on_error=False)
            except StackExecutionError as exc:
                stack_error = exc
            else:
                msg = "fail-fast statement stack did not raise StackExecutionError"
                raise AssertionError(msg)

        await driver.rollback()
        durable_rows = (await driver.execute(table.select_ordered_sql)).get_data()
        assert stack_error is not None
        return tuple(row["name"] for row in durable_rows), type(stack_error), stack_error.operation_index
    finally:
        with contextlib.suppress(Exception):
            await driver.rollback()
        await driver.execute(table.delete_sql)
        await driver.commit()


def assert_sync_statement_stack_parity_contract(driver: object, case: DriverCase) -> None:
    """Assert psycopg native fail-fast stacks match the base fallback contract."""
    if case.native_stack_parity_mode != "psycopg":
        pytest.skip(f"{case.adapter} has no active sync native stack parity case")
    from sqlspec.adapters.psycopg.core import pipeline_supported

    if not pipeline_supported():
        pytest.skip("psycopg pipeline unavailable")
    sync_driver = cast("SyncContractDriver", driver)
    driver_any = cast("Any", driver)
    if driver_any.stack_native_disabled:
        pytest.skip("native statement stacks disabled")

    fallback = _sync_statement_stack_observation(sync_driver, case, fallback=True, continue_on_error=False)
    native = _sync_statement_stack_observation(sync_driver, case, fallback=False, continue_on_error=False)
    assert native == fallback
    assert native == ((), StackExecutionError, 1)


async def assert_async_statement_stack_parity_contract(driver: object, case: DriverCase) -> None:
    """Assert async native stacks match valid base fallback error and durability semantics."""
    if case.native_stack_parity_mode == "none":
        pytest.skip(f"{case.adapter} has no active async native stack parity case")
    if case.native_stack_parity_mode == "psycopg":
        from sqlspec.adapters.psycopg.core import pipeline_supported

        if not pipeline_supported():
            pytest.skip("psycopg pipeline unavailable")
    async_driver = cast("AsyncContractDriver", driver)
    driver_any = cast("Any", driver)
    if driver_any.stack_native_disabled:
        pytest.skip("native statement stacks disabled")
    if case.native_stack_parity_mode == "oracle" and not await driver_any._pipeline_native_supported():
        pytest.skip("Oracle native pipeline unavailable")

    continue_on_error = case.native_stack_continue_on_error
    fallback = await _async_statement_stack_observation(
        async_driver, case, fallback=True, continue_on_error=continue_on_error
    )
    native = await _async_statement_stack_observation(
        async_driver, case, fallback=False, continue_on_error=continue_on_error
    )
    assert native == fallback
    expected_durable_names = ("parity-first", "parity-third") if continue_on_error else ()
    assert native == (expected_durable_names, StackExecutionError, 1)


def assert_sync_execute_many_contract(driver: object, case: DriverCase) -> None:
    """Assert sync execute-many behavior for a driver case."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    result = sync_driver.execute_many(
        table.insert_qmark_sql, [("alpha", 10, None), ("beta", 20, None), ("gamma", 30, None)]
    )

    _assert_sql_result_rows_affected(result, case, 3, "execute_many")
    assert_result_data(
        sync_driver.execute(table.select_ordered_sql),
        (
            {"name": "alpha", "value": 10, "note": None},
            {"name": "beta", "value": 20, "note": None},
            {"name": "gamma", "value": 30, "note": None},
        ),
    )


async def assert_async_execute_many_contract(driver: object, case: DriverCase) -> None:
    """Assert async execute-many behavior for a driver case."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    result = await async_driver.execute_many(
        table.insert_qmark_sql, [("alpha", 10, None), ("beta", 20, None), ("gamma", 30, None)]
    )

    _assert_sql_result_rows_affected(result, case, 3, "execute_many")
    assert_result_data(
        await async_driver.execute(table.select_ordered_sql),
        (
            {"name": "alpha", "value": 10, "note": None},
            {"name": "beta", "value": 20, "note": None},
            {"name": "gamma", "value": 30, "note": None},
        ),
    )


def assert_sync_execute_many_empty_contract(driver: object, case: DriverCase) -> None:
    """Assert an empty sync execute-many batch is a no-op with a zero row count."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    result = sync_driver.execute_many(table.insert_qmark_sql, [])

    assert result.rows_affected == 0
    assert sync_driver.select_value(table.select_count_sql) == 0


async def assert_async_execute_many_empty_contract(driver: object, case: DriverCase) -> None:
    """Assert an empty async execute-many batch is a no-op with a zero row count."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    result = await async_driver.execute_many(table.insert_qmark_sql, [])

    assert result.rows_affected == 0
    assert await async_driver.select_value(table.select_count_sql) == 0


def assert_sync_execute_many_mutation_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers batch insert, update, and delete with accurate row counts."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    inserted = sync_driver.execute_many(table.insert_qmark_sql, [("a", 1, None), ("b", 2, None), ("c", 3, None)])
    _assert_sql_result_rows_affected(inserted, case, 3, "execute_many")
    sync_driver.commit()
    assert sync_driver.select_value(table.select_count_sql) == 3

    updated = sync_driver.execute_many(_update_value_sql(table), [(10, "a"), (20, "b")])
    _assert_sql_result_rows_affected(updated, case, 2, "execute_many")
    sync_driver.commit()

    deleted = sync_driver.execute_many(_delete_by_name_sql(table), [("a",), ("b",)])
    _assert_sql_result_rows_affected(deleted, case, 2, "execute_many")
    sync_driver.commit()
    assert sync_driver.select_value(table.select_count_sql) == 1


async def assert_async_execute_many_mutation_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers batch insert, update, and delete with accurate row counts."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    inserted = await async_driver.execute_many(table.insert_qmark_sql, [("a", 1, None), ("b", 2, None), ("c", 3, None)])
    _assert_sql_result_rows_affected(inserted, case, 3, "execute_many")
    await async_driver.commit()
    assert await async_driver.select_value(table.select_count_sql) == 3

    updated = await async_driver.execute_many(_update_value_sql(table), [(10, "a"), (20, "b")])
    _assert_sql_result_rows_affected(updated, case, 2, "execute_many")
    await async_driver.commit()

    deleted = await async_driver.execute_many(_delete_by_name_sql(table), [("a",), ("b",)])
    _assert_sql_result_rows_affected(deleted, case, 2, "execute_many")
    await async_driver.commit()
    assert await async_driver.select_value(table.select_count_sql) == 1


def assert_sync_execute_many_input_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers batch a large sequence and an is_many SQL object."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table

    large_batch = [(f"item-{index}", index, None) for index in range(200)]
    large_result = sync_driver.execute_many(table.insert_qmark_sql, large_batch)
    _assert_sql_result_rows_affected(large_result, case, 200, "execute_many")
    sync_driver.commit()
    assert sync_driver.select_value(table.select_count_sql) == 200

    sql_object = SQL(table.insert_qmark_sql, [("obj-1", 1, None), ("obj-2", 2, None)], is_many=True)
    object_result = sync_driver.execute(sql_object)
    _assert_sql_result_rows_affected(object_result, case, 2, "execute_many")
    sync_driver.commit()
    assert sync_driver.select_value(table.select_count_sql) == 202


async def assert_async_execute_many_input_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers batch a large sequence and an is_many SQL object."""
    if not case.supports_execute_many:
        pytest.skip(f"{case.adapter} has no verified execute_many support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table

    large_batch = [(f"item-{index}", index, None) for index in range(200)]
    large_result = await async_driver.execute_many(table.insert_qmark_sql, large_batch)
    _assert_sql_result_rows_affected(large_result, case, 200, "execute_many")
    await async_driver.commit()
    assert await async_driver.select_value(table.select_count_sql) == 200

    sql_object = SQL(table.insert_qmark_sql, [("obj-1", 1, None), ("obj-2", 2, None)], is_many=True)
    object_result = await async_driver.execute(sql_object)
    _assert_sql_result_rows_affected(object_result, case, 2, "execute_many")
    await async_driver.commit()
    assert await async_driver.select_value(table.select_count_sql) == 202


EXECUTE_MANY_SPECIFICS_SCOPE = "execute_many_specifics"


def assert_sync_execute_many_specifics_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-specific execute_many proofs (arrays/JSON/edge cases), if any."""
    dispatch_sync_extra_assertions(driver, case, EXECUTE_MANY_SPECIFICS_SCOPE)


async def assert_async_execute_many_specifics_contract(driver: object, case: DriverCase) -> None:
    """Run an adapter's folded driver-specific execute_many proofs (arrays/JSON/edge cases), if any."""
    await dispatch_async_extra_assertions(driver, case, EXECUTE_MANY_SPECIFICS_SCOPE)


def assert_sync_statement_input_contract(driver: object, case: DriverCase, input_case: StatementInputCase) -> None:
    """Assert sync drivers return equivalent rows for one statement input shape."""
    sync_driver = cast("SyncContractDriver", driver)
    _seed_sync(sync_driver, input_case.setup_rows, case.table, case)

    statement = input_case.statement_factory(case.table.name, _sqlglot_dialect(case))
    result = _execute_sync(sync_driver, statement, input_case.parameters)
    assert_result_data(result, input_case.expected_data)

    repeat_result = _execute_sync(sync_driver, statement, input_case.parameters)
    assert_result_data(repeat_result, input_case.expected_data)


async def assert_async_statement_input_contract(
    driver: object, case: DriverCase, input_case: StatementInputCase
) -> None:
    """Assert async drivers return equivalent rows for one statement input shape."""
    async_driver = cast("AsyncContractDriver", driver)
    await _seed_async(async_driver, input_case.setup_rows, case.table, case)

    statement = input_case.statement_factory(case.table.name, _sqlglot_dialect(case))
    result = await _execute_async(async_driver, statement, input_case.parameters)
    assert_result_data(result, input_case.expected_data)

    repeat_result = await _execute_async(async_driver, statement, input_case.parameters)
    assert_result_data(repeat_result, input_case.expected_data)


def assert_sync_result_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers expose common result helper behavior."""
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    _seed_sync(
        sync_driver, (ContractRow("result1", 10), ContractRow("result2", 20), ContractRow("result3", 30)), table, case
    )

    result = assert_sql_result(sync_driver.execute(table.select_ordered_sql))
    assert result.get_first() == {"name": "result1", "value": 10, "note": None}
    assert result.get_count() == 3
    assert not result.is_empty()
    assert sync_driver.select_value(table.select_count_sql) == 3
    assert sync_driver.select_one(table.select_by_name_qmark_sql, ("result2",)) == {
        "name": "result2",
        "value": 20,
        "note": None,
    }
    assert sync_driver.select_one_or_none(table.select_by_name_qmark_sql, ("missing",)) is None

    empty_result = assert_sql_result(sync_driver.execute(table.select_by_name_qmark_sql, ("missing",)))
    assert empty_result.is_empty()
    assert empty_result.get_first() is None


async def assert_async_result_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers expose common result helper behavior."""
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await _seed_async(
        async_driver, (ContractRow("result1", 10), ContractRow("result2", 20), ContractRow("result3", 30)), table, case
    )

    result = assert_sql_result(await async_driver.execute(table.select_ordered_sql))
    assert result.get_first() == {"name": "result1", "value": 10, "note": None}
    assert result.get_count() == 3
    assert not result.is_empty()
    assert await async_driver.select_value(table.select_count_sql) == 3
    assert await async_driver.select_one(table.select_by_name_qmark_sql, ("result2",)) == {
        "name": "result2",
        "value": 20,
        "note": None,
    }
    assert await async_driver.select_one_or_none(table.select_by_name_qmark_sql, ("missing",)) is None

    empty_result = assert_sql_result(await async_driver.execute(table.select_by_name_qmark_sql, ("missing",)))
    assert empty_result.is_empty()
    assert empty_result.get_first() is None


def assert_sync_script_error_contract(driver: object, case: DriverCase) -> None:
    """Assert sync drivers execute scripts and normalize generic SQL errors."""
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table.name

    result = sync_driver.execute_script(f"""
        INSERT INTO {table} (name, value) VALUES ('script1', 10);
        INSERT INTO {table} (name, value) VALUES ('script2', 20);
        UPDATE {table} SET value = 30 WHERE name = 'script1';
    """)
    assert_sql_result(result)
    assert result.operation_type == "SCRIPT"
    assert_result_data(
        sync_driver.execute(f"SELECT name, value FROM {table} WHERE name LIKE 'script%' ORDER BY name"),
        ({"name": "script1", "value": 30}, {"name": "script2", "value": 20}),
    )

    if case.invalid_sql_error_policy == "parser":
        with pytest.raises(SQLParsingError):
            sync_driver.execute(f"SELCT * FROM {table}")
    elif case.invalid_sql_error_policy == "database":
        with pytest.raises(SQLSpecError):
            sync_driver.execute(f"SELCT * FROM {table}")
    if case.invalid_sql_error_policy != "emulator_retries":
        with pytest.raises(SQLSpecError):
            sync_driver.execute("SELECT * FROM missing_contract_table")


def assert_sync_script_parameter_embedding_contract(driver: object, case: DriverCase) -> None:
    """Assert a flat script payload embeds distinct values across statements."""
    if not case.supports_execute_script:
        pytest.skip(f"{case.adapter} has no verified execute_script support")
    sync_driver = cast("SyncContractDriver", driver)
    table = case.table
    sync_driver.execute(table.delete_sql)
    sync_driver.commit()

    result = sync_driver.execute_script(
        f"INSERT INTO {table.name} (name, value) VALUES (?, ?); "
        f"INSERT INTO {table.name} (name, value) VALUES (?, ?); "
        f"UPDATE {table.name} SET value = ? WHERE name = ?",
        ("embed-one", 10, "embed-two", 20, 99, "embed-two"),
    )
    sync_driver.commit()

    assert_sql_result(result)
    assert result.operation_type == "SCRIPT"
    assert_result_data(
        sync_driver.execute(f"SELECT name, value FROM {table.name} ORDER BY value"),
        ({"name": "embed-one", "value": 10}, {"name": "embed-two", "value": 99}),
    )


async def assert_async_script_error_contract(driver: object, case: DriverCase) -> None:
    """Assert async drivers execute scripts and normalize generic SQL errors."""
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table.name

    result = await async_driver.execute_script(f"""
        INSERT INTO {table} (name, value) VALUES ('script1', 10);
        INSERT INTO {table} (name, value) VALUES ('script2', 20);
        UPDATE {table} SET value = 30 WHERE name = 'script1';
    """)
    assert_sql_result(result)
    assert result.operation_type == "SCRIPT"
    assert_result_data(
        await async_driver.execute(f"SELECT name, value FROM {table} WHERE name LIKE 'script%' ORDER BY name"),
        ({"name": "script1", "value": 30}, {"name": "script2", "value": 20}),
    )

    if case.invalid_sql_error_policy == "parser":
        with pytest.raises(SQLParsingError):
            await async_driver.execute(f"SELCT * FROM {table}")
    elif case.invalid_sql_error_policy == "database":
        with pytest.raises(SQLSpecError):
            await async_driver.execute(f"SELCT * FROM {table}")
    if case.invalid_sql_error_policy != "emulator_retries":
        with pytest.raises(SQLSpecError):
            await async_driver.execute("SELECT * FROM missing_contract_table")


async def assert_async_script_parameter_embedding_contract(driver: object, case: DriverCase) -> None:
    """Assert async script execution embeds a flat payload with distinct values."""
    if not case.supports_execute_script:
        pytest.skip(f"{case.adapter} has no verified execute_script support")
    async_driver = cast("AsyncContractDriver", driver)
    table = case.table
    await async_driver.execute(table.delete_sql)
    await async_driver.commit()

    result = await async_driver.execute_script(
        f"INSERT INTO {table.name} (name, value) VALUES (?, ?); "
        f"INSERT INTO {table.name} (name, value) VALUES (?, ?); "
        f"UPDATE {table.name} SET value = ? WHERE name = ?",
        ("embed-one", 10, "embed-two", 20, 99, "embed-two"),
    )
    await async_driver.commit()

    assert_sql_result(result)
    assert result.operation_type == "SCRIPT"
    assert_result_data(
        await async_driver.execute(f"SELECT name, value FROM {table.name} ORDER BY value"),
        ({"name": "embed-one", "value": 10}, {"name": "embed-two", "value": 99}),
    )


def assert_sync_exception_contract(driver: object, case: DriverCase, violation: ExceptionViolationCase) -> None:
    """Assert sync drivers normalize one constraint violation to its sqlspec exception type."""
    sync_driver = cast("SyncContractDriver", driver)

    _drop_violation_tables_sync(sync_driver, case, violation)
    sync_driver.execute_script(violation.create_script)
    sync_driver.commit()
    if violation.seed_statement is not None:
        sync_driver.execute(violation.seed_statement, violation.seed_parameters)
        sync_driver.commit()

    try:
        with pytest.raises(violation.expected_exception):
            sync_driver.execute(violation.trigger_statement, violation.trigger_parameters)
    finally:
        with contextlib.suppress(Exception):
            sync_driver.rollback()
        with contextlib.suppress(Exception):
            _drop_violation_tables_sync(sync_driver, case, violation)
            sync_driver.commit()


async def assert_async_exception_contract(driver: object, case: DriverCase, violation: ExceptionViolationCase) -> None:
    """Assert async drivers normalize one constraint violation to its sqlspec exception type."""
    async_driver = cast("AsyncContractDriver", driver)

    await _drop_violation_tables_async(async_driver, case, violation)
    await async_driver.execute_script(violation.create_script)
    await async_driver.commit()
    if violation.seed_statement is not None:
        await async_driver.execute(violation.seed_statement, violation.seed_parameters)
        await async_driver.commit()

    try:
        with pytest.raises(violation.expected_exception):
            await async_driver.execute(violation.trigger_statement, violation.trigger_parameters)
    finally:
        with contextlib.suppress(Exception):
            await async_driver.rollback()
        with contextlib.suppress(Exception):
            await _drop_violation_tables_async(async_driver, case, violation)
            await async_driver.commit()


register_sync_extra_assertion(DRIVER_BASICS_PROOF_KEY, DRIVER_BASICS_SCOPE, _driver_basics_noop_proof)
register_async_extra_assertion(DRIVER_BASICS_PROOF_KEY, DRIVER_BASICS_SCOPE, _driver_basics_noop_proof_async)
register_sync_extra_assertion(
    STATEMENT_STACK_PARITY_PROOF_KEY, STATEMENT_STACK_SCOPE, assert_sync_statement_stack_parity_contract
)
register_async_extra_assertion(
    STATEMENT_STACK_PARITY_PROOF_KEY, STATEMENT_STACK_SCOPE, assert_async_statement_stack_parity_contract
)


__all__ = (
    "DRIVER_BASICS_PROOF_KEY",
    "DRIVER_BASICS_SCOPE",
    "EXECUTE_MANY_SPECIFICS_SCOPE",
    "STATEMENT_STACK_PARITY_PROOF_KEY",
    "STATEMENT_STACK_SCOPE",
    "assert_async_complex_query_contract",
    "assert_async_cursor_pagination_contract",
    "assert_async_driver_basics_contract",
    "assert_async_exception_contract",
    "assert_async_execute_many_contract",
    "assert_async_execute_many_empty_contract",
    "assert_async_execute_many_input_contract",
    "assert_async_execute_many_mutation_contract",
    "assert_async_execute_many_specifics_contract",
    "assert_async_filter_contract",
    "assert_async_result_contract",
    "assert_async_script_error_contract",
    "assert_async_script_parameter_embedding_contract",
    "assert_async_set_operation_pagination_contract",
    "assert_async_statement_input_contract",
    "assert_async_statement_stack_contract",
    "assert_async_statement_stack_parity_contract",
    "assert_sync_complex_query_contract",
    "assert_sync_cursor_pagination_contract",
    "assert_sync_driver_basics_contract",
    "assert_sync_exception_contract",
    "assert_sync_execute_many_contract",
    "assert_sync_execute_many_empty_contract",
    "assert_sync_execute_many_input_contract",
    "assert_sync_execute_many_mutation_contract",
    "assert_sync_execute_many_specifics_contract",
    "assert_sync_filter_contract",
    "assert_sync_result_contract",
    "assert_sync_script_error_contract",
    "assert_sync_script_parameter_embedding_contract",
    "assert_sync_set_operation_pagination_contract",
    "assert_sync_statement_input_contract",
    "assert_sync_statement_stack_contract",
    "assert_sync_statement_stack_parity_contract",
)
