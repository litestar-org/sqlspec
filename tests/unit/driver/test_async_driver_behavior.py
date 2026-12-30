"""Behavioral unit tests for AsyncDriverAdapterBase, AsyncPool helpers, and AsyncDataDictionaryBase."""

from dataclasses import dataclass
from pathlib import Path
from typing import Any, cast

import pytest
from sqlglot import exp

from sqlspec.adapters.aiosqlite import AiosqliteConfig
from sqlspec.adapters.aiosqlite.data_dictionary import AiosqliteDataDictionary
from sqlspec.adapters.aiosqlite.driver import AiosqliteDriver
from sqlspec.builder import sql
from sqlspec.core import SQL, StatementStack
from sqlspec.data_dictionary import DDLResult, MetadataCapability, MetadataResult, MetadataSupport, ObjectIdentity
from sqlspec.driver._async import (
    AsyncDataDictionaryBase,
    AsyncDriverAdapterBase,
    AsyncPoolConnectionContext,
    AsyncPoolSessionFactory,
)
from sqlspec.exceptions import (
    ImproperConfigurationError,
    MultipleResultsFoundError,
    NotFoundError,
    StorageCapabilityError,
)
from sqlspec.typing import PYARROW_INSTALLED


@dataclass
class _AsyncItemRow:
    id: int
    name: str


class _PlainAsyncDataDictionary(AsyncDataDictionaryBase):
    """Minimal concrete AsyncDataDictionaryBase leaving optional metadata methods at base defaults."""

    dialect = "sqlite"

    async def get_version(self, driver: Any) -> Any:
        _ = driver
        return None

    async def get_feature_flag(self, driver: Any, feature: str) -> bool:
        _ = driver, feature
        return False

    async def get_optimal_type(self, driver: Any, type_category: str) -> str:
        _ = driver, type_category
        return "TEXT"

    async def get_tables(self, driver: Any, schema: str | None = None) -> list[Any]:
        return await AiosqliteDataDictionary().get_tables(driver, schema=schema)

    async def get_columns(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[Any]:
        return await AiosqliteDataDictionary().get_columns(driver, table=table, schema=schema)

    async def get_indexes(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[Any]:
        return await AiosqliteDataDictionary().get_indexes(driver, table=table, schema=schema)

    async def get_foreign_keys(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[Any]:
        return await AiosqliteDataDictionary().get_foreign_keys(driver, table=table, schema=schema)


class _RichAsyncDataDictionary(_PlainAsyncDataDictionary):
    """AsyncDataDictionaryBase exposing types, sequences, views, constraints, dependencies, and native hooks."""

    def __init__(
        self,
        *,
        native_schema: list[DDLResult] | None = None,
        native_objects: dict[tuple[str, str], DDLResult] | None = None,
        omit_table_name_in_schema_queries: bool = False,
        support_domains: bool = True,
    ) -> None:
        super().__init__()
        self._native_schema = native_schema
        self._native_objects = native_objects or {}
        self._omit_table_name = omit_table_name_in_schema_queries
        self._support_domains = support_domains

    async def get_types(self, driver: Any, schema: str | None = None) -> MetadataResult:
        _ = driver, schema
        if not self._support_domains:
            return await super().get_types(driver, schema=schema)
        cap = MetadataCapability("types", MetadataSupport.SUPPORTED)
        return MetadataResult(
            "types",
            capability=cap,
            items=(
                {
                    "type_name": "status_enum",
                    "schema_name": "main",
                    "definition": "CREATE TYPE status_enum AS ENUM ('a')",
                },
            ),
        )

    async def get_sequences(self, driver: Any, schema: str | None = None) -> MetadataResult:
        _ = driver, schema
        if not self._support_domains:
            return await super().get_sequences(driver, schema=schema)
        cap = MetadataCapability("sequences", MetadataSupport.SUPPORTED)
        return MetadataResult(
            "sequences", capability=cap, items=({"sequence_name": "item_seq", "schema_name": "main", "start_value": 1},)
        )

    async def get_views(self, driver: Any, schema: str | None = None) -> MetadataResult:
        _ = driver, schema
        if not self._support_domains:
            return await super().get_views(driver, schema=schema)
        cap = MetadataCapability("views", MetadataSupport.SUPPORTED)
        return MetadataResult(
            "views",
            capability=cap,
            items=(
                {"view_name": "active_items", "schema_name": "main", "view_definition": "SELECT id, name FROM items"},
                {"view_name": "broken_view", "schema_name": "main"},
            ),
        )

    async def get_constraints(self, driver: Any, table: str | None = None, schema: str | None = None) -> MetadataResult:
        _ = driver, schema
        if not self._support_domains:
            return await super().get_constraints(driver, table=table, schema=schema)
        cap = MetadataCapability("constraints", MetadataSupport.SUPPORTED)
        if table is None and self._omit_table_name:
            return MetadataResult(
                "constraints", capability=cap, items=({"constraint_name": "c_noname", "constraint_type": "CHECK"},)
            )
        return MetadataResult("constraints", capability=cap, items=())

    async def get_dependencies(
        self, driver: Any, object_name: str | None = None, schema: str | None = None
    ) -> MetadataResult:
        _ = driver, object_name, schema
        if not self._support_domains:
            return await super().get_dependencies(driver, object_name=object_name, schema=schema)
        cap = MetadataCapability("dependencies", MetadataSupport.SUPPORTED)
        return MetadataResult("dependencies", capability=cap, items=())

    async def get_columns(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[Any]:
        rows = await super().get_columns(driver, table=table, schema=schema)
        if table is None and self._omit_table_name:
            return [{k: v for k, v in row.items() if k != "table_name"} for row in rows]
        return rows

    async def get_indexes(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[Any]:
        rows = await super().get_indexes(driver, table=table, schema=schema)
        if table is None and self._omit_table_name:
            return [{k: v for k, v in row.items() if k != "table_name"} for row in rows]
        return rows

    async def get_foreign_keys(self, driver: Any, table: str | None = None, schema: str | None = None) -> list[Any]:
        rows = await super().get_foreign_keys(driver, table=table, schema=schema)
        if table is None and self._omit_table_name:
            return [{"column_name": "parent_id"} for _ in rows]
        return rows

    async def _get_native_object_ddl(
        self,
        driver: Any,
        object_name: str,
        *,
        schema: str | None,
        object_type: str,
        include_dependencies: bool,
        redact: bool,
    ) -> DDLResult | None:
        _ = driver, schema, include_dependencies, redact
        return self._native_objects.get((object_type, object_name))

    async def _get_native_schema_ddl(
        self, driver: Any, schema: str | None, *, include_dependencies: bool, redact: bool
    ) -> list[DDLResult] | None:
        _ = driver, schema, include_dependencies, redact
        return self._native_schema


async def test_async_pool_connection_context_and_session_factory() -> None:
    """AsyncPoolConnectionContext and AsyncPoolSessionFactory handle provide_pool, create_pool, and tenant leases."""

    class _FakeAsyncPool:
        def __init__(self) -> None:
            self.acquired: list[object] = []
            self.released: list[object] = []

        async def acquire(self) -> object:
            conn = object()
            self.acquired.append(conn)
            return conn

        async def release(self, conn: object) -> None:
            self.released.append(conn)

    pool1 = _FakeAsyncPool()

    class _ConfigWithProvide:
        connection_instance: Any = None

        def _create_tenant_lease(self) -> None:
            return None

        async def provide_pool(self) -> _FakeAsyncPool:
            return pool1

    async with AsyncPoolConnectionContext(_ConfigWithProvide()) as conn:
        assert conn is pool1.acquired[0]
    assert pool1.released == [pool1.acquired[0]]

    pool2 = _FakeAsyncPool()

    class _ConfigWithCreateOnly:
        connection_instance: Any = None

        def _create_tenant_lease(self) -> None:
            return None

        async def create_pool(self) -> _FakeAsyncPool:
            return pool2

    cfg2 = _ConfigWithCreateOnly()
    async with AsyncPoolConnectionContext(cfg2) as conn2:
        assert conn2 is pool2.acquired[0]
        assert cfg2.connection_instance is pool2
    assert pool2.released == [pool2.acquired[0]]

    factory_cfg = _ConfigWithCreateOnly()
    factory = AsyncPoolSessionFactory(factory_cfg)
    fconn = await factory.acquire_connection()
    await factory.release_connection(fconn)
    assert fconn in pool2.released

    factory_provide = AsyncPoolSessionFactory(_ConfigWithProvide())
    fpconn = await factory_provide.acquire_connection()
    await factory_provide.release_connection(fpconn)
    assert fpconn in pool1.released

    lease_events: list[str] = []

    class _AsyncLease:
        async def acquire(self) -> str:
            lease_events.append("acquire")
            return "async-leased-conn"

        async def release(self, *args: Any, **kwargs: Any) -> None:
            _ = args, kwargs
            lease_events.append("release")

    class _LeasedAsyncConfig:
        connection_instance: Any = None

        def _create_tenant_lease(self) -> _AsyncLease:
            return _AsyncLease()

    async with AsyncPoolConnectionContext(_LeasedAsyncConfig()) as leased:
        assert leased == "async-leased-conn"
    leased_factory = AsyncPoolSessionFactory(_LeasedAsyncConfig())
    assert await leased_factory.acquire_connection() == "async-leased-conn"
    await leased_factory.release_connection("async-leased-conn")
    assert lease_events == ["acquire", "release", "acquire", "release"]


async def test_async_driver_select_fetch_window_arrow_stack_and_transactions(tmp_path: Path) -> None:
    """AsyncDriverAdapterBase executes select/fetch variants, window totals, dialect conversion, and transactions."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_behavior.db")})
    try:
        async with config.provide_session() as driver:
            await driver.execute_script("CREATE TABLE items (id INTEGER PRIMARY KEY, name TEXT, score INTEGER);")
            await driver.execute_many(
                SQL("INSERT INTO items (id, name, score) VALUES (?, ?, ?)"), [(1, "a", 10), (2, "b", 20)]
            )
            insert_builder = (
                sql
                .insert("items")
                .columns("id", "name", "score")
                .values(exp.Placeholder(), exp.Placeholder(), exp.Placeholder())
            )
            await driver.execute_many(insert_builder, [(3, "c", 30), (4, "d", 40)])
            await driver.commit()

            rows_win, total_win = await driver.select_with_total(
                "SELECT id, name FROM items ORDER BY id LIMIT 2", count_with_window=True
            )
            assert total_win == 4
            assert [r["id"] for r in rows_win] == [1, 2]

            typed_win, total_typed = await driver.select_with_total(
                "SELECT id, name FROM items ORDER BY id LIMIT 2", schema_type=_AsyncItemRow, count_with_window=True
            )
            assert total_typed == 4
            assert typed_win == [_AsyncItemRow(1, "a"), _AsyncItemRow(2, "b")]

            with pytest.raises(NotFoundError):
                await driver.select_one(SQL("SELECT id, name FROM items WHERE id = 999"))
            with pytest.raises((ValueError, MultipleResultsFoundError)):
                await driver.select_one(SQL("SELECT id, name FROM items"))
            with pytest.raises(NotFoundError):
                await driver.fetch_one(SQL("SELECT id, name FROM items WHERE id = 999"))
            with pytest.raises(NotFoundError):
                await driver.select_value(SQL("SELECT id FROM items WHERE id = 999"))
            with pytest.raises(NotFoundError):
                await driver.fetch_value(SQL("SELECT id FROM items WHERE id = 999"))

            assert await driver.select_value(SQL("SELECT '42'"), value_type=int) == 42
            assert await driver.fetch_value(SQL("SELECT '43'"), value_type=int) == 43
            assert await driver.select_value_or_none(SQL("SELECT NULL"), value_type=int) is None
            assert await driver.fetch_value_or_none(SQL("SELECT NULL"), value_type=int) is None
            assert await driver.fetch_value_or_none(SQL("SELECT '44'"), value_type=int) == 44

            converted = driver.convert_to_dialect("SELECT id FROM items", to_dialect="postgres")
            assert "SELECT" in converted

            with pytest.raises(ImproperConfigurationError, match="native Arrow"):
                await driver.select_to_arrow("SELECT id FROM items", native_only=True)

            assert AsyncDriverAdapterBase.dispatch_select_stream(driver, SQL("SELECT 1"), 10) is None

            with pytest.raises(TypeError, match="StatementStack"):
                await driver.execute_stack(cast("Any", []))

            bad_many_op = type(
                "Op",
                (),
                {
                    "method": "execute_many",
                    "statement": "INSERT INTO items VALUES (1, 'x', 1)",
                    "arguments": (),
                    "keyword_arguments": {},
                },
            )()
            bad_many_stack = StatementStack((cast("Any", bad_many_op),))
            with pytest.raises(Exception, match="parameter sets"):
                await driver.execute_stack(bad_many_stack)

            bad_method_op = type(
                "Op", (), {"method": "bogus_op", "statement": "SELECT 1", "arguments": (), "keyword_arguments": {}}
            )()
            bad_method_stack = StatementStack((cast("Any", bad_method_op),))
            with pytest.raises(Exception, match="Unsupported stack operation"):
                await driver.execute_stack(bad_method_stack)

            async with driver.transaction():
                await driver.execute("INSERT INTO items (id, name, score) VALUES (5, 'e', 50)")
                with pytest.raises(RuntimeError):
                    async with driver.transaction():
                        await driver.execute("INSERT INTO items (id, name, score) VALUES (6, 'f', 60)")
                        msg = "rollback async savepoint"
                        raise RuntimeError(msg)
            assert await driver.select_value("SELECT COUNT(*) FROM items") == 5

            class _NoSavepointAsyncDriver(AiosqliteDriver):
                async def create_savepoint(self, name: str) -> None:
                    _ = name
                    raise NotImplementedError

                def _connection_in_transaction(self) -> bool:
                    raise NotImplementedError

            no_sp_driver = _NoSavepointAsyncDriver(
                connection=driver.connection,
                statement_config=driver.statement_config,
                driver_features=driver.driver_features,
            )
            async with no_sp_driver.transaction():
                with pytest.raises(ImproperConfigurationError, match="savepoints"):
                    async with no_sp_driver.transaction():
                        pass

            class _ClosedAsyncStream:
                def __init__(self, fail: bool) -> None:
                    self.fail = fail
                    self.closed = False

                async def _aclose_for_session_exit(self, *, error: bool = False) -> None:
                    _ = error
                    self.closed = True
                    if self.fail:
                        msg = "async stream exit error"
                        raise RuntimeError(msg)

            s1 = _ClosedAsyncStream(fail=True)
            s2 = _ClosedAsyncStream(fail=False)
            driver._open_streams = [cast("Any", s1), cast("Any", s2)]
            with pytest.raises(RuntimeError, match="async stream exit error"):
                await driver._close_open_streams(error=True)
            assert s1.closed and s2.closed

            assert AsyncDriverAdapterBase._raw_row_to_dict((1,), [], "tuple") == {}
            assert AsyncDriverAdapterBase._raw_row_to_dict((1, 2, 3), ["a", "b", "c"], "tuple") == {
                "a": 1,
                "b": 2,
                "c": 3,
            }
            assert AsyncDriverAdapterBase._raw_row_to_dict((1, 2, 3, 4), ["a", "b", "c", "d"], "tuple") == {
                "a": 1,
                "b": 2,
                "c": 3,
                "d": 4,
            }
            assert AsyncDriverAdapterBase._raw_row_to_dict((1, 2, 3, 4, 5), ["a", "b", "c", "d", "e"], "tuple") == {
                "a": 1,
                "b": 2,
                "c": 3,
                "d": 4,
                "e": 5,
            }
            assert AsyncDriverAdapterBase._raw_row_to_dict(
                (1, 2, 3, 4, 5, 6), ["a", "b", "c", "d", "e", "f"], "tuple"
            ) == {"a": 1, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6}
            assert AsyncDriverAdapterBase._raw_row_to_dict([("k", 9)], ["k"], cast("Any", "mapping")) == {"k": 9}
            assert AsyncDriverAdapterBase._extract_raw_rows([(1, 2, 3)], ["a", "b", "c"], "tuple") == [
                {"a": 1, "b": 2, "c": 3}
            ]
            assert AsyncDriverAdapterBase._extract_raw_rows([(1, 2, 3, 4)], ["a", "b", "c", "d"], "tuple") == [
                {"a": 1, "b": 2, "c": 3, "d": 4}
            ]
            assert AsyncDriverAdapterBase._extract_raw_rows([(1, 2, 3, 4, 5)], ["a", "b", "c", "d", "e"], "tuple") == [
                {"a": 1, "b": 2, "c": 3, "d": 4, "e": 5}
            ]
            assert AsyncDriverAdapterBase._extract_raw_rows(
                [(1, 2, 3, 4, 5, 6)], ["a", "b", "c", "d", "e", "f"], "tuple"
            ) == [{"a": 1, "b": 2, "c": 3, "d": 4, "e": 5, "f": 6}]
            assert AsyncDriverAdapterBase._extract_raw_rows([(1,)], [], "tuple") == []
            assert AsyncDriverAdapterBase._extract_raw_rows([[("k", 1)]], ["k"], cast("Any", "mapping")) == [{"k": 1}]
            assert driver._hydrate_raw_rows([{"id": 1, "name": "a"}], ["id", "name"], "dict", _AsyncItemRow) == [
                _AsyncItemRow(1, "a")
            ]
            assert driver._hydrate_raw_one(
                [{"id": 1, "name": "a"}], ["id", "name"], "dict", _AsyncItemRow
            ) == _AsyncItemRow(1, "a")
            assert driver._hydrate_raw_one_or_none(
                [{"id": 1, "name": "a"}], ["id", "name"], "dict", _AsyncItemRow
            ) == _AsyncItemRow(1, "a")
            assert driver._hydrate_raw_one_or_none([], [], "tuple", _AsyncItemRow) is None
            with pytest.raises(NotFoundError):
                driver._hydrate_raw_one([], [], "tuple", _AsyncItemRow)
            with pytest.raises((ValueError, MultipleResultsFoundError)):
                driver._hydrate_raw_one([(1, "a"), (2, "b")], ["id", "name"], "tuple", _AsyncItemRow)
            with pytest.raises(MultipleResultsFoundError):
                driver._hydrate_raw_one_or_none([(1, "a"), (2, "b")], ["id", "name"], "tuple", _AsyncItemRow)
    finally:
        await config.close_pool()


async def test_async_driver_fetch_override_delegation_and_storage_bridge(tmp_path: Path) -> None:
    """Overridden async select* methods receive delegated fetch* calls, and storage helpers round-trip Parquet."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_storage.db")})
    try:
        async with config.provide_session() as base_driver:
            await base_driver.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, name TEXT)")
            await base_driver.execute("INSERT INTO t (id, name) VALUES (1, 'one')")
            await base_driver.commit()

            class _DelegatedAsyncDriver(AiosqliteDriver):
                def __init__(self, wrapped: AiosqliteDriver) -> None:
                    super().__init__(
                        connection=wrapped.connection,
                        statement_config=wrapped.statement_config,
                        driver_features=wrapped.driver_features,
                    )
                    self.calls: list[str] = []

                async def select(self, statement: Any, /, *params: Any, **kwargs: Any) -> Any:
                    self.calls.append("select")
                    return await super().select(statement, *params, **kwargs)

                async def select_one(self, statement: Any, /, *params: Any, **kwargs: Any) -> Any:
                    self.calls.append("select_one")
                    return await super().select_one(statement, *params, **kwargs)

                async def select_one_or_none(self, statement: Any, /, *params: Any, **kwargs: Any) -> Any:
                    self.calls.append("select_one_or_none")
                    return await super().select_one_or_none(statement, *params, **kwargs)

                async def select_value(self, statement: Any, /, *params: Any, **kwargs: Any) -> Any:
                    self.calls.append("select_value")
                    return await super().select_value(statement, *params, **kwargs)

                async def select_value_or_none(self, statement: Any, /, *params: Any, **kwargs: Any) -> Any:
                    self.calls.append("select_value_or_none")
                    return await super().select_value_or_none(statement, *params, **kwargs)

            delegated = _DelegatedAsyncDriver(base_driver)
            assert await delegated.fetch("SELECT id, name FROM t") == [{"id": 1, "name": "one"}]
            assert await delegated.fetch_one("SELECT id, name FROM t WHERE id = 1") == {"id": 1, "name": "one"}
            assert await delegated.fetch_one_or_none("SELECT id, name FROM t WHERE id = 99") is None
            assert await delegated.fetch_value("SELECT id FROM t WHERE id = 1") == 1
            assert await delegated.fetch_value_or_none("SELECT id FROM t WHERE id = 99") is None
            assert delegated.calls == [
                "select",
                "select_one",
                "select_one_or_none",
                "select_value",
                "select_value_or_none",
            ]

            with pytest.raises(StorageCapabilityError):
                await AsyncDriverAdapterBase.load_from_arrow(base_driver, "t", [])

            class _NoStorageAsyncDriver(AiosqliteDriver):
                load_from_arrow = cast("Any", AsyncDriverAdapterBase.load_from_arrow)

                def storage_capabilities(self) -> dict[str, Any]:
                    return {"arrow_export_enabled": False}

            no_storage = _NoStorageAsyncDriver(
                connection=base_driver.connection,
                statement_config=base_driver.statement_config,
                driver_features=base_driver.driver_features,
            )
            with pytest.raises(StorageCapabilityError):
                await no_storage.select_to_storage("SELECT 1", tmp_path / "x.parquet")
            with pytest.raises(StorageCapabilityError):
                await no_storage.load_from_storage("t", tmp_path / "x.parquet", file_format="parquet")

            if PYARROW_INSTALLED:
                parquet_file = tmp_path / "async_exported.parquet"
                arrow_res = await base_driver._select_for_storage("SELECT id, name FROM t")
                telemetry = await base_driver._write_storage_result(arrow_res, parquet_file, format_hint="parquet")
                assert telemetry["rows_processed"] == 1
                loaded_table, read_telemetry = await base_driver._read_storage_arrow(
                    parquet_file, file_format="parquet"
                )
                assert loaded_table.num_rows == 1
                assert read_telemetry["rows_processed"] == 1

                explicit_res = await base_driver._select_for_storage("SELECT id, name FROM t", return_format="table")
                assert explicit_res.data.num_rows == 1

                with pytest.raises(Exception):
                    await base_driver._read_storage_arrow(tmp_path / "missing.parquet", file_format="parquet")

                await base_driver.load_from_records("t", [{"id": 2, "name": "two"}])
                assert await base_driver.select_value("SELECT COUNT(*) FROM t") == 2
                await base_driver.load_from_records("t", [{"id": 2, "name": "two-updated"}], conflict_keys=["id"])
                assert await base_driver.select_value("SELECT name FROM t WHERE id = 2") == "two-updated"
    finally:
        await config.close_pool()


async def test_async_data_dictionary_base_ddl_synthesis_native_replacement_and_profiling(tmp_path: Path) -> None:
    """AsyncDataDictionaryBase supports default metadata stubs, DDL synthesis, native fallback, and profiling."""
    config = AiosqliteConfig(connection_config={"database": str(tmp_path / "async_dd.db")})
    try:
        async with config.provide_session() as driver:
            await driver.execute_script(
                """
                CREATE TABLE parents (id INTEGER PRIMARY KEY, label TEXT NOT NULL);
                CREATE TABLE items (
                    id INTEGER PRIMARY KEY,
                    parent_id INTEGER REFERENCES parents(id),
                    name TEXT NOT NULL
                );
                CREATE INDEX idx_items_name ON items(name);
                INSERT INTO parents (id, label) VALUES (1, 'root');
                INSERT INTO items (id, parent_id, name) VALUES (1, 1, 'alpha'), (2, 1, 'beta');
                """
            )

            plain = _PlainAsyncDataDictionary()
            assert (await plain.get_metadata_capabilities(driver)).dialect == "sqlite"
            assert (await plain.get_metadata_capabilities(driver, domains=["tables"])).dialect == "sqlite"
            assert await plain.get_system_metadata_capabilities(driver)
            assert await plain.get_system_metadata_capabilities(driver, domains=["locks"])
            assert (await plain.get_schemas(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_objects(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_table_details(driver, "items")).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_constraints(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_views(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_routines(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_privileges(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_dependencies(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_sequences(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_types(driver)).capability.support == MetadataSupport.UNSUPPORTED
            assert (await plain.get_system_metadata(driver, "locks")).capability.support == MetadataSupport.GATED

            synth_obj = await plain.get_ddl(driver, "items", prefer_native=False)
            assert synth_obj.status == MetadataSupport.SUPPORTED
            assert synth_obj.ddl is not None
            assert "CREATE TABLE" in synth_obj.ddl

            transpiled_obj = await plain.get_object_ddl(driver, "items", target_dialect="postgres")
            assert transpiled_obj.status == MetadataSupport.SUPPORTED

            missing_tbl = await plain.get_object_ddl(driver, "no_such_table", prefer_native=False)
            assert missing_tbl.status == MetadataSupport.UNSUPPORTED

            unsupported_view = await plain.get_object_ddl(driver, "active_items", object_type="view")
            assert unsupported_view.status == MetadataSupport.UNSUPPORTED

            schema_unsup = await plain.get_schema_ddl(driver, prefer_native=False)
            assert schema_unsup.warnings

            schema_drop = await plain.get_schema_ddl(
                driver, direction="drop", prefer_native=False, exclude_tables=["parents"]
            )
            assert any(
                isinstance(item, DDLResult) and item.ddl is not None and "DROP TABLE" in item.ddl
                for item in schema_drop.items
            )

            profiles = await plain.get_table_profile(driver, "items")
            assert len(profiles) == 3
            assert await plain.get_table_profile(driver, "missing_table") == []
            inferred = await plain.infer_table_ddl_from_data(driver, "items", target_table="items_copy")
            assert inferred.status == MetadataSupport.SUPPORTED
            assert (
                await plain.infer_table_ddl_from_data(driver, "missing_table")
            ).status == MetadataSupport.UNSUPPORTED

            native_seq = DDLResult(
                ObjectIdentity("item_seq", "sequence", schema="main", dialect="sqlite"),
                MetadataSupport.SUPPORTED,
                ddl="CREATE SEQUENCE item_seq START 1;",
            )
            native_parent = DDLResult(
                ObjectIdentity("parents", "table", schema="main", dialect="sqlite"),
                MetadataSupport.SUPPORTED,
                ddl="CREATE TABLE parents (id INTEGER PRIMARY KEY, label TEXT NOT NULL);",
            )
            unfaithful_items = DDLResult.unsupported(
                ObjectIdentity("items", "table", schema="main", dialect="sqlite"),
                warnings=("native table DDL incomplete",),
            )
            unfaithful_view = DDLResult.unsupported(
                ObjectIdentity("v1", "view", schema="main", dialect="sqlite"), warnings=("native view unavailable",)
            )

            rich = _RichAsyncDataDictionary(
                native_objects={
                    ("sequence", "item_seq"): native_seq,
                    ("table", "parents"): native_parent,
                    ("table", "items"): unfaithful_items,
                    ("view", "v1"): unfaithful_view,
                }
            )
            assert (await rich.get_object_ddl(driver, "parents")).ddl == native_parent.ddl
            fallback_tbl = await rich.get_object_ddl(driver, "items")
            assert fallback_tbl.status == MetadataSupport.SUPPORTED
            assert "native table DDL incomplete" in fallback_tbl.warnings
            assert await rich.get_object_ddl(driver, "v1", object_type="view") is unfaithful_view

            rich_schema = await rich.get_schema_ddl(driver, prefer_native=True)
            assert rich_schema.items
            assert any("Omitted a view" in w for w in rich_schema.warnings)

            per_table_fallback = _RichAsyncDataDictionary(omit_table_name_in_schema_queries=True)
            fallback_schema = await per_table_fallback.get_schema_ddl(driver, prefer_native=False)
            assert any(isinstance(item, DDLResult) and item.identity.name == "items" for item in fallback_schema.items)

            native_schema_dd = _RichAsyncDataDictionary(native_schema=[native_parent, unfaithful_items])
            replaced = await native_schema_dd.get_schema_ddl(driver, prefer_native=True)
            assert all(
                isinstance(item, DDLResult) and item.status == MetadataSupport.SUPPORTED for item in replaced.items
            )

            native_drop = await native_schema_dd.get_schema_ddl(driver, direction="drop", prefer_native=True)
            assert native_drop.items
    finally:
        await config.close_pool()


async def test_is_in_transaction_async_skips_sync_probe_when_async_overridden() -> None:
    """AsyncDriverAdapterBase._is_in_transaction_async skips _connection_in_transaction when async probe is overridden."""
    from sqlspec.core import StatementConfig
    from sqlspec.driver._async import AsyncDriverAdapterBase

    class _OverriddenProbeDriver(AsyncDriverAdapterBase):
        dialect = "sqlite"
        statement_config = StatementConfig()

        def __init__(self) -> None:
            super().__init__(connection=object(), statement_config=StatementConfig())

        @property
        def data_dictionary(self) -> Any:
            return None

        def _connection_in_transaction(self) -> bool:
            raise AssertionError("sync probe must not be called when async probe is overridden")

        async def _connection_in_transaction_async(self) -> bool:
            return False

        async def begin(self) -> None:
            pass

        async def commit(self) -> None:
            pass

        async def rollback(self) -> None:
            pass

        async def dispatch_execute(self, cursor: Any, statement: Any) -> Any:
            _ = cursor, statement
            return None

        async def dispatch_execute_many(self, cursor: Any, statement: Any) -> Any:
            _ = cursor, statement
            return None

        async def dispatch_execute_script(self, cursor: Any, statement: Any) -> Any:
            _ = cursor, statement
            return None

        def with_cursor(self, connection: Any) -> Any:
            return connection

        def handle_database_exceptions(self) -> Any:
            return None

    driver = _OverriddenProbeDriver()
    assert await driver._is_in_transaction_async() is False
