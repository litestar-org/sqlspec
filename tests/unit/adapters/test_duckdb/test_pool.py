"""Unit tests for DuckDB connection pool helpers."""

import asyncio
import logging
import threading
from pathlib import Path
from typing import Any
from uuid import uuid4

import duckdb
import pytest

from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.duckdb.pool import (
    DuckDBConnectionPool,
    _format_secret_literal,
    _secret_sql,
    _validate_sql_identifier,
)
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, OperationalError

pytest.importorskip("duckdb", reason="DuckDB adapter requires duckdb package")


def test_pool_propagates_commit_conflicts_and_releases_connection(tmp_path: Path) -> None:
    database = str(tmp_path / "commit-conflict.duckdb")
    pool = DuckDBConnectionPool(connection_config={"database": database})
    other = duckdb.connect(database)
    other.execute("CREATE TABLE items (id INTEGER PRIMARY KEY)")
    try:
        with pytest.raises(duckdb.TransactionException, match="PRIMARY KEY"):
            with pool.get_connection() as connection:
                connection.execute("BEGIN")
                connection.execute("INSERT INTO items VALUES (1)")
                other.execute("INSERT INTO items VALUES (1)")
                connection.commit()
        assert pool.size() == 0
        assert other.execute("SELECT id FROM items").fetchall() == [(1,)]
    finally:
        pool.close()
        other.close()


class _FakeDuckDBConnection:
    def __init__(self, verification_row: tuple[Any, ...] | None = None) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.installed_extensions: list[tuple[str, dict[str, Any]]] = []
        self.loaded_extensions: list[str] = []
        self.verification_row = verification_row

    def install_extension(self, extension: str, **kwargs: Any) -> None:
        self.installed_extensions.append((extension, kwargs))

    def load_extension(self, extension: str) -> None:
        self.loaded_extensions.append(extension)

    def execute(self, sql: str, parameters: Any = None) -> "_FakeDuckDBConnection":
        self.executed.append((sql, parameters))
        return self

    def fetchone(self) -> tuple[Any, ...] | None:
        return self.verification_row

    def list_filesystems(self) -> list[str]:
        return []


@pytest.mark.parametrize("identifier", ["my_openai_secret", "openai", "S3", "s3", "r2", "secret_1"])
def test_validate_sql_identifier_accepts_safe_identifiers(identifier: str) -> None:
    _validate_sql_identifier(identifier, "secret_name")


@pytest.mark.parametrize("identifier", ["evil; DROP TABLE secrets--", "bad name", "S3); DROP TABLE--", "1bad", ""])
def test_validate_sql_identifier_rejects_unsafe_identifiers(identifier: str) -> None:
    with pytest.raises(ValueError, match="secret_name"):
        _validate_sql_identifier(identifier, "secret_name")


@pytest.mark.parametrize(
    ("persistent", "replace", "prefix"),
    [
        (False, False, "CREATE SECRET IF NOT EXISTS s1 ("),
        (True, False, "CREATE PERSISTENT SECRET IF NOT EXISTS s1 ("),
        (False, True, "CREATE OR REPLACE SECRET s1 ("),
        (True, True, "CREATE OR REPLACE PERSISTENT SECRET s1 ("),
    ],
)
def test_secret_sql_statement_prefix(persistent: bool, replace: bool, prefix: str) -> None:
    secret = {
        "name": "s1",
        "secret_type": "gcs",
        "value": {"key_id": "k"},
        "persistent": persistent,
        "replace": replace,
    }

    assert _secret_sql(secret, "s1", "gcs").startswith(prefix)


def test_create_connection_raises_for_malicious_secret_name() -> None:
    pool = DuckDBConnectionPool(
        connection_config={"database": ":memory:"},
        secrets=[
            {
                "name": "evil; DROP TABLE secrets--",
                "secret_type": "s3",
                "required": True,
                "value": {"key_id": "abc", "secret": "xyz"},
            }
        ],
    )
    with pytest.raises(ValueError, match="secret_name"):
        pool._create_connection()


def test_create_connection_raises_for_malicious_secret_type() -> None:
    pool = DuckDBConnectionPool(
        connection_config={"database": ":memory:"},
        secrets=[
            {
                "name": "safe_secret",
                "secret_type": "S3); DROP TABLE secrets--",
                "required": True,
                "value": {"key_id": "abc", "secret": "xyz"},
            }
        ],
    )
    with pytest.raises(ValueError, match="secret_type"):
        pool._create_connection()


def test_create_connection_passes_nested_config_without_rewrapping(monkeypatch: pytest.MonkeyPatch) -> None:
    captured_connect_kwargs: dict[str, Any] = {}
    connection = _FakeDuckDBConnection()

    def fake_connect(**kwargs: Any) -> _FakeDuckDBConnection:
        captured_connect_kwargs.update(kwargs)
        return connection

    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", fake_connect)
    pool = DuckDBConnectionPool({
        "database": ":memory:",
        "read_only": False,
        "config": {"threads": 1, "parquet_metadata_cache": True, "progress_bar_time": 250},
    })

    pool._create_connection()

    assert captured_connect_kwargs == {
        "database": ":memory:",
        "read_only": False,
        "config": {"threads": 1, "parquet_metadata_cache": True},
    }
    assert ("SET progress_bar_time = 250", None) in connection.executed


def test_create_connection_passes_repository_url_to_extension_install(monkeypatch: pytest.MonkeyPatch) -> None:
    connection = _FakeDuckDBConnection()

    def fake_connect(**_: Any) -> _FakeDuckDBConnection:
        return connection

    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", fake_connect)
    pool = DuckDBConnectionPool(
        {"database": ":memory:"},
        extensions=[
            {"name": "spatial", "force_install": True, "repository_url": "https://extensions.example.test/duckdb"}
        ],
    )

    pool._create_connection()

    assert connection.installed_extensions == [
        ("spatial", {"force_install": True, "repository_url": "https://extensions.example.test/duckdb"})
    ]
    assert connection.loaded_extensions == ["spatial"]


def test_create_connection_name_only_extension_is_load_only(monkeypatch: pytest.MonkeyPatch) -> None:
    class FailingInstallConnection(_FakeDuckDBConnection):
        def install_extension(self, extension: str, **kwargs: Any) -> None:
            msg = "install must not be called for a name-only extension"
            raise RuntimeError(msg)

    connection = FailingInstallConnection()
    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", lambda **_: connection)
    pool = DuckDBConnectionPool({"database": ":memory:"}, extensions=[{"name": "missing_extension"}])

    pool._create_connection()

    assert connection.loaded_extensions == ["missing_extension"]


def test_create_connection_creates_persistent_scoped_secret(tmp_path) -> None:
    secret_name = f"http_secret_{uuid4().hex}"
    pool = DuckDBConnectionPool(
        {"database": ":memory:", "secret_directory": str(tmp_path)},
        secrets=[
            {
                "name": secret_name,
                "secret_type": "http",
                "provider": "config",
                "persistent": True,
                "scope": "https://sqlspec-test-bucket/",
                "value": {"bearer_token": "abc"},
            }
        ],
    )

    connection = pool._create_connection()
    try:
        row = connection.execute(
            "SELECT name, type, scope, persistent FROM duckdb_secrets() WHERE name = ?", (secret_name,)
        ).fetchone()
    finally:
        connection.close()

    assert row == (secret_name, "http", ["https://sqlspec-test-bucket/"], True)


def test_create_connection_raises_when_secret_verification_fails(monkeypatch: pytest.MonkeyPatch) -> None:
    def fake_connect(**_: Any) -> _FakeDuckDBConnection:
        return _FakeDuckDBConnection(verification_row=None)

    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", fake_connect)
    pool = DuckDBConnectionPool(
        {"database": ":memory:"},
        secrets=[
            {
                "name": "missing_secret",
                "secret_type": "s3",
                "required": True,
                "value": {"key_id": "abc", "secret": "xyz"},
            }
        ],
    )

    with pytest.raises(RuntimeError, match="DuckDB secret 'missing_secret' was not visible"):
        pool._create_connection()


S3_SECRET_STRING = "name=reports;type=s3;provider=config;serializable=true;scope=s3://;key_id=abc;secret=redacted"


class _SecretCatalogConnection(_FakeDuckDBConnection):
    def __init__(self, verification_row: "tuple[Any, ...]", secret_types_available: bool = True) -> None:
        super().__init__(verification_row=verification_row)
        self.secret_types_available = secret_types_available

    def execute(self, sql: str, parameters: Any = None) -> "_SecretCatalogConnection":
        if "duckdb_secret_types" in sql and not self.secret_types_available:
            msg = "Catalog Error: Table Function with name duckdb_secret_types does not exist!"
            raise duckdb.CatalogException(msg)
        self.executed.append((sql, parameters))
        return self

    def fetchone(self) -> "tuple[Any, ...] | None":
        if "duckdb_secret_types" in self.executed[-1][0]:
            return ("config",)
        return self.verification_row


def _existing_row(
    secret_type: str = "s3", provider: str = "config", secret_string: str = S3_SECRET_STRING
) -> "tuple[Any, ...]":
    return (secret_type, provider, ["s3://"], secret_string)


def _pool_with_fake_secret_row(
    monkeypatch: pytest.MonkeyPatch,
    verification_row: "tuple[Any, ...]",
    required: bool,
    declaration: "dict[str, Any] | None" = None,
    secret_types_available: bool = True,
) -> DuckDBConnectionPool:
    monkeypatch.setattr(
        "sqlspec.adapters.duckdb.pool.duckdb.connect",
        lambda **_: _SecretCatalogConnection(verification_row, secret_types_available),
    )
    secret: dict[str, Any] = {"name": "reports", "secret_type": "s3", "required": required, "value": {"key_id": "abc"}}
    secret.update(declaration or {})
    return DuckDBConnectionPool({"database": ":memory:"}, secrets=[secret])


def _recorded_names(pool: DuckDBConnectionPool) -> "list[str]":
    connection = pool._create_connection()
    pool._thread_local.connection = connection
    return [secret["name"] for secret in pool._storage_settings(connection)["_duckdb_storage_secrets"]]


def test_secret_with_different_existing_type_raises_when_required(monkeypatch: pytest.MonkeyPatch) -> None:
    pool = _pool_with_fake_secret_row(monkeypatch, _existing_row(secret_type="http"), required=True)

    with pytest.raises(RuntimeError, match=r"'reports' exists as a temporary secret of type 'http'.*type 's3'"):
        pool._create_connection()


def test_secret_with_different_existing_type_is_skipped_when_optional(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pool = _pool_with_fake_secret_row(monkeypatch, _existing_row(secret_type="http"), required=False)

    with caplog.at_level(logging.WARNING):
        names = _recorded_names(pool)

    assert names == []
    assert any("'reports' exists as a temporary secret of type 'http'" in record.message for record in caplog.records)


@pytest.mark.parametrize(
    ("row", "declaration", "differing"),
    [
        (_existing_row(provider="credential_chain"), {}, "provider"),
        (_existing_row(), {"provider": "credential_chain"}, "provider"),
        (_existing_row(secret_string=S3_SECRET_STRING.replace("key_id=abc", "key_id=other")), {}, "key_id"),
        (_existing_row(), {"value": {"key_id": "abc", "endpoint": "minio:9000"}}, "endpoint"),
        (_existing_row(), {"value": {"key_id": "other", "endpoint": "minio:9000"}}, "key_id, endpoint"),
        (_existing_row(), {"scope": "s3://reports/"}, "scope"),
    ],
    ids=[
        "provider_differs",
        "provider_declared",
        "key_id_differs",
        "endpoint_missing",
        "two_settings",
        "scope_missing",
    ],
)
def test_secret_with_differing_visible_settings_raises_when_required(
    monkeypatch: pytest.MonkeyPatch, row: "tuple[Any, ...]", declaration: "dict[str, Any]", differing: str
) -> None:
    pool = _pool_with_fake_secret_row(monkeypatch, row, required=True, declaration=declaration)

    with pytest.raises(
        RuntimeError,
        match=rf"'reports' exists as a temporary secret whose settings differ from the declaration: {differing}; "
        r"set replace=True",
    ):
        pool._create_connection()


def test_secret_with_differing_visible_settings_is_skipped_when_optional(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    row = _existing_row(secret_string=S3_SECRET_STRING.replace("key_id=abc", "key_id=other"))
    pool = _pool_with_fake_secret_row(monkeypatch, row, required=False)

    with caplog.at_level(logging.WARNING):
        names = _recorded_names(pool)

    assert names == []
    assert any("settings differ from the declaration: key_id" in record.message for record in caplog.records)
    assert not any("abc" in record.message or "other" in record.message for record in caplog.records)


def test_secret_with_matching_existing_settings_is_reused_and_recorded(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    pool = _pool_with_fake_secret_row(
        monkeypatch, _existing_row(), required=True, declaration={"value": {"key_id": "abc", "secret": "xyz"}}
    )

    with caplog.at_level(logging.DEBUG, logger="sqlspec.pool"):
        names = _recorded_names(pool)

    assert names == ["reports"]
    assert any(
        record.levelno == logging.DEBUG and "'reports' already exists" in record.message for record in caplog.records
    )


@pytest.mark.parametrize(
    ("stored", "declared"),
    [
        ("false", False),
        ("false", 0),
        ("true", 1),
        ("true", 2),
        ("false", "no"),
        ("false", "N"),
        ("true", "yes"),
        ("true", "T"),
        ("false", "0"),
        ("true", "true"),
    ],
)
def test_secret_use_ssl_declarations_match_duckdb_boolean_rendering(
    monkeypatch: pytest.MonkeyPatch, stored: str, declared: Any
) -> None:
    row = _existing_row(secret_string=f"{S3_SECRET_STRING};use_ssl={stored}")
    pool = _pool_with_fake_secret_row(
        monkeypatch, row, required=True, declaration={"value": {"key_id": "abc", "use_ssl": declared}}
    )

    assert _recorded_names(pool) == ["reports"]


def test_secret_use_ssl_declaration_that_differs_is_reported(monkeypatch: pytest.MonkeyPatch) -> None:
    row = _existing_row(secret_string=f"{S3_SECRET_STRING};use_ssl=true")
    pool = _pool_with_fake_secret_row(
        monkeypatch, row, required=True, declaration={"value": {"key_id": "abc", "use_ssl": "no"}}
    )

    with pytest.raises(RuntimeError, match="differ from the declaration: use_ssl"):
        pool._create_connection()


def test_secret_provider_default_is_skipped_when_secret_types_are_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    pool = _pool_with_fake_secret_row(
        monkeypatch, _existing_row(provider="credential_chain"), required=True, secret_types_available=False
    )

    assert _recorded_names(pool) == ["reports"]


class _FailingSecretConnection(_FakeDuckDBConnection):
    def execute(self, sql: str, parameters: Any = None) -> "_FailingSecretConnection":
        if sql.startswith("CREATE"):
            msg = "secret creation failed"
            raise RuntimeError(msg)
        return self


def test_secret_creation_failure_is_best_effort_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", lambda **_: _FailingSecretConnection())
    pool = DuckDBConnectionPool(
        {"database": ":memory:"},
        secrets=[{"name": "s3_secret", "secret_type": "s3", "value": {"key_id": "abc", "secret": "xyz"}}],
    )

    pool._create_connection()


def test_secret_creation_failure_raises_when_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", lambda **_: _FailingSecretConnection())
    pool = DuckDBConnectionPool(
        {"database": ":memory:"},
        secrets=[
            {"name": "s3_secret", "secret_type": "s3", "required": True, "value": {"key_id": "abc", "secret": "xyz"}}
        ],
    )

    with pytest.raises(RuntimeError, match="secret creation failed"):
        pool._create_connection()


pytest.importorskip("duckdb", reason="DuckDB adapter requires duckdb package")


def test_pool_memory_leak_pool_creates_connection_after_attribute_removal() -> None:
    pool = DuckDBConnectionPool({"database": ":memory:"})
    try:
        conn = pool.acquire()
        row = conn.execute("SELECT 42").fetchone()
    finally:
        pool.close()
    assert row == (42,)


def test_storage_settings_are_published_when_a_connection_hook_is_configured(tmp_path: Path) -> None:
    """A connection hook must not suppress the storage state native pushdown depends on."""
    seen: list[object] = []
    pool = DuckDBConnectionPool(
        connection_config={"database": str(tmp_path / "hooked.duckdb")}, on_connection_create=seen.append
    )
    try:
        connection = pool.acquire()

        settings = pool._storage_settings(connection)  # pyright: ignore[reportPrivateUsage]

        assert seen == [connection]
        assert settings["_duckdb_storage_extensions"] == frozenset()
        assert settings["_duckdb_storage_secrets"] == ()
        assert "_duckdb_storage_protocols" in settings
    finally:
        pool.close()


def test_storage_extensions_survive_a_connection_hook(tmp_path: Path) -> None:
    """Loaded extensions must still be published when a hook is present."""
    hooked = DuckDBConnectionPool(
        connection_config={"database": str(tmp_path / "with_hook.duckdb")},
        extensions=[{"name": "json"}],
        on_connection_create=lambda _connection: None,
    )
    plain = DuckDBConnectionPool(
        connection_config={"database": str(tmp_path / "no_hook.duckdb")}, extensions=[{"name": "json"}]
    )
    try:
        hooked_settings = hooked._storage_settings(hooked.acquire())  # pyright: ignore[reportPrivateUsage]
        plain_settings = plain._storage_settings(plain.acquire())  # pyright: ignore[reportPrivateUsage]

        assert hooked_settings["_duckdb_storage_extensions"] == plain_settings["_duckdb_storage_extensions"]
    finally:
        hooked.close()
        plain.close()


def test_close_closes_connections_opened_on_other_threads(tmp_path: Path) -> None:
    """Connections opened by worker threads must not survive pool shutdown."""
    pool = DuckDBConnectionPool(connection_config={"database": str(tmp_path / "threads.duckdb")})
    opened: list[Any] = []
    barrier = threading.Barrier(3)

    def _open() -> None:
        opened.append(pool.acquire())
        barrier.wait()

    workers = [threading.Thread(target=_open) for _ in range(2)]
    for worker in workers:
        worker.start()
    barrier.wait()
    for worker in workers:
        worker.join()

    assert len({id(connection) for connection in opened}) == 2

    pool.close()

    for connection in opened:
        with pytest.raises(duckdb.ConnectionException):
            connection.execute("SELECT 1")


def test_normal_exit_rolls_back_open_transaction(tmp_path: Path) -> None:
    """Uncommitted work is rolled back when a pooled connection is returned normally."""
    database = str(tmp_path / "commit.duckdb")
    pool = DuckDBConnectionPool(connection_config={"database": database})
    try:
        with pool.get_connection() as connection:
            connection.execute("CREATE TABLE items (id INTEGER)")
            connection.execute("BEGIN TRANSACTION")
            connection.execute("INSERT INTO items VALUES (1)")

        with pool.get_connection() as connection:
            assert connection.execute("SELECT id FROM items").fetchall() == []
    finally:
        pool.close()


def test_a_handled_exception_does_not_destroy_an_in_memory_database() -> None:
    """In-memory data lives in the connection, so a failed session must not close it."""
    config = DuckDBConfig()
    with config.provide_session() as db:
        db.execute("CREATE TABLE survivors (id INTEGER)")
        db.execute("INSERT INTO survivors VALUES (1)")

    with pytest.raises(RuntimeError):
        with config.provide_session():
            raise RuntimeError("application error")

    with config.provide_session() as db:
        assert db.execute("SELECT id FROM survivors").get_data() == [{"id": 1}]


def test_create_connection_leaves_thread_storage_state_intact() -> None:
    """A standalone connection is caller-owned and must not republish this thread's setup."""
    config = DuckDBConfig(driver_features={"extensions": [{"name": "json"}]})
    with config.provide_session() as db:
        recorded = db.driver_features["_duckdb_storage_extensions"]
    assert "json" in recorded

    standalone = config.create_connection()
    try:
        with config.provide_session() as db:
            assert db.driver_features["_duckdb_storage_extensions"] == recorded
    finally:
        standalone.close()


def test_on_connection_create_replacement_connection_is_used(monkeypatch: pytest.MonkeyPatch) -> None:
    """new_connection must use a replacement connection returned by on_connection_create."""
    raw_conn = _FakeDuckDBConnection()
    wrapped_conn = _FakeDuckDBConnection()
    monkeypatch.setattr("sqlspec.adapters.duckdb.pool.duckdb.connect", lambda **_: raw_conn)

    pool = DuckDBConnectionPool(
        connection_config={"database": ":memory:"},
        on_connection_create=lambda _conn: wrapped_conn,  # type: ignore[arg-type,return-value]
    )
    created: object = pool._create_connection()
    assert created is wrapped_conn


def test_reentrant_get_connection_preserves_outer_checkout() -> None:
    """Nested get_connection checkouts on the same thread must not commit or close the outer checkout early."""
    pool = DuckDBConnectionPool(connection_config={"database": ":memory:"})
    try:
        with pool.get_connection() as outer_conn:
            outer_conn.execute("CREATE TABLE nested_test (id INTEGER)")
            outer_conn.execute("BEGIN TRANSACTION")
            outer_conn.execute("INSERT INTO nested_test VALUES (1)")
            with pool.get_connection() as inner_conn:
                assert inner_conn is outer_conn
                inner_conn.execute("INSERT INTO nested_test VALUES (2)")
            outer_conn.rollback()
            assert outer_conn.execute("SELECT COUNT(*) FROM nested_test").fetchone() == (0,)
    finally:
        pool.close()


def test_pool_thread_connection_checkout() -> None:
    """DuckDBConnectionPool precomputes _has_dynamic_secrets boolean on initialization."""
    pool_static = DuckDBConnectionPool({"database": ":memory:"}, secrets=[{"name": "s1"}])
    assert pool_static._has_dynamic_secrets is False

    pool_dynamic = DuckDBConnectionPool(
        {"database": ":memory:"}, secrets=[{"name": "s2", "value_provider": lambda: {}}]
    )
    assert pool_dynamic._has_dynamic_secrets is True


def test_duckdb_cancelled_error_rolls_back_and_closes_thread_connection(tmp_path: Path) -> None:
    """A forwarded cancellation must roll back uncommitted work and close the file connection."""
    database = str(tmp_path / "cancel.duckdb")
    pool = DuckDBConnectionPool(connection_config={"database": database})
    try:
        with pool.get_connection() as connection:
            connection.execute("CREATE TABLE items (id INTEGER)")

        with pytest.raises(asyncio.CancelledError):
            with pool.get_connection() as connection:
                connection.execute("BEGIN TRANSACTION")
                connection.execute("INSERT INTO items VALUES (1)")
                raise asyncio.CancelledError()

        with pool.get_connection() as connection:
            assert connection.execute("SELECT COUNT(*) FROM items").fetchone() == (0,)
    finally:
        pool.close()


def test_duckdb_nested_cancelled_error_handled_by_outer_commit(tmp_path: Path) -> None:
    """An inner cancellation caught by outer checkout allows outer to commit."""
    database = str(tmp_path / "nested_cancel.duckdb")
    pool = DuckDBConnectionPool(connection_config={"database": database})
    try:
        with pool.get_connection() as connection:
            connection.execute("CREATE TABLE items (id INTEGER)")
            connection.execute("BEGIN TRANSACTION")
            connection.execute("INSERT INTO items VALUES (1)")
            try:
                with pool.get_connection():
                    raise asyncio.CancelledError()
            except asyncio.CancelledError:
                pass
            connection.commit()

        with pool.get_connection() as connection:
            assert connection.execute("SELECT COUNT(*) FROM items").fetchone() == (1,)
    finally:
        pool.close()


@pytest.mark.parametrize("bad_float", [float("nan"), float("inf"), float("-inf")])
def test_format_secret_literal_rejects_non_finite_floats(bad_float: float) -> None:
    """_format_secret_literal rejects NaN and infinity while preserving finite numbers and booleans."""
    with pytest.raises(ValueError, match="finite"):
        _format_secret_literal(bad_float)

    assert _format_secret_literal(1.5) == "1.5"
    assert _format_secret_literal(42) == "42"
    assert _format_secret_literal(True) == "true"
    assert _format_secret_literal(False) == "false"


@pytest.mark.parametrize(
    ("exc_factory", "expected_cls"),
    [
        (lambda: duckdb.ConnectionException("unable to connect"), DatabaseConnectionError),
        (lambda: duckdb.IOException("cannot open database file"), OperationalError),
    ],
    ids=["connection_exception", "io_exception"],
)
def test_duckdb_open_connection_maps_native_error(
    monkeypatch: pytest.MonkeyPatch, exc_factory: Any, expected_cls: type[Exception]
) -> None:
    """DuckDB connection failures map to SQLSpec connection/operational errors for replica failover."""
    native = exc_factory()

    def failing_connect(**_: Any) -> Any:
        raise native

    monkeypatch.setattr(duckdb, "connect", failing_connect)
    pool = DuckDBConnectionPool(connection_config={"database": ":memory:"})
    try:
        with pytest.raises(expected_cls) as exc_info:
            pool.acquire()
        assert exc_info.value.__cause__ is native
    finally:
        pool.close()


async def test_duckdb_pool_isolates_concurrent_async_tasks(tmp_path: Path) -> None:
    """Concurrent asyncio tasks receive separate DuckDB connections and transaction lifecycles."""
    database = str(tmp_path / "async_isolation.duckdb")
    pool = DuckDBConnectionPool(connection_config={"database": database})
    try:
        with pool.get_connection() as setup_conn:
            setup_conn.execute("CREATE TABLE items (name VARCHAR)")

        seen_ids: list[int] = []
        entered_both = asyncio.Event()
        entered_count = 0

        async def commit_worker() -> None:
            nonlocal entered_count
            with pool.get_connection() as outer:
                seen_ids.append(id(outer))
                with pool.get_connection() as inner:
                    assert inner is outer
                outer.execute("BEGIN")
                outer.execute("INSERT INTO items VALUES ('committed')")
                entered_count += 1
                if entered_count == 2:
                    entered_both.set()
                await entered_both.wait()
                await asyncio.sleep(0.01)
                outer.commit()

        async def failing_worker() -> None:
            nonlocal entered_count
            with pytest.raises(RuntimeError, match="task boom"):
                with pool.get_connection() as conn:
                    seen_ids.append(id(conn))
                    conn.execute("BEGIN")
                    conn.execute("INSERT INTO items VALUES ('rolled_back')")
                    entered_count += 1
                    if entered_count == 2:
                        entered_both.set()
                    await entered_both.wait()
                    raise RuntimeError("task boom")

        await asyncio.gather(commit_worker(), failing_worker())
        assert len(set(seen_ids)) == 2
        with pool.get_connection() as verify_conn:
            rows = verify_conn.execute("SELECT name FROM items").fetchall()
        assert rows == [("committed",)]
    finally:
        pool.close()


@pytest.mark.parametrize(
    ("raw_database", "expected_name"),
    [
        ("", ":memory:"),
        (":memory:", ":memory:"),
        (":memory:shared_db", ":memory:"),
        ("md:analytics?motherduck_token=eyJhbGciOiJsecret", "md:analytics"),
        ("motherduck:reporting?motherduck_token=tok&attach_mode=single", "motherduck:reporting"),
        (
            "md://alice:secret_pass@md.example.com:8443/analytics?motherduck_token=tok#frag",
            "md://md.example.com:8443/analytics",
        ),
        (
            "https://user:pass@storage.example.com/warehouse.duckdb?token=abc",
            "https://storage.example.com/warehouse.duckdb",
        ),
        ("/tmp/data/analytics.duckdb", "/tmp/data/analytics.duckdb"),
    ],
)
def test_duckdb_database_name_redacts_motherduck_and_uri_credentials(raw_database: str, expected_name: str) -> None:
    """_database_name strips userinfo, query tokens, and fragments from DuckDB URIs."""
    pool = DuckDBConnectionPool(connection_config={"database": raw_database})
    assert pool._database_name == expected_name


def test_inner_release_keeps_outer_checkout_session_state(tmp_path: Path) -> None:
    pool = DuckDBConnectionPool(
        connection_config={"database": str(tmp_path / "nested.duckdb")}, reset_session_on_release=True
    )
    try:
        with pool.get_connection() as outer:
            outer.execute("CREATE TEMP TABLE scratch (id INTEGER)")
            inner = pool.acquire()
            assert inner is outer
            pool.release(inner)
            assert outer.execute("SELECT count(*) FROM scratch").fetchone() == (0,)
        with pool.get_connection() as after:
            temporary = after.execute("SELECT table_name FROM duckdb_tables() WHERE temporary").fetchall()
            assert temporary == []
    finally:
        pool.close()


@pytest.mark.parametrize("invalid_limit", [-1, -10, True, False, 1.5, "2"])
def test_duckdb_pool_rejects_invalid_max_idle_task_connections(invalid_limit: Any) -> None:
    """DuckDBConnectionPool rejects negative, bool, or non-int max_idle_task_connections."""
    with pytest.raises(ImproperConfigurationError, match="max_idle_task_connections"):
        DuckDBConnectionPool(connection_config={"database": ":memory:"}, max_idle_task_connections=invalid_limit)


@pytest.mark.parametrize("limit", [0, 1])
def test_manual_release_respects_idle_task_limit(limit: int) -> None:
    """Released task holders return to the idle pool after rolling back outstanding work."""
    pool = DuckDBConnectionPool({"database": ":memory:"}, max_idle_task_connections=limit)

    async def worker() -> None:
        connection = pool.acquire()
        connection.execute("CREATE TABLE retained (id INTEGER)")
        connection.execute("BEGIN")
        connection.execute("INSERT INTO retained VALUES (1)")
        inner = pool.acquire()
        pool.release(inner)
        assert connection.execute("SELECT count(*) FROM retained").fetchone() == (1,)
        pool.release(connection)

    async def run() -> None:
        await asyncio.create_task(worker())
        await asyncio.sleep(0)
        assert pool.size() == limit
        if limit:
            with pool.get_connection() as connection:
                assert connection.execute("SELECT count(*) FROM retained").fetchone() == (0,)

    try:
        asyncio.run(run())
    finally:
        pool.close()


def test_reset_session_on_release_runs_on_exception_exit_for_memory_pool() -> None:
    """Committed temp tables created before an exception are dropped before the next in-memory checkout."""
    pool = DuckDBConnectionPool({"database": ":memory:"}, reset_session_on_release=True)
    try:
        with pytest.raises(RuntimeError, match="boom"):
            with pool.get_connection() as connection:
                connection.execute("CREATE TEMP TABLE leaked_temp (id INTEGER)")
                raise RuntimeError("boom")
        with pool.get_connection() as connection:
            rows = connection.execute(
                "SELECT table_name FROM duckdb_tables() WHERE temporary AND table_name = 'leaked_temp'"
            ).fetchall()
            assert rows == []
    finally:
        pool.close()


def test_new_connection_cleans_up_connection_and_profile_on_setup_failure(monkeypatch: pytest.MonkeyPatch) -> None:
    """Post-open setup failures close the DuckDB connection and unlink its profile file."""
    created_profiles: list[Path] = []
    closed_connections: list[object] = []

    class _FailingListFilesystemsConn:
        def execute(self, sql: str, parameters: Any = None) -> "_FailingListFilesystemsConn":
            _ = (sql, parameters)
            return self

        def list_filesystems(self) -> list[str]:
            msg = "filesystem probe failed"
            raise RuntimeError(msg)

        def close(self) -> None:
            closed_connections.append(self)

    from sqlspec.adapters.duckdb import pool as duckdb_pool_module

    original_create = duckdb_pool_module.create_duckdb_profile_path

    def _capture_profile() -> Path:
        path = original_create()
        created_profiles.append(path)
        return path

    monkeypatch.setattr(duckdb_pool_module.duckdb, "connect", lambda **_: _FailingListFilesystemsConn())
    monkeypatch.setattr(duckdb_pool_module, "create_duckdb_profile_path", _capture_profile)
    pool = DuckDBConnectionPool({"database": ":memory:"}, enable_statement_profiling=True)

    with pytest.raises(RuntimeError, match="filesystem probe failed"):
        pool.new_connection(record_thread_state=True)

    assert len(closed_connections) == 1
    assert len(created_profiles) == 1
    assert not created_profiles[0].exists()
    assert pool._profile_paths == {}


def test_size_prunes_dead_thread_entries_and_close_clears_baselines() -> None:
    """Dead worker thread connections are pruned on size() and close() clears _baseline_databases."""
    pool = DuckDBConnectionPool({"database": ":memory:"}, reset_session_on_release=True)
    try:

        def _worker() -> None:
            with pool.get_connection() as connection:
                connection.execute("SELECT 1")

        worker = threading.Thread(target=_worker)
        worker.start()
        worker.join(timeout=10)
        assert pool.size() == 0
        assert pool._thread_connections == {}

        with pool.get_connection() as main_conn:
            main_conn.execute("SELECT 1")
        assert pool._baseline_databases
    finally:
        pool.close()
    assert pool._baseline_databases == {}


def test_recycle_error_clears_stale_connection_from_thread_state(monkeypatch: pytest.MonkeyPatch) -> None:
    """If creating a replacement connection fails during recycle, the closed connection is not retained."""
    from sqlspec.adapters.duckdb import pool as duckdb_pool_module

    pool = DuckDBConnectionPool({"database": ":memory:"}, pool_recycle_seconds=1)
    try:
        conn = pool._get_thread_connection()
        pool._thread_local.created_at = 0.0

        def _fail_connect(**_kwargs: Any) -> Any:
            msg = "replacement failed"
            raise RuntimeError(msg)

        monkeypatch.setattr(duckdb_pool_module.duckdb, "connect", _fail_connect)
        with pytest.raises(RuntimeError, match="replacement failed"):
            pool._get_thread_connection()
        assert "connection" not in pool._thread_local.__dict__
        assert conn not in pool._connection_registry
    finally:
        pool.close()
