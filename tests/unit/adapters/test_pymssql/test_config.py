"""pymssql configuration tests."""

from dataclasses import dataclass
from typing import Any, cast, get_type_hints

import pytest

import sqlspec.adapters.pymssql.pool as _pymssql_pool
from sqlspec.adapters.pymssql import build_connection_config
from sqlspec.adapters.pymssql._typing import PymssqlSessionContext
from sqlspec.adapters.pymssql.config import PymssqlConfig, PymssqlConnectionParams, PymssqlDriverFeatures
from sqlspec.adapters.pymssql.driver import PymssqlDriver
from sqlspec.adapters.pymssql.pool import PymssqlConnectionPool
from sqlspec.adapters.pymssql.tenant import PymssqlSessionContextStrategy
from sqlspec.core.tenant import TenantLeaseState
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import (
    DatabaseConnectionError,
    ImproperConfigurationError,
    OperationalError,
    TenantCleanupError,
    TenantContextError,
)
from sqlspec.utils.tenant import TenantContext, TenantContextPayload
from tests.unit.adapters.test_pymssql._fakes import FakeConnection


def test_connection_params_cover_common_pymssql_keywords() -> None:
    """Typed connection params should cover the common pymssql connect kwargs."""
    annotations = get_type_hints(PymssqlConnectionParams, include_extras=True)

    expected_keys = {
        "server",
        "host",
        "user",
        "password",
        "database",
        "port",
        "timeout",
        "login_timeout",
        "charset",
        "as_dict",
        "appname",
        "conn_properties",
        "autocommit",
        "tds_version",
        "pool_recycle_seconds",
        "health_check_interval",
    }

    assert expected_keys <= set(annotations)
    assert "conv" not in annotations
    assert "default" in str(annotations["encryption"])


def test_config_defaults_server_port_and_features() -> None:
    """PymssqlConfig should normalize connection defaults and driver features."""
    config = PymssqlConfig(connection_config={}, driver_features={"enable_events": True})

    assert config.connection_config["server"] == "localhost"
    assert config.connection_config["port"] == 1433
    assert config.driver_type is PymssqlDriver
    assert config.supports_transactional_ddl is True
    assert config.supports_native_arrow_export is True
    assert config.driver_features["enable_events"] is True


def test_build_connection_config_normalizes_aliases() -> None:
    """build_connection_config should normalize host, db, and username aliases."""
    normalized = build_connection_config({"host": "sql.local", "db": "analytics", "username": "admin"})
    assert normalized == {"server": "sql.local", "port": 1433, "database": "analytics", "user": "admin"}


def test_pymssql_config_normalizes_aliases() -> None:
    """PymssqlConfig should map host, db, and username to server, database, and user."""
    config = PymssqlConfig(connection_config={"host": "sql.local", "db": "analytics", "username": "admin"})
    assert config.connection_config["server"] == "sql.local"
    assert config.connection_config["database"] == "analytics"
    assert config.connection_config["user"] == "admin"
    assert "host" not in config.connection_config
    assert "db" not in config.connection_config
    assert "username" not in config.connection_config


def test_config_create_pool_splits_pool_options_and_hook() -> None:
    """Pool lifecycle options should not be forwarded to pymssql.connect."""
    seen: list[object] = []
    config = PymssqlConfig(
        connection_config={
            "server": "sql.example.test",
            "user": "sa",
            "password": "secret",
            "database": "app",
            "pool_recycle_seconds": 5,
            "health_check_interval": 0.25,
        },
        driver_features={"on_connection_create": seen.append},
    )

    pool = config.create_pool()

    assert isinstance(pool, PymssqlConnectionPool)
    assert pool._connection_parameters == {
        "server": "sql.example.test",
        "user": "sa",
        "password": "secret",
        "database": "app",
        "port": 1433,
    }
    assert pool._recycle_seconds == 5
    assert pool._health_check_interval == 0.25
    assert "on_connection_create" not in config.driver_features


def test_config_close_pool_clears_connection_instance() -> None:
    """Closing the config pool should clear the stored pool reference."""
    config = PymssqlConfig(connection_instance=PymssqlConnectionPool({}))

    config._close_pool()

    assert config.connection_instance is None


def test_signature_namespace_exposes_public_adapter_types() -> None:
    """Config signature namespaces should include public pymssql types."""
    config = PymssqlConfig(connection_config={"server": "localhost"})

    namespace = config.get_signature_namespace()

    assert namespace["PymssqlConfig"] is PymssqlConfig
    assert namespace["PymssqlConnectionParams"] is PymssqlConnectionParams
    assert namespace["PymssqlConnectionPool"] is PymssqlConnectionPool
    assert namespace["PymssqlDriver"] is PymssqlDriver


def test_pymssql_runtime_aliases_resolve_to_installed_classes() -> None:
    """pymssql public runtime aliases should expose installed pymssql classes."""
    pymssql = pytest.importorskip("pymssql")
    from sqlspec.adapters.pymssql import PymssqlConnection as PublicPymssqlConnection
    from sqlspec.adapters.pymssql._typing import PYMSSQL_MODULE, PymssqlConnection, PymssqlRawCursor

    namespace = PymssqlConfig().get_signature_namespace()

    assert PYMSSQL_MODULE is pymssql
    assert PymssqlConnection is pymssql.Connection
    assert PublicPymssqlConnection is pymssql.Connection
    assert PymssqlRawCursor is pymssql.Cursor
    assert PymssqlConfig.connection_type is pymssql.Connection
    assert namespace["PymssqlConnection"] is pymssql.Connection
    assert namespace["PymssqlRawCursor"] is pymssql.Cursor
    assert isinstance(object(), PymssqlConnection) is False


def test_pymssql_session_clean_exit_rolls_back_active_transaction() -> None:
    """PymssqlSessionContext rolls back an active transaction and detaches the driver on exit."""
    calls: list[str] = []
    conn = FakeConnection()
    conn.autocommit(False)

    context = PymssqlSessionContext(
        acquire_connection=lambda: cast("Any", conn),
        release_connection=lambda _c, **_kw: calls.append("release"),
        statement_config=PymssqlConfig().statement_config,
        driver_features={},
        prepare_driver=lambda driver: driver,
    )

    with context as session:
        session.begin()

    assert conn.rollbacks == 1
    assert calls == ["release"]
    assert session.connection is _CLOSED_CONNECTION


def test_use_datetime2_default() -> None:
    """PymssqlConfig connection_config supports use_datetime2."""
    config = PymssqlConfig(connection_config={"server": "localhost", "use_datetime2": True})
    assert config.connection_config.get("use_datetime2") is True


def test_driver_features_mssql_parity() -> None:
    """PymssqlConfig defaults enable_pooling to True and harmonizes driver features."""
    assert "use_pool" not in PymssqlDriverFeatures.__annotations__
    assert "enable_pooling" in PymssqlDriverFeatures.__annotations__
    config = PymssqlConfig()
    assert config.driver_features.get("enable_pooling") is True
    assert config.driver_features.get("events_backend") == "poll_queue"
    assert config.driver_features.get("enable_uuid_conversion") is False


@dataclass
class RecordingTenantStrategy:
    label: str
    calls: list[str]
    fail_cleanup: bool = False

    def checkout(self, connection: Any, payload: TenantContextPayload) -> TenantLeaseState:
        self.calls.append("checkout:" + payload.tenant_id)
        return TenantLeaseState(payload)

    def checkin(self, connection: Any, state: TenantLeaseState) -> None:
        self.calls.append("checkin:" + state.payload.tenant_id)
        if self.fail_cleanup:
            raise ValueError("injected reset failure")


class TenantConnection:
    autocommit = False

    def __init__(self, calls: list[str]) -> None:
        self.calls = calls

    def cursor(self) -> Any:
        return None

    def close(self) -> None:
        self.calls.append("close")

    def rollback(self) -> None:
        self.calls.append("rollback")


@pytest.mark.parametrize("provider", ["provide_connection", "provide_session"])
@pytest.mark.parametrize("failure", ["", "body", "cleanup", "prepare"])
def test_tenant_config_providers_capture_and_cleanup(
    monkeypatch: pytest.MonkeyPatch, provider: str, failure: str
) -> None:
    calls: list[str] = []
    strategy = RecordingTenantStrategy("custom", calls, fail_cleanup=failure == "cleanup")

    def connect(*args: Any, **kwargs: Any) -> TenantConnection:
        calls.append("connect")
        return TenantConnection(calls)

    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", connect)
    config = PymssqlConfig(driver_features={"tenant_strategy": strategy})
    assert config.driver_features["tenant_strategy"] is strategy
    if failure == "prepare" and provider == "provide_session":

        def fail_prepare(self: Any, driver: Any) -> Any:
            raise RuntimeError("prepare")

        monkeypatch.setattr(PymssqlConfig, "_prepare_driver", fail_prepare)
    expected = TenantCleanupError if failure == "cleanup" else RuntimeError

    def invoke() -> None:
        with TenantContext.scope("a"), getattr(config, provider)():
            if failure == "body":
                raise RuntimeError("body")

    if failure in {"body", "cleanup"} or (failure == "prepare" and provider == "provide_session"):
        with pytest.raises(expected):
            invoke()
    else:
        invoke()
    assert calls == ["connect", "checkout:a", "rollback", "checkin:a", "close"]


@pytest.mark.parametrize("provider", ["provide_connection", "provide_session"])
def test_tenant_config_rejects_missing_context_before_connect(monkeypatch: pytest.MonkeyPatch, provider: str) -> None:
    calls: list[str] = []
    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", lambda *args, **kwargs: calls.append("connect"))
    config = PymssqlConfig(driver_features={"tenant_strategy": RecordingTenantStrategy("custom", calls)})
    with pytest.raises(TenantContextError), getattr(config, provider)():
        pass
    assert calls == []
    with pytest.raises(ImproperConfigurationError):
        config.create_connection()


@pytest.mark.parametrize("shorthand", [True, "default", "rls", "session_context"])
def test_tenant_config_shorthand(shorthand: Any) -> None:
    config = PymssqlConfig(driver_features={"tenant_strategy": shorthand})
    assert isinstance(config.driver_features["tenant_strategy"], PymssqlSessionContextStrategy)


@pytest.mark.parametrize("shorthand", ["vpd", "identifier"])
def test_tenant_config_invalid_shorthand(shorthand: str) -> None:
    with pytest.raises(ImproperConfigurationError):
        PymssqlConfig(driver_features={"tenant_strategy": shorthand})


@pytest.mark.parametrize("disabled", [None, False])
def test_tenant_config_disabled_strategy(disabled: Any) -> None:
    config = PymssqlConfig(driver_features={"tenant_strategy": disabled})
    assert config.driver_features["tenant_strategy"] is None


def test_tenant_config_nested_sessions_have_distinct_connections(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    connections: list[TenantConnection] = []

    def connect(**kwargs: Any) -> TenantConnection:
        connection = TenantConnection(calls)
        connections.append(connection)
        return connection

    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", connect)
    config = PymssqlConfig(driver_features={"tenant_strategy": RecordingTenantStrategy("custom", calls)})
    with TenantContext.scope("a"), config.provide_session() as first, config.provide_session() as second:
        assert first.connection is connections[0]
        assert second.connection is connections[1]
        assert first.connection is not second.connection
    assert first.connection is _CLOSED_CONNECTION
    assert second.connection is _CLOSED_CONNECTION
    assert calls == ["checkout:a", "checkout:a", "rollback", "checkin:a", "close", "rollback", "checkin:a", "close"]


def test_tenant_connection_hook_failure_closes_acquired_connection(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", lambda **kwargs: TenantConnection(calls))

    def fail_hook(connection: Any) -> None:
        raise RuntimeError("hook")

    config = PymssqlConfig(driver_features={"tenant_strategy": True, "on_connection_create": fail_hook})
    with TenantContext.scope("a"), pytest.raises(RuntimeError, match="hook"), config.provide_connection():
        pass
    assert calls == ["close"]


def test_replica_derivation_resolves_aliases_and_read_intent() -> None:
    def hook(connection: Any) -> None:
        return None

    primary = PymssqlConfig(
        connection_config={"server": "writer", "database": "app", "user": "writer"},
        driver_features={"on_connection_create": hook},
    )
    replica = primary.derive_pool(host="reader", db="reader_app", username="reader", read_only=True)
    assert replica.connection_config["server"] == "reader"
    assert replica.connection_config["database"] == "reader_app"
    assert replica.connection_config["user"] == "reader"
    assert replica.connection_config["read_only"] is True
    assert replica._user_connection_hook is hook
    assert primary.connection_config["server"] == "writer"


def test_read_intent_shorthand_requires_target_database() -> None:
    primary = PymssqlConfig(connection_config={"server": "listener", "database": "app"}, replicas=True)
    assert primary.replica_groups["default"].configs[0].connection_config["read_only"] is True
    with pytest.raises(ImproperConfigurationError):
        PymssqlConfig(connection_config={"server": "listener"}, replicas=True)


@pytest.mark.parametrize("provider", ("provide_connection", "provide_session"))
@pytest.mark.parametrize("code", (976, 978, 3906, 3908))
def test_replica_native_checkout_errors_are_mapped(monkeypatch: pytest.MonkeyPatch, provider: str, code: int) -> None:
    from sqlspec.exceptions import ReadOnlyTransactionError, ReplicaUnavailableError

    error = _pymssql_pool.PYMSSQL_MODULE.OperationalError(code, b"availability group error")

    def connect(**kwargs: Any) -> Any:
        raise error

    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", connect)
    config = PymssqlConfig(connection_config={"server": "listener", "database": "app"})
    expected = ReplicaUnavailableError if code == 976 else ReadOnlyTransactionError
    try:
        with pytest.raises(expected) as caught, getattr(config, provider)():
            pass
        assert caught.value.__cause__ is error
    finally:
        config.close_pool()


@pytest.mark.parametrize("method", ["provide_replica_connection", "provide_replica_session"])
@pytest.mark.parametrize(
    ("driver_exc_factory", "expected_mapped"),
    [
        (lambda: _pymssql_pool.PYMSSQL_MODULE.OperationalError(20009, b"Unable to connect"), DatabaseConnectionError),
        (lambda: _pymssql_pool.PYMSSQL_MODULE.InterfaceError("Connection broken"), DatabaseConnectionError),
        (lambda: _pymssql_pool.PYMSSQL_MODULE.OperationalError("Server lost"), OperationalError),
    ],
)
def test_pymssql_read_replica_failover_maps_connection_errors(
    monkeypatch: pytest.MonkeyPatch, method: str, driver_exc_factory: Any, expected_mapped: type[Exception]
) -> None:
    """Connection-level pymssql errors map on checkout/create_connection and fail over replicas."""
    driver_exc = driver_exc_factory()
    healthy_conn = FakeConnection()

    def connect(**kwargs: Any) -> Any:
        if kwargs.get("server") == "r1":
            raise driver_exc
        return healthy_conn

    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", connect)
    config = PymssqlConfig(connection_config={"server": "writer", "database": "app"}, replicas=["r1", "r2"])
    try:
        with getattr(config, method)() as acquired:
            conn = acquired if method == "provide_replica_connection" else acquired.connection
            assert conn is healthy_conn

        failing_only = PymssqlConfig(connection_config={"server": "r1", "database": "app"})
        try:
            with pytest.raises(expected_mapped) as exc_info:
                failing_only.create_connection()
            assert exc_info.value.__cause__ is driver_exc
            with pytest.raises(expected_mapped), failing_only.provide_connection():
                pass
        finally:
            failing_only.close_pool()
    finally:
        config.close_pool()


def test_pymssql_hook_runtime_error_not_swallowed(monkeypatch: pytest.MonkeyPatch) -> None:
    """User hook RuntimeError propagates through provide_replica_session without failover."""
    hook_conn = FakeConnection()
    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", lambda **_kwargs: hook_conn)

    def failing_hook(_conn: Any) -> None:
        raise RuntimeError("hook boom")

    config = PymssqlConfig(
        connection_config={"server": "writer", "database": "app"},
        driver_features={"on_connection_create": failing_hook},
        replicas=["r1", "r2"],
    )
    try:
        with pytest.raises(RuntimeError, match="hook boom"), config.provide_replica_session():
            pass
        assert hook_conn.closed is True
    finally:
        config.close_pool()


@pytest.mark.parametrize("provider", ["provide_connection", "provide_session"])
def test_pymssql_enable_pooling_false_uses_and_closes_standalone_connection(
    monkeypatch: pytest.MonkeyPatch, provider: str
) -> None:
    """Setting enable_pooling=False creates a standalone connection and closes it on exit."""
    opened: list[FakeConnection] = []

    def connect(**_kwargs: Any) -> FakeConnection:
        conn = FakeConnection()
        opened.append(conn)
        return conn

    monkeypatch.setattr(_pymssql_pool.PYMSSQL_MODULE, "connect", connect)
    config = PymssqlConfig(connection_config={"server": "localhost"}, driver_features={"enable_pooling": False})
    try:
        with getattr(config, provider)():
            assert len(opened) == 1
            assert opened[0].closed is False
        assert opened[0].closed is True
    finally:
        config.close_pool()


def test_pymssql_timeout_type_and_conn_properties_annotations() -> None:
    """PymssqlTimeout narrows to int and conn_properties accepts str or Iterable[str]."""
    from sqlspec.adapters.pymssql.config import PymssqlTimeout

    assert PymssqlTimeout is int
    hints = get_type_hints(PymssqlConnectionParams, include_extras=True)
    assert "Iterable" in str(hints["conn_properties"])


@pytest.mark.parametrize(
    ("raw_config", "expected_server", "expected_database", "expected_user"),
    [
        ({"host": "top.local", "extra": {"server": "fallback.local"}}, "top.local", None, None),
        ({"db": "top_db", "extra": {"database": "fallback_db"}}, "localhost", "top_db", None),
        ({"username": "top_u", "extra": {"user": "fallback_u"}}, "localhost", None, "top_u"),
        ({"server": "canon.local", "host": "alias.local"}, "canon.local", None, None),
        ({"host": None, "extra": {"server": "fallback.local"}}, "fallback.local", None, None),
    ],
)
def test_pymssql_config_extra_alias_precedence_and_server_contract(
    raw_config: dict[str, Any], expected_server: str, expected_database: str | None, expected_user: str | None
) -> None:
    """Top-level aliases beat extra canonical keys and canonical server beats host without mutating caller dicts."""
    original = dict(raw_config)
    original_extra = dict(raw_config["extra"]) if isinstance(raw_config.get("extra"), dict) else None
    config = PymssqlConfig(connection_config=raw_config)
    assert config.connection_config["server"] == expected_server
    assert config.connection_config.get("database") == expected_database
    assert config.connection_config.get("user") == expected_user
    assert raw_config == original
    if original_extra is not None:
        assert raw_config["extra"] == original_extra


@pytest.mark.parametrize("timeout_key", ["timeout", "login_timeout"])
@pytest.mark.parametrize("bad_value", [0.5, 10.0, True, False, -1, "5"])
def test_pymssql_rejects_invalid_timeout_values(timeout_key: str, bad_value: Any) -> None:
    """Non-integer floats, booleans, strings, and negative values are rejected for FreeTDS timeouts."""
    with pytest.raises(ImproperConfigurationError, match=timeout_key):
        PymssqlConfig(connection_config={"server": "localhost", timeout_key: bad_value})


@pytest.mark.parametrize(
    ("overrides", "expected_server", "expected_port"),
    [
        ({"server": r"reader\INST"}, r"reader\INST", None),
        ({"host": "reader,1434"}, "reader", 1434),
        ({"host": "reader:1435"}, "reader", 1435),
        ({"host": "[::1]"}, "[::1]", None),
        ({"extra": {"host": "reader:1436", "db": "ro_db", "username": "ro_u"}}, "reader", 1436),
    ],
)
def test_pymssql_derive_pool_resets_port_and_extra_aliases(
    overrides: dict[str, Any], expected_server: str, expected_port: int | None
) -> None:
    """derive_pool pops inherited port for qualified endpoints and handles alias keys inside extra."""
    primary = PymssqlConfig(
        connection_config={"server": "writer", "port": 1433, "database": "app", "user": "rw", "timeout": 0}
    )
    derived = primary.derive_pool(**overrides)
    assert derived.connection_config["server"] == expected_server
    assert derived.connection_config.get("port") == expected_port
    if "extra" in overrides:
        assert derived.connection_config["database"] == "ro_db"
        assert derived.connection_config["user"] == "ro_u"
