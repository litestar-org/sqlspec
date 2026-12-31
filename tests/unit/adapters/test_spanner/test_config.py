from asyncio import CancelledError
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from datetime import timedelta
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, Self, cast
from unittest.mock import ANY, AsyncMock, MagicMock, Mock

import pytest
from google.api_core import exceptions as api_exceptions
from google.cloud.spanner_v1._async.database_sessions_manager import TransactionType as AsyncTransactionType
from google.cloud.spanner_v1._async.pool import BurstyPool as AsyncBurstyPool
from google.cloud.spanner_v1._async.pool import FixedSizePool as AsyncFixedSizePool
from google.cloud.spanner_v1._async.pool import PingingPool as AsyncPingingPool
from google.cloud.spanner_v1._async.pool import TransactionPingingPool as AsyncTransactionPingingPool
from google.cloud.spanner_v1.pool import (
    AbstractSessionPool,
    BurstyPool,
    FixedSizePool,
    PingingPool,
    TransactionPingingPool,
)

import sqlspec.adapters.spanner.config as spanner_config
from sqlspec.adapters.spanner.config import (
    SpannerAsyncConfig,
    SpannerAsyncConnectionContext,
    SpannerConnectionParams,
    SpannerDriverFeatures,
    SpannerPoolParams,
    SpannerSyncConfig,
    build_connection_config,
)
from sqlspec.adapters.spanner.core import default_statement_config
from sqlspec.adapters.spanner.driver import SpannerAsyncDriver, SpannerSyncDriver
from sqlspec.driver import SyncDriverAdapterBase
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import DeadlockError, ImproperConfigurationError

if TYPE_CHECKING:
    from google.api_core.client_info import ClientInfo
    from google.auth.credentials import Credentials
    from google.cloud.spanner_v1 import DirectedReadOptions, ExecuteSqlRequest
    from google.cloud.spanner_v1.transaction import DefaultTransactionOptions


def _assert_sdk_call(mock: Mock, *args: object) -> None:
    mock.assert_called_once_with(*args)
    if isinstance(mock, AsyncMock):
        mock.assert_awaited_once_with(*args)


def _hook_checkout(is_async: bool, hook: Callable[[Any], Any], *, replicas: bool = False) -> SimpleNamespace:
    connection = MagicMock(committed=None, rolled_back=False, _transaction_id=b"txn", _mutations=[])
    snapshot = MagicMock()
    if is_async:
        connection.__aenter__ = AsyncMock(return_value=connection)
        connection.commit = AsyncMock()
        connection.rollback = AsyncMock()
        snapshot.__aenter__ = AsyncMock(return_value=connection)
        snapshot.__aexit__ = AsyncMock(return_value=False)
        config_type = SpannerAsyncConfig
        mock_type = AsyncMock
    else:
        connection.__enter__.return_value = connection
        snapshot.__enter__.return_value = connection
        snapshot.__exit__.return_value = False
        config_type = SpannerSyncConfig
        mock_type = Mock
    session = SimpleNamespace(transaction=Mock(return_value=connection), delete=mock_type())
    manager = SimpleNamespace(get_session=mock_type(return_value=session), put_session=mock_type())
    database = SimpleNamespace(snapshot=Mock(return_value=snapshot), sessions_manager=manager)
    config = config_type(
        connection_config={"project": "p", "instance_id": "i", "database_id": "d"},
        connection_instance=cast("Any", object()),
        on_connection_create=hook,
        replicas=replicas,
    )
    config._database = cast("Any", database)
    return SimpleNamespace(config=config, connection=connection, snapshot=snapshot, manager=manager, session=session)


@asynccontextmanager
async def _hook_session(config: Any, **kwargs: Any) -> AsyncGenerator[Any, None]:
    if isinstance(config, SpannerAsyncConfig):
        async with config.provide_session(**kwargs) as session:
            yield session
    else:
        with config.provide_session(**kwargs) as session:
            yield session


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("transaction", [False, True], ids=["snapshot", "default-transaction"])
async def test_connection_hook_runs_for_session_checkout(is_async: bool, transaction: bool) -> None:
    hook = Mock(return_value=None)
    checkout = _hook_checkout(is_async, hook)
    kwargs = {} if transaction else {"transaction": False}

    async with _hook_session(checkout.config, **kwargs) as session:
        assert session.connection is checkout.connection
        hook.assert_called_once_with(checkout.connection)

    assert session.connection is _CLOSED_CONNECTION

    if transaction:
        _assert_sdk_call(checkout.connection.commit)
        _assert_sdk_call(checkout.manager.put_session, checkout.session)
    else:
        snapshot_exit = checkout.snapshot.__aexit__ if is_async else checkout.snapshot.__exit__
        _assert_sdk_call(snapshot_exit, None, None, None)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("transaction", [False, True], ids=["snapshot", "transaction"])
@pytest.mark.parametrize("error_type", [ValueError, CancelledError])
@pytest.mark.parametrize("cleanup_fails", [False, True], ids=["cleanup-ok", "cleanup-fails"])
async def test_connection_hook_failure_releases_checkout_and_preserves_error(
    is_async: bool, transaction: bool, error_type: type[BaseException], cleanup_fails: bool
) -> None:
    error = error_type("hook failed")
    hook = Mock(side_effect=error)
    checkout = _hook_checkout(is_async, hook)
    snapshot_exit = checkout.snapshot.__aexit__ if is_async else checkout.snapshot.__exit__
    if cleanup_fails:
        cleanup = checkout.connection.rollback if transaction else snapshot_exit
        cleanup.side_effect = RuntimeError("cleanup failed")

    with pytest.raises(error_type) as caught:
        async with _hook_session(checkout.config, transaction=transaction):
            pytest.fail("A failing connection hook must prevent the session from opening")

    assert caught.value is error
    hook.assert_called_once_with(checkout.connection)
    if transaction:
        _assert_sdk_call(checkout.connection.rollback)
        checkout.connection.commit.assert_not_called()
        if cleanup_fails:
            checkout.manager.put_session.assert_not_called()
            _assert_sdk_call(checkout.session.delete)
        else:
            _assert_sdk_call(checkout.manager.put_session, checkout.session)
            checkout.session.delete.assert_not_called()
    else:
        _assert_sdk_call(snapshot_exit, error_type, error, ANY)


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("cleanup_fails", [False, True], ids=["cleanup-ok", "cleanup-fails"])
async def test_transaction_enter_cancellation_returns_checkout(is_async: bool, cleanup_fails: bool) -> None:
    hook = Mock(return_value=None)
    checkout = _hook_checkout(is_async, hook)
    error = CancelledError("checkout cancelled")
    enter = checkout.connection.__aenter__ if is_async else checkout.connection.__enter__
    enter.side_effect = error
    if cleanup_fails:
        checkout.manager.put_session.side_effect = RuntimeError("release failed")

    with pytest.raises(CancelledError) as caught:
        async with _hook_session(checkout.config):
            pytest.fail("A cancelled checkout must prevent the session from opening")

    assert caught.value is error
    hook.assert_not_called()
    _assert_sdk_call(checkout.manager.put_session, checkout.session)


class _DummyDriver(SyncDriverAdapterBase):
    dialect = "spanner"

    def __init__(self, connection: object, **_: object) -> None:
        super().__init__(connection=connection, statement_config=default_statement_config, driver_features={})

    def handle_database_exceptions(self):
        raise NotImplementedError

    def with_cursor(self, connection):
        return connection


def test_config_initialization() -> None:
    """Test basic configuration initialization."""
    config = SpannerSyncConfig(
        connection_config={"project": "my-project", "instance_id": "my-instance", "database_id": "my-database"}
    )
    assert config.connection_config is not None
    assert config.connection_config["project"] == "my-project"
    assert config.connection_config["instance_id"] == "my-instance"
    assert config.connection_config["database_id"] == "my-database"


def test_config_defaults() -> None:
    """Test default values."""
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    assert config.connection_config is not None
    assert "min_sessions" not in config.connection_config
    assert config.connection_config["size"] == 10


@pytest.mark.parametrize("config_type", [SpannerSyncConfig, SpannerAsyncConfig])
def test_arrow_conversion_storage_capabilities(config_type: type[SpannerSyncConfig] | type[SpannerAsyncConfig]) -> None:
    config = config_type(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})

    capabilities = config.storage_capabilities()

    assert capabilities["arrow_import_enabled"] is True
    assert capabilities["arrow_export_enabled"] is True
    assert config.supports_native_arrow_import is False
    assert config.supports_native_arrow_export is False
    assert config.driver_features["storage_capabilities"] == capabilities


@pytest.mark.parametrize("config_type", [SpannerSyncConfig, SpannerAsyncConfig])
def test_arrow_conversion_storage_preserves_explicit_disable(
    config_type: type[SpannerSyncConfig] | type[SpannerAsyncConfig],
) -> None:
    capabilities = {"arrow_import_enabled": False, "arrow_export_enabled": False}
    config = config_type(
        connection_config={"project": "p", "instance_id": "i", "database_id": "d"},
        driver_features={"storage_capabilities": capabilities},
    )

    assert config.driver_features["storage_capabilities"] == capabilities


def test_min_sessions_is_rejected() -> None:
    """Spanner's current session pool classes do not support min_sessions."""
    with pytest.raises(ImproperConfigurationError, match="min_sessions"):
        SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d", "min_sessions": 1})


def test_improper_configuration() -> None:
    """Test validation of required fields."""
    config = SpannerSyncConfig()
    with pytest.raises(ImproperConfigurationError):
        config.provide_pool()


def test_driver_features_defaults() -> None:
    """Test driver features defaults."""
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    assert config.driver_features["enable_uuid_conversion"] is True
    assert config.driver_features["json_serializer"] is not None
    assert "request_options" in SpannerDriverFeatures.__annotations__


def test_driver_feature_session_labels_are_routed_to_pool() -> None:
    """Legacy driver feature session labels warn and configure pool session labels."""
    labels = {"workload": "analytics"}
    with pytest.warns(DeprecationWarning, match='connection_config\\["session_labels"\\]'):
        config = SpannerSyncConfig(
            connection_config={"project": "p", "instance_id": "i", "database_id": "d"},
            driver_features={"session_labels": labels},
        )

    pool = config.provide_pool()

    assert pool.labels == labels
    assert "session_labels" not in config.driver_features


@pytest.mark.parametrize("config_type", [SpannerSyncConfig, SpannerAsyncConfig], ids=["sync", "async"])
def test_provide_read_session_removed(config_type: type[SpannerSyncConfig | SpannerAsyncConfig]) -> None:
    """Removed provide_read_session alias is absent from sync and async Spanner configs."""
    assert not hasattr(config_type, "provide_read_session")


@pytest.mark.parametrize("config_type", [SpannerSyncConfig, SpannerAsyncConfig], ids=["sync", "async"])
def test_driver_feature_session_labels_none_warns(config_type: type[SpannerSyncConfig | SpannerAsyncConfig]) -> None:
    """Passing session_labels=None in driver_features still emits a deprecation warning."""
    with pytest.warns(DeprecationWarning, match="session_labels"):
        config = config_type(
            connection_config={"project": "p", "instance_id": "i", "database_id": "d"},
            driver_features={"session_labels": None},
        )

    assert "session_labels" not in config.driver_features


def test_spanner_session_labels_none_falls_back_to_labels() -> None:
    """Explicit session_labels=None falls back to labels when building session pools."""
    labels = {"env": "staging"}
    config = SpannerSyncConfig(
        connection_config={
            "project": "p",
            "instance_id": "i",
            "database_id": "d",
            "session_labels": None,
            "labels": labels,
        }
    )
    pool = config.provide_pool()
    assert pool.labels == labels


def test_spanner_rejects_plain_text_with_tls_certs() -> None:
    """Spanner rejects combining use_plain_text=True with TLS certificate options."""
    with pytest.raises(ImproperConfigurationError, match="use_plain_text"):
        SpannerSyncConfig(
            connection_config={
                "project": "p",
                "instance_id": "i",
                "database_id": "d",
                "use_plain_text": True,
                "ca_certificate": "/path/to/ca.pem",
            }
        )


def test_fixed_size_pool_routes_current_session_controls() -> None:
    """FixedSizePool should receive the declared Spanner session pool settings."""
    labels = {"service": "api"}
    config = SpannerSyncConfig(
        connection_config={
            "project": "p",
            "instance_id": "i",
            "database_id": "d",
            "pool_type": FixedSizePool,
            "size": 4,
            "default_timeout": 6,
            "session_labels": labels,
            "database_role": "reader",
            "max_age_minutes": 23,
        }
    )

    pool = config.provide_pool()

    assert isinstance(pool, FixedSizePool)
    assert pool.size == 4
    assert pool.default_timeout == 6
    assert pool.labels == labels
    assert pool.database_role == "reader"
    assert pool._max_age == timedelta(minutes=23)


def test_bursty_pool_uses_target_size() -> None:
    """BurstyPool should receive target_size instead of the FixedSize size key."""
    config = SpannerSyncConfig(
        connection_config={
            "project": "p",
            "instance_id": "i",
            "database_id": "d",
            "pool_type": BurstyPool,
            "target_size": 7,
        }
    )

    pool = config.provide_pool()

    assert isinstance(pool, BurstyPool)
    assert pool.target_size == 7


def test_get_database_routes_client_instance_and_database_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    """Current Google client, instance, and database settings should be forwarded."""

    class _FakeDatabase:
        def __init__(self, database_id: str, kwargs: dict[str, Any]) -> None:
            self.database_id = database_id
            self.kwargs = kwargs

    class _FakeInstance:
        def __init__(self, instance_id: str, kwargs: dict[str, Any]) -> None:
            self.instance_id = instance_id
            self.kwargs = kwargs
            self.database_calls: list[tuple[str, dict[str, Any]]] = []

        def database(self, database_id: str, **kwargs: Any) -> "_FakeDatabase":
            self.database_calls.append((database_id, kwargs))
            return _FakeDatabase(database_id, kwargs)

    class _FakeClient:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.instances: list[_FakeInstance] = []
            created_clients.append(self)

        def instance(self, instance_id: str, **kwargs: Any) -> _FakeInstance:
            instance = _FakeInstance(instance_id, kwargs)
            self.instances.append(instance)
            return instance

    created_clients: list[_FakeClient] = []
    import google.cloud.spanner_v1

    import sqlspec.adapters.spanner.config as spanner_config

    monkeypatch.setattr(google.cloud.spanner_v1, "Client", _FakeClient)
    monkeypatch.setattr(spanner_config, "Client", _FakeClient)

    client_info = object()
    query_options = object()
    directed_read_options = object()
    observability_options = object()
    default_transaction_options = object()
    client_context = object()
    client_options = {"api_endpoint": "spanner.example.test"}
    credentials = object()
    pool = cast(AbstractSessionPool, object())
    logger = object()
    encryption_config = {"kms_key_name": "projects/p/locations/l/keyRings/r/cryptoKeys/k"}

    config = SpannerSyncConfig(
        connection_config={
            "project": "p",
            "credentials": credentials,
            "client_options": client_options,
            "client_info": client_info,
            "query_options": query_options,
            "route_to_leader_enabled": False,
            "directed_read_options": directed_read_options,
            "observability_options": observability_options,
            "default_transaction_options": default_transaction_options,
            "disable_builtin_metrics": True,
            "client_context": client_context,
            "use_plain_text": False,
            "ca_certificate": "ca",
            "client_certificate": "cert",
            "client_key": "key",
            "instance_type": "omni",
            "username": "svc",
            "password": "pw",
            "emulator_host": "localhost:9010",
            "instance_id": "instance",
            "configuration_name": "regional-us-central1",
            "display_name": "Instance",
            "node_count": 1,
            "instance_labels": {"env": "test"},
            "database_id": "database",
            "logger": logger,
            "encryption_config": encryption_config,
            "database_role": "reader",
            "enable_drop_protection": True,
            "enable_interceptors_in_tests": True,
            "proto_descriptors": b"proto",
        },
        connection_instance=pool,
    )

    database = cast(_FakeDatabase, config.get_database())

    client = created_clients[0]
    assert client.kwargs == {
        "project": "p",
        "credentials": credentials,
        "client_options": client_options,
        "client_info": client_info,
        "query_options": query_options,
        "route_to_leader_enabled": False,
        "directed_read_options": directed_read_options,
        "observability_options": observability_options,
        "default_transaction_options": default_transaction_options,
        "disable_builtin_metrics": True,
        "client_context": client_context,
        "use_plain_text": False,
        "ca_certificate": "ca",
        "client_certificate": "cert",
        "client_key": "key",
        "instance_type": "omni",
        "username": "svc",
        "password": "pw",
    }
    instance = client.instances[0]
    assert instance.instance_id == "instance"
    assert instance.kwargs == {
        "configuration_name": "regional-us-central1",
        "display_name": "Instance",
        "node_count": 1,
        "labels": {"env": "test"},
        "emulator_host": "localhost:9010",
    }
    assert database.database_id == "database"
    assert database.kwargs == {
        "pool": pool,
        "logger": logger,
        "encryption_config": encryption_config,
        "database_role": "reader",
        "enable_drop_protection": True,
        "enable_interceptors_in_tests": True,
        "proto_descriptors": b"proto",
    }


def test_spanner_params_type_current_client_database_and_pool_settings() -> None:
    """Static type check coverage for modern client, database, and pool options."""
    connection_config: SpannerConnectionParams = {
        "project": "p",
        "credentials": cast("Credentials", object()),
        "client_options": {"api_endpoint": "spanner.example.test"},
        "client_info": cast("ClientInfo", object()),
        "query_options": cast("ExecuteSqlRequest.QueryOptions", object()),
        "route_to_leader_enabled": False,
        "directed_read_options": cast("DirectedReadOptions", object()),
        "observability_options": object(),
        "default_transaction_options": cast("DefaultTransactionOptions", object()),
        "disable_builtin_metrics": True,
        "client_context": {"trace": "enabled"},
        "use_plain_text": True,
        "ca_certificate": "ca",
        "client_certificate": "cert",
        "client_key": "key",
        "instance_type": "cloud",
        "instance_id": "i",
        "configuration_name": "regional-us-central1",
        "display_name": "Instance",
        "node_count": 1,
        "instance_labels": {"env": "test"},
        "database_id": "d",
        "database_role": "reader",
        "enable_drop_protection": True,
        "enable_interceptors_in_tests": True,
        "proto_descriptors": b"proto",
    }
    pool_config: SpannerPoolParams = {
        "project": "p",
        "credentials": cast("Credentials", object()),
        "client_options": {"api_endpoint": "spanner.example.test"},
        "client_info": cast("ClientInfo", object()),
        "query_options": cast("ExecuteSqlRequest.QueryOptions", object()),
        "route_to_leader_enabled": False,
        "directed_read_options": cast("DirectedReadOptions", object()),
        "observability_options": object(),
        "default_transaction_options": cast("DefaultTransactionOptions", object()),
        "disable_builtin_metrics": True,
        "client_context": {"trace": "enabled"},
        "use_plain_text": True,
        "ca_certificate": "ca",
        "client_certificate": "cert",
        "client_key": "key",
        "instance_type": "cloud",
        "instance_id": "i",
        "configuration_name": "regional-us-central1",
        "display_name": "Instance",
        "node_count": 1,
        "instance_labels": {"env": "test"},
        "database_id": "d",
        "database_role": "reader",
        "enable_drop_protection": True,
        "enable_interceptors_in_tests": True,
        "proto_descriptors": b"proto",
        "pool_type": FixedSizePool,
        "size": 4,
        "target_size": 4,
        "default_timeout": 6,
        "session_labels": {"service": "api"},
        "max_age_minutes": 23,
        "ping_interval": 300,
    }

    assert connection_config["project"] == "p"
    assert pool_config["size"] == 4


def test_provide_connection_batch_and_snapshot() -> None:
    """Ensure provide_connection selects snapshot vs transaction correctly."""
    snap_obj = object()

    class _Ctx:
        def __init__(self, val: object):
            self.val = val

        def __enter__(self):
            return self.val

        def __exit__(self, *_):
            return False

    class _Txn:
        _transaction_id = "test-txn-id"
        _mutations: tuple[object, ...] = ()
        committed = None
        rolled_back = False

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def commit(self):
            pass

        def rollback(self):
            pass

    class _Session:
        def create(self):
            pass

        def delete(self):
            pass

        def transaction(self):
            return _Txn()

    class _SessionsManager:
        def __init__(self) -> None:
            self.checked_out = 0
            self.returned = 0

        def get_session(self, _transaction_type: object) -> "_Session":
            self.checked_out += 1
            return _Session()

        def put_session(self, _session: object) -> None:
            self.returned += 1

    class _DB:
        def __init__(self) -> None:
            self.sessions_manager = _SessionsManager()

        def snapshot(self, multi_use: bool = False):
            return _Ctx(snap_obj)

    database = _DB()
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    config.get_database = lambda: database  # type: ignore[assignment]

    with config.provide_connection(transaction=True) as conn:
        assert isinstance(conn, _Txn)

    with config.provide_connection(transaction=False) as conn:
        assert conn is snap_obj

    assert database.sessions_manager.checked_out == 1
    assert database.sessions_manager.returned == 1


def test_transaction_context_commits_mutations_only_transaction() -> None:
    """Queued mutations must commit even before Spanner assigns a transaction id."""

    class _Txn:
        def __init__(self) -> None:
            self._transaction_id = None
            self._mutations = [object()]
            self.committed = None
            self.rolled_back = False
            self.commit_calls = 0
            self.rollback_calls = 0

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def commit(self):
            self.commit_calls += 1
            self.committed = object()

        def rollback(self):
            self.rollback_calls += 1

    class _Session:
        def __init__(self) -> None:
            self.txn = _Txn()

        def create(self):
            pass

        def delete(self):
            pass

        def transaction(self):
            return self.txn

    class _SessionsManager:
        def __init__(self, session: "_Session") -> None:
            self.session = session
            self.returned = 0

        def get_session(self, _transaction_type: object) -> "_Session":
            return self.session

        def put_session(self, _session: object) -> None:
            self.returned += 1

    class _DB:
        def __init__(self) -> None:
            self.session_obj = _Session()
            self.sessions_manager = _SessionsManager(self.session_obj)

    db = _DB()
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    config.get_database = lambda: db  # type: ignore[assignment]

    with config.provide_connection(transaction=True):
        pass

    assert db.session_obj.txn.commit_calls == 1
    assert db.session_obj.txn.rollback_calls == 0


def test_transaction_context_does_not_commit_empty_transaction() -> None:
    """Empty write sessions should exit cleanly without forcing a Spanner commit."""

    class _Txn:
        def __init__(self) -> None:
            self._transaction_id = None
            self._mutations: list[object] = []
            self.committed = None
            self.rolled_back = False
            self.commit_calls = 0
            self.rollback_calls = 0

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def commit(self):
            self.commit_calls += 1

        def rollback(self):
            self.rollback_calls += 1

    class _Session:
        def __init__(self) -> None:
            self.txn = _Txn()

        def create(self):
            pass

        def delete(self):
            pass

        def transaction(self):
            return self.txn

    class _SessionsManager:
        def __init__(self, session: "_Session") -> None:
            self.session = session
            self.returned = 0

        def get_session(self, _transaction_type: object) -> "_Session":
            return self.session

        def put_session(self, _session: object) -> None:
            self.returned += 1

    class _DB:
        def __init__(self) -> None:
            self.session_obj = _Session()
            self.sessions_manager = _SessionsManager(self.session_obj)

    db = _DB()
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    config.get_database = lambda: db  # type: ignore[assignment]

    with config.provide_connection(transaction=True):
        pass

    assert db.session_obj.txn.commit_calls == 0
    assert db.session_obj.txn.rollback_calls == 0


def test_provide_session_uses_batch_when_transaction_requested() -> None:
    """Driver should receive transaction connection when transaction=True."""

    class _Txn:
        _transaction_id = "test-txn-id"
        _mutations: tuple[object, ...] = ()
        committed = None
        rolled_back = False

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def commit(self):
            pass

        def rollback(self):
            pass

    class _Session:
        def create(self):
            pass

        def delete(self):
            pass

        def transaction(self):
            return _Txn()

    class _Ctx:
        def __enter__(self):
            return object()

        def __exit__(self, *_):
            return False

    class _SessionsManager:
        def get_session(self, _transaction_type: object) -> "_Session":
            return _Session()

        def put_session(self, _session: object) -> None:
            return None

    class _DB:
        def __init__(self) -> None:
            self.sessions_manager = _SessionsManager()

        def snapshot(self, multi_use: bool = False):
            return _Ctx()

    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    config.get_database = lambda: _DB()  # type: ignore[assignment]

    with config.provide_session(transaction=True) as driver:
        assert isinstance(driver.connection, _Txn)
    assert driver.connection is _CLOSED_CONNECTION


def test_provide_write_session_alias() -> None:
    """provide_write_session should always give a transaction-backed driver."""

    class _Txn:
        _transaction_id = "test-txn-id"
        _mutations: tuple[object, ...] = ()
        committed = None
        rolled_back = False

        def __enter__(self):
            return self

        def __exit__(self, *_):
            return False

        def commit(self):
            pass

        def rollback(self):
            pass

    class _Session:
        def create(self):
            pass

        def delete(self):
            pass

        def transaction(self):
            return _Txn()

    class _Ctx:
        def __enter__(self):
            return object()

        def __exit__(self, *_):
            return False

    class _SessionsManager:
        def get_session(self, _transaction_type: object) -> "_Session":
            return _Session()

        def put_session(self, _session: object) -> None:
            return None

    class _DB:
        def __init__(self) -> None:
            self.sessions_manager = _SessionsManager()

        def snapshot(self, multi_use: bool = False):
            return _Ctx()

    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    config.get_database = lambda: _DB()  # type: ignore[assignment]
    config.driver_type = _DummyDriver  # type: ignore[assignment,misc]

    with config.provide_write_session() as driver:
        assert isinstance(driver.connection, _Txn)


def test_create_connection_returns_a_releasable_checkout() -> None:
    """create_connection must return a checkout that can give its session back."""
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    sentinel = object()
    get_database_call_count = 0

    class _DB:
        def snapshot(self, multi_use: bool = False) -> object:
            return sentinel

    def _get_database() -> _DB:
        nonlocal get_database_call_count
        get_database_call_count += 1
        return _DB()

    def _unexpected_get_client() -> object:
        raise AssertionError("create_connection should delegate to get_database")

    config.get_database = _get_database  # type: ignore[assignment]
    config._get_client = _unexpected_get_client  # type: ignore[method-assign]
    config.connection_instance = object()  # type: ignore[assignment]

    assert config.create_connection() is sentinel
    assert get_database_call_count == 1

    assert config.create_connection() is sentinel
    assert get_database_call_count == 2


def test_build_connection_config_normalizes_aliases() -> None:
    """Project, instance, and database aliases should map to canonical keys."""
    cfg = build_connection_config({"project_id": "proj-1", "instance": "inst-1", "database": "db-1"})
    assert "project_id" not in cfg
    assert "instance" not in cfg
    assert "database" not in cfg
    assert cfg["project"] == "proj-1"
    assert cfg["instance_id"] == "inst-1"
    assert cfg["database_id"] == "db-1"


def test_build_connection_config_db_alias() -> None:
    """Short db alias should map to database_id."""
    cfg = build_connection_config({"project": "p", "instance_id": "i", "db": "my-db"})
    assert "db" not in cfg
    assert cfg["database_id"] == "my-db"


def test_build_connection_config_canonical_keys_override_aliases() -> None:
    """Canonical parameter names should take precedence over aliases."""
    cfg = build_connection_config({
        "project": "canonical-p",
        "project_id": "alias-p",
        "instance_id": "canonical-i",
        "instance": "alias-i",
        "database_id": "canonical-d",
        "database": "alias-d",
    })
    assert cfg["project"] == "canonical-p"
    assert cfg["instance_id"] == "canonical-i"
    assert cfg["database_id"] == "canonical-d"


def test_spanner_config_accepts_aliases() -> None:
    """SpannerSyncConfig should accept aliases and initialize the pool properly."""
    config = SpannerSyncConfig(connection_config={"project_id": "p", "instance": "inst", "database": "db"})
    assert config.connection_config["project"] == "p"
    assert config.connection_config["instance_id"] == "inst"
    assert config.connection_config["database_id"] == "db"
    pool = config.provide_pool()
    assert pool is not None


async def test_async_config_initialization_and_get_database(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify SpannerAsyncConfig initializes async pool and awaits instance.database(...)."""

    class _FakeAsyncDatabase:
        def __init__(self, database_id: str, kwargs: dict[str, Any]) -> None:
            self.database_id = database_id
            self.kwargs = kwargs
            self.closed = False

        async def close(self) -> None:
            self.closed = True

    class _FakeAsyncInstance:
        def __init__(self, instance_id: str, kwargs: dict[str, Any]) -> None:
            self.instance_id = instance_id
            self.kwargs = kwargs

        async def database(self, database_id: str, **kwargs: Any) -> _FakeAsyncDatabase:
            return _FakeAsyncDatabase(database_id, kwargs)

    class _FakeAsyncClient:
        def __init__(self, **kwargs: Any) -> None:
            self.kwargs = kwargs
            self.closed = False
            created_async_clients.append(self)

        def instance(self, instance_id: str, **kwargs: Any) -> _FakeAsyncInstance:
            return _FakeAsyncInstance(instance_id, kwargs)

        def close(self) -> None:
            self.closed = True

    created_async_clients: list[_FakeAsyncClient] = []
    monkeypatch.setattr(spanner_config, "AsyncClient", _FakeAsyncClient)

    config = SpannerAsyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    pool = await config.provide_pool()
    assert pool is not None
    database = cast("_FakeAsyncDatabase", await config.get_database())
    assert database.database_id == "d"
    assert database.kwargs["pool"] is pool

    await config.close_pool()
    assert database.closed is True
    assert created_async_clients[0].closed is True
    assert config._database is None
    assert config._client is None


async def test_async_config_provide_connection_and_sessions() -> None:
    """Verify SpannerAsyncConfig provide_connection, provide_session, provide_write_session, and provide_replica_session."""
    snap_obj = object()

    class _AsyncSnapshotCheckout:
        def __init__(self, val: object) -> None:
            self.val = val
            self.exited = False

        async def __aenter__(self) -> object:
            return self.val

        async def __aexit__(self, *_: object) -> bool:
            self.exited = True
            return False

    class _AsyncTxn:
        def __init__(self) -> None:
            self._transaction_id = b"async-txn-id"
            self._mutations: list[object] = []
            self.committed: Any = None
            self.rolled_back = False
            self.commit_calls = 0
            self.rollback_calls = 0

        async def __aenter__(self) -> Self:
            return self

        async def __aexit__(self, *_: object) -> bool:
            return False

        async def commit(self) -> None:
            self.commit_calls += 1
            self.committed = object()

        async def rollback(self) -> None:
            self.rollback_calls += 1

    class _AsyncSession:
        def __init__(self) -> None:
            self.txn = _AsyncTxn()

        def transaction(self) -> _AsyncTxn:
            return self.txn

    class _AsyncSessionsManager:
        def __init__(self) -> None:
            self.session = _AsyncSession()
            self.checked_out = 0
            self.returned = 0

        async def get_session(self, _transaction_type: object) -> _AsyncSession:
            assert _transaction_type is AsyncTransactionType.READ_WRITE
            self.checked_out += 1
            return self.session

        async def put_session(self, _session: object) -> None:
            self.returned += 1

    class _AsyncDB:
        def __init__(self) -> None:
            self.sessions_manager = _AsyncSessionsManager()
            self.snapshot_checkout = _AsyncSnapshotCheckout(snap_obj)

        def snapshot(self, multi_use: bool = False) -> _AsyncSnapshotCheckout:
            assert multi_use is True
            return self.snapshot_checkout

    database = _AsyncDB()
    config = SpannerAsyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})

    async def _get_db() -> Any:
        return database

    object.__setattr__(config, "get_database", _get_db)

    ctx = config.provide_connection(transaction=True)
    assert isinstance(ctx, SpannerAsyncConnectionContext)
    async with ctx as conn:
        assert isinstance(conn, _AsyncTxn)
    assert database.sessions_manager.session.txn.commit_calls == 1
    assert database.sessions_manager.checked_out == 1
    assert database.sessions_manager.returned == 1

    async with config.provide_replica_session() as read_driver:
        assert read_driver.connection is snap_obj
    assert read_driver.connection is _CLOSED_CONNECTION
    assert database.snapshot_checkout.exited is True

    database.sessions_manager.session.txn.committed = None
    async with config.provide_write_session() as write_driver:
        assert isinstance(write_driver.connection, _AsyncTxn)
    assert write_driver.connection is _CLOSED_CONNECTION
    assert database.sessions_manager.session.txn.commit_calls == 2


@pytest.mark.parametrize("finished_state", ["committed", "rolled_back"])
@pytest.mark.parametrize("error", [None, ValueError("application failure")])
async def test_async_connection_exit_preserves_finished_transaction(
    finished_state: str, error: Exception | None
) -> None:
    txn = SimpleNamespace(
        _transaction_id=b"transaction",
        _mutations=[],
        committed=None,
        rolled_back=False,
        commit=AsyncMock(),
        rollback=AsyncMock(),
    )
    setattr(txn, finished_state, True)
    manager = SimpleNamespace(put_session=AsyncMock())
    config = SpannerAsyncConfig()
    object.__setattr__(config, "get_database", AsyncMock(return_value=SimpleNamespace(sessions_manager=manager)))
    context = config.provide_connection(transaction=True)
    context._session = object()
    context._connection = txn
    await context.__aexit__(type(error) if error else None, error, None)
    txn.commit.assert_not_awaited()
    txn.rollback.assert_not_awaited()
    manager.put_session.assert_awaited_once()


async def test_async_connection_context_mutations_empty_rollback_and_aenter_failure() -> None:
    """Verify SpannerAsyncConnectionContext handles mutations-only, empty, exception rollback, and __aenter__ failure."""

    class _AsyncTxn:
        def __init__(
            self, *, txn_id: bytes | None = None, mutations: list[object] | None = None, fail_enter: bool = False
        ) -> None:
            self._transaction_id = txn_id
            self._mutations = mutations if mutations is not None else []
            self.fail_enter = fail_enter
            self.committed: Any = None
            self.rolled_back = False
            self.commit_calls = 0
            self.rollback_calls = 0

        async def __aenter__(self) -> Self:
            if self.fail_enter:
                msg = "Failed entering transaction"
                raise RuntimeError(msg)
            return self

        async def __aexit__(self, *_: object) -> bool:
            return False

        async def commit(self) -> None:
            self.commit_calls += 1
            self.committed = object()

        async def rollback(self) -> None:
            self.rollback_calls += 1

    class _AsyncSession:
        def __init__(self, txn: _AsyncTxn) -> None:
            self.txn = txn

        def transaction(self) -> _AsyncTxn:
            return self.txn

    class _AsyncSessionsManager:
        def __init__(self, session: _AsyncSession) -> None:
            self.session = session
            self.returned = 0

        async def get_session(self, _transaction_type: object) -> _AsyncSession:
            return self.session

        async def put_session(self, _session: object) -> None:
            self.returned += 1

    class _AsyncDB:
        def __init__(self, txn: _AsyncTxn) -> None:
            self.txn = txn
            self.sessions_manager = _AsyncSessionsManager(_AsyncSession(txn))

    config = SpannerAsyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})

    mutations_db = _AsyncDB(_AsyncTxn(txn_id=None, mutations=[object()]))
    object.__setattr__(config, "get_database", AsyncMock(return_value=mutations_db))
    async with config.provide_connection(transaction=True):
        pass
    assert mutations_db.txn.commit_calls == 1
    assert mutations_db.txn.rollback_calls == 0
    assert mutations_db.sessions_manager.returned == 1

    empty_db = _AsyncDB(_AsyncTxn(txn_id=None, mutations=[]))
    object.__setattr__(config, "get_database", AsyncMock(return_value=empty_db))
    async with config.provide_connection(transaction=True):
        pass
    assert empty_db.txn.commit_calls == 0
    assert empty_db.txn.rollback_calls == 0
    assert empty_db.sessions_manager.returned == 1

    rollback_db = _AsyncDB(_AsyncTxn(txn_id=b"active-txn", mutations=[]))
    object.__setattr__(config, "get_database", AsyncMock(return_value=rollback_db))
    with pytest.raises(ValueError, match="boom"):
        async with config.provide_connection(transaction=True):
            msg = "boom"
            raise ValueError(msg)
    assert rollback_db.txn.commit_calls == 0
    assert rollback_db.txn.rollback_calls == 1
    assert rollback_db.sessions_manager.returned == 1

    fail_enter_db = _AsyncDB(_AsyncTxn(fail_enter=True))
    object.__setattr__(config, "get_database", AsyncMock(return_value=fail_enter_db))
    with pytest.raises(RuntimeError, match="Failed entering transaction"):
        async with config.provide_connection(transaction=True):
            pass
    assert fail_enter_db.sessions_manager.returned == 1


def _make_aborted(message: str) -> api_exceptions.Aborted:
    aborted_cls = cast("Any", api_exceptions.Aborted)
    return cast("api_exceptions.Aborted", aborted_cls(message))


def test_sync_run_in_transaction_unwraps_deadlock_error_and_retries() -> None:
    """SpannerSyncConfig.run_in_transaction and SpannerSyncDriver.run_in_transaction should unwrap DeadlockError."""

    class _SyncDB:
        def __init__(self, max_attempts: int = 2) -> None:
            self.max_attempts = max_attempts
            self.attempts = 0

        def run_in_transaction(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
            last_aborted: api_exceptions.Aborted | None = None
            for _ in range(self.max_attempts):
                self.attempts += 1
                try:
                    return fn(object(), *args, **kwargs)
                except api_exceptions.Aborted as exc:
                    last_aborted = exc
            assert last_aborted is not None
            raise last_aborted

    db = _SyncDB(max_attempts=2)
    config = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
    object.__setattr__(config, "get_database", lambda: cast("Any", db))

    call_count = 0

    def _work(driver: SpannerSyncDriver, value: int) -> int:
        nonlocal call_count
        call_count += 1
        assert isinstance(driver, SpannerSyncDriver)
        if call_count == 1:
            aborted = _make_aborted("Transaction aborted")
            err = DeadlockError("Transaction aborted")
            err.__cause__ = aborted
            raise err
        return value * 2

    assert config.run_in_transaction(_work, 21) == 42
    assert db.attempts == 2

    db_exhausted = _SyncDB(max_attempts=2)
    object.__setattr__(config, "get_database", lambda: cast("Any", db_exhausted))

    def _always_abort(_driver: SpannerSyncDriver) -> None:
        aborted = _make_aborted("Always aborted")
        err = DeadlockError("Always aborted")
        err.__cause__ = aborted
        raise err

    with pytest.raises(DeadlockError, match="Always aborted"):
        config.run_in_transaction(_always_abort)
    assert db_exhausted.attempts == 2

    db_driver = _SyncDB(max_attempts=2)
    sync_driver = SpannerSyncDriver(
        connection=cast("Any", SimpleNamespace(_session=SimpleNamespace(_database=db_driver))),
        statement_config=default_statement_config,
    )
    driver_calls = 0

    def _driver_work(txn_driver: SpannerSyncDriver) -> str:
        nonlocal driver_calls
        driver_calls += 1
        assert isinstance(txn_driver, SpannerSyncDriver)
        if driver_calls == 1:
            aborted = _make_aborted("Driver abort")
            err = DeadlockError("Driver abort")
            err.__cause__ = aborted
            raise err
        return "committed"

    assert sync_driver.run_in_transaction(_driver_work) == "committed"
    assert db_driver.attempts == 2


async def test_async_run_in_transaction_unwraps_deadlock_error_and_retries() -> None:
    """SpannerAsyncConfig.run_in_transaction and SpannerAsyncDriver.run_in_transaction should unwrap DeadlockError."""

    class _AsyncDB:
        def __init__(self, max_attempts: int = 2) -> None:
            self.max_attempts = max_attempts
            self.attempts = 0

        async def run_in_transaction(self, fn: Any, *args: Any, **kwargs: Any) -> Any:
            last_aborted: api_exceptions.Aborted | None = None
            for _ in range(self.max_attempts):
                self.attempts += 1
                try:
                    return await fn(object(), *args, **kwargs)
                except api_exceptions.Aborted as exc:
                    last_aborted = exc
            assert last_aborted is not None
            raise last_aborted

    db = _AsyncDB(max_attempts=2)
    config = SpannerAsyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})

    async def _get_db() -> Any:
        return db

    object.__setattr__(config, "get_database", _get_db)

    call_count = 0

    async def _work(driver: SpannerAsyncDriver, value: int) -> int:
        nonlocal call_count
        call_count += 1
        assert isinstance(driver, SpannerAsyncDriver)
        if call_count == 1:
            aborted = _make_aborted("Async transaction aborted")
            err = DeadlockError("Async transaction aborted")
            err.__cause__ = aborted
            raise err
        return value + 10

    assert await config.run_in_transaction(_work, 32) == 42
    assert db.attempts == 2

    db_exhausted = _AsyncDB(max_attempts=2)

    async def _get_exhausted_db() -> Any:
        return db_exhausted

    object.__setattr__(config, "get_database", _get_exhausted_db)

    async def _always_abort(_driver: SpannerAsyncDriver) -> None:
        aborted = _make_aborted("Async always aborted")
        err = DeadlockError("Async always aborted")
        err.__cause__ = aborted
        raise err

    with pytest.raises(DeadlockError, match="Async always aborted"):
        await config.run_in_transaction(_always_abort)
    assert db_exhausted.attempts == 2

    db_driver = _AsyncDB(max_attempts=2)
    async_driver = SpannerAsyncDriver(
        connection=cast("Any", SimpleNamespace(_session=SimpleNamespace(_database=db_driver))),
        statement_config=default_statement_config,
    )
    driver_calls = 0

    async def _driver_work(txn_driver: SpannerAsyncDriver) -> str:
        nonlocal driver_calls
        driver_calls += 1
        assert isinstance(txn_driver, SpannerAsyncDriver)
        if driver_calls == 1:
            aborted = _make_aborted("Async driver abort")
            err = DeadlockError("Async driver abort")
            err.__cause__ = aborted
            raise err
        return "async-committed"

    assert await async_driver.run_in_transaction(_driver_work) == "async-committed"
    assert db_driver.attempts == 2


def test_sync_pinging_and_transaction_pinging_pool_defaults() -> None:
    """PingingPool and TransactionPingingPool should default ping_interval to 1800s."""
    pinging_config = SpannerSyncConfig(
        connection_config={"project": "p", "instance_id": "i", "database_id": "d", "pool_type": PingingPool, "size": 5}
    )
    pinging_pool = pinging_config.provide_pool()
    assert isinstance(pinging_pool, PingingPool)
    assert pinging_pool.size == 5
    assert cast("Any", pinging_pool)._delta == timedelta(seconds=1800)

    txn_pinging_config = SpannerSyncConfig(
        connection_config={
            "project": "p",
            "instance_id": "i",
            "database_id": "d",
            "pool_type": TransactionPingingPool,
            "size": 8,
            "ping_interval": 900,
        }
    )
    txn_pinging_pool = txn_pinging_config.provide_pool()
    assert isinstance(txn_pinging_pool, TransactionPingingPool)
    assert txn_pinging_pool.size == 8
    assert cast("Any", txn_pinging_pool)._delta == timedelta(seconds=900)


async def test_async_config_pool_types() -> None:
    """SpannerAsyncConfig defaults to an async FixedSizePool and configures each async pool class."""
    connection = {"project": "p", "instance_id": "i", "database_id": "d"}
    default_pool = await SpannerAsyncConfig(connection_config=dict(connection)).provide_pool()
    assert isinstance(default_pool, AsyncFixedSizePool)
    assert default_pool.size == 10

    fixed_pool = await SpannerAsyncConfig(
        connection_config={**connection, "pool_type": AsyncFixedSizePool, "size": 6, "max_age_minutes": 30}
    ).provide_pool()
    assert isinstance(fixed_pool, AsyncFixedSizePool)
    assert fixed_pool.size == 6
    assert fixed_pool._max_age == timedelta(minutes=30)

    bursty_pool = await SpannerAsyncConfig(
        connection_config={**connection, "pool_type": AsyncBurstyPool, "target_size": 7}
    ).provide_pool()
    assert isinstance(bursty_pool, AsyncBurstyPool)
    assert bursty_pool.target_size == 7

    pinging_pool = await SpannerAsyncConfig(
        connection_config={**connection, "pool_type": AsyncPingingPool, "size": 4}
    ).provide_pool()
    assert isinstance(pinging_pool, AsyncPingingPool)
    assert pinging_pool.size == 4
    assert cast("Any", pinging_pool)._delta == timedelta(seconds=1800)

    txn_pinging_pool = await SpannerAsyncConfig(
        connection_config={**connection, "pool_type": AsyncTransactionPingingPool, "size": 3, "ping_interval": 600}
    ).provide_pool()
    assert isinstance(txn_pinging_pool, AsyncTransactionPingingPool)
    assert txn_pinging_pool.size == 3
    assert cast("Any", txn_pinging_pool)._delta == timedelta(seconds=600)


async def test_pool_type_from_other_variant_is_rejected() -> None:
    """Each config rejects a session pool class built for the other sync/async variant."""
    connection = {"project": "p", "instance_id": "i", "database_id": "d"}
    with pytest.raises(ImproperConfigurationError, match="SpannerAsyncConfig requires an async session pool"):
        await SpannerAsyncConfig(connection_config={**connection, "pool_type": FixedSizePool}).provide_pool()
    with pytest.raises(ImproperConfigurationError, match="SpannerSyncConfig requires a sync session pool"):
        SpannerSyncConfig(connection_config={**connection, "pool_type": AsyncFixedSizePool}).provide_pool()


@pytest.mark.parametrize("is_async", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("raw", [False, True], ids=["session", "connection"])
@pytest.mark.parametrize("replicas", [False, True])
async def test_strict_replica_scope_preserves_native_spanner_snapshot(
    is_async: bool, raw: bool, replicas: bool
) -> None:
    from sqlspec.utils.routing import RoutingContext

    checkout = _hook_checkout(is_async, Mock(return_value=None), replicas=replicas)
    config = checkout.config
    provider = config.provide_replica_connection if raw else config.provide_replica_session
    with RoutingContext.replica():
        if is_async:
            async with provider(exact_staleness=timedelta(seconds=3)) as value:
                assert (value if raw else value.connection) is checkout.connection
        else:
            with provider(exact_staleness=timedelta(seconds=3)) as value:
                assert (value if raw else value.connection) is checkout.connection
    database = await config.get_database() if is_async else config.get_database()
    database.snapshot.assert_called_once_with(multi_use=True, exact_staleness=timedelta(seconds=3))
    snapshot_exit = checkout.snapshot.__aexit__ if is_async else checkout.snapshot.__exit__
    _assert_sdk_call(snapshot_exit, None, None, None)
    checkout.manager.get_session.assert_not_called()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("multiplexed", [False, True], ids=["standard-session", "multiplexed-session"])
@pytest.mark.parametrize("rollback_fails", [False, True], ids=["rollback-ok", "rollback-fails"])
async def test_spanner_connection_context_evicts_non_multiplexed_session_on_failed_rollback(
    asynchronous: bool, multiplexed: bool, rollback_fails: bool
) -> None:
    """Failed transaction rollback skips put_session and deletes only non-multiplexed sessions."""
    session = MagicMock(is_multiplexed=multiplexed)
    txn = MagicMock(_transaction_id=b"t-1", _mutations=[], committed=None, rolled_back=False)
    manager = MagicMock()

    if asynchronous:
        txn.__aenter__ = AsyncMock(return_value=txn)
        txn.rollback = AsyncMock(side_effect=OSError("spanner transport broken") if rollback_fails else None)
        session.delete = AsyncMock()
        session.transaction.return_value = txn
        manager.get_session = AsyncMock(return_value=session)
        manager.put_session = AsyncMock()
        database = SimpleNamespace(sessions_manager=manager)
        async_cfg = SpannerAsyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})

        async def _get_db() -> Any:
            return database

        object.__setattr__(async_cfg, "get_database", _get_db)
        with pytest.raises(ValueError, match="spanner body failed"):
            async with async_cfg.provide_connection(transaction=True):
                raise ValueError("spanner body failed")
        if rollback_fails:
            manager.put_session.assert_not_awaited()
            if multiplexed:
                session.delete.assert_not_awaited()
            else:
                session.delete.assert_awaited_once_with()
        else:
            manager.put_session.assert_awaited_once_with(session)
            session.delete.assert_not_awaited()
    else:
        txn.__enter__.return_value = txn
        txn.rollback = MagicMock(side_effect=OSError("spanner transport broken") if rollback_fails else None)
        session.delete = MagicMock()
        session.transaction.return_value = txn
        manager.get_session.return_value = session
        database = SimpleNamespace(sessions_manager=manager)
        sync_cfg = SpannerSyncConfig(connection_config={"project": "p", "instance_id": "i", "database_id": "d"})
        object.__setattr__(sync_cfg, "get_database", lambda: database)
        with pytest.raises(ValueError, match="spanner body failed"):
            with sync_cfg.provide_connection(transaction=True):
                raise ValueError("spanner body failed")
        if rollback_fails:
            manager.put_session.assert_not_called()
            if multiplexed:
                session.delete.assert_not_called()
            else:
                session.delete.assert_called_once_with()
        else:
            manager.put_session.assert_called_once_with(session)
            session.delete.assert_not_called()


async def test_async_connection_context_awaits_async_on_connection_create_hook() -> None:
    """SpannerAsyncConnectionContext awaits coroutine functions registered as on_connection_create."""
    seen: list[Any] = []
    wrapped = object()

    async def _hook(conn: Any) -> Any:
        seen.append(conn)
        return wrapped

    raw_snapshot = object()

    class _SnapshotCtx:
        async def __aenter__(self) -> Any:
            return raw_snapshot

        async def __aexit__(self, *_: Any) -> None:
            return None

    database = SimpleNamespace(snapshot=lambda **_kwargs: _SnapshotCtx())
    config = SpannerAsyncConfig(
        connection_config={"project": "p", "instance_id": "i", "database_id": "d"},
        driver_features={"on_connection_create": _hook},
    )

    async def _get_db() -> Any:
        return database

    object.__setattr__(config, "get_database", _get_db)
    async with config.provide_connection(transaction=False) as conn:
        assert conn is wrapped
    assert seen == [raw_snapshot]


@pytest.mark.parametrize("config_type", [SpannerSyncConfig, SpannerAsyncConfig], ids=["sync", "async"])
@pytest.mark.parametrize(
    ("overrides", "expected_key", "expected_value"),
    [
        pytest.param({"project_id": "new-proj"}, "project", "new-proj", id="project-id"),
        pytest.param({"instance": "new-inst"}, "instance_id", "new-inst", id="instance"),
        pytest.param({"database": "new-db"}, "database_id", "new-db", id="database"),
        pytest.param({"db": "short-db"}, "database_id", "short-db", id="db"),
    ],
)
def test_spanner_derive_pool_maps_alias_overrides_to_canonical_keys(
    config_type: type[SpannerSyncConfig | SpannerAsyncConfig],
    overrides: dict[str, Any],
    expected_key: str,
    expected_value: str,
) -> None:
    """derive_pool clears inherited canonical keys and normalizes alias overrides."""
    base = config_type(connection_config={"project": "old-proj", "instance_id": "old-inst", "database_id": "old-db"})
    derived = base.derive_pool(connection_config_overrides=overrides)
    assert derived.connection_config[expected_key] == expected_value


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
def test_spanner_emulator_host_wires_anonymous_credentials_and_api_endpoint(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """When SPANNER_EMULATOR_HOST is unset, emulator_host wires AnonymousCredentials and api_endpoint."""
    from google.auth.credentials import AnonymousCredentials

    captured: dict[str, Any] = {}

    class _FakeClient:
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

    monkeypatch.delenv("SPANNER_EMULATOR_HOST", raising=False)
    monkeypatch.setattr(spanner_config, "AsyncClient" if asynchronous else "Client", _FakeClient)
    config_cls = SpannerAsyncConfig if asynchronous else SpannerSyncConfig
    config = config_cls(
        connection_config={"project": "p", "instance_id": "i", "database_id": "d", "emulator_host": "localhost:9010"}
    )
    config._get_client()  # pyright: ignore[reportPrivateUsage]
    assert isinstance(captured["credentials"], AnonymousCredentials)
    assert captured["client_options"] == {"api_endpoint": "localhost:9010"}


@pytest.mark.parametrize(
    ("conn_cfg", "expected_msg"),
    [
        pytest.param(
            {"project": "p", "instance_id": "i", "database_id": "d", "max_sessions": 5, "size": 10},
            "max_sessions",
            id="max-sessions-with-size",
        ),
        pytest.param(
            {"project": "p", "instance_id": "i", "database_id": "d", "pool_type": BurstyPool, "max_sessions": 5},
            "BurstyPool",
            id="max-sessions-with-bursty-pool",
        ),
        pytest.param(
            {"project": "p", "instance_id": "i", "database_id": "d", "instance_type": "invalid"},
            "instance_type",
            id="invalid-instance-type",
        ),
        pytest.param(
            {"project": "p", "instance_id": "i", "database_id": "d", "instance_type": "omni"},
            "experimental_host",
            id="omni-missing-endpoint",
        ),
        pytest.param(
            {"project": "p", "instance_id": "i", "database_id": "d", "username": "svc", "password": "pw"},
            "instance_type='omni'",
            id="creds-without-omni",
        ),
        pytest.param(
            {
                "project": "p",
                "instance_id": "i",
                "database_id": "d",
                "instance_type": "omni",
                "experimental_host": "localhost:9010",
                "username": "svc",
            },
            "both username and password",
            id="omni-unpaired-username",
        ),
        pytest.param(
            {"project": "p", "instance_id": "i", "database_id": "d", "node_count": 2, "processing_units": 1000},
            "node_count and processing_units",
            id="mismatched-node-count-and-pu",
        ),
    ],
)
def test_spanner_rejects_invalid_max_sessions_and_omni_rules(conn_cfg: dict[str, Any], expected_msg: str) -> None:
    """_prepare_settings rejects invalid max_sessions, Omni, credential, and sizing combinations."""
    with pytest.raises(ImproperConfigurationError, match=expected_msg):
        SpannerSyncConfig(connection_config=conn_cfg)


def test_spanner_accepts_experimental_host_with_creds_and_matching_pu() -> None:
    """experimental_host implies omni, accepts paired creds, and accepts matching node_count/processing_units."""
    cfg = SpannerSyncConfig(
        connection_config={
            "project": "p",
            "instance_id": "i",
            "database_id": "d",
            "experimental_host": "localhost:9010",
            "username": "svc",
            "password": "pw",
            "node_count": 2,
            "processing_units": 2000,
        }
    )
    assert cfg.connection_config["processing_units"] == 2000


def test_spanner_docstrings_note_ping_interval_and_experimental_host_deprecation() -> None:
    """Spanner TypedDict docstrings document SQLSpec ping_interval default and experimental_host deprecation."""
    from pathlib import Path

    source = Path(spanner_config.__file__).read_text(encoding="utf-8")
    assert "SQLSpec defaults to ``1800``; upstream defaults to ``3000``" in source
    assert "Deprecated in ``google-cloud-spanner`` 3.72.3" in source
