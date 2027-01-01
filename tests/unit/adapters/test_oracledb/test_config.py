"""OracleDB configuration tests covering driver kwargs and typed options."""

import asyncio
import io
import os
import ssl
import zipfile
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime, timedelta
from inspect import isawaitable
from pathlib import Path
from ssl import TLSVersion
from types import SimpleNamespace
from typing import Any, NotRequired, cast, get_args, get_origin, get_type_hints
from unittest.mock import AsyncMock, MagicMock, Mock, call

import oracledb
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID
from oracledb import AuthMode, InterfaceError, PoolGetMode, Purity, TransactionPriority
from oracledb import Error as NativeOracleError

from sqlspec.adapters.oracledb import (
    OracleEndpoint,
    OracleSessionContextConfig,
    OracleTopologyConfig,
    build_connection_config,
    build_session_checkout_plsql,
    build_session_release_plsql,
)
from sqlspec.adapters.oracledb import config as oracle_config_module
from sqlspec.adapters.oracledb import core as oracle_core_module
from sqlspec.adapters.oracledb.config import (
    OracleAsyncConfig,
    OracleConnectionParams,
    OracleDriverFeatures,
    OraclePoolParams,
    OracleSyncConfig,
)
from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig
from sqlspec.driver._common import _CLOSED_CONNECTION
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, OperationalError, SQLSpecError
from sqlspec.utils.tenant import TenantContext


class _StubConnection:
    version = "23.5.0.0.0"


def _unwrap_not_required(annotation: object) -> object:
    assert get_origin(annotation) is NotRequired
    return get_args(annotation)[0]


def _oracle_config_hints(typeddict: type[object]) -> dict[str, object]:
    globalns = dict(vars(oracle_config_module))
    globalns.update({
        "AuthMode": AuthMode,
        "Awaitable": Awaitable,
        "Callable": Callable,
        "PoolGetMode": PoolGetMode,
        "Purity": Purity,
        "TLSVersion": TLSVersion,
    })
    return get_type_hints(typeddict, globalns=globalns, localns=globalns, include_extras=True)


def _stub_sync_connection_setup(monkeypatch: pytest.MonkeyPatch, calls: list[str]) -> None:
    monkeypatch.setattr(oracle_config_module, "register_numpy_handlers", lambda _connection: calls.append("numpy"))
    monkeypatch.setattr(oracle_config_module, "register_json_handlers", lambda _connection: calls.append("json"))
    monkeypatch.setattr(oracle_config_module, "register_uuid_handlers", lambda _connection: calls.append("uuid"))


async def _create_standalone_oracle_connection(config: OracleSyncConfig | OracleAsyncConfig) -> object:
    result = config.create_connection()
    return await result if isawaitable(result) else result


def test_oracle_connection_params_expose_current_driver_options() -> None:
    """Connection params should mirror current python-oracledb connection knobs."""
    annotations = _oracle_config_hints(OracleConnectionParams)

    expected_options = {
        "access_token",
        "appcontext",
        "cclass",
        "connection_id_prefix",
        "debug_jdwp",
        "disable_oob",
        "driver_name",
        "events",
        "expire_time",
        "extra",
        "extra_auth_params",
        "externalauth",
        "handle",
        "https_proxy",
        "https_proxy_port",
        "instance_name",
        "machine",
        "matchanytag",
        "mode",
        "newpassword",
        "on_connect_callback",
        "osuser",
        "pool_boundary",
        "pool_name",
        "program",
        "protocol",
        "proxy_user",
        "purity",
        "sdu",
        "server_type",
        "shardingkey",
        "ssl_context",
        "ssl_server_cert_dn",
        "ssl_server_dn_match",
        "ssl_version",
        "stmtcachesize",
        "supershardingkey",
        "tag",
        "terminal",
        "thick_mode_dsn_passthrough",
        "tns_alias",
        "use_sni",
        "use_tcp_fast_open",
        "wallet_password",
    }

    assert expected_options <= annotations.keys()


def test_oracle_pool_params_expose_current_pool_options_and_remove_threaded() -> None:
    """Pool params should include current pool options without stale ``threaded``."""
    annotations = _oracle_config_hints(OraclePoolParams)

    assert {
        "connectiontype",
        "getmode",
        "homogeneous",
        "max_lifetime_session",
        "max_sessions_per_shard",
        "on_connect_callback",
        "ping_timeout",
        "pool_alias",
        "pool_class",
        "soda_metadata_cache",
        "wait_timeout",
    } <= annotations.keys()
    assert "threaded" not in annotations


def test_oracle_config_finite_options_use_literals_and_driver_enums() -> None:
    """Finite Oracle settings should be typed more narrowly than plain ``str`` or ``Any``."""
    connection_hints = _oracle_config_hints(OracleConnectionParams)
    pool_hints = _oracle_config_hints(OraclePoolParams)
    driver_feature_hints = _oracle_config_hints(OracleDriverFeatures)

    assert set(get_args(_unwrap_not_required(connection_hints["protocol"]))) == {"tcp", "tcps"}
    assert set(get_args(_unwrap_not_required(connection_hints["server_type"]))) == {"dedicated", "pooled", "shared"}
    assert _unwrap_not_required(connection_hints["mode"]) is AuthMode
    assert _unwrap_not_required(connection_hints["purity"]) is Purity
    assert _unwrap_not_required(pool_hints["getmode"]) is PoolGetMode
    assert set(get_args(_unwrap_not_required(driver_feature_hints["vector_return_format"]))) == {
        "array",
        "list",
        "numpy",
    }
    assert set(get_args(_unwrap_not_required(driver_feature_hints["events_backend"]))) == {
        "aq",
        "poll_queue",
        "txeventq",
    }


def test_oracle_sync_create_pool_merges_extra_and_drops_stale_threaded(monkeypatch: pytest.MonkeyPatch) -> None:
    """``extra`` should merge as kwargs, while stale ``threaded`` should not reach python-oracledb."""
    seen_kwargs: dict[str, object] = {}

    def fake_create_pool(**kwargs: object) -> object:
        seen_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", fake_create_pool)
    config = OracleSyncConfig(
        connection_config={"threaded": True, "user": "scott", "extra": {"pool_alias": "sqlspec-main", "use_sni": True}}
    )

    config._create_pool()  # pyright: ignore[reportPrivateUsage]

    assert seen_kwargs["user"] == "scott"
    assert seen_kwargs["pool_alias"] == "sqlspec-main"
    assert seen_kwargs["use_sni"] is True
    assert "extra" not in seen_kwargs
    assert "threaded" not in seen_kwargs


def test_oracle_sync_minimal_pool_omits_tuning_kwargs(monkeypatch: pytest.MonkeyPatch) -> None:
    """Minimal pool config should not inject statement-cache or fetch tuning keys."""
    seen_kwargs: dict[str, object] = {}

    def fake_create_pool(**kwargs: object) -> object:
        seen_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", fake_create_pool)

    OracleSyncConfig(connection_config={"user": "scott"})._create_pool()  # pyright: ignore[reportPrivateUsage]

    assert seen_kwargs["user"] == "scott"
    assert callable(seen_kwargs["session_callback"])
    assert "stmtcachesize" not in seen_kwargs
    assert "arraysize" not in seen_kwargs
    assert "prefetchrows" not in seen_kwargs


def test_oracle_sync_connection_config_session_callback_is_preserved(monkeypatch: pytest.MonkeyPatch) -> None:
    """Native pool ``session_callback`` should run in addition to SQLSpec setup."""
    calls: list[str] = []
    _stub_sync_connection_setup(monkeypatch, calls)

    def session_callback(_connection: object, _tag: str) -> None:
        calls.append("session_callback")

    def on_connection_create(_connection: object, _tag: str) -> None:
        calls.append("on_connection_create")

    config = OracleSyncConfig(
        connection_config={"session_callback": session_callback},
        driver_features={"on_connection_create": on_connection_create},
    )

    config._init_connection(cast(Any, _StubConnection()), "analytics")  # pyright: ignore[reportPrivateUsage]

    assert calls == ["numpy", "json", "uuid", "session_callback", "on_connection_create"]


async def test_oracle_async_connection_config_session_callback_is_preserved(monkeypatch: pytest.MonkeyPatch) -> None:
    """Async native pool ``session_callback`` should be awaited when it returns an awaitable."""
    calls: list[str] = []
    _stub_sync_connection_setup(monkeypatch, calls)

    async def session_callback(_connection: object, _tag: str) -> None:
        calls.append("session_callback")

    async def on_connection_create(_connection: object, _tag: str) -> None:
        calls.append("on_connection_create")

    config = OracleAsyncConfig(
        connection_config={"session_callback": session_callback},
        driver_features={"on_connection_create": on_connection_create},
    )

    await config._init_connection(cast(Any, _StubConnection()), "analytics")  # pyright: ignore[reportPrivateUsage]

    assert calls == ["numpy", "json", "uuid", "session_callback", "on_connection_create"]


def test_build_connection_config_normalizes_aliases() -> None:
    """build_connection_config should normalize url, connection_string, and username."""
    from_url = build_connection_config({"url": "localhost/orclpdb1", "username": "scott"})
    assert from_url == {"dsn": "localhost/orclpdb1", "user": "scott"}

    from_conn_str = build_connection_config({"connection_string": "localhost/orclpdb1"})
    assert from_conn_str == {"dsn": "localhost/orclpdb1"}


def test_oracle_config_normalizes_aliases() -> None:
    """Oracle configs should normalize url, connection_string, and username to dsn and user."""
    sync_config = OracleSyncConfig(connection_config={"url": "localhost/orclpdb1", "username": "scott"})
    assert sync_config.connection_config["dsn"] == "localhost/orclpdb1"
    assert sync_config.connection_config["user"] == "scott"
    assert "url" not in sync_config.connection_config
    assert "username" not in sync_config.connection_config

    async_config = OracleAsyncConfig(connection_config={"connection_string": "localhost/orclpdb1", "username": "scott"})
    assert async_config.connection_config["dsn"] == "localhost/orclpdb1"
    assert async_config.connection_config["user"] == "scott"
    assert "connection_string" not in async_config.connection_config
    assert "username" not in async_config.connection_config


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_pool_close_preserves_native_borrowed_connection_guard(asynchronous: bool) -> None:
    pool = Mock()
    close = AsyncMock if asynchronous else Mock
    pool.close = close(side_effect=RuntimeError("connections remain checked out"))
    config = OracleAsyncConfig(connection_instance=pool) if asynchronous else OracleSyncConfig(connection_instance=pool)

    with pytest.raises(RuntimeError, match="checked out"):
        result = config._close_pool()
        if isawaitable(result):
            await result

    pool.close.assert_called_once_with()
    assert config.connection_instance is pool


@pytest.mark.parametrize("options", [{"thick_mode": True}, {"lib_dir": "/oracle/lib"}, {"soda_metadata_cache": True}])
@pytest.mark.parametrize("thin_mode", [False, True])
def test_sync_pool_initializes_requested_thick_mode(
    options: dict[str, Any], thin_mode: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    initialize = Mock()
    create_pool = Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "init_oracle_client", initialize)
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: thin_mode)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", create_pool)
    config = OracleSyncConfig(connection_config={**options, "config_dir": "/oracle/config"})

    assert config._create_pool() is create_pool.return_value

    expected = {"config_dir": "/oracle/config"}
    if "lib_dir" in options:
        expected["lib_dir"] = options["lib_dir"]
    assert initialize.call_args_list == ([call(**expected)] if thin_mode else [])
    assert create_pool.call_args.kwargs == {
        **{key: value for key, value in options.items() if key not in {"thick_mode", "lib_dir"}},
        "session_callback": config._init_connection,
    }


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_explicit_thin_mode_is_consumed(asynchronous: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    initialize = Mock()
    create_pool = Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "init_oracle_client", initialize)
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(
        oracle_config_module.oracledb, "create_pool_async" if asynchronous else "create_pool", create_pool
    )
    config_type = OracleAsyncConfig if asynchronous else OracleSyncConfig
    config = config_type(connection_config={"thick_mode": False})
    result = config._create_pool()
    result = await result if isawaitable(result) else result

    assert result is create_pool.return_value
    initialize.assert_not_called()
    assert create_pool.call_args.kwargs == {"session_callback": config._init_connection}


@pytest.mark.parametrize("options", [{"thick_mode": True}, {"lib_dir": "/oracle/lib"}])
async def test_async_pool_rejects_thick_mode(options: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> None:
    initialize = Mock()
    create_pool = Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "init_oracle_client", initialize)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool_async", create_pool)
    config = OracleAsyncConfig(connection_config=options)

    with pytest.raises(ImproperConfigurationError, match="only supports Thin mode"):
        await config._create_pool()

    initialize.assert_not_called()
    create_pool.assert_not_called()


async def test_async_soda_option_rejects_thick_mode_option(monkeypatch: pytest.MonkeyPatch) -> None:
    initialize = Mock()
    create_pool = Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "init_oracle_client", initialize)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool_async", create_pool)
    config = OracleAsyncConfig(connection_config={"soda_metadata_cache": True})

    with pytest.raises(ImproperConfigurationError, match="only supports Thin mode"):
        await config._create_pool()

    initialize.assert_not_called()
    create_pool.assert_not_called()


def test_sync_create_connection_unpooled(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_connection creates an unpooled standalone connection without instantiating a pool."""
    connect_mock = Mock()
    create_pool_mock = Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "connect", connect_mock)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", create_pool_mock)
    config = OracleSyncConfig(connection_config={"user": "scott", "password": "tiger", "dsn": "localhost/xe"})
    conn = config.create_connection()
    assert conn is connect_mock.return_value
    connect_mock.return_value.close.assert_not_called()
    create_pool_mock.assert_not_called()
    assert config.connection_instance is None


async def test_async_create_connection_unpooled(monkeypatch: pytest.MonkeyPatch) -> None:
    """create_connection creates an unpooled standalone async connection without instantiating a pool."""
    connect_mock = AsyncMock()
    create_pool_mock = AsyncMock()
    monkeypatch.setattr(oracle_config_module.oracledb, "connect_async", connect_mock)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool_async", create_pool_mock)
    config = OracleAsyncConfig(connection_config={"user": "scott", "password": "tiger", "dsn": "localhost/xe"})
    conn = await config.create_connection()
    assert conn is connect_mock.return_value
    connect_mock.return_value.close.assert_not_called()
    create_pool_mock.assert_not_called()
    assert config.connection_instance is None


@pytest.mark.parametrize("is_async", [False, True])
@pytest.mark.parametrize("hook_kind", ["on_connection_create", "session_callback"])
@pytest.mark.parametrize("cancelled", [False, True])
@pytest.mark.parametrize("cleanup_failure", [None, OSError("close failed"), asyncio.CancelledError("close cancelled")])
async def test_standalone_connection_setup_failure_closes_owned_connection(
    is_async: bool,
    hook_kind: str,
    cancelled: bool,
    cleanup_failure: BaseException | None,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Configured setup failures close new SDK connections without replacing the primary error."""
    failure = asyncio.CancelledError("setup cancelled") if cancelled else RuntimeError("setup failed")
    close = AsyncMock(side_effect=cleanup_failure) if is_async else Mock(side_effect=cleanup_failure)
    connection = SimpleNamespace(version="23.5.0.0.0", inputtypehandler=None, outputtypehandler=None, close=close)
    connect = AsyncMock(return_value=connection) if is_async else Mock(return_value=connection)
    monkeypatch.setattr(oracle_config_module.oracledb, "connect_async" if is_async else "connect", connect)

    async def fail_async_setup() -> None:
        await asyncio.sleep(0)
        raise failure

    def setup_hook(acquired: object, tag: str) -> Awaitable[None]:
        assert acquired is connection
        assert tag == ""
        assert callable(connection.inputtypehandler)
        assert callable(connection.outputtypehandler)
        if is_async:
            return fail_async_setup()
        raise failure

    connection_options: dict[str, Any] = {"dsn": "localhost/xe"}
    driver_features: dict[str, Any] = {}
    if hook_kind == "session_callback":
        connection_options[hook_kind] = setup_hook
    else:
        driver_features[hook_kind] = setup_hook
    config_type = OracleAsyncConfig if is_async else OracleSyncConfig
    config = config_type(connection_config=connection_options, driver_features=driver_features)

    with pytest.raises(type(failure)) as caught:
        await _create_standalone_oracle_connection(config)

    assert caught.value is failure
    if is_async:
        cast("AsyncMock", close).assert_awaited_once_with()
    else:
        close.assert_called_once_with()
    assert config.connection_instance is None


@pytest.mark.parametrize("is_async", [False, True])
async def test_standalone_connections_filter_pool_options(is_async: bool, monkeypatch: pytest.MonkeyPatch) -> None:
    """A pool-configured config can also create a standalone connection."""
    connection_type = (
        oracle_config_module.oracledb.AsyncConnection if is_async else oracle_config_module.oracledb.Connection
    )
    connect = AsyncMock() if is_async else Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "connect_async" if is_async else "connect", connect)
    config_type = OracleAsyncConfig if is_async else OracleSyncConfig
    config = config_type(
        connection_config={
            "user": "scott",
            "password": "tiger",
            "dsn": "localhost/xe",
            "min": 1,
            "max": 4,
            "increment": 1,
            "getmode": PoolGetMode.WAIT,
            "ping_interval": 60,
            "ping_timeout": 5000,
            "max_sessions_per_shard": 2,
            "pool_class": oracle_config_module.oracledb.ConnectionPool,
            "connectiontype": connection_type,
        }
    )

    result = config.create_connection()
    if isawaitable(result):
        result = await result

    assert result is connect.return_value
    connect.assert_called_once_with(user="scott", password="tiger", dsn="localhost/xe", conn_class=connection_type)


@pytest.mark.parametrize("options", [{"thick_mode": True}, {"lib_dir": "/oracle/lib"}, {"soda_metadata_cache": True}])
def test_standalone_sync_connection_initializes_thick_mode(
    options: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    calls: list[str] = []

    def fake_connect(**_kwargs: object) -> _StubConnection:
        calls.append("connect")
        return _StubConnection()

    initialize = Mock(side_effect=lambda **_kwargs: calls.append("initialize"))
    connect = Mock(side_effect=fake_connect)
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(oracle_config_module.oracledb, "init_oracle_client", initialize)
    monkeypatch.setattr(oracle_config_module.oracledb, "connect", connect)
    config = OracleSyncConfig(connection_config=options)

    config.create_connection()

    assert calls == ["initialize", "connect"]
    initialize.assert_called_once_with(**({"lib_dir": options["lib_dir"]} if "lib_dir" in options else {}))


@pytest.mark.parametrize("options", [{"thick_mode": True}, {"lib_dir": "/oracle/lib"}, {"soda_metadata_cache": True}])
async def test_standalone_async_connection_rejects_thick_mode(
    options: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    connect = AsyncMock()
    monkeypatch.setattr(oracle_config_module.oracledb, "connect_async", connect)
    config = OracleAsyncConfig(connection_config=options)

    with pytest.raises(ImproperConfigurationError, match="only supports Thin mode"):
        await config.create_connection()

    connect.assert_not_called()


def test_derive_pool_produces_identical_configurations_across_sync_and_async() -> None:
    """derive_pool produces identical connection configurations across sync and async configs."""
    common_cfg = {"user": "scott", "password": "tiger", "dsn": "localhost/xe", "min": 2, "max": 10}
    common_features = {"enable_lowercase_column_names": True, "fetch_lobs": False}
    sync_config = OracleSyncConfig(connection_config=common_cfg, driver_features=common_features)
    async_config = OracleAsyncConfig(connection_config=common_cfg, driver_features=common_features)

    derived_sync = sync_config.derive_pool(connection_config_overrides={"max": 20}, fetch_lobs=True)
    derived_async = async_config.derive_pool(connection_config_overrides={"max": 20}, fetch_lobs=True)

    assert derived_sync.connection_config == derived_async.connection_config
    sync_features = {k: v for k, v in derived_sync.driver_features.items() if k != "_statement_cache_holder"}
    async_features = {k: v for k, v in derived_async.driver_features.items() if k != "_statement_cache_holder"}
    assert sync_features == async_features


def test_oracle_config_wallet_zip_extracted_and_cleaned_up_on_close_pool() -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.pem", b"pem-bytes")
    pool_mock = Mock()
    config = OracleSyncConfig(
        connection_instance=pool_mock,
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": buf.getvalue(),
            "topology": OracleTopologyConfig(
                endpoints=(OracleEndpoint(host="adb.oraclecloud.com", port=1522, protocol="tcps"),),
                service_name="adb_high.adb.oraclecloud.com",
            ),
        },
    )
    wallet_dir = config._extracted_wallet_dir
    assert wallet_dir is not None
    assert Path(wallet_dir).exists()
    assert config.connection_config["wallet_location"] == str(wallet_dir)
    assert config.connection_config["config_dir"] == str(wallet_dir)
    assert "(SERVICE_NAME=adb_high.adb.oraclecloud.com)" in config.connection_config["dsn"]

    config._close_pool()
    assert not Path(wallet_dir).exists()


async def test_oracle_config_p12_wallet_tns_alias_and_existing_wallet_dir_preserved(tmp_path: Path) -> None:
    """Sync and async configs should convert ewallet.p12, resolve tns_alias, and preserve user wallet dirs."""
    p12_bytes = _make_p12_wallet_bytes(b"WalletSecret123")
    tns_text = (
        "mydb_high = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.oraclecloud.com)(PORT=1522))"
        "(CONNECT_DATA=(SERVICE_NAME=mydb_high.adb.oraclecloud.com)))\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_bytes)
        zf.writestr("tnsnames.ora", tns_text)
        zf.writestr("sqlnet.ora", "SSL_SERVER_DN_MATCH = yes\n")

    prior_tns_admin = os.environ.get("TNS_ADMIN")
    sync_cfg = OracleSyncConfig(
        connection_instance=Mock(),
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": buf.getvalue(),
            "wallet_password": "WalletSecret123",
            "tns_alias": "MYDB_HIGH",
        },
    )
    try:
        assert os.environ.get("TNS_ADMIN") == prior_tns_admin
        assert "tns_alias" not in sync_cfg.connection_config
        assert "(SERVICE_NAME=mydb_high.adb.oraclecloud.com)" in sync_cfg.connection_config["dsn"]
        assert sync_cfg.connection_config["ssl_server_dn_match"] is True
        assert sync_cfg._extracted_wallet_dir is not None
        assert (sync_cfg._extracted_wallet_dir / "ewallet.pem").is_file()
    finally:
        sync_cfg._close_pool()

    user_wallet_dir = tmp_path / "user_wallet"
    user_wallet_dir.mkdir()
    (user_wallet_dir / "ewallet.pem").write_bytes(b"pem-content")
    (user_wallet_dir / "ewallet.p12").write_bytes(p12_bytes)
    (user_wallet_dir / "tnsnames.ora").write_text(tns_text, encoding="utf-8")
    (user_wallet_dir / "sqlnet.ora").write_text("SSL_SERVER_DN_MATCH = OFF\n", encoding="utf-8")

    pool_async = MagicMock()
    pool_async.close = AsyncMock()
    async_cfg = OracleAsyncConfig(
        connection_instance=pool_async,
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": user_wallet_dir,
            "wallet_password": "WalletSecret123",
            "dsn": "mydb_high",
        },
    )
    assert async_cfg._extracted_wallet_dir is None
    assert "(SERVICE_NAME=mydb_high.adb.oraclecloud.com)" in async_cfg.connection_config["dsn"]
    assert async_cfg.connection_config["ssl_server_dn_match"] is False
    assert (user_wallet_dir / "ewallet.pem").is_file()

    await async_cfg._close_pool()
    assert user_wallet_dir.exists()
    assert (user_wallet_dir / "ewallet.pem").is_file()

    with pytest.raises(ImproperConfigurationError, match="not found in tnsnames\\.ora"):
        OracleSyncConfig(
            connection_config={
                "user": "admin",
                "password": "pw",
                "wallet_zip": user_wallet_dir,
                "wallet_password": "WalletSecret123",
                "tns_alias": "nonexistent_alias",
            }
        )


def test_oracle_derive_pool_preserves_popped_callbacks_and_applies_overrides() -> None:
    def _session_cb(conn: Any, tag: str) -> None:
        return None

    def _conn_hook(conn: Any, tag: str) -> None:
        return None

    session_cb: Any = _session_cb
    conn_hook: Any = _conn_hook

    base_sync = OracleSyncConfig(
        connection_config={"dsn": "tp", "session_callback": session_cb},
        driver_features={"on_connection_create": conn_hook, "arraysize": 100},
        extension_config={"litestar": {"commit_mode": "manual"}},
    )
    derived_sync = base_sync.derive_pool(
        arraysize=500, cclass="BATCH", extension_config={"adk": {"session_table": "tenant_sessions"}}
    )
    assert derived_sync.connection_instance is None
    assert derived_sync._pool_session_callback is session_cb
    assert derived_sync._user_connection_hook is conn_hook
    assert derived_sync.driver_features["arraysize"] == 500
    assert derived_sync.connection_config["cclass"] == "BATCH"
    assert base_sync.driver_features["arraysize"] == 100
    assert "cclass" not in base_sync.connection_config
    assert "adk" in derived_sync.extension_config
    assert "adk" not in base_sync.extension_config

    base_async = OracleAsyncConfig(
        connection_config={"dsn": "tp", "session_callback": session_cb},
        driver_features={"on_connection_create": conn_hook, "fetch_lobs": False, "arraysize": 100},
    )
    batch_cfg = base_async.derive_pool(fetch_lobs=True, arraysize=250, min=1, max=4, stmtcachesize=0, cclass="BATCH")
    assert batch_cfg.connection_instance is None
    assert batch_cfg._pool_session_callback is session_cb
    assert batch_cfg._user_connection_hook is conn_hook
    assert batch_cfg.driver_features["fetch_lobs"] is True
    assert batch_cfg.driver_features["arraysize"] == 250
    assert batch_cfg.connection_config["cclass"] == "BATCH"
    assert batch_cfg.connection_config["min"] == 1
    assert batch_cfg.connection_config["max"] == 4
    assert batch_cfg.connection_config["stmtcachesize"] == 0
    assert base_async.driver_features["fetch_lobs"] is False
    assert base_async.driver_features["arraysize"] == 100


def test_oracle_session_context_hook_sync_checkout_and_release() -> None:
    executed_sql: list[tuple[str, dict[str, Any]]] = []
    cursor_mock = MagicMock()
    cursor_mock.__enter__.return_value = cursor_mock
    cursor_mock.__exit__.return_value = False
    cursor_mock.execute.side_effect = lambda sql, params=None: executed_sql.append((sql, dict(params or {})))
    cursor_mock.fetchall.return_value = [
        ("EDITION", "EDITION", "ORA$BASE"),
        ("TIME_ZONE", "TIME_ZONE", "+00:00"),
        ("NLS", "NLS_DATE_FORMAT", "DD-MON-RR"),
    ]

    conn_mock = MagicMock()
    conn_mock.__enter__.return_value = conn_mock
    conn_mock.__exit__.return_value = False
    conn_mock.cursor.return_value = cursor_mock

    pool_mock = MagicMock()
    pool_mock.acquire.return_value = conn_mock

    hook = OracleSessionContextConfig(
        module="billing",
        action=lambda: "invoice",
        client_identifier="tenant_42",
        edition="ORA$BASE",
        time_zone="UTC",
        nls_parameters={"NLS_DATE_FORMAT": "YYYY-MM-DD"},
        contexts={"APP_CTX": {"TENANT_ID": "42"}},
        reset_on_release=True,
    )
    config = OracleSyncConfig(connection_instance=pool_mock, driver_features={"session_context_hook": hook})
    with config.provide_connection():
        assert conn_mock.module == "billing"
        assert conn_mock.action == "invoice"
        assert conn_mock.client_identifier == "tenant_42"

    assert len(executed_sql) == 3
    probe_sql, probe_binds = executed_sql[0]
    checkout_sql, checkout_binds = executed_sql[1]
    release_sql, _ = executed_sql[2]
    assert "CURRENT_EDITION_NAME" in probe_sql
    assert "SESSIONTIMEZONE" in probe_sql
    assert "NLS_SESSION_PARAMETERS" in probe_sql
    assert probe_binds == {"p_nls_base_0": "NLS_DATE_FORMAT"}
    assert "EDITION = ORA$BASE" in checkout_sql
    assert "TIME_ZONE = ''UTC''" in checkout_sql
    assert "DBMS_SESSION.SET_CONTEXT(:ctx_ns_0, :ctx_attr_0, :ctx_val_0);" in checkout_sql
    assert checkout_binds == {"ctx_ns_0": "APP_CTX", "ctx_attr_0": "TENANT_ID", "ctx_val_0": "42"}
    assert "TIME_ZONE = ''+00:00''" in release_sql
    assert "EDITION = ORA$BASE" in release_sql
    assert "NLS_DATE_FORMAT = ''DD-MON-RR''" in release_sql
    assert "DBMS_SESSION.CLEAR_CONTEXT(:p_clr_ns_0);" in release_sql
    assert conn_mock.module == ""
    assert conn_mock.action == ""
    assert conn_mock.client_identifier is None


async def test_oracle_session_context_hook_async_checkout_and_release() -> None:
    executed_sql: list[tuple[str, dict[str, Any]]] = []
    cursor_mock = MagicMock()
    cursor_mock.__enter__.return_value = cursor_mock
    cursor_mock.__exit__.return_value = False
    cursor_mock.__aenter__ = AsyncMock(return_value=cursor_mock)
    cursor_mock.__aexit__ = AsyncMock(return_value=False)

    async def record_execute(sql: str, params: dict[str, Any] | None = None) -> None:
        executed_sql.append((sql, dict(params or {})))

    cursor_mock.execute = AsyncMock(side_effect=record_execute)

    conn_mock = MagicMock()
    conn_mock.cursor.return_value = cursor_mock

    pool_mock = MagicMock()
    pool_mock.acquire = AsyncMock(return_value=conn_mock)
    pool_mock.release = AsyncMock()

    hook = OracleSessionContextConfig(
        module="search", client_identifier="user_99", contexts={"CTX_NS": {"ORG_ID": "org_1"}}, reset_on_release=True
    )
    config = OracleAsyncConfig(connection_instance=pool_mock, driver_features={"session_context_hook": hook})
    async with config.provide_connection():
        assert conn_mock.module == "search"
        assert conn_mock.client_identifier == "user_99"

    assert len(executed_sql) == 2
    assert "DBMS_SESSION.SET_CONTEXT" in executed_sql[0][0]
    assert "DBMS_SESSION.CLEAR_CONTEXT(:p_clr_ns_0);" in executed_sql[1][0]
    pool_mock.release.assert_awaited_once_with(conn_mock)


def test_build_session_checkout_and_release_plsql() -> None:
    cfg = OracleSessionContextConfig(
        client_identifier=lambda: "tenant_user_1",
        context_attributes={"APP_CTX": {"TENANT_ID": "t1"}},
        ebs_apps_initialize=(1010, 20420, 1),
        mo_global_policy=("S", 84),
        apex_session=(100, 1, 999999),
        reset_package=True,
        clear_identifier=True,
        clear_context_namespaces=("APP_CTX",),
        apex_detach=True,
    )
    checkout_sql, checkout_binds = build_session_checkout_plsql(cfg)
    assert checkout_sql is not None
    assert "DBMS_SESSION.SET_IDENTIFIER(:p_client_id);" in checkout_sql
    assert "DBMS_SESSION.SET_CONTEXT(:ctx_ns_0, :ctx_attr_0, :ctx_val_0);" in checkout_sql
    assert (
        "FND_GLOBAL.APPS_INITIALIZE(user_id => :p_ebs_uid, resp_id => :p_ebs_rid, resp_appl_id => :p_ebs_aid);"
        in checkout_sql
    )
    assert "MO_GLOBAL.SET_POLICY_CONTEXT(:p_mo_mode, :p_mo_org);" in checkout_sql
    assert (
        "APEX_SESSION.ATTACH(p_app_id => :p_apex_app, p_page_id => :p_apex_page, p_session_id => :p_apex_sess);"
        in checkout_sql
    )
    assert checkout_binds["p_client_id"] == "tenant_user_1"
    assert checkout_binds["p_ebs_uid"] == 1010
    assert checkout_binds["p_mo_mode"] == "S"
    assert checkout_binds["p_apex_app"] == 100

    release_sql, release_binds = build_session_release_plsql(cfg)
    assert release_sql is not None
    assert "APEX_SESSION.DETACH;" in release_sql
    assert "DBMS_SESSION.CLEAR_IDENTIFIER;" in release_sql
    assert "DBMS_SESSION.CLEAR_ALL_CONTEXT(:p_clr_ns_0);" in release_sql
    assert "DBMS_SESSION.RESET_PACKAGE;" in release_sql
    assert release_binds == {"p_clr_ns_0": "APP_CTX"}


async def test_oracle_sync_and_async_provide_connection_and_session_run_checkout_and_release_hooks_on_exception() -> (
    None
):
    executed_sync: list[str] = []
    cursor_sync = MagicMock()
    cursor_sync.__enter__.return_value = cursor_sync
    cursor_sync.__exit__.return_value = False
    cursor_sync.execute.side_effect = lambda sql, params=None: executed_sync.append(sql)

    conn_sync = MagicMock()
    conn_sync.cursor.return_value = cursor_sync
    pool_sync = MagicMock()
    pool_sync.acquire.return_value = conn_sync

    hook = OracleSessionContextConfig(client_identifier="u1", clear_identifier=True, reset_package=True)
    sync_cfg = OracleSyncConfig(connection_instance=pool_sync, driver_features={"session_context_hook": hook})
    with pytest.raises(RuntimeError, match="boom_sync"), sync_cfg.provide_session() as sync_session:
        raise RuntimeError("boom_sync")

    assert sync_session.connection is _CLOSED_CONNECTION
    assert len(executed_sync) == 2
    assert "DBMS_SESSION.SET_IDENTIFIER" in executed_sync[0]
    assert "DBMS_SESSION.RESET_PACKAGE;" in executed_sync[1]
    pool_sync.release.assert_called_once_with(conn_sync)

    executed_async: list[str] = []
    cursor_async = MagicMock()
    cursor_async.__enter__.return_value = cursor_async
    cursor_async.__exit__.return_value = False

    async def rec_async(sql: str, params: Any = None) -> None:
        executed_async.append(sql)

    cursor_async.execute = AsyncMock(side_effect=rec_async)
    conn_async = MagicMock()
    conn_async.cursor.return_value = cursor_async
    conn_async.rollback = AsyncMock()
    pool_async = MagicMock()
    pool_async.acquire = AsyncMock(return_value=conn_async)
    pool_async.release = AsyncMock()

    async_cfg = OracleAsyncConfig(connection_instance=pool_async, driver_features={"session_context_hook": hook})
    async_session: Any = None
    with pytest.raises(RuntimeError, match="boom_async"):
        async with async_cfg.provide_session() as async_session:
            raise RuntimeError("boom_async")

    assert async_session.connection is _CLOSED_CONNECTION

    assert len(executed_async) == 2
    assert "DBMS_SESSION.SET_IDENTIFIER" in executed_async[0]
    assert "DBMS_SESSION.RESET_PACKAGE;" in executed_async[1]
    pool_async.release.assert_awaited_once_with(conn_async)


async def test_oracle_shared_wallet_zip_refcounted_across_pools_and_derive_pool() -> None:
    """Shared deterministic wallet extractions survive single-pool teardown until the final owner closes."""
    p12_bytes = _make_p12_wallet_bytes(b"WalletSecret123")
    tns_text = (
        "mydb_tp = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.oraclecloud.com)(PORT=1522))"
        "(CONNECT_DATA=(SERVICE_NAME=mydb_tp.adb.oraclecloud.com)))\n"
        "mydb_low = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.oraclecloud.com)(PORT=1522))"
        "(CONNECT_DATA=(SERVICE_NAME=mydb_low.adb.oraclecloud.com)))\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_bytes)
        zf.writestr("tnsnames.ora", tns_text)
    archive_bytes = buf.getvalue()
    expected_dir = oracle_core_module._default_temp_wallet_dir(
        "sqlspec_oracle_wallet_", oracle_core_module._compute_wallet_digest(archive_bytes, "WalletSecret123")
    )

    with pytest.raises(ImproperConfigurationError, match="not found in tnsnames\\.ora"):
        OracleSyncConfig(
            connection_config={
                "user": "admin",
                "password": "pw",
                "wallet_zip": archive_bytes,
                "wallet_password": "WalletSecret123",
                "tns_alias": "missing_alias",
            }
        )
    assert not expected_dir.exists()
    assert expected_dir.resolve() not in oracle_core_module._WALLET_DIR_REFCOUNTS

    sync_cfg = OracleSyncConfig(
        connection_instance=Mock(),
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": archive_bytes,
            "wallet_password": "WalletSecret123",
            "tns_alias": "mydb_tp",
        },
    )
    pool_async = MagicMock()
    pool_async.close = AsyncMock()
    async_cfg = OracleAsyncConfig(
        connection_instance=pool_async,
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": archive_bytes,
            "wallet_password": "WalletSecret123",
            "tns_alias": "mydb_low",
        },
    )
    derived_cfg = sync_cfg.derive_pool(min=2)

    shared_dir = sync_cfg._extracted_wallet_dir
    assert shared_dir is not None
    assert async_cfg._extracted_wallet_dir == shared_dir
    assert derived_cfg._extracted_wallet_dir == shared_dir
    assert (shared_dir / "ewallet.pem").is_file()

    sync_cfg._close_pool()
    assert shared_dir.is_dir()
    assert (shared_dir / "ewallet.pem").is_file()

    await async_cfg._close_pool()
    assert shared_dir.is_dir()
    assert (shared_dir / "ewallet.pem").is_file()

    derived_cfg._close_pool()
    assert not shared_dir.exists()


async def test_oracle_wallet_ssl_context_relaxes_x509_strict_only_for_non_ca_self_signed_wallets(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Thin pools clear VERIFY_X509_STRICT for orapki self-signed wallets while keeping RFC 5280 CA wallets strict."""
    orig_create_default_context = ssl.create_default_context

    def _strict_default_context(*args: Any, **kwargs: Any) -> ssl.SSLContext:
        ctx = orig_create_default_context(*args, **kwargs)
        ctx.verify_flags |= ssl.VERIFY_X509_STRICT
        return ctx

    monkeypatch.setattr(ssl, "create_default_context", _strict_default_context)

    tns_text = (
        "mydb_tp = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.oraclecloud.com)(PORT=1522))"
        "(CONNECT_DATA=(SERVICE_NAME=mydb_tp.adb.oraclecloud.com)))\n"
    )
    self_signed_archive = _build_wallet_zip_bytes(_make_p12_wallet_bytes(b"WalletSecret123", is_ca=False), tns_text)
    ca_v3_archive = _build_wallet_zip_bytes(_make_p12_wallet_bytes(b"WalletSecret123", is_ca=True), tns_text)

    created_sync_kwargs: list[dict[str, Any]] = []
    created_async_kwargs: list[dict[str, Any]] = []

    def _fake_create_pool(**kwargs: Any) -> MagicMock:
        created_sync_kwargs.append(kwargs)
        return MagicMock()

    def _fake_create_pool_async(**kwargs: Any) -> MagicMock:
        created_async_kwargs.append(kwargs)
        return MagicMock(close=AsyncMock())

    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", _fake_create_pool)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool_async", _fake_create_pool_async)

    sync_self_signed = OracleSyncConfig(
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": self_signed_archive,
            "wallet_password": "WalletSecret123",
            "tns_alias": "mydb_tp",
        }
    )
    async_self_signed = OracleAsyncConfig(
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": self_signed_archive,
            "wallet_password": "WalletSecret123",
            "tns_alias": "mydb_tp",
        }
    )
    sync_ca_v3 = OracleSyncConfig(
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": ca_v3_archive,
            "wallet_password": "WalletSecret123",
            "tns_alias": "mydb_tp",
        }
    )
    custom_ctx = orig_create_default_context()
    sync_explicit_ctx = OracleSyncConfig(
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": self_signed_archive,
            "wallet_password": "WalletSecret123",
            "tns_alias": "mydb_tp",
            "ssl_context": custom_ctx,
        }
    )
    try:
        sync_self_signed._create_pool()
        await async_self_signed._create_pool()
        sync_ca_v3._create_pool()
        sync_explicit_ctx._create_pool()

        monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: False)
        sync_self_signed._create_pool()
    finally:
        sync_self_signed._close_pool()
        await async_self_signed._close_pool()
        sync_ca_v3._close_pool()
        sync_explicit_ctx._close_pool()

    sync_injected_ctx = created_sync_kwargs[0]["ssl_context"]
    assert isinstance(sync_injected_ctx, ssl.SSLContext)
    assert not (sync_injected_ctx.verify_flags & ssl.VERIFY_X509_STRICT)
    assert sync_injected_ctx.verify_mode == ssl.CERT_REQUIRED

    async_injected_ctx = created_async_kwargs[0]["ssl_context"]
    assert isinstance(async_injected_ctx, ssl.SSLContext)
    assert not (async_injected_ctx.verify_flags & ssl.VERIFY_X509_STRICT)
    assert async_injected_ctx.verify_mode == ssl.CERT_REQUIRED

    assert "ssl_context" not in created_sync_kwargs[1]
    assert created_sync_kwargs[2]["ssl_context"] is custom_ctx
    assert "ssl_context" not in created_sync_kwargs[3]


def _build_wallet_zip_bytes(p12_bytes: bytes, tns_text: str) -> bytes:
    """Package PKCS#12 bytes and tnsnames.ora content into an in-memory wallet archive."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_bytes)
        zf.writestr("tnsnames.ora", tns_text)
    return buf.getvalue()


def _make_p12_wallet_bytes(password: bytes = b"WalletSecret123", *, is_ca: bool = False) -> bytes:
    """Create a test PKCS#12 payload for Oracle config wallet tests."""
    private_key = ec.generate_private_key(ec.SECP256R1())
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "adb.oraclecloud.com")])
    now = datetime.now(UTC)
    builder = (
        x509
        .CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
    )
    if is_ca:
        builder = builder.add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
    cert = builder.sign(private_key, hashes.SHA256())
    return pkcs12.serialize_key_and_certificates(
        name=b"adb",
        key=private_key,
        cert=cert,
        cas=None,
        encryption_algorithm=serialization.BestAvailableEncryption(password),
    )


def _tenant_oracle_pool(mode: str) -> tuple[Any, Any]:
    conn = MagicMock()
    conn.run_pipeline = None
    conn.client_identifier = None
    conn.transaction_in_progress = False
    conn.version = "23.5.0.0.0"
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.description = [("VAL", "NUMBER")]
    cursor.rowcount = 1

    def execute(statement: str, _params: Any = None, **_kwargs: Any) -> None:
        if "CLEAR_IDENTIFIER" in statement:
            conn.client_identifier = None
        cursor.fetchone.return_value = (conn.client_identifier or None,)

    if mode == "async":
        cursor.execute = AsyncMock(side_effect=execute)
        cursor.fetchone = AsyncMock()
        cursor.fetchall = AsyncMock(return_value=[(1,)])
        conn.rollback = AsyncMock()
    else:
        cursor.execute.side_effect = execute
        cursor.fetchall.return_value = [(1,)]
    conn.cursor.return_value = cursor
    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=conn) if mode == "async" else Mock(return_value=conn)
    pool.release = AsyncMock() if mode == "async" else Mock()
    pool.drop = AsyncMock() if mode == "async" else Mock()
    return pool, conn


async def _tenant_context_enter(context: Any, mode: str) -> Any:
    return await context.__aenter__() if mode == "async" else context.__enter__()


async def _tenant_context_exit(context: Any, mode: str, error: BaseException | None = None) -> None:
    args = (type(error) if error is not None else None, error, error.__traceback__ if error is not None else None)
    if mode == "async":
        await context.__aexit__(*args)
    else:
        context.__exit__(*args)


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("boundary", ["session", "connection"])
async def test_oracle_tenant_public_boundaries_apply_and_clear(mode: str, boundary: str) -> None:
    from sqlspec.adapters.oracledb.tenant import OracleAsyncIdentifierStrategy, OracleSyncIdentifierStrategy
    from sqlspec.utils.tenant import TenantContext

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    strategy_cls = OracleSyncIdentifierStrategy if mode == "sync" else OracleAsyncIdentifierStrategy
    pool, conn = _tenant_oracle_pool(mode)
    config = config_cls(connection_instance=pool, driver_features={"tenant_strategy": strategy_cls()})
    context = config.provide_session() if boundary == "session" else config.provide_connection()
    with TenantContext.scope("a"):
        await _tenant_context_enter(context, mode)
        assert conn.client_identifier == "a"
        await _tenant_context_exit(context, mode)
    assert conn.client_identifier is None
    assert pool.release.call_count == 1
    assert pool.drop.call_count == 0
    assert conn.rollback.call_count == 1
    assert sum("SET_IDENTIFIER" in call.args[0] for call in conn.cursor.return_value.execute.call_args_list) == 1
    assert sum("CLEAR_IDENTIFIER" in call.args[0] for call in conn.cursor.return_value.execute.call_args_list) == 1


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_tenant_missing_scope_fails_before_pool_acquire(mode: str) -> None:
    from sqlspec.adapters.oracledb.tenant import OracleAsyncIdentifierStrategy, OracleSyncIdentifierStrategy
    from sqlspec.exceptions import TenantContextError

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    strategy_cls = OracleSyncIdentifierStrategy if mode == "sync" else OracleAsyncIdentifierStrategy
    pool, _conn = _tenant_oracle_pool(mode)
    config = config_cls(connection_instance=pool, driver_features={"tenant_strategy": strategy_cls()})
    with pytest.raises(TenantContextError):
        await _tenant_context_enter(config.provide_session(), mode)
    assert pool.acquire.call_count == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("failure", ["checkout", "checkin", "finish", "prepare"])
async def test_oracle_tenant_failure_discards_or_releases_cleanly(
    mode: str, failure: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from sqlspec.adapters.oracledb.tenant import OracleAsyncIdentifierStrategy, OracleSyncIdentifierStrategy
    from sqlspec.exceptions import TenantCleanupError, TenantContextError
    from sqlspec.utils.tenant import TenantContext

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    strategy_cls = OracleSyncIdentifierStrategy if mode == "sync" else OracleAsyncIdentifierStrategy
    pool, conn = _tenant_oracle_pool(mode)
    config = config_cls(connection_instance=pool, driver_features={"tenant_strategy": strategy_cls()})
    context = config.provide_session()
    cursor = conn.cursor.return_value
    if failure == "checkout":
        cursor.fetchone.return_value = ("wrong",)
        cursor.execute.side_effect = None
    elif failure == "prepare":

        def fail_prepare(_self: Any, _driver: Any) -> Any:
            raise RuntimeError("prepare failed")

        monkeypatch.setattr(config_cls, "_prepare_driver", fail_prepare)
        context = config.provide_session()
    with TenantContext.scope("a"):
        if failure in {"checkout", "prepare"}:
            expected = TenantContextError if failure == "checkout" else RuntimeError
            with pytest.raises(expected):
                await _tenant_context_enter(context, mode)
        else:
            await _tenant_context_enter(context, mode)
            if failure == "finish":
                conn.rollback.side_effect = RuntimeError("rollback failed")
            else:
                cursor.execute.side_effect = RuntimeError("clear failed")
            with pytest.raises(TenantCleanupError):
                await _tenant_context_exit(context, mode)
    assert pool.drop.call_count == (0 if failure == "prepare" else 1)
    assert pool.release.call_count == (1 if failure == "prepare" else 0)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_oracle_tenant_standalone_connection_is_rejected(mode: str) -> None:
    from sqlspec.adapters.oracledb.tenant import OracleAsyncIdentifierStrategy, OracleSyncIdentifierStrategy

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    strategy_cls = OracleSyncIdentifierStrategy if mode == "sync" else OracleAsyncIdentifierStrategy
    config = config_cls(driver_features={"tenant_strategy": strategy_cls()})
    with pytest.raises(ImproperConfigurationError, match="provide_"):
        await _create_standalone_oracle_connection(config)


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_oracle_tenant_hook_configuration_must_match_strategy(mode: str) -> None:
    from sqlspec.adapters.oracledb.tenant import OracleAsyncIdentifierStrategy, OracleSyncIdentifierStrategy

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    strategy_cls = OracleSyncIdentifierStrategy if mode == "sync" else OracleAsyncIdentifierStrategy
    hook = {"module": "billing"}
    unattached = strategy_cls()
    auto_bound = config_cls(driver_features={"tenant_strategy": unattached, "session_context_hook": hook})
    assert unattached.source_hook is None
    assert auto_bound.driver_features["tenant_strategy"].source_hook == OracleSessionContextConfig(
        module=hook["module"]
    )
    with pytest.raises(ImproperConfigurationError, match="session_context_hook"):
        config_cls(driver_features={"tenant_strategy": strategy_cls({"module": "other"}), "session_context_hook": hook})
    config = config_cls(driver_features={"tenant_strategy": strategy_cls(hook), "session_context_hook": hook})
    assert config.driver_features["tenant_strategy"].source_hook == OracleSessionContextConfig(module=hook["module"])


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("value", [True, "default", "identifier"])
def test_oracle_tenant_shorthands_compose_configured_hook(mode: str, value: Any) -> None:
    from sqlspec.adapters.oracledb import OracleAsyncIdentifierStrategy, OracleSyncIdentifierStrategy

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    strategy_cls = OracleSyncIdentifierStrategy if mode == "sync" else OracleAsyncIdentifierStrategy
    config = config_cls(driver_features={"tenant_strategy": value, "session_context_hook": {"module": "billing"}})
    assert isinstance(config.driver_features["tenant_strategy"], strategy_cls)
    assert config.driver_features["tenant_strategy"].source_hook == OracleSessionContextConfig(module="billing")


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize("value", ["rls", "session_context"])
def test_oracle_tenant_unsupported_shorthands_fail_before_io(config_cls: Any, value: str) -> None:
    with pytest.raises(ImproperConfigurationError, match="shorthand"):
        config_cls(driver_features={"tenant_strategy": value})


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("value", [False, None])
async def test_oracle_tenant_disabled_selection_keeps_correlation_tracing(mode: str, value: Any) -> None:
    from sqlspec.utils.correlation import CorrelationContext

    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    pool, conn = _tenant_oracle_pool(mode)
    config = config_cls(
        connection_instance=pool, driver_features={"tenant_strategy": value, "enable_session_tracing": True}
    )
    context = config.provide_session()
    with CorrelationContext.context("hdr"):
        driver = await _tenant_context_enter(context, mode)
        result = driver.execute("SELECT 1 FROM DUAL")
        if isawaitable(result):
            await result
        assert conn.client_identifier == "hdr"
        await _tenant_context_exit(context, mode)
    assert config.driver_features["tenant_strategy"] is None
    assert pool.release.call_count == 1
    assert pool.drop.call_count == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
def test_oracle_tenant_accepts_unhashable_structural_strategy(mode: str) -> None:
    from sqlspec.core.tenant import TenantLeaseState

    def checkout(_connection: Any, payload: Any) -> TenantLeaseState:
        return TenantLeaseState(payload)

    def checkin(_connection: Any, _state: Any) -> None:
        return None

    async def async_checkout(_connection: Any, payload: Any) -> TenantLeaseState:
        return TenantLeaseState(payload)

    async def async_checkin(_connection: Any, _state: Any) -> None:
        return None

    strategy = SimpleNamespace(
        checkout=async_checkout if mode == "async" else checkout, checkin=async_checkin if mode == "async" else checkin
    )
    config_cls = OracleSyncConfig if mode == "sync" else OracleAsyncConfig
    assert config_cls(driver_features={"tenant_strategy": strategy}).driver_features["tenant_strategy"] is strategy


@pytest.mark.parametrize(
    "name",
    [
        "OracleSyncIdentifierStrategy",
        "OracleAsyncIdentifierStrategy",
        "OracleSyncVPDStrategy",
        "OracleAsyncVPDStrategy",
    ],
)
def test_oracle_tenant_strategy_public_exports(name: str) -> None:
    import sqlspec.adapters.oracledb as adapter
    import sqlspec.adapters.oracledb.tenant as tenant

    assert getattr(adapter, name) is getattr(tenant, name)
    assert name in adapter.__all__


@pytest.mark.parametrize(
    ("dsn", "expected"),
    [
        ("file:///etc/ora/C.json?key=App", "config-file:///etc/ora/C.json?key=App"),
        ("file://localhost/etc/c.json", "config-file:///etc/c.json"),
        ("file://c.json", "config-file://c.json"),
        ("CONFIG-AWSS3://Bucket/Key", "config-awss3://Bucket/Key"),
        ("CONFIG-VAULT://Secret", "config-vault://Secret"),
        ("localhost:1521/FREEPDB1", "localhost:1521/FREEPDB1"),
    ],
)
def test_build_connection_config_normalizes_config_uris(dsn: str, expected: str) -> None:
    assert build_connection_config({"dsn": dsn})["dsn"] == expected


@pytest.mark.parametrize("dsn", ["file://", "config-file://", "CONFIG-AWS://bucket", "config-gcp://project"])
def test_build_connection_config_rejects_invalid_config_uri(dsn: str) -> None:
    with pytest.raises(ImproperConfigurationError):
        build_connection_config({"dsn": dsn})


def test_build_connection_config_thick_dsn_passthrough() -> None:
    assert build_connection_config({"dsn": "file://c.json", "thick_mode": True})["thick_mode_dsn_passthrough"] is False
    assert (
        build_connection_config({"dsn": "file://c.json", "thick_mode": True, "thick_mode_dsn_passthrough": True})[
            "thick_mode_dsn_passthrough"
        ]
        is True
    )


def test_oracle_params_hooks_are_idempotent() -> None:
    import oracledb

    from sqlspec.adapters.oracledb import register_oracle_params_hook, unregister_oracle_params_hook

    calls: list[str] = []

    def hook(params: object) -> None:
        calls.append("hook")

    try:
        register_oracle_params_hook(hook)
        register_oracle_params_hook(hook)
        pool = oracledb.create_pool(dsn="localhost:1/FREEPDB1", user="app", password="pw", min=0, max=1)
        pool.close()
        assert calls == ["hook"]
    finally:
        unregister_oracle_params_hook(hook)
        unregister_oracle_params_hook(hook)
    pool = oracledb.create_pool(dsn="localhost:1/FREEPDB1", user="app", password="pw", min=0, max=1)
    pool.close()
    assert calls == ["hook"]


@pytest.mark.parametrize(
    ("name", "install"),
    [
        ("oci_config_provider", "oci"),
        ("aws_config_provider", "boto3"),
        ("azure_config_provider", "azure-appconfiguration azure-keyvault-secrets azure-identity azure-core"),
        ("gcp_config_provider", "google-cloud-storage google-cloud-secret-manager google-cloud-pubsub google-crc32c"),
        ("oci_tokens", "oci cryptography requests"),
        ("azure_tokens", "msal"),
    ],
)
def test_oracle_plugins_missing_sdk_hints(monkeypatch: pytest.MonkeyPatch, name: str, install: str) -> None:
    from sqlspec.adapters.oracledb import _plugins
    from sqlspec.exceptions import MissingDependencyError

    attempted: list[str] = []

    def missing(module: str) -> None:
        attempted.append(module)
        raise ModuleNotFoundError(module)

    monkeypatch.setattr(_plugins.importlib, "import_module", missing)
    with pytest.raises(MissingDependencyError, match=install):
        _plugins.ensure_oracle_plugin(name)
    assert attempted == [f"oracledb.plugins.{name}"]


def test_oracle_plugins_validation_and_cache_refresh(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.adapters.oracledb import _plugins

    update = Mock()
    monkeypatch.setattr(_plugins.oracledb, "update_config_cache", update)
    _plugins.ensure_oracle_config_plugins(dsn="file://c.json")
    _plugins.ensure_oracle_config_plugins(dsn="config-vault://secret")
    _plugins.refresh_oracle_config_cache("file://c.json", remove_permanently=True)
    update.assert_called_once_with("config-file://c.json", remove_permanently=True)
    with pytest.raises(ImproperConfigurationError):
        _plugins.ensure_oracle_config_plugins(plugins="oci_tokens")
    with pytest.raises(ImproperConfigurationError):
        _plugins.ensure_oracle_plugin("unknown")
    with pytest.raises(ImproperConfigurationError):
        _plugins.register_oracle_protocol("", None)
    _plugins.register_oracle_protocol("config-testmissing", None)
    _plugins.register_oracle_protocol("config-testmissing", None)


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
def test_config_refresh_and_derive_rebind(config_type: type[Any], monkeypatch: pytest.MonkeyPatch) -> None:
    update = Mock()
    monkeypatch.setattr(oracle_config_module, "refresh_oracle_config_cache", update)
    config = config_type(connection_config={"dsn": "file://config.json"})
    config.refresh_config_cache(remove_permanently=True)
    update.assert_called_once_with("config-file://config.json", remove_permanently=True)
    with pytest.raises(ImproperConfigurationError):
        config_type().refresh_config_cache()
    parent = config_type(driver_features={"tenant_strategy": "identifier", "session_context_hook": {"module": "a"}})
    child = parent.derive_pool(session_context_hook={"module": "b"})
    assert child.driver_features["tenant_strategy"].source_hook.module == "b"


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "params",
    [
        {"pool_boundary": "statement"},
        {"dsn": "host/service?pool_boundary=statement"},
        {"dsn": "(DESCRIPTION=(CONNECT_DATA=(POOL_BOUNDARY=STATEMENT)))"},
    ],
)
def test_config_drcp_rejects_stateful_statement_boundary(config_type: type[Any], params: dict[str, str]) -> None:
    with pytest.raises(ImproperConfigurationError):
        config_type(connection_config=params, driver_features={"session_context_hook": {"edition": "V2"}})


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
def test_stateless_drcp_normalizes_statement_boundary(config_type: type[Any]) -> None:
    config = config_type(
        connection_config={"pool_boundary": "STATEMENT"}, driver_features={"session_context_hook": {"module": "api"}}
    )
    assert config.connection_config["pool_boundary"] == "statement"


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
def test_drcp_rejects_connect_edition_with_connection_class(config_type: type[Any]) -> None:
    with pytest.raises(ImproperConfigurationError):
        config_type(connection_config={"edition": "V2", "cclass": "APP"})


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("session_mode", [False, True])
async def test_oracle_checkout_forwards_options_and_restores_priority(async_mode: bool, session_mode: bool) -> None:
    from oracledb import TransactionPriority

    connection = MagicMock()
    connection.thin = False
    connection.tag = None
    connection.transaction_priority = TransactionPriority.MEDIUM
    pool = MagicMock()
    pool.thin = False
    if async_mode:
        pool.acquire = AsyncMock(return_value=connection)
        pool.release = AsyncMock()
        pool.drop = AsyncMock()
        connection.rollback = AsyncMock()
        config = OracleAsyncConfig(connection_instance=pool)
    else:
        pool.acquire.return_value = connection
        config = OracleSyncConfig(connection_instance=pool)
    context = (config.provide_session if session_mode else config.provide_connection)(
        sharding_key=("tenant",),
        super_sharding_key=("region",),
        cclass="APP",
        purity="SELF",
        transaction_priority="HIGH",
    )
    if async_mode:
        async with cast("Any", context):
            assert connection.transaction_priority == TransactionPriority.HIGH
    else:
        with cast("Any", context):
            assert connection.transaction_priority == TransactionPriority.HIGH
    pool.acquire.assert_called_once_with(
        shardingkey=["tenant"], supershardingkey=["region"], cclass="APP", purity=Purity.SELF
    )
    assert connection.transaction_priority == TransactionPriority.MEDIUM
    pool.release.assert_called_once_with(connection)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("session_mode", [False, True])
async def test_oracle_cleanup_failure_drops_and_preserves_body_exception(async_mode: bool, session_mode: bool) -> None:
    connection = MagicMock()
    connection.thin = True
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    connection.cursor.return_value = cursor
    pool = MagicMock()
    pool.thin = True
    hook = OracleSessionContextConfig(client_identifier="user", clear_identifier=True)
    if async_mode:
        pool.acquire = AsyncMock(return_value=connection)
        pool.release = AsyncMock()
        pool.drop = AsyncMock()
        connection.rollback = AsyncMock()
        cursor.execute = AsyncMock(side_effect=[None, RuntimeError("reset failed")])
        config = OracleAsyncConfig(connection_instance=pool, driver_features={"session_context_hook": hook})
    else:
        pool.acquire.return_value = connection
        cursor.execute.side_effect = [None, RuntimeError("reset failed")]
        config = OracleSyncConfig(connection_instance=pool, driver_features={"session_context_hook": hook})
    context = (config.provide_session if session_mode else config.provide_connection)()
    with pytest.raises(ValueError, match="body failed") as raised:
        if async_mode:
            async with cast("Any", context):
                raise ValueError("body failed")
        else:
            with cast("Any", context):
                raise ValueError("body failed")
    assert "reset failed" in raised.value.__notes__[0]
    connection.rollback.assert_called_once_with()
    pool.drop.assert_called_once_with(connection)
    pool.release.assert_not_called()


@pytest.mark.parametrize("async_mode", [False, True])
async def test_thin_checkout_never_accesses_tag(async_mode: bool) -> None:
    class ThinConnection:
        thin = True
        version = "23.0"
        transaction_priority = None

        @property
        def tag(self) -> str:
            msg = "Thin tag must not be read"
            raise AssertionError(msg)

    connection: Any = ThinConnection()
    pool = MagicMock()
    pool.thin = True
    if async_mode:
        pool.acquire = AsyncMock(return_value=connection)
        pool.release = AsyncMock()
        config = OracleAsyncConfig(connection_instance=pool)
        async with config.provide_connection(tag="ROLE=ANALYST", match_any_tag=True) as acquired:
            assert cast("object", acquired) is connection
    else:
        pool.acquire.return_value = connection
        config = OracleSyncConfig(connection_instance=pool)
        with config.provide_connection(tag="ROLE=ANALYST", match_any_tag=True) as acquired:
            assert cast("object", acquired) is connection
    pool.acquire.assert_called_once_with()
    pool.release.assert_called_once_with(connection)


def test_thick_warm_tag_skips_alter_session_and_retags() -> None:
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    connection = MagicMock()
    connection.thin = False
    connection.tag = "EDITION=V2;TIME_ZONE=UTC"
    connection.cursor.return_value = cursor
    pool = MagicMock()
    pool.thin = False
    pool.acquire.return_value = connection
    hook = OracleSessionContextConfig(edition="V2", time_zone="UTC", module="api", client_identifier="user")
    config = OracleSyncConfig(connection_instance=pool, driver_features={"session_context_hook": hook})
    with config.provide_connection():
        assert connection.module == "api"
        assert connection.client_identifier == "user"
    cursor.execute.assert_not_called()
    pool.acquire.assert_called_once_with(tag="EDITION=V2;TIME_ZONE=UTC", matchanytag=True)
    pool.release.assert_called_once_with(connection, tag="EDITION=V2;TIME_ZONE=UTC")


@pytest.mark.parametrize("callback", ["", "pkg.proc; DROP TABLE t", "a.b.c.d"])
@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
def test_plsql_session_callback_rejects_invalid_names(callback: str, config_type: type[Any]) -> None:
    with pytest.raises(ImproperConfigurationError):
        config_type(connection_config={"session_callback": callback})


def test_async_rejects_plsql_session_callback() -> None:
    with pytest.raises(ImproperConfigurationError):
        OracleAsyncConfig(connection_config={"session_callback": "app_pkg.initialize"})


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "params", [{"thick_mode": True}, {"lib_dir": "/oracle"}, {"protocol": "tcp"}, {"dsn": "tcp://host/service"}]
)
def test_oracle_config_rejects_deepsec_thick_or_plain_tcp(config_type: type[Any], params: dict[str, Any]) -> None:
    from sqlspec.adapters.oracledb import OracleEndUserSecurityConfig

    security = OracleEndUserSecurityConfig("token")
    hook = OracleSessionContextConfig(end_user_security=security)
    with pytest.raises(ImproperConfigurationError):
        config_type(connection_config=params, driver_features={"session_context_hook": hook})
    secure = config_type(connection_config={"protocol": "tcps"}, driver_features={"session_context_hook": hook})
    assert secure.get_signature_namespace()["OracleEndUserSecurityConfig"] is OracleEndUserSecurityConfig


@pytest.mark.parametrize("async_mode", [False, True])
async def test_oracle_security_clear_failure_rolls_back_and_drops(async_mode: bool) -> None:
    from sqlspec.adapters.oracledb import OracleEndUserSecurityConfig

    connection = MagicMock()
    connection.thin = True
    connection.clear_end_user_security_context.side_effect = RuntimeError("security clear failed")
    pool = MagicMock()
    pool.thin = True
    hook = OracleSessionContextConfig(end_user_security=OracleEndUserSecurityConfig("token"), reset_on_release=False)
    if async_mode:
        connection.rollback = AsyncMock()
        pool.acquire = AsyncMock(return_value=connection)
        pool.release = AsyncMock()
        pool.drop = AsyncMock()
        config = OracleAsyncConfig(
            connection_instance=pool,
            connection_config={"protocol": "tcps"},
            driver_features={"session_context_hook": hook},
        )
        with pytest.raises(RuntimeError, match="security clear failed"):
            async with config.provide_connection():
                pass
    else:
        pool.acquire.return_value = connection
        config = OracleSyncConfig(
            connection_instance=pool,
            connection_config={"protocol": "tcps"},
            driver_features={"session_context_hook": hook},
        )
        with pytest.raises(RuntimeError, match="security clear failed"):
            with config.provide_connection():
                pass
    connection.rollback.assert_called_once_with()
    pool.drop.assert_called_once_with(connection)
    pool.release.assert_not_called()


@pytest.mark.parametrize("async_mode", [False, True])
async def test_older_sdk_default_checkout_and_explicit_priority_refusal(
    async_mode: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    class OlderConnection:
        thin = True
        version = "23.0"

    connection = OlderConnection()
    pool = MagicMock()
    pool.thin = True
    if async_mode:
        pool.acquire = AsyncMock(return_value=connection)
        pool.release = AsyncMock()
        config = OracleAsyncConfig(connection_instance=pool)
    else:
        pool.acquire.return_value = connection
        config = OracleSyncConfig(connection_instance=pool)
    monkeypatch.delattr(oracle_config_module.oracledb, "TransactionPriority")
    if async_mode:
        async with cast("Any", config.provide_connection()) as acquired:
            assert acquired is connection
    else:
        with cast("Any", config.provide_connection()) as acquired:
            assert acquired is connection
    with pytest.raises(oracle_config_module.oracledb.NotSupportedError, match=r"26\.1"):
        config.provide_connection(transaction_priority="HIGH")
    pool.acquire.assert_called_once_with()
    pool.release.assert_called_once_with(connection)


def test_owned_thin_static_alter_session_applies_once(monkeypatch: pytest.MonkeyPatch) -> None:
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    connection = MagicMock()
    connection.version = "23.0"
    connection.thin = True
    connection.cursor.return_value = cursor
    pool = MagicMock()
    pool.thin = True
    pool.acquire.return_value = connection

    def create_pool(**kwargs: Any) -> Any:
        kwargs["session_callback"](connection, "")
        return pool

    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", create_pool)
    hook = OracleSessionContextConfig(time_zone="UTC")
    config = OracleSyncConfig(driver_features={"session_context_hook": hook, "enable_numpy_vectors": False})
    with config.provide_connection():
        pass
    with config.provide_connection():
        pass
    assert cursor.execute.call_count == 1
    assert "ALTER SESSION" in cursor.execute.call_args.args[0]


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("rollback_fails", [False, True])
@pytest.mark.parametrize("body_fails", [False, True])
async def test_session_release_rolls_back_forgotten_sessionless_before_hooks(
    async_mode: bool, rollback_fails: bool, body_fails: bool
) -> None:
    events: list[str] = []
    connection = MagicMock()
    connection.thin = True
    connection.begin_sessionless_transaction = AsyncMock(return_value=b"tx") if async_mode else Mock(return_value=b"tx")
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor

    def execute(sql: str, *args: Any) -> None:
        if "CLEAR_IDENTIFIER" in sql:
            events.append("clear")

    def rollback() -> None:
        events.append("rollback")
        if rollback_fails:
            msg = "rollback failed"
            raise RuntimeError(msg)

    cursor.execute = AsyncMock(side_effect=execute) if async_mode else Mock(side_effect=execute)
    connection.cursor.return_value = cursor
    connection.rollback = AsyncMock(side_effect=rollback) if async_mode else Mock(side_effect=rollback)
    pool = MagicMock()
    pool.thin = True
    pool.acquire = AsyncMock(return_value=connection) if async_mode else Mock(return_value=connection)
    pool.release = AsyncMock() if async_mode else Mock()
    pool.drop = AsyncMock() if async_mode else Mock()
    config_type = OracleAsyncConfig if async_mode else OracleSyncConfig
    config = config_type(
        connection_instance=pool,
        driver_features={"session_context_hook": OracleSessionContextConfig(clear_identifier=True)},
    )

    async def exercise() -> None:
        if async_mode:
            async with cast("Any", config.provide_session()) as session:
                await session.begin_sessionless_transaction()
                if body_fails:
                    raise ValueError("body failure")
        else:
            with cast("Any", config.provide_session()) as session:
                session.begin_sessionless_transaction()
                if body_fails:
                    raise ValueError("body failure")

    if body_fails or rollback_fails:
        error = ValueError if body_fails else RuntimeError
        with pytest.raises(error):
            await exercise()
    else:
        await exercise()
    assert events[0] == "rollback"
    if rollback_fails:
        assert events == ["rollback"]
        pool.drop.assert_called_once_with(connection)
        pool.release.assert_not_called()
    else:
        assert events[-1] == "clear"
        pool.release.assert_called_once_with(connection)


@pytest.mark.parametrize("mode", ["sync", "async"])
async def test_default_checkout_works_when_server_rejects_priority_probe(mode: str) -> None:
    import oracledb

    class OlderServerConnection:
        thin = True

        @property
        def transaction_priority(self) -> Any:
            raise oracledb.NotSupportedError("DPY-3043: database does not support transaction priority")

    connection = OlderServerConnection()
    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=connection) if mode == "async" else Mock(return_value=connection)
    pool.release = AsyncMock() if mode == "async" else Mock()
    config_type = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    config = config_type(connection_instance=pool)
    if mode == "async":
        async with cast("Any", config.provide_session()) as session:
            assert session.connection is connection
        pool.release.assert_awaited_once_with(connection)
    else:
        with cast("Any", config.provide_session()) as session:
            assert session.connection is connection
        pool.release.assert_called_once_with(connection)


def test_oracle_multisite_topology_service_clone_and_validation() -> None:
    from sqlspec.adapters.oracledb import OracleEndpoint, OracleTopologyConfig
    from sqlspec.adapters.oracledb.core import build_tns_description

    topology = OracleTopologyConfig(
        service_name="APP_RW",
        address_lists=[[OracleEndpoint("site-a-1"), OracleEndpoint("site-a-2")], [OracleEndpoint("site-b")]],
        connect_timeout=5,
    )
    text = build_tns_description(topology)
    assert text.count("(ADDRESS_LIST=") == 2
    assert "(LOAD_BALANCE=OFF)(FAILOVER=ON)(CONNECT_TIMEOUT=5)" in text
    assert "(SERVICE_NAME=APP_RO)" in build_tns_description(topology.with_service_name("APP_RO"))
    assert topology.service_name == "APP_RW"
    with pytest.raises(ImproperConfigurationError):
        OracleTopologyConfig([OracleEndpoint("host")], "APP", address_lists=[[OracleEndpoint("other")]])
    with pytest.raises(ImproperConfigurationError):
        OracleTopologyConfig(service_name="APP", address_lists=[[]])


@pytest.mark.parametrize(
    ("code", "expected_name"),
    [
        (372, "ReadOnlyTransactionError"),
        (1456, "ReadOnlyTransactionError"),
        (16000, "ReadOnlyTransactionError"),
        (16397, "ReadOnlyTransactionError"),
        (1033, "ReplicaUnavailableError"),
        (3172, "ReplicaUnavailableError"),
        (12757, "ReplicaUnavailableError"),
        (16456, "ReplicaUnavailableError"),
        (3173, "ImproperConfigurationError"),
    ],
)
def test_oracle_replica_error_mapping(code: int, expected_name: str) -> None:
    import oracledb

    from sqlspec import exceptions
    from sqlspec.adapters.oracledb.core import create_mapped_exception

    native = oracledb.DatabaseError(f"ORA-{code:05d}: standby error")
    mapped = create_mapped_exception(native)
    assert isinstance(mapped, getattr(exceptions, expected_name))
    assert mapped.__cause__ is native


def test_thick_warm_tag_preserves_dynamic_alter_session_fields() -> None:
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.fetchall.return_value = [("TIME_ZONE", "TIME_ZONE", "+00:00")]
    connection = MagicMock()
    connection.thin = False
    connection.tag = "EDITION=V2"
    connection.cursor.return_value = cursor
    pool = MagicMock()
    pool.thin = False
    pool.acquire.return_value = connection
    zones = iter(["UTC", "+01:00"])
    hook = OracleSessionContextConfig(edition="V2", time_zone=lambda: next(zones))
    config = OracleSyncConfig(connection_instance=pool, driver_features={"session_context_hook": hook})
    for _ in range(2):
        with config.provide_connection():
            pass
    executed = [call_item.args[0] for call_item in cursor.execute.call_args_list]
    assert sum("SESSIONTIMEZONE" in sql for sql in executed) == 1
    assert len(executed) == 5
    assert "TIME_ZONE = ''UTC''" in executed[1]
    assert "TIME_ZONE = ''+00:00''" in executed[2]
    assert "EDITION" not in executed[2]
    assert "TIME_ZONE = ''+01:00''" in executed[3]
    assert "TIME_ZONE = ''+00:00''" in executed[4]
    assert "EDITION" not in executed[4]


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "dsn",
    [
        "writer:1521/APP_RW",
        "//writer:1521/APP_RW",
        "tcp://writer:1521/APP_RW",
        "tcps://writer:1522/APP_RW?ssl_server_dn_match=yes",
        "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=writer)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=APP_RW)))",
    ],
)
def test_oracle_replica_derivation_rewrites_service_without_native_conflicts(config_type, dsn: str) -> None:
    primary = config_type(connection_config={"dsn": dsn, "user": "app"})
    reader = primary.derive_pool(service_name="APP_RO", is_replica=True)
    assert reader.connection_config["dsn"] == dsn.replace("APP_RW", "APP_RO")
    assert reader.is_replica is True
    assert "APP_RW" in primary.connection_config["dsn"]
    host_reader = primary.derive_pool(host="standby", service_name="APP_TC")
    assert host_reader.connection_config["host"] == "standby"
    assert host_reader.connection_config["service_name"] == "APP_TC"


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
def test_oracle_topology_clone_service_and_opaque_alias_guard(config_type) -> None:
    from sqlspec.adapters.oracledb import OracleEndpoint, OracleTopologyConfig

    primary = config_type(connection_config={"topology": OracleTopologyConfig([OracleEndpoint("writer")], "APP_RW")})
    reader = primary.derive_pool(service_name="APP_RO")
    assert "APP_RO" in reader.connection_config["dsn"]
    with pytest.raises(ImproperConfigurationError, match="alias"):
        config_type(connection_config={"dsn": "OPAQUE_ALIAS"}).derive_pool(service_name="APP_RO")
    with pytest.raises(ImproperConfigurationError):
        config_type(replicas=True)


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("retry", [False, True])
@pytest.mark.parametrize("code", [3172, 16456, 16000])
async def test_oracle_standby_retry_is_pre_checkout_and_explicit(async_mode: bool, retry: bool, code: int) -> None:
    import oracledb

    from sqlspec.adapters.oracledb import OracleAcquireOptions
    from sqlspec.exceptions import ReadOnlyTransactionError, ReplicaUnavailableError

    native = oracledb.DatabaseError(f"ORA-{code:05d}: standby checkout rejected")
    connection = MagicMock()
    connection.thin = True
    connection.rollback = AsyncMock() if async_mode else Mock()
    writer_pool = MagicMock()
    writer_pool.thin = True
    writer_pool.acquire = AsyncMock(return_value=connection) if async_mode else Mock(return_value=connection)
    writer_pool.release = AsyncMock() if async_mode else Mock()
    reader_pool = MagicMock()
    reader_pool.thin = True
    reader_pool.acquire = AsyncMock(side_effect=native) if async_mode else Mock(side_effect=native)
    config_type: Any = OracleAsyncConfig if async_mode else OracleSyncConfig
    reader = config_type(connection_instance=reader_pool)
    primary = config_type(
        connection_instance=writer_pool, replicas=[reader], driver_features={"retry_on_standby_lag": retry}
    )
    options = OracleAcquireOptions(cclass="REPORTING")

    async def exercise() -> None:
        if async_mode:
            async with primary.provide_replica_session(acquire_options=options) as session:
                assert session.connection is connection
        else:
            with primary.provide_replica_session(acquire_options=options) as session:
                assert session.connection is connection

    if retry and code != 16000:
        await exercise()
        writer_pool.acquire.assert_called_once_with(cclass="REPORTING")
    else:
        expected = ReadOnlyTransactionError if code == 16000 else ReplicaUnavailableError
        with pytest.raises(expected) as caught:
            await exercise()
        assert caught.value.__cause__ is native
        writer_pool.acquire.assert_not_called()
    reader_pool.acquire.assert_called_once_with(cclass="REPORTING")


@pytest.mark.parametrize("async_mode", [False, True])
async def test_oracle_query_time_standby_error_never_replays_on_primary(async_mode: bool) -> None:
    import oracledb

    connection = MagicMock()
    connection.thin = True
    connection.rollback = AsyncMock() if async_mode else Mock()
    reader_pool = MagicMock()
    reader_pool.thin = True
    reader_pool.acquire = AsyncMock(return_value=connection) if async_mode else Mock(return_value=connection)
    reader_pool.release = AsyncMock() if async_mode else Mock()
    writer_pool = MagicMock()
    writer_pool.thin = True
    config_type: Any = OracleAsyncConfig if async_mode else OracleSyncConfig
    reader = config_type(connection_instance=reader_pool)
    primary = config_type(
        connection_instance=writer_pool, replicas=[reader], driver_features={"retry_on_standby_lag": True}
    )
    native = oracledb.DatabaseError("ORA-03172: query-time lag")
    with pytest.raises(oracledb.DatabaseError) as caught:
        if async_mode:
            async with primary.provide_replica_session():
                raise native
        else:
            with primary.provide_replica_session():
                raise native
    assert caught.value is native
    reader_pool.release.assert_called_once_with(connection)
    writer_pool.acquire.assert_not_called()


@pytest.mark.parametrize("async_mode", [False, True])
@pytest.mark.parametrize("operation", ["rollback", "commit", "suspend"])
@pytest.mark.parametrize("native_error", [False, True])
@pytest.mark.parametrize("tenant_scoped", [False, True])
async def test_failed_sessionless_cleanup_is_dropped_after_caught_body_error(
    async_mode: bool, operation: str, native_error: bool, tenant_scoped: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    connection = MagicMock()
    connection.thin = True
    connection.begin_sessionless_transaction = AsyncMock(return_value=b"tx") if async_mode else Mock(return_value=b"tx")
    failure = (
        NativeOracleError("transaction cleanup failed") if native_error else RuntimeError("transaction cleanup failed")
    )
    expected_error = SQLSpecError if native_error else RuntimeError
    connection.rollback = AsyncMock(side_effect=failure) if async_mode else Mock(side_effect=failure)
    connection.commit = AsyncMock(side_effect=failure) if async_mode else Mock(side_effect=failure)
    connection.suspend_sessionless_transaction = (
        AsyncMock(side_effect=failure) if async_mode else Mock(side_effect=failure)
    )
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    connection.cursor.return_value = cursor
    cursor.execute = AsyncMock() if async_mode else Mock()
    pool = MagicMock()
    pool.thin = True
    pool.acquire = AsyncMock(return_value=connection) if async_mode else Mock(return_value=connection)
    pool.release = AsyncMock() if async_mode else Mock()
    pool.drop = AsyncMock() if async_mode else Mock()
    config_type = OracleAsyncConfig if async_mode else OracleSyncConfig
    features: dict[str, Any] = {"session_context_hook": OracleSessionContextConfig(clear_identifier=True)}
    if tenant_scoped:
        features["tenant_strategy"] = "client_context"
    config = cast("Any", config_type(connection_instance=None if tenant_scoped else pool, driver_features=features))
    if tenant_scoped:
        monkeypatch.setattr(
            config_type, "provide_pool", AsyncMock(return_value=pool) if async_mode else Mock(return_value=pool)
        )
    body = ValueError("request failed")
    scope = TenantContext.scope("acme") if tenant_scoped else TenantContext.bypass()
    with scope, pytest.raises(expected_error, match="transaction cleanup failed"):
        if async_mode:
            async with config.provide_session() as session:
                if operation in {"rollback", "suspend"}:
                    with pytest.raises(ValueError) as captured:
                        async with session.sessionless_transaction(rollback_on_error=operation == "rollback"):
                            raise body
                    assert captured.value is body
                    assert any("cleanup" in note for note in body.__notes__)
                else:
                    await session.begin_sessionless_transaction()
                    with pytest.raises(expected_error):
                        await session.commit()
        else:
            with config.provide_session() as session:
                if operation in {"rollback", "suspend"}:
                    with pytest.raises(ValueError) as captured:
                        with session.sessionless_transaction(rollback_on_error=operation == "rollback"):
                            raise body
                    assert captured.value is body
                    assert any("cleanup" in note for note in body.__notes__)
                else:
                    session.begin_sessionless_transaction()
                    with pytest.raises(expected_error):
                        session.commit()
    pool.drop.assert_called_once_with(connection)
    pool.release.assert_not_called()
    cursor.execute.assert_not_called()


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
def test_signature_namespace_includes_both_sessionless_contexts(config_type: Any) -> None:
    from sqlspec.adapters.oracledb import (
        OracleAsyncSessionlessTransactionContext,
        OracleSyncSessionlessTransactionContext,
    )

    namespace = config_type().get_signature_namespace()
    assert namespace["OracleSyncSessionlessTransactionContext"] is OracleSyncSessionlessTransactionContext
    assert namespace["OracleAsyncSessionlessTransactionContext"] is OracleAsyncSessionlessTransactionContext


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize("session_provider", [False, True])
async def test_public_providers_forward_prebuilt_acquire_options(asynchronous: bool, session_provider: bool) -> None:
    from sqlspec.adapters.oracledb import OracleAcquireOptions

    connection = MagicMock()
    connection.thin = True
    pool = MagicMock()
    pool.thin = True
    pool.acquire = AsyncMock(return_value=connection) if asynchronous else Mock(return_value=connection)
    pool.release = AsyncMock() if asynchronous else Mock()
    config = cast("Any", (OracleAsyncConfig if asynchronous else OracleSyncConfig)(connection_instance=pool))
    options = OracleAcquireOptions(cclass="ANALYTICS")
    context = (
        config.provide_session(acquire_options=options)
        if session_provider
        else config.provide_connection(acquire_options=options)
    )
    if asynchronous:
        async with context:
            pass
    else:
        with context:
            pass
    pool.acquire.assert_called_once_with(cclass="ANALYTICS")


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_connection_context_passes_desired_tag_on_thick_pool_release(asynchronous: bool) -> None:
    connection = MagicMock()
    connection.thin = False
    connection.rollback = AsyncMock() if asynchronous else Mock()
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.execute = AsyncMock() if asynchronous else Mock()
    connection.cursor.return_value = cursor
    pool = MagicMock()
    pool.thin = False
    pool.acquire = AsyncMock(return_value=connection) if asynchronous else Mock(return_value=connection)
    pool.release = AsyncMock() if asynchronous else Mock()
    config = cast(
        "Any",
        (OracleAsyncConfig if asynchronous else OracleSyncConfig)(
            connection_instance=pool,
            driver_features={"session_context_hook": OracleSessionContextConfig(edition="E1", time_zone="UTC")},
        ),
    )
    context = config.provide_connection()
    if asynchronous:
        async with context:
            pass
    else:
        with context:
            pass
    pool.release.assert_called_once_with(connection, tag="EDITION=E1;TIME_ZONE=UTC")


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig], ids=["sync", "async"])
@pytest.mark.parametrize("boundary", ["statement", "STATEMENT", " Statement "])
def test_oracle_config_rejects_statement_pool_boundary_with_tenant_strategy(config_cls: Any, boundary: str) -> None:
    """pool_boundary='statement' is rejected when tenant_strategy is active and accepted otherwise."""
    with pytest.raises(ImproperConfigurationError, match="Statement-boundary DRCP"):
        config_cls(
            connection_config=cast("Any", {"pool_boundary": boundary}),
            driver_features={"tenant_strategy": "identifier"},
        )

    no_tenant = config_cls(connection_config=cast("Any", {"pool_boundary": boundary}))
    assert no_tenant.connection_config["pool_boundary"] == "statement"

    tx_boundary = config_cls(
        connection_config={"pool_boundary": "transaction"}, driver_features={"tenant_strategy": "identifier"}
    )
    assert tx_boundary.connection_config["pool_boundary"] == "transaction"


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("provider", ["provide_connection", "provide_session"])
@pytest.mark.parametrize("autocommit", [False, True], ids=["autocommit-off", "autocommit-on"])
async def test_oracle_non_lease_release_rolls_back_iff_autocommit_off(
    mode: str, provider: str, autocommit: bool
) -> None:
    """Oracle non-lease checkin rolls back when autocommit is off and skips rollback when autocommit is on."""
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.__exit__.return_value = False
    cursor.execute = AsyncMock() if mode == "async" else MagicMock()

    conn = MagicMock(autocommit=autocommit, version="23.5.0.0.0", transaction_in_progress=False)
    conn.cursor.return_value = cursor
    conn.rollback = AsyncMock() if mode == "async" else MagicMock()

    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=conn) if mode == "async" else MagicMock(return_value=conn)
    pool.release = AsyncMock() if mode == "async" else MagicMock()
    pool.drop = AsyncMock() if mode == "async" else MagicMock()

    config_cls: Any = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    config = config_cls(
        connection_instance=pool,
        driver_features={"session_context_hook": {"module": "billing", "reset_on_release": True}},
    )
    if mode == "async":
        async with getattr(config, provider)() as target:
            pass
    else:
        with getattr(config, provider)() as target:
            pass

    if provider == "provide_session":
        assert target.connection is _CLOSED_CONNECTION

    expected_rollbacks = 0 if autocommit else 1
    assert conn.rollback.call_count == expected_rollbacks
    assert pool.release.call_count == 1
    assert pool.drop.call_count == 0


@pytest.mark.parametrize("mode", ["sync", "async"])
@pytest.mark.parametrize("provider", ["provide_connection", "provide_session"])
@pytest.mark.parametrize("failure_stage", ["hook", "rollback", "cancelled"])
@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
async def test_oracle_release_drops_connection_when_hook_or_rollback_fails(
    mode: str, provider: str, failure_stage: str, body_raises: bool
) -> None:
    """Oracle release calls pool.drop instead of pool.release when release hook or rollback raises or cancels."""
    if mode == "sync" and failure_stage == "cancelled":
        return

    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.__exit__.return_value = False
    hook_exc: BaseException = (
        asyncio.CancelledError() if failure_stage == "cancelled" else RuntimeError("release hook failed")
    )

    def fail_on_release(sql: str, _binds: Any = None) -> None:
        if "RESET_PACKAGE" in sql and failure_stage in {"hook", "cancelled"}:
            raise hook_exc

    cursor.execute = (
        AsyncMock(side_effect=fail_on_release) if mode == "async" else MagicMock(side_effect=fail_on_release)
    )
    conn = MagicMock(autocommit=False, version="23.5.0.0.0", transaction_in_progress=False)
    conn.cursor.return_value = cursor
    rollback_side_effect = RuntimeError("rollback failed") if failure_stage == "rollback" else None
    conn.rollback = (
        AsyncMock(side_effect=rollback_side_effect) if mode == "async" else MagicMock(side_effect=rollback_side_effect)
    )

    pool = MagicMock()
    pool.acquire = AsyncMock(return_value=conn) if mode == "async" else MagicMock(return_value=conn)
    pool.release = AsyncMock() if mode == "async" else MagicMock()
    pool.drop = AsyncMock() if mode == "async" else MagicMock()

    config_cls: Any = OracleAsyncConfig if mode == "async" else OracleSyncConfig
    config = config_cls(
        connection_instance=pool,
        driver_features={"session_context_hook": {"client_identifier": "u1", "reset_package": True}},
    )
    expected_exc: type[BaseException] = (
        asyncio.CancelledError if failure_stage == "cancelled" else (ValueError if body_raises else RuntimeError)
    )
    with pytest.raises(expected_exc):
        if mode == "async":
            async with getattr(config, provider)():
                if body_raises:
                    raise ValueError("caller body failed")
        else:
            with getattr(config, provider)():
                if body_raises:
                    raise ValueError("caller body failed")

    assert pool.drop.call_count == 1
    assert pool.release.call_count == 0


@pytest.mark.parametrize("async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_none_initial_transaction_priority_restores_default_and_skips_spurious_rollback(
    async_mode: bool,
) -> None:
    """Pooled borrows restore DEFAULT when initial priority was None and avoid spurious rollbacks for string defaults."""

    class NativeConnection:
        def __init__(self) -> None:
            self.thin = True
            self.autocommit = True
            self.transaction_priority: object = None
            self.rollback = AsyncMock() if async_mode else MagicMock()

    conn_override = NativeConnection()
    pool_override = MagicMock()
    pool_override.thin = True
    if async_mode:
        pool_override.acquire = AsyncMock(return_value=conn_override)
        pool_override.release = AsyncMock()
        pool_override.drop = AsyncMock()
        config_override = OracleAsyncConfig(connection_instance=pool_override)
        async with config_override.provide_connection(transaction_priority="HIGH") as acquired:
            assert acquired.transaction_priority == TransactionPriority.HIGH
    else:
        pool_override.acquire.return_value = conn_override
        config_override = OracleSyncConfig(connection_instance=pool_override)
        with config_override.provide_connection(transaction_priority="HIGH") as acquired:
            assert acquired.transaction_priority == TransactionPriority.HIGH

    conn_override.rollback.assert_called_once_with()
    assert conn_override.transaction_priority == TransactionPriority.DEFAULT
    pool_override.release.assert_called_once_with(conn_override)

    conn_initial = NativeConnection()
    pool_initial = MagicMock()
    pool_initial.thin = True
    if async_mode:
        pool_initial.acquire = AsyncMock(return_value=conn_initial)
        pool_initial.release = AsyncMock()
        pool_initial.drop = AsyncMock()
        config_initial = OracleAsyncConfig(
            connection_instance=pool_initial, connection_config={"transaction_priority": "HIGH"}
        )
        async with config_initial.provide_connection() as acquired:
            assert acquired.transaction_priority == TransactionPriority.HIGH
    else:
        pool_initial.acquire.return_value = conn_initial
        config_initial = OracleSyncConfig(
            connection_instance=pool_initial, connection_config={"transaction_priority": "HIGH"}
        )
        with config_initial.provide_connection() as acquired:
            assert acquired.transaction_priority == TransactionPriority.HIGH

    conn_initial.rollback.assert_not_called()
    assert conn_initial.transaction_priority == TransactionPriority.HIGH
    pool_initial.release.assert_called_once_with(conn_initial)


@pytest.mark.parametrize("async_mode", [False, True], ids=["sync", "async"])
async def test_oracle_pool_acquire_maps_interface_error(async_mode: bool) -> None:
    """Pool acquire InterfaceError failures map to DatabaseConnectionError for replica failover."""
    native = InterfaceError("DPY-4011: the database or network closed the connection")
    pool = MagicMock()
    if async_mode:
        pool.acquire = AsyncMock(side_effect=native)
        config_async = OracleAsyncConfig(connection_instance=pool)
        with pytest.raises(DatabaseConnectionError) as exc_info:
            async with config_async.provide_connection():
                pass
    else:
        pool.acquire.side_effect = native
        config_sync = OracleSyncConfig(connection_instance=pool)
        with pytest.raises(DatabaseConnectionError) as exc_info:
            with config_sync.provide_connection():
                pass
    assert exc_info.value.__cause__ is native


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig], ids=["sync", "async"])
async def test_oracle_failed_wallet_zip_init_cleans_up_without_dropping_shared_owner(config_type: Any) -> None:
    """Failed config construction releases its wallet temp dir without evicting an active shared owner."""
    p12_bytes = _make_p12_wallet_bytes(b"WalletSecretFailPath")
    tns_text = (
        "fail_guard_tp = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.oraclecloud.com)(PORT=1522))"
        "(CONNECT_DATA=(SERVICE_NAME=fail_guard_tp.adb.oraclecloud.com)))\n"
    )
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_bytes)
        zf.writestr("tnsnames.ora", tns_text)
    archive_bytes = buf.getvalue()
    expected_dir = oracle_core_module._default_temp_wallet_dir(
        "sqlspec_oracle_wallet_", oracle_core_module._compute_wallet_digest(archive_bytes, "WalletSecretFailPath")
    )

    with pytest.raises(ImproperConfigurationError, match="not found in tnsnames\\.ora"):
        config_type(
            connection_config={
                "user": "admin",
                "password": "pw",
                "wallet_zip": archive_bytes,
                "wallet_password": "WalletSecretFailPath",
                "tns_alias": "missing_alias",
            }
        )
    assert not expected_dir.exists()
    assert expected_dir.resolve() not in oracle_core_module._WALLET_DIR_REFCOUNTS

    active_pool = MagicMock()
    if config_type is OracleAsyncConfig:
        active_pool.close = AsyncMock()
    active_cfg = config_type(
        connection_instance=active_pool,
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": archive_bytes,
            "wallet_password": "WalletSecretFailPath",
            "tns_alias": "fail_guard_tp",
        },
    )
    assert expected_dir.is_dir()
    assert oracle_core_module._WALLET_DIR_REFCOUNTS.get(expected_dir.resolve()) == 1

    with pytest.raises(ImproperConfigurationError, match="not found in tnsnames\\.ora"):
        config_type(
            connection_config={
                "user": "admin",
                "password": "pw",
                "wallet_zip": archive_bytes,
                "wallet_password": "WalletSecretFailPath",
                "tns_alias": "missing_alias",
            }
        )
    assert expected_dir.is_dir()
    assert oracle_core_module._WALLET_DIR_REFCOUNTS.get(expected_dir.resolve()) == 1

    if config_type is OracleAsyncConfig:
        await active_cfg._close_pool()
    else:
        active_cfg._close_pool()
    assert not expected_dir.exists()
    assert expected_dir.resolve() not in oracle_core_module._WALLET_DIR_REFCOUNTS


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig], ids=["sync", "async"])
async def test_oracle_p12_only_wallet_directory_isolates_temp_dir_and_cleans_on_close(
    tmp_path: Path, config_type: Any
) -> None:
    """A p12-only source wallet directory is never mutated and uses a refcounted private temp dir."""
    src_dir = tmp_path / "readonly_p12_wallet"
    src_dir.mkdir()
    (src_dir / "ewallet.p12").write_bytes(_make_p12_wallet_bytes(b"DirSecret123"))
    (src_dir / "tnsnames.ora").write_text(
        "isolated_tp = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb.oraclecloud.com)(PORT=1522))"
        "(CONNECT_DATA=(SERVICE_NAME=isolated_tp.adb.oraclecloud.com)))\n",
        encoding="utf-8",
    )

    pool_mock = MagicMock()
    if config_type is OracleAsyncConfig:
        pool_mock.close = AsyncMock()

    cfg = config_type(
        connection_instance=pool_mock,
        connection_config={
            "user": "admin",
            "password": "pw",
            "wallet_zip": str(src_dir),
            "wallet_password": "DirSecret123",
            "tns_alias": "isolated_tp",
        },
    )

    assert not (src_dir / "ewallet.pem").exists()
    extracted_dir = cfg._extracted_wallet_dir
    assert extracted_dir is not None
    assert extracted_dir.resolve() != src_dir.resolve()
    assert extracted_dir.is_dir()
    assert (extracted_dir.stat().st_mode & 0o777) == 0o700
    assert (extracted_dir / "ewallet.pem").is_file()
    assert ((extracted_dir / "ewallet.pem").stat().st_mode & 0o777) == 0o600
    assert cfg.connection_config["wallet_location"] == str(extracted_dir)
    assert cfg.connection_config["config_dir"] == str(extracted_dir)
    assert oracle_core_module._WALLET_DIR_REFCOUNTS.get(extracted_dir.resolve()) == 1

    if config_type is OracleAsyncConfig:
        await cfg.close_pool()
    else:
        cfg.close_pool()

    assert not extracted_dir.exists()
    assert (src_dir / "ewallet.p12").is_file()
    assert not (src_dir / "ewallet.pem").exists()


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_oracle_session_hook_restores_edition_timezone_and_nls_with_cached_initial_settings(
    asynchronous: bool,
) -> None:
    """First borrow captures initial EDITION, TIME_ZONE, and NLS settings once and restores them on release."""
    executed_sql: list[tuple[str, dict[str, Any]]] = []
    initial_settings_rows = [
        ("EDITION", "EDITION", "ORA$BASE"),
        ("TIME_ZONE", "TIME_ZONE", "-05:00"),
        ("NLS", "NLS_DATE_FORMAT", "DD-MON-RR"),
        ("NLS", "NLS_LANGUAGE", "AMERICAN"),
    ]
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.__exit__.return_value = False

    def record_exec(sql: str, params: dict[str, Any] | None = None) -> None:
        executed_sql.append((sql, dict(params or {})))

    if asynchronous:

        async def async_exec(sql: str, params: dict[str, Any] | None = None) -> None:
            record_exec(sql, params)

        cursor.execute = AsyncMock(side_effect=async_exec)
        cursor.fetchall = AsyncMock(return_value=initial_settings_rows)
    else:
        cursor.execute = MagicMock(side_effect=record_exec)
        cursor.fetchall = MagicMock(return_value=initial_settings_rows)

    conn = MagicMock()
    conn.thin = True
    conn.edition = "ORA$BASE"
    conn.cursor.return_value = cursor
    conn.rollback = AsyncMock() if asynchronous else Mock()

    pool = MagicMock()
    pool.thin = True
    pool.acquire = AsyncMock(return_value=conn) if asynchronous else Mock(return_value=conn)
    pool.release = AsyncMock() if asynchronous else Mock()
    pool.drop = AsyncMock() if asynchronous else Mock()

    zones = iter(["UTC", "+02:00"])
    hook = OracleSessionContextConfig(
        edition="V2",
        time_zone=lambda: next(zones),
        nls_parameters={"NLS_DATE_FORMAT": "YYYY-MM-DD", "NLS_LANGUAGE": "FRENCH"},
        reset_on_release=True,
    )
    cfg_cls: Any = OracleAsyncConfig if asynchronous else OracleSyncConfig
    cfg = cfg_cls(connection_instance=pool, driver_features={"session_context_hook": hook})

    for _ in range(2):
        ctx = cfg.provide_connection()
        if asynchronous:
            async with ctx:
                pass
        else:
            with ctx:
                pass

    probe_calls = [item for item in executed_sql if "NLS_SESSION_PARAMETERS" in item[0]]
    assert len(probe_calls) == 1
    assert set(probe_calls[0][1].values()) == {"NLS_DATE_FORMAT", "NLS_LANGUAGE"}
    assert len(executed_sql) == 5

    checkout_1 = executed_sql[1][0]
    release_1 = executed_sql[2][0]
    checkout_2 = executed_sql[3][0]
    release_2 = executed_sql[4][0]

    assert "TIME_ZONE = ''UTC''" in checkout_1
    assert "EDITION = V2" in checkout_1
    assert "NLS_DATE_FORMAT = ''YYYY-MM-DD''" in checkout_1
    assert "NLS_LANGUAGE = ''FRENCH''" in checkout_1

    for release_sql in (release_1, release_2):
        assert "TIME_ZONE = ''-05:00''" in release_sql
        assert "EDITION = ORA$BASE" in release_sql
        assert "NLS_LANGUAGE = ''AMERICAN''" in release_sql
        assert "NLS_DATE_FORMAT = ''DD-MON-RR''" in release_sql
        assert release_sql.index("NLS_LANGUAGE") < release_sql.index("NLS_DATE_FORMAT")

    assert "TIME_ZONE = ''+02:00''" in checkout_2

    oracle_core_module.forget_oracle_session_state(conn)
    assert id(conn) not in oracle_core_module._INITIAL_ALTER_SESSION_BY_CONN_ID
    assert id(conn) not in oracle_core_module._ACTIVE_ALTER_FIELDS_BY_CONN_ID


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
async def test_oracle_session_hook_skips_initial_settings_probe_when_reset_disabled(asynchronous: bool) -> None:
    """When reset_on_release is False, edition/time_zone/nls checkout skips initial-settings probing and release reset."""
    executed_sql: list[str] = []
    cursor = MagicMock()
    cursor.__enter__.return_value = cursor
    cursor.__exit__.return_value = False

    def record_exec(sql: str, _params: dict[str, Any] | None = None) -> None:
        executed_sql.append(sql)

    if asynchronous:

        async def async_exec(sql: str, _params: dict[str, Any] | None = None) -> None:
            record_exec(sql)

        cursor.execute = AsyncMock(side_effect=async_exec)
    else:
        cursor.execute = MagicMock(side_effect=record_exec)

    conn = MagicMock()
    conn.thin = True
    conn.edition = "ORA$BASE"
    conn.cursor.return_value = cursor
    conn.rollback = AsyncMock() if asynchronous else Mock()

    pool = MagicMock()
    pool.thin = True
    pool.acquire = AsyncMock(return_value=conn) if asynchronous else Mock(return_value=conn)
    pool.release = AsyncMock() if asynchronous else Mock()

    hook = OracleSessionContextConfig(
        edition="V2", time_zone="UTC", nls_parameters={"NLS_DATE_FORMAT": "YYYY-MM-DD"}, reset_on_release=False
    )
    cfg_cls: Any = OracleAsyncConfig if asynchronous else OracleSyncConfig
    cfg = cfg_cls(connection_instance=pool, driver_features={"session_context_hook": hook})

    ctx = cfg.provide_connection()
    if asynchronous:
        async with ctx:
            pass
    else:
        with ctx:
            pass

    assert len(executed_sql) == 1
    assert "ALTER SESSION SET" in executed_sql[0]
    assert not any("NLS_SESSION_PARAMETERS" in sql for sql in executed_sql)


@pytest.mark.parametrize("asynchronous", [False, True], ids=["sync", "async"])
@pytest.mark.parametrize("error_code", ["DPI-1066", "DPI-1050", "DPY-3043"])
async def test_oracle_pool_checkout_tolerates_unsupported_transaction_priority(
    asynchronous: bool, error_code: str
) -> None:
    """Pool checkout succeeds when transaction_priority is unset on servers without priority support."""

    def _unsupported_error() -> BaseException:
        error_obj = SimpleNamespace(full_code=error_code, code=0, message=f"{error_code}: unsupported")
        if error_code == "DPY-3043":
            return oracledb.NotSupportedError(error_obj)
        return oracledb.DatabaseError(error_obj)

    class Thick19cPool:
        def __init__(self) -> None:
            self.thin = False
            self.priority_reads = 0
            self.connections: list[Thick19cConnection] = []
            self.release = AsyncMock() if asynchronous else Mock()
            self.drop = AsyncMock() if asynchronous else Mock()

            def _next_connection() -> "Thick19cConnection":
                connection = Thick19cConnection(self)
                self.connections.append(connection)
                return connection

            self.acquire = (
                AsyncMock(side_effect=_next_connection) if asynchronous else Mock(side_effect=_next_connection)
            )

    class Thick19cConnection:
        def __init__(self, owner: Thick19cPool) -> None:
            self._pool = owner
            self.thin = False
            self.tag = ""
            self.autocommit = True
            self.rollback = AsyncMock() if asynchronous else Mock()

        @property
        def transaction_priority(self) -> Any:
            self._pool.priority_reads += 1
            raise _unsupported_error()

        @transaction_priority.setter
        def transaction_priority(self, _value: Any) -> None:
            raise _unsupported_error()

    pool = Thick19cPool()

    cfg_cls: Any = OracleAsyncConfig if asynchronous else OracleSyncConfig
    cfg = cfg_cls(connection_instance=pool)

    try:
        acquired_connections: list[Any] = []
        for _ in range(2):
            ctx = cfg.provide_connection()
            if asynchronous:
                async with ctx as acquired:
                    acquired_connections.append(acquired)
            else:
                with ctx as acquired:
                    acquired_connections.append(acquired)

        assert len(acquired_connections) == 2
        assert acquired_connections[0] is not acquired_connections[1]
        assert pool.priority_reads == 1
        assert pool.release.call_count == 2
        assert pool.drop.call_count == 0

        with pytest.raises(OperationalError, match=error_code):
            ctx = cfg.provide_connection(transaction_priority="HIGH")
            if asynchronous:
                async with ctx:
                    pass
            else:
                with ctx:
                    pass

        assert pool.drop.call_count == 1
    finally:
        oracle_core_module.forget_oracle_session_state(pool)


def test_oracle_sync_connection_context_releases_captured_pool_after_close() -> None:
    """OracleSyncConnectionContext releases its connection to the captured pool even after close_pool()."""
    from sqlspec.adapters.oracledb.config import OracleSyncConnectionContext

    pool = MagicMock()
    conn = MagicMock()
    conn.autocommit = True
    conn.thin = True
    pool.acquire.return_value = conn
    config = OracleSyncConfig(connection_instance=pool)

    ctx = OracleSyncConnectionContext(config)
    ctx.acquire_connection()
    config.connection_instance = None
    ctx.release_connection()

    pool.release.assert_called_once_with(conn)


def test_oracle_derive_pool_override_extra_beats_inherited_key() -> None:
    """Override extra beats inherited keys and is flattened into connection_config."""
    parent = OracleSyncConfig(connection_config={"dsn": "localhost/XEPDB1", "expire_time": 10})
    derived = parent.derive_pool(connection_config_overrides={"extra": {"expire_time": 3}})
    assert derived.connection_config["expire_time"] == 3
    assert "extra" not in derived.connection_config


def test_oracle_thick_mode_preserves_tns_alias_and_skips_sqlnet_injection(tmp_path: Path) -> None:
    """Thick mode keeps TNS aliases intact and skips sqlnet.ora ssl_server_dn_match injection."""
    (tmp_path / "tnsnames.ora").write_text(
        "MYDB = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=db.internal)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=svc)))\n",
        encoding="utf-8",
    )
    (tmp_path / "sqlnet.ora").write_text("SSL_SERVER_DN_MATCH = YES\n", encoding="utf-8")
    cfg = build_connection_config({"tns_alias": "MYDB", "config_dir": str(tmp_path), "thick_mode": True})
    assert cfg["dsn"] == "MYDB"
    assert "ssl_server_dn_match" not in cfg


def test_oracle_tns_admin_env_and_system_wallet_location(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """TNS_ADMIN resolves tnsnames.ora and wallet_location='SYSTEM' is never treated as a path."""
    (tmp_path / "tnsnames.ora").write_text(
        "ENVDB = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=env.internal)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=svc)))\n",
        encoding="utf-8",
    )
    monkeypatch.setenv("TNS_ADMIN", str(tmp_path))
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    cfg = build_connection_config({"tns_alias": "ENVDB", "wallet_location": "SYSTEM"})
    assert "env.internal" in cfg["dsn"]


def test_oracle_ifile_recursion_and_cycle_guard(tmp_path: Path) -> None:
    """parse_tnsnames_ora and parse_sqlnet_ora follow IFILE directives without looping on cycles."""
    from sqlspec.adapters.oracledb.core import parse_sqlnet_ora, parse_tnsnames_ora

    included_tns = tmp_path / "included.ora"
    main_tns = tmp_path / "tnsnames.ora"
    included_tns.write_text(
        f"IFILE = {main_tns}\n"
        "INCDB = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=inc.internal)(PORT=1521))(CONNECT_DATA=(SERVICE_NAME=inc)))\n",
        encoding="utf-8",
    )
    main_tns.write_text(f"IFILE = {included_tns}\n", encoding="utf-8")
    assert "incdb" in parse_tnsnames_ora(main_tns)

    included_sqlnet = tmp_path / "sqlnet_inc.ora"
    main_sqlnet = tmp_path / "sqlnet.ora"
    included_sqlnet.write_text(f"IFILE = {main_sqlnet}\nSSL_SERVER_DN_MATCH = ON\n", encoding="utf-8")
    main_sqlnet.write_text(f"IFILE = {included_sqlnet}\n", encoding="utf-8")
    assert parse_sqlnet_ora(main_sqlnet)["SSL_SERVER_DN_MATCH"] == "ON"


def test_oracle_topology_config_supports_sid_and_rejects_both() -> None:
    """OracleTopologyConfig accepts sid exclusively with service_name and emits (SID=...)."""
    from sqlspec.adapters.oracledb.core import OracleEndpoint, OracleTopologyConfig, build_tns_description

    topo = OracleTopologyConfig([OracleEndpoint("db.internal", 1521)], sid="ORCL")
    desc = build_tns_description(topo)
    assert "(SID=ORCL)" in desc
    assert "SERVICE_NAME=" not in desc
    with pytest.raises(ImproperConfigurationError, match="not both"):
        OracleTopologyConfig([OracleEndpoint("db.internal", 1521)], service_name="svc", sid="ORCL")


def test_oracle_derive_pool_preserves_tls_and_handles_multi_endpoint_descriptor() -> None:
    """derive_pool keeps tcps protocol on host override and avoids list TypeError on multi-endpoint descriptors."""
    tls_parent = OracleSyncConfig(connection_config={"dsn": "tcps://a.example:2484/svc?retry_count=3&retry_delay=2"})
    tls_derived = tls_parent.derive_pool(host="b.example")
    assert tls_derived.connection_config["protocol"] == "tcps"
    assert tls_derived.connection_config["port"] == 2484
    assert tls_derived.connection_config["retry_count"] == 3

    multi_dsn = (
        "(DESCRIPTION=(ADDRESS_LIST="
        "(ADDRESS=(PROTOCOL=TCPS)(HOST=a.example)(PORT=2484))"
        "(ADDRESS=(PROTOCOL=TCPS)(HOST=b.example)(PORT=2485)))"
        "(CONNECT_DATA=(SERVICE_NAME=svc)))"
    )
    multi_parent = OracleSyncConfig(connection_config={"dsn": multi_dsn})
    multi_derived = multi_parent.derive_pool(host="c.example")
    assert multi_derived.connection_config["host"] == "c.example"
    assert multi_derived.connection_config["protocol"] == "tcps"
    assert not isinstance(multi_derived.connection_config.get("port"), list)


def test_oracle_extra_topology_preserved_on_service_name_derive() -> None:
    """Topology supplied under extra is captured after normalize_connection_config."""
    parent = OracleSyncConfig(
        connection_config={"extra": {"topology": {"endpoints": [{"host": "a.example"}], "service_name": "svc"}}}
    )
    assert parent._source_topology is not None
    derived = parent.derive_pool(service_name="svc_ro")
    assert "SERVICE_NAME=svc_ro" in derived.connection_config["dsn"]


def test_oracle_thick_mode_strips_thin_only_and_standalone_pool_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """Thick mode strips Thin-only keys and config_dir unless thick_mode_dsn_passthrough=False."""
    captured: list[dict[str, Any]] = []

    def _fake_connect(**kw: Any) -> Any:
        captured.append(kw)
        return MagicMock()

    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: False)
    monkeypatch.setattr(oracle_config_module.oracledb, "init_oracle_client", lambda **_kw: None)
    monkeypatch.setattr(oracle_config_module.oracledb, "connect", _fake_connect)

    cfg = OracleSyncConfig(
        connection_config={
            "dsn": "ORCL",
            "thick_mode": True,
            "config_dir": "/oracle/admin",
            "wallet_password": "pw",
            "ssl_context": object(),
            "disable_oob": True,
            "debug_jdwp": "localhost:4000",
            "pool_alias": "shared",
            "params": object(),
        }
    )
    cfg.create_connection()
    assert set(captured[0]).isdisjoint({
        "config_dir",
        "wallet_password",
        "ssl_context",
        "disable_oob",
        "debug_jdwp",
        "pool_alias",
        "params",
    })

    captured.clear()
    cfg_no_passthrough = OracleSyncConfig(
        connection_config={
            "dsn": "ORCL",
            "thick_mode": True,
            "thick_mode_dsn_passthrough": False,
            "config_dir": "/oracle/admin",
            "wallet_password": "pw",
        }
    )
    cfg_no_passthrough.create_connection()
    assert captured[0]["config_dir"] == "/oracle/admin"
    assert "wallet_password" not in captured[0]


def test_oracle_connection_params_include_26_2_fields() -> None:
    """OracleConnectionParams includes python-oracledb 26.2.0 token, OCI, Entra, and callback fields."""
    from typing import get_type_hints

    from sqlspec.adapters.oracledb.config import OracleConnectionParams

    annotations = set(get_type_hints(OracleConnectionParams, include_extras=True))
    expected = {
        "token_auth",
        "token_location",
        "use_eztls",
        "oci_compartment",
        "oci_config_file",
        "oci_database",
        "oci_profile",
        "azure_db_app_id_uri",
        "client_id",
        "client_secret",
        "tenant_id",
        "operation_callback",
        "round_trip_callback",
    }
    assert expected <= annotations


@pytest.mark.parametrize(
    ("config_cls", "base_cls"),
    [
        pytest.param(OracleSyncConfig, SyncDatabaseConfig, id="sync"),
        pytest.param(OracleAsyncConfig, AsyncDatabaseConfig, id="async"),
    ],
)
def test_oracle_provide_pool_inherits_locked_base(config_cls: type[Any], base_cls: type[Any]) -> None:
    """OracleSyncConfig and OracleAsyncConfig inherit provide_pool instead of using unlocked overrides."""
    assert "provide_pool" not in config_cls.__dict__
    assert config_cls.provide_pool is base_cls.provide_pool


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "extra_token_fields",
    [
        pytest.param({}, id="none"),
        pytest.param({"access_token": ""}, id="empty-access-token"),
        pytest.param({"token_auth": "   "}, id="blank-token-auth"),
        pytest.param({"token_location": None}, id="none-token-location"),
        pytest.param({"extra_auth_params": {}}, id="empty-extra-auth-params"),
    ],
)
async def test_oracle_externalauth_defaults_homogeneous_false_without_token_auth(
    asynchronous: bool, extra_token_fields: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Non-token externalauth pools default homogeneous=False without mutating caller PoolParams."""
    seen_kwargs: dict[str, Any] = {}

    def fake_create_pool(**kwargs: Any) -> object:
        seen_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(
        oracle_config_module.oracledb, "create_pool_async" if asynchronous else "create_pool", fake_create_pool
    )
    pool_params = oracledb.PoolParams(externalauth=True)
    assert pool_params.homogeneous is True
    config_cls = OracleAsyncConfig if asynchronous else OracleSyncConfig
    config = config_cls(connection_config={"params": pool_params, **extra_token_fields})
    result = config._create_pool()  # pyright: ignore[reportPrivateUsage]
    if isawaitable(result):
        await result

    assert seen_kwargs["homogeneous"] is False
    assert pool_params.homogeneous is True


@pytest.mark.parametrize("asynchronous", [False, True])
@pytest.mark.parametrize(
    "token_fields",
    [
        pytest.param({"access_token": "tok"}, id="access-token"),
        pytest.param({"token_auth": "OCI_TOKEN"}, id="token-auth"),
        pytest.param({"token_location": "/tmp/tokens"}, id="token-location"),
        pytest.param({"extra_auth_params": {"profile": "DEFAULT"}}, id="extra-auth-params"),
    ],
)
async def test_oracle_externalauth_with_token_auth_preserves_homogeneous(
    asynchronous: bool, token_fields: dict[str, Any], monkeypatch: pytest.MonkeyPatch
) -> None:
    """Token-auth pools never auto-default homogeneous=False."""
    seen_kwargs: dict[str, Any] = {}

    def fake_create_pool(**kwargs: Any) -> object:
        seen_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(
        oracle_config_module.oracledb, "create_pool_async" if asynchronous else "create_pool", fake_create_pool
    )
    config_cls = OracleAsyncConfig if asynchronous else OracleSyncConfig
    config = config_cls(connection_config={"externalauth": True, **token_fields})
    result = config._create_pool()  # pyright: ignore[reportPrivateUsage]
    if isawaitable(result):
        await result

    assert "homogeneous" not in seen_kwargs


@pytest.mark.parametrize(
    ("conn_cfg", "expected_msg"),
    [
        pytest.param(
            {"thick_mode": True, "externalauth": True, "homogeneous": True},
            "without token auth requires homogeneous=False",
            id="non-token-homogeneous-true",
        ),
        pytest.param(
            {"thick_mode": True, "externalauth": True, "homogeneous": True, "extra_auth_params": {}},
            "without token auth requires homogeneous=False",
            id="empty-extra-auth-homogeneous-true",
        ),
        pytest.param(
            {"thick_mode": True, "externalauth": True, "token_auth": "OCI_TOKEN", "homogeneous": False},
            "token authentication requires homogeneous=True",
            id="token-homogeneous-false",
        ),
        pytest.param(
            {"thick_mode": True, "externalauth": False, "access_token": "tok"},
            "token authentication requires externalauth=True",
            id="token-externalauth-false",
        ),
        pytest.param(
            {"thick_mode": True, "params": oracledb.PoolParams(token_auth="OCI_TOKEN", homogeneous=False)},
            "token authentication requires homogeneous=True",
            id="token-params-homogeneous-false",
        ),
    ],
)
def test_oracle_thick_mode_externalauth_coupled_validation(
    conn_cfg: dict[str, Any], expected_msg: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Thick-mode pools reject invalid externalauth/homogeneous/token-auth combinations."""
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: False)
    create_pool = Mock()
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", create_pool)
    config = OracleSyncConfig(connection_config=conn_cfg)

    with pytest.raises(ImproperConfigurationError, match=expected_msg):
        config._create_pool()  # pyright: ignore[reportPrivateUsage]

    create_pool.assert_not_called()


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_oracle_standalone_create_connection_strips_homogeneous_with_externalauth(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Standalone connect calls strip homogeneous even when externalauth=True is set."""
    seen_kwargs: dict[str, Any] = {}

    def fake_connect(**kwargs: Any) -> object:
        seen_kwargs.update(kwargs)
        return _StubConnection()

    async def fake_connect_async(**kwargs: Any) -> object:
        seen_kwargs.update(kwargs)
        return _StubConnection()

    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(
        oracle_config_module.oracledb,
        "connect_async" if asynchronous else "connect",
        fake_connect_async if asynchronous else fake_connect,
    )
    config_cls = OracleAsyncConfig if asynchronous else OracleSyncConfig
    config = config_cls(connection_config={"dsn": "localhost/xe", "externalauth": True, "homogeneous": False})
    result = config.create_connection()
    if isawaitable(result):
        await result

    assert seen_kwargs["externalauth"] is True
    assert "homogeneous" not in seen_kwargs


@pytest.mark.parametrize(
    ("raw_config", "expected_dsn", "expected_user"),
    [
        pytest.param(
            {"url": "top-host/svc", "extra": {"dsn": "extra-host/svc"}, "username": "top_user", "extra_noop": 1},
            "top-host/svc",
            "top_user",
            id="top-url-beats-extra-dsn",
        ),
        pytest.param(
            {
                "connection_string": "top-cs/svc",
                "topology": OracleTopologyConfig(
                    endpoints=(OracleEndpoint(host="topo-host", port=1521),), service_name="topo_svc"
                ),
                "username": "top_user",
                "extra": {"dsn": "extra-host/svc", "user": "extra_user"},
            },
            "top-cs/svc",
            "top_user",
            id="top-connection-string-and-username-beat-topology-and-extra",
        ),
        pytest.param(
            {
                "topology": OracleTopologyConfig(
                    endpoints=(OracleEndpoint(host="topo-host", port=1521),), service_name="topo_svc"
                ),
                "extra": {"dsn": "extra-host/svc", "username": "extra_user"},
            },
            "(SERVICE_NAME=topo_svc)",
            "extra_user",
            id="top-topology-beats-extra-dsn",
        ),
    ],
)
def test_oracle_build_connection_config_alias_precedence(
    raw_config: dict[str, Any], expected_dsn: str, expected_user: str
) -> None:
    """Top-level DSN and user aliases outrank topology and extra aliases."""
    extra_input = raw_config.get("extra")
    extra_snapshot = dict(extra_input) if isinstance(extra_input, dict) else None
    built = build_connection_config(raw_config)
    assert expected_dsn in built["dsn"]
    assert built["user"] == expected_user
    assert "url" not in built
    assert "connection_string" not in built
    assert "username" not in built
    if extra_snapshot is not None:
        assert raw_config["extra"] == extra_snapshot


@pytest.mark.parametrize(
    ("overrides", "absent_key", "expected_key", "expected_value"),
    [
        pytest.param({"username": "new_user"}, "username", "user", "new_user", id="username-replaces-user"),
        pytest.param({"url": "new-host/newsvc"}, "url", "dsn", "new-host/newsvc", id="url-replaces-dsn"),
        pytest.param(
            {"connection_string": "cs-host/cssvc"},
            "connection_string",
            "dsn",
            "cs-host/cssvc",
            id="connection-string-replaces-dsn",
        ),
        pytest.param({"instance_name": "inst2"}, None, "instance_name", "inst2", id="instance-name-clears-source-dsn"),
    ],
)
def test_oracle_derive_pool_clears_canonical_keys_for_aliases_and_instance_name(
    overrides: dict[str, Any], absent_key: str | None, expected_key: str, expected_value: str
) -> None:
    """derive_pool clears inherited canonical keys when alias or instance_name overrides are supplied."""
    base = OracleSyncConfig(
        connection_config={
            "user": "old_user",
            "password": "pw",
            "topology": OracleTopologyConfig(
                endpoints=(OracleEndpoint(host="old-host", port=1521),), service_name="old_svc"
            ),
        }
    )
    derived = base.derive_pool(connection_config_overrides=overrides)
    if absent_key is not None:
        assert absent_key not in derived.connection_config
    assert derived.connection_config[expected_key] == expected_value
    if "instance_name" in overrides:
        assert "old_svc" not in derived.connection_config.get("dsn", "")


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_oracle_create_pool_strips_connect_only_conn_class_and_pool(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """_create_pool strips connect-only conn_class and pool keys."""
    seen_kwargs: dict[str, Any] = {}

    def fake_create_pool(**kwargs: Any) -> object:
        seen_kwargs.update(kwargs)
        return object()

    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    monkeypatch.setattr(
        oracle_config_module.oracledb, "create_pool_async" if asynchronous else "create_pool", fake_create_pool
    )
    config_cls = OracleAsyncConfig if asynchronous else OracleSyncConfig
    config = config_cls(connection_config={"dsn": "localhost/xe", "conn_class": object, "pool": object()})
    result = config._create_pool()  # pyright: ignore[reportPrivateUsage]
    if isawaitable(result):
        await result

    assert "conn_class" not in seen_kwargs
    assert "pool" not in seen_kwargs


def test_oracle_extra_wallet_zip_extracted_and_cleaned_up_on_close_pool() -> None:
    """wallet_zip passed inside extra is tracked and removed when close_pool runs."""
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.pem", b"pem-bytes")
    extra = {"wallet_zip": buf.getvalue()}
    config = OracleSyncConfig(
        connection_instance=Mock(),
        connection_config={"user": "admin", "password": "pw", "dsn": "localhost/xe", "extra": extra},
    )
    wallet_dir = config._extracted_wallet_dir  # pyright: ignore[reportPrivateUsage]
    assert wallet_dir is not None
    assert wallet_dir.exists()
    assert "wallet_zip" in extra
    assert "wallet_zip" not in config.connection_config
    config._close_pool()  # pyright: ignore[reportPrivateUsage]
    assert not wallet_dir.exists()


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_oracle_create_connection_maps_oracledb_error(
    asynchronous: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    """create_connection wraps native oracledb.Error via create_mapped_exception."""
    native_error = InterfaceError("DPY-4011: connection closed")
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: True)
    if asynchronous:
        monkeypatch.setattr(oracle_config_module.oracledb, "connect_async", AsyncMock(side_effect=native_error))
    else:
        monkeypatch.setattr(oracle_config_module.oracledb, "connect", Mock(side_effect=native_error))
    config_cls = OracleAsyncConfig if asynchronous else OracleSyncConfig
    config = config_cls(connection_config={"dsn": "localhost/xe"})

    with pytest.raises(SQLSpecError) as caught:
        await _create_standalone_oracle_connection(config)

    assert not isinstance(caught.value, NativeOracleError)


async def test_oracle_async_rejects_already_active_thick_mode(monkeypatch: pytest.MonkeyPatch) -> None:
    """OracleAsyncConfig rejects active Thick mode even without thick_mode options."""
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: False)
    create_pool_async = Mock()
    connect_async = AsyncMock()
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool_async", create_pool_async)
    monkeypatch.setattr(oracle_config_module.oracledb, "connect_async", connect_async)
    config = OracleAsyncConfig(connection_config={"dsn": "localhost/xe"})

    with pytest.raises(ImproperConfigurationError, match="only supports Thin mode"):
        await config._create_pool()  # pyright: ignore[reportPrivateUsage]
    with pytest.raises(ImproperConfigurationError, match="only supports Thin mode"):
        await config.create_connection()

    create_pool_async.assert_not_called()
    connect_async.assert_not_called()


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"dsn": "host:1521/svc"}, id="implicit-tcp-easy-connect"),
        pytest.param({"dsn": "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCP)(HOST=h)(PORT=1521)))"}, id="explicit-tcp-tns"),
        pytest.param({"protocol": "tcp", "dsn": "tcps://host/svc"}, id="conflicting-protocol"),
    ],
)
def test_oracle_deepsec_requires_explicit_tcps(config_type: type[Any], params: dict[str, Any]) -> None:
    """Deep Data Security rejects default plain-TCP Easy Connect and conflicting protocols."""
    from sqlspec.adapters.oracledb import OracleEndUserSecurityConfig

    hook = OracleSessionContextConfig(end_user_security=OracleEndUserSecurityConfig("token"))
    with pytest.raises(ImproperConfigurationError, match="TCPS"):
        config_type(connection_config=params, driver_features={"session_context_hook": hook})


@pytest.mark.parametrize("config_type", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "params",
    [
        pytest.param({"protocol": "tcps", "dsn": "host:1522/svc"}, id="protocol-tcps"),
        pytest.param({"dsn": "tcps://host:1522/svc"}, id="tcps-uri"),
        pytest.param({"dsn": "(DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=h)(PORT=1522)))"}, id="tcps-tns"),
    ],
)
def test_oracle_deepsec_accepts_explicit_tcps(config_type: type[Any], params: dict[str, Any]) -> None:
    """Deep Data Security accepts explicit TCPS protocol, URI scheme, or TNS descriptor."""
    from sqlspec.adapters.oracledb import OracleEndUserSecurityConfig

    hook = OracleSessionContextConfig(end_user_security=OracleEndUserSecurityConfig("token"))
    config = config_type(connection_config=params, driver_features={"session_context_hook": hook})
    assert config.driver_features["session_context_hook"] is hook


def test_oracle_thick_mode_warns_when_config_dir_ignored(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """Warn when config_dir is set while Thick mode is already active with DSN passthrough."""
    monkeypatch.setattr(oracle_config_module.oracledb, "is_thin_mode", lambda: False)
    monkeypatch.setattr(oracle_config_module.oracledb, "create_pool", lambda **_kwargs: object())
    config = OracleSyncConfig(connection_config={"dsn": "ORCL", "config_dir": "/oracle/admin"})

    with caplog.at_level("WARNING", logger=oracle_config_module.__name__):
        config._create_pool()  # pyright: ignore[reportPrivateUsage]

    assert "config_dir" in caplog.text


def test_oracle_connection_params_docstrings_corrected() -> None:
    """OracleConnectionParams documents accurate pool_alias, token_auth, and use_eztls semantics."""
    source = Path(oracle_config_module.__file__).read_text(encoding="utf-8")
    assert "AZURE_TOKEN" not in source
    assert "AZURE_SERVICE_PRINCIPAL" in source
    assert "AZURE_MANAGED_IDENTITY" in source
    assert "Thin or Thick mode" in source
    assert "Enable Oracle EZTLS simplified TLS configuration in Thin mode." not in source


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
def test_oracle_config_explicit_dsn_and_aliases_beat_extra(config_cls: type[Any]) -> None:
    """Direct init and derive_pool keep explicit DSN, aliases, and topology ahead of extra keys."""
    direct = config_cls(
        connection_config={"dsn": "reader/ro", "extra": {"host": "stale", "service_name": "stale", "user": "eu"}}
    )
    assert direct.connection_config["dsn"] == "reader/ro"
    assert "host" not in direct.connection_config
    assert "service_name" not in direct.connection_config
    assert direct.connection_config["user"] == "eu"

    aliased = config_cls(
        connection_config={
            "url": "top-host/svc",
            "username": "top_user",
            "extra": {"dsn": "extra-host/svc", "user": "extra_user"},
        }
    )
    assert aliased.connection_config["dsn"] == "top-host/svc"
    assert aliased.connection_config["user"] == "top_user"

    topo = config_cls(
        connection_config={
            "topology": OracleTopologyConfig(
                endpoints=(OracleEndpoint(host="topo-host", port=1521),), service_name="topo_svc"
            ),
            "extra": {"dsn": "extra-host/svc", "host": "stale", "service_name": "stale", "username": "extra_user"},
        }
    )
    assert "(SERVICE_NAME=topo_svc)" in topo.connection_config["dsn"]
    assert "host" not in topo.connection_config
    assert "service_name" not in topo.connection_config
    assert topo.connection_config["user"] == "extra_user"

    parent = config_cls(connection_config={"dsn": "writer/rw", "user": "u"})
    derived = parent.derive_pool(dsn="reader/ro", extra={"host": "stale", "service_name": "stale"})
    assert derived.connection_config["dsn"] == "reader/ro"
    assert "host" not in derived.connection_config
    assert "service_name" not in derived.connection_config
    assert derived.connection_config["user"] == "u"

    with pytest.raises(ImproperConfigurationError, match="mapping"):
        config_cls(connection_config={"dsn": "reader/ro", "extra": "not-a-mapping"})


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "primary_kwargs",
    [
        {"dsn": "primary.example:1521/primary_svc"},
        {"url": "primary.example:1521/primary_svc"},
        {"connection_string": "primary.example:1521/primary_svc"},
        {"host": "primary.example", "service_name": "primary_svc"},
    ],
)
def test_oracle_shadowed_extra_topology_not_captured(config_cls: type[Any], primary_kwargs: dict[str, Any]) -> None:
    """Shadowed extra topology is ignored at init and never leaks into derive_pool."""
    shadow_topology = {
        "endpoints": [{"host": "shadow.example"}],
        "service_name": "shadow_svc",
        "retry_count": 9,
        "retry_delay": 4,
    }
    parent = config_cls(connection_config={**primary_kwargs, "extra": {"topology": shadow_topology}})
    assert parent._source_topology is None
    assert "retry_count" not in parent.connection_config
    assert "retry_delay" not in parent.connection_config

    derived_min = parent.derive_pool(min=2)
    derived_svc = parent.derive_pool(service_name="analytics_svc")
    derived_extra = parent.derive_pool(extra={"topology": shadow_topology})

    assert derived_min._source_topology is None
    assert "retry_count" not in derived_min.connection_config
    assert "retry_delay" not in derived_min.connection_config
    assert derived_svc._source_topology is None
    assert "retry_count" not in derived_svc.connection_config
    assert "retry_delay" not in derived_svc.connection_config
    assert derived_extra._source_topology is None
    assert "retry_count" not in derived_extra.connection_config
    assert "retry_delay" not in derived_extra.connection_config

    if "dsn" in parent.connection_config:
        assert derived_min.connection_config["dsn"] == parent.connection_config["dsn"]
        assert derived_extra.connection_config["dsn"] == parent.connection_config["dsn"]
        assert "primary.example" in derived_svc.connection_config["dsn"]
        assert "analytics_svc" in derived_svc.connection_config["dsn"]
        assert "shadow.example" not in derived_svc.connection_config["dsn"]
    else:
        assert "dsn" not in derived_min.connection_config
        assert "dsn" not in derived_svc.connection_config
        assert "dsn" not in derived_extra.connection_config
        assert derived_min.connection_config["host"] == "primary.example"
        assert derived_min.connection_config["service_name"] == "primary_svc"
        assert derived_svc.connection_config["host"] == "primary.example"
        assert derived_svc.connection_config["service_name"] == "analytics_svc"


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
def test_oracle_none_endpoint_keys_do_not_shadow_extra_topology(config_cls: type[Any]) -> None:
    """Explicit None endpoint keys do not block extra topology capture."""
    parent = config_cls(
        connection_config={
            "dsn": None,
            "host": None,
            "extra": {
                "dsn": None,
                "host": None,
                "topology": {"endpoints": [{"host": "a.example"}], "service_name": "svc"},
            },
        }
    )
    assert parent._source_topology is not None
    derived = parent.derive_pool(service_name="svc_ro")
    assert "SERVICE_NAME=svc_ro" in derived.connection_config["dsn"]


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
@pytest.mark.parametrize(
    "extra_endpoint",
    [
        {"dsn": "primary.example:1521/primary_svc"},
        {"url": "primary.example:1521/primary_svc"},
        {"connection_string": "primary.example:1521/primary_svc"},
        {"host": "primary.example", "service_name": "primary_svc"},
        {"sid": "ORCL"},
        {"port": 1522},
        {"protocol": "tcps"},
    ],
)
def test_oracle_extra_sibling_endpoint_suppresses_extra_topology(
    config_cls: type[Any], extra_endpoint: dict[str, Any]
) -> None:
    """Sibling endpoint keys inside extra suppress extra topology capture and merge."""
    shadow_topology = {
        "endpoints": [{"host": "shadow.example"}],
        "service_name": "shadow_svc",
        "retry_count": 9,
        "retry_delay": 4,
    }
    direct_built = build_connection_config({"extra": {**extra_endpoint, "topology": shadow_topology}})
    assert "retry_count" not in direct_built
    assert "retry_delay" not in direct_built
    assert "topology" not in direct_built

    parent = config_cls(connection_config={"extra": {**extra_endpoint, "topology": shadow_topology}})
    assert parent._source_topology is None
    assert "retry_count" not in parent.connection_config
    assert "retry_delay" not in parent.connection_config

    derived_svc = parent.derive_pool(service_name="analytics_svc")
    assert derived_svc._source_topology is None
    assert "retry_count" not in derived_svc.connection_config
    assert "retry_delay" not in derived_svc.connection_config

    if any(key in extra_endpoint for key in ("dsn", "url", "connection_string")):
        assert direct_built["dsn"] == "primary.example:1521/primary_svc"
        assert parent.connection_config["dsn"] == "primary.example:1521/primary_svc"
        assert "primary.example" in derived_svc.connection_config["dsn"]
        assert "analytics_svc" in derived_svc.connection_config["dsn"]
        assert "shadow.example" not in derived_svc.connection_config["dsn"]
    elif "host" in extra_endpoint:
        assert "dsn" not in direct_built
        assert "dsn" not in parent.connection_config
        assert "dsn" not in derived_svc.connection_config
        assert parent.connection_config["host"] == "primary.example"
        assert parent.connection_config["service_name"] == "primary_svc"
        assert derived_svc.connection_config["host"] == "primary.example"
        assert derived_svc.connection_config["service_name"] == "analytics_svc"
    else:
        assert "dsn" not in direct_built
        assert "dsn" not in parent.connection_config
        key, value = next(iter(extra_endpoint.items()))
        assert parent.connection_config[key] == value


@pytest.mark.parametrize("config_cls", [OracleSyncConfig, OracleAsyncConfig])
def test_oracle_derive_pool_extra_sibling_endpoint_and_protocol(config_cls: type[Any]) -> None:
    """derive_pool suppresses sibling extra topology and keeps extra protocol with extra dsn."""
    shadow_topology = {
        "endpoints": [{"host": "shadow.example"}],
        "service_name": "shadow_svc",
        "retry_count": 9,
        "retry_delay": 4,
    }
    parent = config_cls(connection_config={"dsn": "writer.example:1521/writer_svc"})
    derived = parent.derive_pool(
        extra={"dsn": "primary.example:1521/primary_svc", "protocol": "tcps", "topology": shadow_topology}
    )
    assert derived._source_topology is None
    assert derived.connection_config["dsn"] == "primary.example:1521/primary_svc"
    assert derived.connection_config["protocol"] == "tcps"
    assert "retry_count" not in derived.connection_config
    assert "retry_delay" not in derived.connection_config

    rewritten = derived.derive_pool(service_name="analytics_svc")
    assert "primary.example" in rewritten.connection_config["dsn"]
    assert "analytics_svc" in rewritten.connection_config["dsn"]
    assert "shadow.example" not in rewritten.connection_config["dsn"]
