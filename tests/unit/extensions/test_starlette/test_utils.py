"""Test utility functions for Starlette extension."""

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from sqlspec.adapters.asyncpg import AsyncpgConfig
from sqlspec.adapters.duckdb import DuckDBConfig
from sqlspec.adapters.sqlite import SqliteConfig
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions import _web_common as web_common
from sqlspec.extensions.starlette import (
    SQLSpecConfigState,
    get_connection_from_request,
    get_or_create_db_session,
    set_request_tenant,
)
from sqlspec.extensions.starlette._utils import _LAZY_BEGIN_ADAPTERS, get_request_tenant


def test_get_connection_from_request() -> None:
    """Test get_connection_from_request retrieves connection from request state."""
    mock_request = MagicMock()
    mock_connection = MagicMock()
    mock_config = MagicMock()

    config_state = SQLSpecConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    setattr(mock_request.state, "db_connection", mock_connection)

    result = get_connection_from_request(mock_request, config_state)

    assert result is mock_connection


def test_get_connection_from_request_raises_when_missing() -> None:
    """Test get_connection_from_request raises AttributeError when connection missing."""
    mock_request = MagicMock()
    mock_config = MagicMock()
    mock_request.state = MagicMock(spec=[])

    config_state = SQLSpecConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    with pytest.raises(AttributeError):
        get_connection_from_request(mock_request, config_state)


def test_get_or_create_session_creates_new_session() -> None:
    """Test get_or_create_db_session creates new session when not cached."""
    mock_request = MagicMock()
    mock_connection = MagicMock()
    mock_config = MagicMock()
    mock_driver = MagicMock()

    mock_config.driver_type = mock_driver
    mock_config.statement_config = {"test": "config"}
    mock_config.driver_features = {"feature": True}

    config_state = SQLSpecConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    setattr(mock_request.state, "db_connection", mock_connection)
    mock_request.state.db_session_instance = None

    session = get_or_create_db_session(mock_request, config_state)

    assert session is not None
    mock_driver.assert_called_once_with(
        connection=mock_connection, statement_config={"test": "config"}, driver_features={"feature": True}
    )


def test_get_or_create_session_returns_cached_session() -> None:
    """Test get_or_create_db_session returns cached session on second call."""
    mock_request = MagicMock()
    mock_connection = MagicMock()
    mock_config = MagicMock()
    mock_driver = MagicMock()
    mock_session = MagicMock()

    mock_config.driver_type = mock_driver
    mock_config.statement_config = {}
    mock_config.driver_features = {}

    config_state = SQLSpecConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    setattr(mock_request.state, "db_connection", mock_connection)
    setattr(mock_request.state, "db_session_instance", mock_session)

    result = get_or_create_db_session(mock_request, config_state)

    assert result is mock_session
    mock_driver.assert_not_called()


def test_get_or_create_session_uses_unique_cache_key() -> None:
    """Test get_or_create_db_session uses unique cache key per session_key."""
    mock_request = MagicMock()
    mock_connection = MagicMock()
    mock_config = MagicMock()
    mock_driver = MagicMock()

    mock_config.driver_type = mock_driver
    mock_config.statement_config = {}
    mock_config.driver_features = {}

    config_state = SQLSpecConfigState(
        config=mock_config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="custom_db",
        commit_mode="manual",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )

    setattr(mock_request.state, "db_connection", mock_connection)

    session = get_or_create_db_session(mock_request, config_state)

    assert hasattr(mock_request.state, "custom_db_instance")
    assert session is not None


def test_starlette_lazy_begin_adapters_identity() -> None:
    """Starlette _LAZY_BEGIN_ADAPTERS aliases _web_common.LAZY_BEGIN_ADAPTERS directly."""
    assert _LAZY_BEGIN_ADAPTERS is web_common.LAZY_BEGIN_ADAPTERS


@pytest.mark.parametrize(
    ("status_code", "commit_mode", "extra_commit", "extra_rollback", "expected"),
    [
        (200, "manual", None, None, False),
        (200, "manual", {200}, None, False),
        (200, "autocommit", None, None, True),
        (299, "autocommit", None, None, True),
        (300, "autocommit", None, None, False),
        (302, "autocommit_include_redirect", None, None, True),
        (399, "autocommit_include_redirect", None, None, True),
        (400, "autocommit_include_redirect", None, None, False),
        (404, "autocommit", {404}, {404}, True),
        (418, "autocommit", {404}, {418}, False),
        (200, "autocommit", None, {200}, False),
        (200, "unknown_mode", None, None, False),
    ],
)
def test_web_common_should_commit_status(
    status_code: int,
    commit_mode: str,
    extra_commit: "set[int] | None",
    extra_rollback: "set[int] | None",
    expected: bool,
) -> None:
    """Verify _web_common.should_commit_status enforces commit mode and override precedence."""
    assert web_common.should_commit_status(status_code, commit_mode, extra_commit, extra_rollback) is expected


@pytest.mark.parametrize(
    ("extra_commit", "extra_rollback"), [(None, None), ({201}, None), (None, {409}), ({201, 202}, {409, 418})]
)
def test_web_common_validate_commit_rollback_overlap_allows_disjoint(
    extra_commit: "set[int] | None", extra_rollback: "set[int] | None"
) -> None:
    """Disjoint commit and rollback status overrides validate without raising."""
    web_common.validate_commit_rollback_overlap(extra_commit, extra_rollback)


@pytest.mark.parametrize(("extra_commit", "extra_rollback"), [({418}, {418}), ({201, 409}, {409, 500})])
def test_web_common_validate_commit_rollback_overlap_rejects_shared_codes(
    extra_commit: "set[int] | None", extra_rollback: "set[int] | None"
) -> None:
    """Overlapping commit and rollback status sets raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError, match="must not share"):
        web_common.validate_commit_rollback_overlap(extra_commit, extra_rollback)


@pytest.mark.parametrize(
    ("key", "expected"), [(None, web_common.TENANT_RECEIPT_KEY), ("db", f"{web_common.TENANT_RECEIPT_KEY}_db")]
)
def test_web_common_tenant_receipt_key(key: "str | None", expected: str) -> None:
    """Verify tenant_receipt_key formats shared and keyed receipt state keys."""
    assert web_common.tenant_receipt_key(key) == expected


@pytest.mark.parametrize(
    ("connection_keys", "expected"),
    [
        ((), (web_common.TENANT_RECEIPT_KEY,)),
        (
            ("db_session", "db_connection"),
            (
                f"{web_common.TENANT_RECEIPT_KEY}_db_session",
                f"{web_common.TENANT_RECEIPT_KEY}_db_connection",
                web_common.TENANT_RECEIPT_KEY,
            ),
        ),
        (
            ("db_session", "", "db_session", "primary"),
            (
                f"{web_common.TENANT_RECEIPT_KEY}_db_session",
                f"{web_common.TENANT_RECEIPT_KEY}_primary",
                web_common.TENANT_RECEIPT_KEY,
            ),
        ),
    ],
)
def test_web_common_build_tenant_receipt_keys(connection_keys: "tuple[str, ...]", expected: "tuple[str, ...]") -> None:
    """Verify build_tenant_receipt_keys preserves order, skips empty keys, and appends the shared key."""
    assert web_common.build_tenant_receipt_keys(connection_keys) == expected


@pytest.mark.parametrize(
    ("config_factory", "commit_mode", "expected"),
    [
        (lambda: SqliteConfig(connection_config={"database": ":memory:"}), "autocommit", False),
        (lambda: DuckDBConfig(connection_config={"database": ":memory:"}), "manual", True),
        (lambda: AsyncpgConfig(), "autocommit_include_redirect", True),
        (lambda: AsyncpgConfig(), "invalid", False),
    ],
)
def test_web_common_should_auto_begin_on_write(config_factory: object, commit_mode: str, expected: bool) -> None:
    """Verify should_auto_begin_on_write matches adapter lazy-begin set and valid commit modes."""
    factory = config_factory
    assert callable(factory)
    assert web_common.should_auto_begin_on_write(factory(), commit_mode) is expected


def test_web_common_merge_tenant_payload_and_request_tenant() -> None:
    """Verify merge_tenant_payload merges without mutating inputs and Starlette delegates to it."""
    base = {"role": "reader", "org": "acme"}
    incoming = {"role": "admin", "region": "us"}

    merged = web_common.merge_tenant_payload(base, incoming)

    assert merged == {"role": "admin", "org": "acme", "region": "us"}
    assert base == {"role": "reader", "org": "acme"}
    assert incoming == {"role": "admin", "region": "us"}

    request = SimpleNamespace(state=SimpleNamespace(), scope={})
    config = SqliteConfig(connection_config={"database": ":memory:"})
    config_state = SQLSpecConfigState(
        config=config,
        connection_key="db_connection",
        pool_key="db_pool",
        session_key="db_session",
        commit_mode="autocommit",
        extra_commit_statuses=None,
        extra_rollback_statuses=None,
        disable_di=False,
    )
    initial = set_request_tenant(request, "tenant-a", variables={"role": "reader"})
    updated = set_request_tenant(request, initial, variables={"role": "admin", "region": "us"})

    assert updated.tenant_id == "tenant-a"
    assert dict(updated.variables) == {"role": "admin", "region": "us"}
    assert get_request_tenant(request, config_state) == updated  # type: ignore[arg-type]


@pytest.mark.parametrize(
    ("config", "expected_tenant", "expected_routing"),
    [
        (SimpleNamespace(driver_features={}, has_replicas=False, supports_read_routing=False), False, False),
        (
            SimpleNamespace(driver_features={"tenant_strategy": "rls"}, has_replicas=True, supports_read_routing=False),
            True,
            True,
        ),
        (
            SimpleNamespace(
                driver_features={"tenant_strategy": False},
                has_replicas=False,
                supports_read_routing=True,
                enable_routing_middleware=False,
            ),
            False,
            False,
        ),
    ],
)
def test_web_common_tenant_and_routing_predicates(
    config: object, expected_tenant: bool, expected_routing: bool
) -> None:
    """Verify has_tenant_strategy and uses_request_routing evaluate config attributes."""
    assert web_common.has_tenant_strategy(config) is expected_tenant
    assert web_common.uses_request_routing(config) is expected_routing
