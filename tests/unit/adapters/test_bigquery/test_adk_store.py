# pyright: reportPrivateUsage=false
"""Unit tests for BigQuery ADK store behavior."""

import inspect
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any, NotRequired, cast, get_args, get_origin
from unittest.mock import MagicMock

import pytest

import sqlspec.adapters.bigquery.adk as bigquery_adk_module
from sqlspec.adapters.bigquery import BigQueryConfig
from sqlspec.adapters.bigquery.adk import BigQueryADKConfig, BigQueryADKRetentionConfig, BigQueryADKStore
from sqlspec.adapters.bigquery.litestar import BigQueryStore
from sqlspec.config import ADKConfig, ExtensionConfigs
from sqlspec.exceptions import ImproperConfigurationError, SerializationConflictError
from sqlspec.extensions.adk import BaseSyncADKStore, StoredEvent
from sqlspec.utils.serializers._json import to_json


def _make_store(
    adk_config: dict[str, object] | None = None, driver_features: dict[str, Any] | None = None
) -> BigQueryADKStore:
    adk_settings: dict[str, Any] = {"enable_memory": False}
    if adk_config:
        adk_settings.update(adk_config)
    extension_config: ExtensionConfigs = {"adk": adk_settings}
    config = BigQueryConfig(
        connection_config={"project": "test-project", "dataset_id": "test_dataset"},
        driver_features=driver_features,
        extension_config=extension_config,
    )
    return BigQueryADKStore(config)


def test_bigquery_adk_config_types_adapter_local_settings() -> None:
    """BigQuery ADK settings live on an adapter-local extension config."""

    assert cast("Any", ADKConfig).__optional_keys__ <= cast("Any", BigQueryADKConfig).__optional_keys__

    expected_types: dict[str, object] = {
        "session_lookup_window_days": int,
        "require_partition_filter": bool,
        "retention": BigQueryADKRetentionConfig,
    }
    for feature_name, expected_type in expected_types.items():
        annotation = cast("Any", BigQueryADKConfig.__annotations__[feature_name])
        assert get_origin(annotation) is NotRequired
        assert get_args(annotation) == (expected_type,)

    annotation = cast("Any", BigQueryADKRetentionConfig.__annotations__["event_ttl_seconds"])
    assert get_origin(annotation) is NotRequired
    assert get_args(annotation) == (int,)


def test_bigquery_adk_store_is_sync_contract() -> None:
    """BigQuery uses SQLSpec's synchronous ADK store boundary."""

    assert issubclass(BigQueryADKStore, BaseSyncADKStore)
    assert not inspect.iscoroutinefunction(BigQueryADKStore.create_tables)
    assert not getattr(BigQueryADKStore, "__abstractmethods__", set())


def test_bigquery_adk_store_instantiates_with_current_defaults() -> None:
    """Defaults expose the analytics-replica posture and current table names."""

    store = _make_store()

    assert store.session_table == "adk_session"
    assert store.events_table == "adk_event"
    assert store.app_state_table == "adk_app_state"
    assert store.user_state_table == "adk_user_state"
    assert store.metadata_table == "adk_internal_metadata"
    assert store._dataset_qualifier == "test_dataset."
    assert store._lookup_window_days == 30
    assert store._require_partition_filter is False
    assert store._partition_expiration_days is None


def test_bigquery_adk_store_reads_flat_extension_config_not_driver_features() -> None:
    """BigQuery ADK knobs are read from extension_config["adk"]."""

    store = _make_store(
        {"session_lookup_window_days": 7, "require_partition_filter": True},
        driver_features={"session_lookup_window_days": 2, "require_partition_filter": False},
    )

    assert store._lookup_window_days == 7
    assert store._require_partition_filter is True


def test_bigquery_adk_store_rejects_legacy_nested_bigquery_config() -> None:
    """Legacy nested ADK BigQuery blocks are rejected instead of silently ignored."""
    with pytest.raises(ImproperConfigurationError, match="bigquery"):
        _make_store({"bigquery": {"session_lookup_window_days": 7, "require_partition_filter": True}})


def test_bigquery_adk_store_derives_event_partition_expiration_from_retention() -> None:
    """Event TTL in seconds becomes BigQuery event partition expiration days."""

    store = _make_store({"retention": {"event_ttl_seconds": 86_401}})

    assert store._partition_expiration_days == 2


def test_bigquery_adk_session_ddl_is_partitioned_and_clustered_without_filter_by_default() -> None:
    """Sessions table DDL has DATE partitioning and no required filter by default."""

    store = _make_store()

    ddl = store._sessions_table_ddl()

    assert "PARTITION BY DATE(create_time)" in ddl
    assert "CLUSTER BY app_name, user_id, id" in ddl
    assert "test_dataset.adk_session" in ddl
    assert "require_partition_filter = TRUE" not in ddl


def test_bigquery_adk_event_ddl_clusters_and_carries_event_ttl_only() -> None:
    """Event TTL belongs on adk_event, not adk_session."""

    store = _make_store({"retention": {"event_ttl_seconds": 86400 * 30}})

    session_ddl = store._sessions_table_ddl()
    event_ddl = store._events_table_ddl()

    assert "PARTITION BY DATE(timestamp)" in event_ddl
    assert "CLUSTER BY app_name, user_id, session_id" in event_ddl
    assert "partition_expiration_days" not in session_ddl
    assert "partition_expiration_days = 30" in event_ddl


def test_bigquery_adk_explicit_partition_filter_adds_partition_predicates(monkeypatch: Any) -> None:
    """Opt-in partition-filter mode adds broad predicates to partitioned table access."""

    store = _make_store({"require_partition_filter": True})
    statements: list[str] = []

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        statements.append(sql)
        return []

    _capture_client(monkeypatch, store, capture)

    store.get_session("app", "user", "session")
    store._update_session_touch("app", "user", "session")
    store.update_session_state("app", "user", "session", {"turn": 1})
    store.delete_session("app", "user", "session")
    store.get_events("app", "user", "session")
    store.delete_expired_events(datetime.now(UTC))
    store.delete_idle_sessions(datetime.now(UTC))

    assert any("FROM test_dataset.adk_session" in sql and "create_time IS NOT NULL" in sql for sql in statements)
    assert any("UPDATE test_dataset.adk_session" in sql and "create_time IS NOT NULL" in sql for sql in statements)
    assert any("DELETE FROM test_dataset.adk_session" in sql and "create_time IS NOT NULL" in sql for sql in statements)
    assert any("FROM test_dataset.adk_event" in sql and "timestamp IS NOT NULL" in sql for sql in statements)
    assert any("DELETE FROM test_dataset.adk_event" in sql and "timestamp IS NOT NULL" in sql for sql in statements)


def test_bigquery_adk_get_events_reads_full_event_blob_without_json_value(monkeypatch: Any) -> None:
    """Event reads preserve nested event_data instead of JSON_VALUE scalar projections."""

    store = _make_store()
    timestamp = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    statements: list[str] = []

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        statements.append(sql)
        return [
            {
                "id": "event-1",
                "session_id": "session",
                "invocation_id": "inv-1",
                "timestamp": timestamp,
                "event_data": '{"content":{"parts":[{"text":"hello"}]},"actions":{"state_delta":{"x":1}}}',
                "app_name": "app",
                "user_id": "user",
            }
        ]

    _capture_client(monkeypatch, store, capture)

    events = store.get_events("app", "user", "session")

    assert len(events) == 1
    assert events[0]["event_data"] == {"content": {"parts": [{"text": "hello"}]}, "actions": {"state_delta": {"x": 1}}}
    assert "JSON_VALUE" not in statements[0]
    assert "e.event_data" in statements[0]


def test_bigquery_adk_decodes_json_bytes_as_utf8_not_latin1() -> None:
    """BigQuery JSON bytes are UTF-8 JSON, including non-ASCII payloads."""

    payload = '{"word":"café"}'.encode()

    assert BigQueryADKStore._decode_json(payload) == {"word": "café"}


def test_bigquery_adk_create_session_includes_owner_column_when_configured(monkeypatch: Any) -> None:
    """Owner columns from base ADK config are preserved by the BigQuery port."""

    store = _make_store({"owner_id_column": "tenant_id STRING"})
    statements: list[tuple[str, list[Any] | None]] = []

    def capture(_store: BigQueryADKStore, sql: str, parameters: list[Any] | None = None) -> list[dict[str, Any]]:
        statements.append((sql, parameters))
        return []

    _capture_client(monkeypatch, store, capture)

    store.create_session("session", "app", "user", {}, owner_id="tenant-1")

    sql, params = statements[0]
    assert "tenant_id" in sql
    assert params is not None
    assert any(
        getattr(param, "name", "") == "owner_id" and getattr(param, "value", None) == "tenant-1" for param in params
    )


def _normalized(sql: str) -> str:
    return " ".join(sql.split())


def _capture_session_list(monkeypatch: Any, store: BigQueryADKStore) -> "list[tuple[str, list[Any]]]":
    calls: list[tuple[str, list[Any]]] = []

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None) -> "list[dict[str, Any]]":
        calls.append((sql, list(parameters or [])))
        return []

    _capture_client(monkeypatch, store, capture)
    return calls


def test_bigquery_list_sessions_binds_order_and_page(monkeypatch: Any) -> None:
    """Explicit ordering renders inline while page bounds bind as named INT64 parameters."""
    store = _make_store()
    calls = _capture_session_list(monkeypatch, store)

    store.list_sessions("app", "u1", order_by="create_time", descending=False, limit=10, offset=20)

    sql, parameters = calls[0]
    assert _normalized(sql).endswith("ORDER BY create_time ASC, id ASC LIMIT @limit OFFSET @offset")
    assert [(p.name, p.type_, p.value) for p in parameters[-2:]] == [("limit", "INT64", 10), ("offset", "INT64", 20)]


def test_bigquery_list_sessions_defaults_to_recent_first_without_a_page(monkeypatch: Any) -> None:
    """The default listing keeps recent-first ordering and binds no page values."""
    store = _make_store()
    calls = _capture_session_list(monkeypatch, store)

    store.list_sessions("app")

    sql, parameters = calls[0]
    assert _normalized(sql).endswith("ORDER BY update_time DESC, id DESC")
    assert [p.name for p in parameters] == ["app_name", "window_start"]


def test_bigquery_list_sessions_composes_user_filter_with_a_page(monkeypatch: Any) -> None:
    """User filtering precedes the bound page values."""
    store = _make_store()
    calls = _capture_session_list(monkeypatch, store)

    store.list_sessions("app", "u1", limit=5)

    sql, parameters = calls[0]
    assert "AND user_id = @user_id" in sql
    assert [p.name for p in parameters] == ["app_name", "window_start", "user_id", "limit", "offset"]
    assert [p.value for p in parameters[-2:]] == [5, 0]


def test_bigquery_list_sessions_zero_limit_never_queries(monkeypatch: Any) -> None:
    """A zero limit short-circuits before any query is issued."""
    store = _make_store()
    calls = _capture_session_list(monkeypatch, store)

    assert store.list_sessions("app", limit=0) == []
    assert calls == []


@pytest.mark.parametrize(
    "options",
    [
        pytest.param({"order_by": "id"}, id="unknown-order-column"),
        pytest.param({"limit": -1}, id="negative-limit"),
        pytest.param({"limit": True}, id="boolean-limit"),
        pytest.param({"offset": 5}, id="unbounded-offset"),
    ],
)
def test_bigquery_list_sessions_rejects_invalid_options(monkeypatch: Any, options: "dict[str, Any]") -> None:
    """Invalid ordering or paging fails before a query is issued."""
    store = _make_store()
    calls = _capture_session_list(monkeypatch, store)

    with pytest.raises(ValueError):
        store.list_sessions("app", **options)

    assert calls == []


def test_bigquery_litestar_store_includes_partition_filter_when_required() -> None:
    """BigQueryStore appends the expires_at partition predicate when require_partition_filter is enabled."""
    executed: list[str] = []
    selected: list[str] = []
    now = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)

    class _FakeDriver:
        def select_one_or_none(self, sql: str, **_kwargs: Any) -> dict[str, Any]:
            selected.append(sql)
            return {"data": b"payload", "expires_at": now}

        def execute(self, sql: str, **_kwargs: Any) -> None:
            executed.append(sql)

    config = BigQueryConfig(
        connection_config={"project": "proj", "dataset_id": "ds"},
        extension_config={"litestar": {"require_partition_filter": True}},
    )
    config.provide_session = lambda *_args, **_kwargs: nullcontext(_FakeDriver())  # type: ignore[method-assign]
    store = BigQueryStore(config)

    store._get("s1", renew_for=60)
    store._set("s1", b"val", expires_in=60)
    store._delete("s1")
    store._delete_all()
    store._expires_in("s1")

    predicate = "expires_at IS NULL OR expires_at >= TIMESTAMP('1970-01-01 00:00:00+00')"
    target_predicate = "target.expires_at IS NULL OR target.expires_at >= TIMESTAMP('1970-01-01 00:00:00+00')"
    assert predicate in executed[0]
    assert target_predicate in executed[1]
    assert predicate in executed[2]
    assert predicate in executed[3]
    assert predicate in selected[1]


def test_bigquery_litestar_store_omits_partition_filter_by_default() -> None:
    """BigQueryStore omits the synthetic partition predicate when require_partition_filter is disabled."""
    executed: list[str] = []
    selected: list[str] = []
    now = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)

    class _FakeDriver:
        def select_one_or_none(self, sql: str, **_kwargs: Any) -> dict[str, Any]:
            selected.append(sql)
            return {"data": b"payload", "expires_at": now}

        def execute(self, sql: str, **_kwargs: Any) -> None:
            executed.append(sql)

    config = BigQueryConfig(connection_config={"project": "proj", "dataset_id": "ds"})
    config.provide_session = lambda *_args, **_kwargs: nullcontext(_FakeDriver())  # type: ignore[method-assign]
    store = BigQueryStore(config)

    store._get("s1", renew_for=60)
    store._set("s1", b"val", expires_in=60)
    store._delete("s1")
    store._delete_all()
    store._expires_in("s1")

    assert all("1970-01-01" not in sql for sql in executed)
    assert all("1970-01-01" not in sql for sql in selected)


def test_bigquery_adk_reconcile_target_order_and_dataset_qualification() -> None:
    """get_schema_targets_sync returns the five dataset-qualified ADK targets with BigQuery additive safety."""
    from unittest.mock import MagicMock

    store = _make_store({"owner_id_column": "tenant_id STRING"})
    targets = store.get_schema_targets_sync(MagicMock())

    assert [t.table_name for t in targets] == [
        "adk_session",
        "adk_event",
        "adk_app_state",
        "adk_user_state",
        "adk_internal_metadata",
    ]
    assert all(t.schema == "test_dataset" for t in targets)

    session_target, event_target, app_state_target, _, metadata_target = targets
    assert {"id", "app_name", "user_id", "create_time", "update_time"} <= session_target.unsafe_add_columns
    assert "tenant_id" not in session_target.unsafe_add_columns
    assert "state" not in session_target.unsafe_add_columns
    assert "invocation_id" not in event_target.unsafe_add_columns
    assert "event_data" not in event_target.unsafe_add_columns
    assert {"app_name", "update_time"} <= app_state_target.unsafe_add_columns
    assert {"key", "value"} <= metadata_target.unsafe_add_columns


def test_bigquery_adk_reconcile_adds_nullable_column_and_refuses_not_null() -> None:
    """Built-in ADK reconcile adds nullable BigQuery columns and refuses missing NOT NULL columns."""
    from unittest.mock import MagicMock

    from sqlspec.exceptions import MigrationError
    from sqlspec.extensions.adk.migrations.reconcile import reconcile as adk_reconcile
    from sqlspec.migrations.context import MigrationContext

    config = BigQueryConfig(
        connection_config={"project": "test-project", "dataset_id": "test_dataset"},
        extension_config={
            "adk": {"enable_memory": False, "owner_id_column": "tenant_id STRING", "migration_mode": "reconcile"}
        },
    )

    columns_by_table: dict[str, list[dict[str, str]]] = {
        "adk_session": [
            {"column_name": "id", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "app_name", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "user_id", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "state", "data_type": "JSON", "is_nullable": "YES"},
            {"column_name": "create_time", "data_type": "TIMESTAMP", "is_nullable": "NO"},
            {"column_name": "update_time", "data_type": "TIMESTAMP", "is_nullable": "NO"},
        ],
        "adk_event": [
            {"column_name": "id", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "app_name", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "user_id", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "session_id", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "invocation_id", "data_type": "STRING", "is_nullable": "YES"},
            {"column_name": "timestamp", "data_type": "TIMESTAMP", "is_nullable": "NO"},
            {"column_name": "event_data", "data_type": "JSON", "is_nullable": "YES"},
        ],
        "adk_app_state": [
            {"column_name": "app_name", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "state", "data_type": "JSON", "is_nullable": "YES"},
            {"column_name": "update_time", "data_type": "TIMESTAMP", "is_nullable": "NO"},
        ],
        "adk_user_state": [
            {"column_name": "app_name", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "user_id", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "state", "data_type": "JSON", "is_nullable": "YES"},
            {"column_name": "update_time", "data_type": "TIMESTAMP", "is_nullable": "NO"},
        ],
        "adk_internal_metadata": [
            {"column_name": "key", "data_type": "STRING", "is_nullable": "NO"},
            {"column_name": "value", "data_type": "STRING", "is_nullable": "NO"},
        ],
    }

    driver = MagicMock()
    driver.data_dictionary.get_tables.return_value = [{"table_name": name} for name in columns_by_table]
    driver.data_dictionary.get_columns.side_effect = lambda _drv, table, schema=None: columns_by_table[table]

    assert adk_reconcile(MigrationContext(config=config, dialect="bigquery", driver=driver)) is None
    assert driver.execute.call_count == 1
    executed_stmt = driver.execute.call_args.args[0]
    sql = executed_stmt.sql if hasattr(executed_stmt, "sql") else str(executed_stmt)
    assert "ALTER TABLE `test_dataset`.`adk_session`" in sql
    assert "ADD COLUMN `tenant_id` STRING" in sql
    driver.commit.assert_not_called()

    missing_not_null_cols = dict(columns_by_table)
    missing_not_null_cols["adk_app_state"] = [
        {"column_name": "app_name", "data_type": "STRING", "is_nullable": "NO"},
        {"column_name": "state", "data_type": "JSON", "is_nullable": "YES"},
    ]
    bad_driver = MagicMock()
    bad_driver.data_dictionary.get_tables.return_value = [{"table_name": name} for name in missing_not_null_cols]
    bad_driver.data_dictionary.get_columns.side_effect = lambda _drv, table, schema=None: missing_not_null_cols[table]

    with pytest.raises(MigrationError, match="update_time") as exc_info:
        adk_reconcile(MigrationContext(config=config, dialect="bigquery", driver=bad_driver))
    assert "application migration" in str(exc_info.value)
    assert "ALTER TABLE" in str(exc_info.value)


def _capture_client(monkeypatch: Any, store: BigQueryADKStore, capture: Any) -> None:
    client = MagicMock()

    def query(sql: str, *, job_config: Any = None) -> MagicMock:
        job = MagicMock()
        parameters = job_config.query_parameters if job_config is not None else None
        job.result.return_value = capture(store, sql, parameters)
        job.num_dml_affected_rows = 0
        return job

    client.query.side_effect = query
    monkeypatch.setattr(store._config, "provide_connection", lambda: nullcontext(client))


def _sample_event(
    *, app_name: str = "app", user_id: str = "user", session_id: str = "session", event_id: str = "ev-1"
) -> StoredEvent:
    return {
        "id": event_id,
        "app_name": app_name,
        "user_id": user_id,
        "session_id": session_id,
        "invocation_id": "inv-1",
        "timestamp": datetime(2026, 5, 10, 12, 0, tzinfo=UTC),
        "event_data": {"content": "hello"},
    }


def test_bigquery_adk_module_exposes_session_store_only() -> None:
    """BigQuery ADK package exports no memory store class."""
    exported = [name for name in dir(bigquery_adk_module) if "MemoryStore" in name]
    assert exported == []


@pytest.mark.parametrize(
    ("renew_for", "expects_touch"),
    [
        pytest.param(None, False, id="none"),
        pytest.param(0, False, id="zero-int"),
        pytest.param(-5, False, id="negative-int"),
        pytest.param(timedelta(0), False, id="zero-timedelta"),
        pytest.param(timedelta(milliseconds=250), True, id="subsecond-timedelta"),
        pytest.param(60, True, id="positive-int"),
    ],
)
def test_bigquery_adk_get_session_renews_only_for_positive_duration(
    monkeypatch: pytest.MonkeyPatch, renew_for: int | timedelta | None, expects_touch: bool
) -> None:
    """get_session touches update_time only when renew_for is strictly positive."""
    store = _make_store()
    statements: list[str] = []
    now = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any) -> list[dict[str, Any]]:
        del parameters
        statements.append(_normalized(sql))
        if "SELECT id, app_name" in sql:
            return [
                {
                    "id": "session",
                    "app_name": "app",
                    "user_id": "user",
                    "state": '{"k":1}',
                    "create_time": now,
                    "update_time": now,
                }
            ]
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", capture)

    result = store.get_session("app", "user", "session", renew_for=renew_for)

    assert result is not None
    has_touch = any(sql.startswith("UPDATE test_dataset.adk_session") for sql in statements)
    assert has_touch is expects_touch


@pytest.mark.parametrize("owner_exists", [True, False])
def test_bigquery_adk_append_event_checks_session_ownership_before_insert(
    monkeypatch: pytest.MonkeyPatch, owner_exists: bool
) -> None:
    """append_event verifies session ownership before issuing an event INSERT."""
    store = _make_store({"require_partition_filter": True})
    calls: list[tuple[str, list[Any]]] = []

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None) -> list[dict[str, Any]]:
        normalized = _normalized(sql)
        calls.append((normalized, list(parameters or [])))
        if normalized.startswith("SELECT 1 FROM test_dataset.adk_session"):
            return [{"1": 1}] if owner_exists else []
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", capture)
    event = _sample_event()

    if owner_exists:
        store.append_event(event)
        assert len(calls) == 2
        assert calls[0][0] == (
            "SELECT 1 FROM test_dataset.adk_session "
            "WHERE id = @id AND app_name = @app_name AND user_id = @user_id "
            "AND create_time IS NOT NULL LIMIT 1"
        )
        assert calls[1][0].startswith("INSERT INTO test_dataset.adk_event")
    else:
        with pytest.raises(ValueError, match="Session session not found for app='app', user='user'"):
            store.append_event(event)
        assert len(calls) == 1
        assert calls[0][0].startswith("SELECT 1 FROM test_dataset.adk_session")


@pytest.mark.parametrize(
    ("record_app", "record_user", "record_session"),
    [
        pytest.param("other-app", "user", "session", id="app-mismatch"),
        pytest.param("app", "other-user", "session", id="user-mismatch"),
        pytest.param("app", "user", "other-session", id="session-mismatch"),
    ],
)
def test_bigquery_adk_append_event_and_update_state_rejects_scope_mismatch_without_queries(
    monkeypatch: pytest.MonkeyPatch, record_app: str, record_user: str, record_session: str
) -> None:
    """Mismatched event_record scope fails before any BigQuery statement runs."""
    store = _make_store()
    calls = _capture_session_list(monkeypatch, store)
    bad_event = _sample_event(app_name=record_app, user_id=record_user, session_id=record_session)

    with pytest.raises(ValueError, match="does not match"):
        store.append_event_and_update_state(bad_event, "app", "user", "session", {"turn": 1})

    assert calls == []


def test_bigquery_adk_append_event_and_update_state_stops_before_insert_when_session_missing(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Missing session aborts append_event_and_update_state before writing any event or scoped state row."""
    store = _make_store()
    statements: list[str] = []

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any) -> list[dict[str, Any]]:
        del parameters
        statements.append(_normalized(sql))
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", capture)

    with pytest.raises(ValueError, match="Session session not found during append_event_and_update_state"):
        store.append_event_and_update_state(
            _sample_event(), "app", "user", "session", {"turn": 1}, app_state_delta={"a": 1}, user_state_delta={"u": 1}
        )

    assert len(statements) == 2
    assert statements[0].startswith("UPDATE test_dataset.adk_session")
    assert statements[1].startswith("SELECT id, app_name, user_id, state, create_time, update_time")
    assert all(not sql.startswith("INSERT INTO") and not sql.startswith("MERGE") for sql in statements)


def test_bigquery_adk_get_events_joins_sessions_on_composite_owner_and_validates_limit(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """get_events joins events to sessions on (session_id, app_name, user_id) and validates limit."""
    store = _make_store({"require_partition_filter": True})
    calls = _capture_session_list(monkeypatch, store)

    assert store.get_events("app", "user", "session", limit=0) == []
    assert calls == []

    with pytest.raises(ValueError, match="non-negative"):
        store.get_events("app", "user", "session", limit=-1)
    assert calls == []

    store.get_events("app", "user", "session", limit=5)
    assert len(calls) == 1
    sql = _normalized(calls[0][0])
    assert (
        "FROM test_dataset.adk_event e "
        "JOIN test_dataset.adk_session s ON e.session_id = s.id AND e.app_name = s.app_name AND e.user_id = s.user_id "
        "WHERE s.app_name = @app_name AND s.user_id = @user_id AND s.id = @session_id "
        "AND e.timestamp IS NOT NULL AND s.create_time IS NOT NULL"
    ) in sql
    assert "ORDER BY e.timestamp DESC, e.id DESC LIMIT @row_limit" in sql


@pytest.mark.parametrize(
    ("app_delta", "user_delta", "expected_state", "expect_app_write", "expect_user_write"),
    [
        pytest.param(None, None, {"local": 1, "app:existing": "a", "user:existing": "u"}, False, False, id="none"),
        pytest.param({}, {}, {"local": 1, "app:existing": "a", "user:existing": "u"}, False, False, id="empty"),
        pytest.param(
            {"app:flag": False, "app:cleared": None},
            {"user:count": 0, "user:empty": ""},
            {
                "local": 1,
                "app:existing": "a",
                "app:flag": False,
                "app:cleared": None,
                "user:existing": "u",
                "user:count": 0,
                "user:empty": "",
            },
            True,
            True,
            id="falsy-and-null-deltas",
        ),
    ],
)
def test_bigquery_adk_create_session_reads_and_merges_scoped_state(
    monkeypatch: pytest.MonkeyPatch,
    app_delta: dict[str, Any] | None,
    user_delta: dict[str, Any] | None,
    expected_state: dict[str, Any],
    expect_app_write: bool,
    expect_user_write: bool,
) -> None:
    """create_session keeps session table session-only and merges scoped deltas into returned state."""
    store = _make_store()
    now = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    app_rows = [{"state": '{"app:existing": "a"}', "update_time": now}]
    user_rows = [{"state": '{"user:existing": "u"}', "update_time": now}]
    statements: list[tuple[str, list[Any]]] = []

    def fake_run_query(
        self: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any
    ) -> list[dict[str, Any]]:
        normalized = _normalized(sql)
        param_list = list(parameters or [])
        statements.append((normalized, param_list))
        if normalized.startswith("SELECT state") and "adk_app_state" in normalized:
            return app_rows
        if normalized.startswith("SELECT state") and "adk_user_state" in normalized:
            return user_rows
        if normalized.startswith("UPDATE "):
            self._last_dml_affected_rows = 1
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", fake_run_query)

    session = store.create_session(
        "session", "app", "user", {"local": 1}, app_state_delta=app_delta, user_state_delta=user_delta
    )

    assert session["state"] == expected_state
    session_merge_params = statements[0][1]
    assert next(p.value for p in session_merge_params if p.name == "state") == {"local": 1}
    assert any(sql.startswith("UPDATE test_dataset.adk_app_state") for sql, _ in statements) is expect_app_write
    assert any(sql.startswith("UPDATE test_dataset.adk_user_state") for sql, _ in statements) is expect_user_write


def test_bigquery_adk_append_event_and_update_state_retries_cas_conflict(monkeypatch: pytest.MonkeyPatch) -> None:
    """append_event_and_update_state retries app/user state CAS conflicts and merges falsy values."""
    store = _make_store()
    t1 = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)
    t2 = datetime(2026, 5, 10, 12, 1, tzinfo=UTC)
    app_reads = iter([
        [{"state": '{"app:seed": 1}', "update_time": t1}],
        [{"state": '{"app:seed": 1, "app:peer": true}', "update_time": t2}],
    ])
    app_update_attempts = 0
    seen_app_payloads: list[dict[str, Any]] = []

    def fake_run_query(
        self: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any
    ) -> list[dict[str, Any]]:
        nonlocal app_update_attempts
        normalized = _normalized(sql)
        params = list(parameters or [])
        if "SELECT id, app_name, user_id, state" in normalized:
            return [
                {
                    "id": "session",
                    "app_name": "app",
                    "user_id": "user",
                    "state": '{"turn": 1}',
                    "create_time": t1,
                    "update_time": t1,
                }
            ]
        if "SELECT state, update_time FROM test_dataset.adk_app_state" in normalized:
            return next(app_reads)
        if normalized.startswith("UPDATE test_dataset.adk_app_state"):
            app_update_attempts += 1
            seen_app_payloads.append(next(p.value for p in params if p.name == "state"))
            self._last_dml_affected_rows = 1 if app_update_attempts > 1 else 0
            return []
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", fake_run_query)

    updated = store.append_event_and_update_state(
        _sample_event(),
        "app",
        "user",
        "session",
        {"turn": 1},
        app_state_delta={"app:flag": False, "app:cleared": None},
        user_state_delta={},
    )

    assert app_update_attempts == 2
    assert seen_app_payloads == [
        {"app:seed": 1, "app:flag": False, "app:cleared": None},
        {"app:seed": 1, "app:peer": True, "app:flag": False, "app:cleared": None},
    ]
    assert updated["state"] == {"turn": 1, "app:seed": 1, "app:peer": True, "app:flag": False, "app:cleared": None}


def test_bigquery_adk_merge_cas_raises_after_max_attempts(monkeypatch: pytest.MonkeyPatch) -> None:
    """Exhausted compare-and-swap retries raise SerializationConflictError."""
    store = _make_store()
    now = datetime(2026, 5, 10, 12, 0, tzinfo=UTC)

    def fake_run_query(
        self: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any
    ) -> list[dict[str, Any]]:
        del parameters
        if "SELECT state, update_time" in sql:
            return [{"state": '{"seed": 1}', "update_time": now}]
        self._last_dml_affected_rows = 0
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", fake_run_query)

    with pytest.raises(SerializationConflictError, match="compare-and-swap attempts"):
        store._apply_app_state_delta("app", {"k": "v"})


def test_bigquery_adk_get_events_limit_reverses_desc_rows_to_chronological(monkeypatch: pytest.MonkeyPatch) -> None:
    """Bounded get_events queries descending rows and reverses them into ascending order."""
    store = _make_store()
    t2 = datetime(2026, 5, 10, 12, 2, tzinfo=UTC)
    t3 = datetime(2026, 5, 10, 12, 3, tzinfo=UTC)

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any) -> list[dict[str, Any]]:
        del parameters
        assert "ORDER BY e.timestamp DESC, e.id DESC LIMIT @row_limit" in _normalized(sql)
        return [
            {
                "id": "ev-3",
                "app_name": "app",
                "user_id": "user",
                "session_id": "session",
                "invocation_id": "inv-3",
                "timestamp": t3,
                "event_data": {"n": 3},
            },
            {
                "id": "ev-2",
                "app_name": "app",
                "user_id": "user",
                "session_id": "session",
                "invocation_id": "inv-2",
                "timestamp": t2,
                "event_data": {"n": 2},
            },
        ]

    monkeypatch.setattr(BigQueryADKStore, "_run_query", capture)

    events = store.get_events("app", "user", "session", limit=2)

    assert [event["id"] for event in events] == ["ev-2", "ev-3"]


@pytest.mark.parametrize(
    "driver_features",
    [
        pytest.param(None, id="default-features"),
        pytest.param({"json_serializer": to_json}, id="explicit-default-to-json"),
        pytest.param({"json_serializer": None}, id="explicit-none-serializer"),
    ],
)
@pytest.mark.parametrize(
    ("raw_value", "expected_value"),
    [
        pytest.param(Decimal("12.34"), 12.34, id="decimal"),
        pytest.param(Decimal("NaN"), None, id="decimal-nan"),
        pytest.param(float("nan"), None, id="float-nan"),
        pytest.param(float("inf"), None, id="float-inf"),
        pytest.param(float("-inf"), None, id="float-neg-inf"),
    ],
)
def test_bigquery_adk_store_normalizes_session_and_event_json_payloads(
    monkeypatch: pytest.MonkeyPatch, driver_features: dict[str, Any] | None, raw_value: Any, expected_value: Any
) -> None:
    """ADK session and event JSON parameters convert Decimal to float and non-finite values to None."""
    store = _make_store(driver_features=driver_features)
    captured_params: dict[str, Any] = {}

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any) -> list[dict[str, Any]]:
        normalized = _normalized(sql)
        if normalized.startswith("SELECT 1 FROM test_dataset.adk_session"):
            return [{"1": 1}]
        for param in parameters or []:
            if param.name in {"state", "event_data"}:
                captured_params[param.name] = param
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", capture)

    payload = {"metric": raw_value, "nested": [{"price": Decimal("12.34"), "bad": raw_value}]}
    store.create_session("session", "app", "user", payload)
    event = _sample_event()
    event["event_data"] = payload
    store.append_event(event)

    expected_payload = {"metric": expected_value, "nested": [{"price": 12.34, "bad": expected_value}]}
    for param_name in ("state", "event_data"):
        param = captured_params[param_name]
        assert param.type_ == "JSON"
        assert param.value == expected_payload
        assert type(param.value["nested"][0]["price"]) is float
        if expected_value is not None:
            assert type(param.value["metric"]) is float
        assert param.to_api_repr()["parameterType"] == {"type": "JSON"}


def test_bigquery_adk_store_preserves_custom_json_serializer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Custom driver_features json_serializer remains authoritative for ADK JSON parameters."""
    seen: list[Any] = []

    def custom_serializer(value: Any) -> str:
        seen.append(value)
        return '{"source":"custom","amount":"12.34"}'

    store = _make_store(driver_features={"json_serializer": custom_serializer})
    captured_params: dict[str, Any] = {}

    def capture(_store: BigQueryADKStore, sql: str, parameters: Any = None, **_kwargs: Any) -> list[dict[str, Any]]:
        if _normalized(sql).startswith("SELECT 1 FROM test_dataset.adk_session"):
            return [{"1": 1}]
        for param in parameters or []:
            if param.name in {"state", "event_data"}:
                captured_params[param.name] = param
        return []

    monkeypatch.setattr(BigQueryADKStore, "_run_query", capture)

    store.create_session("session", "app", "user", {"amount": Decimal("12.34")})
    event = _sample_event()
    event["event_data"] = {"amount": Decimal("56.78")}
    store.append_event(event)

    assert captured_params["state"].value == {"source": "custom", "amount": "12.34"}
    assert captured_params["event_data"].value == {"source": "custom", "amount": "12.34"}
    assert seen == [{"amount": Decimal("12.34")}, {"amount": Decimal("56.78")}]
