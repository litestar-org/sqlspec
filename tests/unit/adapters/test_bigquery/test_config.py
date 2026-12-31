"""BigQuery configuration tests covering statement config builders."""

import uuid
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from google.cloud.bigquery import LoadJobConfig, QueryJobConfig
from pytest import MonkeyPatch

import sqlspec.adapters.bigquery._typing as bq_typing
from sqlspec.adapters.bigquery._typing import BigQuerySessionContext
from sqlspec.adapters.bigquery.config import (
    BigQueryConfig,
    BigQueryConnectionParams,
    BigQueryDriverFeatures,
    build_connection_config,
)
from sqlspec.adapters.bigquery.core import apply_driver_features, build_statement_config, default_statement_config
from sqlspec.driver._common import _CLOSED_CONNECTION


class _RecordingBigQueryClient:
    instances: list["_RecordingBigQueryClient"] = []

    def __init__(self, **kwargs: Any) -> None:
        self.kwargs = kwargs
        self.__class__.instances.append(self)


def test_build_statement_config_custom_serializer() -> None:
    """Custom serializer should propagate into the parameter configuration."""

    def serializer(_: object) -> str:
        return "serialized"

    statement_config = build_statement_config(json_serializer=serializer)

    parameter_config = statement_config.parameter_config
    assert parameter_config.json_serializer is serializer


def test_bigquery_config_applies_driver_feature_serializer() -> None:
    """Driver features should preserve the serializer for BigQuery parameter construction."""

    def serializer(_: object) -> str:
        return "feature"

    config = BigQueryConfig(driver_features={"json_serializer": serializer})

    assert config.driver_features["json_serializer"] is serializer


def test_bigquery_driver_features_honor_uuid_conversion_flag() -> None:
    """The BigQuery UUID conversion flag should control UUID parameter coercion."""
    enabled_config, enabled_features = apply_driver_features(build_statement_config(), {"enable_uuid_conversion": True})
    disabled_config, disabled_features = apply_driver_features(
        build_statement_config(), {"enable_uuid_conversion": False}
    )

    assert enabled_features["enable_uuid_conversion"] is True
    assert disabled_features["enable_uuid_conversion"] is False
    assert uuid.UUID in enabled_config.parameter_config.type_coercion_map
    assert uuid.UUID not in disabled_config.parameter_config.type_coercion_map


def test_bigquery_config_wires_query_timeout_ms_to_default_job_config() -> None:
    """query_timeout_ms on connection_config reaches QueryJobConfig.job_timeout_ms (existing behaviour)."""
    config = BigQueryConfig(connection_config={"project": "p", "dataset_id": "d", "query_timeout_ms": 12345})
    default_job_config = config.connection_config["default_query_job_config"]
    assert int(default_job_config.job_timeout_ms) == 12345


def test_bigquery_config_wires_job_timeout_ms_to_default_job_config() -> None:
    """job_timeout_ms on connection_config reaches QueryJobConfig.job_timeout_ms (regression for #473)."""
    config = BigQueryConfig(connection_config={"project": "p", "dataset_id": "d", "job_timeout_ms": 30000})
    default_job_config = config.connection_config["default_query_job_config"]
    assert int(default_job_config.job_timeout_ms) == 30000


def test_bigquery_config_job_timeout_ms_overrides_query_timeout_ms() -> None:
    """When both are set, job_timeout_ms wins (applied after query_timeout_ms)."""
    config = BigQueryConfig(
        connection_config={"project": "p", "dataset_id": "d", "query_timeout_ms": 1000, "job_timeout_ms": 30000}
    )
    default_job_config = config.connection_config["default_query_job_config"]
    assert int(default_job_config.job_timeout_ms) == 30000


def test_bigquery_config_routes_current_client_level_settings(monkeypatch: MonkeyPatch) -> None:
    """Current BigQuery Client constructor settings should reach client creation."""
    _RecordingBigQueryClient.instances.clear()
    monkeypatch.setattr(BigQueryConfig, "connection_type", _RecordingBigQueryClient)
    query_job_config = QueryJobConfig()
    load_job_config = LoadJobConfig()

    config = BigQueryConfig(
        connection_config={
            "project": "p",
            "location": "US",
            "default_query_job_config": query_job_config,
            "default_load_job_config": load_job_config,
            "default_job_creation_mode": "JOB_CREATION_OPTIONAL",
        }
    )

    connection = cast(_RecordingBigQueryClient, config.create_connection())

    assert connection.kwargs == {
        "project": "p",
        "location": "US",
        "default_query_job_config": query_job_config,
        "default_load_job_config": load_job_config,
        "default_job_creation_mode": "JOB_CREATION_OPTIONAL",
    }


def test_bigquery_config_typed_surfaces_do_not_advertise_inert_settings() -> None:
    """Typed public settings should only include options that SQLSpec routes."""
    assert "credentials_path" not in BigQueryConnectionParams.__annotations__
    assert "enable_query_and_wait" in BigQueryDriverFeatures.__annotations__
    assert "enable_storage_write_api" in BigQueryDriverFeatures.__annotations__
    assert "enable_storage_write_api" not in BigQueryConnectionParams.__annotations__
    assert "on_job_start" not in BigQueryDriverFeatures.__annotations__
    assert "on_job_complete" not in BigQueryDriverFeatures.__annotations__


def test_qualified_dataset_id_is_preserved_without_a_project() -> None:
    """An already-qualified dataset must not be dropped for want of a project."""
    config = BigQueryConfig(connection_config={"dataset_id": "other-project.analytics"})

    assert config.connection_config["default_query_job_config"].default_dataset.dataset_id == "analytics"


def test_unqualified_dataset_id_without_a_project_does_not_raise() -> None:
    """BigQuery rejects an unqualified dataset, so it is left unset rather than crashing."""
    config = BigQueryConfig(connection_config={"dataset_id": "analytics"})

    assert config.connection_config["default_query_job_config"].default_dataset is None


def test_unqualified_dataset_id_is_resolved_from_the_client_project() -> None:
    """Once the client exists its project qualifies the dataset."""
    config = BigQueryConfig(connection_config={"dataset_id": "analytics"})
    config._qualify_default_dataset(cast("Any", SimpleNamespace(project="discovered")))
    default_dataset = config.connection_config["default_query_job_config"].default_dataset

    assert default_dataset.project == "discovered"
    assert default_dataset.dataset_id == "analytics"


def test_dataset_id_is_qualified_with_the_configured_project() -> None:
    config = BigQueryConfig(connection_config={"project": "acme", "dataset_id": "analytics"})
    default_dataset = config.connection_config["default_query_job_config"].default_dataset

    assert default_dataset.project == "acme"
    assert default_dataset.dataset_id == "analytics"


def test_build_connection_config_normalizes_aliases() -> None:
    """Project and dataset aliases should map to canonical keys."""
    cfg = build_connection_config({"project_id": "p-123", "dataset": "d-456"})
    assert "project_id" not in cfg
    assert "dataset" not in cfg
    assert cfg["project"] == "p-123"
    assert cfg["dataset_id"] == "d-456"


def test_build_connection_config_canonical_keys_override_aliases() -> None:
    """Canonical parameter names should take precedence over aliases."""
    cfg = build_connection_config({
        "project": "canonical-p",
        "project_id": "alias-p",
        "dataset_id": "canonical-d",
        "dataset": "alias-d",
    })
    assert cfg["project"] == "canonical-p"
    assert cfg["dataset_id"] == "canonical-d"


def test_build_connection_config_database_and_db_aliases() -> None:
    """Database and db aliases should map to dataset_id."""
    cfg_db = build_connection_config({"project": "p", "database": "db-1"})
    assert cfg_db["dataset_id"] == "db-1"
    assert "database" not in cfg_db

    cfg_short_db = build_connection_config({"project": "p", "db": "db-2"})
    assert cfg_short_db["dataset_id"] == "db-2"
    assert "db" not in cfg_short_db


def test_bigquery_config_uses_project_id_and_dataset_alias() -> None:
    """BigQueryConfig should accept project_id and dataset aliases and configure jobs."""
    config = BigQueryConfig(connection_config={"project_id": "my-proj", "dataset": "my-dataset"})
    assert config.connection_config["project"] == "my-proj"
    assert config.connection_config["dataset_id"] == "my-dataset"
    default_dataset = config.connection_config["default_query_job_config"].default_dataset
    assert default_dataset.project == "my-proj"
    assert default_dataset.dataset_id == "my-dataset"


def test_native_job_resource_controls_are_forwarded() -> None:
    config = BigQueryConfig(
        connection_config={
            "project": "test-project",
            "labels": {"team": "analytics"},
            "priority": "BATCH",
            "reservation": "projects/p/locations/us/reservations/r",
            "max_slots": 25,
        }
    )
    job_config = config.connection_config["default_query_job_config"]
    assert job_config.labels == {"team": "analytics"}
    assert job_config.priority == "BATCH"
    assert job_config.reservation == "projects/p/locations/us/reservations/r"
    assert job_config.max_slots == 25


def test_bigquery_replica_aliases_isolate_job_options_and_client_provider() -> None:
    from sqlspec.exceptions import ImproperConfigurationError

    primary = BigQueryConfig(connection_config={"project": "writer", "dataset_id": "raw"})
    reader = primary.derive_pool(project_id="reader", dataset="mart")
    assert reader.connection_config["project"] == "reader"
    assert reader.connection_config["dataset_id"] == "mart"
    assert (
        reader.connection_config["default_query_job_config"]
        is not primary.connection_config["default_query_job_config"]
    )
    assert (
        reader.driver_features["_storage_write_client_provider"]
        != primary.driver_features["_storage_write_client_provider"]
    )
    shorthand = BigQueryConfig(
        connection_config={"project": "writer"},
        replicas="bigquery://reader/mart?location=EU&use_query_cache=false&maximum_bytes_billed=100000",
    )
    replica = shorthand.replica_groups["default"].configs[0]
    assert replica.connection_config["project"] == "reader"
    assert replica.connection_config["dataset_id"] == "mart"
    assert replica.connection_config["location"] == "EU"
    assert replica.connection_config["use_query_cache"] is False
    assert replica.connection_config["maximum_bytes_billed"] == 100000
    with pytest.raises(ImproperConfigurationError):
        BigQueryConfig(connection_config={"project": "writer"}, replicas="bigquery://reader/mart?project=other")
    with pytest.raises(ImproperConfigurationError):
        BigQueryConfig(replicas=True)


def test_bigquery_replica_preserves_explicit_storage_client_provider() -> None:
    def client_provider() -> object:
        return object()

    primary = BigQueryConfig(
        connection_config={"project": "writer"}, driver_features={"_storage_write_client_provider": client_provider}
    )
    replica = primary.derive_pool(project="reader")
    assert replica.driver_features["_storage_write_client_provider"] is client_provider
    assert primary.driver_features["_storage_write_client_provider"] is client_provider


@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "error-exit"])
@pytest.mark.parametrize("rollback_fails", [False, True], ids=["rollback-ok", "rollback-fails"])
def test_bigquery_session_context_rolls_back_active_script_transaction(
    monkeypatch: MonkeyPatch, body_raises: bool, rollback_fails: bool
) -> None:
    """BigQuerySessionContext rolls back active script transactions on clean and error exit and always releases."""
    conn = object()
    release = MagicMock()
    rollback_err = RuntimeError("bq rollback failed")
    fake_driver = MagicMock()
    fake_driver._connection_in_transaction.return_value = True
    if rollback_fails:
        fake_driver.rollback.side_effect = rollback_err
    monkeypatch.setattr(bq_typing, "_get_driver_type", lambda: MagicMock(return_value=fake_driver))

    ctx = BigQuerySessionContext(
        acquire_connection=lambda: conn,
        release_connection=release,
        statement_config=default_statement_config,
        driver_features={},
        prepare_driver=lambda d: d,
    )
    if body_raises:
        with pytest.raises(ValueError, match="bq body failed") as caught, ctx:
            raise ValueError("bq body failed")
        assert caught.value is not cast("BaseException", rollback_err)
    elif rollback_fails:
        with pytest.raises(RuntimeError, match="bq rollback failed"), ctx:
            pass
    else:
        with ctx:
            pass

    fake_driver.rollback.assert_called_once_with()
    release.assert_called_once()
    fake_driver._mark_closed.assert_called_once_with()


@pytest.mark.parametrize("body_raises", [False, True], ids=["clean-exit", "body-exception"])
def test_bigquery_provide_session_detaches_driver_on_exit(body_raises: bool) -> None:
    """BigQueryConfig.provide_session detaches the yielded driver on clean and error exit."""
    client = MagicMock()
    config = BigQueryConfig(connection_instance=client, connection_config={"project": "p"})
    if body_raises:
        with pytest.raises(RuntimeError, match="bq session error"), config.provide_session() as session:
            assert session.connection is client
            raise RuntimeError("bq session error")
    else:
        with config.provide_session() as session:
            assert session.connection is client

    assert session.connection is _CLOSED_CONNECTION


def test_bigquery_on_connection_create_error_propagates_directly(monkeypatch: MonkeyPatch) -> None:
    """User hook exceptions raised by on_connection_create propagate without ImproperConfigurationError wrapping."""
    closed = False

    class _FakeBigQueryClient:
        def __init__(self, **_kwargs: Any) -> None:
            self.project = "test-project"
            self.default_query_job_config = None

        def close(self) -> None:
            nonlocal closed
            closed = True

    def failing_hook(_connection: object) -> None:
        msg = "hook boom"
        raise RuntimeError(msg)

    monkeypatch.setattr(BigQueryConfig, "connection_type", _FakeBigQueryClient)
    config = BigQueryConfig(
        connection_config={"project": "test-project"}, driver_features={"on_connection_create": failing_hook}
    )

    with pytest.raises(RuntimeError, match="hook boom"):
        config.create_connection()
    assert closed is True
    assert config._connection_instance is None


@pytest.mark.parametrize(
    "replica_url",
    [
        pytest.param("bigquery://user:secret_pw@reader/mart", id="user-and-password"),
        pytest.param("bigquery://tok@reader/mart", id="user-only"),
    ],
)
def test_bigquery_replica_url_rejects_userinfo_without_echoing(replica_url: str) -> None:
    """Replica URLs reject userinfo credentials without echoing netloc secrets."""
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError, match="userinfo") as caught:
        BigQueryConfig(connection_config={"project": "writer"}, replicas=replica_url)
    assert "secret_pw" not in str(caught.value)
    assert "tok@" not in str(caught.value)


def test_bigquery_replica_url_omits_empty_dataset_and_accepts_query_dataset() -> None:
    """Replica URLs without a path omit dataset_id while accepting dataset_id query params."""
    no_dataset = BigQueryConfig(connection_config={"project": "writer"}, replicas="bigquery://reader")
    assert "dataset_id" not in no_dataset.replica_groups["default"].configs[0].connection_config

    query_dataset = BigQueryConfig(
        connection_config={"project": "writer"}, replicas="bigquery://reader?dataset_id=analytics"
    )
    assert query_dataset.replica_groups["default"].configs[0].connection_config["dataset_id"] == "analytics"


def test_bigquery_create_connection_redacts_project_in_error(monkeypatch: MonkeyPatch) -> None:
    """Project values containing secret markers are redacted in connection errors."""
    from sqlspec.exceptions import ImproperConfigurationError

    def boom(**_kwargs: Any) -> Any:
        msg = "failed"
        raise RuntimeError(msg)

    monkeypatch.setattr(BigQueryConfig, "connection_type", boom)
    cfg = BigQueryConfig(connection_config={"project": "postgresql://admin:s3cr3t@host/db"})
    with pytest.raises(ImproperConfigurationError) as caught:
        cfg.create_connection()
    assert "s3cr3t" not in str(caught.value)


def test_bigquery_copy_job_config_copies_table_definitions_and_labels() -> None:
    """copy_job_config preserves table_definitions and _setup_default_job_config copies labels."""
    from google.cloud.bigquery import ExternalConfig

    from sqlspec.adapters.bigquery.core import copy_job_config

    ext = ExternalConfig("CSV")
    source = QueryJobConfig(table_definitions={"ext_tbl": ext})
    target = QueryJobConfig()
    copy_job_config(source, target)
    assert target.table_definitions is not None
    assert target.table_definitions["ext_tbl"].to_api_repr() == ext.to_api_repr()

    empty_source = QueryJobConfig()
    copy_job_config(empty_source, target)
    assert target.table_definitions["ext_tbl"].to_api_repr() == ext.to_api_repr()

    labels = {"env": "prod"}
    cfg = BigQueryConfig(connection_config={"project": "p", "labels": labels})
    labels["env"] = "mutated"
    assert cfg.connection_config["default_query_job_config"].labels == {"env": "prod"}


def test_bigquery_connection_params_client_options_accepts_mapping() -> None:
    """BigQueryConnectionParams.client_options allows Mapping[str, Any]."""
    from collections.abc import Mapping

    hint = str(BigQueryConnectionParams.__annotations__["client_options"])
    assert Mapping.__name__ in hint
