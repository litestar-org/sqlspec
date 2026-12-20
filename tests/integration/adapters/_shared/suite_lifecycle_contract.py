"""Shared lifecycle, connect-time settings, and driver-feature contracts."""

from collections.abc import Sequence
from typing import cast

import pytest
from _pytest.mark.structures import ParameterSet

from tests.integration.adapters._shared._cases import (
    ASYNC_DRIVER_CASES,
    SYNC_DRIVER_CASES,
    DriverCase,
    DriverCaseContext,
    async_driver_params_with,
    async_driver_params_with_extra_scope,
    get_driver_case,
    sync_driver_params_with,
    sync_driver_params_with_extra_scope,
)
from tests.integration.adapters._shared._driver_type_system import (
    DRIVER_FEATURE_CONTRACT_GROUPS,
    get_driver_feature_consumed_keys,
    get_driver_feature_keys,
)
from tests.integration.adapters._shared.behaviors import (
    AsyncConfigFactory,
    SyncConfigFactory,
    assert_async_connect_time_settings_contract,
    assert_async_connection_hook_contract,
    assert_async_connection_instance_contract,
    assert_async_custom_json_serializer_contract,
    assert_async_custom_type_adapters_contract,
    assert_async_driver_feature_parity_contract,
    assert_async_driver_feature_row_format_contract,
    assert_async_driver_features_contract,
    assert_async_lowercase_columns_contract,
    assert_async_pooling_contract,
    assert_async_uuid_feature_contract,
    assert_sync_connect_time_settings_contract,
    assert_sync_connection_hook_contract,
    assert_sync_connection_instance_contract,
    assert_sync_custom_json_serializer_contract,
    assert_sync_custom_type_adapters_contract,
    assert_sync_driver_feature_parity_contract,
    assert_sync_driver_feature_row_format_contract,
    assert_sync_driver_features_contract,
    assert_sync_lowercase_columns_contract,
    assert_sync_pooling_contract,
    assert_sync_uuid_feature_contract,
    validate_extra_assertions,
)

SQLITE_SYNC_CASE = get_driver_case("sqlite-sync")
AIOSQLITE_ASYNC_CASE = get_driver_case("aiosqlite-async")


def _sync_factory(context: DriverCaseContext) -> SyncConfigFactory:
    assert context.make_config is not None, (
        f"{context.case.adapter} declares lifecycle support without a config factory"
    )
    return cast("SyncConfigFactory", context.make_config)


def _async_factory(context: DriverCaseContext) -> AsyncConfigFactory:
    assert context.make_config is not None, (
        f"{context.case.adapter} declares lifecycle support without a config factory"
    )
    return cast("AsyncConfigFactory", context.make_config)


def _disabled_first_params(group_name: str, cases: Sequence[DriverCase]) -> tuple[ParameterSet, ...]:
    group = DRIVER_FEATURE_CONTRACT_GROUPS[group_name]
    if not group.enabled:
        return ()
    return tuple(
        pytest.param(case, id=case.id, marks=case.marks) for case in cases if case.adapter in group.enabled_adapters
    )


def _assert_driver_feature_honesty(adapter: str) -> None:
    declared = set(get_driver_feature_keys(adapter))
    consumed = set(get_driver_feature_consumed_keys(adapter))
    missing = sorted(declared - consumed)

    assert consumed, f"{adapter} has no consumed DriverFeatures registry entry"
    assert not missing, f"{adapter} declares unconsumed DriverFeatures keys: {missing!r}"


@pytest.mark.parametrize("sync_lifecycle_driver_case", sync_driver_params_with("supports_pooling"), indirect=True)
def test_sync_pooling_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync pooled configs share data across sessions drawn from the same pool."""
    assert sync_lifecycle_driver_case.case.supports_pooling
    assert_sync_pooling_contract(_sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case)


@pytest.mark.parametrize("async_lifecycle_driver_case", async_driver_params_with("supports_pooling"), indirect=True)
async def test_async_pooling_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Async pooled configs share data across sessions drawn from the same pool."""
    assert async_lifecycle_driver_case.case.supports_pooling
    await assert_async_pooling_contract(_async_factory(async_lifecycle_driver_case), async_lifecycle_driver_case.case)


@pytest.mark.parametrize(
    "sync_lifecycle_driver_case", sync_driver_params_with("supports_connection_instance"), indirect=True
)
def test_sync_connection_instance_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync configs honor an injected connection_instance pool."""
    assert sync_lifecycle_driver_case.case.supports_connection_instance
    assert_sync_connection_instance_contract(_sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case)


@pytest.mark.parametrize(
    "async_lifecycle_driver_case", async_driver_params_with("supports_connection_instance"), indirect=True
)
async def test_async_connection_instance_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Async configs honor an injected connection_instance pool."""
    assert async_lifecycle_driver_case.case.supports_connection_instance
    await assert_async_connection_instance_contract(
        _async_factory(async_lifecycle_driver_case), async_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_lifecycle_driver_case", sync_driver_params_with("supports_connection_hook"), indirect=True
)
def test_sync_connection_hook_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync adapters invoke the on_connection_create driver-feature hook."""
    assert sync_lifecycle_driver_case.case.supports_connection_hook
    assert_sync_connection_hook_contract(_sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case)


@pytest.mark.parametrize(
    "async_lifecycle_driver_case", async_driver_params_with("supports_connection_hook"), indirect=True
)
async def test_async_connection_hook_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Async adapters invoke the on_connection_create driver-feature hook."""
    assert async_lifecycle_driver_case.case.supports_connection_hook
    await assert_async_connection_hook_contract(
        _async_factory(async_lifecycle_driver_case), async_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_lifecycle_driver_case", sync_driver_params_with("supports_lowercase_columns"), indirect=True
)
def test_sync_lowercase_columns_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync drivers honor the lowercase-column-name driver feature (default on; uppercase when disabled)."""
    assert sync_lifecycle_driver_case.case.supports_lowercase_columns
    assert_sync_lowercase_columns_contract(_sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case)


@pytest.mark.parametrize(
    "async_lifecycle_driver_case", async_driver_params_with("supports_lowercase_columns"), indirect=True
)
async def test_async_lowercase_columns_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Async drivers honor the lowercase-column-name driver feature (default on; uppercase when disabled)."""
    assert async_lifecycle_driver_case.case.supports_lowercase_columns
    await assert_async_lowercase_columns_contract(
        _async_factory(async_lifecycle_driver_case), async_lifecycle_driver_case.case
    )


@pytest.mark.parametrize("sync_lifecycle_driver_case", sync_driver_params_with("supports_uuid_feature"), indirect=True)
def test_sync_uuid_feature_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync drivers honor the UUID driver feature (enabled binds/returns uuid.UUID; disabled returns raw form)."""
    assert sync_lifecycle_driver_case.case.supports_uuid_feature
    assert_sync_uuid_feature_contract(_sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case)


@pytest.mark.parametrize(
    "async_lifecycle_driver_case", async_driver_params_with("supports_uuid_feature"), indirect=True
)
async def test_async_uuid_feature_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Async drivers honor the UUID driver feature (enabled binds/returns uuid.UUID; disabled returns raw form)."""
    assert async_lifecycle_driver_case.case.supports_uuid_feature
    await assert_async_uuid_feature_contract(
        _async_factory(async_lifecycle_driver_case), async_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_lifecycle_driver_case", sync_driver_params_with("supports_custom_json_serializer"), indirect=True
)
def test_sync_custom_json_serializer_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync drivers invoke a custom json_serializer driver feature when binding a dict to a JSON column."""
    assert sync_lifecycle_driver_case.case.supports_custom_json_serializer
    assert_sync_custom_json_serializer_contract(
        _sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "async_lifecycle_driver_case", async_driver_params_with("supports_custom_json_serializer"), indirect=True
)
async def test_async_custom_json_serializer_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Async drivers invoke a custom json_serializer driver feature when binding a dict to a JSON column."""
    assert async_lifecycle_driver_case.case.supports_custom_json_serializer
    await assert_async_custom_json_serializer_contract(
        _async_factory(async_lifecycle_driver_case), async_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_lifecycle_driver_case", sync_driver_params_with("supports_custom_type_adapters"), indirect=True
)
def test_sync_custom_type_adapters_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """Sync drivers hydrate JSON columns to dict/list with custom type adapters enabled (str without)."""
    assert sync_lifecycle_driver_case.case.supports_custom_type_adapters
    assert_sync_custom_type_adapters_contract(
        _sync_factory(sync_lifecycle_driver_case), sync_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_lifecycle_driver_case",
    (pytest.param(SQLITE_SYNC_CASE, id=SQLITE_SYNC_CASE.id, marks=SQLITE_SYNC_CASE.marks),),
    indirect=True,
)
def test_sync_connect_time_settings_contract(sync_lifecycle_driver_case: DriverCaseContext) -> None:
    """SQLite exposes its connect-time settings without fixture overrides."""
    assert sync_lifecycle_driver_case.make_config is not None
    assert_sync_connect_time_settings_contract(
        cast("SyncConfigFactory", sync_lifecycle_driver_case.make_config), sync_lifecycle_driver_case.case
    )


@pytest.mark.parametrize(
    "async_lifecycle_driver_case",
    (pytest.param(AIOSQLITE_ASYNC_CASE, id=AIOSQLITE_ASYNC_CASE.id, marks=AIOSQLITE_ASYNC_CASE.marks),),
    indirect=True,
)
async def test_async_connect_time_settings_contract(async_lifecycle_driver_case: DriverCaseContext) -> None:
    """Aiosqlite exposes its connect-time settings without fixture overrides."""
    assert async_lifecycle_driver_case.make_config is not None
    await assert_async_connect_time_settings_contract(
        cast("AsyncConfigFactory", async_lifecycle_driver_case.make_config), async_lifecycle_driver_case.case
    )


@pytest.mark.parametrize("adapter", DRIVER_FEATURE_CONTRACT_GROUPS["feature_honesty"].enabled_adapters)
def test_driver_feature_honesty_registry_covers_enabled_adapters(adapter: str) -> None:
    """Every feature-honesty-enabled adapter has an explicit consumed-key registry entry."""
    _assert_driver_feature_honesty(adapter)


@pytest.mark.parametrize("sync_driver_case", _disabled_first_params("feature_honesty", SYNC_DRIVER_CASES))
def test_sync_driver_feature_honesty_contract(sync_driver_case: DriverCase) -> None:
    """Sync DriverFeatures TypedDict keys are tracked as consumed after adapter migration."""
    _assert_driver_feature_honesty(sync_driver_case.adapter)


@pytest.mark.parametrize("async_driver_case", _disabled_first_params("feature_honesty", ASYNC_DRIVER_CASES))
async def test_async_driver_feature_honesty_contract(async_driver_case: DriverCase) -> None:
    """Async DriverFeatures TypedDict keys are tracked as consumed after adapter migration."""
    _assert_driver_feature_honesty(async_driver_case.adapter)


@pytest.mark.parametrize(
    "sync_driver_case",
    _disabled_first_params("enable_false_semantics", (get_driver_case("sqlite-sync"),)),
    indirect=True,
)
def test_sync_driver_feature_semantics_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync enable-false semantics stays inert unless the feature is explicitly enabled."""
    assert sync_driver_case.make_config is not None
    assert_sync_custom_type_adapters_contract(
        cast("SyncConfigFactory", sync_driver_case.make_config), sync_driver_case.case
    )


@pytest.mark.parametrize(
    "async_driver_case",
    _disabled_first_params("enable_false_semantics", (get_driver_case("aiosqlite-async"),)),
    indirect=True,
)
async def test_async_driver_feature_semantics_contract(async_driver_case: DriverCaseContext) -> None:
    """Async enable-false semantics stays inert unless the feature is explicitly enabled."""
    assert async_driver_case.make_config is not None
    await assert_async_custom_type_adapters_contract(
        cast("AsyncConfigFactory", async_driver_case.make_config), async_driver_case.case
    )


@pytest.mark.parametrize(
    "sync_driver_case",
    _disabled_first_params(
        "parity",
        tuple(
            case for case in SYNC_DRIVER_CASES if case.supports_arrow_streaming or case.supports_native_row_streaming
        ),
    ),
    indirect=True,
)
def test_sync_driver_feature_parity_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync buffered, streamed, and Arrow values stay equal for a canonical fixture."""
    assert_sync_driver_feature_parity_contract(sync_driver_case.driver, sync_driver_case.case)


@pytest.mark.parametrize(
    "async_driver_case",
    _disabled_first_params(
        "parity",
        tuple(
            case for case in ASYNC_DRIVER_CASES if case.supports_arrow_streaming or case.supports_native_row_streaming
        ),
    ),
    indirect=True,
)
async def test_async_driver_feature_parity_contract(async_driver_case: DriverCaseContext) -> None:
    """Async buffered, streamed, and Arrow values stay equal for a canonical fixture."""
    await assert_async_driver_feature_parity_contract(async_driver_case.driver, async_driver_case.case)


@pytest.mark.parametrize("sync_driver_case", _disabled_first_params("row_format", SYNC_DRIVER_CASES), indirect=True)
def test_sync_driver_feature_row_format_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync row-format tags match the actual configured row shape."""
    make_config = cast("SyncConfigFactory | None", sync_driver_case.make_config)
    assert_sync_driver_feature_row_format_contract(make_config, sync_driver_case.case)


@pytest.mark.parametrize("async_driver_case", _disabled_first_params("row_format", ASYNC_DRIVER_CASES), indirect=True)
async def test_async_driver_feature_row_format_contract(async_driver_case: DriverCaseContext) -> None:
    """Async row-format tags match the actual configured row shape."""
    make_config = cast("AsyncConfigFactory | None", async_driver_case.make_config)
    await assert_async_driver_feature_row_format_contract(make_config, async_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with_extra_scope("driver_features"), indirect=True
)
def test_sync_driver_features_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers run folded driver-feature proofs opted in via extra_assertions."""
    assert_sync_driver_features_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with_extra_scope("driver_features"), indirect=True
)
async def test_async_driver_features_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers run folded driver-feature proofs opted in via extra_assertions."""
    await assert_async_driver_features_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


def test_bigquery_contract_declares_job_control_assertion() -> None:
    """BigQuery keeps job-control wiring covered in the shared contract matrix."""
    case = get_driver_case("bigquery-sync")

    assert "driver_features:bigquery_job_controls" in case.extra_assertions


def test_oracle_contract_declares_batch_error_assertions() -> None:
    """Oracle keeps batch-errors metadata covered in the shared contract matrix."""
    sync_case = get_driver_case("oracledb-sync")
    async_case = get_driver_case("oracledb-async")

    assert "driver_features:oracle_batch_errors" in sync_case.extra_assertions
    assert "driver_features:oracle_batch_errors" in async_case.extra_assertions
    validate_extra_assertions(sync_case)
    validate_extra_assertions(async_case)


def test_oracle_contract_declares_plsql_assertions() -> None:
    """Oracle keeps PL/SQL script execution covered in the shared contract matrix."""
    sync_case = get_driver_case("oracledb-sync")
    async_case = get_driver_case("oracledb-async")

    assert "driver_features:oracle_plsql" in sync_case.extra_assertions
    assert "driver_features:oracle_plsql" in async_case.extra_assertions
    validate_extra_assertions(sync_case)
    validate_extra_assertions(async_case)


def test_oracle_contract_declares_lob_fetch_matrix_assertions() -> None:
    """Oracle LOB fetch behavior stays in the shared contract matrix."""
    sync_case = get_driver_case("oracledb-sync")
    async_case = get_driver_case("oracledb-async")

    assert "oracle_lob_fetch:matrix" in sync_case.extra_assertions
    assert "oracle_lob_fetch:matrix" in async_case.extra_assertions
    validate_extra_assertions(sync_case)
    validate_extra_assertions(async_case)


def test_spanner_contract_status_defers_session_controls_explicitly() -> None:
    """Spanner remains deferred in the shared matrix until a safe active contract is available."""
    case = get_driver_case("spanner-sync")

    assert case.integration_status == "deferred"
    assert case.reason is not None
    assert "session controls" in case.reason


__all__ = (
    "test_async_connect_time_settings_contract",
    "test_async_connection_hook_contract",
    "test_async_connection_instance_contract",
    "test_async_custom_json_serializer_contract",
    "test_async_driver_feature_honesty_contract",
    "test_async_driver_feature_parity_contract",
    "test_async_driver_feature_row_format_contract",
    "test_async_driver_feature_semantics_contract",
    "test_async_driver_features_contract",
    "test_async_lowercase_columns_contract",
    "test_async_pooling_contract",
    "test_async_uuid_feature_contract",
    "test_bigquery_contract_declares_job_control_assertion",
    "test_driver_feature_honesty_registry_covers_enabled_adapters",
    "test_oracle_contract_declares_batch_error_assertions",
    "test_oracle_contract_declares_lob_fetch_matrix_assertions",
    "test_oracle_contract_declares_plsql_assertions",
    "test_spanner_contract_status_defers_session_controls_explicitly",
    "test_sync_connect_time_settings_contract",
    "test_sync_connection_hook_contract",
    "test_sync_connection_instance_contract",
    "test_sync_custom_json_serializer_contract",
    "test_sync_custom_type_adapters_contract",
    "test_sync_driver_feature_honesty_contract",
    "test_sync_driver_feature_parity_contract",
    "test_sync_driver_feature_row_format_contract",
    "test_sync_driver_feature_semantics_contract",
    "test_sync_driver_features_contract",
    "test_sync_lowercase_columns_contract",
    "test_sync_pooling_contract",
    "test_sync_uuid_feature_contract",
)
