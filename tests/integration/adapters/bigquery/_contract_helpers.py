"""BigQuery-owned dialect contract helpers and extra-assertion registrations."""

import inspect
from typing import cast

import pytest

from sqlspec.exceptions import SQLSpecError
from tests.integration.adapters._shared._cases import DriverCase
from tests.integration.adapters._shared.behaviors._helpers import SyncContractDriver, register_sync_extra_assertion
from tests.integration.adapters._shared.behaviors.streaming import _STREAMING_SCOPE
from tests.integration.adapters._shared.behaviors.types import DRIVER_FEATURES_SCOPE, PARAM_CODECS_SCOPE


def _assert_bigquery_pages(driver: object, case: DriverCase) -> None:
    sync_driver = cast("SyncContractDriver", driver)
    stream = sync_driver.select_stream(case.table.select_ordered_sql, chunk_size=10)
    try:
        next(iter(stream))
        assert stream._source._pages is not None  # pyright: ignore[reportPrivateUsage]
    finally:
        stream.close()


def _bigquery_param_codecs(driver: object, case: DriverCase) -> None:
    """Fold the sqlspec-side BigQuery empty-ARRAY type-inference guard (raised before the query runs).

    @-prefix key normalization, UNNEST(@values), and STRUCT(@...) parameter expressions need a typed
    column or native BigQuery for the emulator to bind them, so they stay adapter-local.
    """
    sync_driver = cast("SyncContractDriver", driver)

    with pytest.raises(SQLSpecError, match="Cannot determine BigQuery ARRAY type"):
        sync_driver.execute("SELECT ARRAY_LENGTH(@values)", values=[])


def _bigquery_sql_features(driver: object, case: DriverCase) -> None:
    """Fold BigQuery dialect scalar SQL: math/string/conditional/specific functions + ARRAY/STRUCT.

    Window functions + schema DDL are left as bigquery-local residuals because
    the emulator capability profile does not support them reliably.
    """
    sync_driver = cast("SyncContractDriver", driver)

    math_row = sync_driver.execute(
        "SELECT ABS(-42) AS abs_value, ROUND(3.15159234, 2) AS rounded, MOD(17, 5) AS mod_result, "
        "POWER(2, 3) AS power_result"
    ).get_data()[0]
    assert math_row == {"abs_value": 42, "rounded": 3.15, "mod_result": 2, "power_result": 8}

    string_row = sync_driver.execute(
        "SELECT UPPER('hello') AS u, LOWER('WORLD') AS l, LENGTH('BigQuery') AS n, CONCAT('Hello', ' ', 'World') AS c"
    ).get_data()[0]
    assert string_row == {"u": "HELLO", "l": "world", "n": 8, "c": "Hello World"}

    cond_row = sync_driver.execute(
        "SELECT CASE WHEN 1 > 0 THEN 'positive' ELSE 'negative' END AS case_result, "
        "IF(10 > 5, 'greater', 'lesser') AS if_result, IFNULL(NULL, 'default_value') AS ifnull_result, "
        "NULLIF(5, 5) AS nullif_result, COALESCE(NULL, NULL, 'first_non_null') AS coalesce_result"
    ).get_data()[0]
    assert cond_row == {
        "case_result": "positive",
        "if_result": "greater",
        "ifnull_result": "default_value",
        "nullif_result": None,
        "coalesce_result": "first_non_null",
    }

    fn_row = sync_driver.execute(
        "SELECT GENERATE_UUID() AS uuid_val, FARM_FINGERPRINT('test') AS fingerprint"
    ).get_data()[0]
    assert fn_row["uuid_val"] is not None
    assert fn_row["fingerprint"] is not None

    array_row = sync_driver.execute(
        "SELECT ARRAY[1, 2, 3, 4, 5] AS numbers, ARRAY_LENGTH(ARRAY[1, 2, 3, 4, 5]) AS array_len"
    ).get_data()[0]
    assert array_row["numbers"] == [1, 2, 3, 4, 5]
    assert array_row["array_len"] == 5

    struct_row = sync_driver.execute(
        "SELECT STRUCT('Alice' AS name, 25 AS age) AS person, STRUCT('Alice' AS name, 25 AS age).name AS person_name"
    ).get_data()[0]
    assert struct_row["person"]["name"] == "Alice"
    assert struct_row["person"]["age"] == 25
    assert struct_row["person_name"] == "Alice"


def _bigquery_job_controls(driver: object, case: DriverCase) -> None:
    """Fold BigQuery job-control wiring into the shared driver-feature contract."""
    assert "driver_features:bigquery_job_controls" in case.extra_assertions
    sync_driver = cast("SyncContractDriver", driver)
    assert not hasattr(driver, "execute_with_job")
    assert not hasattr(driver, "export_table_to_storage")

    execute_parameters = inspect.signature(sync_driver.execute).parameters
    for parameter_name in ("job_config", "job_retry", "job_result_timeout", "request_timeout", "enable_query_and_wait"):
        assert parameter_name not in execute_parameters

    assert getattr(driver, "_job_result_timeout") == 30.0
    assert getattr(driver, "_job_retry_deadline") == 0.0
    assert getattr(driver, "_job_retry") is None
    assert getattr(driver, "_request_timeout") == 15.0
    assert getattr(driver, "_enable_query_and_wait") is True


_REGISTERED = False


def register_contract_helpers() -> None:
    """Register BigQuery-owned extra assertions once."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True
    register_sync_extra_assertion("streaming_native:bigquery", _STREAMING_SCOPE, _assert_bigquery_pages)
    register_sync_extra_assertion("param_codecs:bigquery", PARAM_CODECS_SCOPE, _bigquery_param_codecs)
    register_sync_extra_assertion(
        "driver_features:bigquery_sql_features", DRIVER_FEATURES_SCOPE, _bigquery_sql_features
    )
    register_sync_extra_assertion(
        "driver_features:bigquery_job_controls", DRIVER_FEATURES_SCOPE, _bigquery_job_controls
    )


__all__ = ("register_contract_helpers",)
