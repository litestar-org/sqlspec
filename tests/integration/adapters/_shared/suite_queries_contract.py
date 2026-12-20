"""Shared parameter, query, pagination, EXPLAIN, MERGE, and vector contracts."""

from pathlib import Path

import pytest

from tests.integration.adapters._shared._cases import (
    DriverCaseContext,
    async_driver_params_with,
    async_driver_params_with_extra_scope,
    sync_driver_params_with,
    sync_driver_params_with_extra_scope,
)
from tests.integration.adapters._shared._inputs import (
    EXPLAIN_PARAMS,
    PARAMETER_PROFILE_PARAMS,
    PARAMETER_STYLE_EXECUTE_MANY_PARAMS,
    PARAMETER_STYLE_EXECUTE_PARAMS,
    ExplainCase,
    ParameterProfileCase,
    ParameterStyleCase,
)
from tests.integration.adapters._shared.behaviors.crud import (
    assert_async_complex_query_contract,
    assert_async_cursor_pagination_contract,
    assert_async_filter_contract,
    assert_async_set_operation_pagination_contract,
    assert_sync_complex_query_contract,
    assert_sync_cursor_pagination_contract,
    assert_sync_filter_contract,
    assert_sync_set_operation_pagination_contract,
)
from tests.integration.adapters._shared.behaviors.explain import (
    assert_async_explain_contract,
    assert_async_explain_modifiers_contract,
    assert_sync_explain_contract,
    assert_sync_explain_modifiers_contract,
)
from tests.integration.adapters._shared.behaviors.merge import (
    assert_async_merge_bulk_contract,
    assert_async_merge_contract,
    assert_sync_merge_bulk_contract,
    assert_sync_merge_contract,
    assert_sync_table_fixtures_merge_contract,
)
from tests.integration.adapters._shared.behaviors.types import (
    assert_async_param_codecs_contract,
    assert_async_parameter_contract,
    assert_async_parameter_style_contract,
    assert_async_vector_contract,
    assert_sync_param_codecs_contract,
    assert_sync_parameter_contract,
    assert_sync_parameter_style_contract,
    assert_sync_vector_contract,
)


@pytest.mark.parametrize("parameter_case", PARAMETER_PROFILE_PARAMS)
def test_sync_parameter_contract(sync_driver_case: DriverCaseContext, parameter_case: ParameterProfileCase) -> None:
    """Sync drivers bind supported parameter styles consistently."""
    assert_sync_parameter_contract(sync_driver_case.driver, sync_driver_case.case, parameter_case)


@pytest.mark.parametrize("parameter_case", PARAMETER_PROFILE_PARAMS)
async def test_async_parameter_contract(
    async_driver_case: DriverCaseContext, parameter_case: ParameterProfileCase
) -> None:
    """Async drivers bind supported parameter styles consistently."""
    await assert_async_parameter_contract(async_driver_case.driver, async_driver_case.case, parameter_case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with_extra_scope("param_codecs"), indirect=True
)
def test_sync_param_codecs_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers run folded driver-specific parameter-codec proofs (arrays/JSON/type fidelity)."""
    assert_sync_param_codecs_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with_extra_scope("param_codecs"), indirect=True
)
async def test_async_param_codecs_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers run folded driver-specific parameter-codec proofs (arrays/JSON/type fidelity)."""
    await assert_async_param_codecs_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize("parameter_style_case", PARAMETER_STYLE_EXECUTE_PARAMS)
def test_sync_parameter_style_execute_contract(
    sync_driver_case: DriverCaseContext, parameter_style_case: ParameterStyleCase
) -> None:
    """Sync drivers bind common execute parameter styles consistently."""
    assert_sync_parameter_style_contract(sync_driver_case.driver, sync_driver_case.case, parameter_style_case)


@pytest.mark.parametrize("parameter_style_case", PARAMETER_STYLE_EXECUTE_PARAMS)
async def test_async_parameter_style_execute_contract(
    async_driver_case: DriverCaseContext, parameter_style_case: ParameterStyleCase
) -> None:
    """Async drivers bind common execute parameter styles consistently."""
    await assert_async_parameter_style_contract(async_driver_case.driver, async_driver_case.case, parameter_style_case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_execute_many"), indirect=True)
@pytest.mark.parametrize("parameter_style_case", PARAMETER_STYLE_EXECUTE_MANY_PARAMS)
def test_sync_parameter_style_execute_many_contract(
    sync_capability_driver_case: DriverCaseContext, parameter_style_case: ParameterStyleCase
) -> None:
    """Sync drivers bind common execute_many parameter styles consistently."""
    assert_sync_parameter_style_contract(
        sync_capability_driver_case.driver, sync_capability_driver_case.case, parameter_style_case
    )


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_execute_many"), indirect=True
)
@pytest.mark.parametrize("parameter_style_case", PARAMETER_STYLE_EXECUTE_MANY_PARAMS)
async def test_async_parameter_style_execute_many_contract(
    async_capability_driver_case: DriverCaseContext, parameter_style_case: ParameterStyleCase
) -> None:
    """Async drivers bind common execute_many parameter styles consistently."""
    await assert_async_parameter_style_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case, parameter_style_case
    )


def test_sync_filter_contract(sync_driver_case: DriverCaseContext) -> None:
    """Sync drivers apply OrderBy/LimitOffset, InCollection, and Search filters."""
    assert_sync_filter_contract(sync_driver_case.driver, sync_driver_case.case)


async def test_async_filter_contract(async_driver_case: DriverCaseContext) -> None:
    """Async drivers apply OrderBy/LimitOffset, InCollection, and Search filters."""
    await assert_async_filter_contract(async_driver_case.driver, async_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_grouped_subquery"), indirect=True
)
def test_sync_complex_query_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers run grouped aggregation and correlated subquery selects."""
    assert_sync_complex_query_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_grouped_subquery"), indirect=True
)
async def test_async_complex_query_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers run grouped aggregation and correlated subquery selects."""
    await assert_async_complex_query_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


def test_sync_set_operation_pagination_contract(sync_driver_case: DriverCaseContext) -> None:
    """Set-operation pagination uses executable SQL on each sync adapter."""
    assert_sync_set_operation_pagination_contract(sync_driver_case.driver, sync_driver_case.case)


async def test_async_set_operation_pagination_contract(async_driver_case: DriverCaseContext) -> None:
    """Set-operation pagination uses executable SQL on each async adapter."""
    await assert_async_set_operation_pagination_contract(async_driver_case.driver, async_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_filtered_statement"), indirect=True
)
def test_sync_cursor_pagination_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers execute cursor-pagination queries cleanly."""
    assert_sync_cursor_pagination_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with("supports_filtered_statement"), indirect=True
)
async def test_async_cursor_pagination_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers execute cursor-pagination queries cleanly."""
    await assert_async_cursor_pagination_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("explain_case", EXPLAIN_PARAMS)
@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_explain"), indirect=True)
def test_sync_explain_contract(sync_capability_driver_case: DriverCaseContext, explain_case: ExplainCase) -> None:
    """Sync drivers execute EXPLAIN artifacts and return plan rows."""
    assert_sync_explain_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case, explain_case)


@pytest.mark.parametrize("explain_case", EXPLAIN_PARAMS)
@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_explain"), indirect=True)
async def test_async_explain_contract(
    async_capability_driver_case: DriverCaseContext, explain_case: ExplainCase
) -> None:
    """Async drivers execute EXPLAIN artifacts and return plan rows."""
    await assert_async_explain_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case, explain_case
    )


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with_extra_scope("explain_modifiers"), indirect=True
)
def test_sync_explain_modifiers_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers run their folded dialect-specific EXPLAIN modifier proofs (analyze/format/verbose)."""
    assert_sync_explain_modifiers_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize(
    "async_capability_driver_case", async_driver_params_with_extra_scope("explain_modifiers"), indirect=True
)
async def test_async_explain_modifiers_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers run their folded dialect-specific EXPLAIN modifier proofs (analyze/format/verbose)."""
    await assert_async_explain_modifiers_contract(
        async_capability_driver_case.driver, async_capability_driver_case.case
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_merge"), indirect=True)
def test_sync_merge_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers that opt into MERGE cover update, insert, expression, NULL, and table-source paths."""
    assert_sync_merge_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_merge"), indirect=True)
async def test_async_merge_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers that opt into MERGE cover update, insert, expression, NULL, and table-source paths."""
    await assert_async_merge_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_merge_bulk"), indirect=True)
def test_sync_merge_bulk_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync drivers that opt into bulk MERGE cover bulk source expansion and mixed upsert paths."""
    assert_sync_merge_bulk_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_merge_bulk"), indirect=True)
async def test_async_merge_bulk_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async drivers that opt into bulk MERGE cover bulk source expansion and mixed upsert paths."""
    await assert_async_merge_bulk_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


@pytest.mark.parametrize(
    "sync_capability_driver_case", sync_driver_params_with("supports_table_fixtures_merge"), indirect=True
)
def test_sync_table_fixtures_merge_contract(sync_capability_driver_case: DriverCaseContext, tmp_path: Path) -> None:
    """Sync MERGE-capable dialects upsert single-key and multi-key table fixtures while preserving primary keys."""
    assert_sync_table_fixtures_merge_contract(
        sync_capability_driver_case.driver, sync_capability_driver_case.case, tmp_path
    )


@pytest.mark.parametrize("sync_capability_driver_case", sync_driver_params_with("supports_vector"), indirect=True)
def test_sync_vector_contract(sync_capability_driver_case: DriverCaseContext) -> None:
    """Sync vector-capable drivers execute vector distance and similarity builders."""
    assert_sync_vector_contract(sync_capability_driver_case.driver, sync_capability_driver_case.case)


@pytest.mark.parametrize("async_capability_driver_case", async_driver_params_with("supports_vector"), indirect=True)
async def test_async_vector_contract(async_capability_driver_case: DriverCaseContext) -> None:
    """Async vector-capable drivers execute vector distance and similarity builders."""
    await assert_async_vector_contract(async_capability_driver_case.driver, async_capability_driver_case.case)


__all__ = (
    "test_async_complex_query_contract",
    "test_async_cursor_pagination_contract",
    "test_async_explain_contract",
    "test_async_explain_modifiers_contract",
    "test_async_filter_contract",
    "test_async_merge_bulk_contract",
    "test_async_merge_contract",
    "test_async_param_codecs_contract",
    "test_async_parameter_contract",
    "test_async_parameter_style_execute_contract",
    "test_async_parameter_style_execute_many_contract",
    "test_async_set_operation_pagination_contract",
    "test_async_vector_contract",
    "test_sync_complex_query_contract",
    "test_sync_cursor_pagination_contract",
    "test_sync_explain_contract",
    "test_sync_explain_modifiers_contract",
    "test_sync_filter_contract",
    "test_sync_merge_bulk_contract",
    "test_sync_merge_contract",
    "test_sync_param_codecs_contract",
    "test_sync_parameter_contract",
    "test_sync_parameter_style_execute_contract",
    "test_sync_parameter_style_execute_many_contract",
    "test_sync_set_operation_pagination_contract",
    "test_sync_table_fixtures_merge_contract",
    "test_sync_vector_contract",
)
