"""Unit tests for Litestar filter providers (issue #405)."""

import asyncio
import copy
import datetime as dt
import inspect
from typing import TYPE_CHECKING, Any, Literal, NoReturn, cast

import pytest
from litestar import Request, get
from litestar.config.app import AppConfig
from litestar.exceptions import ValidationException
from litestar.testing import create_test_client
from litestar.types import HTTPScope

from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.base import SQLSpec
from sqlspec.core import (
    BeforeAfterFilter,
    CursorKey,
    InCollectionFilter,
    LimitOffsetFilter,
    NotInCollectionFilter,
    NotNullFilter,
    NullFilter,
    OrderByFilter,
    SearchFilter,
)
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.extensions.litestar import providers as litestar_providers
from sqlspec.extensions.litestar.plugin import SQLSpecPlugin
from sqlspec.extensions.litestar.providers import (
    DependencyCache,
    FieldNameType,
    FilterConfig,
    _configured_filter_aggregator,
    _create_statement_filters,
    create_filter_dependencies,
    dep_cache,
)
from sqlspec.observability import ObservabilityConfig
from sqlspec.typing import LITESTAR_INSTALLED

if TYPE_CHECKING:
    from sqlspec.config import LifecycleConfig


def _provider_fn(provider: Any) -> Any:
    """Return the underlying callable for a Litestar 2 Provide or Litestar 3 Provider."""
    return provider.fn if hasattr(provider, "fn") else provider.dependency


if not LITESTAR_INSTALLED:
    pytest.skip("Litestar not installed", allow_module_level=True)


def _run(awaitable: Any) -> Any:
    return asyncio.run(awaitable)


@pytest.fixture(autouse=True)
def _clear_dependency_cache() -> Any:
    dep_cache.dependencies.clear()
    yield
    dep_cache.dependencies.clear()


def test_in_fields_creates_provider_and_aggregate_param() -> None:
    """in_fields config creates both individual provider and aggregate parameter."""
    config = FilterConfig(in_fields={FieldNameType(name="status", type_hint=str)})
    deps = _create_statement_filters(config)
    assert "status_in_filter" in deps
    assert "filters" in deps


def test_in_fields_provider_returns_filter_when_values_present() -> None:
    """Individual in_fields provider returns InCollectionFilter when values are given."""
    config = FilterConfig(in_fields={FieldNameType(name="status", type_hint=str)})
    deps = _create_statement_filters(config)
    provider = deps["status_in_filter"]
    result = _provider_fn(provider)(**{"status_in_values": ["active", "archived"]})
    assert isinstance(result, InCollectionFilter)
    assert result.field_name == "status"
    assert result.values is not None
    assert list(result.values) == ["active", "archived"]


def test_in_fields_provider_returns_none_when_no_values() -> None:
    """Individual in_fields provider returns None when values is None."""
    config = FilterConfig(in_fields={FieldNameType(name="status", type_hint=str)})
    deps = _create_statement_filters(config)
    provider = deps["status_in_filter"]
    result = _provider_fn(provider)(**{"status_in_values": None})
    assert result is None


def test_in_fields_provider_uses_unique_signature_param_per_field() -> None:
    """Each in_fields provider exposes a unique parameter name to prevent cross-binding (issue #435)."""
    import inspect as _inspect

    config = FilterConfig(
        in_fields={FieldNameType(name="status", type_hint=str), FieldNameType(name="role", type_hint=str)}
    )
    deps = _create_statement_filters(config)
    status_params = list(_inspect.signature(_provider_fn(deps["status_in_filter"])).parameters)
    role_params = list(_inspect.signature(_provider_fn(deps["role_in_filter"])).parameters)
    assert status_params == ["status_in_values"]
    assert role_params == ["role_in_values"]


def test_not_in_fields_provider_returns_filter_when_values_present() -> None:
    """Individual not_in_fields provider returns NotInCollectionFilter when values are given."""
    config = FilterConfig(not_in_fields={FieldNameType(name="status", type_hint=str)})
    deps = _create_statement_filters(config)
    provider = deps["status_not_in_filter"]
    result = _provider_fn(provider)(**{"status_not_in_values": ["deleted", "archived"]})
    assert isinstance(result, NotInCollectionFilter)
    assert result.field_name == "status"
    assert result.values is not None
    assert list(result.values) == ["deleted", "archived"]


def test_compiled_annotation_pair_providers_build_and_call() -> None:
    """Providers with paired annotation locals instantiate and call under compiled builds."""
    before = dt.datetime(2026, 1, 1, tzinfo=dt.UTC)
    after = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)
    deps = _create_statement_filters(
        FilterConfig(
            created_at=True,
            updated_at=True,
            pagination_type="limit_offset",
            pagination_size=25,
            search=["name", "email"],
            search_ignore_case=True,
            sort_field=["created_at", "name"],
            sort_order="asc",
        )
    )
    created_filter = _provider_fn(deps["created_filter"])(created_at_before=before, created_at_after=after)
    updated_filter = _provider_fn(deps["updated_filter"])(updated_at_before=before, updated_at_after=after)
    limit_offset_filter = _provider_fn(deps["limit_offset_filter"])(current_page=3, page_size=10)
    search_filter = _provider_fn(deps["search_filter"])(search_string="alice", ignore_case=False)
    order_by_filter = _provider_fn(deps["order_by_filter"])(field_name="name", sort_order="desc")
    assert isinstance(created_filter, BeforeAfterFilter)
    assert created_filter.field_name == "created_at"
    assert created_filter.before == before
    assert created_filter.after == after
    assert isinstance(updated_filter, BeforeAfterFilter)
    assert updated_filter.field_name == "updated_at"
    assert updated_filter.before == before
    assert updated_filter.after == after
    assert isinstance(limit_offset_filter, LimitOffsetFilter)
    assert limit_offset_filter.limit == 10
    assert limit_offset_filter.offset == 20
    assert isinstance(search_filter, SearchFilter)
    assert search_filter.field_name == {"name", "email"}
    assert search_filter.value == "alice"
    assert search_filter.ignore_case is False
    assert isinstance(order_by_filter, OrderByFilter)
    assert order_by_filter.field_name == "name"
    assert order_by_filter.sort_order == "desc"


def test_null_fields_list_creates_litestar_providers() -> None:
    config = FilterConfig(null_fields=["email", "deleted_at"])
    deps = _create_statement_filters(config)
    email_filter = _provider_fn(deps["email_null_filter"])(email_is_null=True)
    deleted_filter = _provider_fn(deps["deleted_at_null_filter"])(deleted_at_is_null=True)
    assert isinstance(email_filter, NullFilter)
    assert email_filter.field_name == "email"
    assert isinstance(deleted_filter, NullFilter)
    assert deleted_filter.field_name == "deleted_at"


def test_not_null_fields_list_creates_litestar_providers() -> None:
    config = FilterConfig(not_null_fields=["email", "updated_at"])
    deps = _create_statement_filters(config)
    email_filter = _provider_fn(deps["email_not_null_filter"])(email_is_not_null=True)
    updated_filter = _provider_fn(deps["updated_at_not_null_filter"])(updated_at_is_not_null=True)
    assert isinstance(email_filter, NotNullFilter)
    assert email_filter.field_name == "email"
    assert isinstance(updated_filter, NotNullFilter)
    assert updated_filter.field_name == "updated_at"


def test_aggregate_function_includes_in_filter() -> None:
    """Aggregate function includes InCollectionFilter in results."""
    config = FilterConfig(in_fields={FieldNameType(name="status", type_hint=str)})
    agg_fn = _configured_filter_aggregator(config)
    in_filter = InCollectionFilter(field_name="status", values=["active", "pending"])
    result = agg_fn(status_in_filter=in_filter)
    assert len(result) == 1
    assert isinstance(result[0], InCollectionFilter)
    assert result[0].field_name == "status"


def test_aggregate_function_excludes_none_in_filter() -> None:
    """Aggregate function excludes None in_filter values."""
    config = FilterConfig(in_fields={FieldNameType(name="status", type_hint=str)})
    agg_fn = _configured_filter_aggregator(config)
    result = agg_fn(status_in_filter=None)
    assert result == []


def test_aggregate_function_multiple_in_fields() -> None:
    """Aggregate function handles multiple in_fields."""
    config = FilterConfig(
        in_fields={FieldNameType(name="status", type_hint=str), FieldNameType(name="role", type_hint=str)}
    )
    agg_fn = _configured_filter_aggregator(config)
    status_filter = InCollectionFilter(field_name="status", values=["active"])
    role_filter = InCollectionFilter(field_name="role", values=["admin", "user"])
    result = agg_fn(status_in_filter=status_filter, role_in_filter=role_filter)
    assert len(result) == 2
    field_names = {f.field_name for f in result if isinstance(f, (InCollectionFilter, NotInCollectionFilter))}
    assert field_names == {"status", "role"}


def test_in_fields_with_string_config() -> None:
    """in_fields config with list of strings works correctly."""
    config = FilterConfig(in_fields=["status"])
    deps = _create_statement_filters(config)
    assert "status_in_filter" in deps
    assert "filters" in deps
    provider = deps["status_in_filter"]
    result = _provider_fn(provider)(**{"status_in_values": ["active"]})
    assert isinstance(result, InCollectionFilter)
    assert result.field_name == "status"


def test_order_by_provider_allows_configured_sort_field() -> None:
    """orderBy provider allows fields configured in sort_field."""
    config = FilterConfig(sort_field={"created_at", "name"})
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    result = _provider_fn(provider)(field_name="name", sort_order="asc")
    assert isinstance(result, OrderByFilter)
    assert result.field_name == "name"
    assert result.sort_order == "asc"


def test_order_by_provider_rejects_unconfigured_sort_field() -> None:
    """orderBy provider rejects fields outside the configured allowlist."""
    config = FilterConfig(sort_field={"created_at", "name"})
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    with pytest.raises(ValidationException) as exc_info:
        _provider_fn(provider)(field_name="password_hash", sort_order="asc")
    assert "Invalid orderBy field" in str(exc_info.value)


def test_order_by_provider_accepts_camelized_sort_field_alias() -> None:
    """orderBy provider accepts camelized aliases by default."""
    config = FilterConfig(sort_field=["created_at", "uploaded_collections"])
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    result = _provider_fn(provider)(field_name="uploadedCollections", sort_order="asc")
    assert isinstance(result, OrderByFilter)
    assert result.field_name == "uploaded_collections"
    assert result.sort_order == "asc"


def test_order_by_provider_accepts_explicit_sort_field_alias() -> None:
    """orderBy provider accepts explicit aliases when configured."""
    config = FilterConfig(
        sort_field=["created_at", "uploaded_collections"],
        sort_field_aliases={"uploadedCollections": "uploaded_collections"},
    )
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    result = _provider_fn(provider)(field_name="uploadedCollections", sort_order="asc")
    assert isinstance(result, OrderByFilter)
    assert result.field_name == "uploaded_collections"
    assert result.sort_order == "asc"


def test_order_by_provider_keeps_snake_case_sort_field_in_alias_mode() -> None:
    """Automatic alias mode preserves legacy snake_case query values."""
    config = FilterConfig(sort_field=["created_at", "uploaded_collections"])
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    result = _provider_fn(provider)(field_name="uploaded_collections", sort_order="desc")
    assert isinstance(result, OrderByFilter)
    assert result.field_name == "uploaded_collections"
    assert result.sort_order == "desc"


def test_order_by_provider_reports_display_aliases_for_invalid_alias() -> None:
    """Validation errors expose API-facing display values by default."""
    config = FilterConfig(sort_field=["created_at", "uploaded_collections"])
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    with pytest.raises(ValidationException) as exc_info:
        _provider_fn(provider)(field_name="uploadedCollectionz", sort_order="asc")
    message = str(exc_info.value)
    assert "Invalid orderBy field 'uploadedCollectionz'" in message
    assert "Allowed fields: createdAt, uploadedCollections" in message
    assert "uploaded_collections" not in message


def test_order_by_provider_uses_display_alias_as_query_default() -> None:
    """The orderBy parameter default uses the display alias by default."""
    config = FilterConfig(sort_field=["created_at", "uploaded_collections"])
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    field_param = inspect.signature(_provider_fn(provider)).parameters["field_name"]
    assert field_param.default == "createdAt"


def test_order_by_provider_can_disable_camelized_sort_field_aliases() -> None:
    """sort_field_camelize=False keeps orderBy validation snake_case-only."""
    config = FilterConfig(sort_field=["created_at", "uploaded_collections"], sort_field_camelize=False)
    deps = _create_statement_filters(config)
    provider = deps["order_by_filter"]
    field_param = inspect.signature(_provider_fn(provider)).parameters["field_name"]
    assert field_param.default == "created_at"
    with pytest.raises(ValidationException) as exc_info:
        _provider_fn(provider)(field_name="uploadedCollections", sort_order="asc")
    message = str(exc_info.value)
    assert "Invalid orderBy field 'uploadedCollections'" in message
    assert "Allowed fields: created_at, uploaded_collections" in message


def test_boolean_fields_creates_provider_and_aggregate_param() -> None:
    """boolean_fields config creates both individual provider and aggregate parameter."""
    from sqlspec.core import BooleanFilter

    config = FilterConfig(boolean_fields={"is_active"})
    deps = _create_statement_filters(config)
    assert "is_active_boolean_filter" in deps
    assert "filters" in deps
    provider = deps["is_active_boolean_filter"]
    result = _provider_fn(provider)(**{"is_active_boolean": True})
    assert isinstance(result, BooleanFilter)
    assert result.field_name == "is_active"
    assert result.value is True


def test_choice_fields_creates_provider_and_aggregate_param() -> None:
    """choice_fields config creates both individual provider and aggregate parameter."""
    from enum import Enum

    class StatusEnum(Enum):
        ACTIVE = "active"
        PENDING = "pending"

    from sqlspec.core import ChoicesFilter
    from sqlspec.extensions.litestar.providers import ChoiceField

    config = FilterConfig(choice_fields={ChoiceField("status", StatusEnum)})
    deps = _create_statement_filters(config)
    assert "status_choices_filter" in deps
    assert "filters" in deps
    provider = deps["status_choices_filter"]
    result = _provider_fn(provider)(**{"status_choices": [StatusEnum.ACTIVE]})
    assert isinstance(result, ChoicesFilter)
    assert result.field_name == "status"
    assert result.values == [StatusEnum.ACTIVE]


def test_aggregate_function_uses_new_style_parameter_annotations() -> None:
    """Aggregate function uses NamedDependency and SkipValidation annotations for Litestar 3.0."""
    config = FilterConfig(created_at=True)
    aggregate_fn = _configured_filter_aggregator(config)
    sig = inspect.signature(aggregate_fn)
    param = sig.parameters["created_filter"]
    annotation = param.annotation
    assert "NamedDependency" in repr(annotation) or "Dependency" in repr(annotation)
    assert "SkipValidation" in repr(annotation)
    assert param.default == inspect.Parameter.empty


def _build_plugin() -> SQLSpecPlugin:
    sqlspec = SQLSpec()
    sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    return SQLSpecPlugin(sqlspec=sqlspec)


def test_raise_missing_connection_raise_missing_connection_always_raises() -> None:
    plugin = _build_plugin()
    try:
        plugin._raise_missing_connection("db_connection")
    except ImproperConfigurationError as exc:
        assert "db_connection" in str(exc)
    else:
        msg = "_raise_missing_connection should not return"
        raise AssertionError(msg)


def test_raise_missing_connection_get_plugin_state_raises_for_unknown_key() -> None:
    plugin = _build_plugin()
    plugin.on_app_init(AppConfig())
    try:
        plugin._get_plugin_state("unknown")
    except KeyError as exc:
        assert "unknown" in str(exc)
    else:
        msg = "_get_plugin_state should raise for unknown keys"
        raise AssertionError(msg)


def test_raise_missing_connection_provide_request_connection_raises_when_connection_missing() -> None:
    plugin = _build_plugin()
    state = AppConfig().state
    scope = cast("HTTPScope", {"type": "http"})
    try:
        plugin.provide_db_connection("db_connection", state, scope)
    except ImproperConfigurationError as exc:
        assert "provide_db_connection_async" in str(exc)
    else:
        msg = "provide_db_connection should raise when no connection is scoped"
        raise AssertionError(msg)


def test_provide_request_session_defers_async_connection_when_none_is_scoped() -> None:
    plugin = _build_plugin()
    plugin.on_app_init(AppConfig())
    state = AppConfig().state
    scope = cast("HTTPScope", {"type": "http"})
    session = plugin.provide_db_session("db_session", state, scope)
    assert session.dialect == "sqlite"
    with pytest.raises(ImproperConfigurationError, match="provide_db_session_async"):
        _ = session.connection


def test_raise_missing_connection_raise_missing_connection_annotation_is_noreturn() -> None:
    assert SQLSpecPlugin._raise_missing_connection.__annotations__["return"] is NoReturn


def test_filter_query_parameter_titles() -> None:
    from litestar import Litestar, get
    from litestar.di import NamedDependency

    from sqlspec.extensions.litestar.providers import create_filter_dependencies

    @get("/")
    def handler(filters: NamedDependency[list[Any]]) -> list[Any]:
        return []

    app = Litestar([handler], dependencies=create_filter_dependencies({"search": "name", "sort_field": "name"}))
    parameters = app.openapi_schema.to_schema()["paths"]["/"]["get"]["parameters"]
    titles = {parameter["name"]: parameter["schema"]["title"] for parameter in parameters}
    assert titles["searchString"] == "Search term"
    assert titles["searchIgnoreCase"] == "Search should be case insensitive"
    assert titles["sortOrder"] == "Sort order"


@pytest.mark.parametrize("maximum", [None, 50, 2000])
def test_page_size_limit_is_applied(maximum: int | None) -> None:
    from typing import get_args

    config = FilterConfig(pagination_type="limit_offset")
    if maximum is not None:
        config["pagination_max_size"] = maximum
    provider = _provider_fn(_create_statement_filters(config)["limit_offset_filter"])
    assert get_args(inspect.signature(provider).parameters["page_size"].annotation)[1].le == (
        1000 if maximum is None else maximum
    )


@pytest.mark.parametrize(
    "size, maximum, message",
    [
        (21, 20, "pagination_size must not exceed"),
        (20, 0, "pagination_max_size must be at least 1"),
        (20, -1, "pagination_max_size must be at least 1"),
    ],
)
def test_page_size_invalid_configuration(size: int, maximum: int, message: str) -> None:
    from sqlspec.exceptions import ImproperConfigurationError

    config = FilterConfig(pagination_type="limit_offset", pagination_size=size, pagination_max_size=maximum)
    with pytest.raises(ImproperConfigurationError, match=message):
        _provider_fn(_create_statement_filters(config)["limit_offset_filter"])


@pytest.mark.parametrize("page_size, status", [(1000, 200), (1001, 400)])
def test_litestar_page_size_validation(page_size: int, status: int) -> None:
    from litestar import get
    from litestar.di import NamedDependency
    from litestar.testing import create_test_client

    from sqlspec.extensions.litestar.providers import create_filter_dependencies

    @get("/")
    def handler(filters: NamedDependency[list[Any]]) -> list[Any]:
        return []

    with create_test_client(
        handler, dependencies=create_filter_dependencies({"pagination_type": "limit_offset"})
    ) as client:
        assert client.get("/", params={"pageSize": page_size}).status_code == status
        parameters = client.app.openapi_schema.to_schema()["paths"]["/"]["get"]["parameters"]
        assert next(param["schema"]["maximum"] for param in parameters if param["name"] == "pageSize") == 1000


@pytest.mark.parametrize("keys", ["id", ["name", "id"], [("name", "desc"), "id"], [CursorKey("name"), ("id", "asc")]])
def test_cursor_key_shorthand_supports_sorting_and_signed_continuation(keys: Any) -> None:
    import copy

    config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=keys, pagination_cursor_secret="secret", sort_field="name"
    )
    provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    expected = (CursorKey("name", "desc"), CursorKey("id"))
    page_filter = _run(provider(field_name="name", sort_order="desc"))
    assert page_filter.keys == expected
    token = page_filter.encode({"name": "sample", "id": 7}, backward=False)
    canonical = _provider_fn(
        create_filter_dependencies(
            FilterConfig(
                pagination_type="cursor",
                pagination_cursor_keys=list(expected),
                pagination_cursor_secret="secret",
                sort_field="name",
            )
        )["cursor_filter"]
    )
    assert (
        _run(canonical(field_name="name", sort_order="desc")).encode({"name": "sample", "id": 7}, backward=False)
        == token
    )
    resumed = _run(copy.deepcopy(provider)(cursor=token, field_name="name", sort_order="desc"))
    assert resumed.keys == expected
    assert resumed.encode({"name": "sample", "id": 7}, backward=False) == token


def test_cursor_mode_requires_cursor_keys() -> None:
    with pytest.raises(ImproperConfigurationError, match="requires a non-empty 'pagination_cursor_keys'"):
        _create_statement_filters(FilterConfig(pagination_type="cursor"))


def test_cursor_provider_builds_filter_and_preserves_key_order() -> None:
    from sqlspec.core import CursorFilter, CursorKey

    config = FilterConfig(
        pagination_type="cursor",
        pagination_cursor_keys=[CursorKey("name"), CursorKey("id")],
        pagination_cursor_secret="secret",
        pagination_size=2,
        search="name",
    )
    provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    result = _run(provider())
    assert isinstance(result, CursorFilter)
    assert result.keys == tuple(config["pagination_cursor_keys"])
    assert result.limit == 2
    assert _run(provider(page_size=5)).limit == 5
    config["pagination_cursor_keys"] = list(reversed(config["pagination_cursor_keys"]))
    reverse_provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    assert _run(reverse_provider()).keys == tuple(config["pagination_cursor_keys"])
    assert reverse_provider is not provider
    dependencies = _create_statement_filters(config)
    assert set(dependencies) == {"cursor_filter", "search_filter", "filters"}
    assert list(inspect.signature(_provider_fn(dependencies["filters"])).parameters) == [
        "search_filter",
        "cursor_filter",
    ]


@pytest.mark.parametrize("field_name, order", [(None, None), ("name", "asc"), ("identifier", "desc")])
def test_cursor_provider_composes_order_by(field_name: str | None, order: Literal["asc", "desc"] | None) -> None:
    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor",
        pagination_cursor_keys=[CursorKey("id", nulls="last", result_name="identifier")],
        pagination_cursor_secret="secret",
        sort_field=["name", "id"],
        sort_field_aliases={"identifier": "id"},
    )
    provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    keys = _run(provider(field_name=field_name, sort_order=order)).keys
    if field_name == "identifier":
        assert keys == (CursorKey("id", "desc", nulls="last", result_name="identifier"),)
    else:
        assert keys == (CursorKey("name", order or "desc"), config["pagination_cursor_keys"][0])


def test_cursor_provider_rejects_unknown_order_by() -> None:
    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor",
        pagination_cursor_keys=[CursorKey("id")],
        pagination_cursor_secret="secret",
        sort_field="name",
    )
    provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    with pytest.raises(ValidationException, match="Invalid orderBy"):
        _run(provider(field_name="unknown"))


@pytest.mark.parametrize("token", ["garbage", ""])
def test_cursor_provider_invalid_cursor(token: str) -> None:
    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=[CursorKey("id")], pagination_cursor_secret="secret"
    )
    provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    with pytest.raises(ValidationException, match="Invalid pagination cursor"):
        _run(provider(cursor=token))


def test_cursor_secret_signs_tokens_and_rejects_tampering() -> None:
    import base64
    import json

    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=[CursorKey("id")], pagination_cursor_secret="secret"
    )
    provider = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    token = _run(provider()).encode({"id": 1}, backward=False)
    assert _run(provider(cursor=token)).limit == 20
    other_config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=[CursorKey("id")], pagination_cursor_secret="other"
    )
    other_provider = _provider_fn(create_filter_dependencies(other_config)["cursor_filter"])
    with pytest.raises(ValidationException, match="Invalid pagination cursor"):
        _run(other_provider(cursor=token))
    payload, signature = token.split(".")
    decoded = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    decoded["k"][0][0] = "s"
    tampered = base64.urlsafe_b64encode(json.dumps(decoded).encode()).rstrip(b"=").decode() + "." + signature
    with pytest.raises(ValidationException, match="Invalid pagination cursor"):
        _run(provider(cursor=tampered))


def test_cursor_sort_field_order_changes_cached_default() -> None:
    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor",
        pagination_cursor_keys=[CursorKey("id")],
        pagination_cursor_secret="secret",
        sort_field=["name", "id"],
    )
    first = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    config["sort_field"] = ["id", "name"]
    second = _provider_fn(create_filter_dependencies(config)["cursor_filter"])
    assert _run(first()).keys[0].field_name == "name"
    assert _run(second()).keys[0].field_name == "id"


@pytest.mark.parametrize("secrets", [(b"secret", "b'secret'"), ("b'secret'", b"secret")])
def test_cursor_secret_cache_preserves_type(secrets: tuple[str | bytes, str | bytes]) -> None:
    from sqlspec.core import CursorKey

    keys = [CursorKey("id")]
    providers = []
    for secret in secrets:
        config = FilterConfig(pagination_type="cursor", pagination_cursor_keys=keys, pagination_cursor_secret=secret)
        providers.append(_provider_fn(create_filter_dependencies(config)["cursor_filter"]))
    for index, _secret in enumerate(secrets):
        token = _run(providers[index]()).encode({"id": 1}, backward=False)
        assert _run(providers[index](cursor=token)).limit == 20
        with pytest.raises(ValidationException, match="Invalid pagination cursor"):
            _run(providers[1 - index](cursor=token))


def test_single_field_name_type_in_and_not_in_fields_normalized() -> None:
    config = FilterConfig(
        in_fields=FieldNameType(name="status", type_hint=str), not_in_fields=FieldNameType(name="role", type_hint=str)
    )
    deps = _create_statement_filters(config)
    assert "status_in_filter" in deps
    assert "role_not_in_filter" in deps
    agg_params = set(inspect.signature(_provider_fn(deps["filters"])).parameters)
    assert agg_params == {"status_in_filter", "role_not_in_filter"}


def test_aggregate_function_excludes_inactive_before_after_and_id_filters() -> None:
    config = FilterConfig(id_filter=int, created_at=True, updated_at=True)
    agg_fn = _configured_filter_aggregator(config)
    result = agg_fn(
        id_filter=InCollectionFilter(field_name="id", values=None),
        created_filter=BeforeAfterFilter(field_name="created_at", before=None, after=None),
        updated_filter=BeforeAfterFilter(
            field_name="updated_at", before=dt.datetime(2026, 1, 1, tzinfo=dt.UTC), after=None
        ),
    )
    assert len(result) == 1
    assert isinstance(result[0], BeforeAfterFilter)
    assert result[0].field_name == "updated_at"


@pytest.mark.parametrize("use_deferred", [False, True])
def test_provide_request_session_async_awaits_async_lifecycle_hooks(
    use_deferred: bool, caplog: pytest.LogCaptureFixture
) -> None:
    """Litestar provide_db_session_async and deferred sessions await async lifecycle hooks."""
    events: list[str] = []

    async def _on_start(_ctx: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        events.append("start")

    async def _on_end(_ctx: dict[str, Any]) -> None:
        await asyncio.sleep(0)
        events.append("end")

    config = AiosqliteConfig(
        connection_config={"database": ":memory:"},
        extension_config={"litestar": {"commit_mode": "autocommit"}},
        observability_config=ObservabilityConfig(
            lifecycle=cast("LifecycleConfig", {"on_session_start": [_on_start], "on_session_end": [_on_end]})
        ),
    )
    sqlspec = SQLSpec()
    sqlspec.add_config(config)
    plugin = SQLSpecPlugin(sqlspec)

    @get("/check")
    async def check(request: Request[Any, Any, Any]) -> dict[str, Any]:
        session = (
            plugin.provide_db_session(config, request.app.state, request.scope)
            if use_deferred
            else await plugin.provide_db_session_async(config, request.app.state, request.scope)
        )
        return {"value": await session.select_value("SELECT 1")}

    with caplog.at_level("WARNING"), create_test_client(route_handlers=[check], plugins=[plugin]) as client:
        response = client.get("/check")
        assert response.status_code == 200
        assert response.json() == {"value": 1}

    assert events == ["start", "end"]
    assert "Async lifecycle hook invoked on sync path" not in caplog.text


def test_litestar_plugin_cursor_config_conflicts_and_env_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify Litestar SQLSpecPlugin cursor config resolution, env capture, and conflict detection."""
    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    unconfigured = SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))
    assert unconfigured.pagination_cursor_secret is None
    assert unconfigured.pagination_cursor_ttl is None
    assert unconfigured.pagination_cursor_encrypted is None

    monkeypatch.setenv("SECRET_KEY", "app-secret-key")
    fallback_plugin = SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))
    assert fallback_plugin.pagination_cursor_secret == "app-secret-key"

    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "sqlspec-cursor-env")
    primary_env_plugin = SQLSpecPlugin(AiosqliteConfig(connection_config={"database": ":memory:"}))
    assert primary_env_plugin.pagination_cursor_secret == "sqlspec-cursor-env"
    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "mutated-after-init")
    assert primary_env_plugin.pagination_cursor_secret == "sqlspec-cursor-env"

    consistent = SQLSpecPlugin(
        AiosqliteConfig(
            connection_config={"database": ":memory:"},
            extension_config={"litestar": {"pagination_cursor_ttl": 120, "pagination_cursor_encrypted": True}},
        ),
        pagination_cursor_secret="plugin-secret",
        pagination_cursor_ttl=dt.timedelta(minutes=2),
        pagination_cursor_encrypted=True,
    )
    assert consistent.pagination_cursor_secret == "plugin-secret"
    assert consistent.pagination_cursor_ttl == dt.timedelta(minutes=2)
    assert consistent.pagination_cursor_encrypted is True

    with pytest.raises(ImproperConfigurationError, match="pagination_cursor_secret"):
        SQLSpecPlugin([
            AiosqliteConfig(
                bind_key="a",
                connection_config={"database": ":memory:"},
                extension_config={"litestar": {"pagination_cursor_secret": "one"}},
            ),
            AiosqliteConfig(
                bind_key="b",
                connection_config={"database": ":memory:"},
                extension_config={"litestar": {"pagination_cursor_secret": "two"}},
            ),
        ])

    with pytest.raises(ImproperConfigurationError, match="pagination_cursor_ttl"):
        SQLSpecPlugin(
            AiosqliteConfig(
                connection_config={"database": ":memory:"}, extension_config={"litestar": {"pagination_cursor_ttl": 10}}
            ),
            pagination_cursor_ttl=20,
        )

    with pytest.raises(ImproperConfigurationError, match="pagination_cursor_encrypted"):
        SQLSpecPlugin(
            AiosqliteConfig(
                connection_config={"database": ":memory:"},
                extension_config={"litestar": {"pagination_cursor_encrypted": True}},
            ),
            pagination_cursor_encrypted=False,
        )


def test_litestar_cursor_dependencies_inherit_plugin_config_derive_endpoint_keys_and_keep_openapi_clean(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Litestar cursor DI inherits app state settings, derives per-endpoint keys, and keeps OpenAPI clean."""
    import hashlib
    import hmac

    from litestar import Litestar
    from litestar.di import NamedDependency
    from litestar.testing import TestClient

    from sqlspec.extensions.litestar import providers as litestar_providers

    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    captured_calls: list[dict[str, Any]] = []

    def _recording_cursor_filter(
        keys: Any,
        limit: int,
        cursor: str | None = None,
        secret: str | bytes | None = None,
        *,
        ttl: float | dt.timedelta | None = None,
        encrypted: bool = False,
    ) -> dict[str, Any]:
        payload = {"keys": keys, "limit": limit, "cursor": cursor, "secret": secret, "ttl": ttl, "encrypted": encrypted}
        captured_calls.append(payload)
        return payload

    monkeypatch.setattr(litestar_providers, "CursorFilter", _recording_cursor_filter)

    deps_shared = create_filter_dependencies(FilterConfig(pagination_type="cursor", pagination_cursor_keys=["id"]))
    deps_override = create_filter_dependencies(
        FilterConfig(
            pagination_type="cursor",
            pagination_cursor_keys=["id"],
            pagination_cursor_secret="override-secret",
            pagination_cursor_ttl=15,
            pagination_cursor_encrypted=False,
        )
    )

    @get("/users", dependencies=deps_shared)
    async def list_users(cursor_filter: NamedDependency[Any]) -> dict[str, Any]:
        _ = cursor_filter
        return {"ok": True}

    @get("/orders", dependencies=deps_shared)
    async def list_orders(cursor_filter: NamedDependency[Any]) -> dict[str, Any]:
        _ = cursor_filter
        return {"ok": True}

    @get("/custom", dependencies=deps_override)
    async def list_custom(cursor_filter: NamedDependency[Any]) -> dict[str, Any]:
        _ = cursor_filter
        return {"ok": True}

    plugin = SQLSpecPlugin(
        AiosqliteConfig(
            connection_config={"database": ":memory:"},
            extension_config={
                "litestar": {
                    "pagination_cursor_secret": "app-secret",
                    "pagination_cursor_ttl": 90,
                    "pagination_cursor_encrypted": True,
                }
            },
        )
    )
    app = Litestar([list_users, list_orders, list_custom], plugins=[plugin])

    schema = app.openapi_schema.to_schema()
    users_params = {p["name"] for p in schema["paths"]["/users"]["get"]["parameters"]}
    orders_params = {p["name"] for p in schema["paths"]["/orders"]["get"]["parameters"]}
    assert users_params == {"cursor", "pageSize"}
    assert orders_params == {"cursor", "pageSize"}

    with TestClient(app) as client:
        assert client.get("/users").status_code == 200
        assert client.get("/orders").status_code == 200
        assert client.get("/custom").status_code == 200

    assert len(captured_calls) == 3
    users_call, orders_call, custom_call = captured_calls
    assert users_call["secret"] == hmac.new(b"app-secret", b"/users", hashlib.sha256).digest()
    assert orders_call["secret"] == hmac.new(b"app-secret", b"/orders", hashlib.sha256).digest()
    assert users_call["secret"] != orders_call["secret"]
    assert users_call["ttl"] == 90
    assert users_call["encrypted"] is True

    assert custom_call["secret"] == hmac.new(b"override-secret", b"/custom", hashlib.sha256).digest()
    assert custom_call["ttl"] == 15
    assert custom_call["encrypted"] is False


def test_litestar_explicit_none_cursor_secret_respects_env_cache_key(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify explicit pagination_cursor_secret=None does not alias dep_cache across env secret changes."""
    import hashlib
    import hmac

    from sqlspec.extensions.litestar import providers as litestar_providers

    captured: list[dict[str, Any]] = []

    def _recording_cursor_filter(
        keys: Any,
        limit: int,
        cursor: str | None = None,
        secret: str | bytes | None = None,
        *,
        ttl: float | dt.timedelta | None = None,
        encrypted: bool = False,
    ) -> dict[str, Any]:
        payload = {"keys": keys, "limit": limit, "cursor": cursor, "secret": secret, "ttl": ttl, "encrypted": encrypted}
        captured.append(payload)
        return payload

    monkeypatch.setattr(litestar_providers, "CursorFilter", _recording_cursor_filter)
    monkeypatch.delenv("SECRET_KEY", raising=False)

    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "env-secret-one")
    dep_one = create_filter_dependencies(
        cast(
            "FilterConfig",
            {"pagination_type": "cursor", "pagination_cursor_keys": ["id"], "pagination_cursor_secret": None},
        )
    )["cursor_filter"]
    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "env-secret-two")
    dep_two = create_filter_dependencies(
        cast(
            "FilterConfig",
            {"pagination_type": "cursor", "pagination_cursor_keys": ["id"], "pagination_cursor_secret": None},
        )
    )["cursor_filter"]

    _run(_provider_fn(dep_one)())
    _run(_provider_fn(dep_two)())
    assert captured[0]["secret"] == hmac.new(b"env-secret-one", b"litestar:standalone", hashlib.sha256).digest()
    assert captured[1]["secret"] == hmac.new(b"env-secret-two", b"litestar:standalone", hashlib.sha256).digest()


def _cursor_call_kwargs(plugin: Any = None) -> "dict[str, Any]":
    from types import SimpleNamespace

    state = SimpleNamespace(sqlspec=plugin) if plugin is not None else SimpleNamespace()
    return {"state": state, "request": SimpleNamespace(scope={"path": "/items", "root_path": ""})}


def _tenant_plugin(*configs: Any, pagination_cursor_secret: str | None = "plugin-secret") -> Any:
    from types import SimpleNamespace

    return SimpleNamespace(
        pagination_cursor_secret=pagination_cursor_secret,
        pagination_cursor_ttl=None,
        pagination_cursor_encrypted=None,
        _tenant_configs=lambda: tuple(configs),
    )


def _cursor_provider(secret: str | None = None) -> Any:
    config = FilterConfig(pagination_type="cursor", pagination_cursor_keys=["id"])
    if secret is not None:
        config["pagination_cursor_secret"] = secret
    return _provider_fn(create_filter_dependencies(config)["cursor_filter"])


async def _issue_and_resume(
    provider: Any, plugin: Any, issue_tenants: "dict[Any, str]", resume_tenants: "dict[Any, str]"
) -> Any:
    from sqlspec.utils.tenant import TenantContext, TenantContextPayload, TenantRequestBinding

    async def with_tenants(tenants: "dict[Any, str]", cursor: str | None) -> Any:
        async def resolve(key: Any) -> Any:
            return TenantContextPayload(tenants[key])

        binding = TenantRequestBinding(resolve, keys=tuple(tenants))
        token = TenantContext.bind_request(binding)
        try:
            return await provider(cursor=cursor, **_cursor_call_kwargs(plugin))
        finally:
            TenantContext.reset(token)

    issued = await with_tenants(issue_tenants, None)
    return await with_tenants(resume_tenants, issued.encode({"id": 1}, backward=False))


def test_cursor_provider_requires_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)
    provider = _cursor_provider()
    with pytest.raises(ImproperConfigurationError, match="requires a cursor secret"):
        _run(provider(**_cursor_call_kwargs()))


def test_cursor_provider_uses_plugin_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)
    provider = _cursor_provider()
    kwargs = _cursor_call_kwargs(_tenant_plugin())
    token = _run(provider(**kwargs)).encode({"id": 1}, backward=False)
    assert _run(provider(cursor=token, **kwargs)).limit == 20


def test_cursor_token_single_tenant_config_async_resolver() -> None:
    config = object()
    plugin = _tenant_plugin(config)
    provider = _cursor_provider()
    assert _run(_issue_and_resume(provider, plugin, {config: "a"}, {config: "a"})).limit == 20
    with pytest.raises(ValidationException, match="Invalid pagination cursor"):
        _run(_issue_and_resume(provider, plugin, {config: "a"}, {config: "b"}))


def test_cursor_token_bound_to_two_tenant_configs() -> None:
    first, second = object(), object()
    plugin = _tenant_plugin(first, second)
    provider = _cursor_provider()
    assert _run(_issue_and_resume(provider, plugin, {first: "a", second: "x"}, {first: "a", second: "x"})).limit == 20
    for changed in ({first: "b", second: "x"}, {first: "a", second: "y"}):
        with pytest.raises(ValidationException, match="Invalid pagination cursor"):
            _run(_issue_and_resume(provider, plugin, {first: "a", second: "x"}, changed))


def test_cursor_token_without_tenant_configs_unchanged() -> None:
    from sqlspec.utils.tenant import TenantContext, TenantContextPayload

    provider = _cursor_provider("secret")
    kwargs = _cursor_call_kwargs(_tenant_plugin())
    plain = _run(provider(**kwargs)).encode({"id": 1}, backward=False)
    with TenantContext.scope(TenantContextPayload("ambient")):
        bound = _run(provider(**kwargs)).encode({"id": 1}, backward=False)
    assert plain == bound
    assert _run(provider(cursor=plain, **kwargs)).limit == 20


def _search_compiled(provider: Any, search_string: str) -> "tuple[str, Any]":
    from sqlspec import SQL

    statement = provider(search_string=search_string).append_to_statement(SQL("SELECT * FROM t"))
    return cast("tuple[str, Any]", statement.compile())


def test_search_provider_escapes_wildcards_by_default() -> None:
    provider = _provider_fn(create_filter_dependencies(FilterConfig(search="name"))["search_filter"])
    compiled_sql, params = _search_compiled(provider, "50%_off")
    assert "ESCAPE '/'" in compiled_sql
    assert list(params) == ["%50/%/_off%"]


def test_search_provider_escape_opt_out() -> None:
    provider = _provider_fn(
        create_filter_dependencies(FilterConfig(search="name", search_escape_wildcards=False))["search_filter"]
    )
    compiled_sql, params = _search_compiled(provider, "50%_off")
    assert "ESCAPE" not in compiled_sql
    assert list(params) == ["%50%_off%"]


@pytest.mark.parametrize(
    ("config", "dep_key", "call_kwargs", "expected"),
    [
        (
            {"pagination_type": "limit_offset", "pagination_size": 15},
            "limit_offset_filter",
            {"current_page": 3, "page_size": 10},
            LimitOffsetFilter(limit=10, offset=20),
        ),
        (
            {"sort_field": ["created_at", "name"], "sort_order": "asc"},
            "order_by_filter",
            {"field_name": "name", "sort_order": "desc"},
            OrderByFilter(field_name="name", sort_order="desc"),
        ),
        (
            {"search": "name,email", "search_ignore_case": True},
            "search_filter",
            {"search_string": "alice", "ignore_case": False},
            SearchFilter(field_name={"name", "email"}, value="alice", ignore_case=False, escape_wildcards=True),
        ),
        (
            {"in_fields": [FieldNameType("status", str)]},
            "status_in_filter",
            {"status_in_values": ["active"]},
            InCollectionFilter(field_name="status", values=["active"]),
        ),
        (
            {"not_in_fields": [FieldNameType("role", str)]},
            "role_not_in_filter",
            {"role_not_in_values": ["guest"]},
            NotInCollectionFilter(field_name="role", values=["guest"]),
        ),
        (
            {"null_fields": "deleted_at"},
            "deleted_at_null_filter",
            {"deleted_at_is_null": True},
            NullFilter(field_name="deleted_at"),
        ),
        (
            {"not_null_fields": "verified_at"},
            "verified_at_not_null_filter",
            {"verified_at_is_not_null": True},
            NotNullFilter(field_name="verified_at"),
        ),
        (
            {"created_at": True},
            "created_filter",
            {"created_at_before": dt.datetime(2026, 1, 1, tzinfo=dt.UTC)},
            BeforeAfterFilter(field_name="created_at", before=dt.datetime(2026, 1, 1, tzinfo=dt.UTC), after=None),
        ),
    ],
    ids=[
        "limit_offset",
        "order_by",
        "search",
        "in_fields",
        "not_in_fields",
        "null_fields",
        "not_null_fields",
        "created_at",
    ],
)
def test_litestar_provider_parametrized_filter_seams(
    config: FilterConfig, dep_key: str, call_kwargs: dict[str, Any], expected: Any
) -> None:
    """Litestar provider dependencies build expected filter objects across all filter families."""
    provider = _provider_fn(create_filter_dependencies(config)[dep_key])
    result = provider(**call_kwargs)
    assert result == expected


def test_litestar_provider_rejects_unknown_order_by_field() -> None:
    """Litestar order_by_filter dependency raises ValidationException for unknown fields."""
    provider = _provider_fn(create_filter_dependencies({"sort_field": ["id"]})["order_by_filter"])
    with pytest.raises(ValidationException, match="Invalid orderBy field"):
        provider(field_name="unknown_field")


if not LITESTAR_INSTALLED:
    pytest.skip("Litestar not installed", allow_module_level=True)

_FACTORIES: "dict[str, Any]" = {
    "_CursorFilterProvider": lambda cls: cls(
        [CursorKey("id")], 20, 1000, "secret", "id", {"sort_field": "id"}, ttl=60, encrypted=True, env_secret="env-sec"
    ),
    "_LimitOffsetFilterProvider": lambda cls: cls(20, 1000),
    "_IdFilterProvider": lambda cls: cls("id", int),
    "_BeforeAfterFilterProvider": lambda cls: cls("created_at", "createdBefore", "createdAfter"),
    "_SearchFilterProvider": lambda cls: cls({"name", "email"}, False),
    "_OrderByProvider": lambda cls: cls("id", {"sort_field": "id"}),
    "_CollectionFilterProvider": lambda cls: cls(FieldNameType("status", str), negated=False),
    "_NullFilterProvider": lambda cls: cls("deleted_at", negated=False),
    "_BooleanFilterProvider": lambda cls: cls("is_active"),
    "_ChoicesFilterProvider": lambda cls: cls("status", ["active", "pending"]),
}


def _discover_provider_classes() -> "list[type[Any]]":
    classes: list[type[Any]] = []
    for name, cls in inspect.getmembers(litestar_providers, inspect.isclass):
        if not name.startswith("_") or name.startswith("__"):
            continue
        if not name.endswith("Provider"):
            continue
        if cls.__module__ != litestar_providers.__name__:
            continue
        classes.append(cls)
    return classes


def _state_attrs(inst: Any) -> "tuple[str, ...]":
    mypyc_attrs = getattr(type(inst), "__mypyc_attrs__", None)
    if mypyc_attrs is not None:
        return tuple(mypyc_attrs)
    slot_attrs: list[str] = []
    for cls in reversed(type(inst).__mro__):
        slots = getattr(cls, "__slots__", ())
        if isinstance(slots, str):
            slots = (slots,)
        slot_attrs.extend(
            slot
            for slot in slots
            if slot not in {"__dict__", "__weakref__"} and not slot.startswith("__") and hasattr(inst, slot)
        )
    if slot_attrs:
        return tuple(dict.fromkeys(slot_attrs))
    return tuple(k for k in vars(inst) if not k.startswith("__"))


def _build(cls: "type[Any]") -> Any:
    factory = _FACTORIES.get(cls.__name__)
    if factory is None:
        msg = f"No factory registered for {cls.__name__}. Add an entry to _FACTORIES at the top of this test module."
        raise AssertionError(msg)
    return factory(cls)


def _assert_state_equal(left: Any, right: Any) -> None:
    for attr in _state_attrs(left):
        left_value = getattr(left, attr)
        right_value = getattr(right, attr)
        assert left_value == right_value, (
            f"{type(left).__name__}.{attr} diverged after round-trip: {left_value!r} != {right_value!r}"
        )


@pytest.mark.parametrize("cls", _discover_provider_classes(), ids=lambda c: c.__name__)
def test_provider_deepcopy_roundtrip(cls: "type[Any]") -> None:
    inst = _build(cls)
    out = copy.deepcopy(inst)
    assert out is not inst
    assert type(out) is type(inst)
    _assert_state_equal(inst, out)


def test_factory_registry_covers_all_discovered_classes() -> None:
    discovered = {cls.__name__ for cls in _discover_provider_classes()}
    registered = set(_FACTORIES)
    missing = discovered - registered
    extra = registered - discovered
    assert not missing, f"_FACTORIES missing entries for newly added provider classes: {missing}"
    assert not extra, f"_FACTORIES has stale entries for removed/renamed classes: {extra}"


def test_choice_field_hashing_and_dep_defaults_cache_isolation() -> None:
    """ChoiceField hashes structurally and dep_defaults participates in cache keys and aggregation."""
    from sqlspec.extensions._filter_providers import (
        ChoiceField,
        DependencyDefaults,
        make_hashable,
        resolve_filter_cache_key,
    )

    first_choice = ChoiceField("status", ["open", "closed"])
    second_choice = ChoiceField("status", ["open", "closed"])
    other_choice = ChoiceField("status", ["open", "pending"])
    assert make_hashable(first_choice) == make_hashable(second_choice)
    assert make_hashable(first_choice) != make_hashable(other_choice)

    class _CustomDefaults(DependencyDefaults):
        ID_FILTER_DEPENDENCY_KEY = "custom_id_filter"
        SEARCH_FILTER_DEPENDENCY_KEY = "custom_search_filter"
        FILTERS_DEPENDENCY_KEY = "custom_filters"

    cfg = FilterConfig(id_filter=int, search="name", choice_fields=[first_choice])
    default_key, _ = resolve_filter_cache_key(cfg, DependencyDefaults())
    custom_key, _ = resolve_filter_cache_key(cfg, _CustomDefaults())
    assert default_key != custom_key

    deps = create_filter_dependencies(cfg, cast("Any", _CustomDefaults()))
    assert "custom_id_filter" in deps
    assert "custom_search_filter" in deps
    assert "custom_filters" in deps
    agg_params = set(inspect.signature(_provider_fn(deps["custom_filters"])).parameters)
    assert {"custom_id_filter", "custom_search_filter", "status_choices_filter"} == agg_params


def test_collection_filter_provider_disambiguates_in_and_not_in_param_names() -> None:
    """Litestar _CollectionFilterProvider uses distinct param names when both in and not_in target one field."""
    config = FilterConfig(
        in_fields=[FieldNameType(name="status", type_hint=str)],
        not_in_fields=[FieldNameType(name="status", type_hint=str)],
    )
    deps = _create_statement_filters(config)
    in_params = set(inspect.signature(_provider_fn(deps["status_in_filter"])).parameters)
    not_in_params = set(inspect.signature(_provider_fn(deps["status_not_in_filter"])).parameters)
    assert in_params == {"status_in_values"}
    assert not_in_params == {"status_not_in_values"}


def test_dependency_cache_isolation_lru_eviction_and_clear() -> None:
    """Isolated DependencyCache instances do not share entries, enforce max_size LRU eviction, and support clear()."""
    cache_a = DependencyCache(max_size=2)
    cache_b = DependencyCache(max_size=2)

    cfg_1 = FilterConfig(id_filter=int, id_field="id_one")
    cfg_2 = FilterConfig(id_filter=int, id_field="id_two")
    cfg_3 = FilterConfig(id_filter=int, id_field="id_three")

    deps_a1 = create_filter_dependencies(cfg_1, cache=cache_a)
    deps_b1 = create_filter_dependencies(cfg_1, cache=cache_b)
    assert deps_a1 is not deps_b1
    assert dep_cache.dependencies == {}
    assert len(cache_a.dependencies) == 1
    assert len(cache_b.dependencies) == 1

    create_filter_dependencies(cfg_2, cache=cache_a)
    assert create_filter_dependencies(cfg_1, cache=cache_a) is deps_a1
    create_filter_dependencies(cfg_3, cache=cache_a)
    assert len(cache_a.dependencies) == 2

    cache_a.clear()
    assert len(cache_a.dependencies) == 0

    disabled_cache = DependencyCache(max_size=0)
    create_filter_dependencies(cfg_1, cache=disabled_cache)
    assert len(disabled_cache.dependencies) == 0
