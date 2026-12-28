"""Unit tests for FastAPI filter providers."""

import asyncio
import copy
import datetime as dt
import inspect
from typing import Annotated, Any, Literal, cast, get_args
from uuid import UUID, uuid4

import pytest
from fastapi.exceptions import RequestValidationError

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
from sqlspec.extensions.fastapi import providers as fastapi_providers
from sqlspec.extensions.fastapi.providers import (
    ChoiceField,
    DependencyDefaults,
    FieldNameType,
    FilterConfig,
    dep_cache,
    provide_filters,
)


@pytest.fixture(autouse=True)
def _clear_dependency_cache() -> Any:
    dep_cache.dependencies.clear()
    yield
    dep_cache.dependencies.clear()


def _run(awaitable: Any) -> Any:
    return asyncio.run(awaitable)


def _get_order_by_dependency(provider: Any) -> Any:
    signature = provider.__signature__
    annotation = signature.parameters["order_by_filter"].annotation
    for arg in get_args(annotation):
        if hasattr(arg, "dependency"):
            return arg.dependency
    msg = "order_by_filter dependency was not found"
    raise AssertionError(msg)


def _get_dependency(provider: Any, name: str) -> Any:
    signature = provider.__signature__
    annotation = signature.parameters[name].annotation
    for arg in get_args(annotation):
        if hasattr(arg, "dependency"):
            return arg.dependency
    msg = f"{name} dependency was not found"
    raise AssertionError(msg)


def test_provide_filters_returns_callable() -> None:
    """Test provide_filters returns a callable."""
    config: FilterConfig = {"id_filter": UUID}
    result = provide_filters(config)
    assert callable(result)


def test_provide_filters_empty_config_returns_empty_list() -> None:
    """Test provide_filters with empty config returns function that returns empty list."""
    config: FilterConfig = {}
    provider = provide_filters(config)
    filters = provider()
    assert filters == []


def test_provide_filters_id_filter() -> None:
    """Test ID filter generation."""
    config: FilterConfig = {"id_filter": UUID}
    provider = provide_filters(config)

    # Check signature
    assert hasattr(provider, "__signature__")

    # Simulate FastAPI calling with None (no query param)
    filters = provider(id_filter=None)
    assert filters == []

    # Simulate FastAPI calling with UUIDs
    test_ids = [uuid4(), uuid4()]
    filters = provider(id_filter=InCollectionFilter(field_name="id", values=test_ids))
    assert len(filters) == 1
    assert isinstance(filters[0], InCollectionFilter)
    assert filters[0].field_name == "id"
    assert filters[0].values == test_ids


def test_provide_filters_custom_id_field() -> None:
    """Test ID filter with custom field name."""
    config: FilterConfig = {"id_filter": int, "id_field": "user_id"}
    provider = provide_filters(config)

    test_ids = [1, 2, 3]
    filters = provider(id_filter=InCollectionFilter(field_name="user_id", values=test_ids))
    assert len(filters) == 1
    assert filters[0].field_name == "user_id"  # type: ignore[union-attr]


def test_provide_filters_created_at() -> None:
    """Test created_at filter generation."""
    config: FilterConfig = {"created_at": True}
    provider = provide_filters(config)

    # No dates provided
    filters = provider(created_filter=None)
    assert filters == []

    # Before date only
    before_dt = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)
    filters = provider(created_filter=BeforeAfterFilter(field_name="created_at", before=before_dt, after=None))
    assert len(filters) == 1
    assert isinstance(filters[0], BeforeAfterFilter)
    assert filters[0].field_name == "created_at"
    assert filters[0].before == before_dt

    # After date only
    after_dt = dt.datetime(2024, 1, 1, tzinfo=dt.UTC)
    filters = provider(created_filter=BeforeAfterFilter(field_name="created_at", before=None, after=after_dt))
    assert len(filters) == 1
    assert filters[0].after == after_dt  # type: ignore[union-attr]

    # Both dates
    filters = provider(created_filter=BeforeAfterFilter(field_name="created_at", before=before_dt, after=after_dt))
    assert len(filters) == 1
    assert filters[0].before == before_dt  # type: ignore[union-attr]
    assert filters[0].after == after_dt  # type: ignore[union-attr]


def test_provide_filters_updated_at() -> None:
    """Test updated_at filter generation."""
    config: FilterConfig = {"updated_at": True}
    provider = provide_filters(config)

    before_dt = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)
    filters = provider(updated_filter=BeforeAfterFilter(field_name="updated_at", before=before_dt, after=None))
    assert len(filters) == 1
    assert isinstance(filters[0], BeforeAfterFilter)
    assert filters[0].field_name == "updated_at"


def test_provide_filters_pagination() -> None:
    """Test pagination filter generation."""
    config: FilterConfig = {"pagination_type": "limit_offset"}
    provider = provide_filters(config)

    # Default pagination (page 1, size 20)
    filters = provider(limit_offset_filter=LimitOffsetFilter(limit=20, offset=0))
    assert len(filters) == 1
    assert isinstance(filters[0], LimitOffsetFilter)
    assert filters[0].limit == 20
    assert filters[0].offset == 0

    # Page 2
    filters = provider(limit_offset_filter=LimitOffsetFilter(limit=20, offset=20))
    assert filters[0].offset == 20  # type: ignore[union-attr]

    # Custom page size
    filters = provider(limit_offset_filter=LimitOffsetFilter(limit=50, offset=0))
    assert filters[0].limit == 50  # type: ignore[union-attr]


def test_provide_filters_custom_pagination_size() -> None:
    """Test pagination with custom default size."""
    config: FilterConfig = {"pagination_type": "limit_offset", "pagination_size": 50}
    provider = provide_filters(config)

    filters = provider(limit_offset_filter=LimitOffsetFilter(limit=50, offset=0))
    assert filters[0].limit == 50  # type: ignore[union-attr]


def test_provide_filters_search_string() -> None:
    """Test search filter generation with string fields."""
    config: FilterConfig = {"search": "name,email"}
    provider = provide_filters(config)

    # No search string
    filters = provider(search_filter=None)
    assert filters == []

    # With search string
    filters = provider(search_filter=SearchFilter(field_name={"name", "email"}, value="test", ignore_case=False))
    assert len(filters) == 1
    assert isinstance(filters[0], SearchFilter)
    assert filters[0].field_name == {"name", "email"}
    assert filters[0].value == "test"
    assert filters[0].ignore_case is False


def test_provide_filters_search_set() -> None:
    """Test search filter generation with set of fields."""
    config: FilterConfig = {"search": {"name", "email", "username"}}
    provider = provide_filters(config)

    filters = provider(
        search_filter=SearchFilter(field_name={"name", "email", "username"}, value="john", ignore_case=False)
    )
    assert len(filters) == 1
    assert filters[0].field_name == {"name", "email", "username"}  # type: ignore[union-attr]


def test_provide_filters_search_list_dependency() -> None:
    """FastAPI search configuration accepts list field names."""
    config: FilterConfig = {"search": ["name", "email"]}
    provider = provide_filters(config)
    search_dependency = _get_dependency(provider, "search_filter")

    result = search_dependency(search_string="john", ignore_case=True)

    assert isinstance(result, SearchFilter)
    assert result.field_name == {"name", "email"}
    assert result.value == "john"
    assert result.ignore_case is True


def test_provide_filters_search_ignore_case() -> None:
    """Test search filter with case insensitive flag."""
    config: FilterConfig = {"search": "name", "search_ignore_case": True}
    provider = provide_filters(config)

    filters = provider(search_filter=SearchFilter(field_name={"name"}, value="JOHN", ignore_case=True))
    assert len(filters) == 1
    assert filters[0].ignore_case is True  # type: ignore[union-attr]


def test_provide_filters_order_by() -> None:
    """Test order by filter generation."""
    config: FilterConfig = {"sort_field": "created_at"}
    provider = provide_filters(config)

    # Default order (desc)
    filters = provider(order_by_filter=OrderByFilter(field_name="created_at", sort_order="desc"))
    assert len(filters) == 1
    assert isinstance(filters[0], OrderByFilter)
    assert filters[0].field_name == "created_at"
    assert filters[0].sort_order == "desc"

    # Ascending order
    filters = provider(order_by_filter=OrderByFilter(field_name="created_at", sort_order="asc"))
    assert filters[0].sort_order == "asc"  # type: ignore[union-attr]


def test_provide_filters_custom_sort_order() -> None:
    """Test order by with custom default sort order."""
    config: FilterConfig = {"sort_field": "name", "sort_order": "asc"}
    provider = provide_filters(config)

    filters = provider(order_by_filter=OrderByFilter(field_name="name", sort_order="asc"))
    assert filters[0].sort_order == "asc"  # type: ignore[union-attr]


def test_provide_filters_order_by_accepts_camelized_sort_field_alias() -> None:
    """OrderBy dependency accepts camelized aliases by default."""
    config: FilterConfig = {"sort_field": ["created_at", "uploaded_collections"]}
    provider = provide_filters(config)

    order_by_dependency = _get_order_by_dependency(provider)
    result = order_by_dependency(field_name="uploadedCollections", sort_order="asc")

    assert isinstance(result, OrderByFilter)
    assert result.field_name == "uploaded_collections"
    assert result.sort_order == "asc"


def test_provide_filters_order_by_accepts_explicit_sort_field_alias() -> None:
    """OrderBy dependency accepts explicit aliases when configured."""
    config: FilterConfig = {
        "sort_field": ["created_at", "uploaded_collections"],
        "sort_field_aliases": {"uploadedCollections": "uploaded_collections"},
    }
    provider = provide_filters(config)

    order_by_dependency = _get_order_by_dependency(provider)
    result = order_by_dependency(field_name="uploadedCollections", sort_order="asc")

    assert isinstance(result, OrderByFilter)
    assert result.field_name == "uploaded_collections"
    assert result.sort_order == "asc"


def test_provide_filters_order_by_keeps_snake_case_sort_field_in_alias_mode() -> None:
    """Automatic alias mode preserves legacy snake_case orderBy values."""
    config: FilterConfig = {"sort_field": ["created_at", "uploaded_collections"]}
    provider = provide_filters(config)

    order_by_dependency = _get_order_by_dependency(provider)
    result = order_by_dependency(field_name="uploaded_collections", sort_order="desc")

    assert isinstance(result, OrderByFilter)
    assert result.field_name == "uploaded_collections"
    assert result.sort_order == "desc"


def test_provide_filters_order_by_invalid_alias_uses_fastapi_error_location() -> None:
    """Invalid aliases raise RequestValidationError at query.orderBy."""
    config: FilterConfig = {"sort_field": ["created_at", "uploaded_collections"]}
    provider = provide_filters(config)

    order_by_dependency = _get_order_by_dependency(provider)
    with pytest.raises(RequestValidationError) as exc_info:
        order_by_dependency(field_name="uploadedCollectionz", sort_order="asc")

    errors = exc_info.value.errors()
    assert errors[0]["loc"] == ("query", "orderBy")
    assert "Invalid orderBy field 'uploadedCollectionz'" in errors[0]["msg"]
    assert "Allowed fields: createdAt, uploadedCollections" in errors[0]["msg"]
    assert "uploaded_collections" not in errors[0]["msg"]


def test_provide_filters_order_by_uses_display_alias_as_query_default() -> None:
    """The orderBy dependency default uses the display alias by default."""
    config: FilterConfig = {"sort_field": ["created_at", "uploaded_collections"]}
    provider = provide_filters(config)

    order_by_dependency = _get_order_by_dependency(provider)
    field_param = inspect.signature(order_by_dependency).parameters["field_name"]

    assert field_param.default == "createdAt"


def test_provide_filters_order_by_can_disable_camelized_sort_field_aliases() -> None:
    """sort_field_camelize=False keeps orderBy validation snake_case-only."""
    config: FilterConfig = {"sort_field": ["created_at", "uploaded_collections"], "sort_field_camelize": False}
    provider = provide_filters(config)

    order_by_dependency = _get_order_by_dependency(provider)
    field_param = inspect.signature(order_by_dependency).parameters["field_name"]

    assert field_param.default == "created_at"
    with pytest.raises(RequestValidationError) as exc_info:
        order_by_dependency(field_name="uploadedCollections", sort_order="asc")

    errors = exc_info.value.errors()
    assert errors[0]["loc"] == ("query", "orderBy")
    assert "Invalid orderBy field 'uploadedCollections'" in errors[0]["msg"]
    assert "Allowed fields: created_at, uploaded_collections" in errors[0]["msg"]


def test_provide_filters_in_fields() -> None:
    """Test in-collection filter generation."""
    config: FilterConfig = {"in_fields": FieldNameType(name="status", type_hint=str)}
    provider = provide_filters(config)

    # No values
    filters = provider(status_in_filter=None)
    assert filters == []

    # With values
    filters = provider(status_in_filter=InCollectionFilter(field_name="status", values=["active", "pending"]))
    assert len(filters) == 1
    assert isinstance(filters[0], InCollectionFilter)
    assert filters[0].field_name == "status"
    assert filters[0].values == ["active", "pending"]


def test_provide_filters_not_in_fields() -> None:
    """Test not-in-collection filter generation."""
    config: FilterConfig = {"not_in_fields": FieldNameType(name="status", type_hint=str)}
    provider = provide_filters(config)

    filters = provider(status_not_in_filter=NotInCollectionFilter(field_name="status", values=["deleted", "archived"]))
    assert len(filters) == 1
    assert isinstance(filters[0], NotInCollectionFilter)
    assert filters[0].field_name == "status"
    assert filters[0].values == ["deleted", "archived"]


def test_provide_filters_multiple_in_fields() -> None:
    """Test multiple in-collection filters."""
    config: FilterConfig = {
        "in_fields": {FieldNameType(name="status", type_hint=str), FieldNameType(name="role", type_hint=str)}
    }
    provider = provide_filters(config)

    filters = provider(
        status_in_filter=InCollectionFilter(field_name="status", values=["active"]),
        role_in_filter=InCollectionFilter(field_name="role", values=["admin", "user"]),
    )
    assert len(filters) == 2


def test_provide_filters_combined() -> None:
    """Test combining multiple filter types."""
    config: FilterConfig = {
        "id_filter": UUID,
        "search": "name",
        "pagination_type": "limit_offset",
        "sort_field": "created_at",
        "created_at": True,
    }
    provider = provide_filters(config)

    test_id = uuid4()
    before_dt = dt.datetime(2025, 1, 1, tzinfo=dt.UTC)

    filters = provider(
        id_filter=InCollectionFilter(field_name="id", values=[test_id]),
        search_filter=SearchFilter(field_name={"name"}, value="test", ignore_case=False),
        limit_offset_filter=LimitOffsetFilter(limit=20, offset=0),
        order_by_filter=OrderByFilter(field_name="created_at", sort_order="desc"),
        created_filter=BeforeAfterFilter(field_name="created_at", before=before_dt, after=None),
    )

    assert len(filters) == 5
    filter_types = {type(f) for f in filters}
    assert filter_types == {InCollectionFilter, SearchFilter, LimitOffsetFilter, OrderByFilter, BeforeAfterFilter}


def test_provide_filters_caching() -> None:
    """Test that identical configs return cached dependencies."""
    config: FilterConfig = {"id_filter": UUID, "search": "name"}

    provider1 = provide_filters(config)
    provider2 = provide_filters(config)

    # Should return the same function object due to caching
    assert provider1 is provider2


def test_provide_filters_custom_defaults() -> None:
    """Test custom dependency defaults."""
    custom_defaults = DependencyDefaults()
    custom_defaults.DEFAULT_PAGINATION_SIZE = 100

    config: FilterConfig = {"pagination_type": "limit_offset"}
    provider = provide_filters(config, dep_defaults=custom_defaults)

    # Note: The default size is baked into the config at provider creation time
    # so this test verifies the pattern works, not runtime behavior
    assert callable(provider)


def test_field_name_type_defaults() -> None:
    """Test FieldNameType default type hint."""
    field = FieldNameType(name="test")
    assert field.name == "test"
    assert field.type_hint is str

    field_int = FieldNameType(name="count", type_hint=int)
    assert field_int.type_hint is int


def test_provide_filters_filters_none_values() -> None:
    """Test that None filter values are excluded from results."""
    config: FilterConfig = {"id_filter": UUID, "search": "name", "created_at": True}
    provider = provide_filters(config)

    # Only provide one filter
    filters = provider(
        id_filter=InCollectionFilter(field_name="id", values=[uuid4()]), search_filter=None, created_filter=None
    )

    # Should only have the ID filter
    assert len(filters) == 1
    assert isinstance(filters[0], InCollectionFilter)


def test_provide_filters_search_without_value_excluded() -> None:
    """Test that search filters without values are excluded."""
    config: FilterConfig = {"search": "name"}
    provider = provide_filters(config)

    # SearchFilter with None value should be excluded
    filters = provider(search_filter=SearchFilter(field_name={"name"}, value=None, ignore_case=False))  # type: ignore[arg-type]
    assert filters == []


def test_provide_filters_in_fields_with_string_list() -> None:
    """Test in_fields config with list of strings (issue #405)."""
    config: FilterConfig = {"in_fields": [FieldNameType(name="status", type_hint=str)]}  # type: ignore[typeddict-item]
    provider = provide_filters(config)

    filters = provider(status_in_filter=InCollectionFilter(field_name="status", values=["active"]))
    assert len(filters) == 1
    assert isinstance(filters[0], InCollectionFilter)
    assert filters[0].field_name == "status"


def test_provide_filters_null_fields() -> None:
    """Test null_fields filter generation."""
    config: FilterConfig = {"null_fields": {"email"}}
    provider = provide_filters(config)

    # No filter
    filters = provider(email_null_filter=None)
    assert filters == []

    # With filter
    filters = provider(email_null_filter=NullFilter(field_name="email"))
    assert len(filters) == 1
    assert isinstance(filters[0], NullFilter)
    assert filters[0].field_name == "email"


def test_provide_filters_null_fields_list() -> None:
    """FastAPI null_fields accepts list field names."""
    config: FilterConfig = {"null_fields": ["email", "deleted_at"]}
    provider = provide_filters(config)

    filters = provider(
        email_null_filter=NullFilter(field_name="email"), deleted_at_null_filter=NullFilter(field_name="deleted_at")
    )

    assert len(filters) == 2
    assert {filter_.field_name for filter_ in filters if isinstance(filter_, NullFilter)} == {"email", "deleted_at"}


def test_provide_filters_not_null_fields() -> None:
    """Test not_null_fields filter generation."""
    config: FilterConfig = {"not_null_fields": {"email"}}
    provider = provide_filters(config)

    filters = provider(email_not_null_filter=NotNullFilter(field_name="email"))
    assert len(filters) == 1
    assert isinstance(filters[0], NotNullFilter)
    assert filters[0].field_name == "email"


def test_provide_filters_not_null_fields_list() -> None:
    """FastAPI not_null_fields accepts list field names."""
    config: FilterConfig = {"not_null_fields": ["email", "updated_at"]}
    provider = provide_filters(config)

    filters = provider(
        email_not_null_filter=NotNullFilter(field_name="email"),
        updated_at_not_null_filter=NotNullFilter(field_name="updated_at"),
    )

    assert len(filters) == 2
    assert {filter_.field_name for filter_ in filters if isinstance(filter_, NotNullFilter)} == {"email", "updated_at"}


def test_provide_filters_boolean_fields() -> None:
    """Test boolean_fields filter generation in FastAPI."""
    from sqlspec.core import BooleanFilter

    config: FilterConfig = {"boolean_fields": {"is_active"}}
    provider = provide_filters(config)

    filters = provider(is_active_boolean_filter=BooleanFilter(field_name="is_active", value=True))
    assert len(filters) == 1
    assert isinstance(filters[0], BooleanFilter)
    assert filters[0].field_name == "is_active"
    assert filters[0].value is True


def test_provide_filters_boolean_fields_list() -> None:
    """FastAPI boolean_fields accepts and advertises list field names."""
    from sqlspec.core import BooleanFilter

    assert "list[str]" in repr(FilterConfig.__annotations__["boolean_fields"])

    config: FilterConfig = {"boolean_fields": ["is_active", "is_staff"]}
    provider = provide_filters(config)

    filters = provider(
        is_active_boolean_filter=BooleanFilter(field_name="is_active", value=True),
        is_staff_boolean_filter=BooleanFilter(field_name="is_staff", value=False),
    )

    assert len(filters) == 2
    assert {filter_.field_name for filter_ in filters if isinstance(filter_, BooleanFilter)} == {
        "is_active",
        "is_staff",
    }


def test_provide_filters_choice_fields() -> None:
    """Test choice_fields filter generation in FastAPI."""
    from enum import Enum

    class StatusEnum(Enum):
        ACTIVE = "active"
        PENDING = "pending"

    from sqlspec.core import ChoicesFilter
    from sqlspec.extensions.fastapi.providers import ChoiceField

    config: FilterConfig = {"choice_fields": [ChoiceField("status", StatusEnum)]}
    provider = provide_filters(config)

    filters = provider(status_choices_filter=ChoicesFilter(field_name="status", values=[StatusEnum.ACTIVE]))
    assert len(filters) == 1
    assert isinstance(filters[0], ChoicesFilter)
    assert filters[0].field_name == "status"
    assert filters[0].values == [StatusEnum.ACTIVE]


@pytest.mark.parametrize("maximum", [None, 50, 2000])
def test_page_size_limit_is_applied(maximum: int | None) -> None:
    from typing import get_args

    config = FilterConfig(pagination_type="limit_offset")
    if maximum is not None:
        config["pagination_max_size"] = maximum
    provider = _get_dependency(provide_filters(config), "limit_offset_filter")
    assert next(
        item.le
        for item in get_args(inspect.signature(provider).parameters["page_size"].annotation)[1].metadata
        if hasattr(item, "le")
    ) == (1000 if maximum is None else maximum)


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
        _get_dependency(provide_filters(config), "limit_offset_filter")


@pytest.mark.parametrize("keys", ["id", ["name", "id"], [("name", "desc"), "id"], [CursorKey("name"), ("id", "asc")]])
def test_cursor_key_shorthand_supports_sorting_and_signed_continuation(keys: Any) -> None:
    import copy

    config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=keys, pagination_cursor_secret="secret", sort_field="name"
    )
    provider = _get_dependency(provide_filters(config), "cursor_filter")
    expected = (CursorKey("name", "desc"), CursorKey("id"))
    page_filter = _run(provider(field_name="name", sort_order="desc"))
    assert page_filter.keys == expected
    token = page_filter.encode({"name": "sample", "id": 7}, backward=False)
    canonical = _get_dependency(
        provide_filters(
            FilterConfig(
                pagination_type="cursor",
                pagination_cursor_keys=list(expected),
                pagination_cursor_secret="secret",
                sort_field="name",
            )
        ),
        "cursor_filter",
    )
    assert (
        _run(canonical(field_name="name", sort_order="desc")).encode({"name": "sample", "id": 7}, backward=False)
        == token
    )
    resumed = _run(copy.deepcopy(provider)(cursor=token, field_name="name", sort_order="desc"))
    assert resumed.keys == expected
    assert resumed.encode({"name": "sample", "id": 7}, backward=False) == token


def test_cursor_mode_requires_cursor_keys() -> None:
    from sqlspec.exceptions import ImproperConfigurationError

    with pytest.raises(ImproperConfigurationError, match="requires a non-empty 'pagination_cursor_keys'"):
        provide_filters(FilterConfig(pagination_type="cursor"))


def test_cursor_provider_builds_filter_and_preserves_key_order() -> None:
    from sqlspec.core import CursorFilter, CursorKey

    config = FilterConfig(
        pagination_type="cursor",
        pagination_cursor_keys=[CursorKey("name"), CursorKey("id")],
        pagination_cursor_secret="secret",
        pagination_size=2,
        search="name",
    )
    provider = _get_dependency(provide_filters(config), "cursor_filter")
    result = _run(provider())
    assert isinstance(result, CursorFilter)
    assert result.keys == tuple(config["pagination_cursor_keys"])
    assert result.limit == 2
    assert _run(provider(page_size=5)).limit == 5
    config["pagination_cursor_keys"] = list(reversed(config["pagination_cursor_keys"]))
    reverse_provider = _get_dependency(provide_filters(config), "cursor_filter")
    assert _run(reverse_provider()).keys == tuple(config["pagination_cursor_keys"])
    assert reverse_provider is not provider
    assert list(inspect.signature(provide_filters(config)).parameters) == ["search_filter", "cursor_filter"]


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
    provider = _get_dependency(provide_filters(config), "cursor_filter")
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
    provider = _get_dependency(provide_filters(config), "cursor_filter")
    with pytest.raises(RequestValidationError, match="Invalid orderBy"):
        _run(provider(field_name="unknown"))


@pytest.mark.parametrize("token", ["garbage", ""])
def test_cursor_provider_invalid_cursor(token: str) -> None:
    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=[CursorKey("id")], pagination_cursor_secret="secret"
    )
    provider = _get_dependency(provide_filters(config), "cursor_filter")
    with pytest.raises(RequestValidationError, match="Invalid pagination cursor"):
        _run(provider(cursor=token))


def test_cursor_secret_signs_tokens_and_rejects_tampering() -> None:
    import base64
    import json

    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=[CursorKey("id")], pagination_cursor_secret="secret"
    )
    provider = _get_dependency(provide_filters(config), "cursor_filter")
    token = _run(provider()).encode({"id": 1}, backward=False)
    assert _run(provider(cursor=token)).limit == 20
    other_config = FilterConfig(
        pagination_type="cursor", pagination_cursor_keys=[CursorKey("id")], pagination_cursor_secret="other"
    )
    other_provider = _get_dependency(provide_filters(other_config), "cursor_filter")
    with pytest.raises(RequestValidationError, match="Invalid pagination cursor"):
        _run(other_provider(cursor=token))
    payload, signature = token.split(".")
    decoded = json.loads(base64.urlsafe_b64decode(payload + "=" * (-len(payload) % 4)))
    decoded["k"][0][0] = "s"
    tampered = base64.urlsafe_b64encode(json.dumps(decoded).encode()).rstrip(b"=").decode() + "." + signature
    with pytest.raises(RequestValidationError, match="Invalid pagination cursor"):
        _run(provider(cursor=tampered))


def test_cursor_sort_field_order_changes_cached_default() -> None:
    from sqlspec.core import CursorKey

    config = FilterConfig(
        pagination_type="cursor",
        pagination_cursor_keys=[CursorKey("id")],
        pagination_cursor_secret="secret",
        sort_field=["name", "id"],
    )
    first = _get_dependency(provide_filters(config), "cursor_filter")
    config["sort_field"] = ["id", "name"]
    second = _get_dependency(provide_filters(config), "cursor_filter")
    assert _run(first()).keys[0].field_name == "name"
    assert _run(second()).keys[0].field_name == "id"


@pytest.mark.parametrize("secrets", [(b"secret", "b'secret'"), ("b'secret'", b"secret")])
def test_cursor_secret_cache_preserves_type(secrets: tuple[str | bytes, str | bytes]) -> None:
    from sqlspec.core import CursorKey

    keys = [CursorKey("id")]
    providers = []
    for secret in secrets:
        config = FilterConfig(pagination_type="cursor", pagination_cursor_keys=keys, pagination_cursor_secret=secret)
        providers.append(_get_dependency(provide_filters(config), "cursor_filter"))
    for index, _secret in enumerate(secrets):
        token = _run(providers[index]()).encode({"id": 1}, backward=False)
        assert _run(providers[index](cursor=token)).limit == 20
        with pytest.raises(RequestValidationError, match="Invalid pagination cursor"):
            _run(providers[1 - index](cursor=token))


def test_fastapi_plugin_cursor_config_starlette_fallback_and_endpoint_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify FastAPI plugin/standalone cursor inheritance, env fallback, OpenAPI schema, and endpoint key isolation."""
    import hashlib
    import hmac

    from fastapi import Depends, FastAPI
    from fastapi.testclient import TestClient

    from sqlspec.adapters.aiosqlite import AiosqliteConfig
    from sqlspec.extensions.fastapi import SQLSpecPlugin
    from sqlspec.extensions.fastapi import providers as fastapi_providers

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

    monkeypatch.setattr(fastapi_providers, "CursorFilter", _recording_cursor_filter)

    app = FastAPI()
    plugin = SQLSpecPlugin(
        AiosqliteConfig(
            connection_config={"database": ":memory:"},
            extension_config={
                "starlette": {
                    "pagination_cursor_secret": "starlette-inherited-secret",
                    "pagination_cursor_ttl": 45,
                    "pagination_cursor_encrypted": True,
                }
            },
        ),
        app,
    )
    standalone_dep = provide_filters(FilterConfig(pagination_type="cursor", pagination_cursor_keys=["id"]))
    plugin_dep = plugin.provide_filters(FilterConfig(pagination_type="cursor", pagination_cursor_keys=["id"]))
    override_dep = plugin.provide_filters(
        FilterConfig(
            pagination_type="cursor",
            pagination_cursor_keys=["id"],
            pagination_cursor_secret="route-override",
            pagination_cursor_ttl=10,
            pagination_cursor_encrypted=False,
        )
    )

    @app.get("/users")
    def list_users(filters: Annotated[Any, Depends(standalone_dep)]) -> dict[str, Any]:
        _ = filters
        return {"ok": True}

    @app.get("/orders")
    def list_orders(filters: Annotated[Any, Depends(plugin_dep)]) -> dict[str, Any]:
        _ = filters
        return {"ok": True}

    @app.get("/custom")
    def list_custom(filters: Annotated[Any, Depends(override_dep)]) -> dict[str, Any]:
        _ = filters
        return {"ok": True}

    openapi = app.openapi()
    assert {p["name"] for p in openapi["paths"]["/users"]["get"]["parameters"]} == {"cursor", "pageSize"}
    assert {p["name"] for p in openapi["paths"]["/orders"]["get"]["parameters"]} == {"cursor", "pageSize"}

    with TestClient(app) as client:
        assert client.get("/users").status_code == 200
        assert client.get("/orders").status_code == 200
        assert client.get("/custom").status_code == 200

    assert len(captured_calls) == 3
    users_call, orders_call, custom_call = captured_calls
    assert users_call["secret"] == hmac.new(b"starlette-inherited-secret", b"/users", hashlib.sha256).digest()
    assert users_call["ttl"] == 45
    assert users_call["encrypted"] is True

    assert orders_call["secret"] == hmac.new(b"starlette-inherited-secret", b"/orders", hashlib.sha256).digest()
    assert orders_call["secret"] != users_call["secret"]
    assert orders_call["ttl"] == 45
    assert orders_call["encrypted"] is True

    assert custom_call["secret"] == hmac.new(b"route-override", b"/custom", hashlib.sha256).digest()
    assert custom_call["ttl"] == 10
    assert custom_call["encrypted"] is False


def test_fastapi_standalone_cursor_env_fallback_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    """Verify FastAPI standalone provide_filters resolves env secrets once at construction."""
    import hashlib
    import hmac

    from sqlspec.adapters.aiosqlite import AiosqliteConfig
    from sqlspec.extensions.fastapi import SQLSpecPlugin
    from sqlspec.extensions.fastapi import providers as fastapi_providers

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

    monkeypatch.setattr(fastapi_providers, "CursorFilter", _recording_cursor_filter)
    monkeypatch.setenv("SECRET_KEY", "secret-key-fallback")
    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    dep_fallback = _get_dependency(
        provide_filters({"pagination_type": "cursor", "pagination_cursor_keys": ["id"]}), "cursor_filter"
    )
    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "primary-env-key")
    dep_primary = _get_dependency(
        provide_filters({"pagination_type": "cursor", "pagination_cursor_keys": ["id"]}), "cursor_filter"
    )
    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "changed-too-late")

    _run(dep_fallback())
    _run(dep_primary())
    assert captured[0]["secret"] == hmac.new(b"secret-key-fallback", b"fastapi:standalone", hashlib.sha256).digest()
    assert captured[1]["secret"] == hmac.new(b"primary-env-key", b"fastapi:standalone", hashlib.sha256).digest()

    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "env-none-one")
    dep_none_one = _get_dependency(
        provide_filters(
            cast(
                "FilterConfig",
                {"pagination_type": "cursor", "pagination_cursor_keys": ["id"], "pagination_cursor_secret": None},
            )
        ),
        "cursor_filter",
    )
    monkeypatch.setenv("SQLSPEC_PAGINATION_CURSOR_SECRET", "env-none-two")
    dep_none_two = _get_dependency(
        provide_filters(
            cast(
                "FilterConfig",
                {"pagination_type": "cursor", "pagination_cursor_keys": ["id"], "pagination_cursor_secret": None},
            )
        ),
        "cursor_filter",
    )
    _run(dep_none_one())
    _run(dep_none_two())
    assert captured[2]["secret"] == hmac.new(b"env-none-one", b"fastapi:standalone", hashlib.sha256).digest()
    assert captured[3]["secret"] == hmac.new(b"env-none-two", b"fastapi:standalone", hashlib.sha256).digest()

    explicit_none_plugin = SQLSpecPlugin(
        AiosqliteConfig(
            connection_config={"database": ":memory:"},
            extension_config={"fastapi": {"pagination_cursor_secret": "plugin-none-secret"}},
        )
    )
    dep_plugin_inherited = _get_dependency(
        explicit_none_plugin.provide_filters(
            cast(
                "FilterConfig",
                {"pagination_type": "cursor", "pagination_cursor_keys": ["id"], "pagination_cursor_secret": None},
            )
        ),
        "cursor_filter",
    )
    _run(dep_plugin_inherited())
    assert captured[4]["secret"] == hmac.new(b"plugin-none-secret", b"fastapi:standalone", hashlib.sha256).digest()


def _cursor_request(plugin: Any = None) -> Any:
    from types import SimpleNamespace

    state = SimpleNamespace(sqlspec_plugin=plugin) if plugin is not None else SimpleNamespace()
    return SimpleNamespace(app=SimpleNamespace(state=state), scope={"path": "/items", "root_path": ""})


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
    return _get_dependency(provide_filters(config), "cursor_filter")


async def _issue_and_resume(
    provider: Any, plugin: Any, issue_tenants: dict[Any, str], resume_tenants: dict[Any, str]
) -> Any:
    from sqlspec.utils.tenant import TenantContext, TenantContextPayload, TenantRequestBinding

    async def with_tenants(tenants: dict[Any, str], cursor: str | None) -> Any:
        async def resolve(key: Any) -> Any:
            return TenantContextPayload(tenants[key])

        binding = TenantRequestBinding(resolve, keys=tuple(tenants))
        token = TenantContext.bind_request(binding)
        try:
            return await provider(cursor=cursor, request=_cursor_request(plugin))
        finally:
            TenantContext.reset(token)

    issued = await with_tenants(issue_tenants, None)
    return await with_tenants(resume_tenants, issued.encode({"id": 1}, backward=False))


def test_cursor_provider_requires_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    from sqlspec.exceptions import ImproperConfigurationError

    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)
    provider = _cursor_provider()
    with pytest.raises(ImproperConfigurationError, match="requires a cursor secret"):
        _run(provider(request=_cursor_request()))


def test_cursor_provider_uses_plugin_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SQLSPEC_PAGINATION_CURSOR_SECRET", raising=False)
    monkeypatch.delenv("SECRET_KEY", raising=False)
    provider = _cursor_provider()
    request = _cursor_request(_tenant_plugin())
    token = _run(provider(request=request)).encode({"id": 1}, backward=False)
    assert _run(provider(cursor=token, request=request)).limit == 20


def test_cursor_token_single_tenant_config_async_resolver() -> None:
    config = object()
    plugin = _tenant_plugin(config)
    provider = _cursor_provider()
    resumed = _run(_issue_and_resume(provider, plugin, {config: "a"}, {config: "a"}))
    assert resumed.limit == 20
    with pytest.raises(RequestValidationError, match="Invalid pagination cursor"):
        _run(_issue_and_resume(provider, plugin, {config: "a"}, {config: "b"}))


def test_cursor_token_bound_to_two_tenant_configs() -> None:
    first, second = object(), object()
    plugin = _tenant_plugin(first, second)
    provider = _cursor_provider()
    assert _run(_issue_and_resume(provider, plugin, {first: "a", second: "x"}, {first: "a", second: "x"})).limit == 20
    for changed in ({first: "b", second: "x"}, {first: "a", second: "y"}):
        with pytest.raises(RequestValidationError, match="Invalid pagination cursor"):
            _run(_issue_and_resume(provider, plugin, {first: "a", second: "x"}, changed))


def test_cursor_token_without_tenant_configs_unchanged() -> None:
    from sqlspec.utils.tenant import TenantContext, TenantContextPayload

    provider = _cursor_provider("secret")
    request = _cursor_request(_tenant_plugin())
    plain = _run(provider(request=request)).encode({"id": 1}, backward=False)
    with TenantContext.scope(TenantContextPayload("ambient")):
        bound = _run(provider(request=request)).encode({"id": 1}, backward=False)
    assert plain == bound
    assert _run(provider(cursor=plain, request=request)).limit == 20


def _search_compiled(provider: Any, search_string: str) -> "tuple[str, Any]":
    from sqlspec import SQL

    statement = provider(search_string=search_string).append_to_statement(SQL("SELECT * FROM t"))
    return cast("tuple[str, Any]", statement.compile())


def test_search_provider_escapes_wildcards_by_default() -> None:
    provider = _get_dependency(provide_filters(FilterConfig(search="name")), "search_filter")
    compiled_sql, params = _search_compiled(provider, "50%_off")
    assert "ESCAPE '/'" in compiled_sql
    assert list(params) == ["%50/%/_off%"]


def test_search_provider_escape_opt_out() -> None:
    provider = _get_dependency(
        provide_filters(FilterConfig(search="name", search_escape_wildcards=False)), "search_filter"
    )
    compiled_sql, params = _search_compiled(provider, "50%_off")
    assert "ESCAPE" not in compiled_sql
    assert list(params) == ["%50%_off%"]


def test_shared_filter_providers_module_has_zero_framework_imports() -> None:
    """Shared _filter_providers module must import without loading fastapi or litestar."""
    import subprocess
    import sys

    script = (
        "import importlib, sys; "
        "importlib.import_module('sqlspec.extensions._filter_providers'); "
        "assert 'fastapi' not in sys.modules; "
        "assert 'litestar' not in sys.modules"
    )
    result = subprocess.run([sys.executable, "-c", script], capture_output=True, text=True, check=False)
    assert result.returncode == 0, result.stderr


@pytest.mark.parametrize(
    "factory",
    [
        lambda: FieldNameType("status", str),
        lambda: ChoiceField("status", ["active", "pending"]),
        lambda: DependencyDefaults(),
    ],
    ids=["FieldNameType", "ChoiceField", "DependencyDefaults"],
)
def test_shared_filter_config_types_roundtrip_deepcopy_and_pickle(factory: Any) -> None:
    """Shared filter configuration types survive copy.deepcopy and pickle round-trips."""
    import copy
    import pickle

    original = factory()
    deep_copied = copy.deepcopy(original)
    unpickled = pickle.loads(pickle.dumps(original))
    assert deep_copied is not original
    assert type(deep_copied) is type(original)
    assert type(unpickled) is type(original)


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
            {"status_in_values": {"active"}},
            InCollectionFilter(field_name="status", values={"active"}),
        ),
        (
            {"not_in_fields": [FieldNameType("role", str)]},
            "role_not_in_filter",
            {"role_not_in_values": {"guest"}},
            NotInCollectionFilter(field_name="role", values={"guest"}),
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
            {"created_at_before": "2026-01-01T00:00:00+00:00"},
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
        "created_at_iso",
    ],
)
def test_fastapi_provider_parametrized_filter_seams(
    config: FilterConfig, dep_key: str, call_kwargs: dict[str, Any], expected: Any
) -> None:
    """FastAPI provider dependencies build expected filter objects across all filter families."""
    provider = _get_dependency(provide_filters(config), dep_key)
    result = provider(**call_kwargs)
    assert result == expected


@pytest.mark.parametrize(
    ("config", "dep_key", "call_kwargs"),
    [
        ({"created_at": True}, "created_filter", {"created_at_before": "not-a-timestamp"}),
        ({"sort_field": ["id"]}, "order_by_filter", {"field_name": "unknown_field"}),
    ],
    ids=["invalid_iso_datetime", "invalid_sort_field"],
)
def test_fastapi_provider_parametrized_validation_errors(
    config: FilterConfig, dep_key: str, call_kwargs: dict[str, Any]
) -> None:
    """FastAPI provider dependencies raise RequestValidationError on invalid date or sort inputs."""
    provider = _get_dependency(provide_filters(config), dep_key)
    with pytest.raises(RequestValidationError):
        provider(**call_kwargs)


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
    for name, cls in inspect.getmembers(fastapi_providers, inspect.isclass):
        if not name.startswith("_") or name.startswith("__"):
            continue
        if not name.endswith("Provider"):
            continue
        if cls.__module__ != fastapi_providers.__name__:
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


def test_fastapi_choice_field_and_dep_defaults_cache_keys() -> None:
    """FastAPI provide_filters isolates cache entries by ChoiceField contents and dep_defaults."""
    from sqlspec.extensions._filter_providers import ChoiceField, resolve_filter_cache_key

    first = FilterConfig(choice_fields=[ChoiceField("role", ["admin", "user"])])
    second = FilterConfig(choice_fields=[ChoiceField("role", ["admin", "user"])])
    assert (
        resolve_filter_cache_key(first, DependencyDefaults())[0]
        == (resolve_filter_cache_key(second, DependencyDefaults())[0])
    )

    class _CustomDefaults(DependencyDefaults):
        SEARCH_FILTER_DEPENDENCY_KEY = "alt_search_filter"

    search_cfg = FilterConfig(search="name")
    default_dep = provide_filters(search_cfg, DependencyDefaults())
    custom_dep = provide_filters(search_cfg, _CustomDefaults())
    assert default_dep is not custom_dep
    assert "alt_search_filter" in inspect.signature(custom_dep).parameters
