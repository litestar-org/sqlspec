"""Application dependency providers for FastAPI filter injection.

This module provides filter dependency injection for FastAPI routes, allowing
automatic parsing of query parameters into SQLSpec filter objects.
"""

import copy
import datetime as dt
import inspect
from enum import Enum
from typing import TYPE_CHECKING, Annotated, Any, Final, cast

from fastapi import Depends, Query, Request
from fastapi.exceptions import RequestValidationError

from sqlspec.core.filters import (
    BeforeAfterFilter,
    BooleanFilter,
    ChoicesFilter,
    CursorFilter,
    CursorKeys,
    FilterTypes,
    InCollectionFilter,
    LimitOffsetFilter,
    NotInCollectionFilter,
    NotNullFilter,
    NullFilter,
    OrderByFilter,
    SearchFilter,
    normalize_cursor_keys,
)
from sqlspec.exceptions import ImproperConfigurationError, InvalidCursorError, with_cause
from sqlspec.extensions._filter_providers import (
    DEPENDENCY_DEFAULTS,
    BooleanOrNone,
    ChoiceField,
    DependencyDefaults,
    DTorNone,
    FieldNameType,
    FilterConfig,
    HashableType,
    HashableValue,
    IntOrNone,
    SortField,
    SortOrder,
    SortOrderOrNone,
    StringOrNone,
    UuidOrNone,
    build_before_after_filter,
    build_boolean_filter,
    build_choices_filter,
    build_collection_filter,
    build_id_filter,
    build_limit_offset_filter,
    build_null_filter,
    build_order_by_filter,
    build_search_filter,
    collection_value_annotation,
    empty_filter_list,
    has_filter_config,
    make_aggregate_filter_provider,
    memoize_deepcopy,
    normalize_choice_field_types,
    normalize_choice_fields,
    normalize_collection_fields,
    normalize_field_names,
    parse_iso_datetime,
    query_parameter_annotation,
    resolve_cursor_settings,
    resolve_effective_cursor_keys,
    resolve_filter_cache_key,
    resolve_sort_field_aliases,
    validate_pagination_bounds,
)
from sqlspec.utils.text import camelize

if TYPE_CHECKING:
    from collections.abc import Callable

    from sqlspec.extensions.fastapi.extension import SQLSpecPlugin

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "DEPENDENCY_DEFAULTS",
    "BooleanOrNone",
    "ChoiceField",
    "DTorNone",
    "DependencyDefaults",
    "FieldNameType",
    "FilterConfig",
    "HashableType",
    "HashableValue",
    "IntOrNone",
    "SortField",
    "SortOrder",
    "SortOrderOrNone",
    "StringOrNone",
    "UuidOrNone",
    "dep_cache",
    "normalize_choice_field_types",
    "provide_filters",
)

_UNSET_REQUEST: Final[Request] = cast("Request", None)


class DependencyCache:
    """Simple dependency cache to memoize dynamically generated dependencies."""

    def __init__(self) -> None:
        self._lock: Final = _Lock()
        self.dependencies: dict[int, Callable[..., list[FilterTypes]]] = {}

    def add_dependencies(self, key: int, dependencies: "Callable[..., list[FilterTypes]]") -> None:
        """Add dependencies to cache.

        Args:
            key: Cache key (hash of config).
            dependencies: Dependency callable to cache.
        """
        with self._lock:
            updated = dict(self.dependencies)
            updated[key] = dependencies
            self.dependencies = updated

    def get_dependencies(self, key: int) -> "Callable[..., list[FilterTypes]] | None":
        """Get dependencies from cache.

        Args:
            key: Cache key (hash of config).

        Returns:
            Cached dependency callable or None if not found.
        """
        return self.dependencies.get(key)


dep_cache = DependencyCache()


def provide_filters(
    config: FilterConfig, dep_defaults: DependencyDefaults = DEPENDENCY_DEFAULTS
) -> "Callable[..., list[FilterTypes]]":
    """Create FastAPI dependency provider for filters based on configuration.

    This function dynamically generates a FastAPI dependency function that parses
    query parameters into SQLSpec filter objects.

    Args:
        config: Filter configuration specifying which filters to enable.
        dep_defaults: Dependency defaults for filter configuration.

    Returns:
        A FastAPI dependency callable that returns list of filters.
    """
    if not has_filter_config(config):
        return empty_filter_list

    cache_key, env_secret = resolve_filter_cache_key(config, dep_defaults)
    cached_dep = dep_cache.get_dependencies(cache_key)
    if cached_dep is not None:
        return cached_dep

    dep = _configured_filter_aggregator(config, dep_defaults, env_secret=env_secret)
    dep_cache.add_dependencies(cache_key, dep)
    return dep


class _IdFilterProvider:
    def __init__(self, field_name: str, id_type: type[Any]) -> None:
        self.field_name = field_name
        self.id_type = id_type
        self.return_annotation = InCollectionFilter[id_type] | None  # type: ignore[valid-type]
        ids_parameter_annotation = query_parameter_annotation(
            collection_value_annotation(list, id_type), Query(alias="ids", description="IDs to filter by.")
        )
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "ids", kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=ids_parameter_annotation
                )
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, ids: list[Any] | None = None) -> InCollectionFilter[Any] | None:
        return build_id_filter(self.field_name, ids)

    def __deepcopy__(self, memo: dict[int, Any]) -> "_IdFilterProvider":
        return memoize_deepcopy(self, _IdFilterProvider(self.field_name, self.id_type), memo)


class _BeforeAfterFilterProvider:
    def __init__(self, field_name: str, before_alias: str, after_alias: str) -> None:
        self.field_name = field_name
        self.before_alias = before_alias
        self.after_alias = after_alias
        self.before_param = f"{field_name}_before"
        self.after_param = f"{field_name}_after"
        self.return_annotation = BeforeAfterFilter | None
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.before_param,
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=None,
                    annotation=Annotated[
                        str | None,
                        Query(
                            alias=before_alias,
                            description=f"Filter by {field_name} before this timestamp.",
                            json_schema_extra={"format": "date-time"},
                        ),
                    ],
                ),
                inspect.Parameter(
                    self.after_param,
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=None,
                    annotation=Annotated[
                        str | None,
                        Query(
                            alias=after_alias,
                            description=f"Filter by {field_name} after this timestamp.",
                            json_schema_extra={"format": "date-time"},
                        ),
                    ],
                ),
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, **kwargs: Any) -> BeforeAfterFilter | None:
        before_dt = self._parse_datetime(kwargs.get(self.before_param), self.before_alias)
        after_dt = self._parse_datetime(kwargs.get(self.after_param), self.after_alias)
        return build_before_after_filter(self.field_name, before_dt, after_dt)

    def __deepcopy__(self, memo: dict[int, Any]) -> "_BeforeAfterFilterProvider":
        return memoize_deepcopy(
            self, _BeforeAfterFilterProvider(self.field_name, self.before_alias, self.after_alias), memo
        )

    @staticmethod
    def _parse_datetime(value: Any, alias: str) -> dt.datetime | None:
        try:
            return parse_iso_datetime(value, alias)
        except ValueError as exc:
            raise RequestValidationError(
                errors=[{"loc": ("query", alias), "msg": str(exc), "type": "value_error.datetime"}]
            ) from exc


class _LimitOffsetFilterProvider:
    def __init__(self, default_page_size: int, max_page_size: int) -> None:
        validate_pagination_bounds(default_page_size, max_page_size)
        self.max_page_size = max_page_size
        self.default_page_size = default_page_size
        self.return_annotation = LimitOffsetFilter
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "current_page",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=1,
                    annotation=Annotated[
                        int, Query(ge=1, alias="currentPage", description="Page number for pagination.")
                    ],
                ),
                inspect.Parameter(
                    "page_size",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=default_page_size,
                    annotation=Annotated[
                        int, Query(ge=1, le=max_page_size, alias="pageSize", description="Number of items per page.")
                    ],
                ),
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, current_page: int = 1, page_size: int | None = None) -> LimitOffsetFilter:
        return build_limit_offset_filter(current_page, page_size, self.default_page_size)

    def __deepcopy__(self, memo: dict[int, Any]) -> "_LimitOffsetFilterProvider":
        return memoize_deepcopy(self, _LimitOffsetFilterProvider(self.default_page_size, self.max_page_size), memo)


class _CursorFilterProvider:
    def __init__(
        self,
        pagination_cursor_keys: CursorKeys,
        default_page_size: int,
        max_page_size: int,
        secret: str | bytes | None,
        sort_field: SortField | None,
        config: FilterConfig,
        ttl: float | dt.timedelta | None = None,
        encrypted: bool | None = None,
        env_secret: str | None = None,
    ) -> None:
        self.pagination_cursor_keys = normalize_cursor_keys(pagination_cursor_keys)
        self.default_page_size = default_page_size
        self.max_page_size = max_page_size
        self.secret = secret
        self.ttl = config.get("pagination_cursor_ttl") if ttl is None else ttl
        self.encrypted = config.get("pagination_cursor_encrypted") if encrypted is None else encrypted
        self.env_secret = env_secret
        self.sort_field = sort_field
        self.config = copy.deepcopy(config)
        self.sort_resolution = (
            resolve_sort_field_aliases(
                sort_field,
                sort_field_aliases=config.get("sort_field_aliases"),
                sort_field_camelize=config.get("sort_field_camelize", True),
            )
            if sort_field
            else None
        )
        self.allowed_field_names = ", ".join(self.sort_resolution.allowed_display_names) if self.sort_resolution else ""
        self.sort_order_default: SortOrder = config.get("sort_order", "desc")
        self.return_annotation = CursorFilter
        pagination = _LimitOffsetFilterProvider(default_page_size, max_page_size)
        parameters = [
            inspect.Parameter(
                "cursor",
                kind=inspect.Parameter.KEYWORD_ONLY,
                default=None,
                annotation=Annotated[str | None, Query(alias="cursor", description="Opaque pagination cursor.")],
            ),
            pagination.__signature__.parameters["page_size"],
        ]
        if sort_field:
            parameters.extend(_OrderByProvider(sort_field, config).__signature__.parameters.values())
        parameters.append(
            inspect.Parameter(
                "request", kind=inspect.Parameter.KEYWORD_ONLY, default=_UNSET_REQUEST, annotation=Request
            )
        )
        self.__signature__ = inspect.Signature(parameters=parameters, return_annotation=CursorFilter)

    async def __call__(
        self,
        cursor: str | None = None,
        page_size: int | None = None,
        field_name: str | None = None,
        sort_order: SortOrder | None = None,
        request: Request = _UNSET_REQUEST,
    ) -> CursorFilter:
        resolved_page_size = page_size if page_size is not None else self.default_page_size
        keys = self._effective_keys(field_name, sort_order)
        app = getattr(request, "app", None) if request is not None else None
        app_state = getattr(app, "state", None) if app is not None else None
        plugin: SQLSpecPlugin | None = getattr(app_state, "sqlspec_plugin", None) if app_state is not None else None

        derived_secret, resolved_ttl, resolved_encrypted = await resolve_cursor_settings(
            secret=self.secret,
            ttl=self.ttl,
            encrypted=self.encrypted,
            env_secret=self.env_secret,
            plugin=plugin,
            request=request,
            default_identity="fastapi:standalone",
            use_route_object=True,
        )
        try:
            return CursorFilter(
                keys, resolved_page_size, cursor, derived_secret, ttl=resolved_ttl, encrypted=resolved_encrypted
            )
        except InvalidCursorError as exc:
            raise with_cause(
                RequestValidationError(
                    errors=[{"loc": ("query", "cursor"), "msg": "Invalid pagination cursor", "type": "value_error"}]
                ),
                exc,
            ) from exc

    def __deepcopy__(self, memo: dict[int, Any]) -> "_CursorFilterProvider":
        return memoize_deepcopy(
            self,
            _CursorFilterProvider(
                self.pagination_cursor_keys,
                self.default_page_size,
                self.max_page_size,
                self.secret,
                copy.deepcopy(self.sort_field, memo),
                copy.deepcopy(self.config, memo),
                ttl=copy.deepcopy(self.ttl, memo),
                encrypted=self.encrypted,
                env_secret=self.env_secret,
            ),
            memo,
        )

    def _effective_keys(self, field_name: str | None, sort_order: SortOrder | None) -> Any:
        try:
            return resolve_effective_cursor_keys(
                self.pagination_cursor_keys,
                self.sort_resolution,
                self.sort_order_default,
                field_name,
                sort_order,
                allowed_field_names=self.allowed_field_names,
            )
        except ValueError as exc:
            raise RequestValidationError(
                errors=[{"loc": ("query", "orderBy"), "msg": str(exc), "type": "value_error"}]
            ) from exc


class _SearchFilterProvider:
    def __init__(
        self,
        search_fields: str | set[str] | list[str],
        ignore_case_default: bool,
        escape_wildcards_default: bool = True,
    ) -> None:
        self.search_fields = search_fields
        self.ignore_case_default = ignore_case_default
        self.escape_wildcards_default = escape_wildcards_default
        self.return_annotation = SearchFilter | None
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "search_string",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=None,
                    annotation=Annotated[str | None, Query(alias="searchString", description="Search term.")],
                ),
                inspect.Parameter(
                    "ignore_case",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=ignore_case_default,
                    annotation=Annotated[
                        bool | None,
                        Query(alias="searchIgnoreCase", description="Whether search should be case-insensitive."),
                    ],
                ),
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, search_string: str | None = None, ignore_case: bool | None = None) -> SearchFilter | None:
        return build_search_filter(
            self.search_fields, search_string, ignore_case, self.ignore_case_default, self.escape_wildcards_default
        )

    def __deepcopy__(self, memo: dict[int, Any]) -> "_SearchFilterProvider":
        return memoize_deepcopy(
            self,
            _SearchFilterProvider(
                copy.deepcopy(self.search_fields, memo), self.ignore_case_default, self.escape_wildcards_default
            ),
            memo,
        )


class _OrderByProvider:
    def __init__(self, sort_field: SortField, config: FilterConfig) -> None:
        self.sort_field = sort_field
        self.sort_field_aliases = config.get("sort_field_aliases")
        self.sort_field_camelize = config.get("sort_field_camelize", True)
        self.sort_resolution = resolve_sort_field_aliases(
            sort_field, sort_field_aliases=self.sort_field_aliases, sort_field_camelize=self.sort_field_camelize
        )
        self.sort_order_default: SortOrder = config.get("sort_order", "desc")
        self.allowed_field_names = ", ".join(self.sort_resolution.allowed_display_names)
        self.return_annotation = OrderByFilter
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "field_name",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=self.sort_resolution.default_query_value,
                    annotation=Annotated[str, Query(alias="orderBy", description="Field to order by.")],
                ),
                inspect.Parameter(
                    "sort_order",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=self.sort_order_default,
                    annotation=Annotated[
                        SortOrder | None, Query(alias="sortOrder", description="Sort order ('asc' or 'desc').")
                    ],
                ),
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, field_name: str | None = None, sort_order: SortOrder | None = None) -> OrderByFilter:
        try:
            return build_order_by_filter(
                self.sort_resolution,
                self.sort_order_default,
                field_name,
                sort_order,
                allowed_field_names=self.allowed_field_names,
            )
        except ValueError as exc:
            raise RequestValidationError(
                errors=[{"loc": ("query", "orderBy"), "msg": str(exc), "type": "value_error"}]
            ) from exc

    def __deepcopy__(self, memo: dict[int, Any]) -> "_OrderByProvider":
        config: FilterConfig = {"sort_order": self.sort_order_default, "sort_field_camelize": self.sort_field_camelize}
        if self.sort_field_aliases is not None:
            config["sort_field_aliases"] = copy.deepcopy(self.sort_field_aliases, memo)
        return memoize_deepcopy(self, _OrderByProvider(copy.deepcopy(self.sort_field, memo), config), memo)


class _CollectionFilterProvider:
    def __init__(self, field: FieldNameType, *, negated: bool) -> None:
        self.field_name = field.name
        self.type_hint = field.type_hint
        self.param_name = f"{field.name}_{'not_in' if negated else 'in'}_values"
        self.filter_cls: Any = NotInCollectionFilter if negated else InCollectionFilter
        query_suffix = "not_in" if negated else "in"
        parameter_annotation = query_parameter_annotation(
            collection_value_annotation(set, field.type_hint),
            Query(
                alias=camelize(f"{field.name}_{query_suffix}"), description=f"Filter {field.name} {query_suffix} values"
            ),
        )
        self.return_annotation = self.filter_cls[field.type_hint] | None
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=parameter_annotation
                )
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, **kwargs: Any) -> Any:
        return build_collection_filter(self.filter_cls, self.type_hint, self.field_name, kwargs.get(self.param_name))

    def __deepcopy__(self, memo: dict[int, Any]) -> "_CollectionFilterProvider":
        return memoize_deepcopy(
            self,
            _CollectionFilterProvider(
                FieldNameType(self.field_name, self.type_hint), negated=self.filter_cls is NotInCollectionFilter
            ),
            memo,
        )


class _NullFilterProvider:
    def __init__(self, field_name: str, *, negated: bool) -> None:
        self.field_name = field_name
        self.param_name = f"{field_name}_{'is_not_null' if negated else 'is_null'}"
        self.filter_cls: type[Any] = NotNullFilter if negated else NullFilter
        self.return_annotation = self.filter_cls | None
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name,
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=None,
                    annotation=Annotated[
                        bool | None,
                        Query(
                            alias=camelize(self.param_name),
                            description=f"Filter where {field_name} {'IS NOT NULL' if negated else 'IS NULL'}",
                        ),
                    ],
                )
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, **kwargs: Any) -> Any:
        return build_null_filter(self.filter_cls, self.field_name, kwargs.get(self.param_name))

    def __deepcopy__(self, memo: dict[int, Any]) -> "_NullFilterProvider":
        return memoize_deepcopy(
            self, _NullFilterProvider(self.field_name, negated=self.filter_cls is NotNullFilter), memo
        )


class _BooleanFilterProvider:
    __slots__ = ("__signature__", "field_name", "param_name", "return_annotation")

    def __init__(self, field_name: str) -> None:
        self.field_name = field_name
        self.param_name = f"{field_name}_boolean"
        self.return_annotation = BooleanFilter | None
        annotation = query_parameter_annotation(
            bool | None, Query(alias=camelize(self.param_name), description=f"Filter by boolean field {field_name}")
        )
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=annotation
                )
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, **kwargs: Any) -> BooleanFilter | None:
        return build_boolean_filter(self.field_name, kwargs.get(self.param_name))

    def __deepcopy__(self, memo: dict[int, Any]) -> "_BooleanFilterProvider":
        return memoize_deepcopy(self, _BooleanFilterProvider(self.field_name), memo)


class _ChoicesFilterProvider:
    __slots__ = ("__signature__", "choices", "field_name", "param_name", "return_annotation")

    def __init__(self, field_name: str, choices: list[Any] | tuple[Any, ...] | type[Enum]) -> None:
        self.field_name = field_name
        self.choices = choices
        self.param_name = f"{field_name}_choices"
        choices_type = normalize_choice_field_types(choices)
        self.return_annotation = ChoicesFilter[Any] | None
        parameter_annotation = query_parameter_annotation(
            collection_value_annotation(list, choices_type),
            Query(alias=camelize(self.param_name), description=f"Filter {field_name} by choices"),
        )
        self.__signature__ = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=parameter_annotation
                )
            ],
            return_annotation=self.return_annotation,
        )

    def __call__(self, **kwargs: Any) -> Any:
        return build_choices_filter(self.field_name, kwargs.get(self.param_name))

    def __deepcopy__(self, memo: dict[int, Any]) -> "_ChoicesFilterProvider":
        return memoize_deepcopy(self, _ChoicesFilterProvider(self.field_name, copy.deepcopy(self.choices, memo)), memo)


def _configured_filter_aggregator(
    config: FilterConfig, dep_defaults: DependencyDefaults = DEPENDENCY_DEFAULTS, *, env_secret: str | None = None
) -> "Callable[..., list[FilterTypes]]":
    """Create a FastAPI dependency function that aggregates multiple filter dependencies.

    Args:
        config: Filter configuration.
        dep_defaults: Dependency defaults for filter configuration.
        env_secret: Environment cursor secret resolved at dependency creation time.

    Returns:
        A FastAPI dependency function that aggregates multiple filter dependencies.
    """
    params: list[inspect.Parameter] = []
    annotations: dict[str, Any] = {}

    if (id_type := config.get("id_filter", False)) is not False:
        _add_dependency(
            params,
            annotations,
            dep_defaults.ID_FILTER_DEPENDENCY_KEY,
            _IdFilterProvider(config.get("id_field", "id"), id_type if isinstance(id_type, type) else object),
        )

    if config.get("created_at", False):
        _add_dependency(
            params,
            annotations,
            dep_defaults.CREATED_FILTER_DEPENDENCY_KEY,
            _BeforeAfterFilterProvider("created_at", "createdBefore", "createdAfter"),
        )

    if config.get("updated_at", False):
        _add_dependency(
            params,
            annotations,
            dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY,
            _BeforeAfterFilterProvider("updated_at", "updatedBefore", "updatedAfter"),
        )

    if config.get("pagination_type") == "limit_offset":
        _add_dependency(
            params,
            annotations,
            dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY,
            _LimitOffsetFilterProvider(
                config.get("pagination_size", dep_defaults.DEFAULT_PAGINATION_SIZE),
                config.get("pagination_max_size", dep_defaults.DEFAULT_PAGINATION_MAX_SIZE),
            ),
        )

    if search_fields := config.get("search"):
        _add_dependency(
            params,
            annotations,
            dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY,
            _SearchFilterProvider(
                search_fields, config.get("search_ignore_case", False), config.get("search_escape_wildcards", True)
            ),
        )

    if (sort_field := config.get("sort_field")) and config.get("pagination_type") != "cursor":
        _add_dependency(
            params, annotations, dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY, _OrderByProvider(sort_field, config)
        )

    if not_in_fields := config.get("not_in_fields"):
        for resolved_field in normalize_collection_fields(not_in_fields):
            param_name = f"{resolved_field.name}_not_in_filter"
            _add_dependency(params, annotations, param_name, _CollectionFilterProvider(resolved_field, negated=True))

    if in_fields := config.get("in_fields"):
        for resolved_field in normalize_collection_fields(in_fields):
            param_name = f"{resolved_field.name}_in_filter"
            _add_dependency(params, annotations, param_name, _CollectionFilterProvider(resolved_field, negated=False))

    if null_fields := config.get("null_fields"):
        for field_name in normalize_field_names(null_fields):
            param_name = f"{field_name}_null_filter"
            _add_dependency(params, annotations, param_name, _NullFilterProvider(field_name, negated=False))

    if not_null_fields := config.get("not_null_fields"):
        for field_name in normalize_field_names(not_null_fields):
            param_name = f"{field_name}_not_null_filter"
            _add_dependency(params, annotations, param_name, _NullFilterProvider(field_name, negated=True))

    if boolean_fields := config.get("boolean_fields"):
        for field_name in normalize_field_names(boolean_fields):
            param_name = f"{field_name}_boolean_filter"
            _add_dependency(params, annotations, param_name, _BooleanFilterProvider(field_name))

    if choice_fields := config.get("choice_fields"):
        for resolved_choice in normalize_choice_fields(choice_fields):
            param_name = f"{resolved_choice.name}_choices_filter"
            _add_dependency(
                params, annotations, param_name, _ChoicesFilterProvider(resolved_choice.name, resolved_choice.choices)
            )

    if config.get("pagination_type") == "cursor":
        pagination_cursor_keys = config.get("pagination_cursor_keys")
        if not pagination_cursor_keys:
            msg = "pagination_type='cursor' requires a non-empty 'pagination_cursor_keys' value"
            raise ImproperConfigurationError(msg)
        _add_dependency(
            params,
            annotations,
            dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY,
            _CursorFilterProvider(
                pagination_cursor_keys,
                config.get("pagination_size", dep_defaults.DEFAULT_PAGINATION_SIZE),
                config.get("pagination_max_size", dep_defaults.DEFAULT_PAGINATION_MAX_SIZE),
                config.get("pagination_cursor_secret"),
                config.get("sort_field"),
                config,
                ttl=config.get("pagination_cursor_ttl"),
                encrypted=config.get("pagination_cursor_encrypted"),
                env_secret=env_secret,
            ),
        )

    return make_aggregate_filter_provider(params, annotations)


def _add_dependency(params: list[inspect.Parameter], annotations: dict[str, Any], name: str, provider: Any) -> None:
    dependency_annotation = query_parameter_annotation(provider.return_annotation, Depends(provider))
    params.append(inspect.Parameter(name=name, kind=inspect.Parameter.KEYWORD_ONLY, annotation=dependency_annotation))
    annotations[name] = dependency_annotation
