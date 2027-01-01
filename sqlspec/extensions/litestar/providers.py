"""Application dependency providers generators.

This module contains functions to create dependency providers for services and filters.
"""

import copy
import datetime as dt
import inspect
from collections import OrderedDict
from collections.abc import Callable
from enum import Enum
from functools import partial
from typing import TYPE_CHECKING, Any, Final, cast

from litestar import Request
from litestar.datastructures import State
from litestar.di import NamedDependency
from litestar.exceptions import ValidationException
from litestar.params import QueryParameter, SkipValidation
from litestar.utils.signature import ParsedSignature

from sqlspec.core.filters import (
    BeforeAfterFilter,
    BooleanFilter,
    ChoicesFilter,
    CursorFilter,
    CursorKey,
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
from sqlspec.exceptions import InvalidCursorError, with_cause
from sqlspec.extensions._filter_providers import (
    BooleanOrNone,
    ChoiceField,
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
    make_aggregate_filter_provider,
    memoize_deepcopy,
    normalize_choice_field_types,
    normalize_choice_fields,
    normalize_collection_fields,
    normalize_field_names,
    prepare_order_by_metadata,
    query_parameter_annotation,
    resolve_cursor_settings,
    resolve_effective_cursor_keys,
    resolve_filter_cache_key,
    resolve_sort_field_aliases,
    set_provider_metadata,
    validate_cursor_keys,
    validate_pagination_bounds,
)
from sqlspec.extensions._filter_providers import DependencyDefaults as _BaseDependencyDefaults
from sqlspec.extensions.litestar._compat import build_filter_provider
from sqlspec.utils._lock import Lock as _Lock
from sqlspec.utils.text import camelize

if TYPE_CHECKING:
    from litestar.di import Provide

    from sqlspec.extensions.litestar.plugin import SQLSpecPlugin

__all__ = (
    "DEPENDENCY_DEFAULTS",
    "BooleanOrNone",
    "ChoiceField",
    "DTorNone",
    "DependencyCache",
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
    "create_filter_dependencies",
    "dep_cache",
    "normalize_choice_field_types",
)

_UNSET_STATE: Final[State] = None  # type: ignore[assignment]
_UNSET_REQUEST: Final[Request[Any, Any, Any]] = None  # type: ignore[assignment]


class DependencyDefaults(_BaseDependencyDefaults):
    """Default values for Litestar dependency generation."""

    FILTERS_DEPENDENCY_KEY: str = "filters"


DEPENDENCY_DEFAULTS: Final = DependencyDefaults()


class DependencyCache:
    """Thread-safe bounded LRU dependency cache for memoizing generated filter dependencies."""

    def __init__(self, *, max_size: int | None = 256) -> None:
        self._lock: Final = _Lock()
        self._max_size: Final = max_size
        self.dependencies: OrderedDict[int | str, dict[str, Provide]] = OrderedDict()

    def add_dependencies(self, key: int | str, dependencies: dict[str, "Provide"]) -> None:
        """Store filter dependencies under ``key``, evicting the least recently used entry if full."""
        if self._max_size is not None and self._max_size <= 0:
            return
        with self._lock:
            if key in self.dependencies:
                self.dependencies.move_to_end(key)
            self.dependencies[key] = dependencies
            if self._max_size is not None:
                while len(self.dependencies) > self._max_size:
                    self.dependencies.popitem(last=False)

    def get_dependencies(self, key: int | str) -> dict[str, "Provide"] | None:
        """Return cached filter dependencies for ``key``, or ``None`` if absent."""
        with self._lock:
            deps = self.dependencies.get(key)
            if deps is not None:
                self.dependencies.move_to_end(key)
            return deps

    def clear(self) -> None:
        """Remove all cached dependency entries."""
        with self._lock:
            self.dependencies.clear()


dep_cache = DependencyCache()


def create_filter_dependencies(
    config: FilterConfig,
    dep_defaults: DependencyDefaults = DEPENDENCY_DEFAULTS,
    *,
    cache: DependencyCache | None = None,
) -> dict[str, "Provide"]:
    """Create a dependency provider for the combined filter function.

    Args:
        config: FilterConfig instance with desired settings.
        dep_defaults: Dependency defaults to use for the filter dependencies.
        cache: Optional isolated ``DependencyCache`` instance. Defaults to the
            bounded module-level ``dep_cache`` so module-scope route decorators
            reuse filter definitions.

    Returns:
        A dependency provider function for the combined filter function.
    """
    target_cache = dep_cache if cache is None else cache
    cache_key, env_secret = resolve_filter_cache_key(config, dep_defaults)
    if (deps := target_cache.get_dependencies(cache_key)) is not None:
        return deps
    deps = _create_statement_filters(config, dep_defaults, env_secret=env_secret)
    target_cache.add_dependencies(cache_key, deps)
    return deps


class _CollectionFilterProvider:
    """Per-field `IN` / `NOT IN` provider with a unique parameter name (issue #435)."""

    def __init__(self, field: FieldNameType, *, negated: bool) -> None:
        self.type_hint = field.type_hint
        self.field_name = field.name
        self.param_name = f"{field.name}_{'not_in' if negated else 'in'}_values"
        self.filter_cls: Any = NotInCollectionFilter if negated else InCollectionFilter
        self.return_annotation = self.filter_cls[field.type_hint] | None
        annotation = query_parameter_annotation(
            collection_value_annotation(list, field.type_hint),
            QueryParameter(name=camelize(f"{field.name}_{'not_in' if negated else 'in'}"), required=False),
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=annotation
                )
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {self.param_name: annotation, "return": self.return_annotation}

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
        suffix = "is_not_null" if negated else "is_null"
        self.field_name = field_name
        self.param_name = f"{field_name}_{suffix}"
        self.filter_cls: type[Any] = NotNullFilter if negated else NullFilter
        self.return_annotation = self.filter_cls | None
        annotation = query_parameter_annotation(
            bool | None, QueryParameter(name=camelize(self.param_name), required=False)
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=annotation
                )
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {self.param_name: annotation, "return": self.return_annotation}

    def __deepcopy__(self, memo: dict[int, Any]) -> "_NullFilterProvider":
        return memoize_deepcopy(
            self, _NullFilterProvider(self.field_name, negated=self.filter_cls is NotNullFilter), memo
        )


class _BeforeAfterFilterProvider:
    """Before/after provider with unique parameter names for sibling dependencies."""

    def __init__(self, field_name: str, before_alias: str, after_alias: str) -> None:
        self.field_name = field_name
        self.before_alias = before_alias
        self.after_alias = after_alias
        self.before_param = f"{field_name}_before"
        self.after_param = f"{field_name}_after"
        before_annotation = query_parameter_annotation(DTorNone, QueryParameter(name=before_alias, required=False))
        after_annotation = query_parameter_annotation(DTorNone, QueryParameter(name=after_alias, required=False))
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.before_param, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=before_annotation
                ),
                inspect.Parameter(
                    self.after_param, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=after_annotation
                ),
            ],
            return_annotation=BeforeAfterFilter,
        )
        self.annotations = {
            self.before_param: before_annotation,
            self.after_param: after_annotation,
            "return": BeforeAfterFilter,
        }

    def __deepcopy__(self, memo: dict[int, Any]) -> "_BeforeAfterFilterProvider":
        return memoize_deepcopy(
            self, _BeforeAfterFilterProvider(self.field_name, self.before_alias, self.after_alias), memo
        )


class _IdFilterProvider:
    def __init__(self, field_name: str, id_type: type[Any]) -> None:
        self.field_name = field_name
        self.id_type = id_type
        self.return_annotation = InCollectionFilter[id_type]  # type: ignore[valid-type]
        annotation = query_parameter_annotation(
            collection_value_annotation(list, id_type), QueryParameter(name="ids", required=False)
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter("ids", kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=annotation)
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {"ids": annotation, "return": self.return_annotation}

    def __deepcopy__(self, memo: dict[int, Any]) -> "_IdFilterProvider":
        return memoize_deepcopy(self, _IdFilterProvider(self.field_name, self.id_type), memo)


class _LimitOffsetFilterProvider:
    def __init__(self, default_page_size: int, max_page_size: int) -> None:
        validate_pagination_bounds(default_page_size, max_page_size)
        self.max_page_size = max_page_size
        self.default_page_size = default_page_size
        self.return_annotation = LimitOffsetFilter
        current_annotation = query_parameter_annotation(int, QueryParameter(name="currentPage", required=False, ge=1))
        size_annotation = query_parameter_annotation(
            int, QueryParameter(name="pageSize", required=False, ge=1, le=max_page_size)
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "current_page", kind=inspect.Parameter.KEYWORD_ONLY, default=1, annotation=current_annotation
                ),
                inspect.Parameter(
                    "page_size",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=default_page_size,
                    annotation=size_annotation,
                ),
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {
            "current_page": current_annotation,
            "page_size": size_annotation,
            "return": self.return_annotation,
        }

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
        cursor_annotation = query_parameter_annotation(StringOrNone, QueryParameter(name="cursor", required=False))
        parameters = [
            inspect.Parameter(
                "cursor", kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=cursor_annotation
            ),
            pagination.signature.parameters["page_size"],
        ]
        if sort_field:
            parameters.extend(_OrderByProvider(sort_field, config).signature.parameters.values())
        parameters.extend([
            inspect.Parameter("state", kind=inspect.Parameter.KEYWORD_ONLY, default=_UNSET_STATE, annotation=State),
            inspect.Parameter(
                "request",
                kind=inspect.Parameter.KEYWORD_ONLY,
                default=_UNSET_REQUEST,
                annotation=Request[Any, Any, Any],
            ),
        ])
        self.signature = inspect.Signature(parameters=parameters, return_annotation=CursorFilter)
        self.annotations = {parameter.name: parameter.annotation for parameter in parameters}
        self.annotations["return"] = CursorFilter

    def effective_keys(self, field_name: str | None, sort_order: SortOrder | None) -> tuple[CursorKey, ...]:
        """Resolve effective cursor key ordering with optional ``orderBy`` override."""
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
            raise ValidationException(detail=str(exc)) from exc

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
        self.return_annotation = SearchFilter
        search_annotation = query_parameter_annotation(
            StringOrNone, QueryParameter(name="searchString", required=False, title="Search term")
        )
        ignore_annotation = query_parameter_annotation(
            BooleanOrNone,
            QueryParameter(name="searchIgnoreCase", required=False, title="Search should be case insensitive"),
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "search_string", kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=search_annotation
                ),
                inspect.Parameter(
                    "ignore_case",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=ignore_case_default,
                    annotation=ignore_annotation,
                ),
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {
            "search_string": search_annotation,
            "ignore_case": ignore_annotation,
            "return": SearchFilter,
        }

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
        (
            self.sort_field_aliases,
            self.sort_field_camelize,
            self.sort_resolution,
            sort_order_default,
            self.allowed_field_names,
        ) = prepare_order_by_metadata(sort_field, config)
        self.sort_order_default: SortOrder = sort_order_default
        self.return_annotation = OrderByFilter
        field_annotation = query_parameter_annotation(
            StringOrNone, QueryParameter(name="orderBy", required=False, title="Order by field")
        )
        order_annotation = query_parameter_annotation(
            SortOrderOrNone, QueryParameter(name="sortOrder", required=False, title="Sort order")
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    "field_name",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=self.sort_resolution.default_query_value,
                    annotation=field_annotation,
                ),
                inspect.Parameter(
                    "sort_order",
                    kind=inspect.Parameter.KEYWORD_ONLY,
                    default=self.sort_order_default,
                    annotation=order_annotation,
                ),
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {"field_name": field_annotation, "sort_order": order_annotation, "return": OrderByFilter}

    def __deepcopy__(self, memo: dict[int, Any]) -> "_OrderByProvider":
        config: FilterConfig = {"sort_order": self.sort_order_default, "sort_field_camelize": self.sort_field_camelize}
        if self.sort_field_aliases is not None:
            config["sort_field_aliases"] = copy.deepcopy(self.sort_field_aliases, memo)
        return memoize_deepcopy(self, _OrderByProvider(copy.deepcopy(self.sort_field, memo), config), memo)


class _BooleanFilterProvider:
    __slots__ = ("annotations", "field_name", "param_name", "return_annotation", "signature")

    def __init__(self, field_name: str) -> None:
        self.field_name = field_name
        self.param_name = f"{field_name}_boolean"
        self.return_annotation = BooleanFilter | None
        annotation = query_parameter_annotation(
            bool | None, QueryParameter(name=camelize(self.param_name), required=False)
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=annotation
                )
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {self.param_name: annotation, "return": self.return_annotation}

    def __deepcopy__(self, memo: dict[int, Any]) -> "_BooleanFilterProvider":
        return memoize_deepcopy(self, _BooleanFilterProvider(self.field_name), memo)


class _ChoicesFilterProvider:
    __slots__ = ("annotations", "choices", "field_name", "param_name", "return_annotation", "signature")

    def __init__(self, field_name: str, choices: list[Any] | tuple[Any, ...] | type[Enum]) -> None:
        self.field_name = field_name
        self.choices = choices
        self.param_name = f"{field_name}_choices"
        choices_type = normalize_choice_field_types(choices)
        self.return_annotation = ChoicesFilter[Any] | None
        annotation = query_parameter_annotation(
            collection_value_annotation(list, choices_type),
            QueryParameter(name=camelize(self.param_name), required=False),
        )
        self.signature = inspect.Signature(
            parameters=[
                inspect.Parameter(
                    self.param_name, kind=inspect.Parameter.KEYWORD_ONLY, default=None, annotation=annotation
                )
            ],
            return_annotation=self.return_annotation,
        )
        self.annotations = {self.param_name: annotation, "return": self.return_annotation}

    def __deepcopy__(self, memo: dict[int, Any]) -> "_ChoicesFilterProvider":
        return memoize_deepcopy(self, _ChoicesFilterProvider(self.field_name, copy.deepcopy(self.choices, memo)), memo)


def _create_statement_filters(
    config: FilterConfig, dep_defaults: DependencyDefaults = DEPENDENCY_DEFAULTS, *, env_secret: str | None = None
) -> dict[str, "Provide"]:
    """Create filter dependencies based on configuration.

    Args:
        config: Configuration dictionary specifying which filters to enable
        dep_defaults: Dependency defaults to use for the filter dependencies
        env_secret: Environment cursor secret resolved at dependency creation time.

    Returns:
        Dictionary of filter provider functions
    """
    filters: dict[str, Provide] = {}

    if id_type := config.get("id_filter", False):
        key = dep_defaults.ID_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(
                _IdFilterProvider(config.get("id_field", "id"), id_type if isinstance(id_type, type) else object),
                _provide_id_filter,
            ),
            key=key,
        )

    if config.get("created_at", False):
        key = dep_defaults.CREATED_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(
                _BeforeAfterFilterProvider("created_at", "createdBefore", "createdAfter"), _provide_before_after_filter
            ),
            key=key,
        )

    if config.get("updated_at", False):
        key = dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(
                _BeforeAfterFilterProvider("updated_at", "updatedBefore", "updatedAfter"), _provide_before_after_filter
            ),
            key=key,
        )

    if config.get("pagination_type") == "limit_offset":
        key = dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(
                _LimitOffsetFilterProvider(
                    config.get("pagination_size", dep_defaults.DEFAULT_PAGINATION_SIZE),
                    config.get("pagination_max_size", dep_defaults.DEFAULT_PAGINATION_MAX_SIZE),
                ),
                _provide_limit_offset_filter,
            ),
            key=key,
        )

    if search_fields := config.get("search"):
        key = dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(
                _SearchFilterProvider(
                    search_fields, config.get("search_ignore_case", False), config.get("search_escape_wildcards", True)
                ),
                _provide_search_filter,
            ),
            key=key,
        )

    if (sort_field := config.get("sort_field")) and config.get("pagination_type") != "cursor":
        key = dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(_OrderByProvider(sort_field, config), _provide_order_by_filter), key=key
        )

    if not_in_fields := config.get("not_in_fields"):
        for resolved in normalize_collection_fields(not_in_fields):
            key = f"{resolved.name}_not_in_filter"
            filters[key] = _create_provide(
                _bind_provider(_CollectionFilterProvider(resolved, negated=True), _provide_collection_filter), key=key
            )

    if in_fields := config.get("in_fields"):
        for resolved in normalize_collection_fields(in_fields):
            key = f"{resolved.name}_in_filter"
            filters[key] = _create_provide(
                _bind_provider(_CollectionFilterProvider(resolved, negated=False), _provide_collection_filter), key=key
            )

    if null_fields := config.get("null_fields"):
        for field_name in normalize_field_names(null_fields):
            key = f"{field_name}_null_filter"
            filters[key] = _create_provide(
                _bind_provider(_NullFilterProvider(field_name, negated=False), _provide_null_filter), key=key
            )

    if not_null_fields := config.get("not_null_fields"):
        for field_name in normalize_field_names(not_null_fields):
            key = f"{field_name}_not_null_filter"
            filters[key] = _create_provide(
                _bind_provider(_NullFilterProvider(field_name, negated=True), _provide_null_filter), key=key
            )

    if boolean_fields := config.get("boolean_fields"):
        for field_name in normalize_field_names(boolean_fields):
            key = f"{field_name}_boolean_filter"
            filters[key] = _create_provide(
                _bind_provider(_BooleanFilterProvider(field_name), _provide_boolean_filter), key=key
            )

    if choice_fields := config.get("choice_fields"):
        for resolved_choice in normalize_choice_fields(choice_fields):
            key = f"{resolved_choice.name}_choices_filter"
            filters[key] = _create_provide(
                _bind_provider(
                    _ChoicesFilterProvider(resolved_choice.name, resolved_choice.choices), _provide_choices_filter
                ),
                key=key,
            )

    if config.get("pagination_type") == "cursor":
        pagination_cursor_keys = validate_cursor_keys(config)
        key = dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY
        filters[key] = _create_provide(
            _bind_provider(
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
                _provide_cursor_filter,
            ),
            key=key,
        )

    if filters:
        key = dep_defaults.FILTERS_DEPENDENCY_KEY
        filters[key] = _create_provide(_configured_filter_aggregator(config, dep_defaults), key=key)

    return filters


def _configured_filter_aggregator(
    config: FilterConfig, dep_defaults: DependencyDefaults = DEPENDENCY_DEFAULTS
) -> Callable[..., list[FilterTypes]]:
    """Create filter aggregation function based on configuration.

    Args:
        config: The filter configuration.
        dep_defaults: Dependency defaults supplying filter dependency keys.

    Returns:
        Function that returns list of configured filters.
    """
    annotations: dict[str, Any] = {}

    if cls := config.get("id_filter"):
        annotations[dep_defaults.ID_FILTER_DEPENDENCY_KEY] = NamedDependency[SkipValidation[InCollectionFilter[cls]]]  # type: ignore[valid-type]

    if config.get("created_at"):
        annotations[dep_defaults.CREATED_FILTER_DEPENDENCY_KEY] = NamedDependency[SkipValidation[BeforeAfterFilter]]

    if config.get("updated_at"):
        annotations[dep_defaults.UPDATED_FILTER_DEPENDENCY_KEY] = NamedDependency[SkipValidation[BeforeAfterFilter]]

    if config.get("search"):
        annotations[dep_defaults.SEARCH_FILTER_DEPENDENCY_KEY] = NamedDependency[SkipValidation[SearchFilter]]

    if config.get("pagination_type") == "limit_offset":
        annotations[dep_defaults.LIMIT_OFFSET_FILTER_DEPENDENCY_KEY] = NamedDependency[
            SkipValidation[LimitOffsetFilter]
        ]

    if config.get("sort_field") and config.get("pagination_type") != "cursor":
        annotations[dep_defaults.ORDER_BY_FILTER_DEPENDENCY_KEY] = NamedDependency[SkipValidation[OrderByFilter]]

    if not_in_fields := config.get("not_in_fields"):
        for field_def in normalize_collection_fields(not_in_fields):
            annotations[f"{field_def.name}_not_in_filter"] = NamedDependency[SkipValidation[NotInCollectionFilter[Any]]]

    if in_fields := config.get("in_fields"):
        for field_def in normalize_collection_fields(in_fields):
            annotations[f"{field_def.name}_in_filter"] = NamedDependency[SkipValidation[InCollectionFilter[Any]]]

    if null_fields := config.get("null_fields"):
        for field_name in normalize_field_names(null_fields):
            annotations[f"{field_name}_null_filter"] = NamedDependency[SkipValidation[NullFilter]]

    if not_null_fields := config.get("not_null_fields"):
        for field_name in normalize_field_names(not_null_fields):
            annotations[f"{field_name}_not_null_filter"] = NamedDependency[SkipValidation[NotNullFilter]]

    if boolean_fields := config.get("boolean_fields"):
        for field_name in normalize_field_names(boolean_fields):
            annotations[f"{field_name}_boolean_filter"] = NamedDependency[SkipValidation[BooleanFilter]]

    if choice_fields := config.get("choice_fields"):
        for choice_def in normalize_choice_fields(choice_fields):
            annotations[f"{choice_def.name}_choices_filter"] = NamedDependency[SkipValidation[ChoicesFilter[Any]]]

    if config.get("pagination_type") == "cursor":
        annotations[dep_defaults.CURSOR_FILTER_DEPENDENCY_KEY] = NamedDependency[SkipValidation[CursorFilter]]

    parameters = [
        inspect.Parameter(name=name, kind=inspect.Parameter.POSITIONAL_OR_KEYWORD, annotation=annotation)
        for name, annotation in annotations.items()
    ]
    return make_aggregate_filter_provider(parameters, annotations)


def _bind_provider(context: Any, provider: Callable[..., Any]) -> Callable[..., Any]:
    return set_provider_metadata(partial(provider, context), context.signature, context.annotations)


def _create_provide(provider: Callable[..., Any], *, key: str | None = None) -> "Provide":
    parsed_signature = ParsedSignature.from_signature(
        inspect.signature(provider), getattr(provider, "__annotations__", {})
    )
    return cast("Provide", build_filter_provider(provider, key=key, parsed_signature=parsed_signature))


def _provide_collection_filter(context: _CollectionFilterProvider, **kwargs: Any) -> Any:
    return build_collection_filter(
        context.filter_cls, context.type_hint, context.field_name, kwargs.get(context.param_name)
    )


def _provide_null_filter(context: _NullFilterProvider, **kwargs: Any) -> Any:
    return build_null_filter(context.filter_cls, context.field_name, kwargs.get(context.param_name))


def _provide_before_after_filter(context: _BeforeAfterFilterProvider, **kwargs: Any) -> BeforeAfterFilter:
    return build_before_after_filter(
        context.field_name, kwargs.get(context.before_param), kwargs.get(context.after_param), allow_empty=True
    )


def _provide_id_filter(context: _IdFilterProvider, ids: list[Any] | None = None) -> InCollectionFilter[Any]:
    return build_id_filter(context.field_name, ids, allow_empty=True)


def _provide_limit_offset_filter(
    context: _LimitOffsetFilterProvider, current_page: int = 1, page_size: int | None = None
) -> LimitOffsetFilter:
    return build_limit_offset_filter(current_page, page_size, context.default_page_size)


async def _provide_cursor_filter(
    context: _CursorFilterProvider,
    cursor: str | None = None,
    page_size: int | None = None,
    field_name: str | None = None,
    sort_order: SortOrder | None = None,
    *,
    state: State = _UNSET_STATE,
    request: Request[Any, Any, Any] = _UNSET_REQUEST,
) -> CursorFilter:
    resolved_page_size = page_size if page_size is not None else context.default_page_size
    keys = context.effective_keys(field_name, sort_order)
    plugin: SQLSpecPlugin | None = getattr(state, "sqlspec", None) if state is not None else None

    derived_secret, resolved_ttl, resolved_encrypted = await resolve_cursor_settings(
        secret=context.secret,
        ttl=context.ttl,
        encrypted=context.encrypted,
        env_secret=context.env_secret,
        plugin=plugin,
        request=request,
        default_identity="litestar:standalone",
        use_route_object=False,
    )
    try:
        return CursorFilter(
            keys, resolved_page_size, cursor, derived_secret, ttl=resolved_ttl, encrypted=resolved_encrypted
        )
    except InvalidCursorError as exc:
        raise with_cause(ValidationException(detail="Invalid pagination cursor"), exc) from exc


def _provide_search_filter(
    context: _SearchFilterProvider, search_string: StringOrNone = None, ignore_case: BooleanOrNone = None
) -> SearchFilter:
    return build_search_filter(
        context.search_fields,
        search_string,
        ignore_case,
        context.ignore_case_default,
        context.escape_wildcards_default,
        allow_empty=True,
    )


def _provide_order_by_filter(
    context: _OrderByProvider, field_name: StringOrNone = None, sort_order: SortOrderOrNone = None
) -> OrderByFilter:
    try:
        return build_order_by_filter(
            context.sort_resolution,
            context.sort_order_default,
            field_name,
            sort_order,
            allowed_field_names=context.allowed_field_names,
        )
    except ValueError as exc:
        raise ValidationException(detail=str(exc)) from exc


def _provide_boolean_filter(context: _BooleanFilterProvider, **kwargs: Any) -> BooleanFilter | None:
    return build_boolean_filter(context.field_name, kwargs.get(context.param_name))


def _provide_choices_filter(context: _ChoicesFilterProvider, **kwargs: Any) -> Any:
    return build_choices_filter(context.field_name, kwargs.get(context.param_name))
