"""Framework-free filter provider helpers shared by FastAPI and Litestar extensions."""

import copy
import datetime as dt
import hashlib
import hmac
import inspect
import typing
from collections.abc import Callable, Mapping
from enum import Enum
from functools import lru_cache, partial
from inspect import isclass
from types import GenericAlias
from typing import Annotated, Any, Final, Literal, NamedTuple, NotRequired, TypedDict, TypeVar, cast, overload
from uuid import UUID

from sqlspec.core._cursor import resolve_env_pagination_cursor_secret
from sqlspec.core.filters import (
    BeforeAfterFilter,
    BooleanFilter,
    ChoicesFilter,
    CursorKey,
    CursorKeys,
    FilterTypes,
    InCollectionFilter,
    LimitOffsetFilter,
    NotInCollectionFilter,
    OrderByFilter,
    SearchFilter,
)
from sqlspec.exceptions import ImproperConfigurationError
from sqlspec.utils.tenant._cursor import resolve_cursor_tenant_identity
from sqlspec.utils.text import camelize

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
    "aggregate_filter_provider",
    "build_before_after_filter",
    "build_boolean_filter",
    "build_choices_filter",
    "build_collection_filter",
    "build_id_filter",
    "build_limit_offset_filter",
    "build_null_filter",
    "build_order_by_filter",
    "build_search_filter",
    "collection_value_annotation",
    "empty_filter_list",
    "has_filter_config",
    "make_aggregate_filter_provider",
    "make_hashable",
    "memoize_deepcopy",
    "normalize_choice_field_types",
    "normalize_choice_fields",
    "normalize_collection_fields",
    "normalize_field_names",
    "parse_iso_datetime",
    "prepare_order_by_metadata",
    "query_parameter_annotation",
    "resolve_cursor_settings",
    "resolve_effective_cursor_keys",
    "resolve_filter_cache_key",
    "resolve_sort_field_aliases",
    "set_provider_metadata",
    "validate_cursor_keys",
    "validate_pagination_bounds",
)

DTorNone = dt.datetime | None
StringOrNone = str | None
UuidOrNone = UUID | None
IntOrNone = int | None
BooleanOrNone = bool | None
SortOrder = Literal["asc", "desc"]
SortOrderOrNone = SortOrder | None
SortField = str | set[str] | list[str]
HashableValue = str | bytes | int | float | bool | None
HashableType = HashableValue | tuple[Any, ...] | tuple[tuple[str, Any], ...] | tuple[HashableValue, ...]
ProviderT = TypeVar("ProviderT")

CURSOR_KEY_REQUIRED_MESSAGE: Final[str] = (
    "Cursor pagination requires a cursor secret; set pagination_cursor_secret or the "
    "SQLSPEC_PAGINATION_CURSOR_SECRET environment variable"
)

FILTER_CONFIG_KEYS: Final[frozenset[str]] = frozenset({
    "id_filter",
    "created_at",
    "updated_at",
    "pagination_type",
    "search",
    "sort_field",
    "not_in_fields",
    "in_fields",
    "null_fields",
    "not_null_fields",
    "boolean_fields",
    "choice_fields",
})


class DependencyDefaults:
    """Default values for dependency generation."""

    CREATED_FILTER_DEPENDENCY_KEY: str = "created_filter"
    ID_FILTER_DEPENDENCY_KEY: str = "id_filter"
    LIMIT_OFFSET_FILTER_DEPENDENCY_KEY: str = "limit_offset_filter"
    UPDATED_FILTER_DEPENDENCY_KEY: str = "updated_filter"
    ORDER_BY_FILTER_DEPENDENCY_KEY: str = "order_by_filter"
    SEARCH_FILTER_DEPENDENCY_KEY: str = "search_filter"
    CURSOR_FILTER_DEPENDENCY_KEY: str = "cursor_filter"
    DEFAULT_PAGINATION_SIZE: int = 20
    DEFAULT_PAGINATION_MAX_SIZE: int = 1000


DEPENDENCY_DEFAULTS: Final = DependencyDefaults()


class FieldNameType(NamedTuple):
    """Type for field name and associated type information for filter configuration."""

    name: str
    """Name of the field to filter on."""
    type_hint: type[Any] = str
    """Type of the filter value. Defaults to str."""


class ChoiceField:
    """Type for choice field name and allowed choices for filter configuration."""

    __slots__ = ("choices", "name")

    def __init__(self, name: str, choices: list[Any] | tuple[Any, ...] | type[Enum]) -> None:
        self.name = name
        self.choices = choices

    def __deepcopy__(self, memo: dict[int, Any]) -> "ChoiceField":
        copied = ChoiceField(self.name, copy.deepcopy(self.choices, memo))
        memo[id(self)] = copied
        return copied

    def __reduce__(self) -> tuple[type["ChoiceField"], tuple[str, list[Any] | tuple[Any, ...] | type[Enum]]]:
        return (type(self), (self.name, self.choices))


class FilterConfig(TypedDict):
    """Configuration for generated framework filter dependencies.

    All keys are optional. A filter dependency is created only for each enabled
    key. Field names are SQL-facing allowlist values; generated query parameter
    names and order-by aliases remain API-facing.
    """

    id_filter: NotRequired[type[UUID | int | str]]
    """Type of ID filter to enable. When set, creates an ``ids`` collection filter."""
    id_field: NotRequired[str]
    """SQL-facing field name for ID filtering. Defaults to ``"id"``."""
    sort_field: NotRequired[SortField]
    """Allowed SQL-facing field or fields for ``orderBy`` sorting."""
    sort_field_aliases: NotRequired[dict[str, str]]
    """Additional API-facing ``orderBy`` aliases mapped to configured ``sort_field`` values."""
    sort_field_camelize: NotRequired[bool]
    """Whether to accept camel-case aliases for configured sort fields. Defaults to ``True``."""
    sort_order: NotRequired[SortOrder]
    """Default sort order. Defaults to ``"desc"``."""
    pagination_type: NotRequired[Literal["limit_offset", "cursor"]]
    """Pagination strategy to enable: ``"limit_offset"`` or ``"cursor"``."""
    pagination_cursor_keys: NotRequired[CursorKeys]
    """Field names, (field, direction) pairs, or CursorKey values. The last key must be unique per row."""
    pagination_cursor_secret: NotRequired[str | bytes]
    """Secret enabling HMAC-SHA256 signed cursors."""
    pagination_cursor_ttl: NotRequired[int | float | dt.timedelta]
    """Cursor expiration window in seconds or timedelta."""
    pagination_cursor_encrypted: NotRequired[bool]
    """Encrypt cursor payloads at rest when a cursor secret is configured."""
    pagination_size: NotRequired[int]
    """Default page size for limit/offset or cursor pagination."""
    pagination_max_size: NotRequired[int]
    """Largest page size a client may request. Defaults to ``1000``."""
    search: NotRequired[str | set[str] | list[str]]
    """SQL-facing field or fields to search. Strings may be comma-separated."""
    search_escape_wildcards: NotRequired[bool]
    """Escape %, _, and the escape character in search input so they match literally. Defaults to True."""
    search_ignore_case: NotRequired[bool]
    """Whether search filtering is case-insensitive. Defaults to ``False``."""
    created_at: NotRequired[bool]
    """Whether to enable ``created_at`` before/after range filtering."""
    updated_at: NotRequired[bool]
    """Whether to enable ``updated_at`` before/after range filtering."""
    not_in_fields: NotRequired[FieldNameType | set[FieldNameType] | list[str | FieldNameType]]
    """Field or fields that support ``NOT IN`` collection filtering."""
    in_fields: NotRequired[FieldNameType | set[FieldNameType] | list[str | FieldNameType]]
    """Field or fields that support ``IN`` collection filtering."""
    null_fields: NotRequired[str | set[str] | list[str]]
    """Field or fields that support ``IS NULL`` filtering."""
    not_null_fields: NotRequired[str | set[str] | list[str]]
    """Field or fields that support ``IS NOT NULL`` filtering."""
    boolean_fields: NotRequired[str | set[str] | list[str]]
    """Field or fields that support boolean filtering."""
    choice_fields: NotRequired[ChoiceField | set[ChoiceField] | list[str | ChoiceField]]
    """Field or fields that support choices filtering."""


class SortFieldResolution(NamedTuple):
    """Normalized sort field allowlist and inbound alias lookup table."""

    default_field: str
    default_query_value: str
    allowed_fields: frozenset[str]
    inbound_aliases: dict[str, str]
    field_display_names: dict[str, str]
    allowed_display_names: tuple[str, ...]

    @classmethod
    def from_config(
        cls,
        sort_field: SortField,
        sort_field_aliases: Mapping[str, str] | None = None,
        sort_field_camelize: bool = True,
    ) -> "SortFieldResolution":
        """Build a normalized sort field resolution table from filter configuration."""
        fields = cls._coerce_fields(sort_field)
        allowed_fields = frozenset(fields)
        inbound_aliases: dict[str, str] = {}
        field_display_names = {field: field for field in fields}

        for field in fields:
            cls._add_alias(inbound_aliases, alias=field, field=field)

        if sort_field_camelize:
            for field in fields:
                alias = camelize(field)
                cls._add_alias(inbound_aliases, alias=alias, field=field)
                field_display_names[field] = alias

        if sort_field_aliases:
            for alias, field in sort_field_aliases.items():
                if field not in allowed_fields:
                    msg = f"sort field alias '{alias}' targets unknown sort field '{field}'"
                    raise ValueError(msg)
                cls._add_alias(inbound_aliases, alias=alias, field=field)
                field_display_names[field] = alias

        allowed_display_names = tuple(field_display_names[field] for field in fields)
        return cls(
            default_field=fields[0],
            default_query_value=field_display_names[fields[0]],
            allowed_fields=allowed_fields,
            inbound_aliases=inbound_aliases,
            field_display_names=field_display_names,
            allowed_display_names=allowed_display_names,
        )

    def normalize(self, value: str | None) -> str | None:
        """Resolve an inbound ``orderBy`` query value to its SQL-facing field name."""
        if value is None:
            return self.default_field
        return self.inbound_aliases.get(value)

    @staticmethod
    def _coerce_fields(sort_field: SortField) -> tuple[str, ...]:
        if isinstance(sort_field, str):
            return (sort_field,)
        fields = tuple(sorted(sort_field)) if isinstance(sort_field, set) else tuple(sort_field)
        if not fields:
            msg = "sort_field must include at least one field"
            raise ValueError(msg)
        return fields

    @staticmethod
    def _add_alias(inbound_aliases: dict[str, str], *, alias: str, field: str) -> None:
        existing_field = inbound_aliases.get(alias)
        if existing_field is None or existing_field == field:
            inbound_aliases[alias] = field
            return

        msg = f"ambiguous sort field alias '{alias}' maps to both '{existing_field}' and '{field}'"
        raise ValueError(msg)


def normalize_choice_field_types(choices: list[Any] | tuple[Any, ...] | type[Enum]) -> Any:
    """Normalize choices into a generic type hint (Literal or Enum)."""
    if isclass(choices) and issubclass(choices, Enum):
        return choices
    return cast("Any", typing.Literal).__getitem__(tuple(choices))


def has_filter_config(config: FilterConfig) -> bool:
    """Return whether any filter dependency key is enabled in ``config``."""
    for key in FILTER_CONFIG_KEYS:
        value = config.get(key)
        if value is not None and value is not False and value != []:
            return True
    return False


def make_hashable(value: Any) -> HashableType:
    """Convert a value into a hashable type for dependency caching."""
    if isinstance(value, dict):
        items: list[tuple[str, HashableType]] = []
        for k in sorted(value.keys(), key=str):
            v = value[k]
            items.append((str(k), make_hashable(v)))
        return tuple(items)
    if isinstance(value, list):
        return tuple(make_hashable(item) for item in value)
    if isinstance(value, set):
        hashable_items = [make_hashable(item) for item in value]
        filtered_items = [item for item in hashable_items if item is not None]
        return tuple(sorted(filtered_items, key=str))
    if isinstance(value, ChoiceField):
        choices = value.choices
        if isclass(choices) and issubclass(choices, Enum):
            choices_key: HashableType = (
                "__enum__",
                choices.__module__,
                choices.__qualname__,
                tuple((member.name, make_hashable(member.value)) for member in choices),
            )
        else:
            choices_key = make_hashable(choices)
        return ("__choice_field__", value.name, choices_key)
    if isinstance(value, tuple):
        return tuple(make_hashable(item) for item in value)
    if isinstance(value, dt.timedelta):
        return ("__timedelta__", value.days, value.seconds, value.microseconds)
    if isinstance(value, (str, bytes, int, float, bool, type(None))):
        return value
    return str(value)


def resolve_filter_cache_key(
    config: FilterConfig, dep_defaults: DependencyDefaults | None = None
) -> tuple[int, str | None]:
    """Compute the dependency cache key and resolved env cursor secret for ``config``."""
    needs_env_secret = config.get("pagination_type") == "cursor" and config.get("pagination_cursor_secret") is None
    env_secret = resolve_env_pagination_cursor_secret() if needs_env_secret else None
    defaults_key = _dep_defaults_cache_key(dep_defaults)
    if needs_env_secret:
        return hash((make_hashable(config), defaults_key, env_secret)), env_secret
    return hash((make_hashable(config), defaults_key)), env_secret


def empty_filter_list() -> list[FilterTypes]:
    """Return an empty filter list when no filters are configured."""
    return []


def collection_value_annotation(collection_type: type[Any], value_type: type[Any]) -> Any:
    """Build an optional collection generic type annotation."""
    return GenericAlias(collection_type, (value_type,)) | None


def query_parameter_annotation(value_annotation: Any, query: Any) -> Any:
    """Wrap a parameter value annotation with framework query metadata."""
    return Annotated[value_annotation, query]


def memoize_deepcopy(original: Any, copied: ProviderT, memo: dict[int, Any]) -> ProviderT:
    """Register ``copied`` in ``memo`` and preserve ``__signature__`` if present."""
    memo[id(original)] = copied
    if hasattr(original, "__signature__"):
        setattr(copied, "__signature__", original.__signature__)
    return copied


def set_provider_metadata(
    provider: Any, signature: inspect.Signature, annotations: dict[str, Any]
) -> Callable[..., Any]:
    """Attach ``__signature__`` and ``__annotations__`` onto a provider callable."""
    provider.__signature__ = signature
    provider.__annotations__ = annotations
    return cast("Callable[..., Any]", provider)


def aggregate_filter_provider(**kwargs: Any) -> list[FilterTypes]:
    """Collect active filter objects from resolved per-filter dependency values."""
    filters: list[FilterTypes] = []
    append = filters.append
    for filter_value in kwargs.values():
        if filter_value is None:
            continue
        value_type = type(filter_value)
        if value_type is list or isinstance(filter_value, list):
            filters.extend(filter_value)
        elif value_type is SearchFilter:
            if filter_value.value is not None:
                append(filter_value)
        elif value_type is OrderByFilter:
            if filter_value.field_name is not None:
                append(filter_value)
        elif value_type is BeforeAfterFilter:
            if filter_value.before is not None or filter_value.after is not None:
                append(filter_value)
        elif value_type is InCollectionFilter or value_type is NotInCollectionFilter:
            if filter_value.values is not None:
                append(filter_value)
        elif (
            (isinstance(filter_value, SearchFilter) and filter_value.value is None)
            or (isinstance(filter_value, OrderByFilter) and filter_value.field_name is None)
            or (
                isinstance(filter_value, BeforeAfterFilter)
                and filter_value.before is None
                and filter_value.after is None
            )
            or (isinstance(filter_value, (InCollectionFilter, NotInCollectionFilter)) and filter_value.values is None)
        ):
            continue
        else:
            append(filter_value)
    return filters


def make_aggregate_filter_provider(
    parameters: list[inspect.Parameter], annotations: dict[str, Any]
) -> Callable[..., list[FilterTypes]]:
    """Build a signature-bound aggregate filter dependency callable."""
    aggregate_annotations = dict(annotations)
    aggregate_annotations["return"] = list[FilterTypes]
    return set_provider_metadata(
        partial(aggregate_filter_provider),
        inspect.Signature(parameters=parameters, return_annotation=list[FilterTypes]),
        aggregate_annotations,
    )


def resolve_sort_field_aliases(
    sort_field: SortField, sort_field_aliases: Mapping[str, str] | None = None, sort_field_camelize: bool = True
) -> SortFieldResolution:
    """Resolve sort field allowlists and inbound query aliases."""
    return SortFieldResolution.from_config(
        sort_field, sort_field_aliases=sort_field_aliases, sort_field_camelize=sort_field_camelize
    )


def validate_pagination_bounds(default_page_size: int, max_page_size: int) -> None:
    """Validate default and maximum page size bounds."""
    if max_page_size < 1:
        msg = "pagination_max_size must be at least 1"
        raise ImproperConfigurationError(msg)
    if default_page_size > max_page_size:
        msg = "pagination_size must not exceed pagination_max_size"
        raise ImproperConfigurationError(msg)


def validate_cursor_keys(config: FilterConfig) -> CursorKeys:
    """Return configured cursor keys or raise when cursor pagination omits them."""
    pagination_cursor_keys = config.get("pagination_cursor_keys")
    if not pagination_cursor_keys:
        msg = "pagination_type='cursor' requires a non-empty 'pagination_cursor_keys' value"
        raise ImproperConfigurationError(msg)
    return pagination_cursor_keys


def prepare_order_by_metadata(
    sort_field: SortField, config: FilterConfig
) -> tuple[dict[str, str] | None, bool, SortFieldResolution, SortOrder, str]:
    """Normalize shared order-by settings and display strings for filter providers."""
    sort_field_aliases = config.get("sort_field_aliases")
    sort_field_camelize = config.get("sort_field_camelize", True)
    sort_resolution = resolve_sort_field_aliases(
        sort_field, sort_field_aliases=sort_field_aliases, sort_field_camelize=sort_field_camelize
    )
    sort_order_default: SortOrder = config.get("sort_order", "desc")
    allowed_field_names = ", ".join(sort_resolution.allowed_display_names)
    return sort_field_aliases, sort_field_camelize, sort_resolution, sort_order_default, allowed_field_names


def build_limit_offset_filter(current_page: int, page_size: int | None, default_page_size: int) -> LimitOffsetFilter:
    """Build a ``LimitOffsetFilter`` from 1-based page number and size."""
    resolved_page_size = page_size if page_size is not None else default_page_size
    return LimitOffsetFilter(limit=resolved_page_size, offset=resolved_page_size * (current_page - 1))


def parse_iso_datetime(value: Any, alias: str) -> dt.datetime | None:
    """Parse an optional ISO-8601 datetime string or pass through a datetime."""
    if value is None:
        return None
    if isinstance(value, dt.datetime):
        return value
    try:
        return dt.datetime.fromisoformat(value)
    except (ValueError, TypeError, AttributeError) as exc:
        msg = f"Invalid date format for {alias}"
        raise ValueError(msg) from exc


@overload
def build_before_after_filter(
    field_name: str, before: dt.datetime | None, after: dt.datetime | None, *, allow_empty: Literal[True]
) -> BeforeAfterFilter: ...


@overload
def build_before_after_filter(
    field_name: str, before: dt.datetime | None, after: dt.datetime | None, *, allow_empty: Literal[False] = False
) -> BeforeAfterFilter | None: ...


def build_before_after_filter(
    field_name: str, before: dt.datetime | None, after: dt.datetime | None, *, allow_empty: bool = False
) -> BeforeAfterFilter | None:
    """Build a ``BeforeAfterFilter`` when bounds exist or ``allow_empty`` is enabled."""
    if allow_empty or before or after:
        return BeforeAfterFilter(field_name=field_name, before=before, after=after)
    return None


def resolve_search_field_names(search_fields: str | set[str] | list[str]) -> set[Any]:
    """Normalize a search field specification into a set of field names."""
    return set(search_fields.split(",")) if isinstance(search_fields, str) else set(search_fields)


@overload
def build_search_filter(
    search_fields: str | set[str] | list[str],
    search_string: str | None,
    ignore_case: bool | None,
    ignore_case_default: bool,
    escape_wildcards_default: bool,
    *,
    allow_empty: Literal[True],
) -> SearchFilter: ...


@overload
def build_search_filter(
    search_fields: str | set[str] | list[str],
    search_string: str | None,
    ignore_case: bool | None,
    ignore_case_default: bool,
    escape_wildcards_default: bool,
    *,
    allow_empty: Literal[False] = False,
) -> SearchFilter | None: ...


def build_search_filter(
    search_fields: str | set[str] | list[str],
    search_string: str | None,
    ignore_case: bool | None,
    ignore_case_default: bool,
    escape_wildcards_default: bool,
    *,
    allow_empty: bool = False,
) -> SearchFilter | None:
    """Build a ``SearchFilter`` from search input and configured defaults."""
    if not allow_empty and not search_string:
        return None
    return SearchFilter(
        field_name=resolve_search_field_names(search_fields),
        value=search_string,
        ignore_case=ignore_case_default if ignore_case is None else ignore_case,
        escape_wildcards=escape_wildcards_default,
    )


def build_order_by_filter(
    sort_resolution: SortFieldResolution,
    sort_order_default: SortOrder,
    field_name: str | None,
    sort_order: SortOrder | None,
    *,
    allowed_field_names: str,
) -> OrderByFilter:
    """Validate and build an ``OrderByFilter`` from query parameters."""
    resolved_field = sort_resolution.normalize(field_name) if field_name else sort_resolution.default_field
    if resolved_field is None:
        msg = f"Invalid orderBy field '{field_name}'. Allowed fields: {allowed_field_names}"
        raise ValueError(msg)
    return OrderByFilter(field_name=resolved_field, sort_order=sort_order or sort_order_default)


@overload
def build_id_filter(
    field_name: str, ids: list[Any] | None, *, allow_empty: Literal[True]
) -> InCollectionFilter[Any]: ...


@overload
def build_id_filter(
    field_name: str, ids: list[Any] | None, *, allow_empty: Literal[False] = False
) -> InCollectionFilter[Any] | None: ...


def build_id_filter(
    field_name: str, ids: list[Any] | None, *, allow_empty: bool = False
) -> InCollectionFilter[Any] | None:
    """Build an ``InCollectionFilter`` for IDs."""
    if allow_empty or ids:
        return InCollectionFilter(field_name=field_name, values=ids)
    return None


def build_collection_filter(filter_cls: Any, type_hint: type[Any], field_name: str, values: Any) -> Any:
    """Build an ``IN`` or ``NOT IN`` collection filter when values are provided."""
    return filter_cls[type_hint](field_name=field_name, values=values) if values else None


def build_null_filter(filter_cls: type[Any], field_name: str, value: Any) -> Any:
    """Build a ``NullFilter`` or ``NotNullFilter`` when truthy."""
    return filter_cls(field_name=field_name) if value else None


def build_boolean_filter(field_name: str, value: bool | None) -> BooleanFilter | None:
    """Build a ``BooleanFilter`` when a boolean value is provided."""
    if value is None:
        return None
    return BooleanFilter(field_name=field_name, value=value)


def build_choices_filter(field_name: str, values: Any) -> ChoicesFilter[Any] | None:
    """Build a ``ChoicesFilter`` when values are provided."""
    if not values:
        return None
    return ChoicesFilter[Any](field_name=field_name, values=values)


def normalize_collection_fields(
    fields: FieldNameType | set[FieldNameType] | list[str | FieldNameType],
) -> tuple[FieldNameType, ...]:
    """Normalize ``in_fields`` / ``not_in_fields`` config entries to ``FieldNameType`` items."""
    raw_fields = (fields,) if isinstance(fields, (str, FieldNameType)) else fields
    return tuple(
        FieldNameType(name=field_def, type_hint=str) if isinstance(field_def, str) else field_def
        for field_def in raw_fields
    )


def normalize_field_names(fields: str | set[str] | list[str]) -> tuple[str, ...]:
    """Normalize single or iterable field name config entries to a tuple of strings."""
    if isinstance(fields, str):
        return (fields,)
    return tuple(fields)


def normalize_choice_fields(
    fields: ChoiceField | set[ChoiceField] | list[str | ChoiceField],
) -> tuple[ChoiceField, ...]:
    """Normalize ``choice_fields`` config entries to ``ChoiceField`` instances."""
    raw_fields = (fields,) if isinstance(fields, (str, ChoiceField)) else fields
    return tuple(
        ChoiceField(name=choice_def, choices=[]) if isinstance(choice_def, str) else choice_def
        for choice_def in raw_fields
    )


@lru_cache(maxsize=256)
def derive_route_cursor_key(secret: str | bytes, context_identity: str) -> bytes:
    """Derive a route-scoped HMAC-SHA256 key for cursor signing/encryption."""
    secret_bytes = secret if isinstance(secret, bytes) else secret.encode("utf-8")
    return hmac.new(secret_bytes, context_identity.encode("utf-8"), hashlib.sha256).digest()


def resolve_cursor_route_identity(request: Any, *, default_identity: str, use_route_object: bool = False) -> str:
    """Resolve a stable route identity string from an ASGI request."""
    if request is None:
        return default_identity
    scope = getattr(request, "scope", None)
    if isinstance(scope, Mapping):
        root_path = str(scope.get("root_path") or "")
        if use_route_object:
            route = scope.get("route")
            route_path = getattr(route, "path", None) or scope.get("path") or ""
        else:
            route_path = scope.get("path_template") or scope.get("path") or ""
        return f"{root_path}{route_path}" or default_identity
    url = getattr(request, "url", None)
    path = getattr(url, "path", None)
    return str(path or default_identity)


def resolve_effective_cursor_keys(
    pagination_cursor_keys: tuple[CursorKey, ...],
    sort_resolution: SortFieldResolution | None,
    sort_order_default: SortOrder,
    field_name: str | None,
    sort_order: SortOrder | None,
    *,
    allowed_field_names: str,
) -> tuple[CursorKey, ...]:
    """Resolve effective cursor key ordering with optional dynamic ``orderBy`` override."""
    if sort_resolution is None:
        return pagination_cursor_keys
    resolved_field = sort_resolution.normalize(field_name or sort_resolution.default_query_value)
    if resolved_field is None:
        msg = f"Invalid orderBy field '{field_name}'. Allowed fields: {allowed_field_names}"
        raise ValueError(msg)
    existing = next((key for key in pagination_cursor_keys if key.field_name == resolved_field), None)
    leading = CursorKey(
        resolved_field,
        sort_order or sort_order_default,
        nulls=existing.nulls if existing else None,
        result_name=existing.result_name if existing else None,
    )
    return (leading, *(key for key in pagination_cursor_keys if key.field_name != resolved_field))


async def resolve_cursor_settings(
    *,
    secret: str | bytes | None,
    ttl: float | dt.timedelta | None,
    encrypted: bool | None,
    env_secret: str | None,
    plugin: Any,
    request: Any,
    default_identity: str,
    use_route_object: bool = False,
) -> tuple[bytes, float | dt.timedelta | None, bool]:
    """Resolve derived cursor key, TTL, and encryption settings across route, plugin, and env."""
    if secret is not None:
        resolved_secret: str | bytes | None = secret
    elif plugin is not None and plugin.pagination_cursor_secret is not None:
        resolved_secret = plugin.pagination_cursor_secret
    else:
        resolved_secret = env_secret

    resolved_ttl = ttl if ttl is not None else (plugin.pagination_cursor_ttl if plugin is not None else None)
    plugin_encrypted = plugin.pagination_cursor_encrypted if plugin is not None else None
    resolved_encrypted = bool(
        encrypted if encrypted is not None else (plugin_encrypted if plugin_encrypted is not None else False)
    )

    if resolved_secret is None:
        raise ImproperConfigurationError(CURSOR_KEY_REQUIRED_MESSAGE)
    tenant_identity = await resolve_cursor_tenant_identity(plugin._tenant_configs() if plugin is not None else ())
    route_identity = resolve_cursor_route_identity(
        request, default_identity=default_identity, use_route_object=use_route_object
    )
    derived_secret = derive_route_cursor_key(resolved_secret, route_identity + tenant_identity)
    return derived_secret, resolved_ttl, resolved_encrypted


def _dep_defaults_cache_key(dep_defaults: DependencyDefaults | None) -> HashableType:
    """Serialize dependency default settings into a stable hashable tuple."""
    if dep_defaults is None:
        return None
    return tuple(
        (attr, make_hashable(getattr(dep_defaults, attr)))
        for attr in (
            "ID_FILTER_DEPENDENCY_KEY",
            "CREATED_FILTER_DEPENDENCY_KEY",
            "UPDATED_FILTER_DEPENDENCY_KEY",
            "LIMIT_OFFSET_FILTER_DEPENDENCY_KEY",
            "ORDER_BY_FILTER_DEPENDENCY_KEY",
            "SEARCH_FILTER_DEPENDENCY_KEY",
            "CURSOR_FILTER_DEPENDENCY_KEY",
            "FILTERS_DEPENDENCY_KEY",
            "DEFAULT_PAGINATION_SIZE",
            "DEFAULT_PAGINATION_MAX_SIZE",
        )
        if hasattr(dep_defaults, attr)
    )
