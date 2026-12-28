"""Parameter processing pipeline orchestrator."""

from collections.abc import Callable, Mapping, Sequence
from datetime import date, datetime, time
from decimal import Decimal
from typing import Any, Final, TypeAlias, cast, final

from mypy_extensions import mypyc_attr

from sqlspec.core.parameters._converter import (
    ParameterConverter,
    _extract_dict_row_tuple,
    _extract_dict_rows_fast,
    _named_parameter_names,
    _parameter_lookup_key,
    ambiguous_index_message,
    ambiguous_index_placeholder,
)
from sqlspec.core.parameters._types import (
    _EXPANDING_POSITIONAL_STYLES,
    _NAMED_STYLES,
    ConvertedParameters,
    ParameterInfo,
    ParameterPayload,
    ParameterProcessingResult,
    ParameterProfile,
    ParameterStyle,
    ParameterStyleConfig,
    TypedParameter,
    _CoercionMap,
    _compute_index_order,
    wrap_with_type,
)
from sqlspec.core.parameters._validator import ParameterValidator, unescape_qmark_operator
from sqlspec.exceptions import SQLSpecError
from sqlspec.utils.dispatch import _NO_MATCH, TypeDispatcher

try:
    from librt.threading import Lock as _Lock
except ImportError:
    from threading import Lock as _Lock  # type: ignore[assignment]

__all__ = (
    "ParameterProcessor",
    "apply_type_coercion",
    "clear_rebind_processor_cache",
    "clear_type_coercion_caches",
    "get_rebind_processor",
    "structural_fingerprint",
    "type_coercion_dispatcher",
    "type_coercion_fallbacks",
    "value_fingerprint",
)

TypeCoercionFallback = tuple[type, Callable[[Any], Any]]
_MruEntry: TypeAlias = tuple[
    str, str | None, bool, bool, bool, ParameterStyleConfig, int, str, str, Any, ParameterProcessingResult
]

_DOLLAR_PARSE_STYLES: "frozenset[ParameterStyle]" = frozenset({ParameterStyle.NUMERIC, ParameterStyle.NAMED_DOLLAR})
_FALLBACK_CACHE_MAX_SIZE: Final[int] = 256
_REBIND_PROCESSOR_CACHE_MAX_SIZE: Final[int] = 256
_MANY_MIN_ROWS: Final[int] = 2
_SEQ_PAIR_LEN: Final[int] = 2
_SEQ_TRIPLE_LEN: Final[int] = 3
_NONE_TYPE: Final[type] = type(None)
_ALL_SCALAR_PASSTHROUGH: Final[frozenset[type]] = frozenset((str, int, float, _NONE_TYPE))
_WRAPPABLE_TYPES: Final[tuple[type, ...]] = (bool, Decimal, datetime, date, time, bytes)

_GLOBAL_CACHE_LOCK: Final = _Lock()
_REBIND_PROCESSORS: dict[tuple[int, int], tuple[Any, Any, "ParameterProcessor"]] = {}
_TYPE_COERCION_DISPATCHERS: dict[tuple[TypeCoercionFallback, ...], TypeDispatcher[Callable[[Any], Any]]] = {}
_TYPE_COERCION_DISPATCHERS_BY_ID: dict[
    int, tuple[tuple[TypeCoercionFallback, ...], TypeDispatcher[Callable[[Any], Any]]]
] = {}
_TYPE_COERCION_PASSTHROUGH: dict[int, tuple[TypeDispatcher[Callable[[Any], Any]], frozenset[type]]] = {}
_TYPE_COERCION_FALLBACKS_CACHE: dict[tuple[TypeCoercionFallback, ...], tuple[TypeCoercionFallback, ...]] = {}


def structural_fingerprint(parameters: "ParameterPayload", is_many: bool = False) -> Any:
    """Return a structural fingerprint for caching parameter payloads.

    Returns a hashable tuple representing the structure (keys, types, count).
    Avoids string formatting for performance.

    Note: Uses Python 3.7+ dict insertion order instead of sorted() for determinism.
    This means fingerprints depend on the order keys were inserted, which is typically
    consistent within a single codebase.
    """
    if parameters is None:
        return None

    param_type = type(parameters)

    if param_type is dict:
        dict_params = cast("dict[str, Any]", parameters)
        if not dict_params:
            return ("dict",)
        keys = tuple(dict_params.keys())
        type_sig = tuple([type(v) for v in dict_params.values()])
        return ("dict", keys, type_sig)

    if param_type is list or param_type is tuple:
        seq_params = cast("Sequence[Any]", parameters)
        seq_len = len(seq_params)
        if seq_len == 0:
            return ("seq",)

        if seq_len == 1:
            return ("seq", (type(seq_params[0]),))

        if is_many:
            return _fingerprint_execute_many(seq_params)

        if seq_len == _SEQ_PAIR_LEN:
            return ("seq", (type(seq_params[0]), type(seq_params[1])))

        if seq_len == _SEQ_TRIPLE_LEN:
            return ("seq", (type(seq_params[0]), type(seq_params[1]), type(seq_params[2])))

        type_sig = tuple([type(v) for v in seq_params])
        return ("seq", type_sig)

    if isinstance(parameters, Mapping):
        if not parameters:
            return ("dict",)
        keys = tuple(parameters.keys())
        type_sig = tuple([type(v) for v in parameters.values()])
        return ("dict", keys, type_sig)

    if isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes, bytearray)):
        seq_len = len(parameters)
        if seq_len == 0:
            return ("seq",)

        if seq_len == 1:
            return ("seq", (type(parameters[0]),))

        if is_many:
            return _fingerprint_execute_many(parameters)

        if seq_len == _SEQ_PAIR_LEN:
            return ("seq", (type(parameters[0]), type(parameters[1])))

        if seq_len == _SEQ_TRIPLE_LEN:
            return ("seq", (type(parameters[0]), type(parameters[1]), type(parameters[2])))

        type_sig = tuple([type(v) for v in parameters])
        return ("seq", type_sig)

    return ("scalar", param_type)


def value_fingerprint(parameters: "ParameterPayload") -> Any:
    """Return a value-based fingerprint for parameter payloads.

    Unlike structural_fingerprint, this includes actual parameter VALUES in the hash.
    Used for static script compilation where SQL has values embedded directly.

    Args:
        parameters: Original parameter payload supplied by the caller.

    Returns:
        Hashable representation including parameter values.
    """
    if parameters is None:
        return None

    return ("values", repr(parameters))


@final
@mypyc_attr(allow_interpreted_subclasses=False)
class ParameterProcessor:
    """Parameter processing engine coordinating conversion phases."""

    __slots__ = (
        "_cache",
        "_cache_hits",
        "_cache_max_size",
        "_cache_misses",
        "_converter",
        "_last_entry",
        "_lock",
        "_validator",
    )

    DEFAULT_CACHE_SIZE = 1000

    def __init__(
        self,
        *,
        converter: "ParameterConverter | None" = None,
        validator: "ParameterValidator | None" = None,
        cache_max_size: int | None = None,
        validator_cache_max_size: int | None = None,
    ) -> None:
        self._cache: dict[Any, ParameterProcessingResult] = {}
        self._last_entry: _MruEntry | None = None
        self._lock = _Lock()
        if cache_max_size is None:
            cache_max_size = self.DEFAULT_CACHE_SIZE
        self._cache_max_size = max(cache_max_size, 0)
        self._cache_hits = 0
        self._cache_misses = 0
        if converter is None:
            if validator is None:
                validator_cache = validator_cache_max_size
                if validator_cache is None:
                    validator_cache = self._cache_max_size
                validator = ParameterValidator(cache_max_size=validator_cache)
            self._validator = validator
            self._converter = ParameterConverter(self._validator)
        else:
            self._converter = converter
            if validator is None:
                self._validator = converter.validator
            else:
                self._validator = validator
                self._converter.validator = validator
            if validator_cache_max_size is not None and isinstance(self._validator, ParameterValidator):
                self._validator.set_cache_max_size(validator_cache_max_size)

    def __reduce__(
        self,
    ) -> "tuple[Callable[[ParameterConverter | None, ParameterValidator | None, int], ParameterProcessor], tuple[ParameterConverter, ParameterValidator, int]]":
        """Reconstruct a fresh processor with an unlocked cache when pickled or copied."""
        return (_restore_parameter_processor, (self._converter, self._validator, self._cache_max_size))

    def clear_cache(self) -> None:
        """Clear cached processing results and reset stats."""
        with self._lock:
            self._cache.clear()
            self._last_entry = None
            self._cache_hits = 0
            self._cache_misses = 0
        if isinstance(self._validator, ParameterValidator):
            self._validator.clear_cache()

    def cache_stats(self) -> "dict[str, int]":
        """Return cache statistics for parameter processing."""
        stats = {
            "hits": self._cache_hits,
            "misses": self._cache_misses,
            "size": len(self._cache),
            "max_size": self._cache_max_size,
        }
        if isinstance(self._validator, ParameterValidator):
            validator_stats = self._validator.cache_stats()
            stats["validator_hits"] = validator_stats["hits"]
            stats["validator_misses"] = validator_stats["misses"]
            stats["validator_size"] = validator_stats["size"]
            stats["validator_max_size"] = validator_stats["max_size"]
        else:
            stats["validator_hits"] = 0
            stats["validator_misses"] = 0
            stats["validator_size"] = 0
            stats["validator_max_size"] = 0
        return stats

    def process(
        self,
        sql: str,
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        dialect: str | None = None,
        is_many: bool = False,
        wrap_types: bool = True,
        param_fingerprint: Any | None = None,
    ) -> "ParameterProcessingResult":
        return self._process_internal(
            sql, parameters, config, dialect, is_many, wrap_types, True, None, param_fingerprint
        )

    def process_for_execution(
        self,
        sql: str,
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        dialect: str | None = None,
        is_many: bool = False,
        wrap_types: bool = True,
        parsed_expression: Any = None,
        param_fingerprint: Any | None = None,
    ) -> "ParameterProcessingResult":
        """Process parameters for execution without parse normalization.

        Args:
            sql: SQL string to process.
            parameters: Parameter payload.
            config: Parameter style configuration.
            dialect: Optional SQL dialect.
            is_many: Whether this is execute_many.
            wrap_types: Whether to wrap parameters with type metadata.
            parsed_expression: Pre-parsed SQLGlot expression to preserve through pipeline.
            param_fingerprint: Pre-computed parameter fingerprint for cache key.

        Returns:
            ParameterProcessingResult with execution SQL and parameters.
        """
        return self._process_internal(
            sql, parameters, config, dialect, is_many, wrap_types, False, parsed_expression, param_fingerprint
        )

    def transform_cached_parameters(
        self,
        parameters: "ParameterPayload",
        cached_profile: "ParameterProfile",
        config: "ParameterStyleConfig",
        *,
        input_named_parameters: "tuple[str, ...]",
        is_many: bool,
        apply_wrap_types: bool,
        needs_coercion: bool = True,
        precomputed_index_order: "tuple[int, ...] | None" = None,
    ) -> "ConvertedParameters":
        """Apply parameter transformations for a cache hit.

        Uses cached metadata to efficiently transform parameters without re-parsing SQL.
        This ensures new parameter values undergo the same transformations as the original
        cached request (type wrapping, coercion, named-to-positional mapping).

        Args:
            parameters: New parameter payload to transform.
            cached_profile: Cached ParameterProfile with execution parameter metadata.
            config: Parameter style configuration.
            input_named_parameters: Cached input named parameter order.
            is_many: Whether this is execute_many.
            apply_wrap_types: Whether to wrap parameters with type metadata.
            needs_coercion: Whether coercion must run when ``config.type_coercion_map`` is active.
            precomputed_index_order: Optional precomputed 0-based positional slot order.

        Returns:
            Transformed parameters matching the cached SQL's placeholder format.
        """
        if parameters is None:
            return None

        processed = parameters

        if processed:
            has_coercion_map = bool(config.type_coercion_map)
            if apply_wrap_types and has_coercion_map:
                if needs_coercion or TypedParameter in config.type_coercion_map:
                    processed, _, _ = self._wrap_and_coerce_parameters(processed, config, is_many, track_wrap=False)
                elif not is_many and type(processed) is tuple:
                    processed = list(processed)
            elif apply_wrap_types:
                processed = self._wrap_parameter_types(processed, is_many=is_many)
            elif has_coercion_map:
                if needs_coercion:
                    processed, _ = self._coerce_with_config(processed, config, is_many)
                elif not is_many and type(processed) is tuple:
                    processed = list(processed)

        if processed:
            has_positional = cached_profile._has_positional_style
            if not input_named_parameters and has_positional:
                processed_type = type(processed)
                if not is_many and (processed_type is tuple or processed_type is list):
                    return processed
                return self._mapping_rows_to_positional(processed, is_many, cached_profile.parameters)
            is_exact_dict = type(processed) is dict
            all_occurrence_keyed = cached_profile._all_occurrence_keyed or cached_profile.styles == (
                ParameterStyle.POSITIONAL_COLON.value,
            )
            index_order: tuple[int, ...]
            if is_exact_dict or not input_named_parameters:
                index_order = ()
            elif precomputed_index_order is not None:
                index_order = precomputed_index_order
            elif input_named_parameters == cached_profile.named_parameters:
                index_order = cached_profile._index_order or (
                    cached_profile._slot_indexes if all_occurrence_keyed else ()
                )
            else:
                index_order = _compute_index_order(input_named_parameters, all_occurrence_keyed)
            if input_named_parameters and has_positional:
                expands_indexes = (
                    bool(index_order) and len(index_order) == cached_profile.total_count and all_occurrence_keyed
                )
                processed = self._map_named_to_positional(
                    processed,
                    input_named_parameters,
                    is_many,
                    strict=config.strict_named_parameters,
                    index_order=index_order if expands_indexes else (),
                    cached_param_info=cached_profile.parameters,
                    ordinal_by_name=cached_profile._ordinal_by_name,
                )
            elif cached_profile._has_named_style:
                processed = self._map_positional_to_named(processed, cached_profile, is_many, index_order)

        return processed

    def _materialize_cache_hit(
        self,
        cached_result: "ParameterProcessingResult",
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        is_many: bool,
    ) -> "ParameterProcessingResult":
        """Build a processing result from a warm MRU or LRU cache hit."""
        self._cache_hits += 1
        if config.needs_static_script_compilation:
            return ParameterProcessingResult(
                cached_result.sql,
                None,
                cached_result.parameter_profile,
                sqlglot_sql=cached_result.sqlglot_sql,
                parsed_expression=cached_result.parsed_expression,
                input_named_parameters=cached_result.input_named_parameters,
                applied_wrap_types=cached_result.applied_wrap_types,
                needs_coercion=cached_result.needs_coercion,
                coercion_version=cached_result._coercion_version,
                index_order=cached_result._index_order,
            )
        type_coercion_map = config.type_coercion_map
        map_version = type_coercion_map._version if type(type_coercion_map) is _CoercionMap else 0
        skip_coercion = (
            not cached_result.needs_coercion
            and not is_many
            and (
                not type_coercion_map
                or (
                    map_version != 0
                    and cached_result._coercion_version == map_version
                    and config._coercion_version == map_version
                    and config._coercion_dispatcher is not None
                )
            )
        )
        transformed_params = self.transform_cached_parameters(
            parameters,
            cached_result.parameter_profile,
            config,
            input_named_parameters=cached_result.input_named_parameters,
            is_many=is_many,
            apply_wrap_types=cached_result.applied_wrap_types,
            needs_coercion=not skip_coercion,
            precomputed_index_order=cached_result._index_order,
        )
        final_sql = cached_result.sql
        if config.output_transformer:
            final_sql, transformed_params = config.output_transformer(final_sql, transformed_params)
        return ParameterProcessingResult(
            final_sql,
            transformed_params,
            cached_result.parameter_profile,
            sqlglot_sql=cached_result.sqlglot_sql,
            parsed_expression=cached_result.parsed_expression,
            input_named_parameters=cached_result.input_named_parameters,
            applied_wrap_types=cached_result.applied_wrap_types,
            placeholder_only=cached_result.placeholder_only and not config.output_transformer,
            needs_coercion=cached_result.needs_coercion,
            coercion_version=cached_result._coercion_version,
            index_order=cached_result._index_order,
        )

    def _process_cache_miss(
        self,
        sql: str,
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        dialect: str | None,
        is_many: bool,
        wrap_types: bool,
        normalize_for_parsing: bool,
        parsed_expression: Any,
        cache_key: "tuple[Any, ...] | None",
        mru_meta: "tuple[str, str | None, bool, bool, bool, ParameterStyleConfig, int, str, str, Any] | None",
    ) -> "ParameterProcessingResult":
        """Execute full extraction, conversion, wrapping, and coercion on a cache miss."""
        param_info = self._validator.extract_parameters(sql, dialect=dialect)
        original_styles, has_named_style, has_non_named_style = self._collect_style_summary(param_info)
        needs_execution_conversion = self._needs_placeholder_conversion(
            param_info, config, current_styles=original_styles
        )

        if len(original_styles) > 1 and self._is_sequence_payload(parameters, is_many):
            ambiguous = ambiguous_index_placeholder(param_info)
            if ambiguous is not None:
                raise SQLSpecError(ambiguous_index_message(ambiguous))
        has_qmark_escape = "??" in sql
        unescape_output = has_qmark_escape and not executes_qmark(config)

        if config.needs_static_script_compilation and param_info and not is_many:
            input_named_parameters = self._named_parameters_for_style(
                param_info, config.default_execution_parameter_style
            )
            return self._compile_static_script(
                sql,
                parameters,
                config,
                is_many,
                cache_key,
                dialect,
                input_named_parameters=input_named_parameters,
                unescape_output=unescape_output,
                mru_meta=mru_meta,
            )

        requires_mapping = self._needs_mapping_normalization(
            parameters, param_info, is_many, has_named_placeholders=has_named_style
        )
        if not requires_mapping and not needs_execution_conversion:
            requires_mapping = self._needs_named_binding(
                parameters,
                param_info,
                is_many,
                all_named=has_named_style and not has_non_named_style,
                all_non_named=has_non_named_style and not has_named_style,
            )
        if (
            not needs_execution_conversion
            and not config.type_coercion_map
            and not config.output_transformer
            and not requires_mapping
        ):
            input_named_parameters = self._named_parameters_for_style(
                param_info, config.default_execution_parameter_style
            )
            normalized_sql = (
                self._normalize_sql_for_parsing(sql, param_info, config, dialect=dialect)
                if normalize_for_parsing
                else sql
            )
            fast_sql, fast_info = sql, param_info
            if has_qmark_escape:
                normalized_sql = unescape_qmark_operator(normalized_sql, dialect=dialect)[0]
                if unescape_output:
                    fast_sql, fast_info = unescape_qmark_operator(sql, param_info, dialect=dialect)
            type_coercion_map = config.type_coercion_map
            coercion_version = type_coercion_map._version if type(type_coercion_map) is _CoercionMap else 0
            result = ParameterProcessingResult(
                fast_sql,
                parameters,
                ParameterProfile(fast_info),
                sqlglot_sql=normalized_sql,
                parsed_expression=parsed_expression,
                input_named_parameters=input_named_parameters,
                applied_wrap_types=False,
                placeholder_only=not has_qmark_escape,
                needs_coercion=False,
                coercion_version=coercion_version,
            )
            mru_entry: _MruEntry | None = (*mru_meta, result) if mru_meta is not None else None
            return self._store_cached_result(cache_key, result, mru_entry)

        processed_sql, processed_parameters = sql, parameters

        if requires_mapping:
            target_style = self._select_execution_style(original_styles, config)
            input_named_parameters = self._named_parameters_for_style(param_info, target_style)
            mapping_plan = (
                self._converter._build_conversion_plan(param_info, target_style)
                if self._converter._overrides_public_conversion
                else None
            )
            processed_sql, processed_parameters, param_info = self._converter._convert_with_metadata(
                processed_sql,
                processed_parameters,
                target_style,
                is_many,
                strict_named_parameters=config.strict_named_parameters,
                param_info=param_info,
                precomputed_plan=mapping_plan,
                dialect=dialect,
            )
            original_styles = {target_style}
            needs_execution_conversion = False
        elif needs_execution_conversion:
            target_style = self._select_execution_style(original_styles, config)
            input_named_parameters = self._named_parameters_for_style(param_info, target_style)
        else:
            input_named_parameters = self._named_parameters_for_style(
                param_info, config.default_execution_parameter_style
            )

        applied_wrap_types = False
        needs_coercion = False
        if processed_parameters:
            if config.type_coercion_map:
                if wrap_types:
                    processed_parameters, applied_wrap_types, needs_coercion = self._wrap_and_coerce_parameters(
                        processed_parameters, config, is_many, track_wrap=True
                    )
                else:
                    processed_parameters, needs_coercion = self._coerce_with_config(
                        processed_parameters, config, is_many
                    )
            elif wrap_types:
                wrapped_parameters = self._wrap_parameter_types(processed_parameters, is_many=is_many)
                if wrapped_parameters is not processed_parameters:
                    processed_parameters = wrapped_parameters
                    applied_wrap_types = True

        processed_sql, processed_parameters, converted_param_info = self._execution_placeholders(
            processed_sql,
            processed_parameters,
            config,
            param_info,
            original_styles,
            needs_execution_conversion,
            is_many,
            dialect=dialect,
        )

        if config.output_transformer:
            processed_sql, processed_parameters = config.output_transformer(processed_sql, processed_parameters)

        final_param_info = converted_param_info if converted_param_info is not None else param_info
        sqlglot_sql = (
            self._normalize_sql_for_parsing(processed_sql, final_param_info, config, dialect=dialect)
            if normalize_for_parsing
            else processed_sql
        )
        if has_qmark_escape:
            sqlglot_sql = unescape_qmark_operator(sqlglot_sql, dialect=dialect)[0]
            if unescape_output:
                processed_sql, final_param_info = unescape_qmark_operator(
                    processed_sql, final_param_info, dialect=dialect
                )
        final_profile = ParameterProfile(final_param_info)
        type_coercion_map = config.type_coercion_map
        coercion_version = type_coercion_map._version if type(type_coercion_map) is _CoercionMap else 0
        result = ParameterProcessingResult(
            processed_sql,
            processed_parameters,
            final_profile,
            sqlglot_sql=sqlglot_sql,
            parsed_expression=parsed_expression,
            input_named_parameters=input_named_parameters,
            applied_wrap_types=applied_wrap_types,
            placeholder_only=(
                not has_qmark_escape
                and not config.output_transformer
                and not self._converter._overrides_public_conversion  # pyright: ignore[reportPrivateUsage]
            ),
            needs_coercion=needs_coercion,
            coercion_version=coercion_version,
        )

        mru_entry = (*mru_meta, result) if mru_meta is not None else None
        return self._store_cached_result(cache_key, result, mru_entry)

    def _process_internal(
        self,
        sql: str,
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        dialect: str | None,
        is_many: bool,
        wrap_types: bool,
        normalize_for_parsing: bool,
        parsed_expression: Any = None,
        param_fingerprint: Any | None = None,
    ) -> "ParameterProcessingResult":
        cache_key: tuple[Any, ...] | None = None
        mru_meta: tuple[str, str | None, bool, bool, bool, ParameterStyleConfig, int, str, str, Any] | None = None
        if self._cache_max_size > 0 and not (config.needs_static_script_compilation and parameters):
            cached_result: ParameterProcessingResult | None = None
            last = self._last_entry
            if (
                last is not None
                and last[0] == sql
                and last[1] == dialect
                and last[2] == is_many
                and last[3] == wrap_types
                and last[4] == normalize_for_parsing
            ):
                config_matches = last[5] is config
                if not config_matches:
                    cached_hash = config._hash_cache
                    config_hash = cached_hash if cached_hash is not None else hash(config)
                    config_matches = (
                        last[6] == config_hash
                        and last[7] == config._default_style_value
                        and last[8] == config._default_execution_style_value
                    )
                if config_matches:
                    if param_fingerprint is not None:
                        if last[9] == param_fingerprint:
                            cached_result = last[10]
                    elif self._matches_param_shape(
                        parameters, is_many, last[9], config.needs_static_script_compilation
                    ):
                        cached_result = last[10]

            if cached_result is None:
                if param_fingerprint is not None:
                    param_shape = param_fingerprint
                elif config.needs_static_script_compilation:
                    param_shape = value_fingerprint(parameters)
                else:
                    param_shape = structural_fingerprint(parameters, is_many)
                cached_hash = config._hash_cache
                config_hash = cached_hash if cached_hash is not None else hash(config)
                input_style = config._default_style_value
                exec_style = config._default_execution_style_value
                cache_key = (
                    sql,
                    param_shape,
                    input_style,
                    exec_style,
                    dialect or "default",
                    is_many,
                    wrap_types,
                    normalize_for_parsing,
                    config_hash,
                )
                cache = self._cache
                cached_result = cache.get(cache_key)
                if cached_result is not None and len(cache) >= self._cache_max_size:
                    with self._lock:
                        if self._cache_max_size > 0 and cache.get(cache_key) is cached_result:
                            if len(cache) >= self._cache_max_size:
                                del cache[cache_key]
                                cache[cache_key] = cached_result
                            self._last_entry = (
                                sql,
                                dialect,
                                is_many,
                                wrap_types,
                                normalize_for_parsing,
                                config,
                                config_hash,
                                input_style,
                                exec_style,
                                param_shape,
                                cached_result,
                            )
                if cached_result is None:
                    mru_meta = (
                        sql,
                        dialect,
                        is_many,
                        wrap_types,
                        normalize_for_parsing,
                        config,
                        config_hash,
                        input_style,
                        exec_style,
                        param_shape,
                    )

            if cached_result is not None:
                return self._materialize_cache_hit(cached_result, parameters, config, is_many)
            self._cache_misses += 1

        return self._process_cache_miss(
            sql,
            parameters,
            config,
            dialect,
            is_many,
            wrap_types,
            normalize_for_parsing,
            parsed_expression,
            cache_key,
            mru_meta,
        )

    def _compile_static_script(
        self,
        sql: str,
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        is_many: bool,
        cache_key: Any | None,
        dialect: "str | None",
        input_named_parameters: "tuple[str, ...]",
        unescape_output: bool = False,
        mru_meta: "tuple[str, str | None, bool, bool, bool, ParameterStyleConfig, int, str, str, Any] | None" = None,
    ) -> "ParameterProcessingResult":
        coerced_params = parameters
        if config.type_coercion_map and parameters:
            coerced_params, _ = self._coerce_with_config(parameters, config, is_many)

        static_sql, static_params = self._converter.convert_placeholder_style(
            sql,
            coerced_params,
            ParameterStyle.STATIC,
            is_many,
            dialect=dialect,
            strict_named_parameters=config.strict_named_parameters,
        )
        parse_sql = unescape_qmark_operator(static_sql, dialect=dialect)[0]
        if unescape_output:
            static_sql = parse_sql
        result = ParameterProcessingResult(
            static_sql,
            static_params,
            ParameterProfile.empty(),
            sqlglot_sql=parse_sql,
            input_named_parameters=input_named_parameters,
            applied_wrap_types=False,
            needs_coercion=False,
        )
        mru_entry: _MruEntry | None = (*mru_meta, result) if mru_meta is not None else None
        return self._store_cached_result(cache_key, result, mru_entry)

    def _select_execution_style(
        self, original_styles: "set[ParameterStyle]", config: "ParameterStyleConfig"
    ) -> "ParameterStyle":
        if len(original_styles) == 1 and config.supported_execution_parameter_styles is not None:
            original_style = next(iter(original_styles))
            if original_style in config.supported_execution_parameter_styles:
                return original_style
        return config.default_execution_parameter_style or config.default_parameter_style

    def _wrap_many_parameter_types(self, parameters: "ParameterPayload") -> "ConvertedParameters":
        param_type = type(parameters)
        if param_type is list:
            many_source = cast("list[Any]", parameters)
            wrapped_rows: list[Any] | None = None
            for idx, row in enumerate(many_source):
                wrapped_row = self._wrap_parameter_types(row, is_many=False)
                if wrapped_rows is None:
                    if wrapped_row is row:
                        continue
                    wrapped_rows = many_source[:idx]
                wrapped_rows.append(wrapped_row)
            if wrapped_rows is None:
                return parameters
            return wrapped_rows
        if param_type is tuple:
            tuple_many = cast("tuple[Any, ...]", parameters)
            wrapped_rows = None
            for idx, row in enumerate(tuple_many):
                wrapped_row = self._wrap_parameter_types(row, is_many=False)
                if wrapped_rows is None:
                    if wrapped_row is row:
                        continue
                    wrapped_rows = list(tuple_many[:idx])
                wrapped_rows.append(wrapped_row)
            if wrapped_rows is None:
                return parameters
            return wrapped_rows
        if isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)):
            wrapped_rows = [self._wrap_parameter_types(row, is_many=False) for row in parameters]
            if all(wrapped is row for wrapped, row in zip(wrapped_rows, parameters, strict=False)):
                return cast("ConvertedParameters", parameters)
            return wrapped_rows
        return None

    def _wrap_parameter_types(self, parameters: "ParameterPayload", is_many: bool = False) -> "ConvertedParameters":
        if is_many:
            return self._wrap_many_parameter_types(parameters)
        param_type = type(parameters)
        if param_type is list:
            source = cast("list[Any]", parameters)
            wrapped_values: list[Any] | None = None
            for idx, value in enumerate(source):
                wrapped = wrap_with_type(value)
                if wrapped_values is None:
                    if wrapped is value:
                        continue
                    wrapped_values = source[:idx]
                wrapped_values.append(wrapped)
            if wrapped_values is None:
                return parameters
            return wrapped_values
        if param_type is tuple:
            tuple_source = cast("tuple[Any, ...]", parameters)
            wrapped_values = None
            for idx, value in enumerate(tuple_source):
                wrapped = wrap_with_type(value)
                if wrapped_values is None:
                    if wrapped is value:
                        continue
                    wrapped_values = list(tuple_source[:idx])
                wrapped_values.append(wrapped)
            if wrapped_values is None:
                return parameters
            return tuple(wrapped_values)
        if param_type is dict:
            source_mapping = cast("dict[str, Any]", parameters)
            wrapped_mapping: dict[str, Any] | None = None
            for key, value in source_mapping.items():
                wrapped = wrap_with_type(value)
                if wrapped_mapping is None:
                    if wrapped is value:
                        continue
                    wrapped_mapping = dict(source_mapping)
                wrapped_mapping[key] = wrapped
            if wrapped_mapping is None:
                return parameters
            return wrapped_mapping
        if isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)):
            wrapped_values = [wrap_with_type(value) for value in parameters]
            if all(wrapped is value for wrapped, value in zip(wrapped_values, parameters, strict=False)):
                return cast("ConvertedParameters", parameters)
            return wrapped_values
        if isinstance(parameters, Mapping):
            fallback_mapping: dict[str, Any] | None = None
            for key, value in parameters.items():
                wrapped = wrap_with_type(value)
                if fallback_mapping is None:
                    if wrapped is value:
                        continue
                    fallback_mapping = dict(parameters)
                fallback_mapping[key] = wrapped
            if fallback_mapping is None:
                return cast("ConvertedParameters", parameters)
            return fallback_mapping
        return None

    def _coerce_parameter_types(
        self,
        parameters: "ParameterPayload",
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        is_many: bool = False,
    ) -> "ConvertedParameters":
        fallback_items = type_coercion_fallbacks(type_coercion_map)
        dispatcher = type_coercion_dispatcher(fallback_items) if fallback_items else None
        coerced, _ = self._coerce_parameters_payload(parameters, type_coercion_map, fallback_items, is_many, dispatcher)
        return coerced

    def _coerce_with_config(
        self, parameters: "ParameterPayload", config: "ParameterStyleConfig", is_many: bool
    ) -> "tuple[ConvertedParameters, bool]":
        fallbacks, dispatcher = self._resolve_config_coercion(config)
        coerced, matched = self._coerce_parameters_payload(
            parameters, config.type_coercion_map, fallbacks, is_many, dispatcher
        )
        return coerced, True if is_many else matched

    def _wrap_and_coerce_parameters(
        self, parameters: "ParameterPayload", config: "ParameterStyleConfig", is_many: bool, *, track_wrap: bool = True
    ) -> "tuple[ConvertedParameters, bool, bool]":
        """Fuse type wrapping and type coercion into a single traversal."""
        type_coercion_map = config.type_coercion_map
        fallbacks, dispatcher = self._resolve_config_coercion(config)
        if TypedParameter in type_coercion_map:
            wrapped = self._wrap_parameter_types(parameters, is_many=is_many)
            applied_wrap = wrapped is not parameters
            coerced, matched = self._coerce_parameters_payload(
                wrapped, type_coercion_map, fallbacks, is_many, dispatcher
            )
            return coerced, applied_wrap, True if is_many or applied_wrap else matched

        coerced, matched, saw_wrappable = self._coerce_parameters_payload_fused(
            parameters, type_coercion_map, fallbacks, is_many, dispatcher, track_wrap=track_wrap
        )
        return coerced, saw_wrappable, True if is_many else matched

    def _store_cached_result(
        self, cache_key: Any | None, result: "ParameterProcessingResult", mru_entry: "_MruEntry | None" = None
    ) -> "ParameterProcessingResult":
        if self._cache_max_size <= 0 or cache_key is None:
            return result
        cached_entry = (
            result
            if result.parameters is None
            else ParameterProcessingResult(
                result.sql,
                None,
                result.parameter_profile,
                sqlglot_sql=result.sqlglot_sql,
                parsed_expression=result.parsed_expression,
                input_named_parameters=result.input_named_parameters,
                applied_wrap_types=result.applied_wrap_types,
                placeholder_only=result.placeholder_only,
                needs_coercion=result.needs_coercion,
                coercion_version=result._coercion_version,
                index_order=result._index_order,
            )
        )
        stored_mru: _MruEntry | None = (
            (*mru_entry[:10], cached_entry) if (mru_entry is not None and cached_entry is not result) else mru_entry
        )
        cache = self._cache
        with self._lock:
            if self._cache_max_size <= 0:
                return result
            if cache_key in cache:
                del cache[cache_key]
            elif len(cache) >= self._cache_max_size:
                oldest_key = next(iter(cache), None)
                if oldest_key is not None:
                    cache.pop(oldest_key, None)
            cache[cache_key] = cached_entry
            if stored_mru is not None:
                self._last_entry = stored_mru
        return result

    def _map_positional_to_named(
        self,
        parameters: "ConvertedParameters",
        cached_profile: "ParameterProfile",
        is_many: bool,
        index_order: "tuple[int, ...]" = (),
    ) -> "ConvertedParameters":
        """Map a positional sequence to a dict keyed by cached placeholder names."""
        cached_param_info = cached_profile.parameters
        if not cached_param_info:
            return parameters

        cached_names = cached_profile._unique_named_parameters
        if not cached_names:
            cached_names = tuple(dict.fromkeys([param.name or f"param_{param.ordinal}" for param in cached_param_info]))

        if index_order and len(cached_names) == len(index_order):
            distinct = len(set(index_order))
            max_index = max(index_order)
            if is_many and isinstance(parameters, (list, tuple)):
                return [
                    self._index_row_to_named(row, cached_names, index_order, distinct, max_index)
                    if isinstance(row, (list, tuple))
                    else row
                    for row in cast("Sequence[Any]", parameters)
                ]
            if isinstance(parameters, (list, tuple)):
                return self._index_row_to_named(parameters, cached_names, index_order, distinct, max_index)

        explicit_names = cached_profile._explicit_named_parameters
        if is_many and isinstance(parameters, (list, tuple)):
            rows = cast("Sequence[Any]", parameters)
            mapped_rows: list[Any] = []
            for row in rows:
                if type(row) is dict or (type(row) is not list and type(row) is not tuple and isinstance(row, Mapping)):
                    mapped_rows.append(self._align_cached_mapping(row, cached_param_info, explicit_names))
                    continue
                if type(row) is list or type(row) is tuple or (isinstance(row, (list, tuple))):
                    mapped_rows.append(self._sequence_row_to_named(row, cached_param_info, cached_names))
                    continue
                mapped_rows.append(row)
            return mapped_rows

        if type(parameters) is dict or (
            type(parameters) is not list and type(parameters) is not tuple and isinstance(parameters, Mapping)
        ):
            return self._align_cached_mapping(parameters, cached_param_info, explicit_names)

        if type(parameters) is list or type(parameters) is tuple or isinstance(parameters, (list, tuple)):
            return self._sequence_row_to_named(cast("Sequence[Any]", parameters), cached_param_info, cached_names)

        return parameters

    def _map_named_to_positional(
        self,
        parameters: "ConvertedParameters",
        named_order: "tuple[str, ...]",
        is_many: bool,
        strict: bool = False,
        index_order: "tuple[int, ...]" = (),
        cached_param_info: "Sequence[ParameterInfo]" = (),
        ordinal_by_name: "Mapping[str, int] | None" = None,
    ) -> "ConvertedParameters":
        """Map named parameters (dict) to positional (tuple) using cached order.

        Args:
            parameters: Current parameters (dict or sequence).
            named_order: Tuple of parameter names in placeholder order.
            is_many: Whether this is execute_many.
            strict: Whether to raise an error if required parameters are missing.
            index_order: Source sequence slots in output occurrence order.
            cached_param_info: Cached placeholder metadata aligned with SQL order.
            ordinal_by_name: Optional precomputed mapping from parameter name to first ordinal.

        Returns:
            Parameters converted to positional tuple if input was dict, else unchanged.

        Raises:
            SQLSpecError: If strict is True and required parameters are missing.
        """
        if not named_order:
            return parameters

        param_type = type(parameters)

        if is_many and (param_type is list or param_type is tuple):
            parameter_rows = cast("Sequence[Any]", parameters)
            if parameter_rows and type(parameter_rows[0]) is dict:
                fast_rows = _extract_dict_rows_fast(parameter_rows, named_order, as_tuple=True)
                if fast_rows is not None:
                    if param_type is tuple:
                        return tuple(fast_rows)
                    return fast_rows
            distinct = len(set(index_order)) if index_order else -1
            max_index = max(index_order) if index_order else -1
            updated_rows: list[Any] | None = None
            for idx, row in enumerate(parameter_rows):
                row_type = type(row)
                if row_type is dict:
                    dict_row = cast("dict[str, Any]", row)
                    try:
                        mapped_row: Any = _extract_dict_row_tuple(dict_row, named_order)
                    except KeyError:
                        if ordinal_by_name is None and cached_param_info:
                            ordinal_by_name = self._profile_ordinal_by_name(cached_param_info)
                        mapped_row = self._named_row_to_positional(dict_row, named_order, strict, ordinal_by_name)
                elif row_type is tuple or row_type is list:
                    mapped_row = self._expand_index_row(row, index_order, distinct, max_index) if index_order else row
                elif isinstance(row, Mapping):
                    if ordinal_by_name is None and cached_param_info:
                        ordinal_by_name = self._profile_ordinal_by_name(cached_param_info)
                    mapped_row = self._named_row_to_positional(row, named_order, strict, ordinal_by_name)
                elif index_order and isinstance(row, (list, tuple)):
                    mapped_row = self._expand_index_row(row, index_order, distinct, max_index)
                else:
                    mapped_row = row

                if updated_rows is None:
                    if mapped_row is row:
                        continue
                    updated_rows = list(parameter_rows[:idx])
                updated_rows.append(mapped_row)

            if updated_rows is None:
                return parameters
            if param_type is tuple:
                return tuple(updated_rows)
            return updated_rows

        if param_type is dict:
            single_dict = cast("dict[str, Any]", parameters)
            try:
                return _extract_dict_row_tuple(single_dict, named_order)
            except KeyError:
                pass
            if ordinal_by_name is None and cached_param_info:
                ordinal_by_name = self._profile_ordinal_by_name(cached_param_info)
            return self._named_row_to_positional(single_dict, named_order, strict, ordinal_by_name)

        if param_type is not list and param_type is not tuple and isinstance(parameters, Mapping):
            if ordinal_by_name is None and cached_param_info:
                ordinal_by_name = self._profile_ordinal_by_name(cached_param_info)
            return self._named_row_to_positional(parameters, named_order, strict, ordinal_by_name)

        if index_order and isinstance(parameters, (list, tuple)):
            return self._expand_index_row(parameters, index_order)

        return parameters

    def _needs_mapping_normalization(
        self,
        payload: "ParameterPayload",
        param_info: "list[ParameterInfo]",
        is_many: bool,
        *,
        has_named_placeholders: "bool | None" = None,
    ) -> bool:
        if not payload or not param_info:
            return False

        if has_named_placeholders is None:
            has_named_placeholders = any(param.style in _NAMED_STYLES for param in param_info)
        if has_named_placeholders:
            return False

        if not is_many:
            return False

        payload_type = type(payload)
        if payload_type is dict:
            return True

        if payload_type is list or payload_type is tuple:
            seq_payload = cast("Sequence[Any]", payload)
            for item in seq_payload:
                item_type = type(item)
                if item_type is tuple or item_type is list:
                    continue
                if item_type is dict:
                    return True
                if isinstance(item, Mapping):
                    return True
            return False

        if isinstance(payload, Mapping):
            return True

        if isinstance(payload, Sequence) and not isinstance(payload, (str, bytes, bytearray)):
            return any(type(item) is dict or isinstance(item, Mapping) for item in payload)

        return False

    def _normalize_sql_for_parsing(
        self, sql: str, param_info: "list[ParameterInfo]", config: "ParameterStyleConfig", dialect: str | None = None
    ) -> str:
        """Normalize SQL for sqlglot parsing by converting unsupported parameter styles.

        When a parameter style is not in config.supported_parameter_styles (what sqlglot
        can parse for this dialect), convert it to config.default_parameter_style. Also
        separates adjacent ``$``-prefixed placeholders from preceding non-whitespace characters
        so sqlglot does not misread them as dollar-quoted string delimiters.

        Args:
            sql: SQL string with parameters.
            param_info: List of detected parameter placeholders.
            config: Parameter style configuration.
            dialect: SQL dialect used for parameter extraction and conversion.

        Returns:
            SQL string with parameters converted to a sqlglot-compatible style.
        """
        if not self._needs_parse_normalization(param_info, config):
            return self._separate_adjacent_dollar_placeholders(sql, param_info)
        target_style = config.default_parameter_style
        if target_style in _DOLLAR_PARSE_STYLES:
            normalized_sql, _, converted_info = self._converter._convert_with_metadata(  # pyright: ignore[reportPrivateUsage]
                sql, None, target_style, is_many=False, param_info=param_info, dialect=dialect
            )
            return self._separate_adjacent_dollar_placeholders(normalized_sql, converted_info)
        normalized_sql, _ = self._converter.convert_placeholder_style(
            sql, None, target_style, is_many=False, param_info=param_info, dialect=dialect
        )
        return normalized_sql

    def _needs_placeholder_conversion(
        self,
        param_info: "list[ParameterInfo]",
        config: "ParameterStyleConfig",
        *,
        current_styles: "set[ParameterStyle] | None" = None,
    ) -> bool:
        """Determine whether execution placeholder conversion is required."""
        if config.needs_static_script_compilation:
            return True

        if not param_info:
            return False

        resolved_styles = current_styles if current_styles is not None else {param.style for param in param_info}

        if (
            config.allow_mixed_parameter_styles
            and len(resolved_styles) > 1
            and config.supported_execution_parameter_styles is not None
            and len(config.supported_execution_parameter_styles) > 1
            and all(style in config.supported_execution_parameter_styles for style in resolved_styles)
        ):
            return False

        if len(resolved_styles) > 1:
            return True

        current_style = next(iter(resolved_styles))
        supported_styles = config.supported_execution_parameter_styles
        if supported_styles is None:
            return True
        if current_style not in supported_styles:
            return True
        if current_style is ParameterStyle.POSITIONAL_COLON:
            return any(param.name != str(idx + 1) for idx, param in enumerate(param_info))
        return False

    def _needs_parse_normalization(self, param_info: "list[ParameterInfo]", config: "ParameterStyleConfig") -> bool:
        """Check if SQL needs normalization before sqlglot parsing.

        A style needs normalization if it's NOT in config.supported_parameter_styles,
        which represents what sqlglot can parse for this driver's dialect.

        Args:
            param_info: List of detected parameter placeholders.
            config: Parameter style configuration with supported_parameter_styles.

        Returns:
            True if any parameter style is not supported by sqlglot for this dialect.
        """
        supported = config.supported_parameter_styles
        return any(p.style not in supported for p in param_info)

    def _execution_placeholders(
        self,
        sql: str,
        parameters: "ParameterPayload",
        config: "ParameterStyleConfig",
        param_info: "list[ParameterInfo]",
        original_styles: "set[ParameterStyle]",
        needs_execution_conversion: bool,
        is_many: bool,
        dialect: str | None = None,
    ) -> "tuple[str, ConvertedParameters, list[ParameterInfo] | None]":
        if not needs_execution_conversion:
            if parameters is None:
                return sql, None, None
            if isinstance(parameters, (dict, list, tuple)):
                return sql, parameters, None
            if isinstance(parameters, Mapping):
                return sql, dict(parameters), None
            if isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)):
                return sql, list(parameters), None
            if len(param_info) == 1:
                return sql, [parameters], None
            return sql, None, None

        target_style = self._select_execution_style(original_styles, config)
        same_single_style = len(original_styles) == 1 and target_style in original_styles
        execution_plan = (
            self._converter._build_conversion_plan(param_info, target_style)
            if self._converter._overrides_public_conversion
            else None
        )
        preserve_batch = (
            is_many
            and config.preserve_original_params_for_many
            and isinstance(parameters, (list, tuple))
            and same_single_style
        )
        processed_sql, processed_parameters, converted_param_info = self._converter._convert_with_metadata(
            sql,
            parameters,
            target_style,
            is_many,
            strict_named_parameters=config.strict_named_parameters,
            param_info=param_info,
            precomputed_plan=execution_plan,
            preserve_original_batch=preserve_batch,
            dialect=dialect,
        )
        return processed_sql, processed_parameters, converted_param_info

    @staticmethod
    def _resolve_config_coercion(
        config: "ParameterStyleConfig",
    ) -> "tuple[tuple[TypeCoercionFallback, ...], TypeDispatcher[Callable[[Any], Any]] | None]":
        """Resolve and cache fallbacks and dispatcher lazily on ``config`` in O(1)."""
        type_coercion_map = config.type_coercion_map
        if not type_coercion_map:
            if (
                config._coercion_fallbacks is not None
                or config._coercion_dispatcher is not None
                or config._coercion_version != 0
            ):
                config._coercion_fallbacks = None
                config._coercion_dispatcher = None
                config._coercion_version = 0
            return (), None
        map_version = type_coercion_map._version if type(type_coercion_map) is _CoercionMap else 0
        fallbacks = config._coercion_fallbacks
        dispatcher = config._coercion_dispatcher
        if (
            map_version != 0
            and config._coercion_version == map_version
            and fallbacks is not None
            and dispatcher is not None
        ):
            return fallbacks, dispatcher
        fallbacks = type_coercion_fallbacks(type_coercion_map)
        dispatcher = type_coercion_dispatcher(fallbacks)
        config._coercion_fallbacks = fallbacks
        config._coercion_dispatcher = dispatcher
        config._coercion_version = map_version
        return fallbacks, dispatcher

    @staticmethod
    def _collect_style_summary(param_info: "list[ParameterInfo]") -> "tuple[set[ParameterStyle], bool, bool]":
        """Scan extracted parameter info once to collect unique styles and named/non-named flags."""
        if not param_info:
            return set(), False, False
        first_style = param_info[0].style
        original_styles: set[ParameterStyle] = {first_style}
        has_named = first_style in _NAMED_STYLES
        has_non_named = not has_named
        for param in param_info[1:]:
            style = param.style
            if style is not first_style:
                original_styles.add(style)
                if style in _NAMED_STYLES:
                    has_named = True
                else:
                    has_non_named = True
        return original_styles, has_named, has_non_named

    @staticmethod
    def _matches_many_param_shape(parameters: "ParameterPayload", tag: str, shape_tuple: "tuple[Any, ...]") -> bool:
        """Match an ``execute_many`` payload against a cached multi-row fingerprint across all rows."""
        param_type = type(parameters)
        if param_type is not list and param_type is not tuple:
            return False
        seq_params = cast("Sequence[Any]", parameters)
        if len(seq_params) < _MANY_MIN_ROWS:
            return False
        if tag == "many_seq":
            col_types = cast("tuple[type, ...]", shape_tuple[1])
            expected_len = len(col_types)
            for row in seq_params:
                row_type = type(row)
                if row_type is not tuple and row_type is not list:
                    return False
                row_seq = cast("Sequence[Any]", row)
                if len(row_seq) != expected_len:
                    return False
                idx = 0
                while idx < expected_len:
                    val = row_seq[idx]
                    if val is None or type(val) is not col_types[idx]:
                        return False
                    idx += 1
            return True
        if tag == "many_dict":
            keys = cast("tuple[Any, ...]", shape_tuple[1])
            col_types = cast("tuple[type, ...]", shape_tuple[2])
            expected_len = len(keys)
            for row in seq_params:
                if type(row) is not dict:
                    return False
                if len(row) != expected_len:
                    return False
                for idx, (key, val) in enumerate(row.items()):
                    if val is None or key != keys[idx] or type(val) is not col_types[idx]:
                        return False
            return True
        return False

    @staticmethod
    def _matches_param_shape(parameters: "ParameterPayload", is_many: bool, param_shape: Any, is_static: bool) -> bool:
        """Match parameter payload shape against a cached fingerprint in place without allocations."""
        if parameters is None:
            return param_shape is None
        if param_shape is None or is_static:
            return False
        shape_tuple = cast("tuple[Any, ...]", param_shape)
        tag = shape_tuple[0]
        param_type = type(parameters)
        if tag == "seq":
            if param_type is not tuple and param_type is not list:
                return False
            seq_params = cast("Sequence[Any]", parameters)
            if len(shape_tuple) == 1:
                return len(seq_params) == 0
            type_sig = cast("tuple[type, ...]", shape_tuple[1])
            seq_len = len(seq_params)
            if seq_len != len(type_sig):
                return False
            idx = 0
            while idx < seq_len:
                if type(seq_params[idx]) is not type_sig[idx]:
                    return False
                idx += 1
            return True
        if tag == "dict":
            if param_type is not dict:
                return False
            dict_params = cast("dict[Any, Any]", parameters)
            if len(shape_tuple) == 1:
                return len(dict_params) == 0
            keys = cast("tuple[Any, ...]", shape_tuple[1])
            type_sig = cast("tuple[type, ...]", shape_tuple[2])
            if len(dict_params) != len(keys):
                return False
            for idx, (key, val) in enumerate(dict_params.items()):
                if key != keys[idx] or type(val) is not type_sig[idx]:
                    return False
            return True
        if is_many:
            return ParameterProcessor._matches_many_param_shape(parameters, tag, shape_tuple)
        return False

    @staticmethod
    def _apply_coercion_with_dispatcher(
        value: object,
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
    ) -> "tuple[object, bool]":
        value_type = type(value)
        if dispatcher is not None:
            cached = dispatcher._cache.get(value_type)
            if cached is _NO_MATCH:
                return value, False
            if cached is None:
                converter = dispatcher.resolve_type(value_type)
                if converter is None:
                    return value, False
            else:
                converter = cast("Callable[[Any], Any]", cached)
            return converter(value), True
        exact_converter = type_coercion_map.get(value_type)
        if exact_converter is not None:
            return exact_converter(value), True
        if fallback_items:
            fallback_converter = type_coercion_dispatcher(fallback_items).get(value)
            if fallback_converter is not None:
                return fallback_converter(value), True
        return value, False

    @staticmethod
    def _coerce_nested_value(
        value: object,
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
    ) -> object:
        value_type = type(value)
        if value_type is list or value_type is tuple:
            seq_value = cast("Sequence[Any]", value)
            return [
                ParameterProcessor._coerce_parameter_value(item, type_coercion_map, fallback_items, dispatcher)[0]
                for item in seq_value
            ]
        if value_type is dict:
            dict_value = cast("dict[Any, Any]", value)
            return {
                key: ParameterProcessor._coerce_parameter_value(val, type_coercion_map, fallback_items, dispatcher)[0]
                for key, val in dict_value.items()
            }
        return value

    @staticmethod
    def _coerce_parameter_value(
        value: object,
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
    ) -> "tuple[object, bool]":
        if value is None:
            return value, False

        value_type = type(value)
        if value_type is TypedParameter:
            tp_converter = type_coercion_map.get(TypedParameter)
            if tp_converter is not None:
                coerced = tp_converter(value)
                if coerced is value:
                    return value, True
                return (
                    ParameterProcessor._coerce_nested_value(coerced, type_coercion_map, fallback_items, dispatcher),
                    True,
                )
            typed_param = cast("TypedParameter", value)
            wrapped_value: object = typed_param.value
            if wrapped_value is None:
                return wrapped_value, True
            coerced, _ = ParameterProcessor._apply_coercion_with_dispatcher(
                wrapped_value, type_coercion_map, fallback_items, dispatcher
            )
            if coerced is wrapped_value:
                return wrapped_value, True
            return (
                ParameterProcessor._coerce_nested_value(coerced, type_coercion_map, fallback_items, dispatcher),
                True,
            )

        coerced, matched = ParameterProcessor._apply_coercion_with_dispatcher(
            value, type_coercion_map, fallback_items, dispatcher
        )
        if not matched:
            return value, False
        if coerced is value:
            return value, True
        return ParameterProcessor._coerce_nested_value(coerced, type_coercion_map, fallback_items, dispatcher), True

    @staticmethod
    def _coerce_sequence_if_needed(
        seq_value: "Sequence[Any]",
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
        *,
        track_wrap: bool = False,
    ) -> "tuple[Sequence[Any] | list[Any], bool, bool]":
        if dispatcher is None and fallback_items:
            dispatcher = type_coercion_dispatcher(fallback_items)
        dispatcher_cache = dispatcher._cache if dispatcher is not None else None
        updated_seq: list[Any] | None = None
        matched_any = False
        saw_wrappable = False
        for idx, item in enumerate(seq_value):
            if item is None:
                if updated_seq is not None:
                    updated_seq.append(None)
                continue
            item_type = type(item)
            if (
                track_wrap
                and not saw_wrappable
                and item_type is not str
                and item_type is not int
                and item_type is not float
                and isinstance(item, _WRAPPABLE_TYPES)
            ):
                saw_wrappable = True
            if item_type is TypedParameter:
                coerced_value, _ = ParameterProcessor._coerce_parameter_value(
                    item, type_coercion_map, fallback_items, dispatcher
                )
                matched_any = True
            else:
                if dispatcher_cache is None:
                    converter = type_coercion_map.get(item_type)
                    if converter is None:
                        if updated_seq is not None:
                            updated_seq.append(item)
                        continue
                else:
                    cached_converter = dispatcher_cache.get(item_type)
                    if cached_converter is _NO_MATCH:
                        if updated_seq is not None:
                            updated_seq.append(item)
                        continue
                    if cached_converter is None:
                        converter = dispatcher.resolve_type(item_type) if dispatcher is not None else None
                        if converter is None:
                            if updated_seq is not None:
                                updated_seq.append(item)
                            continue
                    else:
                        converter = cast("Callable[[Any], Any]", cached_converter)
                matched_any = True
                coerced_value = converter(item)
                if coerced_value is not item:
                    coerced_value = ParameterProcessor._coerce_nested_value(
                        coerced_value, type_coercion_map, fallback_items, dispatcher
                    )
            if updated_seq is None:
                if coerced_value is item:
                    continue
                updated_seq = list(seq_value[:idx])
            updated_seq.append(coerced_value)
        if updated_seq is None:
            return seq_value, matched_any, saw_wrappable
        return updated_seq, matched_any, saw_wrappable

    @staticmethod
    def _coerce_mapping_if_needed(
        mapping: "Mapping[Any, Any]",
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
        *,
        track_wrap: bool = False,
    ) -> "tuple[Mapping[Any, Any] | dict[Any, Any], bool, bool]":
        if dispatcher is None and fallback_items:
            dispatcher = type_coercion_dispatcher(fallback_items)
        dispatcher_cache = dispatcher._cache if dispatcher is not None else None
        updated_mapping: dict[Any, Any] | None = None
        matched_any = False
        saw_wrappable = False
        for key, val in mapping.items():
            if val is None:
                continue
            val_type = type(val)
            if (
                track_wrap
                and not saw_wrappable
                and val_type is not str
                and val_type is not int
                and val_type is not float
                and isinstance(val, _WRAPPABLE_TYPES)
            ):
                saw_wrappable = True
            if val_type is TypedParameter:
                coerced_value, _ = ParameterProcessor._coerce_parameter_value(
                    val, type_coercion_map, fallback_items, dispatcher
                )
                matched_any = True
            else:
                if dispatcher_cache is None:
                    converter = type_coercion_map.get(val_type)
                    if converter is None:
                        continue
                else:
                    cached_converter = dispatcher_cache.get(val_type)
                    if cached_converter is _NO_MATCH:
                        continue
                    if cached_converter is None:
                        converter = dispatcher.resolve_type(val_type) if dispatcher is not None else None
                        if converter is None:
                            continue
                    else:
                        converter = cast("Callable[[Any], Any]", cached_converter)
                matched_any = True
                coerced_value = converter(val)
                if coerced_value is not val:
                    coerced_value = ParameterProcessor._coerce_nested_value(
                        coerced_value, type_coercion_map, fallback_items, dispatcher
                    )
            if coerced_value is val:
                continue
            if updated_mapping is None:
                updated_mapping = dict(mapping)
            updated_mapping[key] = coerced_value
        if updated_mapping is None:
            return mapping, matched_any, saw_wrappable
        return updated_mapping, matched_any, saw_wrappable

    @staticmethod
    def _coerce_parameter_set(
        param_set: object,
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
        *,
        track_wrap: bool = False,
    ) -> "tuple[object, bool]":
        param_type = type(param_set)
        if param_type is list:
            coerced_list, _, saw_wrap = ParameterProcessor._coerce_sequence_if_needed(
                cast("list[Any]", param_set), type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return coerced_list, saw_wrap
        if param_type is tuple:
            seq_value = cast("tuple[Any, ...]", param_set)
            coerced_seq, _, saw_wrap = ParameterProcessor._coerce_sequence_if_needed(
                seq_value, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            if coerced_seq is seq_value:
                return seq_value, saw_wrap
            return tuple(cast("list[Any]", coerced_seq)), saw_wrap
        if param_type is dict:
            coerced_map, _, saw_wrap = ParameterProcessor._coerce_mapping_if_needed(
                cast("dict[Any, Any]", param_set), type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return coerced_map, saw_wrap
        if isinstance(param_set, Sequence) and not isinstance(param_set, (str, bytes)):
            coerced_any_seq, _, saw_wrap = ParameterProcessor._coerce_sequence_if_needed(
                param_set, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return coerced_any_seq, saw_wrap
        if isinstance(param_set, Mapping):
            coerced_any_map, _, saw_wrap = ParameterProcessor._coerce_mapping_if_needed(
                param_set, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return coerced_any_map, saw_wrap
        coerced_val, _ = ParameterProcessor._coerce_parameter_value(
            param_set, type_coercion_map, fallback_items, dispatcher
        )
        saw_wrap = track_wrap and isinstance(param_set, _WRAPPABLE_TYPES)
        return coerced_val, saw_wrap

    @staticmethod
    def _coerce_many_rows(
        rows: "Sequence[Any]",
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None",
        *,
        preserve_identity: bool,
        track_wrap: bool,
    ) -> "tuple[list[Any], bool]":
        """Coerce an ``execute_many`` sequence with inlined scalar passthrough checks."""
        passthrough_types = _get_passthrough_types(type_coercion_map, dispatcher)
        extra_passthrough: set[type] | None = None
        dispatcher_cache = dispatcher._cache if dispatcher is not None else None
        saw_wrappable = False
        updated_many: list[Any] | None = None if preserve_identity else []
        for idx, param_set in enumerate(rows):
            row_type = type(param_set)
            passes = False
            if row_type is tuple or row_type is list or row_type is dict:
                values: Any = cast("dict[Any, Any]", param_set).values() if row_type is dict else param_set
                passes = True
                check_wrap = track_wrap and not saw_wrappable
                for value in values:
                    value_type = type(value)
                    if value_type in passthrough_types:
                        continue
                    if check_wrap and not saw_wrappable and isinstance(value, _WRAPPABLE_TYPES):
                        saw_wrappable = True
                    if extra_passthrough is not None and value_type in extra_passthrough:
                        continue
                    if value_type is TypedParameter:
                        passes = False
                        break
                    if dispatcher_cache is not None:
                        cached = dispatcher_cache.get(value_type)
                        if cached is not _NO_MATCH and (
                            cached is not None
                            or (dispatcher is not None and dispatcher.resolve_type(value_type) is not None)
                        ):
                            passes = False
                            break
                    if extra_passthrough is None:
                        extra_passthrough = {value_type}
                    else:
                        extra_passthrough.add(value_type)
            if passes:
                if updated_many is not None:
                    updated_many.append(param_set)
                continue
            coerced_set, set_wrap = ParameterProcessor._coerce_parameter_set(
                param_set, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap and not saw_wrappable
            )
            if set_wrap:
                saw_wrappable = True
            if updated_many is None:
                if coerced_set is param_set:
                    continue
                updated_many = list(rows[:idx])
            updated_many.append(coerced_set)
        if updated_many is None:
            return cast("list[Any]", rows), saw_wrappable
        return updated_many, saw_wrappable

    @staticmethod
    def _coerce_parameters_payload(
        parameters: "ParameterPayload",
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        is_many: bool,
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
    ) -> "tuple[object, bool]":
        coerced, matched, _ = ParameterProcessor._coerce_parameters_payload_fused(
            parameters, type_coercion_map, fallback_items, is_many, dispatcher, track_wrap=False
        )
        return coerced, matched

    @staticmethod
    def _coerce_parameters_payload_fused(
        parameters: "ParameterPayload",
        type_coercion_map: "dict[type, Callable[[Any], Any]]",
        fallback_items: "tuple[TypeCoercionFallback, ...]",
        is_many: bool,
        dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None" = None,
        *,
        track_wrap: bool = False,
    ) -> "tuple[object, bool, bool]":
        if dispatcher is None and fallback_items:
            dispatcher = type_coercion_dispatcher(fallback_items)
        param_type = type(parameters)
        if param_type is list:
            seq_params = cast("list[Any]", parameters)
            if is_many:
                coerced_many, saw_wrappable = ParameterProcessor._coerce_many_rows(
                    seq_params,
                    type_coercion_map,
                    fallback_items,
                    dispatcher,
                    preserve_identity=True,
                    track_wrap=track_wrap,
                )
                return coerced_many, True, saw_wrappable
            return ParameterProcessor._coerce_sequence_if_needed(
                seq_params, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
        if param_type is tuple:
            tuple_params = cast("tuple[Any, ...]", parameters)
            if is_many:
                coerced_rows, saw_wrappable = ParameterProcessor._coerce_many_rows(
                    tuple_params,
                    type_coercion_map,
                    fallback_items,
                    dispatcher,
                    preserve_identity=False,
                    track_wrap=track_wrap,
                )
                return coerced_rows, True, saw_wrappable
            coerced_tuple, matched, saw_wrappable = ParameterProcessor._coerce_sequence_if_needed(
                tuple_params, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return list(coerced_tuple), matched, saw_wrappable
        if param_type is dict:
            dict_params = cast("dict[Any, Any]", parameters)
            return ParameterProcessor._coerce_mapping_if_needed(
                dict_params, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
        if is_many and isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)):
            saw_wrappable = False
            coerced_many_seq: list[Any] = []
            for param_set in parameters:
                coerced_set, set_wrap = ParameterProcessor._coerce_parameter_set(
                    param_set,
                    type_coercion_map,
                    fallback_items,
                    dispatcher,
                    track_wrap=track_wrap and not saw_wrappable,
                )
                if set_wrap:
                    saw_wrappable = True
                coerced_many_seq.append(coerced_set)
            return coerced_many_seq, True, saw_wrappable
        if isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)):
            coerced_sequence, _, saw_wrappable = ParameterProcessor._coerce_sequence_if_needed(
                parameters, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return list(coerced_sequence), True, saw_wrappable
        if isinstance(parameters, Mapping):
            coerced_mapping, _, saw_wrappable = ParameterProcessor._coerce_mapping_if_needed(
                parameters, type_coercion_map, fallback_items, dispatcher, track_wrap=track_wrap
            )
            return dict(coerced_mapping), True, saw_wrappable
        coerced_scalar, _ = ParameterProcessor._coerce_parameter_value(
            parameters, type_coercion_map, fallback_items, dispatcher
        )
        saw_wrappable = track_wrap and isinstance(parameters, _WRAPPABLE_TYPES)
        return coerced_scalar, True, saw_wrappable

    @staticmethod
    def _validate_index_row(
        row: "Sequence[Any]", index_order: "tuple[int, ...]", distinct: int = -1, max_index: int = -1
    ) -> None:
        if distinct < 0:
            distinct = len(set(index_order))
            max_index = max(index_order)
        row_len = len(row)
        if row_len != distinct or max_index >= row_len:
            msg = (
                f"Parameter count mismatch: {row_len} parameters provided but "
                f"{distinct} distinct positional indexes referenced."
            )
            raise SQLSpecError(msg)

    @staticmethod
    def _expand_index_row(
        row: "Sequence[Any]", index_order: "tuple[int, ...]", distinct: int = -1, max_index: int = -1
    ) -> "list[Any] | tuple[Any, ...]":
        ParameterProcessor._validate_index_row(row, index_order, distinct, max_index)
        expanded = [row[index] for index in index_order]
        return expanded if isinstance(row, list) else tuple(expanded)

    @staticmethod
    def _index_row_to_named(
        row: "Sequence[Any]",
        cached_names: "tuple[str, ...]",
        index_order: "tuple[int, ...]",
        distinct: int = -1,
        max_index: int = -1,
    ) -> "dict[str, Any]":
        ParameterProcessor._validate_index_row(row, index_order, distinct, max_index)
        return {name: row[index] for name, index in zip(cached_names, index_order, strict=True)}

    @staticmethod
    def _is_generated_name(name: str) -> bool:
        return name.isdigit() or (name.startswith("param_") and name[6:].rstrip("_p").isdigit())

    @staticmethod
    def _profile_ordinal_by_name(cached_param_info: "Sequence[ParameterInfo]") -> "dict[str, int]":
        ordinal_by_name: dict[str, int] = {}
        for param in cached_param_info:
            if param.name is not None and param.name not in ordinal_by_name:
                ordinal_by_name[param.name] = param.ordinal
        return ordinal_by_name

    @staticmethod
    def _named_row_to_positional(
        row: "Mapping[str, Any]",
        named_order: "tuple[str, ...]",
        strict: bool,
        ordinal_by_name: "Mapping[str, int] | None" = None,
    ) -> "tuple[Any, ...]":
        """Resolve cached placeholder names from a mapping using cold lookup precedence."""
        if type(row) is dict:
            dict_row = cast("dict[str, Any]", row)
            try:
                return _extract_dict_row_tuple(dict_row, named_order)
            except KeyError:
                pass
        reserved = set(named_order)
        consumed_keys: set[str] = {name for name in named_order if name in row}
        resolved: dict[str, Any] = {}
        generated: list[str] = []
        for name in dict.fromkeys(named_order):
            if name in row:
                continue
            if ParameterProcessor._is_generated_name(name):
                generated.append(name)
                continue
            for prefix_candidate in (f":{name}", f"@{name}", f"${name}"):
                if (
                    prefix_candidate in row
                    and prefix_candidate not in consumed_keys
                    and prefix_candidate not in reserved
                ):
                    consumed_keys.add(prefix_candidate)
                    resolved[name] = row[prefix_candidate]
                    break
        if not generated and not resolved:
            if strict:
                missing = [name for name in named_order if name not in row]
                if missing:
                    msg = f"Missing required parameters: {missing}"
                    raise SQLSpecError(msg)
            return tuple([row.get(name) for name in named_order])

        unresolved: list[str] = []

        for rank, name in enumerate(generated):
            if name.isdigit():
                ordinal = ordinal_by_name[name] if ordinal_by_name is not None and name in ordinal_by_name else rank
                candidates: tuple[str, ...] = (f"${name}", f":{name}", f"?{name}", f"param_{ordinal}")
            else:
                candidates = (str(ParameterProcessor._generated_name_order(name) + 1),)

            matched_key: str | None = None
            for candidate in candidates:
                if candidate in row and candidate not in consumed_keys and candidate not in reserved:
                    matched_key = candidate
                    break

            if matched_key is not None:
                consumed_keys.add(matched_key)
                resolved[name] = row[matched_key]
            else:
                unresolved.append(name)

        if unresolved:
            spare_keys = [key for key in row if key not in reserved and key not in consumed_keys]
            all_indexes = all(name.isdigit() for name in named_order)
            use_direct_index = all_indexes and len(unresolved) == len(reserved)
            for spare_rank, name in enumerate(unresolved):
                position = int(name) - 1 if use_direct_index else spare_rank
                if 0 <= position < len(spare_keys):
                    resolved[name] = row[spare_keys[position]]

        missing = [name for name in named_order if name not in row and name not in resolved]
        if missing and strict:
            msg = f"Missing required parameters: {sorted(set(missing))}"
            raise SQLSpecError(msg)
        return tuple([row[name] if name in row else resolved.get(name) for name in named_order])

    @staticmethod
    def _generated_name_order(name: str) -> int:
        return int(name[6:].rstrip("_p")) if name.startswith("param_") else int(name)

    @staticmethod
    def _align_cached_mapping(
        parameters: "Mapping[str, Any]",
        cached_param_info: "Sequence[ParameterInfo]",
        cached_names: "tuple[str, ...] | None" = None,
    ) -> "Mapping[str, Any]":
        names = (
            cached_names
            if cached_names is not None
            else tuple(dict.fromkeys([param.name for param in cached_param_info if param.name is not None]))
        )
        generated = [name for name in names if name not in parameters and ParameterProcessor._is_generated_name(name)]
        if not generated:
            return parameters
        reserved = set(names)
        spare_keys = [key for key in parameters if key not in reserved]
        generated.sort(key=ParameterProcessor._generated_name_order)
        if len(spare_keys) < len(generated):
            return parameters
        aligned = {name: parameters[name] for name in names if name in parameters}
        for name, key in zip(generated, spare_keys, strict=False):
            aligned[name] = parameters[key]
        return aligned

    @staticmethod
    def _named_parameters_for_style(
        param_info: "list[ParameterInfo]", target_style: "ParameterStyle | None"
    ) -> "tuple[str, ...]":
        if not param_info:
            return ()

        has_named = False
        has_unnamed = False
        all_numeric_positional = True
        for param in param_info:
            style = param.style
            if style in _NAMED_STYLES:
                has_named = True
            if param.name is None:
                has_unnamed = True
            if style is not ParameterStyle.NUMERIC and style is not ParameterStyle.POSITIONAL_COLON:
                all_numeric_positional = False

        if has_named and has_unnamed:
            generated_names = _named_parameter_names(param_info)
            names_list = [
                param.name if param.name is not None else generated_names[_parameter_lookup_key(param)]
                for param in param_info
            ]
        else:
            names_list = [param.name for param in param_info if param.name is not None]

        if target_style in _EXPANDING_POSITIONAL_STYLES:
            return tuple(names_list)

        unique_names = tuple(dict.fromkeys(names_list))
        if all_numeric_positional and target_style is ParameterStyle.NUMERIC and len(unique_names) > 1:
            return tuple(sorted(unique_names, key=int))
        return unique_names

    @staticmethod
    def _is_sequence_payload(parameters: "ParameterPayload", is_many: bool) -> bool:
        if not parameters:
            return False
        param_type = type(parameters)
        if param_type is dict or param_type is str or param_type is bytes or param_type is bytearray:
            return False
        if (
            param_type is not list
            and param_type is not tuple
            and (isinstance(parameters, (str, bytes, bytearray, Mapping)) or not isinstance(parameters, Sequence))
        ):
            return False
        if is_many:
            for item in cast("Sequence[Any]", parameters):
                item_type = type(item)
                if item_type is list or item_type is tuple:
                    return True
                if item_type is dict or item_type is str or item_type is bytes or item_type is bytearray:
                    continue
                if isinstance(item, Sequence) and not isinstance(item, (str, bytes, bytearray)):
                    return True
            return False
        return True

    @staticmethod
    def _needs_named_binding(
        parameters: "ParameterPayload",
        param_info: "list[ParameterInfo]",
        is_many: bool,
        *,
        all_named: "bool | None" = None,
        all_non_named: "bool | None" = None,
    ) -> bool:
        """Return True when a sequence payload must be keyed by natively supported named placeholders."""
        if not param_info or not parameters:
            return False
        if ParameterProcessor._is_sequence_payload(parameters, is_many):
            if all_named is not None:
                return all_named
            return all(param.style in _NAMED_STYLES for param in param_info)
        if not is_many and (
            type(parameters) is dict
            or (type(parameters) is not list and type(parameters) is not tuple and isinstance(parameters, Mapping))
        ):
            if all_non_named is not None:
                return all_non_named
            return all(param.style not in _NAMED_STYLES for param in param_info)
        return False

    @staticmethod
    def _sequence_row_to_named(
        row: "Sequence[Any]",
        cached_param_info: "Sequence[ParameterInfo]",
        cached_names: "tuple[str, ...] | None" = None,
    ) -> "dict[str, Any]":
        names = (
            cached_names
            if cached_names is not None
            else tuple(dict.fromkeys([param.name or f"param_{param.ordinal}" for param in cached_param_info]))
        )
        expected = len(names)
        if len(row) != expected:
            msg = f"Parameter count mismatch: {len(row)} parameters provided but {expected} placeholders referenced."
            raise SQLSpecError(msg)
        return {name: row[idx] for idx, name in enumerate(names)}

    @staticmethod
    def _mapping_row_to_positional(
        row: "Mapping[str, Any]", cached_param_info: "Sequence[ParameterInfo]"
    ) -> "tuple[Any, ...]":
        """Extract positional values from a mapping aligned with cached placeholder metadata."""
        if not cached_param_info:
            return tuple(row.values())

        values: list[Any] = []
        consumed_keys: set[str] = set()
        for param in cached_param_info:
            matched_key: str | None = None
            for candidate in (param.name, param.placeholder_text, f"param_{param.ordinal}", str(param.ordinal + 1)):
                if candidate is not None and candidate in row and candidate not in consumed_keys:
                    matched_key = candidate
                    break
            if matched_key is None:
                for key in row:
                    if key not in consumed_keys:
                        matched_key = key
                        break
            if matched_key is None:
                return tuple(row.values())
            consumed_keys.add(matched_key)
            values.append(row[matched_key])
        return tuple(values)

    @staticmethod
    def _mapping_rows_to_positional(
        parameters: "ConvertedParameters", is_many: bool, cached_param_info: "Sequence[ParameterInfo]" = ()
    ) -> "ConvertedParameters":
        if is_many and isinstance(parameters, (list, tuple)):
            return [
                row
                if type(row) is tuple or type(row) is list
                else (
                    ParameterProcessor._mapping_row_to_positional(row, cached_param_info)
                    if (type(row) is dict or isinstance(row, Mapping))
                    else row
                )
                for row in parameters
            ]
        if type(parameters) is dict or (
            type(parameters) is not list and type(parameters) is not tuple and isinstance(parameters, Mapping)
        ):
            return ParameterProcessor._mapping_row_to_positional(parameters, cached_param_info)
        return parameters

    @staticmethod
    def _separate_adjacent_dollar_placeholders(sql: str, param_info: "Sequence[ParameterInfo]") -> str:
        """Insert a separating space before non-whitespace-preceded ``$`` placeholders for sqlglot parsing."""
        if "$" not in sql or not param_info:
            return sql
        insert_positions = [
            info.position
            for info in param_info
            if info.style in _DOLLAR_PARSE_STYLES and info.position > 0 and not sql[info.position - 1].isspace()
        ]
        if not insert_positions:
            return sql
        segments: list[str] = []
        last = 0
        for pos in insert_positions:
            segments.append(sql[last:pos])
            segments.append(" ")
            last = pos
        segments.append(sql[last:])
        return "".join(segments)


def type_coercion_dispatcher(
    fallback_items: "tuple[TypeCoercionFallback, ...]",
) -> "TypeDispatcher[Callable[[Any], Any]]":
    """Return the process-wide dispatcher registered for the fallback items."""
    global _TYPE_COERCION_DISPATCHERS, _TYPE_COERCION_DISPATCHERS_BY_ID
    items_id = id(fallback_items)
    cached_by_id = _TYPE_COERCION_DISPATCHERS_BY_ID.get(items_id)
    if cached_by_id is not None and cached_by_id[0] is fallback_items:
        return cached_by_id[1]

    try:
        dispatcher = _TYPE_COERCION_DISPATCHERS.get(fallback_items)
    except TypeError:
        new_dispatcher = TypeDispatcher["Callable[[Any], Any]"]()
        new_dispatcher.register_all(fallback_items)
        return new_dispatcher
    if dispatcher is not None:
        with _GLOBAL_CACHE_LOCK:
            updated_by_id = (
                {}
                if len(_TYPE_COERCION_DISPATCHERS_BY_ID) >= _FALLBACK_CACHE_MAX_SIZE
                else dict(_TYPE_COERCION_DISPATCHERS_BY_ID)
            )
            updated_by_id[items_id] = (fallback_items, dispatcher)
            _TYPE_COERCION_DISPATCHERS_BY_ID = updated_by_id
        return dispatcher

    new_dispatcher = TypeDispatcher["Callable[[Any], Any]"]()
    new_dispatcher.register_all(fallback_items)
    with _GLOBAL_CACHE_LOCK:
        existing = _TYPE_COERCION_DISPATCHERS.get(fallback_items)
        resolved = existing if existing is not None else new_dispatcher
        if existing is None:
            updated_dispatchers = (
                {} if len(_TYPE_COERCION_DISPATCHERS) >= _FALLBACK_CACHE_MAX_SIZE else dict(_TYPE_COERCION_DISPATCHERS)
            )
            updated_dispatchers[fallback_items] = resolved
            _TYPE_COERCION_DISPATCHERS = updated_dispatchers
        updated_by_id = (
            {}
            if len(_TYPE_COERCION_DISPATCHERS_BY_ID) >= _FALLBACK_CACHE_MAX_SIZE
            else dict(_TYPE_COERCION_DISPATCHERS_BY_ID)
        )
        updated_by_id[items_id] = (fallback_items, resolved)
        _TYPE_COERCION_DISPATCHERS_BY_ID = updated_by_id
    return resolved


def type_coercion_fallbacks(
    type_coercion_map: "dict[type, Callable[[Any], Any]] | None",
) -> "tuple[TypeCoercionFallback, ...]":
    """Return the ordered fallback items for a coercion map, empty when none is configured."""
    global _TYPE_COERCION_FALLBACKS_CACHE
    if not type_coercion_map:
        return ()
    if type(type_coercion_map) is _CoercionMap:
        fallbacks = type_coercion_map._fallbacks
        if fallbacks is not None:
            return fallbacks
        items = tuple(type_coercion_map.items())
        type_coercion_map._fallbacks = items
        return items
    items = tuple(type_coercion_map.items())
    try:
        cached = _TYPE_COERCION_FALLBACKS_CACHE.get(items)
    except TypeError:
        return items
    if cached is not None:
        return cached
    with _GLOBAL_CACHE_LOCK:
        cached = _TYPE_COERCION_FALLBACKS_CACHE.get(items)
        if cached is not None:
            return cached
        updated = (
            {}
            if len(_TYPE_COERCION_FALLBACKS_CACHE) >= _FALLBACK_CACHE_MAX_SIZE
            else dict(_TYPE_COERCION_FALLBACKS_CACHE)
        )
        updated[items] = items
        _TYPE_COERCION_FALLBACKS_CACHE = updated
    return items


def apply_type_coercion(
    value: object,
    type_coercion_map: "dict[type, Callable[[Any], Any]]",
    fallback_items: "tuple[TypeCoercionFallback, ...]",
) -> object:
    """Coerce a value by exact type first, then by the shared subclass/ABC dispatcher."""
    value_type = type(value)
    exact_converter = type_coercion_map.get(value_type)
    if exact_converter is not None:
        return exact_converter(value)
    fallback_converter = type_coercion_dispatcher(fallback_items).get(value)
    if fallback_converter is not None:
        return fallback_converter(value)
    return value


def executes_qmark(config: "ParameterStyleConfig") -> bool:
    """Return True when the driver itself reads ``?`` as a placeholder."""
    if config.default_execution_parameter_style == ParameterStyle.QMARK:
        return True
    supported = config.supported_execution_parameter_styles
    return supported is not None and ParameterStyle.QMARK in supported


def get_rebind_processor(converter: "ParameterConverter", validator: "ParameterValidator") -> ParameterProcessor:
    """Return a shared stateless ParameterProcessor for cached-statement rebinding."""
    global _REBIND_PROCESSORS
    key = (id(converter), id(validator))
    cached = _REBIND_PROCESSORS.get(key)
    if cached is not None and cached[0] is converter and cached[1] is validator:
        return cached[2]
    processor = ParameterProcessor(converter=converter, validator=validator, cache_max_size=0)
    with _GLOBAL_CACHE_LOCK:
        cached = _REBIND_PROCESSORS.get(key)
        if cached is not None and cached[0] is converter and cached[1] is validator:
            return cached[2]
        updated = {} if len(_REBIND_PROCESSORS) >= _REBIND_PROCESSOR_CACHE_MAX_SIZE else dict(_REBIND_PROCESSORS)
        updated[key] = (converter, validator, processor)
        _REBIND_PROCESSORS = updated
    return processor


def clear_rebind_processor_cache() -> None:
    """Clear the cached rebind parameter processor lookup table."""
    global _REBIND_PROCESSORS
    with _GLOBAL_CACHE_LOCK:
        _REBIND_PROCESSORS = {}


def clear_type_coercion_caches() -> None:
    """Clear process-wide type coercion fallback and dispatcher caches."""
    global \
        _TYPE_COERCION_DISPATCHERS, \
        _TYPE_COERCION_DISPATCHERS_BY_ID, \
        _TYPE_COERCION_FALLBACKS_CACHE, \
        _TYPE_COERCION_PASSTHROUGH
    with _GLOBAL_CACHE_LOCK:
        _TYPE_COERCION_DISPATCHERS = {}
        _TYPE_COERCION_DISPATCHERS_BY_ID = {}
        _TYPE_COERCION_PASSTHROUGH = {}
        _TYPE_COERCION_FALLBACKS_CACHE = {}


def _get_passthrough_types(
    type_coercion_map: "dict[type, Callable[[Any], Any]]", dispatcher: "TypeDispatcher[Callable[[Any], Any]] | None"
) -> "frozenset[type]":
    """Return precomputed scalar types guaranteed to bypass both coercion and type wrapping."""
    global _TYPE_COERCION_PASSTHROUGH
    if dispatcher is not None:
        disp_id = id(dispatcher)
        cached = _TYPE_COERCION_PASSTHROUGH.get(disp_id)
        if cached is not None and cached[0] is dispatcher:
            return cached[1]
        if (
            dispatcher.resolve_type(str) is None
            and dispatcher.resolve_type(int) is None
            and dispatcher.resolve_type(float) is None
        ):
            passthrough = _ALL_SCALAR_PASSTHROUGH
        else:
            allowed: list[type] = [_NONE_TYPE]
            if dispatcher.resolve_type(str) is None:
                allowed.append(str)
            if dispatcher.resolve_type(int) is None:
                allowed.append(int)
            if dispatcher.resolve_type(float) is None:
                allowed.append(float)
            passthrough = frozenset(allowed)
        with _GLOBAL_CACHE_LOCK:
            cached = _TYPE_COERCION_PASSTHROUGH.get(disp_id)
            if cached is not None and cached[0] is dispatcher:
                return cached[1]
            updated = (
                {} if len(_TYPE_COERCION_PASSTHROUGH) >= _FALLBACK_CACHE_MAX_SIZE else dict(_TYPE_COERCION_PASSTHROUGH)
            )
            updated[disp_id] = (dispatcher, passthrough)
            _TYPE_COERCION_PASSTHROUGH = updated
        return passthrough
    if not type_coercion_map or (
        str not in type_coercion_map and int not in type_coercion_map and float not in type_coercion_map
    ):
        return _ALL_SCALAR_PASSTHROUGH
    allowed_plain: list[type] = [_NONE_TYPE]
    if str not in type_coercion_map:
        allowed_plain.append(str)
    if int not in type_coercion_map:
        allowed_plain.append(int)
    if float not in type_coercion_map:
        allowed_plain.append(float)
    return frozenset(allowed_plain)


def _fingerprint_execute_many(parameters: "Sequence[Any]") -> Any:
    """Generate fingerprint for execute_many parameters.

    Extracted to reduce code duplication and allow inlining of the common single-execution path.
    """
    first = parameters[0]
    first_type = type(first)
    none_type: Any = type(None)

    if first_type is dict or isinstance(first, Mapping):
        keys = tuple(first.keys())
        key_set = set(keys)
        col_types: list[type] = [type(first[k]) for k in keys]
        for row in parameters[1:]:
            row_type = type(row)
            if row_type is not dict and not isinstance(row, Mapping):
                return ("many_mixed", tuple(structural_fingerprint(item, False) for item in parameters))
            if len(row) != len(keys) or (row_type is dict and row.keys() != key_set) or any(k not in row for k in keys):
                return ("many_mixed", tuple(structural_fingerprint(item, False) for item in parameters))
            for idx, key in enumerate(keys):
                val = row[key]
                if val is not None:
                    val_type = type(val)
                    if col_types[idx] is none_type:
                        col_types[idx] = val_type
                    elif col_types[idx] is not val_type:
                        return ("many_mixed", tuple(structural_fingerprint(item, False) for item in parameters))
        return ("many_dict", keys, tuple(col_types))

    if (
        first_type is list
        or first_type is tuple
        or (isinstance(first, Sequence) and not isinstance(first, (str, bytes)))
    ):
        col_types = [type(v) for v in first]
        num_cols = len(col_types)
        for row in parameters[1:]:
            row_type = type(row)
            if (
                row_type is not list
                and row_type is not tuple
                and (not isinstance(row, Sequence) or isinstance(row, (str, bytes)))
            ):
                return ("many_mixed", tuple(structural_fingerprint(item, False) for item in parameters))
            if len(row) != num_cols:
                return ("many_mixed", tuple(structural_fingerprint(item, False) for item in parameters))
            for idx in range(num_cols):
                val = row[idx]
                if val is not None:
                    val_type = type(val)
                    if col_types[idx] is none_type:
                        col_types[idx] = val_type
                    elif col_types[idx] is not val_type:
                        return ("many_mixed", tuple(structural_fingerprint(item, False) for item in parameters))
        return ("many_seq", tuple(col_types))

    resolved_scalar_type = first_type
    for item in parameters[1:]:
        item_type = type(item)
        if item_type is dict or item_type is list or item_type is tuple or isinstance(item, Mapping):
            return ("many_mixed", tuple(structural_fingerprint(entry, False) for entry in parameters))
        if isinstance(item, Sequence) and not isinstance(item, (str, bytes)):
            return ("many_mixed", tuple(structural_fingerprint(entry, False) for entry in parameters))
        if item is not None:
            if resolved_scalar_type is none_type:
                resolved_scalar_type = item_type
            elif resolved_scalar_type is not item_type:
                return ("many_mixed", tuple(structural_fingerprint(entry, False) for entry in parameters))
    return ("many_scalar", resolved_scalar_type)


def _restore_parameter_processor(
    converter: "ParameterConverter | None", validator: "ParameterValidator | None", cache_max_size: int
) -> "ParameterProcessor":
    """Reconstruct a ParameterProcessor with a fresh lock during unpickling or deepcopy."""
    return ParameterProcessor(converter=converter, validator=validator, cache_max_size=cache_max_size)
