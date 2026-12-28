"""Parameter style conversion utilities."""

from collections.abc import Mapping, Sequence
from decimal import Decimal
from enum import Enum
from math import isfinite
from operator import itemgetter
from typing import TYPE_CHECKING, Any, Final, cast

from mypy_extensions import mypyc_attr
from sqlglot import exp

from sqlspec.core.parameters._types import (
    _EXPANDING_POSITIONAL_STYLES,
    _NAMED_STYLES,
    ConvertedParameters,
    NamedParameterOutput,
    ParameterInfo,
    ParameterMapping,
    ParameterPayload,
    ParameterSequence,
    ParameterStyle,
    PositionalParameterOutput,
    TypedParameter,
)
from sqlspec.core.parameters._validator import ParameterValidator
from sqlspec.exceptions import SQLSpecError, with_cause

if TYPE_CHECKING:
    from librt.strings import StringWriter

try:
    from librt.strings import StringWriter

    _HAS_LIBRT_STRINGS = True
except ImportError:
    _HAS_LIBRT_STRINGS = False

__all__ = ("ParameterConverter",)

_BINARY_LITERAL_TEMPLATES: Final[dict[str | None, str]] = {
    None: "X'{}'",
    "mysql": "X'{}'",
    "sqlite": "X'{}'",
    "snowflake": "X'{}'",
    "databricks": "X'{}'",
    "postgres": "decode('{}', 'hex')",
    "pgvector": "decode('{}', 'hex')",
    "paradedb": "decode('{}', 'hex')",
    "pg_textsearch": "decode('{}', 'hex')",
    "oracle": "HEXTORAW('{}')",
    "tsql": "0x{}",
    "bigquery": "FROM_HEX('{}')",
    "spanner": "FROM_HEX('{}')",
    "duckdb": "UNHEX('{}')",
    "db2": "BX'{}'",
    "teradata": "'{}'XB",
}
_DIALECT_LITERAL_ALIASES: Final[dict[str, str]] = {
    "mariadb": "mysql",
    "postgresql": "postgres",
    "cockroach": "postgres",
    "cockroachdb": "postgres",
    "mssql": "tsql",
    "sqlserver": "tsql",
    "sybase": "tsql",
    "ase": "tsql",
    "sqlanywhere": "tsql",
    "vantage": "teradata",
}
_ANSI_LITERAL_DIALECTS: Final[frozenset[str]] = frozenset({
    "postgres",
    "pgvector",
    "paradedb",
    "pg_textsearch",
    "spangres",
    "sqlite",
    "duckdb",
    "oracle",
    "tsql",
    "db2",
    "teradata",
})
_POSTGRES_ESCAPE_STRING_DIALECTS: Final[frozenset[str]] = frozenset({
    "postgres",
    "pgvector",
    "paradedb",
    "pg_textsearch",
    "redshift",
})

_FIRST_PRINTABLE_ORDINAL: Final = 0x20
_GOOGLESQL_LITERAL_DIALECTS: Final[frozenset[str]] = frozenset({"spanner", "bigquery"})
_GOOGLESQL_ESCAPES: Final[dict[str, str]] = {"\\": "\\\\", "'": "\\'", "\n": "\\n", "\r": "\\r", "\t": "\\t"}

_ORDERED_PARAM_INFO_MIN_SIZE: Final = 2
_PLACEHOLDER_CACHE_SIZE: Final[int] = 256
_NUMERIC_PLACEHOLDERS: Final[tuple[str, ...]] = tuple(f"${i}" for i in range(1, _PLACEHOLDER_CACHE_SIZE + 1))
_POS_COLON_PLACEHOLDERS: Final[tuple[str, ...]] = tuple(f":{i}" for i in range(1, _PLACEHOLDER_CACHE_SIZE + 1))
_INDEX_NAMES: Final[tuple[str, ...]] = tuple(str(i) for i in range(1, _PLACEHOLDER_CACHE_SIZE + 1))
_OCCURRENCE_KEYED_STYLES: Final[frozenset[ParameterStyle]] = frozenset({
    ParameterStyle.QMARK,
    ParameterStyle.POSITIONAL_PYFORMAT,
})
_INDEX_STYLES: Final[frozenset[ParameterStyle]] = frozenset({ParameterStyle.NUMERIC, ParameterStyle.POSITIONAL_COLON})
_SEQ_POS_COPY: Final[int] = 0
_SEQ_POS_SIMPLE: Final[int] = 1
_SEQ_POS_EXPLICIT: Final[int] = 2
_SEQ_POS_SLOTS: Final[int] = 3
_ARITY_TWO: Final[int] = 2
_ARITY_THREE: Final[int] = 3
_ARITY_FOUR: Final[int] = 4
_ARITY_FIVE: Final[int] = 5
_ARITY_SIX: Final[int] = 6


@mypyc_attr(allow_interpreted_subclasses=False)
class ParameterConverter:
    """Parameter style conversion helper."""

    __slots__ = ("_overrides_public_conversion", "validator")

    def __init__(self, validator: "ParameterValidator | None" = None) -> None:
        self.validator = validator or ParameterValidator()
        converter_type = type(self)
        self._overrides_public_conversion = (
            converter_type.convert_placeholder_style is not ParameterConverter.convert_placeholder_style
            or converter_type.convert_parameter_info_style is not ParameterConverter.convert_parameter_info_style
        )

    def convert_placeholder_style(
        self,
        sql: str,
        parameters: "ParameterPayload",
        target_style: "ParameterStyle",
        is_many: bool = False,
        *,
        dialect: "str | None" = None,
        strict_named_parameters: bool = True,
        param_info: "list[ParameterInfo] | None" = None,
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None" = None,
    ) -> "tuple[str, ConvertedParameters]":
        extracted_param_info = (
            param_info if param_info is not None else self.validator.extract_parameters(sql, dialect=dialect)
        )

        if target_style == ParameterStyle.STATIC:
            return self._embed_static_parameters(sql, parameters, extracted_param_info, dialect), None

        converted_sql, converted_parameters, _ = self._convert_builtin(
            sql,
            parameters,
            target_style,
            is_many,
            strict_named_parameters=strict_named_parameters,
            param_info=extracted_param_info,
            precomputed_plan=precomputed_plan,
        )
        return converted_sql, converted_parameters

    def convert_parameter_info_style(
        self,
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None" = None,
    ) -> "list[ParameterInfo]":
        _, converted_param_info = self._render_conversion(
            "", param_info, target_style, precomputed_plan, collect_metadata=True
        )
        return converted_param_info

    def _build_conversion_plan(
        self, param_info: "list[ParameterInfo]", target_style: "ParameterStyle"
    ) -> "tuple[list[ParameterInfo], dict[str, int]]":
        ordered_params = _ordered_parameter_info(param_info)

        unique_params: dict[str, int] = {}
        for param in ordered_params:
            param_key = _parameter_lookup_key(param)
            if param_key not in unique_params:
                unique_params[param_key] = len(unique_params)

        return ordered_params, unique_params

    def _render_conversion(
        self,
        sql: str,
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None" = None,
        *,
        collect_metadata: bool = False,
    ) -> "tuple[str, list[ParameterInfo]]":
        """Rewrite placeholders to the target style and describe them in one traversal.

        Returns the rendered SQL and the converted parameter metadata (empty unless
        ``collect_metadata`` is true).
        """
        if _HAS_LIBRT_STRINGS:
            return self._render_conversion_writer(
                sql, param_info, target_style, precomputed_plan, collect_metadata=collect_metadata
            )
        return self._render_conversion_segments(
            sql, param_info, target_style, precomputed_plan, collect_metadata=collect_metadata
        )

    def _render_conversion_writer(
        self,
        sql: str,
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None" = None,
        *,
        collect_metadata: bool = False,
    ) -> "tuple[str, list[ParameterInfo]]":
        """Render placeholder conversion using ``librt.strings.StringWriter``."""
        writer = StringWriter()
        last_end = 0
        converted_param_info: list[ParameterInfo] = []
        delta = 0

        if target_style is ParameterStyle.QMARK or target_style is ParameterStyle.POSITIONAL_PYFORMAT:
            ordered_params = (
                precomputed_plan[0] if precomputed_plan is not None else _ordered_parameter_info(param_info)
            )
            const_placeholder = "?" if target_style is ParameterStyle.QMARK else "%s"
            const_len = len(const_placeholder)
            for param in ordered_params:
                if param.position > last_end:
                    writer.write(sql[last_end : param.position])
                writer.write(const_placeholder)
                old_len = len(param.placeholder_text)
                last_end = param.position + old_len
                if collect_metadata:
                    converted_param_info.append(
                        ParameterInfo(
                            name=None,
                            style=target_style,
                            position=param.position + delta,
                            ordinal=param.ordinal,
                            placeholder_text=const_placeholder,
                        )
                    )
                    delta += const_len - old_len
            if last_end < len(sql):
                writer.write(sql[last_end:])
            return writer.getvalue(), converted_param_info

        if target_style is ParameterStyle.POSITIONAL_COLON:
            return self._render_positional_colon_writer(
                sql, param_info, precomputed_plan, collect_metadata=collect_metadata
            )

        if target_style is ParameterStyle.NUMERIC:
            if precomputed_plan is not None:
                ordered_params, unique_params = precomputed_plan
            else:
                ordered_params, unique_params = self._build_conversion_plan(param_info, target_style)
            explicit_indexes = _uses_explicit_indexes(param_info)
            for param in ordered_params:
                explicit_index = _explicit_index(param) if explicit_indexes else -1
                converted_index = explicit_index if explicit_index >= 0 else unique_params[_parameter_lookup_key(param)]
                if 0 <= converted_index < _PLACEHOLDER_CACHE_SIZE:
                    new_placeholder = _NUMERIC_PLACEHOLDERS[converted_index]
                    name: str | None = _INDEX_NAMES[converted_index]
                else:
                    index_str = str(converted_index + 1)
                    new_placeholder = f"${index_str}"
                    name = index_str
                if param.position > last_end:
                    writer.write(sql[last_end : param.position])
                writer.write(new_placeholder)
                old_len = len(param.placeholder_text)
                last_end = param.position + old_len
                if collect_metadata:
                    converted_param_info.append(
                        ParameterInfo(
                            name=name,
                            style=target_style,
                            position=param.position + delta,
                            ordinal=param.ordinal,
                            placeholder_text=new_placeholder,
                        )
                    )
                    delta += len(new_placeholder) - old_len
            if last_end < len(sql):
                writer.write(sql[last_end:])
            return writer.getvalue(), converted_param_info

        if target_style is ParameterStyle.NAMED_COLON:
            named_prefix = ":"
            is_pyformat = False
        elif target_style is ParameterStyle.NAMED_AT:
            named_prefix = "@"
            is_pyformat = False
        elif target_style is ParameterStyle.NAMED_DOLLAR:
            named_prefix = "$"
            is_pyformat = False
        elif target_style is ParameterStyle.NAMED_PYFORMAT:
            named_prefix = "%("
            is_pyformat = True
        else:
            msg = f"Unsupported target parameter style: {target_style}"
            raise ValueError(msg)

        ordered_params = precomputed_plan[0] if precomputed_plan is not None else _ordered_parameter_info(param_info)
        names_by_key = _named_parameter_names(param_info)
        for param in ordered_params:
            named_key = names_by_key[_parameter_lookup_key(param)]
            if param.position > last_end:
                writer.write(sql[last_end : param.position])
            old_len = len(param.placeholder_text)
            last_end = param.position + old_len
            if collect_metadata:
                new_placeholder = f"%({named_key})s" if is_pyformat else f"{named_prefix}{named_key}"
                writer.write(new_placeholder)
                converted_param_info.append(
                    ParameterInfo(
                        name=named_key,
                        style=target_style,
                        position=param.position + delta,
                        ordinal=param.ordinal,
                        placeholder_text=new_placeholder,
                    )
                )
                delta += len(new_placeholder) - old_len
            elif is_pyformat:
                writer.write("%(")
                writer.write(named_key)
                writer.write(")s")
            else:
                writer.write(named_prefix)
                writer.write(named_key)

        if last_end < len(sql):
            writer.write(sql[last_end:])
        return writer.getvalue(), converted_param_info

    def _render_positional_colon_writer(
        self,
        sql: str,
        param_info: "list[ParameterInfo]",
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None",
        *,
        collect_metadata: bool,
    ) -> "tuple[str, list[ParameterInfo]]":
        """Render occurrence-bound ``:1, :2, ...`` placeholders using ``StringWriter``."""
        writer = StringWriter()
        last_end = 0
        converted_param_info: list[ParameterInfo] = []
        delta = 0
        ordered_params = precomputed_plan[0] if precomputed_plan is not None else _ordered_parameter_info(param_info)
        for idx, param in enumerate(ordered_params):
            if idx < _PLACEHOLDER_CACHE_SIZE:
                new_placeholder = _POS_COLON_PLACEHOLDERS[idx]
                name = _INDEX_NAMES[idx]
            else:
                index_str = str(idx + 1)
                new_placeholder = f":{index_str}"
                name = index_str
            if param.position > last_end:
                writer.write(sql[last_end : param.position])
            writer.write(new_placeholder)
            old_len = len(param.placeholder_text)
            last_end = param.position + old_len
            if collect_metadata:
                converted_param_info.append(
                    ParameterInfo(
                        name=name,
                        style=ParameterStyle.POSITIONAL_COLON,
                        position=param.position + delta,
                        ordinal=param.ordinal,
                        placeholder_text=new_placeholder,
                    )
                )
                delta += len(new_placeholder) - old_len
        if last_end < len(sql):
            writer.write(sql[last_end:])
        return writer.getvalue(), converted_param_info

    def _render_conversion_segments(
        self,
        sql: str,
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None" = None,
        *,
        collect_metadata: bool = False,
    ) -> "tuple[str, list[ParameterInfo]]":
        """Render placeholder conversion using the pure-Python ``list[str]`` fallback."""
        segments: list[str] = []
        last_end = 0
        converted_param_info: list[ParameterInfo] = []
        delta = 0

        if target_style is ParameterStyle.QMARK or target_style is ParameterStyle.POSITIONAL_PYFORMAT:
            ordered_params = (
                precomputed_plan[0] if precomputed_plan is not None else _ordered_parameter_info(param_info)
            )
            const_placeholder = "?" if target_style is ParameterStyle.QMARK else "%s"
            const_len = len(const_placeholder)
            for param in ordered_params:
                segments.append(sql[last_end : param.position])
                segments.append(const_placeholder)
                old_len = len(param.placeholder_text)
                last_end = param.position + old_len
                if collect_metadata:
                    converted_param_info.append(
                        ParameterInfo(
                            name=None,
                            style=target_style,
                            position=param.position + delta,
                            ordinal=param.ordinal,
                            placeholder_text=const_placeholder,
                        )
                    )
                    delta += const_len - old_len
            segments.append(sql[last_end:])
            return "".join(segments), converted_param_info

        if target_style is ParameterStyle.POSITIONAL_COLON:
            ordered_params = (
                precomputed_plan[0] if precomputed_plan is not None else _ordered_parameter_info(param_info)
            )
            for idx, param in enumerate(ordered_params):
                if idx < _PLACEHOLDER_CACHE_SIZE:
                    new_placeholder = _POS_COLON_PLACEHOLDERS[idx]
                    name: str | None = _INDEX_NAMES[idx]
                else:
                    index_str = str(idx + 1)
                    new_placeholder = f":{index_str}"
                    name = index_str
                segments.append(sql[last_end : param.position])
                segments.append(new_placeholder)
                old_len = len(param.placeholder_text)
                last_end = param.position + old_len
                if collect_metadata:
                    converted_param_info.append(
                        ParameterInfo(
                            name=name,
                            style=target_style,
                            position=param.position + delta,
                            ordinal=param.ordinal,
                            placeholder_text=new_placeholder,
                        )
                    )
                    delta += len(new_placeholder) - old_len
            segments.append(sql[last_end:])
            return "".join(segments), converted_param_info

        if target_style is ParameterStyle.NUMERIC:
            if precomputed_plan is not None:
                ordered_params, unique_params = precomputed_plan
            else:
                ordered_params, unique_params = self._build_conversion_plan(param_info, target_style)
            explicit_indexes = _uses_explicit_indexes(param_info)
            for param in ordered_params:
                explicit_index = _explicit_index(param) if explicit_indexes else -1
                converted_index = explicit_index if explicit_index >= 0 else unique_params[_parameter_lookup_key(param)]
                if 0 <= converted_index < _PLACEHOLDER_CACHE_SIZE:
                    new_placeholder = _NUMERIC_PLACEHOLDERS[converted_index]
                    name = _INDEX_NAMES[converted_index]
                else:
                    index_str = str(converted_index + 1)
                    new_placeholder = f"${index_str}"
                    name = index_str
                segments.append(sql[last_end : param.position])
                segments.append(new_placeholder)
                old_len = len(param.placeholder_text)
                last_end = param.position + old_len
                if collect_metadata:
                    converted_param_info.append(
                        ParameterInfo(
                            name=name,
                            style=target_style,
                            position=param.position + delta,
                            ordinal=param.ordinal,
                            placeholder_text=new_placeholder,
                        )
                    )
                    delta += len(new_placeholder) - old_len
            segments.append(sql[last_end:])
            return "".join(segments), converted_param_info

        if target_style is ParameterStyle.NAMED_COLON:
            named_prefix = ":"
            is_pyformat = False
        elif target_style is ParameterStyle.NAMED_AT:
            named_prefix = "@"
            is_pyformat = False
        elif target_style is ParameterStyle.NAMED_DOLLAR:
            named_prefix = "$"
            is_pyformat = False
        elif target_style is ParameterStyle.NAMED_PYFORMAT:
            named_prefix = "%("
            is_pyformat = True
        else:
            msg = f"Unsupported target parameter style: {target_style}"
            raise ValueError(msg)

        ordered_params = precomputed_plan[0] if precomputed_plan is not None else _ordered_parameter_info(param_info)
        names_by_key = _named_parameter_names(param_info)
        for param in ordered_params:
            named_key = names_by_key[_parameter_lookup_key(param)]
            new_placeholder = f"%({named_key})s" if is_pyformat else f"{named_prefix}{named_key}"
            segments.append(sql[last_end : param.position])
            segments.append(new_placeholder)
            old_len = len(param.placeholder_text)
            last_end = param.position + old_len
            if collect_metadata:
                converted_param_info.append(
                    ParameterInfo(
                        name=named_key,
                        style=target_style,
                        position=param.position + delta,
                        ordinal=param.ordinal,
                        placeholder_text=new_placeholder,
                    )
                )
                delta += len(new_placeholder) - old_len

        segments.append(sql[last_end:])
        return "".join(segments), converted_param_info

    def _convert_builtin(
        self,
        sql: str,
        parameters: "ParameterPayload",
        target_style: "ParameterStyle",
        is_many: bool,
        *,
        strict_named_parameters: bool,
        param_info: "list[ParameterInfo]",
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None",
        preserve_original_batch: bool = False,
        collect_metadata: bool = False,
    ) -> "tuple[str, ConvertedParameters, list[ParameterInfo]]":
        """Convert placeholders and parameters without dispatching through overridable methods."""
        current_style = self._single_parameter_style(param_info)
        if (
            current_style is not None
            and target_style == current_style
            and (
                target_style is not ParameterStyle.POSITIONAL_COLON
                or all(param.name == str(idx + 1) for idx, param in enumerate(param_info))
            )
        ):
            converted_sql = sql
            converted_param_info = param_info if collect_metadata else []
        else:
            converted_sql, converted_param_info = self._render_conversion(
                sql, param_info, target_style, precomputed_plan, collect_metadata=collect_metadata
            )

        converted_parameters = self._convert_parameter_format(
            parameters,
            param_info,
            target_style,
            parameters,
            preserve_parameter_format=True,
            is_many=is_many,
            strict_named_parameters=strict_named_parameters,
            preserve_original_batch=preserve_original_batch,
        )
        return converted_sql, converted_parameters, converted_param_info

    def _convert_with_metadata(
        self,
        sql: str,
        parameters: "ParameterPayload",
        target_style: "ParameterStyle",
        is_many: bool = False,
        *,
        strict_named_parameters: bool = True,
        param_info: "list[ParameterInfo] | None" = None,
        precomputed_plan: "tuple[list[ParameterInfo], dict[str, int]] | None" = None,
        preserve_original_batch: bool = False,
        dialect: str | None = None,
    ) -> "tuple[str, ConvertedParameters, list[ParameterInfo]]":
        """Convert placeholder style and return SQL, parameters, and metadata together."""
        extracted_param_info = (
            param_info if param_info is not None else self.validator.extract_parameters(sql, dialect=dialect)
        )

        if self._overrides_public_conversion:
            converted_sql, converted_parameters = self.convert_placeholder_style(
                sql,
                parameters,
                target_style,
                is_many,
                dialect=dialect,
                strict_named_parameters=strict_named_parameters,
                param_info=extracted_param_info,
                precomputed_plan=precomputed_plan,
            )
            converted_param_info = self.convert_parameter_info_style(
                extracted_param_info, target_style, precomputed_plan=precomputed_plan
            )
            if preserve_original_batch and is_many and isinstance(parameters, (list, tuple)):
                return converted_sql, parameters, converted_param_info
            return converted_sql, converted_parameters, converted_param_info

        return self._convert_builtin(
            sql,
            parameters,
            target_style,
            is_many,
            strict_named_parameters=strict_named_parameters,
            param_info=extracted_param_info,
            precomputed_plan=precomputed_plan,
            preserve_original_batch=preserve_original_batch,
            collect_metadata=True,
        )

    def _convert_sequence_to_dict(
        self,
        parameters: "ParameterSequence",
        param_info: "list[ParameterInfo]",
        names_by_key: "dict[str, str] | None" = None,
    ) -> "NamedParameterOutput":
        plan = self._build_sequence_to_dict_plan(param_info, names_by_key)
        return self._apply_sequence_to_dict_plan(parameters, plan)

    def _align_mapping_for_named_style(
        self,
        parameters: "Mapping[str, Any]",
        param_info: "list[ParameterInfo]",
        strict_named_parameters: bool = True,
        *,
        names_by_key: "dict[str, str] | None" = None,
        expected_names: "set[str] | None" = None,
    ) -> "NamedParameterOutput":
        """Align a mapping with the placeholder names of a named-style target."""
        resolved_names = names_by_key if names_by_key is not None else _named_parameter_names(param_info)
        resolved_expected = expected_names if expected_names is not None else set(resolved_names.values())
        if resolved_expected.issubset(parameters.keys()):
            return dict(parameters)
        reserved_keys = self._named_placeholder_keys(param_info)
        if not reserved_keys or all(param.style in _NAMED_STYLES for param in param_info):
            return self._convert_sequence_to_dict(list(parameters.values()), param_info, names_by_key=resolved_names)

        if strict_named_parameters:
            missing_names = self._missing_named_parameters(param_info, parameters)
            if missing_names:
                msg = f"Missing named parameter(s): {', '.join(missing_names)}"
                raise SQLSpecError(msg)
        positional_keys = [key for key in parameters if key not in reserved_keys]
        positional_ranks: dict[str, int] = {}
        aligned: dict[str, Any] = {}
        for param in param_info:
            target_name = resolved_names[_parameter_lookup_key(param)]
            if target_name in aligned:
                continue
            if param.style in _NAMED_STYLES:
                if param.name is not None and param.name in parameters:
                    aligned[target_name] = parameters[param.name]
                elif param.placeholder_text in parameters:
                    aligned[target_name] = parameters[param.placeholder_text]
                continue
            if target_name not in positional_ranks:
                positional_ranks[target_name] = len(positional_ranks)
            value, found = self._lookup_positional_value(
                param, parameters, positional_ranks[target_name], positional_keys
            )
            if found:
                aligned[target_name] = value
            elif strict_named_parameters:
                raise SQLSpecError(self._missing_positional_message(param))
        return aligned

    def _lookup_parameter_value(
        self,
        param: "ParameterInfo",
        parameters: "ParameterMapping",
        param_keys: "list[str]",
        fallback_keys: "list[str] | None" = None,
    ) -> "tuple[object | None, bool, list[str] | None]":
        if param.name and param.name in parameters:
            return parameters[param.name], True, fallback_keys
        if param.placeholder_text in parameters:
            return parameters[param.placeholder_text], True, fallback_keys

        if f"param_{param.ordinal}" in parameters:
            return parameters[f"param_{param.ordinal}"], True, fallback_keys

        ordinal_key = str(param.ordinal + 1)
        if ordinal_key in parameters:
            return parameters[ordinal_key], True, fallback_keys

        if fallback_keys is None:
            try:
                fallback_keys = list(parameters.keys())
            except AttributeError:
                fallback_keys = []

        if fallback_keys and param.ordinal < len(fallback_keys):
            key = fallback_keys[param.ordinal]
            if key in parameters:
                return parameters[key], True, fallback_keys

        return None, False, fallback_keys

    def _lookup_positional_value(
        self,
        param: "ParameterInfo",
        parameters: "ParameterMapping",
        positional_index: int,
        positional_keys: "list[str]",
    ) -> "tuple[object | None, bool]":
        """Resolve a nameless or index-style placeholder from a mapping.

        ``positional_keys`` holds the mapping keys that are not claimed by a named placeholder
        of the same statement, so a named value is never bound to a positional placeholder.
        """
        if param.name and param.name in parameters:
            return parameters[param.name], True
        if param.placeholder_text in parameters:
            return parameters[param.placeholder_text], True
        if f"param_{param.ordinal}" in positional_keys:
            return parameters[f"param_{param.ordinal}"], True
        ordinal_key = str(param.ordinal + 1)
        if ordinal_key in positional_keys:
            return parameters[ordinal_key], True
        if 0 <= positional_index < len(positional_keys):
            return parameters[positional_keys[positional_index]], True
        return None, False

    def _missing_named_parameters(
        self, param_info: "list[ParameterInfo]", parameters: "ParameterMapping"
    ) -> "list[str]":
        missing: list[str] = []
        for param in param_info:
            if param.style not in _NAMED_STYLES or not param.name:
                continue
            if param.name in parameters or param.placeholder_text in parameters:
                continue
            missing.append(param.name)
        return sorted(set(missing))

    def _validate_batch_named_parameters(self, param_info: "list[ParameterInfo]", parameters: "Sequence[Any]") -> None:
        """Validate named parameters across batch rows in original order."""
        for param_set in parameters:
            if type(param_set) is dict or (
                type(param_set) is not list and type(param_set) is not tuple and isinstance(param_set, Mapping)
            ):
                missing_names = self._missing_named_parameters(param_info, param_set)
                if missing_names:
                    msg = f"Missing named parameter(s): {', '.join(missing_names)}"
                    raise SQLSpecError(msg)

    def _preserve_original_format(
        self, param_values: "list[Any]", original_parameters: object
    ) -> "PositionalParameterOutput":
        if isinstance(original_parameters, list):
            return param_values
        return tuple(param_values)

    def _convert_batch_named_format(
        self,
        parameters: "Sequence[Any]",
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        preserve_parameter_format: bool,
        strict_named_parameters: bool,
    ) -> "list[Any]":
        """Convert batch rows for a named target style reusing statement-level lookup metadata."""
        normalized_sets: list[Any] = []
        names_by_key = _named_parameter_names(param_info)
        expected_names = set(names_by_key.values())
        seq_to_dict_plan: tuple[bool, int, int, int, tuple[tuple[str, int], ...]] | None = None
        for param_set in parameters:
            row_type = type(param_set)
            if param_set and row_type is dict and expected_names.issubset(param_set.keys()):
                normalized_sets.append(dict(param_set))
            elif param_set and (
                row_type is tuple
                or row_type is list
                or (
                    row_type is not dict and isinstance(param_set, Sequence) and not isinstance(param_set, (str, bytes))
                )
            ):
                if seq_to_dict_plan is None:
                    seq_to_dict_plan = self._build_sequence_to_dict_plan(param_info, names_by_key)
                normalized_sets.append(self._apply_sequence_to_dict_plan(param_set, seq_to_dict_plan))
            elif param_set and (row_type is dict or isinstance(param_set, Mapping)):
                normalized_sets.append(
                    self._align_mapping_for_named_style(
                        cast("Mapping[str, Any]", param_set),
                        param_info,
                        strict_named_parameters,
                        names_by_key=names_by_key,
                        expected_names=expected_names,
                    )
                )
            else:
                normalized_sets.append(
                    self._convert_parameter_format(
                        param_set,
                        param_info,
                        target_style,
                        param_set,
                        preserve_parameter_format,
                        is_many=False,
                        strict_named_parameters=strict_named_parameters,
                    )
                )
        return normalized_sets

    def _convert_batch_positional_pure_named(
        self,
        parameters: "Sequence[Any]",
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        pure_named_order: "tuple[str, ...]",
        preserve_parameter_format: bool,
        strict_named_parameters: bool,
    ) -> "list[Any]":
        """Convert batch rows for a positional target style when all placeholders are named."""
        fast_rows = (
            _extract_dict_rows_fast(parameters, pure_named_order, as_tuple=preserve_parameter_format, skip_empty=True)
            if parameters and type(parameters[0]) is dict
            else None
        )
        if fast_rows is not None:
            return fast_rows
        normalized_sets: list[Any] = []
        seq_to_pos_plan: tuple[int, int, int, tuple[int, ...]] | None = None
        if preserve_parameter_format:
            for param_set in parameters:
                row_type = type(param_set)
                if param_set and row_type is dict:
                    dict_row = cast("dict[str, Any]", param_set)
                    try:
                        normalized_sets.append(_extract_dict_row_tuple(dict_row, pure_named_order))
                        continue
                    except KeyError:
                        pass
                elif param_set and (row_type is tuple or row_type is list):
                    if seq_to_pos_plan is None:
                        seq_to_pos_plan = self._build_sequence_to_positional_plan(param_info, target_style)
                    normalized_sets.append(self._apply_sequence_to_positional_plan(param_set, seq_to_pos_plan))
                    continue
                normalized_sets.append(
                    self._convert_parameter_format(
                        param_set,
                        param_info,
                        target_style,
                        param_set,
                        True,
                        is_many=False,
                        strict_named_parameters=strict_named_parameters,
                    )
                )
            return normalized_sets
        for param_set in parameters:
            row_type = type(param_set)
            if param_set and row_type is dict:
                dict_row = cast("dict[str, Any]", param_set)
                try:
                    normalized_sets.append(_extract_dict_row_list(dict_row, pure_named_order))
                    continue
                except KeyError:
                    pass
            elif param_set and (row_type is tuple or row_type is list):
                if seq_to_pos_plan is None:
                    seq_to_pos_plan = self._build_sequence_to_positional_plan(param_info, target_style)
                normalized_sets.append(self._apply_sequence_to_positional_plan(param_set, seq_to_pos_plan))
                continue
            normalized_sets.append(
                self._convert_parameter_format(
                    param_set,
                    param_info,
                    target_style,
                    param_set,
                    False,
                    is_many=False,
                    strict_named_parameters=strict_named_parameters,
                )
            )
        return normalized_sets

    def _convert_batch_parameter_format(
        self,
        parameters: "Sequence[Any]",
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        preserve_parameter_format: bool,
        strict_named_parameters: bool,
    ) -> "ConvertedParameters":
        """Convert each row of an ``execute_many`` sequence reusing statement-level lookup metadata."""
        if target_style in _NAMED_STYLES:
            normalized_sets = self._convert_batch_named_format(
                parameters, param_info, target_style, preserve_parameter_format, strict_named_parameters
            )
        else:
            pure_named_order = self._pure_named_extraction_order(param_info, target_style)
            if pure_named_order is not None:
                normalized_sets = self._convert_batch_positional_pure_named(
                    parameters,
                    param_info,
                    target_style,
                    pure_named_order,
                    preserve_parameter_format,
                    strict_named_parameters,
                )
            else:
                normalized_sets = []
                seq_to_pos_plan = self._build_sequence_to_positional_plan(param_info, target_style)
                for param_set in parameters:
                    row_type = type(param_set)
                    if param_set and (
                        row_type is tuple
                        or row_type is list
                        or (
                            row_type is not dict
                            and isinstance(param_set, Sequence)
                            and not isinstance(param_set, (str, bytes))
                        )
                    ):
                        normalized_sets.append(self._apply_sequence_to_positional_plan(param_set, seq_to_pos_plan))
                    else:
                        normalized_sets.append(
                            self._convert_parameter_format(
                                param_set,
                                param_info,
                                target_style,
                                param_set,
                                preserve_parameter_format,
                                is_many=False,
                                strict_named_parameters=strict_named_parameters,
                            )
                        )
        if preserve_parameter_format and isinstance(parameters, tuple):
            return tuple(normalized_sets)
        return normalized_sets

    def _convert_mapping_to_positional(
        self,
        parameters: "Mapping[str, Any]",
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        original_parameters: object | None,
        preserve_parameter_format: bool,
        strict_named_parameters: bool,
    ) -> "ConvertedParameters":
        """Convert a single mapping payload into a positional parameter sequence."""
        if type(parameters) is dict:
            pure_named_order = self._pure_named_extraction_order(param_info, target_style)
            if pure_named_order is not None:
                dict_params = cast("dict[str, Any]", parameters)
                try:
                    if (
                        preserve_parameter_format
                        and original_parameters is not None
                        and not isinstance(original_parameters, list)
                    ):
                        return _extract_dict_row_tuple(dict_params, pure_named_order)
                    return _extract_dict_row_list(dict_params, pure_named_order)
                except KeyError:
                    pass

        if strict_named_parameters:
            missing_names = self._missing_named_parameters(param_info, parameters)
            if missing_names:
                msg = f"Missing named parameter(s): {', '.join(missing_names)}"
                raise SQLSpecError(msg)
        unique_params: dict[str, Any] = {}
        param_order: list[str] = []

        fallback_keys: list[str] | None = None
        empty_keys: list[str] = []
        positional_keys: list[str] | None = None
        explicit_indexes = _uses_explicit_indexes(param_info)
        positional_ranks: dict[str, int] = {}
        for param in param_info:
            param_key = param.placeholder_text if param.name else f"{param.placeholder_text}_{param.ordinal}"
            if param_key not in unique_params:
                if param.style in _NAMED_STYLES:
                    value, found, fallback_keys = self._lookup_parameter_value(
                        param, parameters, empty_keys, fallback_keys
                    )
                else:
                    if positional_keys is None:
                        reserved_keys = self._named_placeholder_keys(param_info)
                        positional_keys = [key for key in parameters if key not in reserved_keys]
                    positional_ranks.setdefault(
                        param_key, _explicit_index(param) if explicit_indexes else len(positional_ranks)
                    )
                    value, found = self._lookup_positional_value(
                        param, parameters, positional_ranks[param_key], positional_keys
                    )
                    if not found and strict_named_parameters:
                        raise SQLSpecError(self._missing_positional_message(param))
                if found:
                    unique_params[param_key] = value
                    param_order.append(param_key)

        param_values = self._mapping_values_for_style(
            unique_params, param_order, param_info, target_style, explicit_indexes
        )

        if preserve_parameter_format and original_parameters is not None:
            return self._preserve_original_format(param_values, original_parameters)

        return param_values

    def _convert_parameter_format(
        self,
        parameters: "ParameterPayload",
        param_info: "list[ParameterInfo]",
        target_style: "ParameterStyle",
        original_parameters: object | None = None,
        preserve_parameter_format: bool = False,
        is_many: bool = False,
        *,
        strict_named_parameters: bool = True,
        preserve_original_batch: bool = False,
    ) -> "ConvertedParameters":
        param_type = type(parameters)
        if not parameters or not param_info:
            if parameters is None:
                return None
            if param_type is dict or (
                param_type is not list and param_type is not tuple and isinstance(parameters, Mapping)
            ):
                return dict(parameters)
            if param_type is list:
                return list(cast("list[Any]", parameters))
            if param_type is tuple:
                return tuple(cast("tuple[Any, ...]", parameters))
            if isinstance(parameters, (list, tuple)):
                return list(parameters) if isinstance(parameters, list) else tuple(parameters)
            return None

        if (
            is_many
            and (
                param_type is list
                or param_type is tuple
                or (
                    param_type is not dict
                    and isinstance(parameters, Sequence)
                    and not isinstance(parameters, (str, bytes, bytearray))
                )
            )
            and parameters
        ):
            seq_parameters = cast("Sequence[Any]", parameters)
            if preserve_original_batch and (
                param_type is list or param_type is tuple or isinstance(parameters, (list, tuple))
            ):
                if strict_named_parameters and target_style not in _NAMED_STYLES:
                    self._validate_batch_named_parameters(param_info, seq_parameters)
                return cast("ConvertedParameters", parameters)
            return self._convert_batch_parameter_format(
                seq_parameters, param_info, target_style, preserve_parameter_format, strict_named_parameters
            )

        is_named_style = target_style in _NAMED_STYLES
        if is_named_style:
            if param_type is dict or (
                param_type is not list and param_type is not tuple and isinstance(parameters, Mapping)
            ):
                return self._align_mapping_for_named_style(
                    cast("Mapping[str, Any]", parameters), param_info, strict_named_parameters
                )
            if (
                param_type is list
                or param_type is tuple
                or (isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)))
            ):
                return self._convert_sequence_to_dict(cast("Sequence[Any]", parameters), param_info)

        elif (
            param_type is list
            or param_type is tuple
            or (
                param_type is not dict and isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes))
            )
        ):
            return self._sequence_to_positional(cast("Sequence[Any]", parameters), param_info, target_style)

        elif param_type is dict or isinstance(parameters, Mapping):
            return self._convert_mapping_to_positional(
                cast("Mapping[str, Any]", parameters),
                param_info,
                target_style,
                original_parameters,
                preserve_parameter_format,
                strict_named_parameters,
            )

        return None

    @staticmethod
    def _format_literal(param_value: object | None, dialect: "str | None" = None) -> str:
        """Render a literal for the server's default SQL mode.

        Negative numbers are separated from a preceding minus operator during
        embedding so they never form a ``--`` comment marker. Numeric subclasses
        render via canonical base representations instead of custom ``__str__``
        methods. On PostgreSQL-family dialects, strings containing backslashes
        emit explicit ``E'...'`` escape strings so literals remain safe even when
        ``standard_conforming_strings`` is disabled.
        """
        while isinstance(param_value, (TypedParameter, Enum)):
            param_value = param_value.value
        if param_value is None:
            return "NULL"
        if isinstance(param_value, bool):
            return "TRUE" if param_value else "FALSE"
        if isinstance(param_value, Decimal):
            if not param_value.is_finite():
                msg = "Cannot embed a non-finite number in statically compiled SQL"
                raise SQLSpecError(msg)
            return Decimal.__str__(param_value)
        if isinstance(param_value, float):
            native_float = float(param_value)
            if not isfinite(native_float):
                msg = "Cannot embed a non-finite number in statically compiled SQL"
                raise SQLSpecError(msg)
            return float.__repr__(native_float)
        if isinstance(param_value, int):
            return int.__repr__(int(param_value))
        normalized = dialect.strip().lower() if dialect else None
        literal_dialect = _DIALECT_LITERAL_ALIASES.get(normalized, normalized) if normalized else None
        if isinstance(param_value, (bytes, bytearray, memoryview)):
            template = _BINARY_LITERAL_TEMPLATES.get(literal_dialect)
            if template is None:
                msg = f"Cannot embed a bytes value in statically compiled SQL for dialect '{dialect}'"
                raise SQLSpecError(msg)
            return template.format(bytes(param_value).hex())
        text = str(param_value)
        if literal_dialect is None:
            if "\x00" in text:
                msg = "Cannot embed a string containing NUL characters in statically compiled SQL"
                raise SQLSpecError(msg)
            if "\\" in text:
                msg = "Cannot embed a string containing a backslash in statically compiled SQL without a dialect"
                raise SQLSpecError(msg)
            return "'" + text.replace("'", "''") + "'"
        if literal_dialect in _GOOGLESQL_LITERAL_DIALECTS:
            return ParameterConverter._googlesql_string_literal(text)
        if literal_dialect == "mysql" and "\\" in text:
            if "\x00" in text:
                msg = "Cannot embed a string containing NUL characters in statically compiled SQL"
                raise SQLSpecError(msg)
            return f"_utf8mb4 X'{text.encode('utf-8').hex().upper()}'"
        if literal_dialect in _POSTGRES_ESCAPE_STRING_DIALECTS:
            if "\x00" in text:
                msg = "Cannot embed a string containing NUL characters in statically compiled SQL"
                raise SQLSpecError(msg)
            if "\\" in text:
                escaped = text.replace("\\", "\\\\").replace("'", "''")
                return f"E'{escaped}'"
            return "'" + text.replace("'", "''") + "'"
        if literal_dialect in _ANSI_LITERAL_DIALECTS:
            if "\x00" in text:
                msg = "Cannot embed a string containing NUL characters in statically compiled SQL"
                raise SQLSpecError(msg)
            return "'" + text.replace("'", "''") + "'"
        try:
            rendered = exp.Literal.string(text).sql(dialect=literal_dialect, copy=False)
        except ValueError as exc:
            msg = f"Cannot embed a string value in statically compiled SQL for dialect '{dialect}'"
            raise with_cause(SQLSpecError(msg), exc) from exc
        if "\x00" in rendered:
            msg = "Cannot embed a string containing NUL characters in statically compiled SQL"
            raise SQLSpecError(msg)
        return rendered

    def _embed_static_parameters(
        self, sql: str, parameters: "ParameterPayload", param_info: "list[ParameterInfo]", dialect: "str | None" = None
    ) -> str:
        if not param_info:
            return sql
        if (
            (
                type(parameters) is dict
                or (type(parameters) is not list and type(parameters) is not tuple and isinstance(parameters, Mapping))
            )
            and any(param.style in _NAMED_STYLES for param in param_info)
            and any(param.style not in _NAMED_STYLES for param in param_info)
        ):
            parameters = self._convert_parameter_format(parameters, param_info, ParameterStyle.NUMERIC)

        unique_params: dict[str, int] = {}
        for param in param_info:
            if param.style in _OCCURRENCE_KEYED_STYLES or not param.name:
                param_key = f"{param.placeholder_text}_{param.ordinal}"
            else:
                param_key = param.placeholder_text

            if param_key not in unique_params:
                unique_params[param_key] = len(unique_params)
        explicit_indexes = _uses_explicit_indexes(param_info)

        segments: list[str] = []
        last_start = len(sql)
        for param in param_info[::-1]:
            param_value = self._parameter_value(parameters, param, unique_params, explicit_indexes)
            literal = self._format_literal(param_value, dialect)
            if literal.startswith("-") and param.position > 0 and sql[param.position - 1] == "-":
                literal = f" {literal}"
            segments.extend((sql[param.position + len(param.placeholder_text) : last_start], literal))
            last_start = param.position
        segments.append(sql[:last_start])
        segments.reverse()
        return "".join(segments)

    def _parameter_value(
        self,
        parameters: "ParameterPayload",
        param: "ParameterInfo",
        unique_params: "dict[str, int]",
        explicit_indexes: bool = False,
    ) -> Any:
        if param.style in _OCCURRENCE_KEYED_STYLES or not param.name:
            param_key = f"{param.placeholder_text}_{param.ordinal}"
        else:
            param_key = param.placeholder_text

        unique_ordinal = unique_params.get(param_key)
        if unique_ordinal is None:
            msg = f"Missing value for placeholder '{param.placeholder_text}' in statically compiled SQL"
            raise SQLSpecError(msg)

        if explicit_indexes:
            unique_ordinal = _explicit_index(param)

        param_type = type(parameters)
        if param_type is dict or (
            param_type is not list and param_type is not tuple and isinstance(parameters, Mapping)
        ):
            mapping_params = cast("Mapping[str, Any]", parameters)
            if param.name and param.name in mapping_params:
                return mapping_params[param.name]
            if param.placeholder_text in mapping_params:
                return mapping_params[param.placeholder_text]
            if f"param_{unique_ordinal}" in mapping_params:
                return mapping_params[f"param_{unique_ordinal}"]
            if str(unique_ordinal + 1) in mapping_params:
                return mapping_params[str(unique_ordinal + 1)]
        elif (
            param_type is list
            or param_type is tuple
            or (isinstance(parameters, Sequence) and not isinstance(parameters, (str, bytes)))
        ):
            seq_parameters = cast("Sequence[Any]", parameters)
            if unique_ordinal < len(seq_parameters):
                return seq_parameters[unique_ordinal]

        msg = f"Missing value for placeholder '{param.placeholder_text}' in statically compiled SQL"
        raise SQLSpecError(msg)

    @staticmethod
    def _googlesql_string_literal(text: str) -> str:
        """Render a GoogleSQL single-quoted string literal using backslash escapes."""
        pieces: list[str] = []
        for char in text:
            escaped = _GOOGLESQL_ESCAPES.get(char)
            if escaped is not None:
                pieces.append(escaped)
            elif ord(char) < _FIRST_PRINTABLE_ORDINAL:
                pieces.append(f"\\x{ord(char):02x}")
            else:
                pieces.append(char)
        return "'" + "".join(pieces) + "'"

    @staticmethod
    def _pure_named_extraction_order(
        param_info: "list[ParameterInfo]", target_style: "ParameterStyle"
    ) -> "tuple[str, ...] | None":
        """Return ordered parameter names when every placeholder is a named style."""
        if not param_info:
            return None
        if target_style in _EXPANDING_POSITIONAL_STYLES:
            names: list[str] = []
            for param in param_info:
                if param.style not in _NAMED_STYLES or not param.name:
                    return None
                names.append(param.name)
            return tuple(names)
        seen_placeholders: set[str] = set()
        unique_names: list[str] = []
        for param in param_info:
            if param.style not in _NAMED_STYLES or not param.name:
                return None
            placeholder = param.placeholder_text
            if placeholder not in seen_placeholders:
                seen_placeholders.add(placeholder)
                unique_names.append(param.name)
        return tuple(unique_names)

    @staticmethod
    def _single_parameter_style(param_info: "list[ParameterInfo]") -> "ParameterStyle | None":
        if not param_info:
            return None

        style = param_info[0].style
        for param in param_info[1:]:
            if param.style != style:
                return None
        return style

    @staticmethod
    def _missing_positional_message(param: "ParameterInfo") -> str:
        return (
            f"Missing value for positional placeholder {param.placeholder_text!r} "
            f"(placeholder {param.ordinal + 1}); values supplied for named "
            "parameters are not bound to positional placeholders."
        )

    @staticmethod
    def _named_placeholder_keys(param_info: "list[ParameterInfo]") -> "set[str]":
        keys: set[str] = set()
        for param in param_info:
            if param.style in _NAMED_STYLES and param.name:
                keys.add(param.name)
                keys.add(param.placeholder_text)
        return keys

    @staticmethod
    def _build_sequence_to_dict_plan(
        param_info: "list[ParameterInfo]", names_by_key: "dict[str, str] | None" = None
    ) -> "tuple[bool, int, int, int, tuple[tuple[str, int], ...]]":
        """Precompute statement-level sequence-to-dict index plan reusable across batch rows."""
        explicit_indexes = _uses_explicit_indexes(param_info)
        explicit_distinct = 0
        max_explicit_index = -1
        if explicit_indexes:
            indexes = {_explicit_index(param) for param in param_info}
            explicit_distinct = len(indexes)
            max_explicit_index = max(indexes)
        slots: dict[str, int] = {}
        lookup_keys: list[str] = []
        for param in param_info:
            lookup_key = _parameter_lookup_key(param)
            lookup_keys.append(lookup_key)
            if lookup_key not in slots:
                slots[lookup_key] = len(slots)
        expected_slots = len(slots)
        resolved_names = names_by_key if names_by_key is not None else _named_parameter_names(param_info)
        seen_names: set[str] = set()
        pairs: list[tuple[str, int]] = []
        for param, lookup_key in zip(param_info, lookup_keys, strict=True):
            explicit_index = _explicit_index(param) if explicit_indexes else -1
            source_index = explicit_index if explicit_index >= 0 else slots[lookup_key]
            name = resolved_names[lookup_key]
            if name not in seen_names:
                seen_names.add(name)
                pairs.append((name, source_index))
        return (explicit_indexes, explicit_distinct, max_explicit_index, expected_slots, tuple(pairs))

    @staticmethod
    def _apply_sequence_to_dict_plan(
        parameters: "ParameterSequence", plan: "tuple[bool, int, int, int, tuple[tuple[str, int], ...]]"
    ) -> "NamedParameterOutput":
        """Apply a precomputed sequence-to-dict plan to a single sequence row."""
        explicit_indexes, explicit_distinct, max_explicit_index, expected_slots, key_index_pairs = plan
        param_len = len(parameters)
        if explicit_indexes and (param_len != explicit_distinct or max_explicit_index >= param_len):
            msg = (
                f"Parameter count mismatch: {param_len} parameters provided but "
                f"{explicit_distinct} distinct positional indexes referenced."
            )
            raise SQLSpecError(msg)
        if param_len != expected_slots:
            msg = f"Parameter count mismatch: {param_len} parameters provided but {expected_slots} placeholders referenced."
            raise SQLSpecError(msg)
        return {name: parameters[source_index] for name, source_index in key_index_pairs if source_index < param_len}

    @staticmethod
    def _build_sequence_to_positional_plan(
        param_info: "list[ParameterInfo]", target_style: "ParameterStyle"
    ) -> "tuple[int, int, int, tuple[int, ...]]":
        """Precompute statement-level sequence-to-positional expansion plan reusable across batch rows."""
        if target_style not in _EXPANDING_POSITIONAL_STYLES:
            return (_SEQ_POS_COPY, 0, -1, ())
        all_simple_occurrence = True
        for idx, param in enumerate(param_info):
            if param.style not in _OCCURRENCE_KEYED_STYLES or param.ordinal != idx:
                all_simple_occurrence = False
                break
        if all_simple_occurrence:
            return (_SEQ_POS_SIMPLE, len(param_info), -1, ())
        if _uses_explicit_indexes(param_info):
            explicit_order = [_explicit_index(param) for param in param_info]
            indexes = set(explicit_order)
            return (_SEQ_POS_EXPLICIT, len(indexes), max(indexes), tuple(explicit_order))
        slots: dict[str, int] = {}
        slot_order: list[int] = []
        for param in param_info:
            key = _parameter_lookup_key(param)
            if key not in slots:
                slots[key] = len(slots)
            slot_order.append(slots[key])
        return (_SEQ_POS_SLOTS, len(slots), -1, tuple(slot_order))

    @staticmethod
    def _apply_sequence_to_positional_plan(
        parameters: "Sequence[Any]", plan: "tuple[int, int, int, tuple[int, ...]]"
    ) -> "list[Any] | tuple[Any, ...]":
        """Apply a precomputed sequence-to-positional plan to a single sequence row."""
        mode, expected_count, max_explicit_index, order = plan
        if mode == _SEQ_POS_COPY:
            return list(parameters) if isinstance(parameters, list) else tuple(parameters)
        param_len = len(parameters)
        if mode == _SEQ_POS_SIMPLE:
            if param_len != expected_count:
                msg = (
                    f"Parameter count mismatch: {param_len} parameters provided but "
                    f"{expected_count} placeholders referenced."
                )
                raise SQLSpecError(msg)
            return list(parameters) if isinstance(parameters, list) else tuple(parameters)
        if mode == _SEQ_POS_EXPLICIT:
            if param_len != expected_count or max_explicit_index >= param_len:
                msg = (
                    f"Parameter count mismatch: {param_len} parameters provided but "
                    f"{expected_count} distinct positional indexes referenced."
                )
                raise SQLSpecError(msg)
        elif param_len != expected_count:
            msg = (
                f"Parameter count mismatch: {param_len} parameters provided but "
                f"{expected_count} placeholders referenced."
            )
            raise SQLSpecError(msg)
        expanded = [parameters[index] for index in order]
        return expanded if isinstance(parameters, list) else tuple(expanded)

    @staticmethod
    def _sequence_to_positional(
        parameters: "Sequence[Any]", param_info: "list[ParameterInfo]", target_style: "ParameterStyle"
    ) -> "list[Any] | tuple[Any, ...]":
        plan = ParameterConverter._build_sequence_to_positional_plan(param_info, target_style)
        return ParameterConverter._apply_sequence_to_positional_plan(parameters, plan)

    @staticmethod
    def _written_index_key(placeholder: str) -> int:
        return int(placeholder[1:])

    @staticmethod
    def _mapping_values_for_style(
        values: "dict[str, Any]",
        order: "list[str]",
        param_info: "list[ParameterInfo]",
        target: "ParameterStyle",
        explicit_indexes: bool,
    ) -> "list[Any]":
        if target in _EXPANDING_POSITIONAL_STYLES:
            expanded = []
            for param in param_info:
                key = param.placeholder_text if param.name else f"{param.placeholder_text}_{param.ordinal}"
                if key in values:
                    expanded.append(values[key])
            return expanded
        if explicit_indexes and target in _INDEX_STYLES:
            order.sort(key=ParameterConverter._written_index_key)
        return [values[key] for key in order]


def ambiguous_index_placeholder(param_info: "list[ParameterInfo]") -> "ParameterInfo | None":
    """Return the first ``$n`` / ``:n`` placeholder whose written index is not its slot.

    Only statements that mix index placeholders with another placeholder style are
    inspected. A slot is the rank of a placeholder among the distinct placeholders of
    the statement, which is the position a sequence value is bound to.
    """
    has_index = False
    has_other = False
    for param in param_info:
        if _explicit_index(param) >= 0:
            has_index = True
        else:
            has_other = True
    if not (has_index and has_other):
        return None
    slots: dict[str, int] = {}
    for param in _ordered_parameter_info(param_info):
        key = _parameter_lookup_key(param)
        if key not in slots:
            slots[key] = len(slots)
        written = _explicit_index(param)
        if written >= 0 and written != slots[key]:
            return param
    return None


def ambiguous_index_message(param: "ParameterInfo") -> str:
    return (
        f"Ambiguous positional binding: index placeholder {param.placeholder_text!r} is mixed with other "
        "placeholder styles and its index does not match its position among the statement's placeholders. "
        "Use a single placeholder style, number index placeholders by position, or pass a mapping."
    )


def _extract_dict_row_tuple(row: "dict[str, Any]", order: "tuple[str, ...]") -> "tuple[Any, ...]":
    """Extract ordered values from an exact dict row into a tuple without generator overhead."""
    arity = len(order)
    if arity == 1:
        return (row[order[0]],)
    if arity == _ARITY_TWO:
        return (row[order[0]], row[order[1]])
    if arity == _ARITY_THREE:
        return (row[order[0]], row[order[1]], row[order[2]])
    if arity == _ARITY_FOUR:
        return (row[order[0]], row[order[1]], row[order[2]], row[order[3]])
    if arity == _ARITY_FIVE:
        return (row[order[0]], row[order[1]], row[order[2]], row[order[3]], row[order[4]])
    if arity == _ARITY_SIX:
        return (row[order[0]], row[order[1]], row[order[2]], row[order[3]], row[order[4]], row[order[5]])
    if arity == 0:
        return ()
    return cast("tuple[Any, ...]", itemgetter(*order)(row))


def _extract_dict_row_list(row: "dict[str, Any]", order: "tuple[str, ...]") -> "list[Any]":
    """Extract ordered values from an exact dict row into a list without generator overhead."""
    arity = len(order)
    if arity == 1:
        return [row[order[0]]]
    if arity == _ARITY_TWO:
        return [row[order[0]], row[order[1]]]
    if arity == _ARITY_THREE:
        return [row[order[0]], row[order[1]], row[order[2]]]
    if arity == _ARITY_FOUR:
        return [row[order[0]], row[order[1]], row[order[2]], row[order[3]]]
    if arity == _ARITY_FIVE:
        return [row[order[0]], row[order[1]], row[order[2]], row[order[3]], row[order[4]]]
    if arity == _ARITY_SIX:
        return [row[order[0]], row[order[1]], row[order[2]], row[order[3]], row[order[4]], row[order[5]]]
    if arity == 0:
        return []
    return list(cast("tuple[Any, ...]", itemgetter(*order)(row)))


def _extract_dict_rows_as_tuples(
    rows: "Sequence[Any]", order: "tuple[str, ...]", *, skip_empty: bool = False
) -> "list[Any] | None":
    """Extract ordered tuples from a homogeneous batch of exact dict rows."""
    arity = len(order)
    out: list[Any] = []
    if arity == 1:
        k0 = order[0]
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append((row[k0],))
        return out
    if arity == _ARITY_TWO:
        k0, k1 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append((row[k0], row[k1]))
        return out
    if arity == _ARITY_THREE:
        k0, k1, k2 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append((row[k0], row[k1], row[k2]))
        return out
    if arity == _ARITY_FOUR:
        k0, k1, k2, k3 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append((row[k0], row[k1], row[k2], row[k3]))
        return out
    if arity == _ARITY_FIVE:
        k0, k1, k2, k3, k4 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append((row[k0], row[k1], row[k2], row[k3], row[k4]))
        return out
    if arity == _ARITY_SIX:
        k0, k1, k2, k3, k4, k5 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append((row[k0], row[k1], row[k2], row[k3], row[k4], row[k5]))
        return out
    getter = itemgetter(*order)
    for row in rows:
        if type(row) is not dict or (skip_empty and not row):
            return None
        out.append(getter(row))
    return out


def _extract_dict_rows_as_lists(
    rows: "Sequence[Any]", order: "tuple[str, ...]", *, skip_empty: bool = False
) -> "list[Any] | None":
    """Extract ordered lists from a homogeneous batch of exact dict rows."""
    arity = len(order)
    out: list[Any] = []
    if arity == 1:
        k0 = order[0]
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append([row[k0]])
        return out
    if arity == _ARITY_TWO:
        k0, k1 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append([row[k0], row[k1]])
        return out
    if arity == _ARITY_THREE:
        k0, k1, k2 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append([row[k0], row[k1], row[k2]])
        return out
    if arity == _ARITY_FOUR:
        k0, k1, k2, k3 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append([row[k0], row[k1], row[k2], row[k3]])
        return out
    if arity == _ARITY_FIVE:
        k0, k1, k2, k3, k4 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append([row[k0], row[k1], row[k2], row[k3], row[k4]])
        return out
    if arity == _ARITY_SIX:
        k0, k1, k2, k3, k4, k5 = order
        for row in rows:
            if type(row) is not dict or (skip_empty and not row):
                return None
            out.append([row[k0], row[k1], row[k2], row[k3], row[k4], row[k5]])
        return out
    getter = itemgetter(*order)
    for row in rows:
        if type(row) is not dict or (skip_empty and not row):
            return None
        out.append(list(cast("tuple[Any, ...]", getter(row))))
    return out


def _extract_dict_rows_fast(
    rows: "Sequence[Any]", order: "tuple[str, ...]", *, as_tuple: bool = True, skip_empty: bool = False
) -> "list[Any] | None":
    """Extract ordered tuples or lists from a homogeneous batch of exact dict rows.

    Returns ``None`` if any row is not an exact ``dict``, is empty when ``skip_empty`` is set,
    or is missing a required key so the caller can fall back to per-row error handling.
    """
    if not order:
        return None
    try:
        result = (
            _extract_dict_rows_as_tuples(rows, order, skip_empty=skip_empty)
            if as_tuple
            else _extract_dict_rows_as_lists(rows, order, skip_empty=skip_empty)
        )
    except KeyError:
        return None
    return result


def _ordered_parameter_info(param_info: "list[ParameterInfo]") -> "list[ParameterInfo]":
    if len(param_info) < _ORDERED_PARAM_INFO_MIN_SIZE:
        return param_info

    previous_position = param_info[0].position
    for param in param_info[1:]:
        if param.position < previous_position:
            return sorted(param_info, key=lambda item: item.position)
        previous_position = param.position
    return param_info


def _parameter_lookup_key(param: "ParameterInfo") -> str:
    if param.style in _OCCURRENCE_KEYED_STYLES:
        return f"{param.placeholder_text}_{param.ordinal}"
    return param.placeholder_text


def _named_parameter_name(param: "ParameterInfo", explicit_indexes: bool = False) -> str:
    param_name = param.name or f"param_{param.ordinal}"
    if param_name.isdigit():
        explicit_index = _explicit_index(param) if explicit_indexes else -1
        if explicit_index >= 0:
            return f"param_{explicit_index}"
        return f"param_{param.ordinal}"
    return param_name


def _explicit_index(param: "ParameterInfo") -> int:
    """Return the zero-based index written in a ``$n`` / ``:n`` placeholder, or -1."""
    if param.style not in _INDEX_STYLES:
        return -1
    name = param.name
    if name is None or not name.isdigit():
        return -1
    return int(name) - 1


def _uses_explicit_indexes(param_info: "list[ParameterInfo]") -> bool:
    """Return True when every placeholder is a written ``$n`` / ``:n`` index."""
    if not param_info:
        return False
    return all(_explicit_index(param) >= 0 for param in param_info)


def _named_parameter_names(param_info: "list[ParameterInfo]") -> dict[str, str]:
    reserved = {param.name for param in param_info if param.style in _NAMED_STYLES and param.name}
    explicit_indexes = _uses_explicit_indexes(param_info)
    names: dict[str, str] = {}
    for param in param_info:
        key = _parameter_lookup_key(param)
        if key in names:
            continue
        name = _named_parameter_name(param, explicit_indexes)
        if param.style not in _NAMED_STYLES:
            while name in reserved:
                name += "_p"
            reserved.add(name)
        names[key] = name
    return names
