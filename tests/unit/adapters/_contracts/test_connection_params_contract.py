"""Cross-adapter connection and pool parameter contracts for all 27 SQLSpec adapters."""

import ast
import asyncio
import importlib
import re
import traceback
from pathlib import Path
from types import MappingProxyType
from typing import Any

import pytest
from tools.docs.generate_config_tables import check_config_table_coverage, sync_markdown_markers

import sqlspec.adapters
from sqlspec.exceptions import ImproperConfigurationError, redact_connection_secrets
from sqlspec.utils.config_tools import normalize_connection_config, parse_mysql_dsn, parse_odbc_connection_string
from tests.unit.adapters._contracts._driver_schemas import get_driver_schema
from tests.unit.adapters._contracts._registry import (
    ADAPTER_SPEC_BY_NAME,
    ADAPTER_SPECS,
    AdapterSpec,
    AdapterVariantSpec,
    ConnectionParamContract,
    all_config_variants,
    load_adapter_attr,
)

__all__ = ()

_CANARY = "SqlSpecSecretCanary99"
_TYPEDDICT_SUFFIXES = ("ConnectionParams", "ConnectionConfig", "PoolParams", "PoolConfig")
_ALL_ADAPTERS = tuple(ADAPTER_SPECS)
_ALL_VARIANTS = all_config_variants()

_SCHEMA_TARGETS: tuple[tuple[AdapterSpec, str | None], ...] = (
    *((spec, "sync") if spec.name == "mysqlconnector" else (spec, None) for spec in ADAPTER_SPECS),
    (ADAPTER_SPEC_BY_NAME["mysqlconnector"], "async"),
)

_KNOWN_GAPS: dict[tuple[str, str, str], str] = {}

_DERIVE_EXTRA_PROBE_BASES: dict[str, tuple[dict[str, Any], str, Any, Any]] = {
    "adbc": ({"driver_name": "snowflake", "account": "w"}, "application", "parent", "child"),
    "aiomysql": ({"host": "w"}, "maxsize", 9, 3),
    "aiosqlite": ({"database": "app.db"}, "timeout", 9.0, 3.0),
    "arrow_odbc": ({"driver": "ODBC Driver 18 for SQL Server", "server": "w"}, "port", 1433, 1434),
    "asyncmy": ({"host": "w"}, "maxsize", 9, 3),
    "asyncpg": ({"host": "w"}, "max_size", 9, 3),
    "bigquery": ({"project": "w"}, "location", "US", "EU"),
    "cockroach_asyncpg": ({"host": "w"}, "max_size", 9, 3),
    "cockroach_psycopg": ({"host": "w"}, "application_name", "parent", "child"),
    "databricks": ({"server_hostname": "w", "http_path": "/x", "access_token": "t"}, "pool_max_size", 9, 3),
    "duckdb": ({"database": ":memory:"}, "threads", 2, 4),
    "mssql_python": ({"server": "w"}, "pool_size", 9, 3),
    "mysqlconnector": ({"host": "w"}, "pool_size", 9, 3),
    "oracledb": ({"dsn": "localhost/XEPDB1"}, "expire_time", 10, 3),
    "pg8000": ({"host": "w", "user": "u"}, "max_size", 9, 3),
    "psqlpy": ({"host": "w"}, "max_db_pool_size", 9, 3),
    "psycopg": ({"host": "w"}, "application_name", "parent", "child"),
    "pymssql": ({"server": "w"}, "pool_recycle_seconds", 900, 300),
    "pymysql": ({"host": "w"}, "pool_recycle_seconds", 900, 300),
    "snowflake": ({"account": "w"}, "pool_max_size", 9, 3),
    "spanner": ({"project": "p", "instance_id": "i", "database_id": "d"}, "database_role", "r1", "r2"),
    "sqlanywhere": ({"host": "w"}, "pool_max_size", 9, 3),
    "sqlite": ({"database": "app.db"}, "timeout", 9.0, 3.0),
    "sybase": ({"server": "w"}, "pool_recycle_seconds", 900, 300),
    "teradata": ({"host": "w"}, "pool_max_size", 9, 3),
}

_BASE_CONFIGS: dict[str, dict[str, Any]] = {
    "adbc": {"driver_name": "sqlite"},
    "arrow_odbc": {"server": "w"},
    "bigquery": {"project": "p"},
    "databricks": {"server_hostname": "w", "http_path": "/x", "access_token": "t"},
    "db2": {"database": "D"},
    "mssql_python": {"server": "w"},
    "oracledb": {"dsn": "h/s"},
    "pg8000": {"host": "w", "user": "u"},
    "pydrda": {"host": "w", "database": "d", "user": "u", "password": "p"},
    "snowflake": {"account": "w"},
    "spanner": {"project": "p", "instance_id": "i", "database_id": "d"},
    "sqlanywhere": {"host": "w"},
    "teradata": {"host": "w"},
}

_SAMPLE_DSNS: dict[str, str] = {
    "aiomysql": "mysql://du:dp@dh:1234/dd",
    "asyncmy": "mysql://du:dp@dh:1234/dd",
    "asyncpg": "postgresql://du:dp@dh:1234/dd",
    "cockroach_asyncpg": "postgresql://du:dp@dh:1234/dd",
    "cockroach_psycopg": "postgresql://du:dp@dh:1234/dd",
    "mysqlconnector": "mysql://du:dp@dh:1234/dd",
    "oracledb": "oracle://du:dp@dh:1521/dd",
    "pg8000": "postgresql://du:dp@dh:1234/dd",
    "psycopg": "postgresql://du:dp@dh:1234/dd",
    "pymysql": "mysql://du:dp@dh:1234/dd",
}


class _RecorderStop(BaseException):
    """Sentinel raised by connect recorders to abort before opening sockets."""


def _contract(spec: AdapterSpec) -> ConnectionParamContract:
    assert spec.param_contract is not None, f"{spec.name} is missing param_contract in ADAPTER_SPECS"
    return spec.param_contract


def _adapter_root(adapter_name: str) -> Path:
    return Path(sqlspec.adapters.__file__).parent / adapter_name


def _extract_module_all(path: Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(isinstance(t, ast.Name) and t.id == "__all__" for t in node.targets):
            if isinstance(node.value, (ast.Tuple, ast.List)):
                return {e.value for e in node.value.elts if isinstance(e, ast.Constant) and isinstance(e.value, str)}
    return set()


def _extract_typeddict_keys(config_path: Path, typeddict_names: tuple[str, ...]) -> set[str]:
    tree = ast.parse(config_path.read_text(encoding="utf-8"), filename=str(config_path))
    classes = {node.name: node for node in tree.body if isinstance(node, ast.ClassDef)}

    def _collect(name: str, seen: set[str]) -> set[str]:
        if name in seen or name not in classes:
            return set()
        seen.add(name)
        node = classes[name]
        keys: set[str] = set()
        for base in node.bases:
            target = base.value if isinstance(base, ast.Subscript) else base
            base_name = ast.unparse(target).strip()
            if base_name in classes:
                keys.update(_collect(base_name, seen))
        for stmt in node.body:
            if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name):
                keys.add(stmt.target.id)
        return keys

    result: set[str] = set()
    for td_name in typeddict_names:
        result.update(_collect(td_name, set()))
    return result


def _modeled_keys_for_target(spec: AdapterSpec, mode: str | None) -> set[str]:
    contract = _contract(spec)
    conn_tds = contract.connection_typeddicts_for_mode(mode) if mode else contract.connection_params_typeddicts
    if mode == "async" and not contract.variant_pool_typeddicts:
        pool_tds: tuple[str, ...] = ()
    elif mode:
        pool_tds = contract.pool_typeddicts_for_mode(mode)
    else:
        pool_tds = contract.pool_params_typeddicts
    return _extract_typeddict_keys(_adapter_root(spec.name) / "config.py", conn_tds + pool_tds)


def _non_typeddict_string_literals(adapter_name: str) -> set[str]:
    root = _adapter_root(adapter_name)
    literals: set[str] = set()
    for rel in ("config.py", "core.py", "pool.py"):
        path = root / rel
        if not path.is_file():
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
        for stmt in tree.body:
            if isinstance(stmt, ast.ClassDef) and stmt.name.endswith((*_TYPEDDICT_SUFFIXES, "DriverFeatures")):
                continue
            for node in ast.walk(stmt):
                if isinstance(node, ast.Constant) and isinstance(node.value, str):
                    literals.add(node.value)
    return literals


def _target_id(item: tuple[AdapterSpec, str | None]) -> str:
    spec, mode = item
    return f"{spec.name}:{mode}" if mode else spec.name


def _sample_alias_value(adapter: str, alias: str, index: int) -> Any:
    if alias in {"dsn", "url", "connection_string", "conninfo"}:
        base = _SAMPLE_DSNS.get(adapter)
        if base is None:
            return f"v_{alias}_{index}"
        return f"{base}?application_name=app_{alias}_{index}"
    if "timeout" in alias:
        return 10 + index
    if "port" in alias:
        return 5000 + index
    return f"v_{alias}_{index}"


def _parse_odbc_into_lower_map(conn_str: str) -> dict[str, Any]:
    return {key.lower(): value for key, value in parse_odbc_connection_string(conn_str)}


def _effective_connection(variant: AdapterVariantSpec, raw_config: dict[str, Any]) -> dict[str, Any]:
    config_mod = importlib.import_module(f"sqlspec.adapters.{variant.adapter}.config")
    config_cls = getattr(config_mod, variant.config_class)
    core_mod = importlib.import_module(f"sqlspec.adapters.{variant.adapter}.core")
    instance = config_cls(connection_config=raw_config)
    cc = dict(instance.connection_config)
    if variant.adapter in {"snowflake", "databricks"}:
        return dict(core_mod.normalize_connection_params(cc))
    if variant.adapter in {"mssql_python", "arrow_odbc"}:
        conn_str, connect_kwargs = core_mod.build_connection_config(cc)
        merged = _parse_odbc_into_lower_map(conn_str)
        merged.update(connect_kwargs)
        return merged
    if variant.adapter == "aiomysql":
        return dict(instance._connection_kwargs())
    if variant.adapter == "spanner":
        return dict(cc)
    builder = getattr(core_mod, "build_connection_config", None) or getattr(config_mod, "build_connection_config", None)
    if builder is None:
        return dict(cc)
    if variant.adapter == "mysqlconnector":
        return dict(builder(cc))
    return dict(builder(cc))


def _invoke_dsn_parser(adapter_name: str, sample: str) -> None:
    if adapter_name in {"pymysql", "asyncmy", "aiomysql", "mysqlconnector"}:
        parse_mysql_dsn(sample)
        return
    if adapter_name in {"mssql_python", "arrow_odbc"}:
        parse_odbc_connection_string(sample)
        return
    if adapter_name == "pg8000":
        load_adapter_attr("pg8000", "core", "parse_pg8000_dsn")(sample)
        return
    if adapter_name == "db2":
        load_adapter_attr("db2", "core", "_parse_db2_dsn")(sample)
        return
    if adapter_name == "pydrda":
        load_adapter_attr("pydrda", "core", "_parse_drda_dsn")(sample)
        return
    if adapter_name == "databricks":
        load_adapter_attr("databricks", "core", "parse_databricks_dsn")(sample)
        return
    if adapter_name == "sqlanywhere":
        config_cls = load_adapter_attr("sqlanywhere", "config", "SqlanywhereConfig")
        config_cls(connection_config={"host": "w"}, replicas=[sample])
        return
    if adapter_name == "sybase":
        load_adapter_attr("sybase", "core", "parse_sybase_replica_endpoint")(sample)
        return
    if adapter_name == "teradata":
        load_adapter_attr("teradata", "core", "parse_teradata_replica_endpoint")(sample)
        return
    if adapter_name == "snowflake":
        config_cls = load_adapter_attr("snowflake", "config", "SnowflakeConfig")
        config_cls(connection_config={"account": "a"}, replicas=[sample])
        return
    if adapter_name == "bigquery":
        config_cls = load_adapter_attr("bigquery", "config", "BigQueryConfig")
        config_cls(connection_config={"project": "a"}, replicas=[sample])
        return
    if adapter_name == "psqlpy":
        config_cls = load_adapter_attr("psqlpy", "config", "PsqlpyConfig")
        config_cls(connection_config={"dsn": sample}).derive_pool(host="z")
        return
    if adapter_name == "adbc":
        load_adapter_attr("adbc", "core", "build_connection_config")({
            "driver_name": "teradata",
            "uri": sample,
            "username": "q",
        })
        return
    msg = f"No DSN parser wired for adapter {adapter_name!r}"
    raise AssertionError(msg)


def _schema_gap_params() -> tuple[Any, ...]:
    params: list[Any] = []
    for (target_id, check, key), issue in sorted(_KNOWN_GAPS.items()):
        if check != "schema":
            continue
        params.append(
            pytest.param(
                target_id,
                key,
                issue,
                id=f"{target_id}:{key}",
                marks=pytest.mark.xfail(strict=True, raises=AssertionError, reason=f"Tracked by {issue}"),
            )
        )
    return tuple(params)


@pytest.mark.repo_meta
@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_connection_param_contract_registers_all_public_typeddicts(spec: AdapterSpec) -> None:
    """Every public connection or pool TypedDict in config.py is registered in ADAPTER_SPECS."""
    contract = _contract(spec)
    config_path = _adapter_root(spec.name) / "config.py"
    exports = _extract_module_all(config_path)
    tree = ast.parse(config_path.read_text(encoding="utf-8"), filename=str(config_path))
    discovered = {
        node.name
        for node in tree.body
        if isinstance(node, ast.ClassDef) and node.name in exports and node.name.endswith(_TYPEDDICT_SUFFIXES)
    }
    registered = set(contract.connection_params_typeddicts) | set(contract.pool_params_typeddicts)
    for _, names in contract.variant_connection_typeddicts:
        registered.update(names)
    for _, names in contract.variant_pool_typeddicts:
        registered.update(names)
    assert registered == discovered


@pytest.mark.repo_meta
def test_config_table_docs_cover_every_registered_typeddict() -> None:
    """Every adapter connection/pool TypedDict has an up-to-date GENERATED config-table marker."""
    assert check_config_table_coverage() == []
    assert sync_markdown_markers(check=True) == []


@pytest.mark.parametrize("target", _SCHEMA_TARGETS, ids=_target_id)
def test_typeddict_keys_match_installed_driver_schema(target: tuple[AdapterSpec, str | None]) -> None:
    """Every modeled key belongs to driver schema, translated keys, opaque keys, or tracked gaps."""
    spec, mode = target
    contract = _contract(spec)
    modeled_keys = _modeled_keys_for_target(spec, mode)
    schema = get_driver_schema(spec.name, mode, candidate_keys=modeled_keys)
    opaque_keys = {key for key, _ in contract.opaque_driver_keys}
    target_key = f"{spec.name}:{mode}" if mode else spec.name
    known_gaps = {key for (adapter_id, check, key) in _KNOWN_GAPS if adapter_id == target_key and check == "schema"}
    accepted = schema | contract.sqlspec_translated_keys | opaque_keys
    stale_gaps = sorted((known_gaps & accepted) | (known_gaps - modeled_keys))
    assert stale_gaps == [], f"{target_key} has stale KNOWN_GAPS entries (already accepted or removed): {stale_gaps}"
    unexpected = sorted(modeled_keys - accepted - known_gaps)
    assert unexpected == [], f"{target_key} has unaccepted key(s) not tracked in KNOWN_GAPS: {unexpected}"


@pytest.mark.parametrize(("target_id", "key", "issue"), _schema_gap_params())
def test_known_schema_gaps_trip_when_resolved(target_id: str, key: str, issue: str) -> None:
    """Strict xfail passes (causing XPASS) once a tracked key is removed, translated, or accepted."""
    adapter, _, mode = target_id.partition(":")
    spec = ADAPTER_SPEC_BY_NAME[adapter]
    contract = _contract(spec)
    modeled_keys = _modeled_keys_for_target(spec, mode or None)
    schema = get_driver_schema(adapter, mode or None, candidate_keys=modeled_keys)
    opaque_keys = {item for item, _ in contract.opaque_driver_keys}
    resolved = key not in modeled_keys or key in (schema | contract.sqlspec_translated_keys | opaque_keys)
    assert resolved, f"{target_id}.{key} is still modeled and unaccepted ({issue})"


@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_opaque_driver_keys_are_documented_and_not_stale(spec: AdapterSpec) -> None:
    """Every opaque key has a reason and is not already exposed by the installed driver schema."""
    contract = _contract(spec)
    if not contract.opaque_driver_keys:
        return
    schema = get_driver_schema(spec.name)
    for key, reason in contract.opaque_driver_keys:
        assert reason.strip(), f"{spec.name}.{key} requires a non-empty reason"
    stale = sorted(key for key, _ in contract.opaque_driver_keys if key in schema)
    assert stale == [], f"{spec.name} opaque_driver_keys contains keys already exposed by driver: {stale}"


@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_translated_keys_are_referenced_in_adapter_source(spec: AdapterSpec) -> None:
    """Every sqlspec_translated_keys entry is referenced outside TypedDict declarations."""
    contract = _contract(spec)
    literals = _non_typeddict_string_literals(spec.name)
    if contract.supports_extra:
        literals.add("extra")
    unreferenced = sorted(key for key in contract.sqlspec_translated_keys if key not in literals)
    assert unreferenced == [], f"{spec.name} sqlspec_translated_keys not referenced in code: {unreferenced}"


def _contains_none_string(value: Any) -> bool:
    if value == "None":
        return True
    if isinstance(value, dict):
        return any(_contains_none_string(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_contains_none_string(item) for item in value)
    return False


def _alias_params(check: str) -> tuple[Any, ...]:
    params: list[Any] = []
    for variant in _ALL_VARIANTS:
        contract = _contract(ADAPTER_SPEC_BY_NAME[variant.adapter])
        for group in contract.alias_groups:
            if group[0] in {"dsn", "conninfo"}:
                continue
            group_key = "/".join(group)
            issue = _KNOWN_GAPS.get((variant.id, check, group_key))
            marks = (
                (pytest.mark.xfail(strict=True, raises=AssertionError, reason=f"Tracked by {issue}"),) if issue else ()
            )
            params.append(pytest.param(variant, group, id=f"{variant.id}:{group_key}", marks=marks))
    return tuple(params)


def _dsn_alias_params(*, with_canonical_none: bool) -> tuple[Any, ...]:
    params: list[Any] = []
    check = "dsn_alias_none" if with_canonical_none else "dsn_alias"
    for variant in _ALL_VARIANTS:
        contract = _contract(ADAPTER_SPEC_BY_NAME[variant.adapter])
        for group in contract.alias_groups:
            if group[0] not in {"dsn", "conninfo"}:
                continue
            canonical = group[0]
            candidates = group[1:] if with_canonical_none else group
            for alias in candidates:
                issue = _KNOWN_GAPS.get((variant.id, check, f"{canonical}/{alias}"))
                marks = (
                    (pytest.mark.xfail(strict=True, raises=AssertionError, reason=f"Tracked by {issue}"),)
                    if issue
                    else ()
                )
                params.append(pytest.param(variant, group, alias, id=f"{variant.id}:{canonical}/{alias}", marks=marks))
    return tuple(params)


def _none_unset_params() -> tuple[Any, ...]:
    params: list[Any] = []
    for variant in _ALL_VARIANTS:
        spec = ADAPTER_SPEC_BY_NAME[variant.adapter]
        contract = _contract(spec)
        base_keys = set(_BASE_CONFIGS.get(variant.adapter, {}))
        mode = variant.mode if variant.adapter == "mysqlconnector" or contract.variant_pool_typeddicts else None
        keys = sorted(_modeled_keys_for_target(spec, mode) - base_keys - contract.none_significant_keys - {"extra"})
        for key in keys:
            issue = _KNOWN_GAPS.get((variant.id, "none_unset", key))
            marks = (
                (
                    pytest.mark.xfail(
                        strict=True,
                        raises=(AssertionError, TypeError, ImproperConfigurationError),
                        reason=f"Tracked by {issue}",
                    ),
                )
                if issue
                else ()
            )
            params.append(pytest.param(variant, key, id=f"{variant.id}:{key}", marks=marks))
    return tuple(params)


_ALIAS_ALL_PARAMS = _alias_params("alias_all")
_ALIAS_NONE_PARAMS = _alias_params("alias_none")
_DSN_ALIAS_PARAMS = _dsn_alias_params(with_canonical_none=False)
_DSN_ALIAS_NONE_PARAMS = _dsn_alias_params(with_canonical_none=True)
_NONE_UNSET_PARAMS = _none_unset_params()


@pytest.mark.parametrize(("variant", "group"), _ALIAS_ALL_PARAMS)
def test_alias_group_all_set_canonical_wins_and_aliases_popped(
    variant: AdapterVariantSpec, group: tuple[str, ...]
) -> None:
    """When all aliases in a group are supplied, canonical wins and non-driver aliases are popped."""
    canonical = group[0]
    aliases = group[1:]
    base = {
        k: v
        for k, v in _BASE_CONFIGS.get(variant.adapter, {}).items()
        if k not in group and not (variant.adapter == "sqlanywhere" and canonical == "links" and k == "host")
    }
    values = {name: _sample_alias_value(variant.adapter, name, idx) for idx, name in enumerate(group)}
    if variant.adapter == "mssql_python" and canonical == "server":
        with pytest.raises(ValueError, match="Conflicting mssql-python connection aliases"):
            _effective_connection(variant, {**base, **values})
        return
    effective = _effective_connection(variant, {**base, **values})
    eff_lower = {k.lower(): v for k, v in effective.items()}
    expected_key = "uri" if variant.adapter == "adbc" and canonical == "database" else canonical.lower()
    assert expected_key in eff_lower, f"{variant.id} dropped canonical {canonical!r}: {effective}"
    assert eff_lower[expected_key] == values[canonical], (
        f"{variant.id} let alias override {canonical!r}: got {eff_lower[expected_key]!r}"
    )
    leftover = [alias for alias in aliases if alias in effective]
    assert leftover == [], f"{variant.id} left alias key(s) in effective config: {leftover}"


@pytest.mark.parametrize(("variant", "group", "alias"), _DSN_ALIAS_PARAMS)
def test_dsn_alias_single_alias_normalized(variant: AdapterVariantSpec, group: tuple[str, ...], alias: str) -> None:
    """Supplying one DSN alias normalizes it and leaves no alias keys behind."""
    canonical = group[0]
    dsn = _SAMPLE_DSNS[variant.adapter]
    base = {k: v for k, v in _BASE_CONFIGS.get(variant.adapter, {}).items() if k not in {"host", "user", *group}}
    effective = _effective_connection(variant, {**base, alias: dsn})
    if canonical == "conninfo":
        assert effective.get("conninfo") == dsn, f"{variant.id} dropped {alias!r}: {effective}"
    elif canonical == "dsn" and variant.adapter in {"asyncpg", "cockroach_asyncpg", "oracledb"}:
        assert effective.get("dsn") == dsn, f"{variant.id} dropped {alias!r}: {effective}"
    else:
        assert effective.get("host") == "dh", f"{variant.id} failed to parse host from {alias!r}: {effective}"
        assert effective.get("user") == "du", f"{variant.id} failed to parse user from {alias!r}: {effective}"
    leftover = [name for name in group[1:] if name in effective]
    assert leftover == [], f"{variant.id} left DSN alias key(s): {leftover}"


@pytest.mark.parametrize(("variant", "group", "alias"), _DSN_ALIAS_NONE_PARAMS)
def test_dsn_alias_canonical_none_uses_alias(variant: AdapterVariantSpec, group: tuple[str, ...], alias: str) -> None:
    """Explicit None on the canonical DSN key falls back to the supplied alias."""
    canonical = group[0]
    dsn = _SAMPLE_DSNS[variant.adapter]
    base = {k: v for k, v in _BASE_CONFIGS.get(variant.adapter, {}).items() if k not in {"host", "user", *group}}
    effective = _effective_connection(variant, {**base, canonical: None, alias: dsn})
    if canonical == "conninfo":
        assert effective.get("conninfo") == dsn, f"{variant.id} dropped {alias!r} with {canonical}=None: {effective}"
    elif canonical == "dsn" and variant.adapter in {"asyncpg", "cockroach_asyncpg", "oracledb"}:
        assert effective.get("dsn") == dsn, f"{variant.id} dropped {alias!r} with {canonical}=None: {effective}"
    else:
        assert effective.get("host") == "dh", f"{variant.id} failed host parse for {canonical}=None, {alias}"
        assert effective.get("user") == "du", f"{variant.id} failed user parse for {canonical}=None, {alias}"
    leftover = [name for name in group[1:] if name in effective]
    assert leftover == [], f"{variant.id} left DSN alias key(s): {leftover}"


@pytest.mark.parametrize(("variant", "key"), _NONE_UNSET_PARAMS)
def test_ordinary_key_none_is_unset(variant: AdapterVariantSpec, key: str) -> None:
    """Setting a non-significant modeled key to None does not raise or stringify 'None'."""
    base = dict(_BASE_CONFIGS.get(variant.adapter, {}))
    effective = _effective_connection(variant, {**base, key: None})
    assert not _contains_none_string(effective), f"{variant.id} stringified {key}=None into 'None': {effective}"


@pytest.mark.parametrize(("variant", "group"), _ALIAS_NONE_PARAMS)
def test_alias_group_canonical_none_uses_first_alias(variant: AdapterVariantSpec, group: tuple[str, ...]) -> None:
    """When canonical is None and aliases are set, the first non-None alias wins without forwarding None."""
    canonical = group[0]
    first_alias = group[1]
    base = {
        k: v
        for k, v in _BASE_CONFIGS.get(variant.adapter, {}).items()
        if k not in group and not (variant.adapter == "sqlanywhere" and canonical == "links" and k == "host")
    }
    values: dict[str, Any] = {canonical: None}
    for idx, alias in enumerate(group[1:], start=1):
        values[alias] = _sample_alias_value(variant.adapter, alias, idx)
    effective = _effective_connection(variant, {**base, **values})
    eff_lower = {k.lower(): v for k, v in effective.items()}
    expected_key = "uri" if variant.adapter == "adbc" and canonical == "database" else canonical.lower()
    assert eff_lower.get(expected_key) == values[first_alias], (
        f"{variant.id} failed canonical=None fallback for {group}: {effective}"
    )
    assert all(value is not None for key, value in effective.items() if key in group)


@pytest.mark.parametrize("variant", _ALL_VARIANTS, ids=lambda v: v.id)
def test_none_significant_keys_preserved(variant: AdapterVariantSpec) -> None:
    """Keys listed in none_significant_keys retain explicit None values through normalization."""
    contract = _contract(ADAPTER_SPEC_BY_NAME[variant.adapter])
    if not contract.none_significant_keys:
        return
    base = dict(_BASE_CONFIGS.get(variant.adapter, {}))
    overrides = dict.fromkeys(contract.none_significant_keys)
    effective = _effective_connection(variant, {**base, **overrides})
    for key in contract.none_significant_keys:
        assert key in effective and effective[key] is None, f"{variant.id} dropped none-significant key {key!r}"


def test_normalize_connection_config_precedence_and_mapping() -> None:
    """Explicit top-level keys beat extra, MappingProxyType works, and non-mapping extra raises."""
    raw = MappingProxyType({"host": "top", "timeout": None, "extra": MappingProxyType({"host": "ext", "timeout": 5})})
    assert normalize_connection_config(raw) == {"host": "top", "timeout": 5}
    assert normalize_connection_config(raw, none_significant_keys=("timeout",)) == {"host": "top", "timeout": None}
    with pytest.raises(ImproperConfigurationError, match="must be a mapping"):
        normalize_connection_config({"extra": "bad"})


@pytest.mark.parametrize(
    ("adapter_name", "use_overrides_dict"),
    [(name, flag) for name in sorted(_DERIVE_EXTRA_PROBE_BASES) for flag in (True, False)],
    ids=lambda val: str(val),
)
def test_derive_pool_override_extra_beats_inherited_key(adapter_name: str, use_overrides_dict: bool) -> None:
    """Override extra beats an inherited parent key through both derive_pool call forms."""
    spec = ADAPTER_SPEC_BY_NAME[adapter_name]
    base_cfg, key, parent_val, override_val = _DERIVE_EXTRA_PROBE_BASES[adapter_name]
    config_cls = load_adapter_attr(spec.name, "config", spec.variants[0].config_class)
    parent = config_cls(connection_config={**base_cfg, key: parent_val})
    if use_overrides_dict:
        derived = parent.derive_pool(connection_config_overrides={"extra": {key: override_val}})
    else:
        derived = parent.derive_pool(extra={key: override_val})
    actual = derived.connection_config.get(key)
    if actual is None:
        actual = (derived.connection_config.get("extra") or {}).get(key)
    if actual is None:
        actual = getattr(derived, f"_{key}", None)
    assert actual == override_val, f"{adapter_name} expected {key}={override_val!r}, got {actual!r}"


def test_db2_rejects_modeled_keys_in_extra() -> None:
    """Db2 rejects modeled connection keywords inside extra."""
    config_cls = load_adapter_attr("db2", "config", "Db2SyncConfig")
    with pytest.raises(ImproperConfigurationError, match="must be configured with the 'port' parameter"):
        config_cls(connection_config={"database": "SAMPLE", "extra": {"port": 50001}})


def test_pydrda_rejects_extra() -> None:
    """pydrda has supports_extra=False and rejects extra."""
    config_cls = load_adapter_attr("pydrda", "config", "PydrdaSyncConfig")
    with pytest.raises(ImproperConfigurationError, match="Unsupported pydrda connection configuration key"):
        config_cls(connection_config={"host": "db.internal", "database": "SAMPLE", "extra": {"foo": "bar"}})


def test_sqlite_derive_pool_path_alias_replaces_inherited_database() -> None:
    """Deriving with path alias should replace inherited database without leaving both keys."""
    config_cls = load_adapter_attr("sqlite", "config", "SqliteConfig")
    parent = config_cls(connection_config={"database": "a.db"})
    derived = parent.derive_pool(path="b.db")
    assert derived.connection_config.get("database") == "b.db"
    assert "path" not in derived.connection_config


_STANDALONE_POOL_STRIPS: tuple[tuple[str, str, str, str, str], ...] = (
    ("sqlite", "sync", "sqlspec.adapters.sqlite.pool", "sqlite3", "connect"),
    ("aiosqlite", "async", "sqlspec.adapters.aiosqlite.pool", "aiosqlite", "connect"),
    ("duckdb", "sync", "sqlspec.adapters.duckdb.pool", "duckdb", "connect"),
    ("asyncpg", "async", "sqlspec.adapters.asyncpg.config", "asyncpg_connect", ""),
    ("cockroach_asyncpg", "async", "sqlspec.adapters.cockroach_asyncpg.config", "asyncpg_connect", ""),
    ("pg8000", "sync", "sqlspec.adapters.pg8000.pool", "pg8000_dbapi", "connect"),
    ("psycopg", "sync", "psycopg", "Connection", "connect"),
    ("psycopg", "async", "psycopg", "AsyncConnection", "connect"),
    (
        "cockroach_psycopg",
        "sync",
        "sqlspec.adapters.cockroach_psycopg.config",
        "psycopg_crdb",
        "CrdbConnection.connect",
    ),
    (
        "cockroach_psycopg",
        "async",
        "sqlspec.adapters.cockroach_psycopg.config",
        "psycopg_crdb",
        "AsyncCrdbConnection.connect",
    ),
    ("pymysql", "sync", "sqlspec.adapters.pymysql.pool", "_pymysql_connect", ""),
    ("asyncmy", "async", "sqlspec.adapters.asyncmy.config", "asyncmy", "connect"),
    ("aiomysql", "async", "sqlspec.adapters.aiomysql.config", "aiomysql", "connect"),
    ("mysqlconnector", "sync", "sqlspec.adapters.mysqlconnector.config", "mysql", "connector.connect"),
    ("mysqlconnector", "async", "sqlspec.adapters.mysqlconnector.config", "mysqlconnector_aio", "connect"),
    ("mssql_python", "sync", "sqlspec.adapters.mssql_python.pool", "MSSQL_PYTHON_MODULE", "connect"),
    ("pymssql", "sync", "sqlspec.adapters.pymssql.pool", "PYMSSQL_MODULE", "connect"),
    ("sybase", "sync", "sqlspec.adapters.sybase.pool", "PYMSSQL_MODULE", "connect"),
    ("sqlanywhere", "sync", "sqlspec.adapters.sqlanywhere.pool", "SQLANYDB_MODULE", "connect"),
    ("oracledb", "sync", "oracledb", "connect", ""),
    ("oracledb", "async", "oracledb", "connect_async", ""),
    ("db2", "sync", "sqlspec.adapters.db2.pool", "typing_module", "ibm_db_dbi.connect"),
    ("db2", "async", "sqlspec.adapters.db2.pool", "typing_module", "ibm_db_dbi.AsyncConnection.connect"),
    ("pydrda", "sync", "sqlspec.adapters.pydrda.pool", "typing_module", "drda.connect"),
    ("pydrda", "async", "sqlspec.adapters.pydrda.pool", "typing_module", "drda.aio.connect"),
    ("databricks", "sync", "databricks.sql", "connect", ""),
    ("snowflake", "sync", "snowflake.connector", "connect", ""),
    ("teradata", "sync", "teradatasql", "connect", ""),
)

_STANDALONE_POOL_STRIP_EXEMPTIONS: dict[str, str] = {
    "adbc": "pool settings live in pool_config, not connection_config",
    "arrow_odbc": "unpooled adapter with no pool-only keys",
    "bigquery": "unpooled adapter with no pool-only keys",
    "psqlpy": "standalone connection is acquired from ConnectionPool",
    "spanner": "unpooled adapter with no pool-only keys",
}


@pytest.mark.repo_meta
def test_all_variants_covered_by_standalone_pool_strip_contract() -> None:
    """Every adapter variant is either tested for standalone pool-key stripping or exempted."""
    covered = {(adapter, mode) for adapter, mode, *_ in _STANDALONE_POOL_STRIPS}
    missing = [
        variant.id
        for variant in _ALL_VARIANTS
        if (variant.adapter, variant.mode) not in covered and variant.adapter not in _STANDALONE_POOL_STRIP_EXEMPTIONS
    ]
    assert missing == [], f"Uncovered standalone pool-strip variant(s): {missing}"


@pytest.mark.parametrize(
    ("adapter", "mode", "mod_path", "attr_name", "nested_attr"), _STANDALONE_POOL_STRIPS, ids=lambda val: str(val)
)
def test_create_connection_strips_pool_only_keys(
    monkeypatch: pytest.MonkeyPatch, adapter: str, mode: str, mod_path: str, attr_name: str, nested_attr: str
) -> None:
    """Standalone create_connection never forwards pool-only keys to the driver connect entrypoint."""
    spec = ADAPTER_SPEC_BY_NAME[adapter]
    contract = _contract(spec)
    variant = next(v for v in spec.variants if v.mode == mode)
    config_cls = load_adapter_attr(adapter, "config", variant.config_class)
    captured: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def _sync_recorder(*args: Any, **kwargs: Any) -> Any:
        captured.append((args, dict(kwargs)))
        raise _RecorderStop

    async def _async_recorder(*args: Any, **kwargs: Any) -> Any:
        captured.append((args, dict(kwargs)))
        raise _RecorderStop

    recorder: Any = _async_recorder if variant.is_async else _sync_recorder
    mod = importlib.import_module(mod_path)
    if not nested_attr:
        monkeypatch.setattr(mod, attr_name, recorder)
    else:
        obj = getattr(mod, attr_name)
        parts = nested_attr.split(".")
        for part in parts[:-1]:
            obj = getattr(obj, part)
        monkeypatch.setattr(obj, parts[-1], recorder)

    pool_only_keys = contract.pool_only_keys_for_mode(mode)
    pool_values = {key: 2 for key in pool_only_keys if key not in {"configure", "conn_recycling_method"}}
    extra_base = {"server_alias": "w", "port": 5000} if adapter == "sybase" else _BASE_CONFIGS.get(adapter, {})
    cfg = config_cls(connection_config={**extra_base, **pool_values})
    with pytest.raises(_RecorderStop):
        if variant.is_async:
            asyncio.run(cfg.create_connection())
        else:
            cfg.create_connection()

    assert len(captured) == 1, f"{variant.id} did not invoke connect recorder"
    monkeypatch.undo()
    args, kwargs = captured[0]
    leaked = sorted(set(kwargs) & pool_only_keys)
    assert leaked == [], f"{variant.id} leaked pool-only key(s) into standalone connect: {leaked}"
    for arg in args:
        if isinstance(arg, str):
            arg_leaks = sorted(
                key for key in pool_only_keys if re.search(rf"(?:^|[;\s]){re.escape(key)}\s*=", arg, re.IGNORECASE)
            )
            assert arg_leaks == [], f"{variant.id} leaked pool-only key(s) in connect string {arg!r}: {arg_leaks}"
    schema_mode = mode if adapter == "mysqlconnector" else None
    schema = get_driver_schema(adapter, schema_mode, candidate_keys=set(kwargs))
    if schema:
        accepted = schema | {key for key, _ in contract.opaque_driver_keys}
        unknown_kwargs = sorted(set(kwargs) - accepted)
        assert unknown_kwargs == [], (
            f"{variant.id} forwarded unaccepted kwarg(s) in create_connection: {unknown_kwargs}"
        )


def test_oracledb_thick_mode_strips_thin_only_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    """Oracle Thick mode standalone connect should strip Thin-only parameters."""
    oracledb = pytest.importorskip("oracledb")
    captured: list[dict[str, Any]] = []

    def _connect_recorder(*_args: Any, **kwargs: Any) -> Any:
        captured.append(dict(kwargs))
        raise _RecorderStop

    monkeypatch.setattr(oracledb, "is_thin_mode", lambda: False)
    monkeypatch.setattr(oracledb, "init_oracle_client", lambda **_kw: None)
    monkeypatch.setattr(oracledb, "connect", _connect_recorder)
    config_cls = load_adapter_attr("oracledb", "config", "OracleSyncConfig")
    cfg = config_cls(
        connection_config={"dsn": "ORCL", "thick_mode": True, "wallet_password": "pw", "disable_oob": True}
    )
    with pytest.raises(_RecorderStop):
        cfg.create_connection()
    assert captured
    leaked = sorted({"wallet_password", "disable_oob"} & set(captured[0]))
    assert leaked == [], f"Oracle Thick mode forwarded Thin-only keys: {leaked}"


@pytest.mark.parametrize(
    "payload",
    [
        f"postgresql://admin:{_CANARY}@db.internal:5432/app",
        f'DPY-4018: cannot parse "user/{_CANARY}@localhost:1521/svc"',
        f"Server=h;PWD={{my;{_CANARY}}};Database=app",
        f"Authorization: Bearer {_CANARY}abcdef123456 failed",
    ],
)
@pytest.mark.parametrize("spec", _ALL_ADAPTERS, ids=lambda s: s.name)
def test_create_mapped_exception_redacts_canary_secrets(spec: AdapterSpec, payload: str) -> None:
    """Every adapter's create_mapped_exception masks canary secrets in str, detail, and repr."""
    create_mapped = load_adapter_attr(spec.name, "core", "create_mapped_exception")
    mapped = create_mapped(Exception(payload))
    assert _CANARY not in str(mapped)
    assert _CANARY not in repr(mapped)
    assert _CANARY not in str(getattr(mapped, "detail", "") or "")
    assert redact_connection_secrets(payload) == redact_connection_secrets(redact_connection_secrets(payload))


@pytest.mark.parametrize(
    ("adapter_name", "sample"),
    [(spec.name, sample) for spec in _ALL_ADAPTERS for sample in _contract(spec).dsn_error_samples],
    ids=lambda val: val if len(val) < 24 else val[:24],
)
def test_dsn_parse_errors_redact_canary_and_drop_cause(adapter_name: str, sample: str) -> None:
    """Malformed DSN and replica inputs raise ImproperConfigurationError without canary or __cause__."""
    with pytest.raises(ImproperConfigurationError) as exc_info:
        _invoke_dsn_parser(adapter_name, sample)
    err = exc_info.value
    assert _CANARY not in str(err)
    assert _CANARY not in str(getattr(err, "detail", "") or "")
    assert _CANARY not in "".join(traceback.format_exception(err))
    assert err.__cause__ is None


@pytest.mark.parametrize(
    ("adapter", "pkg", "config_name", "parent_cfg", "derive_kwargs", "check_key", "expected", "absent_keys"),
    [
        (
            "oracledb",
            "oracledb",
            "OracleSyncConfig",
            {"dsn": "writer/rw"},
            {"dsn": "reader/ro", "extra": {"host": "stale", "service_name": "stale"}},
            "dsn",
            "reader/ro",
            ("host", "service_name"),
        ),
        (
            "oracledb",
            "oracledb",
            "OracleAsyncConfig",
            {"dsn": "writer/rw"},
            {"dsn": "reader/ro", "extra": {"host": "stale", "service_name": "stale"}},
            "dsn",
            "reader/ro",
            ("host", "service_name"),
        ),
        (
            "aiomysql",
            "aiomysql",
            "AiomysqlConfig",
            {"dsn": "mysql://writer_u@writer/rw"},
            {
                "dsn": "mysql://reader_u@reader/ro",
                "extra": {"host": "stale", "database": "stale_db", "user": "stale_u", "port": 3307},
            },
            "db",
            "ro",
            (),
        ),
        (
            "asyncmy",
            "asyncmy",
            "AsyncmyConfig",
            {"dsn": "mysql://writer_u@writer/rw"},
            {
                "dsn": "mysql://reader_u@reader/ro",
                "extra": {"host": "stale", "database": "stale_db", "user": "stale_u", "port": 3307},
            },
            "database",
            "ro",
            (),
        ),
        (
            "pymysql",
            "pymysql",
            "PyMysqlConfig",
            {"dsn": "mysql://writer_u@writer/rw"},
            {
                "dsn": "mysql://reader_u@reader/ro",
                "extra": {"host": "stale", "database": "stale_db", "user": "stale_u", "port": 3307},
            },
            "database",
            "ro",
            (),
        ),
        (
            "mysqlconnector",
            "mysql.connector",
            "MysqlConnectorSyncConfig",
            {"dsn": "mysql://writer_u@writer/rw"},
            {
                "dsn": "mysql://reader_u@reader/ro",
                "extra": {"host": "stale", "database": "stale_db", "user": "stale_u", "port": 3307},
            },
            "database",
            "ro",
            (),
        ),
        (
            "mysqlconnector",
            "mysql.connector",
            "MysqlConnectorAsyncConfig",
            {"dsn": "mysql://writer_u@writer/rw"},
            {
                "dsn": "mysql://reader_u@reader/ro",
                "extra": {"host": "stale", "database": "stale_db", "user": "stale_u", "port": 3307},
            },
            "database",
            "ro",
            (),
        ),
        (
            "pg8000",
            "pg8000",
            "Pg8000Config",
            {"dsn": "postgresql://writer_u@writer/rw"},
            {
                "dsn": "postgresql://reader_u@reader/ro",
                "extra": {"host": "stale", "database": "stale_db", "user": "stale_u"},
            },
            "database",
            "ro",
            (),
        ),
        (
            "mssql_python",
            "mssql_python",
            "MssqlPythonConfig",
            {"server": "writer", "database": "rw"},
            {"connection_string": "Server=reader;Database=ro", "extra": {"server": "stale", "database": "stale_db"}},
            "connection_string",
            "Server=reader;Database=ro",
            (),
        ),
        (
            "arrow_odbc",
            "arrow_odbc",
            "ArrowOdbcConfig",
            {"server": "writer", "database": "rw"},
            {"connection_string": "Server=reader;Database=ro", "extra": {"server": "stale", "database": "stale_db"}},
            "connection_string",
            "Server=reader;Database=ro",
            (),
        ),
        (
            "adbc",
            "adbc_driver_manager",
            "AdbcConfig",
            {"driver": "postgresql", "uri": "postgresql://writer_u@writer/rw"},
            {"dsn": "postgresql://reader_u@reader/ro", "extra": {"uri": "postgresql://stale@stale/s"}},
            "uri",
            "postgresql://reader_u@reader/ro",
            (),
        ),
        (
            "databricks",
            "databricks.sql",
            "DatabricksConfig",
            {"server_hostname": "w.cloud.databricks.com", "http_path": "/sql/1.0/w", "access_token": "w_tok"},
            {
                "dsn": "databricks://token:r_tok@r.cloud.databricks.com/cat/sch?http_path=/sql/1.0/r",
                "extra": {"server_hostname": "stale", "http_path": "/sql/1.0/stale", "access_token": "stale_tok"},
            },
            "server_hostname",
            "r.cloud.databricks.com",
            (),
        ),
    ],
)
def test_derive_pool_explicit_endpoint_ignores_stale_extra(
    adapter: str,
    pkg: str,
    config_name: str,
    parent_cfg: dict[str, Any],
    derive_kwargs: dict[str, Any],
    check_key: str,
    expected: Any,
    absent_keys: tuple[str, ...],
) -> None:
    """derive_pool keeps explicit top-level DSN/connection_string overrides ahead of stale extra keys."""
    pytest.importorskip(pkg)
    config_cls = load_adapter_attr(adapter, "config", config_name)
    derived = config_cls(connection_config=parent_cfg).derive_pool(**derive_kwargs)
    if adapter == "oracledb":
        resolved = derived.connection_config
    elif adapter == "databricks":
        normalize_fn = load_adapter_attr(adapter, "core", "normalize_connection_params")
        resolved = normalize_fn(derived.connection_config)
    elif adapter in {"mssql_python", "arrow_odbc"}:
        build_fn = load_adapter_attr(adapter, "core", "build_connection_config")
        conn_str, _ = build_fn(derived.connection_config)
        resolved = {"connection_string": conn_str}
    elif adapter == "adbc":
        resolved = derived.connection_config
    else:
        build_fn = load_adapter_attr(adapter, "config", "build_connection_config")
        resolved = build_fn(derived.connection_config)
    assert resolved[check_key] == expected
    assert all(key not in resolved for key in absent_keys)


@pytest.mark.parametrize("auth_type", ["databricks-oauth", "azure-oauth"])
@pytest.mark.parametrize(
    "token_source",
    [
        {"access_token": "stale_pat"},
        {"extra": {"access_token": "stale_pat"}},
        {"dsn": "databricks://token:stale_pat@r.cloud.databricks.com/cat/sch?http_path=/sql/1.0/r"},
    ],
    ids=["top-level", "extra", "dsn"],
)
def test_contract_databricks_oauth_strips_access_token(auth_type: str, token_source: dict[str, Any]) -> None:
    """Databricks OAuth modes drop access_token from top-level, extra, and DSN sources."""
    pytest.importorskip("databricks.sql")
    normalize_fn = load_adapter_attr("databricks", "core", "normalize_connection_params")
    resolved = normalize_fn({
        "server_hostname": "r.cloud.databricks.com",
        "http_path": "/sql/1.0/r",
        "auth_type": auth_type,
        **token_source,
    })
    assert resolved["auth_type"] == auth_type
    assert "access_token" not in resolved


@pytest.mark.parametrize("config_name", ["MysqlConnectorSyncConfig", "MysqlConnectorAsyncConfig"])
@pytest.mark.parametrize(
    ("canonical_key", "parent_val", "alias_key", "alias_val"),
    [
        ("connection_timeout", 5, "connect_timeout", 30),
        ("database", "old_db", "db", "new_db"),
        ("user", "old_u", "username", "new_u"),
        ("password", "old_pw", "passwd", "new_pw"),
        ("option_files", "/old.cnf", "read_default_file", "/new.cnf"),
        ("allow_local_infile", False, "local_infile", True),
    ],
)
def test_contract_mysqlconnector_extra_aliases_override_parent(
    config_name: str, canonical_key: str, parent_val: Any, alias_key: str, alias_val: Any
) -> None:
    """MysqlConnector derive_pool extra alias overrides clear the inherited parent canonical key."""
    pytest.importorskip("mysql.connector")
    config_cls = load_adapter_attr("mysqlconnector", "config", config_name)
    build_fn = load_adapter_attr("mysqlconnector", "config", "build_connection_config")
    derived = config_cls(connection_config={"host": "db.internal", canonical_key: parent_val}).derive_pool(
        connection_config_overrides={"extra": {alias_key: alias_val}}
    )
    resolved = build_fn(derived.connection_config)
    assert resolved[canonical_key] == alias_val
    assert alias_key not in resolved


@pytest.mark.parametrize(
    ("adapter", "pkg", "config_name", "canonical_key", "parent_val", "alias_key", "alias_val"),
    [
        ("aiomysql", "aiomysql", "AiomysqlConfig", "db", "old_db", "database", "new_db"),
        ("aiomysql", "aiomysql", "AiomysqlConfig", "user", "old_u", "username", "new_u"),
        ("aiomysql", "aiomysql", "AiomysqlConfig", "password", "old_pw", "passwd", "new_pw"),
        ("aiomysql", "aiomysql", "AiomysqlConfig", "local_infile", False, "allow_local_infile", True),
        ("asyncmy", "asyncmy", "AsyncmyConfig", "database", "old_db", "db", "new_db"),
        ("asyncmy", "asyncmy", "AsyncmyConfig", "user", "old_u", "username", "new_u"),
        ("asyncmy", "asyncmy", "AsyncmyConfig", "password", "old_pw", "passwd", "new_pw"),
        ("asyncmy", "asyncmy", "AsyncmyConfig", "local_infile", False, "allow_local_infile", True),
        ("pymysql", "pymysql", "PyMysqlConfig", "database", "old_db", "db", "new_db"),
        ("pymysql", "pymysql", "PyMysqlConfig", "user", "old_u", "username", "new_u"),
        ("pymysql", "pymysql", "PyMysqlConfig", "password", "old_pw", "passwd", "new_pw"),
        ("pymysql", "pymysql", "PyMysqlConfig", "local_infile", False, "allow_local_infile", True),
    ],
)
def test_contract_mysql_sibling_extra_aliases_override_parent(
    adapter: str, pkg: str, config_name: str, canonical_key: str, parent_val: Any, alias_key: str, alias_val: Any
) -> None:
    """MySQL sibling derive_pool extra alias overrides clear the inherited parent canonical key."""
    pytest.importorskip(pkg)
    config_cls = load_adapter_attr(adapter, "config", config_name)
    build_fn = load_adapter_attr(adapter, "config", "build_connection_config")
    derived = config_cls(connection_config={"host": "db.internal", canonical_key: parent_val}).derive_pool(
        connection_config_overrides={"extra": {alias_key: alias_val}}
    )
    resolved = build_fn(derived.connection_config)
    assert resolved[canonical_key] == alias_val
    assert alias_key not in resolved
