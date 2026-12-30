"""Configuration utilities for SQLSpec.

This module consolidates configuration-related helpers:
    - pyproject.toml discovery for CLI convenience
    - dotted path resolution for config objects
    - connection config normalization for adapters
"""

import inspect
import math
import os
import stat
import tomllib
from collections.abc import Collection, Mapping, Sequence
from collections.abc import Set as AbstractSet
from pathlib import Path
from types import ModuleType
from typing import TYPE_CHECKING, Any, Final, Literal, cast
from urllib.parse import parse_qsl, unquote, urlsplit

from sqlspec.exceptions import ConfigResolverError, ImproperConfigurationError, with_cause
from sqlspec.utils._config_aliases import parse_bool_option
from sqlspec.utils.logging import get_logger
from sqlspec.utils.module_loader import import_string
from sqlspec.utils.sync_tools import async_, await_
from sqlspec.utils.type_guards import (
    has_config_attribute,
    has_connection_config,
    has_database_url_and_bind_key,
    has_migration_config,
)

if TYPE_CHECKING:
    from sqlspec.config import AsyncDatabaseConfig, SyncDatabaseConfig

__all__ = (
    "discover_config_from_pyproject",
    "find_pyproject_toml",
    "normalize_connection_config",
    "normalize_extension_status_codes",
    "parse_mysql_dsn",
    "parse_odbc_connection_string",
    "parse_pyproject_config",
    "resolve_config_async",
    "resolve_config_sync",
    "resolve_extension_commit_mode",
)

logger: Final = get_logger("sqlspec.utils.config_tools")
_MYSQL_ALLOWED_SCHEMES: Final[frozenset[str]] = frozenset({"mysql", "mariadb"})
_MYSQL_BOOL_KEYS: Final[frozenset[str]] = frozenset({
    "allow_local_infile",
    "autocommit",
    "binary_prefix",
    "buffered",
    "compress",
    "consume_results",
    "converter_str_fallback",
    "defer_connect",
    "dns_srv",
    "echo",
    "force_ipv6",
    "get_warnings",
    "local_infile",
    "pool_reset_session",
    "raise_on_warnings",
    "raw",
    "ssl_disabled",
    "ssl_verify_cert",
    "ssl_verify_identity",
    "use_pure",
    "use_unicode",
})
_MYSQL_INT_KEYS: Final[frozenset[str]] = frozenset({
    "client_flag",
    "max_allowed_packet",
    "maxsize",
    "minsize",
    "pool_recycle",
    "pool_recycle_seconds",
    "pool_size",
    "port",
    "stmt_cache_size",
})
_MYSQL_FLOAT_KEYS: Final[frozenset[str]] = frozenset({
    "connect_timeout",
    "connection_timeout",
    "health_check_interval",
    "read_timeout",
    "write_timeout",
})


def discover_config_from_pyproject() -> str | None:
    """Find and parse pyproject.toml for SQLSpec config.

    Walks filesystem upward from current directory to find pyproject.toml.
    Parses [tool.sqlspec] section for 'config' key.

    Returns:
        Config path(s) as string (comma-separated if list), or None if not found.
    """
    pyproject_path = find_pyproject_toml()
    if pyproject_path is None:
        return None

    data = _load_trusted_pyproject(pyproject_path)
    if data is None:
        return None
    return _config_from_pyproject_data(data, pyproject_path)


def find_pyproject_toml() -> "Path | None":
    """Walk filesystem upward to find pyproject.toml.

    Starts from current working directory and walks up to filesystem root.
    Stops at .git directory boundary (repository root) if found. On POSIX,
    stops at the first directory owned by another non-root user and refuses a
    configuration file that another non-root user owns. A symlinked
    configuration file is accepted when the link and its target both pass the
    ownership test. Inside a shared world-writable directory (sticky, or owned
    by a different user) the file must also be singly linked and not
    world-writable. Every refusal is logged at warning level. Platforms
    without ``os.getuid`` skip the ownership and permission tests.

    Returns:
        Path to pyproject.toml, or None if not found.
    """
    current_uid: int | None = os.getuid() if hasattr(os, "getuid") else None
    current = Path.cwd()

    while True:
        if not _is_safe_directory(current, current_uid):
            return None

        pyproject = current / "pyproject.toml"
        pyproject_status = _inspect_path_trust(pyproject, current_uid)
        if pyproject_status is True:
            return pyproject
        if pyproject_status is False:
            return None

        if _path_exists_or_symlink(current / ".git"):
            return None

        if current == current.parent:
            return None

        current = current.parent


def parse_pyproject_config(pyproject_path: "Path") -> str | None:
    """Parse pyproject.toml for [tool.sqlspec] config.

    Args:
        pyproject_path: Path to pyproject.toml file.

    Returns:
        Config path(s) as string (converts list to comma-separated), or None if not found.

    Raises:
        ValueError: If [tool.sqlspec].config has invalid type (not str or list[str]).
    """
    try:
        with pyproject_path.open("rb") as f:
            data = tomllib.load(f)
    except Exception as e:
        msg = f"Failed to parse {pyproject_path}: {e}"
        raise with_cause(ValueError(msg), e) from e

    return _config_from_pyproject_data(data, pyproject_path)


async def resolve_config_async(
    config_path: str,
) -> "list[AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]] | AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]":
    """Resolve config from dotted path, handling callables and direct instances.

    This is the async-first version that handles both sync and async callables efficiently.

    Args:
        config_path: Dotted path to config object or callable function.

    Returns:
        Resolved config instance or list of config instances.

    Raises:
        ConfigResolverError: If config resolution fails.
    """
    try:
        config_obj = import_string(_normalize_config_path(config_path))
    except ImportError as e:
        msg = f"Failed to import config from path '{config_path}': {e}"
        raise with_cause(ConfigResolverError(msg), e) from e

    if not callable(config_obj):
        return _validate_config_result(config_obj, config_path)

    try:
        if inspect.iscoroutinefunction(config_obj):
            result = await config_obj()
        else:
            result = await async_(config_obj)()
    except Exception as e:
        msg = f"Failed to execute callable config '{config_path}': {e}"
        raise with_cause(ConfigResolverError(msg), e) from e

    return _validate_config_result(result, config_path)


def resolve_config_sync(
    config_path: str,
) -> "list[AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]] | AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]":
    """Synchronous wrapper for resolve_config.

    Args:
        config_path: Dotted path to config object or callable function.

    Returns:
        Resolved config instance or list of config instances.
    """
    try:
        config_obj = import_string(_normalize_config_path(config_path))
    except ImportError as e:
        msg = f"Failed to import config from path '{config_path}': {e}"
        raise with_cause(ConfigResolverError(msg), e) from e

    if not callable(config_obj):
        return _validate_config_result(config_obj, config_path)

    try:
        if inspect.iscoroutinefunction(config_obj):
            result = await_(config_obj, raise_sync_error=False)()
        else:
            result = config_obj()
    except Exception as e:
        msg = f"Failed to execute callable config '{config_path}': {e}"
        raise with_cause(ConfigResolverError(msg), e) from e

    return _validate_config_result(result, config_path)


def normalize_connection_config(
    connection_config: "Mapping[str, Any] | None",
    *,
    extra_key: str = "extra",
    none_significant_keys: Collection[str] = (),
) -> "dict[str, Any]":
    """Normalize an adapter connection_config dictionary.

    Copies the provided mapping into a new dict and merges any nested mapping
    stored under ``extra_key`` as fallback values. Explicit non-``None``
    top-level keys take precedence over ``extra_key``. Keys listed in
    ``none_significant_keys`` treat an explicit top-level ``None`` as set.

    Args:
        connection_config: Raw connection configuration mapping.
        extra_key: Key holding additional keyword arguments to merge.
        none_significant_keys: Keys for which an explicit top-level ``None``
            prevents fallback from ``extra_key``.

    Returns:
        Normalized connection configuration.

    Raises:
        ImproperConfigurationError: If ``extra_key`` exists and is neither a
            mapping nor ``None``.
    """
    normalized: dict[str, Any] = dict(connection_config) if connection_config else {}
    extras = normalized.pop(extra_key, None)
    if extras is None:
        return normalized
    if not isinstance(extras, Mapping):
        msg = f"The '{extra_key}' field in connection_config must be a mapping."
        raise ImproperConfigurationError(msg)
    significant = set(none_significant_keys) if none_significant_keys else set()
    for key, value in extras.items():
        if key not in normalized or (normalized[key] is None and key not in significant):
            normalized[key] = value
    return normalized


def parse_odbc_connection_string(conn_str: str) -> list[tuple[str, str]]:
    """Tokenize a semicolon-delimited ODBC connection string into key-value pairs.

    Handles quoted values enclosed in braces and doubled closing braces per the
    MS-ODBCSTR specification.

    Args:
        conn_str: Semicolon-delimited ODBC connection string.

    Returns:
        List of key-value tuples preserving occurrence order and brace enclosures.

    Raises:
        ImproperConfigurationError: If a segment is missing ``=``, has an empty
            key, contains an unclosed ``{``, or has trailing text after ``}``.
    """
    pairs: list[tuple[str, str]] = []
    i = 0
    n = len(conn_str)
    while i < n:
        while i < n and (conn_str[i] == ";" or conn_str[i].isspace()):
            i += 1
        if i >= n:
            break
        semi = conn_str.find(";", i)
        eq = conn_str.find("=", i)
        if eq == -1 or (semi != -1 and semi < eq):
            msg = "ODBC connection string segment is missing '='."
            raise ImproperConfigurationError(msg)
        key = conn_str[i:eq].strip()
        if not key:
            msg = "ODBC connection string segment has an empty key."
            raise ImproperConfigurationError(msg)
        i = eq + 1
        while i < n and conn_str[i] in " \t":
            i += 1
        if i >= n:
            pairs.append((key, ""))
            break
        if conn_str[i] == "{":
            val_chars = ["{"]
            i += 1
            closed = False
            while i < n:
                ch = conn_str[i]
                if ch == "}":
                    if i + 1 < n and conn_str[i + 1] == "}":
                        val_chars.append("}}")
                        i += 2
                    else:
                        val_chars.append("}")
                        i += 1
                        closed = True
                        break
                else:
                    val_chars.append(ch)
                    i += 1
            if not closed:
                msg = "ODBC connection string contains an unclosed '{' value."
                raise ImproperConfigurationError(msg)
            pairs.append((key, "".join(val_chars)))
            while i < n and conn_str[i] != ";":
                if not conn_str[i].isspace():
                    msg = "ODBC connection string contains unexpected characters after '}'."
                    raise ImproperConfigurationError(msg)
                i += 1
            if i < n and conn_str[i] == ";":
                i += 1
        else:
            if semi == -1:
                pairs.append((key, conn_str[i:].strip()))
                break
            pairs.append((key, conn_str[i:semi].strip()))
            i = semi + 1
    return pairs


def parse_mysql_dsn(dsn: str) -> dict[str, Any]:
    """Parse a MySQL or MariaDB connection DSN or URL into keyword arguments.

    Validates URI schemes (``mysql`` or ``mariadb``, case-insensitive), preserves
    literal ``+`` and blank query values, and performs key-aware value coercion
    so credentials and string options are never coerced into booleans or integers.

    Args:
        dsn: Connection string formatted as URL or semicolon-delimited key-value pairs.

    Returns:
        Dictionary of connection parameter keyword arguments.

    Raises:
        ImproperConfigurationError: If the URI scheme, port, syntax, or a typed
            boolean option value is invalid.
    """
    cleaned = dsn.strip()
    if "://" in cleaned:
        try:
            parsed = urlsplit(cleaned)
            port = parsed.port
        except ValueError:
            msg = "Invalid MySQL DSN"
            raise with_cause(ImproperConfigurationError(msg), None) from None
        scheme = parsed.scheme.lower()
        if scheme not in _MYSQL_ALLOWED_SCHEMES:
            msg = f"Unsupported MySQL DSN scheme {parsed.scheme!r}. Expected 'mysql' or 'mariadb'."
            raise ImproperConfigurationError(msg)
        params: dict[str, Any] = {}
        if parsed.username is not None:
            params["user"] = unquote(parsed.username)
        if parsed.password is not None:
            params["password"] = unquote(parsed.password)
        if parsed.hostname is not None:
            params["host"] = parsed.hostname
        if port is not None:
            params["port"] = port
        path = parsed.path.lstrip("/")
        if path:
            params["database"] = unquote(path)
        if parsed.query:
            for k, v in parse_qsl(parsed.query.replace("+", "%2B"), keep_blank_values=True):
                params[k] = _coerce_dsn_value(k, v)
        return params
    key_value_params: dict[str, Any] = {}
    for item in dsn.split(";"):
        if "=" in item:
            param_key, param_val = item.split("=", 1)
            stripped_key = param_key.strip()
            key_value_params[stripped_key] = _coerce_dsn_value(stripped_key, param_val.strip())
    return key_value_params


def normalize_extension_status_codes(value: Any) -> Any:
    """Return framework status-code overrides as a ``set``, treating empty values as unset.

    Args:
        value: The configured ``extra_commit_statuses`` or ``extra_rollback_statuses`` value.

    Returns:
        ``None`` for unset or empty values, a ``set`` for any set-like value, list, or tuple,
        and any other value unchanged.
    """
    if value is None or isinstance(value, set):
        return value
    if not value:
        return None
    if isinstance(value, (AbstractSet, list, tuple)):
        return set(value)
    return value


def resolve_extension_commit_mode(
    config: Any,
    framework_config: "Mapping[str, Any]",
    default_commit_mode: Literal["manual", "autocommit", "autocommit_include_redirect"] = "autocommit",
) -> Literal["manual", "autocommit", "autocommit_include_redirect"]:
    """Resolve web extension ``commit_mode``, requiring manual mode on non-transactional configs."""
    explicit = framework_config.get("commit_mode")
    if not getattr(config, "supports_transactions", True):
        if explicit is not None and explicit != "manual":
            msg = (
                f"{type(config).__name__} does not support transactions "
                f"(supports_transactions=False); commit_mode={explicit!r} is not supported, use 'manual'."
            )
            raise ImproperConfigurationError(msg)
        return "manual"
    if explicit is None:
        return default_commit_mode
    return cast("Literal['manual', 'autocommit', 'autocommit_include_redirect']", explicit)


def _load_trusted_pyproject(pyproject_path: "Path") -> "dict[str, Any] | None":
    """Read a discovered pyproject.toml, applying the ownership test to the file that was opened.

    The file is opened once, and its ownership and permissions are read from the open
    descriptor before its content is parsed, so the file that is checked is the file that is read.

    Args:
        pyproject_path: Path returned by ``find_pyproject_toml``.

    Returns:
        The parsed document, or None when the opened file is not trusted.

    Raises:
        ValueError: If the file cannot be read or parsed.
    """
    current_uid: int | None = os.getuid() if hasattr(os, "getuid") else None
    try:
        with pyproject_path.open("rb") as f:
            if current_uid is not None and not _is_trusted_file_stat(pyproject_path, os.fstat(f.fileno()), current_uid):
                return None
            return tomllib.load(f)
    except Exception as e:
        msg = f"Failed to parse {pyproject_path}: {e}"
        raise with_cause(ValueError(msg), e) from e


def _config_from_pyproject_data(data: "dict[str, Any]", pyproject_path: "Path") -> str | None:
    """Return the ``[tool.sqlspec].config`` value of a parsed pyproject document.

    Args:
        data: Parsed pyproject.toml content.
        pyproject_path: Path the content was read from, used in error messages.

    Returns:
        Config path(s) as string (converts list to comma-separated), or None if not found.

    Raises:
        ValueError: If [tool.sqlspec].config has invalid type (not str or list[str]).
    """
    tool_section = data.get("tool", {})
    if not isinstance(tool_section, dict):
        return None

    sqlspec_section = tool_section.get("sqlspec", {})
    if not isinstance(sqlspec_section, dict):
        return None

    config = sqlspec_section.get("config")
    if config is None:
        return None

    if isinstance(config, str):
        return config

    if isinstance(config, list):
        if not all(isinstance(item, str) for item in config):
            msg = f"Invalid [tool.sqlspec].config in {pyproject_path}: list items must be strings"
            raise ValueError(msg)
        return ",".join(config)

    msg = f"Invalid [tool.sqlspec].config in {pyproject_path}: must be string or list of strings, got {type(config).__name__}"
    raise ValueError(msg)


def _coerce_dsn_value(key: str, val: str) -> Any:
    """Coerce a raw MySQL DSN option value according to its parameter key."""
    norm_key = key.strip().lower()
    if norm_key in _MYSQL_BOOL_KEYS:
        return parse_bool_option(norm_key, val)
    if norm_key in _MYSQL_INT_KEYS:
        if val.isdecimal() and val.isascii():
            return int(val)
        return val
    if norm_key in _MYSQL_FLOAT_KEYS:
        if val.isdecimal() and val.isascii():
            return int(val)
        try:
            parsed_float = float(val)
        except ValueError:
            return val
        return parsed_float if math.isfinite(parsed_float) else val
    return val


def _normalize_config_path(config_path: str) -> str:
    """Normalize supported config resolver path syntax to a dotted path.

    Args:
        config_path: Dotted ``module.attribute`` or ``module:attribute`` path.

    Returns:
        A dotted path accepted by :func:`import_string`.

    Raises:
        ConfigResolverError: If the path uses ``:`` but is not ``module:attribute``.
    """
    module_path, separator, attribute_path = config_path.partition(":")
    if not separator:
        return config_path
    if not module_path or not attribute_path or ":" in attribute_path:
        msg = (
            f"Config path '{config_path}' is not a valid reference. "
            "Use 'module:attribute' with a single ':', or dotted 'module.attribute'."
        )
        raise ConfigResolverError(msg)
    return f"{module_path}.{attribute_path}"


def _validate_config_result(
    config_result: Any, config_path: str
) -> "list[AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]] | AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]":
    """Validate that the config result is a valid config or list of configs.

    Args:
        config_result: The result from config resolution.
        config_path: Original config path for error messages.

    Returns:
        Validated config result.

    Raises:
        ConfigResolverError: If config result is invalid.
    """
    if isinstance(config_result, ModuleType):
        raise ConfigResolverError(_describe_module_reference(config_result, config_path))

    if config_result is None:
        msg = f"Config '{config_path}' resolved to None. Expected config instance or list of configs."
        raise ConfigResolverError(msg)

    if isinstance(config_result, Sequence) and not isinstance(config_result, str):
        if not config_result:
            msg = f"Config '{config_path}' resolved to empty list. Expected at least one config."
            raise ConfigResolverError(msg)

        for i, config in enumerate(config_result):
            if not _is_valid_config(config):
                msg = f"Config '{config_path}' returned invalid config at index {i}. Expected database config instance."
                raise ConfigResolverError(msg)

        return cast(
            "list[AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]]",
            [_unwrap_nested_config(config) for config in config_result],
        )

    if not _is_valid_config(config_result):
        msg = f"Config '{config_path}' returned invalid type '{type(config_result).__name__}'. Expected database config instance or list."
        raise ConfigResolverError(msg)

    return cast(
        "AsyncDatabaseConfig[Any, Any, Any] | SyncDatabaseConfig[Any, Any, Any]", _unwrap_nested_config(config_result)
    )


def _is_direct_config(config: Any) -> bool:
    """Check whether an object is itself a database config rather than a wrapper.

    Args:
        config: Object to inspect.

    Returns:
        True if the object carries migration and connection configuration itself.
    """
    if isinstance(config, type) or not has_migration_config(config) or config.migration_config is None:
        return False
    return has_connection_config(config) or has_database_url_and_bind_key(config)


def _unwrap_nested_config(config: Any) -> Any:
    """Return the database config held by a wrapper object.

    Args:
        config: Resolved object, either a config or a wrapper exposing ``.config``.

    Returns:
        The nested config when the object only wraps one, otherwise the object itself.
    """
    if _is_direct_config(config):
        return config
    if has_config_attribute(config) and has_migration_config(config.config):
        return config.config
    return config


def _describe_module_reference(module: "ModuleType", config_path: str) -> str:
    """Build an actionable error message for a config path that names a module.

    Args:
        module: Module the config path resolved to.
        config_path: Original config path supplied by the user.

    Returns:
        Error message naming the configurations the module exports, when it has any.
    """
    candidates = sorted(
        name
        for name, value in vars(module).items()
        if not name.startswith("_")
        and (
            _is_valid_config(value)
            or (
                isinstance(value, Sequence)
                and not isinstance(value, str)
                and bool(value)
                and all(_is_valid_config(item) for item in value)
            )
        )
    )
    if candidates:
        examples = ", ".join(f"'{config_path}:{name}'" for name in candidates)
        return (
            f"Config '{config_path}' names a module, not a database configuration. "
            f"Point at the configuration itself, for example {examples}."
        )
    return (
        f"Config '{config_path}' names a module that exports no database configuration. "
        "Point at a config instance, a list of configs, or a factory returning them, "
        "using 'module:attribute' or 'module.attribute'."
    )


def _is_valid_config(config: Any) -> bool:
    """Check if an object is a valid SQLSpec database config.

    Args:
        config: Object to validate.

    Returns:
        True if object is a valid config instance (not a class).
    """
    if isinstance(config, type):
        return False

    if has_config_attribute(config):
        nested_config = config.config
        if has_migration_config(nested_config):
            return True

    if has_migration_config(config) and config.migration_config is not None:
        if has_connection_config(config):
            return True
        if has_database_url_and_bind_key(config):
            return True

    return False


def _is_safe_directory(path: Path, current_uid: int | None) -> bool:
    """Return True when ``path`` is a non-symlinked directory that the current user or root owns."""
    try:
        path_stat = path.stat(follow_symlinks=False)
    except OSError as exc:
        logger.warning("Stopping pyproject.toml discovery at %s: directory cannot be inspected (%s)", path, exc)
        return False
    if stat.S_ISLNK(getattr(path_stat, "st_mode", 0)):
        logger.warning("Stopping pyproject.toml discovery at %s: directory is a symbolic link", path)
        return False
    if current_uid is not None and path_stat.st_uid not in {current_uid, 0}:
        logger.warning(
            "Stopping pyproject.toml discovery at %s: directory is owned by another user (uid %s)",
            path,
            path_stat.st_uid,
        )
        return False
    return True


def _is_shared_directory(path: Path, current_uid: int) -> bool:
    """Return True when ``path`` is world-writable and either sticky or owned by a different user."""
    try:
        path_stat = path.stat(follow_symlinks=False)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    mode = getattr(path_stat, "st_mode", 0)
    if not mode & stat.S_IWOTH:
        return False
    return bool(mode & stat.S_ISVTX) or path_stat.st_uid != current_uid


def _inspect_path_trust(path: Path, current_uid: int | None) -> "bool | None":
    """Return True if present and trusted, False if present and untrusted, or None if missing.

    On POSIX the current user or root must own ``path`` and, for a symbolic link, its target.
    Inside a shared world-writable directory ``path`` must also be singly linked unless it is
    a directory, and its target must not be world-writable.
    """
    try:
        link_stat = path.stat(follow_symlinks=False)
    except FileNotFoundError:
        return None
    except OSError as exc:
        logger.warning("Refusing %s: it cannot be inspected (%s)", path, exc)
        return False
    link_mode = getattr(link_stat, "st_mode", 0)
    target_stat = link_stat
    if stat.S_ISLNK(link_mode):
        try:
            target_stat = path.stat()
        except OSError as exc:
            logger.warning("Refusing %s: symbolic link target cannot be inspected (%s)", path, exc)
            return False
    if current_uid is None:
        return True
    if link_stat.st_uid not in {current_uid, 0}:
        logger.warning("Refusing %s: it is owned by another user (uid %s)", path, link_stat.st_uid)
        return False
    return _is_trusted_file_stat(path, target_stat, current_uid)


def _is_trusted_file_stat(path: Path, file_stat: Any, current_uid: int) -> bool:
    """Return True when ``file_stat``, the status of the file at ``path``, passes the ownership test.

    The current user or root must own the file. Inside a shared world-writable directory the
    file must also be singly linked unless it is a directory, and must not be world-writable.
    """
    if file_stat.st_uid not in {current_uid, 0}:
        logger.warning("Refusing %s: it is owned by another user (uid %s)", path, file_stat.st_uid)
        return False
    if not _is_shared_directory(path.parent, current_uid):
        return True
    mode = getattr(file_stat, "st_mode", 0)
    if not stat.S_ISDIR(mode) and getattr(file_stat, "st_nlink", 1) > 1:
        logger.warning("Refusing %s: it has several hard links inside a shared world-writable directory", path)
        return False
    if mode & stat.S_IWOTH:
        logger.warning("Refusing %s: it is world-writable inside a shared world-writable directory", path)
        return False
    return True


def _path_exists_or_symlink(path: Path) -> bool:
    """Return True when ``path`` exists or is a symlink (including dangling symlinks)."""
    try:
        path.stat(follow_symlinks=False)
    except FileNotFoundError:
        return False
    except OSError:
        return True
    return True
