"""Pure storage path helpers safe for mypyc compilation."""

import re
from collections.abc import Iterable
from functools import lru_cache
from pathlib import Path, PurePosixPath, PureWindowsPath
from typing import Final
from urllib.parse import unquote, urlparse

from sqlspec.exceptions import StorageOperationFailedError, StoragePathTraversalError, with_cause

__all__ = (
    "FILE_PROTOCOL",
    "FILE_SCHEME_PREFIX",
    "check_local_delete_target",
    "ensure_path_within_root",
    "extract_glob_static_prefix",
    "glob_to_regex",
    "has_glob_magic",
    "is_file_destination",
    "parse_file_uri_path",
    "reject_parent_traversal",
    "resolve_storage_path",
    "strip_glob_root",
    "strip_storage_base_paths",
    "strip_windows_drive_prefix",
)


FILE_PROTOCOL: Final[str] = "file"
FILE_SCHEME_PREFIX: Final[str] = "file://"
_LOCAL_PROTOCOLS: Final[frozenset[str]] = frozenset({FILE_PROTOCOL, "local"})
_WINDOWS_URI_DRIVE_MIN_LEN: Final[int] = 3
_WINDOWS_DRIVE_PATH_MIN_LEN: Final[int] = 2
_ENCODED_PATH_CONTROL_RE: Final[re.Pattern[str]] = re.compile(r"%(?:2e|2f|5c|00)", re.IGNORECASE)


def reject_parent_traversal(path: "str | Path") -> None:
    """Raise if ``path`` contains parent references, NUL bytes, or encoded path controls.

    Both separators are considered, so a Windows-style key cannot smuggle a
    parent reference past a POSIX-only split.

    Args:
        path: Caller-supplied storage path.

    Raises:
        StoragePathTraversalError: If a ``..`` segment, NUL byte, or encoded control sequence is present.
    """
    path_str = path if isinstance(path, str) else str(path)
    if "\x00" in path_str or ("%" in path_str and _ENCODED_PATH_CONTROL_RE.search(path_str) is not None):
        raise StoragePathTraversalError(path_str)
    if ".." in path_str:
        posix_parts = PurePosixPath(path_str).parts
        windows_parts = PureWindowsPath(path_str).parts
        if ".." in posix_parts or ".." in windows_parts:
            raise StoragePathTraversalError(path_str)


def ensure_path_within_root(path: "str | Path", root: "str | Path", *, root_resolved: bool = False) -> str:
    """Return ``path`` as a ``root``-relative POSIX path, refusing anything outside ``root``.

    A relative path is joined to ``root``; an absolute path must already be inside
    it. Parent references are rejected before any filesystem call, and the
    resolved result is re-checked so a symlink cannot escape.

    Args:
        path: Caller-supplied storage path.
        root: Directory the path must stay within.
        root_resolved: When ``True``, treat ``root`` as already resolved and skip
            calling ``Path.resolve()`` on it.

    Returns:
        The path relative to ``root``, or ``""`` when it is ``root`` itself.

    Raises:
        StoragePathTraversalError: If the path escapes ``root``.
    """
    reject_parent_traversal(path)

    if root_resolved:
        root_obj = root if isinstance(root, Path) else Path(str(root))
    else:
        root_obj = root.resolve() if isinstance(root, Path) else Path(str(root)).resolve()
    path_obj = path if isinstance(path, Path) else Path(str(path))
    candidate = path_obj if path_obj.is_absolute() else root_obj / path_obj
    resolved = candidate.resolve()

    if resolved != root_obj and root_obj not in resolved.parents:
        raise StoragePathTraversalError(str(path), str(root_obj))

    if resolved == root_obj:
        return ""
    return resolved.relative_to(root_obj).as_posix()


_GLOB_MAGIC: Final = re.compile(r"[*?\[]")


def has_glob_magic(path: str) -> bool:
    """Return True when ``path`` contains glob metacharacters (``*``, ``?``, or ``[``)."""
    return _GLOB_MAGIC.search(path) is not None


def strip_glob_root(path: Path) -> Path:
    """Return the deepest ancestor of ``path`` whose segments contain no glob metacharacters."""
    parts = path.parts
    for index, part in enumerate(parts):
        if _GLOB_MAGIC.search(part):
            if index == 0:
                return path.parents[-1] if path.parents else path
            return path.parents[len(parts) - index - 1]
    return path


def check_local_delete_target(
    target: "str | Path", root: "str | Path", *, recursive: bool, root_resolved: bool = False
) -> None:
    """Refuse deleting a local store root or a directory without ``recursive``.

    Args:
        target: Resolved filesystem path about to be deleted.
        root: Filesystem root of the store.
        recursive: Whether the caller asked for recursive directory deletion.
        root_resolved: When ``True``, treat ``root`` as already resolved and skip
            calling ``Path.resolve()`` on it.

    Raises:
        StorageOperationFailedError: If ``target`` is the store root, or is a directory
            and ``recursive`` is False.
    """
    target_path = target if isinstance(target, Path) else Path(str(target))
    if root_resolved:
        root_path = root if isinstance(root, Path) else Path(str(root))
    else:
        root_path = root.resolve() if isinstance(root, Path) else Path(str(root)).resolve()
    if target_path.resolve() == root_path:
        msg = "Refusing to delete the storage root"
        raise StorageOperationFailedError(msg)
    if target_path.is_dir() and not recursive:
        msg = "Refusing to delete a directory without recursive=True"
        raise StorageOperationFailedError(msg)


def extract_glob_static_prefix(pattern: str) -> str:
    """Return the literal directory prefix of a glob pattern.

    The result is either ``""`` or a string ending in ``/`` made of whole path
    segments that contain no glob metacharacters. A pattern with no wildcards
    yields its directory portion, never the full key.

    Args:
        pattern: Glob pattern in POSIX form.

    Returns:
        Static directory prefix suitable for a listing API.
    """
    segments = pattern.lstrip("/").split("/")
    static: list[str] = []
    for segment in segments[:-1]:
        if not segment or _GLOB_MAGIC.search(segment):
            break
        static.append(segment)
    return "/".join(static) + "/" if static else ""


@lru_cache(maxsize=512)
def glob_to_regex(pattern: str) -> "re.Pattern[str]":
    """Compile a glob pattern to an anchored regex with pathlib semantics.

    ``*`` and ``?`` match within a single path segment. A ``**`` segment matches
    zero or more whole segments. Matching is anchored at both ends, so a pattern
    describes the entire object key rather than a suffix of it.

    The honored magic characters are ``*``, ``?`` and ``[``. There is no brace
    expansion and no escape syntax, matching what the local and fsspec backends
    accept. Compiled patterns are cached by :mod:`re` itself, so repeated calls
    with the same pattern do not recompile.

    Args:
        pattern: Glob pattern.

    Returns:
        A compiled, anchored regex. An empty pattern matches nothing.
    """
    if not pattern:
        return re.compile(r"(?!)")

    parts = pattern.split("/")
    pieces: list[str] = []
    last_index = len(parts) - 1
    for index, part in enumerate(parts):
        if part == "**":
            pieces.append(".*" if index == last_index else "(?:[^/]+/)*")
            continue
        pieces.append(_glob_segment_regex(part))
        if index != last_index:
            pieces.append("/")

    return re.compile(f"(?s:{''.join(pieces)})\\Z")


def strip_windows_drive_prefix(path: str) -> str:
    """Drop a leading slash from a urlparse'd Windows drive path (``/C:/x`` -> ``C:/x``)."""
    if len(path) >= _WINDOWS_URI_DRIVE_MIN_LEN and path[0] == "/" and path[1].isalpha() and path[2] == ":":
        return path[1:]
    return path


def parse_file_uri_path(uri: str) -> str:
    """Extract, unquote, validate, and normalize a filesystem path from a ``file://`` URI."""
    if "\x00" in uri or ("%" in uri and _ENCODED_PATH_CONTROL_RE.search(uri) is not None):
        raise StoragePathTraversalError(uri)
    parsed = urlparse(uri)
    if not parsed.netloc and not parsed.path:
        raw_path = ""
    else:
        raw_path = f"{parsed.netloc}{parsed.path}" if parsed.netloc else parsed.path
    if parsed.fragment:
        raw_path = f"{raw_path}#{parsed.fragment}"
    decoded = strip_windows_drive_prefix(unquote(raw_path) if "%" in raw_path else raw_path)
    reject_parent_traversal(decoded)
    return decoded


def is_file_destination(path: "str | Path") -> bool:
    """Classify a local path as a file (vs directory) destination.

    Resolves the file-vs-directory ambiguity for paths that may not exist yet, so
    writes and reads agree. A trailing separator or an existing directory is a
    directory; a path with a filename suffix is a file; otherwise it is a directory.
    """
    path_str = str(path)
    if path_str.endswith(("/", "\\")):
        return False
    path_obj = Path(path_str)
    if path_obj.is_dir():
        return False
    return bool(path_obj.suffix)


def resolve_storage_path(
    path: "str | Path", base_path: str = "", protocol: str = FILE_PROTOCOL, strip_file_scheme: bool = True
) -> str:
    """Resolve path relative to base_path with protocol-specific handling.

    Args:
        path: Path to resolve.
        base_path: Base path to prepend if path is relative.
        protocol: Storage protocol.
        strip_file_scheme: Whether to strip ``file://`` prefixes.

    Returns:
        Resolved path string suitable for the storage backend.

    Raises:
        StoragePathTraversalError: If the path contains a parent reference or escapes ``base_path``.
    """
    path_str = path if isinstance(path, str) else str(path)

    if path_str.startswith(FILE_SCHEME_PREFIX):
        if ".." in path_str:
            reject_parent_traversal(path_str)
        decoded_file_path = parse_file_uri_path(path_str)
        if strip_file_scheme or bool(base_path):
            path_str = decoded_file_path
    else:
        reject_parent_traversal(path_str)

    if protocol in _LOCAL_PROTOCOLS:
        if _is_windows_drive_path(path_str):
            if base_path:
                if not _is_windows_drive_path(base_path):
                    raise StoragePathTraversalError(path_str, base_path)
                try:
                    win_rel = PureWindowsPath(path_str).relative_to(PureWindowsPath(base_path))
                except ValueError as exc:
                    raise with_cause(StoragePathTraversalError(path_str, base_path), exc) from exc
                if str(win_rel) == ".":
                    return base_path
                trimmed_base = base_path.rstrip("/\\")
                return f"{trimmed_base}/{win_rel.as_posix()}"
            return path_str

        if path_str.startswith("/"):
            if not base_path:
                return path_str.lstrip("/") if strip_file_scheme else path_str
            base_obj = Path(base_path)
            if not base_obj.is_absolute():
                raise StoragePathTraversalError(path_str, base_path)
            try:
                relative = Path(path_str).relative_to(base_obj)
            except ValueError as exc:
                raise with_cause(StoragePathTraversalError(path_str, base_path), exc) from exc
            if str(relative) == ".":
                return base_path
            return f"{base_path.rstrip('/')}/{relative.as_posix()}"

        if "\\" in path_str:
            path_obj = Path(path_str)
            if path_obj.is_absolute():
                if base_path:
                    base_obj = Path(base_path)
                    if not base_obj.is_absolute():
                        raise StoragePathTraversalError(path_str, base_path)
                    try:
                        relative = path_obj.relative_to(base_obj)
                    except ValueError as exc:
                        raise with_cause(StoragePathTraversalError(path_str, base_path), exc) from exc
                    if str(relative) == ".":
                        return base_path
                    return f"{base_path.rstrip('/')}/{relative.as_posix()}"
                return path_str.lstrip("/") if strip_file_scheme else path_str

        if base_path:
            return f"{base_path.rstrip('/')}/{path_str}"

        return path_str

    if not base_path:
        return path_str

    clean_base = base_path.rstrip("/")
    clean_path = path_str.lstrip("/")
    return f"{clean_base}/{clean_path}"


def strip_storage_base_paths(
    paths: Iterable[str], base_path: str = "", *, strip_leading_slash: bool = True
) -> list[str]:
    """Return sorted keys relative to a non-local ``base_path``.

    Matches ``base_path`` on a whole segment boundary and strips it once. Entries
    equal to the root or outside ``base_path`` are omitted.

    Args:
        paths: Raw keys returned by a non-local storage backend.
        base_path: Configured backend base path prefix, possibly empty.
        strip_leading_slash: Whether to drop leading slashes when ``base_path`` is empty.

    Returns:
        Sorted, non-empty backend-relative keys.
    """
    clean_base = base_path.strip("/")
    results: list[str] = []
    if not clean_base:
        for item in paths:
            cleaned = item.lstrip("/") if strip_leading_slash else item
            if cleaned:
                results.append(cleaned)
        results.sort()
        return results
    prefix = f"{clean_base}/"
    prefix_len = len(prefix)
    for item in paths:
        clean_item = item.lstrip("/")
        if not clean_item.startswith(prefix):
            continue
        relative = clean_item[prefix_len:].lstrip("/")
        if relative:
            results.append(relative)
    results.sort()
    return results


def _is_windows_drive_path(path_str: str) -> bool:
    r"""Return True when ``path_str`` starts with a Windows drive prefix such as ``C:/`` or ``C:\\``."""
    return len(path_str) >= _WINDOWS_DRIVE_PATH_MIN_LEN and path_str[0].isalpha() and path_str[1] == ":"


def _glob_segment_regex(segment: str) -> str:
    """Translate one glob path segment to regex source that never crosses ``/``."""
    out: list[str] = []
    index = 0
    length = len(segment)
    while index < length:
        char = segment[index]
        if char == "*":
            out.append("[^/]*")
            index += 1
        elif char == "?":
            out.append("[^/]")
            index += 1
        elif char == "[":
            close = segment.find("]", index + 1)
            body = segment[index + 1 : close] if close != -1 else ""
            negated = body.startswith(("!", "^"))
            if negated:
                body = body[1:]
            if close == -1 or not body:
                out.append(re.escape(char))
                index += 1
                continue
            escaped = body.replace("\\", "\\\\").replace("[", "\\[")
            prefix = "^" if negated else ""
            out.append(f"[{prefix}{escaped}]")
            index = close + 1
        else:
            literal_start = index
            index += 1
            while index < length and segment[index] not in "*?[":
                index += 1
            out.append(re.escape(segment[literal_start:index]))
    return "".join(out)
