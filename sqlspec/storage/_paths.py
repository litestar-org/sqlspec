"""Pure storage path helpers safe for mypyc compilation."""

import os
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
    "extract_uri_scheme",
    "glob_to_regex",
    "has_glob_magic",
    "is_file_destination",
    "is_file_uri",
    "match_glob",
    "parse_file_uri_path",
    "reject_parent_traversal",
    "reject_remote_root_delete",
    "resolve_storage_path",
    "strip_glob_root",
    "strip_storage_base_paths",
    "strip_windows_drive_prefix",
    "validate_tree_symlinks",
)


FILE_PROTOCOL: Final[str] = "file"
FILE_SCHEME_PREFIX: Final[str] = "file://"
_LOCAL_PROTOCOLS: Final[frozenset[str]] = frozenset({FILE_PROTOCOL, "local"})
_WINDOWS_URI_DRIVE_MIN_LEN: Final[int] = 3
_WINDOWS_DRIVE_PATH_MIN_LEN: Final[int] = 2
_ENCODED_PATH_CONTROL_RE: Final[re.Pattern[str]] = re.compile(r"%(?:2e|2f|5c|00)", re.IGNORECASE)
_URI_SCHEME_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*$")
_GLOB_MAGIC: Final[re.Pattern[str]] = re.compile(r"[*?\[]")
_TOK_LITERAL: Final[int] = 0
_TOK_ANY_CHAR: Final[int] = 1
_TOK_STAR: Final[int] = 2
_TOK_CHAR_CLASS: Final[int] = 3


def extract_uri_scheme(uri: str) -> str | None:
    """Return the lowercased URI scheme when ``uri`` starts with ``<scheme>://``, else ``None``."""
    if "://" not in uri:
        return None
    candidate = uri.split("://", 1)[0]
    if _URI_SCHEME_RE.match(candidate) is None:
        return None
    return candidate.lower()


def is_file_uri(uri: str) -> bool:
    """Return ``True`` when ``uri`` uses the ``file://`` scheme (case-insensitive)."""
    prefix_len = len(FILE_SCHEME_PREFIX)
    return len(uri) >= prefix_len and uri[:prefix_len].lower() == FILE_SCHEME_PREFIX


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


def ensure_path_within_root(
    path: "str | Path", root: "str | Path", *, root_resolved: bool = False, follow_leaf_symlink: bool = True
) -> str:
    """Return ``path`` as a ``root``-relative POSIX path, refusing anything outside ``root``.

    A relative path is joined to ``root``; an absolute path must already be inside
    it. Parent references are rejected before any filesystem call, and the
    resolved result is re-checked so a symlink cannot escape. When
    ``follow_leaf_symlink`` is ``False``, parent directories are resolved while
    the final path entry itself is not dereferenced so delete, move, and
    existence checks operate on the symlink entry itself.

    Args:
        path: Caller-supplied storage path.
        root: Directory the path must stay within.
        root_resolved: When ``True``, treat ``root`` as already resolved and skip
            calling ``Path.resolve()`` on it.
        follow_leaf_symlink: When ``True``, resolve the leaf entry too; when
            ``False``, resolve only parent directories and preserve a leaf symlink.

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
    raw_str = path if isinstance(path, str) else str(path)
    path_obj = path if isinstance(path, Path) else Path(raw_str)
    candidate = path_obj if path_obj.is_absolute() else root_obj / path_obj

    if (
        not follow_leaf_symlink
        and raw_str not in ("", ".")
        and not raw_str.endswith(("/", "\\", "/.", "\\."))
        and candidate.name not in ("", ".", "..")
    ):
        resolved = candidate.parent.resolve() / candidate.name
    else:
        resolved = candidate.resolve()

    if resolved != root_obj and root_obj not in resolved.parents:
        raise StoragePathTraversalError(str(path), str(root_obj))

    if resolved == root_obj:
        return ""
    return resolved.relative_to(root_obj).as_posix()


def validate_tree_symlinks(src: "str | Path", root: "str | Path", *, root_resolved: bool = False) -> None:
    """Verify every symlink reachable beneath directory ``src`` resolves within ``root``.

    Args:
        src: Directory tree about to be copied.
        root: Directory the tree and any symlink targets must stay within.
        root_resolved: When ``True``, treat ``root`` as already resolved.

    Raises:
        StoragePathTraversalError: If any nested or chained symlink escapes ``root``.
    """
    root_obj = (
        (root if isinstance(root, Path) else Path(str(root)))
        if root_resolved
        else (root.resolve() if isinstance(root, Path) else Path(str(root)).resolve())
    )
    src_obj = src if isinstance(src, Path) else Path(str(src))
    stack: list[Path] = [src_obj]
    visited: set[Path] = {src_obj.resolve()}
    while stack:
        current = stack.pop()
        with os.scandir(current) as entries:
            for entry in entries:
                if entry.is_symlink():
                    entry_path = Path(entry.path)
                    resolved = entry_path.resolve()
                    if resolved != root_obj and root_obj not in resolved.parents:
                        raise StoragePathTraversalError(str(entry_path), str(root_obj))
                    if resolved.is_dir() and resolved not in visited:
                        visited.add(resolved)
                        stack.append(resolved)
                elif entry.is_dir(follow_symlinks=False):
                    dir_path = Path(entry.path)
                    resolved = dir_path.resolve()
                    if resolved not in visited:
                        visited.add(resolved)
                        stack.append(dir_path)


def reject_remote_root_delete(resolved_path: str, base_path: str = "") -> None:
    """Refuse recursive deletion targeting the root of a remote store or ``base_path``.

    Normalizes ``file://`` URIs and POSIX segments so inputs such as ``""``,
    ``"."``, ``"./."``, ``"/./."``, ``"file:///"``, and ``"file:///."`` are
    rejected even after joining with ``base_path``.

    Args:
        resolved_path: Path returned by ``resolve_storage_path``.
        base_path: Configured store base path prefix, possibly empty.

    Raises:
        StorageOperationFailedError: If ``resolved_path`` resolves to the root or ``base_path``.
    """
    candidate = parse_file_uri_path(resolved_path) if is_file_uri(resolved_path) else resolved_path
    resolved_parts = [seg for seg in PurePosixPath(candidate).parts if seg not in ("/", "", ".")]
    base_parts = [seg for seg in PurePosixPath(base_path).parts if seg not in ("/", "", ".")] if base_path else []
    if not resolved_parts or (base_parts and resolved_parts == base_parts):
        msg = "Refusing to delete the storage root"
        raise StorageOperationFailedError(msg)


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
    if not target_path.is_symlink():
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

    parts = _collapse_double_star_segments(pattern.split("/"))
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


def match_glob(pattern: str, key: str) -> bool:
    """Match ``key`` against ``pattern`` in polynomial worst-case time without regex backtracking.

    Honors the same semantics as :func:`glob_to_regex`: ``*`` and ``?`` match
    within one path segment, ``[...]`` matches a single-character class with
    optional ``!``/``^`` negation, and ``**`` matches zero or more whole
    non-empty segments (or any remaining suffix when trailing).

    Args:
        pattern: Glob pattern in POSIX form.
        key: Candidate object key in POSIX form.

    Returns:
        ``True`` when ``pattern`` matches the entire ``key``.
    """
    if not pattern:
        return False
    pat_parts = _collapse_double_star_segments(pattern.split("/"))
    key_parts = key.split("/")
    n_key = len(key_parts)
    dp = [False] * (n_key + 1)
    dp[0] = True
    last_index = len(pat_parts) - 1
    for index, part in enumerate(pat_parts):
        if part == "**":
            if index == last_index:
                return any(dp[:n_key])
            new_dp = list(dp)
            for k in range(n_key):
                if new_dp[k] and key_parts[k]:
                    new_dp[k + 1] = True
            dp = new_dp
            continue
        tokens = _tokenize_glob_segment(part)
        new_dp = [False] * (n_key + 1)
        matched_any = False
        for k in range(n_key):
            if dp[k] and _match_glob_segment_tokens(tokens, key_parts[k]):
                new_dp[k + 1] = True
                matched_any = True
        if not matched_any:
            return False
        dp = new_dp
    return dp[n_key]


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

    if is_file_uri(path_str):
        if ".." in path_str:
            reject_parent_traversal(path_str)
        decoded_file_path = parse_file_uri_path(path_str)
        if strip_file_scheme or bool(base_path):
            path_str = decoded_file_path
    else:
        reject_parent_traversal(path_str)

    if protocol.lower() in _LOCAL_PROTOCOLS:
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


def _collapse_double_star_segments(parts: list[str]) -> list[str]:
    """Collapse consecutive ``**`` segments so matching never branches redundantly."""
    collapsed: list[str] = []
    for part in parts:
        if part == "**" and collapsed and collapsed[-1] == "**":
            continue
        collapsed.append(part)
    return collapsed


def _glob_segment_regex(segment: str) -> str:
    """Translate one glob path segment to regex source that never crosses ``/``."""
    out: list[str] = []
    index = 0
    length = len(segment)
    while index < length:
        char = segment[index]
        if char == "*":
            out.append("[^/]*")
            while index < length and segment[index] == "*":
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


def _tokenize_glob_segment(segment: str) -> list[tuple[int, object]]:
    """Parse a single glob segment into fixed-width atoms and collapsed star wildcards."""
    tokens: list[tuple[int, object]] = []
    index = 0
    length = len(segment)
    while index < length:
        char = segment[index]
        if char == "*":
            if not tokens or tokens[-1][0] != _TOK_STAR:
                tokens.append((_TOK_STAR, None))
            while index < length and segment[index] == "*":
                index += 1
        elif char == "?":
            tokens.append((_TOK_ANY_CHAR, None))
            index += 1
        elif char == "[":
            close = segment.find("]", index + 1)
            body = segment[index + 1 : close] if close != -1 else ""
            negated = body.startswith(("!", "^"))
            if negated:
                body = body[1:]
            if close == -1 or not body:
                tokens.append((_TOK_LITERAL, char))
                index += 1
                continue
            tokens.append((_TOK_CHAR_CLASS, _compile_char_class(body, negated=negated)))
            index = close + 1
        else:
            tokens.append((_TOK_LITERAL, char))
            index += 1
    return tokens


def _compile_char_class(body: str, *, negated: bool) -> tuple[bool, frozenset[str], tuple[tuple[str, str], ...]]:
    """Compile a character class body into literal characters and ``(lo, hi)`` ranges."""
    chars: set[str] = set()
    ranges: list[tuple[str, str]] = []
    index = 0
    length = len(body)
    while index < length:
        if index + 2 < length and body[index + 1] == "-":
            ranges.append((body[index], body[index + 2]))
            index += 3
        else:
            chars.add(body[index])
            index += 1
    return (negated, frozenset(chars), tuple(ranges))


def _match_char_class(spec: tuple[bool, frozenset[str], tuple[tuple[str, str], ...]], char: str) -> bool:
    negated, chars, ranges = spec
    matched = char in chars or any(lo <= char <= hi for lo, hi in ranges)
    return not matched if negated else matched


def _match_glob_segment_tokens(tokens: list[tuple[int, object]], text: str) -> bool:
    """Match tokenized segment atoms against ``text`` using iterative star-fallback."""
    p_idx = 0
    t_idx = 0
    star_p = -1
    star_t = 0
    n_tok = len(tokens)
    n_text = len(text)
    while t_idx < n_text:
        if p_idx < n_tok:
            kind, value = tokens[p_idx]
            if kind == _TOK_STAR:
                star_p = p_idx
                star_t = t_idx
                p_idx += 1
                continue
            ch = text[t_idx]
            if (
                kind == _TOK_ANY_CHAR
                or (kind == _TOK_LITERAL and ch == value)
                or (kind == _TOK_CHAR_CLASS and _match_char_class(value, ch))  # type: ignore[arg-type]
            ):
                p_idx += 1
                t_idx += 1
                continue
        if star_p != -1:
            star_t += 1
            t_idx = star_t
            p_idx = star_p + 1
            continue
        return False
    while p_idx < n_tok and tokens[p_idx][0] == _TOK_STAR:
        p_idx += 1
    return p_idx == n_tok
