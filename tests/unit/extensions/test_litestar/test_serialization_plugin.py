"""Tests for SQLSpecPlugin's serialization wiring.

The plugin merges :data:`sqlspec.utils.serializers.DEFAULT_TYPE_ENCODERS`
into :class:`AppConfig` once at app-init, then relies on Litestar's own
per-handler ``resolve_type_encoders()`` machinery to merge user-supplied
route/controller/router-level encoders on top — no bidirectional thread
into sqlspec's serializer is needed.
"""

import datetime as dt
from typing import Any

import pytest
from litestar.config.app import AppConfig

from sqlspec.adapters.aiosqlite.config import AiosqliteConfig
from sqlspec.base import SQLSpec
from sqlspec.extensions.litestar._compat import build_di_provider
from sqlspec.extensions.litestar.plugin import SQLSpecPlugin
from sqlspec.typing import NUMPY_INSTALLED
from sqlspec.utils.serializers import DEFAULT_TYPE_ENCODERS


def _build_plugin() -> SQLSpecPlugin:
    sqlspec = SQLSpec()
    sqlspec.add_config(AiosqliteConfig(connection_config={"database": ":memory:"}))
    return SQLSpecPlugin(sqlspec=sqlspec)


def test_plugin_registers_default_encoders_into_app_config() -> None:
    plugin = _build_plugin()
    app_config = AppConfig()

    plugin.on_app_init(app_config)

    assert app_config.type_encoders is not None
    for key in DEFAULT_TYPE_ENCODERS:
        assert key in app_config.type_encoders


def test_user_encoder_overrides_sqlspec_default() -> None:
    """User encoder for an existing default key wins on conflict."""

    def user_dt(_v: dt.datetime) -> str:
        return "USER"

    plugin = _build_plugin()
    app_config = AppConfig(type_encoders={dt.datetime: user_dt})

    plugin.on_app_init(app_config)

    assert app_config.type_encoders is not None
    assert app_config.type_encoders[dt.datetime] is user_dt


def test_user_decoders_take_precedence_in_list_order() -> None:
    """User-supplied decoders are placed before SQLSpec's, so Litestar resolves them first."""

    def user_predicate(_t: Any) -> bool:
        return False

    def user_decoder(_t: type, _v: Any) -> Any:
        return None

    plugin = _build_plugin()
    app_config = AppConfig(type_decoders=[(user_predicate, user_decoder)])

    plugin.on_app_init(app_config)

    assert app_config.type_decoders is not None
    assert app_config.type_decoders[0] == (user_predicate, user_decoder)


@pytest.mark.skipif(not NUMPY_INSTALLED, reason="NumPy not installed")
def test_numpy_decoder_targets_signature_namespace_alias_not_ndarray() -> None:
    """The NumPy decoder must not match immutable ``np.ndarray`` during Litestar signature construction."""
    import numpy as np

    plugin = _build_plugin()
    app_config = AppConfig()

    plugin.on_app_init(app_config)

    ndarray_type = app_config.signature_namespace["ndarray"]
    assert ndarray_type is not np.ndarray
    assert issubclass(ndarray_type, np.ndarray)
    assert app_config.signature_namespace["np"].ndarray is ndarray_type
    assert app_config.type_decoders is not None
    assert any(predicate(ndarray_type) for predicate, _ in app_config.type_decoders)
    assert not any(predicate(np.ndarray) for predicate, _ in app_config.type_decoders)


def test_plugin_does_not_set_before_or_after_response_hooks() -> None:
    """Lifecycle hooks are not used: route-level encoder resolution is Litestar's own concern."""
    plugin = _build_plugin()
    app_config = AppConfig()

    plugin.on_app_init(app_config)

    assert app_config.before_request is None
    assert app_config.after_response is None


def test_on_app_init_preserves_user_dependencies_and_signature_namespace_and_deduplicates_signature_types() -> None:
    """User-defined dependencies and signature_namespace entries take precedence, and signature_types are deduplicated."""

    def custom_session() -> str:
        return "user-session"

    custom_provider = build_di_provider(custom_session, key="db_session", kind="named", sync_to_thread=False)
    sentinel_type = object()

    plugin = _build_plugin()
    app_config = AppConfig(
        dependencies={"db_session": custom_provider},
        signature_namespace={"ConnectionT": sentinel_type, "ndarray": sentinel_type},
    )

    plugin.on_app_init(app_config)
    sig_types_after_first = list(app_config.signature_types)
    plugin.on_app_init(app_config)

    assert app_config.dependencies["db_session"] is custom_provider
    assert app_config.signature_namespace["ConnectionT"] is sentinel_type
    assert app_config.signature_namespace["ndarray"] is sentinel_type
    assert app_config.signature_types == sig_types_after_first
    assert len(app_config.signature_types) == len(set(app_config.signature_types))
