"""Unit tests for OracleDB ``apply_driver_features`` defaults."""

import inspect
import io
import os
import shutil
import ssl
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import TYPE_CHECKING, Any, cast

import oracledb
import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.hazmat.primitives.serialization import pkcs12
from cryptography.x509.oid import NameOID
from oracledb import TransactionPriority

import sqlspec.adapters.oracledb._typing as oracle_typing
from sqlspec.adapters.oracledb import parse_sqlnet_ora, parse_tnsnames_ora
from sqlspec.adapters.oracledb._typing import OracleAsyncCursor
from sqlspec.adapters.oracledb.config import OracleAsyncConfig, OracleDriverFeatures, OracleSyncConfig
from sqlspec.adapters.oracledb.core import (
    _ORACLE_NLS_KEY_PATTERN,
    _ORACLE_TIME_ZONE_PATTERN,
    _ORACLE_UPPER_SIMPLE_IDENTIFIER_PATTERN,
    _UNQUOTED_ORACLE_IDENTIFIER_PATTERN,
    IMPLICIT_UPPER_COLUMN_PATTERN,
    OracleEndpoint,
    OracleTopologyConfig,
    _normalize_oracle_dbms_cloud_part,
    _validate_oracle_nls_parameters,
    _validate_oracle_time_zone,
    apply_driver_features,
    apply_oracle_transaction_priority,
    apply_wallet_ssl_context,
    build_duality_etag_update_sql,
    build_insert_statement,
    build_session_checkout_plsql,
    build_session_context_plsql,
    build_session_release_plsql,
    build_session_reset_plsql,
    build_tns_description,
    build_truncate_statement,
    create_mapped_exception,
    extract_duality_etag,
    extract_duality_view_etag,
    extract_oracle_wallet_zip,
    forget_oracle_session_state,
    format_table_identifier,
    get_oracle_transaction_priority,
    has_oracle_transaction_priority,
    inject_duality_view_etag,
    normalize_oracle_transaction_priority,
    sanitize_oracle_text_query,
)
from sqlspec.core import StatementConfig
from sqlspec.exceptions import DatabaseConnectionError, ImproperConfigurationError, OperationalError
from sqlspec.typing import NUMPY_INSTALLED

if TYPE_CHECKING:
    from sqlspec.adapters.oracledb._typing import OracleAsyncConnection


def _apply_features(features: dict[str, object] | None = None) -> dict[str, object]:
    _, resolved_features = apply_driver_features(StatementConfig(), features)
    return resolved_features


def test_apply_driver_features_returns_dict_when_input_none() -> None:
    """``apply_driver_features(None)`` returns a populated defaults dict."""
    features = _apply_features()
    assert isinstance(features, dict)
    assert "enable_numpy_vectors" in features
    assert "enable_lowercase_column_names" in features
    assert "enable_uuid_binary" in features


def test_apply_driver_features_sets_vector_return_format_default() -> None:
    """``vector_return_format`` defaults to ``"numpy"`` when NumPy is installed,
    otherwise ``"list"``.

    Mirrors the policy in chapter-3/spec.md §3 T5: NumPy users keep zero-copy
    ndarray reads as the default; pure-Python users get list[float|int].
    """
    features = _apply_features({})
    expected = "numpy" if NUMPY_INSTALLED else "list"
    assert features["vector_return_format"] == expected


def test_apply_driver_features_preserves_user_vector_return_format() -> None:
    """User-supplied ``vector_return_format`` is not overwritten by the default."""
    features = _apply_features({"vector_return_format": "list"})
    assert features["vector_return_format"] == "list"


def test_apply_driver_features_preserves_user_array_return_format() -> None:
    """User-supplied ``"array"`` return format survives the defaults pass."""
    features = _apply_features({"vector_return_format": "array"})
    assert features["vector_return_format"] == "array"


def test_apply_driver_features_honors_numpy_vectors_opt_out() -> None:
    """``enable_numpy_vectors=False`` keeps the driver-native VECTOR return type."""
    features = _apply_features({"enable_numpy_vectors": False})
    assert features["vector_return_format"] == "array"


def test_oracle_driver_features_typeddict_advertises_vector_return_format() -> None:
    """``OracleDriverFeatures`` exposes ``vector_return_format`` as a NotRequired field."""
    from sqlspec.adapters.oracledb.config import OracleDriverFeatures

    annotations = OracleDriverFeatures.__annotations__
    assert "vector_return_format" in annotations


def test_apply_driver_features_sets_varchar2_byte_limit_default() -> None:
    """``oracle_varchar2_byte_limit`` defaults to 4000 (Oracle SQL VARCHAR2 limit)."""
    features = _apply_features({})
    assert features["oracle_varchar2_byte_limit"] == 4000


def test_apply_driver_features_sets_raw_byte_limit_default() -> None:
    """``oracle_raw_byte_limit`` defaults to 2000 (Oracle SQL RAW limit)."""
    features = _apply_features({})
    assert features["oracle_raw_byte_limit"] == 2000


def test_apply_driver_features_preserves_user_varchar2_byte_limit() -> None:
    """User-supplied ``oracle_varchar2_byte_limit`` is not overwritten by the default.

    MAX_STRING_SIZE=EXTENDED databases may set this to 32767 to keep larger
    strings as VARCHAR2 instead of auto-coercing to CLOB.
    """
    features = _apply_features({"oracle_varchar2_byte_limit": 32767})
    assert features["oracle_varchar2_byte_limit"] == 32767


def test_apply_driver_features_preserves_user_raw_byte_limit() -> None:
    """User-supplied ``oracle_raw_byte_limit`` is not overwritten by the default."""
    features = _apply_features({"oracle_raw_byte_limit": 100})
    assert features["oracle_raw_byte_limit"] == 100


def test_apply_driver_features_defaults_fetch_lobs_false() -> None:
    """``fetch_lobs`` defaults to ``False`` while unrelated fetch tuning stays unset."""
    features = _apply_features({})
    assert features["fetch_lobs"] is False
    assert "arraysize" not in features
    assert "prefetchrows" not in features
    assert "fetch_decimals" not in features


def test_apply_driver_features_preserves_user_fetch_lobs_true() -> None:
    """User-supplied ``fetch_lobs=True`` remains an explicit opt-in escape hatch."""
    features = _apply_features({"fetch_lobs": True})
    assert features["fetch_lobs"] is True


def test_apply_driver_features_preserves_user_fetch_tuning_options() -> None:
    """User-supplied fetch tuning options survive the defaults pass."""
    features = _apply_features({"arraysize": 5000, "fetch_decimals": True})
    assert features["arraysize"] == 5000
    assert features["fetch_decimals"] is True


def test_oracle_driver_features_typeddict_advertises_varchar2_byte_limit() -> None:
    """``OracleDriverFeatures`` exposes ``oracle_varchar2_byte_limit``."""
    from sqlspec.adapters.oracledb.config import OracleDriverFeatures

    assert "oracle_varchar2_byte_limit" in OracleDriverFeatures.__annotations__


def test_oracle_driver_features_typeddict_advertises_raw_byte_limit() -> None:
    """``OracleDriverFeatures`` exposes ``oracle_raw_byte_limit``."""
    from sqlspec.adapters.oracledb.config import OracleDriverFeatures

    assert "oracle_raw_byte_limit" in OracleDriverFeatures.__annotations__


def test_config_no_mypyc_attr_oracledb_configs_importable() -> None:
    assert OracleAsyncConfig.__name__ == "OracleAsyncConfig"
    assert OracleSyncConfig.__name__ == "OracleSyncConfig"


class FakeAsyncRawCursor:
    def __init__(self, *, raise_on_close: bool = False) -> None:
        self.closed = False
        self.raise_on_close = raise_on_close

    def close(self) -> None:
        self.closed = True
        if self.raise_on_close:
            raise RuntimeError("close failed")


class FakeAsyncConnection:
    def __init__(self, cursor: FakeAsyncRawCursor) -> None:
        self.cursor_instance = cursor

    def cursor(self) -> FakeAsyncRawCursor:
        return self.cursor_instance


def test_typing_cursors_oracle_async_cursor_aexit_signature_uses_varargs() -> None:
    parameters = list(inspect.signature(OracleAsyncCursor.__aexit__).parameters.values())
    assert [parameter.name for parameter in parameters] == ["self", "_"]
    assert parameters[1].kind is inspect.Parameter.VAR_POSITIONAL


async def test_typing_cursors_oracle_async_cursor_closes_cursor() -> None:
    raw_cursor = FakeAsyncRawCursor()
    cursor = OracleAsyncCursor(cast("OracleAsyncConnection", FakeAsyncConnection(raw_cursor)))
    await cursor.__aenter__()
    await cursor.__aexit__(None, None, None)
    assert raw_cursor.closed is True


async def test_typing_cursors_oracle_async_cursor_suppresses_close_errors() -> None:
    raw_cursor = FakeAsyncRawCursor(raise_on_close=True)
    cursor = OracleAsyncCursor(cast("OracleAsyncConnection", FakeAsyncConnection(raw_cursor)))
    await cursor.__aenter__()
    await cursor.__aexit__(RuntimeError, RuntimeError("body failed"), None)
    assert raw_cursor.closed is True


def test_typing_exports_oracle_sync_cursor_still_importable() -> None:
    from sqlspec.adapters.oracledb._typing import OracleSyncCursor

    assert OracleSyncCursor is oracle_typing.OracleSyncCursor


def test_apply_driver_features_rejects_unknown_keys() -> None:
    assert OracleDriverFeatures is not None
    with pytest.raises(ImproperConfigurationError, match="Unknown Oracle driver_features"):
        apply_driver_features(StatementConfig(), {"unknown_oracle_knob": True})


def test_build_tns_description_multi_endpoint_and_rejects_injection() -> None:
    topology = OracleTopologyConfig(
        endpoints=(
            OracleEndpoint(host="rac1.example.com", port=1521, protocol="tcp"),
            OracleEndpoint(host="rac2.example.com", port=2484, protocol="tcps"),
        ),
        service_name="orcl_high.adb.oraclecloud.com",
        load_balance=True,
        failover=True,
        retry_count=3,
        retry_delay=2,
        transport_connect_timeout=5,
        sdu=65535,
        source_route=True,
        server="DEDICATED",
        failover_mode_type="SELECT",
        failover_mode_method="BASIC",
    )
    dsn = build_tns_description(topology)
    assert "(HOST=rac1.example.com)(PORT=1521)" in dsn
    assert "(PROTOCOL=TCPS)(HOST=rac2.example.com)(PORT=2484)" in dsn
    assert "(SERVICE_NAME=orcl_high.adb.oraclecloud.com)" in dsn
    assert "(LOAD_BALANCE=ON)" in dsn
    assert "(FAILOVER=ON)" in dsn
    assert "(RETRY_COUNT=3)" in dsn
    assert "(RETRY_DELAY=2)" in dsn
    assert "(TRANSPORT_CONNECT_TIMEOUT=5)" in dsn
    assert "(SDU=65535)" in dsn
    assert "(SOURCE_ROUTE=ON)" in dsn
    assert "(SERVER=DEDICATED)" in dsn
    assert "(FAILOVER_MODE=(TYPE=SELECT)(METHOD=BASIC))" in dsn

    with pytest.raises(ImproperConfigurationError):
        build_tns_description(
            OracleTopologyConfig(endpoints=(OracleEndpoint(host="bad)host", port=1521),), service_name="svc")
        )


def test_extract_oracle_wallet_zip_validates_entries_and_permissions() -> None:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.pem", b"pem-content")
        zf.writestr("tnsnames.ora", b"orcl_high = (DESCRIPTION=...)")
    extracted_dir = extract_oracle_wallet_zip(buf.getvalue())
    try:
        wallet_path = Path(extracted_dir)
        assert (wallet_path / "ewallet.pem").read_bytes() == b"pem-content"
        assert (wallet_path / "tnsnames.ora").exists()
    finally:
        shutil.rmtree(extracted_dir, ignore_errors=True)

    slip_buf = io.BytesIO()
    with zipfile.ZipFile(slip_buf, "w") as zf:
        zf.writestr("../evil.pem", b"pwn")
    with pytest.raises(ImproperConfigurationError, match="Unsafe path in Oracle wallet archive"):
        extract_oracle_wallet_zip(slip_buf.getvalue())


def test_sanitize_oracle_text_query_escapes_reserved_words_and_syntax() -> None:
    sanitized = sanitize_oracle_text_query("NOT (foo & bar) OR NEAR")
    assert sanitized == "{NOT} ACCUM {foo} ACCUM {bar} ACCUM {OR} ACCUM {NEAR}"
    assert sanitize_oracle_text_query("   !@#$%^&*()   ") == ""


def test_sanitize_oracle_text_query_near_and_boolean_operators() -> None:
    """NEAR operator should emit functional NEAR((...)) syntax and reject unknown operators."""
    assert sanitize_oracle_text_query("dark roast espresso", operator="NEAR") == "NEAR(({dark}, {roast}, {espresso}))"
    assert sanitize_oracle_text_query("dark roast", operator="near") == "NEAR(({dark}, {roast}))"
    assert sanitize_oracle_text_query("espresso", operator="NEAR") == "{espresso}"
    assert sanitize_oracle_text_query("   !@#$%^&*()   ", operator="NEAR") == ""
    assert sanitize_oracle_text_query("alpha beta", operator="and") == "{alpha} AND {beta}"
    assert sanitize_oracle_text_query("alpha beta", operator=" OR ") == "{alpha} OR {beta}"
    assert sanitize_oracle_text_query("alpha beta", operator="accum") == "{alpha} ACCUM {beta}"

    with pytest.raises(ImproperConfigurationError, match="Unsupported Oracle Text operator"):
        sanitize_oracle_text_query("alpha beta", operator="WITHIN")

    with pytest.raises(ImproperConfigurationError, match="Unsupported Oracle Text operator"):
        sanitize_oracle_text_query("", operator="INVALID")


def test_duality_view_etag_helpers_extract_inject_and_build_update_sql() -> None:
    doc = {"_metadata": {"etag": "etag-abc-123"}, "id": 42, "name": "Order"}
    with pytest.warns(DeprecationWarning, match="extract_duality_view_etag"):
        assert extract_duality_etag(doc) == "etag-abc-123"
    assert extract_duality_view_etag(doc) == "etag-abc-123"
    with pytest.warns(DeprecationWarning, match="extract_duality_view_etag"):
        assert extract_duality_etag({"id": 42}) is None

    injected = inject_duality_view_etag({"id": 42}, "etag-999")
    assert injected["_metadata"]["etag"] == "etag-999"

    sql = build_duality_etag_update_sql("orders_dv")
    assert "JSON_VALUE(DATA, '$._metadata.etag') = :expected_etag" in sql


def test_extract_oracle_wallet_zip_converts_ewallet_p12_to_pem() -> None:
    """Wallet archives containing only ewallet.p12 should materialize a 0o600 ewallet.pem."""
    p12_bytes = _build_test_p12_bytes(b"WalletSecret123")
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_bytes)
        zf.writestr("tnsnames.ora", b"mydb_high = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb)(PORT=1522)))")

    extracted_dir = extract_oracle_wallet_zip(buf.getvalue(), wallet_password="WalletSecret123")
    try:
        pem_path = extracted_dir / "ewallet.pem"
        assert pem_path.is_file()
        pem_bytes = pem_path.read_bytes()
        pem_text = pem_bytes.decode("utf-8")
        assert "-----BEGIN ENCRYPTED PRIVATE KEY-----" in pem_text
        assert "-----BEGIN CERTIFICATE-----" in pem_text
        assert serialization.load_pem_private_key(pem_bytes, password=b"WalletSecret123") is not None
        with pytest.raises(TypeError):
            serialization.load_pem_private_key(pem_bytes, password=None)
        assert (pem_path.stat().st_mode & 0o777) == 0o600
        assert (extracted_dir.stat().st_mode & 0o777) == 0o700
    finally:
        shutil.rmtree(extracted_dir, ignore_errors=True)

    with pytest.raises(ImproperConfigurationError, match="ewallet\\.p12"):
        extract_oracle_wallet_zip(buf.getvalue(), wallet_password="WrongPassword")

    with pytest.raises(ImproperConfigurationError, match="ewallet\\.p12"):
        extract_oracle_wallet_zip(buf.getvalue())


def test_extract_oracle_wallet_zip_deterministic_hash_and_directory_input(tmp_path: Path) -> None:
    """Wallet extraction should reuse content-hashed temp dirs and accept pre-extracted directories."""
    p12_unencrypted = _build_test_p12_bytes(None)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_unencrypted)
        zf.writestr("tnsnames.ora", b"mydb_tp = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb)(PORT=1522)))")

    first_dir = extract_oracle_wallet_zip(buf.getvalue())
    second_dir = extract_oracle_wallet_zip(buf.getvalue())
    try:
        assert first_dir == second_dir
        assert (first_dir / "ewallet.pem").is_file()
        unencrypted_pem = (first_dir / "ewallet.pem").read_bytes()
        assert b"-----BEGIN PRIVATE KEY-----" in unencrypted_pem
        assert serialization.load_pem_private_key(unencrypted_pem, password=None) is not None
    finally:
        shutil.rmtree(first_dir, ignore_errors=True)

    wallet_dir = tmp_path / "existing_wallet"
    wallet_dir.mkdir()
    (wallet_dir / "ewallet.p12").write_bytes(_build_test_p12_bytes(b"DirSecret"))
    (wallet_dir / "tnsnames.ora").write_text(
        "mydb_low = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb)(PORT=1522)))", encoding="utf-8"
    )

    resolved_dir = extract_oracle_wallet_zip(wallet_dir, wallet_password="DirSecret")
    try:
        assert resolved_dir != wallet_dir.resolve()
        assert not (wallet_dir / "ewallet.pem").exists()
        assert (resolved_dir.stat().st_mode & 0o777) == 0o700
        assert (resolved_dir / "ewallet.pem").is_file()
        assert (resolved_dir / "tnsnames.ora").is_file()
        assert ((resolved_dir / "ewallet.pem").stat().st_mode & 0o777) == 0o600
    finally:
        shutil.rmtree(resolved_dir, ignore_errors=True)

    pre_pem_dir = tmp_path / "existing_pem_wallet"
    pre_pem_dir.mkdir()
    (pre_pem_dir / "ewallet.pem").write_bytes(b"existing-pem")
    assert extract_oracle_wallet_zip(pre_pem_dir) == pre_pem_dir.resolve()

    empty_dir = tmp_path / "empty_wallet"
    empty_dir.mkdir()
    with pytest.raises(ImproperConfigurationError):
        extract_oracle_wallet_zip(empty_dir)


def test_parse_tnsnames_ora_and_sqlnet_ora_multiline_and_comments(tmp_path: Path) -> None:
    """TNS and sqlnet parsers should handle comments, multi-line descriptors, and alias lists."""
    tns_content = (
        "# Autonomous Database TNS aliases\n"
        "mydb_high, mydb_tp =\n"
        "  (DESCRIPTION =\n"
        "    (RETRY_COUNT = 20)\n"
        "    (ADDRESS = (PROTOCOL = TCPS)(PORT = 1522)(HOST = adb.us-ashburn-1.oraclecloud.com))\n"
        "    (CONNECT_DATA = (SERVICE_NAME = g123_mydb_high.adb.oraclecloud.com))\n"
        "    (SECURITY = (SSL_SERVER_DN_MATCH = YES))\n"
        "  )\n"
        "\n"
        "mydb_low = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(PORT=1522)(HOST=adb.oraclecloud.com))"
        "(CONNECT_DATA=(SERVICE_NAME=g123_mydb_low.adb.oraclecloud.com)))\n"
    )
    tns_file = tmp_path / "tnsnames.ora"
    tns_file.write_text(tns_content, encoding="utf-8")

    parsed_from_file = parse_tnsnames_ora(tns_file)
    parsed_from_dir = parse_tnsnames_ora(tmp_path)
    parsed_from_text = parse_tnsnames_ora(tns_content)
    assert parsed_from_file == parsed_from_dir == parsed_from_text
    assert "mydb_high" in parsed_from_file
    assert "mydb_tp" in parsed_from_file
    assert parsed_from_file["mydb_high"] == parsed_from_file["mydb_tp"]
    assert "(SERVICE_NAME = g123_mydb_high.adb.oraclecloud.com)" in parsed_from_file["mydb_high"]
    assert "mydb_low" in parsed_from_file
    assert os.environ.get("TNS_ADMIN") is None or str(tmp_path) != os.environ.get("TNS_ADMIN")

    sqlnet_file = tmp_path / "sqlnet.ora"
    sqlnet_file.write_text(
        '# Wallet settings\nWALLET_LOCATION = (SOURCE = (METHOD = file))\nSSL_SERVER_DN_MATCH = "yes"\n',
        encoding="utf-8",
    )
    sqlnet_settings = parse_sqlnet_ora(sqlnet_file)
    assert sqlnet_settings["SSL_SERVER_DN_MATCH"] == "yes"

    eq_dir = tmp_path / "env=prod"
    eq_dir.mkdir()
    (eq_dir / "tnsnames.ora").write_text(tns_content, encoding="utf-8")
    (eq_dir / "sqlnet.ora").write_text("SSL_SERVER_DN_MATCH = no\n", encoding="utf-8")
    assert parse_tnsnames_ora(str(eq_dir))["mydb_low"] == parsed_from_file["mydb_low"]
    assert parse_tnsnames_ora(str(eq_dir / "tnsnames.ora"))["mydb_tp"] == parsed_from_file["mydb_tp"]
    assert parse_sqlnet_ora(str(eq_dir))["SSL_SERVER_DN_MATCH"] == "no"
    assert parse_sqlnet_ora(str(eq_dir / "sqlnet.ora"))["SSL_SERVER_DN_MATCH"] == "no"


def test_extract_oracle_wallet_zip_rejects_symlinks(tmp_path: Path) -> None:
    """Wallet extraction rejects symlinked target directories and symlinked wallet files."""
    p12_bytes = _build_test_p12_bytes(None)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr("ewallet.p12", p12_bytes)
        zf.writestr("tnsnames.ora", b"mydb_tp = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=adb)(PORT=1522)))")

    real_dir = tmp_path / "real_target"
    real_dir.mkdir()
    symlink_target = tmp_path / "symlink_target"
    symlink_target.symlink_to(real_dir)

    with pytest.raises(ImproperConfigurationError, match="symlink"):
        extract_oracle_wallet_zip(buf.getvalue(), target_dir=symlink_target)

    valid_target = tmp_path / "valid_target"
    valid_target.mkdir(mode=0o700)
    decoy_file = tmp_path / "decoy.pem"
    decoy_file.write_text("ORIGINAL", encoding="utf-8")
    (valid_target / "ewallet.pem").symlink_to(decoy_file)

    with pytest.raises(ImproperConfigurationError, match="symlink"):
        extract_oracle_wallet_zip(buf.getvalue(), target_dir=valid_target)
    assert decoy_file.read_text(encoding="utf-8") == "ORIGINAL"


def _build_test_p12_bytes(password: bytes | None = b"WalletSecret123") -> bytes:
    """Generate an in-memory PKCS#12 wallet payload with a private key and self-signed certificate."""
    private_key = ec.generate_private_key(ec.SECP256R1())
    subject = issuer = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "adb.oraclecloud.com")])
    now = datetime.now(UTC)
    cert = (
        x509
        .CertificateBuilder()
        .subject_name(subject)
        .issuer_name(issuer)
        .public_key(private_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - timedelta(minutes=5))
        .not_valid_after(now + timedelta(days=1))
        .sign(private_key, hashes.SHA256())
    )
    encryption = (
        serialization.BestAvailableEncryption(password) if password is not None else serialization.NoEncryption()
    )
    return pkcs12.serialize_key_and_certificates(
        name=b"oracle-wallet", key=private_key, cert=cert, cas=[cert], encryption_algorithm=encryption
    )


def test_apply_wallet_ssl_context_with_config_dir_only(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """apply_wallet_ssl_context resolves ewallet.pem via config_dir when wallet_location is missing."""
    p12_bytes = _build_test_p12_bytes(None)
    wallet_dir = tmp_path / "wallet_via_config_dir"
    wallet_dir.mkdir()
    (wallet_dir / "ewallet.p12").write_bytes(p12_bytes)
    extract_oracle_wallet_zip(wallet_dir, target_dir=wallet_dir)
    assert (wallet_dir / "ewallet.pem").is_file()

    fake_ctx = ssl.create_default_context()
    fake_ctx.verify_flags |= ssl.VERIFY_X509_STRICT
    monkeypatch.setattr(ssl, "create_default_context", lambda: fake_ctx)

    conn_config: dict[str, Any] = {"config_dir": str(wallet_dir)}
    apply_wallet_ssl_context(conn_config)
    assert "ssl_context" in conn_config
    assert conn_config["ssl_context"] is not None
    assert not (conn_config["ssl_context"].verify_flags & ssl.VERIFY_X509_STRICT)


def test_apply_wallet_ssl_context_noop_when_no_wallet() -> None:
    """apply_wallet_ssl_context does nothing when neither wallet_location nor config_dir is set."""
    conn_config: dict[str, Any] = {"user": "app", "password": "secret"}
    apply_wallet_ssl_context(conn_config)
    assert "ssl_context" not in conn_config


def test_ora_08177_maps_to_serialization_conflict_error() -> None:
    """ORA-08177 maps to SerializationConflictError."""
    import oracledb

    from sqlspec.adapters.oracledb.core import create_mapped_exception
    from sqlspec.exceptions import SerializationConflictError

    error = oracledb.DatabaseError("ORA-08177: can't serialize access for this transaction")
    mapped = create_mapped_exception(error)
    assert isinstance(mapped, SerializationConflictError)


def test_ora_42699_maps_to_serialization_conflict_error() -> None:
    """ORA-42699 maps to SerializationConflictError."""
    import oracledb

    from sqlspec.adapters.oracledb.core import create_mapped_exception
    from sqlspec.exceptions import SerializationConflictError

    error = oracledb.DatabaseError("ORA-42699: transaction isolation violation")
    mapped = create_mapped_exception(error)
    assert isinstance(mapped, SerializationConflictError)


def test_dpy_4024_maps_to_query_timeout_error() -> None:
    """DPY-4024 maps to QueryTimeoutError."""
    import oracledb

    from sqlspec.adapters.oracledb.core import create_mapped_exception
    from sqlspec.exceptions import QueryTimeoutError

    error = oracledb.OperationalError("DPY-4024: call timeout expired")
    mapped = create_mapped_exception(error)
    assert isinstance(mapped, QueryTimeoutError)


def test_ora_data_and_timeout_error_mappings() -> None:
    """Verify ORA-40441, ORA-51803, ORA-01476 map to DataError, ORA-03136 maps to ConnectionTimeoutError."""
    import oracledb

    from sqlspec.adapters.oracledb.core import create_mapped_exception
    from sqlspec.exceptions import ConnectionTimeoutError, DataError

    assert isinstance(create_mapped_exception(oracledb.DatabaseError("ORA-40441: JSON syntax error")), DataError)
    assert isinstance(create_mapped_exception(oracledb.DatabaseError("ORA-51803: vector operation error")), DataError)
    assert isinstance(create_mapped_exception(oracledb.DatabaseError("ORA-01476: divisor is equal to zero")), DataError)
    assert isinstance(
        create_mapped_exception(oracledb.DatabaseError("ORA-03136: inbound connection timed out")),
        ConnectionTimeoutError,
    )


@pytest.mark.parametrize("boundary", ["statement", "STATEMENT"])
def test_drcp_guard_preserves_only_stateless_context(boundary: str) -> None:
    from sqlspec.adapters.oracledb.core import OracleSessionContextConfig, validate_oracle_drcp_and_mode_constraints

    config = validate_oracle_drcp_and_mode_constraints(
        {"pool_boundary": boundary}, {"session_context_hook": OracleSessionContextConfig(module="api")}
    )
    assert config["pool_boundary"] == "statement"
    with pytest.raises(ImproperConfigurationError, match="stateful"):
        validate_oracle_drcp_and_mode_constraints(
            {"dsn": "localhost/db?pool_boundary=statement"}, {"session_context_hook": {"edition": "V2"}}
        )
    with pytest.raises(ImproperConfigurationError, match="edition"):
        validate_oracle_drcp_and_mode_constraints({"edition": "V2", "dsn": "(CONNECT_DATA=(CCLASS=APP))"})


def test_oracle_acquire_options_normalization() -> None:
    from oracledb import Purity, TransactionPriority

    from sqlspec.adapters.oracledb.core import OracleAcquireOptions

    options = OracleAcquireOptions(sharding_key=("acme", 7), purity="self", transaction_priority="high")
    equivalent = OracleAcquireOptions(
        sharding_key=["acme", 7], purity=Purity.SELF, transaction_priority=TransactionPriority.HIGH
    )
    assert options == equivalent
    assert hash(options) == hash(equivalent)
    assert options.sharding_key == ["acme", 7]
    assert options.purity == int(Purity.SELF)
    assert options.transaction_priority == TransactionPriority.HIGH
    assert OracleAcquireOptions().is_default()
    assert options.is_default() is False


@pytest.mark.parametrize(
    "kwargs",
    [
        {"sharding_key": "acme"},
        {"sharding_key": []},
        {"super_sharding_key": ["us"]},
        {"purity": True},
        {"transaction_priority": True},
        {"transaction_priority": "URGENT"},
    ],
)
def test_oracle_acquire_options_reject_invalid_inputs(kwargs: dict[str, Any]) -> None:
    from sqlspec.adapters.oracledb.core import OracleAcquireOptions

    with pytest.raises(ImproperConfigurationError):
        OracleAcquireOptions(**kwargs)


def test_oracle_state_tag_is_canonical_and_validated() -> None:
    from sqlspec.adapters.oracledb.core import synthesize_session_state_tag

    assert (
        synthesize_session_state_tag(
            {
                "edition": "V2",
                "time_zone": "UTC",
                "nls_parameters": {"NLS_DATE_FORMAT": "YYYY-MM-DD"},
                "current_schema": "APP",
                "standby_max_data_delay": 5,
                "adg_redirect_dml": True,
            },
            explicit_tag="ROLE=ANALYST",
        )
        == "ADG_REDIRECT_DML=TRUE;CURRENT_SCHEMA=APP;EDITION=V2;NLS_DATE_FORMAT=YYYY-MM-DD;ROLE=ANALYST;STANDBY_MAX_DATA_DELAY=5;TIME_ZONE=UTC"
    )
    for tag in ("BROKEN", "A=", "=X", "A=X\nY"):
        with pytest.raises(ImproperConfigurationError):
            synthesize_session_state_tag(None, explicit_tag=tag)


@pytest.mark.parametrize("callback", ["", "pkg.p; DROP TABLE t", "a.b.c.d"])
def test_oracle_plsql_callback_validation(callback: str) -> None:
    from sqlspec.adapters.oracledb.core import validate_oracle_session_callback

    with pytest.raises(ImproperConfigurationError):
        validate_oracle_session_callback(callback, is_thin_mode=False)


def test_clientcontext_checkout_and_release_uses_native_piggybacks() -> None:
    from types import SimpleNamespace
    from unittest.mock import Mock

    from sqlspec.adapters.oracledb.core import (
        OracleSessionContextConfig,
        execute_session_checkout_sync,
        execute_session_release_sync,
    )

    connection = SimpleNamespace(
        set_app_context=Mock(), clear_app_context=Mock(), current_schema="", username="APP", cursor=Mock()
    )
    hook = OracleSessionContextConfig(
        contexts={"clientcontext": {"TENANT_ID": "a", "OPTIONAL": lambda: None}},
        client_identifier="user",
        module="界" * 30,
        clientinfo="info",
        dbop="read",
        current_schema="TENANT_A",
    )
    execute_session_checkout_sync(connection, hook)
    connection.set_app_context.assert_called_once_with("CLIENTCONTEXT", TENANT_ID="a")
    assert connection.current_schema == "TENANT_A"
    assert len(connection.module.encode()) == 48
    assert connection.clientinfo == "info"
    connection.cursor.assert_not_called()
    execute_session_release_sync(connection, hook)
    connection.clear_app_context.assert_called_once_with("CLIENTCONTEXT")
    assert connection.current_schema == "APP"
    assert connection.client_identifier is None
    assert connection.clientinfo is None
    connection.cursor.assert_not_called()


def test_oracle_release_context_names_are_bound_and_sequential() -> None:
    from sqlspec.adapters.oracledb.core import build_session_release_plsql

    sql, binds = build_session_release_plsql({
        "contexts": {"CLIENTCONTEXT": {"A": "v"}, "PRIVATE_CTX": {"B": "v"}},
        "clear_context_namespaces": ["OTHER_CTX", "clientcontext"],
    })
    assert sql == "BEGIN DBMS_SESSION.CLEAR_ALL_CONTEXT(:p_clr_ns_0); DBMS_SESSION.CLEAR_CONTEXT(:p_clr_ns_1); END;"
    assert binds == {"p_clr_ns_0": "OTHER_CTX", "p_clr_ns_1": "PRIVATE_CTX"}


def test_end_user_security_redacts_and_validates_credentials() -> None:
    from sqlspec.adapters.oracledb.core import OracleEndUserSecurityConfig

    security = OracleEndUserSecurityConfig(
        "token-secret",
        end_user_identity=("alice", "key-secret"),
        data_roles=("ANALYST",),
        attributes={"TENANT_ID": "a"},
    )
    assert security.data_roles == ["ANALYST"]
    assert security == OracleEndUserSecurityConfig(
        "token-secret", end_user_identity=("alice", "key-secret"), data_roles=["ANALYST"], attributes={"TENANT_ID": "a"}
    )
    assert (
        repr(security)
        == "OracleEndUserSecurityConfig(database_access_token='***', end_user_identity='***', data_roles=<redacted>, attributes=<redacted>)"
    )
    for kwargs in (
        {"database_access_token": ""},
        {"database_access_token": "token", "data_roles": "ADMIN"},
        {"database_access_token": "token", "attributes": {"BAD;KEY": "x"}},
    ):
        with pytest.raises(ImproperConfigurationError):
            OracleEndUserSecurityConfig(**kwargs)


@pytest.mark.parametrize("delay", [True, False, -1, "bad"])
def test_oracle_adg_session_delay_rejects_invalid_values(delay) -> None:
    from sqlspec.adapters.oracledb.core import OracleSessionContextConfig

    with pytest.raises(ImproperConfigurationError):
        OracleSessionContextConfig(standby_max_data_delay=delay)


def test_oracle_adg_checkout_release_compilation_and_tenant_composition() -> None:
    from sqlspec.adapters.oracledb.core import (
        OracleSessionContextConfig,
        build_session_checkout_plsql,
        build_session_release_plsql,
    )
    from sqlspec.adapters.oracledb.tenant import compose_tenant_session_hook

    original = OracleSessionContextConfig(standby_max_data_delay=0, adg_redirect_dml=True, sync_with_primary=True)
    composed = compose_tenant_session_hook(original)
    checkout, _ = build_session_checkout_plsql(composed)
    assert "ALTER SESSION SET STANDBY_MAX_DATA_DELAY = 0" in (checkout or "")
    assert "ALTER SESSION ENABLE ADG_REDIRECT_DML" in (checkout or "")
    assert "ALTER SESSION SYNC WITH PRIMARY" in (checkout or "")
    release, _ = build_session_release_plsql(composed)
    assert "ALTER SESSION SET STANDBY_MAX_DATA_DELAY = NONE" in (release or "")
    assert "ALTER SESSION DISABLE ADG_REDIRECT_DML" in (release or "")


@pytest.mark.parametrize("is_async", [False, True])
async def test_oracle_adg_checkout_maps_native_lag_and_does_not_skip_safety_settings(is_async: bool) -> None:
    from unittest.mock import AsyncMock, MagicMock

    import oracledb

    from sqlspec.adapters.oracledb.core import (
        OracleSessionContextConfig,
        execute_session_checkout_async,
        execute_session_checkout_sync,
    )
    from sqlspec.exceptions import ReplicaUnavailableError

    connection = MagicMock()
    cursor = MagicMock()
    connection.cursor.return_value.__enter__.return_value = cursor
    cursor.execute = AsyncMock() if is_async else MagicMock()
    config = OracleSessionContextConfig(standby_max_data_delay=5, sync_with_primary=True)
    if is_async:
        await execute_session_checkout_async(connection, config, skip_alter_session=True)
    else:
        execute_session_checkout_sync(connection, config, skip_alter_session=True)
    assert "STANDBY_MAX_DATA_DELAY = 5" in cursor.execute.call_args.args[0]
    native = oracledb.DatabaseError("ORA-03172: standby lag")
    cursor.execute.side_effect = native
    with pytest.raises(ReplicaUnavailableError) as caught:
        if is_async:
            await execute_session_checkout_async(connection, config)
        else:
            execute_session_checkout_sync(connection, config)
    assert caught.value.__cause__ is native


def test_unchanged_transaction_priority_does_not_assign_native_property() -> None:
    from oracledb import TransactionPriority

    from sqlspec.adapters.oracledb.core import apply_oracle_transaction_priority

    class Connection:
        @property
        def transaction_priority(self) -> object:
            return TransactionPriority.HIGH

        @transaction_priority.setter
        def transaction_priority(self, value: object) -> None:
            raise RuntimeError("priority assignment rejected during active transaction")

    apply_oracle_transaction_priority(Connection(), TransactionPriority.HIGH)


@pytest.mark.parametrize(
    ("raw_table", "expected_table"),
    [
        ("users", "users"),
        ("hr.employees", "hr.employees"),
        ('"HR"."emp""1"', '"HR"."emp""1"'),
        ('"mig\'versions"', '"mig\'versions"'),
    ],
)
def test_format_oracle_table_identifier_and_statement_builders(raw_table: str, expected_table: str) -> None:
    """Oracle table identifier formatter preserves valid unquoted and quoted identifiers."""
    assert format_table_identifier(raw_table) == expected_table
    assert build_truncate_statement(raw_table) == f"TRUNCATE TABLE {expected_table}"
    assert (
        build_insert_statement(raw_table, ["id", "user"])
        == f'INSERT INTO {expected_table} (id, "user") VALUES (:1, :2)'
    )


@pytest.mark.parametrize(
    "bad_table", ["", "   ", "bad;table", "a.b.c", "hr.", ".emp", '"unclosed', '"bad"inner"', "tbl\x00"]
)
def test_format_oracle_table_identifier_rejects_malformed_identifiers(bad_table: str) -> None:
    """Malformed Oracle table identifiers raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        format_table_identifier(bad_table)


@pytest.mark.parametrize("bad_col", ["", "col\x00", "col\nname"])
def test_build_insert_statement_rejects_control_column_names(bad_col: str) -> None:
    """Empty or control-bearing column names in Oracle INSERT statements raise ImproperConfigurationError."""
    with pytest.raises(ImproperConfigurationError):
        build_insert_statement("users", [bad_col])


def test_normalize_and_apply_default_transaction_priority_with_none_state() -> None:
    """Default TransactionPriority normalizes cleanly and treats None as equivalent to DEFAULT."""
    assert normalize_oracle_transaction_priority(TransactionPriority.DEFAULT) is TransactionPriority.DEFAULT

    class UntouchedConnection:
        def __init__(self) -> None:
            self.writes: list[object] = []
            self._priority: object = None

        @property
        def transaction_priority(self) -> object:
            return self._priority

        @transaction_priority.setter
        def transaction_priority(self, value: object) -> None:
            self.writes.append(value)
            self._priority = value

    conn = UntouchedConnection()
    initial_priority = get_oracle_transaction_priority(conn)
    assert initial_priority is TransactionPriority.DEFAULT
    assert has_oracle_transaction_priority(conn, initial_priority) is True

    apply_oracle_transaction_priority(conn, TransactionPriority.DEFAULT)
    assert conn.writes == []

    apply_oracle_transaction_priority(conn, "HIGH")
    assert conn.writes == [TransactionPriority.HIGH]
    assert has_oracle_transaction_priority(conn, initial_priority) is False


@pytest.mark.parametrize(
    ("valid_kwargs", "expected_tokens"),
    [
        ({"endpoints": [OracleEndpoint("primary-host")]}, ("primary-host",)),
        ({"address_lists": [[OracleEndpoint("site-a")], [OracleEndpoint("site-b")]]}, ("site-a", "site-b")),
    ],
    ids=["endpoints", "address_lists"],
)
def test_build_tns_description_validates_endpoints_and_address_lists(
    valid_kwargs: dict[str, Any], expected_tokens: tuple[str, ...]
) -> None:
    """TNS description rejects invalid hosts in both endpoints and address_lists."""
    valid = OracleTopologyConfig(service_name="APP_RW", **valid_kwargs)
    tns = build_tns_description(valid)
    assert "APP_RW" in tns
    assert all(token in tns for token in expected_tokens)

    mutated = OracleEndpoint("safe-host")
    mutated.host = "bad)host"
    invalid = (
        OracleTopologyConfig(service_name="APP_RW", endpoints=[mutated])
        if "endpoints" in valid_kwargs
        else OracleTopologyConfig(service_name="APP_RW", address_lists=[[mutated]])
    )
    with pytest.raises(ImproperConfigurationError, match="host"):
        build_tns_description(invalid)


def test_oracle_identifier_patterns_reject_trailing_newlines() -> None:
    """Oracle identifier and session parameter patterns reject trailing newlines."""
    assert IMPLICIT_UPPER_COLUMN_PATTERN.match("COL\n") is None
    assert _UNQUOTED_ORACLE_IDENTIFIER_PATTERN.match("TBL\n") is None
    assert _ORACLE_UPPER_SIMPLE_IDENTIFIER_PATTERN.match("TBL\n") is None
    assert _ORACLE_TIME_ZONE_PATTERN.match("UTC\n") is None
    assert _ORACLE_NLS_KEY_PATTERN.match("NLS_LANGUAGE\n") is None
    assert _normalize_oracle_dbms_cloud_part('"TBL\n"', full_identifier='"TBL\n"') == '"TBL\n"'
    with pytest.raises(ImproperConfigurationError):
        _validate_oracle_time_zone("UTC\n")
    with pytest.raises(ImproperConfigurationError):
        _validate_oracle_nls_parameters({"NLS_LANGUAGE\n": "AMERICAN"})


def _build_unsupported_priority_error(code: str) -> BaseException:
    error_obj = SimpleNamespace(full_code=code, code=0, message=f"{code}: unsupported")
    if code == "DPY-3043":
        return oracledb.NotSupportedError(error_obj)
    return oracledb.DatabaseError(error_obj)


@pytest.mark.parametrize("error_code", ["DPI-1066", "DPI-1050", "DPY-3043"])
def test_get_oracle_transaction_priority_tolerates_and_caches_unsupported_errors(error_code: str) -> None:
    """Unsupported server and client priority errors return None and skip repeated attribute reads."""

    class UnsupportedConnection:
        def __init__(self) -> None:
            self.reads = 0

        @property
        def transaction_priority(self) -> object:
            self.reads += 1
            raise _build_unsupported_priority_error(error_code)

    conn = UnsupportedConnection()
    try:
        assert get_oracle_transaction_priority(conn) is None
        assert conn.reads == 1
        assert get_oracle_transaction_priority(conn) is None
        assert conn.reads == 1

        forget_oracle_session_state(conn)
        assert get_oracle_transaction_priority(conn) is None
        assert conn.reads == 2
    finally:
        forget_oracle_session_state(conn)


@pytest.mark.parametrize("error_code", ["DPI-1066", "DPI-1050", "DPY-3043"])
def test_apply_oracle_transaction_priority_raises_operational_error_when_unsupported(error_code: str) -> None:
    """Explicit transaction_priority still fails with OperationalError on unsupported servers."""

    class UnsupportedConnection:
        @property
        def transaction_priority(self) -> object:
            raise _build_unsupported_priority_error(error_code)

        @transaction_priority.setter
        def transaction_priority(self, _value: object) -> None:
            raise _build_unsupported_priority_error(error_code)

    conn = UnsupportedConnection()
    try:
        assert get_oracle_transaction_priority(conn) is None
        with pytest.raises(OperationalError, match=error_code):
            apply_oracle_transaction_priority(conn, "HIGH")
    finally:
        forget_oracle_session_state(conn)


def test_get_oracle_transaction_priority_propagates_unrelated_driver_error() -> None:
    """Unrelated Oracle driver errors raised while reading transaction_priority still propagate."""

    class BrokenConnection:
        @property
        def transaction_priority(self) -> object:
            error_obj = SimpleNamespace(full_code="ORA-03113", code=3113, message="ORA-03113: end-of-file")
            raise oracledb.DatabaseError(error_obj)

    with pytest.raises(DatabaseConnectionError):
        get_oracle_transaction_priority(BrokenConnection())


@pytest.mark.parametrize("error_code", ["DPI-1066", "DPI-1050"])
@pytest.mark.parametrize("as_string", [False, True], ids=["structured", "string"])
def test_create_mapped_exception_maps_dpi_version_errors_to_operational_error(error_code: str, as_string: bool) -> None:
    """ODPI-C version errors map to OperationalError in both structured and string forms."""
    payload: Any = f"{error_code}: unsupported" if as_string else SimpleNamespace(full_code=error_code, code=0)
    mapped = create_mapped_exception(oracledb.DatabaseError(payload))
    assert isinstance(mapped, OperationalError)
    assert error_code in str(mapped)


@pytest.mark.parametrize(
    ("deprecated_fn", "canonical_fn", "alternative_name"),
    [
        (build_session_context_plsql, build_session_checkout_plsql, "build_session_checkout_plsql"),
        (build_session_reset_plsql, build_session_release_plsql, "build_session_release_plsql"),
    ],
)
def test_deprecated_session_plsql_aliases_warn_and_delegate(
    deprecated_fn: Any, canonical_fn: Any, alternative_name: str
) -> None:
    """Deprecated Oracle PL/SQL builder aliases emit DeprecationWarning and match canonical output."""
    session_config = {"client_identifier": "test-user"}

    with pytest.warns(DeprecationWarning, match=alternative_name):
        result = deprecated_fn(session_config)

    assert result == canonical_fn(session_config)
