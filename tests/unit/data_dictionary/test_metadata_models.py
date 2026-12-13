"""Tests for data-dictionary metadata contracts."""

from typing import Any, cast

import pytest

from sqlspec.core import SQL
from sqlspec.data_dictionary import (
    ColumnProfileMetadata,
    DDLResult,
    DependencyEdge,
    DependencyEdgeKind,
    MetadataCapability,
    MetadataCapabilityProfile,
    MetadataFidelity,
    MetadataQuery,
    MetadataResult,
    MetadataRisk,
    MetadataSource,
    MetadataSupport,
    ObjectIdentity,
    SchemaMetadata,
    SystemMetadataCapability,
    SystemMetadataRedactionPolicy,
    SystemMetadataRequest,
    SystemMetadataResult,
    TableDetails,
)


def test_metadata_capability_round_trip() -> None:
    """Capability records serialize stable string vocabularies."""
    capability = MetadataCapability(
        domain="tables",
        support=MetadataSupport.SUPPORTED,
        fidelity=MetadataFidelity.NATIVE,
        source=MetadataSource.CATALOG,
        risks=(MetadataRisk.PRIVILEGED,),
        warnings=("filtered by privileges",),
    )

    payload = capability.to_dict()

    assert payload == {
        "domain": "tables",
        "support": "supported",
        "fidelity": "native",
        "source": "catalog",
        "risks": ("privileged",),
        "warnings": ("filtered by privileges",),
    }
    assert MetadataCapability.from_dict(payload) == capability


def test_table_metadata_includes_identity_and_source() -> None:
    """Rich table metadata carries object identity and source fidelity."""
    identity = ObjectIdentity(
        name="orders",
        object_type="table",
        schema="public",
        catalog="app",
        dialect="postgres",
        quoted_name='"public"."orders"',
        source=MetadataSource.CATALOG,
    )
    table = TableDetails(
        identity=identity,
        table_type="BASE TABLE",
        ddl=DDLResult(
            identity=identity,
            status=MetadataSupport.SUPPORTED,
            fidelity=MetadataFidelity.NATIVE,
            source=MetadataSource.NATIVE_API,
            ddl="CREATE TABLE orders (id integer)",
        ),
    )

    assert table.identity == identity
    assert table.source == MetadataSource.CATALOG
    table_payload = table.to_dict()
    identity_payload = cast("dict[str, object]", table_payload["identity"])
    assert identity_payload["quoted_name"] == '"public"."orders"'
    assert table.ddl is not None
    assert table.ddl.to_dict()["fidelity"] == "native"


def test_capability_profile_reports_unsupported_domains() -> None:
    """Profiles distinguish unsupported from empty metadata."""
    profile = MetadataCapabilityProfile(
        dialect="sqlite",
        adapter="sqlite",
        capabilities=(
            MetadataCapability(domain="tables", support=MetadataSupport.SUPPORTED),
            MetadataCapability(domain="privileges", support=MetadataSupport.UNSUPPORTED),
        ),
    )

    assert profile.get("tables").support == MetadataSupport.SUPPORTED
    assert profile.get("privileges").support == MetadataSupport.UNSUPPORTED
    assert profile.get("routines").support == MetadataSupport.UNKNOWN
    profile_payload = profile.to_dict()
    capabilities = cast("tuple[dict[str, object], ...]", profile_payload["capabilities"])
    assert capabilities[1]["support"] == "unsupported"


def test_metadata_result_reports_unsupported_without_false_empty() -> None:
    """Unsupported metadata domains use a uniform result wrapper."""
    result = MetadataResult.unsupported("privileges")

    assert result.domain == "privileges"
    assert result.items == ()
    assert result.capability.support == MetadataSupport.UNSUPPORTED
    result_payload = result.to_dict()
    capability_payload = cast("dict[str, object]", result_payload["capability"])
    assert capability_payload["support"] == "unsupported"


def _make_model_pair(kind: str) -> tuple[Any, Any, Any]:
    identity = ObjectIdentity(
        name="orders",
        object_type="table",
        catalog="app",
        schema="public",
        dialect="postgres",
        quoted_name='"public"."orders"',
        source=MetadataSource.CATALOG,
    )
    other_identity = ObjectIdentity(
        name="invoices",
        object_type="table",
        catalog="app",
        schema="public",
        dialect="postgres",
        quoted_name='"public"."invoices"',
        source=MetadataSource.CATALOG,
    )
    capability = MetadataCapability(
        domain="tables",
        support=MetadataSupport.SUPPORTED,
        fidelity=MetadataFidelity.NATIVE,
        source=MetadataSource.CATALOG,
        risks=(MetadataRisk.PRIVILEGED,),
        warnings=("notice",),
    )
    other_capability = MetadataCapability(
        domain="tables",
        support=MetadataSupport.UNSUPPORTED,
        fidelity=MetadataFidelity.NATIVE,
        source=MetadataSource.CATALOG,
        risks=(MetadataRisk.PRIVILEGED,),
        warnings=("notice",),
    )
    if kind == "object_identity":
        return (
            identity,
            ObjectIdentity(
                name="orders",
                object_type="table",
                catalog="app",
                schema="public",
                dialect="postgres",
                quoted_name='"public"."orders"',
                source="catalog",
            ),
            other_identity,
        )
    if kind == "metadata_capability":
        return (
            capability,
            MetadataCapability(
                domain="tables",
                support="supported",
                fidelity="native",
                source="catalog",
                risks=("privileged",),
                warnings=("notice",),
            ),
            other_capability,
        )
    if kind == "metadata_capability_profile":
        return (
            MetadataCapabilityProfile(dialect="postgres", adapter="asyncpg", capabilities=(capability,)),
            MetadataCapabilityProfile(
                dialect="postgres",
                adapter="asyncpg",
                capabilities=(
                    MetadataCapability(
                        domain="tables",
                        support=MetadataSupport.SUPPORTED,
                        fidelity=MetadataFidelity.NATIVE,
                        source=MetadataSource.CATALOG,
                        risks=(MetadataRisk.PRIVILEGED,),
                        warnings=("notice",),
                    ),
                ),
            ),
            MetadataCapabilityProfile(dialect="postgres", adapter="psycopg", capabilities=(capability,)),
        )
    if kind == "metadata_result":
        return (
            MetadataResult(
                domain="tables",
                capability=capability,
                items=(SchemaMetadata(identity, attributes={"owner": "app"}),),
                warnings=("notice",),
            ),
            MetadataResult(
                domain="tables",
                capability=capability,
                items=(SchemaMetadata(identity, attributes={"owner": "app"}),),
                warnings=("notice",),
            ),
            MetadataResult(
                domain="tables",
                capability=capability,
                items=(SchemaMetadata(identity, attributes={"owner": "other"}),),
                warnings=("notice",),
            ),
        )
    if kind == "metadata_query":
        return (
            MetadataQuery(
                dialect="postgres",
                domain="tables",
                name="list_tables",
                sql=SQL("SELECT 1"),
                mode="sync",
                capability=capability,
                warnings=("notice",),
            ),
            MetadataQuery(
                dialect="postgres",
                domain="tables",
                name="list_tables",
                sql=SQL("SELECT 1"),
                mode="sync",
                capability=capability,
                warnings=("notice",),
            ),
            MetadataQuery(
                dialect="postgres",
                domain="tables",
                name="list_tables",
                sql=SQL("SELECT 2"),
                mode="sync",
                capability=capability,
                warnings=("notice",),
            ),
        )
    if kind == "ddl_result":
        edge = DependencyEdge(identity, other_identity, DependencyEdgeKind.FOREIGN_KEY)
        return (
            DDLResult(
                identity,
                status=MetadataSupport.SUPPORTED,
                fidelity=MetadataFidelity.NATIVE,
                source=MetadataSource.CATALOG,
                ddl="CREATE TABLE orders (id int)",
                dependencies=(edge,),
                redactions=("owner",),
                context={"version": 16},
                warnings=("w1",),
            ),
            DDLResult(
                identity,
                status="supported",
                fidelity="native",
                source="catalog",
                ddl="CREATE TABLE orders (id int)",
                dependencies=(DependencyEdge(identity, other_identity, DependencyEdgeKind.FOREIGN_KEY),),
                redactions=("owner",),
                context={"version": 16},
                warnings=("w1",),
            ),
            DDLResult(
                identity,
                status=MetadataSupport.SUPPORTED,
                fidelity=MetadataFidelity.NATIVE,
                source=MetadataSource.CATALOG,
                ddl="CREATE TABLE orders (id bigint)",
                dependencies=(edge,),
                redactions=("owner",),
                context={"version": 16},
                warnings=("w1",),
            ),
        )
    if kind == "system_metadata_capability":
        return (
            SystemMetadataCapability(
                "sessions",
                MetadataSupport.SUPPORTED,
                fidelity=MetadataFidelity.NATIVE,
                source=MetadataSource.SYSTEM_VIEW,
                risks=(MetadataRisk.PRIVILEGED,),
                required_privileges=("pg_read_all_stats",),
                cost_implications="low",
                license_gate="none",
                managed_service_restricted=False,
                redaction_fields=("query",),
                warnings=("w1",),
            ),
            SystemMetadataCapability(
                "sessions",
                "supported",
                fidelity="native",
                source="system_view",
                risks=("privileged",),
                required_privileges=("pg_read_all_stats",),
                cost_implications="low",
                license_gate="none",
                managed_service_restricted=False,
                redaction_fields=("query",),
                warnings=("w1",),
            ),
            SystemMetadataCapability(
                "sessions",
                MetadataSupport.SUPPORTED,
                fidelity=MetadataFidelity.NATIVE,
                source=MetadataSource.SYSTEM_VIEW,
                risks=(MetadataRisk.PRIVILEGED,),
                required_privileges=("pg_read_all_stats",),
                cost_implications="high",
                license_gate="none",
                managed_service_restricted=False,
                redaction_fields=("query",),
                warnings=("w1",),
            ),
        )
    if kind == "system_metadata_result":
        sys_cap = SystemMetadataCapability("sessions", MetadataSupport.SUPPORTED)
        return (
            SystemMetadataResult(
                SystemMetadataRequest(
                    "sessions",
                    include_system=True,
                    redaction_policy=SystemMetadataRedactionPolicy(redact_sql_text=True),
                ),
                sys_cap,
                rows=({"pid": 1},),
                source=MetadataSource.SYSTEM_VIEW,
                warnings=("w1",),
                redactions=("query",),
            ),
            SystemMetadataResult(
                SystemMetadataRequest(
                    "sessions",
                    include_system=True,
                    redaction_policy=SystemMetadataRedactionPolicy(redact_sql_text=True),
                ),
                sys_cap,
                rows=({"pid": 1},),
                source="system_view",
                warnings=("w1",),
                redactions=("query",),
            ),
            SystemMetadataResult(
                SystemMetadataRequest(
                    "sessions",
                    include_system=True,
                    redaction_policy=SystemMetadataRedactionPolicy(redact_sql_text=False),
                ),
                sys_cap,
                rows=({"pid": 1},),
                source=MetadataSource.SYSTEM_VIEW,
                warnings=("w1",),
                redactions=("query",),
            ),
        )
    return (
        ColumnProfileMetadata("email", "TEXT", "VARCHAR", 100, 2, 98, True, 255, True),
        ColumnProfileMetadata("email", "TEXT", "VARCHAR", 100, 2, 98, True, 255, True),
        ColumnProfileMetadata("email", "TEXT", "VARCHAR", 100, 2, 98, True, 128, True),
    )


@pytest.mark.parametrize(
    "model_kind",
    [
        "object_identity",
        "metadata_capability",
        "metadata_capability_profile",
        "metadata_result",
        "metadata_query",
        "ddl_result",
        "system_metadata_capability",
        "system_metadata_result",
        "column_profile_metadata",
    ],
)
def test_metadata_model_equality_direct_without_to_dict(monkeypatch: pytest.MonkeyPatch, model_kind: str) -> None:
    left, right_equal, right_diff = _make_model_pair(model_kind)

    to_dict_calls = 0

    def _forbidden_to_dict(self: object) -> dict[str, object]:
        nonlocal to_dict_calls
        to_dict_calls += 1
        msg = f"Unexpected to_dict() call on {type(self).__name__}"
        raise AssertionError(msg)

    for model_cls in (
        ObjectIdentity,
        MetadataCapability,
        MetadataCapabilityProfile,
        MetadataResult,
        MetadataQuery,
        DDLResult,
        SystemMetadataCapability,
        SystemMetadataResult,
        ColumnProfileMetadata,
        SystemMetadataRequest,
        SystemMetadataRedactionPolicy,
        SchemaMetadata,
        TableDetails,
        DependencyEdge,
    ):
        monkeypatch.setattr(model_cls, "to_dict", _forbidden_to_dict)

    assert (left == right_equal) is True
    assert (left != right_equal) is False
    assert (left == right_diff) is False
    assert (left != right_diff) is True
    assert left.__eq__("unrelated") is NotImplemented
    assert (left == "unrelated") is False
    assert to_dict_calls == 0
