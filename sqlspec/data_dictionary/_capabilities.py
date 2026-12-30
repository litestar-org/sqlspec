"""System metadata capability and safety helpers."""

from collections.abc import Mapping, Sequence
from typing import TYPE_CHECKING, Any, Final

from sqlspec.data_dictionary._types import (
    DialectConfig,
    MetadataCapability,
    MetadataCapabilityProfile,
    MetadataFidelity,
    MetadataRisk,
    MetadataSource,
    MetadataSupport,
    SystemMetadataCapability,
    SystemMetadataRequest,
    SystemMetadataResult,
    VersionInfo,
)

if TYPE_CHECKING:
    from sqlspec.data_dictionary._types import TableMetadata

__all__ = (
    "DEFAULT_SYSTEM_METADATA_DOMAINS",
    "build_catalog_metadata_capability_profile",
    "ensure_system_metadata_request",
    "extract_version_value",
    "list_dialect_available_features",
    "merge_catalog_table_lists",
    "resolve_dialect_feature_flag",
    "system_metadata_capabilities_from_domains",
    "system_metadata_gated_result",
    "unsupported_system_metadata_capability",
)

DEFAULT_SYSTEM_METADATA_DOMAINS: Final[tuple[str, ...]] = (
    "settings",
    "extensions",
    "sessions",
    "statement_history",
    "table_statistics",
    "optimizer_statistics",
    "replication",
    "performance_counters",
    "cloud_jobs",
)
"""Default system and performance metadata domains for capability disclosure."""


def ensure_system_metadata_request(
    request: SystemMetadataRequest | str | None = None, **kwargs: Any
) -> SystemMetadataRequest:
    """Normalize a system metadata request.

    Args:
        request: Explicit request object, domain string, or None.
        **kwargs: Request constructor overrides.

    Returns:
        A system metadata request.
    """
    if isinstance(request, SystemMetadataRequest) and not kwargs:
        return request
    if isinstance(request, SystemMetadataRequest):
        domain = request.domain
        values: dict[str, Any] = {
            "include_system": request.include_system,
            "include_performance": request.include_performance,
            "allow_billed_metadata": request.allow_billed_metadata,
            "allow_license_gated_diagnostics": request.allow_license_gated_diagnostics,
            "include_sensitive": request.include_sensitive,
            "table": request.table,
            "schema": request.schema,
            "redaction_policy": request.redaction_policy,
        }
        values.update(kwargs)
        return SystemMetadataRequest(domain, **values)
    if isinstance(request, str):
        return SystemMetadataRequest(request, **kwargs)
    domain = str(kwargs.pop("domain", "system"))
    return SystemMetadataRequest(domain, **kwargs)


def unsupported_system_metadata_capability(domain: str) -> SystemMetadataCapability:
    """Create the default unsupported system metadata capability.

    Args:
        domain: System metadata domain name.

    Returns:
        Unsupported capability with conservative disclosure defaults.
    """
    return SystemMetadataCapability.unsupported(domain, source=MetadataSource.SYSTEM_VIEW)


def system_metadata_capabilities_from_domains(domains: Sequence[str]) -> tuple[SystemMetadataCapability, ...]:
    """Create unsupported system metadata capabilities for each domain.

    Args:
        domains: Domain names to disclose.

    Returns:
        Tuple of unsupported system metadata capabilities.
    """
    return tuple(unsupported_system_metadata_capability(domain) for domain in domains)


def system_metadata_gated_result(
    request: SystemMetadataRequest, capability: SystemMetadataCapability
) -> SystemMetadataResult:
    """Return the fail-closed result for a system metadata request.

    Args:
        request: System metadata request.
        capability: Capability for the requested domain.

    Returns:
        Result describing whether execution is gated, unsupported, or permitted.
    """
    warnings: list[str] = []
    support = capability.support
    fidelity = capability.fidelity
    if not request.is_enabled:
        support = MetadataSupport.GATED
        fidelity = MetadataFidelity.UNSUPPORTED
        warnings.append("System metadata is disabled by default; pass include_system=True or include_performance=True.")
    elif capability.requires_billed_opt_in and not request.allow_billed_metadata:
        support = MetadataSupport.GATED
        fidelity = MetadataFidelity.UNSUPPORTED
        warnings.append("System metadata domain requires allow_billed_metadata=True.")
    elif capability.requires_license_opt_in and not request.allow_license_gated_diagnostics:
        support = MetadataSupport.GATED
        fidelity = MetadataFidelity.UNSUPPORTED
        warnings.append("System metadata domain requires allow_license_gated_diagnostics=True.")

    if not request.include_sensitive and capability.redaction_fields and MetadataRisk.REDACTED not in capability.risks:
        risks = (*capability.risks, MetadataRisk.REDACTED)
    else:
        risks = capability.risks

    gated_capability = SystemMetadataCapability(
        capability.domain,
        support,
        fidelity=fidelity,
        source=capability.source,
        risks=risks,
        required_privileges=capability.required_privileges,
        cost_implications=capability.cost_implications,
        license_gate=capability.license_gate,
        managed_service_restricted=capability.managed_service_restricted,
        redaction_fields=capability.redaction_fields,
        warnings=tuple(warnings) + capability.warnings,
    )
    return SystemMetadataResult(request, gated_capability, source=gated_capability.source)


def extract_version_value(
    row: object, keys: tuple[str, ...], *, strip: bool = False, strict_empty: bool = False
) -> str | None:
    """Extract a database version string from a mapping, sequence, or scalar row value.

    Args:
        row: Catalog query row or scalar value.
        keys: Candidate mapping keys checked in priority order.
        strip: Whether to strip leading and trailing whitespace and ignore blank values.
        strict_empty: Whether unmatched mappings, empty sequences, and non-strings return ``None``.

    Returns:
        Extracted version string, or ``None`` when absent.
    """
    if isinstance(row, Mapping):
        for key in keys:
            value = row.get(key)
            if strip:
                if value is not None and str(value).strip():
                    return str(value).strip()
            elif value:
                return str(value)
        if strict_empty:
            return None
    if isinstance(row, (list, tuple)):
        if row:
            return (str(row[0]).strip() or None) if strip else str(row[0])
        if strict_empty:
            return None
    if strict_empty:
        return row.strip() or None if isinstance(row, str) else None
    if row is not None:
        return str(row)
    return None


def resolve_dialect_feature_flag(
    config: DialectConfig,
    feature: str,
    version_info: VersionInfo | None,
    *,
    prefer_version_when_available: bool = False,
) -> bool:
    """Resolve a static or version-gated dialect feature flag.

    Args:
        config: Registered dialect configuration.
        feature: Feature flag name.
        version_info: Detected server version, or ``None`` when unavailable.
        prefer_version_when_available: When ``True``, evaluate ``feature_versions`` whenever
            ``version_info`` is known unless the static flag is explicitly ``False``.

    Returns:
        Whether the feature is supported.
    """
    flag = config.get_feature_flag(feature)
    required_version = config.get_feature_version(feature)
    if prefer_version_when_available:
        if flag is False:
            return False
        if required_version is not None and version_info is not None:
            return bool(version_info >= required_version)
        return bool(flag) if flag is not None else False
    if flag is not None:
        return bool(flag)
    if required_version is None or version_info is None:
        return False
    return bool(version_info >= required_version)


def list_dialect_available_features(config: DialectConfig) -> list[str]:
    """List sorted static and version-gated feature names for a dialect config."""
    features = set(config.feature_flags.keys())
    features.update(config.feature_versions.keys())
    return sorted(features)


def merge_catalog_table_lists(
    ordered: list["TableMetadata"], all_tables: list["TableMetadata"]
) -> list["TableMetadata"]:
    """Merge dependency-ordered tables with remaining catalog table rows."""
    if not ordered:
        return sorted(all_tables, key=lambda item: item.get("table_name") or "")
    seen = {(item.get("schema_name"), item.get("table_name")) for item in ordered if item.get("table_name")}
    remainder = [item for item in all_tables if (item.get("schema_name"), item.get("table_name")) not in seen]
    return ordered + remainder


def build_catalog_metadata_capability_profile(
    dialect: str, supported_domains: tuple[str, ...], adapter: str | None, domains: Sequence[str] | None = None
) -> MetadataCapabilityProfile:
    """Build a catalog-backed metadata capability profile for a dialect."""
    requested_domains = tuple(domains) if domains is not None else supported_domains
    capabilities: list[MetadataCapability] = []
    for domain in requested_domains:
        if domain in supported_domains:
            capabilities.append(
                MetadataCapability(
                    domain=domain,
                    support=MetadataSupport.SUPPORTED,
                    fidelity=MetadataFidelity.NATIVE,
                    source=MetadataSource.CATALOG,
                )
            )
        else:
            capabilities.append(MetadataCapability.unsupported(domain))
    return MetadataCapabilityProfile(dialect, adapter=adapter, capabilities=tuple(capabilities))
