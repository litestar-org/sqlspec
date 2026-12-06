"""Clientless multi-cloud object storage integration fixtures for Floci GCS, Floci AWS S3, and Azurite."""

import importlib
from typing import TYPE_CHECKING, Any

import pytest

from sqlspec.utils.module_loader import import_optional_attr

if TYPE_CHECKING:
    from pytest_databases.docker.azure_blob import AzureBlobService
    from pytest_databases.docker.floci import FlociAWSService, FlociGCPService

    from sqlspec.protocols import ObjectStoreProtocol
    from sqlspec.storage.backends.fsspec import FSSpecBackend
    from sqlspec.storage.backends.obstore import ObStoreBackend
else:
    FSSpecBackend = import_optional_attr("sqlspec.storage.backends.fsspec", "FSSpecBackend")
    ObStoreBackend = import_optional_attr("sqlspec.storage.backends.obstore", "ObStoreBackend")

__all__ = (
    "azurite_fsspec",
    "azurite_obstore",
    "floci_aws_s3_bucket_name",
    "floci_aws_s3_obstore",
    "floci_gcs_bucket_name",
    "floci_gcs_fsspec",
    "floci_gcs_obstore",
)


@pytest.fixture(scope="session")
def floci_gcs_bucket_name(floci_gcp_service: "FlociGCPService", floci_gcp_default_bucket_name: str) -> str:
    """Ensure and return a worker-isolated GCS bucket name on the Floci GCP emulator."""
    floci_gcp_service.ensure_bucket(floci_gcp_default_bucket_name)
    return floci_gcp_default_bucket_name


@pytest.fixture
def floci_gcs_obstore(floci_gcp_service: "FlociGCPService", floci_gcs_bucket_name: str) -> "ObjectStoreProtocol":
    """Provide an ObStoreBackend connected to the Floci GCP Storage emulator."""
    pytest.importorskip("obstore")
    return ObStoreBackend(f"gs://{floci_gcs_bucket_name}", **floci_gcp_service.obstore_kwargs)


@pytest.fixture
def floci_gcs_fsspec(
    floci_gcp_service: "FlociGCPService", floci_gcs_bucket_name: str, monkeypatch: pytest.MonkeyPatch
) -> "ObjectStoreProtocol":
    """Provide an FSSpecBackend connected to the Floci GCP Storage emulator."""
    pytest.importorskip("fsspec")
    pytest.importorskip("gcsfs")
    monkeypatch.setenv("GCSFS_EXPERIMENTAL_ZB_HNS_SUPPORT", "false")
    core_gcs_fs: Any = import_optional_attr("gcsfs.core", "GCSFileSystem")
    fsspec_registry_mod: Any = importlib.import_module("fsspec.registry")
    if core_gcs_fs is not None:
        monkeypatch.setitem(fsspec_registry_mod._registry, "gs", core_gcs_fs)
        monkeypatch.setitem(fsspec_registry_mod._registry, "gcs", core_gcs_fs)
    return FSSpecBackend(f"gs://{floci_gcs_bucket_name}", **floci_gcp_service.fsspec_kwargs)


@pytest.fixture(scope="session")
def floci_aws_s3_bucket_name(floci_aws_service: "FlociAWSService", floci_aws_default_bucket_name: str) -> str:
    """Ensure and return a worker-isolated S3 bucket name on the Floci AWS emulator."""
    floci_aws_service.ensure_bucket(floci_aws_default_bucket_name)
    return floci_aws_default_bucket_name


@pytest.fixture
def floci_aws_s3_obstore(floci_aws_service: "FlociAWSService", floci_aws_s3_bucket_name: str) -> "ObjectStoreProtocol":
    """Provide an ObStoreBackend connected to the Floci AWS S3 emulator."""
    pytest.importorskip("obstore")
    return ObStoreBackend(f"s3://{floci_aws_s3_bucket_name}", **floci_aws_service.obstore_kwargs)


@pytest.fixture
def azurite_obstore(
    azure_blob_service: "AzureBlobService", azure_blob_default_container_name: str
) -> "ObjectStoreProtocol":
    """Provide an ObStoreBackend connected to the Azurite Blob Storage emulator."""
    pytest.importorskip("obstore")
    return ObStoreBackend(f"az://{azure_blob_default_container_name}", **azure_blob_service.obstore_kwargs)


@pytest.fixture
def azurite_fsspec(
    azure_blob_service: "AzureBlobService", azure_blob_default_container_name: str
) -> "ObjectStoreProtocol":
    """Provide an FSSpecBackend connected to the Azurite Blob Storage emulator."""
    pytest.importorskip("fsspec")
    pytest.importorskip("adlfs")
    return FSSpecBackend(f"az://{azure_blob_default_container_name}", **azure_blob_service.fsspec_kwargs)
