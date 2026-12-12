"""OCIStorageClient settings it refuses (Issue #149).

A client with no bucket, or with a prefix that does not end in '/', fails before it builds the instance-principal signer, so it never asks the
VM's metadata service for a certificate. The tests against the OCI dev bucket are in
``tests/integration/test_oci_storage_client_integration.py``.
"""
import pytest

from src.utils.oci_storage_client import OCIStorageClient


def test_a_missing_bucket_fails_before_any_request(monkeypatch):
    monkeypatch.delenv('OCI_BUCKET', raising=False)

    with pytest.raises(ValueError, match='OCI_BUCKET must be set'):
        OCIStorageClient()
    with pytest.raises(ValueError, match='OCI_BUCKET must be set'):
        OCIStorageClient(bucket='')


def test_a_prefix_without_a_trailing_slash_fails_before_any_request(monkeypatch):
    monkeypatch.setenv('OCI_OBJECT_PREFIX', 'reai-test-run')

    with pytest.raises(ValueError, match="OCI_OBJECT_PREFIX must end with '/'"):
        OCIStorageClient(bucket='reai-dev')
    with pytest.raises(ValueError, match="OCI_OBJECT_PREFIX must end with '/'"):
        OCIStorageClient(bucket='reai-dev', object_prefix='reai-test-run')
