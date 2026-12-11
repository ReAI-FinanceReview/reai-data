"""OCIStorageClient without a bucket (Issue #149).

A client with no bucket fails before it builds the instance-principal signer, so it never asks the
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
