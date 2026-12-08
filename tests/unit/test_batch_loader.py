"""Test BatchLoader (Load Stage - Issue #19)

This module covers the parts of the load stage that need no database: a missing absolute Parquet
path fails without MinIO, and the MinIO object key keeps its prefix. The tests of the Batch DLQ
load stage against the real test database (happy path, idempotency, failure handling, max retries,
missing Parquet, ReviewMasterIndex fields) are in
``tests/integration/test_batch_loader_integration.py``.
"""

import pytest
from unittest.mock import MagicMock

from src.loaders.batch_loader import BatchLoader, _object_key_from_storage_path


def test_read_missing_absolute_parquet_path_fails_without_minio(tmp_path):
    """Absolute local paths must fail locally instead of falling through to MinIO."""
    loader = BatchLoader.__new__(BatchLoader)
    loader._minio = MagicMock()

    missing_path = tmp_path / "missing.parquet"

    with pytest.raises(FileNotFoundError, match="Parquet file not found"):
        loader._read_batch_table(str(missing_path))

    loader._minio.get_parquet.assert_not_called()


def test_object_key_from_storage_path_preserves_minio_key_prefix():
    assert (
        _object_key_from_storage_path(
            "minio://bronze/app_reviews/year=2026/month=05/file.parquet"
        )
        == "bronze/app_reviews/year=2026/month=05/file.parquet"
    )
    assert (
        _object_key_from_storage_path(
            "s3://reai-data/bronze/app_reviews/year=2026/month=05/file.parquet"
        )
        == "bronze/app_reviews/year=2026/month=05/file.parquet"
    )
    assert (
        _object_key_from_storage_path(
            "bronze/app_reviews/year=2026/month=05/file.parquet"
        )
        == "bronze/app_reviews/year=2026/month=05/file.parquet"
    )


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
