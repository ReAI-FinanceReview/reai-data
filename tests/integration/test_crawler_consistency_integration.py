"""Crawler consistency tests for the Batch DLQ architecture.

The crawler writes one daily Bronze parquet batch to MinIO and registers that
batch in ingestion_batch as PENDING. ReviewMasterIndex rows are created later by
the load stage. The test here checks that the upload happens before the PENDING registration.

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_crawler_consistency.py``.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.crawlers.appstore_crawler import AppStoreCrawler
from src.models.enums import IngestionBatchStatusType, PlatformType
from src.models.ingestion_batch import IngestionBatch


def _make_crawler(session):
    """Create an AppStoreCrawler test double with only save_daily_batch dependencies."""
    with patch.object(AppStoreCrawler, "__init__", lambda self, config_path=None: None):
        crawler = AppStoreCrawler()
    crawler.logger = MagicMock()
    crawler.enable_parquet = True
    crawler.max_retries = 3
    crawler._minio = MagicMock()
    crawler.db_connector = MagicMock()
    crawler.db_connector.get_session.return_value = session
    return crawler


def _records(count=2):
    """Return schema-like records accepted by BaseCrawler.save_daily_batch."""
    return [
        SimpleNamespace(
            model_dump=lambda i=i: {
                "review_id": f"019db8c0-a18{i}-7000-8000-00000000000{i}",
                "app_id": "019db8c0-a180-7000-8000-000000000001",
                "platform_type": "APPSTORE",
                "platform_review_id": f"review_{i}",
                "reviewer_name": f"User {i}",
                "review_text": f"Review text {i}",
                "rating": 5,
                "reviewed_at": datetime(2026, 3, 4, 12, i, tzinfo=timezone.utc),
                "is_reply": False,
                "reply_comment": None,
            }
        )
        for i in range(count)
    ]


@pytest.mark.requires_db
def test_save_daily_batch_uploads_parquet_before_registering_pending_batch(test_db_session):
    """Successful crawl output creates a MinIO parquet file before PENDING batch commit."""
    crawler = _make_crawler(test_db_session)
    partition_date = datetime(2026, 3, 4, tzinfo=timezone.utc)

    batch_id, count, s3_key = crawler.save_daily_batch(
        _records(2),
        PlatformType.APPSTORE,
        partition_date=partition_date,
    )

    assert count == 2
    assert s3_key.startswith("bronze/app_reviews/year=2026/month=03/day=04/appstore_")
    crawler._minio.put_parquet.assert_called_once()
    assert crawler._minio.put_parquet.call_args.args[0] == s3_key

    batch = test_db_session.query(IngestionBatch).filter_by(batch_id=batch_id).one()
    assert batch.source_type == PlatformType.APPSTORE
    assert batch.platform_app_id == "daily_batch"
    assert batch.storage_path == s3_key
    assert batch.file_format == "parquet"
    assert batch.record_count == 2
    assert batch.status == IngestionBatchStatusType.PENDING
    assert batch.retry_count == 0
    assert batch.max_retries == 3
