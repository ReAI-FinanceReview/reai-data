"""Crawler consistency tests for the Batch DLQ architecture.

The crawler writes one daily Bronze parquet batch to MinIO and registers that
batch in ingestion_batch as PENDING. ReviewMasterIndex rows are created later by
the load stage. The tests here cover the cleanup when the upload or the batch commit fails.

The tests that need the test database or the test object store are in
``tests/integration/test_crawler_consistency_integration.py``.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

from src.crawlers.appstore_crawler import AppStoreCrawler
from src.crawlers.exceptions import ParquetWriteError
from src.models.enums import PlatformType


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


def test_save_daily_batch_does_not_open_db_session_when_minio_upload_fails():
    """MinIO failure prevents ghost ingestion_batch records."""
    crawler = _make_crawler(MagicMock())
    crawler._minio.put_parquet.side_effect = RuntimeError("upload down")

    with pytest.raises(ParquetWriteError, match="upload down"):
        crawler.save_daily_batch(_records(1), PlatformType.APPSTORE)

    crawler.db_connector.get_session.assert_not_called()


def test_save_daily_batch_cleans_up_minio_object_when_batch_commit_fails():
    """DB registration failure rolls back and deletes the already uploaded parquet object."""
    session = MagicMock()
    session.commit.side_effect = RuntimeError("commit down")
    crawler = _make_crawler(session)

    with pytest.raises(RuntimeError, match="commit down"):
        crawler.save_daily_batch(_records(1), PlatformType.APPSTORE)

    s3_key = crawler._minio.put_parquet.call_args.args[0]
    session.rollback.assert_called_once()
    crawler._minio.delete_object.assert_called_once_with(s3_key)
    session.close.assert_called_once()


def test_save_daily_batch_returns_empty_result_without_side_effects_for_empty_records():
    """Empty crawl output skips MinIO and DB work."""
    crawler = _make_crawler(MagicMock())

    assert crawler.save_daily_batch([], PlatformType.APPSTORE) == (None, 0, None)

    crawler._minio.put_parquet.assert_not_called()
    crawler.db_connector.get_session.assert_not_called()
