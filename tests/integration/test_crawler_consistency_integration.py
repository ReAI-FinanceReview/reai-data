"""Crawler consistency tests for the Batch DLQ architecture.

The crawler writes one daily Bronze parquet batch to object storage and registers that
batch in ingestion_batch as PENDING. ReviewMasterIndex rows are created later by
the load stage. The tests here check that the upload happens before the PENDING registration, and
the cleanup when the upload or the batch commit fails.

The Parquet object goes to the OCI dev bucket (``oci_dev_storage``), under the test's own prefix;
the storage client is never replaced. A failed upload is a real one, to a bucket that does not
exist. Only the DB connector is a stand-in: its session is the test database session, or one whose
commit fails.
"""

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import oci
import pytest
from uuid6 import uuid7

from src.crawlers.appstore_crawler import AppStoreCrawler
from src.crawlers.exceptions import ParquetWriteError
from src.models.enums import IngestionBatchStatusType, PlatformType
from src.models.ingestion_batch import IngestionBatch
from src.utils.oci_storage_client import OCIStorageClient

BRONZE_DAY_PREFIX = "bronze/app_reviews/year=2026/month=03/day=04/appstore_"


def _make_crawler(session):
    """Create an AppStoreCrawler test double with only save_daily_batch dependencies.

    The storage client is left unset, so the crawler builds a real OCIStorageClient from
    OCI_BUCKET / OCI_OBJECT_PREFIX on first use.
    """
    with patch.object(AppStoreCrawler, "__init__", lambda self, config_path=None: None):
        crawler = AppStoreCrawler()
    crawler.logger = MagicMock()
    crawler.enable_parquet = True
    crawler.max_retries = 3
    crawler._storage = None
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
def test_save_daily_batch_uploads_parquet_before_registering_pending_batch(test_db_session, oci_dev_storage):
    """Successful crawl output creates a Parquet object before the PENDING batch commit."""
    crawler = _make_crawler(test_db_session)
    partition_date = datetime(2026, 3, 4, tzinfo=timezone.utc)

    batch_id, count, object_key = crawler.save_daily_batch(
        _records(2),
        PlatformType.APPSTORE,
        partition_date=partition_date,
    )

    assert count == 2
    assert object_key.startswith(BRONZE_DAY_PREFIX)
    assert oci_dev_storage.keys() == [object_key]
    rows = OCIStorageClient().get_parquet(object_key).to_pylist()
    assert [row["platform_review_id"] for row in rows] == ["review_0", "review_1"]

    batch = test_db_session.query(IngestionBatch).filter_by(batch_id=batch_id).one()
    assert batch.source_type == PlatformType.APPSTORE
    assert batch.platform_app_id == "daily_batch"
    assert batch.storage_path == object_key
    assert batch.file_format == "parquet"
    assert batch.record_count == 2
    assert batch.status == IngestionBatchStatusType.PENDING
    assert batch.retry_count == 0
    assert batch.max_retries == 3


def test_save_daily_batch_does_not_open_db_session_when_upload_fails(oci_dev_storage, monkeypatch):
    """An upload failure prevents ghost ingestion_batch records.

    The upload goes to a bucket name made for this run, which does not exist, so the service
    answers 404.
    """
    monkeypatch.setenv("OCI_BUCKET", f"reai-test-missing-{uuid7().hex}")
    crawler = _make_crawler(MagicMock())

    with pytest.raises(ParquetWriteError, match="Object storage upload failed") as raised:
        crawler.save_daily_batch(_records(1), PlatformType.APPSTORE)

    assert isinstance(raised.value.__cause__, oci.exceptions.ServiceError)
    assert raised.value.__cause__.status == 404
    crawler.db_connector.get_session.assert_not_called()
    assert oci_dev_storage.keys() == []


def test_save_daily_batch_cleans_up_uploaded_object_when_batch_commit_fails(oci_dev_storage):
    """DB registration failure rolls back and deletes the already uploaded parquet object."""
    stored_at_commit = []

    def commit_fails():
        stored_at_commit.extend(oci_dev_storage.keys())
        raise RuntimeError("commit down")

    session = MagicMock()
    session.commit.side_effect = commit_fails
    crawler = _make_crawler(session)

    with pytest.raises(RuntimeError, match="commit down"):
        crawler.save_daily_batch(_records(1), PlatformType.APPSTORE)

    [add_call] = session.add.call_args_list
    object_key = add_call.args[0].storage_path
    assert object_key.startswith("bronze/app_reviews/")
    assert stored_at_commit == [object_key]  # uploaded before the commit was tried
    assert oci_dev_storage.keys() == []  # and deleted after it failed
    session.rollback.assert_called_once()
    session.close.assert_called_once()


def test_save_daily_batch_returns_empty_result_without_side_effects_for_empty_records(oci_dev_storage):
    """Empty crawl output skips object storage and DB work."""
    crawler = _make_crawler(MagicMock())

    assert crawler.save_daily_batch([], PlatformType.APPSTORE) == (None, 0, None)

    assert crawler._storage is None
    assert oci_dev_storage.keys() == []
    crawler.db_connector.get_session.assert_not_called()
