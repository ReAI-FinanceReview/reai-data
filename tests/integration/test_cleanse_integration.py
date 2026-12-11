from datetime import date
import json
from unittest.mock import MagicMock

import pyarrow as pa
import pytest
from uuid6 import uuid7

from src.models.enums import ProcessingStatusType
from src.models.review_preprocessed import ReviewPreprocessed
from src.processing.cleanse import (
    ReviewCleaningPipeline,
)


# ========================================
# ReviewCleaner
# ========================================


@pytest.fixture
def tmp_synonyms(tmp_path):
    data = {"게좌이체": "계좌이체", "이채": "이체"}
    (tmp_path / "synonyms.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "synonyms.json")


@pytest.fixture
def tmp_profanity(tmp_path):
    # list 형식으로 테스트 (dict 형식도 지원해야 함)
    data = ["욕설1", "욕설2"]
    (tmp_path / "profanity.json").write_text(json.dumps(data, ensure_ascii=False))
    return str(tmp_path / "profanity.json")


# ========================================
# Bronze 로더 / Silver 라이터 / Pipeline
# ========================================


def _make_bronze_storage(table: pa.Table):
    mock = MagicMock()
    mock.list_objects.return_value = [
        'bronze/app_reviews/year=2026/month=03/data.parquet'
    ]
    mock.get_parquet.return_value = table
    return mock


# --- ReviewCleaningPipeline ---

@pytest.fixture
def pipeline(tmp_path):
    review_id_1 = str(uuid7())
    review_id_2 = str(uuid7())
    synonyms = {"게좌이체": "계좌이체"}
    profanity = ["욕설1"]
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms, ensure_ascii=False))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity, ensure_ascii=False))

    bronze = pa.table({
        'review_id': [review_id_1, review_id_2],
        'app_id': ['app_001', 'app_001'],
        'platform_review_id': ['p1', 'p2'],
        'review_text': ['게좌이체 안 돼요 😊ㅋㅋㅋ', '욕설1 진짜 별로'],
    })
    mock_storage = _make_bronze_storage(bronze)
    mock_db = MagicMock()
    mock_db.get_session.return_value = MagicMock()

    return ReviewCleaningPipeline(
        storage=mock_storage,
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    ), mock_storage


def _add_master_index_row(db_session, review_id, platform_review_id):
    """reviews_preprocessed.review_id references review_master_index (revision 20261215_0004)."""
    from datetime import datetime, timezone

    from src.models.apps import App
    from src.models.enums import PlatformType
    from src.models.review_master_index import ReviewMasterIndex

    app_id = uuid7()
    now = datetime.now(timezone.utc)
    db_session.add(App(app_id=app_id, platform_app_id=f"cleanse-{app_id}",
                       platform_type=PlatformType.APPSTORE, name="Cleanse Test App"))
    db_session.flush()
    db_session.add(ReviewMasterIndex(
        review_id=review_id, app_id=app_id, platform_review_id=platform_review_id,
        platform_type=PlatformType.APPSTORE, review_created_at=now, ingested_at=now,
        processing_status=ProcessingStatusType.RAW, retry_count=0, is_active=True, is_reply=False,
    ))
    db_session.flush()


def _make_pipeline_for_update_db_status(tmp_path, db_session):
    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))
    mock_db = MagicMock()
    mock_db.get_session.return_value = db_session
    return ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )


@pytest.mark.requires_db
def test_update_db_status_upserts_preprocessed_text_without_rewriting_review_id(
    tmp_path,
    test_db_session,
):
    review_id = uuid7()
    platform_review_id = "cleanse-upsert-stable"
    _add_master_index_row(test_db_session, review_id, platform_review_id)
    test_db_session.add(
        ReviewPreprocessed(
            review_id=review_id,
            platform_review_id=platform_review_id,
            refined_text="old text",
        )
    )
    test_db_session.commit()

    pipeline = _make_pipeline_for_update_db_status(tmp_path, test_db_session)
    pipeline._update_db_status(
        [str(review_id)],
        [
            {
                "review_id": str(review_id),
                "platform_review_id": platform_review_id,
                "refined_text": "new text",
            }
        ],
    )

    stored = test_db_session.query(ReviewPreprocessed).filter_by(
        platform_review_id=platform_review_id
    ).one()
    assert stored.review_id == review_id
    assert stored.refined_text == "new text"


@pytest.mark.requires_db
def test_update_db_status_rejects_platform_review_id_review_id_mismatch(
    tmp_path,
    test_db_session,
):
    stored_review_id = uuid7()
    incoming_review_id = uuid7()
    platform_review_id = "cleanse-upsert-mismatch"
    _add_master_index_row(test_db_session, stored_review_id, platform_review_id)
    test_db_session.add(
        ReviewPreprocessed(
            review_id=stored_review_id,
            platform_review_id=platform_review_id,
            refined_text="old text",
        )
    )
    test_db_session.commit()

    pipeline = _make_pipeline_for_update_db_status(tmp_path, test_db_session)
    with pytest.raises(ValueError, match="different review_id"):
        pipeline._update_db_status(
            [str(incoming_review_id)],
            [
                {
                    "review_id": str(incoming_review_id),
                    "platform_review_id": platform_review_id,
                    "refined_text": "new text",
                }
            ],
        )


@pytest.mark.requires_db
def test_update_db_status_upserts_reviews_preprocessed_rows(tmp_path, test_db_session):
    """Bronze→Silver 성공 시 DB Gold 입력 테이블도 같이 적재되어야 한다."""
    from datetime import datetime, timezone

    from src.models.apps import App
    from src.models.enums import PlatformType
    from src.models.review_master_index import ReviewMasterIndex
    from src.models.review_preprocessed import ReviewPreprocessed

    synonyms = {}
    profanity = []
    (tmp_path / "synonyms.json").write_text(json.dumps(synonyms))
    (tmp_path / "profanity.json").write_text(json.dumps(profanity))

    app_id = uuid7()
    review_id = uuid7()
    platform_review_id = "seed-review-001"
    test_db_session.add(
        App(
            app_id=app_id,
            platform_app_id="seeded_appstore_001",
            platform_type=PlatformType.APPSTORE,
            name="Seeded App",
        )
    )
    test_db_session.add(
        ReviewMasterIndex(
            review_id=review_id,
            app_id=app_id,
            platform_review_id=platform_review_id,
            platform_type=PlatformType.APPSTORE,
            review_created_at=datetime(2026, 5, 3, 12, 0, tzinfo=timezone.utc),
            ingested_at=datetime(2026, 5, 3, 12, 1, tzinfo=timezone.utc),
            processing_status=ProcessingStatusType.RAW,
            parquet_written_at=datetime(2026, 5, 3, 12, 1, tzinfo=timezone.utc),
            storage_path="bronze/app_reviews/year=2026/month=05/day=03/data.parquet",
            retry_count=0,
            is_active=True,
            is_reply=False,
        )
    )
    test_db_session.commit()

    mock_db = MagicMock()
    mock_db.get_session.return_value = test_db_session
    pipeline = ReviewCleaningPipeline(
        storage=MagicMock(),
        db_connector=mock_db,
        synonyms_path=str(tmp_path / "synonyms.json"),
        profanity_path=str(tmp_path / "profanity.json"),
    )

    pipeline._update_db_status(
        [str(review_id)],
        preprocessed_records=[
            {
                "review_id": str(review_id),
                "platform_review_id": platform_review_id,
                "refined_text": "공식 seed 앱 리뷰 정제문",
            }
        ],
    )

    preprocessed = test_db_session.get(ReviewPreprocessed, review_id)
    master = test_db_session.get(ReviewMasterIndex, review_id)
    assert preprocessed is not None
    assert preprocessed.platform_review_id == platform_review_id
    assert preprocessed.refined_text == "공식 seed 앱 리뷰 정제문"
    assert master.processing_status == ProcessingStatusType.CLEANED


@pytest.mark.requires_db
def test_pipeline_keeps_only_the_loaded_copy_of_a_review_bronze_holds_under_several_review_ids(
    tmp_synonyms, tmp_profanity, oci_dev_storage, test_db_engine, test_db_schema, test_db_url, monkeypatch
):
    """A retried crawl puts a review into the day's Bronze partition again under a new review_id.

    Of a review with several review_ids only the copy in review_master_index is cleansed; a review
    none of whose copies was loaded is dropped whole; a review Bronze holds once is cleansed as
    before. A single copy that was never loaded is an orphan: since revision 20261215_0004 its
    reviews_preprocessed row breaks the foreign key and fails its app group, which
    test_pipeline_fails_an_app_group_holding_a_bronze_row_missing_from_the_master_index covers, so
    this partition holds none. Bronze objects and the master index rows are real (OCI dev bucket, test DB).
    """
    import logging
    from datetime import datetime, timezone
    from uuid import UUID

    from sqlalchemy import text
    from sqlalchemy.orm import Session

    from src.models.apps import App
    from src.models.enums import PlatformType
    from src.models.review_master_index import ReviewMasterIndex
    from src.schemas.parquet.app_review import AppReviewSchema
    from src.utils.db_connector import DatabaseConnector
    from src.utils.oci_storage_client import OCIStorageClient

    class _WarningRecords(logging.Handler):
        def __init__(self):
            super().__init__(logging.WARNING)
            self.records = []

        def emit(self, record):
            self.records.append(record)

    monkeypatch.setenv('DATABASE_URL', test_db_url)
    target_date = date(2026, 3, 4)
    app_id = uuid7()
    loaded, retry_1, retry_2 = str(uuid7()), str(uuid7()), str(uuid7())  # one review, three crawls
    never_loaded_1, never_loaded_2 = str(uuid7()), str(uuid7())
    single_loaded = str(uuid7())

    def bronze_row(review_id, platform_review_id):
        return AppReviewSchema(
            review_id=review_id, app_id=str(app_id), platform_type='APPSTORE',
            platform_review_id=platform_review_id, review_text='로그인이 자꾸 풀려요', rating=1,
            reviewed_at=datetime(target_date.year, target_date.month, target_date.day, tzinfo=timezone.utc),
        ).model_dump()

    objects = [  # the first crawl, then two retries of it
        [bronze_row(loaded, 'retry-dup'), bronze_row(never_loaded_1, 'retry-dup-unloaded'),
         bronze_row(single_loaded, 'retry-single')],
        [bronze_row(retry_1, 'retry-dup'), bronze_row(never_loaded_2, 'retry-dup-unloaded')],
        [bronze_row(retry_2, 'retry-dup')],
    ]
    platform_review_ids = ['retry-dup', 'retry-dup-unloaded', 'retry-single']
    bronze_keys = [
        f'bronze/app_reviews/year={target_date.year}/month={target_date.month:02d}/day={target_date.day:02d}'
        f'/appstore_{number}.parquet'
        for number in range(len(objects))
    ]
    storage = OCIStorageClient()
    for key, rows in zip(bronze_keys, objects):
        storage.put_parquet(key, pa.Table.from_pylist(rows))
    with Session(test_db_engine) as session:
        session.add(App(app_id=app_id, platform_app_id='retry-dup-app', platform_type=PlatformType.APPSTORE,
                        name='Retry App'))
        session.flush()
        session.add_all([
            ReviewMasterIndex(review_id=UUID(review_id), app_id=app_id, platform_review_id=platform_review_id,
                              platform_type=PlatformType.APPSTORE, processing_status=ProcessingStatusType.RAW,
                              retry_count=0)
            for review_id, platform_review_id in [(loaded, 'retry-dup'), (single_loaded, 'retry-single')]
        ])
        session.commit()
    cleanse_logger = logging.getLogger('src.processing.cleanse')
    warnings = _WarningRecords()
    cleanse_logger.addHandler(warnings)
    try:
        result = ReviewCleaningPipeline(
            storage=storage, db_connector=DatabaseConnector(),
            synonyms_path=tmp_synonyms, profanity_path=tmp_profanity,
        ).run(target_date=target_date)

        assert (result['processed'], result['skipped'], result['duplicates_dropped']) == (2, 0, 4)
        assert [record.getMessage() for record in warnings.records] == [
            '  Dropped 4 duplicate Bronze rows: 2 platform_review_ids had more than one review_id, '
            '1 of them with none in review_master_index'
        ]
        [silver_key] = set(oci_dev_storage.keys()) - set(bronze_keys)
        cleansed = [
            (row['platform_review_id'], row['review_id']) for row in storage.get_parquet(silver_key).to_pylist()
        ]
        expected = {('retry-dup', loaded), ('retry-single', single_loaded)}
        assert sorted(cleansed) == sorted(expected)
        with test_db_engine.connect() as conn:
            preprocessed = conn.execute(
                text('SELECT platform_review_id, review_id::text FROM reviews_preprocessed '
                     'WHERE platform_review_id = ANY(:pids)'),
                {'pids': platform_review_ids},
            ).all()
            statuses = dict(conn.execute(
                text('SELECT review_id::text, processing_status::text FROM review_master_index WHERE app_id = :app_id'),
                {'app_id': app_id},
            ).all())
        assert {tuple(row) for row in preprocessed} == expected
        assert statuses == {loaded: 'CLEANED', single_loaded: 'CLEANED'}
    finally:
        cleanse_logger.removeHandler(warnings)
        with test_db_engine.begin() as conn:
            conn.execute(text('DELETE FROM reviews_preprocessed WHERE platform_review_id = ANY(:pids)'),
                         {'pids': platform_review_ids})
            conn.execute(text('DELETE FROM review_master_index WHERE app_id = :app_id'), {'app_id': app_id})
            conn.execute(text('DELETE FROM apps WHERE app_id = :app_id'), {'app_id': app_id})


@pytest.mark.requires_db
def test_duplicate_filter_matches_a_loaded_review_id_written_in_another_uuid_spelling(
    tmp_synonyms, tmp_profanity, test_db_engine, test_db_schema, test_db_url, monkeypatch
):
    """The loaded copy is kept even when Bronze spells its review_id braced and upper-case."""
    from uuid import UUID

    from sqlalchemy import text
    from sqlalchemy.orm import Session

    from src.models.apps import App
    from src.models.enums import PlatformType
    from src.models.review_master_index import ReviewMasterIndex
    from src.utils.db_connector import DatabaseConnector

    monkeypatch.setenv('DATABASE_URL', test_db_url)
    app_id = uuid7()
    loaded, retried = uuid7(), uuid7()
    loaded_copy = {'platform_review_id': 'uuid-spelling', 'review_id': '{' + str(loaded).upper() + '}'}
    retried_copy = {'platform_review_id': 'uuid-spelling', 'review_id': str(retried)}
    with Session(test_db_engine) as session:
        session.add(App(app_id=app_id, platform_app_id='uuid-spelling-app', platform_type=PlatformType.APPSTORE,
                        name='UUID Spelling App'))
        session.flush()
        session.add(ReviewMasterIndex(review_id=UUID(str(loaded)), app_id=app_id, platform_review_id='uuid-spelling',
                                      platform_type=PlatformType.APPSTORE,
                                      processing_status=ProcessingStatusType.RAW, retry_count=0))
        session.commit()
    try:
        pipeline = ReviewCleaningPipeline(
            storage=None, db_connector=DatabaseConnector(),
            synonyms_path=tmp_synonyms, profanity_path=tmp_profanity,
        )
        kept, dropped = pipeline._drop_duplicate_bronze_rows([loaded_copy, retried_copy])

        assert (kept, dropped) == ([loaded_copy], 1)
    finally:
        with test_db_engine.begin() as conn:
            conn.execute(text('DELETE FROM review_master_index WHERE app_id = :app_id'), {'app_id': app_id})
            conn.execute(text('DELETE FROM apps WHERE app_id = :app_id'), {'app_id': app_id})
