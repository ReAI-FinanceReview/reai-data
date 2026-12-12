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


# ========================================
# Silver 두 갈래 텍스트 (재설계 S1, 리비전 20261215_0004)
# ========================================

def _seed_app_and_reviews(test_db_engine, app_id, platform_app_id, reviews, review_created_at):
    """Commit an apps row and RAW review_master_index rows for (review_id, platform_review_id)."""
    from uuid import UUID

    from sqlalchemy.orm import Session

    from src.models.apps import App
    from src.models.enums import PlatformType
    from src.models.review_master_index import ReviewMasterIndex

    with Session(test_db_engine) as session:
        session.add(App(app_id=app_id, platform_app_id=platform_app_id, platform_type=PlatformType.APPSTORE,
                        name=platform_app_id))
        session.flush()
        session.add_all([
            ReviewMasterIndex(review_id=UUID(review_id), app_id=app_id, platform_review_id=platform_review_id,
                              platform_type=PlatformType.APPSTORE, processing_status=ProcessingStatusType.RAW,
                              review_created_at=review_created_at, retry_count=0)
            for review_id, platform_review_id in reviews
        ])
        session.commit()


def _put_bronze(storage, target_date, rows):
    from datetime import datetime, timezone

    from src.schemas.parquet.app_review import AppReviewSchema

    records = []
    for app_id, review_id, platform_review_id, review_text in rows:
        record = AppReviewSchema(
            review_id=review_id, app_id=str(app_id), platform_type='APPSTORE',
            platform_review_id=platform_review_id, review_text='placeholder', rating=1,
            reviewed_at=datetime(target_date.year, target_date.month, target_date.day, tzinfo=timezone.utc),
        ).model_dump()
        # The schema (and the crawlers) refuse empty text; the cleanse still has to handle it.
        record['review_text'] = review_text
        records.append(record)
    key = (f'bronze/app_reviews/year={target_date.year}/month={target_date.month:02d}/'
           f'day={target_date.day:02d}/appstore_0.parquet')
    storage.put_parquet(key, pa.Table.from_pylist(records))
    return key


def _delete_seeded(test_db_engine, app_ids):
    from sqlalchemy import text

    with test_db_engine.begin() as conn:
        # reviews_preprocessed goes with its review (ON DELETE CASCADE, revision 20261215_0004)
        conn.execute(text('DELETE FROM review_master_index WHERE app_id = ANY(:ids)'), {'ids': app_ids})
        conn.execute(text('DELETE FROM apps WHERE app_id = ANY(:ids)'), {'ids': app_ids})


@pytest.mark.requires_db
def test_pipeline_writes_refined_and_silver_texts_and_skips_empty_reviews(
    tmp_synonyms, tmp_profanity, oci_dev_storage, test_db_engine, test_db_schema, test_db_url, monkeypatch
):
    """refined_text stays v1's clean(); the Silver texts come from the S1 builders; DB and Parquet agree.

    An empty or whitespace-only review becomes SKIPPED / skip:empty with a '' Silver row, and the
    v1 Gold selection (CLEANED, or FAILED with retry_count < 3) does not pick it. A Silver row of an
    older silver_version is rewritten by the UPSERT.
    """
    from datetime import datetime, timezone

    from sqlalchemy import text

    from src.gold.orchestrator import GoldOrchestrator
    from src.processing.cleanse import (
        SILVER_VERSION,
        ReviewCleaner,
        build_display_text,
        build_model_input_text,
    )
    from src.utils.db_connector import DatabaseConnector
    from src.utils.oci_storage_client import OCIStorageClient

    monkeypatch.setenv('DATABASE_URL', test_db_url)
    target_date = date(2026, 3, 11)
    app_id = uuid7()
    texts = {
        'silver-normal': '1~2번 기다려도 로그인(인증) 안 됨 ㅋㅋㅋㅋ 010-1234-5678 욕설1 😡',
        'silver-rebuilt': '23:55분에 이체했는데 user@example.com 으로 답 주세요',
        'silver-empty': '',
        'silver-blank': ' \t\n ',
    }
    ids = {platform_review_id: str(uuid7()) for platform_review_id in texts}
    _seed_app_and_reviews(
        test_db_engine, app_id, 'silver-app', [(ids[pid], pid) for pid in texts],
        datetime(2026, 3, 11, 12, tzinfo=timezone.utc),
    )
    with test_db_engine.begin() as conn:  # built by an older builder version
        conn.execute(
            text("INSERT INTO reviews_preprocessed (review_id, platform_review_id, refined_text, "
                 "model_input_text, display_text, silver_version) VALUES (:id, 'silver-rebuilt', 'old', "
                 "'old', 'old', 'old-version')"),
            {'id': ids['silver-rebuilt']},
        )
    storage = OCIStorageClient()
    bronze_key = _put_bronze(storage, target_date, [(app_id, ids[pid], pid, body) for pid, body in texts.items()])
    try:
        pipeline = ReviewCleaningPipeline(
            storage=storage, db_connector=DatabaseConnector(),
            synonyms_path=tmp_synonyms, profanity_path=tmp_profanity,
        )
        pipeline.require_schema()
        result = pipeline.run(target_date=target_date)

        assert (result['processed'], result['skipped']) == (2, 2)
        cleaner = ReviewCleaner(synonyms_path=tmp_synonyms, profanity_path=tmp_profanity)
        expected = {}
        for pid, body in texts.items():
            model_input_text = build_model_input_text(body)
            expected[pid] = {
                'review_id': ids[pid],
                'refined_text': cleaner.clean(body) if body.strip() else None,
                'model_input_text': model_input_text,
                'display_text': build_display_text(model_input_text, tmp_profanity),
                'silver_version': SILVER_VERSION,
                'source_type': 'APP_REVIEW',
            }
        assert expected['silver-normal']['model_input_text'] == (
            '1~2번 기다려도 로그인(인증) 안 됨 ㅋㅋㅋㅋ [TEL] 욕설1 😡'
        )
        assert expected['silver-normal']['display_text'].endswith('[TEL] [SLANG] 😡')
        assert expected['silver-empty']['model_input_text'] == expected['silver-blank']['display_text'] == ''

        with test_db_engine.connect() as conn:
            stored = {
                row.platform_review_id: {
                    'review_id': row.review_id, 'refined_text': row.refined_text,
                    'model_input_text': row.model_input_text, 'display_text': row.display_text,
                    'silver_version': row.silver_version, 'source_type': row.source_type,
                }
                for row in conn.execute(
                    text("SELECT platform_review_id, review_id::text, refined_text, model_input_text, "
                         "display_text, silver_version, source_type FROM reviews_preprocessed "
                         "WHERE platform_review_id = ANY(:pids)"),
                    {'pids': list(texts)},
                )
            }
            statuses = {
                row.platform_review_id: (row.processing_status, row.error_message, row.retry_count)
                for row in conn.execute(
                    text("SELECT platform_review_id, processing_status::text, error_message, retry_count "
                         "FROM review_master_index WHERE app_id = :app_id"),
                    {'app_id': app_id},
                )
            }
        assert stored == expected

        [silver_key] = set(oci_dev_storage.keys()) - {bronze_key}
        assert silver_key == f'silver/reviews/app_id={app_id}/dt={target_date.isoformat()}/refined.parquet'
        parquet_rows = {row.pop('platform_review_id'): row for row in storage.get_parquet(silver_key).to_pylist()}
        assert parquet_rows == expected

        assert statuses == {
            'silver-normal': ('CLEANED', None, 0),
            'silver-rebuilt': ('CLEANED', None, 0),
            'silver-empty': ('SKIPPED', 'skip:empty', 0),
            'silver-blank': ('SKIPPED', 'skip:empty', 0),
        }
        with DatabaseConnector().get_session() as session:
            selected = GoldOrchestrator.__new__(GoldOrchestrator)._fetch_pending_ids(
                session, None, target_date=target_date
            )
        assert {str(review_id) for review_id in selected} & set(ids.values()) == {
            ids['silver-normal'], ids['silver-rebuilt']
        }
    finally:
        _delete_seeded(test_db_engine, [app_id])


@pytest.mark.requires_db
def test_require_schema_stops_a_database_below_revision_0004(tmp_path, test_db_session):
    """Simulated inside the test's rolled-back transaction: alembic_version says the base revision 20261212_0000, below 0004."""
    from sqlalchemy import text

    from src.utils.schema_guard import SchemaRevisionError

    pipeline = _make_pipeline_for_update_db_status(tmp_path, test_db_session)
    pipeline.require_schema()  # at head

    test_db_session.execute(text("UPDATE alembic_version SET version_num = '20261212_0000'"))
    with pytest.raises(SchemaRevisionError) as exc_info:
        pipeline.require_schema()

    assert 'alembic upgrade head' in str(exc_info.value)
    assert '20261215_0004' in str(exc_info.value)
    assert 'docs/silver-dual-text-runbook.md' in str(exc_info.value)


@pytest.mark.requires_db
def test_cleanse_step_refuses_an_unmigrated_database_before_writing(
    oci_dev_storage, test_db_engine, test_db_schema, test_db_url, monkeypatch
):
    """run_cleanse (the DAG/CLI cleanse step) checks the revision before it reads or writes any
    object or row.

    It builds ``OCIStorageClient`` first, which authenticates and reads the namespace, so the test
    needs the dev bucket. The step's own connection reads a separate schema whose alembic_version
    says 20261212_0000 (search_path), so the shared test schema is never changed.
    """
    from sqlalchemy import make_url, text

    from src.pipeline.steps import run_cleanse

    probe_schema = f'cleanse_guard_{uuid7().hex}'
    with test_db_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA {probe_schema}'))
        conn.execute(text(f'CREATE TABLE {probe_schema}.alembic_version (version_num VARCHAR(32) PRIMARY KEY)'))
        conn.execute(text(f"INSERT INTO {probe_schema}.alembic_version VALUES ('20261212_0000')"))
    url = make_url(test_db_url).update_query_dict({'options': f'-c search_path={probe_schema}'})
    monkeypatch.setenv('DATABASE_URL', url.render_as_string(hide_password=False))
    try:
        result = run_cleanse(target_date='2026-03-11')

        assert result.status == 'failed'
        assert 'alembic upgrade head' in result.message
        assert 'database is at revision 20261212_0000' in result.message
        assert oci_dev_storage.keys() == []
    finally:
        with test_db_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA {probe_schema} CASCADE'))


@pytest.mark.requires_db
def test_cleanse_script_exits_1_on_an_unmigrated_database_before_writing(
    oci_dev_storage, test_db_engine, test_db_schema, test_db_url, monkeypatch, caplog
):
    """scripts/cleanse_reviews.py main(), the DAG's cleanse task, checks the revision before run().

    It logs the error and exits 1. The database is a probe schema at 20261212_0000 on search_path, as in
    the run_cleanse test above; ``scripts`` is not a package, so the script is loaded by file path.
    """
    import importlib.util
    from pathlib import Path
    import sys

    from sqlalchemy import make_url, text

    from src.utils.schema_guard import SchemaRevisionError

    spec = importlib.util.spec_from_file_location(
        '_cleanse_reviews_cli', Path(__file__).resolve().parents[2] / 'scripts' / 'cleanse_reviews.py'
    )
    assert spec is not None and spec.loader is not None
    cli = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(cli)
    probe_schema = f'cleanse_cli_guard_{uuid7().hex}'
    with test_db_engine.begin() as conn:
        conn.execute(text(f'CREATE SCHEMA {probe_schema}'))
        conn.execute(text(f'CREATE TABLE {probe_schema}.alembic_version (version_num VARCHAR(32) PRIMARY KEY)'))
        conn.execute(text(f"INSERT INTO {probe_schema}.alembic_version VALUES ('20261212_0000')"))
    url = make_url(test_db_url).update_query_dict({'options': f'-c search_path={probe_schema}'})
    monkeypatch.setenv('DATABASE_URL', url.render_as_string(hide_password=False))
    monkeypatch.setattr(sys, 'argv', ['cleanse_reviews.py', '--date', '2026-03-11'])
    try:
        with pytest.raises(SystemExit) as exit_info:
            cli.main()

        assert exit_info.value.code == 1
        [failure] = [record for record in caplog.records if record.getMessage() == 'Cleanse pipeline failed']
        error = failure.exc_info[1]
        assert isinstance(error, SchemaRevisionError)
        assert 'alembic upgrade head' in str(error)
        assert 'database is at revision 20261212_0000' in str(error)
        assert oci_dev_storage.keys() == []
    finally:
        with test_db_engine.begin() as conn:
            conn.execute(text(f'DROP SCHEMA {probe_schema} CASCADE'))


@pytest.mark.requires_db
def test_pipeline_fails_an_app_group_holding_a_bronze_row_missing_from_the_master_index(
    tmp_synonyms, tmp_profanity, oci_dev_storage, test_db_engine, test_db_schema, test_db_url, monkeypatch
):
    """A Bronze row whose review_id is not in review_master_index fails its app group, naming the row.

    Since revision 20261215_0004 reviews_preprocessed.review_id references review_master_index, so
    such a row (a loader bug) can no longer be written. Nothing of that app is written (no Silver
    object, no reviews_preprocessed row, statuses stay RAW); an app group written before it stays.
    """
    from datetime import datetime, timezone

    from sqlalchemy import text

    from src.utils.db_connector import DatabaseConnector
    from src.utils.oci_storage_client import OCIStorageClient

    monkeypatch.setenv('DATABASE_URL', test_db_url)
    target_date = date(2026, 3, 12)
    ok_app, failing_app = uuid7(), uuid7()
    ok_review, loaded, orphan = str(uuid7()), str(uuid7()), str(uuid7())
    created_at = datetime(2026, 3, 12, 12, tzinfo=timezone.utc)
    _seed_app_and_reviews(test_db_engine, ok_app, 'orphan-ok-app', [(ok_review, 'orphan-ok')], created_at)
    _seed_app_and_reviews(test_db_engine, failing_app, 'orphan-app', [(loaded, 'orphan-loaded')], created_at)
    storage = OCIStorageClient()
    bronze_key = _put_bronze(storage, target_date, [
        (ok_app, ok_review, 'orphan-ok', '잘 되네요'),
        (failing_app, loaded, 'orphan-loaded', '로그인 오류'),
        (failing_app, orphan, 'orphan-unloaded', '이체 오류'),
    ])
    try:
        pipeline = ReviewCleaningPipeline(
            storage=storage, db_connector=DatabaseConnector(),
            synonyms_path=tmp_synonyms, profanity_path=tmp_profanity,
        )
        with pytest.raises(LookupError) as exc_info:
            pipeline.run(target_date=target_date)

        message = str(exc_info.value)
        assert f'platform_review_id=orphan-unloaded review_id={orphan}' in message
        assert f'app_id={failing_app}' in message
        assert loaded not in message and 'orphan-loaded' not in message
        keys = set(oci_dev_storage.keys()) - {bronze_key}
        assert keys == {f'silver/reviews/app_id={ok_app}/dt={target_date.isoformat()}/refined.parquet'}
        with test_db_engine.connect() as conn:
            written = set(conn.execute(
                text("SELECT platform_review_id FROM reviews_preprocessed WHERE platform_review_id LIKE 'orphan-%'")
            ).scalars())
            statuses = dict(conn.execute(
                text("SELECT platform_review_id, processing_status::text FROM review_master_index "
                     "WHERE app_id = ANY(:ids)"),
                {'ids': [ok_app, failing_app]},
            ).all())
        assert written == {'orphan-ok'}
        assert statuses == {'orphan-ok': 'CLEANED', 'orphan-loaded': 'RAW'}
    finally:
        _delete_seeded(test_db_engine, [ok_app, failing_app])


@pytest.mark.requires_db
def test_pipeline_writes_the_app_groups_after_one_holding_an_orphan_row(
    tmp_synonyms, tmp_profanity, oci_dev_storage, test_db_engine, test_db_schema, test_db_url, monkeypatch
):
    """The orphan-holding app comes first in the Bronze partition; the app after it is still written.

    The orphan check runs for every app group before anything is written, so the failing group is
    skipped whole (no Silver object, no reviews_preprocessed row, its loaded row stays RAW), the
    clean group is written and CLEANED, and the error raised afterwards names the orphan row.
    """
    from datetime import datetime, timezone

    from sqlalchemy import text

    from src.utils.db_connector import DatabaseConnector
    from src.utils.oci_storage_client import OCIStorageClient

    monkeypatch.setenv('DATABASE_URL', test_db_url)
    target_date = date(2026, 3, 13)
    orphan_app, clean_app = uuid7(), uuid7()
    loaded, orphan, clean_1, clean_2 = (str(uuid7()) for _ in range(4))
    created_at = datetime(2026, 3, 13, 12, tzinfo=timezone.utc)
    _seed_app_and_reviews(test_db_engine, orphan_app, 'first-orphan-app', [(loaded, 'first-orphan-loaded')],
                          created_at)
    _seed_app_and_reviews(test_db_engine, clean_app, 'first-orphan-clean-app',
                          [(clean_1, 'first-orphan-clean-1'), (clean_2, 'first-orphan-clean-2')], created_at)
    storage = OCIStorageClient()
    bronze_key = _put_bronze(storage, target_date, [
        (orphan_app, loaded, 'first-orphan-loaded', '로그인 오류'),
        (orphan_app, orphan, 'first-orphan-unloaded', '이체 오류'),
        (clean_app, clean_1, 'first-orphan-clean-1', '잘 되네요'),
        (clean_app, clean_2, 'first-orphan-clean-2', '빠르고 편해요'),
    ])
    try:
        pipeline = ReviewCleaningPipeline(
            storage=storage, db_connector=DatabaseConnector(),
            synonyms_path=tmp_synonyms, profanity_path=tmp_profanity,
        )
        with pytest.raises(LookupError) as exc_info:
            pipeline.run(target_date=target_date)

        message = str(exc_info.value)
        assert f'app_id={orphan_app} platform_review_id=first-orphan-unloaded review_id={orphan}' in message
        assert message.startswith('1 Bronze rows in 1 app groups ')
        assert str(clean_app) not in message and loaded not in message
        clean_key = f'silver/reviews/app_id={clean_app}/dt={target_date.isoformat()}/refined.parquet'
        keys = set(oci_dev_storage.keys()) - {bronze_key}
        assert keys == {clean_key}
        assert sorted(row['review_id'] for row in storage.get_parquet(clean_key).to_pylist()) == sorted(
            [clean_1, clean_2]
        )
        with test_db_engine.connect() as conn:
            written = set(conn.execute(
                text("SELECT platform_review_id FROM reviews_preprocessed "
                     "WHERE platform_review_id LIKE 'first-orphan-%'")
            ).scalars())
            statuses = dict(conn.execute(
                text("SELECT platform_review_id, processing_status::text FROM review_master_index "
                     "WHERE app_id = ANY(:ids)"),
                {'ids': [orphan_app, clean_app]},
            ).all())
        assert written == {'first-orphan-clean-1', 'first-orphan-clean-2'}
        assert statuses == {
            'first-orphan-loaded': 'RAW', 'first-orphan-clean-1': 'CLEANED', 'first-orphan-clean-2': 'CLEANED',
        }
    finally:
        _delete_seeded(test_db_engine, [orphan_app, clean_app])
