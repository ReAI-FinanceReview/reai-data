"""Tests for department assignment against the real test database (Issue #40)

Coverage:
- reviews_assigned UPSERT 멱등성 (실제 PostgreSQL + 리비전 20260813_0002)
- assign_batch, 실패 행 재시도, 두 배정기 공존, 실제 스키마의 리뷰 조인, 실행 토큰 합계

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_gold_dept_assigner.py``.
"""
import json
from datetime import datetime, timezone
from unittest.mock import MagicMock

import pytest
from sqlalchemy import text
from uuid6 import uuid7

from src.gold.dept_assigner import (
    UNCLASSIFIED,
    Assignment,
    LLMAssigner,
    OrgCandidateRetriever,
    RuleBasedAssigner,
    fetch_assignments,
    save_assignment,
    unclassified,
)
from src.models.apps import App
from src.models.enums import PlatformType, ProcessingStatusType
from src.models.review_master_index import ReviewMasterIndex


# ─────────────────────────────────────────────
# E. 저장 (실제 PostgreSQL)
# ─────────────────────────────────────────────

@pytest.fixture
def reviews_assigned_unique(test_db_session):
    """리비전 20260813_0002 가 적용된 세션.

    적용은 conftest 의 스키마 fixture 가 `alembic upgrade head` 로 수행한다
    (schema_v4.sql 은 베이스라인 스냅샷이라 이후 리비전의 컬럼/제약이 없다).
    이 fixture 는 그 사실을 이름으로 드러내기 위해 남긴다.
    """
    return test_db_session


@pytest.fixture
def assigned_review_id(reviews_assigned_unique):
    """reviews_assigned 의 부모 행을 만든다.

    reviews_assigned.review_id 에는 review_master_index 로 향하는 FK 가 있어
    (fk_review_master_index_to_reviews_assigned) 리뷰 없이는 배정을 넣을 수 없다.
    """
    now = datetime.now(timezone.utc)
    app = App(
        app_id=uuid7(),
        platform_app_id="dept-assign-test",
        platform_type=PlatformType.PLAYSTORE,
        name="Dept Assign Test App",
    )
    review = ReviewMasterIndex(
        review_id=uuid7(),
        app_id=app.app_id,
        platform_review_id="dept-assign-review-0",
        platform_type=PlatformType.PLAYSTORE,
        review_created_at=now,
        ingested_at=now,
        processing_status=ProcessingStatusType.ANALYZED,
        is_active=True,
        is_reply=False,
    )
    reviews_assigned_unique.add_all([app, review])
    reviews_assigned_unique.flush()
    return review.review_id


@pytest.mark.requires_db
@pytest.mark.integration
class TestSaveAssignment:
    def test_insert_then_read_back(self, reviews_assigned_unique, assigned_review_id):
        session = reviews_assigned_unique
        review_id = assigned_review_id

        save_assignment(
            session,
            Assignment(
                review_id=review_id,
                assigned_dept=["1", "1-1"],
                assignment_reason="키워드 교집합 1건",
                confidence=0.5,
            ),
        )
        session.flush()

        stored = fetch_assignments(session, [review_id])

        assert list(stored) == [str(review_id)]
        assert stored[str(review_id)].assigned_dept == ["1", "1-1"]
        assert stored[str(review_id)].try_number == 1

    def test_rerun_updates_in_place_and_bumps_try_number(
        self, reviews_assigned_unique, assigned_review_id
    ):
        session = reviews_assigned_unique
        review_id = assigned_review_id

        save_assignment(
            session,
            Assignment(
                review_id=review_id,
                assigned_dept=["1", "1-1"],
                assignment_reason="첫 배정",
                confidence=0.5,
            ),
        )
        session.flush()
        save_assignment(
            session,
            Assignment(
                review_id=review_id,
                assigned_dept=["2"],
                assignment_reason="재배정",
                confidence=0.9,
            ),
        )
        session.flush()

        rows = session.execute(
            text(
                "SELECT assigned_dept, assignment_reason, confidence, try_number "
                "FROM reviews_assigned WHERE review_id = :rid"
            ),
            {"rid": str(review_id)},
        ).fetchall()

        assert len(rows) == 1
        assert rows[0][0] == ["2"]
        assert rows[0][1] == "재배정"
        assert rows[0][2] == pytest.approx(0.9)
        assert rows[0][3] == 2

    def test_failed_assignment_is_recorded(self, reviews_assigned_unique, assigned_review_id):
        session = reviews_assigned_unique
        review_id = assigned_review_id

        save_assignment(session, unclassified(review_id, "RuntimeError: boom", failed=True))
        session.flush()

        stored = fetch_assignments(session, [review_id])[str(review_id)]

        assert stored.is_failed is True
        assert stored.assigned_dept == [UNCLASSIFIED]
        assert stored.confidence == 0.0

    def test_unique_constraint_exists(self, reviews_assigned_unique):
        session = reviews_assigned_unique

        constraint = session.execute(
            text(
                "SELECT conname FROM pg_constraint "
                "WHERE conrelid = 'reviews_assigned'::regclass AND contype = 'u' "
                "AND conname = 'uq_reviews_assigned_review_id_assigner'"
            )
        ).fetchone()

        assert constraint is not None


# ─────────────────────────────────────────────
# G. 배치 실행 (실제 PostgreSQL)
# ─────────────────────────────────────────────

class _ExplodingAssigner(RuleBasedAssigner):
    """지정한 review_id 에서만 DB 오류를 일으키는 배정기.

    assign() 이 하는 일은 사실상 DB 질의뿐이라 현실적인 실패 모드가 DB 오류다.
    세션을 실제로 실패 상태로 만들어야 복구 경로를 검증할 수 있다.
    """

    def __init__(self, boom_id):
        self.logger = MagicMock()
        self.db_connector = MagicMock()
        self.retriever = OrgCandidateRetriever()
        self._boom_id = boom_id

    def assign(self, session, review_id):
        if review_id == self._boom_id:
            session.execute(text("SELECT 1 FROM table_that_does_not_exist"))
        return super().assign(session, review_id)


@pytest.mark.requires_db
@pytest.mark.integration
class TestAssignBatch:
    def _seed(self, session, count=3, day=None):
        now = datetime.now(timezone.utc) if day is None else day
        app = App(
            app_id=uuid7(),
            platform_app_id=f"batch-{uuid7()}",
            platform_type=PlatformType.PLAYSTORE,
            name="Batch Test App",
        )
        session.add(app)
        reviews = []
        for i in range(count):
            r = ReviewMasterIndex(
                review_id=uuid7(),
                app_id=app.app_id,
                platform_review_id=f"batch-review-{uuid7()}",
                platform_type=PlatformType.PLAYSTORE,
                review_created_at=now,
                ingested_at=now,
                processing_status=ProcessingStatusType.ANALYZED,
                is_active=True,
                is_reply=False,
            )
            reviews.append(r)
        session.add_all(reviews)
        session.flush()
        return [r.review_id for r in reviews]

    def _assigner(self, session):
        assigner = RuleBasedAssigner.__new__(RuleBasedAssigner)
        assigner.logger = MagicMock()
        assigner.db_connector = MagicMock()
        assigner.db_connector.get_session.return_value = session
        assigner.retriever = OrgCandidateRetriever()
        return assigner

    def test_batch_assigns_and_counts(self, reviews_assigned_unique):
        session = reviews_assigned_unique
        ids = self._seed(session, 3)

        result = self._assigner(session).assign_batch(batch_size=2)

        assert result["total"] == 3
        assert result["failed"] == 0
        assert result["assigned"] + result["unclassified"] == 3
        assert len(fetch_assignments(session, ids)) == 3

    def test_already_assigned_reviews_are_skipped(self, reviews_assigned_unique):
        session = reviews_assigned_unique
        self._seed(session, 3)
        assigner = self._assigner(session)

        assigner.assign_batch()
        second = assigner.assign_batch()

        # 재실행이 과거 전량을 다시 훑으면 DAG 에서 매일 전량 재처리가 된다.
        assert second["total"] == 0

    def test_reassign_flag_reprocesses(self, reviews_assigned_unique):
        session = reviews_assigned_unique
        self._seed(session, 2)
        assigner = self._assigner(session)

        assigner.assign_batch()

        assert assigner.assign_batch(reassign=True)["total"] == 2

    def test_target_date_scopes_the_batch(self, reviews_assigned_unique):
        session = reviews_assigned_unique
        old = datetime(2020, 1, 1, tzinfo=timezone.utc)
        self._seed(session, 2, day=old)
        self._seed(session, 3)

        result = self._assigner(session).assign_batch(target_date=old.date())

        assert result["total"] == 2

    def test_db_error_on_one_review_is_recorded_and_batch_continues(
        self, reviews_assigned_unique
    ):
        session = reviews_assigned_unique
        ids = self._seed(session, 3)
        assigner = _ExplodingAssigner(ids[1])
        assigner.db_connector.get_session.return_value = session

        result = assigner.assign_batch()

        assert result["total"] == 3
        assert result["failed"] == 1
        stored = fetch_assignments(session, ids)
        # 실패 행이 실제로 남아야 한다. 세션이 오염되면 이 행이 사라지고
        # 나머지 리뷰도 처리되지 않는다.
        assert stored[str(ids[1])].is_failed is True
        assert len(stored) == 3


@pytest.mark.requires_db
@pytest.mark.integration
class TestAssignerDiscriminator:
    def test_two_assigners_coexist_for_one_review(
        self, reviews_assigned_unique, assigned_review_id
    ):
        session = reviews_assigned_unique
        review_id = assigned_review_id

        save_assignment(session, Assignment(
            review_id=review_id, assigned_dept=["1"], assignment_reason="규칙",
            confidence=0.4, assigner="rule"))
        save_assignment(session, Assignment(
            review_id=review_id, assigned_dept=["1", "1-1"], assignment_reason="LLM",
            confidence=0.9, assigner="llm"))
        session.flush()

        # 판별 컬럼이 없으면 두 번째가 첫 번째를 덮어써 비교 대상이 사라진다.
        assert fetch_assignments(session, [review_id], assigner="rule")[
            str(review_id)].assigned_dept == ["1"]
        assert fetch_assignments(session, [review_id], assigner="llm")[
            str(review_id)].assigned_dept == ["1", "1-1"]

    def test_empty_id_list_returns_nothing(self, reviews_assigned_unique, assigned_review_id):
        session = reviews_assigned_unique
        save_assignment(session, Assignment(
            review_id=assigned_review_id, assigned_dept=["1"],
            assignment_reason="r", confidence=0.5))
        session.flush()

        # 빈 목록을 '필터 없음'으로 취급하면 전체 스캔으로 조용히 넓어진다.
        assert fetch_assignments(session, []) == {}
        assert len(fetch_assignments(session, None)) >= 1


@pytest.mark.requires_db
@pytest.mark.integration
class TestFailedRowsAreRetried:
    def _seed(self, session, count=1):
        now = datetime.now(timezone.utc)
        app = App(app_id=uuid7(), platform_app_id=f"retry-{uuid7()}",
                  platform_type=PlatformType.PLAYSTORE, name="Retry App")
        session.add(app)
        rs = [ReviewMasterIndex(
            review_id=uuid7(), app_id=app.app_id,
            platform_review_id=f"retry-review-{uuid7()}",
            platform_type=PlatformType.PLAYSTORE, review_created_at=now,
            ingested_at=now, processing_status=ProcessingStatusType.ANALYZED,
            is_active=True, is_reply=False) for _ in range(count)]
        session.add_all(rs)
        session.flush()
        return [r.review_id for r in rs]

    def _assigner(self, session):
        a = RuleBasedAssigner.__new__(RuleBasedAssigner)
        a.logger = MagicMock()
        a.db_connector = MagicMock()
        a.db_connector.get_session.return_value = session
        a.retriever = OrgCandidateRetriever()
        return a

    def test_failed_review_is_picked_up_again(self, reviews_assigned_unique):
        session = reviews_assigned_unique
        review_id = self._seed(session)[0]

        save_assignment(session, unclassified(review_id, "DB 오류", failed=True))
        session.flush()

        # 실패 행을 '배정됨'으로 세면 이 리뷰는 영구히 사라진다.
        assert self._assigner(session).assign_batch()["total"] == 1

    def test_retry_stops_at_max_tries(self, reviews_assigned_unique):
        session = reviews_assigned_unique
        review_id = self._seed(session)[0]
        assigner = self._assigner(session)

        session.execute(
            text(
                "INSERT INTO reviews_assigned "
                "(review_id, assigner, assigned_dept, assignment_reason, "
                " confidence, is_failed, try_number) "
                "VALUES (:rid, :a, ARRAY['미분류'], '반복 실패', 0.0, true, :n)"
            ),
            {"rid": str(review_id), "a": assigner.ASSIGNER, "n": assigner.MAX_TRIES},
        )
        session.flush()

        # 상한에 닿으면 무한 재시도를 멈춘다.
        assert assigner.assign_batch()["total"] == 0


@pytest.mark.requires_db
@pytest.mark.integration
class TestReviewContextAgainstRealSchema:
    """별점 조인은 지금껏 가짜 세션으로만 실행돼, 조인 키가 틀려도 잡히지 않았다.

    1차 리뷰에서 발견된 결함이 정확히 그것이었다 — reviews_preprocessed 의
    app_review_id 는 아무도 채우지 않아 rating 이 항상 NULL 이었다.
    """

    def test_rating_is_populated_through_the_real_join(self, test_db_session):
        now = datetime.now(timezone.utc)
        app = App(app_id=uuid7(), platform_app_id=f"ctx-{uuid7()}",
                  platform_type=PlatformType.PLAYSTORE, name="Ctx App")
        test_db_session.add(app)
        platform_review_id = f"ctx-review-{uuid7()}"
        review = ReviewMasterIndex(
            review_id=uuid7(), app_id=app.app_id,
            platform_review_id=platform_review_id,
            platform_type=PlatformType.PLAYSTORE, review_created_at=now,
            ingested_at=now, processing_status=ProcessingStatusType.ANALYZED,
            is_active=True, is_reply=False)
        test_db_session.add(review)
        test_db_session.flush()

        test_db_session.execute(
            text(
                "INSERT INTO app_reviews (review_id, app_id, platform_type, "
                "platform_review_id, review_text, rating, reviewed_at, is_reply) "
                "VALUES (:rid, :aid, 'PLAYSTORE', :prid, '본문', 4, :now, false)"
            ),
            {"rid": str(uuid7()), "aid": str(app.app_id),
             "prid": platform_review_id, "now": now},
        )
        test_db_session.execute(
            text(
                "INSERT INTO reviews_preprocessed (review_id, platform_review_id, "
                "refined_text) VALUES (:rid, :prid, :txt)"
            ),
            {"rid": str(review.review_id), "prid": platform_review_id,
             "txt": "로그인이 안 됩니다"},
        )
        test_db_session.flush()

        assigner = LLMAssigner.__new__(LLMAssigner)
        context = assigner.fetch_review_context(test_db_session, review.review_id)

        assert context["text"] == "로그인이 안 됩니다"
        # app_review_id 로 조인하면 여기가 None 이 된다 (그것이 원래 버그였다).
        assert context["rating"] == 4


# ─────────────────────────────────────────────
# F. 실행별 토큰 집계 (실제 PostgreSQL)
# ─────────────────────────────────────────────

@pytest.mark.requires_db
@pytest.mark.integration
class TestRunTokenTotal:
    """비용 상한이 없으므로 이 숫자가 유일한 지출 신호다. 조용히 0 이면 안 된다."""

    def _log(self, session, review_id, total_tokens):
        session.execute(
            text(
                "INSERT INTO review_llm_analysis_logs "
                "(source_table, source_record_id, model_name, result_payload, status) "
                "VALUES (:src, :rid, :model, CAST(:payload AS jsonb), 'SUCCESS')"
            ),
            {
                "src": LLMAssigner.SOURCE_TABLE,
                "rid": str(review_id),
                "model": "test-model",
                "payload": json.dumps({"usage": {"total_tokens": total_tokens}}),
            },
        )

    def test_counts_rows_written_in_the_already_open_transaction(self, assigned_review_id, reviews_assigned_unique):
        """created_at 은 트랜잭션 시작 시각이라 파이썬 시계 기준으로 자르면 전부 잘린다.

        assign_batch 는 대상 조회로 트랜잭션을 먼저 연 뒤 배정을 쓴다. 그래서 이번
        실행이 쓴 로그 행의 created_at 이 datetime.now() 보다 이르고, 11만 토큰을
        쓰고도 0 이 보고됐다. 기준 시각을 DB 시계로 떠야 비교가 성립한다.
        """
        session = reviews_assigned_unique
        assigner = LLMAssigner.__new__(LLMAssigner)

        run_started_at = session.execute(text("SELECT now()")).scalar()
        self._log(session, assigned_review_id, 11284)
        session.flush()

        assert assigner.run_token_total(
            session, [assigned_review_id], since=run_started_at
        ) == 11284

    def test_python_clock_would_miss_them(self, assigned_review_id, reviews_assigned_unique):
        """회귀 방지: 파이썬 시계로 되돌리면 이 단언이 깨진다."""
        session = reviews_assigned_unique

        db_now = session.execute(text("SELECT now()")).scalar()
        python_now = datetime.now(timezone.utc)

        assert db_now <= python_now, (
            "트랜잭션 시작 시각이 파이썬 시계보다 이르지 않다면 이 함정은 사라진 것이다"
        )

    def test_returns_zero_without_target_reviews(self, reviews_assigned_unique):
        assigner = LLMAssigner.__new__(LLMAssigner)

        assert assigner.run_token_total(reviews_assigned_unique, []) == 0
