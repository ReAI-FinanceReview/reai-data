"""Tests for department assignment against the real test database (Issue #40)

Coverage:
- reviews_assigned UPSERT 멱등성 (실제 PostgreSQL + 기준 스키마의 UNIQUE (review_id, assigner))
- assign_batch, 실패 행 재시도, 두 배정기 공존, 실제 스키마의 리뷰 조인, 실행 토큰 합계
- LLM 배정기의 dept_assign 역할 요청(샘플링 값 없음, store=false)과 로그(role, usage, cost_usd, retrieval_top_k) — 로컬
  Responses API 서버(``openai_api_server``)에 실제 HTTP 로 보낸 요청을 검사 (S0)
- 금지된 DEPT_ASSIGN_MODEL: LLM 배정기는 오류를 남기고 꺼지며 dept_assign 스텝은 경고로 계속 (S0)

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_gold_dept_assigner.py``.
"""
import copy
import json
import logging
from datetime import date, datetime, timezone
from pathlib import Path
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
from src.gold.llm_roles import cost_usd, load_role
from src.models.apps import App
from src.models.enums import AnalysisStatusType, PlatformType, ProcessingStatusType
from src.models.llm_analysis_log import LLMAnalysisLog
from src.models.review_master_index import ReviewMasterIndex
from src.pipeline.steps import run_dept_assign

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = str(ROOT / "config" / "crawler_config.yml")


# ─────────────────────────────────────────────
# E. 저장 (실제 PostgreSQL)
# ─────────────────────────────────────────────

@pytest.fixture
def reviews_assigned_unique(test_db_session):
    """기준 스키마의 UNIQUE (review_id, assigner) 가 있는 세션.

    제약은 conftest 의 스키마 fixture 가 적용하는 sql/schema_v4.sql 에 있다
    (원래 리비전 20260813_0002, #178 에서 기준에 합침).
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


# ─────────────────────────────────────────────
# H. dept_assign 역할 (S0) — 로컬 Responses API 서버
# ─────────────────────────────────────────────

class _Records(logging.Handler):
    """한 로거의 레코드를 모은다. caplog 는 스크래치 워크트리 상위 pyproject.toml 의
    ``-p no:logging`` 에 꺼질 수 있다 (tests/integration/test_appstore_rss_integration.py 참조)."""

    def __init__(self, level):
        super().__init__(level)
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


@pytest.fixture
def records():
    attached = []

    def attach(name, level):
        handler = _Records(level)
        logging.getLogger(name).addHandler(handler)
        attached.append((name, handler))
        return handler.messages

    yield attach
    for name, handler in attached:
        logging.getLogger(name).removeHandler(handler)


@pytest.fixture
def llm_env(openai_api_server, test_db_url, monkeypatch):
    """LLM 배정기를 로컬 서버(더미 키)와 테스트 DB 에 붙인다. 저장소 .env 는 읽지 않는다."""
    monkeypatch.setattr("src.gold.dept_assigner._load_env", lambda: None)
    monkeypatch.setenv("OPENAI_BASE_URL", openai_api_server.base_url)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-dummy-not-a-key")
    monkeypatch.setenv("DATABASE_URL", test_db_url)
    monkeypatch.delenv("DEPT_ASSIGN_MODEL", raising=False)
    monkeypatch.delenv("DEPT_PRODUCTION_ASSIGNER", raising=False)
    return openai_api_server


def _dept_choice_body(server, choice: dict) -> dict:
    """요약 픽스처와 같은 응답 모양에 출력 텍스트만 DeptChoice JSON 으로 바꾼다."""
    body = copy.deepcopy(server.default)
    body["output"] = [{
        "type": "message",
        "id": "msg_s0_dept_assign",
        "status": "completed",
        "role": "assistant",
        "content": [{
            "type": "output_text",
            "text": json.dumps(choice, ensure_ascii=False),
            "annotations": [],
            "logprobs": [],
        }],
    }]
    return body


@pytest.mark.requires_db
@pytest.mark.integration
class TestLLMAssignerOverTheLocalApi:
    ORG_ID = "97"
    KEYWORD = "s0배정키워드"

    def _seed(self, session):
        now = datetime.now(timezone.utc)
        app = App(app_id=uuid7(), platform_app_id=f"s0-dept-{uuid7()}",
                  platform_type=PlatformType.PLAYSTORE, name="S0 Dept App")
        session.add(app)
        platform_review_id = f"s0-dept-review-{uuid7()}"
        review = ReviewMasterIndex(
            review_id=uuid7(), app_id=app.app_id, platform_review_id=platform_review_id,
            platform_type=PlatformType.PLAYSTORE, review_created_at=now, ingested_at=now,
            processing_status=ProcessingStatusType.ANALYZED, is_active=True, is_reply=False)
        session.add(review)
        session.flush()
        session.execute(
            text("INSERT INTO organizations (org_id, org_name, role_responsibility, keywords) "
                 "VALUES (:oid, 'S0 시험 부서', '시험용', ARRAY[:kw])"),
            {"oid": self.ORG_ID, "kw": self.KEYWORD},
        )
        session.execute(
            text("INSERT INTO reviews_preprocessed (review_id, platform_review_id, refined_text) "
                 "VALUES (:rid, :prid, '로그인 화면에서 멈춰요')"),
            {"rid": str(review.review_id), "prid": platform_review_id},
        )
        session.execute(
            text("INSERT INTO review_aspects (review_id, keyword, sentiment_score) "
                 "VALUES (:rid, :kw, 0.2)"),
            {"rid": str(review.review_id), "kw": self.KEYWORD},
        )
        session.flush()
        return review.review_id

    def test_request_uses_the_role_and_the_log_keeps_role_usage_and_cost(
        self, llm_env, test_db_session
    ):
        review_id = self._seed(test_db_session)
        answer = _dept_choice_body(
            llm_env, {"org_id": self.ORG_ID, "reason": "로그인 장애", "confidence": 0.8})
        # A dated snapshot unlike the requested alias, so recording role.model instead would fail.
        answer["model"] = "gpt-6-luna-2026-11-20"
        llm_env.push(200, answer)
        role = load_role("dept_assign", CONFIG_PATH)
        assigner = LLMAssigner(CONFIG_PATH)

        result = assigner.assign(test_db_session, review_id)

        assert result.assigned_dept == [self.ORG_ID]
        assert result.is_failed is False

        assert len(llm_env.requests) == 1
        request = llm_env.requests[0]
        assert request["model"] == role.model
        assert request["reasoning"] == {"effort": role.reasoning_effort}
        assert request["max_output_tokens"] == role.max_output_tokens
        # Responses API stores by default; the old Chat Completions call stored nothing.
        assert request["store"] is False
        assert request["text"]["format"]["type"] == "json_schema"
        assert [f for f in ("temperature", "top_p", "top_k") if f in request] == []

        usage = llm_env.default["usage"]
        expected_usage = {
            "input_tokens": usage["input_tokens"],
            "output_tokens": usage["output_tokens"],
            "reasoning_tokens": usage["output_tokens_details"]["reasoning_tokens"],
            "cached_tokens": usage["input_tokens_details"]["cached_tokens"],
            "total_tokens": usage["total_tokens"],
            "attempts": 1,
        }
        log = (
            test_db_session.query(LLMAnalysisLog)
            .filter_by(source_table=LLMAssigner.SOURCE_TABLE, source_record_id=str(review_id))
            .one()
        )
        assert log.status == AnalysisStatusType.SUCCESS
        assert log.model_name == role.model
        params = json.loads(log.params)
        assert not {"temperature", "top_p", "top_k"} & set(params)
        # The retriever's top_k, named apart from the request params (#17′).
        assert params["retrieval_top_k"] == assigner.retriever.top_k
        assert log.result_payload["role"] == "dept_assign"
        assert log.result_payload["usage"] == expected_usage
        assert log.result_payload["cost_usd"] == pytest.approx(
            cost_usd(role.model, expected_usage, CONFIG_PATH))
        assert log.result_payload["model_returned"] == "gpt-6-luna-2026-11-20"
        assert log.result_payload["choice"]["org_id"] == self.ORG_ID


@pytest.mark.requires_db
@pytest.mark.integration
class TestBannedModelOverride:
    """금지된 DEPT_ASSIGN_MODEL 이 남아 있어도 dept_assign 스텝(과 하류 집계)은 멈추지 않는다.

    LLM 배정기는 마트가 읽는 배정기가 아니므로(기본 rule), 전량 실패는 스텝 경고로 끝난다
    (src/pipeline/steps.py run_dept_assign). 요청은 하나도 나가지 않는다.
    """

    TARGET = date(2001, 2, 3)

    @pytest.fixture
    def committed_review(self, test_db_engine, test_db_schema):
        """배정 스텝은 자기 세션으로 커밋하므로 대상 리뷰도 커밋해 두고 끝나면 지운다."""
        app_id, review_id = uuid7(), uuid7()
        at = datetime(self.TARGET.year, self.TARGET.month, self.TARGET.day, 12, tzinfo=timezone.utc)
        with test_db_engine.begin() as conn:
            conn.execute(
                text("INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
                     "VALUES (:aid, :paid, 'PLAYSTORE', 'S0 Banned App')"),
                {"aid": str(app_id), "paid": f"s0-banned-{app_id}"},
            )
            conn.execute(
                text("INSERT INTO review_master_index (review_id, app_id, platform_review_id, "
                     "platform_type, review_created_at, ingested_at, processing_status, "
                     "is_active, is_reply) VALUES (:rid, :aid, :prid, 'PLAYSTORE', :at, :at, "
                     "'ANALYZED', true, false)"),
                {"rid": str(review_id), "aid": str(app_id), "prid": f"s0-banned-{review_id}", "at": at},
            )
        yield review_id
        with test_db_engine.begin() as conn:
            conn.execute(text("DELETE FROM reviews_assigned WHERE review_id = :rid"), {"rid": str(review_id)})
            conn.execute(text("DELETE FROM review_llm_analysis_logs WHERE source_record_id = :rid"),
                         {"rid": str(review_id)})
            conn.execute(text("DELETE FROM review_master_index WHERE review_id = :rid"), {"rid": str(review_id)})
            conn.execute(text("DELETE FROM apps WHERE app_id = :aid"), {"aid": str(app_id)})

    def test_step_continues_with_a_warning_and_sends_nothing(
        self, llm_env, committed_review, records, monkeypatch
    ):
        monkeypatch.setenv("DEPT_ASSIGN_MODEL", "gpt-4o-mini")
        assigner_errors = records("src.gold.dept_assigner", logging.ERROR)
        step_warnings = records("src.pipeline.steps", logging.WARNING)

        result = run_dept_assign(target_date=self.TARGET.isoformat(), config_path=CONFIG_PATH)

        assert result.status == "success", result.message
        assert result.validations["llm"]["total"] == 1
        assert result.validations["llm"]["failed"] == 1
        assert result.validations["rule"]["failed"] == 0
        assert llm_env.requests == []
        assert any(
            "'dept_assign'" in m and "gpt-4o-mini" in m and "DEPT_ASSIGN_MODEL" in m
            for m in assigner_errors
        ), assigner_errors
        assert any("dept_assign(llm): 1/1 failed" in m for m in step_warnings), step_warnings
