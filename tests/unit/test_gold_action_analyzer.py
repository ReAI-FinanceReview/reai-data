"""Tests for GoldActionAnalyzer (Issue #39)

Coverage:
- _calc_attention(): Case A / Case B / no mismatch
- _apply_lfs(): 각 LF 독립 동작, 다중 LF, zero votes
- _build_record(): 정상 경로, 데이터 없음 failure
- process(): 이미 분석됨 skip, 정상 적재, LLM 실패 시에도 저장
- _generate_summary(): LLM 성공, 실패(max retry, 오류 클래스와 메시지 기록), client=None, 출력 텍스트 없음

The summary request and its log against a local Responses API server and the test database are in
``tests/integration/test_gold_action_analyzer_integration.py``.
"""

import json
import pytest
from datetime import datetime, timezone
from pathlib import Path
from unittest.mock import MagicMock, patch, PropertyMock
from uuid6 import uuid7

from src.gold.action_analyzer import (
    GoldActionAnalyzer,
    _apply_lfs,
    _lf_bug_keyword,
    _lf_request_keyword,
    _lf_low_rating,
    ACTION_REQUIRED,
    ACTION_NOT_REQUIRED,
    ABSTAIN,
)
from src.gold.llm_roles import load_role
from src.models.enums import AnalysisStatusType
from src.models.review_action_analysis import ReviewActionAnalysis

CONFIG_PATH = str(Path(__file__).resolve().parents[2] / "config" / "crawler_config.yml")


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────

def _make_analyzer(llm_client=None) -> GoldActionAnalyzer:
    a = GoldActionAnalyzer.__new__(GoldActionAnalyzer)
    a.logger = MagicMock()
    a.db_connector = MagicMock()
    a._llm = llm_client
    a._config_path = CONFIG_PATH
    a._role = load_role("summary", CONFIG_PATH)
    return a


class _FakeResponse:
    """Responses API 응답 대역: 요약 경로가 읽는 output_text, model, usage 만 둔다."""

    def __init__(self, output_text, model="gpt-6-luna"):
        self.output_text = output_text
        self.model = model
        self.usage = None


def _make_session(already_analyzed: bool = False):
    session = MagicMock()
    # _is_already_analyzed
    session.query.return_value.filter.return_value.first.return_value = (
        (MagicMock(),) if already_analyzed else None
    )
    return session


# ─────────────────────────────────────────────
# A. Labeling Functions
# ─────────────────────────────────────────────

class TestLabelingFunctions:
    def test_lf_bug_keyword_match(self):
        assert _lf_bug_keyword("앱에서 오류가 발생합니다") == ACTION_REQUIRED

    def test_lf_bug_keyword_no_match(self):
        assert _lf_bug_keyword("편리한 앱입니다") == ABSTAIN

    def test_lf_request_keyword_match(self):
        assert _lf_request_keyword("기능 추가해달라") == ACTION_REQUIRED

    def test_lf_request_keyword_no_match(self):
        assert _lf_request_keyword("잘 쓰고 있어요") == ABSTAIN

    def test_lf_low_rating_triggered(self):
        assert _lf_low_rating(1) == ACTION_REQUIRED
        assert _lf_low_rating(2) == ACTION_REQUIRED

    def test_lf_low_rating_not_triggered(self):
        assert _lf_low_rating(3) == ABSTAIN
        assert _lf_low_rating(5) == ABSTAIN


# ─────────────────────────────────────────────
# B. apply_lfs (MajorityLabelVoter 대체)
# ─────────────────────────────────────────────

class TestApplyLfs:
    def test_no_votes_returns_not_required(self):
        label, conf, reason = _apply_lfs("안녕하세요", rating=3)
        assert label == ACTION_NOT_REQUIRED
        assert conf == pytest.approx(0.5)
        assert reason == ""

    def test_single_bug_keyword_fires(self):
        # 1 LF fired out of 1 voted → confidence = 1/1 = 1.0
        label, conf, reason = _apply_lfs("버그가 있어요", rating=3)
        assert label == ACTION_REQUIRED
        assert conf == pytest.approx(1.0)
        assert "LF_bug_keyword" in reason

    def test_low_rating_fires(self):
        label, conf, reason = _apply_lfs("잘 쓰고 있어요", rating=1)
        assert label == ACTION_REQUIRED
        assert conf == pytest.approx(1.0)
        assert "LF_low_rating" in reason

    def test_majority_wins(self):
        # bug + request + low_rating → 3/3 voted = 1.0
        label, conf, reason = _apply_lfs("버그 고쳐줘", rating=2)
        assert label == ACTION_REQUIRED
        assert conf == pytest.approx(1.0)

    def test_single_lf_fires(self):
        # only request keyword fires; bug/low_rating abstain
        # confidence = 1 positive / 1 voted = 1.0
        label, conf, reason = _apply_lfs("개선해주세요", rating=4)
        assert label == ACTION_REQUIRED
        assert conf == pytest.approx(1.0)
        assert "LF_request_keyword" in reason


# ─────────────────────────────────────────────
# C. _calc_attention
# ─────────────────────────────────────────────

class TestCalcAttention:
    def setup_method(self):
        self.analyzer = _make_analyzer()

    def test_case_a_high_rating_negative_sentiment(self):
        assert self.analyzer._calc_attention(rating=5, avg_sentiment=0.2) is True

    def test_case_b_low_rating_positive_sentiment(self):
        assert self.analyzer._calc_attention(rating=1, avg_sentiment=0.9) is True

    def test_no_mismatch(self):
        assert self.analyzer._calc_attention(rating=5, avg_sentiment=0.8) is False
        assert self.analyzer._calc_attention(rating=1, avg_sentiment=0.1) is False

    def test_boundary_case_a(self):
        # rating=4, sentiment=0.4 → NOT triggered (not < 0.4)
        assert self.analyzer._calc_attention(rating=4, avg_sentiment=0.4) is False

    def test_boundary_case_b(self):
        # rating=2, sentiment=0.6 → NOT triggered (not > 0.6)
        assert self.analyzer._calc_attention(rating=2, avg_sentiment=0.6) is False


# ─────────────────────────────────────────────
# D. _generate_summary
# ─────────────────────────────────────────────

class TestGenerateSummary:
    def test_no_llm_client_returns_none(self):
        analyzer = _make_analyzer(llm_client=None)
        session = MagicMock()
        result = analyzer._generate_summary(session, uuid7(), "텍스트")
        assert result is None

    def test_llm_success(self):
        mock_llm = MagicMock()
        mock_llm.responses.create.return_value = _FakeResponse("한 줄 요약입니다.")

        analyzer = _make_analyzer(llm_client=mock_llm)
        session = MagicMock()
        session.add = MagicMock()
        session.flush = MagicMock()

        result = analyzer._generate_summary(session, uuid7(), "리뷰 텍스트")
        assert result == "한 줄 요약입니다."

    def test_llm_failure_returns_none(self):
        mock_llm = MagicMock()
        mock_llm.responses.create.side_effect = Exception("API 오류")

        analyzer = _make_analyzer(llm_client=mock_llm)
        session = MagicMock()
        session.add = MagicMock()
        session.flush = MagicMock()

        result = analyzer._generate_summary(session, uuid7(), "리뷰 텍스트")
        assert result is None

    def test_failure_records_the_error_class_and_message(self):
        """끝내 실패한 호출은 'max retries exceeded' 대신 마지막 오류의 클래스와 메시지를 남긴다."""
        mock_llm = MagicMock()
        mock_llm.responses.create.side_effect = RuntimeError("연결 끊김")

        analyzer = _make_analyzer(llm_client=mock_llm)
        session = MagicMock()
        analyzer._generate_summary(session, uuid7(), "리뷰 텍스트")

        log = session.add.call_args[0][0]
        assert log.status == AnalysisStatusType.FAILED
        assert log.error_message == "RuntimeError: 연결 끊김"

    def test_error_recovered_by_a_retry_leaves_no_error_message(self):
        """SUCCESS 로그에 앞선 시도의 오류가 남지 않는다 (error_message 는 FAILED 에서만)."""
        from openai import RateLimitError as OAIRateLimitError

        mock_llm = MagicMock()
        mock_llm.responses.create.side_effect = [
            OAIRateLimitError("rate limit", response=MagicMock(), body={}),
            _FakeResponse("재시도 성공 요약입니다."),
        ]

        analyzer = _make_analyzer(llm_client=mock_llm)
        session = MagicMock()
        with patch("src.gold.action_analyzer.time.sleep"):
            analyzer._generate_summary(session, uuid7(), "리뷰 텍스트")

        log = session.add.call_args[0][0]
        assert log.status == AnalysisStatusType.SUCCESS
        assert log.error_message is None

    def test_llm_rate_limit_then_success(self):
        """1차 RateLimitError, 2차 성공 → 요약 반환 및 2회 호출 검증."""
        try:
            from openai import RateLimitError as OAIRateLimitError
        except ImportError:
            pytest.skip("openai not installed")

        mock_llm = MagicMock()
        mock_llm.responses.create.side_effect = [
            OAIRateLimitError("rate limit", response=MagicMock(), body={}),
            _FakeResponse("재시도 성공 요약입니다."),
        ]

        analyzer = _make_analyzer(llm_client=mock_llm)
        session = MagicMock()
        session.add = MagicMock()
        session.flush = MagicMock()

        with patch("src.gold.action_analyzer.time.sleep"):
            result = analyzer._generate_summary(session, uuid7(), "리뷰 텍스트")

        assert result == "재시도 성공 요약입니다."
        assert mock_llm.responses.create.call_count == 2

    def test_llm_empty_output_returns_none(self):
        """출력 텍스트가 없는 응답이면 None 반환, 로그는 FAILED(empty_output), 재시도하지 않음."""
        mock_llm = MagicMock()
        mock_llm.responses.create.return_value = _FakeResponse("   ")

        analyzer = _make_analyzer(llm_client=mock_llm)
        session = MagicMock()
        session.add = MagicMock()
        session.flush = MagicMock()

        review_id = uuid7()
        result = analyzer._generate_summary(session, review_id, "리뷰 텍스트")

        assert result is None
        assert mock_llm.responses.create.call_count == 1
        log = session.add.call_args[0][0]
        assert log.status == AnalysisStatusType.FAILED
        assert log.error_message == "empty_output"
        analyzer.logger.error.assert_any_call(f"[{review_id}] LLM 응답에 출력 텍스트 없음")

    def test_request_sends_no_sampling_field(self):
        mock_llm = MagicMock()
        mock_llm.responses.create.return_value = _FakeResponse("요약.")

        analyzer = _make_analyzer(llm_client=mock_llm)
        analyzer._generate_summary(MagicMock(), uuid7(), "리뷰 텍스트")

        kwargs = mock_llm.responses.create.call_args.kwargs
        assert kwargs["reasoning"] == {"effort": analyzer._role.reasoning_effort}
        assert kwargs["max_output_tokens"] == analyzer._role.max_output_tokens
        assert not {"temperature", "top_p", "top_k"} & set(kwargs)


# ─────────────────────────────────────────────
# E. process() - single record
# ─────────────────────────────────────────────

class TestProcess:
    def setup_method(self):
        self.analyzer = _make_analyzer()
        self.review_id = uuid7()

    def test_skip_if_already_analyzed(self):
        session = _make_session(already_analyzed=True)
        result = self.analyzer.process(session, self.review_id)
        assert result is True
        session.merge.assert_not_called()

    def test_fails_if_no_rmi(self):
        session = _make_session(already_analyzed=False)
        # session.get returns None for any model (no ReviewMasterIndex found)
        session.get.side_effect = None
        session.get.return_value = None
        result = self.analyzer.process(session, self.review_id)
        assert result is False
        session.merge.assert_not_called()

    def test_happy_path_merges_record(self):
        session = _make_session(already_analyzed=False)

        # ReviewMasterIndex
        rmi = MagicMock()
        rmi.platform_review_id = "R_12345"

        # AppReview (use MagicMock only)
        app_review = MagicMock()
        app_review.rating = 1

        # ReviewPreprocessed
        preprocessed = MagicMock()
        preprocessed.refined_text = "버그가 너무 많아요 고쳐줘"

        # session.get: ReviewMasterIndex → rmi, ReviewPreprocessed → preprocessed
        def _get(model, pk):
            name = model.__name__ if hasattr(model, "__name__") else str(model)
            if "ReviewMasterIndex" in name:
                return rmi
            if "ReviewPreprocessed" in name:
                return preprocessed
            return None

        session.get.side_effect = _get

        # query().filter_by().first() for AppReview
        session.query.return_value.filter_by.return_value.first.return_value = app_review
        # query().filter().all() for ReviewAspect
        session.query.return_value.filter.return_value.all.return_value = []

        result = self.analyzer.process(session, self.review_id)
        assert result is True
        session.merge.assert_called_once()
        record = session.merge.call_args[0][0]
        assert isinstance(record, ReviewActionAnalysis)
        assert record.review_id == self.review_id
        assert record.is_action_required is True  # 버그+요청+저별점 → True

    def test_exception_returns_false(self):
        session = _make_session(already_analyzed=False)
        session.get.side_effect = RuntimeError("DB 오류")
        result = self.analyzer.process(session, self.review_id)
        assert result is False

    def test_process_batch_partial_failure_preserves_session(self):
        """성공/실패 혼합 배치에서 세션이 오염되지 않는지 검증.

        process()는 내부 savepoint로 예외를 처리하고 False를 반환하므로
        process_batch()가 session.rollback()을 호출해선 안 됨.
        """
        review_id_ok = uuid7()
        review_id_fail = uuid7()

        analyzer = _make_analyzer()

        # process()가 savepoint 내에서 예외를 잡아 False 반환 (세션 전체 롤백 없음)
        def _process_side_effect(session, review_id):
            if review_id == review_id_ok:
                return True
            return False  # 내부 예외를 잡아 False 반환

        analyzer.process = _process_side_effect

        session = MagicMock()
        analyzer.db_connector.get_session.return_value = session

        with patch.object(
            analyzer.__class__,
            "_fetch_pending_ids",
            return_value=[review_id_ok, review_id_fail],
        ):
            processed = analyzer.process_batch(batch_size=10)

        # 성공 1건만 카운트
        assert processed == 1
        # 세션 전체 rollback이 호출되지 않아야 함
        session.rollback.assert_not_called()
