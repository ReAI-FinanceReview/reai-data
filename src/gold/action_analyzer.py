"""Gold Layer - Actionability & LLM Summary Engine

review_aspects + rating을 바탕으로 조치 필요 여부를 판별하고
LLM으로 1문장 요약을 생성하여 review_action_analysis에 적재.

판별 로직:
    is_attention_required (규칙 기반):
        Case A: rating >= 4 AND avg(sentiment) < 0.4  → 별점 높지만 부정 내용
        Case B: rating <= 2 AND avg(sentiment) > 0.6  → 별점 낮지만 긍정 내용

    is_action_required (Snorkel LFs + MajorityLabelVoter):
        LF_bug_keyword    : "버그/팅김/오류/에러/강제종료" 포함
        LF_request_keyword: "해달라/고쳐줘/개선해/부탁" 포함
        LF_low_rating     : rating <= 2

    review_summary (LLM):
        llm.roles.summary 모델(OpenAI Responses API)로 1문장 추출적 요약.
        샘플링 값(temperature 등)은 보내지 않는다(#17′).

Usage (standalone):
    analyzer = GoldActionAnalyzer()
    analyzer.process_batch(batch_size=100)

Usage (via orchestrator):
    success = analyzer.process(session, review_id)
"""

from __future__ import annotations

import json
import os
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import List, Optional
from uuid import UUID

try:
    from openai import OpenAI
    from openai import APIError, RateLimitError
    OPENAI_AVAILABLE = True
except ImportError:
    OPENAI_AVAILABLE = False
    OpenAI = None  # type: ignore
    APIError = Exception  # type: ignore
    RateLimitError = Exception  # type: ignore

try:
    from dotenv import load_dotenv
    _env_path = Path(__file__).resolve().parents[2] / ".env"
    if _env_path.exists():
        load_dotenv(_env_path)
except ImportError:
    pass

from src.gold.llm_roles import extract_usage, load_role, request_params
from src.models.enums import AnalysisStatusType, ProcessingStatusType
from src.models.llm_analysis_log import LLMAnalysisLog
from src.models.review_action_analysis import ReviewActionAnalysis
from src.models.review_aspects import ReviewAspect
from src.models.review_master_index import ReviewMasterIndex
from src.models.review_preprocessed import ReviewPreprocessed
from src.utils.db_connector import DatabaseConnector
from src.utils.logger import get_logger


# ──────────────────────────────────────────────
# Snorkel label constants
# ──────────────────────────────────────────────
ABSTAIN = -1
ACTION_NOT_REQUIRED = 0
ACTION_REQUIRED = 1

_BUG_KEYWORDS = {
    "버그", "팅김", "오류", "에러", "강제종료", "강제 종료",
    "먹통", "충돌", "다운됨", "다운돼", "다운되었",
}
_REQUEST_KEYWORDS = {"해달라", "고쳐줘", "개선해", "부탁", "요청", "수정해", "바꿔줘", "추가해"}

# LLM 요약 지시문. 리뷰 본문은 지시문과 분리해 input 으로 보낸다.
SUMMARY_INSTRUCTIONS = (
    "다음 금융 앱 리뷰를 한국어 1문장으로 요약하세요. "
    "리뷰에 있는 단어와 문구만 사용하여 작성하고, 마침표로 끝내세요."
)

# ──────────────────────────────────────────────
# Labeling Functions
# ──────────────────────────────────────────────

def _lf_bug_keyword(text: str) -> int:
    """버그/오류 키워드가 포함된 리뷰 → 조치 필요."""
    return ACTION_REQUIRED if any(kw in text for kw in _BUG_KEYWORDS) else ABSTAIN


def _lf_request_keyword(text: str) -> int:
    """개선/요청 키워드가 포함된 리뷰 → 조치 필요."""
    return ACTION_REQUIRED if any(kw in text for kw in _REQUEST_KEYWORDS) else ABSTAIN


def _lf_low_rating(rating: int) -> int:
    """별점 2 이하 → 조치 필요."""
    if rating <= 2:
        return ACTION_REQUIRED
    return ABSTAIN


def _apply_lfs(text: str, rating: int) -> tuple[int, float, str]:
    """
    LF 결과를 MajorityLabelVoter로 집계.

    Returns:
        (label, confidence, trigger_reason)
        label: ACTION_REQUIRED(1) 또는 ACTION_NOT_REQUIRED(0)
        confidence: 0.0 ~ 1.0
        trigger_reason: 발화 LF 목록
    """
    votes = {
        "LF_bug_keyword": _lf_bug_keyword(text),
        "LF_request_keyword": _lf_request_keyword(text),
        "LF_low_rating": _lf_low_rating(rating),
    }

    fired = [name for name, v in votes.items() if v != ABSTAIN]
    positive = sum(1 for v in votes.values() if v == ACTION_REQUIRED)
    total_voted = len(fired)

    if not fired:
        return ACTION_NOT_REQUIRED, 0.5, ""

    # confidence = 발화 LF 중 ACTION_REQUIRED 비율 (MajorityLabelVoter)
    confidence = positive / total_voted
    label = ACTION_REQUIRED if confidence >= 0.5 else ACTION_NOT_REQUIRED
    trigger_reason = ", ".join(fired)

    return label, confidence, trigger_reason


# ──────────────────────────────────────────────
# Main Analyzer Class
# ──────────────────────────────────────────────

class GoldActionAnalyzer:
    """review_aspects + rating → review_action_analysis 적재 (Gold Layer).

    Orchestrator 단일 건 처리와 standalone 배치 처리 모두 지원.
    """

    _LLM_ROLE = "summary"
    _MAX_RETRIES = 3
    _RETRY_BACKOFF = 2.0

    def __init__(self, config_path: str = "config/crawler_config.yml"):
        self.logger = get_logger(__name__)
        self.db_connector = DatabaseConnector(config_path)
        self._config_path = config_path
        self._role = None
        self._llm = self._init_llm_client()

    # ──────────────────────────────────────────
    # Public API
    # ──────────────────────────────────────────

    def process(self, session, review_id: UUID) -> bool:
        """단일 review_id에 대해 Actionability 분석 후 DB 적재.

        Orchestrator에서 호출. 세션 관리는 호출자 책임.

        Returns:
            True: 성공(신규 적재 또는 이미 존재)
            False: 실패
        """
        if self._is_already_analyzed(session, review_id):
            return True

        try:
            with session.begin_nested():
                record = self._build_record(session, review_id)
                if record is None:
                    return False  # 필수 upstream 데이터 부족 → ANALYZED 전환 금지
                session.merge(record)
        except Exception as exc:
            self.logger.error(f"[{review_id}] ActionAnalyzer 실패: {exc}")
            return False

        return True

    def process_batch(
        self,
        batch_size: int = 100,
        limit: Optional[int] = None,
    ) -> int:
        """standalone 배치 실행 — ANALYZED 아닌 review_action_analysis 미적재 건 처리.

        Returns:
            처리(성공) 건수
        """
        session = self.db_connector.get_session()
        processed = 0
        try:
            review_ids = self._fetch_pending_ids(session, limit)
            self.logger.info(f"Action analysis 대상: {len(review_ids)}건")

            for i in range(0, len(review_ids), batch_size):
                batch = review_ids[i : i + batch_size]
                for rid in batch:
                    ok = self.process(session, rid)
                    if ok:
                        processed += 1
                session.commit()
                self.logger.info(
                    f"진행: {min(i + batch_size, len(review_ids))}/{len(review_ids)}"
                )
        except Exception as exc:
            session.rollback()
            self.logger.error(f"process_batch 오류: {exc}")
            raise
        finally:
            session.close()

        return processed

    # ──────────────────────────────────────────
    # Core Logic
    # ──────────────────────────────────────────

    def _build_record(
        self, session, review_id: UUID
    ) -> Optional[ReviewActionAnalysis]:
        """분석 수행 후 ReviewActionAnalysis 객체 반환."""
        # 1. rating 조회 (app_reviews via review_master_index.platform_review_id)
        from src.models.review import Review as AppReview
        rmi = session.get(ReviewMasterIndex, review_id)
        if rmi is None:
            self.logger.warning(f"[{review_id}] ReviewMasterIndex 없음")
            return None

        app_review = (
            session.query(AppReview)
            .filter_by(platform_review_id=rmi.platform_review_id)
            .first()
        )
        rating: int = app_review.rating if app_review else 3  # 기본 중립

        # 2. review_aspects 평균 감성 점수 조회
        aspects: List[ReviewAspect] = (
            session.query(ReviewAspect)
            .filter(ReviewAspect.review_id == review_id)
            .all()
        )

        preprocessed = session.get(ReviewPreprocessed, review_id)
        if preprocessed is None or not preprocessed.refined_text:
            self.logger.warning(f"[{review_id}] refined_text 없음")
            return None

        text = preprocessed.refined_text
        valid_scores = [a.sentiment_score for a in aspects if a.sentiment_score is not None]
        avg_sentiment = sum(valid_scores) / len(valid_scores) if valid_scores else 0.5

        # 3. is_attention_required (별점-감성 불일치)
        is_attention = self._calc_attention(rating, avg_sentiment)

        # 4. is_action_required (Snorkel LFs)
        label, confidence, trigger_reason = _apply_lfs(text, rating)
        is_action = label == ACTION_REQUIRED

        # 5. review_summary (LLM)
        summary = self._generate_summary(session, review_id, text)

        return ReviewActionAnalysis(
            review_id=review_id,
            is_action_required=is_action,
            action_confidence_score=confidence,
            trigger_reason=trigger_reason or None,
            is_attention_required=is_attention,
            is_verified=False,
            review_summary=summary,
            analyzed_at=datetime.now(timezone.utc),
        )

    def _calc_attention(self, rating: int, avg_sentiment: float) -> bool:
        """별점-감성 불일치 감지."""
        if rating >= 4 and avg_sentiment < 0.4:
            return True  # Case A: 높은 별점, 부정 텍스트
        if rating <= 2 and avg_sentiment > 0.6:
            return True  # Case B: 낮은 별점, 긍정 텍스트
        return False

    # ──────────────────────────────────────────
    # LLM Summary
    # ──────────────────────────────────────────

    def _generate_summary(
        self, session, review_id: UUID, text: str
    ) -> Optional[str]:
        """OpenAI Responses API로 1문장 요약 생성 + LLM 로그 기록.

        로그 result_payload 는 비용 원장이다: {summary, role, usage, cost_usd, model_returned}.
        출력 텍스트가 없는 응답도 과금되므로 같은 모양으로 남기고 FAILED(empty_output)로 둔다.
        끝내 실패하면 error_message 에 마지막 오류의 클래스와 메시지를 남긴다(거부된 인자의 사유).
        """
        if not self._llm:
            return None

        params = request_params(self._role)
        log = LLMAnalysisLog(
            source_table="review_action_analysis",
            source_record_id=str(review_id),
            model_name=self._role.model,
            params=json.dumps({k: v for k, v in params.items() if k != "model"}),
            status=AnalysisStatusType.PROCESSING,
        )
        session.add(log)
        session.flush()  # log.id 확보

        summary: Optional[str] = None
        last_error: Optional[str] = None
        for attempt in range(1, self._MAX_RETRIES + 1):
            try:
                resp = self._llm.responses.create(
                    **params,
                    instructions=SUMMARY_INSTRUCTIONS,
                    input=f"리뷰: {text[:500]}",
                )
                usage = extract_usage(resp)
                output = (resp.output_text or "").strip()
                log.result_payload = {
                    "summary": output or None,
                    "role": self._LLM_ROLE,
                    "usage": usage,
                    "cost_usd": self._role.cost_usd(usage),
                    "model_returned": getattr(resp, "model", None),
                }
                log.processed_at = datetime.now(timezone.utc)
                if not output:
                    self.logger.error(f"[{review_id}] LLM 응답에 출력 텍스트 없음")
                    log.status = AnalysisStatusType.FAILED
                    log.error_message = "empty_output"
                    break
                summary = output
                log.status = AnalysisStatusType.SUCCESS
                break
            except RateLimitError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                self.logger.warning(
                    f"[{review_id}] LLM RateLimit (시도 {attempt}): {exc}"
                )
            except APIError as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                self.logger.error(f"[{review_id}] LLM APIError (시도 {attempt}): {exc}")
                if getattr(exc, "status_code", None) and exc.status_code < 500:
                    break
            except Exception as exc:
                last_error = f"{type(exc).__name__}: {exc}"
                self.logger.error(f"[{review_id}] LLM 오류 (시도 {attempt}): {exc}")
                break

            if attempt < self._MAX_RETRIES:
                time.sleep(self._RETRY_BACKOFF * attempt)

        if summary is None:
            log.status = AnalysisStatusType.FAILED
            if not log.error_message:
                log.error_message = last_error or "max retries exceeded"
            log.processed_at = datetime.now(timezone.utc)

        return summary

    # ──────────────────────────────────────────
    # Helpers
    # ──────────────────────────────────────────

    def _is_already_analyzed(self, session, review_id: UUID) -> bool:
        row = (
            session.query(ReviewActionAnalysis.review_id)
            .filter(ReviewActionAnalysis.review_id == review_id)
            .first()
        )
        if row:
            self.logger.debug(f"[{review_id}] 이미 분석됨 — skip")
        return row is not None

    def _fetch_pending_ids(self, session, limit: Optional[int]) -> List[UUID]:
        """review_action_analysis에 없는 ANALYZED review_id 조회.

        ABSA(features 스텝) 완료 후 ANALYZED 상태로 전환된 건만 대상으로 처리하여
        ABSA 미완료 상태에서 action 분석이 조기 실행되는 것을 방지.
        """
        from sqlalchemy import not_, exists

        subq = exists().where(
            ReviewActionAnalysis.review_id == ReviewMasterIndex.review_id
        )
        q = (
            session.query(ReviewMasterIndex.review_id)
            .filter(ReviewMasterIndex.processing_status == ProcessingStatusType.ANALYZED)
            .filter(not_(subq))
        )
        if limit is not None:
            q = q.limit(limit)
        return [row.review_id for row in q.all()]

    def _init_llm_client(self):
        try:
            self._role = load_role(self._LLM_ROLE, self._config_path)
        except ValueError as exc:
            self.logger.error(f"LLM summary 비활성화: {exc}")
            return None
        if not OPENAI_AVAILABLE:
            self.logger.warning("openai 패키지 없음 — LLM summary 비활성화")
            return None
        api_key = os.getenv("OPENAI_API_KEY")
        if not api_key:
            self.logger.warning("OPENAI_API_KEY 미설정 — LLM summary 비활성화")
            return None
        base_url = os.getenv("OPENAI_BASE_URL")
        try:
            return OpenAI(api_key=api_key, base_url=base_url, timeout=30.0)
        except Exception as exc:
            self.logger.error(f"OpenAI 클라이언트 초기화 실패: {exc}")
            return None
