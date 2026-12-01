"""Gold Layer - ABSA (Aspect-Based Sentiment Analysis) Engine

reviews_preprocessed.refined_text에서 키워드/감성/카테고리를 추출하여
review_aspects에 적재.

감성 공식:
    S_final = 0.5 + (S_base - 0.5) × W_adv   (부사는 중립에서 멀어지는 정도를 키우거나 줄인다)
    negation 감지 시: S_final = 1.0 - S_final
    범위: 0.0 (매우 부정) ~ 1.0 (매우 긍정)

카테고리 매핑 (우선순위):
    1차: 규칙 기반 키워드 사전 → CategoryType
    2차: review_embeddings 벡터 vs 앵커 벡터 코사인 유사도 (≥ 0.8)
    미분류: None

Usage (standalone):
    analyzer = GoldABSAAnalyzer()
    analyzer.process_batch(batch_size=100)

Usage (via orchestrator):
    success = analyzer.process(session, review_id)
"""

from __future__ import annotations

import math
import re
from typing import Dict, List, NamedTuple, Optional, Tuple
from uuid import UUID

try:
    from konlpy.tag import Okt
    KONLPY_AVAILABLE = True
except ImportError:
    KONLPY_AVAILABLE = False
    Okt = None  # type: ignore

from sqlalchemy.exc import IntegrityError

from src.gold.skip import (
    SKIP_EMPTY,
    SKIP_NO_ASPECT,
    SKIP_NON_KOREAN,
    AnalysisSkipped,
)
from src.models.enums import CategoryType, ProcessingStatusType
from src.models.review_aspects import ReviewAspect
from src.models.review_master_index import ReviewMasterIndex
from src.models.review_preprocessed import ReviewPreprocessed
from src.utils.db_connector import DatabaseConnector
from src.utils.logger import get_logger


# ----------------------------------------------------------------
# 금융 감성 사전  {단어: 기본점수(0.0~1.0)}
# 0.5 = 중립, >0.5 = 긍정, <0.5 = 부정
# ----------------------------------------------------------------
_SENTIMENT_DICT: Dict[str, float] = {
    # 긍정
    "편리": 0.85, "편의": 0.80, "빠르": 0.80, "간편": 0.85,
    "좋": 0.80, "굿": 0.80, "훌륭": 0.90, "만족": 0.85, "추천": 0.85,
    "쉽": 0.80, "편하": 0.80, "깔끔": 0.75, "안정": 0.80, "친절": 0.80,
    "감사": 0.85,
    # 부정
    "불편": 0.20, "느리": 0.20, "오류": 0.10, "버그": 0.10,
    "에러": 0.10, "강제종료": 0.05, "팅김": 0.10, "먹통": 0.05,
    "최악": 0.05, "짜증": 0.10, "불만": 0.15, "실망": 0.15,
    "어렵": 0.25, "복잡": 0.25, "답답": 0.20, "느림": 0.20,
    "불친절": 0.15,
}
# 업데이트·개선·해결은 감성어로 두지 않는다(명사 키워드 0.5 로는 남는다). 리뷰에서는 '업데이트 후
# 안돼요', '개선 좀 해주세요', '해결해주세요' 같은 불만·요청 문맥이 대부분이라, ANALYZED 리뷰 중
# 1-2★ 비율이 28/34, 17/19, 10/13 이었다 (#117, PR #136 본문의 case 분석). 긍정 점수를 주면
# 별점과 반대로 간다.

# 부사 가중치 {부사: 배율}
_ADV_WEIGHTS: Dict[str, float] = {
    "매우": 1.3, "정말": 1.3, "너무": 1.2, "진짜": 1.2,
    "엄청": 1.3, "완전": 1.2, "굉장히": 1.3, "극도로": 1.4,
    "좀": 0.8, "약간": 0.8, "조금": 0.8, "살짝": 0.7,
}

# 부정어
_NEGATION_WORDS = {"안", "못", "없", "아니", "않"}
_COMPACT_NEGATION_PREFIXES = tuple(
    sorted(_NEGATION_WORDS, key=len, reverse=True)
)

# 키워드별 컨텍스트 윈도우 크기 (±N 토큰)
_CONTEXT_WINDOW: int = 3

# ----------------------------------------------------------------
# 카테고리 키워드 사전  {CategoryType: [키워드...]}
# ----------------------------------------------------------------
_CATEGORY_KEYWORDS: Dict[CategoryType, List[str]] = {
    CategoryType.USABILITY: [
        "사용", "편리", "편의", "인터페이스", "UI", "UX", "메뉴",
        "기능", "조작", "접근", "쉽", "어렵", "복잡", "간편", "편하",
    ],
    CategoryType.STABILITY: [
        "오류", "버그", "에러", "강제종료", "팅김", "먹통", "충돌",
        "안정", "불안정", "다운", "멈춤", "튕김",
    ],
    CategoryType.DESIGN: [
        "디자인", "화면", "레이아웃", "색상", "폰트", "글자",
        "깔끔", "예쁘", "구성", "아이콘",
    ],
    CategoryType.CUSTOMER_SUPPORT: [
        "고객", "상담", "CS", "고객센터", "응대", "문의", "지원",
        "도움", "답변", "서비스", "직원", "친절", "불친절",
    ],
    CategoryType.SPEED: [
        "속도", "빠르", "느리", "로딩", "반응", "렉", "지연",
        "빠름", "느림", "쾌적", "버벅",
    ],
}

# 역방향 조회: 키워드 → CategoryType (1차 매핑용)
_KEYWORD_TO_CATEGORY: Dict[str, CategoryType] = {
    kw: cat
    for cat, keywords in _CATEGORY_KEYWORDS.items()
    for kw in keywords
}

# 표면 사전 단계가 찾는 키워드 전체와 가장 긴 키워드 길이 (왼쪽부터 가장 긴 것 우선 매칭용)
_SURFACE_KEYWORDS = frozenset(_SENTIMENT_DICT) | frozenset(_KEYWORD_TO_CATEGORY)
_SURFACE_MAX_LEN = max(map(len, _SURFACE_KEYWORDS))

# 금융 앱이 기능 이름 앞에 붙이는 감성 명사('간편인증', '간편결제', '간편 비밀번호'). 바로 뒤가 '하다'
# 활용 음절('간편하고', '간편한', '간편할', '간편함', '간편합니다', '간편해요', '간편했', '간편히')일
# 때만 감성으로 본다. ANALYZED 리뷰에서 '간편' 키워드 16건 중 13건이 1-2★ 였고 대부분 기능
# 이름이었다 (#117, PR #136 본문의 case 분석).
_FEATURE_NAME_PREFIXES: Tuple[str, ...] = ("간편",)
_PREDICATE_ENDING_SYLLABLES: Tuple[str, ...] = ("하", "한", "할", "함", "합", "해", "했", "히")

# ----------------------------------------------------------------
# 용언 단계 (issue #94, #117)
# 명사 키워드 뒤에 덧붙이고(#117), 명사가 0건이면 표면 사전 다음에 홀로 쓴다(#94). 이 단계의
# 어휘는 _SENTIMENT_DICT / _CATEGORY_KEYWORDS 에 넣지 않는다 — 넣으면 명사·표면 사전 단계의
# 결과까지 바뀐다. 어휘는 대상 사례 밖의 ANALYZED 리뷰에서 평점과 극성이 일치하는지 확인한 것만
# 넣었다 (PR #118 본문의 case 분석).
# ----------------------------------------------------------------

# Okt 가 르-불규칙 활용의 어간을 잘못 복원하는 경우 ('빨라요' → 빨르다)
_STEM_ALIASES: Dict[str, str] = {"빨르": "빠르"}

# 사전 어간을 찾기 위해 떼어 보는 파생 접미사 ('편리하다' → 편리, '짜증나다' → 짜증)
_DERIVATIONAL_SUFFIXES: Tuple[str, ...] = ("하", "나", "스럽")

# '안' + 기능동사 = 앱이 동작하지 않는다는 신고. {Okt 어간(다 제거): 키워드 어간}
_NEGATED_FUNCTION_VERBS: Dict[str, str] = {
    "되": "되", "돼": "되", "열리": "열리", "켜지": "켜지", "켜": "켜지",
    "넘어가": "넘어가", "뜨": "뜨", "들어가": "들어가",
}

# 장형 부정('귀찮지 않아요')으로 보는 용언 표면형 어미. Okt 는 보조사·조사를 용언 토큰에
# 붙여 낸다('귀찮지가', '귀찮질', '귀찮지를').
_LONG_FORM_ENDINGS: Tuple[str, ...] = ("지", "진", "지는", "지도", "지가", "질", "지를")

# '않다' 가 바람·요청·목적·당위·반문·추측이면 지금 그렇다는 뜻이라 부정으로 보지 않는다
# ('느려지지 않게 해주세요', '않았으면', '않도록', '귀찮지 않나요', '않길', '않아야', '않습니까',
# '않는지', '않을텐데')
_NOT_A_DENIAL: Tuple[str, ...] = (
    "않게", "않도록", "않으면", "않았으면", "않을까", "않나",
    "않길", "않기를", "않아야", "않냐", "않은가", "않습니까", "않는지", "않을텐데",
)
# 그래도 부정인 형태: 동시·이유('귀찮지 않으면서', '않길래', '않는지라'). 바람·의문 접두사('않길',
# '않는지')보다 먼저 본다.
_DENIAL_DESPITE: Tuple[str, ...] = ("않으면서", "않길래", "않는지라")
# '않게/않도록' 뒤가 결과('않게 됐어요', '않도록 바뀌었어요')면 부정이다. Okt 어간(돼다, 되어다)은
# 일정하지 않아 표면형으로 본다. 그 결과가 바람·조건·의문('됐으면', '되길', '돼야', '되나요',
# '될까요')이면 아직 이뤄지지 않은 것이라 부정이 아니다.
_RESULT_VERB_PREFIXES: Tuple[str, ...] = ("되", "돼", "됐", "바뀌", "바뀐", "바꼈")
_UNREALIZED_MARKERS: Tuple[str, ...] = ("면", "길", "기를", "야", "나", "까")

# 용언 단계 전용 감성 어간 {어간: (기본점수, 카테고리)}. 사전 어간과 같이 부정 반전 대상이다.
_PREDICATE_LEXICON: Dict[str, Tuple[float, Optional[CategoryType]]] = {
    "귀찮": (0.20, CategoryType.USABILITY),
}

# 극성을 키워드 자체가 담고 있는 구문 키워드 {키워드: (기본점수, 카테고리)}.
# 부정어가 이미 키워드에 들어 있으므로 문맥 부정 반전을 적용하지 않는다
# (적용하면 '안 돼요' 의 '안' 때문에 0.10 이 0.90 으로 뒤집힌다).
_PHRASE_KEYWORDS: Dict[str, Tuple[float, Optional[CategoryType]]] = {
    **{
        f"안{stem}": (0.10, CategoryType.STABILITY)
        for stem in set(_NEGATED_FUNCTION_VERBS.values())
    },
    "못쓰": (0.15, None),
    "잘쓰": (0.80, None),
}

# '잘 쓰고 있어요' 류. Okt 가 '잘' 을 '자다' 로 분석해 형태소로는 잡히지 않는다.
# 구문 키워드는 부정 반전을 하지 않으므로 불만 리뷰의 도입부(과거형·대조형)와 부정형은 여기서 걸러야
# 한다. 명사가 있는 리뷰에도 쓰인다 (#117).
# - '쓰고 있' 갈래는 제외 목록이다: 과거형·대조형('있었는데 / 있던 / 있지만 / 있긴 한데 …')과
#   부정형('있지는 않', '있진 않', '있지 못', '있질 않', '있지를 않'). 부정형의 '-지' 꼴은
#   _LONG_FORM_ENDINGS 와 같다.
# - '사용 중' 갈래는 허용 목록이다: 현재형 종결('중이에요', '중입니다', '중이고', '중임')과 문장 끝만
#   받는다. '중' 뒤에는 부정('중이지 않', '중은 아니'), 대조('중인데', '중이지만'), 도입부('중에 갑자기',
#   '중일 때')가 띄어쓰기를 섞어 오므로 제외 목록으로는 닫히지 않았다 (PR #136 리뷰).
_SATISFIED_USAGE_RE = re.compile(
    r"잘\s?(?:쓰|사용하)고\s?있"
    r"(?!었|던|는데|다가|지만|으나|긴|기는|(?:지[는도가를]?|질|진)\s?(?:않|못))"
    r"|잘\s?사용\s?중(?:\s?(?:이에요|이예요|입니다(?!만)|이고|임(?!에))|\s*(?:[.!~]|$))"
)

# 분석 제외 판정용. 클렌징이 넣는 마스킹 토큰([PROFANITY], [EMAIL] 등)은 한글 판정에서 뺀다.
_HANGUL_RE = re.compile(r"[가-힣ㄱ-ㅎㅏ-ㅣ]")
_PLACEHOLDER_RE = re.compile(r"\[[A-Z_]+\]")
_LETTER_RE = re.compile(r"[^\W\d_]")


def _skip_reason_before_extraction(text: Optional[str]) -> Optional[str]:
    """추출 전에 판정할 수 있는 분석 제외 사유. 없으면 None."""
    if not text or not text.strip():
        return SKIP_EMPTY
    body = _PLACEHOLDER_RE.sub("", text)
    if _LETTER_RE.search(body) and not _HANGUL_RE.search(body):
        return SKIP_NON_KOREAN
    return None


class _SpanMisalignment(ValueError):
    """용언 단계가 Okt 토큰을 원문 위치에 맞추지 못했다. 같은 입력은 다시 돌려도 맞지 않는다."""


class _Extraction(NamedTuple):
    """키워드 추출 결과.

    negated: 용언 단계 키워드(명사 뒤에 덧붙인 것 포함)의 부정 여부. Okt 토큰 인접성으로 정한다.
        여기 없는 키워드(명사·표면 사전 단계)는 기존 문맥 창 규칙(_has_negation)을 쓴다. 용언
        단계가 돌지 않았으면 None 이다.
    noun_step_failed: Okt.nouns 가 예외로 실패했는지. 그 상태에서 0건이면 분석 제외로
        확정할 수 없다.
    """

    keywords: List[Tuple[str, int, int]]
    negated: Optional[Dict[str, bool]] = None
    noun_step_failed: bool = False


def _lemma_candidates(stem: str) -> List[str]:
    """Okt 어간('편리하다')을 사전 키 후보(['편리하', '편리'])로 바꾼다."""
    base = stem[:-1] if stem.endswith("다") else stem
    base = _STEM_ALIASES.get(base, base)
    candidates = [base]
    for suffix in _DERIVATIONAL_SUFFIXES:
        if base.endswith(suffix) and len(base) > len(suffix):
            candidates.append(base[: -len(suffix)])
    return candidates


def _long_form_denies(
    surface: List[Tuple[str, str]], stems: List[Tuple[str, str]], i: int
) -> bool:
    """i 번째 감성 용언 뒤의 장형 부정('귀찮지 않아요', '귀찮지 못해요')이 지금 상태를 부정하는지.

    용언이 '-지' 꼴일 때만 본다('느려서 못 하겠어요' 의 못 하다는 그 용언의 부정이 아니다).
    """
    if not surface[i][0].endswith(_LONG_FORM_ENDINGS):
        return False
    next_stems = [s for s, _ in stems[i + 1:i + 3]]
    if next_stems == ["못", "하다"]:
        return True
    if next_stems[:1] != ["않다"]:
        return False
    auxiliary = surface[i + 1][0]
    following = surface[i + 2][0] if i + 2 < len(surface) else ""
    if auxiliary.startswith(_DENIAL_DESPITE):
        return True
    # '않나 봐요', '않은가 봐요' 는 추측이지만 지금 그렇지 않다는 뜻이다 ('않나요' 반문과 구별)
    if auxiliary in ("않나", "않은가") and i + 2 < len(stems) and stems[i + 2][0] == "보다":
        return True
    # '귀찮지 않아요?' 는 반문이고, '않을 텐데' 는 추측이다 (Okt 는 '않을' 과 '텐데' 를 나눈다)
    if following.startswith("?") or (auxiliary == "않을" and following.startswith("텐데")):
        return False
    if auxiliary.startswith(("않게", "않도록")):
        # '않게 됐어요?' 처럼 결과에 반문이 붙으면 아직 이뤄지지 않은 것이다
        asked = i + 3 < len(surface) and surface[i + 3][0].startswith("?")
        return (
            following.startswith(_RESULT_VERB_PREFIXES)
            and not any(marker in following for marker in _UNREALIZED_MARKERS)
            and not asked
        )
    return not auxiliary.startswith(_NOT_A_DENIAL)


class GoldABSAAnalyzer:
    """reviews_preprocessed → review_aspects 적재 (Gold Layer).

    Orchestrator 단일 건 처리와 standalone 배치 처리 모두 지원.
    """

    def __init__(self, config_path: Optional[str] = None):
        self.logger = get_logger(__name__)
        self.db_connector = DatabaseConnector(config_path or "config/crawler_config.yml")
        self._okt = self._init_okt()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def process(self, session, review_id: UUID) -> bool:
        """단일 review_id에 대해 ABSA 수행 후 DB 적재.

        Orchestrator에서 호출. 세션 관리는 호출자 책임.

        Returns:
            True: 성공(신규 적재 또는 이미 존재)
            False: 실패

        Raises:
            AnalysisSkipped: 규칙 기반으로 분석할 수 없는 리뷰(빈 텍스트, 한글 없음,
                aspect 없음). 호출자가 종결 상태 SKIPPED 로 기록한다. aspect 가 없는
                리뷰는 ANALYZED 로 두지 않는다 (orphan 무결성, #84).
        """
        try:
            if self._is_already_analyzed(session, review_id):
                return True

            preprocessed = session.get(ReviewPreprocessed, review_id)
            if preprocessed is None:
                self.logger.warning(f"[{review_id}] No preprocessed record")
                return False
            skip_reason = _skip_reason_before_extraction(preprocessed.refined_text)
            if skip_reason is not None:
                raise AnalysisSkipped(skip_reason)

            try:
                with session.begin_nested():
                    extraction = self._extract(preprocessed.refined_text)
                    aspects = self._analyze(
                        session, review_id, preprocessed.refined_text, extraction
                    )
                    if not aspects:
                        if self._okt is None or extraction.noun_step_failed:
                            # 형태소 분석을 끝까지 돌리지 못한 채 0건이면 확정할 수 없다.
                            # 종결(SKIPPED) 대신 재시도 가능한 실패로 남긴다.
                            self.logger.warning(
                                f"[{review_id}] No ABSA aspects extracted without a "
                                "complete Okt analysis"
                            )
                            return False
                        raise AnalysisSkipped(SKIP_NO_ASPECT)
                    session.add_all(aspects)
                    rmi = session.get(ReviewMasterIndex, review_id)
                    if rmi is not None:
                        rmi.processing_status = ProcessingStatusType.ANALYZED
            except IntegrityError:
                # 다른 워커가 먼저 삽입 완료 — savepoint는 이미 자동 롤백됨
                # (review_aspects에 unique constraint 추가 시 활성화)
                self.logger.info(f"[{review_id}] Duplicate insert detected — already processed")
                return True

            return True
        except AnalysisSkipped:
            raise
        except Exception:
            self.logger.exception(f"[{review_id}] ABSA analysis failed")
            return False

    def process_batch(self, batch_size: int = 100, limit: Optional[int] = None) -> int:
        """CLEANED 상태이면서 review_aspects 미생성 리뷰를 배치 처리.

        Returns:
            성공적으로 처리된 리뷰 수
        """
        session = self.db_connector.get_session()
        try:
            review_ids = self._fetch_pending_review_ids(session, limit)
            if not review_ids:
                self.logger.info("No reviews pending ABSA")
                return 0

            self.logger.info(f"Running ABSA for {len(review_ids)} reviews")
            success_count = 0
            skipped_count = 0

            for i in range(0, len(review_ids), batch_size):
                chunk = review_ids[i:i + batch_size]
                for review_id in chunk:
                    try:
                        ok = self.process(session, review_id)
                    except AnalysisSkipped as skip:
                        self._mark_skipped(session, review_id, skip)
                        skipped_count += 1
                        continue
                    if ok:
                        success_count += 1
                    else:
                        self.logger.warning(f"[{review_id}] ABSA failed — skipping")

                session.commit()
                self.logger.info(
                    f"Progress: {min(i + batch_size, len(review_ids))}/{len(review_ids)}"
                )

            self.logger.info(
                f"ABSA complete: {success_count}/{len(review_ids)} succeeded, "
                f"{skipped_count} skipped"
            )
            return success_count

        except Exception:
            session.rollback()
            self.logger.exception("Batch ABSA failed")
            raise
        finally:
            session.close()

    # ------------------------------------------------------------------
    # Analysis core
    # ------------------------------------------------------------------

    def _analyze(
        self, session, review_id: UUID, text: str, extraction: Optional[_Extraction] = None
    ) -> List[ReviewAspect]:
        """텍스트에서 aspect 목록을 추출하여 ReviewAspect 리스트 반환."""
        if extraction is None:
            extraction = self._extract(text)
        if not extraction.keywords:
            return []

        aspects: List[ReviewAspect] = []
        for keyword, kw_start, kw_end in extraction.keywords:
            context = self._local_context(text, kw_start)
            phrase = _PHRASE_KEYWORDS.get(keyword)
            # 구문 키워드는 극성을 이미 담고 있다. 용언 단계 키워드(명사 뒤에 덧붙인 것 포함)는
            # Okt 토큰 인접성으로 정한 부정을 쓴다 (문맥 창은 '안 열리고 느려요' 의 '안' 을 느리 에도
            # 적용한다). 명사·표면 사전 단계 키워드는 기존 문맥 창 규칙 그대로다.
            from_predicate_step = extraction.negated is not None and keyword in extraction.negated
            if phrase is not None:
                has_negation = False
            elif from_predicate_step:
                has_negation = extraction.negated[keyword]
            else:
                has_negation = self._has_negation(context, keyword=keyword)
            adv_weight = self._get_adv_weight(context)

            lexicon = phrase or _PREDICATE_LEXICON.get(keyword)
            s_base = lexicon[0] if lexicon else _SENTIMENT_DICT.get(keyword, 0.5)
            if (
                keyword in _FEATURE_NAME_PREFIXES
                and not from_predicate_step
                and not text.startswith(_PREDICATE_ENDING_SYLLABLES, kw_end)
            ):
                s_base = 0.5  # '간편인증' 같은 기능 이름
            # 부사는 중립(0.5)에서 멀어진 정도를 키우거나 줄인다. 점수에 곱하면 부정 점수가 중립 쪽으로
            # 올라가고('너무 느려요' 0.24 > '느려요' 0.20) 중립 키워드가 극성을 얻었다 (#117).
            s_final = 0.5 + (s_base - 0.5) * adv_weight
            if has_negation:
                s_final = 1.0 - s_final
            s_final = max(0.0, min(1.0, s_final))  # clamp

            category = self._map_category(session, review_id, keyword)

            aspects.append(ReviewAspect(
                review_id=review_id,
                keyword=keyword,
                sentiment_score=round(s_final, 4),
                category=category.value if category else None,
            ))

        return aspects

    def _extract_keywords(self, text: str) -> List[str]:
        """KoNLPy Okt로 명사 추출. unavailable 시 규칙 기반 fallback."""
        return [kw for kw, _, _ in self._extract_keywords_with_spans(text)]

    def _extract_keywords_with_spans(self, text: str) -> List[Tuple[str, int, int]]:
        """키워드와 문자 단위 span (start, end)을 함께 반환."""
        return self._extract(text).keywords

    def _extract(self, text: str) -> _Extraction:
        """명사 단계 + 용언 단계. 명사가 0건일 때만 표면 사전 → 용언 단계 순으로 간다."""
        noun_step_failed = False
        noun_keywords: List[Tuple[str, int, int]] = []
        if self._okt:
            try:
                nouns = self._okt.nouns(text)
                # 감성/카테고리 사전에 있는 단어 우선, 나머지 2글자 이상 명사 보완
                in_dict = [n for n in nouns if n in _SENTIMENT_DICT or n in _KEYWORD_TO_CATEGORY]
                in_dict_set = set(in_dict)
                others = [n for n in nouns if len(n) >= 2 and n not in in_dict_set]
                filtered = list(dict.fromkeys(in_dict + others))[:20]
                for noun in filtered:
                    idx = text.find(noun)
                    if idx != -1:
                        noun_keywords.append((noun, idx, idx + len(noun)))
                if not noun_keywords:
                    self.logger.debug("Okt returned no usable keywords — fallback to dict match")
            except Exception as e:
                self.logger.warning(f"Okt.nouns failed: {e} — fallback to dict match")
                noun_step_failed = True

        if noun_keywords:
            return self._append_predicate_keywords(text, noun_keywords)

        dict_matches = self._dict_match_keywords_with_spans(text)
        if dict_matches:
            return _Extraction(dict_matches, noun_step_failed=noun_step_failed)
        if noun_step_failed or not self._okt:
            # 정상이면 명사 키워드가 나왔을 리뷰일 수 있다. 용언 단계 키워드만으로 결과를 굳히지 않고
            # 0건으로 돌려 재시도 가능한 실패로 남긴다 (Okt 가 없을 때도 같다).
            return _Extraction([], noun_step_failed=noun_step_failed)
        keywords, negated = self._extract_predicate_keywords_with_spans(text)
        return _Extraction(keywords, negated, noun_step_failed)

    def _append_predicate_keywords(
        self, text: str, noun_keywords: List[Tuple[str, int, int]]
    ) -> _Extraction:
        """명사 키워드 뒤에 용언 단계 키워드를 덧붙인다 (#117).

        명사는 무엇에 대한 리뷰인지를, 용언은 어떻게 느꼈는지를 담는다. '로그인이 안돼요' 의 감성은
        명사 [로그인] 이 아니라 용언 [안되] 에 있다. 명사로 이미 잡힌 키워드는 다시 넣지 않는다.
        용언 토큰의 위치를 원문에 맞추지 못하면(_SpanMisalignment) 명사 결과만 쓴다. 그 결과는 이
        단계를 넣기 전과 같고, 같은 입력은 다시 돌려도 맞춰지지 않는다. 다른 Okt 오류는 잡지 않는다.
        """
        try:
            predicate, negated = self._extract_predicate_keywords_with_spans(text)
        except _SpanMisalignment as e:
            self.logger.warning(f"Predicate step skipped: {e} — keeping noun keywords only")
            return _Extraction(noun_keywords)
        seen = {keyword for keyword, _, _ in noun_keywords}
        extra = [item for item in predicate if item[0] not in seen]
        return _Extraction(noun_keywords + extra, {keyword: negated[keyword] for keyword, _, _ in extra})

    def _extract_predicate_keywords_with_spans(
        self, text: str
    ) -> Tuple[List[Tuple[str, int, int]], Dict[str, bool]]:
        """용언·구문 키워드를 찾는다 (#94). 명사 키워드 뒤에 덧붙이거나(#117), 명사와 표면 사전이
        모두 놓친 구어체 리뷰에서 홀로 쓴다.

        Okt ``pos(stem=True)`` 의 어간을 사전과 맞추고('빨라요' → 빠르, '너무조아요' → 좋),
        '안'/'못' 바로 뒤의 기능동사를 부정 구문 키워드로 묶는다('안열리는데' → 안열리).
        감성 용언의 부정은 바로 앞 토큰이 '안'/'못' 인지('안빨라요', '안 느려요'), 바로 뒤가
        장형 부정 '않다' 또는 '못'+'하다' 인지('귀찮지 않아요', '느려지진 않네요')로 정한다.
        Okt 오류는 잡지 않는다. 홀로 쓸 때 빈 결과는 분석 제외(종결)로 이어지므로, 일시적
        오류가 재시도 가능한 실패로 남아야 한다.

        Raises:
            _SpanMisalignment: Okt 토큰을 원문 위치에 맞추지 못했을 때.

        Returns:
            (키워드·span 목록, 키워드별 부정 여부)
        """
        found: List[Tuple[str, int, int]] = []
        negated: Dict[str, bool] = {}

        def add(keyword: str, start: int, end: int, is_negated: bool = False) -> None:
            if keyword not in negated:
                negated[keyword] = is_negated
                found.append((keyword, start, end))

        usage = _SATISFIED_USAGE_RE.search(text)
        if usage:
            add("잘쓰", usage.start(), usage.end())

        if not self._okt:
            return found, negated

        surface = self._okt.pos(text)
        stems = self._okt.pos(text, stem=True)
        if len(surface) != len(stems):
            raise _SpanMisalignment("Okt surface/stem token counts differ — spans would misalign")
        offsets: List[int] = []
        cursor = 0
        for token, _ in surface:
            idx = text.find(token, cursor)
            if idx == -1:
                raise _SpanMisalignment(
                    f"Okt token {token!r} not found in text — spans would misalign"
                )
            offsets.append(idx)
            cursor = idx + len(token)

        i = 0
        negate_next = False  # 바로 앞 토큰이 감성 용언을 꾸미는 '안'/'못' 이었는지
        while i < len(stems):
            stem, tag = stems[i]
            start, end = offsets[i], offsets[i] + len(surface[i][0])
            keyword: Optional[str] = None
            is_negated, negate_next = negate_next, False
            if stem == "안되다":
                keyword = "안되"
            elif (
                stem in ("안", "못")
                and tag in ("VerbPrefix", "Noun")
                and i + 1 < len(stems)
                and stems[i + 1][1] in ("Verb", "Adjective")
            ):
                verb = _lemma_candidates(stems[i + 1][0])[0]
                if stem == "안" and verb in _NEGATED_FUNCTION_VERBS:
                    keyword = f"안{_NEGATED_FUNCTION_VERBS[verb]}"
                elif stem == "못" and verb == "쓰":
                    keyword = "못쓰"
                if keyword:
                    end = offsets[i + 1] + len(surface[i + 1][0])
                    i += 1
                else:
                    negate_next = True
            elif tag in ("Verb", "Adjective"):
                keyword = next(
                    (
                        c for c in _lemma_candidates(stem)
                        if c in _SENTIMENT_DICT or c in _PREDICATE_LEXICON
                    ),
                    None,
                )
                # 장형 부정: Okt 는 '-지는/-진/-지도' 를 용언에 붙이고 '않다' 를 다음 토큰으로 낸다
                if keyword and _long_form_denies(surface, stems, i):
                    is_negated = not is_negated
            if keyword:
                add(keyword, start, end, is_negated and keyword not in _PHRASE_KEYWORDS)
            i += 1
        return found[:20], negated

    def _dict_match_keywords_with_spans(self, text: str) -> List[Tuple[str, int, int]]:
        """사전 키워드를 왼쪽부터, 같은 위치에서는 가장 긴 것부터 겹치지 않게 찾는다.

        긴 키워드가 그 안의 짧은 키워드를 막고('불안정한' 의 안정, '불친절' 의 친절), 먼저 시작한
        키워드가 뒤에서 겹치는 키워드를 막는다('불편하네' 의 편하, '간편하고' 의 편하). 예전에는
        길이로만 정렬해 같은 길이의 겹침을 집합 순회 순서에 맡겼고, 그 순서는 해시 시드마다 달라
        같은 리뷰가 실행마다 '불편' 0.2 또는 '편하' 0.8 이 됐다 (#117). 키워드마다 첫 출현
        하나만 기록하고 20개에서 멈춘다.
        """
        found: List[Tuple[str, int, int]] = []
        seen: set = set()
        i = 0
        while i < len(text) and len(found) < 20:
            match = next(
                (
                    text[i:i + length]
                    for length in range(_SURFACE_MAX_LEN, 0, -1)
                    if text[i:i + length] in _SURFACE_KEYWORDS
                ),
                None,
            )
            if match is None:
                i += 1
                continue
            if match not in seen:
                seen.add(match)
                found.append((match, i, i + len(match)))
            i += len(match)
        return found

    def _local_context(self, text: str, kw_start: int) -> str:
        """키워드 위치 주변 ±_CONTEXT_WINDOW 토큰을 추출하여 반환.

        입력 text는 cleanse 파이프라인에서 공백이 정규화된 상태를 가정한다.
        키워드가 텍스트에 여러 번 출현할 경우 첫 번째 위치 기준으로 윈도우를 구성한다.
        (fallback 경로도 동일 동작 — 키워드당 하나의 span만 기록)
        """
        tokens = text.split()
        pos = 0
        kw_token_idx = -1
        for i, token in enumerate(tokens):
            if pos <= kw_start < pos + len(token):
                kw_token_idx = i
                break
            pos += len(token) + 1  # +1 for single space
        if kw_token_idx == -1:
            return text  # 위치 탐지 실패 시 전체 텍스트 fallback
        w_start = max(0, kw_token_idx - _CONTEXT_WINDOW)
        w_end = min(len(tokens), kw_token_idx + _CONTEXT_WINDOW + 1)
        return " ".join(tokens[w_start:w_end])

    def _has_negation(self, text: str, keyword: Optional[str] = None) -> bool:
        """텍스트에 부정어 포함 여부."""
        tokens = text.split()
        for token in tokens:
            if token in _NEGATION_WORDS:
                return True
            if keyword and any(
                token.startswith(f"{prefix}{keyword}")
                for prefix in _COMPACT_NEGATION_PREFIXES
            ):
                return True
        return False

    def _get_adv_weight(self, text: str) -> float:
        """텍스트에서 가장 강한 부사 가중치 반환. 없으면 1.0."""
        weight = 1.0
        for adv, w in _ADV_WEIGHTS.items():
            if adv in text:
                # 강도를 높이는 방향으로 가장 큰 편차를 선택
                if abs(w - 1.0) > abs(weight - 1.0):
                    weight = w
        return weight

    def _map_category(
        self, session, review_id: UUID, keyword: str
    ) -> Optional[CategoryType]:
        """키워드 → CategoryType 매핑 (1차: 규칙, 2차: 벡터 유사도)."""
        # 1차: 규칙 기반
        lexicon = _PHRASE_KEYWORDS.get(keyword) or _PREDICATE_LEXICON.get(keyword)
        if lexicon and lexicon[1] is not None:
            return lexicon[1]
        for cat, keywords in _CATEGORY_KEYWORDS.items():
            if any(keyword.startswith(k) or k.startswith(keyword) for k in keywords):
                return cat

        # 2차: 벡터 유사도 (review_embeddings가 있을 때만)
        return self._map_category_by_vector(session, review_id)

    def _map_category_by_vector(
        self, session, review_id: UUID
    ) -> Optional[CategoryType]:
        """pgvector 코사인 유사도로 카테고리 매핑.

        review_embeddings 벡터와 사전 정의된 앵커 벡터를 비교.
        유사도 < 0.8이거나 임베딩 없으면 None 반환.
        """
        from src.models.review_embedding import ReviewEmbedding

        embedding = session.get(ReviewEmbedding, review_id)
        if embedding is None or embedding.vector is None:
            return None

        try:
            review_vec = list(embedding.vector)
            best_cat: Optional[CategoryType] = None
            best_sim = 0.0

            for cat, anchor in _ANCHOR_VECTORS.items():
                sim = _cosine_similarity(review_vec, anchor)
                if sim > best_sim:
                    best_sim = sim
                    best_cat = cat

            return best_cat if best_sim >= 0.8 else None
        except Exception as e:
            self.logger.warning(f"Vector category mapping failed: {e}")
            return None

    # ------------------------------------------------------------------
    # DB helpers
    # ------------------------------------------------------------------

    def _mark_skipped(self, session, review_id: UUID, skip: AnalysisSkipped) -> None:
        """standalone 배치에서 분석 제외 리뷰를 종결 상태로 기록한다 (retry_count 유지)."""
        self.logger.info(f"[{review_id}] ABSA skipped: {skip.error_message}")
        rmi = session.get(ReviewMasterIndex, review_id)
        if rmi is not None:
            rmi.processing_status = ProcessingStatusType.SKIPPED
            rmi.error_message = skip.error_message

    def _is_already_analyzed(self, session, review_id: UUID) -> bool:
        """review_aspects에 해당 review_id가 이미 존재하는지 확인."""
        return (
            session.query(ReviewAspect.aspect_id)
            .filter(ReviewAspect.review_id == review_id)
            .first()
        ) is not None

    def _fetch_pending_review_ids(
        self, session, limit: Optional[int]
    ) -> List[UUID]:
        """ABSA 미처리 review_id 조회 (CLEANED 상태 기준)."""
        from sqlalchemy import not_, exists

        query = (
            session.query(ReviewPreprocessed.review_id)
            .join(
                ReviewMasterIndex,
                ReviewMasterIndex.review_id == ReviewPreprocessed.review_id,
            )
            .filter(ReviewMasterIndex.processing_status == ProcessingStatusType.CLEANED)
            .filter(
                not_(
                    exists().where(
                        ReviewAspect.review_id == ReviewPreprocessed.review_id
                    )
                )
            )
        )
        if limit is not None:
            query = query.limit(limit)
        return [row.review_id for row in query.all()]

    # ------------------------------------------------------------------
    # Init helpers
    # ------------------------------------------------------------------

    def _init_okt(self):
        if not KONLPY_AVAILABLE:
            self.logger.warning(
                "konlpy not available — keyword extraction will use dict-match fallback"
            )
            return None
        try:
            return Okt()
        except Exception as e:
            self.logger.warning(f"Okt init failed: {e} — using dict-match fallback")
            return None


# ----------------------------------------------------------------
# 카테고리 앵커 벡터 (1536-dim, text-embedding-3-small 기준)
# 런타임에 OpenAI API로 생성하는 대신, 대표 문장의 평균 벡터를
# 미리 계산하여 상수로 저장. 여기서는 uniform placeholder 사용.
# 실제 운영 시 scripts/generate_anchor_vectors.py로 생성 후 교체.
# ----------------------------------------------------------------
def _make_placeholder_anchor(seed: int, dim: int = 1536) -> List[float]:
    """테스트용 단위 벡터 생성 (실제 임베딩으로 교체 필요)."""
    import hashlib
    h = int(hashlib.md5(str(seed).encode()).hexdigest(), 16)
    vec = [(((h >> i) & 0xFF) / 255.0 - 0.5) for i in range(dim)]
    norm = math.sqrt(sum(v * v for v in vec)) or 1.0
    return [v / norm for v in vec]


_ANCHOR_VECTORS: Dict[CategoryType, List[float]] = {
    CategoryType.USABILITY:        _make_placeholder_anchor(1),
    CategoryType.STABILITY:        _make_placeholder_anchor(2),
    CategoryType.DESIGN:           _make_placeholder_anchor(3),
    CategoryType.CUSTOMER_SUPPORT: _make_placeholder_anchor(4),
    CategoryType.SPEED:            _make_placeholder_anchor(5),
}


def _cosine_similarity(a: List[float], b: List[float]) -> float:
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    norm_a = math.sqrt(sum(x * x for x in a)) or 1.0
    norm_b = math.sqrt(sum(x * x for x in b)) or 1.0
    return dot / (norm_a * norm_b)
