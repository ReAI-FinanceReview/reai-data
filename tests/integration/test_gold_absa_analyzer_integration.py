"""Tests for GoldABSAAnalyzer against the real test database (Issue #38)

Coverage:
- Colloquial-predicate and sentiment-quality cases that go through the database
- process(): SKIPPED without aspects, analyzed outage reports, retryable noun-step failures
- process_batch(): standalone batch with DB, recording skipped reviews

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_gold_absa_analyzer.py``.
"""

import pytest
from uuid6 import uuid7

from src.gold.absa_analyzer import (
    GoldABSAAnalyzer,
)
from src.gold.skip import AnalysisSkipped
from src.models.enums import ProcessingStatusType
from src.models.review_aspects import ReviewAspect


# ─────────────────────────────────────────────
# H. 구어체 리뷰 용언 단계 (issue #94) — 실제 Okt
# ─────────────────────────────────────────────
# 아래 문장은 모두 실데이터에서 FAILED 로 남았던 리뷰다. 어휘는 실패 66건 밖의
# ANALYZED 리뷰에서 평점과 극성이 맞는지 확인한 것만 넣었다 (PR #118 본문의 case 분석).

@pytest.fixture(scope="module")
def okt_analyzer():
    from src.gold.absa_analyzer import KONLPY_AVAILABLE, Okt

    if not KONLPY_AVAILABLE:
        pytest.skip("konlpy is not installed")
    from src.utils.logger import get_logger

    analyzer = GoldABSAAnalyzer.__new__(GoldABSAAnalyzer)
    analyzer.logger = get_logger(__name__)
    analyzer.db_connector = None
    analyzer._okt = Okt()
    return analyzer


def _aspects_by_keyword(analyzer, session, text):
    # 임베딩이 없는 review_id 라 벡터 카테고리 폴백은 None 이 된다
    return {a.keyword: a for a in analyzer._analyze(session, uuid7(), text)}


class TestColloquialPredicateTier:
    @pytest.mark.parametrize(
        ("text", "keyword", "score", "category"),
        [
            # 부정 + 기능동사: 동작하지 않는다는 신고
            ("밥먹고 뭐하시나요? 앱이 안열리는데. 한심하네요.", "안열리", 0.10, "STABILITY"),
            ("안됨", "안되", 0.10, "STABILITY"),
            ("안됩니다", "안되", 0.10, "STABILITY"),
            ("안켜짐", "안켜지", 0.10, "STABILITY"),
            ("못쓰겠네", "못쓰", 0.15, None),
            # 감성 용언 활용형 → 사전 어간
            ("빨라요", "빠르", 0.80, "SPEED"),          # Okt 가 빨르다로 복원
            ("느려터졌음", "느리", 0.20, "SPEED"),
            ("귀찮아요 ㅠㅠ", "귀찮", 0.20, "USABILITY"),
            ("너무조아요", "좋", 0.86, None),           # 0.5 + 0.3 × 1.2 (너무)
            # 현재진행 사용 만족 구문
            ("잘 쓰고 있어요", "잘쓰", 0.80, None),
            ("잘쓰고있어요", "잘쓰", 0.80, None),
        ],
    )
    @pytest.mark.requires_db
    def test_rescues_previously_failed_reviews(
        self, test_db_session, okt_analyzer, text, keyword, score, category
    ):
        aspects = _aspects_by_keyword(okt_analyzer, test_db_session, text)
        assert keyword in aspects
        assert aspects[keyword].sentiment_score == pytest.approx(score, abs=1e-4)
        assert aspects[keyword].category == category

    @pytest.mark.requires_db
    def test_spaced_negation_is_not_flipped_back(self, test_db_session, okt_analyzer):
        """'안 돼요' 의 '안' 이 문맥 부정으로 다시 잡혀 0.90(긍정)이 되면 안 된다."""
        aspects = _aspects_by_keyword(okt_analyzer, test_db_session, "안 돼요")
        assert aspects["안되"].sentiment_score == pytest.approx(0.10, abs=1e-4)

    @pytest.mark.requires_db
    def test_surface_dictionary_keyword_keeps_window_negation(self, test_db_session, okt_analyzer):
        """표면 사전 단계 키워드는 기존 문맥 창 부정 규칙 그대로다: 안 좋아요 → 1 - 0.8."""
        aspects = _aspects_by_keyword(okt_analyzer, test_db_session, "안 좋아요")
        assert aspects["좋"].sentiment_score == pytest.approx(0.20, abs=1e-4)

    @pytest.mark.requires_db
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            # '안' 은 바로 뒤 용언만 부정한다. 문맥 창이면 느리·귀찮까지 뒤집혔다
            ("안 열리고 느려요", {"안열리": 0.10, "느리": 0.20}),
            ("안 켜지고 귀찮아요", {"안켜지": 0.10, "귀찮": 0.20}),
            # 붙여 쓴 부정: 토큰은 활용형(안빨라요)이고 키워드는 어간(빠르)이다
            ("안빨라요", {"빠르": 0.20}),
            ("안 빨라요", {"빠르": 0.20}),
            ("안쉬워요", {"쉽": 0.20}),
            ("안느려요", {"느리": 0.80}),
            ("안 귀찮아요", {"귀찮": 0.80}),
            # 장형 부정: Okt 는 '-지는/-진' 을 용언에 붙이고 '않다' 를 바로 다음 토큰으로 낸다
            ("귀찮지 않아요", {"귀찮": 0.80}),
            ("느려지지 않아요", {"느리": 0.80}),
            ("귀찮지는 않아요", {"귀찮": 0.80}),
            ("귀찮지 못해요", {"귀찮": 0.80}),         # 못 + 하다
            ("안 귀찮지 않아요", {"귀찮": 0.20}),      # 이중 부정은 상쇄된다
            # '-지' 꼴이 아니면 뒤의 못 하다·않다는 그 용언의 부정이 아니다
            ("느려서 못 하겠어요", {"느리": 0.20}),
            ("어려워서 못해요", {"어렵": 0.25}),
            ("느려서 않돼요", {"느리": 0.20}),          # '안돼요' 오타
            # 바람·요청·반문은 지금 그렇다는 뜻이다
            ("느려지지 않게 해주세요", {"느리": 0.20}),
            ("느려지지 않았으면", {"느리": 0.20}),
            ("귀찮지 않나요", {"귀찮": 0.20}),
            # Okt 가 조사를 용언 토큰에 붙인 장형 부정
            ("귀찮지가 않아요", {"귀찮": 0.80}),
            ("귀찮질 않아요", {"귀찮": 0.80}),
            ("느려지질 않네요", {"느리": 0.80}),
            ("귀찮지를 않아요", {"귀찮": 0.80}),
            # 동시·결과는 부정이다 (요청과 구별)
            ("귀찮지 않으면서", {"귀찮": 0.80}),
            ("귀찮지 않게 됐어요", {"귀찮": 0.80}),
            ("귀찮지 않게 되었어요", {"귀찮": 0.80}),
            ("느려지지 않도록 바뀌었어요", {"느리": 0.80}),
            # 결과가 바람·조건·의문이면 아직 그렇다는 뜻이다
            ("귀찮지 않게 됐으면 해요", {"귀찮": 0.20}),
            ("귀찮지 않게 되길 바랍니다", {"귀찮": 0.20}),
            ("귀찮지 않게 돼야 하는데", {"귀찮": 0.20}),
            ("귀찮지 않게 되나요", {"귀찮": 0.20}),
            ("느려지지 않도록 바뀌었으면", {"느리": 0.20}),
            # 바람·당위·반문·추측도 지금 그렇다는 뜻이다 (#117, PR #118 독립 검증에서 실측한 오판정).
            # '느리지' 는 표면 사전의 '느리' 에 걸려 용언 단계를 타지 않으므로 '느려지지' 로 쓴다
            ("귀찮지 않길", {"귀찮": 0.20}),
            ("귀찮지 않기를 바래요", {"귀찮": 0.20}),
            ("느려지지 않아야 해요", {"느리": 0.20}),
            ("느려지지 않냐", {"느리": 0.20}),
            ("귀찮지 않은가요", {"귀찮": 0.20}),
            ("귀찮지 않습니까", {"귀찮": 0.20}),
            ("귀찮지 않는지 모르겠어요", {"귀찮": 0.20}),
            ("느려지지 않을텐데", {"느리": 0.20}),
            ("느려지지 않을 텐데", {"느리": 0.20}),     # 표준 띄어쓰기: Okt 는 '않을' + '텐데'
            ("귀찮지 않아요?", {"귀찮": 0.20}),
            ("귀찮지 않게 됐어요?", {"귀찮": 0.20}),
            # 추측·이유는 지금 그렇지 않다는 뜻이다 ('않나요' 반문, '않길' 바람과 구별)
            ("귀찮지 않나 봐요", {"귀찮": 0.80}),
            ("귀찮지 않은가 봐요", {"귀찮": 0.80}),
            ("귀찮지 않길래 썼어요", {"귀찮": 0.80}),
            ("귀찮지 않는지라", {"귀찮": 0.80}),
        ],
    )
    def test_predicate_negation_follows_the_adjacent_token(
        self, test_db_session, okt_analyzer, text, expected
    ):
        aspects = _aspects_by_keyword(okt_analyzer, test_db_session, text)
        assert {k: round(a.sentiment_score, 4) for k, a in aspects.items()} == expected


class TestSentimentQualityFixes:
    @pytest.mark.requires_db
    @pytest.mark.parametrize(
        ("text", "expected"),
        [
            ("로그인이 안돼요", [("로그인", 0.5), ("안되", 0.10)]),
            # 덧붙인 용언 키워드는 인접 규칙을 쓴다: 문맥 창이면 '안' 이 느리 까지 뒤집었다
            ("화면이 안 열리고 느려요", [("화면", 0.5), ("안열리", 0.10), ("느리", 0.20)]),
            # 명사 키워드는 문맥 창 규칙 그대로다: 오류가 안 난다 → 긍정
            ("오류는 안 나고 빨라요", [("오류", 0.90), ("빠르", 0.80)]),
            ("오류가 많고 불편해요", [("오류", 0.10), ("불편", 0.20)]),
            # 명사로 이미 잡힌 키워드는 다시 넣지 않는다 (aspect 마트의 언급 수가 두 번 세어진다)
            ("불편 사항이 많고 너무 불편해요", [("불편", 0.14), ("사항", 0.5)]),
        ],
    )
    def test_predicate_keywords_follow_noun_keywords(
        self, test_db_session, okt_analyzer, text, expected
    ):
        aspects = okt_analyzer._analyze(test_db_session, uuid7(), text)
        assert [(a.keyword, round(a.sentiment_score, 4)) for a in aspects] == expected

    @pytest.mark.requires_db
    @pytest.mark.parametrize(
        ("text", "keyword", "score", "category"),
        [
            # 불친절 안의 친절을 긍정으로 잡지 않는다 (#84 의 안정/불안정 과 같은 유형)
            ("너무 불친절함", "불친절", 0.08, "CUSTOMER_SUPPORT"),
            ("상담원 불친절", "불친절", 0.15, "CUSTOMER_SUPPORT"),
            # 불만·요청 문맥이 대부분인 명사는 중립 키워드다
            ("업데이트 후 안돼요", "업데이트", 0.5, None),
            ("개선 좀 해주세요", "개선", 0.5, None),
            ("해결해주세요", "해결", 0.5, None),
            # 기능 이름 앞부분의 간편은 중립, 용언 어미가 붙으면 감성이다
            ("간편인증 생겨서 좋아요", "간편", 0.5, "USABILITY"),
            ("간편 비밀번호 입력하는데", "간편", 0.5, "USABILITY"),
            ("간편하고 좋아요", "간편", 0.85, "USABILITY"),
        ],
    )
    def test_dictionary_follows_star_ratings(
        self, test_db_session, okt_analyzer, text, keyword, score, category
    ):
        aspects = {a.keyword: a for a in okt_analyzer._analyze(test_db_session, uuid7(), text)}
        assert aspects[keyword].sentiment_score == pytest.approx(score, abs=1e-4)
        assert aspects[keyword].category == category
        assert "친절" not in aspects

    @pytest.mark.requires_db
    def test_intensifier_makes_a_complaint_more_negative(self, test_db_session, okt_analyzer):
        plain = _aspects_by_keyword(okt_analyzer, test_db_session, "느려요")
        strong = _aspects_by_keyword(okt_analyzer, test_db_session, "너무 느려요")
        assert plain["느리"].sentiment_score == pytest.approx(0.20, abs=1e-4)
        assert strong["느리"].sentiment_score == pytest.approx(0.14, abs=1e-4)


# ─────────────────────────────────────────────
# J. process() — 실제 DB (issue #94)
# ─────────────────────────────────────────────

def _seed_cleaned_review(session, refined_text):
    from sqlalchemy import text as sql

    app_id, review_id = uuid7(), uuid7()
    session.execute(
        sql(
            "INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
            "VALUES (:app_id, :platform_app_id, 'APPSTORE', 'ABSA Skip Test App')"
        ),
        {"app_id": app_id, "platform_app_id": f"absa.skip.{app_id}"},
    )
    session.execute(
        sql(
            "INSERT INTO review_master_index "
            "(review_id, app_id, platform_review_id, platform_type, processing_status, retry_count) "
            "VALUES (:review_id, :app_id, :platform_review_id, 'APPSTORE', 'CLEANED', 0)"
        ),
        {"review_id": review_id, "app_id": app_id, "platform_review_id": f"absa-skip-{review_id}"},
    )
    session.execute(
        sql(
            "INSERT INTO reviews_preprocessed (review_id, platform_review_id, refined_text) "
            "VALUES (:review_id, :platform_review_id, :refined_text)"
        ),
        {
            "review_id": review_id,
            "platform_review_id": f"absa-skip-{review_id}",
            "refined_text": refined_text,
        },
    )
    session.flush()
    return review_id


def _aspect_count(session, review_id):
    return session.query(ReviewAspect).filter(ReviewAspect.review_id == review_id).count()


@pytest.mark.requires_db
class TestProcessSkipWithDatabase:
    @pytest.mark.parametrize(
        ("refined_text", "error_message"),
        [
            ("", "skip:empty"),
            ("The app is not user friendly and is constantly crashing.", "skip:non_korean"),
            ("ㅇㅇ", "skip:no_aspect"),
            ("[PROFANITY]", "skip:no_aspect"),
        ],
    )
    def test_unanalyzable_review_raises_skip_without_aspects(
        self, test_db_session, okt_analyzer, refined_text, error_message
    ):
        review_id = _seed_cleaned_review(test_db_session, refined_text)
        with pytest.raises(AnalysisSkipped) as excinfo:
            okt_analyzer.process(test_db_session, review_id)
        assert excinfo.value.error_message == error_message
        # #84 orphan 무결성: aspect 없는 리뷰를 ANALYZED 로 두지 않는다
        assert _aspect_count(test_db_session, review_id) == 0
        from src.models.review_master_index import ReviewMasterIndex

        rmi = test_db_session.get(ReviewMasterIndex, review_id)
        assert rmi.processing_status == ProcessingStatusType.CLEANED

    def test_outage_report_from_issue_is_analyzed(self, test_db_session, okt_analyzer):
        review_id = _seed_cleaned_review(
            test_db_session, "밥먹고 뭐하시나요? 앱이 안열리는데. 한심하네요."
        )
        assert okt_analyzer.process(test_db_session, review_id) is True
        test_db_session.flush()
        aspect = (
            test_db_session.query(ReviewAspect)
            .filter(ReviewAspect.review_id == review_id)
            .one()
        )
        assert (aspect.keyword, aspect.category) == ("안열리", "STABILITY")
        assert aspect.sentiment_score == pytest.approx(0.10, abs=1e-4)

    @pytest.mark.parametrize(
        "refined_text",
        [
            "로그인",
            # 정상이면 [로그인, 안되] 가 나오는 리뷰. 명사 없이 용언 단계의 [안되] 만으로 굳히지 않는다
            "로그인 안돼요",
        ],
    )
    def test_noun_step_failure_stays_retryable(self, test_db_session, okt_analyzer, refined_text):
        """Okt.nouns 가 예외로 실패하고 표면 사전도 비면 종결 판정 없이 재시도 가능한 실패다."""
        from src.gold.absa_analyzer import Okt
        from src.utils.logger import get_logger

        class _NounsFailingOkt(Okt):
            # 결함 주입: 형태소 분석기는 실제 Okt 이고 nouns 호출만 실패시킨다
            def nouns(self, phrase):
                raise RuntimeError("injected Okt.nouns failure")

        analyzer = GoldABSAAnalyzer.__new__(GoldABSAAnalyzer)
        analyzer.logger = get_logger(__name__)
        analyzer.db_connector = None
        analyzer._okt = _NounsFailingOkt()
        review_id = _seed_cleaned_review(test_db_session, refined_text)

        assert analyzer.process(test_db_session, review_id) is False
        assert _aspect_count(test_db_session, review_id) == 0


@pytest.mark.requires_db
def test_process_batch_records_skipped_reviews(
    test_db_engine, test_db_url, test_db_schema, okt_analyzer, monkeypatch
):
    """standalone 배치(features 단계)도 분석 제외 리뷰를 SKIPPED 로 남기고 retry_count 를 유지한다."""
    from sqlalchemy import text as sql

    monkeypatch.setenv("DATABASE_URL", test_db_url)
    app_id = uuid7()
    seeded = {}
    try:
        with test_db_engine.begin() as connection:
            connection.execute(
                sql(
                    "INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
                    "VALUES (:app_id, :pid, 'APPSTORE', 'ABSA Batch Skip Test App')"
                ),
                {"app_id": app_id, "pid": f"absa.batch.skip.{app_id}"},
            )
            for refined_text, reason in (("", "skip:empty"), ("Not working at all", "skip:non_korean")):
                review_id = uuid7()
                prid = f"absa-batch-skip-{review_id}"
                connection.execute(
                    sql(
                        "INSERT INTO review_master_index (review_id, app_id, platform_review_id, "
                        "platform_type, processing_status, retry_count) "
                        "VALUES (:review_id, :app_id, :prid, 'APPSTORE', 'CLEANED', 1)"
                    ),
                    {"review_id": review_id, "app_id": app_id, "prid": prid},
                )
                connection.execute(
                    sql(
                        "INSERT INTO reviews_preprocessed (review_id, platform_review_id, refined_text) "
                        "VALUES (:review_id, :prid, :refined_text)"
                    ),
                    {"review_id": review_id, "prid": prid, "refined_text": refined_text},
                )
                seeded[review_id] = reason

        GoldABSAAnalyzer().process_batch(batch_size=10)

        with test_db_engine.connect() as connection:
            rows = connection.execute(
                sql(
                    "SELECT review_id, processing_status, error_message, retry_count "
                    "FROM review_master_index WHERE app_id = :app_id"
                ),
                {"app_id": app_id},
            ).all()
        assert {row.review_id: row.error_message for row in rows} == seeded
        assert {(row.processing_status, row.retry_count) for row in rows} == {("SKIPPED", 1)}
    finally:
        with test_db_engine.begin() as connection:
            connection.execute(
                sql(
                    "DELETE FROM reviews_preprocessed WHERE review_id IN "
                    "(SELECT review_id FROM review_master_index WHERE app_id = :app_id)"
                ),
                {"app_id": app_id},
            )
            connection.execute(
                sql("DELETE FROM review_master_index WHERE app_id = :app_id"), {"app_id": app_id}
            )
            connection.execute(sql("DELETE FROM apps WHERE app_id = :app_id"), {"app_id": app_id})
