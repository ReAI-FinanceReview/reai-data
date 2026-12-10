"""Tests for GoldOrchestrator.

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_gold_orchestrator.py``.
"""

from datetime import UTC, date, datetime

import pytest


# ---------------------------------------------------------------------------
# SKIPPED 종결 상태 (issue #94) — 실제 DB · 실제 분석기
# ---------------------------------------------------------------------------
# 오케스트레이터는 자기 세션으로 커밋하므로 롤백 세션 픽스처를 쓸 수 없다. 다른 테스트와
# 겹치지 않는 과거 날짜에 커밋하고 finally 에서 지운다.

_SKIP_TARGET_DATE = date(2001, 2, 3)


def _seed_review(connection, *, app_id, refined_text, status, retry_count, embed):
    from sqlalchemy import text
    from uuid6 import uuid7

    review_id = uuid7()
    connection.execute(
        text(
            "INSERT INTO review_master_index "
            "(review_id, app_id, platform_review_id, platform_type, review_created_at, "
            " processing_status, retry_count) "
            "VALUES (:review_id, :app_id, :prid, 'APPSTORE', :created_at, :status, :retry_count)"
        ),
        {
            "review_id": review_id,
            "app_id": app_id,
            "prid": f"orch-skip-{review_id}",
            "created_at": datetime(2001, 2, 3, 9, 30, tzinfo=UTC),
            "status": status,
            "retry_count": retry_count,
        },
    )
    connection.execute(
        text(
            "INSERT INTO reviews_preprocessed (review_id, platform_review_id, refined_text) "
            "VALUES (:review_id, :prid, :refined_text)"
        ),
        {"review_id": review_id, "prid": f"orch-skip-{review_id}", "refined_text": refined_text},
    )
    if embed:
        # 임베딩이 이미 있으면 생성기가 API 를 부르지 않는다
        connection.execute(
            text(
                "INSERT INTO review_embeddings (review_id, source_content_type, model_name, vector) "
                "VALUES (:review_id, 'preprocessed', 'text-embedding-3-small', :vector)"
            ),
            {"review_id": review_id, "vector": "[" + ",".join(["0.001"] * 1536) + "]"},
        )
    return review_id


def _cleanup_skip_probe(engine, app_id):
    from sqlalchemy import text

    with engine.begin() as connection:
        for table in (
            "review_action_analysis", "review_aspects", "review_embeddings", "reviews_preprocessed",
        ):
            connection.execute(
                text(
                    f"DELETE FROM {table} WHERE review_id IN "
                    "(SELECT review_id FROM review_master_index WHERE app_id = :app_id)"
                ),
                {"app_id": app_id},
            )
        connection.execute(
            text("DELETE FROM review_master_index WHERE app_id = :app_id"), {"app_id": app_id}
        )
        connection.execute(text("DELETE FROM apps WHERE app_id = :app_id"), {"app_id": app_id})


@pytest.mark.requires_db
def test_unanalyzable_reviews_become_terminal_skipped(
    test_db_engine, test_db_url, test_db_schema, monkeypatch
):
    from sqlalchemy import text
    from uuid6 import uuid7

    from src.gold.orchestrator import GoldOrchestrator

    monkeypatch.setenv("DATABASE_URL", test_db_url)
    monkeypatch.setenv("OPENAI_API_KEY", "")
    app_id = uuid7()
    try:
        with test_db_engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
                    "VALUES (:app_id, :pid, 'APPSTORE', 'Orchestrator Skip Test App')"
                ),
                {"app_id": app_id, "pid": f"orch.skip.{app_id}"},
            )
            empty = _seed_review(
                connection, app_id=app_id, refined_text="", status="CLEANED",
                retry_count=0, embed=False,
            )
            # 이번 이슈의 실데이터 모양: FAILED 로 1회 재시도된 영문 리뷰
            english = _seed_review(
                connection, app_id=app_id,
                refined_text="My app stopped working after updating.",
                status="FAILED", retry_count=1, embed=True,
            )
            noise = _seed_review(
                connection, app_id=app_id, refined_text="ㅇㅇ", status="CLEANED",
                retry_count=0, embed=True,
            )

        orchestrator = GoldOrchestrator()
        first = orchestrator.run(target_date=_SKIP_TARGET_DATE)
        assert first == {"total": 3, "analyzed": 0, "skipped": 3, "failed": 0}

        with test_db_engine.connect() as connection:
            rows = {
                row.review_id: row
                for row in connection.execute(
                    text(
                        "SELECT review_id, processing_status, error_message, retry_count "
                        "FROM review_master_index WHERE app_id = :app_id"
                    ),
                    {"app_id": app_id},
                )
            }
            aspect_rows = connection.execute(
                text(
                    "SELECT COUNT(*) FROM review_aspects WHERE review_id IN "
                    "(SELECT review_id FROM review_master_index WHERE app_id = :app_id)"
                ),
                {"app_id": app_id},
            ).scalar_one()
        assert {rid: rows[rid].error_message for rid in rows} == {
            empty: "skip:empty",
            english: "skip:non_korean",
            noise: "skip:no_aspect",
        }
        assert {row.processing_status for row in rows.values()} == {"SKIPPED"}
        # 실패가 아니므로 retry_count 를 올리지 않는다
        assert {rid: rows[rid].retry_count for rid in rows} == {empty: 0, english: 1, noise: 0}
        assert aspect_rows == 0

        # 종결 상태라 다시 집어 가지 않는다
        assert orchestrator.run(target_date=_SKIP_TARGET_DATE)["total"] == 0
    finally:
        _cleanup_skip_probe(test_db_engine, app_id)


@pytest.mark.requires_db
@pytest.mark.parametrize(
    ("reviews", "expected_status"),
    [
        # (refined_text, 임베딩을 미리 넣을지, 기대 리뷰 상태)
        # 분석 제외 리뷰만 있는 날: 0건 분석이어도 단계 실패가 아니다
        ((("", False, "SKIPPED"),), "success"),
        # 빈 텍스트는 API 없이도 SKIPPED 가 된다. 그것으로 실패를 덮으면 안 된다
        ((("", False, "SKIPPED"), ("로그인이 안돼요", False, "FAILED")), "failed"),
        ((("로그인이 안돼요", False, "FAILED"),), "failed"),
        # 부분 실패: 하나라도 분석되면 #94 이전처럼 단계는 성공이다
        ((("로그인이 안돼요", True, "ANALYZED"), ("결제가 느려요", False, "FAILED")), "success"),
    ],
)
def test_run_gold_fails_only_when_nothing_was_analyzed_and_something_failed(
    test_db_engine, test_db_url, test_db_schema, monkeypatch, reviews, expected_status
):
    """임베딩이 없는 한국어 리뷰는 API 키가 없으면 FAILED 가 된다 (장애 재현).

    임베딩을 미리 넣은 한국어 리뷰는 API 없이 분석까지 끝난다.
    """
    from sqlalchemy import text
    from uuid6 import uuid7

    from src.pipeline.steps import run_gold

    monkeypatch.setenv("DATABASE_URL", test_db_url)
    # 빈 값으로 고정해 저장소 .env 가 실제 키를 채우지 못하게 한다 (load_dotenv 는 덮어쓰지 않음)
    monkeypatch.setenv("OPENAI_API_KEY", "")
    app_id = uuid7()
    try:
        with test_db_engine.begin() as connection:
            connection.execute(
                text(
                    "INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
                    "VALUES (:app_id, :pid, 'APPSTORE', 'Run Gold Skip Test App')"
                ),
                {"app_id": app_id, "pid": f"run.gold.skip.{app_id}"},
            )
            seeded = {
                _seed_review(
                    connection, app_id=app_id, refined_text=refined_text, status="CLEANED",
                    retry_count=0, embed=embed,
                ): review_status
                for refined_text, embed, review_status in reviews
            }

        result = run_gold(target_date=_SKIP_TARGET_DATE.isoformat())

        assert result.status == expected_status, result.message
        with test_db_engine.connect() as connection:
            rows = connection.execute(
                text(
                    "SELECT review_id, processing_status::text FROM review_master_index "
                    "WHERE app_id = :app_id"
                ),
                {"app_id": app_id},
            ).all()
        assert {review_id: status for review_id, status in rows} == seeded
    finally:
        _cleanup_skip_probe(test_db_engine, app_id)
