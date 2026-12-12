"""Silver 백필: reviews_preprocessed 의 두 갈래 텍스트를 원문에서 다시 만든다 (재설계 S1).

대상은 ``model_input_text IS NULL OR silver_version IS DISTINCT FROM SILVER_VERSION`` 인 행이다.
리비전 20261215_0004 이전에 만든 행(세 열이 NULL)과, ``SILVER_VERSION`` 을 올린 뒤 이전 판
빌더로 만든 행이 모두 대상이다(계획 §4.6). 원문은 ``app_reviews.review_text`` 이고 같은
``review_id`` 로 잇는다(review_master_index 와 같은 UUID). 텍스트는 cleanse 와 같은 빌더
(``build_model_input_text``, ``build_display_text``)로 만든다. ``refined_text`` 는 건드리지 않는다.

dry-run 은 읽기 전용 트랜잭션에서 건수만 센다. apply 는 ``review_id`` 순서로 묶음마다 갱신하고
커밋한다. 갱신문도 대상 조건을 다시 걸므로 두 번째 apply 는 0 행을 바꾼다. 대상인데
``app_reviews`` 행이 없는 리뷰는 다시 만들 수 없으므로 세어서 보고하고 그대로 둔다.
"""

from __future__ import annotations

from dataclasses import dataclass
from uuid import UUID

from sqlalchemy import text

from src.processing.cleanse import (
    PROFANITY_PATH,
    SILVER_RUNBOOK,
    SILVER_SCHEMA_REVISION,
    SILVER_VERSION,
    build_display_text,
    build_model_input_text,
)
from src.utils.logger import get_logger
from src.utils.schema_guard import require_revision

logger = get_logger(__name__)

DEFAULT_BATCH_SIZE = 500

_TARGET = "(p.model_input_text IS NULL OR p.silver_version IS DISTINCT FROM :silver_version)"

_COUNT_SQL = text(
    "SELECT count(*) AS targets, "
    "count(*) FILTER (WHERE NOT EXISTS "
    "(SELECT 1 FROM app_reviews r WHERE r.review_id = p.review_id)) AS missing_raw "
    f"FROM reviews_preprocessed p WHERE {_TARGET}"
)

# 다음 묶음의 대상과 원문. app_reviews.review_id 에는 UNIQUE 가 없으므로 같은 id 가 여럿이면
# 가장 나중에 적재된 행(id 최대)을 쓴다. 원문이 없으면 review_text 가 NULL 이다.
_BATCH_SQL = text(
    "WITH batch AS ("
    f"  SELECT p.review_id FROM reviews_preprocessed p WHERE {_TARGET} AND p.review_id > :after"
    "  ORDER BY p.review_id LIMIT :limit"
    "), raw AS ("
    "  SELECT DISTINCT ON (r.review_id) r.review_id, r.review_text"
    "  FROM app_reviews r JOIN batch b ON b.review_id = r.review_id"
    "  ORDER BY r.review_id, r.id DESC"
    ") "
    "SELECT b.review_id, raw.review_text FROM batch b LEFT JOIN raw ON raw.review_id = b.review_id "
    "ORDER BY b.review_id"
)

_UPDATE_SQL = text(
    "UPDATE reviews_preprocessed AS p SET "
    "model_input_text = v.model_input_text, display_text = v.display_text, "
    "silver_version = :silver_version, updated_at = now() "
    "FROM unnest(CAST(:review_ids AS uuid[]), CAST(:model_input_texts AS text[]), "
    "CAST(:display_texts AS text[])) AS v(review_id, model_input_text, display_text) "
    f"WHERE p.review_id = v.review_id AND {_TARGET} "
    "RETURNING p.review_id"
)


@dataclass(frozen=True)
class SilverBackfillReport:
    apply: bool
    silver_version: str
    targets: int
    missing_raw: int
    updated: int

    @property
    def has_unfillable(self) -> bool:
        """대상 가운데 원문(app_reviews 행)이 없어 다시 만들 수 없는 행이 남았다."""
        return self.missing_raw > 0


def backfill_silver_text(
    db_connector,
    apply: bool,
    batch_size: int = DEFAULT_BATCH_SIZE,
    profanity_path: str = PROFANITY_PATH,
) -> SilverBackfillReport:
    """대상 행을 세고(dry-run), ``apply`` 면 원문에서 Silver 텍스트를 다시 만들어 쓴다."""
    if batch_size < 1:
        raise ValueError(f"batch_size must be at least 1, got {batch_size}")
    params = {"silver_version": SILVER_VERSION}
    session = db_connector.get_session()
    try:
        if not apply:
            session.execute(text("SET TRANSACTION READ ONLY"))
        require_revision(session, SILVER_SCHEMA_REVISION, runbook=SILVER_RUNBOOK)
        counts = session.execute(_COUNT_SQL, params).one()
        targets, missing_raw = counts.targets, counts.missing_raw
        if not apply:
            session.rollback()
            return SilverBackfillReport(False, SILVER_VERSION, targets, missing_raw, 0)

        updated = 0
        after = UUID(int=0)
        while True:
            batch = session.execute(_BATCH_SQL, {**params, "after": after, "limit": batch_size}).all()
            if not batch:
                break
            after = batch[-1].review_id
            rebuilt = [(row.review_id, row.review_text) for row in batch if row.review_text is not None]
            if rebuilt:
                model_input_texts = [build_model_input_text(raw) for _, raw in rebuilt]
                result = session.execute(
                    _UPDATE_SQL,
                    {
                        **params,
                        "review_ids": [str(review_id) for review_id, _ in rebuilt],
                        "model_input_texts": model_input_texts,
                        "display_texts": [
                            build_display_text(model_input_text, profanity_path)
                            for model_input_text in model_input_texts
                        ],
                    },
                )
                updated += len(result.all())
            session.commit()
            logger.info(f"Silver backfill: {updated} rows rebuilt so far (last review_id={after})")
        return SilverBackfillReport(True, SILVER_VERSION, targets, missing_raw, updated)
    except Exception:
        session.rollback()
        raise
    finally:
        session.close()


def format_report(report: SilverBackfillReport) -> str:
    lines = [
        f"mode: {'apply' if report.apply else 'dry-run (no writes)'}",
        f"silver_version: {report.silver_version}",
        f"targets: {report.targets}",
        f"missing_raw: {report.missing_raw} (targets without an app_reviews row; left as they are)",
        f"updated: {report.updated}",
    ]
    return "\n".join(lines)
