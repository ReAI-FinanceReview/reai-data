"""Production-like serving-readiness tests for backend datamarts.

This module checks that the manual smoke runbook is actionable. The test that seeds the upstream
pipeline tables, invokes the real pipeline CLI aggregate step and asserts the mart rows from
PostgreSQL is in ``tests/integration/test_backend_datamart_serving_readiness_integration.py``.
"""

from __future__ import annotations
from pathlib import Path
from sqlalchemy import text
MANUAL_PROOF_DOC = (
    Path(__file__).resolve().parents[2]
    / "docs"
    / "backend-datamart-serving-readiness.md"
)
EXPECTED_TABLES = (
    "fact_service_review_daily",
    "fact_service_aspect_daily",
    "fact_category_radar_scores",
    "srv_daily_review_list",
)
ROW_COUNT_STATEMENTS = {
    "fact_service_review_daily": text(
        """
        SELECT COUNT(*)
        FROM fact_service_review_daily
        WHERE date = :target_date
          AND service_id = :service_id
        """
    ),
    "fact_service_aspect_daily": text(
        """
        SELECT COUNT(*)
        FROM fact_service_aspect_daily
        WHERE date = :target_date
          AND service_id = :service_id
        """
    ),
    "fact_category_radar_scores": text(
        """
        SELECT COUNT(*)
        FROM fact_category_radar_scores
        WHERE date = :target_date
          AND service_id = :service_id
        """
    ),
    "srv_daily_review_list": text(
        """
        SELECT COUNT(*)
        FROM srv_daily_review_list
        WHERE date = :target_date
          AND service_id = :service_id
        """
    ),
}
assert tuple(ROW_COUNT_STATEMENTS) == EXPECTED_TABLES


def test_backend_datamart_serving_readiness_manual_smoke_doc_is_actionable():
    """Manual release proof must document live crawl evidence outside PR CI."""
    doc = MANUAL_PROOF_DOC.read_text(encoding="utf-8")

    required_markers = [
        "docker compose up -d",
        "PYTHONPATH=. uv run python scripts/crawl_reviews.py",
        "PYTHONPATH=. uv run python scripts/load_reviews.py",
        "PYTHONPATH=. uv run python scripts/cleanse_reviews.py --date",
        "PYTHONPATH=. uv run python -m src.pipeline.cli --steps aggregate --target-date",
        "Object storage evidence",
        "fact_service_review_daily",
        "fact_service_aspect_daily",
        "fact_category_radar_scores",
        "srv_daily_review_list",
        "docs/evidence/backend-datamart-serving-readiness",
        "timestamp",
        "failures or caveats",
    ]
    for marker in required_markers:
        assert marker in doc
