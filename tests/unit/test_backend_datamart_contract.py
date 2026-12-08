"""Backend-facing Data Mart contract tests.

This module checks that the contract document ``docs/backend-datamart-contract.md`` is complete.
The tests that lock the schema shape consumed by backend dashboard endpoints use the real
PostgreSQL test fixture and are in
``tests/integration/test_backend_datamart_contract_integration.py``.
"""

from __future__ import annotations
from pathlib import Path


CONTRACT_DOC_PATH = (
    Path(__file__).resolve().parents[2] / "docs" / "backend-datamart-contract.md"
)
CONTRACT_TABLES = {
    "fact_service_review_daily": {
        "columns": {
            "date": {"data_type": "date", "nullable": False},
            "service_id": {"data_type": "uuid", "nullable": False},
            "platform_type": {"data_type": "USER-DEFINED", "nullable": False},
            "total_review_cnt": {"data_type": "integer", "nullable": True},
            "action_required_cnt": {"data_type": "integer", "nullable": True},
            "attention_required_cnt": {"data_type": "integer", "nullable": True},
            "pos_count": {"data_type": "integer", "nullable": True},
            "neg_count": {"data_type": "integer", "nullable": True},
            "avg_rating": {"data_type": "double precision", "nullable": True},
            "action_ratio": {"data_type": "double precision", "nullable": True},
        },
        "primary_key": ["date", "service_id", "platform_type"],
        "indexes": {"idx_fact_service_review_daily_date"},
    },
    "fact_service_aspect_daily": {
        "columns": {
            "date": {"data_type": "date", "nullable": False},
            "service_id": {"data_type": "uuid", "nullable": False},
            "keyword": {"data_type": "text", "nullable": False},
            "mention_cnt": {"data_type": "integer", "nullable": True},
            "avg_sentiment_score": {
                "data_type": "double precision",
                "nullable": True,
            },
        },
        "primary_key": ["date", "service_id", "keyword"],
        "indexes": {"idx_fact_service_aspect_daily_date"},
    },
    "fact_category_radar_scores": {
        "columns": {
            "date": {"data_type": "date", "nullable": False},
            "service_id": {"data_type": "uuid", "nullable": False},
            "category_type": {"data_type": "USER-DEFINED", "nullable": False},
            "avg_sentiment_score": {
                "data_type": "double precision",
                "nullable": True,
            },
            "review_cnt": {"data_type": "integer", "nullable": True},
        },
        "primary_key": ["date", "service_id", "category_type"],
        "indexes": {"idx_fact_category_radar_scores_date"},
    },
    "srv_daily_review_list": {
        "columns": {
            "review_id": {"data_type": "uuid", "nullable": False},
            "date": {"data_type": "date", "nullable": False},
            "service_id": {"data_type": "uuid", "nullable": True},
            "refined_text": {"data_type": "text", "nullable": True},
            "review_summary": {"data_type": "text", "nullable": True},
            "rating": {"data_type": "integer", "nullable": True},
            "reviewed_at": {
                "data_type": "timestamp with time zone",
                "nullable": True,
            },
            "sentiment_score": {"data_type": "double precision", "nullable": True},
            "is_action_required": {"data_type": "boolean", "nullable": True},
            "is_attention_required": {"data_type": "boolean", "nullable": True},
            "assigned_dept": {"data_type": "ARRAY", "nullable": True},
            "keyword": {"data_type": "ARRAY", "nullable": True},
            "confidence": {"data_type": "double precision", "nullable": True},
        },
        "primary_key": ["review_id", "date"],
        "indexes": {
            "idx_srv_daily_review_list_service_id",
            "idx_srv_daily_review_list_date",
            "idx_srv_daily_review_list_is_action_required",
            "idx_srv_daily_review_list_keyword",
        },
    },
}
CONTRACT_DOC_MARKERS = {
    "## Contract boundary": "contract table list",
    "## Column contract matrices": "column contract section",
    "Date/timezone semantics": "date/timezone semantics",
    "Nullable `srv_daily_review_list.service_id`": "nullable service_id handling",
    "TTL/partition retention": "TTL/partition retention",
    "Breaking-change policy": "breaking-change policy",
    "Keywords are not only target nouns": "opinion-stem keyword semantics (#117)",
    "The predicate-step rows described under": "predicate-step rows in the radar (#117)",
    "The rule assigner's `confidence` is the number of matched": "rule confidence denominator (#117)",
    "Docker validation and verification commands": "Docker validation",
    "Backend query examples": "backend query examples",
    "Service summary dashboard": "summary dashboard query",
    "Keyword/aspect trend": "aspect trend query",
    "Radar chart": "radar chart query",
    "Review list with stable pagination order": "review list query",
    "Current serving indexes support service, date, action-required, and keyword filtering": (
        "pagination index limitation"
    ),
    "## Serving readiness proof": "production-like serving readiness proof",
    "## Manual live crawl smoke proof": "manual live crawl smoke proof",
}


def test_backend_datamart_contract_doc_is_complete():
    """The backend handoff doc must cover required contract and query topics."""
    contract_doc = CONTRACT_DOC_PATH.read_text(encoding="utf-8")

    for table_name in CONTRACT_TABLES:
        assert table_name in contract_doc

    for marker, description in CONTRACT_DOC_MARKERS.items():
        assert marker in contract_doc, f"Missing {description}: {marker}"

    assert "Removes, renames, or repurposes a contract table" in contract_doc
    assert "Removes, renames, or repurposes a contract column" in contract_doc
    assert "Changes PostgreSQL type, enum domain, nullability, primary key" in contract_doc
    assert "Alembic revision" in contract_doc
    assert "migration impact" in contract_doc
    assert "service_id = :service_id" in contract_doc
    assert "exclude rows where `service_id IS NULL`" in contract_doc
    assert "Backend API endpoints" in contract_doc
    assert "New `fact_*`, `dim_*`, `srv_*`, view, or materialized-view tables" in contract_doc
