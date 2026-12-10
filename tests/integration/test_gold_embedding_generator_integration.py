"""Tests for GoldEmbeddingGenerator against the real test database (Gold Layer - Issue #37)

Coverage:
- process_batch(): CLEANED 리뷰만 대상으로 처리
- process_batch(): 이미 임베딩된 리뷰 제외

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_gold_embedding_generator.py``.
"""

import pytest
from datetime import datetime, timezone
from unittest.mock import MagicMock
from uuid import UUID
from uuid6 import uuid7

from src.gold.embedding_generator import GoldEmbeddingGenerator
from src.models.review_embedding import ReviewEmbedding
from src.models.review_preprocessed import ReviewPreprocessed
from src.models.review_master_index import ReviewMasterIndex
from src.models.apps import App
from src.models.enums import ProcessingStatusType, PlatformType


# ============================================================
# Helpers
# ============================================================

def _make_generator(client=None) -> GoldEmbeddingGenerator:
    gen = GoldEmbeddingGenerator.__new__(GoldEmbeddingGenerator)
    gen.model_name = "text-embedding-3-small"
    gen.logger = MagicMock()
    gen.db_connector = MagicMock()
    gen._client = client
    return gen


def _fake_vector() -> list:
    return [0.1] * 1536


def _add_preprocessed(session, review_id: UUID, text: str = "테스트 리뷰"):
    rp = ReviewPreprocessed(
        review_id=review_id,
        platform_review_id=f"plat_{review_id}",
        refined_text=text,
    )
    session.add(rp)
    session.flush()
    return rp


def _add_master_index(session, review_id: UUID, status: ProcessingStatusType):
    app_id = uuid7()
    session.add(
        App(
            app_id=app_id,
            platform_app_id=f"app_{app_id}",
            platform_type=PlatformType.APPSTORE,
            name="Embedding Test App",
        )
    )
    rmi = ReviewMasterIndex(
        review_id=review_id,
        app_id=app_id,
        platform_review_id=f"plat_{review_id}",
        platform_type=PlatformType.APPSTORE,
        ingested_at=datetime.now(timezone.utc),
        processing_status=status,
        is_active=True,
        is_reply=False,
        retry_count=0,
    )
    session.add(rmi)
    session.flush()
    return rmi


# ============================================================
# C. process_batch() — integration (requires DB)
# ============================================================

@pytest.mark.requires_db
def test_process_batch_only_processes_cleaned(test_db_session):
    """CLEANED 상태 리뷰만 임베딩 대상으로 처리."""
    cleaned_id = uuid7()
    raw_id = uuid7()

    _add_master_index(test_db_session, cleaned_id, ProcessingStatusType.CLEANED)
    _add_master_index(test_db_session, raw_id, ProcessingStatusType.RAW)
    _add_preprocessed(test_db_session, cleaned_id, "클린 리뷰")
    _add_preprocessed(test_db_session, raw_id, "원시 리뷰")
    test_db_session.commit()

    gen = _make_generator()
    gen.db_connector.get_session.return_value = test_db_session
    gen._generate_embedding = MagicMock(return_value=_fake_vector())

    count = gen.process_batch(batch_size=50)

    assert count == 1
    assert test_db_session.get(ReviewEmbedding, cleaned_id) is not None
    assert test_db_session.get(ReviewEmbedding, raw_id) is None


@pytest.mark.requires_db
def test_process_batch_skips_already_embedded(test_db_session):
    """이미 임베딩 존재하는 리뷰는 재처리하지 않음 (idempotency)."""
    review_id = uuid7()

    _add_master_index(test_db_session, review_id, ProcessingStatusType.CLEANED)
    _add_preprocessed(test_db_session, review_id, "리뷰 텍스트")
    test_db_session.add(ReviewEmbedding(
        review_id=review_id,
        source_content_type="preprocessed",
        model_name="text-embedding-3-small",
        vector=_fake_vector(),
    ))
    test_db_session.commit()

    gen = _make_generator()
    gen.db_connector.get_session.return_value = test_db_session
    gen._generate_embedding = MagicMock(return_value=_fake_vector())

    count = gen.process_batch()

    gen._generate_embedding.assert_not_called()
    assert count == 0  # _fetch_pending_review_ids가 NOT EXISTS로 이미 임베딩된 리뷰를 제외하므로


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
