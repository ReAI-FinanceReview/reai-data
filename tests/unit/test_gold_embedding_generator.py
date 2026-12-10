"""Tests for GoldEmbeddingGenerator (Gold Layer - Issue #37)

Coverage:
- process(): 단일 review_id 임베딩 생성 및 DB 적재
- process(): 이미 임베딩 존재 시 skip (idempotency)
- process(): refined_text 없을 때 True 반환 (skip)
- process(): OpenAI API 실패 시 False 반환
- _generate_embedding(): rate limit 재시도 로직

The tests that need the test database or the test object store are in
``tests/integration/test_gold_embedding_generator_integration.py``.
"""

import pytest
from unittest.mock import MagicMock, patch
from uuid6 import uuid7

from src.gold.embedding_generator import GoldEmbeddingGenerator
from src.models.review_embedding import ReviewEmbedding
from src.models.review_preprocessed import ReviewPreprocessed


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


# ============================================================
# A. process() — unit tests (no DB)
# ============================================================

def test_process_success():
    """정상적으로 임베딩이 생성되고 session.add 호출."""
    review_id = uuid7()
    mock_client = MagicMock()
    mock_client.embeddings.create.return_value = MagicMock(
        data=[MagicMock(embedding=_fake_vector())]
    )
    gen = _make_generator(client=mock_client)

    session = MagicMock()
    session.get.side_effect = lambda model, rid: (
        None if model is ReviewEmbedding
        else ReviewPreprocessed(review_id=rid, platform_review_id="p1", refined_text="리뷰 텍스트")
    )

    result = gen.process(session, review_id)

    assert result is True
    session.add.assert_called_once()
    added = session.add.call_args[0][0]
    assert isinstance(added, ReviewEmbedding)
    assert added.review_id == review_id
    assert added.source_content_type == "preprocessed"
    assert added.model_name == "text-embedding-3-small"
    assert added.vector == _fake_vector()


def test_process_skips_already_embedded():
    """이미 review_embeddings에 존재하면 skip하고 True 반환."""
    review_id = uuid7()
    gen = _make_generator()

    session = MagicMock()
    session.get.side_effect = lambda model, rid: (
        ReviewEmbedding(review_id=rid) if model is ReviewEmbedding else None
    )

    result = gen.process(session, review_id)

    assert result is True
    session.add.assert_not_called()


def test_process_skips_missing_preprocessed():
    """reviews_preprocessed 레코드 없으면 True 반환 (skip)."""
    review_id = uuid7()
    gen = _make_generator()

    session = MagicMock()
    session.get.return_value = None  # ReviewEmbedding도 없고 ReviewPreprocessed도 없음

    result = gen.process(session, review_id)

    assert result is True
    session.add.assert_not_called()


def test_process_skips_empty_refined_text():
    """refined_text가 None이면 True 반환 (skip)."""
    review_id = uuid7()
    gen = _make_generator()

    session = MagicMock()
    session.get.side_effect = lambda model, rid: (
        None if model is ReviewEmbedding
        else ReviewPreprocessed(review_id=rid, platform_review_id="p1", refined_text=None)
    )

    result = gen.process(session, review_id)

    assert result is True
    session.add.assert_not_called()


def test_process_returns_false_on_api_failure():
    """OpenAI API 오류 시 False 반환."""
    review_id = uuid7()
    gen = _make_generator(client=MagicMock())
    gen._generate_embedding = MagicMock(return_value=None)

    session = MagicMock()
    session.get.side_effect = lambda model, rid: (
        None if model is ReviewEmbedding
        else ReviewPreprocessed(review_id=rid, platform_review_id="p1", refined_text="텍스트")
    )

    result = gen.process(session, review_id)

    assert result is False
    session.add.assert_not_called()


# ============================================================
# B. _generate_embedding() — retry logic
# ============================================================

def test_generate_embedding_retries_on_rate_limit():
    """RateLimitError 발생 시 최대 3회 재시도."""
    try:
        from openai import RateLimitError as OAIRateLimitError
    except ImportError:
        pytest.skip("openai not installed")

    mock_client = MagicMock()
    mock_client.embeddings.create.side_effect = [
        OAIRateLimitError("rate limit", response=MagicMock(), body={}),
        OAIRateLimitError("rate limit", response=MagicMock(), body={}),
        MagicMock(data=[MagicMock(embedding=_fake_vector())]),
    ]
    gen = _make_generator(client=mock_client)

    with patch("src.gold.embedding_generator.time.sleep"):
        result = gen._generate_embedding("테스트")

    assert result == _fake_vector()
    assert mock_client.embeddings.create.call_count == 3


def test_generate_embedding_returns_none_after_max_retries():
    """3회 모두 실패하면 None 반환."""
    try:
        from openai import RateLimitError as OAIRateLimitError
    except ImportError:
        pytest.skip("openai not installed")

    mock_client = MagicMock()
    mock_client.embeddings.create.side_effect = OAIRateLimitError(
        "rate limit", response=MagicMock(), body={}
    )
    gen = _make_generator(client=mock_client)

    with patch("src.gold.embedding_generator.time.sleep"):
        result = gen._generate_embedding("텍스트")

    assert result is None


# ============================================================
# D. _fetch_pending_review_ids() — limit=0 regression
# ============================================================

def test_fetch_pending_limit_zero_applies_limit():
    """limit=0 은 falsy지만 .limit(0)이 실제로 적용돼야 한다 (버그 회귀 방지)."""
    gen = _make_generator()
    session = MagicMock()
    # 체인: session.query().join().filter().filter()
    base_query = session.query.return_value.join.return_value.filter.return_value.filter.return_value
    base_query.limit.return_value.all.return_value = []

    gen._fetch_pending_review_ids(session, limit=0)

    base_query.limit.assert_called_once_with(0)


def test_fetch_pending_limit_none_skips_limit():
    """limit=None 이면 .limit()이 호출되지 않아야 한다."""
    gen = _make_generator()
    session = MagicMock()
    base_query = session.query.return_value.join.return_value.filter.return_value.filter.return_value
    base_query.all.return_value = []

    gen._fetch_pending_review_ids(session, limit=None)

    base_query.limit.assert_not_called()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
