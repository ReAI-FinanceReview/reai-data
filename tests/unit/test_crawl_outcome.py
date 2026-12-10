"""Store-level crawl outcomes (Issue #127).

Play's decision, every app empty, is tested here as the pure ``playstore_failure`` over results
built from Play review dicts (``PlayStoreCrawler.run`` over ``play_reviews_server`` is in
``tests/integration/test_playstore_reviews_integration.py``), and an unknown store fails without
crawling.

The step tests, which use the real test database and, for the re-run, a real MinIO bucket, are in
``tests/integration/test_crawl_outcome_integration.py``.
"""
from datetime import datetime

from src.crawlers.crawl_outcome import (
    OUTCOME_ERROR,
    OUTCOME_FEED_EMPTY,
    OUTCOME_OK,
    AppCrawlResult,
    StoreCrawlSummary,
    playstore_failure,
)
from src.pipeline.steps import run_crawl


def _play_review(review_id):
    """One review dict as playstore_reviews.review_from_item returns it."""
    return {
        'reviewId': review_id,
        'userName': '사용자',
        'score': 5,
        'content': '업데이트 후 로그인이 빨라졌어요',
        'at': datetime(2026, 11, 25, 9, 0),
        'thumbsUpCount': 0,
        'replyContent': None,
        'repliedAt': None,
        'reviewCreatedVersion': '2.3.1',
    }


def _play_result(app_id, reviews):
    """The per-app result PlayStoreCrawler.run records for the reviews the Play client returned."""
    return AppCrawlResult(app_id, OUTCOME_OK if reviews else OUTCOME_FEED_EMPTY, fetched=len(reviews))


# ========================================
# A. PLAY: every app empty fails the store, one empty app does not
# ========================================

def test_play_fails_only_when_every_app_returned_zero_reviews():
    reviews = [_play_review(f'0a1b-{i}') for i in range(3)]

    assert playstore_failure([_play_result('com.kbstar.kbbank', []), _play_result('com.shinhan.sbanking', [])]) == (
        'Play Store: 앱 2개 모두 리뷰 0건'
    )
    assert playstore_failure([_play_result('com.kbstar.kbbank', []), _play_result('com.shinhan.sbanking', reviews)]) is None
    assert playstore_failure([]) is None


def test_play_app_that_failed_before_any_review_counts_as_zero():
    failed = AppCrawlResult('com.kbstar.kbbank', OUTCOME_ERROR, detail="NotFoundError('App not found(404).')")
    failed_after_reading = AppCrawlResult('com.shinhan.sbanking', OUTCOME_ERROR, fetched=3, detail='OperationalError()')

    assert playstore_failure([failed, _play_result('com.wooribank.smart.npib', [])]) is not None
    assert playstore_failure([failed, failed_after_reading]) is None


def test_summary_lists_every_app_and_warns_about_the_others():
    summary = StoreCrawlSummary(
        store='playstore',
        apps=[
            AppCrawlResult('com.kbstar.kbbank', OUTCOME_OK, fetched=10, new=4),
            AppCrawlResult('com.kebhana.hanapush', OUTCOME_FEED_EMPTY),
        ],
    )

    report = summary.as_dict()

    assert (report['status'], report['fetched'], report['new']) == ('success', 10, 4)
    assert report['warnings'] == ['com.kebhana.hanapush: feed_empty']
    assert [app['app_id'] for app in report['apps']] == ['com.kbstar.kbbank', 'com.kebhana.hanapush']


def test_unknown_store_fails_without_crawling():
    result = run_crawl(store='unified')

    assert (result.status, result.validations) == ('failed', None)
    assert result.message == "unknown store: 'unified' (choose from appstore, playstore, all)"
