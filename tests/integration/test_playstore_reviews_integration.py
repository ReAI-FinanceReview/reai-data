"""PlayStoreCrawler over the Play review client and real HTTP (Issue #133).

``play_reviews_server`` (conftest) is a real HTTP server on 127.0.0.1 that answers the
batchexecute POST in the shape captured from the live store on 2026-11-28: the ``)]}'`` prefix,
a ``wrb.fr`` entry whose payload holds the review arrays at [0] and the next-page token at
[-2][-1], and no token on the last page. Review text and names are synthetic. No request reaches
the live store and nothing is mocked; the crawler runs against the real test database, and the
Bronze tests write to the OCI dev bucket (``oci_dev_storage``).

This module holds the tests that need the test database or the test object store; the client
tests are in ``tests/unit/test_playstore_reviews.py``.
"""
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml
from sqlalchemy import text

from src.crawlers.crawl_outcome import OUTCOME_ERROR, OUTCOME_FEED_EMPTY, OUTCOME_OK
from src.crawlers.playstore_crawler import PlayStoreCrawler
from tests.conftest import PLAY_REVIEW_AT, PlayAnswer, PlayReviewsServer

ROOT = Path(__file__).resolve().parents[2]
CONFIG = yaml.safe_load((ROOT / 'config' / 'crawler_config.yml').read_text(encoding='utf-8'))
REVIEWS_PER_APP = CONFIG['playstore']['reviews_per_app']
RPC_ID = CONFIG['playstore']['reviews_rpc_id']


def _items(play_review_item, prefix, count):
    return [play_review_item(f'{prefix}-{i}', '7.0.0', at=PLAY_REVIEW_AT - i) for i in range(count)]


# ========================================
# E. PlayStoreCrawler.run OVER HTTP
# ========================================

def _set_play_config(crawl_config, **values):
    crawl_config.config['playstore'].update(values)
    Path(crawl_config.path).write_text(yaml.safe_dump(crawl_config.config, allow_unicode=True), encoding='utf-8')


@pytest.mark.requires_db
def test_every_app_with_zero_reviews_fails_the_store(crawl_config, play_reviews_server):
    crawl_config.set_app_ids('playstore', 'com.example.empty1', 'com.example.empty2')

    summary = PlayStoreCrawler(crawl_config.path).run()

    assert summary.failure == 'Play Store: 앱 2개 모두 리뷰 0건'
    assert [(app.outcome, app.fetched) for app in summary.apps] == [(OUTCOME_FEED_EMPTY, 0)] * 2


@pytest.mark.requires_db
def test_one_failed_app_is_a_warning(crawl_config, play_reviews_server, play_review_item):
    play_reviews_server.set_reviews('com.example.ok', _items(play_review_item, 'ok', REVIEWS_PER_APP))
    play_reviews_server.push('com.example.down', PlayAnswer(status=404))
    crawl_config.set_app_ids('playstore', 'com.example.ok', 'com.example.down')

    summary = PlayStoreCrawler(crawl_config.path).run()

    assert summary.failure is None
    ok, down = summary.apps
    assert (ok.outcome, ok.fetched) == (OUTCOME_OK, REVIEWS_PER_APP)
    assert (down.outcome, down.fetched) == (OUTCOME_ERROR, 0)
    assert down.detail.startswith('PlayReviewsError(') and 'HTTP 404' in down.detail
    assert summary.warnings == [down]


@pytest.mark.requires_db
def test_every_app_failing_fails_the_store(crawl_config, play_reviews_server):
    attempts = crawl_config.config['playstore']['max_retries'] + 1
    for app_id in ('com.example.down1', 'com.example.down2'):
        play_reviews_server.push(app_id, *[PlayAnswer(status=500)] * attempts)
    crawl_config.set_app_ids('playstore', 'com.example.down1', 'com.example.down2')

    summary = PlayStoreCrawler(crawl_config.path).run()

    assert summary.failure == 'Play Store: 앱 2개 모두 리뷰 0건'
    assert [(app.outcome, app.fetched) for app in summary.apps] == [(OUTCOME_ERROR, 0)] * 2


@pytest.mark.requires_db
def test_a_review_whose_positions_moved_makes_the_app_an_error(crawl_config, play_reviews_server, play_review_item):
    play_reviews_server.set_reviews('com.example.ok', _items(play_review_item, 'ok', 2))
    play_reviews_server.set_reviews(
        'com.example.moved', [[None] + item for item in _items(play_review_item, 'moved', 2)]
    )
    crawl_config.set_app_ids('playstore', 'com.example.ok', 'com.example.moved')

    summary = PlayStoreCrawler(crawl_config.path).run()

    ok, moved = summary.apps
    assert (ok.outcome, ok.fetched) == (OUTCOME_OK, 2)
    assert (moved.outcome, moved.fetched) == (OUTCOME_ERROR, 0)
    assert 'item 0 reviewId is NoneType' in moved.detail


@pytest.mark.requires_db
def test_crawler_pages_with_tokens_up_to_reviews_per_app(crawl_config, play_reviews_server, play_review_item):
    page_size = 4
    _set_play_config(crawl_config, page_size=page_size)
    play_reviews_server.set_reviews('com.example.big', _items(play_review_item, 'big', REVIEWS_PER_APP + 5))
    play_reviews_server.set_reviews('com.example.small', _items(play_review_item, 'small', page_size + 2))
    crawl_config.set_app_ids('playstore', 'com.example.big', 'com.example.small')

    big, small = PlayStoreCrawler(crawl_config.path).run().apps

    assert (big.fetched, small.fetched) == (REVIEWS_PER_APP, page_size + 2)
    counts = [count for count, _ in play_reviews_server.requests_for('com.example.big')]
    assert counts == [min(page_size, REVIEWS_PER_APP - got) for got in range(0, REVIEWS_PER_APP, page_size)]
    tokens = [token for _, token in play_reviews_server.requests_for('com.example.small')]
    assert tokens[0] is None and tokens[1] is not None and len(tokens) == 2  # the second page had no token


@pytest.mark.requires_db
def test_a_page_without_reviews_but_with_a_token_ends_the_app_as_an_error(
    crawl_config, play_reviews_server, play_review_item
):
    page_size, app_id = 4, 'com.example.looping'
    _set_play_config(crawl_config, page_size=page_size, reviews_per_app=10)
    play_reviews_server.set_reviews(app_id, _items(play_review_item, 'looping', 10))
    empty_with_token = PlayAnswer(
        body=PlayReviewsServer.envelope(RPC_ID, PlayReviewsServer.page_payload([], 'tok-again'))
    )
    # Each such answer asks for one more page; five are queued so a crawler that follows them ends.
    play_reviews_server.push(app_id, PlayAnswer(), *[empty_with_token] * 5)
    crawl_config.set_app_ids('playstore', app_id)

    [app] = PlayStoreCrawler(crawl_config.path).run().apps

    assert (app.outcome, app.fetched) == (OUTCOME_ERROR, page_size)
    assert 'a page without reviews came with a next-page token' in app.detail
    assert len(play_reviews_server.requests_for(app_id)) == 2


@pytest.mark.requires_db
def test_a_later_page_failing_keeps_the_reviews_read_before_it(
    crawl_config, play_reviews_server, play_review_item, oci_dev_storage, test_db_engine, monkeypatch
):
    from src.utils.oci_storage_client import OCIStorageClient

    monkeypatch.setenv('ENABLE_PARQUET_WRITE', 'true')
    page_size, app_id = 4, 'com.example.partial'
    _set_play_config(crawl_config, page_size=page_size, reviews_per_app=10)
    play_reviews_server.set_reviews(app_id, _items(play_review_item, 'partial', 10))
    play_reviews_server.push(app_id, PlayAnswer(), PlayAnswer(status=404))  # the second page fails
    crawl_config.set_app_ids('playstore', app_id)
    storage_path = None
    try:
        summary = PlayStoreCrawler(crawl_config.path).run()
        storage_path = summary.storage_path

        [app] = summary.apps
        assert (app.outcome, app.fetched, app.new) == (OUTCOME_ERROR, page_size, page_size)
        assert app.detail.startswith('PlayReviewsError(') and 'HTTP 404' in app.detail
        assert summary.failure is None and storage_path is not None
        rows = OCIStorageClient().get_parquet(storage_path).to_pylist()
        assert sorted(row['platform_review_id'] for row in rows) == [f'partial-{i}' for i in range(page_size)]
        assert len(play_reviews_server.requests_for(app_id)) == 2
    finally:
        with test_db_engine.begin() as conn:
            conn.execute(text('DELETE FROM ingestion_batch WHERE storage_path = :path'), {'path': storage_path})
            conn.execute(
                text("DELETE FROM apps WHERE platform_type = 'PLAYSTORE' AND platform_app_id = :id"), {'id': app_id}
            )


@pytest.mark.requires_db
def test_crawled_reviews_reach_bronze_and_apps_keep_their_catalog_name(
    crawl_config, play_reviews_server, play_review_item, oci_dev_storage, test_db_engine, monkeypatch
):
    from uuid6 import uuid7

    from src.utils.oci_storage_client import OCIStorageClient

    monkeypatch.setenv('ENABLE_PARQUET_WRITE', 'true')
    known, new = 'com.example.known', 'com.example.new'
    with test_db_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
                 "VALUES (:app_id, :platform_app_id, 'PLAYSTORE', '테스트 뱅킹')"),
            {'app_id': uuid7(), 'platform_app_id': known},
        )
    play_reviews_server.set_reviews(known, [
        play_review_item('known-1', '7.12.0', score=5, content='빨라졌어요', user_name='리뷰어1',
                         reply='감사합니다', replied_at=PLAY_REVIEW_AT + 60),
        play_review_item('known-2', None, score=1, content='버전 정보가 없는 리뷰'),
        play_review_item('known-3', '7.12.0', content=''),  # no text: not written
    ])
    play_reviews_server.set_reviews(new, [play_review_item('new-1', '1.0.0')])
    crawl_config.set_app_ids('playstore', known, new)
    storage_path = None
    try:
        summary = PlayStoreCrawler(crawl_config.path).run()
        storage_path = summary.storage_path

        assert summary.failure is None and storage_path is not None
        rows = {row['platform_review_id']: row for row in OCIStorageClient().get_parquet(storage_path).to_pylist()}
        assert set(rows) == {'known-1', 'known-2', 'new-1'}
        assert {key: rows['known-1'][key] for key in (
            'platform_type', 'reviewer_name', 'review_text', 'rating', 'reply_comment', 'app_version'
        )} == {
            'platform_type': 'PLAYSTORE', 'reviewer_name': '리뷰어1', 'review_text': '빨라졌어요',
            'rating': 5, 'reply_comment': '감사합니다', 'app_version': '7.12.0',
        }
        assert (rows['known-2']['rating'], rows['known-2']['app_version']) == (1, None)
        # PlayStoreCrawler._parse_reviewed_at labels the naive local `at` as UTC.
        expected_at = datetime.fromtimestamp(PLAY_REVIEW_AT).replace(tzinfo=timezone.utc)
        assert rows['known-1']['reviewed_at'].astimezone(timezone.utc) == expected_at
        with test_db_engine.connect() as conn:
            names = dict(conn.execute(
                text("SELECT platform_app_id, name FROM apps "
                     "WHERE platform_type = 'PLAYSTORE' AND platform_app_id = ANY(:ids)"),
                {'ids': [known, new]},
            ).all())
        assert names == {known: '테스트 뱅킹', new: f'app_{new}'}
    finally:
        with test_db_engine.begin() as conn:
            conn.execute(text('DELETE FROM ingestion_batch WHERE storage_path = :path'), {'path': storage_path})
            conn.execute(
                text("DELETE FROM apps WHERE platform_type = 'PLAYSTORE' AND platform_app_id = ANY(:ids)"),
                {'ids': [known, new]},
            )
