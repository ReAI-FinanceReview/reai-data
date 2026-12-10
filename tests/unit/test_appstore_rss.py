"""App Store RSS reading shared by the routine crawl and the app_version backfill (Issues #127, #130).

The reader runs over real HTTP against ``appstore_rss_server`` on 127.0.0.1, whose entries copy
the keys of the live customerreviews RSS JSON (``rss_review_entry``). The ``AppStoreCrawler``
tests use the real test database with Parquet writes off (``crawl_config``) and are in
``tests/integration/test_appstore_rss_integration.py``.
"""
import time
from pathlib import Path

import pytest
import yaml
from src.crawlers.appstore_rss import EmptyPageRetry, FeedRead, read_feed, read_outcome, reviews_due
from src.crawlers.crawl_outcome import (
    OUTCOME_ERROR,
    OUTCOME_FEED_EMPTY,
    OUTCOME_GAP,
    OUTCOME_OK,
)

CONFIG = yaml.safe_load(
    (Path(__file__).resolve().parents[2] / 'config' / 'crawler_config.yml').read_text(encoding='utf-8')
)
PAGE_SIZE = CONFIG['appstore']['rss_page_size']
PAGES = CONFIG['appstore']['pages_to_crawl']
RETRIES = CONFIG['appstore']['empty_page_retries']
BUDGET = CONFIG['appstore']['empty_page_retry_budget_seconds']
RETRY = EmptyPageRetry(retries=RETRIES, backoff_seconds=0, max_wait_seconds=BUDGET)


def _app_metadata_entry(name):
    """The app-metadata entry the RSS puts first on page 1: ``im:name``, no ``im:rating``."""
    return {
        'im:name': {'label': name},
        'title': {'label': f'{name} - 테스트은행'},
        'id': {'label': 'https://apps.apple.com/kr/app/id1067748687?uo=2'},
        'im:contentType': {'attributes': {'term': 'Application', 'label': '앱'}},
    }


def _page(rss_review_entry, prefix, count=PAGE_SIZE):
    return [rss_review_entry(f'{prefix}-{i}', '7.0.0') for i in range(count)]


def _read(server, app_id, **overrides):
    args = dict(
        url_template=server.url_template, country=CONFIG['appstore']['country'], pages=PAGES,
        page_size=PAGE_SIZE, timeout=CONFIG['global']['timeout'], delay=0,
    )
    args.update(overrides)
    return read_feed(app_id, **args)


# ========================================
# A. read_feed over real HTTP
# ========================================

def test_read_feed_reads_past_empty_pages(appstore_rss_server, rss_review_entry):
    """Pages 1-2 empty and 3-4 full: the 2026-11-26 pattern no longer ends the read at page 1."""
    appstore_rss_server.set_pages('101', [], [], _page(rss_review_entry, 'p3'), _page(rss_review_entry, 'p4'))

    read = _read(appstore_rss_server, '101')

    assert appstore_rss_server.requested_pages('101') == list(range(1, PAGES + 1))
    assert read.page_counts == [0, 0, PAGE_SIZE, PAGE_SIZE] + [0] * (PAGES - 4)
    assert (read.fetched, read.empty_pages, read.error, read.stopped) == (2 * PAGE_SIZE, PAGES - 2, None, False)
    assert read.entries[0]['id']['label'] == 'p3-0'


def test_read_feed_stops_when_on_page_says_so(appstore_rss_server, rss_review_entry):
    appstore_rss_server.set_pages('102', _page(rss_review_entry, 'p1'), _page(rss_review_entry, 'p2'))
    seen = []

    def on_page(read, entries):
        seen.append(len(entries))
        return read.fetched >= PAGE_SIZE

    read = _read(appstore_rss_server, '102', on_page=on_page)

    assert appstore_rss_server.requested_pages('102') == [1]
    assert (seen, read.stopped, read.fetched) == ([PAGE_SIZE], True, PAGE_SIZE)


def test_read_feed_failed_request_ends_the_read_and_names_the_page(appstore_rss_server, rss_review_entry):
    appstore_rss_server.set_pages('103', _page(rss_review_entry, 'p1', 7))
    appstore_rss_server.fail('103', 2, status=503)

    read = _read(appstore_rss_server, '103')

    assert appstore_rss_server.requested_pages('103') == [1, 2]
    assert (read.fetched, read.page_counts, read.feed_empty) == (7, [7], False)
    assert read.error.startswith('page 2: HTTPError(') and '503' in read.error


def test_read_feed_takes_the_app_name_from_the_metadata_entry_and_does_not_count_it(
    appstore_rss_server, rss_review_entry
):
    appstore_rss_server.set_pages('104', [_app_metadata_entry('테스트 뱅킹'), *_page(rss_review_entry, 'p1', 3)])

    read = _read(appstore_rss_server, '104')

    assert (read.app_name, read.fetched, read.page_counts[0]) == ('테스트 뱅킹', 3, 3)
    assert all('im:rating' in entry for entry in read.entries)


# ========================================
# B. Asking an empty page again (Issue #130)
# ========================================

def test_read_feed_asks_an_empty_page_1_again_until_it_has_reviews(appstore_rss_server, rss_review_entry):
    """The 2026-11-26 outage as a client saw it: HTTP 200 without entries, then the reviews."""
    appstore_rss_server.set_pages('121', _page(rss_review_entry, 'p1'), _page(rss_review_entry, 'p2', 6))
    appstore_rss_server.answer_empty_first('121', 1, times=2)

    read = _read(appstore_rss_server, '121', pages=2, retry=RETRY)

    assert appstore_rss_server.requested_pages('121') == [1, 1, 1, 2]
    assert (read.page_counts, read.fetched, read.error) == ([PAGE_SIZE, 6], PAGE_SIZE + 6, None)
    assert (read.requests, read.empty_responses, read.recovered_pages) == (4, 2, 1)


def test_read_feed_gives_up_on_a_page_after_the_configured_retries(appstore_rss_server):
    read = _read(appstore_rss_server, '122', pages=2, retry=RETRY)

    # page 2 follows an empty page, not a full one: asked once, and its empty answer is not counted
    assert appstore_rss_server.requested_pages('122') == [1] * (RETRIES + 1) + [2]
    assert (read.page_counts, read.feed_empty) == ([0, 0], True)
    assert (read.requests, read.empty_responses, read.recovered_pages) == (RETRIES + 2, RETRIES + 1, 0)


def test_read_feed_asks_again_for_an_empty_page_after_a_full_one(appstore_rss_server, rss_review_entry):
    appstore_rss_server.set_pages('123', _page(rss_review_entry, 'p1'), _page(rss_review_entry, 'p2', 9))
    appstore_rss_server.answer_empty_first('123', 2, times=1)

    read = _read(appstore_rss_server, '123', pages=2, retry=RETRY)

    assert appstore_rss_server.requested_pages('123') == [1, 2, 2]
    assert (read.page_counts, read.recovered_pages) == ([PAGE_SIZE, 9], 1)


def test_read_feed_does_not_ask_again_for_the_empty_page_that_ends_the_feed(appstore_rss_server, rss_review_entry):
    """A partial page and empty pages after it are how the feed of a small app ends."""
    appstore_rss_server.set_pages('124', _page(rss_review_entry, 'p1', 6))

    read = _read(appstore_rss_server, '124', pages=3, retry=RETRY)

    assert appstore_rss_server.requested_pages('124') == [1, 2, 3]
    assert (read.page_counts, read.requests, read.empty_responses) == ([6, 0, 0], 3, 0)  # no outage signal
    assert read_outcome(read, PAGE_SIZE) == OUTCOME_OK


def test_read_feed_without_a_retry_policy_asks_each_page_once(appstore_rss_server, rss_review_entry):
    """The app_version backfill reads without one."""
    appstore_rss_server.set_pages('125', _page(rss_review_entry, 'p1'))
    appstore_rss_server.answer_empty_first('125', 1, times=1)

    read = _read(appstore_rss_server, '125', pages=1)

    assert appstore_rss_server.requested_pages('125') == [1]
    assert (read.page_counts, read.empty_responses, read.recovered_pages) == ([0], 1, 0)


def test_read_feed_waits_longer_before_each_retry(appstore_rss_server, rss_review_entry):
    appstore_rss_server.set_pages('126', _page(rss_review_entry, 'p1'))
    appstore_rss_server.answer_empty_first('126', 1, times=RETRIES)
    backoff = 0.05

    started = time.monotonic()
    read = _read(appstore_rss_server, '126', pages=1,
                 retry=EmptyPageRetry(retries=RETRIES, backoff_seconds=backoff, max_wait_seconds=BUDGET))

    waited = backoff * RETRIES * (RETRIES + 1) / 2  # 1, 2, ... RETRIES backoffs
    assert time.monotonic() - started >= waited
    assert (read.page_counts, read.recovered_pages) == ([PAGE_SIZE], 1)
    assert read.retry_wait_seconds == pytest.approx(waited)


def test_read_feed_stops_asking_again_once_the_wait_budget_would_be_passed(appstore_rss_server, rss_review_entry):
    """The first retry waits one backoff, within the budget; the second would wait two more."""
    appstore_rss_server.set_pages('127', _page(rss_review_entry, 'p1'))
    appstore_rss_server.answer_empty_first('127', 1, times=RETRIES)
    backoff = 0.05

    read = _read(appstore_rss_server, '127', pages=1,
                 retry=EmptyPageRetry(retries=RETRIES, backoff_seconds=backoff, max_wait_seconds=backoff))

    assert appstore_rss_server.requested_pages('127') == [1, 1]
    assert (read.page_counts, read.recovered_pages, read.retry_wait_seconds) == ([0], 0, backoff)


@pytest.mark.parametrize('page_counts, due', [
    ([], True),                 # page 1
    ([PAGE_SIZE], True),        # after a full page
    ([PAGE_SIZE, 6], False),    # after a partial page: the feed's own end
    ([0], False),               # after an empty page
])
def test_reviews_are_due_on_page_1_and_after_a_full_page(page_counts, due):
    assert reviews_due(page_counts, PAGE_SIZE) is due


# ========================================
# C. JSON that is not a feed (PR #131 review, item 5)
# ========================================

@pytest.mark.parametrize('body, shape', [
    (b'{"feed": null}', 'feed is NoneType'),
    (b'{}', 'feed is NoneType'),
    (b'[{"feed": {}}]', 'payload is list'),
    (b'{"feed": {"entry": "rss-answer-text"}}', 'entry is str'),
    (b'{"feed": {"entry": ["rss-answer-text"]}}', 'entry is list'),
])
def test_read_feed_keeps_the_pages_read_before_json_that_is_not_a_feed(
    appstore_rss_server, rss_review_entry, body, shape
):
    appstore_rss_server.set_pages('131', _page(rss_review_entry, 'p1'))
    appstore_rss_server.answer_body('131', 2, body)

    read = _read(appstore_rss_server, '131', pages=3, retry=RETRY)

    assert appstore_rss_server.requested_pages('131') == [1, 2]
    assert (read.fetched, read.page_counts) == (PAGE_SIZE, [PAGE_SIZE])
    assert read.error.startswith('page 2: FeedShapeError(') and shape in read.error
    assert 'rss-answer-text' not in read.error  # types only, never the answer
    assert read_outcome(read, PAGE_SIZE) == OUTCOME_ERROR


@pytest.mark.parametrize('read, outcome', [
    (FeedRead(page_counts=[PAGE_SIZE], stopped=True), OUTCOME_OK),            # max_reviews_per_app stop
    (FeedRead(page_counts=[6] + [0] * (PAGES - 1)), OUTCOME_OK),               # small app: the feed's own end
    (FeedRead(page_counts=[0] * PAGES), OUTCOME_FEED_EMPTY),                   # Hana EZ, or the RSS failing
    (FeedRead(page_counts=[0, PAGE_SIZE], stopped=True), OUTCOME_GAP),        # page 1 empty, page 2 full
    (FeedRead(page_counts=[0, 0, 6] + [0] * (PAGES - 3)), OUTCOME_GAP),        # reviews behind empty pages
    (FeedRead(page_counts=[3, PAGE_SIZE], stopped=True), OUTCOME_GAP),        # a partial page before the last
    (FeedRead(page_counts=[], error='page 1: ConnectionError()'), OUTCOME_ERROR),
    (FeedRead(page_counts=[4], error='page 2: HTTPError()'), OUTCOME_ERROR),
])
def test_read_outcome(read, outcome):
    read.entries = [{}] * sum(read.page_counts)
    assert read_outcome(read, PAGE_SIZE) == outcome
