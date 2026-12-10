"""App Store RSS reading shared by the routine crawl and the app_version backfill (Issue #127).

The reader runs over real HTTP against ``appstore_rss_server`` on 127.0.0.1, whose entries copy
the keys of the live customerreviews RSS JSON (``rss_review_entry``). The ``AppStoreCrawler``
tests use the real test database with Parquet writes off (``crawl_config``) and are in
``tests/integration/test_appstore_rss_integration.py``.
"""
from pathlib import Path

import pytest
import yaml
from src.crawlers.appstore_rss import FeedRead, read_feed, read_outcome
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
        timeout=CONFIG['global']['timeout'], delay=0,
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
