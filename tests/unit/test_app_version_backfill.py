"""app_version backfill from a store re-fetch (Issue #125).

Store payloads are shaped like real responses: App Store entries copy the keys of the
customerreviews RSS JSON (``rss_review_entry`` in conftest), Play reviews copy the dict the Play
review client returns (naive ``at``), and Play pages are batchexecute answers in the shape captured
from the live store (``play_review_item`` / ``play_reviews_server`` in conftest). Both fetchers are
driven over real HTTP against the local servers on 127.0.0.1. Play paging decisions are also
covered on their own through ``scan_play_page``.

The tests that run the backfill against the real test database are in
``tests/integration/test_app_version_backfill_integration.py``.
"""
import re
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import pytest
from uuid6 import uuid7

from src.crawlers.app_version_backfill import (
    REVIEWED_AT_SLACK,
    STOP_ALL_MATCHED,
    STOP_CAP_REACHED,
    STOP_EMPTY_PAGE,
    STOP_END_NOT_CONFIRMED,
    STOP_ERROR,
    STOP_EXHAUSTED,
    STOP_FEED_EMPTY,
    STOP_PAGE_LIMIT,
    STOP_PASSED_OLDEST_TARGET,
    AppTargets,
    FetchResult,
    confirm_play_end,
    fetch_appstore_versions,
    fetch_playstore_versions,
    load_settings,
    match_versions,
    play_end_stop_reason,
    play_stop_reason,
    scan_play_page,
)
from src.crawlers.appstore_crawler import AppStoreCrawler
from src.crawlers.appstore_rss import appstore_feed_complete, appstore_review_entries
from src.crawlers.playstore_crawler import PlayStoreCrawler
from tests.conftest import PLAY_REVIEW_AT, PlayAnswer, PlayReviewsServer
from src.models.enums import PlatformType

APPSTORE = PlatformType.APPSTORE
PLAYSTORE = PlatformType.PLAYSTORE
REVIEWED_AT = datetime(2026, 8, 10, 9, 0, tzinfo=timezone.utc)
CONFIG_PATH = str(Path(__file__).resolve().parents[2] / 'config' / 'crawler_config.yml')
SETTINGS = load_settings(CONFIG_PATH)
PAGE_SIZE = SETTINGS.appstore_rss_page_size

# App-metadata entry the RSS has put first on page 1 (appstore_review_entries drops it: no `im:rating`).
RSS_APP_METADATA_ENTRY = {
    'im:name': {'label': '테스트 뱅킹'},
    'title': {'label': '테스트 뱅킹 - 테스트은행'},
    'id': {
        'label': 'https://apps.apple.com/kr/app/id1067748687?uo=2',
        'attributes': {'im:id': '1067748687', 'im:bundleId': 'com.example.bank'},
    },
    'im:contentType': {'attributes': {'term': 'Application', 'label': '앱'}},
    'link': {'attributes': {
        'rel': 'alternate', 'type': 'text/html',
        'href': 'https://apps.apple.com/kr/app/id1067748687?uo=2',
    }},
}


def _play_review(review_id, version, at=datetime(2026, 8, 10, 9, 0)):
    """One review dict as playstore_reviews.review_from_item returns it."""
    return {
        'reviewId': review_id,
        'userName': '사용자',
        'score': 5,
        'content': '업데이트 후 로그인이 빨라졌어요',
        'at': at,
        'thumbsUpCount': 0,
        'replyContent': None,
        'repliedAt': None,
        'reviewCreatedVersion': version,
    }


def _full_page(rss_review_entry, prefix, *targets):
    """A full RSS page: the given (review_id, version) targets padded with other reviews."""
    entries = [rss_review_entry(rid, version) for rid, version in targets]
    entries += [rss_review_entry(f'{prefix}-{i}', '7.0.0') for i in range(PAGE_SIZE - len(entries))]
    return entries


def _appstore_target(platform_app_id, *review_ids):
    return AppTargets(uuid7(), APPSTORE, platform_app_id, {rid: REVIEWED_AT for rid in review_ids})


# ========================================
# A. FIELD EXTRACTION (shared with the crawlers)
# ========================================

def test_appstore_extractors_read_rss_entry(rss_review_entry):
    entry = rss_review_entry('14807491528', '7.3.16')

    assert AppStoreCrawler._extract_platform_review_id(entry) == '14807491528'
    assert AppStoreCrawler._extract_app_version(entry) == '7.3.16'
    assert AppStoreCrawler._extract_app_version(rss_review_entry('14807491528')) is None


def test_playstore_extractors_read_client_review():
    review = _play_review('65e580b6-c58a-41d6-9216-57445e548778', '2.3.1')

    assert PlayStoreCrawler._extract_platform_review_id(review) == '65e580b6-c58a-41d6-9216-57445e548778'
    assert PlayStoreCrawler._extract_app_version(review) == '2.3.1'
    assert PlayStoreCrawler._extract_app_version(_play_review('r', None)) is None


def test_appstore_review_entries_drops_app_metadata_and_wraps_single_entry(rss_review_entry):
    reviews = [rss_review_entry('1', '7.3.16'), rss_review_entry('2', '7.3.15')]

    assert appstore_review_entries({'feed': {'entry': [RSS_APP_METADATA_ENTRY, *reviews]}}) == reviews
    assert appstore_review_entries({'feed': {'entry': reviews[0]}}) == [reviews[0]]
    assert appstore_review_entries({'feed': {'entry': RSS_APP_METADATA_ENTRY}}) == []
    assert appstore_review_entries({'feed': {'author': {'name': {'label': 'iTunes Store'}}}}) == []


def test_match_versions_keeps_target_ids_only_with_or_without_version(rss_review_entry):
    appstore_found = match_versions(
        APPSTORE,
        [RSS_APP_METADATA_ENTRY, rss_review_entry('1', '7.3.16'), rss_review_entry('2'),
         rss_review_entry('9', '7.0.0')],
        {'1', '2', '3'},
    )
    play_found = match_versions(
        PLAYSTORE,
        [_play_review('a', '2.3.1'), _play_review('b', None), _play_review('z', '2.0.0')],
        {'a', 'b', 'c'},
    )

    assert appstore_found == {'1': '7.3.16', '2': None}
    assert play_found == {'a': '2.3.1', 'b': None}


# ========================================
# B. APP STORE: is the read complete?
# ========================================

@pytest.mark.parametrize('page_counts, complete', [
    ([PAGE_SIZE] * 10, True),                        # the whole window, every page full
    ([6] + [0] * 9, True),                            # small app (1187184693 has 6 reviews)
    ([42] + [0] * 9, True),                           # small app (718821674 has 42)
    ([PAGE_SIZE, PAGE_SIZE, 20] + [0] * 7, True),     # the feed ends on a partial page
    ([PAGE_SIZE, PAGE_SIZE, 20], True),
    ([0] * 10, False),                                # every page empty
    ([0, 0, PAGE_SIZE, PAGE_SIZE] + [0] * 6, False),  # observed outage: 1-2 and 5-10 empty
    ([PAGE_SIZE, PAGE_SIZE] + [0] * 8, False),        # empty pages after a full page
    ([PAGE_SIZE, 30, PAGE_SIZE], False),              # a partial page in the middle
])
def test_appstore_feed_complete(page_counts, complete):
    assert appstore_feed_complete(page_counts, PAGE_SIZE) is complete


# ========================================
# C. APP STORE FETCH over real HTTP
# ========================================

@pytest.fixture
def rss_settings(appstore_rss_server):
    return replace(SETTINGS, appstore_reviews_rss_url=appstore_rss_server.url_template, delay_seconds=0)


def test_fetch_appstore_reads_past_gap_pages(appstore_rss_server, rss_settings, rss_review_entry):
    """Pages 1-2 and 5-10 empty, 3-4 full: the 2026-11-26 outage pattern."""
    appstore_rss_server.set_pages(
        '111', [], [],
        _full_page(rss_review_entry, 'p3', ('t3', '7.3.16')),
        _full_page(rss_review_entry, 'p4'),
    )

    result = fetch_appstore_versions(_appstore_target('111', 't3', 'gone'), rss_settings)

    assert result.found == {'t3': '7.3.16'}
    assert appstore_rss_server.requested_pages('111') == list(range(1, SETTINGS.appstore_pages + 1))
    assert (result.fetched, result.empty_pages) == (2 * PAGE_SIZE, SETTINGS.appstore_pages - 2)
    assert (result.stop_reason, result.complete, result.error) == (STOP_PAGE_LIMIT, False, None)


def test_fetch_appstore_stops_once_every_target_matched(appstore_rss_server, rss_settings, rss_review_entry):
    appstore_rss_server.set_pages(
        '222', _full_page(rss_review_entry, 'p1', ('a', '7.3.16'), ('b', None)),
        _full_page(rss_review_entry, 'p2'),
    )

    result = fetch_appstore_versions(_appstore_target('222', 'a', 'b'), rss_settings)

    assert appstore_rss_server.requested_pages('222') == [1]
    assert result.found == {'a': '7.3.16', 'b': None}
    assert (result.stop_reason, result.complete) == (STOP_ALL_MATCHED, True)


def test_fetch_appstore_http_error_names_the_page(appstore_rss_server, rss_settings, rss_review_entry):
    appstore_rss_server.set_pages('333', _full_page(rss_review_entry, 'p1', ('a', '7.3.16')))
    appstore_rss_server.fail('333', 2, status=500)

    result = fetch_appstore_versions(_appstore_target('333', 'a', 'b'), rss_settings)

    assert appstore_rss_server.requested_pages('333') == [1, 2]
    assert result.found == {'a': '7.3.16'}
    assert (result.stop_reason, result.complete) == (STOP_ERROR, False)
    assert result.error is not None
    assert result.error.startswith('page 2: HTTPError(') and '500' in result.error


def test_fetch_appstore_all_empty_is_feed_empty(appstore_rss_server, rss_settings):
    result = fetch_appstore_versions(_appstore_target('444', 'a'), rss_settings)

    assert (result.fetched, result.empty_pages) == (0, SETTINGS.appstore_pages)
    assert (result.stop_reason, result.complete, result.error) == (STOP_FEED_EMPTY, False, None)


def test_fetch_appstore_partial_last_page_confirms_missing(appstore_rss_server, rss_settings, rss_review_entry):
    """A small app: one partial page, then the feed's own end."""
    appstore_rss_server.set_pages('555', [rss_review_entry(f'r{i}', '1.0.0') for i in range(6)])

    result = fetch_appstore_versions(_appstore_target('555', 'r1', 'deleted'), rss_settings)

    assert result.found == {'r1': '1.0.0'}
    assert (result.stop_reason, result.complete) == (STOP_PAGE_LIMIT, True)


def test_fetch_appstore_empty_pages_after_full_page_stay_unverified(
    appstore_rss_server, rss_settings, rss_review_entry
):
    appstore_rss_server.set_pages('666', _full_page(rss_review_entry, 'p1', ('a', '7.3.16')))

    result = fetch_appstore_versions(_appstore_target('666', 'a', 'maybe-on-page-2'), rss_settings)

    assert (result.stop_reason, result.complete) == (STOP_PAGE_LIMIT, False)


# ========================================
# D. PLAY PAGING DECISIONS
# ========================================

def _stop(**overrides):
    """A mid-paging state that continues: 2 of 5 targets matched, 400 of 3000 fetched."""
    args: dict[str, Any] = dict(
        target_times=[REVIEWED_AT] * 5, matched=2, fetched=400, max_reviews=3000,
        last_page_size=200, has_next_page=True, oldest_fetched=REVIEWED_AT,
    )
    args.update(overrides)
    return play_stop_reason(**args)


@pytest.mark.parametrize('overrides, expected', [
    ({}, None),
    ({'matched': 5}, STOP_ALL_MATCHED),
    # The page that matched the last target may also be the last page.
    ({'matched': 5, 'has_next_page': False}, STOP_ALL_MATCHED),
    ({'oldest_fetched': REVIEWED_AT - REVIEWED_AT_SLACK - timedelta(seconds=1)}, STOP_PASSED_OLDEST_TARGET),
    # Within the slack a shifted reviewed_at may still be ahead, so paging goes on.
    ({'oldest_fetched': REVIEWED_AT - timedelta(hours=9)}, None),
    ({'oldest_fetched': None, 'last_page_size': 0, 'fetched': 0, 'has_next_page': False}, STOP_FEED_EMPTY),
    ({'last_page_size': 0, 'has_next_page': False}, STOP_EMPTY_PAGE),
    ({'last_page_size': 120, 'has_next_page': False}, STOP_EXHAUSTED),
    ({'fetched': 3000}, STOP_CAP_REACHED),
    ({'fetched': 2800}, None),
])
def test_play_stop_reason(overrides, expected):
    assert _stop(**overrides) == expected


def test_play_stop_reason_waits_for_the_oldest_target():
    """Paging stops only past the oldest target, not past the newest one."""
    newest, oldest = REVIEWED_AT, REVIEWED_AT - timedelta(days=200)

    assert _stop(target_times=[newest, oldest], matched=1, oldest_fetched=newest - timedelta(days=30)) is None
    assert _stop(target_times=[newest, oldest], matched=1, oldest_fetched=oldest - timedelta(days=2)) == (
        STOP_PASSED_OLDEST_TARGET
    )


def _play_target(**reviewed_at):
    return AppTargets(uuid7(), PLAYSTORE, 'com.example.bank', reviewed_at)


def test_scan_play_first_page_empty_is_feed_empty_and_unverified():
    """Play answers an app with no review, or an app id it does not know, with an empty page."""
    result = FetchResult()

    stop = scan_play_page(result, [], False, _play_target(a=REVIEWED_AT), max_reviews=3000)

    assert (stop, result.complete, result.fetched, result.empty_pages) == (STOP_FEED_EMPTY, False, 0, 1)


def test_scan_play_empty_page_after_reviews_is_unverified():
    target = _play_target(a=REVIEWED_AT, b=REVIEWED_AT)
    result = FetchResult()

    assert scan_play_page(result, [_play_review('a', '2.3.1')], True, target, max_reviews=3000) is None
    assert scan_play_page(result, [], False, target, max_reviews=3000) == STOP_EMPTY_PAGE
    assert (result.found, result.complete) == ({'a': '2.3.1'}, False)


def test_scan_play_last_page_is_only_provisionally_exhausted():
    """A page with reviews and no next-page token is not taken as the end before a re-request."""
    result = FetchResult()

    stop = scan_play_page(
        result, [_play_review('a', '2.3.1'), _play_review('x', None)], False,
        _play_target(a=REVIEWED_AT, deleted=REVIEWED_AT), max_reviews=3000,
    )

    assert (stop, result.complete, result.found) == (STOP_EXHAUSTED, False, {'a': '2.3.1'})


@pytest.mark.parametrize('first_ids, first_has_next_page, second_ids, second_has_next_page, expected', [
    (['r1', 'r2', 'r3'], False, ['r1', 'r2', 'r3'], False, STOP_EXHAUSTED),
    (['r1', 'r2', 'r3'], False, ['r3', 'r1', 'r2'], False, STOP_EXHAUSTED),
    # The first answer was short; the second is whole.
    (['r1', 'r2'], False, ['r1', 'r2', 'r3'], False, STOP_END_NOT_CONFIRMED),
    (['r1', 'r2', 'r3'], False, ['r1', 'r2'], False, STOP_END_NOT_CONFIRMED),
    (['r1', 'r2', 'r3'], False, ['r1', 'r2', 'r9'], False, STOP_END_NOT_CONFIRMED),
    (['r1', 'r2', 'r3'], False, ['r1', 'r2', 'r3'], True, STOP_END_NOT_CONFIRMED),
    (['r1', 'r2', 'r3'], False, [], False, STOP_END_NOT_CONFIRMED),
    ([], False, [], False, STOP_END_NOT_CONFIRMED),
    (['r1'], True, ['r1'], False, STOP_END_NOT_CONFIRMED),
])
def test_play_end_stop_reason(first_ids, first_has_next_page, second_ids, second_has_next_page, expected):
    assert play_end_stop_reason(first_ids, first_has_next_page, second_ids, second_has_next_page) == expected


def _last_page_scanned(page, target):
    """``result`` after scan_play_page saw ``page`` arrive with no next-page token."""
    result = FetchResult()
    assert scan_play_page(result, page, False, target, max_reviews=3000) == STOP_EXHAUSTED
    return result


def test_confirm_play_end_same_answer_twice_confirms_missing():
    page = [_play_review('a', '2.3.1'), _play_review('x', None)]
    target = _play_target(a=REVIEWED_AT, deleted=REVIEWED_AT)
    result = _last_page_scanned(page, target)

    stop = confirm_play_end(result, page, [dict(review) for review in page], False, target)

    assert (stop, result.complete, result.found, result.fetched) == (STOP_EXHAUSTED, True, {'a': '2.3.1'}, 2)


@pytest.mark.parametrize('second_page, second_has_next_page', [
    ([_play_review('a', '2.3.1'), _play_review('x', None)], True),   # a token appeared
    ([_play_review('a', '2.3.1')], False),                           # fewer reviews
    ([], False),                                                     # the re-request failed
])
def test_confirm_play_end_rejects_a_different_second_answer(second_page, second_has_next_page):
    page = [_play_review('a', '2.3.1'), _play_review('x', None)]
    target = _play_target(a=REVIEWED_AT, deleted=REVIEWED_AT)
    result = _last_page_scanned(page, target)

    stop = confirm_play_end(result, page, second_page, second_has_next_page, target)

    assert (stop, result.complete) == (STOP_END_NOT_CONFIRMED, False)


def test_confirm_play_end_merges_targets_from_the_second_answer():
    """The first answer was cut short; the second holds one more target but not all of them."""
    first = [_play_review('a', '2.3.1')]
    second = [_play_review('a', '2.3.1'), _play_review('b', '2.3.0')]
    target = _play_target(a=REVIEWED_AT, b=REVIEWED_AT, deleted=REVIEWED_AT)
    result = _last_page_scanned(first, target)

    stop = confirm_play_end(result, first, second, False, target)

    assert (stop, result.complete) == (STOP_END_NOT_CONFIRMED, False)
    assert result.found == {'a': '2.3.1', 'b': '2.3.0'}


def test_confirm_play_end_all_matched_after_merge():
    first = [_play_review('a', '2.3.1')]
    second = [_play_review('a', '2.3.1'), _play_review('b', '2.3.0')]
    target = _play_target(a=REVIEWED_AT, b=REVIEWED_AT)
    result = _last_page_scanned(first, target)

    assert confirm_play_end(result, first, second, False, target) == STOP_ALL_MATCHED
    assert (result.complete, result.found) == (True, {'a': '2.3.1', 'b': '2.3.0'})


def test_scan_play_cap_leaves_targets_unverified():
    result = FetchResult()
    page = [_play_review(f'x{i}', '1.0.0') for i in range(200)]

    stop = scan_play_page(result, page, True, _play_target(a=REVIEWED_AT), max_reviews=200)

    assert (stop, result.complete) == (STOP_CAP_REACHED, False)


def test_scan_play_pages_on_until_past_the_oldest_target():
    target = _play_target(new=REVIEWED_AT, old=REVIEWED_AT - timedelta(days=200))
    result = FetchResult()
    # Naive local times, as the Play client builds them; the test host runs in UTC.
    between = [_play_review('new', '3.0.0', at=datetime(2026, 5, 1, 9, 0))]
    older = [_play_review('x', '1.0.0', at=datetime(2025, 12, 1, 9, 0))]

    assert scan_play_page(result, between, True, target, max_reviews=3000) is None
    assert scan_play_page(result, older, True, target, max_reviews=3000) == STOP_PASSED_OLDEST_TARGET
    assert (result.complete, result.found, result.fetched) == (True, {'new': '3.0.0'}, 2)


def test_scan_play_stops_once_every_target_matched():
    result = FetchResult()

    stop = scan_play_page(
        result, [_play_review('a', '2.3.1'), _play_review('b', None)], True,
        _play_target(a=REVIEWED_AT, b=REVIEWED_AT), max_reviews=3000,
    )

    assert (stop, result.complete) == (STOP_ALL_MATCHED, True)


# ========================================
# D2. PLAY FETCH OVER HTTP (play_reviews_server)
# ========================================

PLAY_PAGE_SIZE = 3


@pytest.fixture
def play_settings(backfill_config):
    """Backfill settings with Play pointed at play_reviews_server, three reviews per page."""
    return replace(load_settings(backfill_config), playstore_page_size=PLAY_PAGE_SIZE)


def _serve_play(server, play_review_item, count, app_id='com.example.bank'):
    """``count`` reviews p0, p1, ... newest first, review p{i} written against version 2.{i}.0."""
    server.set_reviews(app_id, [play_review_item(f'p{i}', f'2.{i}.0', at=PLAY_REVIEW_AT - i) for i in range(count)])


def test_fetch_playstore_follows_tokens_until_every_target_matched(
    play_reviews_server, play_settings, play_review_item
):
    _serve_play(play_reviews_server, play_review_item, 7)

    result = fetch_playstore_versions(_play_target(p1=REVIEWED_AT, p4=REVIEWED_AT), play_settings)

    assert (result.stop_reason, result.complete, result.error) == (STOP_ALL_MATCHED, True, None)
    assert (result.found, result.fetched) == ({'p1': '2.1.0', 'p4': '2.4.0'}, 6)
    [first, second] = play_reviews_server.requests_for('com.example.bank')
    assert first == (PLAY_PAGE_SIZE, None) and second[0] == PLAY_PAGE_SIZE and second[1] is not None


def test_fetch_playstore_confirms_the_end_with_a_second_request(
    play_reviews_server, play_settings, play_review_item
):
    _serve_play(play_reviews_server, play_review_item, 4)  # page 2 holds p3 alone, without a token

    result = fetch_playstore_versions(_play_target(p3=REVIEWED_AT, gone=REVIEWED_AT), play_settings)

    assert (result.stop_reason, result.complete, result.found) == (STOP_EXHAUSTED, True, {'p3': '2.3.0'})
    requests = play_reviews_server.requests_for('com.example.bank')
    assert len(requests) == 3 and requests[1] == requests[2]  # the last page, asked twice alike


def test_fetch_playstore_end_is_not_confirmed_when_the_second_answer_has_a_token(
    play_reviews_server, play_settings, play_review_item
):
    _serve_play(play_reviews_server, play_review_item, 4)  # page 2 holds p3 alone, without a token
    again_with_token = PlayReviewsServer.envelope(
        play_settings.playstore_client.rpc_id,
        PlayReviewsServer.page_payload([play_review_item('p3', '2.3.0', at=PLAY_REVIEW_AT - 3)], 'tok-more'),
    )
    play_reviews_server.push('com.example.bank', PlayAnswer(), PlayAnswer(), PlayAnswer(body=again_with_token))

    result = fetch_playstore_versions(_play_target(p3=REVIEWED_AT, gone=REVIEWED_AT), play_settings)

    assert (result.stop_reason, result.complete, result.found) == (STOP_END_NOT_CONFIRMED, False, {'p3': '2.3.0'})
    requests = play_reviews_server.requests_for('com.example.bank')
    assert len(requests) == 3 and requests[1] == requests[2]


@pytest.mark.parametrize('answers, failed_page, found', [
    ([PlayAnswer(status=404)], 1, {}),
    ([PlayAnswer(body='not a batchexecute answer')], 1, {}),
    ([PlayAnswer(), PlayAnswer(status=404)], 2, {'p1': '2.1.0'}),
    # Page 2 (p3, no token) is read; asking for it the second time fails.
    ([PlayAnswer(), PlayAnswer(), PlayAnswer(status=404)], 2, {'p1': '2.1.0', 'p3': '2.3.0'}),
])
def test_fetch_playstore_failed_request_is_an_error_keeping_earlier_matches(
    answers, failed_page, found, play_reviews_server, play_settings, play_review_item
):
    _serve_play(play_reviews_server, play_review_item, 4)
    play_reviews_server.push('com.example.bank', *answers)

    result = fetch_playstore_versions(
        _play_target(p1=REVIEWED_AT, p3=REVIEWED_AT, gone=REVIEWED_AT), play_settings
    )

    assert (result.stop_reason, result.complete, result.found) == (STOP_ERROR, False, found)
    assert result.error.startswith(f'page {failed_page}: PlayReviewsError(')
    assert len(play_reviews_server.requests_for('com.example.bank')) == len(answers)


def test_fetch_playstore_server_errors_are_retried_before_the_error(
    play_reviews_server, play_settings, play_review_item
):
    _serve_play(play_reviews_server, play_review_item, 4)
    attempts = play_settings.playstore_client.max_retries + 1
    play_reviews_server.push('com.example.bank', *[PlayAnswer(status=500)] * attempts)

    result = fetch_playstore_versions(_play_target(p1=REVIEWED_AT), play_settings)

    assert result.stop_reason == STOP_ERROR and f'{attempts} attempts failed' in result.error
    assert len(play_reviews_server.requests_for('com.example.bank')) == attempts


# ========================================
# E. SETTINGS
# ========================================

def test_load_settings_reads_crawler_config():
    assert SETTINGS.appstore_pages > 0
    assert SETTINGS.appstore_rss_page_size > 0
    assert SETTINGS.appstore_max_consecutive_empty_feeds > 0
    assert 0 < SETTINGS.playstore_page_size <= SETTINGS.playstore_max_reviews_per_app
    assert SETTINGS.delay_seconds >= 0
    assert '{page}' in SETTINGS.appstore_reviews_rss_url
    assert {'{language}', '{country}'} <= set(re.findall(r'\{\w+\}', SETTINGS.playstore_client.url_template))
    assert SETTINGS.playstore_client.timeout_seconds == SETTINGS.timeout_seconds


def test_load_settings_fails_on_missing_backfill_key(tmp_path):
    config = tmp_path / 'crawler_config.yml'
    config.write_text(
        'global: {delay_between_requests: 2, timeout: 30}\n'
        'appstore: {country: kr, pages_to_crawl: 10, reviews_rss_url: "http://127.0.0.1/{page}",\n'
        '           rss_page_size: 50, max_consecutive_empty_feeds: 3}\n'
        'playstore: {language: ko, country: kr, backfill_page_size: 200}\n',
        encoding='utf-8',
    )

    with pytest.raises(KeyError, match='backfill_max_reviews_per_app'):
        load_settings(str(config))
