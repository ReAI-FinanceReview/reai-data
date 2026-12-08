"""app_version backfill from a store re-fetch (Issue #125), against the real test database.

Store payloads are shaped like real responses: App Store entries copy the keys of the
customerreviews RSS JSON (``rss_review_entry`` in conftest), Play reviews copy the dict the Play
review client returns (naive ``at``), and Play pages are batchexecute answers in the shape captured
from the live store (``play_review_item`` / ``play_reviews_server`` in conftest). Both fetchers are
driven over real HTTP against the local servers on 127.0.0.1, and the database is the real test
database.

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_app_version_backfill.py``.
"""
import threading
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
from sqlalchemy import text
from uuid6 import uuid7

from src.crawlers.app_version_backfill import (
    PLATFORM_ORDER,
    STOP_ALL_MATCHED,
    STOP_ERROR,
    STOP_EXHAUSTED,
    STOP_FEED_EMPTY,
    STOP_PAGE_LIMIT,
    STOP_SKIPPED_AFTER_EMPTY_FEEDS,
    FetchResult,
    confirm_play_end,
    backfill_app_versions,
    count_targets_without_app,
    load_settings,
    load_targets,
    match_versions,
    scan_play_page,
    settle_app,
)
from src.crawlers.appstore_rss import appstore_review_entries
from tests.conftest import PlayAnswer
from src.models.apps import App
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


# ========================================
# F. DATABASE: targets and updates (rollback-only session)
# ========================================

def _seed_app(session, platform_type):
    app = App(
        app_id=uuid7(),
        platform_app_id=f'backfill-{uuid7()}',
        platform_type=platform_type,
        name='Backfill App',
    )
    session.add(app)
    session.flush()
    return app.app_id


OLD_UPDATED_AT = datetime(2026, 1, 1, tzinfo=timezone.utc)


def _seed_review(session, app_id, platform_type, platform_review_id, app_version=None,
                 reviewed_at=REVIEWED_AT):
    session.execute(
        text("""
            INSERT INTO app_reviews (
                review_id, app_id, platform_type, platform_review_id,
                review_text, rating, app_version, reviewed_at, updated_at
            ) VALUES (
                :review_id, :app_id, :platform_type, :platform_review_id,
                '리뷰 본문', 4, :app_version, :reviewed_at, :updated_at
            )
        """),
        {
            'review_id': uuid7(), 'app_id': app_id, 'platform_type': platform_type.value,
            'platform_review_id': platform_review_id, 'app_version': app_version,
            'reviewed_at': reviewed_at, 'updated_at': OLD_UPDATED_AT,
        },
    )


def _stored(session, app_id, column='app_version'):
    rows = session.execute(
        text(f"SELECT platform_review_id, {column} FROM app_reviews WHERE app_id = :app_id"),
        {'app_id': app_id},
    ).all()
    return dict(rows)


def _target(session, app_id, platforms=PLATFORM_ORDER):
    return next(t for t in load_targets(session, platforms) if t.app_id == app_id)


def _seed_appstore_app(session):
    """r1/r2 lack a version the RSS has, r3 already has one, r4 is no longer in the RSS."""
    app_id = _seed_app(session, APPSTORE)
    _seed_review(session, app_id, APPSTORE, 'r1')
    _seed_review(session, app_id, APPSTORE, 'r2')
    _seed_review(session, app_id, APPSTORE, 'r3', app_version='7.0.0')
    _seed_review(session, app_id, APPSTORE, 'r4')
    return app_id


def _appstore_fetch(rss_review_entry, target, complete):
    """One RSS page with r1/r2/r3 and a stranger; ``complete`` as fetch_appstore_versions decided."""
    entries = appstore_review_entries({'feed': {'entry': [
        RSS_APP_METADATA_ENTRY,
        rss_review_entry('r1', '7.3.16'),
        rss_review_entry('r2', '7.3.15'),
        rss_review_entry('r3', '7.3.16'),
        rss_review_entry('other', '7.3.16'),
    ]}})
    return FetchResult(
        found=match_versions(APPSTORE, entries, target.reviewed_at),
        fetched=len(entries),
        empty_pages=0 if complete else 1,
        stop_reason=STOP_PAGE_LIMIT,
        complete=complete,
    )


@pytest.mark.requires_db
def test_dry_run_reports_would_update_and_writes_nothing(test_db_session, rss_review_entry):
    app_id = _seed_appstore_app(test_db_session)
    target = _target(test_db_session, app_id)

    result = settle_app(test_db_session, target, _appstore_fetch(rss_review_entry, target, True), apply=False)

    assert set(target.reviewed_at) == {'r1', 'r2', 'r4'}
    assert (result.targets, result.fetched, result.matched) == (3, 4, 2)
    assert (result.matched_with_version, result.updated) == (2, 2)
    assert (result.unmatched_confirmed, result.unverified) == (1, 0)
    assert _stored(test_db_session, app_id) == {'r1': None, 'r2': None, 'r3': '7.0.0', 'r4': None}


@pytest.mark.requires_db
def test_incomplete_read_counts_unmatched_as_unverified(test_db_session, rss_review_entry):
    app_id = _seed_appstore_app(test_db_session)
    target = _target(test_db_session, app_id)

    result = settle_app(test_db_session, target, _appstore_fetch(rss_review_entry, target, False), apply=False)

    assert (result.matched, result.unmatched_confirmed, result.unverified) == (2, 0, 1)


@pytest.mark.requires_db
def test_dry_run_count_skips_rows_filled_after_targets_were_loaded(test_db_session, rss_review_entry):
    """would_update uses the same `app_version IS NULL` guard as the UPDATE."""
    app_id = _seed_appstore_app(test_db_session)
    target = _target(test_db_session, app_id)
    test_db_session.execute(
        text("UPDATE app_reviews SET app_version = '7.3.0' WHERE app_id = :app_id AND platform_review_id = 'r1'"),
        {'app_id': app_id},
    )

    result = settle_app(test_db_session, target, _appstore_fetch(rss_review_entry, target, True), apply=False)

    assert (result.matched_with_version, result.updated) == (2, 1)


@pytest.mark.requires_db
def test_apply_fills_only_null_rows_and_rerun_is_idempotent(test_db_session, rss_review_entry):
    app_id = _seed_appstore_app(test_db_session)
    target = _target(test_db_session, app_id)
    fetch = _appstore_fetch(rss_review_entry, target, True)

    first = settle_app(test_db_session, target, fetch, apply=True)
    after_first = _stored(test_db_session, app_id)

    assert first.updated == 2
    assert after_first == {'r1': '7.3.16', 'r2': '7.3.15', 'r3': '7.0.0', 'r4': None}

    # A re-run only sees the row still NULL, and the store still does not return it.
    rerun_target = _target(test_db_session, app_id)
    rerun = settle_app(test_db_session, rerun_target, _appstore_fetch(rss_review_entry, rerun_target, True), apply=True)
    # Replaying the first run's matches cannot overwrite what it wrote.
    replay = settle_app(test_db_session, target, fetch, apply=True)

    assert set(rerun_target.reviewed_at) == {'r4'}
    assert (rerun.targets, rerun.matched, rerun.updated, rerun.unmatched_confirmed) == (1, 0, 0, 1)
    assert replay.updated == 0
    assert _stored(test_db_session, app_id) == after_first


@pytest.mark.requires_db
def test_apply_stamps_updated_at_on_filled_rows_only(test_db_session, rss_review_entry):
    app_id = _seed_appstore_app(test_db_session)
    target = _target(test_db_session, app_id)
    transaction_start = test_db_session.execute(text("SELECT NOW()")).scalar_one()

    settle_app(test_db_session, target, _appstore_fetch(rss_review_entry, target, True), apply=True)

    updated_at = _stored(test_db_session, app_id, column='updated_at')
    assert updated_at['r1'] == updated_at['r2'] == transaction_start > OLD_UPDATED_AT
    assert updated_at['r3'] == updated_at['r4'] == OLD_UPDATED_AT


@pytest.mark.requires_db
def test_play_matches_without_version_and_unmatched_are_counted_not_written(test_db_session):
    app_id = _seed_app(test_db_session, PLAYSTORE)
    for review_id in ('p1', 'p2', 'p3'):
        _seed_review(test_db_session, app_id, PLAYSTORE, review_id)
    target = _target(test_db_session, app_id)
    page = [_play_review('p1', '2.3.1'), _play_review('p2', None), _play_review('other', '2.3.1')]
    fetch = FetchResult()
    scan_play_page(fetch, page, False, target, max_reviews=3000)
    confirm_play_end(fetch, page, list(page), False, target)  # the same last page twice

    result = settle_app(test_db_session, target, fetch, apply=True)

    assert (result.targets, result.matched, result.matched_with_version) == (3, 2, 1)
    assert (result.updated, result.unmatched_confirmed, result.unverified) == (1, 1, 0)
    assert result.stop_reason == STOP_EXHAUSTED
    assert _stored(test_db_session, app_id) == {'p1': '2.3.1', 'p2': None, 'p3': None}


@pytest.mark.requires_db
def test_load_targets_orders_appstore_first_and_filters_platform(test_db_session):
    play_app = _seed_app(test_db_session, PLAYSTORE)
    appstore_app = _seed_app(test_db_session, APPSTORE)
    older = REVIEWED_AT - timedelta(days=400)
    _seed_review(test_db_session, play_app, PLAYSTORE, 'play-null', reviewed_at=older)
    _seed_review(test_db_session, play_app, PLAYSTORE, 'play-set', app_version='1.0.0')
    _seed_review(test_db_session, appstore_app, APPSTORE, 'as-null')
    ours = {play_app, appstore_app}

    all_targets = [t for t in load_targets(test_db_session, PLATFORM_ORDER) if t.app_id in ours]
    play_only = [t for t in load_targets(test_db_session, (PLAYSTORE,)) if t.app_id in ours]

    assert [t.app_id for t in all_targets] == [appstore_app, play_app]
    assert [t.platform_type for t in all_targets] == [APPSTORE, PLAYSTORE]
    assert all_targets[1].reviewed_at == {'play-null': older}
    assert [t.app_id for t in play_only] == [play_app]


@pytest.mark.requires_db
def test_rows_without_an_app_are_counted_not_targeted(test_db_session):
    before_all = count_targets_without_app(test_db_session, PLATFORM_ORDER)
    before_play = count_targets_without_app(test_db_session, (PLAYSTORE,))
    missing_app_id = uuid7()
    _seed_review(test_db_session, missing_app_id, APPSTORE, 'orphan')

    assert count_targets_without_app(test_db_session, PLATFORM_ORDER) == before_all + 1
    assert count_targets_without_app(test_db_session, (PLAYSTORE,)) == before_play
    assert all(t.app_id != missing_app_id for t in load_targets(test_db_session, PLATFORM_ORDER))


# ========================================
# G. THE WHOLE BACKFILL: own connection, local RSS server, committed rows
# ========================================

@pytest.mark.requires_db
def test_backfill_dry_run_changes_nothing_seen_from_another_connection(
    backfill_db, backfill_config, appstore_rss_server, rss_review_entry
):
    app_id = backfill_db.seed_app(APPSTORE, '1000001', [('a', None), ('b', None), ('c', '6.0.0')])
    appstore_rss_server.set_pages('1000001', _full_page(rss_review_entry, 'p1', ('a', '7.3.16'), ('b', '7.3.15')))

    report = backfill_app_versions(backfill_config, (APPSTORE,), apply=False)

    (app,) = report.apps
    assert (app.platform_app_id, app.updated, app.stop_reason) == ('1000001', 2, STOP_ALL_MATCHED)
    assert backfill_db.versions(app_id) == {'a': None, 'b': None, 'c': '6.0.0'}


@pytest.mark.requires_db
def test_backfill_apply_commits_each_app_before_a_later_app_fails(
    backfill_db, backfill_config, appstore_rss_server, rss_review_entry
):
    first = backfill_db.seed_app(APPSTORE, '1000001', [('a', None)])
    later = backfill_db.seed_app(APPSTORE, '1000002', [('z', None)])
    appstore_rss_server.set_pages('1000001', _full_page(rss_review_entry, 'p1', ('a', '7.3.16')))
    appstore_rss_server.fail('1000002', 1, status=500)

    report = backfill_app_versions(backfill_config, (APPSTORE,), apply=True)

    assert [(a.platform_app_id, a.updated, a.stop_reason) for a in report.apps] == [
        ('1000001', 1, STOP_ALL_MATCHED), ('1000002', 0, STOP_ERROR),
    ]
    assert report.has_errors
    assert (report.apps[1].error or '').startswith('page 1:')
    assert backfill_db.versions(first) == {'a': '7.3.16'}
    assert backfill_db.versions(later) == {'z': None}


@pytest.mark.requires_db
def test_backfill_isolates_an_app_whose_update_fails(
    backfill_db, backfill_config, appstore_rss_server, rss_review_entry
):
    """Another transaction holds the middle app's rows, so its UPDATE hits lock_timeout."""
    first = backfill_db.seed_app(APPSTORE, '1000001', [('a', None)])
    failing = backfill_db.seed_app(APPSTORE, '1000002', [('b1', None), ('b2', None)])
    later = backfill_db.seed_app(APPSTORE, '1000003', [('c', None)])
    appstore_rss_server.set_pages('1000001', _full_page(rss_review_entry, 'p1', ('a', '7.3.16')))
    appstore_rss_server.set_pages('1000002', _full_page(rss_review_entry, 'q1', ('b1', '7.3.16'), ('b2', '7.3.15')))
    appstore_rss_server.set_pages('1000003', _full_page(rss_review_entry, 'r1', ('c', '7.3.14')))

    with backfill_db.engine.begin() as other_writer:
        other_writer.execute(
            text("SELECT 1 FROM app_reviews WHERE app_id = :app_id FOR UPDATE"), {'app_id': failing}
        )
        report = backfill_app_versions(backfill_config, (APPSTORE,), apply=True)

    assert [(a.platform_app_id, a.updated, a.stop_reason) for a in report.apps] == [
        ('1000001', 1, STOP_ALL_MATCHED), ('1000002', 0, STOP_ERROR), ('1000003', 1, STOP_ALL_MATCHED),
    ]
    failed = report.apps[1]
    assert 'lock timeout' in (failed.error or '')
    assert (failed.matched, failed.unmatched_confirmed, failed.unverified) == (0, 0, 2)
    assert report.has_errors
    assert backfill_db.versions(first) == {'a': '7.3.16'}
    assert backfill_db.versions(failing) == {'b1': None, 'b2': None}
    assert backfill_db.versions(later) == {'c': '7.3.14'}


@pytest.mark.requires_db
@pytest.mark.parametrize('apply', [False, True])
def test_backfill_holds_no_transaction_while_waiting_on_the_store(
    apply, backfill_db, backfill_config, appstore_rss_server, rss_review_entry
):
    backfill_db.seed_app(APPSTORE, '1000001', [('a', None), ('b', None)])
    backfill_db.seed_app(APPSTORE, '1000002', [('c', None)])
    appstore_rss_server.set_pages('1000001', _full_page(rss_review_entry, 'p1', ('a', '7.3.16')))
    appstore_rss_server.set_pages('1000002', _full_page(rss_review_entry, 'q1', ('c', '7.3.16')))
    states_seen = []
    lock = threading.Lock()

    def record_states(_request):
        states = backfill_db.connection_states()
        with lock:
            states_seen.append(states)

    appstore_rss_server.on_request = record_states

    report = backfill_app_versions(backfill_config, (APPSTORE,), apply=apply)

    assert [a.matched for a in report.apps] == [1, 1]
    assert len(states_seen) == len(appstore_rss_server.requests) > 1
    assert all(states for states in states_seen), 'the backfill connection was not found'
    assert not [s for states in states_seen for s in states if s == 'idle in transaction']


@pytest.mark.requires_db
def test_backfill_stops_asking_the_app_store_after_consecutive_empty_feeds(
    backfill_db, backfill_config, appstore_rss_server
):
    cutoff = SETTINGS.appstore_max_consecutive_empty_feeds
    store_ids = [f'200000{i}' for i in range(cutoff + 2)]
    for store_id in store_ids:
        backfill_db.seed_app(APPSTORE, store_id, [('a', None), ('b', None)])

    report = backfill_app_versions(backfill_config, (APPSTORE,), apply=False)

    assert [a.stop_reason for a in report.apps] == (
        [STOP_FEED_EMPTY] * cutoff + [STOP_SKIPPED_AFTER_EMPTY_FEEDS] * 2
    )
    for store_id in store_ids[cutoff:]:
        assert appstore_rss_server.requested_pages(store_id) == []
    assert all((a.unverified, a.unmatched_confirmed) == (2, 0) for a in report.apps)
    assert report.has_unverified and not report.has_errors


@pytest.mark.requires_db
def test_backfill_fills_play_versions_and_confirms_the_end(
    backfill_db, backfill_config, play_reviews_server, play_review_item
):
    app_id = backfill_db.seed_app(
        PLAYSTORE, 'com.example.play', [('a', None), ('b', None), ('gone', None), ('set', '9.9.9')]
    )
    play_reviews_server.set_reviews('com.example.play', [
        play_review_item('a', '2.3.1'), play_review_item('b', None),
        play_review_item('other', '2.3.1'), play_review_item('set', '1.0.0'),
    ])

    report = backfill_app_versions(backfill_config, (PLAYSTORE,), apply=True)

    [app] = report.apps
    assert (app.targets, app.matched, app.matched_with_version, app.updated) == (3, 2, 1, 1)
    assert (app.unmatched_confirmed, app.unverified, app.stop_reason, app.error) == (1, 0, STOP_EXHAUSTED, None)
    assert backfill_db.versions(app_id) == {'a': '2.3.1', 'b': None, 'gone': None, 'set': '9.9.9'}
    page_size = SETTINGS.playstore_page_size
    assert play_reviews_server.requests_for('com.example.play') == [(page_size, None), (page_size, None)]
    assert not report.has_errors and not report.has_unverified


@pytest.mark.requires_db
def test_backfill_play_request_failure_is_an_error_row(backfill_db, backfill_config, play_reviews_server):
    app_id = backfill_db.seed_app(PLAYSTORE, 'com.example.down', [('a', None), ('b', None)])
    play_reviews_server.push('com.example.down', PlayAnswer(status=404))

    report = backfill_app_versions(backfill_config, (PLAYSTORE,), apply=True)

    [app] = report.apps
    assert (app.stop_reason, app.unverified, app.unmatched_confirmed, app.updated) == (STOP_ERROR, 2, 0, 0)
    assert app.error.startswith('page 1: PlayReviewsError(')
    assert report.has_errors
    assert backfill_db.versions(app_id) == {'a': None, 'b': None}
