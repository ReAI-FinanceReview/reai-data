"""Play reviews contract check (Issue #137) over real HTTP.

``play_contract_config`` (conftest) points the check at ``play_reviews_server``, a real HTTP server
on 127.0.0.1 that answers the batchexecute POST in the shape captured from the live store; review
text and names are synthetic. The thresholds are the configured ``playstore.contract_check``
values, so each case moves a page just past one of them. No request reaches the live store and
nothing is mocked.
"""
import math
import os
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest
import yaml

from src.crawlers.play_contract_check import (
    OPTIONAL_FIELD_TYPES,
    STATUS_DRIFT,
    STATUS_INCONCLUSIVE,
    STATUS_OK,
    check_app,
    check_contract,
    contract_check_settings,
)
from tests.conftest import PLAY_REVIEW_AT, PlayAnswer, PlayReviewsServer

ROOT = Path(__file__).resolve().parents[2]
CONFIG = yaml.safe_load((ROOT / 'config' / 'crawler_config.yml').read_text(encoding='utf-8'))
CHECK = CONFIG['playstore']['contract_check']
RPC_ID = CONFIG['playstore']['reviews_rpc_id']
ATTEMPTS = CONFIG['playstore']['max_retries'] + 1
APP = 'com.example.bank'
REPLY_APP = 'com.example.replying'
REVIEWS = 20  # reviews on a test app's first page, fewer than page_size
AGE_DAYS = CHECK['reply_min_age_days']
NOW = int(time.time())
AGED_AT = NOW - int(timedelta(days=AGE_DAYS + 1).total_seconds())  # old enough to count for the reply ratio
YOUNG_AT = NOW - int(timedelta(hours=1).total_seconds())  # too new to have a reply yet
# play_review_item arguments that leave one optional field without a value
BLANK = {
    'content': {'content': ''},
    'userName': {'user_name': ''},
    'thumbsUpCount': {'thumbs_up': None},
    'reviewCreatedVersion': {'version': None},
}


def _review(play_review_item, index, replied=True, at=None, **fields):
    """Review ``index`` of a page, newest first; old enough for the reply ratio unless ``at`` says."""
    at = AGED_AT - index if at is None else at
    values = {'version': '7.12.0', 'thumbs_up': index, 'at': at}
    if replied:
        values.update(reply='답변 드립니다', replied_at=at + 60)
    values.update(fields)
    return play_review_item(f'r-{index}', values.pop('version'), **values)


def _page(play_review_item, replied=REVIEWS, **fields):
    """A full first page: every optional field filled, the first ``replied`` reviews answered."""
    return [_review(play_review_item, i, replied=i < replied, **fields) for i in range(REVIEWS)]


def _settings(play_contract_config, **check):
    """Settings after ``check`` replaced keys of playstore.contract_check. Test apps replace the
    catalog apps, so the catalog's reply apps go too unless ``reply_apps`` is given."""
    if 'apps' in check:
        check.setdefault('reply_apps', [])
    play_contract_config.set_check(**check)
    return contract_check_settings(play_contract_config.config)


def _set(item, path, value):
    for index in path[:-1]:
        item = item[index]
    item[path[-1]] = value


# ========================================
# A. THE CONTRACT HOLDS
# ========================================

def test_a_full_page_keeps_the_contract(play_contract_config, play_reviews_server, play_review_item):
    settings = _settings(play_contract_config, apps=[APP, REPLY_APP], reply_apps=[REPLY_APP])
    play_reviews_server.set_reviews(APP, _page(play_review_item, replied=0))  # no replies: not a reply app
    play_reviews_server.set_reviews(REPLY_APP, _page(play_review_item))

    report = check_contract(settings)

    assert report.status == STATUS_OK
    assert [(app.app_id, app.status, app.reviews, app.failures) for app in report.apps] == [
        (APP, STATUS_OK, REVIEWS, []), (REPLY_APP, STATUS_OK, REVIEWS, []),
    ]
    filled = report.as_dict()['apps'][1]
    assert filled['filled'] == {name: REVIEWS for name in OPTIONAL_FIELD_TYPES}
    assert filled['filled_ratio'] == {name: 1.0 for name in OPTIONAL_FIELD_TYPES}
    for app_id in (APP, REPLY_APP):  # one first-page request each, newest first
        assert play_reviews_server.requests_for(app_id) == [(CHECK['page_size'], None)]


@pytest.mark.parametrize('field_name', list(CHECK['min_filled_ratio']))
def test_a_field_filled_exactly_at_its_minimum_passes(
    play_contract_config, play_reviews_server, play_review_item, field_name
):
    settings = _settings(play_contract_config, apps=[APP])
    blank = REVIEWS - math.ceil(CHECK['min_filled_ratio'][field_name] * REVIEWS)
    items = _page(play_review_item)
    for index in range(blank):
        items[index] = _review(play_review_item, index, **BLANK[field_name])
    play_reviews_server.set_reviews(APP, items)

    result = check_app(APP, settings)

    assert (result.status, result.failures) == (STATUS_OK, [])
    assert result.filled[field_name] == REVIEWS - blank


# ========================================
# B. DRIFT: AN OPTIONAL FIELD MOVED OR CHANGED
# ========================================

@pytest.mark.parametrize('field_name', list(CHECK['min_filled_ratio']))
def test_a_field_filled_below_its_minimum_drifts_naming_the_field(
    play_contract_config, play_reviews_server, play_review_item, field_name
):
    settings = _settings(play_contract_config, apps=[APP])
    minimum = CHECK['min_filled_ratio'][field_name]
    blank = REVIEWS - math.ceil(minimum * REVIEWS) + 1
    items = _page(play_review_item)
    for index in range(blank):
        items[index] = _review(play_review_item, index, **BLANK[field_name])
    play_reviews_server.set_reviews(APP, items)

    result = check_app(APP, settings)

    assert result.status == STATUS_DRIFT
    assert result.failures == [
        f'{field_name}: filled in {REVIEWS - blank} of {REVIEWS} reviews, below the minimum ratio {minimum}'
    ]
    assert result.as_dict()['filled_ratio'][field_name] == (REVIEWS - blank) / REVIEWS


def test_filled_ratio_is_the_share_of_the_page_that_came_back(
    play_contract_config, play_reviews_server, play_review_item
):
    settings = _settings(play_contract_config, apps=[APP])
    reviews, without_version = 15, 4  # a page size of its own, so the ratio's denominator shows
    items = [_review(play_review_item, i, version=None if i < without_version else '7.12.0') for i in range(reviews)]
    play_reviews_server.set_reviews(APP, items)

    report = check_app(APP, settings).as_dict()

    assert report['reviews'] == reviews
    assert report['filled']['reviewCreatedVersion'] == reviews - without_version
    assert report['filled_ratio']['reviewCreatedVersion'] == (reviews - without_version) / reviews
    assert report['filled_ratio']['content'] == 1.0


def test_content_moved_to_another_position_drifts(play_contract_config, play_reviews_server, play_review_item):
    """Every review's text moves from [4] to [3]: the client reads None and raises nothing."""
    settings = _settings(play_contract_config, apps=[APP])
    items = _page(play_review_item)
    for item in items:
        item[3], item[4] = item[4], None
    play_reviews_server.set_reviews(APP, items)

    result = check_app(APP, settings)

    assert (result.status, result.filled['content']) == (STATUS_DRIFT, 0)
    minimum = CHECK['min_filled_ratio']['content']
    assert result.failures == [f'content: filled in 0 of {REVIEWS} reviews, below the minimum ratio {minimum}']


@pytest.mark.parametrize('field_name, path, value, type_name', [
    ('content', (4,), [PLAY_REVIEW_AT, 0], 'list'),
    ('userName', (1, 0), 7, 'int'),
    ('thumbsUpCount', (6,), '7', 'str'),
    ('thumbsUpCount', (6,), True, 'bool'),
    ('reviewCreatedVersion', (10,), 7012, 'int'),
    ('replyContent', (7, 1), 1, 'int'),
])
def test_a_value_of_the_wrong_type_drifts_naming_field_and_type(
    play_contract_config, play_reviews_server, play_review_item, field_name, path, value, type_name
):
    settings = _settings(play_contract_config, apps=[APP])
    items = _page(play_review_item)
    _set(items[0], path, value)
    play_reviews_server.set_reviews(APP, items)

    result = check_app(APP, settings)

    assert result.status == STATUS_DRIFT
    expected = OPTIONAL_FIELD_TYPES[field_name].__name__
    assert result.failures == [f'{field_name}: 1 of {REVIEWS} values are {type_name}, expected {expected}']


@pytest.mark.parametrize('path', [
    pytest.param((7, 2), id='reply_without_its_time'),
    pytest.param((7, 1), id='time_without_its_reply'),
])
def test_a_reply_and_its_time_must_come_together(play_contract_config, play_reviews_server, play_review_item, path):
    settings = _settings(play_contract_config, apps=[APP])
    items = _page(play_review_item)
    _set(items[0], path, None)  # one of replyContent [7][1] and repliedAt [7][2][0] reads None
    play_reviews_server.set_reviews(APP, items)

    result = check_app(APP, settings)

    assert result.status == STATUS_DRIFT
    assert result.failures == [f'replyContent/repliedAt: 1 of {REVIEWS} reviews carry only one of the two']


@pytest.mark.parametrize('replied_below_minimum', [False, True])
def test_a_reply_app_replying_less_than_its_minimum_drifts(
    play_contract_config, play_reviews_server, play_review_item, replied_below_minimum
):
    settings = _settings(play_contract_config, apps=[REPLY_APP], reply_apps=[REPLY_APP])
    replied = math.ceil(CHECK['min_reply_ratio'] * REVIEWS) - replied_below_minimum
    play_reviews_server.set_reviews(REPLY_APP, _page(play_review_item, replied=replied))

    result = check_app(REPLY_APP, settings)

    if replied_below_minimum:
        assert result.status == STATUS_DRIFT
        assert result.failures == [
            f"replyContent: {replied} of {REVIEWS} reviews older than {AGE_DAYS} days replied, "
            f"below the minimum ratio {CHECK['min_reply_ratio']} for a reply app"
        ]
    else:
        assert (result.status, result.failures) == (STATUS_OK, [])
    assert result.skipped == []


def _young_then_aged(play_review_item, aged_replied):
    """Half the page newer than reply_min_age_days and unanswered, then older reviews of which the
    first ``aged_replied`` are answered: a day when reviews came in faster than replies."""
    half = REVIEWS // 2
    young = [_review(play_review_item, i, replied=False, at=YOUNG_AT - i) for i in range(half)]
    return young + [_review(play_review_item, i, replied=i - half < aged_replied) for i in range(half, REVIEWS)]


@pytest.mark.parametrize('replied_below_minimum', [False, True])
def test_the_reply_ratio_counts_only_reviews_older_than_the_minimum_age(
    play_contract_config, play_reviews_server, play_review_item, replied_below_minimum
):
    """Counted over the whole page the young reviews would push the ratio below the minimum."""
    settings = _settings(play_contract_config, apps=[REPLY_APP], reply_apps=[REPLY_APP])
    aged = REVIEWS - REVIEWS // 2
    replied = math.ceil(CHECK['min_reply_ratio'] * aged) - replied_below_minimum
    play_reviews_server.set_reviews(REPLY_APP, _young_then_aged(play_review_item, replied))

    result = check_app(REPLY_APP, settings)

    assert result.skipped == []
    if replied_below_minimum:
        assert result.failures == [
            f"replyContent: {replied} of {aged} reviews older than {AGE_DAYS} days replied, "
            f"below the minimum ratio {CHECK['min_reply_ratio']} for a reply app"
        ]
    else:
        assert replied / REVIEWS < CHECK['min_reply_ratio']  # the whole page would have drifted
        assert (result.status, result.failures) == (STATUS_OK, [])


def test_a_page_with_no_review_old_enough_skips_the_reply_ratio(
    play_contract_config, play_reviews_server, play_review_item
):
    """A spike of new reviews: the ratio is neither a failure nor a silent pass, it is listed."""
    settings = _settings(play_contract_config, apps=[REPLY_APP], reply_apps=[REPLY_APP])
    play_reviews_server.set_reviews(
        REPLY_APP, [_review(play_review_item, i, replied=False, at=YOUNG_AT - i) for i in range(REVIEWS)]
    )

    result = check_app(REPLY_APP, settings)

    assert (result.status, result.failures) == (STATUS_OK, [])
    assert result.skipped == [f'replyContent ratio: no review older than {AGE_DAYS} days on the first page']
    assert result.as_dict()['skipped'] == result.skipped


def test_an_empty_first_page_drifts(play_contract_config, play_reviews_server):
    """Play answers an app id it does not know this way, so a catalog app here is drift or removed."""
    settings = _settings(play_contract_config, apps=[APP])

    result = check_app(APP, settings)

    assert (result.status, result.reviews) == (STATUS_DRIFT, 0)
    assert result.failures == ['the first page has no reviews: the response format moved, or the app was removed']


# ========================================
# B2. DRIFT: PAGING (issue #137 review, A)
# ========================================

def test_a_full_first_page_with_a_next_page_token_passes(play_contract_config, play_reviews_server, play_review_item):
    settings = _settings(play_contract_config, apps=[APP], page_size=REVIEWS)
    play_reviews_server.set_reviews(APP, _page(play_review_item) + [_review(play_review_item, REVIEWS)])

    result = check_app(APP, settings)

    assert (result.status, result.reviews, result.failures) == (STATUS_OK, REVIEWS, [])
    assert play_reviews_server.requests_for(APP) == [(REVIEWS, None)]


def test_a_full_first_page_without_a_next_page_token_drifts(
    play_contract_config, play_reviews_server, play_review_item
):
    """The token slot moved: the crawler and the backfill would stop after this page without an error."""
    settings = _settings(play_contract_config, apps=[APP], page_size=REVIEWS)
    body = PlayReviewsServer.envelope(RPC_ID, PlayReviewsServer.page_payload(_page(play_review_item), None))
    play_reviews_server.push(APP, PlayAnswer(body=body))

    result = check_app(APP, settings)

    assert (result.status, result.failures) == (STATUS_DRIFT, ['a full first page came without a next-page token'])


def test_reviews_with_the_same_time_keep_the_page_newest_first(
    play_contract_config, play_reviews_server, play_review_item
):
    settings = _settings(play_contract_config, apps=[APP])
    play_reviews_server.set_reviews(APP, [_review(play_review_item, i, at=PLAY_REVIEW_AT) for i in range(REVIEWS)])

    assert check_app(APP, settings).failures == []


def test_a_page_that_is_not_newest_first_drifts(play_contract_config, play_reviews_server, play_review_item):
    settings = _settings(play_contract_config, apps=[APP])
    items = _page(play_review_item)
    items[3], items[4] = items[4], items[3]  # the older review now comes first
    play_reviews_server.set_reviews(APP, items)

    result = check_app(APP, settings)

    assert result.status == STATUS_DRIFT
    assert result.failures == [
        f'at: 1 of {REVIEWS} reviews are newer than the review before them, so the page is not newest first'
    ]


def test_a_time_the_client_cannot_convert_drifts(play_contract_config, play_reviews_server, play_review_item):
    """The client checks only that the raw ``at`` is an int, so a switch to milliseconds reads as None."""
    settings = _settings(play_contract_config, apps=[APP])
    in_milliseconds = [
        _review(play_review_item, i, replied=False, at=(AGED_AT - i) * 1000) for i in range(REVIEWS)
    ]
    play_reviews_server.set_reviews(APP, in_milliseconds)

    result = check_app(APP, settings)

    assert result.status == STATUS_DRIFT
    assert result.failures == [f'at: {REVIEWS} of {REVIEWS} reviews have a time the client could not convert']


@pytest.fixture
def new_york_time():
    """Local time in America/New_York, whose clocks went back from 02:00 to 01:00 on 2026-11-01."""
    previous = os.environ.get('TZ')
    os.environ['TZ'] = 'America/New_York'
    time.tzset()
    try:
        yield
    finally:
        if previous is None:
            del os.environ['TZ']
        else:
            os.environ['TZ'] = previous
        time.tzset()


def test_newest_first_is_judged_on_instants_across_a_dst_change(
    new_york_time, play_contract_config, play_reviews_server, play_review_item
):
    settings = _settings(play_contract_config, apps=[APP])
    clocks_back = int(datetime(2026, 11, 1, 6, 15, tzinfo=timezone.utc).timestamp())
    times = [clocks_back - i * 600 for i in range(REVIEWS)]  # newest first, 10 minutes apart
    wall = [datetime.fromtimestamp(at) for at in times]
    assert any(later > earlier for earlier, later in zip(wall, wall[1:]))  # local wall time goes back
    play_reviews_server.set_reviews(APP, [_review(play_review_item, i, at=at) for i, at in enumerate(times)])

    result = check_app(APP, settings)

    assert (result.status, result.failures) == (STATUS_OK, [])


# ========================================
# C. DRIFT OR NO VERDICT FROM THE CLIENT
# ========================================

def test_a_required_field_moved_drifts_with_the_client_message(
    play_contract_config, play_reviews_server, play_review_item
):
    settings = _settings(play_contract_config, apps=[APP])
    play_reviews_server.set_reviews(APP, [[None] + item for item in _page(play_review_item)])

    result = check_app(APP, settings)

    assert result.status == STATUS_DRIFT
    assert result.failures == [
        f'PlayReviewsError: malformed {RPC_ID} payload: item 0 reviewId is NoneType, expected a non-empty str'
    ]


def test_a_client_error_status_drifts(play_contract_config, play_reviews_server):
    """Play answered, so a 404 may mean the request format moved."""
    settings = _settings(play_contract_config, apps=[APP])
    play_reviews_server.push(APP, PlayAnswer(status=404))

    result = check_app(APP, settings)

    assert (result.status, result.failures) == (STATUS_DRIFT, ['PlayReviewsError: HTTP 404'])


def test_no_answer_after_every_retry_is_inconclusive(play_contract_config, play_reviews_server):
    settings = _settings(play_contract_config, apps=[APP])
    play_reviews_server.push(APP, *[PlayAnswer(status=500)] * ATTEMPTS)

    result = check_app(APP, settings)

    assert (result.status, result.reviews) == (STATUS_INCONCLUSIVE, 0)
    assert result.failures == [f'PlayRequestError: {ATTEMPTS} attempts failed, last: HTTP 500']
    assert len(play_reviews_server.requests_for(APP)) == ATTEMPTS


@pytest.mark.parametrize('first, second, expected', [
    ('drift', 'inconclusive', STATUS_DRIFT),
    ('inconclusive', 'drift', STATUS_DRIFT),
    ('ok', 'inconclusive', STATUS_INCONCLUSIVE),
])
def test_drift_wins_over_no_verdict_wins_over_ok(
    play_contract_config, play_reviews_server, play_review_item, first, second, expected
):
    answers = {
        'drift': [PlayAnswer(status=404)],
        'inconclusive': [PlayAnswer(status=500)] * ATTEMPTS,
        'ok': [],
    }
    apps = ['com.example.first', 'com.example.second']
    settings = _settings(play_contract_config, apps=apps)
    for app_id, outcome in zip(apps, (first, second), strict=True):
        play_reviews_server.set_reviews(app_id, _page(play_review_item))
        play_reviews_server.push(app_id, *answers[outcome])

    report = check_contract(settings)

    assert [app.status for app in report.apps] == [first, second]
    assert report.status == expected


# ========================================
# C2. PACING (issue #137 review, H)
# ========================================

DELAY = 0.3  # seconds; long enough to tell a wait from a request to the local server


def test_the_check_waits_the_configured_delay_between_apps_only(
    play_contract_config, play_reviews_server, play_review_item
):
    """No wait before the first app or after the last; one wait of the delay between two apps."""
    play_contract_config.config['global']['delay_between_requests'] = DELAY
    apps = ['com.example.first', 'com.example.second', 'com.example.third']
    settings = _settings(play_contract_config, apps=apps)
    for app_id in apps:
        play_reviews_server.set_reviews(app_id, _page(play_review_item))

    started = time.monotonic()
    check_contract(settings)
    finished = time.monotonic()

    requests = play_reviews_server.requests
    assert [request['app_id'] for request in requests] == apps  # one request per app, in order
    times = [request['time'] for request in requests]
    assert times[0] - started < DELAY
    assert all(DELAY <= later - earlier < 2 * DELAY for earlier, later in zip(times, times[1:]))
    assert finished - times[-1] < DELAY


# ========================================
# D. SETTINGS
# ========================================

@pytest.mark.parametrize('key', list(CHECK))
def test_a_missing_check_key_raises_key_error(play_contract_config, key):
    del play_contract_config.check[key]

    with pytest.raises(KeyError, match=key):
        contract_check_settings(play_contract_config.config)


def _ratios(**values):
    return {**CHECK['min_filled_ratio'], **values}


@pytest.mark.parametrize('check, match', [
    pytest.param({'apps': None}, r'apps is None, expected a list of app ids', id='apps_null'),
    pytest.param({'apps': APP}, r'apps is .*, expected a list of app ids', id='apps_not_a_list'),
    pytest.param({'apps': [7]}, r'apps is \[7\], expected a list of app ids', id='app_id_not_a_string'),
    pytest.param({'apps': []}, 'apps is empty', id='apps_empty'),
    pytest.param({'reply_apps': None}, r'reply_apps is None, expected a list of app ids', id='reply_apps_null'),
    pytest.param(
        {'apps': [APP], 'reply_apps': [REPLY_APP]}, rf"reply_apps names apps that are not in apps: \['{REPLY_APP}'\]",
        id='reply_app_not_in_apps',
    ),
    pytest.param({'min_filled_ratio': None}, 'min_filled_ratio is NoneType, expected a mapping', id='ratios_null'),
    pytest.param({'min_filled_ratio': {}}, 'min_filled_ratio is empty', id='ratios_empty'),
    pytest.param(
        {'min_filled_ratio': {'contnet': 0.95}}, r"fields the client does not read: \['contnet'\]", id='unknown_field'
    ),
    pytest.param(
        {'min_filled_ratio': _ratios(content=1.5)}, r'content is 1.5, expected a number from 0 to 1',
        id='ratio_above_1',
    ),
    pytest.param({'min_filled_ratio': _ratios(content=-0.1)}, r'content is -0.1, expected', id='ratio_below_0'),
    pytest.param({'min_filled_ratio': _ratios(content='0.95')}, r"content is '0.95', expected", id='ratio_text'),
    pytest.param({'min_filled_ratio': _ratios(content=True)}, r'content is True, expected', id='ratio_bool'),
    pytest.param({'min_filled_ratio': _ratios(content=float('nan'))}, r'content is nan, expected', id='ratio_nan'),
    pytest.param(
        {'min_filled_ratio': _ratios(content=10**309)}, r'content is 10+, expected a number from 0 to 1',
        id='ratio_int_beyond_float',
    ),
    pytest.param(
        {'min_reply_ratio': 2}, r'min_reply_ratio is 2, expected a number from 0 to 1', id='reply_ratio_above_1'
    ),
    pytest.param({'min_reply_ratio': None}, r'min_reply_ratio is None, expected', id='reply_ratio_null'),
    pytest.param({'page_size': 0}, r'page_size is 0, expected a positive int', id='page_size_zero'),
    pytest.param({'page_size': -5}, r'page_size is -5, expected', id='page_size_negative'),
    pytest.param({'page_size': '100'}, r"page_size is '100', expected", id='page_size_text'),
    pytest.param({'page_size': True}, r'page_size is True, expected', id='page_size_bool'),
    pytest.param({'page_size': 2.5}, r'page_size is 2.5, expected', id='page_size_float'),
    pytest.param(
        {'reply_min_age_days': -1}, r'reply_min_age_days is -1, expected a number of at least 0', id='age_negative'
    ),
    pytest.param({'reply_min_age_days': '7'}, r"reply_min_age_days is '7', expected", id='age_text'),
    pytest.param({'reply_min_age_days': True}, r'reply_min_age_days is True, expected', id='age_bool'),
    pytest.param({'reply_min_age_days': float('inf')}, r'reply_min_age_days is inf, expected', id='age_infinite'),
    pytest.param(
        {'reply_min_age_days': 10**309},
        r'reply_min_age_days is 10+, expected a number of at least 0 and at most \d+',
        id='age_int_beyond_float',
    ),
    pytest.param(
        {'reply_min_age_days': 10**6},
        r'reply_min_age_days is 1000000, expected a number of at least 0 and at most \d+',
        id='age_past_the_calendar',
    ),
])
def test_a_value_the_check_cannot_use_raises_value_error(play_contract_config, check, match):
    """Raised before any request, so the script exits 2 instead of 1 or a silent pass."""
    with pytest.raises(ValueError, match=match):
        _settings(play_contract_config, **check)


@pytest.mark.parametrize('config, match', [
    pytest.param(None, 'the config is NoneType, expected a mapping', id='empty_file'),
    pytest.param({'playstore': None}, 'playstore is NoneType, expected a mapping', id='playstore_null'),
    pytest.param(
        {'playstore': {'contract_check': None}}, 'contract_check is NoneType, expected a mapping', id='check_null'
    ),
])
def test_a_block_that_is_not_a_mapping_raises_value_error(config, match):
    with pytest.raises(ValueError, match=match):
        contract_check_settings(config)


@pytest.mark.parametrize('delay', ['slow', -1, float('nan'), float('inf'), True, None])
def test_a_delay_the_check_cannot_sleep_raises_value_error(play_contract_config, delay):
    """time.sleep would raise only after the first app's live request."""
    play_contract_config.config['global']['delay_between_requests'] = delay
    with pytest.raises(ValueError, match=rf'global.delay_between_requests is {delay!r}, expected a number'):
        contract_check_settings(play_contract_config.config)


@pytest.mark.parametrize('check', [
    pytest.param({'min_filled_ratio': _ratios(content=0, userName=1)}, id='ratios_at_the_bounds'),
    pytest.param({'min_reply_ratio': 0.0, 'reply_min_age_days': 0}, id='reply_values_at_zero'),
    pytest.param({'page_size': 1}, id='page_size_one'),
    pytest.param({'reply_min_age_days': 700000}, id='age_far_back_but_still_a_date'),
])
def test_values_at_the_edge_of_their_range_are_accepted(play_contract_config, check):
    settings = _settings(play_contract_config, **check)
    assert settings.page_size == play_contract_config.check['page_size']
