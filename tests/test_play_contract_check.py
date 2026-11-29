"""Play reviews contract check (Issue #137) over real HTTP.

``play_contract_config`` (conftest) points the check at ``play_reviews_server``, a real HTTP server
on 127.0.0.1 that answers the batchexecute POST in the shape captured from the live store; review
text and names are synthetic. The thresholds are the configured ``playstore.contract_check``
values, so each case moves a page just past one of them. No request reaches the live store and
nothing is mocked.
"""
import math
import time
from datetime import timedelta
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

ROOT = Path(__file__).resolve().parents[1]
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


def test_a_reply_without_its_time_drifts(play_contract_config, play_reviews_server, play_review_item):
    settings = _settings(play_contract_config, apps=[APP])
    items = _page(play_review_item)
    _set(items[0], (7, 2), None)  # repliedAt reads None, replyContent still there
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
# D. SETTINGS
# ========================================

@pytest.mark.parametrize('key', list(CHECK))
def test_a_missing_check_key_raises_key_error(play_contract_config, key):
    del play_contract_config.check[key]

    with pytest.raises(KeyError, match=key):
        contract_check_settings(play_contract_config.config)


@pytest.mark.parametrize('check, match', [
    ({'apps': []}, 'apps is empty'),
    ({'min_filled_ratio': {'contnet': 0.95}}, r"fields the client does not read: \['contnet'\]"),
])
def test_a_check_that_would_check_nothing_raises_value_error(play_contract_config, check, match):
    with pytest.raises(ValueError, match=match):
        _settings(play_contract_config, **check)
