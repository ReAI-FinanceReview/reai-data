"""Play 리뷰 응답 계약을 실제 Play에서 확인하는 선택 실행 검사 (Issue #137)

playstore_reviews가 기대는 batchexecute RPC와 응답 위치는 공개 API가 아니어서 Google이 예고 없이
바꿀 수 있다. 봉투, 필수 필드(reviewId, score, at), 토큰 타입이 바뀌면 클라이언트가
PlayReviewsError를 올리지만, 선택 필드(본문, 작성자 이름, 공감 수, 버전, 답변)의 위치가 바뀌면
오류 없이 None으로 읽힌다. 이 검사는 ``playstore.contract_check.apps``의 앱마다 첫 쪽(최신순)을
한 번 받아 다음을 본다.

1. 요청과 파싱이 성공한다. 응답을 하나도 읽지 못하면(PlayRequestError) 판정 불가(inconclusive),
   그 밖의 PlayReviewsError(봉투, 필수 필드, 토큰 타입, 그 밖의 HTTP 상태)는 계약 어긋남(drift)이다.
2. 첫 쪽이 비어 있지 않다. 카탈로그 앱의 첫 쪽이 비면 계약 어긋남이거나 내려간 앱이다.
3. ``page_size``건이 꽉 찬 첫 쪽에는 다음 쪽 토큰이 있다. 토큰 위치(payload ``[-2][-1]``)가 바뀌면
   크롤러와 백필은 오류 없이 첫 쪽에서 멈춘다. 리뷰가 꼭 ``page_size``건뿐인 앱은 여기서 거짓 경보가 난다.
4. 모든 리뷰의 ``at``이 시각으로 바뀌었고, 첫 쪽이 최신순이다. 클라이언트는 원래 값이 정수인지만
   보므로, 단위가 바뀌면(예: 밀리초) 변환에 실패해 None이 된다. 순서는 벽시계 시각이 아니라 순간
   (``timestamp()``)으로 비교한다. DST가 끝나는 날 되풀이되는 한 시간에서 naive 시각은 거꾸로 간다.
   ``at``이 앞 리뷰보다 늦은 리뷰가 없어야 한다. 백필의 멈춤 규칙이 최신순에 기댄다.
5. 값이 있는 선택 필드는 타입이 맞다(OPTIONAL_FIELD_TYPES).
6. 필드별 채움 비율(값이 있고, 문자열이면 비어 있지 않은 리뷰의 비율)이 ``min_filled_ratio`` 이상이다.
7. replyContent와 repliedAt은 리뷰마다 둘 다 있거나 둘 다 없다.
8. ``reply_apps``의 앱은 답변 비율이 ``min_reply_ratio`` 이상이다. 답변은 리뷰가 올라온 뒤 며칠 걸려
   달리므로, ``reply_min_age_days``보다 오래된 리뷰로만 센다. 그런 리뷰가 첫 쪽에 없으면 판정하지 않고
   ``skipped``에 적는다(리뷰가 몰린 날 거짓 drift를 막음).

원본 응답, 리뷰 본문, 작성자 이름은 결과에도 로그에도 남기지 않는다. 결과는 건수, 비율, 타입 이름,
필드 이름뿐이다. 입구는 scripts/check_play_contract.py이고 DAG에는 들어 있지 않다.
"""

import math
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import Any, Dict, FrozenSet, List, Tuple

import yaml

from src.utils.logger import get_logger
from .playstore_reviews import (
    PlayPage,
    PlayRequestError,
    PlayReviewsError,
    PlayReviewsSettings,
    fetch_reviews_page,
    play_reviews_settings,
)

logger = get_logger(__name__)

STATUS_OK = 'ok'
STATUS_DRIFT = 'drift'
STATUS_INCONCLUSIVE = 'inconclusive'

# What review_from_item returns for each optional field when the value is there (bool is never an
# int here). The required fields are enforced by parse_reviews_response itself.
OPTIONAL_FIELD_TYPES = {
    'content': str,
    'userName': str,
    'thumbsUpCount': int,
    'reviewCreatedVersion': str,
    'replyContent': str,
    'repliedAt': datetime,
}


@dataclass(frozen=True)
class ContractCheckSettings:
    """Check settings, read from crawler_config.yml by ``contract_check_settings`` with no coded fallbacks."""

    apps: Tuple[str, ...]
    page_size: int
    min_filled_ratio: Dict[str, float]
    reply_apps: FrozenSet[str]
    min_reply_ratio: float
    reply_min_age_days: float
    delay_seconds: float
    client: PlayReviewsSettings


_CHECK_KEY = 'playstore.contract_check'


def _is_number(value: Any) -> bool:
    """A finite int or float; a bool is not a number here.

    An int is always finite, and ``math.isfinite`` raises ``OverflowError`` for one beyond float
    range, so only a float goes through it.
    """
    if isinstance(value, bool):
        return False
    return isinstance(value, int) or (isinstance(value, float) and math.isfinite(value))


def _mapping(value: Any, name: str) -> Dict[str, Any]:
    if not isinstance(value, dict):
        raise ValueError(f'{name} is {type(value).__name__}, expected a mapping')
    return value


def contract_check_settings(config: Dict[str, Any]) -> ContractCheckSettings:
    """Check settings from a parsed crawler_config.yml, all validated before any request.

    A missing key raises ``KeyError``. A value the check cannot use raises ``ValueError``: a block
    of the wrong type (null included, from the YAML root down) or an app id that is not a string,
    an empty app list, a reply app that is not in ``apps``, an empty ``min_filled_ratio`` or one
    naming a field the client does not read, a ratio that is not a number from 0 to 1, a
    ``page_size`` that is not a positive int, a ``reply_min_age_days`` that is not a number of at
    least 0 or reaches back past ``datetime.min`` (the reply cutoff in ``check_reviews`` would
    overflow), a ``global.delay_between_requests`` that is not a number of at least 0. Several of
    them would otherwise make the check pass without checking, or fail only after the live request.
    The delay has no upper bound: ``time.sleep``'s limit depends on the platform.
    """
    playstore = _mapping(_mapping(config, 'the config')['playstore'], 'playstore')
    check = _mapping(playstore['contract_check'], _CHECK_KEY)
    apps, reply_apps = check['apps'], check['reply_apps']
    min_filled_ratio = _mapping(check['min_filled_ratio'], f'{_CHECK_KEY}.min_filled_ratio')
    for key, value in (('apps', apps), ('reply_apps', reply_apps)):
        if not isinstance(value, list) or not all(isinstance(app, str) for app in value):
            raise ValueError(f'{_CHECK_KEY}.{key} is {value!r}, expected a list of app ids')
    if not apps:
        raise ValueError(f'{_CHECK_KEY}.apps is empty')
    not_checked = sorted(set(reply_apps) - set(apps))
    if not_checked:
        raise ValueError(f'{_CHECK_KEY}.reply_apps names apps that are not in apps: {not_checked}')
    if not min_filled_ratio:
        raise ValueError(f'{_CHECK_KEY}.min_filled_ratio is empty')
    unknown = sorted(set(min_filled_ratio) - set(OPTIONAL_FIELD_TYPES))
    if unknown:
        raise ValueError(f'{_CHECK_KEY}.min_filled_ratio names fields the client does not read: {unknown}')
    ratios = {f'min_filled_ratio.{name}': value for name, value in min_filled_ratio.items()}
    ratios['min_reply_ratio'] = check['min_reply_ratio']
    for key, value in ratios.items():
        if not (_is_number(value) and 0 <= value <= 1):
            raise ValueError(f'{_CHECK_KEY}.{key} is {value!r}, expected a number from 0 to 1')
    page_size = check['page_size']
    if not (isinstance(page_size, int) and not isinstance(page_size, bool) and page_size > 0):
        raise ValueError(f'{_CHECK_KEY}.page_size is {page_size!r}, expected a positive int')
    reply_min_age_days = check['reply_min_age_days']
    # check_reviews takes datetime.now() - timedelta(days=reply_min_age_days), which must stay a date.
    max_days = (datetime.now() - datetime.min).days
    if not (_is_number(reply_min_age_days) and 0 <= reply_min_age_days <= max_days):
        raise ValueError(
            f'{_CHECK_KEY}.reply_min_age_days is {reply_min_age_days!r}, expected a number of at least 0 '
            f'and at most {max_days}'
        )
    delay_seconds = _mapping(config['global'], 'global')['delay_between_requests']
    if not (_is_number(delay_seconds) and delay_seconds >= 0):
        raise ValueError(f'global.delay_between_requests is {delay_seconds!r}, expected a number of at least 0')
    return ContractCheckSettings(
        apps=tuple(apps),
        page_size=page_size,
        min_filled_ratio=dict(min_filled_ratio),
        reply_apps=frozenset(reply_apps),
        min_reply_ratio=ratios['min_reply_ratio'],
        reply_min_age_days=reply_min_age_days,
        delay_seconds=delay_seconds,
        client=play_reviews_settings(config),
    )


def load_settings(config_path: str) -> ContractCheckSettings:
    """Read the check settings from ``config_path``; see ``contract_check_settings`` for what raises."""
    with open(config_path, encoding='utf-8') as f:
        return contract_check_settings(yaml.safe_load(f))


@dataclass
class AppContractResult:
    """One app's first page: ``filled`` counts the reviews whose field holds a value (a non-empty
    one for a str); ``failures`` say what drifted, or why there is no verdict; ``skipped`` names the
    checks the page could not judge, which neither fail nor pass."""

    app_id: str
    status: str
    reviews: int = 0
    filled: Dict[str, int] = field(default_factory=dict)
    failures: List[str] = field(default_factory=list)
    skipped: List[str] = field(default_factory=list)

    def as_dict(self) -> Dict[str, Any]:
        return {
            'app_id': self.app_id,
            'status': self.status,
            'reviews': self.reviews,
            'filled': self.filled,
            'filled_ratio': {name: count / self.reviews for name, count in self.filled.items()},
            'failures': self.failures,
            'skipped': self.skipped,
        }


@dataclass
class ContractReport:
    apps: List[AppContractResult]

    @property
    def status(self) -> str:
        """``drift`` if any app drifted, else ``inconclusive`` if any app had no verdict, else ``ok``."""
        statuses = {app.status for app in self.apps}
        for status in (STATUS_DRIFT, STATUS_INCONCLUSIVE):
            if status in statuses:
                return status
        return STATUS_OK

    def as_dict(self) -> Dict[str, Any]:
        return {'status': self.status, 'apps': [app.as_dict() for app in self.apps]}


def _filled(value: Any) -> bool:
    return value is not None and value != ''


def _has_type(value: Any, expected: type) -> bool:
    return isinstance(value, expected) and not isinstance(value, bool)


def check_reviews(app_id: str, page: PlayPage, settings: ContractCheckSettings) -> AppContractResult:
    """Checks 2 to 8 on the first page, as fetch_reviews_page returned it."""
    reviews = page.reviews
    if not reviews:
        return AppContractResult(
            app_id, STATUS_DRIFT,
            failures=['the first page has no reviews: the response format moved, or the app was removed'],
        )
    total = len(reviews)
    failures = []
    if total == settings.page_size and page.next_token is None:
        failures.append('a full first page came without a next-page token')
    unconverted = sum(review['at'] is None for review in reviews)
    if unconverted:
        failures.append(f'at: {unconverted} of {total} reviews have a time the client could not convert')
    # Instants, not naive wall times: fromtimestamp marks the repeated hour of a DST change with fold,
    # which timestamp() honours and a naive comparison ignores.
    times = [review['at'].timestamp() for review in reviews if review['at'] is not None]
    newer = sum(later > earlier for earlier, later in zip(times, times[1:]))
    if newer:
        failures.append(
            f'at: {newer} of {total} reviews are newer than the review before them, '
            'so the page is not newest first'
        )
    for name, expected in OPTIONAL_FIELD_TYPES.items():
        wrong = Counter(
            type(review[name]).__name__ for review in reviews
            if review[name] is not None and not _has_type(review[name], expected)
        )
        if wrong:
            failures.append(
                f'{name}: {sum(wrong.values())} of {total} values are {"/".join(sorted(wrong))}, '
                f'expected {expected.__name__}'
            )
    filled = {name: sum(_filled(review[name]) for review in reviews) for name in OPTIONAL_FIELD_TYPES}
    for name, minimum in settings.min_filled_ratio.items():
        if filled[name] / total < minimum:
            failures.append(
                f'{name}: filled in {filled[name]} of {total} reviews, below the minimum ratio {minimum}'
            )
    unpaired = sum((review['replyContent'] is None) != (review['repliedAt'] is None) for review in reviews)
    if unpaired:
        failures.append(f'replyContent/repliedAt: {unpaired} of {total} reviews carry only one of the two')
    skipped = []
    if app_id in settings.reply_apps:
        days = settings.reply_min_age_days
        # `at` is naive local time (datetime.fromtimestamp), so the cutoff is too.
        cutoff = datetime.now() - timedelta(days=days)
        aged = [review for review in reviews if review['at'] is not None and review['at'] <= cutoff]
        replied = sum(_filled(review['replyContent']) for review in aged)
        if not aged:
            skipped.append(f'replyContent ratio: no review older than {days} days on the first page')
        elif replied / len(aged) < settings.min_reply_ratio:
            failures.append(
                f'replyContent: {replied} of {len(aged)} reviews older than {days} days replied, '
                f'below the minimum ratio {settings.min_reply_ratio} for a reply app'
            )
    status = STATUS_DRIFT if failures else STATUS_OK
    return AppContractResult(app_id, status, total, filled, failures, skipped)


def check_app(app_id: str, settings: ContractCheckSettings) -> AppContractResult:
    """Request the app's first page once (with the client's retries) and run every check on it.

    A client error is reported as its type and message; the client's messages never quote the answer.
    """
    try:
        page = fetch_reviews_page(app_id, settings.page_size, settings.client)
    except PlayRequestError as exc:
        return AppContractResult(app_id, STATUS_INCONCLUSIVE, failures=[f'{type(exc).__name__}: {exc}'])
    except PlayReviewsError as exc:
        return AppContractResult(app_id, STATUS_DRIFT, failures=[f'{type(exc).__name__}: {exc}'])
    return check_reviews(app_id, page, settings)


def check_contract(settings: ContractCheckSettings) -> ContractReport:
    """Check every configured app in order, waiting ``global.delay_between_requests`` between apps."""
    results = []
    for index, app_id in enumerate(settings.apps):
        if index:
            time.sleep(settings.delay_seconds)
        result = check_app(app_id, settings)
        logger.info(
            f"🤖 Play 응답 계약 점검 {app_id}: {result.status}, 리뷰 {result.reviews}건"
            + (f", 어긋남: {'; '.join(result.failures)}" if result.failures else "")
            + (f", 판정 안 함: {'; '.join(result.skipped)}" if result.skipped else "")
        )
        results.append(result)
    return ContractReport(results)
