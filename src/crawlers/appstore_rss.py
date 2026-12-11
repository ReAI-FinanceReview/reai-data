"""App Store 고객 리뷰 RSS를 앱 하나씩 쪽 단위로 읽는 한 곳 (Issue #127)

평소 크롤(AppStoreCrawler.read_reviews)과 app_version 백필(app_version_backfill.fetch_appstore_versions)이
같은 코드로 읽는다.

- URL은 ``appstore.reviews_rss_url`` 템플릿을 country, page, app_id로 채워 만든다.
- 리뷰 항목은 ``im:rating``이 있는 항목만이다. RSS가 1쪽 맨 앞에 붙이기도 하는 앱 메타 항목은
  ``im:rating``이 없고 ``im:name``(앱 이름)을 가진다.
- RSS는 리뷰가 있는데도 HTTP 200에 항목 없는 쪽을 돌려줄 때가 있다(2026-11-26: 모든 쪽이 빈 앱,
  1-2쪽과 5-10쪽이 비고 3-4쪽만 찬 앱). 그래서 빈 쪽에서 멈추지 않고 요청한 쪽까지 읽고, 읽은 뒤에
  ``FeedRead.feed_empty``(모든 쪽이 빔)와 ``appstore_feed_complete``(피드를 끝까지 봤는가)로 판정한다.
- 요청이 실패하면(HTTP 상태, 네트워크, JSON, 피드 모양이 아닌 JSON) 그 쪽에서 읽기를 멈추고 ``error``에
  쪽 번호와 예외를 남긴다. 앞 쪽에서 읽은 리뷰는 그대로 둔다.
- 리뷰가 있어야 할 쪽(``reviews_due``)이 비어 오면 ``EmptyPageRetry``대로 간격을 늘려 가며 다시 묻는다
  (Issue #130). RSS의 빈 응답은 요청마다 무작위로 나서 다시 물으면 리뷰가 오기도 한다. 요청 수,
  리뷰가 있어야 할 쪽의 빈 응답 수, 재시도로 회복한 쪽 수, 재시도 대기 시간은 ``FeedRead``에 남는다.
"""

import time
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Optional, Sequence

import requests

from .crawl_outcome import OUTCOME_ERROR, OUTCOME_FEED_EMPTY, OUTCOME_GAP, OUTCOME_OK


class FeedShapeError(ValueError):
    """The RSS answered JSON that is not a customerreviews feed. The message names types only, never
    the answer's content."""


def _feed_entries(payload: Any) -> List[Dict[str, Any]]:
    if not isinstance(payload, dict):
        raise FeedShapeError(f'payload is {type(payload).__name__}, not an object')
    feed = payload.get('feed')
    if not isinstance(feed, dict):
        raise FeedShapeError(f'feed is {type(feed).__name__}, not an object')
    entries = feed.get('entry') or []
    if isinstance(entries, dict):
        entries = [entries]
    if not isinstance(entries, list) or not all(isinstance(entry, dict) for entry in entries):
        raise FeedShapeError(f'entry is {type(entries).__name__}, not an object or a list of objects')
    return entries


def appstore_review_entries(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """Review entries of one RSS page; an app-metadata entry (no ``im:rating``) is dropped."""
    return [entry for entry in _feed_entries(payload) if 'im:rating' in entry]


def appstore_app_name(payload: Dict[str, Any]) -> Optional[str]:
    """``im:name`` of the page's app-metadata entry, or ``None`` when the page carries none."""
    for entry in _feed_entries(payload):
        if 'im:rating' not in entry and 'im:name' in entry:
            return entry['im:name'].get('label')
    return None


def appstore_feed_complete(page_counts: Sequence[int], page_size: int) -> bool:
    """Whether RSS pages read in order, ``page_counts`` review entries each, show the whole feed.

    The feed is complete when every page before the last non-empty one is full and the pages
    after it, if any, are empty while it is partial: that is how the feed itself ends, so small
    apps with a few dozen reviews come out complete. An empty page before a non-empty one, or
    empty pages after a full page, is what the RSS outages observed on 2026-11-26 looked like
    (every page empty; pages 1-2 and 5-10 empty with 3-4 full), so such a read is not complete.
    """
    non_empty = [index for index, count in enumerate(page_counts) if count]
    if not non_empty:
        return False
    last = non_empty[-1]
    if any(count < page_size for count in page_counts[:last]):
        return False
    if last < len(page_counts) - 1:
        return page_counts[last] < page_size
    return True


def reviews_due(page_counts: Sequence[int], page_size: int) -> bool:
    """Whether the page after ``page_counts`` should carry reviews: it is page 1, or the page before
    it was full. An empty page after a partial (or empty) page is how the feed itself ends."""
    return not page_counts or page_counts[-1] == page_size


@dataclass(frozen=True)
class EmptyPageRetry:
    """How read_feed asks again for a page that came back without a review entry (Issue #130).

    Only a page where reviews were due (``reviews_due``) is asked again. The n-th retry of a page
    waits ``n * backoff_seconds`` first, so one page costs at most ``retries + 1`` requests and
    ``backoff_seconds * retries * (retries + 1) / 2`` seconds of waiting. A retry whose wait would
    take the read's waiting past ``max_wait_seconds`` is not made; the crawl hands each app what is
    left of its run-wide budget there.
    """

    retries: int
    backoff_seconds: float
    max_wait_seconds: float


@dataclass
class FeedRead:
    """One app's RSS pages, read in order from page 1.

    ``page_counts`` holds the number of review entries on each page read and ``entries`` the
    entries themselves. ``error`` names the page whose request failed and ended the read;
    ``stopped`` says ``on_page`` ended it. ``requests`` counts every request made, retries
    included; ``empty_responses`` the answers without a review entry on a page where reviews were
    due (``reviews_due``), retried ones included, so the empty pages that end a small app's feed are
    not in it; ``recovered_pages`` the pages that came back empty and then had reviews on a retry;
    and ``retry_wait_seconds`` the time spent waiting before retries.
    """

    page_counts: List[int] = field(default_factory=list)
    entries: List[Dict[str, Any]] = field(default_factory=list)
    app_name: Optional[str] = None
    error: Optional[str] = None
    stopped: bool = False
    requests: int = 0
    empty_responses: int = 0
    recovered_pages: int = 0
    retry_wait_seconds: float = 0.0

    @property
    def fetched(self) -> int:
        return len(self.entries)

    @property
    def empty_pages(self) -> int:
        return self.page_counts.count(0)

    @property
    def feed_empty(self) -> bool:
        """Every page requested answered without a review entry: no reviews, or the RSS failing."""
        return self.error is None and not self.entries


def read_feed(
    app_id: str,
    *,
    url_template: str,
    country: str,
    pages: int,
    page_size: int,
    timeout: float,
    delay: float,
    on_page: Optional[Callable[[FeedRead, List[Dict[str, Any]]], bool]] = None,
    retry: Optional[EmptyPageRetry] = None,
) -> FeedRead:
    """Read RSS pages 1..``pages`` of ``app_id``, waiting ``delay`` seconds between pages.

    ``page_size`` is the number of reviews on a full page (``appstore.rss_page_size``). An empty
    page does not end the read. With ``retry`` an empty page where reviews were due is asked again
    first (see EmptyPageRetry); without it every page is asked once.
    ``on_page(read, page_entries)`` runs after every page, empty ones included; returning True
    ends the read there. A failed request (HTTP status, network, JSON decode, JSON that is not a
    feed) ends it with ``error`` set to the page and the exception, keeping the pages read before.
    """
    read = FeedRead()
    for page in range(1, pages + 1):
        if page > 1:
            time.sleep(delay)
        url = url_template.format(country=country, page=page, app_id=app_id)
        attempt = 0
        while True:
            read.requests += 1
            try:
                response = requests.get(url, timeout=timeout)
                response.raise_for_status()
                payload = response.json()
                entries = appstore_review_entries(payload)
            except (requests.RequestException, FeedShapeError) as exc:  # HTTP, network, JSON decode, shape
                read.error = f'page {page}: {exc!r}'
                return read
            if entries:
                if attempt:
                    read.recovered_pages += 1
                break
            if not reviews_due(read.page_counts, page_size):
                break
            read.empty_responses += 1
            if retry is None or attempt >= retry.retries:
                break
            wait = (attempt + 1) * retry.backoff_seconds
            if read.retry_wait_seconds + wait > retry.max_wait_seconds:
                break
            attempt += 1
            time.sleep(wait)
            read.retry_wait_seconds += wait
        if read.app_name is None:
            read.app_name = appstore_app_name(payload)
        read.page_counts.append(len(entries))
        read.entries.extend(entries)
        if on_page is not None and on_page(read, entries):
            read.stopped = True
            return read
    return read


def read_outcome(read: FeedRead, page_size: int) -> str:
    """The crawl outcome of one app's read: ``error``, ``feed_empty``, ``gap`` or ``ok``.

    ``gap`` is a read with reviews that appstore_feed_complete does not accept: an empty or
    partial page came before the last page read, so reviews the feed should have shown there
    may be missing. A read that ``on_page`` stopped ends on a page with reviews, so it is ``ok``
    exactly when every page before that one was full.
    """
    if read.error:
        return OUTCOME_ERROR
    if read.feed_empty:
        return OUTCOME_FEED_EMPTY
    if not appstore_feed_complete(read.page_counts, page_size):
        return OUTCOME_GAP
    return OUTCOME_OK
