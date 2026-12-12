"""App Store 크롤러 클래스 (Issue #19: Batch DLQ)

Crawl 단계: API → Parquet 쓰기 + ingestion_batch PENDING 등록
Load 단계(BatchLoader)에서 Parquet → ReviewMasterIndex 적재
"""

from dataclasses import replace
from datetime import datetime, timezone
from typing import List, Dict, Any, Sequence, Tuple, Optional
from uuid import UUID

from sqlalchemy import func

from .appstore_rss import EmptyPageRetry, FeedRead, read_feed, read_outcome
from .base_crawler import BaseCrawler
from .crawl_outcome import (
    OUTCOME_ERROR,
    OUTCOME_FEED_EMPTY,
    OUTCOME_OK,
    OUTCOME_SKIPPED_AFTER_EMPTY_FEEDS,
    AppCrawlResult,
    StoreCrawlSummary,
)
from .exceptions import ParquetWriteError
from src.utils.db_connector import DatabaseConnector
from src.models.apps import App
from src.models.base import Base
from src.models.enums import PlatformType
from src.models.review_master_index import ReviewMasterIndex
from src.schemas.parquet.app_review import AppReviewSchema


class AppStoreCrawler(BaseCrawler):
    """App Store 리뷰 크롤러 (Batch DLQ Architecture)

    crawl 단계에서 Parquet 파일을 생성하고 ingestion_batch PENDING 레코드를 등록합니다.
    ReviewMasterIndex 생성은 load 단계(BatchLoader)에서 처리합니다.
    """

    def __init__(self, config_path: str = None):
        super().__init__(config_path)

        # App Store 특화 설정
        self.country = self.config.get('appstore', {}).get('country', 'kr')
        self.pages_to_crawl = self.config.get('appstore', {}).get('pages_to_crawl', 10)
        self.max_reviews_per_app = self.config.get('appstore', {}).get('max_reviews_per_app', 500)
        # RSS 읽기 설정: app_version 백필과 같은 키를 읽으며 기본값이 없다
        self.reviews_rss_url = self.config['appstore']['reviews_rss_url']
        self.rss_page_size = self.config['appstore']['rss_page_size']
        self.max_consecutive_empty_feeds = self.config['appstore']['max_consecutive_empty_feeds']
        # 빈 쪽 재시도(Issue #130): 평소 크롤 전용이며 기본값이 없다. 대기 상한은 실행 전체의 예산이고,
        # run()이 앱마다 남은 예산을 넘긴다
        self.empty_page_retry = EmptyPageRetry(
            retries=self.config['appstore']['empty_page_retries'],
            backoff_seconds=self.config['appstore']['empty_page_retry_backoff_seconds'],
            max_wait_seconds=self.config['appstore']['empty_page_retry_budget_seconds'],
        )

        # 앱 ID 파일 경로
        self.app_ids_file = self.config.get('app_ids', {}).get('appstore', 'config/app_ids/appstore_app_ids.txt')

        # 데이터베이스 커넥터 초기화
        self.db_connector = DatabaseConnector(config_path or 'config/crawler_config.yml')


    def crawl_reviews(self, app_id: str) -> List[Dict[str, Any]]:
        """리뷰 크롤링 (추상 메서드 구현)"""
        _, reviews = self.get_app_store_reviews_and_appname(app_id)
        return reviews

    def _get_platform_type(self) -> PlatformType:
        """Get platform type for AppStore."""
        return PlatformType.APPSTORE

    @staticmethod
    def _extract_platform_review_id(review_data: Dict[str, Any]) -> str:
        """Extract review ID from App Store review data."""
        return review_data.get('id', {}).get('label', '')

    @staticmethod
    def _extract_app_version(review_data: Dict[str, Any]) -> Optional[str]:
        """Extract the app version the review was written against (RSS `im:version.label`)."""
        return review_data.get('im:version', {}).get('label')

    def _parse_reviewed_at(self, review_data: Dict[str, Any]) -> datetime:
        """Parse reviewed_at timestamp from App Store review data."""
        reviewed_at = None
        if 'updated' in review_data and 'label' in review_data['updated']:
            try:
                reviewed_at = datetime.fromisoformat(
                    review_data['updated']['label'].replace('Z', '+00:00')
                )
            except (ValueError, TypeError):
                pass
        if not reviewed_at:
            reviewed_at = datetime.now(timezone.utc)
        return reviewed_at

    @staticmethod
    def _review_time(review_data: Dict[str, Any]) -> Optional[datetime]:
        """The entry's ``updated`` label as an aware datetime, or None when it is missing, malformed
        or has no UTC offset. Unlike _parse_reviewed_at it never falls back to now and never raises,
        because the read's stop rule calls it inside read_feed."""
        updated = review_data.get('updated')
        label = updated.get('label') if isinstance(updated, dict) else None
        if not isinstance(label, str):
            return None
        try:
            parsed = datetime.fromisoformat(label.replace('Z', '+00:00'))
        except ValueError:
            return None
        return parsed if parsed.tzinfo is not None else None

    def _newer_than(self, review_data: Dict[str, Any], newest_stored: datetime) -> bool:
        """Whether the entry is newer than the newest stored review; an entry whose time cannot be
        read counts as newer (collect_app_records still drops it when it is stored)."""
        at = self._review_time(review_data)
        return at is None or at > newest_stored

    def read_reviews(
        self,
        app_id: str,
        country: Optional[str] = None,
        pages: Optional[int] = None,
        newest_stored: Optional[datetime] = None,
        retry: Optional[EmptyPageRetry] = None,
    ) -> FeedRead:
        """앱 하나의 RSS를 appstore_rss.read_feed로 읽는다. 빈 쪽에서 멈추지 않고, 리뷰가 있어야 할
        쪽이 비어 오면 ``retry``(없으면 ``empty_page_retry``)대로 다시 묻는다.

        ``newest_stored``는 DB에 저장된 그 앱의 가장 최근 리뷰 시각이다. 없으면(처음 수집하는 앱)
        리뷰가 max_reviews_per_app건 모이면 멈춘다. 있으면 그 시각이거나 그보다 오래된 리뷰가 나온 쪽에서
        멈춘다. 그래서 직전 크롤 뒤에 달린 리뷰는 ``pages``쪽까지 읽는다(Issue #130).
        """
        if newest_stored is None:
            def stop(read: FeedRead, _entries: List[Dict[str, Any]]) -> bool:
                return read.fetched >= self.max_reviews_per_app
        else:
            def stop(_read: FeedRead, entries: List[Dict[str, Any]]) -> bool:
                return any(not self._newer_than(entry, newest_stored) for entry in entries)
        return read_feed(
            app_id,
            url_template=self.reviews_rss_url,
            country=country or self.country,
            pages=pages or self.pages_to_crawl,
            page_size=self.rss_page_size,
            timeout=self.timeout,
            delay=self.delay,
            on_page=stop,
            retry=retry or self.empty_page_retry,
        )

    def _joined_from(self, read: FeedRead) -> int:
        """Index in ``read.entries`` where the part of the read that joins the stored reviews starts.

        The read goes from the newest review down to the stored ones. A hole means reviews between it
        and the stored ones may be missing: an empty or partial page before the last page with reviews,
        empty pages after a full last page with reviews (the feed may go on below them), or a failed
        request. Empty pages after a partial page are the feed's own end, as in appstore_feed_complete,
        so they are no hole. Only the pages below the last hole join the stored reviews; when the hole
        is at the bottom of the read nothing does. Passing more would raise the app's newest stored
        time above the hole, and the next crawl, which reads back only to that time, would never fill it.
        """
        counts = read.page_counts
        with_reviews = [index for index, count in enumerate(counts) if count]
        if read.error or (
            with_reviews and with_reviews[-1] < len(counts) - 1 and counts[with_reviews[-1]] == self.rss_page_size
        ):
            return len(read.entries)
        last = with_reviews[-1] if with_reviews else 0
        holes = [index for index in range(last) if counts[index] < self.rss_page_size]
        return sum(counts[:holes[-1] + 1]) if holes else 0

    def _newest_stored_review_times(self, app_ids: Sequence[str]) -> Dict[str, datetime]:
        """앱 ID마다 review_master_index에 저장된 가장 최근 App Store 리뷰 시각(review_created_at).

        저장된 리뷰가 없는 앱은 결과에 없다. 크롤러는 이 테이블을 읽기만 한다(쓰는 곳은 적재 단계).
        """
        session = self.db_connector.get_session()
        try:
            rows = (
                session.query(App.platform_app_id, func.max(ReviewMasterIndex.review_created_at))
                .join(ReviewMasterIndex, ReviewMasterIndex.app_id == App.app_id)
                .filter(
                    App.platform_type == PlatformType.APPSTORE,
                    ReviewMasterIndex.platform_type == PlatformType.APPSTORE,
                    App.platform_app_id.in_(list(app_ids)),
                )
                .group_by(App.platform_app_id)
                .all()
            )
        finally:
            session.close()
        return {app_id: newest for app_id, newest in rows if newest is not None}

    def get_app_store_reviews_and_appname(
        self,
        app_id: str,
        country: str = None,
        pages: int = None
    ) -> Tuple[Optional[str], List[Dict[str, Any]]]:
        """지정된 앱 ID와 국가 코드로 App Store 리뷰와 앱 이름을 가져옵니다.

        앱 이름은 RSS 앱 메타 항목의 im:name이고, 메타 항목 없이 리뷰만 왔으면 app_{app_id}다.
        리뷰가 하나도 없으면 None이다.
        """
        read = self.read_reviews(app_id, country, pages)
        if read.error:
            self.logger.error(f"앱 ID {app_id}: HTTP 요청 중 에러 발생 - {read.error}")
        reviews = read.entries[:self.max_reviews_per_app]
        if read.app_name:
            app_name = read.app_name
        else:
            app_name = f'app_{app_id}' if reviews else None
        return app_name, reviews

    def _build_parquet_records(
        self,
        reviews_data: List[Dict[str, Any]],
        review_id_map: Dict[str, UUID],
        reviewed_at_cache: Dict[str, datetime],
        app
    ) -> List[AppReviewSchema]:
        """App Store 전용 Parquet 레코드 빌더."""
        parquet_records = []
        for review_data in reviews_data:
            platform_review_id = self._extract_platform_review_id(review_data)
            if not platform_review_id or platform_review_id not in review_id_map:
                continue

            review_text = review_data.get('content', {}).get('label', '')
            if not review_text:
                continue

            parquet_records.append(AppReviewSchema(
                review_id=str(review_id_map[platform_review_id]),
                app_id=str(app.app_id),
                platform_type='APPSTORE',
                platform_review_id=platform_review_id,
                reviewer_name=review_data.get('author', {}).get('name', {}).get('label'),
                review_text=review_text,
                rating=max(1, min(5, int(review_data.get('im:rating', {}).get('label', 1) or 1))),
                reviewed_at=reviewed_at_cache[platform_review_id],
                is_reply=False,
                reply_comment=None,
                app_version=self._extract_app_version(review_data)
            ))
        return parquet_records

    def _crawl_app(
        self,
        app_id: str,
        all_records: List[AppReviewSchema],
        newest_stored: Optional[datetime] = None,
        retry: Optional[EmptyPageRetry] = None,
    ) -> AppCrawlResult:
        """앱 하나를 읽고 신규 레코드를 all_records에 더한 뒤, 그 앱의 결과를 돌려준다.

        ``newest_stored``가 없으면 최신 max_reviews_per_app건을 넘긴다. 있으면 그 시각보다 새 리뷰를
        넘기되, 읽기에 구멍이 있으면 저장된 리뷰에 이어지는 구멍 아래 쪽의 리뷰만 넘기고 구멍 위의
        리뷰는 ``deferred``로 세어 다음 크롤에 맡긴다(_joined_from). 그 시각과 같거나 오래된 리뷰는
        이미 저장됐거나 처음 수집 때 상한 밖이던 옛 리뷰라 넘기지 않는다(옛 리뷰는 백필이 맡는다).
        같은 초에 달린 새 리뷰도 여기서 빠진다. 이미 저장된 리뷰는 collect_app_records가 한 번 더 거른다.
        읽은 뒤 레코드를 만드는 중의 예외(DB)는 읽은 건수와 함께 error로 남긴다. 읽는 중의
        예외는 호출자(run)가 error로 남긴다.
        """
        read = self.read_reviews(app_id, newest_stored=newest_stored, retry=retry)
        deferred = 0
        if newest_stored is None:
            reviews_data = read.entries[:self.max_reviews_per_app]
        else:
            joined_from = self._joined_from(read)
            deferred = sum(1 for entry in read.entries[:joined_from] if self._newer_than(entry, newest_stored))
            reviews_data = [
                entry for entry in read.entries[joined_from:] if self._newer_than(entry, newest_stored)
            ]
        outcome = read_outcome(read, self.rss_page_size)
        counts = dict(
            requests=read.requests, empty_responses=read.empty_responses, recovered_pages=read.recovered_pages,
            retry_wait_seconds=read.retry_wait_seconds, deferred=deferred,
        )
        detail = None
        if outcome == OUTCOME_ERROR:
            detail = read.error
        elif outcome != OUTCOME_OK:
            detail = f'쪽별 리뷰 수 {read.page_counts}'
        if deferred:
            detail = f'{detail}; 구멍 위 리뷰 {deferred}건은 다음 크롤에서 다시 읽음'
        elif (
            newest_stored is not None and not read.stopped
            and read.page_counts == [self.rss_page_size] * self.pages_to_crawl
        ):
            detail = (
                f'{self.pages_to_crawl}쪽이 모두 저장된 최신 리뷰({newest_stored.isoformat()})보다 새 리뷰라 '
                f'그 사이 리뷰가 더 있을 수 있음'
            )
            self.logger.warning(f"앱 ID {app_id}: {detail}")
        self.logger.info(
            f"앱 ID {app_id}: 리뷰 {len(reviews_data)}건, 읽은 쪽 {len(read.page_counts)}, "
            f"빈 쪽 {read.empty_pages}, 요청 {read.requests}회(빈 응답 {read.empty_responses}, "
            f"재시도로 회복한 쪽 {read.recovered_pages}), 결과 {outcome}"
        )
        new = 0
        if reviews_data:
            app_name = read.app_name or f'app_{app_id}'
            try:
                records = self.collect_app_records(
                    app_id, app_name, reviews_data, self._build_parquet_records
                )
            except Exception as e:
                self.logger.exception(f"앱 ID {app_id} 신규 리뷰 확인 실패: {e}")
                return AppCrawlResult(app_id, OUTCOME_ERROR, fetched=len(reviews_data), detail=repr(e), **counts)
            all_records.extend(records)
            new = len(records)
            self.logger.info(f"앱 ID {app_id}: 신규 리뷰 {new}건")
        return AppCrawlResult(app_id, outcome, fetched=len(reviews_data), new=new, detail=detail, **counts)

    @staticmethod
    def _read_nothing(result: AppCrawlResult) -> bool:
        """The app read no review at all: an empty feed, or a request that failed before the first review."""
        return (
            result.fetched == 0 and result.deferred == 0
            and result.outcome in (OUTCOME_FEED_EMPTY, OUTCOME_ERROR)
        )

    def run(self) -> StoreCrawlSummary:
        """크롤러 실행: 모든 앱 순회 후 하루치 단일 파일을 객체 저장소에 업로드하고 결과를 돌려준다.

        앱 하나가 비거나(feed_empty) 중간 쪽이 빠지거나(gap) 실패한(error) 것은 경고다. 리뷰를
        하나도 못 읽은 앱(빈 피드, 또는 첫 리뷰 전에 실패한 요청)이 appstore.max_consecutive_empty_feeds
        개 연달아 나오면 RSS 장애로 보고 남은 앱은 조회하지 않으며(skipped_after_empty_feeds),
        그때까지 모은 리뷰는 올린 뒤 ``failure``를 채워 돌려준다.

        저장된 리뷰가 없는 앱의 빈 피드는 리뷰가 원래 없는 앱일 수 있어 장애 근거로 세지 않는다.
        세지도 끊지도 않으므로 이런 앱이 목록 어디에 몇 개 있든 판정이 바뀌지 않는다(Issue #130).
        저장된 App Store 리뷰가 하나도 없으면(첫 수집) 그 구별을 할 수 없어 모든 빈 피드를 센다.
        조회한 앱이 모두 리뷰를 하나도 못 읽었으면 세는 수와 상관없이 ``failure``를 채운다.

        빈 쪽 재시도의 대기는 실행 전체에서 appstore.empty_page_retry_budget_seconds를 넘지 않는다.
        앱마다 남은 예산을 넘기고, 다 쓰면 그 뒤의 빈 쪽은 한 번씩만 묻는다.
        """
        self.logger.info("App Store 크롤러 실행 시작")

        self.db_connector.create_tables(Base)

        app_ids = self.read_app_ids(self.app_ids_file)
        if not app_ids:
            raise ValueError(f"앱 ID 파일에서 유효한 ID를 찾을 수 없습니다: {self.app_ids_file}")

        self.logger.info(f"총 {len(app_ids)}개 앱의 리뷰를 크롤링합니다.")

        summary = StoreCrawlSummary(store='appstore')
        all_records = []
        nothing_read_in_a_row = 0
        newest_stored = self._newest_stored_review_times(app_ids)
        retry_budget_left = self.empty_page_retry.max_wait_seconds

        for i, app_id in enumerate(app_ids, 1):
            if nothing_read_in_a_row >= self.max_consecutive_empty_feeds:
                summary.apps.append(AppCrawlResult(app_id, OUTCOME_SKIPPED_AFTER_EMPTY_FEEDS))
                continue

            self.logger.info(f"[{i}/{len(app_ids)}] 앱 ID: {app_id} 크롤링 시작...")
            try:
                result = self._crawl_app(
                    app_id, all_records, newest_stored.get(app_id),
                    replace(self.empty_page_retry, max_wait_seconds=retry_budget_left),
                )
            except Exception as e:  # 읽는 중의 예외: 리뷰를 하나도 못 읽은 앱으로 센다
                self.logger.exception(f"앱 ID {app_id} 크롤링 실패: {e}")
                result = AppCrawlResult(app_id, OUTCOME_ERROR, detail=repr(e))
            summary.apps.append(result)
            retry_budget_left -= result.retry_wait_seconds

            may_have_no_reviews = bool(newest_stored) and app_id not in newest_stored
            if result.outcome == OUTCOME_FEED_EMPTY and may_have_no_reviews:
                pass  # 장애 근거도 정상 근거도 아니다
            elif self._read_nothing(result):
                nothing_read_in_a_row += 1
            else:
                nothing_read_in_a_row = 0

            if i < len(app_ids):
                self.wait_between_requests()

        requested = [app for app in summary.apps if app.outcome != OUTCOME_SKIPPED_AFTER_EMPTY_FEEDS]
        if nothing_read_in_a_row >= self.max_consecutive_empty_feeds:
            summary.failure = (
                f"App Store RSS: 리뷰를 하나도 못 읽은 앱이 저장된 리뷰가 없는 앱의 빈 피드를 빼고 "
                f"{nothing_read_in_a_row}개 이어져 장애로 보고 남은 "
                f"{len(summary.apps) - len(requested)}개 앱은 조회하지 않음"
            )
        elif requested and all(self._read_nothing(app) for app in requested):
            summary.failure = f"App Store RSS: 조회한 앱 {len(requested)}개 모두 리뷰를 하나도 못 읽음"

        for app in summary.warnings:
            self.logger.warning(
                f"앱 ID {app.app_id}: {app.outcome}" + (f" ({app.detail})" if app.detail else "")
            )
        totals = summary.as_dict()
        self.logger.info(
            f"크롤링 완료 - 앱 {len(app_ids)}개 중 경고 {len(summary.warnings)}개, "
            f"신규 리뷰 {len(all_records)}건, RSS 요청 {totals['requests']}회 "
            f"(빈 응답 {totals['empty_responses']}회, 재시도로 회복한 쪽 {totals['recovered_pages']}개, "
            f"재시도 대기 {totals['retry_wait_seconds']:.0f}초, 다음 크롤로 미룬 리뷰 {totals['deferred']}건)"
        )

        if all_records:
            try:
                _, count, object_key = self.save_daily_batch(all_records, self._get_platform_type())
                summary.storage_path = object_key
                if object_key:
                    self.logger.info(f"객체 저장소 업로드 완료: {count}개 리뷰 → {object_key}")
                else:
                    self.logger.info("Parquet 쓰기 비활성화 (ENABLE_PARQUET_WRITE=false) — 업로드 건너뜀")
            except ParquetWriteError as e:
                self.logger.error(f"객체 저장소 업로드 실패: {e}")
                raise
        else:
            self.logger.info("업로드할 신규 리뷰 없음")

        if summary.failure:
            self.logger.error(f"❌ {summary.failure}")
        return summary
