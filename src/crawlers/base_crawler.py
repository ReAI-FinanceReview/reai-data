"""
기본 크롤러 클래스
"""
import time
from abc import ABC, abstractmethod
from typing import Callable, List, Dict, Any, Optional, Tuple, Set
from pathlib import Path
from datetime import datetime, timezone
from uuid import UUID
from uuid6 import uuid7

try:
    import yaml
    YAML_AVAILABLE = True
except ImportError:
    YAML_AVAILABLE = False

from ..utils.logger import get_logger
from ..utils.file_manager import FileManager
from ..utils.data_processor import DataProcessor
from .crawl_outcome import StoreCrawlSummary


class BaseCrawler(ABC):
    """기본 크롤러 추상 클래스"""
    
    def __init__(self, config_path: str = None):
        self.logger = get_logger(self.__class__.__name__.lower())

        # 설정 로드
        self.config = self._load_config(config_path)

        output_cfg = self.config.get("output", {}) if isinstance(self.config, dict) else {}
        output_enabled = output_cfg.get("enabled", True)
        output_base = output_cfg.get("base_directory", "data")

        self.file_manager = FileManager(base_path=output_base, enabled=output_enabled)
        self.data_processor = DataProcessor()

        # 공통 설정
        self.delay = self.config.get('global', {}).get('delay_between_requests', 2)
        self.max_retries = self.config.get('global', {}).get('max_retries', 3)
        self.timeout = self.config.get('global', {}).get('timeout', 30)

        # Parquet 쓰기 활성화 여부 (하위 클래스에서 override 가능)
        import os
        self.enable_parquet = os.getenv('ENABLE_PARQUET_WRITE', 'true').lower() == 'true'

        # 객체 저장소 클라이언트: 첫 사용 시 초기화 (lazy)
        self._storage = None
    
    def _load_config(self, config_path: str = None) -> Dict[str, Any]:
        """설정 파일 로드"""
        if config_path is None:
            config_path = Path(__file__).parent.parent.parent / "config" / "crawler_config.yml"
        
        if not YAML_AVAILABLE:
            self.logger.warning("PyYAML이 설치되지 않았습니다. 기본 설정을 사용합니다.")
            return self._get_default_config()
        
        try:
            with open(config_path, 'r', encoding='utf-8') as f:
                return yaml.safe_load(f)
        except Exception as e:
            self.logger.error(f"설정 파일을 로드할 수 없습니다: {e}")
            return self._get_default_config()
    
    def _get_default_config(self) -> Dict[str, Any]:
        """기본 설정 반환"""
        return {
            'global': {
                'delay_between_requests': 2,
                'max_retries': 3,
                'timeout': 30
            },
            'output': {
                'base_directory': 'data/raw',
                'file_format': 'csv',
                'encoding': 'utf-8-sig'
            }
        }
    
    def read_app_ids(self, filename: str) -> List[str]:
        """앱 ID 파일 읽기"""
        app_ids = []
        try:
            with open(filename, encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if not line or line.startswith('#'):
                        continue
                    # 주석이 붙은 경우 분리
                    app_id = line.split('#')[0].strip()
                    if app_id:
                        app_ids.append(app_id)
        except FileNotFoundError:
            self.logger.error(f"앱 ID 파일을 찾을 수 없습니다: {filename}")
        except Exception as e:
            self.logger.error(f"앱 ID 파일 읽기 오류: {e}")
        
        return app_ids
    
    def wait_between_requests(self):
        """요청 간 대기"""
        time.sleep(self.delay)
    
    @abstractmethod
    def crawl_reviews(self, app_id: str) -> List[Dict[str, Any]]:
        """리뷰 크롤링 (하위 클래스에서 구현)"""
        pass
    
    @abstractmethod
    def run(self) -> StoreCrawlSummary:
        """크롤러 실행 (하위 클래스에서 구현): 앱별 결과와 스토어 단위 실패를 담은 요약을 돌려준다"""
        pass

    # ========================================
    # Common Helper Methods (Issue #6 Fix)
    # ========================================

    @abstractmethod
    def _get_platform_type(self):
        """Get platform type enum (APPSTORE or PLAYSTORE)."""
        pass

    @abstractmethod
    def _extract_platform_review_id(self, review_data: Dict[str, Any]) -> str:
        """Extract platform-specific review ID from review data."""
        pass

    def _get_or_create_app(self, session, app_id: str, app_name: Optional[str], platform_type) -> Any:
        """Get existing app or create new one.

        Args:
            session: Database session
            app_id: Platform-specific app ID
            app_name: App display name (optional)
            platform_type: PlatformType enum

        Returns:
            App record
        """
        from ..models.apps import App

        app = session.query(App).filter_by(
            platform_app_id=app_id,
            platform_type=platform_type
        ).first()

        if not app:
            app = App(
                app_id=uuid7(),
                platform_app_id=app_id,
                name=app_name or f'app_{app_id}',
                platform_type=platform_type
            )
            session.add(app)
            session.flush()
            self.logger.info(f"Created new app: {app.name} ({app_id})")

        return app

    def _get_existing_platform_ids(self, session, app_uuid: UUID, platform_type) -> Set[str]:
        """Get set of existing platform_review_ids for idempotency check.

        Args:
            session: Database session
            app_uuid: App UUID (not platform_app_id)
            platform_type: PlatformType enum

        Returns:
            Set of existing platform_review_ids
        """
        from ..models.review_master_index import ReviewMasterIndex

        existing_platform_ids = set(
            row.platform_review_id for row in
            session.query(ReviewMasterIndex.platform_review_id).filter_by(
                app_id=app_uuid,
                platform_type=platform_type
            ).all()
        )

        return existing_platform_ids

    def _filter_new_reviews(
        self,
        reviews_data: List[Dict[str, Any]],
        existing_platform_ids: Set[str]
    ) -> List[Dict[str, Any]]:
        """Filter out duplicate reviews based on platform_review_id.

        Args:
            reviews_data: List of review dictionaries from API
            existing_platform_ids: Set of existing platform_review_ids

        Returns:
            List of new (non-duplicate) reviews
        """
        new_reviews = []
        seen_platform_ids = set(existing_platform_ids)
        for review in reviews_data:
            platform_review_id = self._extract_platform_review_id(review)
            if platform_review_id and platform_review_id not in seen_platform_ids:
                new_reviews.append(review)
                seen_platform_ids.add(platform_review_id)

        return new_reviews

    def _create_review_id_and_timestamp_caches(
        self,
        new_reviews_data: List[Dict[str, Any]],
        parse_reviewed_at_func
    ) -> Tuple[Dict[str, UUID], Dict[str, datetime]]:
        """Create caches for review_ids and parsed timestamps.

        Args:
            new_reviews_data: List of new review dictionaries
            parse_reviewed_at_func: Function to parse reviewed_at timestamp

        Returns:
            Tuple of (review_id_map, reviewed_at_cache)
        """
        review_id_map = {}
        reviewed_at_cache = {}

        for review_data in new_reviews_data:
            platform_review_id = self._extract_platform_review_id(review_data)
            if not platform_review_id:
                continue

            # Generate UUID v7 (time-sortable)
            review_id = uuid7()
            review_id_map[platform_review_id] = review_id

            # Parse and cache reviewed_at timestamp
            reviewed_at = parse_reviewed_at_func(review_data)
            reviewed_at_cache[platform_review_id] = reviewed_at

        return review_id_map, reviewed_at_cache

    def collect_app_records(
        self,
        app_id: str,
        app_name: Optional[str],
        reviews_data: List[Dict[str, Any]],
        build_parquet_records_func: Callable
    ) -> List:
        """앱 하나의 리뷰를 dedup 처리 후 Parquet 레코드 목록으로 반환. Parquet/객체 저장소 I/O 없음 (DB 읽기/쓰기만 수행).

        Args:
            app_id: Platform-specific app ID
            app_name: App display name (optional)
            reviews_data: List of review dictionaries from API
            build_parquet_records_func: Platform-specific function to build Parquet records.

        Returns:
            List[AppReviewSchema]: 새 리뷰 레코드 목록. 중복이면 빈 리스트.
        """
        if not self.enable_parquet:
            return []

        session = self.db_connector.get_session()
        try:
            platform_type = self._get_platform_type()
            app = self._get_or_create_app(session, app_id, app_name, platform_type)

            existing_platform_ids = self._get_existing_platform_ids(session, app.app_id, platform_type)
            new_reviews_data = self._filter_new_reviews(reviews_data, existing_platform_ids)

            if not new_reviews_data:
                self.logger.info(f"No new reviews for app {app_id} (all duplicates)")
                return []

            self.logger.info(f"Found {len(new_reviews_data)} new reviews for {app_id}")

            review_id_map, reviewed_at_cache = self._create_review_id_and_timestamp_caches(
                new_reviews_data,
                self._parse_reviewed_at
            )

            parquet_records = build_parquet_records_func(
                new_reviews_data, review_id_map, reviewed_at_cache, app
            )

            session.commit()
            return parquet_records

        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def save_crawl_batch(
        self,
        app_id: str,
        app_name: Optional[str],
        reviews_data: List[Dict[str, Any]],
        build_parquet_records_func: Callable,
    ) -> Tuple[Optional[UUID], int, Optional[Path]]:
        """앱 단위 리뷰를 로컬 Parquet 파일과 PENDING ingestion_batch로 저장."""
        from ..crawlers.exceptions import ParquetWriteError
        from ..models.ingestion_batch import IngestionBatch
        from ..models.enums import IngestionBatchStatusType

        if not self.enable_parquet:
            return None, 0, None

        session = self.db_connector.get_session()
        try:
            platform_type = self._get_platform_type()
            app = self._get_or_create_app(session, app_id, app_name, platform_type)
            existing_platform_ids = self._get_existing_platform_ids(
                session, app.app_id, platform_type
            )
            memory_key = (platform_type.value, app_id)
            seen_by_app = getattr(self, "_seen_crawl_platform_ids", {})
            existing_platform_ids.update(seen_by_app.get(memory_key, set()))
            new_reviews_data = self._filter_new_reviews(reviews_data, existing_platform_ids)

            if not new_reviews_data:
                session.commit()
                return None, 0, None

            review_id_map, reviewed_at_cache = self._create_review_id_and_timestamp_caches(
                new_reviews_data,
                self._parse_reviewed_at,
            )
            parquet_records = build_parquet_records_func(
                new_reviews_data,
                review_id_map,
                reviewed_at_cache,
                app,
            )

            if not parquet_records:
                session.commit()
                return None, 0, None

            try:
                parquet_path = self.parquet_writer.write_batch(parquet_records)
            except Exception as exc:
                session.rollback()
                raise ParquetWriteError(str(exc)) from exc

            now = datetime.now(timezone.utc)
            batch = IngestionBatch(
                batch_id=uuid7(),
                source_type=platform_type,
                platform_app_id=app_id,
                app_name=app_name,
                storage_path=str(parquet_path),
                file_format="parquet",
                record_count=len(parquet_records),
                status=IngestionBatchStatusType.PENDING,
                retry_count=0,
                max_retries=self.max_retries,
                created_at=now,
                updated_at=now,
            )
            session.add(batch)
            try:
                session.commit()
            except Exception:
                session.rollback()
                self._cleanup_local_parquet_artifact(parquet_path)
                raise

            seen_by_app.setdefault(memory_key, set()).update(review_id_map)
            self._seen_crawl_platform_ids = seen_by_app
            return batch.batch_id, len(parquet_records), parquet_path

        except Exception:
            session.rollback()
            raise
        finally:
            session.close()

    def _cleanup_local_parquet_artifact(self, parquet_path: Path) -> None:
        """Remove a local Parquet artifact after DB registration failure."""
        try:
            Path(parquet_path).unlink(missing_ok=True)
            self.logger.warning(f"Rolled back orphaned local Parquet file: {parquet_path}")
        except Exception as cleanup_err:
            self.logger.error(
                f"Failed to clean up orphaned local Parquet file {parquet_path}: {cleanup_err}"
            )

    def save_daily_batch(
        self,
        all_records: List,
        platform_type,
        partition_date: Optional[datetime] = None
    ) -> Tuple[Optional[UUID], int, Optional[str]]:
        """모든 앱의 레코드를 객체 저장소에 하루치 단일 파일로 업로드 + ingestion_batch PENDING 등록.

        Args:
            all_records: 하루치 전체 AppReviewSchema 목록
            platform_type: PlatformType enum
            partition_date: 파티셔닝 기준 일자 (기본: 현재 UTC)

        Returns:
            Tuple of (batch_id, record_count, object_key).
            Returns (None, 0, None) if all_records is empty.

        Raises:
            ParquetWriteError: 객체 저장소 업로드 실패 시
        """
        from ..crawlers.exceptions import ParquetWriteError
        from ..models.ingestion_batch import IngestionBatch
        from ..models.enums import IngestionBatchStatusType
        from ..utils.oci_storage_client import OCIStorageClient
        import pyarrow as pa

        if not all_records:
            return None, 0, None

        if not self.enable_parquet:
            self.logger.warning("Parquet write disabled (ENABLE_PARQUET_WRITE=false) — skipping batch")
            return None, 0, None

        # 파티션 경로와 파일명에 동일한 타임스탬프 사용 (자정 경계 불일치 방지)
        now = datetime.now(timezone.utc)
        if partition_date is None:
            partition_date = now

        year = partition_date.year
        month = f"{partition_date.month:02d}"
        day = f"{partition_date.day:02d}"
        timestamp = now.strftime('%Y%m%d_%H%M%S')
        microseconds = f"{now.microsecond:06d}"
        platform_name = platform_type.value.lower()
        object_key = (
            f"bronze/app_reviews/year={year}/month={month}/day={day}"
            f"/{platform_name}_{timestamp}_{microseconds}.parquet"
        )

        data_dicts = [r.model_dump() for r in all_records]
        table = pa.Table.from_pylist(data_dicts)

        try:
            if self._storage is None:
                self._storage = OCIStorageClient()
            self._storage.put_parquet(object_key, table)
            self.logger.info(f"Object storage upload OK: {len(all_records)} reviews → {object_key}")
        except Exception as e:
            self.logger.error(f"Object storage upload FAILED: {e}")
            raise ParquetWriteError(f"Object storage upload failed: {e}") from e

        session = self.db_connector.get_session()
        try:
            batch = IngestionBatch(
                batch_id=uuid7(),
                source_type=platform_type,
                platform_app_id='daily_batch',
                app_name=None,
                storage_path=object_key,
                file_format='parquet',
                record_count=len(all_records),
                status=IngestionBatchStatusType.PENDING,
                retry_count=0,
                max_retries=self.max_retries,
                created_at=now,
                updated_at=now
            )
            session.add(batch)
            session.commit()
            self.logger.info(
                f"ingestion_batch PENDING registered: batch_id={batch.batch_id}, "
                f"records={len(all_records)}, key={object_key}"
            )
            return batch.batch_id, len(all_records), object_key
        except Exception:
            session.rollback()
            # Best-effort cleanup: remove orphaned Parquet file from object storage
            try:
                self._storage.delete_object(object_key)
                self.logger.warning(f"Rolled back orphaned object storage file: {object_key}")
            except Exception as cleanup_err:
                self.logger.error(
                    f"Failed to clean up orphaned object storage file {object_key}: {cleanup_err}"
                )
            raise
        finally:
            session.close()
