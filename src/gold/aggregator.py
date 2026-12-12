"""Gold Layer - Aggregator

ANALYZED 상태의 리뷰를 집계하여 Fact 테이블과 서빙 마트를 갱신합니다.

집계 대상 테이블:
  - fact_service_review_daily   : 일별 서비스 리뷰 통계
  - fact_service_aspect_daily   : 일별 서비스 애스펙트 통계
  - fact_category_radar_scores  : 카테고리별 레이더 점수
  - srv_daily_review_list       : 비정규화 와이드 테이블 (대시보드용)

Usage:
    aggregator = GoldAggregator()
    aggregator.run(target_date=date.today())
"""

from __future__ import annotations

import os
from datetime import date, timedelta
from pathlib import Path
from typing import List, Optional

from sqlalchemy import text

from src.gold.assigner_ids import ASSIGNER_RULE, KNOWN_ASSIGNERS
from src.utils.db_connector import DatabaseConnector
from src.utils.logger import get_logger

# 서빙 마트에 노출할 배정기. reviews_assigned 는 리뷰당 배정기별 1행을 담으므로
# (기준 스키마의 UNIQUE, 원래 리비전 20260813_0002) 필터가 없으면 나중에 INSERT 된 쪽이 마트를 결정하고,
# 실패 행이 정상 배정을 가린다.
#
# 규칙 베이스라인이 기본이고, LLM 배정으로 노출을 바꾸는 것은 재배포가 아니라
# 환경변수 전환이어야 한다 — 되돌리기가 값 하나 되돌리기여야 하기 때문이다.
PRODUCTION_ASSIGNER_ENV = "DEPT_PRODUCTION_ASSIGNER"


def _load_env() -> None:
    """저장소 루트 .env 를 로드한다 (dept_assigner / action_analyzer 와 동일)."""
    try:
        from dotenv import load_dotenv

        load_dotenv(Path(__file__).resolve().parents[2] / ".env")
    except ImportError:  # pragma: no cover - dotenv 미설치 환경
        pass


def resolve_production_assigner() -> str:
    """노출 배정기를 읽는다. 인스턴스 생성 시점이지 모듈 import 시점이 아니다.

    import 시점에 읽으면 .env 로드보다 먼저 평가되어 환경변수가 조용히 무시된다.
    DAG 의 gold_aggregate 태스크는 ``python -c`` 로 실행되어 dotenv 를 전혀
    로드하지 않으므로, 정작 이 값을 쓰는 경로에서 전환이 먹지 않는다. 그래서
    형제 모듈(LLMAssigner.__init__)처럼 .env 를 명시적으로 로드하고 여기서 읽는다.

    오타는 조용히 지나가면 안 된다. 마트 질의가 LEFT JOIN 이라 알 수 없는 값이
    들어와도 행이 사라지지 않고 배정 컬럼만 전부 NULL 이 된다 — 실패가 아니라
    '배정이 하나도 없는 하루'처럼 보인다.
    """
    _load_env()
    value = os.getenv(PRODUCTION_ASSIGNER_ENV, ASSIGNER_RULE).strip()
    if value not in KNOWN_ASSIGNERS:
        raise ValueError(
            f"{PRODUCTION_ASSIGNER_ENV}={value!r} 는 알 수 없는 배정기다. "
            f"허용: {', '.join(KNOWN_ASSIGNERS)}"
        )
    return value


class GoldAggregator:
    """Gold Layer 집계기.

    Orchestrator 완료 후 target_date 기준으로 Fact 테이블을 UPSERT합니다.
    """

    def __init__(self, config_path: str = "config/crawler_config.yml"):
        self.logger = get_logger(__name__)
        self.db_connector = DatabaseConnector(config_path)
        self.production_assigner = resolve_production_assigner()

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def run(self, target_date: Optional[date] = None, retention_days: int = 14) -> dict:
        """target_date 기준 집계 실행.

        Args:
            target_date: 집계할 날짜. None이면 오늘 날짜 사용.
            retention_days: 파티션 보존 기간(일). 기본 14일.

        Returns:
            {"date": str, "tables_updated": list[str], "dropped_partitions": int}
        """
        if target_date is None:
            target_date = date.today()

        self.logger.info(f"Gold Aggregator 시작: target_date={target_date}")

        session = self.db_connector.get_session()
        updated = []
        try:
            self._upsert_fact_service_review_daily(session, target_date)
            updated.append("fact_service_review_daily")

            self._upsert_fact_service_aspect_daily(session, target_date)
            updated.append("fact_service_aspect_daily")

            self._upsert_fact_category_radar_scores(session, target_date)
            updated.append("fact_category_radar_scores")

            self._upsert_srv_daily_review_list(session, target_date)
            updated.append("srv_daily_review_list")

            session.commit()

        except Exception:
            session.rollback()
            self.logger.exception(f"Gold Aggregator 실패: target_date={target_date}")
            raise
        finally:
            session.close()

        dropped = 0
        try:
            session = self.db_connector.get_session()
            try:
                dropped = self._drop_old_partitions(session, retention_days)
                session.commit()
            except Exception:
                session.rollback()
                raise
            finally:
                session.close()
        except Exception:
            self.logger.exception(
                f"TTL 파티션 삭제 실패(집계는 성공 커밋됨): target_date={target_date}"
            )

        self.logger.info(
            f"Gold Aggregator 완료: date={target_date}, tables={updated}, "
            f"dropped_partitions={dropped}"
        )
        return {"date": str(target_date), "tables_updated": updated, "dropped_partitions": dropped}

    def run_range(
        self,
        start_date: date,
        end_date: date,
        retention_days: int = 14,
    ) -> dict:
        """ANALYZED 레코드 중 지정 날짜 범위만 집계.

        예외 상황에서 과거 날짜를 명시적으로 재집계할 수 있도록 범위를 제한한다.
        날짜별로 독립 커밋하여 중간 실패 시에도 성공한 날짜의 진행 상황을 보존한다.
        """
        if start_date > end_date:
            raise ValueError("start_date must be on or before end_date")

        session = self.db_connector.get_session()
        updated_dates: List[str] = []
        failed_dates: List[str] = []
        try:
            dates = self._fetch_analyzed_dates(
                session,
                start_date=start_date,
                end_date=end_date,
            )
            if not dates:
                self.logger.info(
                    "Gold Aggregator run_range: 집계 대상 날짜 없음 "
                    f"(start_date={start_date}, end_date={end_date})"
                )
                return {"dates": [], "failed_dates": [], "tables_updated": [], "dropped_partitions": 0}

            self.logger.info(
                "Gold Aggregator run_range: "
                f"{len(dates)}개 날짜 집계 시작 (start_date={start_date}, end_date={end_date})"
            )
            for d in dates:
                try:
                    self._upsert_fact_service_review_daily(session, d)
                    self._upsert_fact_service_aspect_daily(session, d)
                    self._upsert_fact_category_radar_scores(session, d)
                    self._upsert_srv_daily_review_list(session, d)
                    session.commit()
                    updated_dates.append(str(d))
                except Exception:
                    session.rollback()
                    self.logger.exception(f"Gold Aggregator run_range 날짜 집계 실패, 스킵: date={d}")
                    failed_dates.append(str(d))

            self.logger.info(
                f"Gold Aggregator run_range 완료: updated={updated_dates}, failed={failed_dates}"
            )
            if failed_dates:
                raise RuntimeError(
                    f"Gold Aggregator run_range: 일부 날짜 집계 실패 {failed_dates} "
                    f"(성공: {updated_dates})"
                )
        finally:
            session.close()

        dropped = 0
        try:
            session = self.db_connector.get_session()
            try:
                dropped = self._drop_old_partitions(session, retention_days)
                session.commit()
            except Exception:
                session.rollback()
                raise
            finally:
                session.close()
        except Exception:
            self.logger.exception("run_range TTL 파티션 삭제 실패(집계는 성공 커밋됨)")

        return {
            "dates": updated_dates,
            "failed_dates": failed_dates,
            "tables_updated": [
                "fact_service_review_daily",
                "fact_service_aspect_daily",
                "fact_category_radar_scores",
                "srv_daily_review_list",
            ],
            "dropped_partitions": dropped,
        }

    def run_all(self, retention_days: int = 14) -> dict:
        """ANALYZED 레코드의 모든 distinct 날짜를 집계.

        전체 백필이 필요할 때만 명시적으로 사용한다.
        """
        return self.run_range(
            start_date=date.min,
            end_date=date.max,
            retention_days=retention_days,
        )

    # ------------------------------------------------------------------
    # Per-table UPSERT helpers
    # ------------------------------------------------------------------

    def _fetch_analyzed_dates(
        self,
        session,
        start_date: Optional[date] = None,
        end_date: Optional[date] = None,
    ) -> List[date]:
        """ANALYZED 레코드가 존재하는 distinct 날짜 조회."""
        clauses = [
            "processing_status = 'ANALYZED'",
            "review_created_at IS NOT NULL",
        ]
        params = {}
        if start_date is not None:
            clauses.append("DATE_TRUNC('day', review_created_at)::date >= :start_date")
            params["start_date"] = start_date
        if end_date is not None:
            clauses.append("DATE_TRUNC('day', review_created_at)::date <= :end_date")
            params["end_date"] = end_date

        sql = text(f"""
            SELECT DISTINCT DATE_TRUNC('day', review_created_at)::date AS d
            FROM review_master_index
            WHERE {' AND '.join(clauses)}
            ORDER BY d
        """)
        return [row.d for row in session.execute(sql, params)]

    def _drop_old_partitions(self, session, retention_days: int = 14) -> int:
        """retention_days 초과 파티션 DROP.

        pg_catalog.pg_inherits 에서 srv_daily_review_list 자식 파티션 목록을 조회하고,
        파티션명에서 날짜를 파싱하여 cutoff 이전 파티션을 삭제한다.
        """
        cutoff = date.today() - timedelta(days=retention_days)
        sql = text(r"""
            SELECT c.relname
            FROM pg_catalog.pg_inherits i
            JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
            JOIN pg_catalog.pg_class p ON p.oid = i.inhparent
            WHERE p.relname = 'srv_daily_review_list'
              AND c.relname ~ '^srv_daily_review_list_\d{4}_\d{2}_\d{2}$'
        """)
        rows = session.execute(sql).fetchall()
        dropped = 0
        for (relname,) in rows:
            date_part = relname[len("srv_daily_review_list_"):]
            partition_date = date.fromisoformat(date_part.replace("_", "-"))
            if partition_date < cutoff:
                session.execute(text(f"DROP TABLE IF EXISTS public.{relname}"))
                self.logger.info(f"파티션 삭제: {relname}")
                dropped += 1
        return dropped

    def _ensure_partition(self, target_date: date) -> None:
        """srv_daily_review_list 파티션이 없으면 생성.

        PostgreSQL의 FOR VALUES FROM ... TO ... 절은 bind parameter를 허용하지 않으므로
        날짜를 ISO 문자열 리터럴로 직접 삽입. partition_name은 date.strftime으로
        생성되어 숫자·언더스코어만 포함하므로 안전함.

        집계 트랜잭션과 분리된 autocommit 연결에서 DDL을 즉시 커밋하여 parent table
        락 보유 시간을 최소화한다.
        """
        partition_name = f"srv_daily_review_list_{target_date.strftime('%Y_%m_%d')}"
        next_date = target_date + timedelta(days=1)
        ddl = text(
            f"CREATE TABLE IF NOT EXISTS public.{partition_name} "
            f"PARTITION OF public.srv_daily_review_list "
            f"FOR VALUES FROM ('{target_date.isoformat()}') TO ('{next_date.isoformat()}')"
        )
        with self.db_connector.get_autocommit_connection() as conn:
            conn.execute(ddl)
        self.logger.debug(f"파티션 확인/생성: {partition_name}")

    def _upsert_fact_service_review_daily(self, session, target_date: date) -> None:
        """fact_service_review_daily UPSERT."""
        sql = text("""
            INSERT INTO fact_service_review_daily
                (date, service_id, platform_type,
                 total_review_cnt, action_required_cnt, attention_required_cnt,
                 avg_rating, pos_count, neg_count, action_ratio)
            SELECT
                DATE_TRUNC('day', rmi.review_created_at)::date AS date,
                rmi.service_id,
                ar.platform_type,
                COUNT(*)                                        AS total_review_cnt,
                SUM(CASE WHEN raa.is_action_required    THEN 1 ELSE 0 END) AS action_required_cnt,
                SUM(CASE WHEN raa.is_attention_required THEN 1 ELSE 0 END) AS attention_required_cnt,
                AVG(ar.rating)                                  AS avg_rating,
                COUNT(DISTINCT CASE WHEN avg_sent.avg_score >= 0.5 THEN rmi.review_id END) AS pos_count,
                COUNT(DISTINCT CASE WHEN avg_sent.avg_score <  0.5 THEN rmi.review_id END) AS neg_count,
                ROUND(
                    SUM(CASE WHEN raa.is_action_required THEN 1 ELSE 0 END)::NUMERIC
                    / NULLIF(COUNT(*), 0), 4
                )::FLOAT AS action_ratio
            FROM review_master_index rmi
            JOIN review_action_analysis raa USING (review_id)
            JOIN app_reviews ar ON ar.platform_review_id = rmi.platform_review_id
            LEFT JOIN (
                SELECT review_id, AVG(sentiment_score) AS avg_score
                FROM review_aspects GROUP BY review_id
            ) avg_sent ON avg_sent.review_id = rmi.review_id
            WHERE rmi.processing_status = 'ANALYZED'
              AND DATE_TRUNC('day', rmi.review_created_at)::date = :target_date
              AND rmi.service_id IS NOT NULL
              AND ar.platform_type IS NOT NULL
            GROUP BY 1, 2, 3
            ON CONFLICT (date, service_id, platform_type)
            DO UPDATE SET
                total_review_cnt       = EXCLUDED.total_review_cnt,
                action_required_cnt    = EXCLUDED.action_required_cnt,
                attention_required_cnt = EXCLUDED.attention_required_cnt,
                avg_rating             = EXCLUDED.avg_rating,
                pos_count              = EXCLUDED.pos_count,
                neg_count              = EXCLUDED.neg_count,
                action_ratio           = EXCLUDED.action_ratio
        """)
        session.execute(sql, {"target_date": target_date})
        self.logger.debug(f"fact_service_review_daily UPSERT 완료: {target_date}")

    def _upsert_fact_service_aspect_daily(self, session, target_date: date) -> None:
        """fact_service_aspect_daily UPSERT."""
        sql = text("""
            INSERT INTO fact_service_aspect_daily
                (date, service_id, keyword, mention_cnt, avg_sentiment_score)
            SELECT
                DATE_TRUNC('day', rmi.review_created_at)::date AS date,
                rmi.service_id,
                ra.keyword,
                COUNT(*)                                        AS mention_cnt,
                AVG(ra.sentiment_score)                         AS avg_sentiment_score
            FROM review_aspects ra
            JOIN review_master_index rmi USING (review_id)
            WHERE rmi.processing_status = 'ANALYZED'
              AND DATE_TRUNC('day', rmi.review_created_at)::date = :target_date
              AND rmi.service_id IS NOT NULL
              AND ra.keyword IS NOT NULL
            GROUP BY 1, 2, 3
            ON CONFLICT (date, service_id, keyword)
            DO UPDATE SET
                mention_cnt         = EXCLUDED.mention_cnt,
                avg_sentiment_score = EXCLUDED.avg_sentiment_score
        """)
        session.execute(sql, {"target_date": target_date})
        self.logger.debug(f"fact_service_aspect_daily UPSERT 완료: {target_date}")

    def _upsert_fact_category_radar_scores(self, session, target_date: date) -> None:
        """fact_category_radar_scores UPSERT."""
        sql = text("""
            INSERT INTO fact_category_radar_scores
                (date, service_id, category_type, avg_sentiment_score, review_cnt)
            SELECT
                DATE_TRUNC('day', rmi.review_created_at)::date AS date,
                rmi.service_id,
                ra.category::category_type                     AS category_type,
                AVG(ra.sentiment_score)                        AS avg_sentiment_score,
                COUNT(DISTINCT ra.review_id)                   AS review_cnt
            FROM review_aspects ra
            JOIN review_master_index rmi USING (review_id)
            WHERE rmi.processing_status = 'ANALYZED'
              AND DATE_TRUNC('day', rmi.review_created_at)::date = :target_date
              AND rmi.service_id IS NOT NULL
              AND ra.category IN ('USABILITY', 'STABILITY', 'DESIGN', 'CUSTOMER_SUPPORT', 'SPEED')
            GROUP BY 1, 2, 3
            ON CONFLICT (date, service_id, category_type)
            DO UPDATE SET
                avg_sentiment_score = EXCLUDED.avg_sentiment_score,
                review_cnt          = EXCLUDED.review_cnt
        """)
        session.execute(sql, {"target_date": target_date})
        self.logger.debug(f"fact_category_radar_scores UPSERT 완료: {target_date}")

    def _upsert_srv_daily_review_list(self, session, target_date: date) -> None:
        """srv_daily_review_list UPSERT (비정규화 와이드 테이블)."""
        self._ensure_partition(target_date)
        sql = text("""
            INSERT INTO srv_daily_review_list (
                review_id, date, service_id, refined_text, review_summary,
                rating, reviewed_at, sentiment_score, is_action_required,
                is_attention_required, assigned_dept, keyword, confidence
            )
            SELECT
                rmi.review_id,
                DATE_TRUNC('day', rmi.review_created_at)::date AS date,
                rmi.service_id,
                rp.refined_text,
                raa.review_summary,
                ar.rating,
                rmi.review_created_at                          AS reviewed_at,
                (SELECT AVG(ra_sent.sentiment_score)
                 FROM review_aspects ra_sent
                 WHERE ra_sent.review_id = rmi.review_id)      AS sentiment_score,
                raa.is_action_required,
                raa.is_attention_required,
                rvs.assigned_dept,
                ARRAY(SELECT DISTINCT ra_kw.keyword
                      FROM review_aspects ra_kw
                      WHERE ra_kw.review_id = rmi.review_id
                        AND ra_kw.keyword IS NOT NULL)         AS keyword,
                rvs.confidence
            FROM review_master_index rmi
            JOIN review_action_analysis raa USING (review_id)
            JOIN app_reviews ar ON ar.platform_review_id = rmi.platform_review_id
            LEFT JOIN reviews_preprocessed rp ON rp.review_id = rmi.review_id
            LEFT JOIN (
                SELECT DISTINCT ON (review_id) review_id, assigned_dept, confidence
                FROM reviews_assigned
                WHERE NOT is_failed AND assigner = :production_assigner
                ORDER BY review_id, created_at DESC
            ) rvs ON rvs.review_id = rmi.review_id
            WHERE rmi.processing_status = 'ANALYZED'
              AND DATE_TRUNC('day', rmi.review_created_at)::date = :target_date
            ON CONFLICT (review_id, date)
            DO UPDATE SET
                review_summary        = EXCLUDED.review_summary,
                sentiment_score       = EXCLUDED.sentiment_score,
                is_action_required    = EXCLUDED.is_action_required,
                is_attention_required = EXCLUDED.is_attention_required,
                assigned_dept         = EXCLUDED.assigned_dept,
                keyword               = EXCLUDED.keyword,
                confidence            = EXCLUDED.confidence
        """)
        session.execute(
            sql,
            {"target_date": target_date, "production_assigner": self.production_assigner},
        )
        self.logger.debug(f"srv_daily_review_list UPSERT 완료: {target_date}")