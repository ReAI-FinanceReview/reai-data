"""schema baseline (0001-0003 squashed)

Revision ID: 20261212_0000
Revises:
Create Date: 2026-12-12 00:00:00.000000

운영 DB 를 만들기 전에 기준을 새로 묶는다 (#178). 이 리비전 하나가 옛 사슬
``20260430_0001``(schema v4 기준) → ``20260813_0002``(``reviews_assigned.assigner`` 와
``(review_id, assigner)`` UNIQUE) → ``20261125_0003``(``processing_status_type`` 의
``SKIPPED``)를 적용한 스키마를 만든다. 다른 점은 주석뿐이다. 이제 쓰지 않는 저장소
제품과 경로 형식을 적던 주석 네 개(``app_reviews``, ``reviews_preprocessed`` 표 주석,
``review_master_index.storage_path`` 열 주석, ``idx_review_master_index_storage_path`` 인덱스
주석)를 저장소 중립 문구로 바꿨다.

SQL 은 옆의 ``.sql`` 파일이고 ``sql/schema_v4.sql`` 과 바이트까지 같다
(``tests/unit/test_alembic_config.py`` 가 확인). 옛 사슬로 만든 DB 는 이 DDL 을 다시
돌리지 않고 ``alembic stamp --purge 20261212_0000`` 으로 옮긴다
(``docs/schema-management.md``). 번호는 0004 부터 이어진다.
"""

from __future__ import annotations

from pathlib import Path

from alembic import op


revision = "20261212_0000"
down_revision = None
branch_labels = None
depends_on = None


def _baseline_sql() -> str:
    return (Path(__file__).with_name("20261212_0000_schema_baseline.sql")).read_text()


def upgrade() -> None:
    raw_connection = op.get_bind().connection
    cursor = raw_connection.cursor()
    cursor.execute(_baseline_sql())


def downgrade() -> None:
    raise RuntimeError(
        "schema baseline downgrade is intentionally unsupported; "
        "reset a local database with scripts/bootstrap_db.py instead"
    )
