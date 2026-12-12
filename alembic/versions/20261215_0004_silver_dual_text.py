"""reviews_preprocessed Silver dual text, source_type, keys

Revision ID: 20261215_0004
Revises: 20261212_0000
Create Date: 2026-12-15 00:00:00.000000

Silver 를 두 갈래 텍스트로 나눈다 (재설계 S1). ``model_input_text`` 는 외부 LLM 에 보내는
입력으로 유니코드 정규화와 PII 마스킹만 거친다. ``display_text`` 는 그 위에 비속어를 가린
표시용이다. ``silver_version`` 은 두 텍스트를 만든 빌더의 판이다. 셋은 함께 만들어지므로
모두 NULL(아직 안 만듦)이거나 모두 값이 있어야 한다. 원문은 계속 ``app_reviews.review_text``
에 있고, ``refined_text`` 는 v1 이 그대로 쓴다.

``source_type`` 은 입력 출처다. 지금은 앱 리뷰뿐이라 값은 ``'APP_REVIEW'`` 하나다.

키도 함께 건다. ORM 은 ``review_id`` 를 기본키로 선언했지만 베이스라인 DDL 에는 없었다.
``review_master_index`` 로 가는 FK 는 ``ON DELETE CASCADE`` 다. Silver 는 다시 만들 수 있는
파생 데이터이고, 리뷰를 내릴 때 가린 텍스트도 함께 지워져야 한다. ``platform_review_id`` 의
UNIQUE 는 cleanse UPSERT 의 충돌 대상이라 그대로 둔다. ``app_review_id`` 는 건드리지 않는다.

기존 행은 고치지 않는다. 새 텍스트 열은 NULL 로 시작해 백필
(``scripts/backfill_silver_text.py``)이 채운다. 중복 ``review_id`` 나
``review_master_index`` 에 없는 ``review_id`` 가 있으면 제약 생성이 실패하고 트랜잭션째
되돌아간다. 옛 0002(지금은 기준 리비전 20261212_0000 에 합쳐짐)처럼 어느 행을 지울지는 데이터 소유자가 정한 뒤 다시 실행한다
(사전 점검 쿼리는 ``docs/silver-dual-text-runbook.md``).

downgrade 는 upgrade 가 더한 것만 뺀다. 새 열의 값은 사라지지만 백필로 다시 만들 수 있다.
"""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261215_0004"
down_revision = "20261212_0000"
branch_labels = None
depends_on = None

TABLE = "reviews_preprocessed"
# 베이스라인의 다른 표처럼 PostgreSQL 기본 이름을 쓴다 (review_master_index_pkey 등).
PRIMARY_KEY_NAME = "reviews_preprocessed_pkey"
# 베이스라인 FK 이름 규칙(FK_<부모>_TO_<자식>)을 PostgreSQL 이 접어 쓰는 소문자 그대로.
FOREIGN_KEY_NAME = "fk_review_master_index_to_reviews_preprocessed"
SOURCE_TYPE_CHECK_NAME = "ck_reviews_preprocessed_source_type"
SILVER_ALL_OR_NONE_CHECK_NAME = "ck_reviews_preprocessed_silver_all_or_none"
# src/models/review_preprocessed.py 의 SOURCE_TYPE_APP_REVIEW 와 같아야 한다.
SOURCE_TYPE_APP_REVIEW = "APP_REVIEW"


def upgrade() -> None:
    op.add_column(
        TABLE,
        sa.Column(
            "model_input_text",
            sa.Text(),
            nullable=True,
            comment="LLM 입력 텍스트: 원문에 유니코드 정규화와 PII 마스킹만 적용 (NULL 은 아직 안 만듦)",
        ),
    )
    op.add_column(
        TABLE,
        sa.Column(
            "display_text",
            sa.Text(),
            nullable=True,
            comment="표시용 텍스트: model_input_text 에 비속어 마스킹 적용",
        ),
    )
    op.add_column(
        TABLE,
        sa.Column(
            "silver_version",
            sa.Text(),
            nullable=True,
            comment="model_input_text / display_text 를 만든 빌더 판 (SILVER_VERSION)",
        ),
    )
    op.add_column(
        TABLE,
        sa.Column(
            "source_type",
            sa.Text(),
            nullable=False,
            server_default=SOURCE_TYPE_APP_REVIEW,
            comment="입력 출처 (APP_REVIEW)",
        ),
    )
    op.create_check_constraint(
        SOURCE_TYPE_CHECK_NAME,
        TABLE,
        f"source_type IN ('{SOURCE_TYPE_APP_REVIEW}')",
    )
    op.create_check_constraint(
        SILVER_ALL_OR_NONE_CHECK_NAME,
        TABLE,
        "(model_input_text IS NULL) = (display_text IS NULL) "
        "AND (model_input_text IS NULL) = (silver_version IS NULL)",
    )
    op.create_primary_key(PRIMARY_KEY_NAME, TABLE, ["review_id"])
    op.create_foreign_key(
        FOREIGN_KEY_NAME,
        TABLE,
        "review_master_index",
        ["review_id"],
        ["review_id"],
        ondelete="CASCADE",
    )


def downgrade() -> None:
    op.drop_constraint(FOREIGN_KEY_NAME, TABLE, type_="foreignkey")
    op.drop_constraint(PRIMARY_KEY_NAME, TABLE, type_="primary")
    op.drop_constraint(SILVER_ALL_OR_NONE_CHECK_NAME, TABLE, type_="check")
    op.drop_constraint(SOURCE_TYPE_CHECK_NAME, TABLE, type_="check")
    op.drop_column(TABLE, "source_type")
    op.drop_column(TABLE, "silver_version")
    op.drop_column(TABLE, "display_text")
    op.drop_column(TABLE, "model_input_text")
