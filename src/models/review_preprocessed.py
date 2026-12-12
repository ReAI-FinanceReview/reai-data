"""전처리된 리뷰 데이터 모델 (Silver - NAS Parquet)

This module defines the ReviewPreprocessed model for cleaned review text.
Note: This table is stored as Parquet on NAS, not actively queried in DB.
"""

from sqlalchemy import CheckConstraint, Column, DateTime, ForeignKey, Text
from sqlalchemy.dialects.postgresql import UUID
from sqlalchemy.sql import func

from .base import Base

# 리비전 20261215_0004 의 source_type 기본값·CHECK 값과 같아야 한다. 지금은 앱 리뷰뿐이다.
SOURCE_TYPE_APP_REVIEW = 'APP_REVIEW'


class ReviewPreprocessed(Base):
    """전처리된 리뷰 데이터 테이블 (Silver - NAS Parquet)

    텍스트 정제가 완료된 리뷰 데이터를 저장합니다.
    실제로는 NAS의 Parquet 파일로 저장되며, DB에는 메타데이터만 유지됩니다.
    """
    __tablename__ = 'reviews_preprocessed'

    # 리비전 20261215_0004. 세 Silver 열은 함께 만들어지므로 모두 NULL 이거나 모두 값이 있다.
    __table_args__ = (
        CheckConstraint(
            f"source_type IN ('{SOURCE_TYPE_APP_REVIEW}')",
            name='ck_reviews_preprocessed_source_type',
        ),
        CheckConstraint(
            '(model_input_text IS NULL) = (display_text IS NULL) '
            'AND (model_input_text IS NULL) = (silver_version IS NULL)',
            name='ck_reviews_preprocessed_silver_all_or_none',
        ),
    )

    review_id = Column(
        UUID(as_uuid=True),
        ForeignKey(
            'review_master_index.review_id',
            name='fk_review_master_index_to_reviews_preprocessed',
            ondelete='CASCADE',
        ),
        primary_key=True,
        comment='리뷰 고유 ID (UUID v7, FK to review_master_index)'
    )
    platform_review_id = Column(
        Text,
        nullable=False,
        unique=True,
        comment='플랫폼 원본 리뷰 ID (중복 방지)'
    )
    refined_text = Column(Text, comment='정제된 리뷰 텍스트')
    model_input_text = Column(
        Text,
        comment='LLM 입력 텍스트: 원문에 유니코드 정규화와 PII 마스킹만 적용 (NULL 은 아직 안 만듦)'
    )
    display_text = Column(Text, comment='표시용 텍스트: model_input_text 에 비속어 마스킹 적용')
    silver_version = Column(
        Text,
        comment='model_input_text / display_text 를 만든 빌더 판 (SILVER_VERSION)'
    )
    source_type = Column(
        Text,
        nullable=False,
        server_default=SOURCE_TYPE_APP_REVIEW,
        comment='입력 출처 (APP_REVIEW)'
    )
    created_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        comment='생성 시각'
    )
    updated_at = Column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
        comment='수정 시각'
    )

    def __repr__(self):
        return (
            f"<ReviewPreprocessed(review_id={self.review_id}, "
            f"platform_review_id='{self.platform_review_id}')>"
        )
