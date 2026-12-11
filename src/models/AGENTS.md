<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-11T00:00:00Z -->

# src/models

## Purpose
SQLAlchemy ORM models mirroring `sql/schema_v4.sql`, organized by medallion layer. One declarative
`Base` and one central ENUM module keep type definitions from drifting across files. `Review` and
`ReviewPreprocessed` also have a Parquet copy of their payload, but the PostgreSQL rows are real and
queried — Gold analysis reads `ReviewPreprocessed` directly.

## Key Files

| File | Description |
|------|-------------|
| `base.py` | The single `declarative_base()` every model inherits |
| `enums.py` | Central ENUMs: `PlatformType`, `AppType`, `ProcessingStatusType`, `AnalysisStatusType`, `SentimentType`, `IngestionBatchStatusType`, `CategoryType` |
| `__init__.py` | Package version (`5.0.0`) and the curated re-export list grouped by layer |
| `app_service.py` | `AppService` — logical service master (39 rows) |
| `apps.py` | `App` — physical app instance per platform (65 rows) |
| `app_metadata.py` | `AppMetadata` — app ↔ service link with SCD Type 2 history (`valid_from`/`valid_to`/`is_active`) |
| `organizations.py` | `Organization` — 114-row org hierarchy. **Docstring claims `ltree`, but the DDL has none**: `org_id` is plain `TEXT` with hyphen levels (`1`, `1-1`, `10-5`). ltree was removed in issue #32 |
| `review_master_index.py` | `ReviewMasterIndex` — central hub across Bronze → Silver → Gold; carries `processing_status`, `retry_count`, `error_message` |
| `ingestion_batch.py` | `IngestionBatch` — Parquet batch ingestion state and batch-level DLQ |
| `review.py` | `Review` — Bronze raw review. Also written to Parquet; the ORM path is used by `src/gold/action_analyzer.py:231` |
| `review_preprocessed.py` | `ReviewPreprocessed` — Silver cleansed text, and the primary DB input to Gold analysis (`src/gold/absa_analyzer.py:239,635`). Also written to Parquet. Since revision `20261215_0004`: `review_id` is the primary key and a foreign key to `review_master_index` (`ON DELETE CASCADE`), plus `model_input_text`, `display_text`, `silver_version` (nullable, all set or all NULL: `ck_reviews_preprocessed_silver_all_or_none`) and `source_type` (`NOT NULL`, server default and only allowed value `SOURCE_TYPE_APP_REVIEW` = `'APP_REVIEW'`: `ck_reviews_preprocessed_source_type`). `tests/unit/test_database_schema.py` pins these names against the revision |
| `review_embedding.py` | `ReviewEmbedding` — pgvector embedding column |
| `review_aspects.py` | `ReviewAspect` — ABSA keyword/sentiment/category rows |
| `review_action_analysis.py` | `ReviewActionAnalysis` — Snorkel actionability results and LLM summary |
| `llm_analysis_log.py` | `LLMAnalysisLog` — LLM call audit trail with JSONB payload |
| `review_assigned.py` | `ReviewAssigned` — department assignment (Gold). Carries the `assigner` discriminator (`Text`, `server_default='rule'`) and `UniqueConstraint('review_id', 'assigner')`, so rule and LLM results coexist per review for comparison |
| `fact_service_review_daily.py` | `FactServiceReviewDaily` — service × platform × date review counts and averages |
| `fact_service_aspect_daily.py` | `FactServiceAspectDaily` — service × date × keyword mentions and sentiment |
| `fact_category_radar_scores.py` | `FactCategoryRadarScores` — service × date × `CategoryType` radar scores (USABILITY / STABILITY / DESIGN / CUSTOMER_SUPPORT / SPEED) |
| `srv_daily_review_list.py` | `SrvDailyReviewList` — denormalized wide serving mart, `PARTITION BY RANGE(date)`; `GoldAggregator` creates the partition for each date it writes and drops partitions older than `retention_days` (see `src/gold/AGENTS.md`) |
| `dictionary.py` | `Synonym`, `Profanity`, `FinancialTerm` reference tables |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- **Never define an enum locally.** Import from `enums.py`; duplicated enum types break the
  PostgreSQL type mapping.
- These models do not create the schema. DDL comes from `sql/schema_v4.sql` plus Alembic revisions —
  editing a model does not migrate anything, and `alembic --autogenerate` is disabled because model
  metadata is not yet lossless against the baseline.
- Adding a model means adding the import **and** the `__all__` entry in `__init__.py`; several
  modules rely on `from src.models import X`.
- `Review` (`app_reviews`) and `ReviewPreprocessed` (`reviews_preprocessed`) rows live in
  PostgreSQL and are queried: the loader inserts `app_reviews` (`src/loaders/batch_loader.py:214`),
  cleansing upserts `reviews_preprocessed` (`ReviewCleaningPipeline._update_db_status` in
  `src/processing/cleanse.py`), and Gold reads both
  (`src/gold/absa_analyzer.py:239,635`, `src/gold/action_analyzer.py:238`). The Parquet files are
  copies, so a column change goes into the model and `src/schemas/parquet/` together, and for Silver
  also into the record dicts `src/processing/cleanse.py` writes, which no schema checks. The module
  docstrings of `review.py` and `review_preprocessed.py` still say the tables are Parquet-only and
  not queried; treat them as stale.
- `ReviewEmbedding` requires `pgvector`, which is why tests need `pgvector/pgvector:pg17` rather than
  plain PostgreSQL. `Organization`'s docstring still claims the `ltree` extension, but
  `schema_v4.sql` contains zero `ltree` references — treat the docstring as stale.

### Testing Requirements
```bash
PYTHONPATH=. uv run pytest tests/unit/test_enums.py tests/unit/test_database_schema.py \
  tests/integration/test_database_schema_integration.py -q
```
Database-backed tests need the Docker test database; start and connect it as described in
`tests/AGENTS.md` (Testing Requirements).
Any model change must also be checked against `sql/schema_v4.sql` and the mart contract in
`docs/backend-datamart-contract.md`.

### Common Patterns
Korean module docstring plus English body comments; `Column(UUID(as_uuid=True))` for identifiers,
`Enum as SQLEnum` bound to the central enums, `server_default=func.now()` for audit timestamps.

## Dependencies

### Internal
`sql/schema_v4.sql` (authoritative DDL), `alembic/versions/`, consumed by `src/loaders/`,
`src/gold/`, `src/pipeline/`, and `tests/`.

### External
`sqlalchemy`, `pgvector.sqlalchemy` (optional import guard), PostgreSQL dialect types
(`UUID`, `JSONB`, `ARRAY`).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
