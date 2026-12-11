<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-11T00:00:00Z -->

# src/schemas/parquet

## Purpose
Pydantic schemas for the Parquet files that hold Bronze and Silver review data on OCI Object Storage/NAS. They
mirror the corresponding `schema_v4.sql` table structures. `AppReviewSchema` is the only validation
Bronze files get; `ReviewPreprocessedSchema` is not used by production code, and Silver files are
written unvalidated from the dicts `src/processing/cleanse.py` builds (`src/processing/cleanse.py:309`).

## Key Files

| File | Description |
|------|-------------|
| `app_review.py` | `AppReviewSchema` (alias `AppReview`) — Bronze raw review. Full field contract: `review_id`, `app_id`, `platform_type`, `platform_review_id`, `reviewer_name`, `review_text`, `rating`, `reviewed_at`, `created_at`, `is_reply`, `reply_comment`, `app_version` (optional: the store's app version for the review; Bronze files written before it was added lack the column and load as `NULL`). Mirrors `app_reviews` |
| `review_preprocessed.py` | `ReviewPreprocessedSchema` (alias `ReviewPreprocessed`) — Silver cleansed review: `review_id`, `platform_review_id`, `refined_text` (`''` rejected, use `None`), and since revision `20261215_0004` the optional `model_input_text`, `display_text`, `silver_version` (all `None` or all set, `''` allowed for an empty review: `validate_silver_built_together` mirrors the DB CHECK) and `source_type` (`Literal['APP_REVIEW']`, the default). Mirrors `reviews_preprocessed`; its field set equals the ORM columns (`tests/unit/test_database_schema.py`) |
| `base.py` | Shared helpers: `generate_uuid_v7()` (time-sortable IDs for better index locality), `utc_now()`, `to_utc()` |
| `__init__.py` | Layer-annotated re-exports plus a doctest-style usage example |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- Field changes are a Parquet format change. Existing objects in the bucket were written with the old
  shape, so adding a required field breaks reads of historical partitions — add optional fields with
  defaults, or plan a rewrite.
- Keep these schemas aligned with `sql/schema_v4.sql` and the ORM models in `src/models/review.py` /
  `src/models/review_preprocessed.py`; the three describe the same data in different media.
- Timestamps must be timezone-aware UTC. Use `utc_now()` / `to_utc()` instead of naive
  `datetime.now()`.
- IDs are UUID v7 via `generate_uuid_v7()` so Bronze partitions stay time-ordered — do not swap in
  `uuid4`.
- Schema class and alias are both exported (`AppReviewSchema` / `AppReview`); keep both when
  renaming, since call sites use each.

### Testing Requirements
```bash
PYTHONPATH=. uv run pytest tests/unit/test_parquet_schemas.py tests/unit/test_parquet_writer.py -q
```
No test compares the two stores' records field by field: `tests/integration/test_crawler_consistency_integration.py` uses
stand-in records rather than `AppReviewSchema`. For the Play Store, `tests/integration/test_bronze_loading.py`
checks the `app_version` mapping, and `tests/integration/test_playstore_reviews_integration.py` runs
`PlayStoreCrawler.run`
into the OCI dev bucket and checks the Bronze record fields it writes.

### Common Patterns
Pydantic v2 `BaseModel` with `ConfigDict`, `Field(default_factory=...)` for generated values, and
`@field_validator` for normalization (for example coercing timestamps to UTC).

## Dependencies

### Internal
`src/crawlers/base_crawler.py` (Bronze writes), `src/processing/cleanse.py` (writes Silver without these schemas),
`src/loaders/batch_loader.py` (reads), `src/utils/parquet_writer.py`.

### External
`pydantic`, `uuid6`, `pyarrow` (at the writer boundary).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
