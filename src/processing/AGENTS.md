<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# src/processing

## Purpose
Bronze → Silver cleansing (issue #14). Normalizes raw Korean review text into `refined_text` in the
order `ReviewCleaner.clean()` applies them: Unicode normalization, emoji
removal, repeated-character reduction, PII masking, special-character stripping, synonym
canonicalization, profanity tagging, whitespace collapsing. Next to it, the Silver redesign (S1)
writes two more texts per review: `model_input_text`, the text an external LLM receives (Unicode
normalization and PII masking only), and `display_text` (that text with profanity masked), stamped
with `SILVER_VERSION`. Output is written as Silver Parquet and to `reviews_preprocessed`, and the
review's `processing_status` advances `RAW → CLEANED` (`SKIPPED` / `skip:empty` for an empty text).
`morph.py` holds the Kiwi noun extraction and keyword normalisation the Gold v2 keywords will use,
and `silver_backfill.py` rebuilds the Silver texts of rows written before them or by an older
builder.

## Key Files

| File | Description |
|------|-------------|
| `cleanse.py` | Text primitives (`normalize_unicode`, `remove_emojis`, `reduce_repeated_chars`, `remove_special_chars`, `normalize_whitespace`, `mask_pii`), the `ReviewCleaner.clean(text)` rule engine (v1 `refined_text`), the Silver builders `build_model_input_text(raw)` (= `mask_pii(normalize_unicode(raw)).strip()`) and `build_display_text(model_input_text, profanity_path=PROFANITY_PATH)` (profanity masking with the same dictionary loader and #92 modes as `ReviewCleaner`), the `SILVER_VERSION` constant, Parquet IO (`load_bronze_parquet`, `write_silver_parquet`), and `ReviewCleaningPipeline` with `require_schema()` (checks `SILVER_SCHEMA_REVISION` = `20261215_0004` through `src/utils/schema_guard.py`) and `run(target_date)` |
| `morph.py` | `extract_nouns(text)`: NNG/NNP forms from one cached kiwipiepy `Kiwi`, with no spacing or typo correction (requirement #12). `normalize_keyword(word, synonyms_path=SYNONYMS_PATH)`: exact lookup in `synonyms.json`, keywords only (requirement #9); a word that merely contains an entry stays as it is |
| `silver_backfill.py` | `backfill_silver_text(db_connector, apply, batch_size)` → `SilverBackfillReport` (`targets`, `missing_raw`, `updated`) and `format_report`, behind `scripts/backfill_silver_text.py`. Targets: `model_input_text IS NULL OR silver_version IS DISTINCT FROM SILVER_VERSION`; raw text from `app_reviews.review_text` (newest row per `review_id`); dry-run in a read-only transaction, apply per batch with the target condition re-checked |
| `__init__.py` | Empty package marker — import `src.processing.cleanse` directly |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- The pipeline is date-scoped: `run(target_date)` processes one Bronze partition. The Airflow task
  passes `{{ ds }}` through `scripts/cleanse_reviews.py --date`.
- A day's Bronze partition can hold one review under several `review_id`s. An App Store crawl
  stopped by the empty-feed cutoff still uploads what it read, its Airflow retry runs before
  `load_reviews`, and the crawler dedups only against `review_master_index`, so the retry uploads
  those reviews again with new uuid7 ids (`BaseCrawler.save_daily_batch`). `BatchLoader` loads each
  `platform_review_id` once. `run` reads every object in the partition (`load_bronze_parquet`), so
  before grouping it calls `_drop_duplicate_bronze_rows`: for each `platform_review_id` with more
  than one `review_id` it keeps the rows whose `review_id` is in `review_master_index` (one query
  for all such ids) and drops the other copies; a group none of whose ids is there was never
  loaded, cannot be marked `CLEANED`, and is dropped whole. The drop is logged at WARNING and
  counted as `duplicates_dropped` in `run`'s result. A `platform_review_id` with a single
  `review_id` is not looked up and goes through as before. Without this step `_update_db_status`
  raises `Conflicting review_id values`, and because Bronze objects are never rewritten, every
  retry of that day's cleanse would fail the same way.
- Dictionaries are injected as paths (`synonyms_path`, `profanity_path`), not read from a global —
  `scripts/cleanse_reviews.py` supplies `config/dictionaries/*.json`. Keep them parameters so tests
  can pass temp files. `build_display_text` and `normalize_keyword` take the path too and default to
  `PROFANITY_PATH` / `SYNONYMS_PATH`; they cache each file per path for the life of the process.
- Each cleansed review gets one record with `refined_text` (v1, `ReviewCleaner.clean`, unchanged
  until v1 retires), `model_input_text`, `display_text`, `silver_version = SILVER_VERSION` and
  `source_type = 'APP_REVIEW'` (`SOURCE_TYPE_APP_REVIEW`); the same dicts go to Silver Parquet and to
  the `reviews_preprocessed` UPSERT, whose conflict target stays `platform_review_id` and which
  overwrites all five text columns. `model_input_text` must never go through `clean()`: it would
  drop symbols the LLM needs (`1~2번` becomes `12번`).
- A Bronze row whose text is empty or whitespace only is not dropped any more: it gets a record
  with `model_input_text = display_text = ''` and `refined_text = None`, and `_update_db_status`
  moves the review to `SKIPPED` with `error_message = 'skip:empty'` (`SKIP_EMPTY_MESSAGE`, from
  `src/gold/skip.py`) under the same condition as the `CLEANED` promotion (`RAW`, or a
  `Cleanse failed:` `FAILED`). `run`'s `skipped` counts them.
- Before any app group is written, `_find_rows_missing_from_master_index` asks, in one query for
  every grouped row, which `review_id`s are not in `review_master_index` (revision `20261215_0004`
  added the foreign key). `run` skips every app group holding such an orphan row (no Silver
  Parquet, no `reviews_preprocessed` row, no status change), writes every other group, and then
  raises the `LookupError` from `_orphan_rows_error`, which names up to `_ORPHANS_NAMED` (20)
  orphan rows across apps by `app_id`, `platform_review_id` and `review_id`. The likely cause is a
  load batch that failed while the load step still reported success; cause and remedy are in
  `docs/pipeline-failure-policy.md` (Cleanse Failure Handling).
- The cleanse step entry points (`run_cleanse` in `src/pipeline/steps.py`, `scripts/cleanse_reviews.py`)
  call `require_schema()` before `run()`, so an unmigrated database stops with an error naming
  `alembic upgrade head` and `docs/silver-dual-text-runbook.md`. The check is not inside `run()`
  because the mock-based unit tests in `tests/unit/test_cleanse.py` drive `run()`; a new caller of
  `run()` must call `require_schema()` first.
- `SILVER_VERSION` names the Silver builders. Bump it in the same change as any edit to
  `build_model_input_text`, `build_display_text`, `normalize_keyword` or the dictionaries they read;
  `scripts/backfill_silver_text.py --apply` then rebuilds every row of the older version
  (`docs/silver-dual-text-runbook.md`, "Changing a builder later").
- Text rules are ordered; changing the order changes the output. PII masking runs *before*
  special-character stripping so phone and email separators still exist to match on, and whitespace
  collapsing runs last. Add a regression test with any reordering.
- PII masking is a correctness requirement, not a nicety — masked values must never be reversible
  back into Silver output.
- `run_preprocess` in `src/pipeline/steps.py` is the deprecated predecessor of this module; it warns
  and returns failure. Do not route new work through it.

### Testing Requirements
`tests/unit/test_cleanse.py` and `tests/integration/test_cleanse_integration.py` build temporary
synonym/profanity JSON files per test, except one unit test that loads the shipped `profanity.json`
to pin the #92 cases. The duplicate-drop test in the integration half writes Bronze objects to the
OCI dev bucket (`oci_dev_storage`) and commits `review_master_index` rows;
`tests/integration/test_crawl_outcome_integration.py` runs the
same path end to end, cleansing the Bronze partition a retried crawl wrote. The Silver cases of the
integration half (both texts in the DB and in Parquet, empty reviews `SKIPPED` and left out of the
v1 Gold selection, an app group holding an orphan row skipped and named while the others are
written, `run_cleanse` and `scripts/cleanse_reviews.py` on an unmigrated database) also use the OCI
dev bucket; the `require_schema` case needs only the test database. `tests/unit/test_morph.py` runs
kiwipiepy for real.
`tests/unit/test_backfill_silver_text_cli.py` and
`tests/integration/test_backfill_silver_text_cli_integration.py` cover `silver_backfill.py` through
its script.

```bash
PYTHONPATH=. uv run pytest tests/unit/test_cleanse.py tests/integration/test_cleanse_integration.py -q
PYTHONPATH=. uv run pytest tests/unit/test_morph.py tests/unit/test_backfill_silver_text_cli.py \
  tests/integration/test_backfill_silver_text_cli_integration.py -q
```
Database-backed tests need the Docker test database, and the duplicate-drop test the OCI dev bucket;
start and connect them as described in `tests/AGENTS.md` (Testing Requirements).

### Common Patterns
Pure functions for each text rule, composed by `ReviewCleaner.clean()`; the pipeline class owns IO
and DB state so the rule layer stays trivially testable.

## Dependencies

### Internal
`config/dictionaries/synonyms.json`, `config/dictionaries/profanity.json`,
`src/models/review_master_index.py`, `src/models/review_preprocessed.py` (ORM; Silver Parquet is
written from plain dicts, not `src/schemas/parquet/`), `src/models/enums.py`, `src/gold/skip.py`
(the `skip:<reason>` convention), `src/utils/schema_guard.py`, `src/utils/db_connector.py`,
`src/utils/oci_storage_client.py`, `src/utils/logger.py`.

### External
`emoji`, `flashtext`, `pyarrow`, `sqlalchemy` (stdlib `re` / `unicodedata` for the
core rules), `kiwipiepy` with its model package `kiwipiepy-model` (`morph.py`).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
