<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-12-08T00:00:00Z | Updated: 2026-12-12T00:00:00Z -->

# tests/integration

## Purpose
Tests that need the real test PostgreSQL database, and for some also the OCI dev bucket
(`oci_dev_storage`, skipped with the reason when `TEST_OCI_BUCKET` is unset). They use the database
fixtures in `../conftest.py`, so every test here depends on `test_db_url`, except
`test_pipeline_integration.py`, which is here for its `@pytest.mark.integration`,
`test_llm_smoke_cli_integration.py`, which uses only the local Responses API server
(`openai_api_server`, used only from this folder), and the object storage tests that need no
database (`test_oci_storage_client_integration.py` and some in
`test_crawler_consistency_integration.py` and `test_batch_loader_integration.py`), which are here
for `oci_dev_storage`. A module whose name ends in `_integration` is the service half of a
module in `../unit/`; the docstrings of both halves name each other. Since #153 every test of
`test_batch_loader_integration.py` and `test_crawler_consistency_integration.py` needs a service, so
their unit halves are gone; the names keep the suffix.

## Key Files

| File | Description |
|------|-------------|
| `test_backend_datamart_contract_integration.py` | The four Gold mart tables match the contract: columns, primary keys, indexes and foreign keys, the range-partitioned review list, the dashboard read shapes, and the rows the readiness step generates |
| `test_backend_datamart_serving_readiness_integration.py` | The real pipeline CLI aggregate step fills the marts |
| `test_post_aggregate_validation_integration.py` | `PostAggregateValidator` checks, severities, and report shape, including `summary_null_rate` as a warning that never fails the run and its query (SKIPPED reviews do not count, an ANALYZED review without an action row does) |
| `test_cleanse_integration.py` | `update_db_status` upserts into `reviews_preprocessed` without rewriting `review_id`, and dropping the duplicate Bronze rows a retried crawl leaves (OCI dev bucket and test database); the Silver dual text (S1): `run` writes `refined_text` unchanged plus the builders' texts, `silver_version` and `source_type` to the database and the Silver Parquet, rewrites an older-version row, turns empty and blank reviews into `SKIPPED` / `skip:empty` with `''` texts that the v1 Gold selection skips, skips every app group holding a Bronze row missing from `review_master_index` and writes the others, before or after it, then fails naming the row, `require_schema` refuses an `alembic_version` set to the base revision `20261212_0000` in the rolled-back transaction, and `run_cleanse` and `scripts/cleanse_reviews.py`'s `main()` (exit 1) refuse a database at the base revision (a separate schema on `search_path`) before touching the bucket |
| `test_gold_absa_analyzer_integration.py` | Colloquial-predicate and sentiment-quality cases, the SKIPPED path, and `process_batch` recording skipped reviews, against the test database |
| `test_gold_embedding_generator_integration.py` | `process_batch` takes only CLEANED reviews and skips embedded ones |
| `test_gold_orchestrator_integration.py` | The SKIPPED cases and when `run_gold` fails, against the real database and analyzers |
| `test_gold_dept_assigner_integration.py` | `save_assignment`, `assign_batch`, retrying failed rows, two assigners on one review, the review join on the real schema, and the run token total; the LLM assigner over `openai_api_server` (the recorded request carries the `dept_assign` role, `store: false` and no sampling field; the log keeps role, usage, `cost_usd`, the returned model, `retrieval_top_k`), and a banned `DEPT_ASSIGN_MODEL` that leaves `run_dept_assign` successful with a warning and sends nothing |
| `test_gold_action_analyzer_integration.py` | The LLM summary over `openai_api_server` and the test database: the recorded request (role model, effort, `max_output_tokens`, `store: false`, instructions, no sampling field), the ledger payload, an answer without output text (`FAILED`, `empty_output`, review still analyzed), a 4xx sent once and a 5xx retried (each logging the error class and the API's message), a banned summary model or an unreadable role config that sends nothing; expected values come from the fixture JSON |
| `test_batch_loader_integration.py` | Pending/failed batch consumption into `review_master_index`; batches read from the OCI dev bucket by bare object key, and a missing absolute local path failing without reaching object storage |
| `test_bronze_loading.py` | Bronze Parquet → DB load integration |
| `test_app_version_backfill_integration.py` | The `app_version` backfill against committed rows (`backfill_db`): target loading and ordering, dry-run / apply / re-run, `updated_at`, confirmed vs unverified misses, per-app commits, an app whose UPDATE fails on a held row lock being rolled back alone, no open transaction while waiting, the empty-feed cutoff, Play versions with the confirmed end, a failed Play request as an `error` row |
| `test_backfill_app_version_cli_integration.py` | `scripts/backfill_app_version.py` `main()`: exit codes 0/1/3 (1 also for a failed Play request) and the `--platform` mapping, against the test database and the local RSS and Play servers |
| `test_appstore_rss_integration.py` | `AppStoreCrawler` over the local RSS server: the `max_reviews_per_app` stop, a failed request, one empty app as a warning, gap pages, the empty-feed cutoff, what counts toward it and what resets it; for issue #130, reading back to the newest stored review (committed `review_master_index` rows) and catching up a failed day, holes (an empty page, a 503, JSON that is not a feed) filled the next day, the newest App Store review as the boundary, the all-pages-newer flag and when it stays off, an entry without a readable time, per-app and per-store retry counts, the run-wide wait budget, empty apps without stored reviews kept out of the cutoff, and the every-app-read-nothing backstop |
| `test_playstore_reviews_integration.py` | `PlayStoreCrawler.run` over the local Play server (every app empty or failing, one failed app as a warning, moved review positions as an error, an empty page with a token as an error, a later failed page keeping earlier reviews, token paging, Bronze through the OCI dev bucket) |
| `test_crawl_outcome_integration.py` | `run_crawl` store selection and per-store failure, the CLI crawl step, and a same-day retry after the cutoff through the OCI dev bucket, `BatchLoader` and the cleanse (each review loaded once and cleansed once) |
| `test_crawl_reviews_cli_integration.py` | `scripts/crawl_reviews.py` `main()`: exit codes 0/1 and the `--store` default |
| `test_crawler_consistency_integration.py` | `save_daily_batch` against the OCI dev bucket: upload → PENDING registration order, a failed upload (a bucket that does not exist) opening no DB session, a failed commit deleting the uploaded object, empty records doing nothing (App Store crawler only; no cross-store parity check) |
| `test_oci_storage_client_integration.py` | `OCIStorageClient` against the OCI dev bucket: Snappy Parquet write and read, overwrite, a list over several pages (`LIST_PAGE_SIZE` lowered) without the key prefix, two prefixes kept apart, delete, 404 for a missing object |
| `oci_storage_smoke.py` | Manual smoke check, not collected by pytest: `--bucket`, and `--expect-version-delete-denied` for the versioned production bucket (run by a person); refuses a versioned bucket without that flag. See `docs/oci-object-storage.md` |
| `test_database_schema_integration.py` | Schema objects created by `schema_v4.sql`; revision `20261215_0004`: its columns, keys and checks, the rows it accepts and rejects (duplicate or orphan `review_id`, half-built Silver row, unknown `source_type`, each by constraint name), the cascade from `review_master_index`, upgrade → downgrade → upgrade removing exactly what it adds and keeping existing rows, and an upgrade that fails on violating rows and leaves them (these two commit DDL and return the schema to head in `finally`) |
| `test_schema_guard.py` | `require_revision` against the test database, inside the test's rolled-back transaction: passes at head for the revision and its ancestors, and names `alembic upgrade head` for a revision below, no revision, no `alembic_version` table (without aborting the transaction) and a revision the checkout does not know |
| `test_backfill_silver_text_cli_integration.py` | `scripts/backfill_silver_text.py` `main()` on committed rows: `--dry-run` counts and writes nothing, `--apply` in batches of two rebuilds unbuilt, older-version and empty-text rows with the S1 builders and leaves `refined_text` and current rows alone, a second `--apply` updates 0, targets without an `app_reviews` row are reported (exit 1) and left alone, the newest `app_reviews` row wins |
| `test_pipeline_cli_validation.py` | `--target-date` validation |
| `test_pipeline_integration.py` | Preprocess smoke run; skipped unless `DATABASE_URL` is set, and then it runs on that database, not the test one |
| `test_llm_smoke_cli_integration.py` | `scripts/llm_smoke.py` `run_smoke` against the local Responses API server with a dummy key: the request per role (effort, output cap, no sampling field, structured output for `dept_assign`), the report, the raw body saved as the fixture, a body holding the key not saved, an empty answer and a rejected parameter as exit 1 |
| `test_bootstrap_db_integration.py` | Bootstrap against the test database: the seed files are safe to re-run, the seeded open links match the crawl id files, an explicit database URL wins over the environment for Alembic, migrations leave earlier loggers enabled |

## For AI Agents

### Working In This Directory
- Every database fixture runs on the test database `test_db_url` reaches and the schema fixture
  drops `public` there first; see `../AGENTS.md` before pointing `TEST_DATABASE_URL` anywhere.
- A module here must not share a file name with one in `../unit/`; the `_integration` suffix keeps
  the halves apart.
- The repo root is `Path(__file__).resolve().parents[2]`.

### Testing Requirements
```bash
docker compose -f docker-compose.test.yml up -d test-postgres
export TEST_OCI_BUCKET=reai-dev   # optional: the object storage tests skip without it
./tests/run.sh integration
```
That runs `uv run python -m pytest -q tests/integration`; see `../AGENTS.md` (Testing
Requirements).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
