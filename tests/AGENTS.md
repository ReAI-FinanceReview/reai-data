<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-11-29T00:00:00Z -->

# tests

## Purpose
Flat pytest suite covering every pipeline stage. Tests that use the database fixtures run against a
**real PostgreSQL** database — there is no SQLite fallback, and the schema is initialized from
`sql/schema_v4.sql` so pgvector, enums, partitions, and constraints are all exercised. Many unit
tests do replace collaborators with `MagicMock` (DB sessions in `test_gold_orchestrator.py`, MinIO
and the DB connector in `test_crawler_consistency.py`, boto3 in `test_minio_client.py`), so a
passing mock-based test says nothing about the real database. The `mock_appstore_api` HTTP stub
fixture in `conftest.py` is unused.

## Key Files

| File | Description |
|------|-------------|
| `conftest.py` | Shared infrastructure: session-scoped engine/schema, function-scoped rollback session, temp Parquet dirs, sample review payloads, pre-populated DB states, API stubs, marker registration, a real local App Store RSS HTTP server (`appstore_rss_server`), a real local Play batchexecute server (`play_reviews_server`, answering in the shape captured from the live store, with `play_review_item` for synthetic review arrays and `PlayAnswer` for queued failures), for the `app_version` backfill a config pointed at both (`backfill_config`) and committed seed rows (`backfill_db`). For the Play contract check: `play_contract_config` (a `PlayContractConfig` pointed at the Play server, whose `set_check` changes `playstore.contract_check` and `write` saves any other change). `PlayReviewsServer` records each request's monotonic `time`. For transport failures a well-formed server cannot produce: `raw_answer_server` (a `RawAnswerServer` on 127.0.0.1 that answers every request with the raw bytes in `answer`, synthetic data only). For no-leak assertions on logs: `play_logs` (caplog at DEBUG with the `src.crawlers`, `requests` and `urllib3` loggers enabled again, since alembic's `fileConfig` disables every existing logger during a full run). For the crawl step: `crawl_config` (a `CrawlConfig` pointed at both servers with per-store app-id files that start empty, the test database, Parquet writes off) and `minio_bucket` (a fresh bucket on the test MinIO, skipped when none answers, failed when it answers with an error) |
| `test_backend_datamart_contract.py` | Backend-facing mart contract for the four Gold tables |
| `test_backend_datamart_serving_readiness.py` | Serving-readiness evidence checks for the mart |
| `test_post_aggregate_validation.py` | `PostAggregateValidator` checks, severities, and report shape |
| `test_cleanse.py` | Bronze → Silver cleansing rules, dictionaries, PII masking, and dropping the duplicate Bronze rows a retried crawl leaves (test MinIO and test database) |
| `test_gold_absa_analyzer.py` | Keyword/sentiment/category extraction, negation, embedding fallback |
| `test_gold_action_analyzer.py` | Attention/action rules, Snorkel labeling functions, LLM summary |
| `test_gold_aggregator.py` | Fact table + serving mart UPSERT semantics |
| `test_gold_embedding_generator.py` | Embedding generation and persistence |
| `test_gold_orchestrator.py` | CLEANED → ANALYZED/SKIPPED/FAILED state machine and retry policy (the SKIPPED cases run against the real database and analyzers) |
| `test_gold_dept_assigner.py` | Rule and LLM department assigners, org-path expansion, tie-breaking |
| `test_assign_dept_cli.py` / `test_eval_assignment_cli.py` | Argument contracts for `scripts/assign_dept.py` and `scripts/eval_assignment.py` |
| `test_batch_loader.py` | Pending/failed batch consumption into `review_master_index` |
| `test_bronze_loading.py` | Bronze Parquet → DB load integration |
| `test_app_version_backfill.py` | `app_version` backfill (issue #125): shared id/version extraction, App Store fetch over HTTP against the local RSS server (gaps, early stop, HTTP error, empty feed, feed end), confirmed vs unverified misses, Play fetch over HTTP against the local Play server (tokens, the twice-requested end, an end left unconfirmed when the second answer has a token, failed requests as `error`), Play paging decisions and the twice-requested Play end (`play_end_stop_reason`, `confirm_play_end`), `updated_at`, dry-run / apply / re-run, per-app commits, an app whose UPDATE fails on a held row lock being rolled back alone, no open transaction while waiting, the empty-feed cutoff |
| `test_backfill_app_version_cli.py` | `scripts/backfill_app_version.py` `main()`: exit codes 0/1/3 (and 2 left to argparse, 1 also for a failed Play request) and the `--platform` mapping, against the test database and the local RSS and Play servers |
| `test_appstore_rss.py` | Shared App Store RSS reader (issue #127) and `AppStoreCrawler` over HTTP against the local RSS server: empty pages read past, failed request, app-metadata entry, `read_outcome`, `max_reviews_per_app` stop, one empty app as a warning, gap pages, the empty-feed cutoff |
| `test_playstore_reviews.py` | Play reviews client (issue #133) over HTTP against the local Play server: first, next, last and empty page, HTTP errors, retries on HTTP 429 / 5xx, dropped connections and PlayGatewayError, the linear backoff, a review quoting that name read at once, a TLS failure raised at once, timeout, malformed bodies, reviews missing a required field, which failures raise `PlayRequestError`, error messages that never quote the body and transport errors named by class only against the raw-socket server (issue #137), field extraction, the default TLS context left alone on import; and `PlayStoreCrawler.run` over it (every app empty or failing, one failed app as a warning, moved review positions as an error, an empty page with a token as an error, a later failed page keeping earlier reviews, token paging, Bronze through a real MinIO bucket) |
| `test_play_contract_check.py` | Play contract check (issue #137) over HTTP against the local Play server: a full page, each `min_filled_ratio` field at and just below its minimum, moved and wrongly typed optional fields, an unpaired reply either way, the next-page token on a full page, a time the client cannot convert, newest-first order (also across a DST change, under `TZ=America/New_York`), the reply ratio over aged reviews and its skip, an empty page, a moved required field, HTTP 404 as drift, no answer after the retries as inconclusive, the precedence of drift over inconclusive, the wait between apps, every rejected setting value (the delay between apps included); review times are relative to now, except the DST case's fixed instants |
| `test_check_play_contract_cli.py` | `scripts/check_play_contract.py` `main()`: exit codes 0/1/2/3 (1 over 3 and for an unusable URL; 2 for argparse, a config the check cannot use, a missing file and a YAML error) and no review text, user name or raw body in its output or DEBUG logs, against the local Play server and the raw-socket one |
| `test_crawl_outcome.py` | `playstore_failure` (every Play app empty) on Play review dicts, `run_crawl` store selection and per-store failure, the CLI crawl step, and a same-day retry after the cutoff through a real MinIO bucket, `BatchLoader` and the cleanse (each review loaded once and cleansed once) |
| `test_crawl_reviews_cli.py` | `scripts/crawl_reviews.py` `main()`: exit codes 0/1 (and 2 left to argparse) and the `--store` default |
| `test_crawler_consistency.py` | `save_daily_batch` upload → PENDING registration order and failure cleanup (App Store crawler only; no cross-store parity check) |
| `test_database_schema.py` | Schema objects created by `schema_v4.sql` |
| `test_parquet_schemas.py` / `test_parquet_writer.py` | Pydantic Parquet schemas and writer partitioning |
| `test_path_resolver.py` | `${VAR}` substitution and medallion path resolution |
| `test_minio_client.py` | MinIO/S3 wrapper behavior |
| `test_pipeline_steps.py` / `test_pipeline_failures.py` / `test_pipeline_integration.py` | Step dispatch, dead-letter queries, end-to-end wiring |
| `test_cli_parsing.py` / `test_pipeline_cli_validation.py` | argparse contract and `--target-date` validation |
| `test_bootstrap_db.py` / `test_alembic_config.py` / `test_local_dev_setup.py` / `test_ci_workflows.py` | Bootstrap, migration config, compose files, and GitHub workflow contract |
| `test_airflow_dag_validation_wiring.py` / `test_airflow_readiness_docs.py` | DAG wiring and readiness-doc contract |
| `test_enums.py` | Central ENUM definitions |
| `test_agents_docs.py` | Guards for this AGENTS.md tree: ignore rules, headers, parent links, citation line ranges, and per-directory coverage |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `fixtures/` | Checked-in sample inputs — currently `dept_labels.sample.csv` for the assignment evaluator. Data-only, so it deliberately has no `AGENTS.md` of its own |

The test modules themselves stay flat: one `test_<module>.py` per source module.

## For AI Agents

### Working In This Directory
- `test_db_url` in `tests/conftest.py` uses `TEST_DATABASE_URL` when it is set; otherwise it
  connects to the `docker-compose.test.yml` database on `localhost:${TEST_POSTGRES_PORT:-5433}`.
  The schema fixture runs `DROP SCHEMA public CASCADE` — **never** point it at a production database.
- The image must be `pgvector/pgvector:pg17` (or equivalent); `schema_v4.sql` requires the `vector`
  extension.
- `test_db_session` is function-scoped and rolls back, so tests must not rely on committed state
  from a previous test; use `db_with_apps`, `db_with_failed_reviews`, `db_with_pending_batches`, or
  `db_with_failed_batches` to seed.
- Do not introduce database mocks or in-memory substitutes to make a test pass — the suite's value
  is that it runs against the real schema.
- `backfill_db` commits its rows (the backfill opens its own connection) and deletes them
  afterwards. It points the backfill at the test database by setting `DATABASE_URL`, and fails up
  front if any `app_reviews` row without `app_version` is already there, because the backfill
  would fetch that app too and count it.
- `crawl_config` and `backfill_config` point the App Store RSS URL and the Play reviews URL at the
  local servers, and `play_contract_config` the Play reviews URL, so no test reaches a live store;
  keep it that way in any new config fixture. The live Play contract check is a script
  (`scripts/check_play_contract.py`), not a test, so `pytest` never sends it to the store.
  `crawl_config` leaves both app-id files empty, so a store a test does not fill raises before any
  request. `minio_bucket` uses
  docker-compose.test.yml's `test-minio` (`TEST_MINIO_API_PORT`, default 9002) unless
  `TEST_MINIO_ENDPOINT` names another, creates its own bucket, and skips the test only when no MinIO
  answers (a connection error). A MinIO that answers with an error, such as `InvalidAccessKeyId`
  from wrong `TEST_MINIO_ACCESS_KEY` / `TEST_MINIO_SECRET_KEY`, fails the test instead.
- There is no `[tool.pytest.ini_options]` section in `pyproject.toml`; markers are registered in
  `pytest_configure` in `conftest.py`.

### Testing Requirements
This is the one canonical way to run the suite; other `AGENTS.md` files only name the modules to
pass to the same `pytest` command.

```bash
docker compose -f docker-compose.test.yml up -d test-postgres test-minio
PYTHONPATH=. uv run pytest            # full suite
PYTHONPATH=. uv run pytest -m "not requires_db"   # NOT DB-free, see below
```
Leave `TEST_DATABASE_URL` unset for the Docker test database. The compose port binding
(`docker-compose.test.yml:10`) and the fallback URL in `test_db_url` both read `TEST_POSTGRES_PORT`
(default 5433), so if that port is taken, export `TEST_POSTGRES_PORT` once for both commands rather
than editing a URL. Set `TEST_DATABASE_URL` only to target a different database; it takes precedence.

Markers: `slow`, `integration`, `requires_db`. The marker is not applied to every test that uses the
database fixtures, so `-m "not requires_db"` still selects some of them, and two in `tests/test_bootstrap_db.py`
(`test_required_seed_files_are_reexecution_safe` and
`test_bootstrap_explicit_database_url_controls_alembic_when_env_differs`) run `DROP SCHEMA public CASCADE` on whatever database
`test_db_url` reaches. To run it without touching any database, point `TEST_DATABASE_URL` at an
unreachable address; those two tests then skip.

### Common Patterns
- `@pytest.mark.requires_db` on anything touching PostgreSQL (not yet applied consistently; see
  Testing Requirements).
- Fixtures return live `Session` objects; assertions query through the ORM models in `src/models/`.
- Sample crawler payloads mirror the real upstream response shapes (App Store RSS entries, Play
  batchexecute review arrays and the dicts the Play client returns) so schema drift is caught at
  the boundary.

## Dependencies

### Internal
`src/models/`, `src/schemas/parquet/`, `sql/schema_v4.sql`, `docker-compose.test.yml`,
`config/dictionaries/`.

### External
`pytest`, `sqlalchemy`, `uuid6`, `pyarrow`, `boto3` (`minio_bucket`). `mock_appstore_api` in `conftest.py` expects the
requests-mock plugin, which is not a dependency (see `src/crawlers/AGENTS.md`).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
