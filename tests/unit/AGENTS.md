<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-12-08T00:00:00Z | Updated: 2026-12-12T00:00:00Z -->

# tests/unit

## Purpose
Tests that need no service: no database, no object storage and no live store. Many still run real code over
real HTTP against the local servers in `../conftest.py` (`appstore_rss_server`,
`play_reviews_server`, `raw_answer_server`), and some replace collaborators with `MagicMock`. A
module named here may have an `_integration` half in `../integration/` for the tests that need the
test database; the docstrings of both halves name each other.

## Key Files

| File | Description |
|------|-------------|
| `conftest.py` | Collection guard: a test here whose fixture closure has `test_db_url` or `oci_dev_storage`, or that carries `@pytest.mark.integration` / `@pytest.mark.requires_db`, stops the run with pytest's usage error (exit code 4), and the error names each such test with its fixture or marker. The names are `SERVICE_FIXTURES` / `SERVICE_MARKERS`; the fixtures stay in `../conftest.py` |
| `test_unit_service_guard.py` | The guard above, run by pytest in a subprocess on a small tree under `tmp_path`: direct, indirect, `usefixtures`, parametrized, function- and class-marker cases stop both a run and `--collect-only` and are named once each, and service tests under `integration/` still run. Also fails when `../conftest.py` no longer defines a listed fixture |
| `test_backend_datamart_contract.py` | The mart contract document `docs/backend-datamart-contract.md` is complete |
| `test_backend_datamart_serving_readiness.py` | The manual serving-readiness smoke runbook is actionable |
| `test_cleanse.py` | Bronze → Silver cleansing rules, dictionaries (one test loads the shipped `profanity.json` and pins the #92 cases), PII masking; the Silver builders (S1, appended below the unchanged v1 tests): `build_model_input_text` keeps `1~2번`, `23:55분`, `로그인(인증)`, emojis and `ㅋㅋㅋㅋ`, masks `[TEL]` / `[EMAIL]` / `[ACC]` and no profanity, `build_display_text` masks every #92 mode, both are idempotent and safe around `İ`, and `clean()` turns `1~2번` into `12번`; `_orphan_rows_error` names orphan rows across app groups up to `_ORPHANS_NAMED` |
| `test_morph.py` | `extract_nouns` (NNG/NNP in order, no spacing or typo correction, every noun a span of the input) with kiwipiepy itself on synthetic sentences, and `normalize_keyword` mapping only an exact `synonyms.json` entry |
| `test_gold_absa_analyzer.py` | Keyword/sentiment/category extraction, negation, embedding fallback |
| `test_gold_action_analyzer.py` | Attention/action rules, Snorkel labeling functions, LLM summary with a stand-in client (retry on rate limit, empty output, no sampling field, the final error's class and message logged, none left after a successful retry); the request and log over HTTP are in `../integration/` |
| `test_gold_llm_roles.py` | The shipped `llm` config (both roles on the replacement model with effort `none`, the ban list, the price table), `load_role` / `resolve_model` (the `DEPT_ASSIGN_MODEL` override, banned overrides and config models refused with the role named, unknown roles and unusable values refused, no coded default, a missing or non-mapping file, section or key as a `ValueError` naming the role), `banned_prefix` normalization (`ft:`, `provider/`, case, `chatgpt-`), `request_params` with `store: false` and without a sampling field, `extract_usage` on the SDK usage type, `cost_usd` and `LLMRole.cost_usd` against hand-computed values, malformed prices refused at load, the role's cost not re-reading the YAML |
| `test_no_banned_model_literals.py` | No string constant in `src/`, `scripts/` or `dags/` (`*.py`) matches an `llm.banned_model_prefixes` entry through `llm_roles.banned_prefix` (read from the YAML, so this file holds none), plus a check that the scan flags planted plain, `provider/` and `ft:` literals |
| `test_post_aggregate_validation.py` | `summary_null_rate_check` warns only above the threshold and reports counts and ratio; `load_summary_null_rate_max` reads 0.2 and refuses unusable or missing values; the database half is `../integration/test_post_aggregate_validation_integration.py` |
| `test_gold_aggregator.py` | Fact table + serving mart UPSERT semantics |
| `test_gold_embedding_generator.py` | Embedding generation, retries on rate limits and the pending-row limit, with mocked collaborators |
| `test_gold_orchestrator.py` | CLEANED → ANALYZED/FAILED state machine and retry policy with mocked sessions; the SKIPPED cases are in `../integration/` |
| `test_gold_dept_assigner.py` | Rule and LLM department assigners, org-path expansion, tie-breaking; the LLM assigner sends the `dept_assign` role's arguments and no sampling field, logs role, usage, `cost_usd` and the returned model, and a banned `DEPT_ASSIGN_MODEL` or an unreadable role config disables it with an error; the log `params` name the retriever's `retrieval_top_k` apart from the request params |
| `test_llm_smoke_cli.py` | `scripts/llm_smoke.py` sends nothing without `REAI_LIVE_LLM=1` (the client points at a closed local port, so a leaked call would exit 1, not the refusal's 2), `--role` is required, `--help` documents the exit codes |
| `test_assign_dept_cli.py` / `test_eval_assignment_cli.py` | Argument contracts for `scripts/assign_dept.py` and `scripts/eval_assignment.py` |
| `test_app_version_backfill.py` | `app_version` backfill (issue #125) without the database: shared id/version extraction, App Store fetch over HTTP against the local RSS server (gaps, early stop, HTTP error, empty feed, feed end), Play fetch over HTTP against the local Play server (tokens, the twice-requested end, an end left unconfirmed when the second answer has a token, failed requests as `error`), Play paging decisions and the twice-requested Play end (`play_end_stop_reason`, `confirm_play_end`) |
| `test_backfill_app_version_cli.py` | `scripts/backfill_app_version.py`: an unknown `--platform` exits with a code of its own, and `--help` documents the exit codes |
| `test_backfill_silver_text_cli.py` | `scripts/backfill_silver_text.py`: no mode, both modes or a bad `--batch-size` exit 2 before any database work, and `--help` documents the exit codes; the runs are in `../integration/test_backfill_silver_text_cli_integration.py` |
| `test_appstore_rss.py` | Shared App Store RSS reader (issues #127, #130) over HTTP against the local RSS server: empty pages read past, the `on_page` stop, a failed request, the app-metadata entry, `read_outcome`; asking an empty page again (`reviews_due`, the retry count, the growing wait, the wait budget, the request counts) and JSON that is not a feed keeping the pages read before it |
| `test_playstore_reviews.py` | Play reviews client (issue #133) over HTTP against the local Play server: first, next, last and empty page, HTTP errors, retries on HTTP 429 / 5xx, dropped connections and PlayGatewayError, the linear backoff, a review quoting that name read at once, a TLS failure raised at once, timeout, malformed bodies, reviews missing a required field, which failures raise `PlayRequestError`, error messages that never quote the body and transport errors named by class only against the raw-socket server (issue #137), field extraction, the default TLS context left alone on import |
| `test_play_contract_check.py` | Play contract check (issue #137) over HTTP against the local Play server: a full page, each `min_filled_ratio` field at and just below its minimum, moved and wrongly typed optional fields, an unpaired reply either way, the next-page token on a full page, a time the client cannot convert, newest-first order (also across a DST change, under `TZ=America/New_York`), the reply ratio over aged reviews and its skip, an empty page, a moved required field, HTTP 404 as drift, no answer after the retries as inconclusive, the precedence of drift over inconclusive, the wait between apps, every rejected setting value (the delay between apps included); review times are relative to now, except the DST case's fixed instants |
| `test_check_play_contract_cli.py` | `scripts/check_play_contract.py` `main()`: exit codes 0/1/2/3 (1 over 3 and for an unusable URL; 2 for argparse, a config the check cannot use, a missing file and a YAML error) and no review text, user name or raw body in its output or DEBUG logs, against the local Play server and the raw-socket one |
| `test_crawl_outcome.py` | `playstore_failure` (every Play app empty) on Play review dicts, and an unknown store failing without crawling |
| `test_crawl_reviews_cli.py` | `scripts/crawl_reviews.py`: an unknown `--store` is argparse's usage error |
| `test_database_schema.py` | `sql/schema_v4.sql` exists; revision `20261215_0004` sits on the base revision `20261212_0000` in a single-head chain, its offline SQL only adds (no row DELETE/UPDATE besides Alembic's bookkeeping), and the `ReviewPreprocessed` model and the Parquet schema carry its columns and constraint names; the database half is `../integration/test_database_schema_integration.py` |
| `test_parquet_schemas.py` / `test_parquet_writer.py` | Pydantic Parquet schemas (including the Silver columns of revision `20261215_0004`: not built by default, `''` accepted when built, half-built and unknown `source_type` rejected) and writer partitioning |
| `test_path_resolver.py` | `${VAR}` substitution and medallion path resolution |
| `test_oci_storage_client.py` | `OCIStorageClient` without a bucket raises before it builds the instance-principal signer; the tests against the OCI dev bucket are in `../integration/test_oci_storage_client_integration.py` |
| `test_pipeline_steps.py` / `test_pipeline_failures.py` | Step dispatch and dead-letter queries |
| `test_cli_parsing.py` | argparse contract |
| `test_bootstrap_db.py` / `test_alembic_config.py` / `test_local_dev_setup.py` / `test_ci_workflows.py` | Bootstrap, migration config, compose files, and GitHub workflow contract |
| `test_airflow_dag_validation_wiring.py` / `test_airflow_readiness_docs.py` | DAG wiring and readiness-doc contract |
| `test_enums.py` | Central ENUM definitions |
| `test_production_image.py` | `Dockerfile` and `.dockerignore` read as text (issue #148): the context is an allowlist of exactly what the Dockerfile copies, keeps `.env`, `.git`, `.venv`, `tests`, `docs`, `data` and `logs` out (`**/.env*`, `**/*.pem`, `**/*.key` and `**/*credential*` after every re-include, and no run-time `.py`/`.yml`/`.yaml`/`.ini` file is named like one), both images come from pinned ARGs, the venv RUN calls uv only by its mount target (`UV_BIN`; never a bare `uv`, which would be the base image's) and syncs with `--locked`, no other RUN calls uv, the image's Python matches `.python-version`, and every variable the image sets is an `.env.example` entry |
| `test_env_templates.py` | Environment variables are documented (issue #176): every variable production code reads (Python outside `tests/`, the non-test Compose files, `${VAR}` in `config/*.yml`) is in `.env.example` or `NOT_IN_TEMPLATE`, every variable only tests read is in the table of `../AGENTS.md`, every entry of either is read where it says, `.env.local.example` uses only names from `.env.example`, and no name has two entries. The scan follows `os` import aliases and resolves names through literals and constants in their own scope (module, class, a local assigned once, a dict of strings); any other read fails until its function is in `DYNAMIC_READS`, and an entry no read uses fails too. Synthetic files pin each resolved and each unresolved form |
| `test_agents_docs.py` | Guards for the AGENTS.md tree: ignore rules, headers, parent links, citation line ranges, and per-directory coverage |

## For AI Agents

### Working In This Directory
- A test that comes to need the test database or the OCI dev bucket moves to `../integration/`; the
  sorting rule is in `../AGENTS.md`, and `conftest.py` stops any unit run that collects a test
  breaking it. git follows renames, so a branch that changed an old `tests/test_<module>.py` lands
  its new tests, without a conflict, in whichever half git finds more similar: `test_<module>.py`
  here or `../integration/test_<module>_integration.py`. After such a merge, check both halves
  and move each new test to the side the rule puts it on; the guard only catches service tests
  left here, not service-free tests left in `../integration/`.
- The repo root is `Path(__file__).resolve().parents[2]`.

### Testing Requirements
```bash
./tests/run.sh unit
```
That runs `uv run python -m pytest -q tests/unit`; see `../AGENTS.md` (Testing Requirements).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
