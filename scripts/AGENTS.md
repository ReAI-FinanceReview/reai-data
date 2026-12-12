<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# scripts

## Purpose
Thin executable entrypoints. Every script inserts the repository root into `sys.path` and then
delegates to `src.pipeline.steps` (or `src.bootstrap_db` / `src.processing.cleanse` /
`src.processing.silver_backfill` / `src.crawlers.app_version_backfill` / `src.crawlers.play_contract_check` / `src.gold.llm_roles`). They exist so Airflow `BashOperator` tasks, CI jobs, and
humans share the same code paths as the step CLI. No business logic belongs here.

Beside them sit the banker init-dir service scripts (`start`, `stop`, `status` and `restart`, each
as `.sh` and `.cmd`, with `service.conf` and `lib/service.mjs`). They run the one command in
`service.conf` under a supervisor that writes rotated logs to `logs/`. This repository has no
long-running service yet, so `command=` is empty and `./scripts/start.sh` exits 2.

## Key Files

| File | Description |
|------|-------------|
| `run_pipeline.py` | Unified entrypoint; delegates to `src.pipeline.cli.main` (`--steps`, `--target-date`, ...) |
| `crawl_reviews.py` | Crawl step only → Bronze Parquet in OCI Object Storage + `ingestion_batch` PENDING rows, via `run_crawl`. `--store appstore\|playstore\|all` (default `all`, the old no-argument behavior: both stores, exit 1 if either failed; choices from `CRAWL_STORE_CHOICES` in `src.crawlers.unified_crawler`), `--config`. Prints the `RunResult` as one JSON line (per-store summary and per-app warnings) and exits `0` on success, `1` on failure; `2` is argparse's usage error. The DAG runs it once per store |
| `load_reviews.py` | Load step only → pending Parquet batches into `review_master_index` (RAW) |
| `cleanse_reviews.py` | Bronze → Silver cleansing CLI; `--date YYYY-MM-DD`, wires `config/dictionaries/{synonyms,profanity}.json`, calls `ReviewCleaningPipeline.require_schema()` before `run()` (exit 1 with an `alembic upgrade head` error on a database below revision `20261215_0004`) |
| `backfill_silver_text.py` | Silver backfill (S1, W2 of `docs/silver-dual-text-runbook.md`) over `backfill_silver_text` in `src.processing.silver_backfill`: rebuilds `model_input_text` / `display_text` of the `reviews_preprocessed` rows whose `model_input_text` is NULL or whose `silver_version` is not the current `SILVER_VERSION`, from `app_reviews.review_text`. `--dry-run` (counts, read-only) or `--apply` (required, mutually exclusive), `--batch-size` (default `DEFAULT_BATCH_SIZE`, 500), `--config`. Prints `mode`, `silver_version`, `targets`, `missing_raw`, `updated`. Exit codes (`EXIT_OK` / `EXIT_UNFILLED` / `EXIT_USAGE`, also in `--help`): `0` done; `1` some targets have no `app_reviews` row and stay unbuilt (`missing_raw` > 0), or an unexpected error with a traceback; `2` argparse, nothing ran. A second `--apply` reports `updated: 0`. Not part of the DAG |
| `assign_dept.py` | Department assignment step only; `--date YYYY-MM-DD` for one day, `--backfill` for the explicit full sweep, `--assigner rule\|llm`, `--limit` |
| `eval_assignment.py` | Scores rows already in `reviews_assigned` against a human-labeled CSV; assigns nothing itself. `--labels`, `--json` |
| `preprocess_reviews.py` | Deprecated preprocess step; `run_preprocess` now warns and returns failure |
| `extract_features.py` | ABSA feature extraction step only (Gold) |
| `generate_embeddings.py` | Embedding generation step only (Gold); optional model name argument |
| `bootstrap_db.py` | Local DB reset/seed wrapper around `src.bootstrap_db.main` |
| `backfill_app_version.py` | One-off fill of `app_reviews.app_version` from a store re-fetch (issue #125) via `backfill_app_versions` in `src.crawlers.app_version_backfill`. Dry-run by default, `--apply` to write, `--platform appstore\|playstore\|all`, `--config`. Prints a per-app report. Exit codes (`EXIT_CONFIRMED` / `EXIT_ERROR` / `EXIT_USAGE` / `EXIT_UNVERIFIED`, also in `--help`): `0` every miss is `unmatched_confirmed`; `1` an app's store request or DB write failed (`BackfillReport.has_errors`), which wins over `3`; `2` is argparse's usage error and nothing ran; `3` no errors but `unverified` targets remain (`BackfillReport.has_unverified`), so a later re-run may fill more. Not part of the DAG |
| `check_play_contract.py` | Opt-in live check that the Play reviews answer still has the shape the client reads (issue #137), via `check_contract` in `src.crawlers.play_contract_check`; `--config`. Sends one first-page request per app in `playstore.contract_check.apps` to the live store and prints one JSON line of counts, ratios, failures and skipped checks as the last line of stdout (INFO log lines come before it, as for `crawl_reviews.py`), never review text, user names or raw bodies. Exit codes (`EXIT_OK` / `EXIT_DRIFT` / `EXIT_USAGE` / `EXIT_INCONCLUSIVE`, also in `--help`): `0` every app keeps the contract (a skipped reply ratio does not change that); `1` an app drifted, an unusable `playstore.reviews_url` included, which wins over `3` (an unexpected exception also exits `1`, with a traceback and no JSON line); `2` a bad argument (argparse) or a config the check cannot use: a missing or unreadable file, a YAML error, a missing `playstore.contract_check` key, or a value `contract_check_settings` rejects (a null block, no apps, a reply app not in `apps`, an unknown field, a ratio outside 0-1, a bad `page_size`, `reply_min_age_days` or `global.delay_between_requests`), and nothing was requested; `3` no drift, but no answer could be read for some app (`PlayRequestError`: connection, timeout, HTTP 429 / 5xx, TLS, or a PlayGatewayError left after the retries, which may be drift if it persists across runs). Not part of the DAG, pytest or CI; the runbook is in `src/crawlers/AGENTS.md` |
| `llm_smoke.py` | User-run, paid live smoke for one LLM role (S0-4): `--role summary\|dept_assign`, `--config`, `--save-fixture <path>`. Sends nothing unless `REAI_LIVE_LLM=1` (and `OPENAI_API_KEY` is set); the switch must come from the shell, per run, and is refused when the checkout's `.env` sets it (`DOTENV_PATH`), because importing `src.gold.action_analyzer` loads that file before the gate. Then it sends one synthetic Korean sentence, never review text, with the role's `src.gold.llm_roles.request_params` (no sampling field, no SDK retry) and prints one JSON line: requested and returned model, status, token usage, `cost_usd`, latency, output length and text, and for `dept_assign` the parsed choice. `--save-fixture` writes the raw response body (no headers), refused when the body contains the key. Exit codes (`EXIT_OK` / `EXIT_FAILED` / `EXIT_USAGE`, also in `--help`): `0` answered with output; `1` the call failed, the output was empty, or the fixture was not saved; `2` argparse, not live (a switch set in `.env` included), no key, or an unknown or banned role, and nothing was sent. Agents never run it live: the user runs it with `REAI_LIVE_LLM=1` and only `OPENAI_API_KEY` exported (the exact command and its cost estimate are in the S0 PR). Not part of the DAG, pytest or CI |
| `start.sh` / `stop.sh` / `status.sh` / `restart.sh` | init-dir service scripts: start the `service.conf` command under a supervisor, stop it (SIGTERM, then SIGKILL after 10 s), report the supervisor and the child separately, or restart. Exit 0 success, 1 failure, 2 empty `command=`, 3 no Node 18+ |
| `start.cmd` / `stop.cmd` / `status.cmd` / `restart.cmd` | The same scripts for Windows (CRLF) |
| `service.conf` | `name=` (log and PID file name, `app`) and `command=` (one shell line run from the repo root), empty for now |
| `README.md` | Usage of the service scripts, from the init-dir template (Korean) |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `lib/` | `service.mjs`, the supervisor behind the service scripts (see `lib/AGENTS.md`) |

## For AI Agents

### Working In This Directory
- Always invoke with the repo root as CWD: `PYTHONPATH=. uv run python scripts/<name>.py`.
- Scripts must stay thin. New behavior goes into `src/pipeline/steps.py` or the owning module, and
  the script only parses arguments and maps the `RunResult` status to an exit code.
- `dags/financial_review_pipeline.py` invokes `crawl_reviews.py` (twice: `--store appstore`,
  `--store playstore`), `load_reviews.py`, `cleanse_reviews.py`, and `assign_dept.py` by path —
  renaming or moving a script, or renaming the `--store` values, breaks the DAG.
- Dictionary paths are defined once, as `SYNONYMS_PATH` / `PROFANITY_PATH` in
  `src/processing/cleanse.py:26-30`. `cleanse_reviews.py` imports them and uses `_PROJECT_ROOT`
  only to put the repo on `sys.path`. Add a new dictionary path there as well, so the script and
  the pipeline cleanse step cannot diverge.

### Testing Requirements
Most scripts have no dedicated tests; their coverage comes from the step layer
(`tests/unit/test_pipeline_steps.py`, `tests/unit/test_cli_parsing.py`, `tests/unit/test_cleanse.py`,
`tests/integration/test_cleanse_integration.py`, which also runs `cleanse_reviews.py`'s `main()` on a
database below revision `20261215_0004`: exit 1, an `alembic upgrade head` error, nothing written)
and from `tests/unit/test_bootstrap_db.py`, `tests/integration/test_bootstrap_db_integration.py` and
`tests/unit/test_local_dev_setup.py` for the bootstrap path. Scripts that decide something themselves have a `test_<script>_cli.py` under
`tests/unit/` (plus a `_integration` half under `tests/integration/` when `main()` needs the test
database) that loads the file by path: `tests/unit/test_assign_dept_cli.py`,
`tests/unit/test_eval_assignment_cli.py`, `tests/unit/test_backfill_app_version_cli.py` with
`tests/integration/test_backfill_app_version_cli_integration.py`, which run `main()` (against the
test database and a local RSS server in the integration half) for exit codes 0/1/2/3 and the
`--platform` mapping, `tests/unit/test_backfill_silver_text_cli.py` (bad arguments exit 2) with
`tests/integration/test_backfill_silver_text_cli_integration.py` (dry-run writes nothing, `--apply`
rebuilds unbuilt and older-version rows in batches, a second `--apply` updates 0, exit 1 for targets
without raw text, the newest `app_reviews` row wins), and `tests/unit/test_crawl_reviews_cli.py` with
`tests/integration/test_crawl_reviews_cli_integration.py`, which run `main()` the same way for exit
codes 0/1/2 and the `--store` default, and `tests/unit/test_check_play_contract_cli.py`, which runs `main()` against the
local Play server and a raw-socket one for exit codes 0/1/2/3 and checks that no review text, user
name or raw body reaches the output or the logs, and `tests/unit/test_llm_smoke_cli.py` (nothing is
sent without `REAI_LIVE_LLM=1` from the shell; a `.env` that sets it is refused) with `tests/integration/test_llm_smoke_cli_integration.py` (`run_smoke`
against the local Responses API server: the request, the report, the saved fixture, the key check). After
changing a script, run the corresponding step test plus a manual smoke run against the local stack.

### Common Patterns
```python
ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))
from src.pipeline.steps import run_x  # noqa: E402
```
`main()` returns `0` on success / `1` on failure and is invoked via `raise SystemExit(main())`.

## Dependencies

### Internal
`src.pipeline.steps`, `src.pipeline.cli`, `src.processing.cleanse`, `src.processing.silver_backfill`, `src.bootstrap_db`,
`src.crawlers.app_version_backfill`, `src.crawlers.play_contract_check`, `src.gold.llm_roles`,
`src.gold.action_analyzer` and `src.gold.dept_assigner` (the prompts `llm_smoke.py` reuses), `config/dictionaries/`.

### External
`python-dotenv`: `.env` is loaded when a `DatabaseConnector` resolves its URL
(`src/utils/db_connector.py:16-22`), and `cleanse_reviews.py` also calls `load_dotenv()` on import;
`crawl_reviews.py` imports it but never calls it. Plus whatever the delegated step imports.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
