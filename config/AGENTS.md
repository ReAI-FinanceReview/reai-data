<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# config

## Purpose
File-based runtime configuration: crawler tuning, logging setup, medallion storage paths, target
app-id lists, and Korean NLP dictionaries. Secrets never live here — they come from `.env` /
environment variables, and `paths.yml` only references them via `${VARIABLE}` placeholders.

## Key Files

| File | Description |
|------|-------------|
| `crawler_config.yml` | Default config for every component (`config_path` default). Global delay/retry/timeout, per-store country/language/page counts, output settings, and app-id file locations. `appstore.reviews_rss_url` (the RSS URL template), `appstore.rss_page_size` (entries on a full RSS page) and `appstore.max_consecutive_empty_feeds` (apps that read no review, counted in a row, before the App Store is treated as down; the crawl leaves empty feeds of apps without stored reviews out of the count) are read by both `AppStoreCrawler` and the `app_version` backfill through `src/crawlers/appstore_rss.py`. `appstore.empty_page_retries`, `appstore.empty_page_retry_backoff_seconds` and `appstore.empty_page_retry_budget_seconds` (asking an empty page again, issue #130) are read only by `AppStoreCrawler`; the backfill asks every page once. `playstore.reviews_url` (the Play batchexecute URL template), `playstore.reviews_rpc_id`, `playstore.max_retries` and `playstore.retry_backoff_seconds` (transient-failure retries) are read by `PlayStoreCrawler`, the backfill and the Play contract check through `src/crawlers/playstore_reviews.py`, whose request timeout is `global.timeout`; `playstore.page_size` (reviews per request) only by `PlayStoreCrawler`. `playstore.backfill_page_size` and `playstore.backfill_max_reviews_per_app` are read only by the backfill (`src/crawlers/app_version_backfill.py`). `playstore.contract_check` (`apps`, `page_size`, `min_filled_ratio`, `reply_apps`, `min_reply_ratio`, `reply_min_age_days`: the reply ratio counts only reviews older than that many days; values from a 2026-11-29 measurement, noted in the YAML comments) is read only by the Play contract check (`src/crawlers/play_contract_check.py`, issue #137), which validates every one of them before any request. `llm` (S0) is read only by `src/gold/llm_roles.py`: `llm.roles.summary` and `llm.roles.dept_assign` (`provider: openai`, `model`, `reasoning_effort`, `max_output_tokens`; no sampling field), `llm.banned_model_prefixes` (the model families that may not be used, `chatgpt-` aliases included, applied through `banned_prefix` after normalizing the id to the resolved model and to string constants in `src/`, `scripts/` and `dags/`) and `llm.prices` (USD per 1M tokens per model, with the pricing URL and fetch date in a comment; `load_role` validates the role model's entry once). `post_aggregate_validation.summary_null_rate_max` is read only by `src/pipeline/post_aggregate_validation.py` |
| `paths.yml` | Medallion storage layout (`bronze_dir`, `silver_dir`, `gold_dir`, `embeddings_dir`, `logs_dir`) built from `${PARQUET_BASE_PATH}`; read by `src/utils/path_resolver.py`, which no production code imports |
| `logging_config.yml` | Logging dictConfig actually loaded by `src/utils/logger.py:30`: console + rotating `logs/crawler/info.log` and `logs/error/error.log` (10 MB × 5) |
| `logging.yml` | Near-identical logging config that no code references; `logging_config.yml` is the live one |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `app_ids/` | Store-specific app-id lists and the exclusion list (see `app_ids/AGENTS.md`) |
| `dictionaries/` | Synonym, profanity, and stopword resources for cleansing (see `dictionaries/AGENTS.md`) |

## For AI Agents

### Working In This Directory
- `crawler_config.yml` is the default `config_path` for crawlers, loaders, gold analyzers, and the
  CLI (`--config`). Removing a key can break several components at once — check
  `self.config.get(...)` call sites in `src/crawlers/` before pruning.
- Review-volume knobs: `playstore.reviews_per_app: 10` is still a testing value; raise it
  deliberately, not incidentally. `appstore.max_reviews_per_app: 10` caps only an App Store app
  without stored reviews (its first crawl); an app with stored reviews is read back to its newest
  stored review, up to `appstore.pages_to_crawl` pages (500 reviews), so a busy day or a failed crawl
  is caught up within that depth, a read with a hole leaves the reviews above it to the next crawl,
  and a review posted in the same second as the newest stored one is skipped (issue #130). Past the
  500 the app's `detail` flags possible loss. The `app_version` backfill ignores `appstore.max_reviews_per_app` and reads
  every page up to `appstore.pages_to_crawl`.
- `appstore.reviews_rss_url`, `appstore.rss_page_size`, `appstore.max_consecutive_empty_feeds`,
  `appstore.empty_page_retries`, `appstore.empty_page_retry_backoff_seconds`,
  `appstore.empty_page_retry_budget_seconds`,
  the Play client keys above (`playstore.language` and `playstore.country` included),
  `playstore.page_size`, every key the backfill reads and every `playstore.contract_check` key have
  no coded default (nor do the `llm` and `post_aggregate_validation` keys: `load_role` and
  `load_summary_null_rate_max` index the YAML directly and raise `ValueError` for a value they cannot
  use, and `load_role` also for a missing file, section or key, naming the role, so its callers
  disable the LLM call instead of failing the step; changing a role's model, effort or price is a reviewed change, since it changes cost and
  output): `AppStoreCrawler.__init__`, `PlayStoreCrawler.__init__` (through
  `play_reviews_settings`), the backfill's `load_settings` and the contract check's
  `contract_check_settings` index the parsed YAML directly, so
  a missing key fails with `KeyError` instead of falling back to a guessed value. Keep them in
  any alternative config passed with `--config`. `contract_check_settings` also raises
  `ValueError` for a `playstore.contract_check` value it cannot use (a null or wrongly typed block,
  no apps, a reply app not in `apps`, a ratio outside 0-1, a `page_size` that is not a positive
  int, a `reply_min_age_days` that is negative or reaches back past `datetime.min`, a
  `global.delay_between_requests` that is not a number of at least 0), and
  `scripts/check_play_contract.py` exits 2 for it.
- `output.*` in `crawler_config.yml` describes the legacy CSV dump path. The production Bronze and
  Silver locations are not configured in this directory: their object keys are built in code
  (`BaseCrawler.save_daily_batch` in `src/crawlers/base_crawler.py` writes `bronze/app_reviews/...`;
  `load_bronze_parquet` and `write_silver_parquet` in `src/processing/cleanse.py` read Bronze and
  write `silver/reviews/...`) inside
  the OCI Object Storage bucket named by `OCI_BUCKET`.
- `paths.yml` and `PathResolver` / `get_medallion_paths()` are not used by any code under `src/`,
  `scripts/`, or `dags/` — only `tests/unit/test_path_resolver.py` imports them. Adding a location to
  `paths.yml` changes nothing at run time; change the code that builds the key instead. Do not
  hardcode absolute filesystem paths.
- If you touch logging, edit `logging_config.yml`; `logging.yml` is a stale duplicate and changing
  it alone has no effect.

### Testing Requirements
`tests/unit/test_path_resolver.py` covers placeholder substitution and medallion path building;
`tests/unit/test_cleanse.py` mostly builds its own temporary dictionaries; one test loads the shipped
`profanity.json` and pins the #92 cases. Other dictionary edits need a manual cleansing run to
verify.

```bash
PYTHONPATH=. uv run pytest tests/unit/test_path_resolver.py -q
```

### Common Patterns
YAML is loaded with `yaml.safe_load`. Call sites that read through
`config.get('section', {}).get('key', <default>)` degrade to a coded default when a key is missing.
`PathResolver.get_path()` is the deliberate exception: it fails fast with a `KeyError` listing the
available keys (`src/utils/path_resolver.py:188-192`) rather than inventing a path. The keys
listed above as having no coded default fail fast the same way.

## Dependencies

### Internal
`src/utils/path_resolver.py`, `src/utils/logger.py`, `src/crawlers/*`, `src/pipeline/cli.py`,
`scripts/cleanse_reviews.py`, `src/gold/llm_roles.py`, `src/pipeline/post_aggregate_validation.py`.

### External
`pyyaml`; the environment variables listed in `.env.example`. `PARQUET_BASE_PATH`, read only through
`paths.yml`, is not among them.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
