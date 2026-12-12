<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# src

## Purpose
All application code for the review ETL pipeline, split by medallion stage rather than by technical
layer. Data flows `crawlers/` (Bronze Parquet + batch registration) → `loaders/` (Parquet → DB
index) → `processing/` (Bronze → Silver cleansing) → `gold/` (embedding, ABSA, actionability,
aggregation) with `pipeline/` providing the step dispatcher, CLI, and post-aggregate validation.
`models/`, `schemas/`, and `utils/` are shared infrastructure used by every stage.

## Key Files

| File | Description |
|------|-------------|
| `bootstrap_db.py` | Local DB bootstrap: reset `public` schema (only on a server whose `cluster_name` is in `src/utils/reset_guard.py`'s `BOOTSTRAP_CLUSTER_NAMES`, checked on the same connection first, `--database-url` included; #113), apply `sql/schema_v4.sql`, stamp `20261212_0000` and upgrade to head, then load seed SQL and verify seed counts (39/65/61) — the order `test_bootstrap_runs_migrations_before_seed_sql` in `tests/unit/test_bootstrap_db.py` pins. Refuses non-local hosts, and, when `DATABASE_URL` comes from `.env`/the shell, a URL port that disagrees with `POSTGRES_PORT` (`validate_published_port`) |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `crawlers/` | App Store / Play Store crawling → Bronze Parquet + `ingestion_batch` PENDING, plus the one-off `app_reviews.app_version` backfill (see `crawlers/AGENTS.md`) |
| `loaders/` | Pending Parquet batches → `review_master_index` RAW rows (see `loaders/AGENTS.md`) |
| `processing/` | Bronze → Silver text cleansing pipeline (see `processing/AGENTS.md`) |
| `gold/` | Embedding, ABSA, action analysis, orchestration, and daily aggregation (see `gold/AGENTS.md`) |
| `pipeline/` | Step wrappers, argparse CLI, failure queries, post-aggregate validation (see `pipeline/AGENTS.md`) |
| `models/` | SQLAlchemy ORM models mirroring schema v4 (see `models/AGENTS.md`) |
| `schemas/` | Pydantic schemas validating Parquet payloads (see `schemas/AGENTS.md`) |
| `utils/` | Logger, DB connector, OCI Object Storage client, Parquet writer, path resolver (see `utils/AGENTS.md`) |

## For AI Agents

### Working In This Directory
- `src/` has no `__init__.py`; it is imported as a namespace package with the repo root on
  `sys.path` (`PYTHONPATH=.`). Do not add a top-level `src/__init__.py` without checking every
  entrypoint.
- Import style is mixed: `src/crawlers/*` uses relative imports (`..utils.logger`), most newer code
  uses absolute (`from src.utils.logger import get_logger`). Match the file you are editing.
- Project modules (for example the crawler, `cleanse.py`, the Gold analyzers and the loader) are
  imported lazily inside `src/pipeline/steps.py` functions, and the Gold analyzers inside
  `GoldOrchestrator.__init__`, so a step loads only what it uses. Preserve that laziness. `openai`
  and `konlpy` are required dependencies; the analyzer modules import them behind
  `try/except ImportError`, and a missing `konlpy` drops ABSA to dictionary matching with only a
  log warning, so do not rely on that path.
- Docstrings and log messages are Korean in the crawler/gold/processing code and English in the
  pipeline/bootstrap code. Follow the surrounding file.

### Testing Requirements
Each subpackage has matching tests under `tests/unit/` and, for the ones that need a live
PostgreSQL, `tests/integration/` (e.g. `src/gold/aggregator.py` ↔
`tests/unit/test_gold_aggregator.py`):

```bash
PYTHONPATH=. uv run pytest tests/unit/test_gold_aggregator.py -q
```
Database-backed tests need the Docker test database; start and connect it as described in
`tests/AGENTS.md` (Testing Requirements).

### Common Patterns
- Constructors accept `config_path` (default `"config/crawler_config.yml"`) and instantiate
  `DatabaseConnector(config_path)` themselves — there is no DI container.
- Session handling is explicit: `session = self.db_connector.get_session()` inside
  `try/except → rollback / finally → close`.
- Batch processors expose both `process(session, review_id) -> bool` (single record, used by the
  orchestrator) and `process_batch(batch_size, limit)` (standalone entry).

## Dependencies

### Internal
`config/` YAML for runtime settings, `sql/` + `alembic/` for the schema these models mirror.

### External
`sqlalchemy`, `pydantic`, `pyarrow`, `oci`, `pandas`, `openai`, `konlpy`, `uuid6`.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
