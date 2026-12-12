<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# alembic/versions

## Purpose
Migration revision scripts. The chain starts at the base revision `20261212_0000`, which replays the
frozen `sql/schema_v4.sql` snapshot so an empty database can be built entirely through Alembic while
existing databases are stamped at the same revision instead of re-running the DDL. Later revisions
carry real schema changes on top of it.

## Key Files

| File | Description |
|------|-------------|
| `20261212_0000_schema_baseline.py` | Revision `20261212_0000`, `down_revision = None`: the only base. `upgrade()` executes the sibling `.sql` file through the raw DBAPI cursor; `downgrade()` intentionally raises. It squashed the original chain `20260430_0001` (schema v4) → `20260813_0002` (`reviews_assigned.assigner` default `'rule'`, `UNIQUE (review_id, assigner)`) → `20261125_0003` (`SKIPPED` in `processing_status_type`) before the production database was created (#178); `pg_dump --schema-only` of the two differs only in four storage comments (`docs/schema-management.md`) |
| `20261212_0000_schema_baseline.sql` | The immutable DDL snapshot, byte-identical to `sql/schema_v4.sql` |
| `20261215_0004_silver_dual_text.py` | Revision `20261215_0004`, `down_revision = 20261125_0003` (Silver redesign S1; schema decided by the schema owner). Adds to `reviews_preprocessed` the nullable `model_input_text`, `display_text`, `silver_version` with the all-or-none CHECK, `source_type TEXT NOT NULL DEFAULT 'APP_REVIEW'` with its CHECK, `PRIMARY KEY (review_id)` and the `review_master_index` FK `ON DELETE CASCADE`; keeps `UNIQUE (platform_review_id)` and `app_review_id`. Like 0002 it deletes and updates nothing: a duplicate or orphan `review_id` makes the upgrade fail and roll back (pre-check: `docs/silver-dual-text-runbook.md`). `downgrade()` drops exactly what it added. Tested up, down, up again and against violating rows in `tests/integration/test_database_schema_integration.py` |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- The baseline pair is frozen. Do not edit either file — a change would desynchronize databases
  already stamped at `20261212_0000`. A squash replaces the pair with a new base revision id instead,
  and only before the production database exists (`docs/schema-management.md`, "Future schema
  changes"); `tests/unit/test_alembic_config.py` pins the SQL file's SHA-256.
- Numbering continues at `0004` after the squash. A database that still records `20260430_0001`,
  `20260813_0002` or `20261125_0003` is moved with `alembic stamp --purge 20261212_0000` after the
  schema comparison in `docs/schema-management.md` ("Moving a database from the old chain").
- Downgrade past the baseline is unsupported by design; the documented recovery for local databases
  is `PYTHONPATH=. uv run python scripts/bootstrap_db.py`.
- New revisions must set `down_revision` to the current head and keep the single-head invariant that
  CI enforces. Use the `YYYYMMDD_NNNN` id convention.
- A code rollback must keep every revision file the database has applied, or downgrade the database
  first (from a checkout that still has those files) to a revision the older code knows.
  `require_revision` (`src/utils/schema_guard.py`) stops the cleanse step and the Silver backfill
  when the database is at a revision this checkout does not know, and Alembic cannot downgrade from
  a revision whose file is missing (`docs/silver-dual-text-runbook.md`, "Rolling back").
- `upgrade()` here uses `op.get_bind().connection` with a raw cursor because the baseline SQL
  contains multiple statements including PostgreSQL-specific DDL. Prefer normal `op.*` operations
  for ordinary revisions.
- Autogenerate is disabled (`target_metadata = None` in `alembic/env.py`) — write revisions by hand
  and review enum changes, pgvector indexes, partial indexes, partitions, and backfills yourself.

### Testing Requirements
```bash
PYTHONPATH=. uv run alembic heads                 # exactly one head
PYTHONPATH=. uv run alembic upgrade head
PYTHONPATH=. uv run alembic current --check-heads
PYTHONPATH=. uv run pytest tests/unit/test_alembic_config.py -q
```

### Common Patterns
Module-level `revision` / `down_revision` / `branch_labels` / `depends_on` constants, a docstring
header with revision id and create date, and SQL loaded from a sibling file via
`Path(__file__).with_name(...)` when the DDL is too large to inline. Such a sibling `.sql` is caught
by the blanket `*.sql` ignore, so add it with `git add -f`; otherwise CI checks out the revision
without its SQL file (root `AGENTS.md`).

## Dependencies

### Internal
`alembic/env.py`, `sql/schema_v4.sql`, `src/bootstrap_db.py` (`ALEMBIC_BASELINE_REVISION`).

### External
`alembic`, `psycopg2-binary`, PostgreSQL 17 with the `vector` (pgvector) extension.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
