<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# sql

## Purpose
Raw PostgreSQL DDL snapshots and seed reference data. `schema_v4.sql` is the current — and
immutable — Alembic baseline; the three `*_data.sql` files own the business catalog (logical
services, physical apps, and their SCD Type 2 metadata) that local and CI databases need before the
pipeline can run. Older schema snapshots are kept for history only.

## Key Files

| File | Description |
|------|-------------|
| `schema_v4.sql` | Current baseline DDL (2026-03-05, frozen again on 2026-12-12 by #178 with the former revisions `20260813_0002` and `20261125_0003` folded in): Bronze → Silver → Gold → data mart, pgvector, partitioned `srv_daily_review_list`. Applied by `src/bootstrap_db.py`, mirrored by Alembic revision `20261212_0000` |
| `app_service_data.sql` | Seed: 39 logical service masters, UUIDs `01960000-{NNNN}-7000-8000-…`. Load order 1 |
| `apps_data.sql` | Seed: 65 physical apps (38 App Store + 27 Play Store), UUIDs `01960001-{NNNN}-…`. Load order 2 |
| `app_metadata_data.sql` | Seed: 65 SCD Type 2 rows linking apps ↔ services with group/bank classification — 61 active, 4 closed with `valid_to` and `is_active = FALSE`. Load order 3 |
| `organizations_data.sql` | Organization hierarchy rows generated from `organization.csv`; not part of the bootstrap load order |
| `schema_v3.sql` | Historical schema snapshot (2026-02-16); not referenced by code |
| `schema_v2.sql` | Historical schema snapshot (2026-02-04); not referenced by code |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- **Do not edit `schema_v4.sql`.** It is the frozen Alembic baseline; its byte-content is mirrored
  in `alembic/versions/20261212_0000_schema_baseline.sql`. New DDL goes into a fresh Alembic
  revision (`docs/schema-management.md`). Freezing the baseline again (a squash, like #178) needs a
  new base revision id, is done only before the production database exists, and is a change of its
  own with a `pg_dump --schema-only` comparison as evidence (`docs/schema-management.md`, "Future
  schema changes").
- The bootstrap load order is fixed in `src/bootstrap_db.py:22` (`SQL_FILE_ORDER`) because of FK
  parentage: `app_service` → `apps` → `app_metadata`. Adding a seed file means updating that tuple
  and, if the row count matters, `build_verification_queries()` (expects 39 / 65 / 61). A new
  `.sql` file is ignored by the blanket `*.sql` rule: add a `!<name>.sql` negation like the existing
  seed files have, or `git add -f` it (root `AGENTS.md`).
- Seed files must stay idempotent — `scripts/bootstrap_db.py` re-applies them after a schema reset.
- Migrations own structural change; seed SQL owns business catalog refreshes. Data movement belongs
  in a migration only when it is inseparable from a schema change.
- `schema_v2.sql`, `schema_v3.sql`, and `organizations_data.sql` are unreferenced by code and docs.
  They stay tracked because they are already tracked — ignore rules never apply to tracked files, and
  `schema_v2.sql` has no negation at all. The negations in `.gitignore` (`!schema_v3.sql`,
  `!organizations_data.sql`, ...) only decide whether a new, untracked file of that name can be
  added without `-f`. Do not delete these files as part of an unrelated change.

### Testing Requirements
`tests/integration/test_database_schema_integration.py` asserts the objects `schema_v4.sql` creates
(`tests/unit/test_database_schema.py` only checks that the file is there), and
`tests/conftest.py` applies this file to build the test database. `tests/unit/test_bootstrap_db.py`
covers the seed-order and verification-count contract.

```bash
PYTHONPATH=. uv run pytest tests/unit/test_database_schema.py tests/integration/test_database_schema_integration.py \
  tests/unit/test_bootstrap_db.py tests/integration/test_bootstrap_db_integration.py -q
```
Database-backed tests need the Docker test database; start and connect it as described in
`tests/AGENTS.md` (Testing Requirements).

### Common Patterns
Every file opens with a banner comment stating purpose, date, row counts, and load order. Seed rows
use deterministic UUID v7-shaped identifiers so fixtures and expectations stay stable.

## Dependencies

### Internal
`src/bootstrap_db.py`, `alembic/versions/`, `tests/conftest.py`, `src/models/` (ORM mirror).

### External
PostgreSQL 17 with the `vector` (pgvector) extension. `ltree` is **not** used — it was removed in
issue #32, and `organizations.org_id` is plain `TEXT` with hyphen-separated levels (`1`, `1-1`, `10-5`).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
