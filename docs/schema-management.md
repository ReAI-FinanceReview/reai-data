# Schema Management

This project now uses Alembic for versioned PostgreSQL schema changes while preserving the existing local bootstrap workflow.

## Baseline strategy

sql/schema_v4.sql is the immutable Alembic baseline snapshot. The base revision is `20261212_0000`, named `schema_baseline`, and its SQL file `alembic/versions/20261212_0000_schema_baseline.sql` is byte-identical to `sql/schema_v4.sql` (`tests/unit/test_alembic_config.py` checks it).

The baseline was frozen again once, before the production database was created (#178). That change squashed the original chain `20260430_0001` (schema v4) → `20260813_0002` (`reviews_assigned.assigner` and `UNIQUE (review_id, assigner)`) → `20261125_0003` (`SKIPPED` in `processing_status_type`) into the one base revision. A database built from the new base and one built through the old chain have the same structure: their `pg_dump --schema-only` output differs only in four comments that described storage the project no longer uses (the `app_reviews` and `reviews_preprocessed` table comments, the `review_master_index.storage_path` column comment and the `idx_review_master_index_storage_path` index comment). Revision numbers continue at `0004`.

A database created from `sql/schema_v4.sql` directly must not run the baseline DDL again. Mark it as versioned with:

```bash
PYTHONPATH=. uv run alembic stamp --purge 20261212_0000
```

`--purge` clears `alembic_version` before stamping. A database that still records an old-chain revision needs it: this checkout no longer has those revision files, so a plain `alembic stamp` (and `alembic current`) fails with `Can't locate revision identified by '20261125_0003'`.

### Moving a database from the old chain

For a database at `20261125_0003`, such as the shared dev database. `$TARGET_URL` names that database and `$SCRATCH_URL` an empty scratch database. Write both as libpq URLs (`postgresql://user:password@host:port/dbname`, without `+psycopg2`): `pg_dump` and `psql` accept only that form, and SQLAlchemy reads it with psycopg2 as well, so one value serves every command below. Every Alembic command names its database with `-x database_url=...` before the subcommand; without it `alembic/env.py` falls back to `DATABASE_URL` from the shell or `.env`, which may be another database.

1. Check the revision (read-only): `psql "$TARGET_URL" -c 'SELECT version_num FROM alembic_version'` returns `20261125_0003`. A database at `20260430_0001` or `20260813_0002` is first upgraded to `20261125_0003` from a checkout of the commit before #178 merged.
2. Compare the structure with the base. Build the scratch database at the base revision, then dump both and compare:

   ```bash
   PYTHONPATH=. uv run alembic -x database_url="$SCRATCH_URL" upgrade 20261212_0000
   pg_dump --schema-only --no-owner -d "$SCRATCH_URL" | grep -v '^\\\(un\)\?restrict' > base.sql
   pg_dump --schema-only --no-owner -T 'srv_daily_review_list_*' -d "$TARGET_URL" | grep -v '^\\\(un\)\?restrict' > target.sql
   diff base.sql target.sql
   ```

   `-T 'srv_daily_review_list_*'` leaves out the daily partitions the pipeline creates at run time. `pg_dump` 17.6 and later print a random `\restrict` line at the top of every dump and a matching `\unrestrict` line at the end; the `grep -v` drops both. Expected differences: the four storage comments above, and objects the database gained outside Alembic. On the shared dev database (2026-12-12) those are the `financial_terms` table and its sequence and the comment and privileges of the `public` schema. Any other difference is drift: resolve it before stamping.
3. Stamp, with no other migration running: `PYTHONPATH=. uv run alembic -x database_url="$TARGET_URL" stamp --purge 20261212_0000`.
4. Optionally bring the four comments in line with the base, for example in `psql "$TARGET_URL"`:

   ```sql
   COMMENT ON TABLE app_reviews IS '리뷰 원본 데이터 (Bronze), 객체 저장소 Parquet 저장';
   COMMENT ON TABLE reviews_preprocessed IS '전처리 후 데이터 (Silver), 객체 저장소 Parquet 저장';
   COMMENT ON COLUMN review_master_index.storage_path IS 'Bronze Parquet 위치: 객체 저장소의 객체 키(bronze/app_reviews/...) 또는 로컬 파일 경로';
   COMMENT ON INDEX idx_review_master_index_storage_path IS 'Tracks Orphan Parquet files when DB commit fails after the object storage write';
   ```

5. Apply later revisions with `PYTHONPATH=. uv run alembic -x database_url="$TARGET_URL" upgrade head`, following their runbooks (next section).

On the shared dev database, steps 3 to 5 write and need the user's approval first. Production is created after the squash and starts at `20261212_0000`.

### Revision runbooks

A revision that needs steps around `alembic upgrade` (a read-only pre-check, a backfill, an order with code deploys) has a runbook, linked here:

| Revision | Runbook |
|---|---|
| `20261215_0004` (Silver dual text, keys, `source_type`; S1) | `docs/silver-dual-text-runbook.md`: read-only pre-check, W1 `alembic upgrade head`, W2 `scripts/backfill_silver_text.py`, rollback |

Empty databases can be created through Alembic with:

```bash
PYTHONPATH=. uv run alembic upgrade head
```

This creates the structural schema only. It does not populate the required local reference catalog rows. Those rows come from `sql/app_service_data.sql`, `sql/apps_data.sql`, and `sql/app_metadata_data.sql`; load those seed files or run `scripts/bootstrap_db.py` when the database must be usable for local workflows.

Local development can continue using:

```bash
PYTHONPATH=. uv run python scripts/bootstrap_db.py
```

The bootstrap command resets the local `public` schema, applies `sql/schema_v4.sql`, stamps revision `20261212_0000`, applies any later Alembic revisions to `head`, and then loads required seed SQL.

## Future schema changes

New schema changes should be made as Alembic revisions instead of direct edits to `sql/schema_v4.sql`. The one exception is freezing the baseline again, as #178 did, and only when all of these hold: it uses a new base revision id, so a database at the old ids fails loudly instead of passing as the new base; it happens before the production database exists (after that, every change is an ordinary revision); and it is a change of its own, reviewed with the `pg_dump --schema-only` comparison above as its evidence. `tests/unit/test_alembic_config.py` pins the SHA-256 of the baseline SQL, so an edit to it shows up in review as a changed constant.

Use this workflow:

```bash
PYTHONPATH=. uv run alembic current --check-heads
PYTHONPATH=. uv run alembic heads
PYTHONPATH=. uv run alembic revision -m "describe schema change"
PYTHONPATH=. uv run alembic upgrade head
```

Write and review migration operations before committing them. PostgreSQL-specific details such as enum changes, pgvector indexes, partial indexes, partitioned tables, and data backfills must be checked manually.

Autogenerate and `alembic check` are intentionally not part of the default workflow yet because the current SQLAlchemy model metadata is not a lossless representation of the `schema_v4.sql` baseline. Enable those commands only after model/schema alignment is completed in its own reviewed change.

## Reference data ownership

Required business reference rows remain in seed SQL:

- `sql/app_service_data.sql`
- `sql/apps_data.sql`
- `sql/app_metadata_data.sql`

Those files are idempotent and are loaded by `scripts/bootstrap_db.py`. They own the current app/service catalog and active app metadata.

Alembic migrations own structural schema changes. A migration may include data movement only when the data change is inseparable from a schema change, such as backfilling a new non-null column or converting enum values. Business catalog refreshes stay in seed SQL.

## Review checklist

Before merging a migration:

- Run `PYTHONPATH=. uv run alembic heads` and confirm there is one head.
- Run `PYTHONPATH=. uv run alembic upgrade head` against a local PostgreSQL database.
- Run `PYTHONPATH=. uv run python scripts/bootstrap_db.py` and confirm local reset plus seed plus migration still works.
- Run `PYTHONPATH=. uv run alembic current --check-heads` and confirm the database is at the latest head.
- Run the focused test suite for schema, bootstrap, and CI workflow coverage.
