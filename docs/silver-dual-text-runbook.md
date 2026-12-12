# Silver Dual Text Runbook (revision 20261215_0004)

This runbook covers rolling out the Silver dual text change (Silver/Gold redesign, slice S1) on a
database that already holds data: the dev database and, later, production. A fresh database built
by `scripts/bootstrap_db.py` (or `alembic upgrade head`) needs none of it.

## What changes

Alembic revision `20261215_0004` (`alembic/versions/20261215_0004_silver_dual_text.py`) changes
`reviews_preprocessed`:

- new columns `model_input_text`, `display_text` and `silver_version` (all nullable; NULL means
  "not built yet", and a CHECK keeps the three all NULL or all set);
- new column `source_type TEXT NOT NULL DEFAULT 'APP_REVIEW'` with `CHECK (source_type IN ('APP_REVIEW'))`;
- `PRIMARY KEY (review_id)`;
- `FOREIGN KEY (review_id) REFERENCES review_master_index (review_id) ON DELETE CASCADE`.

`UNIQUE (platform_review_id)` and `app_review_id` stay as they are. The upgrade deletes and
updates no row. If an existing row breaks the new key or foreign key, the upgrade fails and rolls
back as a whole, leaving every row as it was.

From the same release on, the cleanse step writes the new columns for every review it cleanses
(`refined_text` is unchanged), marks a review with empty or whitespace-only text `SKIPPED` with
`error_message = 'skip:empty'`, and handles Bronze rows whose `review_id` is missing from
`review_master_index` by writing every other app group, leaving each app group that holds such a
row unwritten, and then failing, so in the DAG Gold does not run for that date (likely cause, a
failed load batch, and the remedy: `docs/pipeline-failure-policy.md`). Before writing, the
cleanse step checks the revision: on a database below `20261215_0004` it stops with an error that
names `alembic upgrade head` and this runbook.

Rows written before the upgrade keep NULL in the new columns until the Silver backfill
(`scripts/backfill_silver_text.py`) rebuilds them from `app_reviews.review_text`.

## Order

| Step | What | Command (repo root) |
|---|---|---|
| Pre-check | Read-only counts below; all three must be 0 | the query below |
| W1 | Upgrade the schema | `PYTHONPATH=. uv run alembic upgrade head` |
| W2 | Rebuild the Silver texts of existing rows | `PYTHONPATH=. uv run python scripts/backfill_silver_text.py --dry-run`, then `--apply` |

Run W1 and then W2, in that order, on the day the change is deployed: W2 needs the columns W1
adds (the backfill checks the revision and refuses to run before W1), and the cleanse step refuses
to write until W1 has run. Take a database backup before W1. On the dev database each write step
needs the user's approval and a notice to the dev database's other users first. On production,
the user or the deployment owner runs the pre-check, then the upgrade at the next deploy, then the
backfill if production already holds Silver rows; agents never run them there.

Not only the cleanse needs W1. The Gold analyzers load whole `ReviewPreprocessed` rows
(`session.get` in `GoldEmbeddingGenerator.process`, `GoldABSAAnalyzer.process` and
`GoldActionAnalyzer._build_record`), and the model (`src/models/review_preprocessed.py`) now maps
the new columns, so before W1 they fail with `UndefinedColumn`. Run no cleanse or Gold step on a
database between deploying this code and W1.

Run W1 and W2 with the DAG paused and no other cleanse running on that database. W1 alters
`reviews_preprocessed` and adds a foreign key to `review_master_index`, so it waits for every
transaction holding a lock on them, and the queries that come after it queue behind it. To make
a held lock fail W1 fast instead (it rolls back as a whole; run it again later), give it a lock
timeout: `PGOPTIONS='-c lock_timeout=30s' PYTHONPATH=. uv run alembic upgrade head`.

## Pre-check (read-only)

Run this right before W1. It only reads; half-built rows cannot exist yet, because the revision
adds those columns.

```sql
    BEGIN READ ONLY;
    SELECT count(*) AS rows,
           count(review_id) - count(DISTINCT review_id) AS duplicate_review_id,
           count(*) FILTER (WHERE review_id IS NULL) AS null_review_id,
           count(*) FILTER (WHERE review_id IS NOT NULL AND NOT EXISTS
               (SELECT 1 FROM review_master_index m WHERE m.review_id = p.review_id)) AS orphan_review_id
      FROM reviews_preprocessed p;
    ROLLBACK;
```

**Upgrade only when `duplicate_review_id`, `null_review_id` and `orphan_review_id` are all 0.**
`rows` is for the record. If any of the three is not 0, do not run W1: the revision would fail on
those rows anyway. Which rows to keep or delete is the data owner's decision (the revision never
deletes them); after the cleanup, run the pre-check again.

Then run this second read-only query. Before this release the cleanse left a review with empty or
whitespace-only text `RAW` and wrote no `reviews_preprocessed` row for it, and W2 only rebuilds
existing rows, so such a review stays `RAW` until its date is cleansed again:

```sql
    BEGIN READ ONLY;
    SELECT m.storage_path, count(*) AS empty_raw_reviews
      FROM review_master_index m
     WHERE m.processing_status = 'RAW'
       AND NOT EXISTS (SELECT 1 FROM reviews_preprocessed p WHERE p.review_id = m.review_id)
       AND EXISTS (SELECT 1 FROM app_reviews a WHERE a.review_id = m.review_id
                   AND (a.review_text IS NULL OR a.review_text ~ '^[[:space:]]*$'))
     GROUP BY m.storage_path;
    ROLLBACK;
```

It should return no row. Each row it returns names the Bronze object the reviews were loaded from;
after W1, rerun the cleanse for the date in its `year=/month=/day=` path, which writes their `''`
Silver rows and marks them `SKIPPED` (`skip:empty`).

## W2 in detail

`--dry-run` counts in a read-only transaction and prints `targets` (rows whose `model_input_text`
is NULL or whose `silver_version` differs from the code's `SILVER_VERSION`) and `missing_raw`
(targets without an `app_reviews` row, which cannot be rebuilt). `--apply` rebuilds the targets in
`review_id` order, committing per batch (`--batch-size`, default 500), and prints `updated`. It
never touches `refined_text`. A second `--apply` updates 0 rows (`updated: 0`) and reports
`targets` equal to `missing_raw`: only the targets without raw text are left. Exit code 1 means
some targets had no raw text (`missing_raw` > 0); they stay NULL and need the data owner's
attention.

The backfill updates the database only. Silver Parquet files written before keep their old columns
until their date is cleansed again.

After W2, this read-only query should return 0 (or exactly the `missing_raw` count):

```sql
SELECT count(*) FROM reviews_preprocessed
 WHERE model_input_text IS NULL OR silver_version IS DISTINCT FROM '<SILVER_VERSION>';
```

## Changing a builder later

`SILVER_VERSION` in `src/processing/cleanse.py` names the builders that made the Silver texts. A
change to `build_model_input_text`, `build_display_text` or the dictionaries they read bumps it.
After such a deploy, `scripts/backfill_silver_text.py --apply` rebuilds every row of the older
version, because those rows are targets again.

## Rolling back

`PYTHONPATH=. uv run alembic downgrade 20261212_0000` removes exactly what the revision added: the
four columns (their values are lost but can be rebuilt with W2), the two CHECKs, the primary key
and the foreign key. Deploy code from before the change first: the new cleanse step refuses to
run below `20261215_0004`. Run the downgrade itself from a checkout that still has
`alembic/versions/20261215_0004_silver_dual_text.py`: Alembic cannot resolve a revision whose file
it does not have.

The same holds for any later code rollback. `require_revision` (`src/utils/schema_guard.py`) stops
the cleanse step and the backfill when the database is at a revision this checkout does not know,
so the code you roll back to must keep every revision file the database has applied, or the
database must be downgraded first to a revision that code knows.
