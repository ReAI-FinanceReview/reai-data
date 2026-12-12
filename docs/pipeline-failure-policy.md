# Pipeline Failure Policy

This document defines where pipeline failures are tracked in schema v4.

## Source of Truth by Stage

| Stage | Failure scope | Source of truth |
| --- | --- | --- |
| `crawl` / `load` | Parquet batch load failure | `ingestion_batch` |
| `cleanse` | Review-level cleanse failure | `review_master_index` |
| `gold_analyze` | Review-level downstream analysis failure | `review_master_index` |
| `dept_assign` | Review-level department assignment failure | `reviews_assigned` (`is_failed`, `try_number`) |
| LLM calls | API call audit and model response failure | `review_llm_analysis_logs` |
| `gold_aggregate` | Date/job-level aggregation failure | Logs and `RunResult` |

`review_master_index` is the central review orchestration hub. Review-level
failures that happen after a review has a master index row should be recorded
there with `processing_status = FAILED`, `error_message`, and `retry_count`.

`ingestion_batch` is the batch-level load DLQ. It tracks Parquet files that were
written by crawlers and later consumed by `BatchLoader`.

## Dead-Letter Criteria

Batch-level dead letters:

```sql
SELECT *
FROM ingestion_batch
WHERE status = 'DEAD_LETTER'
ORDER BY updated_at ASC, batch_id;
```

Review-level dead-letter-equivalent records:

```sql
SELECT *
FROM review_master_index
WHERE processing_status = 'FAILED'
  AND retry_count >= 3
ORDER BY review_created_at ASC NULLS LAST, review_id;
```

Department assignment dead letters:

```sql
SELECT review_id, assigner, try_number, assignment_reason, updated_at
FROM reviews_assigned
WHERE is_failed
  AND try_number >= 3
ORDER BY updated_at ASC, review_id;
```

Assignment failures do not move `review_master_index.processing_status`; the review
stays `ANALYZED` because the serving mart loads `ANALYZED` rows only. Nothing
re-processes these rows automatically either — the DAG task is scoped to a single
`ds`, so a failed row is never revisited on a later run. Recovery is
`scripts/assign_dept.py --backfill --reassign`, run by hand. Treat this query as the
manual sweep until an automated re-attempt path exists.

The review-level condition is intentionally called "dead-letter-equivalent"
because `processing_status_type` does not include a separate `DEAD_LETTER`
value. The current operational boundary is `FAILED` plus the retry threshold.

## Skipped Reviews (`SKIPPED`)

`SKIPPED` is not a failure. Gold ABSA is rule-based, and some reviews give it
nothing to analyze: retrying them returns the same result every time (issue #94).
`GoldOrchestrator` records them as the terminal status `SKIPPED` instead of
`FAILED`:

- `error_message = "skip:<reason>"`, where the reason is `empty` (no
  `refined_text`, e.g. an emoji-only review), `non_korean` (letters remain but
  none of them is Hangul once bracketed cleansing placeholders such as
  `[PROFANITY]` are removed), or `no_aspect` (no keyword after noun, dictionary,
  and predicate extraction; this includes text left with only placeholders,
  digits, or symbols)
- `retry_count` is left unchanged, and the orchestrator never selects the row again
- no aspects and no action analysis are written, so the row never reaches the marts,
  same as `FAILED`

The cleanse step records `skip:empty` too, for a Bronze review whose text is
empty or whitespace only (see Cleanse Failure Handling); such a review never
reaches Gold.

`SKIPPED` rows are therefore neither dead letters nor unresolved work:
`fetch_review_dead_letters()` ignores them, and `post_aggregate_validate`'s
`review_state` check reports them as `skipped_count` without failing.
`no_aspect` is only decided after a complete Okt analysis. When Okt is unavailable
or `Okt.nouns` raised, a zero-aspect review stays a retryable `FAILED`.

The `gold` pipeline step fails when it analyzed nothing and at least one review
`FAILED`. A run whose reviews were all `SKIPPED` succeeds. Counting `SKIPPED`
alongside a failure as success would hide an outage, because some rows reach a
skip verdict without the embedding API: the orchestrator embeds before ABSA, and
the embedding step succeeds without a call only for an empty `refined_text` or a
row that already has an embedding (e.g. a retried `FAILED` row). A new review that
still needs an embedding, Korean or not, becomes `FAILED` on such a day. The gate
only catches a run in which nothing was analyzed: a partial outage, where some
reviews were analyzed and others `FAILED`, still succeeds, as it did before #94.

```sql
SELECT error_message, COUNT(*)
FROM review_master_index
WHERE processing_status = 'SKIPPED'
GROUP BY error_message;
```

### Re-opening skipped reviews

`SKIPPED` is terminal for the current rules, not forever. When a rule change can
alter the verdict — translation for `non_korean` (#115), new vocabulary for
`no_aspect` (#117) — re-open the affected rows by hand. Re-running cleansing does
not do this: it promotes only `RAW` rows and `FAILED` rows whose `error_message`
starts with `Cleanse failed:`. The re-opened rows are usually from past dates, and
every downstream step is scoped to one date, so stopping after `gold` leaves them
without a department and out of the marts. The examples use `skip:non_korean`;
substitute the reason being re-opened.

1. Count the rows and list the affected dates. `gold --target-date` selects by the
   UTC day of `review_created_at`.

   ```sql
   SELECT (review_created_at AT TIME ZONE 'UTC')::date AS day, COUNT(*)
   FROM review_master_index
   WHERE processing_status = 'SKIPPED' AND error_message = 'skip:non_korean'
   GROUP BY day ORDER BY day;
   ```

2. Optional, and only when `refined_text` changed after the skip (e.g. after a
   cleansing fix). The embedding generator keeps an existing row, so a stale
   embedding must go first. Skipped rows do have embeddings, because the
   orchestrator embeds before ABSA. Deleting an embedding whose text did not
   change only buys a paid re-embedding, so scope the delete to rows rewritten
   since they were embedded:

   ```sql
   DELETE FROM review_embeddings e
   USING review_master_index m, reviews_preprocessed p
   WHERE e.review_id = m.review_id AND p.review_id = m.review_id
     AND m.processing_status = 'SKIPPED' AND m.error_message = 'skip:non_korean'
     AND e.created_at < p.updated_at;
   ```

3. Move the rows back to `CLEANED`. Reset `retry_count` as well: the row is
   analyzed again under new rules, and failures from before the skip should not
   push it into the dead letters early.

   ```sql
   UPDATE review_master_index
   SET processing_status = 'CLEANED', error_message = NULL, retry_count = 0
   WHERE processing_status = 'SKIPPED' AND error_message = 'skip:non_korean';
   ```

4. For each affected date, run `gold` and department assignment. Without
   `--target-date`, `gold` also sweeps every other `CLEANED` and retryable
   `FAILED` row in the table, each a paid embedding and LLM call. Department
   assignment runs the paid LLM assigner too; use the DAG's batch size of 10 so
   an interrupted run keeps the batches it already paid for.

   ```bash
   PYTHONPATH=. uv run python -m src.pipeline.cli --steps gold,dept_assign \
     --target-date YYYY-MM-DD --batch-size 10
   ```

5. Re-aggregate the affected range with an explicit `retention_days`. Do not use
   the CLI `aggregate` step for this: both its `--target-date` and range paths use
   the default `retention_days=14`. After writing, every aggregation drops the
   `srv_daily_review_list` partitions older than the cutoff, affected or not
   (`src/gold/aggregator.py:272-296`). Pick a value that reaches the oldest
   partition you intend to keep, not just the oldest affected date:
   `N = (today - oldest partition date to keep).days`. The next scheduled run
   uses the default of 14 again, so a re-created partition older than 14 days
   lasts only until then; the `fact_*` tables are not partitioned and keep the
   re-aggregated rows.

   ```bash
   PYTHONPATH=. uv run python -c "
   from datetime import date
   from src.gold.aggregator import GoldAggregator
   GoldAggregator().run_range(date(YYYY, M, D), date(YYYY, M, D), retention_days=N)
   "
   ```

6. Validate each affected date:

   ```bash
   PYTHONPATH=. uv run python -m src.pipeline.cli --steps post_aggregate_validate --target-date YYYY-MM-DD
   ```

## Cleanse Failure Handling

The Bronze-to-Silver cleanse pipeline marks a review whose text is empty or
whitespace only as `SKIPPED` with `error_message = "skip:empty"` (the
`src/gold/skip.py` convention) and leaves `retry_count` unchanged. That is not a
failure. Its Silver row is still written, with `model_input_text = ''`,
`display_text = ''`, `silver_version` set and `refined_text` NULL, so the review
has a Silver row like every other one. Before the Silver redesign (S1) such a
review stayed `RAW`. Like the `CLEANED` promotion, the change applies only to
`RAW` rows and to `FAILED` rows whose `error_message` starts with
`Cleanse failed:`.

Before it writes anything, the cleanse step (`run_cleanse` and
`scripts/cleanse_reviews.py`) checks that the database is at Alembic revision
`20261215_0004` or later; otherwise it stops with an error naming
`alembic upgrade head` (runbook: `docs/silver-dual-text-runbook.md`).

Before it writes any app group, the cleanse step looks up the `review_id` of
every Bronze row of the date in `review_master_index`, in one query. Since
revision `20261215_0004`, `reviews_preprocessed.review_id` references
`review_master_index`, so a row whose `review_id` is not there (an orphan) cannot
be written, and it is not dropped silently either. An app group holding an
orphan is not written at all: no Silver Parquet, no `reviews_preprocessed` row,
and its loaded reviews keep their status. Every other app group is written as
usual. The step then fails with a `LookupError` naming up to 20 orphan rows
across all apps (`app_id`, `platform_review_id`, `review_id`, then "and N
more"), so in the DAG `gold_analyze` and the tasks after it do not run for that
date.

The likely cause is a load batch that failed. The crawler uploads the day's
Bronze object and registers it as a `PENDING` `ingestion_batch` before anything
is loaded (`BaseCrawler.save_daily_batch`). When loading a batch raises,
`BatchLoader.load_pending_batches` records it as `FAILED`, or `DEAD_LETTER` once
`max_retries` is reached (`BatchLoader._mark_batch_failed`), and moves on
without raising, so the load step (`run_load`, `scripts/load_reviews.py`) still
reports success while that batch's reviews have no `review_master_index` row.
To recover, load that batch (the load step retries `FAILED` batches below
`max_retries`; a `DEAD_LETTER` one needs the data owner), or quarantine it so its
Bronze object is no longer in that date's partition, and then rerun the cleanse
for that date. The rerun writes the groups written the first time again with the
same rows.

If cleansing a specific review row raises an exception, the pipeline records the
failure in `review_master_index` and continues with the remaining rows:

- `processing_status = FAILED`
- `error_message = "Cleanse failed: <ExceptionType>: <message>"`
- `retry_count = retry_count + 1`

Silver write failures and bulk DB status update failures are app/date-level I/O
failures. They are still raised to the caller because they are not safely
attributable to one review row.

## Step-Level Failures

This project does not currently add a generic `pipeline_failures` or
`pipeline_step_failures` table.

That choice is intentional for issue #7:

- `ingestion_batch` already covers batch-level load failures.
- `review_master_index` covers review-level downstream failures.
- `review_llm_analysis_logs` covers LLM call audit failures.
- Adding a generic failure table now would duplicate existing sources of truth.

If Airflow/job-level failure analysis needs DB-backed history later, create a
separate issue for a job-level execution table. That table should not replace
the existing batch and review failure state tables.
