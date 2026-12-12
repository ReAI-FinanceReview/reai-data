<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# dags

## Purpose
Airflow DAG definitions. Holds the single daily production DAG that chains the pipeline stages
by shelling out to the repository's own scripts and step functions, so the DAG contains scheduling
and timeout policy only — never analytics logic.

## Key Files

| File | Description |
|------|-------------|
| `financial_review_pipeline.py` | DAG `financial_review_etl_pipeline` (Airflow 3 API): daily at 00:00 UTC on an explicit `CronDataIntervalTimetable`, `catchup=False`, 3 retries / 5 min, tags `finance, etl, reviews, nlp` |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- Task chain and timeouts: `crawl_appstore` (2h) and `crawl_playstore` (2h) → `load_reviews` (30m)
  → `cleanse_reviews` (1h) → `gold_analyze` (3h) → `dept_assign` (1h) → `gold_aggregate` (1h) →
  `post_aggregate_validate` (15m). Both crawl tasks also feed the leaf `crawl_watcher`.
- The crawl is one task per store (`scripts/crawl_reviews.py --store appstore|playstore`, issue
  #127), so each store fails and retries (3 × 5 min) on its own. A store's task fails when its
  crawler raises or reports a store-level failure (App Store: `appstore.max_consecutive_empty_feeds`
  apps read no review, counted in a row without the empty feeds of apps that have no stored review,
  or every requested app read none; Play: every app returned zero); one empty app is only a warning
  in the task log.
- `load_reviews` has `trigger_rule="all_done"`: it waits until both crawl tasks are finished,
  retries included, and runs even when one (or both) failed, loading whatever PENDING batches
  exist, including what a crawl stopped by the cutoff uploaded. A retry re-reads what the failed
  attempt uploaded (those reviews are not in `review_master_index` until `load_reviews`), so the
  day's Bronze partition can hold a review twice under different `review_id`s; that is safe because
  `BatchLoader` loads it once and `cleanse_reviews` keeps only the loaded copy
  (`ReviewCleaningPipeline.run`, see `src/processing/AGENTS.md`). `none_failed_min_one_success`
  would mark it `upstream_failed` as soon as one crawl failed, and `one_success` would start it
  before the other store's crawl and its retries are done.
- Airflow decides the DAG run state from the leaf tasks only, so with `all_done` a failed crawl
  followed by a successful `post_aggregate_validate` would leave the run green. `crawl_watcher`
  (the watcher pattern from the Airflow best-practices guide: `trigger_rule="one_failed"`,
  `retries=0`, `exit 1`) is a leaf downstream of both crawl tasks that fails when either crawl
  failed and is skipped otherwise, so the run stays failed while the other store's data still
  flows through. Checked with Airflow 3.4.1 `dag.test()` in the production image (#147), with stub
  commands and retries set to 0: the App Store crawl failing (or both crawls) gives `load_reviews`
  and the rest `success`, `crawl_watcher` `failed`, run `failed`; both crawls succeeding gives
  `crawl_watcher` `skipped`, run `success`; a failed `cleanse_reviews` gives every later task
  `upstream_failed`, run `failed`.
- `dept_assign` overrides the DAG-level 3 retries with `retries=1` (and `crawl_watcher` with
  `retries=0`, since retrying it changes nothing). The step
  keeps its own per-row `try_number` ceiling, so a fourth attempt would find zero eligible rows and
  exit successfully — a persistent failure would report green.
- All tasks are `BashOperator`s built from `PROJECT_ROOT` and `PYTHON_BIN` environment variables
  (defaults: the DAG file's parent-of-parent, and `${PROJECT_ROOT}/.venv/bin/python`). Keep paths
  derived from those variables — no absolute paths. The production image (`../Dockerfile`) sets
  both and copies this file into Airflow's DAG folder, where the default would be wrong, so the
  DAG relies on the variables there.
- The imports are Airflow 3's (#147): `DAG` and the timetable from `airflow.sdk`, `BashOperator`
  from the `standard` provider. `uvx ruff check --isolated --select AIR301,AIR302,AIR311,AIR312 dags/`
  is clean (ruff 0.17.7; ruff is not a project dependency).
- `gold_analyze` and `gold_aggregate` inline `python -c` calls into `src.pipeline.steps` and map
  `RunResult.status` to the exit code; `post_aggregate_validate` uses
  `python -m src.pipeline.cli --steps post_aggregate_validate --target-date {{ ds }}`.
- `schedule=CronDataIntervalTimetable("@daily", timezone="UTC")` is deliberate. Airflow 3 reads a
  bare `"@daily"` as `CronTriggerTimetable` (`[scheduler] create_cron_data_intervals` defaults to
  `False`), whose `{{ ds }}` is the day the run starts. On Airflow 2 a scheduled run's `ds` was
  the previous UTC day, the start of the interval that just closed, and the date-scoped tasks were
  written for that value: the cleanse reads it as a Bronze partition date (the crawler writes the
  partition of its own UTC run day), Gold analysis and department assignment as a
  `review_created_at` day. To keep the value, the DAG passes the interval timetable as an instance,
  which that setting does not change. The run at 2026-12-13 00:00 UTC
  gets `ds` 2026-12-12; a bare `"@daily"` would give 2026-12-13 (checked on Airflow 3.4.1 through
  the serialized DAG's timetable). A move of the reporting day to KST belongs to the Silver/Gold
  redesign (#171), not to this file.
- `{{ ds }}` exists only when the run has a `logical_date`. A manual run without one
  (`airflow dags trigger` without `-l`, the UI form with its logical date cleared, or the REST API
  with `"logical_date": null`; leaving the field out is a 422) gets `logical_date=None`. Its crawls
  and `load_reviews` still run for real, `cleanse_reviews` fails to render
  (`jinja2.exceptions.UndefinedError: 'ds' is undefined`) and the later tasks end
  `upstream_failed`. The UI's Trigger form fills the logical date with the current time, which
  gives `ds` today, so set it to `<D>T00:00:00+00:00` yourself.
- A manual run is only for a closed UTC day D (before today) that has no run, for example one the
  scheduler skipped: `airflow dags trigger financial_review_etl_pipeline -l <D>T00:00:00+00:00`
  gives `ds` D. A run on the logical date of a day that is still open takes that day's place: the
  scheduler finds it and skips its own run ("run already exists; skipping dagrun creation"), so
  the day is processed only up to the trigger time. A day that already has a run cannot get a
  second one with the same logical date (the trigger fails on the unique constraint
  `dag_run_dag_id_logical_date_key`); clear the failed tasks of that run instead.
- `gold_aggregate` intentionally aggregates a **single** logical date (`target_date='{{ ds }}'`).
  Range backfill (`run_aggregate(start_date=..., end_date=...)`) is a manual repair tool only —
  see `docs/superpowers/specs/2026-04-18-aggregate-range-backfill-design.md`.
- DAG success requires the DB validation task, not just task exit codes; the contract is in
  `docs/airflow-continuous-load-readiness.md`.
- The file carries `# pyright: reportMissingImports=false` because `airflow` is not a project
  dependency in `pyproject.toml`; it resolves only in the Airflow environment.

### Testing Requirements
`tests/unit/test_airflow_dag_validation_wiring.py` and `tests/unit/test_airflow_readiness_docs.py` parse this
file as text and assert the wiring/documentation contract — they do not import Airflow. The
wiring test covers the two crawl tasks, `load_reviews`' trigger rule, the `crawl_watcher` leaf,
the Airflow 3 imports and the pinned interval timetable.
Run:

```bash
PYTHONPATH=. uv run pytest tests/unit/test_airflow_dag_validation_wiring.py tests/unit/test_airflow_readiness_docs.py -q
```

### Common Patterns
Jinja `{{ ds }}` supplies the logical date (the previous UTC day for a scheduled run, see above)
to every date-scoped task; each bash command starts with
`cd {PROJECT_ROOT} && PYTHONPATH=.`.

## Dependencies

### Internal
`scripts/crawl_reviews.py`, `scripts/load_reviews.py`, `scripts/cleanse_reviews.py`,
`src.pipeline.steps`, `src.pipeline.cli`.

### External
`apache-airflow` 3.2 or later (`airflow.sdk` exports `CronDataIntervalTimetable` from 3.2.0; the
image pins 3.4.1) and `apache-airflow-providers-standard`, both in the production image's Airflow
environment, not in `pyproject.toml`.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
