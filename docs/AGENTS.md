<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# docs

## Purpose
Human- and agent-facing documentation for contracts, runbooks, and policy. These files are not
decorative: five are asserted by tests (listed under Working In This Directory), so they are part
of the delivery contract.

## Key Files

| File | Description |
|------|-------------|
| `backend-datamart-contract.md` | Physical table contract for the four backend-facing Gold tables; the authoritative interface for dashboard consumers |
| `airflow-continuous-load-readiness.md` | Defines DAG success as task success **plus** the `post_aggregate_validate` DB check, and the severity policy behind it, including the per-store crawl tasks (app-level warnings vs store failures, `load_reviews` `all_done`, the `crawl_watcher` leaf) |
| `backend-datamart-serving-readiness.md` | Runbook for the manual release proof of mart serving readiness |
| `local-development.md` | Local stack setup: docker compose, `.env.local.example`, bootstrap, minimum ETL flow, verification queries |
| `schema-management.md` | Alembic baseline strategy (base `20261212_0000`, moving a database from the old chain), per-revision runbooks, migration workflow, reference-data ownership, pre-merge checklist |
| `pipeline-failure-policy.md` | Where failures are recorded per stage in schema v4 (batch DLQ vs review-level FAILED), `SKIPPED` reviews (Gold's and cleanse's `skip:empty`), and how the cleanse step handles empty text, an unmigrated database and Bronze rows missing from `review_master_index` |
| `oci-object-storage.md` | OCI Object Storage: `OCIStorageClient` and its settings, instance-principal authentication, the dev and production buckets and their policy, the security boundary, the `oci_dev_storage` tests and the manual smoke check. Public repository: no OCID or namespace |
| `production-image.md` | The production image (`Dockerfile`, #148): what it contains, the environment it sets, what the Compose stack (#151) supplies at run time, how to build and check it, measured sizes |
| `silver-dual-text-runbook.md` | Rollout of revision `20261215_0004` and the Silver dual text: what changes, the read-only pre-check (upgrade only when its duplicate, null and orphan counts are all 0), W1 `alembic upgrade head` then W2 `scripts/backfill_silver_text.py`, a later `SILVER_VERSION` bump, rollback. The cleanse step's revision error points here |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `evidence/` | Release evidence artifacts for readiness claims (see `evidence/AGENTS.md`) |
| `superpowers/` | Implementation plans and design specs from agent-driven work (see `superpowers/AGENTS.md`) |
| `adr/` | Architecture decision records for this repository (none yet). Documents only, so no `AGENTS.md`; a new `.md` there needs `git add -f` (see the root `AGENTS.md`) |

## For AI Agents

### Working In This Directory
- These docs are asserted by tests; edit their headings, phrases, and stated guarantees only
  alongside the corresponding code and test change:
  - `airflow-continuous-load-readiness.md` — `tests/unit/test_airflow_readiness_docs.py`
  - `backend-datamart-serving-readiness.md` — `tests/unit/test_backend_datamart_serving_readiness.py`
  - `backend-datamart-contract.md` — `tests/unit/test_backend_datamart_contract.py` (heading markers)
  - `schema-management.md` — `tests/unit/test_alembic_config.py` (exact sentences)
  - `local-development.md` — `tests/unit/test_local_dev_setup.py` and `tests/unit/test_bootstrap_db.py`
    (phrases and their order)
- When behavior changes, update the owning doc in the same change: schema → `schema-management.md`,
  DAG contract → `airflow-continuous-load-readiness.md`, mart columns →
  `backend-datamart-contract.md`, failure handling → `pipeline-failure-policy.md`, object storage →
  `oci-object-storage.md`, production image → `production-image.md`.
- Docs here are written in English, except `airflow-continuous-load-readiness.md`, which is mixed
  Korean/English; commands are always shown rooted at the repo with
  `PYTHONPATH=. uv run …`.
- Evidence documents record real runs. Do not fabricate or pre-fill row counts, timestamps, or
  crawl results.

### Testing Requirements
```bash
PYTHONPATH=. uv run pytest tests/unit/test_airflow_readiness_docs.py tests/unit/test_alembic_config.py \
  tests/unit/test_local_dev_setup.py -q
PYTHONPATH=. uv run pytest tests/unit/test_bootstrap_db.py tests/unit/test_backend_datamart_contract.py \
  tests/unit/test_backend_datamart_serving_readiness.py -q
PYTHONPATH=. uv run pytest tests/integration/test_bootstrap_db_integration.py \
  tests/integration/test_backend_datamart_contract_integration.py \
  tests/integration/test_backend_datamart_serving_readiness_integration.py -q
```
The last command needs the Docker test database; start and connect it as described in
`tests/AGENTS.md` (Testing Requirements).

### Common Patterns
Each doc opens with an H1 title, then a "Contract boundary" or "Purpose"-style section that states
scope before details. Commands are fenced bash blocks; SQL evidence shapes are fenced sql blocks.

## Dependencies

### Internal
Describes `src/pipeline/post_aggregate_validation.py`, `src/gold/aggregator.py`,
`src/bootstrap_db.py`, `alembic/`, `dags/financial_review_pipeline.py`, `src/utils/oci_storage_client.py`,
and the compose files.

### External
None (Markdown only).

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
