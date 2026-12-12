<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# .github/workflows

## Purpose
GitHub Actions definitions. The single workflow proves that a database can be built two ways — from
an empty schema through Alembic, and through the local bootstrap script — and that both end at the
same Alembic head. A DB-free job in it also checks that `uv.lock` matches `pyproject.toml` and gates
dependency advisories.

## Key Files

| File | Description |
|------|-------------|
| `bootstrap-db.yml` | Job `bootstrap-db` on `pull_request`, `push: main`, and `workflow_dispatch`. Runs a `pgvector/pgvector:pg17` service (SHA-pinned) on 5432 with `command: postgres -c cluster_name=reai-test` (the reset marker bootstrap and the test fixtures require, #113), Python 3.12 + `uv sync --frozen`, then: single-head check → drop/recreate `public` + `alembic upgrade head` → `alembic current --check-heads` → `scripts/bootstrap_db.py` → head check again → focused pytest subset. A second job, `agents-docs` ("Check AGENTS.md guidance"), runs `tests/unit/test_agents_docs.py` and then `tests/unit/test_env_templates.py` with no database. A third job, `dependencies` ("Check dependency lock and advisories"), runs `uv lock --check`, then pip-audit 2.10.1 (OSV) on the exported lock with pip-audit's own environment held to releases at least 7 days old, then the advisory policy step; it needs no database and runs no `uv sync`. The audit covers the project dependencies and the dev group as they install on Linux; the export has no extras or other dependency groups, so a new one needs its own export flag. The Windows-only `colorama` and `tzdata` are not audited. A fourth job, `unit-placement` ("Check unit test placement"), collects all of `tests/unit` with no service, which runs the guard in `tests/unit/conftest.py` over every unit module, then runs that guard's tests `tests/unit/test_unit_service_guard.py` |

## Subdirectories
None.

## For AI Agents

### Working In This Directory
- `permissions: contents: read` and SHA-pinned third-party actions are deliberate supply-chain
  choices; keep both when editing or adding a workflow.
- The single-head assertion is shell-based (`alembic heads | wc -l` must equal 1). Adding a
  migration branch will fail CI here first.
- Both `DATABASE_URL` and `TEST_DATABASE_URL` point at the same CI service database, and the
  workflow drops the `public` schema — never point these at anything shared.
- CI runs only the bootstrap-focused tests (`tests/unit/test_ci_workflows.py`,
  `tests/unit/test_bootstrap_db.py`, `tests/integration/test_bootstrap_db_integration.py`,
  `tests/unit/test_local_dev_setup.py`, `tests/unit/test_alembic_config.py`) in `bootstrap-db`, and
  the DB-free AGENTS.md and environment-template guards (`tests/unit/test_agents_docs.py`,
  `tests/unit/test_env_templates.py`) in their own `agents-docs` job. The
  `unit-placement` job only collects `tests/unit` (and runs `tests/unit/test_unit_service_guard.py`);
  it executes no other unit test. The Gold/mart suites are not covered here; run them locally against
  the Docker test stack.
- `tests/unit/test_ci_workflows.py` asserts the contents of this file — update the test in the same
  change. It also runs the committed advisory policy step against crafted pip-audit reports.
- The `dependencies` job's failure policy (#144):
  1. **Lock.** `uv lock --check` fails (exit 1) when `uv.lock` disagrees with `pyproject.toml`: a
     dependency or floor, or a `[tool.uv] constraint-dependencies` entry (recorded as
     `[manifest] constraints` in the lock). It also fails (exit 1 or 2) on a hand edit that leaves
     the lock inconsistent or unparseable. Fix with `uv lock` and commit the lock. The other jobs
     keep `uv sync --frozen` and install the lock this job checked.
  2. **Blocking.** The job fails on an advisory in any package not in `KNOWN_AFFECTED` (the policy
     step's env). That includes an advisory published upstream, which turns unrelated PRs and
     `main` red until the package is bumped. Adding a name instead is an exception, made only in its
     own reviewed change that links an issue.
  3. **Expiry.** It fails when a listed package has no advisories left or has left the lock. Remove
     the name in the change that cleared it. If it cleared upstream (an advisory withdrawn or
     re-scoped), remove it in its own one-line PR; a package with a single advisory can clear this
     way.
  4. **No report.** It fails when pip-audit writes no report (OSV unreachable, a crash). Re-run the
     job; never make it pass. Exception: if the log says "there is no version of pip-audit==X", the
     pin is newer than the 7-day cooldown and a re-run cannot help; pin a release at least 7 days
     old. The policy step also fails a report that lists no dependencies (an empty export, which
     pip-audit passes) or a skipped one (`skip_reason`, which the scan's `--strict` normally stops
     first), and reads each entry's `vulns` strictly; fix the export or the scan, not the step.
  5. **Listed packages.** Their advisories appear only in the job summary; for per-advisory,
     severity-rated alerts use the repository's Dependabot alerts (a repository setting, not a
     `dependabot.yml`; on, and covering these packages in `uv.lock`, when the gate was added). The
     list started as the 19 packages that had advisories when the gate was added (#144); #145
     cleared them by dropping unused dependencies and bumping the rest, so it is now
     `KNOWN_AFFECTED: ""`. Keep the step and the key while it is empty: the scan step passes
     whenever it writes a report, so this step is what fails on advisories. A name leaves only when
     its package is clear (bumped past its advisories) or the dependency is dropped; a package with
     an advisory that lists no fixed version cannot leave by a bump alone. The step matches
     package names only; listing single advisory IDs instead would take its own reviewed change,
     with an issue, to the step, its tests and rules 2-3.

### Testing Requirements
```bash
PYTHONPATH=. uv run pytest tests/unit/test_ci_workflows.py -q
```

### Common Patterns
`"on":` is quoted to avoid the YAML boolean pitfall; every step is named; heredoc Python
(`uv run python - <<'PY'`, or plain `python - <<'PY'` in the `dependencies` job, which installs no
environment) is used for inline DB setup and the advisory policy instead of an extra script file.

## Dependencies

### Internal
`scripts/bootstrap_db.py`, `alembic/`, `pyproject.toml` + `uv.lock`, the five test modules it runs.

### External
`actions/checkout`, `actions/setup-python`, `astral-sh/setup-uv`, the `pgvector/pgvector:pg17`
service image, `pip-audit` (run by `uvx` from PyPI, version-pinned) and the OSV API.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
