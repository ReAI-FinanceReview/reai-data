<!-- Parent: ../AGENTS.md -->
<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# tests

## Purpose
pytest suite covering every pipeline stage, split by what a test needs: `unit/` runs with no
service at all, `integration/` needs the test PostgreSQL database (and the object storage tests the
OCI dev bucket).
Tests that use the database fixtures run against a **real PostgreSQL** database — there is no
SQLite fallback, and the schema is initialized from `sql/schema_v4.sql` so pgvector, enums,
partitions, and constraints are all exercised. Many unit tests do replace collaborators with
`MagicMock` (DB sessions in `unit/test_gold_orchestrator.py`, the storage client in
`unit/test_cleanse.py`, `unit/test_cli_parsing.py` and `integration/test_cleanse_integration.py`), so a passing mock-based test says nothing
about the real database. The storage client itself is tested only against the OCI dev bucket. The `mock_appstore_api` HTTP stub fixture in
`conftest.py` is unused.

## Key Files

| File | Description |
|------|-------------|
| `conftest.py` | Shared by both folders. Infrastructure: session-scoped engine/schema, function-scoped rollback session, temp Parquet dirs, sample review payloads, pre-populated DB states, API stubs, marker registration, a real local App Store RSS HTTP server (`appstore_rss_server`), a real local Play batchexecute server (`play_reviews_server`, answering in the shape captured from the live store, with `play_review_item` for synthetic review arrays and `PlayAnswer` for queued failures), for the `app_version` backfill a config pointed at both (`backfill_config`) and committed seed rows (`backfill_db`). For the Play contract check: `play_contract_config` (a `PlayContractConfig` pointed at the Play server, whose `set_check` changes `playstore.contract_check` and `write` saves any other change). For the LLM calls (S0): `openai_api_server`, an `OpenAIResponsesServer` on 127.0.0.1 that answers `POST /v1/responses`, records each request body in `requests`, answers queued `push(status, body)` replies first and otherwise replays `fixtures/llm_openai_responses_summary.json` (`default`); `error_body()` builds the API's error envelope. `PlayReviewsServer` records each request's monotonic `time`. For transport failures a well-formed server cannot produce: `raw_answer_server` (a `RawAnswerServer` on 127.0.0.1 that answers every request with the raw bytes in `answer`, synthetic data only). For no-leak assertions on logs: `play_logs` (caplog at DEBUG). For the crawl step: `crawl_config` (a `CrawlConfig` pointed at both servers with per-store app-id files that start empty, the test database, Parquet writes off). For object storage: `oci_dev_storage` (an `OCIDevStorage` on the OCI dev bucket named by `TEST_OCI_BUCKET`, under a `reai-test-<uuid>/` prefix of the test's own that it empties afterwards; `object_names()` / `keys()` list that prefix through the plain SDK client; skipped when `TEST_OCI_BUCKET` is unset, failed when it is set but unusable or names a bucket whose versioning is not `Disabled`) |
| `run.sh` / `run.cmd` / `run.mjs` | Suite runner made by banker init-dir: runs each `<suite>=<command>` line of `tests.conf` through the shell from the repo root and prints one line per suite (`PASS unit (1.2s)`, `FAIL integration (0.3s, 종료 1)`), with the last 20 output lines of a failed suite; `./tests/run.sh unit` runs one suite. Exit 0 all passed, 1 a suite failed, 2 no settings, 3 no Node 18+. Each suite has a 600 s limit (`timeout=` in `tests.conf` or `TESTS_TIMEOUT_SECONDS`) |
| `tests.conf` | The suites: `unit` runs `tests/unit`, `integration` runs `tests/integration`, each as `uv run python -m pytest -q <folder>` |
| `README.md` | The runner's usage, from the init-dir template (Korean) |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `unit/` | Tests that need no service: no database, no object storage, no live store (see `unit/AGENTS.md`) |
| `integration/` | Tests that need the test database, some also the OCI dev bucket (see `integration/AGENTS.md`) |
| `fixtures/` | Checked-in sample inputs: `dept_labels.sample.csv` for the assignment evaluator, and `llm_openai_responses_summary.json`, the Responses API body `openai_api_server` replays, with `llm_openai_responses_summary.note.txt` as its source note (JSON holds no comments). That JSON is a **live capture** of one gpt-6-luna summary response, written by the user-run `scripts/llm_smoke.py --save-fixture` (S0-4); the note's STATUS line records its date and returned model, and the note says how to re-capture it. Data-only, flat (the exemption does not cover subfolders), so it deliberately has no `AGENTS.md` of its own |

A test belongs in `integration/` when its fixture closure includes `test_db_url` (every database
fixture depends on it) or `oci_dev_storage`, or when it carries `@pytest.mark.integration` or
`@pytest.mark.requires_db`; every other test belongs in `unit/`. `unit/conftest.py` enforces this
for `unit/`: collecting a unit test that breaks the rule stops the run with pytest's usage error
(exit code 4) and names the test and the fixture or marker, and CI's `unit-placement` job collects
all of `tests/unit`. Renaming one of those fixtures or markers means updating `SERVICE_FIXTURES` /
`SERVICE_MARKERS` there; `unit/test_unit_service_guard.py` fails while a listed fixture is missing
from `conftest.py`. A module whose tests fall on both sides is split into
`unit/test_<module>.py` and `integration/test_<module>_integration.py`, and each half's docstring
names the other. Within a folder the modules stay flat: one `test_<module>.py` per source module.

## For AI Agents

### Working In This Directory
- `conftest.py` stays here so both folders share its fixtures. Modules that need its helpers
  import them as `from tests.conftest import ...`, which works because `PYTHONPATH=.` (or
  `python -m`, as in the `tests.conf` commands) puts the repo root on the path.
- There is no `__init__.py`, so pytest imports test modules by basename and two modules with the
  same file name in different folders stop collection with `import file mismatch`. That is why
  the integration half of a split module carries the `_integration` suffix; keep names unique.
- A test module finds the repo root as `Path(__file__).resolve().parents[2]` (`parents[1]` is
  `tests/`).
- `test_db_url` in `tests/conftest.py` uses `TEST_DATABASE_URL` when it is set; otherwise it
  connects to the `docker-compose.test.yml` database on `localhost:${TEST_POSTGRES_PORT:-5433}`.
  The schema fixture runs `DROP SCHEMA public CASCADE` — **never** point it at a production database.
- The image must be `pgvector/pgvector:pg17` (or equivalent); `schema_v4.sql` requires the `vector`
  extension.
- `test_db_session` is function-scoped and rolls back, so tests must not rely on committed state
  from a previous test; use `db_with_apps`, `db_with_failed_reviews`, `db_with_pending_batches`, or
  `db_with_failed_batches` to seed.
- Do not introduce database mocks or in-memory substitutes to make a test pass — the suite's value
  is that it runs against the real schema.
- `backfill_db` commits its rows (the backfill opens its own connection) and deletes them
  afterwards. It points the backfill at the test database by setting `DATABASE_URL`, and fails up
  front if any `app_reviews` row without `app_version` is already there, because the backfill
  would fetch that app too and count it.
- `crawl_config` and `backfill_config` point the App Store RSS URL and the Play reviews URL at the
  local servers, and `play_contract_config` the Play reviews URL, so no test reaches a live store;
  keep it that way in any new config fixture. The live Play contract check is a script
  (`scripts/check_play_contract.py`), not a test, so `pytest` never sends it to the store.
  `crawl_config` leaves both app-id files empty, so a store a test does not fill raises before any
  request.
- No test reaches the live OpenAI API. A test that drives an LLM call points the client at
  `openai_api_server` itself (`OPENAI_BASE_URL` = its `base_url`, a dummy `OPENAI_API_KEY`, both via
  monkeypatch) and lives in `integration/`; the server is used only from there. Assert request
  shape on `requests` (the recorded JSON) and read expected values from the fixture JSON, not
  constants, so the tests keep passing when the fixture is re-captured. Paid live runs are the
  user's (`scripts/llm_smoke.py`, gated by `REAI_LIVE_LLM=1`).
- `oci_dev_storage` uses the bucket named by `TEST_OCI_BUCKET`, kept apart from the app's
  `OCI_BUCKET` so an app setting aimed at production never reaches a test, and authenticates with
  the VM's instance principal. Unset, the test skips with the reason (on other machines and in CI it
  always does). Set but unusable (no certificate from the metadata service, no access to the
  bucket), the test fails rather than skips. A bucket whose versioning is not `Disabled` (the
  production bucket is versioned; `Suspended` is refused too) fails the test before anything is
  written: the instance principal reaches every bucket the VM's policy allows, so this check is what
  keeps tests off production. Never set `TEST_OCI_BUCKET` to the production bucket. The fixture
  exports `OCI_BUCKET` and `OCI_OBJECT_PREFIX=reai-test-<uuid>/` for the code under test and deletes
  every object under that prefix afterwards; the dev bucket's lifecycle rule removes what a killed
  run leaves. Every other test runs with `OCI_BUCKET` and `OCI_OBJECT_PREFIX` set empty (the autouse
  `_no_app_object_storage` in `conftest.py`), so an app setting from `.env`, which `DatabaseConnector`
  loads, or from the shell never reaches a test. The metadata service (169.254.169.254) is out of reach inside the Claude Code sandbox,
  so run these tests outside it; a timeout there is not an authentication failure.
  `integration/oci_storage_smoke.py` is the manual smoke check, not a test (see
  `docs/oci-object-storage.md`).
- There is no `[tool.pytest.ini_options]` section in `pyproject.toml`; markers are registered in
  `pytest_configure` in `conftest.py`.

### Testing Requirements
This is the one canonical way to run the suite; other `AGENTS.md` files only name the modules to
pass to the same `pytest` command.

```bash
./tests/run.sh unit                   # no service needed (Windows: tests\run.cmd unit)
docker compose -f docker-compose.test.yml up -d test-postgres
export TEST_OCI_BUCKET=reai-dev       # optional: object storage tests, outside the Claude Code sandbox
./tests/run.sh                        # both suites, one line each
PYTHONPATH=. uv run pytest            # full suite as one pytest run
```
`./tests/run.sh` runs the commands in `tests.conf` (`uv run python -m pytest -q tests/unit`, then
the same for `tests/integration`; `python -m` puts the repo root on `sys.path`, so the lines need
no `PYTHONPATH=.` prefix and also run under `cmd.exe`), so a failed `integration` line next to a passing `unit`
line points at the environment (no test database, wrong port) rather than the code; the runner
prints the last 20 lines of the failed run. Leave `TEST_DATABASE_URL` unset for the Docker test
database. The compose port binding (`docker-compose.test.yml:13`) and the fallback URL in
`test_db_url` both read `TEST_POSTGRES_PORT` (default 5433), so if that port is taken, export
`TEST_POSTGRES_PORT` once for both commands rather than editing a URL. Set `TEST_DATABASE_URL` only
to target a different database; it takes precedence.

`tests/unit` touches no database and no object storage: it passes with `TEST_DATABASE_URL` pointed at
an unreachable address and `TEST_OCI_BUCKET` unset. Without `TEST_OCI_BUCKET` the object storage
tests in `tests/integration` skip with the reason. Without the test database, the tests in
`tests/integration` that need it error: `test_db_url` cannot read the server's reset marker, and a
skip there would make a session with no database look green. `integration/test_pipeline_integration.py`
skips unless `DATABASE_URL` is set, and then calls `run_preprocess` on that database rather
than the test one.

Markers: `slow`, `integration`, `requires_db`. The folder, not a marker, decides where a test runs;
`requires_db` is not applied to every test that uses the database fixtures, so use `tests/unit`
rather than `-m "not requires_db"` for a database-free run. Two tests in
`tests/integration/test_bootstrap_db_integration.py` (`test_required_seed_files_are_reexecution_safe` and
`test_bootstrap_explicit_database_url_controls_alembic_when_env_differs`) run `DROP SCHEMA public CASCADE` without
`test_db_schema`; like every test that uses the database, they reach the server only after `test_db_url`
has found `reai-test` on it.

### Test environment variables
Only tests and `docker-compose.test.yml` read these, so they are not in `.env.example`. Export them
in the shell rather than writing them into `.env`: Compose always loads `.env`, but a pytest run
sees it only once some code calls `load_dotenv`. `src/gold/action_analyzer.py` does so on import;
`src/gold/aggregator.py`, `src/gold/dept_assigner.py`, `src/gold/embedding_generator.py`,
`src/bootstrap_db.py` and `src/utils/db_connector.py` (every `DatabaseConnector()`) do so when
their code runs. So a value in `.env` moves the test stack in every run and reaches the tests only in some. Leave a variable unset for its default. An empty value is
not the default for the fixtures, although Compose's `${VAR:-default}` treats it as unset: an empty
`TEST_POSTGRES_PORT` gives the stack port 5433 and `test_db_url` an empty port.
`tests/unit/test_env_templates.py` fails when a test reads
a variable this table lacks, or when a row here is read by no test.

| Variable | Default | Read by |
|----------|---------|---------|
| TEST_DATABASE_URL | built from `TEST_POSTGRES_PORT`: `postgresql://testuser:testpass@localhost:5433/testdb` | `test_db_url` in `conftest.py`. It must name a database used only for tests: the session drops its `public` schema. `test_db_url` reads the server's `cluster_name` before it hands out the URL and stops unless it is `reai-test` (`docs/local-development.md`, "Database reset marker") |
| TEST_POSTGRES_PORT | 5433 | `docker-compose.test.yml` (host port of `test-postgres`) and the fallback URL in `test_db_url` |
| TEST_OCI_BUCKET | unset: the object storage tests skip with the reason (an empty value skips too) | `oci_dev_storage` in `conftest.py`. Name the OCI dev bucket, never the production one: the fixture fails on a bucket whose versioning is not `Disabled`. It authenticates with the VM's instance principal, so run these tests outside the Claude Code sandbox (`../docs/oci-object-storage.md`) |
| NO_PROXY | the process value | the local-server fixtures in `conftest.py` add `127.0.0.1` and `localhost` so their requests skip a proxy |
| TZ | the process value | `new_york_time` in `unit/test_play_contract_check.py` switches it and restores it |

### Common Patterns
- `@pytest.mark.requires_db` on anything touching PostgreSQL (not yet applied consistently; see
  Testing Requirements).
- Fixtures return live `Session` objects; assertions query through the ORM models in `src/models/`.
- Sample crawler payloads mirror the real upstream response shapes (App Store RSS entries, Play
  batchexecute review arrays and the dicts the Play client returns) so schema drift is caught at
  the boundary.

## Dependencies

### Internal
`src/models/`, `src/schemas/parquet/`, `sql/schema_v4.sql`, `docker-compose.test.yml`,
`config/dictionaries/`.

### External
`pytest`, `sqlalchemy`, `uuid6`, `pyarrow`, `oci` (`oci_dev_storage`). `mock_appstore_api` in `conftest.py` expects the
requests-mock plugin, which is not a dependency (see `src/crawlers/AGENTS.md`). The runner needs
Node 18 or newer.

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
