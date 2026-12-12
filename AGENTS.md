<!-- Generated: 2026-08-10T08:45:46Z | Updated: 2026-12-12T00:00:00Z -->

# reai-data

## Purpose
Korean financial-app review ETL and NLP analytics pipeline. It crawls App Store / Play Store
reviews for 61 banking apps, lands them as Bronze Parquet in OCI Object Storage, cleanses them to Silver,
enriches them in the Gold layer (embeddings → ABSA → actionability/LLM summary), and aggregates
into PostgreSQL fact tables plus a denormalized serving mart consumed by a dashboard backend.
The medallion flow is orchestrated either by the Airflow DAG in `dags/` or by the step CLI
(`src/pipeline/cli.py`, `scripts/run_pipeline.py`). Storage is hybrid: bulk review text lives in
Parquet, while state, index, and analytics tables live in PostgreSQL (pgvector).

## Key Files

| File | Description |
|------|-------------|
| `pyproject.toml` | Project metadata and dependencies; requires Python >= 3.12, dev group is `pytest`; `[tool.uv] constraint-dependencies` keeps transitive `urllib3` and `certifi` at or above their advisory fixes (#141) |
| `uv.lock` | Locked dependency graph; install with `uv sync` (CI installs with `uv sync --frozen`, and a separate job runs `uv lock --check`) |
| `.python-version` | Pins the interpreter to 3.12 |
| `alembic.ini` | Alembic config (`script_location = alembic`, `prepend_sys_path = .`, UTC) |
| `docker-compose.yml` | Local infra: PostgreSQL `pgvector/pgvector:pg17` only (object storage is the OCI dev bucket, `docs/oci-object-storage.md`); ports and env setup are in `docs/local-development.md` |
| `docker-compose.test.yml` | Test infra: `test-postgres` on `${TEST_POSTGRES_PORT:-5433}`/testdb only; object storage tests use the OCI dev bucket (`TEST_OCI_BUCKET`) |
| `Dockerfile` | Production image (#148): the Airflow image (`AIRFLOW_IMAGE` ARG) plus a JRE for konlpy and the project venv at `/opt/reai-data/.venv`, built with `uv sync --locked` from `uv.lock` by the uv of the `UV_IMAGE` ARG, called by its mount path because the base image's own uv comes first on `PATH`; sets `PROJECT_ROOT`, `PYTHON_BIN`, `JAVA_HOME` and puts the DAG in Airflow's DAG folder. Build, checks and sizes: `docs/production-image.md` |
| `.dockerignore` | The image's build context as an allowlist: only what the `Dockerfile` copies, never `.env`, `.git`, `.venv`, `tests/`, `docs/`, `data/` or `logs/`, and no `.env*` (`.envrc` too), `*.pem`, `*.key` or `*credential*` anywhere, which no run-time module or config file may be named like (`tests/unit/test_production_image.py`). Untracked files in a re-included folder still get in, so build from a clean export of the commit (`docs/production-image.md`) |
| `.env.example` | The environment variables production code reads (Python outside `tests/`, `docker-compose.yml`, `${VAR}` placeholders in `config/*.yml`), most of them commented out with their default. Variables only tests read are in `tests/AGENTS.md`; the few given only in the shell are in `NOT_IN_TEMPLATE` of `tests/unit/test_env_templates.py`, which checks all three |
| `.env.local.example` | Minimal local-stack env matching `docker-compose.yml` |
| `reai.vuerd.json` | ERD source (vuerd format) for the physical schema |
| `.gitignore` | Ignores `.env`, `data/`, `logs/` among others, and blanket-ignores `*.md` and `*.sql` (see below); re-includes `scripts/lib/`, which the packaging rule `lib/` would drop, and the Markdown in `work/`, `mockup/` and `KB/` |
| `.gitattributes` | Keeps the init-dir `.cmd` wrappers (`scripts/*.cmd`, `tests/run.cmd`) CRLF in every checkout |

## Subdirectories

| Directory | Purpose |
|-----------|---------|
| `src/` | All application code: crawlers, processing, gold analytics, loaders, models, pipeline (see `src/AGENTS.md`) |
| `scripts/` | Thin CLI entrypoints invoked by Airflow and by humans, plus the banker init-dir service scripts, whose `command=` is still empty (see `scripts/AGENTS.md`) |
| `dags/` | Airflow DAG definition for the daily ETL run (see `dags/AGENTS.md`) |
| `tests/` | pytest suite in `unit/` (no service) and `integration/` (real test PostgreSQL), run per suite by `./tests/run.sh` (see `tests/AGENTS.md`) |
| `sql/` | Immutable schema snapshots and seed reference data (see `sql/AGENTS.md`) |
| `alembic/` | Versioned schema migrations on top of the schema v4 baseline (see `alembic/AGENTS.md`) |
| `config/` | YAML runtime config, app-id lists, and NLP dictionaries (see `config/AGENTS.md`) |
| `docs/` | Contracts, runbooks, policies, and plan/spec history (see `docs/AGENTS.md`) |
| `.github/` | GitHub Actions CI (see `.github/AGENTS.md`) |
| `work/` | Files the user hands to a coding agent (banker init-dir); never secrets. Content only, so no `AGENTS.md`; see `work/README.md` |
| `mockup/` | Mockup files (banker init-dir). Content only, so no `AGENTS.md`; see `mockup/README.md` |
| `KB/` | Secondary knowledge base for what the user should know outside the OMC/OMX wikis (banker init-dir), indexed in `KB/README.md`. Content only, so no `AGENTS.md` |

## For AI Agents

### Working In This Directory
- Run everything from the repo root with `PYTHONPATH=.` and `uv run` — `src.*` imports assume the
  root is on `sys.path` (`scripts/*.py` insert it themselves, the Airflow DAG exports it).
- `sql/schema_v4.sql` is the **immutable** Alembic baseline. Schema changes go into a new Alembic
  revision under `alembic/versions/`, never into the baseline file. See `docs/schema-management.md`,
  which also defines the one exception (re-freezing the baseline under a new base revision id, before
  the production database exists; done once in #178).
- `pyproject.toml` declares `readme = "README.md"`, but no `README.md` exists at the root; packaging
  commands that resolve the readme will fail until one is added.
- `.gitignore` blanket-ignores `*.md` and `*.sql`. Only `README.md`, `AGENTS.md`, and the SQL file
  names it lists are negated; the other tracked `.md`/`.sql` files stay tracked only because ignore
  rules never apply to a file that is already tracked. A new doc, plan, spec, seed file, or
  revision `.sql` is therefore left out of `git add .` without warning — add it with `git add -f`
  (or add a negation) and confirm with `git status` before committing. The same holds for a new
  ADR in `docs/adr/`; Markdown under `work/`, `mockup/` and `KB/` is negated and needs no `-f`.
- Never read or write `.env`; use `.env.example` / `.env.local.example` as the source of truth for
  which variables exist. Code that reads a new variable documents it in the same change, or
  `tests/unit/test_env_templates.py` fails: in `.env.example`; in the table of `tests/AGENTS.md`
  when only tests read it; or, when it is given only in the shell, in that test's `NOT_IN_TEMPLATE`
  with the reason. Name the variable with a literal or a string constant of the same file (a module
  or class constant, or a dict of them), not a value from YAML or another module; a read the scan
  cannot resolve needs a `DYNAMIC_READS` entry naming its function.
- Object storage is OCI Object Storage through `src/utils/oci_storage_client.py`, authenticated by
  the VM's instance principal (no keys). That principal reaches the production bucket too, so never
  point `OCI_BUCKET` or `TEST_OCI_BUCKET` at it; use the dev bucket. Buckets, policy, tests and the
  smoke check: `docs/oci-object-storage.md`.
- `OPENAI_API_KEY` is needed by the Gold analyze step (embedding generation fails without it,
  `src/gold/embedding_generator.py:155-158`; the action-analysis LLM summary is skipped) and by the
  `llm` department assigner (`src/gold/dept_assigner.py:611-614`). Crawl, load, cleanse, and
  aggregate do not use it. Which model those two LLM calls use is `llm.roles` in
  `config/crawler_config.yml`, not code (see `src/gold/AGENTS.md`).

### Testing Requirements
The suite tests against real PostgreSQL — SQLite substitutes and mocked databases are not accepted
(see `tests/conftest.py`). Start the Docker test database and run pytest as `tests/AGENTS.md`
(Testing Requirements) describes; that file holds the one canonical command, and the other
`AGENTS.md` files only name the modules to pass to it. Tests are split by what they need:
`tests/unit/` runs with no service, and `tests/integration/` needs the test database and, for its
object storage tests, the OCI dev bucket named by `TEST_OCI_BUCKET` (without it those tests skip
with the reason). The guard in `tests/unit/conftest.py` stops a unit run that collects a test using
a service; `./tests/run.sh` runs both suites from `tests/tests.conf` and prints one line per suite.

Markers registered by `pytest_configure` in `tests/conftest.py`: `slow`, `integration`,
`requires_db`.
CI (`.github/workflows/bootstrap-db.yml`) runs only the bootstrap-focused subset
(`tests/unit/test_ci_workflows.py tests/unit/test_bootstrap_db.py
tests/integration/test_bootstrap_db_integration.py tests/unit/test_local_dev_setup.py
tests/unit/test_alembic_config.py`) and, in a separate DB-free job, the AGENTS.md guard
(`tests/unit/test_agents_docs.py`) and the environment-template guard
(`tests/unit/test_env_templates.py`); a third DB-free job checks the lock and dependency advisories (no
pytest), and a fourth collects all of `tests/unit` so that guard covers every unit module.

### Common Patterns
- Every component takes `config_path: str = "config/crawler_config.yml"` and builds its own
  `DatabaseConnector`; pass a config path explicitly in tests.
- Logging is always `from src.utils.logger import get_logger; logger = get_logger(__name__)`.
- Review identity uses UUID v7 (`uuid6.uuid7`) so IDs sort by creation time.
- Pipeline steps return the `RunResult` dataclass (`src/pipeline/steps.py:19`); failures are values,
  not exceptions, and `run_steps` stops at the first non-success step.
- Review lifecycle is tracked by `review_master_index.processing_status`:
  `RAW → CLEANED → ANALYZED`, with `FAILED` + `retry_count < 3` eligible for retry. `SKIPPED`
  is terminal: Gold could not analyze the review, or the cleanse step found its text empty
  (`skip:empty`; reason in `error_message`, see `docs/pipeline-failure-policy.md`), so it is never
  retried and never reaches the marts.

## Dependencies

### Internal
Root config and compose files are consumed by `src/`, `scripts/`, `dags/`, and `tests/`; the layer
boundary is documented in `docs/backend-datamart-contract.md`.

### External
`sqlalchemy` + `psycopg2-binary` + `pgvector` (PostgreSQL), `alembic` (migrations), `oci`
(OCI Object Storage, instance principal), `pyarrow` + `pandas` (Parquet), `pydantic` (schema validation), `openai`
(embeddings/LLM), `konlpy` + `flashtext` + `emoji` (Korean text processing),
`requests` (crawling; the Play reviews client is in-house, `src/crawlers/playstore_reviews.py`),
`kiwipiepy` (Kiwi nouns for the Silver redesign, `src/processing/morph.py`; its model package
`kiwipiepy-model` is an 87.9 MB sdist that every fresh `uv sync` downloads and builds),
`uuid6`, `pyyaml`, `python-dotenv`.

### Keeping These Files True

- These files are maintained by hand. No generator lives in this repository, and the facts in
  them were corrected against the code by review, so treat any tool-regenerated version as a
  proposal and review it as a diff. The Generated header and the MANUAL marker are kept for format
  compatibility; the guard below requires the marker to stay the last line, so put a new fact in
  the section it belongs to rather than below the marker.
- `Updated:` in the header is bumped whenever a file's content changes, formatting-only
  edits included. `Generated:` records first authorship and stays fixed.
- `tests/unit/test_agents_docs.py` is the guard: it asserts the `.gitignore` negation still
  wins (and stays out of agent-tool dot-directories such as `.claude/`), the header is present and the MANUAL marker appears once as the last line, each
  parent link points at the nearest `AGENTS.md` above it, every `path:line` citation
  resolves to a file and every line number in it (ranges and lists included) is inside
  that file, every name in a table's first column exists, and every directory with
  tracked files has guidance (root dot-directories other than `.github/` are outside that
  rule, since their AGENTS.md stays ignored). CI runs it on every pull request in the
  "Check AGENTS.md guidance" job, so a code change that strands a citation, renames a file a
  Key Files table names, or adds an undocumented directory fails there. It cannot tell that a still-valid line number now points at
  different code, so a citation edited by hand still deserves a look.
- `tests/fixtures/`, `docs/adr/`, `work/`, `mockup/` and `KB/` deliberately have no file of their
  own: they hold data or documents, not code. Their parent's Subdirectories table describes them,
  and `DIRS_WITHOUT_GUIDANCE` in that test records the exemption.
- The `프로젝트 폴더 (banker init-dir)` block just above the MANUAL marker is written by
  banker init-dir (`init-dir apply`), which rewrites it from the folders on disk; put notes
  outside it. A first `apply` appends the block after the MANUAL marker, which the guard
  rejects; move it above the marker once, and later runs update it where it is. A fresh clone
  has no `logs/` (ignored), so `init-dir status` reports the block as stale there until
  `init-dir apply` creates `logs/`; the block itself does not change.

<!-- USER:OMX:POLICY:START -->
<!-- banker:init-dir:start -->
## 프로젝트 폴더 (banker init-dir)

이 프로젝트의 관리 폴더와 목적. 해당하는 파일은 그 폴더에 둔다. 이 블록은 init-dir 이 다시 쓴다(직접 고치지 않음).

- `logs/`: 서비스 로그. 표준 출력은 `<이름>.out.log`, 표준 오류는 `<이름>.err.log` 로 나눠 저장. 100MB 마다 로테이션, 스트림마다 현재 파일 포함 최대 7개
- `scripts/`: 서비스 관리 스크립트. `./scripts/start.sh`, `./scripts/stop.sh`, `./scripts/status.sh`, `./scripts/restart.sh` 로 실행(Windows 는 같은 이름의 `.cmd`). 실행할 명령은 `scripts/service.conf` 의 `command=`
- `work/`: 사용자와 상호작용하는 작업공간. 사용자가 코딩 에이전트에게 전달할 파일을 여기에 둠. 비밀값 금지
- `mockup/`: 목업 파일을 관리하는 공간
- `tests/`: 단위 시험(`tests/unit/`)과 통합 시험(`tests/integration/`) 스크립트. `./tests/run.sh`(Windows `tests\run.cmd`)가 스위트마다 한 줄로 결과를 간결하게 출력. 스위트 명령은 `tests/tests.conf`
- `docs/`: 문서를 관리하는 영역. evidence와 ADR도 포함하여 보관한다.
- `KB/`: knowledge base. OMC 나 OMX 위키 밖에서 사용자가 알고 있어야 할 내용을 보관하는 2차 위키. 색인은 `KB/README.md`
<!-- banker:init-dir:end -->
<!-- USER:OMX:POLICY:END -->

<!-- MANUAL: hand-maintained; keep this marker as the last line and add notes to their section (root AGENTS.md) -->
