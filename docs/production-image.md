# Production image

## Purpose

`Dockerfile` builds the image the production Airflow 3 stack runs (issue #148): the official
Airflow image with this pipeline in a virtualenv of its own. Airflow keeps its own Python
environment untouched; the DAG's `BashOperator` tasks run the project's interpreter through
`PYTHON_BIN`. This document covers what the image holds, how to build it and how to check it.
The Compose stack that runs it is issue #151; registry pushes and CI image builds are not part of
this repository yet.

## What the image contains

| Part | Where | Notes |
|------|-------|-------|
| Airflow | the base image, `AIRFLOW_IMAGE` (`apache/airflow:<version>-python3.12`) | Its own venv in `/home/airflow/.local` (the image's default `python`), user `airflow` (UID 50000, group 0) |
| JRE for konlpy `Okt` | Debian's `default-jre-headless` (openjdk-21 on the base image's Debian 13) | `JAVA_HOME=/usr/lib/jvm/default-java`, the same link on every architecture. Not version-pinned: it is whatever the base image's Debian repositories hold at build time (see Size for the version a build installed). Without a JVM, ABSA drops to dictionary matching with only a log warning (`src/AGENTS.md`) |
| Project venv | `/opt/reai-data/.venv` | `uv sync --locked --no-dev --no-install-project` from the committed `uv.lock` (a lock that no longer matches `pyproject.toml` fails the build), by the uv of `UV_IMAGE`, on the base image's own Python 3.12 (`PROJECT_PYTHON`), bytecode compiled. Dependencies only: the project is not a package, and tasks run with `PYTHONPATH=.` |
| Run-time code | `/opt/reai-data`: `src/`, `scripts/`, `config/`, `alembic/`, `alembic.ini` | Root-owned, so `src/`, `scripts/` and `alembic/` are compiled to bytecode at build time (the airflow user cannot write `__pycache__` there). `alembic/` is there so migrations can run from the image against the database given at run time. `sql/` (only the local bootstrap reads it), `tests/` and `docs/` are not |
| The DAG | `${AIRFLOW_HOME}/dags/financial_review_pipeline.py` | Copied into Airflow's DAG folder, so a DAG and the scripts it calls always come from one image |
| Writable folders | `/opt/reai-data/logs`, `/opt/reai-data/data` | Owned by `airflow`, group 0, group-writable. Tasks `cd $PROJECT_ROOT`; the logger writes `logs/crawler/info.log` and `logs/error/error.log` there (`config/logging_config.yml`), and the crawler creates its output folders under `data/` (`output.base_directory` in `config/crawler_config.yml`) |

The pinned uv is bind-mounted at `UV_BIN` (`/opt/uv/uv`) only into the step that builds the
venv, so no layer of this image adds it (the built image has no `/opt/uv`), and that step calls it
by this path. The base image ships its own uv
for Airflow in `/home/airflow/.local/bin`, which comes first on `PATH`, so a bare `uv` would run
that one and the `UV_IMAGE` pin would have no effect; `.venv/pyvenv.cfg` records the uv that
built the venv (see Checking an image).

The build context is an allowlist (`.dockerignore`): only the paths above are re-included, so
`.env`, `.git`, `.venv`, `tests/`, `docs/`, `data/` and `logs/` never reach the builder, and
nothing reads `.env` at build time. A re-included folder still brings any untracked file inside
it, except `.env*` (`.envrc` included), `*.pem`, `*.key` and `*credential*`, which are excluded
everywhere; no run-time module or config file may carry such a name, or it would vanish from the
image (`tests/unit/test_production_image.py` checks). Build from a clean export of the commit, as
Building shows.

### Environment the image sets

| Variable | Value | Read by |
|----------|-------|---------|
| `PROJECT_ROOT` | `/opt/reai-data` | `dags/financial_review_pipeline.py`: every task starts with `cd $PROJECT_ROOT` |
| `PYTHON_BIN` | `/opt/reai-data/.venv/bin/python` | the same DAG: every task runs this interpreter |
| `JAVA_HOME` | `/usr/lib/jvm/default-java` | JPype, which konlpy's `Okt` uses to find the JVM |

All three are entries of `.env.example`; `tests/unit/test_production_image.py` fails when the
Dockerfile sets a variable that is not.

### What the Compose stack supplies at run time

The image holds no secret and no deployment setting. The Compose stack (#151) gives them when it
starts a container:

- `DATABASE_URL`: the production PostgreSQL.
- `OPENAI_API_KEY`: the Gold analyze step and the `llm` department assigner.
- `OCI_BUCKET`: the production bucket. Authentication is the VM's instance principal, so there are
  no key files to mount (`docs/oci-object-storage.md`).
- Any other entry of `.env.example` whose default does not fit, for example
  `DEPT_PRODUCTION_ASSIGNER`.

If the stack mounts volumes on `logs/` or `data/`, they must stay writable by UID 50000 or
group 0. It should not mount a folder over `${AIRFLOW_HOME}/dags`, which would hide the DAG the
image ships.

### The DAG

The DAG uses the Airflow 3 API (#147) and parses on the image's Airflow 3.4.1 with no import error
and no warning. Its schedule is an explicit `CronDataIntervalTimetable`, so the stack does not
need `AIRFLOW__SCHEDULER__CREATE_CRON_DATA_INTERVALS`. A manual run must set its logical date
(the CLI's `-l`, or the UI form's field, which starts at the current time); see `dags/AGENTS.md`.

## Building

The images are pinned through ARGs of the Dockerfile: `AIRFLOW_IMAGE`, `UV_IMAGE` and
`PROJECT_PYTHON` (the base image's interpreter). The `pythonX.Y` suffix of `AIRFLOW_IMAGE` must
match `.python-version`. The JRE is the exception: `apt-get` installs the current
`default-jre-headless` of the base image's Debian release, so two builds of the same commit can
differ in the JRE's patch version.

Build on the arm64 VM from a clean export of the commit, so that untracked and uncommitted files
stay out of the image:

```bash
context=$(mktemp -d)
git -C "$(git rev-parse --show-toplevel)" archive HEAD | tar -x -C "$context"
docker build -t reai-data:<tag> "$context"
rm -rf -- "$context"
```

`git archive` run in a subfolder exports only that subfolder, so the command names the repository
root. The export is a copy of the sources; the last line removes it.

Do not pipe the archive straight into `docker build -t reai-data:<tag> -`: Docker does not apply
`.dockerignore` to a tar context read from stdin (seen with Docker 29.6, where the `AGENTS.md`
files and the init-dir service scripts reached the image that way). `docker build -t
reai-data:<tag> .` from the repository root applies `.dockerignore` but sends the working tree, so
an untracked file in `src/`, `scripts/`, `config/`, `alembic/` or `dags/` reaches the image unless
`.dockerignore` excludes it.

To move a pin, pass it once with `--build-arg` to try it, then change the ARG default in the same
change as any fix it needs. The base image is a multi-architecture image, so the same command
builds for amd64 on an amd64 host.

## Checking an image

Run every check with `--network none`, and never give these containers a database URL, OCI
settings, an OpenAI key or a mounted `.env`: nothing here may reach a service.

```bash
# the venv was built by the pinned uv: prints `uv = ` and the UV_IMAGE version
docker run --rm --network none reai-data:<tag> bash -c "grep '^uv = ' \$PROJECT_ROOT/.venv/pyvenv.cfg"

# konlpy Okt runs on the JVM
docker run --rm --network none reai-data:<tag> bash -c \
  'cd $PROJECT_ROOT && PYTHONPATH=. $PYTHON_BIN -c "from konlpy.tag import Okt; print(Okt().morphs(\"앱이 자꾸 튕겨요\"))"'

# the step CLI and the scripts that parse arguments
docker run --rm --network none reai-data:<tag> bash -c \
  'cd $PROJECT_ROOT && PYTHONPATH=. $PYTHON_BIN -m src.pipeline.cli --help'
docker run --rm --network none reai-data:<tag> bash -c \
  'cd $PROJECT_ROOT && for s in run_pipeline assign_dept backfill_app_version bootstrap_db check_play_contract cleanse_reviews crawl_reviews eval_assignment llm_smoke; do PYTHONPATH=. $PYTHON_BIN scripts/$s.py --help >/dev/null && echo "ok $s"; done'

# the shipped DAG parses: prints `No data found` and exits 0, or lists the import errors and
# exits 1 (the metadata DB is the image's own SQLite file, gone with --rm)
docker run --rm --network none reai-data:<tag> bash -c \
  'airflow db migrate >/dev/null && airflow dags reserialize >/dev/null && airflow dags list-import-errors'

# Airflow works and its environment stays apart from the project's
docker run --rm --network none reai-data:<tag> bash -c \
  'airflow version; python -c "import konlpy" 2>/dev/null && echo "konlpy leaked into Airflow" || echo "Airflow env has no konlpy"; $PYTHON_BIN -c "import sys, konlpy; print(sys.version)"'
```

Do not run `scripts/load_reviews.py`, `scripts/extract_features.py`,
`scripts/generate_embeddings.py` or `scripts/preprocess_reviews.py` with `--help`: they have no
argument parser, so `load_reviews.py` starts the load step, and the other three read their first
argument as a limit. To check that they import, load them by path under a name other than
`__main__`.

`Okt().morphs(...)` printing a token list proves the JVM works. The ABSA analyzer's own path is
`GoldABSAAnalyzer._init_okt()`; on a working image it returns an `Okt` instance and logs neither
`konlpy not available` nor `Okt init failed`.

## Size

Measured on 2026-12-12 on the arm64 VM, `AIRFLOW_IMAGE=apache/airflow:3.4.1-python3.12`,
`UV_IMAGE=ghcr.io/astral-sh/uv:0.13.14` (`.venv/pyvenv.cfg`: `uv = 0.13.14`), with
`openjdk-21-jre-headless 21.0.13.1+2-1~deb13u1` and `default-jre-headless 2:1.21-76+deb13u0+dhi0`
installed by that build (MB = 10^6 bytes, as Docker prints them):

| Image | Disk usage (`docker image ls`) | Content size (compressed) | Unpacked layers |
|-------|-------------------------------|---------------------------|-----------------|
| `apache/airflow:3.4.1-python3.12`, linux/arm64 | 3.41 GB | 679 MB | 2,732.7 MB |
| this image | 4.87 GB | 944 MB | 3,922.3 MB |

The project adds 1,189.6 MB unpacked (`docker history`): the JRE layer 211.0 MB, the venv layer
976.5 MB, the code and the lock 1.3 MB, the code's bytecode 0.8 MB. Of the venv, the `oci` SDK is
441 MB and compiled bytecode 290 MB (apparent sizes). Bytecode is kept: the venv is root-owned,
so without it every task would compile the imported modules again.

The ML dependencies that made the old development venv about 5 GB were removed in #145
(PR #158). Measured from the wheel sizes in `uv.lock` for linux/aarch64 and CPython 3.12, the
run-time dependency set went from 113 packages and 3,037.8 MB of wheels before #145 to 59 packages
and 159.7 MB now (the lock lists 118, then 50, now 65 external packages: the move to the OCI SDK,
#149 and #153, added 15 net).
