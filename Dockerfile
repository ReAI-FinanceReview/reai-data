# Production image of the reai-data pipeline (issue #148): the official Airflow image with the
# project in a virtualenv of its own. Build and checks: docs/production-image.md.
#
# The two images are pinned by these ARGs. The python3.X suffix of AIRFLOW_IMAGE must match
# .python-version; tests/unit/test_production_image.py checks the pins and the build context. The
# JRE is not pinned: it is the base image's Debian default (docs/production-image.md).
ARG AIRFLOW_IMAGE=apache/airflow:3.4.1-python3.12
ARG UV_IMAGE=ghcr.io/astral-sh/uv:0.13.14

# uv is only bind-mounted into the RUN that builds the venv, so no layer of this image holds it.
FROM ${UV_IMAGE} AS uv

FROM ${AIRFLOW_IMAGE}

# The base image's own interpreter (the base of Airflow's venv in /home/airflow/.local). The
# project venv is built on it, so Airflow and the project run the same Python 3.12.
ARG PROJECT_PYTHON=/usr/python/bin/python3.12
# Where the pinned uv is mounted for the venv build: outside PATH, see below.
ARG UV_BIN=/opt/uv/uv

USER root

# konlpy's Okt runs on the JVM through JPype; without one ABSA silently drops to dictionary
# matching. default-jre-headless is Debian's default JRE (openjdk-21 on trixie) and owns the
# /usr/lib/jvm/default-java link, which is the same path on every architecture.
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless \
    && apt-get autoremove -yqq --purge \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

# dags/financial_review_pipeline.py builds every task command from these two.
ENV PROJECT_ROOT=/opt/reai-data
ENV PYTHON_BIN=${PROJECT_ROOT}/.venv/bin/python

# Dependencies only, from the committed lock: the project is not an installable package (tasks
# run with PYTHONPATH=.), and --locked fails the build when uv.lock no longer matches
# pyproject.toml. The pinned uv is mounted outside PATH and called by that path: the base image
# ships its own uv in /home/airflow/.local/bin, which comes first on PATH, so a bare `uv` would
# run that one instead. VIRTUAL_ENV, which points at Airflow's venv, is unset so that uv never
# looks at it. UV_NO_CACHE puts the downloads in a temporary folder, and the tmpfs on /tmp keeps
# that folder and uv's lock files out of the layer.
COPY pyproject.toml uv.lock ${PROJECT_ROOT}/
RUN --mount=from=uv,source=/uv,target=${UV_BIN} \
    --mount=type=tmpfs,target=/tmp \
    cd "${PROJECT_ROOT}" \
    && env -u VIRTUAL_ENV \
        UV_PYTHON="${PROJECT_PYTHON}" \
        UV_PYTHON_DOWNLOADS=never \
        UV_COMPILE_BYTECODE=1 \
        UV_LINK_MODE=copy \
        UV_NO_CACHE=1 \
        "${UV_BIN}" sync --locked --no-dev --no-install-project

# Run-time code only. .dockerignore keeps everything else, and any .env, out of the context.
COPY alembic.ini ${PROJECT_ROOT}/
COPY alembic/ ${PROJECT_ROOT}/alembic/
COPY config/ ${PROJECT_ROOT}/config/
COPY scripts/ ${PROJECT_ROOT}/scripts/
COPY src/ ${PROJECT_ROOT}/src/
# The DAG goes to Airflow's DAG folder, so the DAG and the scripts it calls ship as one image.
COPY dags/ ${AIRFLOW_HOME}/dags/

# The code is root-owned, so the airflow user cannot write __pycache__ next to it; compile it here
# so that tasks do not compile the imported modules again on every run.
RUN "${PYTHON_BIN}" -m compileall -q "${PROJECT_ROOT}/src" "${PROJECT_ROOT}/scripts" "${PROJECT_ROOT}/alembic"

# Tasks run from PROJECT_ROOT and write under it: the logger's logs/ (config/logging_config.yml)
# and the crawler's output folders in data/ (output.base_directory in config/crawler_config.yml).
# Everything else stays root-owned. Group 0 with group write, as the Airflow image does for its
# own writable folders, so an arbitrary UID in group 0 can write too.
RUN install -d -o "${AIRFLOW_UID}" -g 0 -m 775 "${PROJECT_ROOT}/logs" "${PROJECT_ROOT}/data"

USER ${AIRFLOW_UID}
