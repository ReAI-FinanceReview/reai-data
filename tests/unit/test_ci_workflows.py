import json
import os
import subprocess
import sys
from pathlib import Path

import yaml

from src.utils.reset_guard import TEST_CLUSTER_NAME


ROOT = Path(__file__).resolve().parents[2]


def load_bootstrap_workflow():
    workflow_path = ROOT / ".github" / "workflows" / "bootstrap-db.yml"
    assert workflow_path.exists(), "CI bootstrap workflow must exist"
    return yaml.safe_load(workflow_path.read_text())


def test_ci_bootstrap_workflow_runs_against_pgvector_postgres():
    workflow = load_bootstrap_workflow()

    job = workflow["jobs"]["bootstrap-db"]
    postgres = job["services"]["postgres"]

    assert "pull_request" in workflow["on"]
    assert "workflow_dispatch" in workflow["on"]
    assert workflow["on"]["push"]["branches"] == ["main"]
    assert (
        postgres["image"]
        == "pgvector/pgvector:pg17@sha256:494dff7e67e7bc2c826b94c331364978d145ebb86fd338154138b084223b7f67"
    )
    assert postgres["ports"] == ["5432:5432"]
    assert postgres["env"] == {
        "POSTGRES_DB": "reai",
        "POSTGRES_USER": "reai",
        "POSTGRES_PASSWORD": "reai",
        "POSTGRES_INITDB_ARGS": "-E UTF8 --locale=C",
    }
    assert "pg_isready -U reai -d reai" in postgres["options"]
    # bootstrap and the test fixtures in this job drop the public schema only on a marked server (#113).
    assert postgres["command"] == f"postgres -c cluster_name={TEST_CLUSTER_NAME}"


def test_ci_bootstrap_workflow_documents_reproducible_commands():
    workflow = load_bootstrap_workflow()

    job = workflow["jobs"]["bootstrap-db"]
    checkout_step = next(step for step in job["steps"] if step["name"] == "Check out repository")
    python_step = next(step for step in job["steps"] if step["name"] == "Set up Python")
    uv_step = next(step for step in job["steps"] if step["name"] == "Set up uv")
    run_commands = "\n".join(
        step["run"]
        for step in job["steps"]
        if "run" in step
    )

    assert checkout_step["uses"] == "actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd"
    assert python_step["uses"] == "actions/setup-python@a309ff8b426b58ec0e2a45f0f869d46889d02405"
    assert uv_step["uses"] == "astral-sh/setup-uv@08807647e7069bb48b6ef5acd8ec9567f424441b"
    assert (
        "PYTHONPATH=. uv run python scripts/bootstrap_db.py "
        "--database-url postgresql+psycopg2://reai:reai@localhost:5432/reai"
    ) in run_commands
    assert (
        "PYTHONPATH=. uv run pytest "
        "tests/unit/test_ci_workflows.py tests/unit/test_bootstrap_db.py "
        "tests/integration/test_bootstrap_db_integration.py tests/unit/test_local_dev_setup.py"
    ) in run_commands
    assert "PYTHONPATH=. uv run alembic heads" in run_commands
    assert "wc -l" in run_commands
    assert "PYTHONPATH=. uv run alembic upgrade head" in run_commands
    assert "PYTHONPATH=. uv run alembic current --check-heads" in run_commands
    assert (
        "PYTHONPATH=. uv run pytest "
        "tests/unit/test_ci_workflows.py tests/unit/test_bootstrap_db.py "
        "tests/integration/test_bootstrap_db_integration.py "
        "tests/unit/test_local_dev_setup.py tests/unit/test_alembic_config.py"
    ) in run_commands
    assert "tests/unit/test_agents_docs.py" not in run_commands


def test_ci_runs_the_agents_docs_guard_without_a_database():
    # The AGENTS.md guard needs no database; outside CI nothing would run it on the
    # code changes that make the guidance stale. Its own job keeps a failure named
    # for the guidance and independent of the Postgres service.
    job = load_bootstrap_workflow()["jobs"]["agents-docs"]
    uses = {step["name"]: step.get("uses") for step in job["steps"]}
    run_commands = "\n".join(step["run"] for step in job["steps"] if "run" in step)

    assert "services" not in job
    assert uses["Check out repository"] == "actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd"
    assert uses["Set up Python"] == "actions/setup-python@a309ff8b426b58ec0e2a45f0f869d46889d02405"
    assert uses["Set up uv"] == "astral-sh/setup-uv@08807647e7069bb48b6ef5acd8ec9567f424441b"
    assert "uv sync --frozen" in run_commands
    assert "PYTHONPATH=. uv run pytest tests/unit/test_agents_docs.py" in run_commands


def test_ci_runs_the_env_template_guard_without_a_database():
    # Like the AGENTS.md guard, the environment-template guard reads files only, and the code
    # change that adds an undocumented variable is exactly the one nobody runs it for locally.
    job = load_bootstrap_workflow()["jobs"]["agents-docs"]
    run_commands = "\n".join(step["run"] for step in job["steps"] if "run" in step)

    assert "services" not in job
    assert "PYTHONPATH=. uv run pytest tests/unit/test_env_templates.py" in run_commands


def test_ci_checks_unit_test_placement_without_a_service():
    # Collecting tests/unit runs the guard in tests/unit/conftest.py over every unit module; the
    # bootstrap job runs only a few of them. The guard's own tests also catch a renamed service
    # fixture. Neither opens a connection, so the job has no service and no database URL.
    job = load_bootstrap_workflow()["jobs"]["unit-placement"]
    uses = {step["name"]: step.get("uses") for step in job["steps"]}
    run_commands = "\n".join(step["run"] for step in job["steps"] if "run" in step)

    assert "services" not in job
    assert "env" not in job
    assert uses["Check out repository"] == "actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd"
    assert uses["Set up Python"] == "actions/setup-python@a309ff8b426b58ec0e2a45f0f869d46889d02405"
    assert uses["Set up uv"] == "astral-sh/setup-uv@08807647e7069bb48b6ef5acd8ec9567f424441b"
    assert "uv sync --frozen" in run_commands
    assert "PYTHONPATH=. uv run pytest --collect-only -q tests/unit" in run_commands
    assert "PYTHONPATH=. uv run pytest tests/unit/test_unit_service_guard.py" in run_commands


def _dependencies_step(name):
    job = load_bootstrap_workflow()["jobs"]["dependencies"]
    return next(step for step in job["steps"] if step["name"] == name)


def test_ci_checks_the_lock_and_advisories_without_a_database():
    # Neither check needs a database or an installed environment; its own job keeps a
    # failure named for the lock or the advisory and independent of the Postgres service.
    workflow = load_bootstrap_workflow()
    job = workflow["jobs"]["dependencies"]
    steps = {step["name"]: step for step in job["steps"]}
    run_commands = "\n".join(step["run"] for step in job["steps"] if "run" in step)

    assert workflow["on"]["pull_request"] is None  # no branch or path filter: every PR runs it
    assert "services" not in job and "if" not in job and "env" not in job
    assert "UV_EXCLUDE_NEWER" not in (workflow.get("env") or {})
    assert all("if" not in step and "continue-on-error" not in step for step in job["steps"])
    assert steps["Check out repository"]["uses"] == "actions/checkout@de0fac2e4500dabe0009e67214ff5f5447ce83dd"
    assert steps["Set up Python"]["uses"] == "actions/setup-python@a309ff8b426b58ec0e2a45f0f869d46889d02405"
    assert steps["Set up uv"]["uses"] == "astral-sh/setup-uv@08807647e7069bb48b6ef5acd8ec9567f424441b"
    assert steps["Set up uv"]["with"] == {"enable-cache": False}
    assert [step["name"] for step in job["steps"]][3:] == [
        "Check uv.lock matches pyproject.toml",
        "Export locked requirements",
        "Scan locked requirements for advisories",
        "Apply advisory policy",
    ]
    assert steps["Check uv.lock matches pyproject.toml"]["run"] == "uv lock --check"
    assert (
        "uv export --frozen --no-hashes --no-emit-project --no-header --no-annotate "
        '--format requirements.txt -o "$RUNNER_TEMP/requirements.txt"'
    ) in run_commands
    scan = steps["Scan locked requirements for advisories"]
    assert "uvx pip-audit==2.10.1" in scan["run"]
    assert "--no-deps --disable-pip --strict -s osv -f json" in scan["run"]
    assert scan["run"].endswith('|| test -s "$RUNNER_TEMP/pip-audit.json"')
    assert scan["env"] == {"UV_EXCLUDE_NEWER": "7 days"}
    assert [name for name, step in steps.items() if "UV_EXCLUDE_NEWER" in (step.get("env") or {})] == [scan["name"]]
    assert "uv sync" not in run_commands and "|| true" not in run_commands
    known = steps["Apply advisory policy"]["env"]["KNOWN_AFFECTED"].split()
    assert known == sorted(set(known))


def _run_advisory_policy(tmp_path, vulns=None, known=None, extra=()):
    # Runs the committed policy step under bash -e, as GitHub does, against a report shaped
    # like pip-audit's JSON. No report is written when vulns is None; extra entries are
    # appended to its dependencies as given. known replaces the workflow's list, so the rules
    # are tested apart from whatever it holds.
    step = _dependencies_step("Apply advisory policy")
    if vulns is not None:
        dependencies = [
            {
                "name": name,
                "version": "1.0",
                "vulns": [{"id": vuln_id, "fix_versions": [], "aliases": [], "description": ""} for vuln_id in ids],
            }
            for name, ids in vulns.items()
        ] + list(extra)
        (tmp_path / "pip-audit.json").write_text(json.dumps({"dependencies": dependencies, "fixes": []}))
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    (bin_dir / "python").symlink_to(sys.executable)
    summary = tmp_path / "summary.md"
    env = {
        "PATH": f"{bin_dir}{os.pathsep}{os.defpath}",
        "RUNNER_TEMP": str(tmp_path),
        "GITHUB_STEP_SUMMARY": str(summary),
        **step["env"],
    }
    if known is not None:
        env["KNOWN_AFFECTED"] = " ".join(known)
    result = subprocess.run(["bash", "-e", "-c", step["run"]], env=env, capture_output=True, text=True)
    return result, summary.read_text() if summary.exists() else ""


def _known_affected():
    # Names come from the workflow, so adding or removing one needs no test change.
    return _dependencies_step("Apply advisory policy")["env"]["KNOWN_AFFECTED"].split()


# Stand-in list for the rule tests; the workflow's own list is empty since #145.
_LISTED = ("listed-a", "listed-b")


def _main_shaped_report(known):
    # pip-audit lists most advisories twice; clean-package stands for a package with none.
    report = {name: ["PYSEC-2026-1", "PYSEC-2026-1"] for name in known}
    report["clean-package"] = []
    return report


def test_advisory_policy_passes_when_only_known_packages_have_advisories(tmp_path):
    known = _known_affected()
    result, summary = _run_advisory_policy(tmp_path, _main_shaped_report(known))

    assert result.returncode == 0, result.stdout + result.stderr
    assert summary.count("| known |") == len(known)
    assert "**blocking**" not in summary


def test_advisory_policy_passes_a_clean_report_with_an_empty_list(tmp_path):
    # The gate since #145: the step stays, KNOWN_AFFECTED is empty, and any advisory blocks.
    result, summary = _run_advisory_policy(tmp_path, {"clean-package": []}, known=())

    assert result.returncode == 0, result.stdout + result.stderr
    assert "0 advisories in 0 packages; blocking: none; no advisories left: none" in summary


def test_advisory_policy_fails_on_an_advisory_outside_the_known_list(tmp_path):
    report = {**_main_shaped_report(_LISTED), "clean-package": ["GHSA-new"]}
    result, summary = _run_advisory_policy(tmp_path, report, _LISTED)

    assert result.returncode == 1
    assert "| clean-package | 1.0 | GHSA-new | **blocking** |" in summary
    assert "::error::clean-package 1.0 has advisories and is not in KNOWN_AFFECTED" in result.stdout


def test_advisory_policy_reports_new_advisories_in_known_packages(tmp_path):
    name = _LISTED[0]
    report = _main_shaped_report(_LISTED)
    report[name] = report[name] + ["GHSA-new"]
    result, summary = _run_advisory_policy(tmp_path, report, _LISTED)

    assert result.returncode == 0
    assert f"| {name} | 1.0 | GHSA-new, PYSEC-2026-1 | known |" in summary
    assert f"| {_LISTED[1]} | 1.0 | PYSEC-2026-1 | known |" in summary


def test_advisory_policy_fails_when_a_known_package_is_clear(tmp_path):
    name = _LISTED[-1]
    result, summary = _run_advisory_policy(tmp_path, {**_main_shaped_report(_LISTED), name: []}, _LISTED)

    assert result.returncode == 1
    assert f"no advisories left: {name}" in summary
    assert f"::error::{name} is in KNOWN_AFFECTED but has no advisories left" in result.stdout


def test_advisory_policy_fails_on_a_report_with_no_dependencies(tmp_path):
    # An empty export audits nothing and pip-audit still exits 0; with an empty list the
    # advisory rules alone would pass it.
    result, summary = _run_advisory_policy(tmp_path, {}, known=())

    assert result.returncode == 1
    assert "::error::the pip-audit report lists no dependencies" in result.stdout
    assert summary == ""


def test_advisory_policy_fails_on_a_skipped_dependency(tmp_path):
    # pip-audit writes a skipped dependency as name + skip_reason, with no vulns. The scan's
    # --strict stops before such a report is written; this step does not rely on it.
    skipped = {"name": "skipped-package", "skip_reason": "could not be resolved"}
    result, summary = _run_advisory_policy(tmp_path, {"clean-package": []}, known=(), extra=[skipped])

    assert result.returncode == 1
    assert "::error::pip-audit skipped skipped-package: could not be resolved" in result.stdout
    assert summary == ""


def test_advisory_policy_fails_on_an_entry_without_vulns(tmp_path):
    # vulns is read strictly: an entry that is neither audited nor skipped is not taken as clean.
    result, _ = _run_advisory_policy(tmp_path, {"clean-package": []}, known=(), extra=[{"name": "odd", "version": "1.0"}])

    assert result.returncode == 1
    assert "KeyError: 'vulns'" in result.stderr


def test_advisory_policy_fails_without_a_report(tmp_path):
    result, _ = _run_advisory_policy(tmp_path)

    assert result.returncode == 1
    assert "pip-audit.json" in result.stderr
