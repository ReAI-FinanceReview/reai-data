from pathlib import Path
import configparser
import hashlib
import re
import tomllib

from src.bootstrap_db import ALEMBIC_BASELINE_REVISION


ROOT = Path(__file__).resolve().parents[2]
VERSIONS = ROOT / "alembic" / "versions"
BASELINE_FILE_STEM = f"{ALEMBIC_BASELINE_REVISION}_schema_baseline"
# Storage the project no longer uses (#149 moved object storage to OCI). The baseline must not
# describe it (#178).
RETIRED_STORAGE = re.compile(r"\b(?:MinIO|S3|NAS)\b|s3://", re.IGNORECASE)
# The frozen baseline. An edit to it changes this digest; re-freezing it is allowed only under a new
# base revision id before the production database exists (docs/schema-management.md, "Future schema
# changes"), so a new digest always comes with a new id and shows up in review.
BASELINE_SQL_SHA256 = "114860d378ccaa52a69bc7ef1d918dfff157d3934a56f1b4e579ee2aa5dc0233"


def test_alembic_dependency_is_declared():
    pyproject = tomllib.loads((ROOT / "pyproject.toml").read_text())

    dependencies = pyproject["project"]["dependencies"]

    assert any(dependency.startswith("alembic") for dependency in dependencies)


def test_alembic_ini_points_to_local_script_directory():
    config = configparser.ConfigParser()
    alembic_ini = ROOT / "alembic.ini"
    read_files = config.read(alembic_ini)

    assert read_files == [str(alembic_ini)]
    assert config["alembic"]["script_location"] == "alembic"
    assert config["alembic"]["prepend_sys_path"] == "."
    assert config["alembic"]["path_separator"] == "os"
    assert "sqlalchemy.url" not in config["alembic"]


def test_alembic_env_disables_autogenerate_until_metadata_alignment():
    env_py = (ROOT / "alembic" / "env.py").read_text()
    schema_docs = (ROOT / "docs" / "schema-management.md").read_text()

    assert "from src.models import Base" not in env_py
    assert "target_metadata = None" in env_py
    assert "Autogenerate and `alembic check`" in schema_docs
    assert 'config.attributes.get("database_url")' in env_py


def test_baseline_revision_file_exists_and_is_the_only_base():
    from alembic.script import ScriptDirectory

    revision_path = VERSIONS / f"{BASELINE_FILE_STEM}.py"
    content = revision_path.read_text()

    assert f'revision = "{ALEMBIC_BASELINE_REVISION}"' in content
    assert "down_revision = None" in content
    assert f"{BASELINE_FILE_STEM}.sql" in content
    # The squash (#178) left one root: every later revision descends from the bootstrap baseline.
    assert ScriptDirectory(str(ROOT / "alembic")).get_bases() == [ALEMBIC_BASELINE_REVISION]


def test_baseline_sql_snapshot_matches_schema_v4():
    baseline_sql = VERSIONS / f"{BASELINE_FILE_STEM}.sql"
    schema_v4 = ROOT / "sql" / "schema_v4.sql"

    assert baseline_sql.read_text() == schema_v4.read_text()


def test_baseline_sql_is_frozen():
    digest = hashlib.sha256((VERSIONS / f"{BASELINE_FILE_STEM}.sql").read_bytes()).hexdigest()

    assert digest == BASELINE_SQL_SHA256


def test_baseline_names_no_retired_storage():
    for path in (VERSIONS / f"{BASELINE_FILE_STEM}.sql", VERSIONS / f"{BASELINE_FILE_STEM}.py"):
        found = [
            f"{number}: {line.strip()}"
            for number, line in enumerate(path.read_text().splitlines(), start=1)
            if RETIRED_STORAGE.search(line)
        ]
        assert found == [], f"{path.name} still names retired storage: {found}"


def test_schema_management_docs_define_migration_workflow_and_seed_ownership():
    content = (ROOT / "docs" / "schema-management.md").read_text()

    assert "sql/schema_v4.sql is the immutable Alembic baseline snapshot" in content
    assert f"uv run alembic stamp --purge {ALEMBIC_BASELINE_REVISION}" in content
    assert "uv run alembic revision -m" in content
    assert "uv run alembic revision --autogenerate" not in content
    assert "uv run alembic upgrade head" in content
    assert "creates the structural schema only" in content
    assert "Required business reference rows remain in seed SQL" in content
