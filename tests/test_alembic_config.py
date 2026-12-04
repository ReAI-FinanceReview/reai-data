from pathlib import Path
import configparser
import logging
import tomllib

import pytest


ROOT = Path(__file__).resolve().parents[1]
BASELINE_REVISION = "20260430_0001"
# Made at collection, so before test_db_schema runs alembic/env.py and its logging fileConfig.
COLLECTED_LOGGER = logging.getLogger("tests.test_alembic_config.collected")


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


def test_baseline_revision_file_exists_and_is_head():
    revision_path = ROOT / "alembic" / "versions" / "20260430_0001_schema_v4_baseline.py"
    content = revision_path.read_text()

    assert f'revision = "{BASELINE_REVISION}"' in content
    assert "down_revision = None" in content
    assert "20260430_0001_schema_v4_baseline.sql" in content


def test_baseline_sql_snapshot_matches_schema_v4_at_adoption():
    baseline_sql = ROOT / "alembic" / "versions" / "20260430_0001_schema_v4_baseline.sql"
    schema_v4 = ROOT / "sql" / "schema_v4.sql"

    assert baseline_sql.read_text() == schema_v4.read_text()


def test_schema_management_docs_define_migration_workflow_and_seed_ownership():
    content = (ROOT / "docs" / "schema-management.md").read_text()

    assert "sql/schema_v4.sql is the immutable Alembic baseline snapshot" in content
    assert "uv run alembic stamp 20260430_0001" in content
    assert "uv run alembic revision -m" in content
    assert "uv run alembic revision --autogenerate" not in content
    assert "uv run alembic upgrade head" in content
    assert "creates the structural schema only" in content
    assert "Required business reference rows remain in seed SQL" in content


@pytest.mark.requires_db
def test_migrations_leave_loggers_made_before_them_enabled(test_db_schema, caplog):
    """env.py's fileConfig keeps loggers that already exist (#132): tests, and programmatic
    callers such as src/bootstrap_db.py, still get records from loggers made before migrating."""
    caplog.set_level(logging.INFO)

    COLLECTED_LOGGER.info("after the migrations")

    assert not COLLECTED_LOGGER.disabled
    assert [r.getMessage() for r in caplog.records if r.name == COLLECTED_LOGGER.name] == [
        "after the migrations"
    ]
