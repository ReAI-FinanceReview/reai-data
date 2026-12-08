from pathlib import Path

import pytest
from sqlalchemy.engine import make_url

from src import bootstrap_db as bootstrap_module
from src.bootstrap_db import (
    BootstrapError,
    BootstrapVerification,
    build_verification_queries,
    get_bootstrap_sql_paths,
    is_local_database_url,
    validate_bootstrap_target,
    validate_published_port,
)


ROOT = Path(__file__).resolve().parents[2]


def test_bootstrap_sql_paths_are_in_required_order():
    sql_paths = get_bootstrap_sql_paths(ROOT)

    assert [path.name for path in sql_paths] == [
        "schema_v4.sql",
        "app_service_data.sql",
        "apps_data.sql",
        "app_metadata_data.sql",
    ]


def test_is_local_database_url_accepts_localhost_targets():
    assert is_local_database_url(make_url("postgresql://reai:reai@localhost:5432/reai"))
    assert is_local_database_url(make_url("postgresql://reai:reai@127.0.0.1:5432/reai"))
    assert is_local_database_url(make_url("postgresql://reai:reai@[::1]:5432/reai"))


def test_is_local_database_url_rejects_remote_targets():
    assert not is_local_database_url(make_url("postgresql://reai:reai@db.internal:5432/reai"))
    assert not is_local_database_url(make_url("postgresql://reai:reai@10.0.0.15:5432/reai"))


def test_validate_bootstrap_target_accepts_localhost_url():
    validated = validate_bootstrap_target("postgresql://reai:reai@localhost:5432/reai")

    assert validated.host == "localhost"


def test_validate_bootstrap_target_rejects_remote_url():
    with pytest.raises(BootstrapError):
        validate_bootstrap_target("postgresql://reai:reai@db.internal:5432/reai")


def test_validate_published_port_accepts_matching_or_unset_port():
    url = make_url("postgresql://reai:reai@localhost:5434/reai")

    validate_published_port(url, "5434")
    validate_published_port(url, " 05434 ")
    validate_published_port(url, None)


def test_validate_published_port_reads_a_portless_url_as_the_libpq_default():
    url = make_url("postgresql://reai:reai@localhost/reai")

    validate_published_port(url, str(bootstrap_module.POSTGRES_DEFAULT_PORT))
    with pytest.raises(BootstrapError, match="POSTGRES_PORT"):
        validate_published_port(url, str(bootstrap_module.POSTGRES_DEFAULT_PORT + 2))


def test_validate_published_port_rejects_a_port_compose_does_not_publish():
    url = make_url("postgresql://reai:reai@localhost:5432/reai")

    with pytest.raises(BootstrapError, match="--database-url"):
        validate_published_port(url, "5434")
    with pytest.raises(BootstrapError, match="not a port number"):
        validate_published_port(url, "127.0.0.1:5432")


def _isolate_env(monkeypatch, *names: str) -> None:
    # load_dotenv() writes os.environ directly. Registering each name with
    # monkeypatch first makes teardown remove whatever the test loads.
    for name in names:
        monkeypatch.setenv(name, "")
        monkeypatch.delenv(name)


@pytest.fixture(autouse=True)
def _no_inherited_database_env(monkeypatch):
    # bootstrap_database() loads the repository .env into os.environ, and the
    # published-port check reads POSTGRES_PORT from there. Without this, one
    # test's load (or a developer's shell export) decides whether a later test
    # is refused -- green in CI, red for anyone who moved the port.
    _isolate_env(monkeypatch, "POSTGRES_PORT", "DATABASE_URL")


def _env_with_port_appended(tmp_path: Path) -> Path:
    """The template's POSTGRES_PORT/DATABASE_URL lines plus a second POSTGRES_PORT
    appended at the end -- what Compose publishes with, after DATABASE_URL has
    already resolved the first one."""
    template_lines = (ROOT / ".env.local.example").read_text().splitlines()
    kept = [line for line in template_lines if line.startswith(("POSTGRES_PORT=", "DATABASE_URL="))]
    template_port = next(line for line in kept if line.startswith("POSTGRES_PORT=")).split("=", 1)[1]
    moved = str(int(template_port) + 2)
    env_path = tmp_path / ".env"
    env_path.write_text("\n".join([*kept, f"POSTGRES_PORT={moved}"]) + "\n")
    return env_path


@pytest.mark.parametrize("database_url", [None, ""])
def test_bootstrap_refuses_env_whose_url_port_drifted_from_postgres_port(
    monkeypatch, tmp_path, database_url
):
    _env_with_port_appended(tmp_path)
    # tmp_path has no sql/ directory, so even a missed refusal stops at the SQL
    # file check, before any engine is created.
    monkeypatch.setattr(bootstrap_module, "get_project_root", lambda: tmp_path)

    # "" is checked too: load_database_url() falls back to .env for it.
    with pytest.raises(BootstrapError, match="POSTGRES_PORT"):
        bootstrap_module.bootstrap_database(database_url, stdout=lambda message: None)


def test_bootstrap_explicit_database_url_skips_the_published_port_check(monkeypatch, tmp_path):
    _env_with_port_appended(tmp_path)
    monkeypatch.setattr(bootstrap_module, "get_project_root", lambda: tmp_path)

    # The explicit URL is the caller's stated target (CI, the test database), so
    # the run gets past the port check and stops at the missing SQL files instead.
    with pytest.raises(BootstrapError, match="Missing bootstrap SQL files"):
        bootstrap_module.bootstrap_database(
            "postgresql+psycopg2://reai:reai@localhost:5433/reai",
            stdout=lambda message: None,
        )


def test_build_verification_queries_check_required_seed_counts():
    queries = build_verification_queries()

    assert queries == [
        BootstrapVerification("app_service", "SELECT COUNT(*) FROM app_service", 39),
        BootstrapVerification("apps", "SELECT COUNT(*) FROM apps", 65),
        BootstrapVerification("app_metadata_active", "SELECT COUNT(*) FROM app_metadata WHERE is_active = TRUE", 61),
    ]


def test_required_seed_files_define_idempotent_conflict_handlers():
    assert "ON CONFLICT (service_id) DO UPDATE" in (ROOT / "sql" / "app_service_data.sql").read_text()
    assert "ON CONFLICT (app_id) DO UPDATE" in (ROOT / "sql" / "apps_data.sql").read_text()
    assert "UNIQUE (app_id, valid_from)" in (ROOT / "sql" / "schema_v4.sql").read_text()
    assert "ON CONFLICT (app_id, valid_from) DO UPDATE" in (
        ROOT / "sql" / "app_metadata_data.sql"
    ).read_text()


def test_bootstrap_script_exists():
    bootstrap_script = ROOT / "scripts" / "bootstrap_db.py"
    assert bootstrap_script.exists(), "scripts/bootstrap_db.py must exist for local bootstrap"


def test_local_docs_reference_bootstrap_command():
    docs_path = ROOT / "docs" / "local-development.md"
    content = docs_path.read_text()

    assert "scripts/bootstrap_db.py" in content
    assert "app_metadata_data.sql" in content
    assert "crawl_reviews.py" in content
    assert content.index("applies migrations to `head`") < content.index("loads required reference seed data")


def test_build_alembic_config_points_at_project_script_location():
    database_url = "postgresql+psycopg2://reai:reai@localhost:5432/reai"

    config = bootstrap_module.build_alembic_config(ROOT, database_url)

    assert config.config_file_name == str(ROOT / "alembic.ini")
    assert config.get_main_option("script_location") == str(ROOT / "alembic")
    assert config.get_main_option("sqlalchemy.url") == database_url
    assert config.attributes["database_url"] == database_url


def test_bootstrap_runs_migrations_before_seed_sql(monkeypatch):
    calls = []

    class FakeEngine:
        def dispose(self):
            calls.append("dispose")

    database_url = "postgresql+psycopg2://reai:reai@localhost:5432/reai"

    monkeypatch.setattr(bootstrap_module, "get_project_root", lambda: ROOT)
    monkeypatch.setattr(
        bootstrap_module,
        "load_database_url",
        lambda root, explicit_url=None: database_url,
    )
    monkeypatch.setattr(bootstrap_module, "validate_bootstrap_target", lambda url: make_url(url))
    monkeypatch.setattr(
        bootstrap_module,
        "ensure_sql_files_exist",
        lambda sql_paths: calls.append("ensure_sql_files_exist"),
    )
    monkeypatch.setattr(bootstrap_module, "create_engine", lambda url: FakeEngine())
    monkeypatch.setattr(bootstrap_module, "reset_public_schema", lambda engine: calls.append("reset"))
    monkeypatch.setattr(
        bootstrap_module,
        "execute_sql_file",
        lambda engine, sql_path: calls.append(sql_path.name),
    )
    monkeypatch.setattr(
        bootstrap_module,
        "run_alembic_baseline_and_migrations",
        lambda root, database_url, stdout=print: calls.append("alembic"),
    )
    monkeypatch.setattr(
        bootstrap_module,
        "run_verifications",
        lambda engine, verifications: calls.append("verify"),
    )

    bootstrap_module.bootstrap_database(stdout=lambda message: None)

    assert calls == [
        "ensure_sql_files_exist",
        "reset",
        "schema_v4.sql",
        "alembic",
        "app_service_data.sql",
        "apps_data.sql",
        "app_metadata_data.sql",
        "verify",
        "dispose",
    ]
