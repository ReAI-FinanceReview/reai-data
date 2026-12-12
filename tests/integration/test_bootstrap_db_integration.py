import logging
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml
from psycopg2 import OperationalError as PsycopgOperationalError
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import OperationalError

from tests.conftest import _apply_migrations

from src import bootstrap_db as bootstrap_module
from src.crawlers.base_crawler import BaseCrawler
from src.bootstrap_db import (
    get_bootstrap_sql_paths,
    is_local_database_url,
)
from src.utils.reset_guard import (
    DEV_CLUSTER_NAME,
    TEST_CLUSTER_NAME,
    TEST_CLUSTER_NAMES,
    ResetTargetError,
    require_reset_target,
)


ROOT = Path(__file__).resolve().parents[2]
# Made at collection, so it exists before test_db_schema (or a bootstrap test) runs alembic/env.py.
COLLECTED_LOGGER = logging.getLogger("tests.test_bootstrap_db_integration.collected")


def _schema_sql_for_test() -> str:
    sql_content = (ROOT / "sql" / "schema_v4.sql").read_text()
    filtered_lines = []
    for line in sql_content.splitlines():
        code = line.split("--")[0]
        if "uuid-ossp" in code:
            continue
        if "uuid_generate_v4()" in code:
            line = line.replace("DEFAULT uuid_generate_v4()", "")
        if "ltree" in code and "CREATE EXTENSION" in code:
            continue
        if "USING GIST" in code and "org_id" in code:
            continue
        if "ltree" in code and "COMMENT" not in code:
            line = line.replace("ltree", "TEXT")
        filtered_lines.append(line)
    return "\n".join(filtered_lines)


def _reset_schema(test_db_engine) -> None:
    raw_conn = test_db_engine.raw_connection()
    try:
        cursor = raw_conn.cursor()
        require_reset_target(
            cursor, TEST_CLUSTER_NAMES, test_db_engine.url.render_as_string(hide_password=True)
        )
        cursor.execute("DROP SCHEMA IF EXISTS public CASCADE;")
        cursor.execute("CREATE SCHEMA public;")
        cursor.execute(_schema_sql_for_test())
        raw_conn.commit()
    finally:
        raw_conn.close()

    # schema_v4.sql 은 베이스라인 스냅샷이므로 이후 리비전의 컬럼/제약이 없다.
    # 세션 스코프 스키마를 여기서 되돌리면서 마이그레이션을 빠뜨리면, 이 파일
    # 이후에 실행되는 테스트가 그 컬럼을 못 찾는다.
    _apply_migrations(test_db_engine.url.render_as_string(hide_password=False))


def _execute_sql_file(test_db_engine, sql_path: Path) -> None:
    raw_conn = test_db_engine.raw_connection()
    try:
        cursor = raw_conn.cursor()
        cursor.execute(sql_path.read_text())
        raw_conn.commit()
    finally:
        raw_conn.close()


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


def test_required_seed_files_are_reexecution_safe(test_db_engine):
    seed_paths = get_bootstrap_sql_paths(ROOT)[1:]

    try:
        _reset_schema(test_db_engine)
    except (OperationalError, PsycopgOperationalError) as exc:
        pytest.skip(f"test PostgreSQL is not available: {exc}")

    try:
        for _ in range(2):
            for sql_path in seed_paths:
                _execute_sql_file(test_db_engine, sql_path)

        with test_db_engine.connect() as conn:
            counts = {
                "app_service": conn.execute(text("SELECT COUNT(*) FROM app_service")).scalar_one(),
                "apps": conn.execute(text("SELECT COUNT(*) FROM apps")).scalar_one(),
                "app_metadata": conn.execute(text("SELECT COUNT(*) FROM app_metadata")).scalar_one(),
                "app_metadata_active": conn.execute(
                    text("SELECT COUNT(*) FROM app_metadata WHERE is_active = TRUE")
                ).scalar_one(),
            }

        assert counts == {
            "app_service": 39,
            "apps": 65,
            "app_metadata": 65,
            "app_metadata_active": 61,
        }
    finally:
        _reset_schema(test_db_engine)


def _crawl_ids_by_platform() -> set[tuple[str, str]]:
    # Parse the id files exactly as the crawlers do (BaseCrawler.read_app_ids), at the
    # paths the crawler config names, so this cannot drift from what actually gets crawled.
    config = yaml.safe_load((ROOT / "config" / "crawler_config.yml").read_text(encoding="utf-8"))
    reader = SimpleNamespace(logger=logging.getLogger(__name__))
    return {
        (platform, app_id)
        for platform, key in (("APPSTORE", "appstore"), ("PLAYSTORE", "playstore"))
        for app_id in BaseCrawler.read_app_ids(reader, str(ROOT / config["app_ids"][key]))
    }


def test_seeded_open_links_match_the_crawl_id_files(test_db_engine):
    # The crawl lists and the seed catalog are kept in step by hand until the catalog
    # becomes the single source (#119). Pin the invariants a hand edit can break: every
    # crawled id has exactly one open link, every open link is crawled, is_active agrees
    # with valid_to, and no app has two links valid on the same day.
    seed_paths = get_bootstrap_sql_paths(ROOT)[1:]
    crawl_ids = _crawl_ids_by_platform()

    try:
        _reset_schema(test_db_engine)
    except (OperationalError, PsycopgOperationalError) as exc:
        pytest.skip(f"test PostgreSQL is not available: {exc}")

    try:
        for sql_path in seed_paths:
            _execute_sql_file(test_db_engine, sql_path)

        with test_db_engine.connect() as conn:
            open_links = conn.execute(
                text(
                    "SELECT a.platform_type::text, a.platform_app_id "
                    "FROM app_metadata m JOIN apps a USING (app_id) "
                    "WHERE m.valid_to IS NULL"
                )
            ).all()
            flag_mismatches = conn.execute(
                text(
                    "SELECT COUNT(*) FROM app_metadata "
                    "WHERE is_active IS DISTINCT FROM (valid_to IS NULL)"
                )
            ).scalar_one()
            overlapping_pairs = conn.execute(
                text(
                    "SELECT COUNT(*) FROM app_metadata m1 JOIN app_metadata m2 "
                    "ON m1.app_id = m2.app_id AND m1.id < m2.id "
                    "AND daterange(m1.valid_from, m1.valid_to, '[]') "
                    "&& daterange(m2.valid_from, m2.valid_to, '[]')"
                )
            ).scalar_one()

        assert len(open_links) == len(set(open_links)), "an id has more than one open link"
        assert set(open_links) == crawl_ids
        assert flag_mismatches == 0
        assert overlapping_pairs == 0
    finally:
        _reset_schema(test_db_engine)


def test_bootstrap_explicit_database_url_controls_alembic_when_env_differs(
    monkeypatch,
    test_db_engine,
    test_db_url,
):
    if not is_local_database_url(make_url(test_db_url)):
        pytest.skip("bootstrap safety test requires a local PostgreSQL target")

    monkeypatch.setenv(
        "DATABASE_URL",
        "postgresql+psycopg2://reai:reai@localhost:1/should_not_be_used_by_alembic",
    )

    try:
        bootstrap_module.bootstrap_database(test_db_url, stdout=lambda message: None)
        with test_db_engine.connect() as conn:
            assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
            assert conn.execute(text("SELECT COUNT(*) FROM app_service")).scalar_one() == 39
    except (OperationalError, PsycopgOperationalError) as exc:
        pytest.skip(f"test PostgreSQL is not available: {exc}")
    finally:
        try:
            _reset_schema(test_db_engine)
        except (OperationalError, PsycopgOperationalError):
            pass


@pytest.mark.requires_db
def test_migrations_leave_loggers_made_before_them_enabled(test_db_schema, caplog):
    """alembic/env.py's fileConfig no longer disables loggers that already exist (#132). It still
    sets the root handlers and level from alembic.ini, so this test sets the level it reads at."""
    caplog.set_level(logging.INFO)

    COLLECTED_LOGGER.info("after the migrations")

    assert not COLLECTED_LOGGER.disabled
    assert [r.getMessage() for r in caplog.records if r.name == COLLECTED_LOGGER.name] == [
        "after the migrations"
    ]


# ─────────────────────────────────────────────
# Reset marker (#113): the server, not the settings, decides whether its schema may go
# ─────────────────────────────────────────────

def _cluster_name(test_db_engine) -> str:
    with test_db_engine.connect() as conn:
        return conn.execute(text("SHOW cluster_name")).scalar_one()


# Bootstrap never creates this table, so after a refused bootstrap it is still there, and after a
# bootstrap that dropped the schema it is gone.
SENTINEL_TABLE = "public.reset_guard_sentinel"


def _create_sentinel(test_db_engine) -> None:
    with test_db_engine.begin() as conn:
        conn.execute(text(f"CREATE TABLE {SENTINEL_TABLE} (id integer)"))


def _sentinel_survived(test_db_engine) -> bool:
    with test_db_engine.connect() as conn:
        return conn.execute(text(f"SELECT to_regclass('{SENTINEL_TABLE}')")).scalar_one() is not None


def _drop_sentinel_or_reset(test_db_engine) -> None:
    """Remove the sentinel, or, if a broken guard dropped the schema, restore the session schema."""
    if _sentinel_survived(test_db_engine):
        with test_db_engine.begin() as conn:
            conn.execute(text(f"DROP TABLE {SENTINEL_TABLE}"))
    else:
        _reset_schema(test_db_engine)


@pytest.mark.requires_db
def test_the_test_database_is_started_with_the_test_marker(test_db_schema, test_db_engine):
    """docker-compose.test.yml and the CI service start PostgreSQL with this name; a test server
    without it never got this far, because test_db_url refuses it."""
    assert _cluster_name(test_db_engine) == TEST_CLUSTER_NAME


@pytest.mark.requires_db
def test_reset_guard_refuses_a_server_whose_marker_is_not_allowed(test_db_schema, test_db_engine):
    raw_conn = test_db_engine.raw_connection()
    try:
        cursor = raw_conn.cursor()
        require_reset_target(cursor, TEST_CLUSTER_NAMES, "the test database")  # allowed: no error

        with pytest.raises(ResetTargetError) as exc_info:
            require_reset_target(cursor, frozenset({DEV_CLUSTER_NAME}), "the test database")
    finally:
        raw_conn.close()

    message = str(exc_info.value)
    assert f"cluster_name is {TEST_CLUSTER_NAME!r}" in message
    assert f"not one of {[DEV_CLUSTER_NAME]}" in message
    assert "docs/local-development.md" in message


@pytest.mark.requires_db
def test_bootstrap_refuses_before_dropping_anything(
    monkeypatch, test_db_schema, test_db_engine, test_db_url
):
    """With the test server's name left out of bootstrap's allowlist, bootstrap must stop before
    DROP SCHEMA: the session schema is still there afterwards."""
    if not is_local_database_url(make_url(test_db_url)):
        pytest.skip("bootstrap safety test requires a local PostgreSQL target")
    monkeypatch.setattr(bootstrap_module, "BOOTSTRAP_CLUSTER_NAMES", frozenset({DEV_CLUSTER_NAME}))

    try:
        with pytest.raises(bootstrap_module.BootstrapError, match=f"cluster_name is {TEST_CLUSTER_NAME!r}"):
            bootstrap_module.bootstrap_database(test_db_url, stdout=lambda message: None)

        with test_db_engine.connect() as conn:
            assert conn.execute(text("SELECT to_regclass('public.review_master_index')")).scalar_one()
            assert conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()
    finally:
        with test_db_engine.connect() as conn:
            dropped = conn.execute(text("SELECT to_regclass('public.review_master_index')")).scalar_one() is None
        if dropped:  # a broken guard must not take the rest of the session with it
            _reset_schema(test_db_engine)


# A child pytest session whose list leaves out reai-test, so this reai-test server stands in for a
# server the session must not touch. The list is narrowed before pytest imports conftest.py.
CHILD_SESSION_WITHOUT_TEST_NAME = (
    "import sys, pytest\n"
    "from src.utils import reset_guard\n"
    "reset_guard.TEST_CLUSTER_NAMES = frozenset({reset_guard.DEV_CLUSTER_NAME})\n"
    "sys.exit(pytest.main(sys.argv[1:]))\n"
)
CHILD_SESSION_TIMEOUT_SECONDS = 300


@pytest.mark.requires_db
def test_a_session_stops_a_test_without_test_db_schema_before_it_drops_anything(
    test_db_schema, test_db_engine, test_db_url
):
    """The explicit-URL bootstrap test takes no test_db_schema and calls bootstrap, whose list
    allows reai-dev. In a session that does not allow the server, test_db_url must stop it before
    bootstrap drops the schema."""
    bootstrap_test = (
        f"{Path(__file__).resolve().relative_to(ROOT)}"
        "::test_bootstrap_explicit_database_url_controls_alembic_when_env_differs"
    )
    _create_sentinel(test_db_engine)
    try:
        child = subprocess.run(
            [
                sys.executable, "-c", CHILD_SESSION_WITHOUT_TEST_NAME,
                "-q", "-p", "no:cacheprovider", "-c", str(ROOT / "pyproject.toml"), "--rootdir", str(ROOT),
                bootstrap_test,
            ],
            cwd=ROOT,
            env={**os.environ, "TEST_DATABASE_URL": test_db_url},
            capture_output=True,
            text=True,
            timeout=CHILD_SESSION_TIMEOUT_SECONDS,
        )
        output = child.stdout + child.stderr
        assert child.returncode != 0, output
        assert f"cluster_name is {TEST_CLUSTER_NAME!r}, not one of {[DEV_CLUSTER_NAME]}" in output, output
        assert _sentinel_survived(test_db_engine), "the child session dropped the schema"
    finally:
        _drop_sentinel_or_reset(test_db_engine)
