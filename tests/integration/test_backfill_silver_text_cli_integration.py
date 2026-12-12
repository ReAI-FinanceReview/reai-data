"""Tests for scripts/backfill_silver_text.py against the test database (Silver redesign S1).

``main()`` runs on committed rows (the backfill opens its own connection through
``DatabaseConnector``, pointed at the test database by ``DATABASE_URL``); the fixture deletes them
afterwards. Expected texts come from the S1 builders, so the tests keep passing when a builder
changes together with ``SILVER_VERSION``.

``scripts`` is not a package, so the module is loaded by file path. The argument checks are in
``tests/unit/test_backfill_silver_text_cli.py``.
"""

import importlib.util
from datetime import datetime, timezone
from pathlib import Path

import pytest
from sqlalchemy import text
from uuid6 import uuid7

from src.processing.cleanse import SILVER_VERSION, build_display_text, build_model_input_text

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "backfill_silver_text.py"
TARGETS_SQL = (
    "SELECT count(*) FROM reviews_preprocessed "
    "WHERE model_input_text IS NULL OR silver_version IS DISTINCT FROM :v"
)


@pytest.fixture(scope="module")
def cli():
    spec = importlib.util.spec_from_file_location("_backfill_silver_text_cli", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


class SilverDb:
    """Committed apps / review_master_index / app_reviews / reviews_preprocessed rows."""

    def __init__(self, engine):
        self.engine = engine
        self.app_id = uuid7()
        with engine.begin() as conn:
            conn.execute(
                text("INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
                     "VALUES (:id, :pid, 'APPSTORE', 'Silver Backfill App')"),
                {"id": self.app_id, "pid": f"silver-backfill-{self.app_id}"},
            )

    def seed(self, platform_review_id, raw, silver=None):
        """One review; raw=None leaves out its app_reviews row, silver=(model, display, version)."""
        review_id = uuid7()
        now = datetime(2026, 3, 10, 12, tzinfo=timezone.utc)
        model_input_text, display_text, silver_version = silver or (None, None, None)
        with self.engine.begin() as conn:
            conn.execute(
                text("INSERT INTO review_master_index (review_id, app_id, platform_review_id, platform_type, "
                     "review_created_at, processing_status, retry_count, is_active, is_reply) "
                     "VALUES (:id, :app, :pid, 'APPSTORE', :now, 'CLEANED', 0, TRUE, FALSE)"),
                {"id": review_id, "app": self.app_id, "pid": platform_review_id, "now": now},
            )
            if raw is not None:
                conn.execute(
                    text("INSERT INTO app_reviews (review_id, app_id, platform_type, platform_review_id, "
                         "review_text, rating, reviewed_at) "
                         "VALUES (:id, :app, 'APPSTORE', :pid, :raw, 1, :now)"),
                    {"id": review_id, "app": self.app_id, "pid": platform_review_id, "raw": raw, "now": now},
                )
            conn.execute(
                text("INSERT INTO reviews_preprocessed (review_id, platform_review_id, refined_text, "
                     "model_input_text, display_text, silver_version, updated_at) "
                     "VALUES (:id, :pid, 'v1 refined', :m, :d, :v, now() - interval '1 day')"),
                {"id": review_id, "pid": platform_review_id, "m": model_input_text, "d": display_text,
                 "v": silver_version},
            )
        return review_id

    def rows(self):
        with self.engine.connect() as conn:
            return {
                row.platform_review_id: tuple(row)[1:]
                for row in conn.execute(
                    text("SELECT p.platform_review_id, p.refined_text, p.model_input_text, p.display_text, "
                         "p.silver_version, p.source_type, p.updated_at FROM reviews_preprocessed p "
                         "JOIN review_master_index m USING (review_id) WHERE m.app_id = :app"),
                    {"app": self.app_id},
                )
            }

    def cleanup(self):
        with self.engine.begin() as conn:
            conn.execute(text("DELETE FROM app_reviews WHERE app_id = :app"), {"app": self.app_id})
            # reviews_preprocessed goes with its review (ON DELETE CASCADE)
            conn.execute(text("DELETE FROM review_master_index WHERE app_id = :app"), {"app": self.app_id})
            conn.execute(text("DELETE FROM apps WHERE app_id = :app"), {"app": self.app_id})


@pytest.fixture
def silver_db(test_db_engine, test_db_schema, test_db_url, monkeypatch):
    """SilverDb on the test database; the backfill's DatabaseConnector is pointed at it.

    Fails up front if the database already holds Silver targets: the backfill would count them.
    """
    with test_db_engine.connect() as conn:
        stray = conn.execute(text(TARGETS_SQL), {"v": SILVER_VERSION}).scalar_one()
    assert stray == 0, f"{stray} Silver backfill targets left in the test database"
    monkeypatch.setenv("DATABASE_URL", test_db_url)
    db = SilverDb(test_db_engine)
    yield db
    db.cleanup()


def _built(raw):
    model_input_text = build_model_input_text(raw)
    return model_input_text, build_display_text(model_input_text)


RAW = {
    "bf-unbuilt": "1~2번 기다려도 로그인(인증) 안 됨 010-1234-5678 ㅋㅋㅋㅋ",
    "bf-old-version": "23:55분 이체 실패, user@example.com 으로 연락 주세요 걍꺼져",
    "bf-empty": "",
    "bf-current": "이미 지금 판으로 만든 행",
}


@pytest.mark.requires_db
def test_dry_run_counts_then_apply_rebuilds_then_apply_again_changes_nothing(cli, silver_db, capsys):
    silver_db.seed("bf-unbuilt", RAW["bf-unbuilt"])
    silver_db.seed("bf-old-version", RAW["bf-old-version"], ("old", "old", "0-older"))
    silver_db.seed("bf-empty", RAW["bf-empty"])
    silver_db.seed("bf-current", RAW["bf-current"], (*_built(RAW["bf-current"]), SILVER_VERSION))
    before = silver_db.rows()

    # dry-run: counts the three targets, writes nothing
    assert cli.main(["--dry-run"]) == cli.EXIT_OK == 0
    out = capsys.readouterr().out
    assert "mode: dry-run (no writes)" in out
    assert "targets: 3" in out and "missing_raw: 0" in out and "updated: 0" in out
    assert silver_db.rows() == before

    # apply, two rows per batch: every target is rebuilt from app_reviews with the S1 builders
    assert cli.main(["--apply", "--batch-size", "2"]) == 0
    out = capsys.readouterr().out
    assert "mode: apply" in out and "targets: 3" in out and "updated: 3" in out
    after = silver_db.rows()
    for pid in ("bf-unbuilt", "bf-old-version", "bf-empty"):
        refined_text, model_input_text, display_text, silver_version, source_type, updated_at = after[pid]
        assert (model_input_text, display_text) == _built(RAW[pid]), pid
        assert (refined_text, silver_version, source_type) == ("v1 refined", SILVER_VERSION, "APP_REVIEW")
        assert updated_at > before[pid][-1]
    assert after["bf-unbuilt"][1] == "1~2번 기다려도 로그인(인증) 안 됨 [TEL] ㅋㅋㅋㅋ"
    assert after["bf-old-version"][2].endswith("[THREAT]")
    assert after["bf-empty"][1:3] == ("", "")
    assert after["bf-current"] == before["bf-current"]  # not a target: untouched

    # a second apply finds nothing to do
    assert cli.main(["--apply"]) == 0
    out = capsys.readouterr().out
    assert "targets: 0" in out and "updated: 0" in out
    assert silver_db.rows() == after


@pytest.mark.requires_db
def test_targets_without_raw_text_are_reported_and_left_alone(cli, silver_db, capsys):
    silver_db.seed("bf-no-raw", None)
    silver_db.seed("bf-unbuilt", RAW["bf-unbuilt"])
    before = silver_db.rows()

    assert cli.main(["--apply"]) == cli.EXIT_UNFILLED == 1
    out = capsys.readouterr().out
    assert "targets: 2" in out and "missing_raw: 1" in out and "updated: 1" in out
    after = silver_db.rows()
    assert after["bf-no-raw"] == before["bf-no-raw"]
    assert after["bf-unbuilt"][1:3] == _built(RAW["bf-unbuilt"])

    assert cli.main(["--dry-run"]) == 1  # still unfillable
    assert "targets: 1" in capsys.readouterr().out


@pytest.mark.requires_db
def test_the_newest_app_reviews_row_wins_when_a_review_id_has_two(cli, silver_db, test_db_engine, capsys):
    review_id = silver_db.seed("bf-twice", "먼저 적재된 원문")
    with test_db_engine.begin() as conn:  # app_reviews.review_id has no UNIQUE
        conn.execute(
            text("INSERT INTO app_reviews (review_id, app_id, platform_type, platform_review_id, review_text, "
                 "rating, reviewed_at) VALUES (:id, :app, 'APPSTORE', 'bf-twice', '나중에 적재된 원문', 1, now())"),
            {"id": review_id, "app": silver_db.app_id},
        )

    assert cli.main(["--apply"]) == 0
    assert "updated: 1" in capsys.readouterr().out
    assert silver_db.rows()["bf-twice"][1] == "나중에 적재된 원문"
