"""Tests for src/utils/schema_guard.py against the test database.

``require_revision`` reads ``alembic_version`` through the caller's session, so each case changes
that table inside the test's rolled-back transaction: nothing is committed and the next test sees
the head again.
"""

import pytest
from sqlalchemy import text

from src.utils.schema_guard import SchemaRevisionError, require_revision

REVISION_0003 = "20261125_0003"
REVISION_0004 = "20261215_0004"


def _set_revision(session, *revisions):
    session.execute(text("DELETE FROM alembic_version"))
    for revision in revisions:
        session.execute(text("INSERT INTO alembic_version (version_num) VALUES (:v)"), {"v": revision})


@pytest.mark.requires_db
@pytest.mark.parametrize("required", [REVISION_0004, REVISION_0003, "20260430_0001"])
def test_passes_at_head_for_the_revision_and_its_ancestors(test_db_session, required):
    require_revision(test_db_session, required)


@pytest.mark.requires_db
def test_raises_naming_the_upgrade_command_when_the_database_is_below_the_revision(test_db_session):
    _set_revision(test_db_session, REVISION_0003)

    with pytest.raises(SchemaRevisionError) as exc_info:
        require_revision(test_db_session, REVISION_0004, runbook="docs/silver-dual-text-runbook.md")

    message = str(exc_info.value)
    assert "alembic upgrade head" in message
    assert REVISION_0003 in message and REVISION_0004 in message
    assert "docs/silver-dual-text-runbook.md" in message


@pytest.mark.requires_db
def test_raises_when_the_database_has_no_revision(test_db_session):
    _set_revision(test_db_session)

    with pytest.raises(SchemaRevisionError, match="alembic upgrade head"):
        require_revision(test_db_session, REVISION_0004)


@pytest.mark.requires_db
def test_raises_when_the_database_has_no_alembic_version_table(test_db_session):
    test_db_session.execute(text("ALTER TABLE alembic_version RENAME TO alembic_version_hidden"))

    with pytest.raises(SchemaRevisionError, match="alembic upgrade head"):
        require_revision(test_db_session, REVISION_0004)
    # the check did not abort the caller's transaction
    assert test_db_session.execute(text("SELECT 1")).scalar_one() == 1


@pytest.mark.requires_db
def test_raises_when_the_database_revision_is_unknown_to_the_checkout(test_db_session):
    _set_revision(test_db_session, "29991231_9999")

    with pytest.raises(SchemaRevisionError, match="unknown to this checkout"):
        require_revision(test_db_session, REVISION_0004)
