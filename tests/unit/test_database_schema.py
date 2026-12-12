"""Test SQL Schema Validation (sql/schema_v4.sql)

This module checks that sql/schema_v4.sql is there, and without a database that Alembic revision
20261215_0004 is the head after the base revision 20261212_0000, that its offline SQL changes no existing row, and
that the ORM model and the Parquet schema of ``reviews_preprocessed`` carry the columns and the
constraint names the revision adds. The tests that validate the schema it creates (extensions,
ENUM types, tables, constraints, indexes, revision 0004 up and down) use a real PostgreSQL database
and are in ``tests/integration/test_database_schema_integration.py``.
"""

import importlib.util
import io
import re

import pytest
from pathlib import Path


ROOT = Path(__file__).parent.parent.parent
REVISION_0004_PATH = ROOT / "alembic" / "versions" / "20261215_0004_silver_dual_text.py"
SILVER_COLUMNS = {"model_input_text", "display_text", "silver_version", "source_type"}


def _load_revision_0004():
    spec = importlib.util.spec_from_file_location("_rev_20261215_0004", REVISION_0004_PATH)
    assert spec is not None and spec.loader is not None, f"cannot load {REVISION_0004_PATH}"
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


# ========================================
# A. SCHEMA FILE VALIDATION
# ========================================

def test_schema_file_exists():
    """Test that schema_v4.sql file exists and is readable."""
    schema_file = Path(__file__).parent.parent.parent / "sql" / "schema_v4.sql"
    assert schema_file.exists(), f"Schema file not found: {schema_file}"
    assert schema_file.is_file(), f"Schema path is not a file: {schema_file}"

    # Verify file is readable and not empty
    content = schema_file.read_text()
    assert len(content) > 0, "Schema file is empty"
    assert "CREATE TABLE" in content, "Schema file does not contain CREATE TABLE"


# ========================================
# B. REVISION 20261215_0004 (Silver dual text)
# ========================================

def test_revision_0004_sits_on_the_base_revision_in_a_single_head_chain():
    from alembic.script import ScriptDirectory

    script = ScriptDirectory(str(ROOT / "alembic"))
    revision = _load_revision_0004()

    assert (revision.revision, revision.down_revision) == ("20261215_0004", "20261212_0000")
    [head] = script.get_heads()
    assert "20261215_0004" in {r.revision for r in script.walk_revisions(base="base", head=head)}


def test_revision_0004_offline_sql_adds_and_never_deletes_or_updates_rows():
    """The upgrade only adds columns and constraints; existing rows keep their values."""
    from alembic import command
    from alembic.config import Config

    buffer = io.StringIO()
    config = Config(str(ROOT / "alembic.ini"), output_buffer=buffer)
    config.set_main_option("script_location", str(ROOT / "alembic"))
    # Offline mode renders SQL from the URL's dialect and never connects.
    config.attributes["database_url"] = "postgresql+psycopg2://offline@127.0.0.1:1/offline"
    command.upgrade(config, "20261212_0000:20261215_0004", sql=True)
    statements = [
        statement.strip() for statement in buffer.getvalue().split(";") if statement.strip()
    ]
    statements = [
        "\n".join(line for line in statement.splitlines() if not line.startswith("--")).strip()
        for statement in statements
    ]
    statements = [statement for statement in statements if statement]

    data_changes = [s for s in statements if re.match(r"(DELETE|UPDATE|INSERT|TRUNCATE)\b", s)]
    # Alembic's own bookkeeping is the only data statement.
    assert data_changes == [
        "UPDATE alembic_version SET version_num='20261215_0004' "
        "WHERE alembic_version.version_num = '20261212_0000'"
    ]
    ddl = [s for s in statements if s.startswith("ALTER TABLE reviews_preprocessed")]
    for column in SILVER_COLUMNS:
        assert any(f"ADD COLUMN {column} TEXT" in s for s in ddl), column
    assert not any("DROP" in s or "ALTER COLUMN" in s for s in ddl)


def test_orm_model_matches_revision_0004():
    from src.models.review_preprocessed import SOURCE_TYPE_APP_REVIEW, ReviewPreprocessed

    revision = _load_revision_0004()
    table = ReviewPreprocessed.__table__

    assert SILVER_COLUMNS <= set(table.columns.keys())
    assert all(table.columns[name].nullable for name in SILVER_COLUMNS - {"source_type"})
    assert not table.columns["source_type"].nullable
    assert table.columns["source_type"].server_default.arg == revision.SOURCE_TYPE_APP_REVIEW
    assert SOURCE_TYPE_APP_REVIEW == revision.SOURCE_TYPE_APP_REVIEW
    assert [column.name for column in table.primary_key.columns] == ["review_id"]
    [foreign_key] = table.columns["review_id"].foreign_keys
    assert (foreign_key.target_fullname, foreign_key.ondelete, foreign_key.name) == (
        "review_master_index.review_id", "CASCADE", revision.FOREIGN_KEY_NAME
    )
    check_names = {
        constraint.name for constraint in table.constraints
        if constraint.__class__.__name__ == "CheckConstraint"
    }
    assert check_names == {revision.SOURCE_TYPE_CHECK_NAME, revision.SILVER_ALL_OR_NONE_CHECK_NAME}
    assert table.columns["platform_review_id"].unique


def test_parquet_schema_has_the_orm_columns():
    from src.models.review_preprocessed import ReviewPreprocessed
    from src.schemas.parquet.review_preprocessed import ReviewPreprocessedSchema

    assert set(ReviewPreprocessedSchema.model_fields) == set(ReviewPreprocessed.__table__.columns.keys())


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
