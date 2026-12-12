"""Test SQL Schema Validation (sql/schema_v4.sql)

This module validates that sql/schema_v4.sql creates the correct database schema:
- Extensions (vector)
- ENUM types (platform_type, app_type, etc.)
- Tables (apps, review_master_index, etc.)
- Constraints (PKs, FKs, unique constraints)
- Indexes (performance-critical columns)
- Revision 20261215_0004 (reviews_preprocessed Silver dual text): its columns and constraints, the
  rows it rejects, upgrade -> downgrade -> upgrade, and an upgrade that fails on existing violating
  rows and leaves them as they were. The up/down tests commit DDL to the shared test schema and
  bring it back to head in ``finally``.

All tests use a real PostgreSQL database (not SQLite).
Schema is initialized once per session via conftest.test_db_schema.

This module holds the tests that need the test database or the test object store; the others
are in ``tests/unit/test_database_schema.py``.
"""

from pathlib import Path

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import inspect, make_url, text
from sqlalchemy.exc import IntegrityError
from uuid6 import uuid7

ROOT = Path(__file__).resolve().parents[2]


@pytest.mark.requires_db
def test_schema_sql_syntax_valid(test_db_engine, test_db_schema):
    """Test that schema_v4.sql executes without syntax errors.

    This test is implicitly validated by test_db_schema fixture.
    If schema has syntax errors, fixture initialization will fail.
    """
    # Query a simple table to verify schema loaded
    with test_db_engine.connect() as conn:
        result = conn.execute(text("SELECT COUNT(*) FROM apps"))
        count = result.scalar()
        assert count == 0, "Apps table should be empty after fresh schema load"


# ========================================
# B. EXTENSION INSTALLATION
# ========================================

@pytest.mark.requires_db
def test_extensions_installed(test_db_session):
    """Test that required PostgreSQL extensions are installed."""
    expected_extensions = {'vector'}  # uuid-ossp/ltree: not available on test server

    result = test_db_session.execute(text(
        "SELECT extname FROM pg_extension WHERE extname IN :extensions"
    ), {'extensions': tuple(expected_extensions)})

    installed_extensions = {row[0] for row in result}

    assert expected_extensions.issubset(installed_extensions), \
        f"Missing extensions: {expected_extensions - installed_extensions}"


# ========================================
# C. ENUM TYPE CREATION
# ========================================

@pytest.mark.requires_db
def test_enum_types_created(test_db_session):
    """Test that all ENUM types are created."""
    expected_enums = {
        'platform_type',
        'app_type',
        'processing_status_type',
        'analysis_status_type',
    }

    result = test_db_session.execute(text(
        """
        SELECT typname
        FROM pg_type
        WHERE typtype = 'e'
        AND typname IN :enums
        """
    ), {'enums': tuple(expected_enums)})

    created_enums = {row[0] for row in result}

    assert expected_enums.issubset(created_enums), \
        f"Missing ENUMs: {expected_enums - created_enums}"


@pytest.mark.requires_db
def test_enum_values_correct(test_db_session):
    """Test that ENUM values match schema definition."""
    # Test platform_type
    result = test_db_session.execute(text(
        """
        SELECT enumlabel
        FROM pg_enum
        WHERE enumtypid = (SELECT oid FROM pg_type WHERE typname = 'platform_type')
        ORDER BY enumlabel
        """
    ))
    platform_values = {row[0] for row in result}
    assert platform_values == {'APPSTORE', 'PLAYSTORE'}

    # Test processing_status_type
    result = test_db_session.execute(text(
        """
        SELECT enumlabel
        FROM pg_enum
        WHERE enumtypid = (SELECT oid FROM pg_type WHERE typname = 'processing_status_type')
        ORDER BY enumlabel
        """
    ))
    status_values = {row[0] for row in result}
    # SKIPPED 는 기준 스키마에 있다 (원래 리비전 20261125_0003, #178 에서 기준에 합침)
    assert status_values == {'RAW', 'CLEANED', 'ANALYZED', 'FAILED', 'SKIPPED'}


# ========================================
# D. TABLE CREATION
# ========================================

@pytest.mark.requires_db
def test_all_tables_created(test_db_session):
    """Test that all expected tables are created."""
    expected_tables = {
        'apps',
        'app_service',
        'app_metadata',
        'ingestion_batch',
        'review_master_index',
        'app_reviews',
        'reviews_preprocessed',
        'review_embeddings',
        'review_aspects',
        'review_action_analysis',
        'reviews_assigned',
        'fact_service_review_daily',
        'fact_service_aspect_daily',
        'fact_category_radar_scores',
        'srv_daily_review_list',
        'organizations',
        'profanities',
        'synonyms',
        'review_llm_analysis_logs'
    }

    inspector = inspect(test_db_session.bind)
    actual_tables = set(inspector.get_table_names())

    assert expected_tables.issubset(actual_tables), \
        f"Missing tables: {expected_tables - actual_tables}"


@pytest.mark.requires_db
def test_apps_table_columns_correct(test_db_session):
    """Test that apps table has correct columns."""
    inspector = inspect(test_db_session.bind)
    columns = {col['name']: col['type'] for col in inspector.get_columns('apps')}

    expected_columns = {'app_id', 'platform_app_id', 'platform_type', 'name'}
    assert expected_columns.issubset(set(columns.keys())), \
        f"Missing columns in apps table: {expected_columns - set(columns.keys())}"

    # Verify types
    assert str(columns['app_id'].python_type.__name__) in ['UUID', 'str'], \
        "app_id should be UUID type"
    assert str(columns['platform_app_id'].python_type.__name__) in ['str', 'NoneType'], \
        "platform_app_id should be TEXT type"


@pytest.mark.requires_db
def test_review_master_index_columns_correct(test_db_session):
    """Test that review_master_index table has correct columns."""
    inspector = inspect(test_db_session.bind)
    columns = {col['name']: col['type'] for col in inspector.get_columns('review_master_index')}

    critical_columns = {
        'review_id',
        'app_id',
        'platform_review_id',
        'platform_type',
        'processing_status',
        'parquet_written_at',
        'error_message',
        'retry_count',
        'is_active',
        'is_reply'
    }

    assert critical_columns.issubset(set(columns.keys())), \
        f"Missing columns: {critical_columns - set(columns.keys())}"


# ========================================
# E. CONSTRAINT VALIDATION
# ========================================

@pytest.mark.requires_db
def test_primary_keys(test_db_session):
    """Test that primary key constraints exist."""
    inspector = inspect(test_db_session.bind)

    # Test apps table
    apps_pk = inspector.get_pk_constraint('apps')
    assert apps_pk['constrained_columns'] == ['app_id'], \
        "apps table should have app_id as primary key"

    # Test review_master_index table
    review_pk = inspector.get_pk_constraint('review_master_index')
    assert review_pk['constrained_columns'] == ['review_id'], \
        "review_master_index should have review_id as primary key"


@pytest.mark.requires_db
def test_foreign_keys(test_db_session):
    """Test that foreign key constraints exist."""
    inspector = inspect(test_db_session.bind)

    # Test review_master_index → apps FK
    fks = inspector.get_foreign_keys('review_master_index')
    fk_names = {fk['referred_table'] for fk in fks}

    assert 'apps' in fk_names, \
        "review_master_index should have FK to apps table"

    # Verify FK column
    apps_fk = next(fk for fk in fks if fk['referred_table'] == 'apps')
    assert apps_fk['constrained_columns'] == ['app_id'], \
        "FK should be on app_id column"
    assert apps_fk['referred_columns'] == ['app_id'], \
        "FK should reference apps.app_id"


@pytest.mark.requires_db
def test_unique_constraints(test_db_session):
    """Test that unique constraints exist."""
    inspector = inspect(test_db_session.bind)

    # Test review_master_index.platform_review_id unique constraint
    unique_constraints = inspector.get_unique_constraints('review_master_index')

    # Check if platform_review_id is unique (could be in index or constraint)
    result = test_db_session.execute(text(
        """
        SELECT indexname, indexdef
        FROM pg_indexes
        WHERE tablename = 'review_master_index'
        AND indexdef LIKE '%UNIQUE%'
        AND indexdef LIKE '%platform_review_id%'
        """
    ))

    unique_index_exists = result.fetchone() is not None
    unique_constraint_exists = any(
        'platform_review_id' in uc['column_names']
        for uc in unique_constraints
    )

    assert unique_index_exists or unique_constraint_exists, \
        "platform_review_id should have unique constraint or index"


# ========================================
# F. INDEX CREATION
# ========================================

@pytest.mark.requires_db
def test_indexes_exist(test_db_session):
    """Test that performance-critical indexes exist."""
    result = test_db_session.execute(text(
        """
        SELECT indexname
        FROM pg_indexes
        WHERE tablename = 'review_master_index'
        """
    ))

    index_names = {row[0] for row in result}

    # Critical indexes for current schema v4 architecture
    expected_indexes = {
        'idx_review_master_index_processing_status',
        'idx_review_master_index_app_id',
        'idx_review_master_index_storage_path',
    }

    missing_indexes = expected_indexes - index_names

    assert not missing_indexes, \
        f"Expected indexes missing: {missing_indexes}"


@pytest.mark.requires_db
def test_ingestion_batch_indexes_exist(test_db_session):
    """Test that batch-level DLQ indexes exist."""
    result = test_db_session.execute(text(
        """
        SELECT indexname
        FROM pg_indexes
        WHERE tablename = 'ingestion_batch'
        """
    ))

    index_names = {row[0] for row in result}
    expected_indexes = {
        'idx_ingestion_batch_status',
        'idx_ingestion_batch_pending',
        'idx_ingestion_batch_source_app',
    }

    assert expected_indexes.issubset(index_names), \
        f"Missing ingestion_batch indexes: {expected_indexes - index_names}"


@pytest.mark.requires_db
def test_vector_index_exists(test_db_session):
    """Test that vector similarity search index exists."""
    result = test_db_session.execute(text(
        """
        SELECT indexname, indexdef
        FROM pg_indexes
        WHERE tablename = 'review_embeddings'
        AND indexdef LIKE '%hnsw%'
        """
    ))

    vector_index = result.fetchone()
    assert vector_index is not None, \
        "review_embeddings should have HNSW vector index"


# ========================================
# G. DATA INTEGRITY TESTS
# ========================================

@pytest.mark.requires_db
def test_enum_column_constraints(test_db_session):
    """Test that ENUM columns reject invalid values."""
    from src.models.apps import App
    from uuid6 import uuid7

    # Try to create app with invalid platform_type (should fail)
    with pytest.raises(Exception):  # StatementError or DataError
        invalid_app = App(
            app_id=uuid7(),
            platform_app_id='test_invalid',
            platform_type='INVALID_PLATFORM',  # Not in ENUM
            name='Test App'
        )
        test_db_session.add(invalid_app)
        test_db_session.commit()

    test_db_session.rollback()


@pytest.mark.requires_db
def test_not_null_constraints(test_db_session):
    """Test that NOT NULL constraints are enforced."""
    from src.models.apps import App
    from uuid6 import uuid7

    # Try to create app without required fields
    with pytest.raises(Exception):  # IntegrityError
        invalid_app = App(
            app_id=uuid7(),
            platform_app_id='test_invalid',
            platform_type='APPSTORE',
            name=None  # Should fail NOT NULL constraint
        )
        test_db_session.add(invalid_app)
        test_db_session.commit()

    test_db_session.rollback()


# ========================================
# H. REVISION 20261215_0004 (Silver dual text, S1)
# ========================================

REVISION_BASE = '20261212_0000'
REVISION_0004 = '20261215_0004'
SILVER_COLUMNS = {'model_input_text', 'display_text', 'silver_version', 'source_type'}
REVISION_0004_CONSTRAINTS = {
    'reviews_preprocessed_pkey',
    'fk_review_master_index_to_reviews_preprocessed',
    'ck_reviews_preprocessed_source_type',
    'ck_reviews_preprocessed_silver_all_or_none',
}


def _insert_master_index_row(conn, review_id, platform_review_id='rp-0004-parent'):
    """An apps row and a review_master_index row for review_id (the parent of the new FK)."""
    app_id = uuid7()
    conn.execute(
        text(
            "INSERT INTO apps (app_id, platform_app_id, platform_type, name) "
            "VALUES (:app_id, :platform_app_id, 'APPSTORE', 'Revision 0004 App')"
        ),
        {'app_id': app_id, 'platform_app_id': f'rp-0004-{app_id}'},
    )
    conn.execute(
        text(
            "INSERT INTO review_master_index (review_id, app_id, platform_review_id, platform_type, "
            "processing_status, retry_count, is_active, is_reply) "
            "VALUES (:review_id, :app_id, :platform_review_id, 'APPSTORE', 'RAW', 0, TRUE, FALSE)"
        ),
        {'review_id': review_id, 'app_id': app_id, 'platform_review_id': platform_review_id},
    )
    return app_id


def _insert_preprocessed(conn, review_id, platform_review_id, **columns):
    names = ['review_id', 'platform_review_id', *columns]
    conn.execute(
        text(
            f"INSERT INTO reviews_preprocessed ({', '.join(names)}) "
            f"VALUES ({', '.join(':' + name for name in names)})"
        ),
        {'review_id': review_id, 'platform_review_id': platform_review_id, **columns},
    )


def _table_shape(engine):
    """Columns (type, nullability, default, comment), constraints and indexes of the table."""
    with engine.connect() as conn:
        columns = {
            row.column_name: (row.data_type, row.is_nullable, row.column_default, row.comment)
            for row in conn.execute(text(
                "SELECT column_name, data_type, is_nullable, column_default, "
                "col_description('reviews_preprocessed'::regclass, ordinal_position) AS comment "
                "FROM information_schema.columns "
                "WHERE table_schema = 'public' AND table_name = 'reviews_preprocessed'"
            ))
        }
        constraints = {
            row.conname: row.definition
            for row in conn.execute(text(
                "SELECT conname, pg_get_constraintdef(oid) AS definition FROM pg_constraint "
                "WHERE conrelid = 'reviews_preprocessed'::regclass"
            ))
        }
        indexes = {
            row.indexname: row.indexdef
            for row in conn.execute(text(
                "SELECT indexname, indexdef FROM pg_indexes "
                "WHERE schemaname = 'public' AND tablename = 'reviews_preprocessed'"
            ))
        }
    return {'columns': columns, 'constraints': constraints, 'indexes': indexes}


def _alembic_version(engine):
    with engine.connect() as conn:
        return conn.execute(text("SELECT version_num FROM alembic_version")).scalar_one()


@pytest.fixture
def alembic_config(test_db_schema, test_db_url):
    """Alembic on the test database; any DDL lock wait fails after 30 s instead of hanging."""
    config = Config(str(ROOT / 'alembic.ini'))
    config.set_main_option('script_location', str(ROOT / 'alembic'))
    url = make_url(test_db_url).update_query_dict({'options': '-c lock_timeout=30s'})
    config.attributes['database_url'] = url.render_as_string(hide_password=False)
    return config


@pytest.mark.requires_db
def test_revision_0004_columns_and_constraints(test_db_session):
    inspector = inspect(test_db_session.bind)
    columns = {column['name']: column for column in inspector.get_columns('reviews_preprocessed')}

    assert SILVER_COLUMNS <= set(columns)
    for name in ('model_input_text', 'display_text', 'silver_version'):
        assert columns[name]['nullable'], name
        assert str(columns[name]['type']) == 'TEXT', name
    assert not columns['source_type']['nullable']
    assert columns['source_type']['default'] == "'APP_REVIEW'::text"
    # app_review_id is untouched by 0004 (still the baseline's nullable UUID)
    assert columns['app_review_id']['nullable'] and str(columns['app_review_id']['type']) == 'UUID'

    assert inspector.get_pk_constraint('reviews_preprocessed')['constrained_columns'] == ['review_id']
    [foreign_key] = inspector.get_foreign_keys('reviews_preprocessed')
    assert (
        foreign_key['name'], foreign_key['constrained_columns'], foreign_key['referred_table'],
        foreign_key['referred_columns'], foreign_key['options'].get('ondelete'),
    ) == (
        'fk_review_master_index_to_reviews_preprocessed', ['review_id'], 'review_master_index',
        ['review_id'], 'CASCADE',
    )
    unique_columns = [
        constraint['column_names'] for constraint in inspector.get_unique_constraints('reviews_preprocessed')
    ]
    assert ['platform_review_id'] in unique_columns
    checks = {
        constraint['name']: constraint['sqltext']
        for constraint in inspector.get_check_constraints('reviews_preprocessed')
    }
    assert set(checks) == {'ck_reviews_preprocessed_source_type', 'ck_reviews_preprocessed_silver_all_or_none'}


@pytest.mark.requires_db
def test_revision_0004_accepts_unbuilt_and_built_rows(test_db_session):
    conn = test_db_session.connection()
    unbuilt, built, empty = uuid7(), uuid7(), uuid7()
    for number, review_id in enumerate((unbuilt, built, empty)):
        _insert_master_index_row(conn, review_id, f'rp-0004-ok-{number}')
    _insert_preprocessed(conn, unbuilt, 'rp-0004-ok-0', refined_text='old')
    _insert_preprocessed(
        conn, built, 'rp-0004-ok-1', model_input_text='앱 [TEL]', display_text='앱 [TEL]', silver_version='1'
    )
    _insert_preprocessed(conn, empty, 'rp-0004-ok-2', model_input_text='', display_text='', silver_version='1')

    rows = conn.execute(
        text(
            "SELECT review_id, model_input_text, display_text, silver_version, source_type "
            "FROM reviews_preprocessed WHERE review_id IN (:a, :b, :c)"
        ),
        {'a': unbuilt, 'b': built, 'c': empty},
    ).all()
    assert {tuple(row) for row in rows} == {
        (unbuilt, None, None, None, 'APP_REVIEW'),
        (built, '앱 [TEL]', '앱 [TEL]', '1', 'APP_REVIEW'),
        (empty, '', '', '1', 'APP_REVIEW'),
    }


@pytest.mark.requires_db
@pytest.mark.parametrize(
    ('case', 'constraint'),
    [
        ('duplicate_review_id', 'reviews_preprocessed_pkey'),
        ('orphan_review_id', 'fk_review_master_index_to_reviews_preprocessed'),
        ('model_input_text_without_display_text', 'ck_reviews_preprocessed_silver_all_or_none'),
        ('model_input_text_without_silver_version', 'ck_reviews_preprocessed_silver_all_or_none'),
        ('silver_version_alone', 'ck_reviews_preprocessed_silver_all_or_none'),
        ('unknown_source_type', 'ck_reviews_preprocessed_source_type'),
    ],
)
def test_revision_0004_rejects_rows(test_db_session, case, constraint):
    conn = test_db_session.connection()
    review_id = uuid7()
    _insert_master_index_row(conn, review_id, f'rp-0004-{case}')
    built = {'model_input_text': 'text', 'display_text': 'text', 'silver_version': '1'}
    bad_rows = {
        'duplicate_review_id': [(review_id, 'rp-0004-dup-a', {}), (review_id, 'rp-0004-dup-b', {})],
        'orphan_review_id': [(uuid7(), 'rp-0004-orphan', {})],
        'model_input_text_without_display_text': [
            (review_id, 'rp-0004-half', {'model_input_text': 'text', 'silver_version': '1'})
        ],
        'model_input_text_without_silver_version': [
            (review_id, 'rp-0004-half', {'model_input_text': 'text', 'display_text': 'text'})
        ],
        'silver_version_alone': [(review_id, 'rp-0004-half', {'silver_version': '1'})],
        'unknown_source_type': [(review_id, 'rp-0004-source', {**built, 'source_type': 'SURVEY'})],
    }[case]

    with pytest.raises(IntegrityError) as exc_info:
        with test_db_session.begin_nested():
            for row_review_id, platform_review_id, columns in bad_rows:
                _insert_preprocessed(conn, row_review_id, platform_review_id, **columns)

    assert exc_info.value.orig.diag.constraint_name == constraint


@pytest.mark.requires_db
def test_revision_0004_cascades_a_review_delete_to_its_silver_row(test_db_session):
    conn = test_db_session.connection()
    review_id = uuid7()
    _insert_master_index_row(conn, review_id, 'rp-0004-cascade')
    _insert_preprocessed(conn, review_id, 'rp-0004-cascade', refined_text='text')

    conn.execute(text("DELETE FROM review_master_index WHERE review_id = :id"), {'id': review_id})

    assert conn.execute(
        text("SELECT count(*) FROM reviews_preprocessed WHERE review_id = :id"), {'id': review_id}
    ).scalar_one() == 0


@pytest.mark.requires_db
def test_revision_0004_down_and_up_again_touch_only_what_it_adds(test_db_engine, alembic_config):
    """upgrade -> downgrade -> upgrade: the downgrade removes exactly what the upgrade added.

    Existing rows survive both directions: the upgrade leaves their values alone and fills the
    new columns with NULL (source_type with its default).
    """
    review_id = uuid7()
    try:
        at_head = _table_shape(test_db_engine)
        command.downgrade(alembic_config, REVISION_BASE)
        at_base = _table_shape(test_db_engine)

        assert _alembic_version(test_db_engine) == REVISION_BASE
        assert set(at_head['columns']) - set(at_base['columns']) == SILVER_COLUMNS
        assert set(at_head['constraints']) - set(at_base['constraints']) == REVISION_0004_CONSTRAINTS
        assert set(at_head['indexes']) - set(at_base['indexes']) == {'reviews_preprocessed_pkey'}
        # nothing the upgrade did not add is changed by the downgrade
        assert {name: at_head['columns'][name] for name in at_base['columns']} == at_base['columns']
        assert {name: at_head['constraints'][name] for name in at_base['constraints']} == at_base['constraints']
        assert {name: at_head['indexes'][name] for name in at_base['indexes']} == at_base['indexes']

        with test_db_engine.begin() as conn:
            _insert_master_index_row(conn, review_id, 'rp-0004-roundtrip')
            _insert_preprocessed(conn, review_id, 'rp-0004-roundtrip', refined_text='v1 text')
        with test_db_engine.connect() as conn:
            before = conn.execute(
                text("SELECT refined_text, created_at, updated_at FROM reviews_preprocessed WHERE review_id = :id"),
                {'id': review_id},
            ).one()

        command.upgrade(alembic_config, REVISION_0004)
        assert _table_shape(test_db_engine) == at_head
        with test_db_engine.connect() as conn:
            after = conn.execute(
                text(
                    "SELECT refined_text, created_at, updated_at, model_input_text, display_text, "
                    "silver_version, source_type FROM reviews_preprocessed WHERE review_id = :id"
                ),
                {'id': review_id},
            ).one()
        assert tuple(after) == (*before, None, None, None, 'APP_REVIEW')

        command.downgrade(alembic_config, REVISION_BASE)
        assert _table_shape(test_db_engine) == at_base
        command.upgrade(alembic_config, REVISION_0004)
        assert _table_shape(test_db_engine) == at_head
    finally:
        command.upgrade(alembic_config, 'head')
        with test_db_engine.begin() as conn:
            conn.execute(text("DELETE FROM review_master_index WHERE review_id = :id"), {'id': review_id})
            conn.execute(text("DELETE FROM apps WHERE platform_app_id LIKE 'rp-0004-%'"))
    assert _table_shape(test_db_engine) == at_head


@pytest.mark.requires_db
@pytest.mark.parametrize('violation', ['duplicate_review_id', 'orphan_review_id'])
def test_revision_0004_upgrade_fails_on_violating_rows_and_leaves_them(
    test_db_engine, alembic_config, violation
):
    """Like the old 0002 (now in the base revision), the revision deletes nothing: the constraint fails and the transaction rolls back."""
    review_id = uuid7()
    rows = {
        'duplicate_review_id': [(review_id, 'rp-0004-dup-a'), (review_id, 'rp-0004-dup-b')],
        'orphan_review_id': [(review_id, 'rp-0004-ok'), (uuid7(), 'rp-0004-orphan')],
    }[violation]
    platform_review_ids = [platform_review_id for _, platform_review_id in rows]
    try:
        command.downgrade(alembic_config, REVISION_BASE)
        at_base = _table_shape(test_db_engine)
        with test_db_engine.begin() as conn:
            _insert_master_index_row(conn, review_id, f'rp-0004-{violation}')
            for row_review_id, platform_review_id in rows:
                _insert_preprocessed(conn, row_review_id, platform_review_id, refined_text=platform_review_id)

        with pytest.raises(IntegrityError):
            command.upgrade(alembic_config, REVISION_0004)

        assert _alembic_version(test_db_engine) == REVISION_BASE
        assert _table_shape(test_db_engine) == at_base
        with test_db_engine.connect() as conn:
            kept = conn.execute(
                text(
                    "SELECT review_id, platform_review_id, refined_text FROM reviews_preprocessed "
                    "WHERE platform_review_id = ANY(:pids)"
                ),
                {'pids': platform_review_ids},
            ).all()
        assert sorted(map(tuple, kept), key=lambda row: row[1]) == sorted(
            [(row_review_id, pid, pid) for row_review_id, pid in rows], key=lambda row: row[1]
        )
    finally:
        with test_db_engine.begin() as conn:
            conn.execute(
                text("DELETE FROM reviews_preprocessed WHERE platform_review_id = ANY(:pids)"),
                {'pids': platform_review_ids},
            )
            conn.execute(text("DELETE FROM review_master_index WHERE review_id = :id"), {'id': review_id})
            conn.execute(text("DELETE FROM apps WHERE platform_app_id LIKE 'rp-0004-%'"))
        command.upgrade(alembic_config, 'head')
    assert REVISION_0004_CONSTRAINTS <= set(_table_shape(test_db_engine)['constraints'])


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
