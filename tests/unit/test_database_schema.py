"""Test SQL Schema Validation (sql/schema_v4.sql)

This module only checks that sql/schema_v4.sql is there. The tests that validate the schema it
creates (extensions, ENUM types, tables, constraints, indexes) use a real PostgreSQL database and
are in ``tests/integration/test_database_schema_integration.py``.
"""

import pytest
from pathlib import Path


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


if __name__ == '__main__':
    pytest.main([__file__, '-v'])
