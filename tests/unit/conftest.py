"""Collection guard for tests/unit/: no test here may use a real service.

`./tests/run.sh unit` has to pass on a machine with no test database and no object storage. A
test under this folder whose fixture closure reaches a service fixture, or that carries a
service marker, stops the run before any test executes, naming the test and the reason, so it
moves to `tests/integration/` instead of failing later where the service is missing. git
follows renames, so a branch that edited an old `tests/test_<module>.py` can land its new tests,
service tests included, in `tests/unit/test_<module>.py` without a conflict; this guard catches
that. (git may pick the `_integration` half instead; a service-free test left there is not
checked here.)

The fixtures and markers themselves live in `tests/conftest.py`.
`tests/unit/test_unit_service_guard.py` checks that every fixture named below is still defined
there.

The guard reads the fixture closure pytest computes at collection. A fixture fetched at run time
with `request.getfixturevalue`, or code that reads `TEST_DATABASE_URL` itself, is not seen; a new
service fixture has to depend on `test_db_url` or be added below.
"""
from pathlib import Path

import pytest

# Fixtures that connect to a real service. Every database fixture depends on `test_db_url`.
SERVICE_FIXTURES = frozenset({"test_db_url", "oci_dev_storage"})
# Markers that declare a test needs a real service.
SERVICE_MARKERS = frozenset({"integration", "requires_db"})

UNIT_DIR = Path(__file__).resolve().parent


def service_reasons(item):
    """The service fixtures and markers that make `item` an integration test, sorted."""
    fixtures = SERVICE_FIXTURES.intersection(getattr(item, "fixturenames", ()))
    markers = SERVICE_MARKERS.intersection(mark.name for mark in item.iter_markers())
    return sorted(fixtures) + sorted(f"@pytest.mark.{name}" for name in markers)


def pytest_collection_modifyitems(config, items):
    misplaced = {}  # one line per test function; parametrized cases are listed once
    for item in items:
        if not item.path.resolve().is_relative_to(UNIT_DIR):
            continue
        reasons = service_reasons(item)
        if reasons:
            name = item.nodeid.split("[", 1)[0]
            misplaced.setdefault(name, f"  {name}: {', '.join(reasons)}")
    if misplaced:
        raise pytest.UsageError(
            "tests under tests/unit/ must not use a real service; move these to "
            "tests/integration/ (see tests/AGENTS.md):\n" + "\n".join(misplaced.values())
        )
