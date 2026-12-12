"""The guard in tests/unit/conftest.py that keeps service-backed tests out of tests/unit/.

The behaviour cases copy the real guard into a small tests/ tree under tmp_path and run pytest on
it in a subprocess, so the hook runs exactly as it does in `./tests/run.sh unit`. A `pytest.ini`
at the top of that tree stops pytest from picking up a config file from a directory above it,
and the subprocess gets no `PYTEST_*` variable (such as `PYTEST_ADDOPTS`) from the outer run.
"""
import ast
import importlib.util
import os
import shutil
import subprocess
import sys
import textwrap
from pathlib import Path

import pytest


ROOT = Path(__file__).resolve().parents[2]
GUARD = ROOT / "tests" / "unit" / "conftest.py"
SHARED_CONFTEST = ROOT / "tests" / "conftest.py"

# Stand-ins for the shared fixtures, under the names the guard looks for. Nothing connects.
FAKE_SHARED_CONFTEST = '''
import pytest


@pytest.fixture
def test_db_url():
    return "postgresql://unused"


@pytest.fixture
def db_session(test_db_url):
    return test_db_url


@pytest.fixture
def oci_dev_storage():
    return "unused"


def pytest_configure(config):
    config.addinivalue_line("markers", "integration: integration test")
    config.addinivalue_line("markers", "requires_db: needs the database")
'''

MISPLACED_MODULE = '''
import pytest


def test_plain(tmp_path):
    pass


def test_direct(test_db_url):
    pass


def test_indirect(db_session):
    pass


def test_storage(oci_dev_storage):
    pass


@pytest.mark.usefixtures("test_db_url")
def test_usefixtures():
    pass


@pytest.mark.requires_db
def test_marker():
    pass


@pytest.mark.parametrize("n", [1, 2])
def test_parametrized(n, db_session):
    pass


@pytest.mark.integration
class TestMarkedClass:
    def test_inherits_marker(self):
        pass
'''


def _load_guard():
    spec = importlib.util.spec_from_file_location("unit_service_guard", GUARD)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def _fixture_names(path):
    """Names of the functions in `path` decorated with `pytest.fixture`, bare or called."""
    names = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.FunctionDef):
            for decorator in node.decorator_list:
                target = decorator.func if isinstance(decorator, ast.Call) else decorator
                if ast.unparse(target) == "pytest.fixture":
                    names.add(node.name)
    return names


def _run_pytest(tmp_path, files, *args):
    tests = tmp_path / "tests"
    (tests / "unit").mkdir(parents=True)
    (tests / "integration").mkdir()
    (tmp_path / "pytest.ini").write_text("[pytest]\n", encoding="utf-8")
    (tests / "conftest.py").write_text(FAKE_SHARED_CONFTEST, encoding="utf-8")
    shutil.copy(GUARD, tests / "unit" / "conftest.py")
    for name, body in files.items():
        (tmp_path / name).write_text(textwrap.dedent(body), encoding="utf-8")
    return subprocess.run(
        [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", *args],
        cwd=tmp_path,
        env={name: value for name, value in os.environ.items() if not name.startswith("PYTEST_")},
        capture_output=True,
        text=True,
        timeout=120,
    )


def test_every_service_fixture_is_still_defined_in_the_shared_conftest():
    # A renamed or removed fixture would drop out of the guard without any test failing.
    missing = _load_guard().SERVICE_FIXTURES - _fixture_names(SHARED_CONFTEST)
    assert not missing, (
        f"tests/conftest.py no longer defines {sorted(missing)}; "
        "update SERVICE_FIXTURES in tests/unit/conftest.py"
    )


@pytest.mark.parametrize("extra_args", [[], ["--collect-only"]], ids=["run", "collect-only"])
def test_unit_tests_that_reach_a_service_stop_the_run_and_are_named(tmp_path, extra_args):
    result = _run_pytest(tmp_path, {"tests/unit/test_sample.py": MISPLACED_MODULE}, *extra_args, "tests/unit")

    assert result.returncode == pytest.ExitCode.USAGE_ERROR, result.stdout + result.stderr
    lines = result.stderr.splitlines()
    expected = {
        "test_direct": "test_db_url",
        "test_indirect": "test_db_url",
        "test_storage": "oci_dev_storage",
        "test_usefixtures": "test_db_url",
        "test_marker": "@pytest.mark.requires_db",
        "test_parametrized": "test_db_url",
        "TestMarkedClass::test_inherits_marker": "@pytest.mark.integration",
    }
    for name, reason in expected.items():
        assert f"  tests/unit/test_sample.py::{name}: {reason}" in lines, result.stderr
    assert "test_plain" not in result.stderr
    assert result.stderr.count("test_parametrized") == 1
    assert "passed" not in result.stdout


def test_service_tests_under_integration_and_plain_unit_tests_still_run(tmp_path):
    result = _run_pytest(
        tmp_path,
        {
            "tests/unit/test_plain.py": '''
                def test_plain(tmp_path):
                    pass
            ''',
            "tests/integration/test_db.py": '''
                import pytest


                @pytest.mark.requires_db
                def test_db(db_session, oci_dev_storage):
                    pass
            ''',
        },
        "tests",
    )

    assert result.returncode == pytest.ExitCode.OK, result.stdout + result.stderr
    assert "2 passed" in result.stdout
