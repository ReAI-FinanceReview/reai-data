"""Tests for scripts/backfill_app_version.py (Issue #125)

The script decides two things on its own: which stores ``--platform`` selects, and the exit code
(0 everything confirmed, 1 an app failed, 3 some targets unverified; 2 stays argparse's usage
error). This module checks an unknown ``--platform`` and the ``--help`` text; the runs of
``main()`` against the real test database and the local RSS and Play servers
(``backfill_config``) are in ``tests/integration/test_backfill_app_version_cli_integration.py``.

``scripts`` is not a package, so the module is loaded by file path, as in
``tests/unit/test_assign_dept_cli.py``.
"""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "backfill_app_version.py"


def _load_cli():
    spec = importlib.util.spec_from_file_location("_backfill_app_version_cli", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def cli():
    return _load_cli()


def test_rejects_an_unknown_platform_with_a_code_of_its_own(cli):
    """argparse exits 2 on a bad argument, so no backfill outcome may use 2."""
    with pytest.raises(SystemExit) as excinfo:
        cli.main(["--platform", "web"])

    assert excinfo.value.code == cli.EXIT_USAGE == 2
    assert excinfo.value.code not in (cli.EXIT_CONFIRMED, cli.EXIT_ERROR, cli.EXIT_UNVERIFIED)


def test_help_documents_the_exit_codes(cli):
    help_text = cli.build_arg_parser().format_help()

    for code in (cli.EXIT_CONFIRMED, cli.EXIT_ERROR, cli.EXIT_USAGE, cli.EXIT_UNVERIFIED):
        assert f"\n  {code}  " in help_text
