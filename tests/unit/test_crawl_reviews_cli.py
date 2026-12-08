"""Tests for scripts/crawl_reviews.py (Issue #127)

The DAG runs this script once per store (``--store appstore`` / ``--store playstore``) and reads
only its exit code: 0 when the step succeeded, 1 when it failed; 2 stays argparse's usage error.
This module checks the usage error; the runs of ``main()`` against the real test database and the
local RSS and Play servers are in ``tests/integration/test_crawl_reviews_cli_integration.py``.

``scripts`` is not a package, so the module is loaded by file path, as in
``tests/unit/test_backfill_app_version_cli.py``.
"""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "crawl_reviews.py"


def _load_cli():
    spec = importlib.util.spec_from_file_location("_crawl_reviews_cli", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def cli():
    return _load_cli()


def test_rejects_an_unknown_store_with_argparse_usage_error(cli):
    with pytest.raises(SystemExit) as exc_info:
        cli.build_arg_parser().parse_args(["--store", "unified"])

    assert exc_info.value.code == 2
