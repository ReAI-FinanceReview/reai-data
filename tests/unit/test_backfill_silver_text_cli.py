"""Tests for scripts/backfill_silver_text.py that need no service: the argument checks.

A bad command line exits 2 before any database connection. The runs against the test database
are in ``tests/integration/test_backfill_silver_text_cli_integration.py``.
"""

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "backfill_silver_text.py"


@pytest.fixture(scope="module")
def cli():
    spec = importlib.util.spec_from_file_location("_backfill_silver_text_cli", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.mark.parametrize(
    "argv",
    [
        [],  # a mode is required: no default that writes
        ["--dry-run", "--apply"],
        ["--dry-run", "--batch-size", "0"],
        ["--apply", "--batch-size", "x"],
    ],
)
def test_bad_arguments_exit_2_without_running(cli, argv, capsys):
    # argparse exits while parsing, before main() builds a DatabaseConnector.
    with pytest.raises(SystemExit) as exc_info:
        cli.main(argv)

    assert exc_info.value.code == cli.EXIT_USAGE == 2
    assert "usage:" in capsys.readouterr().err


def test_help_lists_the_exit_codes(cli, capsys):
    with pytest.raises(SystemExit) as exc_info:
        cli.main(["--help"])

    assert exc_info.value.code == 0
    out = capsys.readouterr().out
    assert "exit codes:" in out and "missing_raw" in out
