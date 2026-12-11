#!/usr/bin/env python3
"""Rebuild the Silver texts of reviews_preprocessed from app_reviews (Silver redesign S1).

Targets are the rows with model_input_text IS NULL or a silver_version other than the current
SILVER_VERSION. The logic is src.processing.silver_backfill; this script parses arguments, wires
the database, prints the report and maps it to an exit code.

    PYTHONPATH=. uv run python scripts/backfill_silver_text.py --dry-run
    PYTHONPATH=. uv run python scripts/backfill_silver_text.py --apply
"""
import argparse
import sys
from pathlib import Path

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from src.processing.silver_backfill import (  # noqa: E402
    DEFAULT_BATCH_SIZE,
    backfill_silver_text,
    format_report,
)
from src.utils.db_connector import DatabaseConnector  # noqa: E402

EXIT_OK = 0
EXIT_UNFILLED = 1
EXIT_USAGE = 2  # argparse's own exit code for a bad argument; nothing runs

EXIT_CODES_HELP = f"""\
exit codes:
  {EXIT_OK}  done (dry-run: counted; apply: every target with raw text rebuilt)
  {EXIT_UNFILLED}  some targets have no app_reviews row, so they could not be rebuilt
     (missing_raw); an unexpected error also exits 1, with a traceback
  {EXIT_USAGE}  bad arguments (argparse); nothing ran
"""


def _positive_int(value: str) -> int:
    number = int(value)
    if number < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {number}")
    return number


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Rebuild reviews_preprocessed.model_input_text / display_text from app_reviews.",
        epilog=EXIT_CODES_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--dry-run", action="store_true", help="count the targets only (read-only)")
    mode.add_argument("--apply", action="store_true", help="rebuild the targets")
    parser.add_argument(
        "--batch-size", type=_positive_int, default=DEFAULT_BATCH_SIZE,
        help=f"rows per UPDATE and commit (default {DEFAULT_BATCH_SIZE})",
    )
    parser.add_argument(
        "--config", default="config/crawler_config.yml", help="Path to crawler/config file."
    )
    return parser


def main(argv=None) -> int:
    args = build_arg_parser().parse_args(argv)
    report = backfill_silver_text(
        DatabaseConnector(args.config), apply=args.apply, batch_size=args.batch_size
    )
    print(format_report(report))
    return EXIT_UNFILLED if report.has_unfillable else EXIT_OK


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
