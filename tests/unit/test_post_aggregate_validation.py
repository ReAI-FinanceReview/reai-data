"""summary_null_rate threshold logic and its config value (S0-5), without a database.

The validator's checks against the real test database, summary_null_rate included, are in
``tests/integration/test_post_aggregate_validation_integration.py``.
"""

from pathlib import Path

import pytest
import yaml

from src.pipeline.post_aggregate_validation import (
    load_summary_null_rate_max,
    summary_null_rate_check,
)

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "crawler_config.yml"


def test_shipped_threshold_is_one_fifth():
    assert load_summary_null_rate_max(str(CONFIG_PATH)) == 0.2


@pytest.mark.parametrize(
    ("analyzed", "null", "passed"),
    [
        (10, 2, True),   # exactly the threshold is not "more than"
        (10, 3, False),
        (1, 1, False),
        (10, 0, True),
    ],
)
def test_warns_only_above_the_threshold(analyzed, null, passed):
    check = summary_null_rate_check(analyzed, null, 0.2)

    assert check.name == "summary_null_rate"
    assert check.severity == "warning"
    assert check.passed is passed
    assert check.metrics == {
        "analyzed_count": analyzed,
        "null_summary_count": null,
        "null_rate": pytest.approx(null / analyzed),
        "max_rate": 0.2,
    }
    assert (check.message is None) is passed


def test_warning_message_reports_ratio_and_counts():
    message = summary_null_rate_check(10, 3, 0.2).message

    assert "3/10" in message and "30.0%" in message and "20.0%" in message


def test_no_analyzed_review_is_not_a_warning():
    check = summary_null_rate_check(0, 0, 0.2)

    assert check.passed is True
    assert check.metrics["null_rate"] is None


def _config_with(tmp_path, value) -> str:
    config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    config["post_aggregate_validation"]["summary_null_rate_max"] = value
    path = tmp_path / "crawler_config.yml"
    path.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")
    return str(path)


@pytest.mark.parametrize("value", [None, "0.2", -0.1, 1.5, True])
def test_unusable_threshold_is_refused(tmp_path, value):
    with pytest.raises(ValueError, match="summary_null_rate_max"):
        load_summary_null_rate_max(_config_with(tmp_path, value))


def test_missing_threshold_has_no_coded_default(tmp_path):
    config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    del config["post_aggregate_validation"]
    path = tmp_path / "crawler_config.yml"
    path.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")

    with pytest.raises(KeyError):
        load_summary_null_rate_max(str(path))
