"""Tests for scripts/check_play_contract.py (Issue #137)

The script maps the contract check's verdict to an exit code: 0 the contract holds, 1 drift, 3 no
verdict because no answer could be read, with 1 winning over 3. A config the check cannot use is a
usage error, 2, as a bad argument is for argparse, and nothing is requested. It prints one JSON
line of counts, ratios and failures, never review text, user names or raw bodies.

``main()`` runs against the local Play server from conftest (``play_contract_config``), so no
request reaches the live store. ``scripts`` is not a package, so the module is loaded by file
path, as in ``tests/unit/test_backfill_app_version_cli.py``.
"""

import importlib.util
import json
import time
from datetime import timedelta
from pathlib import Path

import pytest
import yaml

from tests.conftest import PlayAnswer, PlayReviewsServer

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "check_play_contract.py"
CONFIG = yaml.safe_load((ROOT / "config" / "crawler_config.yml").read_text(encoding="utf-8"))
RPC_ID = CONFIG["playstore"]["reviews_rpc_id"]
ATTEMPTS = CONFIG["playstore"]["max_retries"] + 1
APP = "com.example.bank"
OTHER_APP = "com.example.other"
# old enough for the reply ratio (playstore.contract_check.reply_min_age_days), so every run judges it
REPLY_AGE = timedelta(days=CONFIG["playstore"]["contract_check"]["reply_min_age_days"] + 1)
AGED_AT = int(time.time()) - int(REPLY_AGE.total_seconds())
# ASCII, so a raw body carries them verbatim (json.dumps escapes Korean)
SECRET_TEXT = "secret review text that must not be printed"
SECRET_NAME = "SecretReviewerName"


def _load_cli():
    spec = importlib.util.spec_from_file_location("_check_play_contract_cli", SCRIPT_PATH)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture(scope="module")
def cli():
    return _load_cli()


def _items(play_review_item, count=10, **fields):
    values = {"content": SECRET_TEXT, "user_name": SECRET_NAME, "reply": SECRET_TEXT}
    values.update(fields)
    return [
        play_review_item(f"r{i}", "7.12.0", at=AGED_AT - i, replied_at=AGED_AT, **values)
        for i in range(count)
    ]


def _printed_report(capsys) -> dict:
    return json.loads(capsys.readouterr().out.strip().splitlines()[-1])


def test_exit_0_when_every_app_keeps_the_contract(
    cli, play_contract_config, play_reviews_server, play_review_item, capsys
):
    play_contract_config.set_check(apps=[APP, OTHER_APP], reply_apps=[APP])
    for app_id in (APP, OTHER_APP):
        play_reviews_server.set_reviews(app_id, _items(play_review_item))

    assert cli.main(["--config", play_contract_config.path]) == cli.EXIT_OK == 0
    report = _printed_report(capsys)
    assert report["status"] == "ok"
    assert [(app["app_id"], app["status"], app["reviews"]) for app in report["apps"]] == [
        (APP, "ok", 10), (OTHER_APP, "ok", 10),
    ]


def test_exit_1_when_an_optional_field_moved(
    cli, play_contract_config, play_reviews_server, play_review_item, capsys
):
    play_contract_config.set_check(apps=[APP], reply_apps=[])
    items = _items(play_review_item)
    for item in items:
        item[3], item[4] = item[4], None  # the review text moves one position to the left
    play_reviews_server.set_reviews(APP, items)

    assert cli.main(["--config", play_contract_config.path]) == cli.EXIT_DRIFT == 1
    [app] = _printed_report(capsys)["apps"]
    assert app["status"] == "drift" and app["filled"]["content"] == 0
    assert [failure.split(":")[0] for failure in app["failures"]] == ["content"]


def test_exit_3_when_no_answer_could_be_read(cli, play_contract_config, play_reviews_server, capsys):
    play_contract_config.set_check(apps=[APP], reply_apps=[])
    play_reviews_server.push(APP, *[PlayAnswer(status=503)] * ATTEMPTS)

    assert cli.main(["--config", play_contract_config.path]) == cli.EXIT_INCONCLUSIVE == 3
    report = _printed_report(capsys)
    assert report["status"] == "inconclusive"
    assert report["apps"][0]["failures"] == [f"PlayRequestError: {ATTEMPTS} attempts failed, last: HTTP 503"]


def test_exit_1_wins_over_3(cli, play_contract_config, play_reviews_server, capsys):
    play_contract_config.set_check(apps=[APP, OTHER_APP], reply_apps=[])
    play_reviews_server.push(APP, *[PlayAnswer(status=500)] * ATTEMPTS)  # no verdict
    play_reviews_server.push(OTHER_APP, PlayAnswer(status=404))  # drift

    assert cli.main(["--config", play_contract_config.path]) == 1
    report = _printed_report(capsys)
    assert [app["status"] for app in report["apps"]] == ["inconclusive", "drift"]


def test_exit_1_when_the_reviews_url_cannot_be_used(cli, play_contract_config, play_reviews_server, capsys):
    """A URL typo fails the same way on every run, so it is not exit 3 ("run again later")."""
    play_contract_config.set_check(apps=[APP], reply_apps=[])
    play_contract_config.config["playstore"]["reviews_url"] = play_reviews_server.url_template.replace(
        "http://", "unsupported://", 1
    )
    play_contract_config.write()

    assert cli.main(["--config", play_contract_config.path]) == cli.EXIT_DRIFT
    [app] = _printed_report(capsys)["apps"]
    assert app["failures"] == ["PlayReviewsError: unusable request or redirect URL: InvalidSchema"]
    assert play_reviews_server.connections == 0


@pytest.mark.parametrize("answer, error", [
    pytest.param(
        f"{SECRET_NAME} wrote {SECRET_TEXT}\r\n\r\n", "ConnectionError(ProtocolError(BadStatusLine))",
        id="bad_status_line",
    ),
    pytest.param(
        f"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n{SECRET_NAME} {SECRET_TEXT}\r\n",
        "ChunkedEncodingError(ProtocolError(InvalidChunkLength))", id="bad_chunk_size_line",
    ),
])
def test_received_bytes_of_a_transport_failure_reach_neither_output_nor_logs(
    cli, play_contract_config, raw_answer_server, capsys, play_logs, answer, error
):
    raw_answer_server.answer = answer.encode()
    play_contract_config.set_check(apps=[APP], reply_apps=[])
    play_contract_config.config["playstore"]["reviews_url"] = raw_answer_server.url_template
    play_contract_config.write()

    assert cli.main(["--config", play_contract_config.path]) == cli.EXIT_INCONCLUSIVE
    captured = capsys.readouterr()
    [app] = json.loads(captured.out.strip().splitlines()[-1])["apps"]
    assert app["failures"] == [f"PlayRequestError: {ATTEMPTS} attempts failed, last: {error}"]
    assert "Play 응답 계약 점검" in play_logs.text  # the summary line was captured, so the logs were read
    for secret in (SECRET_TEXT, SECRET_NAME):
        assert secret not in captured.out + captured.err + play_logs.text


def test_exit_2_for_a_bad_argument(cli, play_reviews_server):
    with pytest.raises(SystemExit) as exited:
        cli.main(["--no-such-flag"])
    assert exited.value.code == cli.EXIT_USAGE == 2
    assert play_reviews_server.requests == []


@pytest.mark.parametrize("break_config", [
    pytest.param(lambda play: play["contract_check"].pop("min_filled_ratio"), id="missing_key"),
    pytest.param(lambda play: play["contract_check"].update(apps=[]), id="no_apps"),
    pytest.param(lambda play: play.update(contract_check=None), id="null_block"),
    pytest.param(lambda play: play["contract_check"].update(apps=None), id="null_apps"),
    pytest.param(
        lambda play: play["contract_check"].update(reply_apps=["com.example.typo"]), id="reply_app_not_in_apps"
    ),
    pytest.param(lambda play: play["contract_check"].update(min_reply_ratio="0.3"), id="ratio_text"),
    pytest.param(lambda play: play["contract_check"].update(min_reply_ratio=10**309), id="ratio_int_beyond_float"),
    pytest.param(lambda play: play["contract_check"].update(reply_min_age_days=10**6), id="age_past_the_calendar"),
])
def test_exit_2_when_the_config_cannot_drive_the_check(
    cli, play_contract_config, play_reviews_server, capsys, break_config
):
    break_config(play_contract_config.config["playstore"])
    play_contract_config.write()

    with pytest.raises(SystemExit) as exited:
        cli.main(["--config", play_contract_config.path])
    assert exited.value.code == cli.EXIT_USAGE
    assert "계약 점검 설정을 쓸 수 없다" in capsys.readouterr().err
    assert play_reviews_server.requests == []


def test_exit_2_when_the_delay_between_apps_cannot_be_slept(cli, play_contract_config, play_reviews_server, capsys):
    """time.sleep would raise only after the first app's live request."""
    play_contract_config.config["global"]["delay_between_requests"] = "slow"
    play_contract_config.write()

    with pytest.raises(SystemExit) as exited:
        cli.main(["--config", play_contract_config.path])
    assert exited.value.code == cli.EXIT_USAGE
    assert "global.delay_between_requests" in capsys.readouterr().err
    assert play_reviews_server.requests == []


@pytest.mark.parametrize("write_config, error", [
    pytest.param(None, "FileNotFoundError", id="missing_file"),
    pytest.param("playstore: [unclosed\n", "ParserError", id="yaml_error"),
])
def test_exit_2_when_the_config_file_cannot_be_read(cli, tmp_path, play_reviews_server, capsys, write_config, error):
    path = tmp_path / "crawler_config.yml"
    if write_config is not None:
        path.write_text(write_config, encoding="utf-8")

    with pytest.raises(SystemExit) as exited:
        cli.main(["--config", str(path)])
    assert exited.value.code == cli.EXIT_USAGE
    assert error in capsys.readouterr().err
    assert play_reviews_server.requests == []


def _no_prefix_body(play_review_item):
    """A batchexecute answer without the )]}' prefix; a name sits in its first 80 characters."""
    item = play_review_item("r", user_name=SECRET_NAME)
    body = PlayReviewsServer.envelope(RPC_ID, PlayReviewsServer.page_payload([item], None))
    return body[len(PlayReviewsServer.PREFIX):]


def _inline_payload_body(play_review_item):
    """The reviews inline in the wrb.fr entry instead of as a JSON string."""
    entry = ["wrb.fr", RPC_ID, [_items(play_review_item, count=1)], None, None, None, "generic"]
    return PlayReviewsServer.PREFIX + json.dumps([entry])


@pytest.mark.parametrize("scenario", ["full_page", "wrong_type", "unpaired_reply", "no_prefix", "inline_payload"])
def test_output_and_logs_carry_no_review_text_user_name_or_body(
    cli, play_contract_config, play_reviews_server, play_review_item, capsys, play_logs, scenario
):
    play_contract_config.set_check(apps=[APP], reply_apps=[])
    raw_bodies = {"no_prefix": _no_prefix_body, "inline_payload": _inline_payload_body}
    if scenario in raw_bodies:
        body = raw_bodies[scenario](play_review_item)
        assert SECRET_NAME in body  # the answer carries a name the output must not show
        play_reviews_server.push(APP, PlayAnswer(body=body))
    else:
        items = _items(play_review_item)
        if scenario == "wrong_type":
            items[0][6] = SECRET_TEXT  # a text where thumbsUpCount belongs
        if scenario == "unpaired_reply":
            items[0][7][2] = None  # the reply (SECRET_TEXT) loses its time
        play_reviews_server.set_reviews(APP, items)

    code = cli.main(["--config", play_contract_config.path])

    captured = capsys.readouterr()
    printed = captured.out + captured.err + play_logs.text
    assert "Play 응답 계약 점검" in play_logs.text  # the summary line was captured, so the logs were read
    assert (code, json.loads(captured.out.strip().splitlines()[-1])["status"]) == (
        (0, "ok") if scenario == "full_page" else (1, "drift")
    )
    for secret in (SECRET_TEXT, SECRET_NAME, "wrb.fr"):  # "wrb.fr" marks a quoted raw body
        assert secret not in printed
