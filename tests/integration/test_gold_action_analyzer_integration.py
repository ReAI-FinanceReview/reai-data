"""Tests for the GoldActionAnalyzer LLM summary against the test database and a local API (S0)

Coverage:
- the Responses API request the summary role sends (effort, output cap, store=false, no sampling
  field), asserted on the body the local server recorded
- the single-ledger log payload {summary, role, usage, cost_usd, model_returned}
- an answer without output text, a client error and a server error (the log keeps the error class
  and the API's message), a banned summary model, an unreadable role config

The OpenAI API is ``openai_api_server`` from ``tests/conftest.py``: real HTTP on 127.0.0.1 that
replays ``tests/fixtures/llm_openai_responses_summary.json``. Expected values are read from that
JSON, so the tests keep working after the user-run live capture replaces it. The tests that need
neither are in ``tests/unit/test_gold_action_analyzer.py``.
"""

import copy
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml
from openai import BadRequestError, InternalServerError
from uuid6 import uuid7

from src.gold.action_analyzer import SUMMARY_INSTRUCTIONS, GoldActionAnalyzer
from src.gold.llm_roles import cost_usd, load_role
from src.models.apps import App
from src.models.enums import AnalysisStatusType, PlatformType, ProcessingStatusType
from src.models.llm_analysis_log import LLMAnalysisLog
from src.models.review_action_analysis import ReviewActionAnalysis
from src.models.review_master_index import ReviewMasterIndex
from src.models.review_preprocessed import ReviewPreprocessed

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = str(ROOT / "config" / "crawler_config.yml")
FIXTURE = ROOT / "tests" / "fixtures" / "llm_openai_responses_summary.json"
SAMPLING_FIELDS = ("temperature", "top_p", "top_k")
REVIEW_TEXT = "앱을 업데이트한 뒤로 로그인 화면에서 자꾸 멈춰서 송금을 못 하고 있어요"


class _Records(logging.Handler):
    """Collects the ERROR records of one logger while attached.

    Not ``caplog``: an ancestor pyproject.toml of a scratch worktree can switch pytest's logging
    plugin off (see tests/integration/test_appstore_rss_integration.py).
    """

    def __init__(self):
        super().__init__(logging.ERROR)
        self.messages = []

    def emit(self, record):
        self.messages.append(record.getMessage())


@pytest.fixture
def analyzer_errors():
    handler = _Records()
    logger = logging.getLogger("src.gold.action_analyzer")
    logger.addHandler(handler)
    yield handler.messages
    logger.removeHandler(handler)


def _fixture_body() -> dict:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def _fixture_text(body: dict) -> str:
    """The SDK's ``output_text``: every output_text part of every message item, joined."""
    return "".join(
        part["text"]
        for item in body["output"]
        if item["type"] == "message"
        for part in item["content"]
        if part["type"] == "output_text"
    )


@pytest.fixture
def api_env(openai_api_server, test_db_url, monkeypatch):
    """Point the analyzer's client at the local server with a dummy key, its DB at the test DB."""
    monkeypatch.setenv("OPENAI_BASE_URL", openai_api_server.base_url)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test-dummy-not-a-key")
    monkeypatch.setenv("DATABASE_URL", test_db_url)
    return openai_api_server


@pytest.fixture
def review_id(test_db_session):
    """One review with refined text; no app_reviews row, so the rating falls back to 3."""
    now = datetime.now(timezone.utc)
    app = App(
        app_id=uuid7(),
        platform_app_id=f"summary-test-{uuid7()}",
        platform_type=PlatformType.PLAYSTORE,
        name="Summary Test App",
    )
    rid = uuid7()
    platform_review_id = f"summary-review-{rid}"
    test_db_session.add(app)
    test_db_session.flush()
    test_db_session.add(
        ReviewMasterIndex(
            review_id=rid,
            app_id=app.app_id,
            platform_review_id=platform_review_id,
            platform_type=PlatformType.PLAYSTORE,
            review_created_at=now,
            ingested_at=now,
            processing_status=ProcessingStatusType.CLEANED,
            is_active=True,
            is_reply=False,
        )
    )
    test_db_session.flush()
    test_db_session.add(
        ReviewPreprocessed(review_id=rid, platform_review_id=platform_review_id, refined_text=REVIEW_TEXT)
    )
    test_db_session.flush()
    return rid


def _summary_log(session, review_id) -> LLMAnalysisLog:
    logs = (
        session.query(LLMAnalysisLog)
        .filter_by(source_table="review_action_analysis", source_record_id=str(review_id))
        .all()
    )
    assert len(logs) == 1
    return logs[0]


def _stored_summary(session, review_id):
    record = session.get(ReviewActionAnalysis, review_id)
    assert record is not None, "the review must still get its action-analysis row"
    return record.review_summary


@pytest.mark.requires_db
class TestSummaryRequest:
    def test_request_carries_the_role_params_and_no_sampling_field(
        self, api_env, test_db_session, review_id
    ):
        role = load_role("summary", CONFIG_PATH)

        assert GoldActionAnalyzer(CONFIG_PATH).process(test_db_session, review_id) is True

        assert len(api_env.requests) == 1
        request = api_env.requests[0]
        assert request["model"] == role.model
        assert request["reasoning"] == {"effort": role.reasoning_effort}
        assert request["max_output_tokens"] == role.max_output_tokens
        # Responses API stores by default; the old Chat Completions call stored nothing.
        assert request["store"] is False
        assert request["instructions"] == SUMMARY_INSTRUCTIONS
        assert REVIEW_TEXT in request["input"]
        assert [field for field in SAMPLING_FIELDS if field in request] == []

    def test_success_writes_the_single_ledger_payload(self, api_env, test_db_session, review_id):
        body = _fixture_body()
        role = load_role("summary", CONFIG_PATH)

        GoldActionAnalyzer(CONFIG_PATH).process(test_db_session, review_id)

        expected_text = _fixture_text(body).strip()
        expected_usage = {
            "input_tokens": body["usage"]["input_tokens"],
            "output_tokens": body["usage"]["output_tokens"],
            "reasoning_tokens": body["usage"]["output_tokens_details"]["reasoning_tokens"],
            "cached_tokens": body["usage"]["input_tokens_details"]["cached_tokens"],
        }
        log = _summary_log(test_db_session, review_id)
        assert log.model_name == role.model
        assert log.status == AnalysisStatusType.SUCCESS
        assert log.error_message is None
        assert json.loads(log.params) == {
            "reasoning": {"effort": role.reasoning_effort},
            "max_output_tokens": role.max_output_tokens,
            "store": False,
        }
        assert log.result_payload == {
            "summary": expected_text,
            "role": "summary",
            "usage": expected_usage,
            "cost_usd": pytest.approx(cost_usd(role.model, expected_usage, CONFIG_PATH)),
            "model_returned": body["model"],
        }
        assert log.result_payload["cost_usd"] > 0
        assert _stored_summary(test_db_session, review_id) == expected_text


@pytest.mark.requires_db
class TestSummaryFailures:
    def test_model_returned_is_what_the_api_answered(self, api_env, test_db_session, review_id):
        """A dated snapshot in the answer must be recorded as such (#17′), apart from the requested alias."""
        dated = copy.deepcopy(_fixture_body())
        dated["model"] = "gpt-6-luna-2026-11-20"
        api_env.push(200, dated)
        role = load_role("summary", CONFIG_PATH)

        GoldActionAnalyzer(CONFIG_PATH).process(test_db_session, review_id)

        log = _summary_log(test_db_session, review_id)
        assert log.model_name == role.model
        assert log.result_payload["model_returned"] == "gpt-6-luna-2026-11-20"

    def test_answer_without_output_text_is_a_failed_log(
        self, api_env, test_db_session, review_id, analyzer_errors
    ):
        empty = copy.deepcopy(_fixture_body())
        empty["status"] = "incomplete"
        empty["incomplete_details"] = {"reason": "max_output_tokens"}
        empty["output"] = []
        api_env.push(200, empty)

        assert GoldActionAnalyzer(CONFIG_PATH).process(test_db_session, review_id) is True

        assert len(api_env.requests) == 1  # an empty answer is not retried
        assert _stored_summary(test_db_session, review_id) is None
        log = _summary_log(test_db_session, review_id)
        assert log.status == AnalysisStatusType.FAILED
        assert log.error_message == "empty_output"
        # The call was billed, so the ledger keeps its usage and cost.
        assert log.result_payload["summary"] is None
        assert log.result_payload["usage"]["input_tokens"] == empty["usage"]["input_tokens"]
        assert log.result_payload["cost_usd"] is not None
        assert any("출력 텍스트 없음" in message for message in analyzer_errors)

    def test_client_error_is_not_retried_and_leaves_no_summary(
        self, api_env, test_db_session, review_id
    ):
        reason = "Unsupported value: 'reasoning.effort' does not support 'none' with this model."
        api_env.push(400, api_env.error_body(reason))

        assert GoldActionAnalyzer(CONFIG_PATH).process(test_db_session, review_id) is True

        assert len(api_env.requests) == 1
        assert _stored_summary(test_db_session, review_id) is None
        log = _summary_log(test_db_session, review_id)
        assert log.status == AnalysisStatusType.FAILED
        # The rejected parameter's reason, not a generic retry message.
        assert log.error_message.startswith(f"{BadRequestError.__name__}: ")
        assert reason in log.error_message

    def test_server_error_is_retried_then_leaves_no_summary(
        self, api_env, test_db_session, review_id, monkeypatch
    ):
        monkeypatch.setattr("time.sleep", lambda seconds: None)
        analyzer = GoldActionAnalyzer(CONFIG_PATH)
        # The analyzer's own attempts, each with the SDK's own retries on a 5xx.
        expected_requests = GoldActionAnalyzer._MAX_RETRIES * (analyzer._llm.max_retries + 1)
        for _ in range(expected_requests):
            api_env.push(500, api_env.error_body("server error", "server_error"))

        assert analyzer.process(test_db_session, review_id) is True

        assert len(api_env.requests) == expected_requests
        assert _stored_summary(test_db_session, review_id) is None
        log = _summary_log(test_db_session, review_id)
        assert log.status == AnalysisStatusType.FAILED
        # The last attempt's error, after every retry was spent.
        assert log.error_message.startswith(f"{InternalServerError.__name__}: ")
        assert "server error" in log.error_message

    def test_banned_summary_model_disables_the_call(
        self, api_env, test_db_session, review_id, tmp_path, analyzer_errors
    ):
        config = yaml.safe_load(Path(CONFIG_PATH).read_text(encoding="utf-8"))
        config["llm"]["roles"]["summary"]["model"] = "gpt-4o-mini"
        banned_config = tmp_path / "crawler_config.yml"
        banned_config.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")

        analyzer = GoldActionAnalyzer(str(banned_config))

        assert analyzer._llm is None
        assert any("'summary'" in message and "banned" in message for message in analyzer_errors)
        assert analyzer.process(test_db_session, review_id) is True
        assert api_env.requests == []
        assert _stored_summary(test_db_session, review_id) is None

    @pytest.mark.parametrize(
        "change",
        [
            pytest.param(lambda config: config["llm"]["roles"]["summary"].pop("max_output_tokens"),
                         id="no-role-key"),
            pytest.param(lambda config: config["llm"]["roles"].pop("summary"), id="no-role"),
            pytest.param(lambda config: config.pop("llm"), id="no-llm-section"),
            pytest.param(None, id="no-config-file"),
        ],
    )
    def test_unreadable_role_config_disables_the_call(
        self, api_env, test_db_session, review_id, tmp_path, analyzer_errors, change
    ):
        """A config error disables the summary with an error log instead of failing gold_analyze."""
        broken_config = tmp_path / "crawler_config.yml"
        if change is not None:
            config = yaml.safe_load(Path(CONFIG_PATH).read_text(encoding="utf-8"))
            change(config)
            broken_config.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")

        analyzer = GoldActionAnalyzer(str(broken_config))

        assert analyzer._llm is None
        assert any("'summary'" in message for message in analyzer_errors), analyzer_errors
        assert analyzer.process(test_db_session, review_id) is True
        assert api_env.requests == []
        assert _stored_summary(test_db_session, review_id) is None
