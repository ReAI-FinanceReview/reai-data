"""scripts/llm_smoke.py ``run_smoke`` against the local Responses API server (S0-4)

``run_smoke`` is the part of the paid smoke that talks to the API; here it talks to
``openai_api_server`` (real HTTP on 127.0.0.1, dummy key) instead, so the user's one paid run is
not the first time its request, report and fixture writing run. This module needs no database: it
is here because that server is used only from ``tests/integration``. The gate (nothing is sent
without ``REAI_LIVE_LLM=1``) is in ``tests/unit/test_llm_smoke_cli.py``.
"""

import copy
import importlib.util
import json
from pathlib import Path

import pytest
from openai import OpenAI

from src.gold.llm_roles import cost_usd, load_role

ROOT = Path(__file__).resolve().parents[2]
SCRIPT_PATH = ROOT / "scripts" / "llm_smoke.py"
CONFIG_PATH = str(ROOT / "config" / "crawler_config.yml")
DUMMY_KEY = "sk-test-dummy-not-a-key"
SAMPLING_FIELDS = ("temperature", "top_p", "top_k")


@pytest.fixture(autouse=True)
def _no_model_override(monkeypatch):
    """src.gold.action_analyzer loads the checkout's .env at import, so a DEPT_ASSIGN_MODEL there
    would otherwise decide every load_role("dept_assign") in this module. Tests that need an
    override set it themselves."""
    monkeypatch.delenv("DEPT_ASSIGN_MODEL", raising=False)


@pytest.fixture(scope="module")
def cli():
    spec = importlib.util.spec_from_file_location("_llm_smoke_cli_integration", SCRIPT_PATH)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


@pytest.fixture
def client(openai_api_server):
    return OpenAI(api_key=DUMMY_KEY, base_url=openai_api_server.base_url, max_retries=0)


def _with_text(body: dict, text: str) -> dict:
    body = copy.deepcopy(body)
    body["output"] = [{
        "type": "message", "id": "msg_smoke", "status": "completed", "role": "assistant",
        "content": [{"type": "output_text", "text": text, "annotations": [], "logprobs": []}],
    }]
    return body


def test_summary_smoke_reports_and_saves_the_raw_body(cli, client, openai_api_server, tmp_path):
    role = load_role("summary", CONFIG_PATH)
    fixture = tmp_path / "summary.json"

    code, report = cli.run_smoke(client, role, fixture, secret=DUMMY_KEY)

    assert code == cli.EXIT_OK
    request = openai_api_server.requests[0]
    assert len(openai_api_server.requests) == 1
    assert request["model"] == role.model
    assert request["reasoning"] == {"effort": role.reasoning_effort}
    assert request["max_output_tokens"] == role.max_output_tokens
    assert cli.SYNTHETIC_REVIEW in request["input"]
    assert [f for f in SAMPLING_FIELDS if f in request] == []

    body = openai_api_server.default
    assert report["model_returned"] == body["model"]
    assert report["usage"]["input_tokens"] == body["usage"]["input_tokens"]
    assert report["usage"]["output_tokens"] == body["usage"]["output_tokens"]
    assert report["cost_usd"] == pytest.approx(cost_usd(role.model, report["usage"], CONFIG_PATH))
    assert report["latency_seconds"] >= 0
    assert report["output_chars"] == len(report["output_text"]) > 0
    assert report["fixture_saved"] == str(fixture)
    saved = fixture.read_text(encoding="utf-8")
    assert json.loads(saved) == body
    assert DUMMY_KEY not in saved
    json.dumps(report, ensure_ascii=False)  # main() prints it as one JSON line


def test_dept_assign_smoke_sends_structured_output_and_saves_nothing(
    cli, client, openai_api_server, tmp_path
):
    role = load_role("dept_assign", CONFIG_PATH)
    openai_api_server.push(200, _with_text(
        openai_api_server.default,
        json.dumps({"org_id": "1", "reason": "로그인 장애", "confidence": 0.7}, ensure_ascii=False),
    ))

    code, report = cli.run_smoke(client, role, None, secret=DUMMY_KEY)

    assert code == cli.EXIT_OK
    request = openai_api_server.requests[0]
    assert request["text"]["format"]["type"] == "json_schema"
    assert request["reasoning"] == {"effort": role.reasoning_effort}
    assert [f for f in SAMPLING_FIELDS if f in request] == []
    assert report["parsed"] == {"org_id": "1", "reason": "로그인 장애", "confidence": 0.7}
    assert report["fixture_saved"] is None
    assert list(tmp_path.iterdir()) == []


def test_body_holding_the_key_is_not_saved(cli, client, openai_api_server, tmp_path):
    openai_api_server.push(200, _with_text(openai_api_server.default, f"echo {DUMMY_KEY}"))
    fixture = tmp_path / "summary.json"

    code, report = cli.run_smoke(
        client, load_role("summary", CONFIG_PATH), fixture, secret=DUMMY_KEY
    )

    assert code == cli.EXIT_FAILED
    assert "not saved" in report["error"]
    assert not fixture.exists()


def test_empty_output_fails_and_saves_nothing(cli, client, openai_api_server, tmp_path):
    empty = copy.deepcopy(openai_api_server.default)
    empty["output"] = []
    empty["status"] = "incomplete"
    empty["incomplete_details"] = {"reason": "max_output_tokens"}
    openai_api_server.push(200, empty)
    fixture = tmp_path / "summary.json"

    code, report = cli.run_smoke(
        client, load_role("summary", CONFIG_PATH), fixture, secret=DUMMY_KEY
    )

    assert code == cli.EXIT_FAILED
    assert report["output_chars"] == 0
    assert report["incomplete_details"] == {"reason": "max_output_tokens"}
    assert not fixture.exists()


def test_rejected_parameter_is_reported_once(cli, client, openai_api_server):
    """If the API rejects reasoning effort 'none', the user sees the status and message (one call)."""
    openai_api_server.push(400, openai_api_server.error_body("Unsupported value: 'reasoning.effort'"))

    code, report = cli.run_smoke(client, load_role("summary", CONFIG_PATH))

    assert code == cli.EXIT_FAILED
    assert report["status_code"] == 400
    assert "reasoning.effort" in report["error"]
    assert len(openai_api_server.requests) == 1
