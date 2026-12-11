#!/usr/bin/env python3
"""User-run live smoke for one LLM role (S0-4). Paid: an agent prepares it, the user runs it.

``llm.roles.<role>`` 설정 그대로 실제 OpenAI Responses API 에 합성 한국어 문장 하나를 보내고(리뷰 본문은
쓰지 않는다), 돌아온 모델, 토큰 사용량, cost_usd, 지연 시간, 출력 길이를 JSON 한 줄로 출력한다.
``REAI_LIVE_LLM=1`` 이 아니면 아무것도 보내지 않는다. 이 스위치는 실행할 때마다 셸에서 준다. 저장소 ``.env`` 에
적혀 있으면 거부한다(``src.gold.action_analyzer`` 가 import 때 그 파일을 읽어 관문보다 먼저 환경에 넣기 때문이다).
재시도하지 않으므로 호출은 한 번이다.
``--save-fixture`` 는 응답 본문(raw JSON)을 그대로 저장한다. 헤더는 저장하지 않고, 본문에 API 키가
들어 있으면 저장하지 않는다. 키는 ``OPENAI_API_KEY`` 하나만 쓴다.

    REAI_LIVE_LLM=1 PYTHONPATH=. .venv/bin/python scripts/llm_smoke.py --role summary \\
        --save-fixture tests/fixtures/llm_openai_responses_summary.json
    REAI_LIVE_LLM=1 PYTHONPATH=. .venv/bin/python scripts/llm_smoke.py --role dept_assign
"""
import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import Optional

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from dotenv import dotenv_values  # noqa: E402
from openai import APIError, OpenAI  # noqa: E402

from src.gold.action_analyzer import SUMMARY_INSTRUCTIONS  # noqa: E402
from src.gold.dept_assigner import _LLM_INSTRUCTIONS, UNCLASSIFIED, DeptChoice  # noqa: E402
from src.gold.llm_roles import (  # noqa: E402
    DEFAULT_CONFIG_PATH,
    LLMRole,
    extract_usage,
    load_role,
    request_params,
)

LIVE_ENV = "REAI_LIVE_LLM"
API_KEY_ENV = "OPENAI_API_KEY"
# The import of src.gold.action_analyzer above loads this file into os.environ, so main() refuses a
# LIVE_ENV that this file sets: the paid-call switch has to come from the shell, per run.
DOTENV_PATH = ROOT / ".env"
REQUEST_TIMEOUT_SECONDS = 60.0

EXIT_OK = 0
EXIT_FAILED = 1  # the call failed, answered without output, or the fixture could not be saved safely
EXIT_USAGE = 2  # argparse's own code; also not live, no key, an unknown or banned role. Nothing was sent

EXIT_CODES_HELP = f"""\
exit codes:
  {EXIT_OK}  호출이 성공했고 출력이 있다 (dept_assign 은 구조화 응답까지 읽혔다)
  {EXIT_FAILED}  호출이 실패했거나(HTTP 오류, 연결) 출력이 비었거나, 응답 본문에 키가 있어 픽스처를 저장하지 않았다
  {EXIT_USAGE}  인자 오류, {LIVE_ENV}=1 아님(저장소 .env 에 적힌 값 포함), {API_KEY_ENV} 없음, 없는 역할이나 금지된 모델. 아무것도 보내지 않았다
"""

# 실제 리뷰가 아닌 합성 문장. 리뷰 본문은 이 스크립트를 거쳐 밖으로 나가지 않는다.
SYNTHETIC_REVIEW = "앱을 업데이트한 뒤로 로그인 화면에서 자꾸 멈춰서 송금을 못 하고 있어요."
# dept_assign 프롬프트와 같은 모양(LLMAssigner.build_prompt)의 합성 입력. 부서도 합성이다.
SYNTHETIC_DEPT_PROMPT = "\n".join([
    "<review>",
    SYNTHETIC_REVIEW,
    "</review>",
    "별점: 1",
    "\n후보 부서:",
    "- 1 | 디지털채널부 | 모바일 앱 로그인과 화면 장애 [키워드 일치: 로그인]",
    "- 2 | 수신상품부 | 예금과 적금 상품",
])


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Paid live smoke for one LLM role; sends nothing unless REAI_LIVE_LLM=1.",
        epilog=EXIT_CODES_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--role", required=True, help="llm.roles 의 역할 (summary, dept_assign)")
    parser.add_argument("--config", default=DEFAULT_CONFIG_PATH, help="YAML 설정 경로")
    parser.add_argument("--save-fixture", type=Path, help="응답 본문(raw JSON)을 저장할 경로")
    return parser


def _send(client, role: LLMRole):
    """Responses API 호출 한 번. dept_assign 은 운영과 같이 구조화 출력(parse)으로 보낸다."""
    if role.name == "dept_assign":
        return client.responses.with_raw_response.parse(
            **request_params(role),
            instructions=_LLM_INSTRUCTIONS.format(unclassified=UNCLASSIFIED),
            input=SYNTHETIC_DEPT_PROMPT,
            text_format=DeptChoice,
        )
    return client.responses.with_raw_response.create(
        **request_params(role),
        instructions=SUMMARY_INSTRUCTIONS,
        input=f"리뷰: {SYNTHETIC_REVIEW}",
    )


def run_smoke(
    client,
    role: LLMRole,
    save_fixture: Optional[Path] = None,
    secret: Optional[str] = None,
) -> tuple[int, dict]:
    """한 번 호출하고 (종료 코드, 보고) 를 돌려준다. ``secret`` 이 응답 본문에 있으면 저장하지 않는다."""
    report = {
        "role": role.name,
        "model_requested": role.model,
        "reasoning_effort": role.reasoning_effort,
        "max_output_tokens": role.max_output_tokens,
    }
    started = time.monotonic()
    try:
        raw = _send(client, role)
    except APIError as exc:
        report["latency_seconds"] = round(time.monotonic() - started, 3)
        report["error"] = f"{type(exc).__name__}: {exc}"
        report["status_code"] = getattr(exc, "status_code", None)
        return EXIT_FAILED, report
    report["latency_seconds"] = round(time.monotonic() - started, 3)

    response = raw.parse()
    output = (response.output_text or "").strip()
    usage = extract_usage(response)
    report.update(
        model_returned=getattr(response, "model", None),
        status=getattr(response, "status", None),
        incomplete_details=(
            response.incomplete_details.model_dump() if getattr(response, "incomplete_details", None) else None
        ),
        usage=usage,
        cost_usd=role.cost_usd(usage),
        output_chars=len(output),
        output_text=output,
    )
    ok = bool(output)
    if role.name == "dept_assign":
        parsed = getattr(response, "output_parsed", None)
        report["parsed"] = parsed.model_dump() if parsed is not None else None
        ok = ok and parsed is not None

    report["fixture_saved"] = None
    if save_fixture is not None and ok:
        body = raw.text
        if secret and secret in body:
            report["error"] = "the response body contains the API key; fixture not saved"
            return EXIT_FAILED, report
        save_fixture.write_text(body, encoding="utf-8")
        report["fixture_saved"] = str(save_fixture)

    return (EXIT_OK if ok else EXIT_FAILED), report


def main(argv=None) -> int:
    args = build_arg_parser().parse_args(argv)
    if os.environ.get(LIVE_ENV) != "1":
        print(f"refused: {LIVE_ENV}=1 is not set; this is a paid call, so nothing was sent", file=sys.stderr)
        return EXIT_USAGE
    if LIVE_ENV in dotenv_values(DOTENV_PATH):
        print(f"refused: the checkout's .env sets {LIVE_ENV}; give it per run in the shell instead; "
              "nothing was sent", file=sys.stderr)
        return EXIT_USAGE
    try:
        role = load_role(args.role, args.config)
    except ValueError as exc:
        print(f"refused: {exc!r}; nothing was sent", file=sys.stderr)
        return EXIT_USAGE
    api_key = os.environ.get(API_KEY_ENV)
    if not api_key:
        print(f"refused: {API_KEY_ENV} is not set; nothing was sent", file=sys.stderr)
        return EXIT_USAGE

    client = OpenAI(
        api_key=api_key,
        base_url=os.getenv("OPENAI_BASE_URL"),
        timeout=REQUEST_TIMEOUT_SECONDS,
        max_retries=0,
    )
    code, report = run_smoke(client, role, args.save_fixture, secret=api_key)
    print(json.dumps(report, ensure_ascii=False))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
