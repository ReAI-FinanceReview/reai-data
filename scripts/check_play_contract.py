#!/usr/bin/env python3
"""Check the live Play reviews answer against what the client reads (Issue #137).

``playstore.contract_check.apps`` 의 앱마다 실제 Play 에서 첫 쪽(최신순)을 한 번 받아, 리뷰 클라이언트가
기대는 응답 모양이 그대로인지 본다. 결과는 JSON 한 줄(건수, 비율, 어긋난 항목)이고 원본 응답, 리뷰 본문,
작성자 이름은 출력하지 않는다. 기본 pytest 와 CI 에서는 돌지 않고 DAG 에도 없다. 앱당 요청은 한 번이고,
일시 오류일 때만 ``playstore.max_retries`` 번까지 다시 보낸다.

    python scripts/check_play_contract.py
    python scripts/check_play_contract.py --config config/crawler_config.yml
"""
import argparse
import json
import sys
from pathlib import Path

import yaml

ROOT = Path(__file__).parent.parent
sys.path.insert(0, str(ROOT))

from src.crawlers.play_contract_check import (  # noqa: E402
    STATUS_DRIFT,
    STATUS_INCONCLUSIVE,
    STATUS_OK,
    check_contract,
    load_settings,
)

EXIT_OK = 0
EXIT_DRIFT = 1
EXIT_USAGE = 2  # argparse's own exit code; also a config the check cannot use. Nothing is requested
EXIT_INCONCLUSIVE = 3

EXIT_CODES = {STATUS_OK: EXIT_OK, STATUS_DRIFT: EXIT_DRIFT, STATUS_INCONCLUSIVE: EXIT_INCONCLUSIVE}

EXIT_CODES_HELP = f"""\
exit codes:
  {EXIT_OK}  모든 앱의 첫 쪽이 계약대로다. skipped 칸(판정하지 않은 검사, 예를 들어 오래된 리뷰가 없는
     첫 쪽의 답변 비율)은 종료 코드를 바꾸지 않는다
  {EXIT_DRIFT}  계약이 어긋난 앱이 있다 (failures 칸). 쓸 수 없는 playstore.reviews_url 도 여기다.
     {EXIT_INCONCLUSIVE} 보다 우선한다. 예상하지 못한 예외도 traceback 과 함께 {EXIT_DRIFT} 로 끝나며, 그때는 JSON 줄이 없다
  {EXIT_USAGE}  인자가 잘못됐거나 설정을 쓸 수 없다: 파일이 없거나 읽히지 않음, YAML 오류, 검사 키 없음,
     값 오류 (null 블록, 빈 apps, apps 에 없는 reply_apps, 0~1 밖의 비율, page_size,
     global.delay_between_requests 등). 요청하지 않는다
  {EXIT_INCONCLUSIVE}  어긋난 앱은 없지만 응답을 하나도 읽지 못한 앱이 있다 (연결, timeout, HTTP 429/5xx,
     TLS, 재시도 뒤에도 남은 PlayGatewayError). 나중에 다시 실행한다. PlayGatewayError 가 여러 번의
     실행에 걸쳐 계속되면 계약 어긋남일 수 있다 (runbook: src/crawlers/AGENTS.md)
"""


def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Check the live Play reviews answer against what the client reads (Issue #137).",
        epilog=EXIT_CODES_HELP,
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "--config", default="config/crawler_config.yml", help="Path to crawler/config file."
    )
    return parser


def main(argv=None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)
    try:
        settings = load_settings(args.config)
    except (OSError, yaml.YAMLError, KeyError, ValueError) as exc:
        parser.error(f"{args.config}: 계약 점검 설정을 쓸 수 없다: {exc!r}")
    report = check_contract(settings)
    print(json.dumps(report.as_dict(), ensure_ascii=False))
    return EXIT_CODES[report.status]


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
