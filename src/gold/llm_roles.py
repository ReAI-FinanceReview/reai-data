"""Gold Layer - LLM 역할 설정, 금지 모델, 비용 계산

``config/crawler_config.yml`` 의 ``llm`` 절을 읽는다.

- ``llm.roles.<역할>``: provider, model, reasoning_effort, max_output_tokens.
  샘플링 값(temperature, top_p, top_k)은 두지 않고 요청에 보내지도 않는다(#17′).
- ``llm.banned_model_prefixes``: 쓰지 않는 모델 계열(#54). 환경 변수로 덮어쓴 값까지
  포함한 **최종** 모델에 적용한다.
- ``llm.prices``: 모델별 단가(USD, 토큰 100만 개당). 호출 로그의 ``cost_usd`` 계산용.

YAML 키에는 코드 기본값이 없다. 빠진 키는 ``KeyError`` 로, 쓸 수 없는 값은 역할 이름을
담은 ``ValueError`` 로 끝난다.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Optional

import yaml

DEFAULT_CONFIG_PATH = "config/crawler_config.yml"

# 역할별 모델 덮어쓰기 환경 변수. dept_assign 의 DEPT_ASSIGN_MODEL 은 S0 이전부터 있던 이름이다.
MODEL_ENV = {"dept_assign": "DEPT_ASSIGN_MODEL"}

# S0 가 구현한 공급자. 다른 값을 적으면 설정이 반영된 것처럼 보이면서 OpenAI 로 호출되므로 막는다.
SUPPORTED_PROVIDERS = ("openai",)

# llm.prices 의 단가 단위(토큰 수)
PRICE_UNIT_TOKENS = 1_000_000

# 호출 로그 result_payload.usage 의 키
USAGE_KEYS = ("input_tokens", "output_tokens", "reasoning_tokens", "cached_tokens")


@dataclass(frozen=True)
class LLMRole:
    """한 역할의 호출 설정. ``model`` 은 환경 변수 덮어쓰기와 금지 검사를 거친 최종 값이다."""

    name: str
    provider: str
    model: str
    reasoning_effort: str
    max_output_tokens: int


def load_llm_config(config_path: str = DEFAULT_CONFIG_PATH) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)["llm"]


def load_role(role: str, config_path: str = DEFAULT_CONFIG_PATH) -> LLMRole:
    """역할 설정을 읽고 최종 모델을 정한다.

    Raises:
        ValueError: 없는 역할, 지원하지 않는 공급자, 쓸 수 없는 값, 금지된 최종 모델.
    """
    llm = load_llm_config(config_path)
    roles = llm["roles"]
    if role not in roles:
        raise ValueError(f"llm role '{role}' is not configured (known: {', '.join(sorted(roles))})")
    settings = roles[role]

    provider = settings["provider"]
    if provider not in SUPPORTED_PROVIDERS:
        raise ValueError(f"llm role '{role}': provider '{provider}' is not supported")

    effort = settings["reasoning_effort"]
    max_tokens = settings["max_output_tokens"]
    if not isinstance(effort, str) or not effort:
        raise ValueError(f"llm role '{role}': reasoning_effort must be a non-empty string")
    if isinstance(max_tokens, bool) or not isinstance(max_tokens, int) or max_tokens <= 0:
        raise ValueError(f"llm role '{role}': max_output_tokens must be a positive integer")

    env_name = MODEL_ENV.get(role)
    model = (os.getenv(env_name) if env_name else None) or settings["model"]
    if not isinstance(model, str) or not model:
        raise ValueError(f"llm role '{role}': model must be a non-empty string")

    for prefix in llm["banned_model_prefixes"]:
        if model.lower().startswith(str(prefix).lower()):
            source = f"env {env_name}" if env_name and os.getenv(env_name) else "config"
            raise ValueError(
                f"llm role '{role}': model '{model}' (from {source}) is banned "
                f"(prefix '{prefix}' in llm.banned_model_prefixes)"
            )

    return LLMRole(
        name=role,
        provider=provider,
        model=model,
        reasoning_effort=effort,
        max_output_tokens=max_tokens,
    )


def resolve_model(role: str, config_path: str = DEFAULT_CONFIG_PATH) -> str:
    """역할의 최종 모델. 금지된 모델이면 ``ValueError``."""
    return load_role(role, config_path).model


def request_params(role: LLMRole) -> dict:
    """Responses API 요청에 넣을 모델 인자. 샘플링 값은 넣지 않는다(#17′)."""
    return {
        "model": role.model,
        "reasoning": {"effort": role.reasoning_effort},
        "max_output_tokens": role.max_output_tokens,
    }


def extract_usage(response) -> Optional[dict]:
    """Responses API 응답의 토큰 사용량. 응답에 usage 가 없으면 None.

    ``reasoning_tokens`` 는 ``output_tokens`` 의, ``cached_tokens`` 는 ``input_tokens`` 의
    내역이다 (openai ``ResponseUsage``: "A detailed breakdown of the output/input tokens").
    """
    usage = getattr(response, "usage", None)
    if usage is None:
        return None
    output_details = getattr(usage, "output_tokens_details", None)
    input_details = getattr(usage, "input_tokens_details", None)
    return {
        "input_tokens": getattr(usage, "input_tokens", None),
        "output_tokens": getattr(usage, "output_tokens", None),
        "reasoning_tokens": getattr(output_details, "reasoning_tokens", None),
        "cached_tokens": getattr(input_details, "cached_tokens", None),
    }


def cost_usd(
    model: str, usage: Optional[dict], config_path: str = DEFAULT_CONFIG_PATH
) -> Optional[float]:
    """토큰 사용량의 비용(USD). 단가표에 없는 모델이거나 usage 가 없으면 None.

    캐시된 입력은 ``cached_input`` 단가, 나머지 입력은 ``input`` 단가다. 추론 토큰은
    ``output_tokens`` 에 이미 들어 있어 출력 단가로 한 번만 센다.
    """
    if usage is None:
        return None
    price = load_llm_config(config_path)["prices"].get(model)
    if price is None:
        return None
    input_tokens = usage.get("input_tokens") or 0
    cached = usage.get("cached_tokens") or 0
    output_tokens = usage.get("output_tokens") or 0
    total = (
        (input_tokens - cached) * price["input"]
        + cached * price["cached_input"]
        + output_tokens * price["output"]
    )
    return total / PRICE_UNIT_TOKENS
