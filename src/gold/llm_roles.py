"""Gold Layer - LLM 역할 설정, 금지 모델, 비용 계산

``config/crawler_config.yml`` 의 ``llm`` 절을 읽는다.

- ``llm.roles.<역할>``: provider, model, reasoning_effort, max_output_tokens.
  샘플링 값(temperature, top_p, top_k)은 두지 않고 요청에 보내지도 않는다(#17′).
- ``llm.banned_model_prefixes``: 쓰지 않는 모델 계열(#54). 환경 변수로 덮어쓴 값까지
  포함한 **최종** 모델에 적용한다.
- ``llm.prices``: 모델별 단가(USD, 토큰 100만 개당). 호출 로그의 ``cost_usd`` 계산용.

YAML 키에는 코드 기본값이 없다. ``load_role`` 은 읽을 수 없는 설정 파일, 빠진 키, 쓸 수
없는 값을 모두 역할 이름을 담은 ``ValueError`` 로 끝낸다. 호출부는 그 ``ValueError`` 를 받아
LLM 호출만 끄고 스텝은 계속한다.
"""

from __future__ import annotations

import os
from dataclasses import dataclass
from numbers import Real
from typing import Iterable, Optional

import yaml

DEFAULT_CONFIG_PATH = "config/crawler_config.yml"

# 역할별 모델 덮어쓰기 환경 변수. dept_assign 의 DEPT_ASSIGN_MODEL 은 S0 이전부터 있던 이름이다.
MODEL_ENV = {"dept_assign": "DEPT_ASSIGN_MODEL"}

# S0 가 구현한 공급자. 다른 값을 적으면 설정이 반영된 것처럼 보이면서 OpenAI 로 호출되므로 막는다.
SUPPORTED_PROVIDERS = ("openai",)

# llm.prices 의 단가 단위(토큰 수)
PRICE_UNIT_TOKENS = 1_000_000

# llm.prices.<모델> 의 키. 모르는 키는 비용 계산에서 빠지므로 받지 않는다.
PRICE_KEYS = ("input", "cached_input", "output")

# 호출 로그 result_payload.usage 의 키
USAGE_KEYS = ("input_tokens", "output_tokens", "reasoning_tokens", "cached_tokens")

# 미세 조정 모델 id 의 접두어 (ft:<기반 모델>:<조직>::<id>)
FINE_TUNE_PREFIX = "ft:"


@dataclass(frozen=True)
class LLMRole:
    """한 역할의 호출 설정. ``model`` 은 환경 변수 덮어쓰기와 금지 검사를 거친 최종 값이다.

    ``price`` 는 검증을 거친 ``llm.prices[model]`` 이고, 단가표에 없는 모델이면 None 이다.
    """

    name: str
    provider: str
    model: str
    reasoning_effort: str
    max_output_tokens: int
    price: Optional[dict]

    def cost_usd(self, usage: Optional[dict]) -> Optional[float]:
        """토큰 사용량의 비용(USD). 설정을 다시 읽지 않으므로 과금된 호출 뒤에 실패하지 않는다."""
        return _cost(self.price, usage)


def load_llm_config(config_path: str = DEFAULT_CONFIG_PATH) -> dict:
    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)["llm"]


def banned_prefix(model: str, prefixes: Iterable) -> Optional[str]:
    """``model`` 이 걸리는 금지 접두어. 걸리지 않으면 None.

    비교 전에 id 를 정규화한다: 소문자로 바꾸고, 마지막 ``/`` 뒤만 보고(``<공급자>/<모델>``
    꼴의 공급자 접두어), 앞의 ``ft:`` 를 뗀다(``ft:<기반 모델>:<조직>::<id>`` 꼴의 미세 조정 id).
    """
    name = model.lower().rsplit("/", 1)[-1]
    if name.startswith(FINE_TUNE_PREFIX):
        name = name[len(FINE_TUNE_PREFIX):]
    for prefix in prefixes:
        if name.startswith(str(prefix).lower()):
            return str(prefix)
    return None


def load_role(role: str, config_path: str = DEFAULT_CONFIG_PATH) -> LLMRole:
    """역할 설정을 읽고 최종 모델과 단가를 정한다.

    Raises:
        ValueError: 읽을 수 없는 설정 파일, 빠진 키(``llm`` 절, 역할, 역할의 키, 단가표),
            매핑이 아닌 절, 없는 역할, 지원하지 않는 공급자, 쓸 수 없는 값이나 단가, 금지된
            최종 모델. 메시지에 역할 이름이 있다.
    """
    try:
        return _load_role(role, config_path)
    except (OSError, KeyError, TypeError) as exc:
        raise ValueError(
            f"llm role '{role}': config {config_path} is unusable ({type(exc).__name__}: {exc})"
        ) from exc


def _load_role(role: str, config_path: str) -> LLMRole:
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

    prefix = banned_prefix(model, llm["banned_model_prefixes"])
    if prefix is not None:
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
        price=_price(llm["prices"], model, f"llm role '{role}'"),
    )


def resolve_model(role: str, config_path: str = DEFAULT_CONFIG_PATH) -> str:
    """역할의 최종 모델. 금지된 모델이면 ``ValueError``."""
    return load_role(role, config_path).model


def request_params(role: LLMRole) -> dict:
    """Responses API 요청에 넣을 모델 인자. 샘플링 값은 넣지 않는다(#17′).

    ``store`` 는 False 다. Responses API 는 생략하면 응답을 저장하고(기본값 true), 옛 Chat
    Completions 호출은 저장하지 않았다(기본값 false).
    """
    return {
        "model": role.model,
        "reasoning": {"effort": role.reasoning_effort},
        "max_output_tokens": role.max_output_tokens,
        "store": False,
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

    ``load_role`` 과 같은 단가 검증(``_price``)과 계산(``_cost``)을 쓴다. 호출 경로의 비용은
    설정을 다시 읽지 않는 ``LLMRole.cost_usd`` 로 계산한다.
    """
    if usage is None:
        return None
    return _cost(_price(load_llm_config(config_path)["prices"], model, "cost_usd"), usage)


def _price(prices, model: str, owner: str) -> Optional[dict]:
    """검증한 ``llm.prices[model]``. 표에 없는 모델이면 None, 쓸 수 없는 항목이면 ``owner`` 를
    담은 ``ValueError``."""
    if not isinstance(prices, dict):
        raise ValueError(f"{owner}: llm.prices must be a mapping of model to prices")
    price = prices.get(model)
    if price is None:
        return None
    if (
        not isinstance(price, dict)
        or set(price) != set(PRICE_KEYS)
        # not (v >= 0) 은 NaN 도 거른다
        or any(isinstance(v, bool) or not isinstance(v, Real) or not v >= 0 for v in price.values())
    ):
        raise ValueError(
            f"{owner}: llm.prices['{model}'] must map exactly {', '.join(PRICE_KEYS)} "
            f"to non-negative numbers"
        )
    return dict(price)


def _cost(price: Optional[dict], usage: Optional[dict]) -> Optional[float]:
    """캐시된 입력은 ``cached_input`` 단가, 나머지 입력은 ``input`` 단가다. 추론 토큰은
    ``output_tokens`` 에 이미 들어 있어 출력 단가로 한 번만 센다."""
    if usage is None or price is None:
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
