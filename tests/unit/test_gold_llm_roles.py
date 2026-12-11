"""Tests for src/gold/llm_roles.py (S0: retire the old summary/assignment model)

Coverage:
- the shipped ``llm`` section of config/crawler_config.yml (roles, ban list, price table)
- load_role / resolve_model: env override, the ban on the resolved model, unknown role, bad values,
  every unreadable config (missing file, section or key, non-mapping) as a ValueError naming the role
- banned_prefix: the id is normalized (case, ``ft:``, ``provider/``) before the prefix check
- request_params never carries a sampling field (#17′) and asks OpenAI not to store the response
- extract_usage on the SDK's own usage type, cost_usd against hand-computed values
- the price resolved and validated once by load_role, and LLMRole.cost_usd on it
"""

import math
from pathlib import Path

import pytest
import yaml
from openai.types.responses import Response
from openai.types.responses.response_usage import (
    InputTokensDetails,
    OutputTokensDetails,
    ResponseUsage,
)

from src.gold.llm_roles import (
    LLMRole,
    banned_prefix,
    cost_usd,
    extract_usage,
    load_llm_config,
    load_role,
    request_params,
    resolve_model,
)

ROOT = Path(__file__).resolve().parents[2]
CONFIG_PATH = ROOT / "config" / "crawler_config.yml"
SAMPLING_FIELDS = ("temperature", "top_p", "top_k")
LUNA_PRICE = {"input": 0.10, "cached_input": 0.01, "output": 0.50}


@pytest.fixture(autouse=True)
def _no_model_override(monkeypatch):
    monkeypatch.delenv("DEPT_ASSIGN_MODEL", raising=False)


def _config_with(tmp_path, change) -> str:
    """The shipped config with ``change(llm_section)`` applied, written under tmp_path."""
    config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
    change(config["llm"])
    path = tmp_path / "crawler_config.yml"
    path.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")
    return str(path)


class TestShippedConfig:
    def test_both_roles_use_the_replacement_model_without_reasoning(self):
        for role in ("summary", "dept_assign"):
            assert load_role(role, str(CONFIG_PATH)) == LLMRole(
                name=role,
                provider="openai",
                model="gpt-6-luna",
                reasoning_effort="none",
                max_output_tokens=300,
                price=LUNA_PRICE,
            )

    def test_ban_list_and_price_table(self):
        llm = load_llm_config(str(CONFIG_PATH))
        assert llm["banned_model_prefixes"] == ["gpt-4", "gpt-5", "chatgpt-"]
        assert llm["prices"]["gpt-6-luna"] == LUNA_PRICE

    def test_no_role_carries_a_sampling_field(self):
        for settings in load_llm_config(str(CONFIG_PATH))["roles"].values():
            assert not set(SAMPLING_FIELDS) & set(settings)


class TestResolveModel:
    def test_returns_the_role_model(self):
        assert resolve_model("summary", str(CONFIG_PATH)) == "gpt-6-luna"
        assert resolve_model("dept_assign", str(CONFIG_PATH)) == "gpt-6-luna"

    def test_env_override_applies_to_dept_assign(self, monkeypatch):
        monkeypatch.setenv("DEPT_ASSIGN_MODEL", "gpt-6.1-terra")

        assert resolve_model("dept_assign", str(CONFIG_PATH)) == "gpt-6.1-terra"
        # The override belongs to dept_assign only.
        assert resolve_model("summary", str(CONFIG_PATH)) == "gpt-6-luna"

    def test_empty_env_override_falls_back_to_the_config(self, monkeypatch):
        monkeypatch.setenv("DEPT_ASSIGN_MODEL", "")

        assert resolve_model("dept_assign", str(CONFIG_PATH)) == "gpt-6-luna"

    @pytest.mark.parametrize("banned", ["gpt-4o-mini", "gpt-5.6-luna", "GPT-4.1"])
    def test_banned_env_override_is_refused(self, monkeypatch, banned):
        monkeypatch.setenv("DEPT_ASSIGN_MODEL", banned)

        with pytest.raises(ValueError, match="dept_assign") as excinfo:
            resolve_model("dept_assign", str(CONFIG_PATH))
        assert "DEPT_ASSIGN_MODEL" in str(excinfo.value)

    def test_banned_config_model_is_refused(self, tmp_path):
        path = _config_with(
            tmp_path, lambda llm: llm["roles"]["summary"].update(model="gpt-4o-mini")
        )

        with pytest.raises(ValueError, match="'summary'"):
            resolve_model("summary", path)

    def test_unknown_role_is_refused(self):
        with pytest.raises(ValueError, match="'judge'"):
            resolve_model("judge", str(CONFIG_PATH))

    @pytest.mark.parametrize(
        ("field", "value"),
        [
            ("provider", "anthropic"),
            ("reasoning_effort", None),
            ("max_output_tokens", 0),
            ("max_output_tokens", "300"),
            ("model", ""),
        ],
    )
    def test_unusable_role_values_are_refused(self, tmp_path, field, value):
        path = _config_with(tmp_path, lambda llm: llm["roles"]["summary"].update({field: value}))

        with pytest.raises(ValueError, match="'summary'"):
            load_role("summary", path)

    def test_missing_key_has_no_coded_default(self, tmp_path):
        """No fallback value; the KeyError becomes a ValueError the callers turn into a disabled call."""
        path = _config_with(tmp_path, lambda llm: llm["roles"]["summary"].pop("max_output_tokens"))

        with pytest.raises(ValueError, match="'summary'.*KeyError.*max_output_tokens"):
            load_role("summary", path)

    @pytest.mark.parametrize(
        "change",
        [
            pytest.param(lambda config: config.pop("llm"), id="no-llm-section"),
            pytest.param(lambda config: config.update(llm=None), id="null-llm-section"),
            pytest.param(lambda config: config["llm"].pop("roles"), id="no-roles"),
            pytest.param(lambda config: config["llm"].update(roles=["summary"]), id="roles-not-a-mapping"),
            pytest.param(lambda config: config["llm"]["roles"].update(summary="gpt-6-luna"), id="role-not-a-mapping"),
            pytest.param(lambda config: config["llm"].pop("banned_model_prefixes"), id="no-ban-list"),
            pytest.param(lambda config: config["llm"].update(banned_model_prefixes=None), id="null-ban-list"),
            pytest.param(lambda config: config["llm"].pop("prices"), id="no-price-table"),
        ],
    )
    def test_unreadable_config_is_a_value_error_naming_the_role(self, tmp_path, change):
        config = yaml.safe_load(CONFIG_PATH.read_text(encoding="utf-8"))
        change(config)
        path = tmp_path / "crawler_config.yml"
        path.write_text(yaml.safe_dump(config, allow_unicode=True), encoding="utf-8")

        with pytest.raises(ValueError, match="'summary'"):
            load_role("summary", str(path))

    def test_yaml_syntax_error_is_a_value_error_naming_the_role(self, tmp_path):
        """A broken file must disable the call like any other config error, not fail the step."""
        path = tmp_path / "crawler_config.yml"
        path.write_text("llm:\n  roles: [summary\n", encoding="utf-8")

        with pytest.raises(ValueError, match="'summary'.*unusable"):
            load_role("summary", str(path))

    def test_missing_config_file_is_a_value_error_naming_the_role(self, tmp_path):
        with pytest.raises(ValueError, match="'dept_assign'.*FileNotFoundError"):
            load_role("dept_assign", str(tmp_path / "absent.yml"))


class TestBannedPrefix:
    PREFIXES = ["gpt-4", "gpt-5", "chatgpt-"]

    @pytest.mark.parametrize(
        ("model", "prefix"),
        [
            ("ft:gpt-4o-mini:x::y", "gpt-4"),
            ("openai/gpt-4o-mini", "gpt-4"),
            ("chatgpt-4o-latest", "chatgpt-"),
            ("GPT-5.6-luna", "gpt-5"),
            ("openai/ft:gpt-4o-mini:org::id", "gpt-4"),
        ],
    )
    def test_banned_ids_are_caught_after_normalizing(self, model, prefix):
        assert banned_prefix(model, self.PREFIXES) == prefix

    @pytest.mark.parametrize("model", ["gpt-6-luna", "text-embedding-3-small", "openai/gpt-6-luna"])
    def test_allowed_ids_pass(self, model):
        assert banned_prefix(model, self.PREFIXES) is None

    @pytest.mark.parametrize("override", ["ft:gpt-4o-mini:org::id", "openai/gpt-4o-mini", "chatgpt-4o-latest"])
    def test_load_role_refuses_a_normalized_banned_override(self, monkeypatch, override):
        monkeypatch.setenv("DEPT_ASSIGN_MODEL", override)

        with pytest.raises(ValueError, match="'dept_assign'.*banned"):
            load_role("dept_assign", str(CONFIG_PATH))


class TestRequestParams:
    def test_carries_effort_and_output_cap_and_no_sampling_field(self):
        params = request_params(load_role("summary", str(CONFIG_PATH)))

        assert params == {
            "model": "gpt-6-luna",
            "reasoning": {"effort": "none"},
            "max_output_tokens": 300,
            "store": False,
        }
        assert not set(SAMPLING_FIELDS) & set(params)


class TestUsageAndCost:
    def _response(self, **usage) -> Response:
        return Response.model_construct(
            model="gpt-6-luna",
            usage=ResponseUsage(
                input_tokens=usage["input_tokens"],
                input_tokens_details=InputTokensDetails(cached_tokens=usage["cached_tokens"]),
                output_tokens=usage["output_tokens"],
                output_tokens_details=OutputTokensDetails(
                    reasoning_tokens=usage["reasoning_tokens"]
                ),
                total_tokens=usage["input_tokens"] + usage["output_tokens"],
            ),
        )

    def test_extract_usage_reads_the_sdk_usage_fields(self):
        response = self._response(
            input_tokens=1000, cached_tokens=200, output_tokens=300, reasoning_tokens=100
        )

        assert extract_usage(response) == {
            "input_tokens": 1000,
            "output_tokens": 300,
            "reasoning_tokens": 100,
            "cached_tokens": 200,
        }

    def test_extract_usage_without_usage_is_none(self):
        assert extract_usage(Response.model_construct(model="gpt-6-luna")) is None

    def test_cost_matches_hand_computed_value(self):
        usage = {"input_tokens": 1000, "cached_tokens": 200, "output_tokens": 300, "reasoning_tokens": 100}

        # (800 × 0.10 + 200 × 0.01 + 300 × 0.50) / 1,000,000
        assert cost_usd("gpt-6-luna", usage, str(CONFIG_PATH)) == pytest.approx(232 / 1_000_000)

    def test_reasoning_tokens_are_billed_once_as_output(self):
        """reasoning_tokens is a breakdown of output_tokens, so it adds nothing on top of them."""
        base = {"input_tokens": 0, "cached_tokens": 0, "output_tokens": 300}

        with_reasoning = cost_usd("gpt-6-luna", {**base, "reasoning_tokens": 250}, str(CONFIG_PATH))

        assert with_reasoning == pytest.approx(300 * 0.50 / 1_000_000)
        assert with_reasoning == cost_usd("gpt-6-luna", {**base, "reasoning_tokens": 0}, str(CONFIG_PATH))

    def test_cached_input_uses_the_cached_price(self):
        usage = {"input_tokens": 1_000_000, "cached_tokens": 1_000_000, "output_tokens": 0, "reasoning_tokens": 0}

        assert cost_usd("gpt-6-luna", usage, str(CONFIG_PATH)) == pytest.approx(0.01)

    def test_missing_usage_fields_count_as_zero(self):
        usage = {"input_tokens": 1_000_000, "cached_tokens": None, "output_tokens": None, "reasoning_tokens": None}

        assert cost_usd("gpt-6-luna", usage, str(CONFIG_PATH)) == pytest.approx(0.10)

    def test_model_without_a_price_has_no_cost(self):
        usage = {"input_tokens": 10, "cached_tokens": 0, "output_tokens": 10, "reasoning_tokens": 0}

        assert cost_usd("gpt-6.1-terra", usage, str(CONFIG_PATH)) is None

    def test_no_usage_has_no_cost(self):
        assert cost_usd("gpt-6-luna", None, str(CONFIG_PATH)) is None


class TestRolePrice:
    """load_role resolves and validates the price once; the call path never re-reads the YAML."""

    USAGE = {"input_tokens": 1000, "cached_tokens": 200, "output_tokens": 300, "reasoning_tokens": 100}

    def test_role_carries_its_price_and_costs_like_cost_usd(self):
        role = load_role("summary", str(CONFIG_PATH))

        assert role.price == LUNA_PRICE
        # (800 × 0.10 + 200 × 0.01 + 300 × 0.50) / 1,000,000
        assert role.cost_usd(self.USAGE) == pytest.approx(232 / 1_000_000)
        assert role.cost_usd(self.USAGE) == cost_usd(role.model, self.USAGE, str(CONFIG_PATH))
        assert role.cost_usd(None) is None

    def test_unpriced_model_has_no_price_and_no_cost(self, monkeypatch):
        monkeypatch.setenv("DEPT_ASSIGN_MODEL", "gpt-6.1-terra")

        role = load_role("dept_assign", str(CONFIG_PATH))

        assert role.price is None
        assert role.cost_usd(self.USAGE) is None

    def test_cost_does_not_read_the_config_after_load(self, tmp_path):
        """A config broken after start-up cannot make the cost of a billed call raise."""
        path = _config_with(tmp_path, lambda llm: None)
        role = load_role("summary", path)
        Path(path).write_text("not: [valid", encoding="utf-8")

        assert role.cost_usd(self.USAGE) == pytest.approx(232 / 1_000_000)

    @pytest.mark.parametrize(
        "price",
        [
            pytest.param({"input": 0.10, "output": 0.50}, id="missing-key"),
            pytest.param({**LUNA_PRICE, "reasoning": 0.20}, id="unknown-key"),
            pytest.param({**LUNA_PRICE, "output": -0.50}, id="negative"),
            pytest.param({**LUNA_PRICE, "input": "0.10"}, id="string"),
            pytest.param({**LUNA_PRICE, "cached_input": True}, id="bool"),
            pytest.param({**LUNA_PRICE, "input": math.nan}, id="nan"),
            pytest.param(0.10, id="not-a-mapping"),
        ],
    )
    def test_malformed_price_is_refused_at_load_naming_the_role(self, tmp_path, price):
        path = _config_with(tmp_path, lambda llm: llm["prices"].update({"gpt-6-luna": price}))

        with pytest.raises(ValueError, match="'summary'.*llm.prices"):
            load_role("summary", path)
        # The public helper validates the same way instead of computing a wrong cost.
        with pytest.raises(ValueError, match="llm.prices"):
            cost_usd("gpt-6-luna", self.USAGE, path)

    def test_price_table_must_be_a_mapping(self, tmp_path):
        path = _config_with(tmp_path, lambda llm: llm.update(prices=["gpt-6-luna"]))

        with pytest.raises(ValueError, match="'summary'.*llm.prices"):
            load_role("summary", path)
