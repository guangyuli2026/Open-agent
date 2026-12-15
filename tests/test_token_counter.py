"""Offline unit tests for model-matched TokenCounter implementations."""

from __future__ import annotations

from pathlib import Path

import pytest

from src.core.types import Message, ToolCall
from src.providers.token_counter import (
    ApiCalibratedCounter,
    HFTokenizersCounter,
    TiktokenCounter,
    create_token_counter,
)


def test_create_token_counter_resolves_model_families() -> None:
    c_sol = create_token_counter("gpt-6.2-sol")
    assert isinstance(c_sol, TiktokenCounter)
    assert c_sol.encoding_name == "o200k_base"
    assert c_sol.accuracy == "exact"

    c_gpt4 = create_token_counter("gpt-4")
    assert isinstance(c_gpt4, TiktokenCounter)
    assert c_gpt4.encoding_name == "cl100k_base"

    c_unknown = create_token_counter("custom-internal-llm-v1")
    assert isinstance(c_unknown, ApiCalibratedCounter)
    assert c_unknown.accuracy == "calibrated"


def test_tiktoken_counter_accounts_for_messages_tools_and_tool_calls() -> None:
    counter = TiktokenCounter("o200k_base")
    assert counter.count_text("") == 0
    assert counter.count_text("hello world") > 0

    base_msgs = [
        Message(role="system", content="You are a concise assistant."),
        Message(role="user", content="Run pytest in sandbox."),
    ]
    base_tokens = counter.count_messages(base_msgs)

    with_tool_call = [
        *base_msgs,
        Message(
            role="assistant",
            content=None,
            tool_calls=[
                ToolCall(
                    id="call_1",
                    name="sandbox_exec",
                    arguments_json='{"cmd":"pytest -q"}',
                    arguments={"cmd": "pytest -q"},
                )
            ],
        ),
        Message(role="tool", tool_call_id="call_1", content="1 passed in 0.2s"),
    ]
    tools = [
        {
            "type": "function",
            "function": {
                "name": "sandbox_exec",
                "parameters": {"type": "object", "properties": {"cmd": {"type": "string"}}},
            },
        }
    ]
    expanded_tokens = counter.count_messages(with_tool_call, tools=tools)
    assert expanded_tokens > base_tokens


def test_api_calibrated_counter_converges_via_ewma() -> None:
    counter = ApiCalibratedCounter("o200k_base", alpha=0.5)
    sample = "测试中文与代码混合文本 def execute_turn(): return True"
    initial = counter.count_text(sample)
    assert initial > 0
    assert counter.scale == pytest.approx(1.0)

    # Simulate an upstream model whose vocabulary uses ~1.25x tokens vs o200k_base.
    counter.observe_api_usage(local_estimate=initial, api_prompt_tokens=round(initial * 1.25))
    assert counter.observations == 1
    assert counter.scale == pytest.approx(1.25, rel=0.05)

    # Zero / negative inputs must be ignored safely.
    prev_scale = counter.scale
    counter.observe_api_usage(local_estimate=0, api_prompt_tokens=100)
    counter.observe_api_usage(local_estimate=100, api_prompt_tokens=0)
    assert counter.scale == prev_scale

    # Extreme ratios must stay clamped inside [min_scale, max_scale].
    counter.observe_api_usage(local_estimate=100, api_prompt_tokens=10_000)
    assert counter.scale <= 2.0


def test_hf_tokenizers_counter_missing_file_raises(tmp_path: Path) -> None:
    with pytest.raises(FileNotFoundError):
        HFTokenizersCounter(tmp_path / "missing_tokenizer.json")
