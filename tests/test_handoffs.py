"""Offline unit tests for Handoff creation, callbacks, and input filters."""

from __future__ import annotations

import pytest
from pydantic import BaseModel

from src.core.exceptions import ModelBehaviorError, UserError
from src.core.handoffs import (
    HandoffInputData,
    handoff,
    normalize_handoff_tool_name,
    remove_all_tools,
    resolve_handoffs,
)
from src.core.tool import function_tool
from src.core.types import Agent, Message, RunConfig, RunSnapshot, ToolCall, TurnContext


def test_normalize_handoff_tool_name_ascii_and_unicode() -> None:
    assert normalize_handoff_tool_name("Code Reviewer") == "transfer_to_code_reviewer"
    assert normalize_handoff_tool_name("Billing/Support-2") == "transfer_to_billing_support-2"
    zh_name = normalize_handoff_tool_name("代码评审专家")
    assert zh_name.startswith("transfer_to_agent_")
    assert zh_name.isascii()


def test_remove_all_tools_strips_tool_messages_and_tool_calls() -> None:
    msgs = [
        Message(role="user", content="check status"),
        Message(
            role="assistant",
            content=None,
            tool_calls=[ToolCall(id="c1", name="ping", arguments_json="{}", arguments={})],
        ),
        Message(role="tool", name="ping", tool_call_id="c1", content="pong"),
        Message(role="assistant", content="Status looks healthy."),
    ]
    filtered = remove_all_tools(HandoffInputData(source_agent="A", target_agent="B", messages=msgs))
    assert [m.role for m in filtered] == ["user", "assistant"]
    assert filtered[1].content == "Status looks healthy."


async def test_handoff_with_typed_payload_and_callback() -> None:
    class EscalationReason(BaseModel):
        reason: str
        severity: int

    recorded: list[EscalationReason] = []
    specialist = Agent(name="Specialist", instructions="solve", model="gpt-6.2-sol")

    async def on_escalate(_ctx: TurnContext, data: EscalationReason) -> None:
        recorded.append(data)

    ho = handoff(specialist, on_handoff=on_escalate, input_type=EscalationReason)
    assert ho.tool_name == "transfer_to_specialist"
    assert set(ho.input_json_schema["required"]) == {"reason", "severity"}

    ctx = TurnContext(
        snapshot=RunSnapshot(run_id="r1", root_agent="Triage", active_agent="Triage", messages=[]),
        agent=specialist,
        config=RunConfig(),
    )
    target = await ho.on_invoke_handoff(ctx, {"reason": "db down", "severity": 1})
    assert target is specialist
    assert recorded == [EscalationReason(reason="db down", severity=1)]

    with pytest.raises(ModelBehaviorError):
        await ho.on_invoke_handoff(ctx, {"reason": "missing severity"})


def test_handoff_validation_and_duplicate_name_detection() -> None:
    class Payload(BaseModel):
        x: int

    specialist = Agent(name="Coder", instructions="code", model="gpt-6.2-sol")

    with pytest.raises(UserError):
        handoff(specialist, input_type=Payload)  # missing on_handoff

    @function_tool(name="transfer_to_coder")
    def colliding_tool() -> str:
        return "oops"

    triage = Agent(
        name="Triage",
        instructions="route",
        model="gpt-6.2-sol",
        tools=[colliding_tool],
        handoffs=[specialist],
    )
    with pytest.raises(UserError):
        resolve_handoffs(triage)
