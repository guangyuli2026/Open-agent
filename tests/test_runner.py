"""Offline unit tests for core Runner loop, streaming, handoffs, subagents, and cancellation."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from src.core.exceptions import MaxHandoffsExceeded, MaxTurnsExceeded
from src.core.handoffs import handoff, remove_all_tools
from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import Agent, Message, ModelChunk, RunConfig, TokenUsage, TurnContext


class ScriptedProvider:
    """Deterministic fake ModelProvider for offline testing."""

    def __init__(self, turns: list[list[ModelChunk]], *, chunk_delay: float = 0.0) -> None:
        self._turns = list(turns)
        self._chunk_delay = chunk_delay
        self.calls: list[dict[str, Any]] = []
        self.stream_closed_count = 0

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        self.calls.append(
            {
                "messages": list(messages),
                "tools": list(tools),
                "model": model,
                "temperature": temperature,
                "response_format": response_format,
            }
        )
        if not self._turns:
            raise AssertionError("ScriptedProvider ran out of scripted turns.")
        chunks = self._turns.pop(0)
        try:
            for chunk in chunks:
                if self._chunk_delay > 0:
                    await asyncio.sleep(self._chunk_delay)
                yield chunk
        finally:
            self.stream_closed_count += 1


async def test_runner_parallel_tool_calls_and_tracing(tmp_path: Path) -> None:
    started: list[str] = []

    @function_tool
    async def fetch_item(item_id: str) -> str:
        """Fetch an item asynchronously."""
        started.append(item_id)
        await asyncio.sleep(0.03)
        return f"val:{item_id}"

    provider = ScriptedProvider(
        [
            # Turn 1: model issues two parallel tool calls.
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c1",
                    tool_name="fetch_item",
                    arguments_delta='{"item_id":"A"}',
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="c2",
                    tool_name="fetch_item",
                    arguments_delta='{"item_id":"B"}',
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=200, completion_tokens=30, prompt_cache_hit_tokens=100),
                ),
                ModelChunk(kind="done"),
            ],
            # Turn 2: model returns final text.
            [
                ModelChunk(kind="text_delta", text="Combined: "),
                ModelChunk(kind="text_delta", text="A & B."),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=300, completion_tokens=15, prompt_cache_hit_tokens=200),
                ),
                ModelChunk(kind="done"),
            ],
        ]
    )

    tracer = JsonlTracer(log_path=tmp_path / "trace.jsonl")
    runner = Runner(provider, tracer=tracer)
    agent = Agent(name="Worker", instructions="You are helpful.", model="gpt-6.2-sol", tools=[fetch_item])

    snap = await runner.run(agent, "Fetch A and B")
    assert snap.status == "completed"
    assert snap.turn_count == 2
    assert snap.total_input_tokens == 500
    assert snap.total_output_tokens == 45
    assert snap.cached_input_tokens == 300
    assert started == ["A", "B"]

    # Verify tool_call_id pairing in Turn 2 request.
    turn2_msgs: list[Message] = provider.calls[1]["messages"]
    assert turn2_msgs[0].role == "system"
    tool_msgs = [m for m in turn2_msgs if m.role == "tool"]
    assert [m.tool_call_id for m in tool_msgs] == ["c1", "c2"]
    assert [m.content for m in tool_msgs] == ["val:A", "val:B"]

    summary = tracer.summarize()
    assert summary["prompt_tokens"] == 500
    assert summary["prompt_cache_hit_rate"] == 0.6


async def test_runner_streamed_events_and_handoff_with_filter() -> None:
    @function_tool
    def lookup_account(user_id: str) -> str:
        """Lookup account tier."""
        return f"tier=pro({user_id})"

    billing_agent = Agent(
        name="Billing",
        instructions="You handle billing questions.",
        model="gpt-6.2-sol",
        handoff_description="Handles invoices and refunds.",
    )
    triage_agent = Agent(
        name="Triage",
        instructions=lambda ctx: f"Route requests for tenant={ctx.user_context}.",
        model="gpt-6.2-sol",
        tools=[lookup_account],
        handoffs=[handoff(billing_agent, input_filter=remove_all_tools)],
    )

    provider = ScriptedProvider(
        [
            # Turn 1 (Triage): calls lookup_account + requests handoff to Billing.
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_tool",
                    tool_name="lookup_account",
                    arguments_delta='{"user_id":"u42"}',
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="c_ho",
                    tool_name="transfer_to_billing",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            # Turn 2 (Billing): answers directly.
            [
                ModelChunk(kind="text_delta", text="Refund "),
                ModelChunk(kind="text_delta", text="approved."),
                ModelChunk(kind="done"),
            ],
        ]
    )

    runner = Runner(provider)
    streamed = runner.run_streamed(triage_agent, "Refund my invoice", user_context="corp_x")
    events = [ev async for ev in streamed.stream_events()]

    kinds = [ev.kind for ev in events]
    assert "turn_start" in kinds
    assert "tool_call_start" in kinds
    assert "tool_call_output" in kinds
    assert "handoff" in kinds
    assert "text_delta" in kinds
    assert kinds[-1] == "run_end"

    assert streamed.final_output == "Refund approved."
    assert streamed.snapshot.active_agent == "Billing"
    assert streamed.snapshot.handoff_count == 1

    # Turn 1 used dynamic instructions for Triage; Turn 2 swapped to Billing instructions
    # AND applied `remove_all_tools`, stripping tool noise from Billing's view.
    assert provider.calls[0]["messages"][0].content == "Route requests for tenant=corp_x."
    billing_msgs: list[Message] = provider.calls[1]["messages"]
    assert billing_msgs[0].content == "You handle billing questions."
    assert all(m.role != "tool" for m in billing_msgs)


async def test_runner_multiple_handoffs_and_unknown_tool_stay_protocol_safe() -> None:
    agent_a = Agent(name="Alpha", instructions="A", model="gpt-6.2-sol")
    agent_b = Agent(name="Beta", instructions="B", model="gpt-6.2-sol")
    root = Agent(name="Root", instructions="R", model="gpt-6.2-sol", handoffs=[agent_a, agent_b])

    provider = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_bad",
                    tool_name="nonexistent_tool",
                    arguments_delta="{}",
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="c_ho1",
                    tool_name="transfer_to_alpha",
                    arguments_delta="{}",
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=2,
                    tool_call_id="c_ho2",
                    tool_name="transfer_to_beta",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text="Handled by Alpha."), ModelChunk(kind="done")],
        ]
    )

    runner = Runner(provider)
    snap = await runner.run(root, "help")
    assert snap.status == "completed"
    assert snap.active_agent == "Alpha"
    # Every tool_call_id from turn 1 must have a paired role="tool" message.
    tool_ids = {m.tool_call_id for m in snap.messages if m.role == "tool"}
    assert tool_ids == {"c_bad", "c_ho1", "c_ho2"}


async def test_runner_as_tool_and_subagent_depth_limit() -> None:
    provider = ScriptedProvider(
        [
            # Parent turn 1: invokes subagent tool.
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="sub_1",
                    tool_name="ask_researcher",
                    arguments_delta='{"task":"find fact"}',
                ),
                ModelChunk(kind="done"),
            ],
            # Subagent turn 1: returns answer.
            [
                ModelChunk(kind="text_delta", text="Fact=42"),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=50, completion_tokens=10)),
                ModelChunk(kind="done"),
            ],
            # Parent turn 2: summarizes.
            [
                ModelChunk(kind="text_delta", text="Final: Fact=42"),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=100, completion_tokens=20)),
                ModelChunk(kind="done"),
            ],
        ]
    )

    runner = Runner(provider)
    researcher = Agent(name="Researcher", instructions="research", model="gpt-6.2-sol")
    manager = Agent(
        name="Manager",
        instructions="manage",
        model="gpt-6.2-sol",
        tools=[runner.as_tool(researcher)],
    )

    snap = await runner.run(manager, "Do research", config=RunConfig(max_subagent_depth=1))
    assert snap.status == "completed"
    # Token accounting bubbles up from sub-agent to parent snapshot.
    assert snap.total_input_tokens == 150
    assert snap.total_output_tokens == 30

    # Depth=0 should block subagent execution gracefully as a tool error message.
    provider_blocked = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="sub_blk",
                    tool_name="ask_researcher",
                    arguments_delta='{"task":"deep"}',
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text="Fallback reply"), ModelChunk(kind="done")],
        ]
    )
    runner_blocked = Runner(provider_blocked)
    manager_blocked = Agent(
        name="Manager",
        instructions="manage",
        model="gpt-6.2-sol",
        tools=[runner_blocked.as_tool(researcher)],
    )
    snap2 = await runner_blocked.run(manager_blocked, "Deep", config=RunConfig(max_subagent_depth=0))
    assert snap2.status == "completed"
    tool_err = next(m for m in snap2.messages if m.role == "tool")
    assert "max_subagent_depth=0" in (tool_err.content or "")


async def test_runner_max_turns_and_max_handoffs_limits() -> None:
    @function_tool
    def noop() -> str:
        return "ok"

    loop_turn = [
        ModelChunk(
            kind="tool_call_delta",
            tool_call_index=0,
            tool_call_id="c1",
            tool_name="noop",
            arguments_delta="{}",
        ),
        ModelChunk(kind="done"),
    ]
    agent = Agent(name="Looper", instructions="loop", model="gpt-6.2-sol", tools=[noop])

    runner_soft = Runner(ScriptedProvider([loop_turn, loop_turn]))
    snap = await runner_soft.run(agent, "go", config=RunConfig(max_turns=2))
    assert snap.status == "failed"
    assert snap.termination_reason == "max_turns_exceeded:2"

    runner_strict = Runner(ScriptedProvider([loop_turn]), raise_on_limit=True)
    with pytest.raises(MaxTurnsExceeded):
        await runner_strict.run(agent, "go", config=RunConfig(max_turns=1))

    # Max handoffs check must trigger BEFORE invoking on_handoff callback.
    called = False

    def _on_ho(_ctx: TurnContext) -> None:
        nonlocal called
        called = True

    target = Agent(name="Target", instructions="t", model="gpt-6.2-sol")
    src = Agent(name="Src", instructions="s", model="gpt-6.2-sol", handoffs=[handoff(target, on_handoff=_on_ho)])
    ho_turn = [
        ModelChunk(
            kind="tool_call_delta",
            tool_call_index=0,
            tool_call_id="h1",
            tool_name="transfer_to_target",
            arguments_delta="{}",
        ),
        ModelChunk(kind="done"),
    ]
    runner_ho = Runner(ScriptedProvider([ho_turn]), raise_on_limit=True)
    with pytest.raises(MaxHandoffsExceeded):
        await runner_ho.run(src, "transfer", config=RunConfig(max_handoffs=0))
    assert called is False


async def test_runner_midstream_cancel_event_closes_provider_stream() -> None:
    slow_chunks = [ModelChunk(kind="text_delta", text=f"chunk{i} ") for i in range(40)] + [
        ModelChunk(kind="done")
    ]
    provider = ScriptedProvider([slow_chunks], chunk_delay=0.02)
    runner = Runner(provider)
    agent = Agent(name="Writer", instructions="write", model="gpt-6.2-sol")

    cancel_event = asyncio.Event()
    streamed = runner.run_streamed(agent, "Write a long story", cancel_event=cancel_event)

    seen_deltas = 0
    async for ev in streamed.stream_events():
        if ev.kind == "text_delta":
            seen_deltas += 1
            if seen_deltas == 3:
                cancel_event.set()

    assert seen_deltas >= 3
    assert seen_deltas < 40
    assert streamed.snapshot.status == "cancelled"
    assert provider.stream_closed_count == 1
