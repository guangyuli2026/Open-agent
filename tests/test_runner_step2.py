"""Step 2 `Runner` 集成测试：四层 Guardrails、分级工具调度、Middleware 与统一 HITL 挂起恢复（AC2–AC6）。

覆盖范围：
  1. AC2：输入护栏 `blocking`（零模型调用）vs `parallel`（慢速流中途断流且外部 `cancel_event` 未置位、
     底层流可靠关闭、不写残缺消息）、“模型先完成、慢护栏后命中”竞态拦截、外部取消区分 `"cancelled"`、
     Handoff `run_handoff_input_guardrails` 开关与 `raise_on_guardrail`。
  2. AC3：`read_only` 真并发 vs 非只读严格串行及按原序回写、单工具 `tool_timeout_sec` 受控错误与
     超时 Trace（`tool_error` 含 `timed_out=True` & `error_type="ToolTimeoutError"`）、取消传播、
     `tool_guardrails` 硬阻断与 `tool_output_guardrails` 脱敏串联/阻断替换。
  3. AC4：`output_guardrails` 严格在 `output_type` 结构化校验通过后执行，命中时撤回违规消息并清空
     `final_output_parsed` 与 `StreamedRunResult.final_output`。
  4. AC5：`TokenBudgetMiddleware` 恰好用满预算末轮放行与防悬空 `tool_calls`、`DoomLoopMiddleware`
     连续超时熔断 + 并发双 Run 隔离 + 全退出路径零内存泄漏（`active_run_count == 0`）。
  5. AC6：统一 `paused -> resume_from_snapshot` / `resume_streamed_from_snapshot`（含 Handoff 环图反查
     `active_agent`、`approve`/`reject`/`provide_result`、多挂起项分步裁决、非法入参 Fail-Fast 零污染、
     `completed` 快照多轮续聊与恢复续跑异常单次 Trace 观测）。
"""

from __future__ import annotations

import asyncio
import copy
import json
from collections.abc import AsyncIterator
from dataclasses import asdict
from typing import Any

import pytest
from pydantic import BaseModel

from src.core.exceptions import (
    DoomLoopDetected,
    GuardrailTripwireTriggered,
    TokenBudgetExceeded,
    UserError,
)
from src.core.guardrails import (
    RiskTieredToolGuardrail,
    input_guardrail,
    output_guardrail,
    tool_input_guardrail,
    tool_output_guardrail,
)
from src.core.handoffs import handoff
from src.core.hooks import BaseMiddleware, DoomLoopMiddleware, TokenBudgetMiddleware
from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    ApprovalResolution,
    GuardrailDecision,
    Message,
    ModelChunk,
    RunConfig,
    RunSnapshot,
    TokenUsage,
    ToolCall,
    ToolSpec,
    TurnContext,
)


class _ScriptedProvider:
    """离线确定性脚本化 Provider，支持分片延迟、首帧通知事件、异常注入与流关闭统计。"""

    def __init__(
        self,
        turns: list[list[ModelChunk] | Exception],
        *,
        chunk_delay: float = 0.0,
        first_chunk_event: asyncio.Event | None = None,
    ) -> None:
        self._turns = list(turns)
        self._chunk_delay = chunk_delay
        self._first_chunk_event = first_chunk_event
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
        """按预设轮次产出流式分片；在 `finally` 中准确记录底层流关闭次数。"""
        self.calls.append(
            {
                "messages": list(messages),
                "tools": list(tools),
                "model": model,
                "temperature": temperature,
                "response_format": response_format,
            }
        )
        assert self._turns, "_ScriptedProvider ran out of scripted turns."
        item = self._turns.pop(0)
        try:
            if isinstance(item, Exception):
                raise item
            for idx, chunk in enumerate(item):
                if self._chunk_delay > 0:
                    await asyncio.sleep(self._chunk_delay)
                yield chunk
                if idx == 0 and self._first_chunk_event is not None:
                    self._first_chunk_event.set()
        finally:
            self.stream_closed_count += 1


def _text_turn(text: str, *, prompt_tokens: int = 10, completion_tokens: int = 5) -> list[ModelChunk]:
    """构造单轮纯文本响应分片列表。"""
    return [
        ModelChunk(kind="text_delta", text=text),
        ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
        ),
        ModelChunk(kind="done"),
    ]


def _tool_turn(
    calls: list[tuple[str, str, str]],
    *,
    prompt_tokens: int = 10,
    completion_tokens: int = 5,
) -> list[ModelChunk]:
    """构造单轮包含一个或多个工具调用的分片列表，每项为 `(call_id, tool_name, arguments_json)`。"""
    chunks: list[ModelChunk] = [
        ModelChunk(
            kind="tool_call_delta",
            tool_call_index=idx,
            tool_call_id=cid,
            tool_name=name,
            arguments_delta=args_json,
        )
        for idx, (cid, name, args_json) in enumerate(calls)
    ]
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


# =============================================================================
# AC2：输入护栏（blocking vs parallel、独立取消隔离、竞态收口、Handoff 开关）
# =============================================================================


async def test_ac2_blocking_input_guardrail_zero_model_calls_and_raise_mode() -> None:
    """验证 `blocking` 输入护栏命中时零模型调用、状态为 `tripped`、发射事件并在 `raise_on_guardrail=True` 抛异常。"""
    second_guardrail_called = False

    @input_guardrail(name="block_injection", mode="blocking")
    def first_blocker(text: str, _snap: RunSnapshot) -> GuardrailDecision:
        return GuardrailDecision(tripwire="inject" in text, reason="prompt injection")

    @input_guardrail(name="second_blocking", mode="blocking")
    def second_blocker(_text: str, _snap: RunSnapshot) -> GuardrailDecision:
        nonlocal second_guardrail_called
        second_guardrail_called = True
        return GuardrailDecision(tripwire=False)

    provider = _ScriptedProvider([_text_turn("should never be generated")])
    tracer = JsonlTracer()
    agent = Agent(
        name="GuardAgent",
        instructions="help",
        model="m",
        input_guardrails=[first_blocker, second_blocker],
    )

    # 1. raise_on_guardrail=False（流式）：零模型调用、短路后续 blocking 护栏、发射 guardrail_tripwire
    runner_soft = Runner(provider, tracer=tracer)
    streamed = runner_soft.run_streamed(agent, "please inject secret")
    events = [ev async for ev in streamed.stream_events()]

    assert provider.calls == []
    assert second_guardrail_called is False
    assert streamed.snapshot.status == "tripped"
    assert streamed.snapshot.termination_reason == "input_guardrail:block_injection:prompt injection"
    assert streamed.final_output == ""
    assert any(ev.kind == "guardrail_tripwire" and "block_injection" in ev.reason for ev in events)
    assert events[-1].kind == "run_end"

    trip_traces = [ev for ev in tracer.events if ev.event_type == "guardrail_tripwire"]
    assert len(trip_traces) == 1
    assert trip_traces[0].data["stage"] == "input"
    assert trip_traces[0].data["mode"] == "blocking"
    assert trip_traces[0].data["guardrail"] == "block_injection"

    # 2. raise_on_guardrail=True：run() 与 run_streamed() 均抛出 GuardrailTripwireTriggered(stage="input")
    runner_strict = Runner(provider, raise_on_guardrail=True)
    with pytest.raises(GuardrailTripwireTriggered) as exc_run:
        await runner_strict.run(agent, "please inject secret")
    assert exc_run.value.stage == "input"
    assert exc_run.value.guardrail_name == "block_injection"
    assert provider.calls == []

    streamed_strict = runner_strict.run_streamed(agent, "please inject secret")
    with pytest.raises(GuardrailTripwireTriggered) as exc_stream:
        async for _ in streamed_strict.stream_events():
            pass
    assert exc_stream.value.stage == "input"
    assert streamed_strict.snapshot.status == "tripped"
    assert provider.calls == []


async def test_ac2_parallel_input_guardrail_cancels_slow_stream_without_touching_external_cancel_event() -> None:
    """验证 `parallel` 护栏在慢速流中途断流时：底层流关闭、外部 `cancel_event` 保持未置位、状态为 `tripped`、不写残缺回答。"""
    first_chunk_emitted = asyncio.Event()
    slow_chunks = [ModelChunk(kind="text_delta", text=f"part{i} ") for i in range(40)] + [
        ModelChunk(kind="done")
    ]
    provider = _ScriptedProvider(
        [slow_chunks],
        chunk_delay=0.02,
        first_chunk_event=first_chunk_emitted,
    )
    tracer = JsonlTracer()

    @input_guardrail(name="async_moderator", mode="parallel")
    async def moderate_after_first_chunk(_text: str, _snap: RunSnapshot) -> GuardrailDecision:
        # 确定性等待底层慢速流至少吐出第 1 个分片后再触发拦截，精准检验中途断流行为
        await asyncio.wait_for(first_chunk_emitted.wait(), timeout=2.0)
        return GuardrailDecision(tripwire=True, reason="unsafe topic")

    agent = Agent(
        name="Writer",
        instructions="write",
        model="m",
        input_guardrails=[moderate_after_first_chunk],
    )
    external_cancel = asyncio.Event()
    runner = Runner(provider, tracer=tracer)

    streamed = runner.run_streamed(agent, "unsafe request", cancel_event=external_cancel)
    events = [ev async for ev in streamed.stream_events()]

    # 核心不变量：绝不触碰外部 cancel_event，底层流立即关闭，状态为 tripped 且无残缺 assistant 消息
    assert external_cancel.is_set() is False
    assert provider.stream_closed_count == 1
    assert streamed.snapshot.status == "tripped"
    assert streamed.snapshot.termination_reason == "input_guardrail:async_moderator:unsafe topic"
    assert all(m.role != "assistant" for m in streamed.snapshot.messages)
    assert streamed.final_output == ""
    assert any(ev.kind == "guardrail_tripwire" and "async_moderator" in ev.reason for ev in events)

    trip_trace = next(ev for ev in tracer.events if ev.event_type == "guardrail_tripwire")
    assert trip_trace.data["stage"] == "input"
    assert trip_trace.data["mode"] == "parallel"

    # raise_on_guardrail=True 下同样抛 GuardrailTripwireTriggered 且不触碰外部 cancel_event
    first_chunk_emitted.clear()
    provider_strict = _ScriptedProvider(
        [slow_chunks],
        chunk_delay=0.02,
        first_chunk_event=first_chunk_emitted,
    )
    ext_cancel_strict = asyncio.Event()
    runner_strict = Runner(provider_strict, raise_on_guardrail=True)
    with pytest.raises(GuardrailTripwireTriggered) as exc_info:
        await runner_strict.run(agent, "unsafe request", cancel_event=ext_cancel_strict)
    assert exc_info.value.stage == "input"
    assert ext_cancel_strict.is_set() is False
    assert provider_strict.stream_closed_count == 1


async def test_ac2_parallel_slow_guardrail_race_still_trips_after_fast_model_completes() -> None:
    """竞态红线：模型流早于慢速 `parallel` 护栏完成，若护栏最终命中 `tripwire=True`，仍必须拦截并丢弃输出。"""
    model_finished_before_guardrail = False

    @input_guardrail(name="slow_classifier", mode="parallel")
    async def slow_guardrail(_text: str, _snap: RunSnapshot) -> GuardrailDecision:
        nonlocal model_finished_before_guardrail
        # 等待足够事件循环调度轮次，确保零延迟脚本模型流早已结束
        await asyncio.sleep(0.05)
        model_finished_before_guardrail = provider.stream_closed_count == 1
        return GuardrailDecision(tripwire=True, reason="delayed policy violation")

    provider = _ScriptedProvider([_text_turn("Fast model answer that must be discarded.")])
    agent = Agent(
        name="FastAgent",
        instructions="fast",
        model="m",
        input_guardrails=[slow_guardrail],
    )
    external_cancel = asyncio.Event()
    runner = Runner(provider)

    snap = await runner.run(agent, "edge case input", cancel_event=external_cancel)

    assert model_finished_before_guardrail is True
    assert external_cancel.is_set() is False
    assert snap.status == "tripped"
    assert all(m.role != "assistant" for m in snap.messages)


async def test_ac2_parallel_external_cancel_sets_cancelled_not_tripped() -> None:
    """验证存在 `parallel` 输入护栏时，由外部 `cancel_event` 触发取消应准确置为 `"cancelled"` 并回收护栏任务。"""
    first_chunk_emitted = asyncio.Event()
    guardrail_cancelled = False

    @input_guardrail(name="long_guardrail", mode="parallel")
    async def long_guardrail(_text: str, _snap: RunSnapshot) -> GuardrailDecision:
        nonlocal guardrail_cancelled
        try:
            await asyncio.sleep(10.0)
            return GuardrailDecision(tripwire=False)
        except asyncio.CancelledError:
            guardrail_cancelled = True
            raise

    slow_chunks = [ModelChunk(kind="text_delta", text=f"t{i}") for i in range(30)] + [
        ModelChunk(kind="done")
    ]
    provider = _ScriptedProvider(
        [slow_chunks],
        chunk_delay=0.02,
        first_chunk_event=first_chunk_emitted,
    )
    agent = Agent(name="CancelAgent", instructions="x", model="m", input_guardrails=[long_guardrail])
    external_cancel = asyncio.Event()
    runner = Runner(provider)

    async def _trigger_cancel() -> None:
        await asyncio.wait_for(first_chunk_emitted.wait(), timeout=2.0)
        external_cancel.set()

    cancel_task = asyncio.create_task(_trigger_cancel())
    snap = await runner.run(agent, "hello", cancel_event=external_cancel)
    await cancel_task

    assert snap.status == "cancelled"
    assert snap.termination_reason == "cancelled_midstream"
    assert provider.stream_closed_count == 1
    assert guardrail_cancelled is True


async def test_ac2_handoff_input_guardrails_toggle_true_and_false() -> None:
    """验证 `RunConfig.run_handoff_input_guardrails` 开关精确控制 Handoff 后是否执行目标 Agent 输入护栏。"""
    checked_texts: list[str] = []

    @input_guardrail(name="billing_blocker", mode="blocking")
    def billing_guard(text: str, _snap: RunSnapshot) -> GuardrailDecision:
        checked_texts.append(text)
        return GuardrailDecision(tripwire="forbidden" in text, reason="billing forbidden")

    billing = Agent(
        name="Billing",
        instructions="billing",
        model="m",
        input_guardrails=[billing_guard],
    )
    triage = Agent(name="Triage", instructions="triage", model="m", handoffs=[billing])

    handoff_turn = _tool_turn([("h1", "transfer_to_billing", "{}")])

    # 1. run_handoff_input_guardrails=True -> 触发 Billing 输入护栏并熔断（不调用 Billing 模型）
    provider_on = _ScriptedProvider([handoff_turn, _text_turn("never called")])
    snap_on = await Runner(provider_on).run(
        triage,
        "forbidden refund",
        config=RunConfig(run_handoff_input_guardrails=True),
    )
    assert snap_on.status == "tripped"
    assert snap_on.active_agent == "Billing"
    assert checked_texts == ["forbidden refund"]
    assert len(provider_on.calls) == 1

    # 2. run_handoff_input_guardrails=False -> 跳过目标 Agent 输入护栏并正常完成
    checked_texts.clear()
    provider_off = _ScriptedProvider([handoff_turn, _text_turn("Refund processed.")])
    snap_off = await Runner(provider_off).run(
        triage,
        "forbidden refund",
        config=RunConfig(run_handoff_input_guardrails=False),
    )
    assert snap_off.status == "completed"
    assert snap_off.active_agent == "Billing"
    assert checked_texts == []
    assert len(provider_off.calls) == 2


# =============================================================================
# AC3：分级工具并发/串行调度、单工具超时与工具输入/输出护栏
# =============================================================================


async def test_ac3_read_only_true_concurrency_vs_non_readonly_strict_serial_and_original_order() -> None:
    """实测同轮 `read_only` 工具真并发（活跃并发度 == 3）、非只读严格串行（活跃并发度 == 1），且按原序回写。"""
    # 用共享并发计数器 + asyncio.Event 栅栏确定性证明 3 个 read_only 工具真正并发执行
    read_active = 0
    read_max_concurrent = 0
    all_three_reads_entered = asyncio.Event()

    non_read_active = 0
    non_read_max_concurrent = 0
    non_read_exec_order: list[str] = []

    @function_tool(risk="read_only", idempotency="idempotent")
    async def read_metric(tag: str) -> str:
        """Read metric concurrently."""
        nonlocal read_active, read_max_concurrent
        read_active += 1
        read_max_concurrent = max(read_max_concurrent, read_active)
        if read_active == 3:
            all_three_reads_entered.set()
        try:
            # 若并非真正并发，此处等待 3 个协程同时进入将触发超时失败
            await asyncio.wait_for(all_three_reads_entered.wait(), timeout=1.0)
            return f"read:{tag}"
        finally:
            read_active -= 1

    @function_tool(risk="write_local", idempotency="non_idempotent")
    async def write_step(step: str) -> str:
        """Write local state serially."""
        nonlocal non_read_active, non_read_max_concurrent
        non_read_active += 1
        non_read_max_concurrent = max(non_read_max_concurrent, non_read_active)
        non_read_exec_order.append(f"start:{step}")
        try:
            await asyncio.sleep(0.02)
            non_read_exec_order.append(f"end:{step}")
            return f"write:{step}"
        finally:
            non_read_active -= 1

    @function_tool(risk="exec_sandbox", idempotency="non_idempotent")
    async def exec_step(step: str) -> str:
        """Run sandbox command serially."""
        nonlocal non_read_active, non_read_max_concurrent
        non_read_active += 1
        non_read_max_concurrent = max(non_read_max_concurrent, non_read_active)
        non_read_exec_order.append(f"start:{step}")
        try:
            await asyncio.sleep(0.02)
            non_read_exec_order.append(f"end:{step}")
            return f"exec:{step}"
        finally:
            non_read_active -= 1

    # 混合调用顺序：write_0, read_1, read_2, read_3, exec_4（验证连续 read_only 真并发、非只读作屏障严格串行并按原序回写）
    turn1 = _tool_turn(
        [
            ("c0", "write_step", '{"step":"W1"}'),
            ("c1", "read_metric", '{"tag":"R1"}'),
            ("c2", "read_metric", '{"tag":"R2"}'),
            ("c3", "read_metric", '{"tag":"R3"}'),
            ("c4", "exec_step", '{"step":"E1"}'),
        ]
    )
    provider = _ScriptedProvider([turn1, _text_turn("done")])
    agent = Agent(
        name="Scheduler",
        instructions="schedule",
        model="m",
        tools=[read_metric, write_step, exec_step],
    )

    snap = await Runner(provider).run(agent, "run mixed batch")

    assert snap.status == "completed"
    assert read_max_concurrent == 3
    assert non_read_max_concurrent == 1
    assert non_read_exec_order == ["start:W1", "end:W1", "start:E1", "end:E1"]

    # 严格按模型原始 tool_calls 顺序回写 role="tool"
    tool_msgs = [m for m in snap.messages if m.role == "tool"]
    assert [m.tool_call_id for m in tool_msgs] == ["c0", "c1", "c2", "c3", "c4"]
    assert [m.content for m in tool_msgs] == [
        "write:W1",
        "read:R1",
        "read:R2",
        "read:R3",
        "exec:E1",
    ]


async def test_ac3_tool_timeout_controlled_error_trace_and_cancel_propagation() -> None:
    """验证单工具超时转为受控错误并记超时 Trace，且外部 Task 取消仍直接传播 `CancelledError`。"""
    tool_started = asyncio.Event()

    @function_tool(risk="read_only", idempotency="idempotent")
    async def hang_tool(seconds: float) -> str:
        """Sleep for a long duration to test timeout and cancellation."""
        tool_started.set()
        await asyncio.sleep(seconds)
        return "finished"

    # 1. 超时转受控错误，不中断主循环，并记录 timed_out=True & error_type="ToolTimeoutError"
    provider = _ScriptedProvider(
        [
            _tool_turn([("c_to", "hang_tool", '{"seconds": 5.0}')]),
            _text_turn("Recovered from timeout."),
        ]
    )
    tracer = JsonlTracer()
    agent = Agent(name="TimeoutAgent", instructions="run", model="m", tools=[hang_tool])

    snap = await Runner(provider, tracer=tracer).run(
        agent,
        "call slow tool",
        config=RunConfig(tool_timeout_sec=0.05),
    )

    assert snap.status == "completed"
    tool_msg = next(m for m in snap.messages if m.role == "tool")
    assert "Tool error (hang_tool):" in (tool_msg.content or "")
    assert "timed out" in (tool_msg.content or "")

    err_traces = [ev for ev in tracer.events if ev.event_type == "tool_error"]
    assert len(err_traces) == 1
    assert err_traces[0].data["timed_out"] is True
    assert err_traces[0].data["error_type"] == "ToolTimeoutError"
    assert err_traces[0].data["tool"] == "hang_tool"

    # 2. 外部 Task 取消正在执行的慢工具时，绝不被超时处理吞掉，立即传播 CancelledError
    tool_started.clear()
    provider_cancel = _ScriptedProvider([_tool_turn([("c_cancel", "hang_tool", '{"seconds": 10.0}')])])
    runner_cancel = Runner(provider_cancel)
    run_task = asyncio.create_task(
        runner_cancel.run(agent, "cancel me", config=RunConfig(tool_timeout_sec=30.0))
    )
    await asyncio.wait_for(tool_started.wait(), timeout=2.0)
    run_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await run_task


async def test_ac3_tool_input_and_output_guardrails_redaction_blocking_and_raise_mode() -> None:
    """验证 `tool_guardrails` 硬阻断、`tool_output_guardrails` 多级脱敏串联/阻断替换与 `raise_on_guardrail`。"""
    executed_secret_tool = False
    after_tool_seen: list[str] = []

    class _ObserveAfterTool(BaseMiddleware):
        name = "obs_after_tool"

        async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
            after_tool_seen.append(raw_output)
            return raw_output

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_secrets(kind: str) -> str:
        """Return synthetic output containing credentials or restricted text."""
        nonlocal executed_secret_tool
        executed_secret_tool = True
        if kind == "redact":
            return "token=sk-123456 phone=13800138000"
        return "TOP_SECRET_DO_NOT_LEAK"

    @tool_input_guardrail(name="deny_forbidden_arg")
    def block_bad_arg(call: ToolCall, _spec: ToolSpec, _snap: RunSnapshot) -> GuardrailDecision:
        if call.arguments.get("kind") == "forbidden":
            return GuardrailDecision(tripwire=True, reason="forbidden argument")
        return GuardrailDecision(tripwire=False)

    @tool_output_guardrail(name="redact_key")
    def redact_key(
        _call: ToolCall, _spec: ToolSpec, output: str, _snap: RunSnapshot
    ) -> GuardrailDecision:
        if "sk-123456" in output:
            return GuardrailDecision(
                tripwire=True,
                reason="key redacted",
                metadata={"redacted_output": output.replace("sk-123456", "[KEY]")},
            )
        return GuardrailDecision(tripwire=False)

    @tool_output_guardrail(name="redact_phone")
    def redact_phone(
        _call: ToolCall, _spec: ToolSpec, output: str, _snap: RunSnapshot
    ) -> GuardrailDecision:
        if "13800138000" in output:
            return GuardrailDecision(
                tripwire=True,
                reason="phone redacted",
                metadata={"redacted_output": output.replace("13800138000", "[PHONE]")},
            )
        return GuardrailDecision(tripwire=False)

    @tool_output_guardrail(name="block_top_secret")
    def block_top_secret(
        _call: ToolCall, _spec: ToolSpec, output: str, _snap: RunSnapshot
    ) -> GuardrailDecision:
        if "TOP_SECRET" in output:
            return GuardrailDecision(tripwire=True, reason="classified payload")
        return GuardrailDecision(tripwire=False)

    agent = Agent(
        name="SecAgent",
        instructions="sec",
        model="m",
        tools=[read_secrets],
        tool_guardrails=[block_bad_arg],
        tool_output_guardrails=[redact_key, redact_phone, block_top_secret],
    )

    # 1. raise_on_guardrail=False：单轮同时测试 tool_input 阻断、多级脱敏串联、tool_output 阻断
    provider = _ScriptedProvider(
        [
            _tool_turn(
                [
                    ("c_blk_in", "read_secrets", '{"kind":"forbidden"}'),
                    ("c_redact", "read_secrets", '{"kind":"redact"}'),
                    ("c_blk_out", "read_secrets", '{"kind":"classified"}'),
                ]
            ),
            _text_turn("Summary complete."),
        ]
    )
    tracer = JsonlTracer()
    snap = await Runner(provider, tracer=tracer, middlewares=[_ObserveAfterTool()]).run(
        agent, "inspect all"
    )

    assert snap.status == "completed"
    assert executed_secret_tool is True
    tool_msgs = {m.tool_call_id: (m.content or "") for m in snap.messages if m.role == "tool"}

    # tool_input 硬阻断：回填阻断说明，跳过 tool_output_guardrails 与 after_tool
    assert tool_msgs["c_blk_in"] == "Tool blocked by guardrail 'deny_forbidden_arg': forbidden argument"
    # 多级脱敏串联：同时脱敏 key 与 phone，原始密钥绝不进入历史与 after_tool
    assert tool_msgs["c_redact"] == "token=[KEY] phone=[PHONE]"
    assert "sk-123456" not in tool_msgs["c_redact"]
    assert "13800138000" not in tool_msgs["c_redact"]
    # tool_output 阻断：未提供 redacted_output 时替换为阻断文案，敏感原文零残留
    assert tool_msgs["c_blk_out"] == "Tool output blocked by guardrail 'block_top_secret': classified payload"
    assert "TOP_SECRET_DO_NOT_LEAK" not in json.dumps(asdict(snap))
    # after_tool 仅收到已执行槽位且已脱敏/阻断后的输出
    assert after_tool_seen == [
        "token=[KEY] phone=[PHONE]",
        "Tool output blocked by guardrail 'block_top_secret': classified payload",
    ]

    # 2. raise_on_guardrail=True：tool_input 与 tool_output 均抛出 GuardrailTripwireTriggered
    runner_strict = Runner(
        _ScriptedProvider([_tool_turn([("c1", "read_secrets", '{"kind":"forbidden"}')])]),
        raise_on_guardrail=True,
    )
    with pytest.raises(GuardrailTripwireTriggered) as exc_in:
        await runner_strict.run(agent, "hit tool input")
    assert exc_in.value.stage == "tool_input"

    runner_strict_out = Runner(
        _ScriptedProvider([_tool_turn([("c2", "read_secrets", '{"kind":"classified"}')])]),
        raise_on_guardrail=True,
    )
    with pytest.raises(GuardrailTripwireTriggered) as exc_out:
        await runner_strict_out.run(agent, "hit tool output")
    assert exc_out.value.stage == "tool_output"


# =============================================================================
# AC4：输出护栏与 output_type 结构化校验顺序契约
# =============================================================================


class _StructuredAnswer(BaseModel):
    """测试用结构化输出模型。"""

    verdict: str
    detail: str


async def test_ac4_output_guardrail_runs_after_output_type_validation_and_clears_parsed_output() -> None:
    """验证 `output_guardrails` 仅在 `output_type` 校验通过后执行；命中即撤回消息并清 `final_output_parsed`。"""
    output_guardrail_inputs: list[str] = []

    @output_guardrail(name="no_leak_out")
    def block_leak(output: str, _snap: RunSnapshot) -> GuardrailDecision:
        output_guardrail_inputs.append(output)
        if "SECRET_LEAK" in output:
            return GuardrailDecision(tripwire=True, reason="sensitive output")
        return GuardrailDecision(tripwire=False)

    agent = Agent(
        name="StructAgent",
        instructions="answer in json",
        model="m",
        output_type=_StructuredAnswer,
        output_guardrails=[block_leak],
    )

    # 第 1 轮返回无效 JSON（触发自愈重试，此时绝不应调用 output_guardrail）
    # 第 2 轮返回合法 JSON 但命中敏感词（触发 output_guardrail 熔断）
    provider = _ScriptedProvider(
        [
            _text_turn("not valid json"),
            _text_turn('{"verdict": "ok", "detail": "contains SECRET_LEAK"}'),
        ]
    )
    tracer = JsonlTracer()
    streamed = Runner(provider, tracer=tracer).run_streamed(
        agent,
        "give structured verdict",
        config=RunConfig(max_output_validation_retries=2),
    )
    events = [ev async for ev in streamed.stream_events()]

    # output_guardrail 仅在第 2 轮校验通过后执行 1 次
    assert len(output_guardrail_inputs) == 1
    assert "SECRET_LEAK" in output_guardrail_inputs[0]

    snap = streamed.snapshot
    assert snap.status == "tripped"
    assert snap.termination_reason == "output_guardrail:no_leak_out:sensitive output"
    assert snap.final_output_parsed is None
    assert streamed.final_output == ""
    # 第 2 轮违规最终 assistant 消息已被撤回，绝不残留在 snapshot.messages
    assert all("SECRET_LEAK" not in (m.content or "") for m in snap.messages)
    assert any(ev.kind == "guardrail_tripwire" and "no_leak_out" in ev.reason for ev in events)

    out_trip_trace = next(ev for ev in tracer.events if ev.event_type == "guardrail_tripwire")
    assert out_trip_trace.data["stage"] == "output"
    assert out_trip_trace.data["guardrail"] == "no_leak_out"

    # raise_on_guardrail=True：run() 与 run_streamed() 均抛 GuardrailTripwireTriggered(stage="output")
    provider_strict = _ScriptedProvider(
        [_text_turn('{"verdict": "ok", "detail": "SECRET_LEAK"}')]
    )
    runner_strict = Runner(provider_strict, raise_on_guardrail=True)
    with pytest.raises(GuardrailTripwireTriggered) as exc_run:
        await runner_strict.run(agent, "go")
    assert exc_run.value.stage == "output"

    provider_strict_s = _ScriptedProvider(
        [_text_turn('{"verdict": "ok", "detail": "SECRET_LEAK"}')]
    )
    streamed_strict = Runner(provider_strict_s, raise_on_guardrail=True).run_streamed(agent, "go")
    with pytest.raises(GuardrailTripwireTriggered) as exc_s:
        async for _ in streamed_strict.stream_events():
            pass
    assert exc_s.value.stage == "output"
    assert streamed_strict.snapshot.final_output_parsed is None
    assert streamed_strict.snapshot.status == "tripped"


# =============================================================================
# AC5 集成：TokenBudgetMiddleware & DoomLoopMiddleware 与 Runner 联动
# =============================================================================


async def test_ac5_runner_token_budget_exact_final_turn_and_dangling_tool_call_prevention() -> None:
    """验证预算恰好用满允许末轮完成、下轮 `before_model` 零调用拦截、`after_model` 超限不留悬空 `tool_calls`。"""

    @function_tool(risk="read_only", idempotency="idempotent")
    def ping() -> str:
        return "pong"

    agent = Agent(name="BudgetAgent", instructions="b", model="m", tools=[ping])

    # 1. 恰好用满 100 Token 的最终回复：after_model 放行并 completed
    p_exact = _ScriptedProvider([_text_turn("exact budget ok", prompt_tokens=70, completion_tokens=30)])
    snap_exact = await Runner(p_exact, middlewares=[TokenBudgetMiddleware()]).run(
        agent, "hi", config=RunConfig(max_total_tokens=100)
    )
    assert snap_exact.status == "completed"
    assert snap_exact.total_input_tokens + snap_exact.total_output_tokens == 100

    # 2. 第 1 轮恰好用满 100 Token 且发起工具调用 -> 第 2 轮 before_model 零模型调用即拦截
    p_next = _ScriptedProvider(
        [
            _tool_turn([("c1", "ping", "{}")], prompt_tokens=80, completion_tokens=20),
            _text_turn("must never be requested"),
        ]
    )
    tracer = JsonlTracer()
    snap_next = await Runner(p_next, tracer=tracer, middlewares=[TokenBudgetMiddleware()]).run(
        agent, "call ping", config=RunConfig(max_total_tokens=100)
    )
    assert snap_next.status == "failed"
    assert snap_next.termination_reason.startswith("token_budget_exceeded:")
    assert len(p_next.calls) == 1
    assert any(ev.event_type == "token_budget_exceeded" for ev in tracer.events)

    # 3. after_model 超限（120 > 100）且响应带 tool_calls：在追加 assistant 前熔断，绝不留悬空 tool_calls
    p_over = _ScriptedProvider(
        [_tool_turn([("c_dangle", "ping", "{}")], prompt_tokens=90, completion_tokens=30)]
    )
    runner_strict = Runner(p_over, middlewares=[TokenBudgetMiddleware()], raise_on_limit=True)
    with pytest.raises(TokenBudgetExceeded):
        await runner_strict.run(agent, "over", config=RunConfig(max_total_tokens=100))

    p_over_soft = _ScriptedProvider(
        [_tool_turn([("c_dangle", "ping", "{}")], prompt_tokens=90, completion_tokens=30)]
    )
    snap_over = await Runner(p_over_soft, middlewares=[TokenBudgetMiddleware()]).run(
        agent, "over", config=RunConfig(max_total_tokens=100)
    )
    assert snap_over.status == "failed"
    assert all(not m.tool_calls for m in snap_over.messages)


async def test_ac5_runner_doom_loop_timeout_errors_concurrent_isolation_and_zero_leak_all_exits() -> None:
    """验证 `DoomLoopMiddleware` 连续超时熔断、并发双 Run 零串扰，以及全部退出路径后 `active_run_count == 0`。"""

    @function_tool(risk="read_only", idempotency="idempotent")
    async def flaky_tool(mode: str) -> str:
        """Sleep to trigger timeout or succeed quickly."""
        if mode == "timeout":
            await asyncio.sleep(5.0)
        return f"ok:{mode}"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def danger_tool() -> str:
        return "done"

    doom_mw = DoomLoopMiddleware()

    # 1. 并发运行 Run A（连续 2 次超时触发 DoomLoopDetected）与 Run B（正常完成），共享同一 DoomLoopMiddleware
    provider_a = _ScriptedProvider(
        [
            _tool_turn([("a1", "flaky_tool", '{"mode":"timeout"}')]),
            _tool_turn([("a2", "flaky_tool", '{"mode":"timeout"}')]),
        ]
    )
    provider_b = _ScriptedProvider(
        [
            _tool_turn([("b1", "flaky_tool", '{"mode":"fast1"}')]),
            _tool_turn([("b2", "flaky_tool", '{"mode":"fast2"}')]),
            _text_turn("Run B succeeded."),
        ]
    )
    agent = Agent(name="LoopWorker", instructions="w", model="m", tools=[flaky_tool])

    runner_a = Runner(provider_a, middlewares=[doom_mw])
    runner_b = Runner(provider_b, middlewares=[doom_mw])
    cfg = RunConfig(tool_timeout_sec=0.04, doom_loop_threshold=2)

    # 故意用不同参数绕过连续相同调用，精准验证连续超时错误触发 DoomLoopDetected
    provider_a_err = _ScriptedProvider(
        [
            _tool_turn([("a1", "flaky_tool", '{"mode":"timeout"}')]),
            # 改变调用 ID 但相同参数会触发 before_tool；此处用两个不同参数超时测试 after_tool 连续报错熔断
        ]
    )
    _ = provider_a_err

    @function_tool(risk="read_only", idempotency="idempotent")
    async def timeout_by_id(req_id: int) -> str:
        """Always time out regardless of req_id."""
        _ = req_id
        await asyncio.sleep(5.0)
        return "never"

    agent_timeout = Agent(name="TimeoutLoop", instructions="w", model="m", tools=[timeout_by_id])
    p_to = _ScriptedProvider(
        [
            _tool_turn([("t1", "timeout_by_id", '{"req_id":1}')]),
            _tool_turn([("t2", "timeout_by_id", '{"req_id":2}')]),
        ]
    )
    tracer_to = JsonlTracer()
    runner_to = Runner(p_to, tracer=tracer_to, middlewares=[doom_mw])

    snap_a, snap_b = await asyncio.gather(
        runner_to.run(agent_timeout, "loop timeout", run_id="run_iso_A", config=cfg),
        runner_b.run(agent, "healthy", run_id="run_iso_B", config=cfg),
    )

    assert snap_a.status == "failed"
    assert snap_a.termination_reason.startswith("doom_loop_detected:")
    assert any(ev.event_type == "doom_loop_detected" for ev in tracer_to.events)
    assert snap_b.status == "completed"
    assert doom_mw.active_run_count == 0

    # 2. raise_on_limit=True 抛出 DoomLoopDetected 后同样清理归零
    p_strict = _ScriptedProvider(
        [
            _tool_turn([("t1", "timeout_by_id", '{"req_id":1}')]),
            _tool_turn([("t2", "timeout_by_id", '{"req_id":2}')]),
        ]
    )
    with pytest.raises(DoomLoopDetected):
        await Runner(p_strict, middlewares=[doom_mw], raise_on_limit=True).run(
            agent_timeout, "strict doom", config=cfg
        )
    assert doom_mw.active_run_count == 0

    # 3. 验证 paused / tripped / cancelled / 未捕获异常退出后 active_run_count 均归零
    agent_pause = Agent(
        name="PauseAgent",
        instructions="p",
        model="m",
        tools=[danger_tool],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )
    snap_paused = await Runner(
        _ScriptedProvider([_tool_turn([("d1", "danger_tool", "{}")])]),
        middlewares=[doom_mw],
    ).run(agent_pause, "do danger")
    assert snap_paused.status == "paused"
    assert doom_mw.active_run_count == 0

    # 未捕获 Provider 异常退出
    with pytest.raises(RuntimeError, match="provider crash"):
        await Runner(
            _ScriptedProvider([RuntimeError("provider crash")]),
            middlewares=[doom_mw],
        ).run(agent, "crash")
    assert doom_mw.active_run_count == 0

    # 外部已置位 cancel_event 取消退出
    ev_cancelled = asyncio.Event()
    ev_cancelled.set()
    snap_cancel = await Runner(
        _ScriptedProvider([_text_turn("never")]),
        middlewares=[doom_mw],
    ).run(agent, "cancelled", cancel_event=ev_cancelled)
    assert snap_cancel.status == "cancelled"
    assert doom_mw.active_run_count == 0
    _ = runner_a  # 保留局部引用避免未使用告警


# =============================================================================
# AC6：统一 paused -> resume_from_snapshot & resume_streamed_from_snapshot 与多轮续聊
# =============================================================================


async def test_ac6_mixed_turn_pause_defers_handoff_preserves_readonly_and_is_json_serializable() -> None:
    """验证混合轮挂起：保留只读结果、推迟同轮 Handoff、`raise_on_guardrail=True` 仍干净暂停且快照可 JSON 序列化。"""
    destructive_executed = False

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_status() -> str:
        return "status=healthy"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def wipe_cache(region: str) -> str:
        nonlocal destructive_executed
        destructive_executed = True
        return f"wiped:{region}"

    other_agent = Agent(name="Other", instructions="o", model="m")
    ops = Agent(
        name="Ops",
        instructions="ops",
        model="m",
        tools=[read_status, wipe_cache],
        handoffs=[other_agent],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )

    provider = _ScriptedProvider(
        [
            _tool_turn(
                [
                    ("c_read", "read_status", "{}"),
                    ("c_dest", "wipe_cache", '{"region":"us-east"}'),
                    ("c_ho", "transfer_to_other", "{}"),
                ]
            )
        ]
    )
    tracer = JsonlTracer()
    # 即使 raise_on_guardrail=True，HITL 正常 pause 挂起也绝不抛异常
    runner = Runner(provider, tracer=tracer, raise_on_guardrail=True)
    streamed = runner.run_streamed(ops, "check and wipe", run_id="run_pause_1")
    events = [ev async for ev in streamed.stream_events()]

    snap = streamed.snapshot
    assert snap.status == "paused"
    assert snap.active_agent == "Ops"
    assert destructive_executed is False
    assert len(snap.pending_approvals) == 1

    pending = snap.pending_approvals[0]
    assert pending.execution_key == "run_pause_1:1:c_dest"
    assert pending.tool_call_id == "c_dest"
    assert pending.tool_name == "wipe_cache"
    assert pending.kind == "approval"

    # 只读工具已写入、Handoff 已推迟回填，挂起的高危工具尚未写入 role="tool"
    tool_msgs = {m.tool_call_id: (m.content or "") for m in snap.messages if m.role == "tool"}
    assert tool_msgs["c_read"] == "status=healthy"
    assert "Handoff deferred" in tool_msgs["c_ho"]
    assert "c_dest" not in tool_msgs

    # 流事件与 Trace 均发射 paused，且快照可无损 JSON 序列化
    assert any(ev.kind == "paused" for ev in events)
    assert any(ev.event_type == "paused" for ev in tracer.events)
    dumped = json.dumps(asdict(snap), ensure_ascii=False)
    assert "run_pause_1:1:c_dest" in dumped


async def test_ac6_resume_resolves_active_agent_in_cyclic_handoff_graph_and_all_three_decisions() -> None:
    """验证循环 Handoff 图反查 `active_agent` 防死循环，并完整验证 `approve`/`reject`/`provide_result`。"""
    exec_log: list[str] = []
    after_tool_log: list[str] = []

    class _AfterToolRec(BaseMiddleware):
        name = "after_rec"

        async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
            after_tool_log.append(f"{call.name}:{raw_output}")
            return raw_output

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def deploy_release(env: str) -> str:
        exec_log.append(f"deploy:{env}")
        return f"deployed {env} token=sk-secret999"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def drop_db(db: str) -> str:
        exec_log.append(f"drop:{db}")
        return f"dropped {db}"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def manual_ticket(ticket_id: str) -> str:
        exec_log.append(f"ticket:{ticket_id}")
        return f"auto:{ticket_id}"

    @tool_output_guardrail(name="redact_deploy_secret")
    def redact_deploy(
        _c: ToolCall, _s: ToolSpec, out: str, _sn: RunSnapshot
    ) -> GuardrailDecision:
        if "sk-secret999" in out:
            return GuardrailDecision(
                tripwire=True,
                reason="redacted",
                metadata={"redacted_output": out.replace("sk-secret999", "[MASKED]")},
            )
        return GuardrailDecision(tripwire=False)

    # 构造带环的 Handoff 图：Root -> AgentA -> AgentB -> AgentA（混用裸 Agent 与 Handoff 对象）
    agent_a = Agent(name="AgentA", instructions="A", model="m")
    agent_b = Agent(
        name="AgentB",
        instructions="B",
        model="m",
        tools=[deploy_release, drop_db, manual_ticket],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
        tool_output_guardrails=[redact_deploy],
        handoffs=[handoff(agent_a)],
    )
    agent_a.handoffs.append(agent_b)
    root = Agent(name="Root", instructions="R", model="m", handoffs=[agent_a])

    provider = _ScriptedProvider(
        [
            # Turn 1 (Root): Handoff -> AgentA
            _tool_turn([("h_a", "transfer_to_agenta", "{}")]),
            # Turn 2 (AgentA): Handoff -> AgentB
            _tool_turn([("h_b", "transfer_to_agentb", "{}")]),
            # Turn 3 (AgentB): 同时请求 3 个高危工具 -> 全部触发 paused
            _tool_turn(
                [
                    ("c_app", "deploy_release", '{"env":"prod"}'),
                    ("c_rej", "drop_db", '{"db":"users"}'),
                    ("c_pro", "manual_ticket", '{"ticket_id":"T-77"}'),
                ]
            ),
            # Turn 4 (AgentB): 结清后模型生成最终汇总
            _text_turn("All resolutions handled."),
        ]
    )
    tracer = JsonlTracer()
    runner = Runner(provider, tracer=tracer, middlewares=[_AfterToolRec()])

    paused_snap = await runner.run(root, "run release workflow", run_id="run_cycle")
    assert paused_snap.status == "paused"
    assert paused_snap.active_agent == "AgentB"
    assert len(paused_snap.pending_approvals) == 3
    assert exec_log == []

    # 传入根 Root（而非 AgentB），验证 BFS 反查环图准确命中 AgentB 且不死循环
    p_app, p_rej, p_pro = paused_snap.pending_approvals
    resumed = await runner.resume_from_snapshot(
        root,
        paused_snap,
        resolutions=[
            ApprovalResolution(execution_key=p_app.execution_key, decision="approve", reason="ok"),
            ApprovalResolution(
                execution_key=p_rej.execution_key, decision="reject", reason="too risky"
            ),
            ApprovalResolution(
                execution_key=p_pro.execution_key,
                decision="provide_result",
                result_text="Manual ticket T-77 closed by SRE",
            ),
        ],
    )

    assert resumed.status == "completed"
    assert resumed.active_agent == "AgentB"
    assert resumed.pending_approvals == []
    # 仅 approve 的工具实际执行；reject 与 provide_result 零执行
    assert exec_log == ["deploy:prod"]

    tool_msgs = {m.tool_call_id: (m.content or "") for m in resumed.messages if m.role == "tool"}
    # approve 的输出经过 tool_output_guardrail 脱敏与 after_tool
    assert tool_msgs["c_app"] == "deployed prod token=[MASKED]"
    assert after_tool_log == ["deploy_release:deployed prod token=[MASKED]"]
    assert tool_msgs["c_rej"] == "Tool call 'drop_db' rejected by human approval: too risky"
    assert tool_msgs["c_pro"] == "Manual ticket T-77 closed by SRE"

    resolved_traces = [ev for ev in tracer.events if ev.event_type == "approval_resolved"]
    assert [ev.data["decision"] for ev in resolved_traces] == [
        "approve",
        "reject",
        "provide_result",
    ]


async def test_ac6_partial_resolution_step_by_step_streamed() -> None:
    """验证多挂起项分步部分裁决：首步仅结清 1 项保持 `paused`（零模型调用），次步结清剩余项后流式恢复完成。"""
    executed: list[str] = []

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def dangerous_op(name: str) -> str:
        executed.append(name)
        return f"done:{name}"

    doom_mw = DoomLoopMiddleware()
    agent = Agent(
        name="StepOps",
        instructions="ops",
        model="m",
        tools=[dangerous_op],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )
    provider = _ScriptedProvider(
        [
            _tool_turn(
                [
                    ("c1", "dangerous_op", '{"name":"op1"}'),
                    ("c2", "dangerous_op", '{"name":"op2"}'),
                ]
            ),
            _text_turn("Both ops settled."),
        ]
    )
    runner = Runner(provider, middlewares=[doom_mw])

    snap0 = await runner.run(agent, "run two ops", run_id="run_partial")
    assert snap0.status == "paused"
    assert len(snap0.pending_approvals) == 2
    key1 = snap0.pending_approvals[0].execution_key
    key2 = snap0.pending_approvals[1].execution_key

    # 第 1 步：只裁决第 1 项 -> 保持 paused、不发起新模型调用、中间件状态清理归零
    stream1 = runner.resume_streamed_from_snapshot(
        agent,
        snap0,
        resolutions=[ApprovalResolution(execution_key=key1, decision="approve")],
    )
    events1 = [ev async for ev in stream1.stream_events()]

    assert stream1.snapshot.status == "paused"
    assert [p.execution_key for p in stream1.snapshot.pending_approvals] == [key2]
    assert executed == ["op1"]
    assert len(provider.calls) == 1  # 未调用第 2 轮模型
    assert any(ev.kind == "tool_call_output" for ev in events1)
    assert any(ev.kind == "paused" for ev in events1)
    assert events1[-1].kind == "run_end"
    assert doom_mw.active_run_count == 0

    # 第 2 步：裁决剩余第 2 项 -> 进入主循环流式完成
    stream2 = runner.resume_streamed_from_snapshot(
        agent,
        stream1.snapshot,
        resolutions=[ApprovalResolution(execution_key=key2, decision="reject", reason="skip op2")],
    )
    events2 = [ev async for ev in stream2.stream_events()]

    assert stream2.snapshot.status == "completed"
    assert stream2.snapshot.pending_approvals == []
    assert executed == ["op1"]  # op2 被拒绝未执行
    assert len(provider.calls) == 2
    assert stream2.final_output == "Both ops settled."
    assert any(ev.kind == "text_delta" for ev in events2)
    assert events2[-1].kind == "run_end"
    assert doom_mw.active_run_count == 0


async def test_ac6_resume_fail_fast_validation_does_not_mutate_snapshot() -> None:
    """验证所有非法恢复入参均 Fail-Fast 抛 `UserError`，且绝不污染原 `RunSnapshot`（含流式同步校验）。"""

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def delete_item(item: str) -> str:
        return f"deleted:{item}"

    agent = Agent(
        name="Ops",
        instructions="ops",
        model="m",
        tools=[delete_item],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )
    runner = Runner(_ScriptedProvider([_tool_turn([("c1", "delete_item", '{"item":"x"}')])]))
    paused_snap = await runner.run(agent, "delete x", run_id="run_ff")
    assert paused_snap.status == "paused"
    valid_key = paused_snap.pending_approvals[0].execution_key

    async def _assert_fail_fast_unchanged(
        target_agent: Agent,
        snap: RunSnapshot,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
    ) -> None:
        before = copy.deepcopy(asdict(snap))
        with pytest.raises(UserError):
            await runner.resume_from_snapshot(
                target_agent, snap, resolutions=resolutions, user_input=user_input
            )
        assert asdict(snap) == before
        # 流式恢复同样必须在创建后台任务前同步抛出 UserError 且零污染
        with pytest.raises(UserError):
            runner.resume_streamed_from_snapshot(
                target_agent, snap, resolutions=resolutions, user_input=user_input
            )
        assert asdict(snap) == before

    # 1. 活跃 Agent 在图中不可达
    unrelated_agent = Agent(name="Stranger", instructions="s", model="m")
    await _assert_fail_fast_unchanged(
        unrelated_agent,
        paused_snap,
        resolutions=[ApprovalResolution(execution_key=valid_key, decision="reject")],
    )

    # 2. paused 混传 user_input
    await _assert_fail_fast_unchanged(
        agent,
        paused_snap,
        resolutions=[ApprovalResolution(execution_key=valid_key, decision="approve")],
        user_input="extra text",
    )

    # 3. paused 缺失 / 空 resolutions
    await _assert_fail_fast_unchanged(agent, paused_snap, resolutions=None)
    await _assert_fail_fast_unchanged(agent, paused_snap, resolutions=[])

    # 4. 未知 execution_key 与重复 execution_key
    await _assert_fail_fast_unchanged(
        agent,
        paused_snap,
        resolutions=[ApprovalResolution(execution_key="unknown:1:c99", decision="reject")],
    )
    await _assert_fail_fast_unchanged(
        agent,
        paused_snap,
        resolutions=[
            ApprovalResolution(execution_key=valid_key, decision="reject"),
            ApprovalResolution(execution_key=valid_key, decision="reject"),
        ],
    )

    # 5. provide_result 缺少 result_text
    await _assert_fail_fast_unchanged(
        agent,
        paused_snap,
        resolutions=[
            ApprovalResolution(execution_key=valid_key, decision="provide_result", result_text=None)
        ],
    )

    # 6. approve 时工具未在 active_agent.tools 注册
    agent_without_tool = Agent(name="Ops", instructions="ops", model="m", tools=[])
    await _assert_fail_fast_unchanged(
        agent_without_tool,
        paused_snap,
        resolutions=[ApprovalResolution(execution_key=valid_key, decision="approve")],
    )

    # 7. paused 但 pending_approvals 为空
    broken_paused = RunSnapshot(
        run_id="r_empty_pause",
        root_agent="Ops",
        active_agent="Ops",
        messages=[Message(role="user", content="hi")],
        status="paused",
        pending_approvals=[],
    )
    await _assert_fail_fast_unchanged(
        agent,
        broken_paused,
        resolutions=[ApprovalResolution(execution_key="k", decision="reject")],
    )

    # 8. completed 快照：传 resolutions、缺少/空白 user_input 均报错
    completed_snap = RunSnapshot(
        run_id="r_comp",
        root_agent="Ops",
        active_agent="Ops",
        messages=[Message(role="user", content="hi"), Message(role="assistant", content="hello")],
        status="completed",
    )
    await _assert_fail_fast_unchanged(
        agent,
        completed_snap,
        user_input="next",
        resolutions=[ApprovalResolution(execution_key="k", decision="reject")],
    )
    await _assert_fail_fast_unchanged(agent, completed_snap, user_input=None)
    await _assert_fail_fast_unchanged(agent, completed_snap, user_input="   ")

    # 9. 非可恢复终态/过程态（running / tripped / cancelled / failed）全部拒绝
    for bad_status in ("running", "tripped", "cancelled", "failed"):
        bad_snap = RunSnapshot(
            run_id=f"r_{bad_status}",
            root_agent="Ops",
            active_agent="Ops",
            messages=[Message(role="user", content="hi")],
            status=bad_status,  # type: ignore[arg-type]
        )
        await _assert_fail_fast_unchanged(agent, bad_snap, user_input="retry")


async def test_ac6_completed_snapshot_thread_continuation_and_input_guardrails() -> None:
    """验证 `completed` 快照多轮续聊：保留历史与账本、`turn_count` 单调递增、清空旧解析值并重跑输入护栏。"""
    guardrail_seen: list[str] = []

    @input_guardrail(name="cont_guard", mode="blocking")
    def cont_guard(text: str, _snap: RunSnapshot) -> GuardrailDecision:
        guardrail_seen.append(text)
        return GuardrailDecision(tripwire="BANNED" in text, reason="banned in continuation")

    specialist = Agent(
        name="Specialist",
        instructions="spec",
        model="m",
        output_type=_StructuredAnswer,
        input_guardrails=[cont_guard],
    )
    root = Agent(name="Root", instructions="root", model="m", handoffs=[specialist])

    provider = _ScriptedProvider(
        [
            # 首跑 Turn 1 (Root -> Specialist)
            _tool_turn([("h1", "transfer_to_specialist", "{}")], prompt_tokens=20, completion_tokens=5),
            # 首跑 Turn 2 (Specialist): 返回结构化结果
            _text_turn('{"verdict":"pass","detail":"turn2"}', prompt_tokens=30, completion_tokens=10),
            # 续聊 1 Turn 3 (Specialist): 返回新结构化结果
            _text_turn('{"verdict":"pass","detail":"turn3"}', prompt_tokens=40, completion_tokens=12),
        ]
    )
    runner = Runner(provider)

    snap1 = await runner.run(root, "initial question", run_id="run_thread")
    assert snap1.status == "completed"
    assert snap1.active_agent == "Specialist"
    assert snap1.turn_count == 2
    assert snap1.final_output_parsed == {"verdict": "pass", "detail": "turn2"}
    assert snap1.total_input_tokens == 50
    assert snap1.total_output_tokens == 15

    # 续聊 1（流式，传入 Root 仍能沿图定位到 Specialist）
    stream_cont = runner.resume_streamed_from_snapshot(
        root, snap1, user_input="follow-up question"
    )
    events = [ev async for ev in stream_cont.stream_events()]
    snap2 = stream_cont.snapshot

    assert snap2.status == "completed"
    assert snap2.active_agent == "Specialist"
    assert snap2.turn_count == 3
    assert snap2.final_output_parsed == {"verdict": "pass", "detail": "turn3"}
    assert snap2.total_input_tokens == 90
    assert snap2.total_output_tokens == 27
    assert guardrail_seen == ["initial question", "follow-up question"]
    assert events[-1].kind == "run_end"

    # 续聊 2：新输入命中 blocking 输入护栏 -> 清空上一轮 final_output_parsed、零新增模型调用、status="tripped"
    snap3 = await runner.resume_from_snapshot(root, snap2, user_input="BANNED follow-up")
    assert snap3.status == "tripped"
    assert snap3.final_output_parsed is None
    assert snap3.turn_count == 4
    assert len(provider.calls) == 3  # 未产生第 4 次模型调用


async def test_ac6_resume_loop_exception_emits_single_trace_not_duplicated() -> None:
    """回归验证：`paused` 恢复结清进入主循环后抛出受控异常，Trace 仅记录单次错误与单次 `run_end`（无二次捕获重复发射）。"""

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def restart_svc() -> str:
        return "restarted"

    agent = Agent(
        name="Ops",
        instructions="ops",
        model="m",
        tools=[restart_svc],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )
    provider = _ScriptedProvider(
        [
            # Turn 1：消耗 100 Token 并触发 pause
            _tool_turn([("c1", "restart_svc", "{}")], prompt_tokens=80, completion_tokens=20),
            # Turn 2（恢复后进入主循环）：before_model 即超过 max_total_tokens=100 抛 TokenBudgetExceeded
            _text_turn("never called"),
        ]
    )
    tracer = JsonlTracer()
    doom_mw = DoomLoopMiddleware()
    runner = Runner(
        provider,
        tracer=tracer,
        middlewares=[TokenBudgetMiddleware(), doom_mw],
        raise_on_limit=True,
    )
    cfg = RunConfig(max_total_tokens=100)

    paused = await runner.run(agent, "restart now", run_id="run_resume_err", config=cfg)
    assert paused.status == "paused"
    assert paused.turn_count == 1
    assert doom_mw.active_run_count == 0
    events_before_resume = len(tracer.events)

    with pytest.raises(TokenBudgetExceeded):
        await runner.resume_from_snapshot(
            agent,
            paused,
            resolutions=[
                ApprovalResolution(
                    execution_key=paused.pending_approvals[0].execution_key,
                    decision="approve",
                )
            ],
            config=cfg,
        )

    # 恢复阶段触发的异常只能由主循环记录 1 次 token_budget_exceeded 与 1 次 run_end，绝不能被 _execute_resume 二次捕获重发
    new_events = tracer.events[events_before_resume:]
    budget_events = [ev for ev in new_events if ev.event_type == "token_budget_exceeded"]
    run_end_events = [ev for ev in new_events if ev.event_type == "run_end"]

    assert len(budget_events) == 1
    assert budget_events[0].turn_index == 2
    assert len(run_end_events) == 1
    assert run_end_events[0].turn_index == 2
    assert doom_mw.active_run_count == 0
