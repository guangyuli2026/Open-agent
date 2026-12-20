"""Step 1 离线单元测试：结构化输出、自愈重试、Handoff 切换、状态同步与 parent_run_id 全链路透传。"""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from enum import StrEnum
from typing import Any, TypedDict
from uuid import UUID

import httpx
import pytest
from pydantic import BaseModel, Field, field_validator

from src.core import (
    OutputSchema,
    OutputValidationError,
    UserError,
    build_output_schema,
    extract_json_payload,
)
from src.core.exceptions import MaxTurnsExceeded
from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import Agent, Message, ModelChunk, RunConfig, TurnContext
from src.providers.openai_compat import OpenAICompatibleProvider
from tests.test_runner import ScriptedProvider


class Severity(StrEnum):
    LOW = "low"
    HIGH = "high"


class Finding(BaseModel):
    title: str
    severity: Severity


class ReportModel(BaseModel):
    report_id: UUID
    created_at: datetime
    score: Decimal
    findings: list[Finding]


class SimpleAnswer(BaseModel):
    answer: str
    confidence: int = Field(ge=0, le=100)


class OpenMetaModel(BaseModel):
    summary: str
    extra: dict[str, Any]


# ---------------------------------------------------------------------------
# OutputSchema 与 extract_json_payload 单元测试
# ---------------------------------------------------------------------------


def test_build_output_schema_validation_name_and_strict_downgrade() -> None:
    # 非 BaseModel 子类立即 Fail-Fast
    for bad in (int, dict, list[int], "not_a_model"):
        with pytest.raises(UserError):
            build_output_schema(bad)  # type: ignore[arg-type]

    # 正常 BaseModel 编译为严格 Schema，并剥离顶层 title
    schema = build_output_schema(SimpleAnswer)
    assert isinstance(schema, OutputSchema)
    assert schema.name == "SimpleAnswer"
    assert "title" not in schema.raw_json_schema
    assert schema.strict_json_schema is not None
    assert schema.strict_json_schema["additionalProperties"] is False
    assert set(schema.strict_json_schema["required"]) == {"answer", "confidence"}

    rf = schema.to_openai_response_format()
    assert rf is not None
    assert rf["type"] == "json_schema"
    assert rf["json_schema"]["strict"] is True
    # 确认返回深拷贝，避免外部篡改内部缓存
    rf["json_schema"]["schema"]["mutated"] = True
    assert "mutated" not in schema.strict_json_schema

    # 含开放 dict[str, Any] 的模型平滑降级（strict_json_schema=None）
    open_schema = build_output_schema(OpenMetaModel)
    assert open_schema.strict_json_schema is None
    assert open_schema.to_openai_response_format() is None
    prompt = open_schema.build_prompt_instruction()
    assert "OpenMetaModel" in prompt
    assert '"additionalProperties":true' in prompt

    # 非 ASCII 模型名回退为 "structured_output"；超长名截断至 64 字符
    class 中文输出(BaseModel):
        ok: bool

    assert build_output_schema(中文输出).name == "structured_output"

    long_cls = type("A" * 80, (BaseModel,), {"__annotations__": {"x": int}})
    assert len(build_output_schema(long_cls).name) == 64


def test_extract_json_payload_variants_and_error_truncation() -> None:
    assert extract_json_payload("   \n\t ") == ""
    assert extract_json_payload('{"answer": "ok", "confidence": 90}') == '{"answer": "ok", "confidence": 90}'

    # Markdown json / JSON / 无标记代码块
    fenced_json = 'Here you go:\n```json\n{"answer": "a", "confidence": 80}\n```\nDone.'
    assert extract_json_payload(fenced_json) == '{"answer": "a", "confidence": 80}'

    fenced_upper = '```JSON\n{"answer": "b", "confidence": 70}\n```'
    assert extract_json_payload(fenced_upper) == '{"answer": "b", "confidence": 70}'

    fenced_plain = '```\n{"answer": "c", "confidence": 60}\n```'
    assert extract_json_payload(fenced_plain) == '{"answer": "c", "confidence": 60}'

    # 多代码块场景：json 标记块优先于前置无标记代码块
    multi_blocks = (
        '```\n{"answer": "untagged", "confidence": 10}\n```\n'
        '```json\n{"answer": "tagged", "confidence": 99}\n```'
    )
    assert extract_json_payload(multi_blocks) == '{"answer": "tagged", "confidence": 99}'

    # 所有代码块均有语法错误时返回首个优先块去空白正文
    bad_fence = 'Prefix\n```json\n{"answer": broken}\n```'
    assert extract_json_payload(bad_fence) == '{"answer": broken}'

    # 文本包裹裸 JSON（跳过前面的无效花括号，且保留 JSON 字符串内嵌花括号）
    wrapped = 'Note {not json}. Final payload: {"answer": "brace {inner} ok", "confidence": 55} thanks!'
    assert extract_json_payload(wrapped) == '{"answer": "brace {inner} ok", "confidence": 55}'

    # 超多字段缺失时，错误摘要截断在 8 条以内且不超过 1000 字符
    class ManyFields(BaseModel):
        f1: int
        f2: int
        f3: int
        f4: int
        f5: int
        f6: int
        f7: int
        f8: int
        f9: int
        f10: int

    many_schema = build_output_schema(ManyFields)
    with pytest.raises(OutputValidationError) as exc_info:
        many_schema.validate_text("{}")
    err_msg = str(exc_info.value)
    assert "more errors omitted" in err_msg
    assert len(err_msg) <= 1000


# ---------------------------------------------------------------------------
# AC1：原生 response_format、复杂类型 JSON 兼容落盘与 StreamedRunResult
# ---------------------------------------------------------------------------


async def test_ac1_native_response_format_and_streamed_parsed_output() -> None:
    expected_obj = ReportModel(
        report_id=UUID("12345678-1234-5678-1234-567812345678"),
        created_at=datetime(2026, 12, 19, 10, 30, 0, tzinfo=UTC),
        score=Decimal("98.5"),
        findings=[Finding(title="Cache hit", severity=Severity.LOW)],
    )
    raw_json = expected_obj.model_dump_json()

    # 1. 验证 Runner.run()
    provider = ScriptedProvider(
        [[ModelChunk(kind="text_delta", text=raw_json), ModelChunk(kind="done")]]
    )
    agent = Agent(
        name="Reporter",
        instructions="Generate audit report.",
        model="gpt-6.2-sol",
        output_type=ReportModel,
    )
    snap = await Runner(provider).run(agent, "Audit now")

    assert snap.status == "completed"
    assert snap.termination_reason == "final_output"
    assert snap.final_output_parsed == expected_obj.model_dump(mode="json")
    assert json.loads(json.dumps(snap.final_output_parsed)) == snap.final_output_parsed
    assert snap.messages[-1].role == "assistant"
    assert snap.messages[-1].content == raw_json

    call = provider.calls[0]
    rf = call["response_format"]
    assert rf is not None
    assert rf["type"] == "json_schema"
    assert rf["json_schema"]["name"] == "ReportModel"
    assert rf["json_schema"]["strict"] is True
    assert rf["json_schema"]["schema"]["additionalProperties"] is False
    assert set(rf["json_schema"]["schema"]["required"]) == {
        "report_id",
        "created_at",
        "score",
        "findings",
    }
    # 原生模式不应向 system prompt 追加 Schema 提示
    assert call["messages"][0].role == "system"
    assert call["messages"][0].content == "Generate audit report."

    # 2. 验证 Runner.run_streamed() 与 StreamedRunResult.final_output_parsed
    stream_provider = ScriptedProvider(
        [[ModelChunk(kind="text_delta", text=raw_json[:20]), ModelChunk(kind="text_delta", text=raw_json[20:]), ModelChunk(kind="done")]]
    )
    streamed = Runner(stream_provider).run_streamed(agent, "Audit streamed")
    events = [ev async for ev in streamed.stream_events()]
    assert events[-1].kind == "run_end"
    assert streamed.final_output == raw_json
    assert streamed.final_output_parsed == expected_obj.model_dump(mode="json")


async def test_ac1_openai_compat_wire_payload_includes_response_format() -> None:
    raw_json = '{"answer": "wire ok", "confidence": 100}'
    sse = (
        f"data: {json.dumps({'choices': [{'delta': {'content': raw_json}}]})}\n\n"
        "data: [DONE]\n\n"
    ).encode()
    captured: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, content=sse, headers={"content-type": "text/event-stream"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)
    agent = Agent(name="WireAgent", instructions="Reply JSON.", model="gpt-6.2-sol", output_type=SimpleAnswer)

    snap = await Runner(provider).run(agent, "check wire")
    await client.aclose()

    assert snap.status == "completed"
    assert snap.final_output_parsed == {"answer": "wire ok", "confidence": 100}
    assert captured[0]["response_format"]["type"] == "json_schema"
    assert captured[0]["response_format"]["json_schema"]["strict"] is True


# ---------------------------------------------------------------------------
# AC2：工具/Handoff/开关关闭/开放字典降级 + Markdown 容错 + 非法配置拦截
# ---------------------------------------------------------------------------


async def test_ac2_tool_agent_downgrades_to_stable_prompt_and_markdown_extraction() -> None:
    @function_tool
    def fetch_fact() -> str:
        """Fetch a fact."""
        return "fact=42"

    markdown_reply = 'Sure, here is the final answer:\n```json\n{"answer": "42", "confidence": 95}\n```'
    provider = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="tc1",
                    tool_name="fetch_fact",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text=markdown_reply), ModelChunk(kind="done")],
        ]
    )
    agent = Agent(
        name="ToolStructured",
        instructions="Always use tools when needed.",
        model="gpt-6.2-sol",
        tools=[fetch_fact],
        output_type=SimpleAnswer,
    )

    snap = await Runner(provider).run(agent, "What is the fact?")
    assert snap.status == "completed"
    assert snap.final_output_parsed == {"answer": "42", "confidence": 95}
    # 原始 assistant 文本原样保留，且 snapshot.messages 不含动态注入的 system 消息
    assert snap.messages[-1].content == markdown_reply
    assert all(m.role != "system" for m in snap.messages)

    # 两轮均未下发原生 response_format，且动态 system prompt 字节级完全一致（Prompt Cache 友好）
    assert provider.calls[0]["response_format"] is None
    assert provider.calls[1]["response_format"] is None
    sys0 = provider.calls[0]["messages"][0].content
    sys1 = provider.calls[1]["messages"][0].content
    assert sys0 == sys1
    assert sys0 is not None and "JSON Schema:" in sys0


async def test_ac2_downgrade_on_flag_off_open_dict_and_handoffs_and_fail_fast() -> None:
    # 1. use_native_response_format=False + 空 instructions + 文本包裹 JSON
    prose_reply = 'Result: {"answer": "wrapped", "confidence": 88} (verified)'
    p_flag = ScriptedProvider([[ModelChunk(kind="text_delta", text=prose_reply), ModelChunk(kind="done")]])
    agent_flag = Agent(name="NoNative", instructions="", model="gpt-6.2-sol", output_type=SimpleAnswer)
    snap_flag = await Runner(p_flag).run(
        agent_flag, "go", config=RunConfig(use_native_response_format=False)
    )
    assert snap_flag.status == "completed"
    assert snap_flag.final_output_parsed == {"answer": "wrapped", "confidence": 88}
    assert p_flag.calls[0]["response_format"] is None
    assert p_flag.calls[0]["messages"][0].role == "system"
    assert p_flag.calls[0]["messages"][0].content.startswith("Structured Output Requirement:")

    # 2. 含 dict[str, Any] 的开放模型自动降级
    untagged_fence = '```\n{"summary": "ok", "extra": {"k": [1, 2]}}\n```'
    p_open = ScriptedProvider([[ModelChunk(kind="text_delta", text=untagged_fence), ModelChunk(kind="done")]])
    agent_open = Agent(name="OpenAgent", instructions="hi", model="gpt-6.2-sol", output_type=OpenMetaModel)
    snap_open = await Runner(p_open).run(agent_open, "go")
    assert snap_open.status == "completed"
    assert snap_open.final_output_parsed == {"summary": "ok", "extra": {"k": [1, 2]}}
    assert p_open.calls[0]["response_format"] is None
    assert "JSON Schema:" in p_open.calls[0]["messages"][0].content

    # 3. 携带 handoffs（无 tools）时降级为 Prompt 注入
    helper = Agent(name="Helper", instructions="help", model="gpt-6.2-sol")
    p_ho = ScriptedProvider(
        [[ModelChunk(kind="text_delta", text='{"answer": "direct", "confidence": 75}'), ModelChunk(kind="done")]]
    )
    agent_ho = Agent(
        name="Router",
        instructions="route",
        model="gpt-6.2-sol",
        handoffs=[helper],
        output_type=SimpleAnswer,
    )
    snap_ho = await Runner(p_ho).run(agent_ho, "direct")
    assert snap_ho.status == "completed"
    assert p_ho.calls[0]["response_format"] is None
    assert "JSON Schema:" in p_ho.calls[0]["messages"][0].content

    # 4. 非法 output_type 在调用 Provider 前立即抛 UserError
    p_bad = ScriptedProvider([])
    bad_agent = Agent(name="Bad", instructions="bad", model="gpt-6.2-sol", output_type=dict)
    with pytest.raises(UserError):
        await Runner(p_bad).run(bad_agent, "boom")
    assert len(p_bad.calls) == 0


# ---------------------------------------------------------------------------
# AC3：自愈重试、零重试、耗尽终态、raise_on_limit、max_turns 优先与取消控制
# ---------------------------------------------------------------------------


async def test_ac3_self_healing_retry_then_success() -> None:
    tracer = JsonlTracer()
    provider = ScriptedProvider(
        [
            # Turn 1：空文本输出（检验空串兜底 + 原生模式下仍做本地校验）
            [ModelChunk(kind="done")],
            # Turn 2：缺字段 JSON
            [ModelChunk(kind="text_delta", text='{"answer": "missing confidence"}'), ModelChunk(kind="done")],
            # Turn 3：修正后的合法 JSON
            [ModelChunk(kind="text_delta", text='{"answer": "fixed", "confidence": 91}'), ModelChunk(kind="done")],
        ]
    )
    agent = Agent(name="Healer", instructions="heal", model="gpt-6.2-sol", output_type=SimpleAnswer)
    snap = await Runner(provider, tracer=tracer).run(
        agent, "solve", config=RunConfig(max_output_validation_retries=2)
    )

    assert snap.status == "completed"
    assert snap.turn_count == 3
    assert snap.final_output_parsed == {"answer": "fixed", "confidence": 91}

    # 校验纠偏 user 消息包含具体错误且失败 assistant 历史均完整保留
    retry_user_msgs = [m for m in snap.messages if m.role == "user"]
    assert len(retry_user_msgs) == 3  # 1 条原始提问 + 2 条自愈纠偏
    assert "Empty model output" in (retry_user_msgs[1].content or "")
    assert "confidence" in (retry_user_msgs[2].content or "")

    retry_events = [ev for ev in tracer.events if ev.event_type == "output_validation_retry"]
    assert [ev.data["retry"] for ev in retry_events] == [1, 2]
    assert all(ev.data["output_type"] == "SimpleAnswer" for ev in retry_events)
    assert all(len(ev.data["error"]) <= 500 for ev in retry_events)


async def test_ac3_exhausted_retries_zero_retry_and_streamed_exception() -> None:
    agent = Agent(name="StrictOut", instructions="strict", model="gpt-6.2-sol", output_type=SimpleAnswer)

    # 1. max_output_validation_retries=0：零重试，不追加纠偏消息
    tracer0 = JsonlTracer()
    p0 = ScriptedProvider([[ModelChunk(kind="text_delta", text="not json"), ModelChunk(kind="done")]])
    snap0 = await Runner(p0, tracer=tracer0).run(
        agent, "try", config=RunConfig(max_output_validation_retries=0)
    )
    assert snap0.status == "failed"
    assert snap0.termination_reason == "output_validation_failed"
    assert snap0.final_output_parsed is None
    assert len([m for m in snap0.messages if m.role == "user"]) == 1
    failed_evs = [ev for ev in tracer0.events if ev.event_type == "output_validation_failed"]
    assert len(failed_evs) == 1
    assert failed_evs[0].data["retries"] == 0
    assert failed_evs[0].data["max_retries"] == 0

    # 2. raise_on_limit=True：run() 与 run_streamed() 均抛出 OutputValidationError
    p_run = ScriptedProvider(
        [
            [ModelChunk(kind="text_delta", text="{bad}"), ModelChunk(kind="done")],
            [ModelChunk(kind="text_delta", text='{"answer": "x", "confidence": 999}'), ModelChunk(kind="done")],
        ]
    )
    with pytest.raises(OutputValidationError):
        await Runner(p_run, raise_on_limit=True).run(
            agent, "fail", config=RunConfig(max_output_validation_retries=1)
        )

    p_stream = ScriptedProvider([[ModelChunk(kind="text_delta", text="bad"), ModelChunk(kind="done")]])
    streamed = Runner(p_stream, raise_on_limit=True).run_streamed(
        agent, "fail streamed", config=RunConfig(max_output_validation_retries=0)
    )
    with pytest.raises(OutputValidationError):
        async for _ in streamed.stream_events():
            pass
    assert streamed.snapshot.status == "failed"
    assert streamed.snapshot.termination_reason == "output_validation_failed"
    assert streamed.final_output_parsed is None
    assert streamed.is_complete is True

    # 3. max_turns 硬上限优先于重试上限
    p_turns = ScriptedProvider(
        [
            [ModelChunk(kind="text_delta", text="bad1"), ModelChunk(kind="done")],
            [ModelChunk(kind="text_delta", text="bad2"), ModelChunk(kind="done")],
        ]
    )
    snap_turns = await Runner(p_turns).run(
        agent, "cap", config=RunConfig(max_turns=2, max_output_validation_retries=5)
    )
    assert snap_turns.status == "failed"
    assert snap_turns.termination_reason == "max_turns_exceeded:2"
    assert snap_turns.final_output_parsed is None

    p_turns_strict = ScriptedProvider(
        [[ModelChunk(kind="text_delta", text="bad1"), ModelChunk(kind="done")]]
    )
    with pytest.raises(MaxTurnsExceeded):
        await Runner(p_turns_strict, raise_on_limit=True).run(
            agent, "cap", config=RunConfig(max_turns=1, max_output_validation_retries=5)
        )

    # 4. 自愈重试循环期间响应 cancel_event：首轮真实校验失败并记录重试后，于第 2 轮进入模型前取消
    cancel_event = asyncio.Event()
    cancel_tracer = JsonlTracer()

    class CancelAfterFirstTurnProvider(ScriptedProvider):
        """在首轮流消费结束后触发 cancel_event，用于验证自愈重试循环顶部取消拦截。"""

        async def stream(
            self,
            messages: list[Message],
            tools: list[dict[str, Any]],
            model: str,
            *,
            temperature: float = 0.0,
            response_format: dict[str, Any] | None = None,
        ) -> AsyncIterator[ModelChunk]:
            try:
                async for chunk in super().stream(
                    messages,
                    tools,
                    model,
                    temperature=temperature,
                    response_format=response_format,
                ):
                    yield chunk
            finally:
                # Turn 1 流完整结束后设置取消信号，确保 Turn 1 完整走完校验失败与纠偏入队，
                # 并在进入 Turn 2 顶部检查时立即中断
                if len(self.calls) == 1:
                    cancel_event.set()

    p_cancel = CancelAfterFirstTurnProvider(
        [
            [ModelChunk(kind="text_delta", text="bad"), ModelChunk(kind="done")],
            [ModelChunk(kind="text_delta", text='{"answer": "late", "confidence": 1}'), ModelChunk(kind="done")],
        ]
    )
    snap_cancel = await Runner(p_cancel, tracer=cancel_tracer).run(
        agent,
        "cancel me",
        cancel_event=cancel_event,
        config=RunConfig(max_output_validation_retries=2),
    )
    assert len(p_cancel.calls) == 1
    assert snap_cancel.turn_count == 1
    assert snap_cancel.status == "cancelled"
    assert snap_cancel.termination_reason == "cancelled_by_event"
    assert snap_cancel.final_output_parsed is None
    assert any(ev.event_type == "output_validation_retry" for ev in cancel_tracer.events)


# ---------------------------------------------------------------------------
# AC4：Handoff 切换遵循 active_agent.output_type 并重置重试计数
# ---------------------------------------------------------------------------


async def test_ac4_handoff_switches_output_type_and_resets_retry_budget() -> None:
    # 场景 1：Triage(None) -> Specialist(SimpleAnswer)
    specialist = Agent(
        name="Specialist",
        instructions="Return structured answer.",
        model="gpt-6.2-sol",
        output_type=SimpleAnswer,
    )
    triage = Agent(
        name="Triage",
        instructions="Route to specialist.",
        model="gpt-6.2-sol",
        handoffs=[specialist],
    )
    p1 = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="ho1",
                    tool_name="transfer_to_specialist",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text='{"answer": "routed", "confidence": 85}'), ModelChunk(kind="done")],
        ]
    )
    snap1 = await Runner(p1).run(triage, "help")
    assert snap1.status == "completed"
    assert snap1.active_agent == "Specialist"
    assert snap1.final_output_parsed == {"answer": "routed", "confidence": 85}
    assert p1.calls[0]["response_format"] is None
    assert "JSON Schema:" not in (p1.calls[0]["messages"][0].content or "")
    assert p1.calls[1]["response_format"] is not None
    assert p1.calls[1]["response_format"]["json_schema"]["name"] == "SimpleAnswer"

    # 场景 2：AgentA(SimpleAnswer) 先校验失败 1 次后交接至 AgentB(SimpleAnswer)，交接后重置重试计数
    agent_b = Agent(name="AgentB", instructions="b", model="gpt-6.2-sol", output_type=SimpleAnswer)
    agent_a = Agent(
        name="AgentA",
        instructions="a",
        model="gpt-6.2-sol",
        output_type=SimpleAnswer,
        handoffs=[agent_b],
    )
    p2 = ScriptedProvider(
        [
            # Turn 1 (AgentA): 校验失败 -> validation_retries=1
            [ModelChunk(kind="text_delta", text="bad from A"), ModelChunk(kind="done")],
            # Turn 2 (AgentA): 交接给 AgentB -> validation_retries 重置为 0
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="ho_ab",
                    tool_name="transfer_to_agentb",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            # Turn 3 (AgentB): 校验失败 -> 若未重置会在 max_retries=1 时直接耗尽；重置后可重试 1 次
            [ModelChunk(kind="text_delta", text="bad from B"), ModelChunk(kind="done")],
            # Turn 4 (AgentB): 自愈成功
            [ModelChunk(kind="text_delta", text='{"answer": "from B", "confidence": 77}'), ModelChunk(kind="done")],
        ]
    )
    snap2 = await Runner(p2).run(
        agent_a, "handoff retry reset", config=RunConfig(max_output_validation_retries=1)
    )
    assert snap2.status == "completed"
    assert snap2.active_agent == "AgentB"
    assert snap2.final_output_parsed == {"answer": "from B", "confidence": 77}

    # 场景 3：反向交接 AgentA(SimpleAnswer) -> PlainAgent(output_type=None)
    plain = Agent(name="Plain", instructions="Answer in plain text.", model="gpt-6.2-sol")
    structured_src = Agent(
        name="StructuredSrc",
        instructions="structured",
        model="gpt-6.2-sol",
        output_type=SimpleAnswer,
        handoffs=[plain],
    )
    p3 = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="ho_plain",
                    tool_name="transfer_to_plain",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text="Just plain text reply."), ModelChunk(kind="done")],
        ]
    )
    snap3 = await Runner(p3).run(structured_src, "hand off to plain")
    assert snap3.status == "completed"
    assert snap3.active_agent == "Plain"
    assert snap3.final_output_parsed is None
    assert p3.calls[1]["response_format"] is None
    assert p3.calls[1]["messages"][0].content == "Answer in plain text."

    # 场景 4：普通工具调用（_NextStepRunAgain）不重置 validation_retries，防“错输出↔调工具”无限振荡
    @function_tool
    def ping() -> str:
        """Ping."""
        return "pong"

    osc_agent = Agent(
        name="Osc",
        instructions="osc",
        model="gpt-6.2-sol",
        tools=[ping],
        output_type=SimpleAnswer,
    )
    p4 = ScriptedProvider(
        [
            # Turn 1：错输出 -> retries=1 (达到上限 1)
            [ModelChunk(kind="text_delta", text="bad1"), ModelChunk(kind="done")],
            # Turn 2：调用工具 -> _NextStepRunAgain 不应重置 retries
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="p1",
                    tool_name="ping",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            # Turn 3：再次错输出 -> retries 已为 1，直接耗尽失败
            [ModelChunk(kind="text_delta", text="bad2"), ModelChunk(kind="done")],
        ]
    )
    snap4 = await Runner(p4).run(
        osc_agent, "no reset on tool", config=RunConfig(max_output_validation_retries=1)
    )
    assert snap4.status == "failed"
    assert snap4.termination_reason == "output_validation_failed"


# ---------------------------------------------------------------------------
# AC5：last_compact_turn 双向同步 & parent_run_id 并发安全透传
# ---------------------------------------------------------------------------


async def test_ac5_last_compact_turn_bidirectional_sync_and_finally_writeback() -> None:
    observed_in_turns: list[int] = []

    @function_tool
    def mark_compacted(ctx: TurnContext) -> str:
        """Simulate compaction updating TurnContext.last_compact_turn."""
        ctx.last_compact_turn = ctx.snapshot.turn_count
        return "compacted"

    def _track_instructions(ctx: TurnContext) -> str:
        observed_in_turns.append(ctx.last_compact_turn)
        return "track"

    agent = Agent(
        name="Compactor",
        instructions=_track_instructions,
        model="gpt-6.2-sol",
        tools=[mark_compacted],
    )
    provider = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="mc1",
                    tool_name="mark_compacted",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text="done"), ModelChunk(kind="done")],
        ]
    )
    snap = await Runner(provider).run(agent, "sync test")
    assert observed_in_turns == [-999, 1]
    assert snap.last_compact_turn == 1

    # 取消/异常路径下，单轮 finally 同样可靠写回 snapshot.last_compact_turn
    def _set_compact_then_fail(ctx: TurnContext) -> str:
        ctx.last_compact_turn = 7
        raise RuntimeError("boom after compact")

    failing_agent = Agent(name="Failer", instructions=_set_compact_then_fail, model="gpt-6.2-sol")
    streamed = Runner(ScriptedProvider([])).run_streamed(failing_agent, "boom")
    with pytest.raises(RuntimeError, match="boom after compact"):
        async for _ in streamed.stream_events():
            pass
    assert streamed.snapshot.last_compact_turn == 7


async def test_ac5_parent_run_id_propagation_concurrent_and_nested_subagents() -> None:
    # 1. 显式传入 parent_run_id 至 run() 与 run_streamed()（含取消路径）
    tracer = JsonlTracer()
    p_direct = ScriptedProvider(
        [
            [ModelChunk(kind="text_delta", text="ok"), ModelChunk(kind="done")],
            [ModelChunk(kind="text_delta", text="stream ok"), ModelChunk(kind="done")],
        ]
    )
    runner_direct = Runner(p_direct, tracer=tracer)
    simple_agent = Agent(name="Direct", instructions="hi", model="gpt-6.2-sol")

    await runner_direct.run(simple_agent, "one", run_id="r_direct", parent_run_id="p_root_1")
    streamed = runner_direct.run_streamed(
        simple_agent, "two", run_id="r_stream", parent_run_id="p_root_2"
    )
    _ = [ev async for ev in streamed.stream_events()]

    r_direct_events = [ev for ev in tracer.events if ev.run_id == "r_direct"]
    r_stream_events = [ev for ev in tracer.events if ev.run_id == "r_stream"]
    assert len(r_direct_events) >= 4
    assert all(ev.parent_run_id == "p_root_1" for ev in r_direct_events)
    assert len(r_stream_events) >= 4
    assert all(ev.parent_run_id == "p_root_2" for ev in r_stream_events)

    # 2. 同一个 Runner 并发执行多个顶层 run() + 并行 as_tool() + 2 层嵌套子 Agent，验证零串扰
    class RoutingProvider:
        """按模型名称路由响应的无状态 Provider，用于验证高并发下零串扰。"""

        async def stream(
            self,
            messages: list[Message],
            tools: list[dict[str, Any]],
            model: str,
            *,
            temperature: float = 0.0,
            response_format: dict[str, Any] | None = None,
        ) -> Any:
            has_tool_result = any(m.role == "tool" for m in messages)
            await asyncio.sleep(0.01)
            if model == "l0-model" and not has_tool_result:
                # 并行调用两个子 Agent（worker_a 与 mid_agent）
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_a",
                    tool_name="ask_worker_a",
                    arguments_delta='{"task":"sub A"}',
                )
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="c_mid",
                    tool_name="ask_mid",
                    arguments_delta='{"task":"sub mid"}',
                )
                yield ModelChunk(kind="done")
            elif model == "l1-mid-model" and not has_tool_result:
                # L1 再调用 L2 叶子子 Agent
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_leaf",
                    tool_name="ask_leaf",
                    arguments_delta='{"task":"sub leaf"}',
                )
                yield ModelChunk(kind="done")
            else:
                yield ModelChunk(kind="text_delta", text=f"done:{model}")
                yield ModelChunk(kind="done")

    nested_tracer = JsonlTracer()
    shared_runner = Runner(RoutingProvider(), tracer=nested_tracer)

    leaf = Agent(name="Leaf", instructions="l2", model="l2-leaf-model")
    worker_a = Agent(name="Worker_A", instructions="l1a", model="l1-a-model")
    mid = Agent(
        name="Mid",
        instructions="l1m",
        model="l1-mid-model",
        tools=[shared_runner.as_tool(leaf, tool_name="ask_leaf")],
    )
    root = Agent(
        name="Root",
        instructions="l0",
        model="l0-model",
        tools=[
            shared_runner.as_tool(worker_a, tool_name="ask_worker_a"),
            shared_runner.as_tool(mid, tool_name="ask_mid"),
        ],
    )

    # 并发运行两个独立顶层 run，验证各自子树 parent_run_id 彻底隔离
    snap_top1, snap_top2 = await asyncio.gather(
        shared_runner.run(
            root, "go 1", run_id="top_1", parent_run_id="ext_1", config=RunConfig(max_subagent_depth=2)
        ),
        shared_runner.run(
            root, "go 2", run_id="top_2", parent_run_id="ext_2", config=RunConfig(max_subagent_depth=2)
        ),
    )
    assert snap_top1.status == "completed"
    assert snap_top2.status == "completed"

    by_run: dict[str, list[Any]] = {}
    for ev in nested_tracer.events:
        by_run.setdefault(ev.run_id, []).append(ev)

    # 顶层 run 事件全部携带各自外部 parent_run_id
    assert all(ev.parent_run_id == "ext_1" for ev in by_run["top_1"])
    assert all(ev.parent_run_id == "ext_2" for ev in by_run["top_2"])

    for top_id in ("top_1", "top_2"):
        l1_a_ids = [rid for rid in by_run if rid.startswith(f"{top_id}__sub_Worker_A_")]
        l1_mid_ids = [rid for rid in by_run if rid.startswith(f"{top_id}__sub_Mid_") and "__sub_Leaf_" not in rid]
        assert len(l1_a_ids) == 1
        assert len(l1_mid_ids) == 1
        l1_a_id = l1_a_ids[0]
        l1_mid_id = l1_mid_ids[0]
        assert all(ev.parent_run_id == top_id for ev in by_run[l1_a_id])
        assert all(ev.parent_run_id == top_id for ev in by_run[l1_mid_id])

        l2_leaf_ids = [rid for rid in by_run if rid.startswith(f"{l1_mid_id}__sub_Leaf_")]
        assert len(l2_leaf_ids) == 1
        assert all(ev.parent_run_id == l1_mid_id for ev in by_run[l2_leaf_ids[0]])


async def test_ac5_parent_run_id_on_all_trace_event_types_including_cancel_and_validation() -> None:
    tracer = JsonlTracer()
    target = Agent(name="Target", instructions="t", model="gpt-6.2-sol", output_type=SimpleAnswer)
    src = Agent(name="Src", instructions="s", model="gpt-6.2-sol", handoffs=[target])
    provider = ScriptedProvider(
        [
            # Turn 1 (Src): unknown tool + handoff -> 触发 tool_error + handoff
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="u1",
                    tool_name="missing_tool",
                    arguments_delta="{}",
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="h1",
                    tool_name="transfer_to_target",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            # Turn 2 (Target): invalid JSON -> 触发 output_validation_retry
            [ModelChunk(kind="text_delta", text="bad"), ModelChunk(kind="done")],
            # Turn 3 (Target): invalid JSON -> 触发 output_validation_failed
            [ModelChunk(kind="text_delta", text="still bad"), ModelChunk(kind="done")],
        ]
    )
    await Runner(provider, tracer=tracer).run(
        src,
        "trace all",
        run_id="r_all",
        parent_run_id="p_all",
        config=RunConfig(max_output_validation_retries=1),
    )
    seen_types = {ev.event_type for ev in tracer.events}
    assert {
        "run_start",
        "turn_start",
        "model_response",
        "tool_error",
        "handoff",
        "output_validation_retry",
        "output_validation_failed",
        "run_end",
    }.issubset(seen_types)
    assert all(ev.parent_run_id == "p_all" for ev in tracer.events)

    # CancelledError 路径下的 run_end 也必须携带 parent_run_id，且 last_compact_turn 可靠回写
    cancel_tracer = JsonlTracer()
    slow_provider = ScriptedProvider(
        [[ModelChunk(kind="text_delta", text="a")] * 20 + [ModelChunk(kind="done")]],
        chunk_delay=0.05,
    )
    def _slow_instructions(ctx: TurnContext) -> str:
        ctx.last_compact_turn = 4
        return "slow"

    cancel_agent = Agent(
        name="Slow",
        instructions=_slow_instructions,
        model="gpt-6.2-sol",
    )
    streamed_cancel = Runner(slow_provider, tracer=cancel_tracer).run_streamed(
        cancel_agent, "wait", run_id="r_cancel", parent_run_id="p_cancel"
    )
    await asyncio.sleep(0.06)
    streamed_cancel.cancel()
    with pytest.raises(asyncio.CancelledError):
        async for _ in streamed_cancel.stream_events():
            pass

    assert streamed_cancel.snapshot.last_compact_turn == 4
    assert any(ev.event_type == "run_end" for ev in cancel_tracer.events)
    assert all(ev.parent_run_id == "p_cancel" for ev in cancel_tracer.events)


# ---------------------------------------------------------------------------
# QA 深度边界补充测试（覆盖 AC1–AC5 细粒度不变量与故障注入场景）
# ---------------------------------------------------------------------------


def test_qa_output_schema_edge_cases_and_char_truncation() -> None:
    """验证非法 output_type 扩展形态、嵌套开放字典降级、嵌套严格 Schema、非对象 JSON 及 1000 字符硬截断。"""

    class SampleTypedDict(TypedDict):
        answer: str

    @dataclass
    class SampleDataclass:
        answer: str

    # 1. TypedDict、dataclass、BaseModel 实例、dict[str, Any] 泛型别名与 None 均应 Fail-Fast 抛 UserError
    bad_types: tuple[Any, ...] = (
        SampleTypedDict,
        SampleDataclass,
        SimpleAnswer(answer="inst", confidence=50),
        dict[str, Any],
        None,
    )
    for bad in bad_types:
        with pytest.raises(UserError):
            build_output_schema(bad)

    # 2. 嵌套 BaseModel 内部含 dict[str, Any] 时同样平滑降级为 strict_json_schema=None
    class NestedOpenModel(BaseModel):
        tag: str
        meta: OpenMetaModel

    nested_open = build_output_schema(NestedOpenModel)
    assert nested_open.strict_json_schema is None
    assert nested_open.to_openai_response_format() is None
    assert "NestedOpenModel" in nested_open.build_prompt_instruction()

    # 3. 嵌套严格模型 ReportModel 的顶层与 $defs 子模型均须满足 additionalProperties=False 与全量 required
    report_schema = build_output_schema(ReportModel)
    assert report_schema.strict_json_schema is not None
    finding_def = report_schema.strict_json_schema["$defs"]["Finding"]
    assert finding_def["additionalProperties"] is False
    assert set(finding_def["required"]) == {"title", "severity"}

    # 4. 非对象顶层 JSON（数组 / null / 字符串）均应由 validate_text 拦截为 OutputValidationError
    simple_schema = build_output_schema(SimpleAnswer)
    for non_obj in ("[1, 2, 3]", "null", '"just a string"'):
        with pytest.raises(OutputValidationError):
            simple_schema.validate_text(non_obj)

    # 5. 带转义引号与内嵌花括号的文本包裹 JSON 应完整提取并校验通过
    escaped_wrapped = (
        'Ignore {invalid}. Result => {"answer": "say \\"hi {world}\\"", "confidence": 88} <= end.'
    )
    assert simple_schema.validate_text(escaped_wrapped) == {
        "answer": 'say "hi {world}"',
        "confidence": 88,
    }

    # 6. 单条校验错误极长时触发 1000 字符硬上限截断并以 "..." 结尾
    class VerboseErrorModel(BaseModel):
        payload: str

        @field_validator("payload")
        @classmethod
        def _reject_with_huge_message(cls, _value: str) -> str:
            raise ValueError("X" * 1500)

    verbose_schema = build_output_schema(VerboseErrorModel)
    with pytest.raises(OutputValidationError) as exc_info:
        verbose_schema.validate_text('{"payload": "trigger"}')
    err_msg = str(exc_info.value)
    assert len(err_msg) == 1000
    assert err_msg.endswith("...")


async def test_qa_ac1_ac2_streamed_pending_parsed_wire_downgrade_and_token_estimate() -> None:
    """验证流未完成时 final_output_parsed 为 None、HTTP wire 降级不发 response_format，以及 Token 预估覆盖注入 Schema。"""
    expected = ReportModel(
        report_id=UUID("aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee"),
        created_at=datetime(2026, 12, 19, 12, 0, 0, tzinfo=UTC),
        score=Decimal("77.25"),
        findings=[Finding(title="Mem leak", severity=Severity.HIGH)],
    )
    raw_json = expected.model_dump_json()

    # 1. 流式消费中途（未到 run_end 前）final_output_parsed 必须保持为 None，完成后一致落盘
    stream_provider = ScriptedProvider(
        [
            [
                ModelChunk(kind="text_delta", text=raw_json[:15]),
                ModelChunk(kind="text_delta", text=raw_json[15:]),
                ModelChunk(kind="done"),
            ]
        ]
    )
    report_agent = Agent(
        name="StreamReporter",
        instructions="Return report JSON.",
        model="gpt-6.2-sol",
        output_type=ReportModel,
    )
    streamed = Runner(stream_provider).run_streamed(report_agent, "run audit")
    saw_pending_none = False
    async for ev in streamed.stream_events():
        if ev.kind == "text_delta":
            assert streamed.final_output_parsed is None
            saw_pending_none = True
    assert saw_pending_none is True
    assert streamed.is_complete is True
    assert streamed.final_output_parsed == expected.model_dump(mode="json")
    assert json.loads(json.dumps(streamed.final_output_parsed)) == streamed.final_output_parsed

    # 2. 通过真实 OpenAICompatibleProvider + MockTransport 验证降级时不透传 response_format 键
    @function_tool
    def lookup_metric() -> str:
        """Lookup a metric."""
        return "metric=ok"

    captured_payloads: list[dict[str, Any]] = []

    def _mock_transport_handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        captured_payloads.append(body)
        reply = (
            '{"answer": "with_tool", "confidence": 90}'
            if "tools" in body
            else '{"summary": "open", "extra": {"k": 1}}'
        )
        sse = (
            f"data: {json.dumps({'choices': [{'delta': {'content': reply}}]})}\n\n"
            "data: [DONE]\n\n"
        ).encode()
        return httpx.Response(200, content=sse, headers={"content-type": "text/event-stream"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_transport_handler))
    wire_provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)
    try:
        tool_agent = Agent(
            name="WireToolAgent",
            instructions="Use tool if needed.",
            model="gpt-6.2-sol",
            tools=[lookup_metric],
            output_type=SimpleAnswer,
        )
        snap_tool = await Runner(wire_provider).run(tool_agent, "check")
        assert snap_tool.status == "completed"
        assert snap_tool.final_output_parsed == {"answer": "with_tool", "confidence": 90}
        assert "response_format" not in captured_payloads[0]
        assert "tools" in captured_payloads[0]
        assert "JSON Schema:" in captured_payloads[0]["messages"][0]["content"]

        open_agent = Agent(
            name="WireOpenAgent",
            instructions="Open schema.",
            model="gpt-6.2-sol",
            output_type=OpenMetaModel,
        )
        snap_open = await Runner(wire_provider).run(open_agent, "check open")
        assert snap_open.status == "completed"
        assert snap_open.final_output_parsed == {"summary": "open", "extra": {"k": 1}}
        assert "response_format" not in captured_payloads[1]
        assert "JSON Schema:" in captured_payloads[1]["messages"][0]["content"]
    finally:
        await client.aclose()

    # 3. Token 预估前置不变量：降级拼接 Schema 后的 local_prompt_estimate 必须高于未拼接时
    tracer_native = JsonlTracer()
    tracer_prompt = JsonlTracer()
    base_agent = Agent(
        name="TokenProbe",
        instructions="Short prompt.",
        model="gpt-6.2-sol",
        output_type=SimpleAnswer,
    )
    ok_chunks = [[ModelChunk(kind="text_delta", text='{"answer": "ok", "confidence": 50}'), ModelChunk(kind="done")]]
    await Runner(ScriptedProvider(ok_chunks), tracer=tracer_native).run(
        base_agent, "hello", config=RunConfig(use_native_response_format=True)
    )
    await Runner(ScriptedProvider(ok_chunks), tracer=tracer_prompt).run(
        base_agent, "hello", config=RunConfig(use_native_response_format=False)
    )
    est_native = next(ev for ev in tracer_native.events if ev.event_type == "model_response").data[
        "local_prompt_estimate"
    ]
    est_prompt = next(ev for ev in tracer_prompt.events if ev.event_type == "model_response").data[
        "local_prompt_estimate"
    ]
    assert est_prompt > est_native


async def test_qa_ac2_ac3_run_streamed_fail_fast_and_multi_retry_lifecycle() -> None:
    """验证 run_streamed 下的非法 output_type Fail-Fast、多轮自愈成功与多轮耗尽抛 OutputValidationError。"""
    # 1. run_streamed 传入非法 output_type 时，在调用 Provider 前立即抛 UserError 且无悬空任务
    p_bad = ScriptedProvider([])
    bad_agent = Agent(name="StreamBad", instructions="bad", model="gpt-6.2-sol", output_type=list)
    streamed_bad = Runner(p_bad).run_streamed(bad_agent, "fail fast")
    with pytest.raises(UserError):
        async for _ in streamed_bad.stream_events():
            pass
    assert len(p_bad.calls) == 0
    assert streamed_bad.is_complete is True

    # 2. run_streamed 经历 1 轮失败后自愈成功，验证流事件完整性与最终结构化结果
    strict_agent = Agent(
        name="StreamHealer",
        instructions="heal",
        model="gpt-6.2-sol",
        output_type=SimpleAnswer,
    )
    p_heal = ScriptedProvider(
        [
            [ModelChunk(kind="text_delta", text="not valid json"), ModelChunk(kind="done")],
            [ModelChunk(kind="text_delta", text='{"answer": "healed", "confidence": 80}'), ModelChunk(kind="done")],
        ]
    )
    streamed_ok = Runner(p_heal).run_streamed(
        strict_agent, "heal me", config=RunConfig(max_output_validation_retries=1)
    )
    ok_events = [ev async for ev in streamed_ok.stream_events()]
    assert streamed_ok.is_complete is True
    assert streamed_ok.snapshot.turn_count == 2
    assert streamed_ok.final_output_parsed == {"answer": "healed", "confidence": 80}
    assert sum(1 for ev in ok_events if ev.kind == "turn_start") == 2
    assert ok_events[-1].kind == "run_end"

    # 3. run_streamed 在 raise_on_limit=True 下多轮重试耗尽时抛出 OutputValidationError 且回收后台任务
    p_fail = ScriptedProvider(
        [
            [ModelChunk(kind="text_delta", text="bad1"), ModelChunk(kind="done")],
            [ModelChunk(kind="text_delta", text='{"answer": "still bad"}'), ModelChunk(kind="done")],
        ]
    )
    streamed_fail = Runner(p_fail, raise_on_limit=True).run_streamed(
        strict_agent, "exhaust me", config=RunConfig(max_output_validation_retries=1)
    )
    with pytest.raises(OutputValidationError):
        async for _ in streamed_fail.stream_events():
            pass
    assert streamed_fail.is_complete is True
    assert streamed_fail.snapshot.turn_count == 2
    assert streamed_fail.snapshot.status == "failed"
    assert streamed_fail.snapshot.termination_reason == "output_validation_failed"
    assert streamed_fail.final_output_parsed is None


async def test_qa_ac4_handoff_distinct_models_and_invalid_target_fail_fast() -> None:
    """验证跨不同 BaseModel 交接重新编译 Schema，以及交接目标含非法 output_type 时 Fail-Fast。"""
    expected_report = ReportModel(
        report_id=UUID("11111111-2222-3333-4444-555555555555"),
        created_at=datetime(2026, 12, 19, 15, 0, 0, tzinfo=UTC),
        score=Decimal("91.0"),
        findings=[Finding(title="All good", severity=Severity.LOW)],
    )
    reporter = Agent(
        name="FinalReporter",
        instructions="Emit ReportModel.",
        model="gpt-6.2-sol",
        output_type=ReportModel,
    )
    router = Agent(
        name="FirstAgent",
        instructions="Decide whether to answer or hand off.",
        model="gpt-6.2-sol",
        output_type=SimpleAnswer,
        handoffs=[reporter],
    )
    p_switch = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="ho_rep",
                    tool_name="transfer_to_finalreporter",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text=expected_report.model_dump_json()), ModelChunk(kind="done")],
        ]
    )
    snap_switch = await Runner(p_switch).run(router, "produce full report")
    assert snap_switch.status == "completed"
    assert snap_switch.active_agent == "FinalReporter"
    assert snap_switch.final_output_parsed == expected_report.model_dump(mode="json")
    assert json.loads(json.dumps(snap_switch.final_output_parsed)) == snap_switch.final_output_parsed
    # Turn 1 因带 handoff 降级为 SimpleAnswer Prompt 注入；Turn 2 重新编译为 ReportModel 原生格式
    assert p_switch.calls[0]["response_format"] is None
    assert "SimpleAnswer" in (p_switch.calls[0]["messages"][0].content or "")
    assert p_switch.calls[1]["response_format"] is not None
    assert p_switch.calls[1]["response_format"]["json_schema"]["name"] == "ReportModel"
    assert p_switch.calls[1]["response_format"]["json_schema"]["strict"] is True

    # 交接目标配置了非法 output_type 时，Turn 2 调用 Provider 前立即抛 UserError
    bad_target = Agent(name="BadTarget", instructions="bad", model="gpt-6.2-sol", output_type=dict)
    triage = Agent(name="Triage", instructions="route", model="gpt-6.2-sol", handoffs=[bad_target])
    p_bad_ho = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="ho_bad",
                    tool_name="transfer_to_badtarget",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ]
        ]
    )
    with pytest.raises(UserError):
        await Runner(p_bad_ho).run(triage, "go to bad target")
    assert len(p_bad_ho.calls) == 1


async def test_qa_ac5_compact_turn_midstream_cancel_handoff_and_subagent_isolation() -> None:
    """验证 cancelled_midstream / Handoff 下 last_compact_turn 同步、全量 Trace 事件与同父并发 as_tool 隔离。"""
    # 1. cancelled_midstream 退出路径下，TurnContext.last_compact_turn 仍通过 finally 回写 snapshot
    mid_cancel_event = asyncio.Event()
    slow_provider = ScriptedProvider(
        [[ModelChunk(kind="text_delta", text="x")] * 20 + [ModelChunk(kind="done")]],
        chunk_delay=0.02,
    )

    def _set_compact_instructions(ctx: TurnContext) -> str:
        ctx.last_compact_turn = 3
        return "slow"

    mid_agent = Agent(name="MidCancel", instructions=_set_compact_instructions, model="gpt-6.2-sol")
    streamed_mid = Runner(slow_provider).run_streamed(
        mid_agent, "cancel midstream", cancel_event=mid_cancel_event
    )
    async for ev in streamed_mid.stream_events():
        if ev.kind == "text_delta":
            mid_cancel_event.set()
    assert streamed_mid.snapshot.status == "cancelled"
    assert streamed_mid.snapshot.termination_reason == "cancelled_midstream"
    assert streamed_mid.snapshot.last_compact_turn == 3

    # 2. Handoff 跨 Agent 时，目标 Agent 的 TurnContext 继承上一轮写回的 last_compact_turn
    target_seen_compact: list[int] = []

    @function_tool
    def trigger_compact(ctx: TurnContext) -> str:
        """Mark compaction turn."""
        ctx.last_compact_turn = ctx.snapshot.turn_count
        return "ok"

    def _record_target_compact(ctx: TurnContext) -> str:
        target_seen_compact.append(ctx.last_compact_turn)
        return "target"

    ho_target = Agent(
        name="CompactTarget",
        instructions=_record_target_compact,
        model="gpt-6.2-sol",
    )
    ho_source = Agent(
        name="CompactSource",
        instructions="source",
        model="gpt-6.2-sol",
        tools=[trigger_compact],
        handoffs=[ho_target],
    )
    p_ho_compact = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_cmp",
                    tool_name="trigger_compact",
                    arguments_delta="{}",
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="c_ho",
                    tool_name="transfer_to_compacttarget",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text="done"), ModelChunk(kind="done")],
        ]
    )
    snap_ho_compact = await Runner(p_ho_compact).run(ho_source, "compact and handoff")
    assert snap_ho_compact.last_compact_turn == 1
    assert target_seen_compact == [1]

    # 3. 核验 tool_call（正常）与工具异常引发的 tool_error 均 100% 携带 parent_run_id
    @function_tool
    def good_tool() -> str:
        """Return ok."""
        return "ok"

    @function_tool
    def crashing_tool() -> str:
        """Always raise RuntimeError."""
        raise RuntimeError("tool boom")

    tool_tracer = JsonlTracer()
    tool_agent = Agent(
        name="ToolTracer",
        instructions="run tools",
        model="gpt-6.2-sol",
        tools=[good_tool, crashing_tool],
    )
    p_tools = ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="t_ok",
                    tool_name="good_tool",
                    arguments_delta="{}",
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="t_err",
                    tool_name="crashing_tool",
                    arguments_delta="{}",
                ),
                ModelChunk(kind="done"),
            ],
            [ModelChunk(kind="text_delta", text="finished"), ModelChunk(kind="done")],
        ]
    )
    await Runner(p_tools, tracer=tool_tracer).run(
        tool_agent, "call both", run_id="r_tools", parent_run_id="p_tools"
    )
    tool_event_types = {ev.event_type for ev in tool_tracer.events}
    assert {"tool_call", "tool_error"}.issubset(tool_event_types)
    assert all(ev.parent_run_id == "p_tools" for ev in tool_tracer.events)

    # 4. 单个父 Agent 同轮并发调用两个多轮 as_tool 子 Agent（含结构化输出子 Agent），验证零串扰与返回文本契约
    @function_tool
    async def sub_step(label: str) -> str:
        """Async sub-step with staggered delay."""
        await asyncio.sleep(0.02 if label == "alpha" else 0.005)
        return f"step:{label}"

    class ParallelSubProvider:
        """按模型路由的双并发多轮子 Agent 离线 Provider。"""

        async def stream(
            self,
            messages: list[Message],
            tools: list[dict[str, Any]],
            model: str,
            *,
            temperature: float = 0.0,
            response_format: dict[str, Any] | None = None,
        ) -> AsyncIterator[ModelChunk]:
            has_tool_result = any(m.role == "tool" for m in messages)
            if model == "parent-model" and not has_tool_result:
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="sub_a",
                    tool_name="ask_sub_alpha",
                    arguments_delta='{"task":"alpha task"}',
                )
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="sub_b",
                    tool_name="ask_sub_beta",
                    arguments_delta='{"task":"beta task"}',
                )
                yield ModelChunk(kind="done")
            elif model == "sub-alpha-model" and not has_tool_result:
                await asyncio.sleep(0.015)
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="sa_1",
                    tool_name="sub_step",
                    arguments_delta='{"label":"alpha"}',
                )
                yield ModelChunk(kind="done")
            elif model == "sub-alpha-model":
                yield ModelChunk(kind="text_delta", text='{"answer": "alpha_ok", "confidence": 99}')
                yield ModelChunk(kind="done")
            elif model == "sub-beta-model" and not has_tool_result:
                await asyncio.sleep(0.005)
                yield ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="sb_1",
                    tool_name="sub_step",
                    arguments_delta='{"label":"beta"}',
                )
                yield ModelChunk(kind="done")
            elif model == "sub-beta-model":
                yield ModelChunk(kind="text_delta", text="beta_plain_result")
                yield ModelChunk(kind="done")
            else:
                yield ModelChunk(kind="text_delta", text="parent_done")
                yield ModelChunk(kind="done")

    sub_tracer = JsonlTracer()
    sub_runner = Runner(ParallelSubProvider(), tracer=sub_tracer)
    sub_alpha = Agent(
        name="SubAlpha",
        instructions="alpha",
        model="sub-alpha-model",
        tools=[sub_step],
        output_type=SimpleAnswer,
    )
    sub_beta = Agent(
        name="SubBeta",
        instructions="beta",
        model="sub-beta-model",
        tools=[sub_step],
    )
    parent_agent = Agent(
        name="Parent",
        instructions="dispatch both",
        model="parent-model",
        tools=[
            sub_runner.as_tool(sub_alpha, tool_name="ask_sub_alpha"),
            sub_runner.as_tool(sub_beta, tool_name="ask_sub_beta"),
        ],
    )
    parent_snap = await sub_runner.run(parent_agent, "dispatch", run_id="parent_root_99")
    assert parent_snap.status == "completed"

    # 验证 as_tool 返回值语义保持不变（返回子 Agent 最终文本）
    tool_outputs_by_id = {m.tool_call_id: m.content for m in parent_snap.messages if m.role == "tool"}
    assert tool_outputs_by_id["sub_a"] == '{"answer": "alpha_ok", "confidence": 99}'
    assert tool_outputs_by_id["sub_b"] == "beta_plain_result"

    # 验证两个并发多轮子 Agent 的所有 Trace 事件各自具备独立 run_id 且 parent_run_id 均为 parent_root_99
    sub_by_run: dict[str, list[Any]] = {}
    for trace_ev in sub_tracer.events:
        sub_by_run.setdefault(trace_ev.run_id, []).append(trace_ev)

    alpha_runs = [rid for rid in sub_by_run if rid.startswith("parent_root_99__sub_SubAlpha_")]
    beta_runs = [rid for rid in sub_by_run if rid.startswith("parent_root_99__sub_SubBeta_")]
    assert len(alpha_runs) == 1
    assert len(beta_runs) == 1
    assert alpha_runs[0] != beta_runs[0]
    assert all(item.parent_run_id == "parent_root_99" for item in sub_by_run[alpha_runs[0]])
    assert all(item.parent_run_id == "parent_root_99" for item in sub_by_run[beta_runs[0]])
    assert all(item.parent_run_id is None for item in sub_by_run["parent_root_99"])
