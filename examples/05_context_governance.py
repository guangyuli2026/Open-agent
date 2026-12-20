"""Step 5 端到端演示：Cache-Aware 上下文治理（Offload 落盘切片 + 高水位带冷却压缩 + 抗压缩锚点）。

运行方式（在仓库根目录执行）：
  1. 离线零密钥完整演示（内置确定性脚本化 Provider，覆盖 Offload、切片检索、压缩、冷却与前缀哈希校验）：
     python examples/05_context_governance.py --offline
  2. 真实模型端点演示（需提前配置 .env 中的 OPENAI_BASE_URL 与 OPENAI_API_KEY）：
     python examples/05_context_governance.py
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import json
import os
import re
import shutil
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.core.hooks import DoomLoopMiddleware, TokenBudgetMiddleware
from src.core.protocols import ModelProvider
from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    Message,
    ModelChunk,
    RunConfig,
    TokenUsage,
    TurnContext,
)
from src.governance import (
    COMPACTION_SUMMARY_META_KEY,
    CompactionMiddleware,
    FileOffloadStore,
    OffloadMiddleware,
    create_offload_tools,
    estimate_turn_context_tokens,
)
from src.providers.openai_compat import OpenAICompatibleProvider
from src.providers.token_counter import create_token_counter

load_dotenv()

# 用于在离线脚本化 Provider 中从工具摘要与切片返回提取真实 ref_id 与下一页 offset
_REF_ID_RE = re.compile(r"ref_id:\s*([A-Za-z0-9][A-Za-z0-9_.-]{0,127})")
_NEXT_OFFSET_RE = re.compile(r"offset=(\d+)")


@function_tool(risk="read_only", idempotency="idempotent")
def fetch_service_logs(service: str) -> str:
    """Fetch verbose production logs for a target service (triggers automatic offload).

    Args:
        service: Service identifier, e.g. checkout-api.
    """
    error_lines: dict[int, str] = {
        18: "ERROR payment_gateway timeout after 5000ms request_id=req-1018 shard=eu-1",
        45: "ERROR db_pool exhausted active_conns=128 waiting=42 request_id=req-1045",
        82: "ERROR retry_budget exceeded upstream=ledger-rpc status=503 request_id=req-1082",
        109: "ERROR circuit_breaker opened for payment_gateway cooldown=30s request_id=req-1109",
    }
    lines: list[str] = []
    for lineno in range(1, 121):
        if lineno in error_lines:
            lines.append(f"2026-12-19T12:{lineno // 60:02d}:{lineno % 60:02d}Z [{service}] {error_lines[lineno]}")
        else:
            lines.append(
                f"2026-12-19T12:{lineno // 60:02d}:{lineno % 60:02d}Z [{service}] "
                f"INFO health_probe ok latency_ms={12 + (lineno % 9)} worker={lineno % 4}"
            )
    return "\n".join(lines)


@function_tool(risk="write_local", idempotency="idempotent")
def update_working_state(ctx: TurnContext, step: str, milestone: str) -> str:
    """Persist structured task progress into RunSnapshot.working_state (protected across compaction).

    Args:
        step: Current execution step label.
        milestone: Completed milestone to record.
    """
    state = ctx.snapshot.working_state
    state.setdefault("goal", "Complete multi-batch billing anomaly audit without losing constraints")
    milestones = state.setdefault("completed_milestones", [])
    if isinstance(milestones, list) and milestone not in milestones:
        milestones.append(milestone)
    state["current_step"] = step
    state.setdefault("blockers", ["Awaiting final ledger parity verification"])
    state.setdefault("constraints", ["Never drop audit trail IDs", "Keep system prompt immutable"])
    return f"working_state updated: step={step!r}, milestones={len(milestones)}"


@function_tool(risk="read_only", idempotency="idempotent")
def fetch_batch_report(batch_id: str, verbose: bool = False) -> str:
    """Fetch a diagnostic summary report for a billing batch.

    Args:
        batch_id: Batch identifier, e.g. B-01.
        verbose: When True, emit an expanded report to push context above the high watermark.
    """
    repeat = 26 if verbose else 18
    detail = "\n".join(
        f"  line_{i:02d}: account=acct_{batch_id}_{i:03d} expected=1024.00 actual=1024.00 "
        f"currency=USD shard=us-east-{i % 4} status=RECONCILED_OK"
        for i in range(1, repeat + 1)
    )
    return f"[batch={batch_id}] status=reviewed anomalies=1 audit_key=AUD-{batch_id}\n{detail}"


class _PrefixAuditingProvider:
    """透明审计代理 Provider：记录每轮送入模型的 `request_messages[0]`（system）SHA-256 哈希。

    Attributes:
        _inner: 被包装的底层 `ModelProvider`。
        system_hashes: 按调用顺序记录每轮首条 `role="system"` 消息的十六进制摘要列表。
        turn_message_counts: 按调用顺序记录每轮传入 `messages` 的长度列表。
    """

    def __init__(self, inner: ModelProvider) -> None:
        self._inner = inner
        self.system_hashes: list[str] = []
        self.turn_message_counts: list[int] = []

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """转发流式推理请求并记录首条 system 消息哈希以验证 Prompt Cache 前缀不可变。"""
        if messages and messages[0].role == "system":
            digest = hashlib.sha256((messages[0].content or "").encode("utf-8")).hexdigest()[:16]
            self.system_hashes.append(digest)
        self.turn_message_counts.append(len(messages))

        async for chunk in self._inner.stream(
            messages,
            tools,
            model,
            temperature=temperature,
            response_format=response_format,
        ):
            yield chunk


class _OfflineOffloadDemoProvider:
    """场景 A 离线确定性 Provider：动态解析落盘 `ref_id` 并驱动关键词分页切片检索。"""

    def __init__(self) -> None:
        self._turn = 0
        self._captured_ref_id: str = ""

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """按 4 轮脚本演示：拉取大日志 -> 首页关键词检索 -> 翻页检索 -> 汇总结论。"""
        _ = (tools, model, temperature, response_format)
        self._turn += 1
        last_tool_text = next(
            (m.content or "" for m in reversed(messages) if m.role == "tool"),
            "",
        )

        if self._turn == 1:
            chunks = [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_logs_1",
                    tool_name="fetch_service_logs",
                    arguments_delta='{"service":"checkout-api"}',
                ),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=90, completion_tokens=20)),
                ModelChunk(kind="done"),
            ]
        elif self._turn == 2:
            match = _REF_ID_RE.search(last_tool_text)
            assert match is not None, f"Expected ref_id in offloaded summary, got: {last_tool_text!r}"
            self._captured_ref_id = match.group(1)
            args = json.dumps(
                {"ref_id": self._captured_ref_id, "offset": 1, "limit": 2, "keyword": "ERROR"}
            )
            chunks = [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_slice_p1",
                    tool_name="read_offload_slice",
                    arguments_delta=args,
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=220, completion_tokens=24, prompt_cache_hit_tokens=80),
                ),
                ModelChunk(kind="done"),
            ]
        elif self._turn == 3:
            next_match = _NEXT_OFFSET_RE.search(last_tool_text)
            next_offset = int(next_match.group(1)) if next_match else 46
            args = json.dumps(
                {"ref_id": self._captured_ref_id, "offset": next_offset, "limit": 2, "keyword": "ERROR"}
            )
            chunks = [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_slice_p2",
                    tool_name="read_offload_slice",
                    arguments_delta=args,
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=310, completion_tokens=24, prompt_cache_hit_tokens=200),
                ),
                ModelChunk(kind="done"),
            ]
        else:
            chunks = [
                ModelChunk(
                    kind="text_delta",
                    text=(
                        f"Located all 4 ERROR entries in offloaded artifact {self._captured_ref_id}: "
                        "L18 (payment_gateway timeout), L45 (db_pool exhausted), "
                        "L82 (ledger-rpc 503), and L109 (circuit_breaker opened)."
                    ),
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=380, completion_tokens=40, prompt_cache_hit_tokens=290),
                ),
                ModelChunk(kind="done"),
            ]

        for chunk in chunks:
            yield chunk


class _OfflineCompactionDemoProvider:
    """场景 B 离线确定性 Provider：多轮积累报告越过高水位触发压缩，并验证冷却期内跳过重复压缩。"""

    def __init__(self) -> None:
        self._turn = 0

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """按 6 轮脚本推进：写入 working_state -> 积累多批次报告 -> 高水位压缩 -> 冷却期跳过压缩 -> 收尾。"""
        _ = (messages, tools, model, temperature, response_format)
        self._turn += 1

        script: dict[int, list[ModelChunk]] = {
            1: [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_ws_1",
                    tool_name="update_working_state",
                    arguments_delta='{"step":"audit-batches","milestone":"initialized_audit_scope"}',
                ),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=320, completion_tokens=20)),
                ModelChunk(kind="done"),
            ],
            2: [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_b1",
                    tool_name="fetch_batch_report",
                    arguments_delta='{"batch_id":"B-01","verbose":false}',
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=450, completion_tokens=18, prompt_cache_hit_tokens=300),
                ),
                ModelChunk(kind="done"),
            ],
            3: [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_b2",
                    tool_name="fetch_batch_report",
                    arguments_delta='{"batch_id":"B-02","verbose":false}',
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=620, completion_tokens=18, prompt_cache_hit_tokens=430),
                ),
                ModelChunk(kind="done"),
            ],
            4: [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_b3",
                    tool_name="fetch_batch_report",
                    arguments_delta='{"batch_id":"B-03","verbose":true}',
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=810, completion_tokens=18, prompt_cache_hit_tokens=600),
                ),
                ModelChunk(kind="done"),
            ],
            # 第 5 轮进入 before_model 时总 Token 越过 75% 高水位，触发首次压缩；本轮继续拉取 verbose 报告
            5: [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_b4",
                    tool_name="fetch_batch_report",
                    arguments_delta='{"batch_id":"B-04","verbose":true}',
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=690, completion_tokens=18, prompt_cache_hit_tokens=280),
                ),
                ModelChunk(kind="done"),
            ],
            # 第 6 轮处于冷却期（6 - 5 = 1 < 3），即便再次超过高水位也跳过压缩，直接完成汇总
            6: [
                ModelChunk(
                    kind="text_delta",
                    text=(
                        "Audit complete across B-01..B-04 with working_state constraints preserved "
                        "and system prompt prefix unchanged."
                    ),
                ),
                ModelChunk(
                    kind="usage",
                    usage=TokenUsage(prompt_tokens=920, completion_tokens=30, prompt_cache_hit_tokens=670),
                ),
                ModelChunk(kind="done"),
            ],
        }

        for chunk in script[self._turn]:
            yield chunk


async def _run_offline_demo(demo_root: Path) -> None:
    """离线零密钥运行场景 A（Offload + 切片检索）与场景 B（高水位压缩 + 冷却 + 锚点 + 前缀保护）。"""
    trace_path = demo_root / "step5_trace.jsonl"
    tracer = JsonlTracer(log_path=trace_path)
    store = FileOffloadStore(demo_root / "offload_store")
    offload_tools = create_offload_tools(store, default_limit=20, max_limit=100)

    # ------------------------------------------------------------------
    # 场景 A：大工具输出自动 Offload + read_offload_slice 关键词/翻页检索
    # ------------------------------------------------------------------
    print("=== Scenario A: Automatic Offload + Paginated Keyword Slice Retrieval ===")
    provider_a = _OfflineOffloadDemoProvider()
    runner_a = Runner(
        provider=provider_a,
        tracer=tracer,
        middlewares=[
            TokenBudgetMiddleware(),
            OffloadMiddleware(store, tracer=tracer),
            DoomLoopMiddleware(),
            CompactionMiddleware(tracer=tracer),
        ],
    )
    agent_a = Agent(
        name="LogInvestigator",
        instructions="You investigate large service logs using read_offload_slice to find ERROR lines.",
        model="gpt-4o-mini",
        tools=[fetch_service_logs, *offload_tools],
    )
    snap_a = await runner_a.run(
        agent_a,
        "Inspect checkout-api logs and list all ERROR entries.",
        run_id="demo_step5_offload",
        config=RunConfig(
            max_turns=8,
            offload_token_threshold=120,
            max_context_tokens=32_000,
        ),
    )

    offload_events = [ev for ev in tracer.events if ev.event_type == "context_offload"]
    assert len(offload_events) == 1, f"Expected exactly 1 offload event (no recursion), got {len(offload_events)}"
    off_data = offload_events[0].data
    print(f"  Status          : {snap_a.status} (turns={snap_a.turn_count})")
    print(
        f"  Offload Event   : ref_id={off_data['ref_id']} lines={off_data['line_count']} "
        f"raw_tokens={off_data['raw_tokens']} -> summary_tokens={off_data['summary_tokens']} "
        f"(saved={off_data['saved_tokens']})"
    )
    print(f"  No Recursion    : context_offload_count={len(offload_events)} (read_offload_slice skipped)")
    print(f"  Final Output    : {snap_a.messages[-1].content}\n")

    # ------------------------------------------------------------------
    # 场景 B：全量水位触发压缩 + 滞回冷却 + working_state 抗压缩锚点 + 前缀不可变
    # ------------------------------------------------------------------
    print("=== Scenario B: Full-Context Watermark Compaction + Cooldown + Immutable Prefix ===")
    auditing_provider = _PrefixAuditingProvider(_OfflineCompactionDemoProvider())
    runner_b = Runner(
        provider=auditing_provider,
        tracer=tracer,
        middlewares=[
            TokenBudgetMiddleware(),
            OffloadMiddleware(store, tracer=tracer),
            DoomLoopMiddleware(),
            CompactionMiddleware(keep_recent_groups=2, tracer=tracer),
        ],
    )
    agent_b = Agent(
        name="AuditCoordinator",
        instructions=(
            "You are a senior billing audit coordinator. Always persist task milestones in working_state, "
            "review each batch report carefully, preserve all audit keys, and produce a concise conclusion."
        ),
        model="gpt-4o-mini",
        tools=[update_working_state, fetch_batch_report, *offload_tools],
    )
    config_b = RunConfig(
        max_turns=10,
        max_context_tokens=2_900,
        compact_high_watermark_ratio=0.75,
        compact_cooldown_turns=3,
        offload_token_threshold=4_000,
    )
    snap_b = await runner_b.run(
        agent_b,
        "Audit billing batches B-01 through B-04 while preserving all task constraints.",
        run_id="demo_step5_compaction",
        config=config_b,
    )

    compact_events = [ev for ev in tracer.events if ev.event_type == "context_compacted"]
    assert len(compact_events) == 1, (
        f"Expected exactly 1 compaction event (cooldown should skip turn 6), got {len(compact_events)}"
    )
    comp_data = compact_events[0].data
    assert comp_data["saved_tokens"] > 0, f"Expected positive saved_tokens, got {comp_data}"

    # 验证运行结束时（冷却期内第 6 轮）全量上下文确已再次高于 75% 高水位，证明是滞回冷却跳过二次压缩
    final_ctx = TurnContext(snapshot=snap_b, agent=agent_b, config=config_b)
    final_estimate = await estimate_turn_context_tokens(final_ctx, create_token_counter(agent_b.model))
    final_ratio = final_estimate.total_tokens / config_b.max_context_tokens
    assert final_ratio >= config_b.compact_high_watermark_ratio, (
        f"Expected turn 6 context ratio >= 0.75 to demonstrate cooldown, got {final_ratio:.2%}"
    )

    unique_prefix_hashes = set(auditing_provider.system_hashes)
    assert len(unique_prefix_hashes) == 1, f"System prefix mutated across turns: {auditing_provider.system_hashes}"

    summary_msgs = [
        m for m in snap_b.messages if m.metadata.get(COMPACTION_SUMMARY_META_KEY) is True
    ]
    assert len(summary_msgs) == 1, "Expected 1 anchored compaction summary message in snapshot."
    anchor_content = summary_msgs[0].content or ""
    assert "Complete multi-batch billing anomaly audit" in anchor_content
    assert "Never drop audit trail IDs" in anchor_content

    print(f"  Status          : {snap_b.status} (turns={snap_b.turn_count})")
    print(
        f"  Compaction Evt  : turn={compact_events[0].turn_index} "
        f"before_tokens={comp_data['before_tokens']} -> after_tokens={comp_data['after_tokens']} "
        f"(saved={comp_data['saved_tokens']}, folded_messages={comp_data['folded_messages']})"
    )
    print(
        f"  Cooldown Check  : last_compact_turn={snap_b.last_compact_turn}, "
        f"turn6_ratio={final_ratio:.1%} (>= 75% skipped by cooldown), total_compactions={len(compact_events)}"
    )
    print(
        f"  System Prefix   : sha256_prefix={next(iter(unique_prefix_hashes))} "
        f"identical across all {len(auditing_provider.system_hashes)} turns"
    )
    print(f"  Working State   : {json.dumps(snap_b.working_state, ensure_ascii=False)}")
    print(f"  Final Output    : {snap_b.messages[-1].content}\n")

    print("=== Trace Summary ===")
    print(f"  Stats           : {tracer.summarize()}")
    print(f"  Trace JSONL     : {trace_path}")


async def _run_live_demo(demo_root: Path) -> None:
    """使用真实 OpenAI 兼容模型端点演示 Offload 与 Compaction 联合上下文治理。"""
    model = os.getenv("DEFAULT_MODEL", "gpt-4o-mini")
    trace_path = demo_root / "step5_live_trace.jsonl"
    tracer = JsonlTracer(log_path=trace_path)
    store = FileOffloadStore(demo_root / "offload_store")
    offload_tools = create_offload_tools(store, default_limit=20, max_limit=100)

    provider = OpenAICompatibleProvider(
        base_url=os.environ["OPENAI_BASE_URL"],
        api_key=os.environ["OPENAI_API_KEY"],
    )
    auditing_provider = _PrefixAuditingProvider(provider)
    runner = Runner(
        provider=auditing_provider,
        tracer=tracer,
        middlewares=[
            TokenBudgetMiddleware(),
            OffloadMiddleware(store, tracer=tracer),
            DoomLoopMiddleware(),
            CompactionMiddleware(keep_recent_groups=3, tracer=tracer),
        ],
    )
    agent = Agent(
        name="ContextGovernanceAssistant",
        instructions=(
            "You are an operations analyst. Fetch checkout-api logs, use read_offload_slice "
            "with keyword='ERROR' if the log output is offloaded, and summarize all errors."
        ),
        model=model,
        tools=[fetch_service_logs, *offload_tools],
    )
    try:
        snapshot = await runner.run(
            agent,
            "Inspect checkout-api logs and summarize all ERROR lines with line numbers.",
            config=RunConfig(
                max_turns=8,
                offload_token_threshold=150,
                max_context_tokens=16_000,
                compact_high_watermark_ratio=0.75,
                compact_cooldown_turns=3,
            ),
        )
        print(f"Status          : {snapshot.status} (turns={snapshot.turn_count})")
        print(f"Final Output    : {snapshot.messages[-1].content}")
        print(f"System Hashes   : {set(auditing_provider.system_hashes)}")
        print(f"Trace Summary   : {tracer.summarize()}")
        print(f"Trace JSONL     : {trace_path}")
    finally:
        await provider.aclose()


async def main(*, offline: bool) -> None:
    """清理示例运行目录并按模式启动离线或在线上下文治理演示。"""
    demo_root = Path(".runtime_data/examples/step5")
    if demo_root.exists():
        shutil.rmtree(demo_root)
    demo_root.mkdir(parents=True, exist_ok=True)

    if offline:
        await _run_offline_demo(demo_root)
    else:
        await _run_live_demo(demo_root)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Step 5 Cache-Aware Context Governance Demo")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Run with built-in deterministic scripted providers (no API key required).",
    )
    cli_args = parser.parse_args()
    asyncio.run(main(offline=cli_args.offline))
