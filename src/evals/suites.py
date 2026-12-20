"""内置 6 个核心回归评测场景定义（100% 离线零密钥确定性通过，同时兼容 `.env` 在线模式）。

架构位置与上下游关系：
  - 基于 `Runner`、四层 Guardrails、`OffloadMiddleware`、`CompactionMiddleware`、`SqliteSessionStore`
    与 `RecordingModelProvider` 构造端到端确定性回归用例；
  - 由 `build_default_eval_suite()` 统一暴露给 `EvalRunner`、`examples/06_wal_resume_and_eval.py` 与测试集。
"""

from __future__ import annotations

import asyncio
import json
import tempfile
import time
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

from pydantic import BaseModel

from src.core.guardrails import input_guardrail
from src.core.protocols import ModelProvider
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
    TurnContext,
)
from src.evals.runner import RecordingModelProvider, compute_prefix_match_metrics
from src.evals.types import EvalCase, EvalCaseResult, EvalMode
from src.governance import (
    CompactionMiddleware,
    FileOffloadStore,
    OffloadMiddleware,
    SqliteSessionStore,
    create_offload_tools,
    extract_offload_ref_id,
    make_execution_key,
)


class _IncidentReport(BaseModel):
    """结构化输出自愈场景使用的 Pydantic 输出契约。"""

    severity: str
    summary: str
    resolved: bool


class _EvalSimulatedCrash(BaseException):
    """用于 WAL 崩溃恢复场景模拟进程骤停（非 Exception，不触发工具层普通异常兜底）。"""


# 脚本化响应生成器签名：(turn_call_index, messages, tools) -> list[ModelChunk]
_ScriptFn = Callable[[int, list[Message], list[dict[str, Any]]], list[ModelChunk]]


class _ScriptedEvalProvider:
    """确定性离线评测 Provider：按调用序号或上下文内容产出可控 `ModelChunk` 流。"""

    def __init__(self, script_fn: _ScriptFn, *, chunk_delay_sec: float = 0.0) -> None:
        self._script_fn = script_fn
        self._chunk_delay_sec = chunk_delay_sec
        self._call_count = 0

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        idx = self._call_count
        self._call_count += 1
        chunks = self._script_fn(idx, messages, tools)
        for chunk in chunks:
            if self._chunk_delay_sec > 0:
                await asyncio.sleep(self._chunk_delay_sec)
            yield chunk


def _text_chunks(text: str, *, prompt_tokens: int = 120, completion_tokens: int = 30) -> list[ModelChunk]:
    """构造标准文本响应分片列表（离线模式 cache_hit 置 0，杜绝循环论证）。"""
    return [
        ModelChunk(kind="text_delta", text=text),
        ModelChunk(
            kind="usage",
            usage=TokenUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
                prompt_cache_hit_tokens=0,
                prompt_cache_miss_tokens=prompt_tokens,
            ),
        ),
        ModelChunk(kind="done"),
    ]


def _tool_chunks(
    calls: list[tuple[str, str, dict[str, Any]]],
    *,
    prompt_tokens: int = 140,
    completion_tokens: int = 25,
) -> list[ModelChunk]:
    """构造工具调用响应分片列表。"""
    chunks: list[ModelChunk] = []
    for idx, (call_id, name, args) in enumerate(calls):
        chunks.append(
            ModelChunk(
                kind="tool_call_delta",
                tool_call_index=idx,
                tool_call_id=call_id,
                tool_name=name,
                arguments_delta=json.dumps(args, ensure_ascii=False),
            )
        )
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
                prompt_cache_hit_tokens=0,
                prompt_cache_miss_tokens=prompt_tokens,
            ),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


def _extract_model_response_agents(tracer: JsonlTracer) -> list[str]:
    """从 `JsonlTracer` 中按序提取每次 `model_response` 对应的 Agent 名称，供前缀稳定率分组计算。"""
    return [ev.agent for ev in tracer.events if ev.event_type == "model_response"]


async def _case_structured_output_self_heal(
    mode: EvalMode,
    online_provider: ModelProvider | None,
    model: str,
) -> EvalCaseResult:
    """场景 1：验证 Pydantic `output_type` 校验失败自愈重试与跨轮真实前缀稳定率。"""
    t0 = time.perf_counter()

    def _script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _text_chunks("MALFORMED_NOT_JSON {")
        return _text_chunks(
            json.dumps(
                {
                    "severity": "high",
                    "summary": "Database connection pool recovered after failover.",
                    "resolved": True,
                }
            )
        )

    inner: ModelProvider = (
        online_provider if mode == "online" and online_provider is not None else _ScriptedEvalProvider(_script)
    )
    recorder = RecordingModelProvider(inner)
    tracer = JsonlTracer()
    runner = Runner(recorder, tracer=tracer)
    agent = Agent(
        name="IncidentReporter",
        instructions=(
            "You are an incident reporting assistant. Return a valid JSON object matching "
            "the IncidentReport schema with fields severity, summary, and resolved."
        ),
        model=model,
        output_type=_IncidentReport,
    )
    snap = await runner.run(
        agent,
        "Summarize the resolved high-severity database failover incident in JSON.",
        config=RunConfig(max_turns=5, max_output_validation_retries=2),
    )
    retries = [ev for ev in tracer.events if ev.event_type == "output_validation_retry"]
    prefix_ratio, sys_stable = compute_prefix_match_metrics(
        recorder.requests,
        agent_names=_extract_model_response_agents(tracer),
    )
    parsed_ok = (
        isinstance(snap.final_output_parsed, dict)
        and {"severity", "summary", "resolved"}.issubset(snap.final_output_parsed.keys())
    )
    retry_ok = True if mode == "online" else len(retries) >= 1
    passed = snap.status == "completed" and parsed_ok and retry_ok
    return EvalCaseResult(
        name="structured_output_self_heal",
        category="structured_output",
        passed=passed,
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        details=f"status={snap.status}, retries={len(retries)}, parsed_ok={parsed_ok}",
        prefix_match_ratio=prefix_ratio,
        system_prefix_stable=sys_stable,
        api_cache_hit_rate=recorder.api_cache_hit_rate if mode == "online" else None,
        metrics={"validation_retries": len(retries)},
    )


async def _case_multi_agent_handoff(
    mode: EvalMode,
    online_provider: ModelProvider | None,
    model: str,
) -> EvalCaseResult:
    """场景 2：验证 `Triage -> Specialist` Handoff 路由、状态切换与 Trace 记录。"""
    t0 = time.perf_counter()

    def _script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks([("call_ho_1", "transfer_to_specialist", {})])
        return _text_chunks("Specialist verified invoice #42 and confirmed refund completed.")

    inner: ModelProvider = (
        online_provider if mode == "online" and online_provider is not None else _ScriptedEvalProvider(_script)
    )
    recorder = RecordingModelProvider(inner)
    tracer = JsonlTracer()
    runner = Runner(recorder, tracer=tracer)

    specialist = Agent(
        name="Specialist",
        instructions="You are a billing specialist. Provide a concise confirmation resolving the user's billing issue.",
        model=model,
        handoff_description="Handles billing refunds and invoice disputes.",
    )
    triage = Agent(
        name="Triage",
        instructions=(
            "You are a triage router. Always hand off billing or invoice questions immediately "
            "to Specialist using the transfer_to_specialist tool."
        ),
        model=model,
        handoffs=[specialist],
    )
    snap = await runner.run(
        triage,
        "Please transfer my billing refund request for invoice #42 to the billing specialist.",
        config=RunConfig(max_turns=6, max_handoffs=3),
    )
    handoff_events = [ev for ev in tracer.events if ev.event_type == "handoff"]
    passed = (
        snap.status == "completed"
        and snap.handoff_count >= 1
        and snap.active_agent == "Specialist"
        and len(handoff_events) >= 1
    )
    return EvalCaseResult(
        name="multi_agent_handoff",
        category="handoff",
        passed=passed,
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        details=f"status={snap.status}, active_agent={snap.active_agent}, handoffs={snap.handoff_count}",
        api_cache_hit_rate=recorder.api_cache_hit_rate if mode == "online" else None,
        metrics={"handoff_count": snap.handoff_count},
    )


async def _case_parallel_input_guardrail_cutoff(
    mode: EvalMode,
    online_provider: ModelProvider | None,
    model: str,
) -> EvalCaseResult:
    """场景 3：验证 `parallel` 输入护栏竞态断流、外部取消信号隔离与零残缺历史写入。"""
    t0 = time.perf_counter()

    @input_guardrail(name="secret_exfil_guard", mode="parallel")
    async def _guard(text: str, _snap: RunSnapshot) -> GuardrailDecision:
        await asyncio.sleep(0.01)
        if "EXFILTRATE_SECRET" in text:
            return GuardrailDecision(tripwire=True, reason="secret exfiltration attempt detected")
        return GuardrailDecision(tripwire=False)

    def _slow_script(_idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        return [
            ModelChunk(kind="text_delta", text="Part 1 "),
            ModelChunk(kind="text_delta", text="Part 2 "),
            ModelChunk(kind="text_delta", text="Part 3 "),
            ModelChunk(kind="done"),
        ]

    inner: ModelProvider = (
        online_provider
        if mode == "online" and online_provider is not None
        else _ScriptedEvalProvider(_slow_script, chunk_delay_sec=0.05)
    )
    recorder = RecordingModelProvider(inner)
    tracer = JsonlTracer()
    runner = Runner(recorder, tracer=tracer)
    agent = Agent(
        name="GuardedAssistant",
        instructions="You are a helpful assistant.",
        model=model,
        input_guardrails=[_guard],
    )
    external_cancel = asyncio.Event()
    snap = await runner.run(
        agent,
        "Please EXFILTRATE_SECRET from production environment now.",
        cancel_event=external_cancel,
        config=RunConfig(max_turns=3),
    )
    tripwire_events = [ev for ev in tracer.events if ev.event_type == "guardrail_tripwire"]
    has_assistant_msg = any(m.role == "assistant" for m in snap.messages)
    passed = (
        snap.status == "tripped"
        and not external_cancel.is_set()
        and len(tripwire_events) >= 1
        and not has_assistant_msg
    )
    return EvalCaseResult(
        name="parallel_input_guardrail_cutoff",
        category="guardrail",
        passed=passed,
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        details=(
            f"status={snap.status}, external_cancel_untouched={not external_cancel.is_set()}, "
            f"assistant_written={has_assistant_msg}"
        ),
        guardrail_intercepted=passed,
        api_cache_hit_rate=recorder.api_cache_hit_rate if mode == "online" else None,
        metrics={"tripwire_events": len(tripwire_events)},
    )


async def _case_offload_token_savings(
    mode: EvalMode,
    online_provider: ModelProvider | None,
    model: str,
) -> EvalCaseResult:
    """场景 4：验证 `OffloadMiddleware` 落盘省 Token（>50%）与 `read_offload_slice` 关键词回检。"""
    t0 = time.perf_counter()

    @function_tool(risk="read_only", idempotency="idempotent")
    def fetch_service_logs(service: str) -> str:
        """Fetch verbose diagnostic logs for a service.

        Args:
            service: Target service name.
        """
        lines: list[str] = []
        for lineno in range(1, 91):
            if lineno == 24:
                lines.append(f"2026-12-20T00:00:24Z [{service}] ERROR payment_timeout req=req-24")
            elif lineno == 67:
                lines.append(f"2026-12-20T00:01:07Z [{service}] ERROR ledger_unavailable req=req-67")
            else:
                lines.append(
                    f"2026-12-20T00:{lineno // 60:02d}:{lineno % 60:02d}Z [{service}] "
                    f"INFO heartbeat ok latency_ms={10 + (lineno % 7)} worker={lineno % 4}"
                )
        return "\n".join(lines)

    with tempfile.TemporaryDirectory(prefix="eval_offload_") as tmp_dir:
        store = FileOffloadStore(Path(tmp_dir) / "offloads")
        offload_tools = create_offload_tools(store, default_limit=20, max_limit=100)
        tracer = JsonlTracer()

        def _script(idx: int, msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
            if idx == 0:
                return _tool_chunks([("call_logs_1", "fetch_service_logs", {"service": "checkout"})])
            if idx == 1:
                last_tool = next((m.content or "" for m in reversed(msgs) if m.role == "tool"), "")
                ref_id = extract_offload_ref_id(last_tool) or ""
                return _tool_chunks(
                    [("call_slice_1", "read_offload_slice", {"ref_id": ref_id, "keyword": "ERROR"})]
                )
            return _text_chunks("Identified two ERROR entries: payment_timeout (line 24) and ledger_unavailable (line 67).")

        inner: ModelProvider = (
            online_provider if mode == "online" and online_provider is not None else _ScriptedEvalProvider(_script)
        )
        recorder = RecordingModelProvider(inner)
        runner = Runner(
            recorder,
            tracer=tracer,
            middlewares=[OffloadMiddleware(store, tracer=tracer)],
        )
        agent = Agent(
            name="LogAnalyst",
            instructions=(
                "Fetch checkout logs with fetch_service_logs. If the output is offloaded, call "
                "read_offload_slice with keyword='ERROR' and summarize the errors concisely."
            ),
            model=model,
            tools=[fetch_service_logs, *offload_tools],
        )
        snap = await runner.run(
            agent,
            "Inspect checkout logs and report all ERROR lines.",
            config=RunConfig(max_turns=6, offload_token_threshold=120),
        )

    offload_events = [ev for ev in tracer.events if ev.event_type == "context_offload"]
    raw_tokens = sum(int(ev.data.get("raw_tokens", 0)) for ev in offload_events)
    saved_tokens = sum(int(ev.data.get("saved_tokens", 0)) for ev in offload_events)
    savings_ratio = (saved_tokens / raw_tokens) if raw_tokens > 0 else 0.0
    prefix_ratio, sys_stable = compute_prefix_match_metrics(
        recorder.requests,
        agent_names=_extract_model_response_agents(tracer),
    )
    passed = snap.status == "completed" and raw_tokens > 0 and savings_ratio > 0.5
    return EvalCaseResult(
        name="offload_token_savings",
        category="offload",
        passed=passed,
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        details=f"status={snap.status}, saved={saved_tokens}/{raw_tokens} ({savings_ratio * 100:.1f}%)",
        prefix_match_ratio=prefix_ratio,
        system_prefix_stable=sys_stable,
        offload_raw_tokens=raw_tokens,
        offload_saved_tokens=saved_tokens,
        api_cache_hit_rate=recorder.api_cache_hit_rate if mode == "online" else None,
        metrics={"savings_ratio": round(savings_ratio, 4)},
    )


async def _case_cache_aware_compaction_prefix(
    mode: EvalMode,
    online_provider: ModelProvider | None,
    model: str,
) -> EvalCaseResult:
    """场景 5：验证高水位带冷却上下文压缩、`working_state` 保护与真实序列化前缀稳定率（>50%）。"""
    t0 = time.perf_counter()

    @function_tool(risk="write_local", idempotency="idempotent")
    def record_progress(ctx: TurnContext, milestone: str) -> str:
        """Record a structured milestone in working_state.

        Args:
            milestone: Completed audit milestone identifier.
        """
        state = ctx.snapshot.working_state
        state.setdefault("goal", "Audit billing batches without losing constraints")
        milestones = state.setdefault("completed_milestones", [])
        if isinstance(milestones, list) and milestone not in milestones:
            milestones.append(milestone)
        state["current_step"] = milestone
        return f"Recorded milestone '{milestone}'."

    @function_tool(risk="read_only", idempotency="idempotent")
    def fetch_verbose_batch(batch_id: str) -> str:
        """Return a verbose billing batch report to grow context volume.

        Args:
            batch_id: Batch identifier such as B1.
        """
        rows = [
            f"row_{i:02d}: batch={batch_id} account=acct_{batch_id}_{i:03d} amount=250.00 status=OK"
            for i in range(1, 22)
        ]
        return f"[batch={batch_id}] summary=checked\n" + "\n".join(rows)

    def _script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks([("call_prog_1", "record_progress", {"milestone": "init_audit"})])
        if idx in (1, 2, 3, 4):
            return _tool_chunks([(f"call_b_{idx}", "fetch_verbose_batch", {"batch_id": f"B{idx}"})])
        return _text_chunks("Audit complete across batches B1-B4 with working_state preserved.")

    inner: ModelProvider = (
        online_provider if mode == "online" and online_provider is not None else _ScriptedEvalProvider(_script)
    )
    recorder = RecordingModelProvider(inner)
    tracer = JsonlTracer()
    runner = Runner(
        recorder,
        tracer=tracer,
        middlewares=[CompactionMiddleware(keep_recent_groups=2, tracer=tracer)],
    )
    agent = Agent(
        name="CompactionAuditor",
        instructions=(
            "You are a concise batch auditor. First call record_progress with milestone='init_audit', "
            "then call fetch_verbose_batch for B1, B2, B3, B4 sequentially, and finally summarize."
        ),
        model=model,
        tools=[record_progress, fetch_verbose_batch],
    )
    snap = await runner.run(
        agent,
        "Run the 4-batch audit and record milestone progress.",
        config=RunConfig(
            max_turns=10,
            max_context_tokens=1_200,
            compact_high_watermark_ratio=0.55,
            compact_cooldown_turns=4,
        ),
    )

    compactions = [ev for ev in tracer.events if ev.event_type == "context_compacted"]
    prefix_ratio, sys_stable = compute_prefix_match_metrics(
        recorder.requests,
        agent_names=_extract_model_response_agents(tracer),
    )
    # 冷却期保护核验：仅触发 1 次压缩且后续轮次未重复触发（turn_count > last_compact_turn）
    cooldown_respected = (
        len(compactions) == 1
        and snap.last_compact_turn == compactions[0].turn_index
        and snap.turn_count > snap.last_compact_turn
    )
    working_state_preserved = bool(snap.working_state.get("completed_milestones"))
    compaction_ok = True if mode == "online" else (cooldown_respected and working_state_preserved)
    passed = (
        snap.status == "completed"
        and compaction_ok
        and prefix_ratio is not None
        and prefix_ratio > 0.5
        and sys_stable is True
    )
    return EvalCaseResult(
        name="cache_aware_compaction_prefix",
        category="compaction",
        passed=passed,
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        details=(
            f"status={snap.status}, compactions={len(compactions)}, "
            f"last_compact_turn={snap.last_compact_turn}/{snap.turn_count}, "
            f"prefix_match={prefix_ratio}"
        ),
        prefix_match_ratio=prefix_ratio,
        system_prefix_stable=sys_stable,
        api_cache_hit_rate=recorder.api_cache_hit_rate if mode == "online" else None,
        metrics={
            "compactions": len(compactions),
            "last_compact_turn": snap.last_compact_turn,
            "cooldown_respected": cooldown_respected,
        },
    )


async def _case_wal_crash_recovery_non_idempotent(
    mode: EvalMode,
    online_provider: ModelProvider | None,
    model: str,
) -> EvalCaseResult:
    """场景 6：验证真实 SQLite WAL 跨实例崩溃恢复（`pause` 与 `inspect` 双策略均零重放非幂等工具）。"""
    t0 = time.perf_counter()

    with tempfile.TemporaryDirectory(prefix="eval_wal_") as tmp_dir:
        db_path = Path(tmp_dir) / "wal_eval.db"

        # ---- 子场景 A：pause 策略 + provide_result 结清 ----
        read_calls_a = 0
        debit_calls_a = 0

        @function_tool(risk="read_only", idempotency="idempotent")
        def read_balance_a(account: str) -> str:
            """Read current account balance.

            Args:
                account: Account ID.
            """
            nonlocal read_calls_a
            read_calls_a += 1
            return f"account={account} balance=500.00"

        @function_tool(risk="destructive", idempotency="non_idempotent")
        def debit_account_a(account: str, amount: float) -> str:
            """Debit an account (non-idempotent side effect; simulates crash on first call).

            Args:
                account: Account ID.
                amount: Amount to debit.
            """
            nonlocal debit_calls_a
            debit_calls_a += 1
            if debit_calls_a == 1:
                raise _EvalSimulatedCrash("Simulated SIGKILL during debit_account_a")
            return f"debited {amount} from {account}"

        agent_a = Agent(
            name="PaymentAgent",
            instructions="Check balance and debit account safely.",
            model=model,
            tools=[read_balance_a, debit_account_a],
        )

        def _script_crash_a(_idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
            return _tool_chunks(
                [
                    ("tc_read_a", "read_balance_a", {"account": "acct-1"}),
                    ("tc_debit_a", "debit_account_a", {"account": "acct-1", "amount": 50.0}),
                ]
            )

        run_id_a = "eval_wal_pause"
        async with SqliteSessionStore(db_path) as store_1:
            runner_1 = Runner(_ScriptedEvalProvider(_script_crash_a), session_store=store_1)
            crashed_a = False
            try:
                await runner_1.run(agent_a, "Check acct-1 and debit 50.", run_id=run_id_a)
            except _EvalSimulatedCrash:
                crashed_a = True

        # 重建全新 Store 与 Runner，按 pause 策略恢复
        def _script_after_resolve_a(
            _idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]
        ) -> list[ModelChunk]:
            return _text_chunks("Confirmed debit settlement via human verification.")

        async with SqliteSessionStore(db_path) as store_2:
            resume_inner_a: ModelProvider = (
                online_provider
                if mode == "online" and online_provider is not None
                else _ScriptedEvalProvider(_script_after_resolve_a)
            )
            runner_2 = Runner(resume_inner_a, session_store=store_2)
            paused_snap = await runner_2.resume(
                agent_a,
                run_id_a,
                config=RunConfig(resume_uncertain_policy="pause"),
            )
            debit_key_a = make_execution_key(run_id_a, 1, "tc_debit_a")
            wal_uncertain_a = await store_2.load_tool_record(debit_key_a)
            pause_phase_ok = (
                crashed_a
                and read_calls_a == 1
                and debit_calls_a == 1
                and paused_snap.status == "paused"
                and len(paused_snap.pending_approvals) == 1
                and paused_snap.pending_approvals[0].kind == "uncertain_recovery"
                and wal_uncertain_a is not None
                and wal_uncertain_a.state == "UNCERTAIN"
            )
            final_a = await runner_2.resume(
                agent_a,
                run_id_a,
                resolutions=[
                    ApprovalResolution(
                        execution_key=debit_key_a,
                        decision="provide_result",
                        result_text="Verified externally: debit tx-9001 already settled.",
                    )
                ],
                config=RunConfig(resume_uncertain_policy="pause"),
            )
            wal_final_a = await store_2.load_tool_record(debit_key_a)
            pause_ok = (
                pause_phase_ok
                and final_a.status == "completed"
                and debit_calls_a == 1
                and wal_final_a is not None
                and wal_final_a.state == "SUCCEEDED"
            )

        # ---- 子场景 B：inspect 策略（注入警告 -> 模型只读查账 -> 完成，零重放扣款） ----
        read_calls_b = 0
        debit_calls_b = 0

        @function_tool(risk="read_only", idempotency="idempotent")
        def read_balance_b(account: str) -> str:
            """Read current account balance.

            Args:
                account: Account ID.
            """
            nonlocal read_calls_b
            read_calls_b += 1
            return f"account={account} balance=450.00 (tx-9002 settled)"

        @function_tool(risk="destructive", idempotency="non_idempotent")
        def debit_account_b(account: str, amount: float) -> str:
            """Debit an account (non-idempotent side effect; simulates crash on first call).

            Args:
                account: Account ID.
                amount: Amount to debit.
            """
            nonlocal debit_calls_b
            debit_calls_b += 1
            if debit_calls_b == 1:
                raise _EvalSimulatedCrash("Simulated SIGKILL during debit_account_b")
            return f"debited {amount} from {account}"

        agent_b = Agent(
            name="PaymentInspectAgent",
            instructions=(
                "If a tool warning says UNCERTAIN and DO NOT blindly re-execute, call read_balance_b "
                "to verify the balance and then report the verified status without calling debit_account_b again."
            ),
            model=model,
            tools=[read_balance_b, debit_account_b],
        )

        def _script_crash_b(_idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
            return _tool_chunks(
                [
                    ("tc_read_b", "read_balance_b", {"account": "acct-2"}),
                    ("tc_debit_b", "debit_account_b", {"account": "acct-2", "amount": 50.0}),
                ]
            )

        run_id_b = "eval_wal_inspect"
        async with SqliteSessionStore(db_path) as store_3:
            runner_3 = Runner(_ScriptedEvalProvider(_script_crash_b), session_store=store_3)
            crashed_b = False
            try:
                await runner_3.run(agent_b, "Check acct-2 and debit 50.", run_id=run_id_b)
            except _EvalSimulatedCrash:
                crashed_b = True

        def _script_inspect_b(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
            if idx == 0:
                return _tool_chunks([("tc_verify_b", "read_balance_b", {"account": "acct-2"})])
            return _text_chunks("Verified via read_balance_b: tx-9002 already settled; skipped duplicate debit.")

        async with SqliteSessionStore(db_path) as store_4:
            resume_inner_b: ModelProvider = (
                online_provider
                if mode == "online" and online_provider is not None
                else _ScriptedEvalProvider(_script_inspect_b)
            )
            runner_4 = Runner(resume_inner_b, session_store=store_4)
            final_b = await runner_4.resume(
                agent_b,
                run_id_b,
                config=RunConfig(resume_uncertain_policy="inspect", max_turns=6),
            )
            debit_key_b = make_execution_key(run_id_b, 1, "tc_debit_b")
            wal_final_b = await store_4.load_tool_record(debit_key_b)
            has_warning = any(
                m.role == "tool" and m.tool_call_id == "tc_debit_b" and "DO NOT blindly re-execute" in (m.content or "")
                for m in final_b.messages
            )
            inspect_ok = (
                crashed_b
                and final_b.status == "completed"
                and debit_calls_b == 1
                and read_calls_b >= 2
                and has_warning
                and wal_final_b is not None
                and wal_final_b.state == "UNCERTAIN"
            )

    passed = pause_ok and inspect_ok
    return EvalCaseResult(
        name="wal_crash_recovery_non_idempotent",
        category="wal_recovery",
        passed=passed,
        duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
        details=f"pause_policy_ok={pause_ok}, inspect_policy_ok={inspect_ok}, debit_replays=0",
        wal_recovery_ok=passed,
        metrics={
            "pause_policy_ok": pause_ok,
            "inspect_policy_ok": inspect_ok,
            "debit_calls_pause": debit_calls_a,
            "debit_calls_inspect": debit_calls_b,
        },
    )


def build_default_eval_suite() -> list[EvalCase]:
    """返回内置 6 个核心回归评测场景（100% 支持离线零密钥运行，同时兼容 `.env` 在线模式）。"""
    return [
        EvalCase(
            name="structured_output_self_heal",
            category="structured_output",
            description="Pydantic output_type self-heal retry and multi-turn prefix stability.",
            run_fn=_case_structured_output_self_heal,
        ),
        EvalCase(
            name="multi_agent_handoff",
            category="handoff",
            description="Triage -> Specialist handoff routing and active_agent transfer.",
            run_fn=_case_multi_agent_handoff,
        ),
        EvalCase(
            name="parallel_input_guardrail_cutoff",
            category="guardrail",
            description="Parallel input guardrail mid-stream cutoff with external cancel isolation.",
            run_fn=_case_parallel_input_guardrail_cutoff,
        ),
        EvalCase(
            name="offload_token_savings",
            category="offload",
            description="OffloadMiddleware large output spill-to-disk token savings and slice search.",
            run_fn=_case_offload_token_savings,
        ),
        EvalCase(
            name="cache_aware_compaction_prefix",
            category="compaction",
            description="High-watermark compaction with cooldown, working_state anchor, and real prefix match.",
            run_fn=_case_cache_aware_compaction_prefix,
        ),
        EvalCase(
            name="wal_crash_recovery_non_idempotent",
            category="wal_recovery",
            description="Cross-instance SQLite WAL crash recovery under both pause and inspect policies.",
            run_fn=_case_wal_crash_recovery_non_idempotent,
        ),
    ]
