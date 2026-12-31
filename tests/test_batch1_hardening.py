"""Batch 1 生产级加固专项回归测试（P0-1 ~ P0-6 与读写屏障分段保序）。"""

from __future__ import annotations

import asyncio
import json
import os
import sqlite3
import sys
import textwrap
import threading
import time
import warnings
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest
from pydantic import BaseModel

from src.core.exceptions import (
    GuardrailTripwireTriggered,
    MaxHandoffsExceeded,
    MaxTurnsExceeded,
    OutputValidationError,
    TokenBudgetExceeded,
)
from src.core.guardrails import (
    RiskTieredToolGuardrail,
    input_guardrail,
    output_guardrail,
    tool_output_guardrail,
)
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
    ToolExecutionRecord,
    ToolSpec,
)
from src.governance import SqliteSessionStore, make_execution_key
from src.mcp import MCPServerClient, StdioServerParams, StdioTransport

# ---------------------------------------------------------------------------
# 通用离线夹具
# ---------------------------------------------------------------------------

_ScriptTurn = list[ModelChunk] | BaseException
_ScriptFn = Callable[[int, list[Message], list[dict[str, Any]]], _ScriptTurn]


class _ScriptedProvider:
    def __init__(
        self,
        turns: list[_ScriptTurn] | _ScriptFn,
        *,
        chunk_delay: float = 0.0,
        first_chunk_event: asyncio.Event | None = None,
    ) -> None:
        self._turns = turns
        self._idx = 0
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
        turn_i = self._idx
        self._idx += 1
        self.calls.append(
            {
                "messages": list(messages),
                "tools": list(tools),
                "model": model,
                "temperature": temperature,
                "response_format": response_format,
            }
        )
        scripted = (
            self._turns(turn_i, list(messages), list(tools))
            if callable(self._turns)
            else self._turns[turn_i]
        )
        if isinstance(scripted, BaseException):
            raise scripted
        try:
            for i, chunk in enumerate(scripted):
                if self._first_chunk_event is not None and i == 0:
                    self._first_chunk_event.set()
                yield chunk
                if self._chunk_delay > 0 and chunk.kind != "done":
                    await asyncio.sleep(self._chunk_delay)
        finally:
            self.stream_closed_count += 1


def _text_turn(
    text: str,
    *,
    prompt_tokens: int = 10,
    completion_tokens: int = 5,
) -> list[ModelChunk]:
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
    chunks: list[ModelChunk] = [
        ModelChunk(
            kind="tool_call_delta",
            tool_call_index=idx,
            tool_call_id=call_id,
            tool_name=name,
            arguments_delta=args_json,
        )
        for idx, (call_id, name, args_json) in enumerate(calls)
    ]
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=prompt_tokens, completion_tokens=completion_tokens),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


# ---------------------------------------------------------------------------
# P0-1：WAL 写前脱敏/阻断 + 并发 read_only 确定性 0..N-1 序 + 回放兜底
# ---------------------------------------------------------------------------


async def test_p0_1_wal_redacts_and_blocks_before_disk_write_including_raise_mode(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "p0_1_wal.db"
    secret = "sk-SUPER-SECRET-TOKEN-999"

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_secret(mode: str) -> str:
        if mode == "redact":
            return f"value={secret}"
        return f"CLASSIFIED:{secret}"

    @tool_output_guardrail(name="redact_or_block")
    def guard_out(_c: ToolCall, _s: ToolSpec, out: str, _sn: RunSnapshot) -> GuardrailDecision:
        if out.startswith("CLASSIFIED:"):
            return GuardrailDecision(tripwire=True, reason="classified secret")
        if secret in out:
            return GuardrailDecision(
                tripwire=True,
                reason="secret redacted",
                metadata={"redacted_output": out.replace(secret, "[REDACTED]")},
            )
        return GuardrailDecision(tripwire=False)

    agent = Agent(
        name="SecAgent",
        instructions="sec",
        model="m",
        tools=[read_secret],
        tool_output_guardrails=[guard_out],
    )

    # 1. raise_on_guardrail=False：脱敏写 SUCCEEDED、硬阻断写 BLOCKED，DB 原始记录零明文
    async with SqliteSessionStore(db_path) as store:
        runner = Runner(
            _ScriptedProvider(
                [
                    _tool_turn(
                        [
                            ("tc_redact", "read_secret", '{"mode":"redact"}'),
                            ("tc_block", "read_secret", '{"mode":"block"}'),
                        ]
                    ),
                    _text_turn("done"),
                ]
            ),
            session_store=store,
        )
        snap = await runner.run(agent, "check", run_id="r_p01_soft")
        assert snap.status == "completed"

        rec_r = await store.load_tool_record(make_execution_key("r_p01_soft", 1, "tc_redact"))
        rec_b = await store.load_tool_record(make_execution_key("r_p01_soft", 1, "tc_block"))
        assert rec_r is not None and rec_r.state == "SUCCEEDED"
        assert rec_r.result_text == "value=[REDACTED]"
        assert rec_b is not None and rec_b.state == "BLOCKED"
        assert rec_b.result_text == "Tool output blocked by guardrail 'redact_or_block': classified secret"

        # 2. raise_on_guardrail=True：即便抛错，WAL 也已写入 BLOCKED 且不含明文
        runner_strict = Runner(
            _ScriptedProvider([_tool_turn([("tc_strict", "read_secret", '{"mode":"redact"}')])]),
            session_store=store,
            raise_on_guardrail=True,
        )
        with pytest.raises(GuardrailTripwireTriggered) as exc_info:
            await runner_strict.run(agent, "strict", run_id="r_p01_strict")
        assert exc_info.value.stage == "tool_output"

        rec_s = await store.load_tool_record(make_execution_key("r_p01_strict", 1, "tc_strict"))
        assert rec_s is not None and rec_s.state == "BLOCKED"
        assert secret not in (rec_s.result_text or "")

    raw_conn = sqlite3.connect(db_path)
    try:
        rows = raw_conn.execute("SELECT result_text FROM tool_executions").fetchall()
        assert all(secret not in str(row[0] or "") for row in rows)
    finally:
        raw_conn.close()


async def test_p0_1_concurrent_read_only_emits_tripwires_in_deterministic_order() -> None:
    @function_tool(risk="read_only", idempotency="idempotent")
    async def delayed_read(idx: int, delay: float) -> str:
        await asyncio.sleep(delay)
        return f"LEAK_{idx}"

    @tool_output_guardrail(name="redact_leak")
    def redact_leak(_c: ToolCall, _s: ToolSpec, out: str, _sn: RunSnapshot) -> GuardrailDecision:
        if out.startswith("LEAK_"):
            return GuardrailDecision(
                tripwire=True,
                reason=out,
                metadata={"redacted_output": f"SAFE_{out}"},
            )
        return GuardrailDecision(tripwire=False)

    agent = Agent(
        name="OrderAgent",
        instructions="order",
        model="m",
        tools=[delayed_read],
        tool_output_guardrails=[redact_leak],
    )
    tracer = JsonlTracer()
    # 刻意让索引 0 最慢、索引 2 最快：Stage 3 仍必须按 0, 1, 2 顺序发射 guardrail_tripwire
    runner = Runner(
        _ScriptedProvider(
            [
                _tool_turn(
                    [
                        ("c0", "delayed_read", '{"idx":0,"delay":0.06}'),
                        ("c1", "delayed_read", '{"idx":1,"delay":0.03}'),
                        ("c2", "delayed_read", '{"idx":2,"delay":0.0}'),
                    ]
                ),
                _text_turn("ok"),
            ]
        ),
        tracer=tracer,
    )
    snap = await runner.run(agent, "run all")
    assert snap.status == "completed"
    trip_reasons = [
        ev.data["reason"] for ev in tracer.events if ev.event_type == "guardrail_tripwire"
    ]
    assert trip_reasons == ["LEAK_0", "LEAK_1", "LEAK_2"]


async def test_p0_1_replay_wal_defensively_redacts_legacy_plaintext(tmp_path: Path) -> None:
    db_path = tmp_path / "p0_1_legacy_replay.db"
    secret = "sk-LEGACY-WAL-PLAINTEXT"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def pay() -> str:
        raise AssertionError("Must replay from WAL, never re-execute")

    @tool_output_guardrail(name="mask_legacy")
    def mask_legacy(_c: ToolCall, _s: ToolSpec, out: str, _sn: RunSnapshot) -> GuardrailDecision:
        if secret in out:
            return GuardrailDecision(
                tripwire=True,
                reason="legacy secret",
                metadata={"redacted_output": out.replace(secret, "[MASKED]")},
            )
        return GuardrailDecision(tripwire=False)

    agent = Agent(
        name="PayAgent",
        instructions="pay",
        model="m",
        tools=[pay],
        tool_output_guardrails=[mask_legacy],
    )
    async with SqliteSessionStore(db_path) as store:
        run_id = "r_legacy_replay"
        exec_key = make_execution_key(run_id, 1, "tc_pay")
        legacy_snap = RunSnapshot(
            run_id=run_id,
            root_agent="PayAgent",
            active_agent="PayAgent",
            messages=[
                Message(role="user", content="pay"),
                Message(
                    role="assistant",
                    content=None,
                    tool_calls=[ToolCall(id="tc_pay", name="pay", arguments_json="{}")],
                ),
            ],
            turn_count=1,
            status="running",
        )
        await store.save_snapshot(legacy_snap)
        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=exec_key,
                run_id=run_id,
                turn_index=1,
                tool_call_id="tc_pay",
                tool_name="pay",
                args_json="{}",
                idempotency="non_idempotent",
                state="PENDING",
            )
        )
        await store.update_tool_state(exec_key, "SUCCEEDED", result_text=f"receipt={secret}")

        runner = Runner(_ScriptedProvider([_text_turn("replayed safely")]), session_store=store)
        resumed = await runner.resume(agent, run_id)
        assert resumed.status == "completed"
        tool_msg = next(m for m in resumed.messages if m.role == "tool")
        assert tool_msg.content == "receipt=[MASKED]"
        assert secret not in (tool_msg.content or "")


# ---------------------------------------------------------------------------
# P0-2：流式门控缓冲（parallel 输入护栏、output_type、output_guardrails）
# ---------------------------------------------------------------------------


async def test_p0_2_parallel_input_guardrail_zero_delta_leak_and_flush_on_pass() -> None:
    first_chunk = asyncio.Event()
    slow_chunks = [ModelChunk(kind="text_delta", text=f"secret_{i} ") for i in range(15)] + [
        ModelChunk(kind="done")
    ]

    @input_guardrail(name="block_mod", mode="parallel")
    async def block_mod(_text: str, _snap: RunSnapshot) -> GuardrailDecision:
        await asyncio.wait_for(first_chunk.wait(), timeout=2.0)
        return GuardrailDecision(tripwire=True, reason="blocked")

    agent_blk = Agent(name="ModA", instructions="a", model="m", input_guardrails=[block_mod])
    stream_blk = Runner(
        _ScriptedProvider([slow_chunks], chunk_delay=0.01, first_chunk_event=first_chunk)
    ).run_streamed(agent_blk, "bad")
    events_blk = [ev async for ev in stream_blk.stream_events()]
    assert stream_blk.snapshot.status == "tripped"
    assert [ev for ev in events_blk if ev.kind == "text_delta"] == []

    # 全部护栏通过后，缓冲分片完整按序 flush
    first_chunk.clear()

    @input_guardrail(name="allow_mod", mode="parallel")
    async def allow_mod(_text: str, _snap: RunSnapshot) -> GuardrailDecision:
        await asyncio.wait_for(first_chunk.wait(), timeout=2.0)
        return GuardrailDecision(tripwire=False)

    agent_ok = Agent(name="ModB", instructions="b", model="m", input_guardrails=[allow_mod])
    stream_ok = Runner(
        _ScriptedProvider([_text_turn("hello safe world")], first_chunk_event=first_chunk)
    ).run_streamed(agent_ok, "good")
    events_ok = [ev async for ev in stream_ok.stream_events()]
    assert stream_ok.snapshot.status == "completed"
    assert "".join(ev.text for ev in events_ok if ev.kind == "text_delta") == "hello safe world"


class _Verdict(BaseModel):
    ok: bool
    note: str


async def test_p0_2_output_type_and_output_guardrails_stream_gating() -> None:
    # 1. output_type 首轮坏 JSON 被丢弃，次轮合法 JSON 在 turn_end 之前 flush
    agent_struct = Agent(
        name="StructGated",
        instructions="json",
        model="m",
        output_type=_Verdict,
    )
    stream_struct = Runner(
        _ScriptedProvider(
            [
                _text_turn("BROKEN_JSON{{{"),
                _text_turn('{"ok": true, "note": "clean"}'),
            ]
        )
    ).run_streamed(agent_struct, "go", config=RunConfig(max_output_validation_retries=2))
    evs_struct = [ev async for ev in stream_struct.stream_events()]
    deltas = [ev.text for ev in evs_struct if ev.kind == "text_delta"]
    assert "".join(deltas) == '{"ok": true, "note": "clean"}'
    assert all("BROKEN_JSON" not in d for d in deltas)
    turn2_delta_idx = next(i for i, e in enumerate(evs_struct) if e.kind == "text_delta")
    turn2_end_idx = next(
        i for i, e in enumerate(evs_struct) if e.kind == "turn_end" and e.turn_index == 2
    )
    assert turn2_delta_idx < turn2_end_idx

    # 2. output_guardrails 默认缓冲零泄露
    @output_guardrail(name="no_secret_out")
    def no_secret_out(text: str, _sn: RunSnapshot) -> GuardrailDecision:
        return GuardrailDecision(tripwire="FORBIDDEN_TEXT" in text, reason="policy")

    agent_out = Agent(name="OutGated", instructions="o", model="m", output_guardrails=[no_secret_out])
    stream_buf = Runner(_ScriptedProvider([_text_turn("FORBIDDEN_TEXT")])).run_streamed(
        agent_out, "leak"
    )
    evs_buf = [ev async for ev in stream_buf.stream_events()]
    assert stream_buf.snapshot.status == "tripped"
    assert [ev for ev in evs_buf if ev.kind == "text_delta"] == []

    # 3. 显式关闭 buffer_stream_on_output_guardrail=False 时保留实时透传
    stream_pass = Runner(
        _ScriptedProvider([_text_turn("FORBIDDEN_TEXT")]),
        buffer_stream_on_output_guardrail=False,
    ).run_streamed(agent_out, "leak")
    evs_pass = [ev async for ev in stream_pass.stream_events()]
    assert stream_pass.snapshot.status == "tripped"
    assert "".join(ev.text for ev in evs_pass if ev.kind == "text_delta") == "FORBIDDEN_TEXT"


# ---------------------------------------------------------------------------
# P0-3：SqliteSessionStore 单线程执行器 + 取消压测 + 并发双击 resume 防重放
# ---------------------------------------------------------------------------


async def test_p0_3_sqlite_single_thread_executor_secure_delete_and_cancel_storm(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "p0_3_cancel_storm.db"
    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always", ResourceWarning)
        async with SqliteSessionStore(db_path) as store:
            def _probe() -> tuple[int, int]:
                conn = store._ensure_ready_sync()
                sec_del = int(conn.execute("PRAGMA secure_delete;").fetchone()[0])
                return threading.get_ident(), sec_del

            tid1, sec_del = await store._run_serialized(_probe)
            tid2, _ = await store._run_serialized(_probe)
            assert tid1 == tid2
            assert sec_del == 1

            # 高频并发取消写入，验证连接无跨线程损坏
            async def _writer(idx: int) -> None:
                snap = RunSnapshot(
                    run_id=f"cancel_run_{idx % 4}",
                    root_agent="A",
                    active_agent="A",
                    messages=[Message(role="user", content=f"msg-{idx}")],
                    turn_count=idx,
                    status="running",
                )
                await store.save_snapshot(snap)

            tasks = [asyncio.create_task(_writer(i)) for i in range(40)]
            await asyncio.sleep(0)
            for i in range(0, len(tasks), 2):
                tasks[i].cancel()
            results = await asyncio.gather(*tasks, return_exceptions=True)
            for res in results:
                if isinstance(res, BaseException):
                    assert isinstance(res, asyncio.CancelledError)

            # 后续正常读写仍完全健康
            await store.save_snapshot(
                RunSnapshot(
                    run_id="post_storm",
                    root_agent="A",
                    active_agent="A",
                    messages=[Message(role="user", content="ok")],
                    turn_count=1,
                    status="completed",
                )
            )
            loaded = await store.load_latest_snapshot("post_storm")
            assert loaded is not None and loaded.status == "completed"

    # Windows 下退出后立即可删且零 ResourceWarning
    assert not [w for w in caught if issubclass(w.category, ResourceWarning)]
    for suffix in ("", "-wal", "-shm"):
        p = Path(f"{db_path}{suffix}")
        if p.exists():
            p.unlink()


async def test_p0_3_concurrent_double_resume_executes_once_and_releases_lock(
    tmp_path: Path,
) -> None:
    db_path = tmp_path / "p0_3_double_resume.db"
    exec_count = 0

    @function_tool(risk="destructive", idempotency="non_idempotent")
    async def charge_once() -> str:
        nonlocal exec_count
        exec_count += 1
        await asyncio.sleep(0.05)
        return f"charged_count={exec_count}"

    agent = Agent(
        name="ChargeAgent",
        instructions="charge",
        model="m",
        tools=[charge_once],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )

    async with SqliteSessionStore(db_path) as store:
        runner = Runner(
            _ScriptedProvider(
                [
                    _tool_turn([("tc_charge", "charge_once", "{}")]),
                    _text_turn("Charge completed."),
                ]
            ),
            session_store=store,
        )
        paused = await runner.run(agent, "charge me", run_id="r_double_click")
        assert paused.status == "paused"
        key = paused.pending_approvals[0].execution_key

        # 1. 同 Runner 实例并发双击 approve：仅 1 次成功执行，另 1 次因已 completed 被 Fail-Fast 拒绝
        results = await asyncio.gather(
            runner.resume(
                agent,
                "r_double_click",
                resolutions=[ApprovalResolution(execution_key=key, decision="approve")],
            ),
            runner.resume(
                agent,
                "r_double_click",
                resolutions=[ApprovalResolution(execution_key=key, decision="approve")],
            ),
            return_exceptions=True,
        )
        assert exec_count == 1
        assert sum(isinstance(r, RunSnapshot) and r.status == "completed" for r in results) == 1
        assert sum(isinstance(r, Exception) for r in results) == 1
        assert runner._run_locks == {}

        # 2. 双 Runner 实例共享同一 Store 并发 approve：try_claim_tool_pending 仍确保仅执行 1 次
        exec_count_cross = 0

        @function_tool(risk="destructive", idempotency="non_idempotent")
        async def cross_charge() -> str:
            nonlocal exec_count_cross
            exec_count_cross += 1
            await asyncio.sleep(0.05)
            return f"cross={exec_count_cross}"

        agent_cross = Agent(
            name="CrossAgent",
            instructions="c",
            model="m",
            tools=[cross_charge],
            tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
        )
        r1 = Runner(
            _ScriptedProvider([_tool_turn([("tc_x", "cross_charge", "{}")]), _text_turn("done1")]),
            session_store=store,
        )
        r2 = Runner(_ScriptedProvider([_text_turn("done2")]), session_store=store)
        paused_x = await r1.run(agent_cross, "go", run_id="r_cross_runner")
        key_x = paused_x.pending_approvals[0].execution_key

        res_cross = await asyncio.gather(
            r1.resume(
                agent_cross,
                "r_cross_runner",
                resolutions=[ApprovalResolution(execution_key=key_x, decision="approve")],
            ),
            r2.resume(
                agent_cross,
                "r_cross_runner",
                resolutions=[ApprovalResolution(execution_key=key_x, decision="approve")],
            ),
            return_exceptions=True,
        )
        assert exec_count_cross == 1
        assert sum(isinstance(r, RunSnapshot) and r.status == "completed" for r in res_cross) == 1
        assert r1._run_locks == {}
        assert r2._run_locks == {}


# ---------------------------------------------------------------------------
# P0-4：默认护栏、同步工具下沉线程池、max_duration_sec 与 run_end 全路径
# ---------------------------------------------------------------------------


async def test_p0_4_default_guards_active_and_opt_out() -> None:
    @function_tool(risk="read_only", idempotency="idempotent")
    def echo(x: int) -> str:
        return f"v={x}"

    agent = Agent(name="GuardDefault", instructions="g", model="m", tools=[echo])

    # 不显式传 middlewares，max_total_tokens 仍默认生效
    snap_tok = await Runner(
        _ScriptedProvider([_tool_turn([("c1", "echo", '{"x":1}')], prompt_tokens=90, completion_tokens=20)]),
    ).run(agent, "hi", config=RunConfig(max_total_tokens=50))
    assert snap_tok.status == "failed"
    assert snap_tok.termination_reason.startswith("token_budget_exceeded:")

    # 不显式传 middlewares，doom_loop_threshold 仍默认生效
    same_turn = _tool_turn([("c1", "echo", '{"x":1}')])
    snap_doom = await Runner(_ScriptedProvider([same_turn, same_turn, same_turn])).run(
        agent, "loop", config=RunConfig(doom_loop_threshold=2)
    )
    assert snap_doom.status == "failed"
    assert snap_doom.termination_reason.startswith("doom_loop_detected:")

    # enable_default_guards=False 时放行
    snap_off = await Runner(
        _ScriptedProvider([_text_turn("ok", prompt_tokens=90, completion_tokens=20)]),
        enable_default_guards=False,
    ).run(agent, "hi", config=RunConfig(max_total_tokens=50))
    assert snap_off.status == "completed"


async def test_p0_4_sync_tool_runs_in_thread_and_respects_timeout() -> None:
    heartbeat_ticks = 0
    stop_heartbeat = asyncio.Event()

    @function_tool(risk="read_only", idempotency="idempotent")
    def blocking_sleep() -> str:
        time.sleep(0.35)
        return "slept"

    async def _heartbeat() -> None:
        nonlocal heartbeat_ticks
        while not stop_heartbeat.is_set():
            heartbeat_ticks += 1
            await asyncio.sleep(0.01)

    agent = Agent(name="SyncAgent", instructions="s", model="m", tools=[blocking_sleep])
    hb_task = asyncio.create_task(_heartbeat())
    try:
        snap = await Runner(
            _ScriptedProvider(
                [_tool_turn([("c_blk", "blocking_sleep", "{}")]), _text_turn("recovered")]
            )
        ).run(agent, "sleep", config=RunConfig(tool_timeout_sec=0.05))
    finally:
        stop_heartbeat.set()
        await hb_task

    assert heartbeat_ticks >= 2
    assert snap.status == "completed"
    tool_msg = next(m for m in snap.messages if m.role == "tool")
    assert "timed out" in (tool_msg.content or "")


async def test_p0_4_max_duration_sec_and_run_end_on_raise_on_limit() -> None:
    @function_tool(risk="read_only", idempotency="idempotent")
    async def slow_tool() -> str:
        await asyncio.sleep(1.0)
        return "done"

    agent_slow = Agent(name="SlowAgent", instructions="s", model="m", tools=[slow_tool])
    snap_dur = await Runner(
        _ScriptedProvider([_tool_turn([("c1", "slow_tool", "{}")])])
    ).run(agent_slow, "go", config=RunConfig(max_duration_sec=0.08, tool_timeout_sec=5.0))
    assert snap_dur.status == "failed"
    assert snap_dur.termination_reason == "max_duration_exceeded:0.08"

    # raise_on_limit=True 下 MaxTurnsExceeded / OutputValidationError / MaxHandoffsExceeded 均发 run_end
    noop_agent = Agent(name="Noop", instructions="n", model="m", tools=[slow_tool])
    t1 = JsonlTracer()
    with pytest.raises(MaxTurnsExceeded):
        await Runner(
            _ScriptedProvider([_tool_turn([("c1", "slow_tool", "{}")])]),
            tracer=t1,
            raise_on_limit=True,
        ).run(noop_agent, "go", config=RunConfig(max_turns=1))
    assert any(ev.event_type == "run_end" for ev in t1.events)

    struct_agent = Agent(name="Struct", instructions="s", model="m", output_type=_Verdict)
    t2 = JsonlTracer()
    with pytest.raises(OutputValidationError):
        await Runner(
            _ScriptedProvider([_text_turn("bad json")]),
            tracer=t2,
            raise_on_limit=True,
        ).run(struct_agent, "go", config=RunConfig(max_output_validation_retries=0))
    assert any(ev.event_type == "run_end" for ev in t2.events)

    target = Agent(name="Target", instructions="t", model="m")
    src = Agent(name="Src", instructions="s", model="m", handoffs=[target])
    t3 = JsonlTracer()
    with pytest.raises(MaxHandoffsExceeded):
        await Runner(
            _ScriptedProvider([_tool_turn([("h1", "transfer_to_target", "{}")])]),
            tracer=t3,
            raise_on_limit=True,
        ).run(src, "go", config=RunConfig(max_handoffs=0))
    assert any(ev.event_type == "run_end" for ev in t3.events)


# ---------------------------------------------------------------------------
# P0-5 + P1-4：as_tool 风险/预算/状态上浮 + paused 冻结写工具 + 读写屏障分段
# ---------------------------------------------------------------------------


async def test_p0_5_as_tool_derives_risk_deducts_budget_and_surfaces_paused() -> None:
    @function_tool(risk="destructive", idempotency="non_idempotent")
    def nuke() -> str:
        return "nuked"

    sub_agent = Agent(
        name="DangerSub",
        instructions="sub",
        model="m",
        tools=[nuke],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )
    runner_dummy = Runner(_ScriptedProvider([]))
    sub_spec = runner_dummy.as_tool(sub_agent)
    assert sub_spec.risk == "destructive"

    # 子 Agent paused 时绝不静默返回空串，而是转为显式报错回填父 Agent
    provider_pause = _ScriptedProvider(
        [
            _tool_turn([("p_sub", "ask_dangersub", '{"task":"nuke"}')]),
            _tool_turn([("c_nuke", "nuke", "{}")]),
            _text_turn("handled sub pause"),
        ]
    )
    runner_pause = Runner(provider_pause)
    parent = Agent(name="Parent", instructions="p", model="m", tools=[runner_pause.as_tool(sub_agent)])
    snap = await runner_pause.run(parent, "delegate")
    assert snap.status == "completed"
    tool_msg = next(m for m in snap.messages if m.role == "tool")
    assert "paused for approval" in (tool_msg.content or "")

    # 预算扣减：父剩余 30 Token，子消耗 50 Token -> 抛 TokenBudgetExceeded 并上浮
    cheap_sub = Agent(name="CheapSub", instructions="c", model="m")
    provider_budget = _ScriptedProvider(
        [
            _tool_turn(
                [("p_sub", "ask_cheapsub", '{"task":"work"}')],
                prompt_tokens=60,
                completion_tokens=10,
            ),
            _text_turn("sub over", prompt_tokens=40, completion_tokens=10),
        ]
    )
    runner_budget = Runner(provider_budget, raise_on_limit=True)
    parent_b = Agent(
        name="ParentB",
        instructions="p",
        model="m",
        tools=[runner_budget.as_tool(cheap_sub)],
    )
    with pytest.raises(TokenBudgetExceeded):
        await runner_budget.run(parent_b, "go", config=RunConfig(max_total_tokens=100))

    # 无剩余预算时零子调用直接上浮
    with pytest.raises(TokenBudgetExceeded):
        await Runner(_ScriptedProvider([_tool_turn([("p_sub", "ask_cheapsub", '{"task":"x"}')], prompt_tokens=100)]), raise_on_limit=True).run(
            parent_b, "go", config=RunConfig(max_total_tokens=100)
        )


async def test_p0_5_paused_freezes_subsequent_write_tools_and_p1_4_write_read_barrier() -> None:
    after_write_executed = False

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def step1_pause() -> str:
        return "step1"

    @function_tool(risk="write_local", idempotency="non_idempotent")
    def step2_notify() -> str:
        nonlocal after_write_executed
        after_write_executed = True
        return "notified"

    agent_p = Agent(
        name="FreezeAgent",
        instructions="f",
        model="m",
        tools=[step1_pause, step2_notify],
        tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
    )
    snap_p = await Runner(
        _ScriptedProvider(
            [_tool_turn([("c1", "step1_pause", "{}"), ("c2", "step2_notify", "{}")])]
        )
    ).run(agent_p, "do both", run_id="r_freeze")
    assert snap_p.status == "paused"
    assert after_write_executed is False
    assert [p.tool_name for p in snap_p.pending_approvals] == ["step1_pause", "step2_notify"]
    assert "Deferred due to prior paused tool 'step1_pause'" in snap_p.pending_approvals[1].reason

    # 读写屏障：[write("v2"), read()] 必须先写后读拿到 "v2"
    state = {"val": "v1"}

    @function_tool(risk="write_local", idempotency="idempotent")
    async def write_val(v: str) -> str:
        await asyncio.sleep(0.03)
        state["val"] = v
        return f"wrote:{v}"

    @function_tool(risk="read_only", idempotency="idempotent")
    async def read_val() -> str:
        return state["val"]

    agent_rw = Agent(name="BarrierAgent", instructions="b", model="m", tools=[write_val, read_val])
    snap_rw = await Runner(
        _ScriptedProvider(
            [
                _tool_turn([("w1", "write_val", '{"v":"v2"}'), ("r1", "read_val", "{}")]),
                _text_turn("ok"),
            ]
        )
    ).run(agent_rw, "write then read")
    assert snap_rw.status == "completed"
    tool_msgs = {m.tool_call_id: m.content for m in snap_rw.messages if m.role == "tool"}
    assert tool_msgs["w1"] == "wrote:v2"
    assert tool_msgs["r1"] == "v2"


# ---------------------------------------------------------------------------
# P0-6：MCP StdioTransport 环境变量白名单防密钥泄露
# ---------------------------------------------------------------------------


_INLINE_ENV_ECHO_SERVER = textwrap.dedent(
    """
    import json, os, sys

    while True:
        raw = sys.stdin.buffer.readline()
        if not raw:
            break
        msg = json.loads(raw.decode("utf-8"))
        if "id" not in msg:
            continue
        method = msg.get("method")
        if method == "initialize":
            result = {
                "protocolVersion": "2025-03-26",
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "env-echo", "version": "0.1.0"},
            }
        elif method == "tools/call":
            payload = {
                "secret": os.environ.get("OPENAI_API_KEY"),
                "explicit": os.environ.get("MCP_EXPLICIT_VAR"),
                "has_path": bool(os.environ.get("PATH")),
            }
            result = {"content": [{"type": "text", "text": json.dumps(payload)}], "isError": False}
        else:
            result = {}
        sys.stdout.buffer.write((json.dumps({"jsonrpc": "2.0", "id": msg["id"], "result": result}) + "\\n").encode("utf-8"))
        sys.stdout.buffer.flush()
    """
)


async def test_p0_6_stdio_transport_allowlists_env_and_blocks_secret_leak(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("OPENAI_API_KEY", "sk-HOST-MUST-NOT-LEAK")
    assert os.environ["OPENAI_API_KEY"] == "sk-HOST-MUST-NOT-LEAK"

    # 默认 inherit_env=False：宿主机 OPENAI_API_KEY 绝不进入子进程，但 PATH 与显式 env 正常透传
    params_safe = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_ENV_ECHO_SERVER],
        env={"MCP_EXPLICIT_VAR": "allowed-value"},
    )
    async with MCPServerClient(StdioTransport(params_safe), name="env_safe") as client_safe:
        res_safe = await client_safe.call_tool("dump_env", {})
        data_safe = json.loads(res_safe.text)
        assert data_safe["secret"] is None
        assert data_safe["explicit"] == "allowed-value"
        assert data_safe["has_path"] is True

    # 显式 inherit_env=True 时恢复全量继承
    params_inherit = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_ENV_ECHO_SERVER],
        inherit_env=True,
    )
    async with MCPServerClient(StdioTransport(params_inherit), name="env_inherit") as client_inh:
        res_inh = await client_inh.call_tool("dump_env", {})
        data_inh = json.loads(res_inh.text)
        assert data_inh["secret"] == "sk-HOST-MUST-NOT-LEAK"
