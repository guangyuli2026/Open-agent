"""Step 6 验收测试套件：SQLite WAL 持久化、双检查点崩溃恢复、多轮续聊与轻量 Eval 回归（AC1–AC6）。

测试设计原则：
  1. 100% 离线确定性可跑，零外网与 API Key 依赖；
  2. 严格确保 `SqliteSessionStore` 在每个用例退出前显式关闭，保证 Windows 下临时 DB 文件可立即删除且零 `ResourceWarning`；
  3. 对照 `docs/specs/step6_spec.md`（AC1–AC6）逐条验证主路径、并发安全、故障注入边界与反循环论证指标。
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import warnings
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import pytest

from src.core.exceptions import UserError
from src.core.guardrails import input_guardrail, tool_input_guardrail
from src.core.protocols import SessionStore
from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    ApprovalResolution,
    GuardrailDecision,
    Message,
    ModelChunk,
    PendingApproval,
    RunConfig,
    RunSnapshot,
    TokenUsage,
    ToolCall,
    ToolExecutionRecord,
    ToolSpec,
    TurnContext,
)
from src.evals import (
    EvalCase,
    EvalCaseResult,
    EvalRunner,
    RecordingModelProvider,
    build_default_eval_suite,
    compute_prefix_match_metrics,
    create_online_provider_from_env,
    export_report_json,
    export_report_markdown,
)
from src.governance import (
    FileOffloadStore,
    OffloadMiddleware,
    SessionStoreError,
    SqliteSessionStore,
    create_offload_tools,
    deserialize_snapshot,
    make_execution_key,
    resolve_active_agent,
    serialize_snapshot,
)

# ---------------------------------------------------------------------------
# 通用离线测试夹具与故障注入辅助类型
# ---------------------------------------------------------------------------


class _SimulatedCrash(BaseException):
    """故障注入专用模拟进程骤停异常（直接继承 BaseException，模拟 SIGKILL/断电而不被常规工具异常捕获）。"""


# 脚本化离线模型回调函数签名：(调用序号, 本轮收到的完整消息列表, 本轮工具 Schema 列表) -> 流式分片列表
_TurnScriptFn = Callable[[int, list[Message], list[dict[str, Any]]], list[ModelChunk]]


class _ScriptedProvider:
    """确定性离线脚本化 ModelProvider：记录所有真实入参并按脚本返回可控流式分片。"""

    def __init__(self, script_fn: _TurnScriptFn) -> None:
        self._script_fn = script_fn
        self._call_index = 0
        self.received_messages: list[list[Message]] = []
        self.received_tools: list[list[dict[str, Any]]] = []

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        idx = self._call_index
        self._call_index += 1
        self.received_messages.append(list(messages))
        self.received_tools.append(list(tools))
        for chunk in self._script_fn(idx, messages, tools):
            yield chunk


def _text_chunks(
    text: str,
    *,
    prompt_tokens: int = 100,
    completion_tokens: int = 25,
    cache_hit_tokens: int = 0,
    reasoning_delta: str = "",
) -> list[ModelChunk]:
    """构造标准纯文本流式分片列表（支持指定推理链增量与伪造缓存命中字段）。"""
    chunks: list[ModelChunk] = []
    if reasoning_delta:
        chunks.append(ModelChunk(kind="text_delta", text="", reasoning_delta=reasoning_delta))
    chunks.append(ModelChunk(kind="text_delta", text=text))
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
                prompt_cache_hit_tokens=cache_hit_tokens,
                prompt_cache_miss_tokens=max(0, prompt_tokens - cache_hit_tokens),
            ),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


def _tool_chunks(
    calls: list[tuple[str, str, dict[str, Any], dict[str, Any] | None]],
    *,
    prompt_tokens: int = 120,
    completion_tokens: int = 20,
    cache_hit_tokens: int = 0,
    reasoning_delta: str = "",
) -> list[ModelChunk]:
    """构造工具调用流式分片列表（支持为每条 ToolCall 附加厂商 extra_content 与 reasoning_delta）。"""
    chunks: list[ModelChunk] = []
    if reasoning_delta:
        chunks.append(ModelChunk(kind="text_delta", text="", reasoning_delta=reasoning_delta))
    for idx, (call_id, name, args, extra_content) in enumerate(calls):
        chunks.append(
            ModelChunk(
                kind="tool_call_delta",
                tool_call_index=idx,
                tool_call_id=call_id,
                tool_name=name,
                arguments_delta=json.dumps(args, ensure_ascii=False),
                extra_content=extra_content,
            )
        )
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
                prompt_cache_hit_tokens=cache_hit_tokens,
                prompt_cache_miss_tokens=max(0, prompt_tokens - cache_hit_tokens),
            ),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


def _build_full_18_field_snapshot(run_id: str = "run_full_18") -> RunSnapshot:
    """构造填充全部 18 个字段的 RunSnapshot，覆盖 extra_content、reasoning_content 与 None/空串边界。"""
    return RunSnapshot(
        run_id=run_id,
        root_agent="RootRouter",
        active_agent="BillingSpecialist",
        messages=[
            Message(role="user", content="Charge order #42 and check audit trail."),
            Message(
                role="assistant",
                content=None,
                tool_calls=[
                    ToolCall(
                        id="tc_with_extra",
                        name="debit_order",
                        arguments_json='{"order_id": 42, "amount": 99.5}',
                        arguments={"order_id": 42, "amount": 99.5},
                        extra_content={"google": {"thought_signature": "sig-gemini-abc123"}},
                    ),
                    ToolCall(
                        id="tc_without_extra",
                        name="read_audit",
                        arguments_json='{"order_id": 42}',
                        arguments={"order_id": 42},
                        extra_content=None,
                    ),
                ],
                metadata={
                    "reasoning_content": "Step 1: verify ledger; Step 2: execute debit.",
                    "custom_flags": {"nested": [1, True, "ok"]},
                },
            ),
            Message(
                role="tool",
                name="read_audit",
                tool_call_id="tc_without_extra",
                content="",  # 刻意测试空字符串与 None 严格区分
                metadata={"compaction_summary": False},
            ),
            Message(
                role="assistant",
                content="Waiting for approval.",
                metadata={"reasoning_content": "Paused for human sign-off."},
            ),
        ],
        turn_count=3,
        handoff_count=1,
        subagent_depth=1,
        sandbox_workspace_dir="/var/run/workspaces/run_full_18",
        sandbox_container_id="ctr_abcdef012345",
        total_input_tokens=1540,
        total_output_tokens=320,
        cached_input_tokens=890,
        status="paused",
        termination_reason="uncertain_recovery:debit_order",
        last_compact_turn=2,
        final_output_parsed={"order_id": 42, "tags": ["billing", "verified"], "ok": True},
        pending_approvals=[
            PendingApproval(
                execution_key=f"{run_id}:3:tc_with_extra",
                tool_call_id="tc_with_extra",
                tool_name="debit_order",
                arguments_json='{"order_id": 42, "amount": 99.5}',
                kind="uncertain_recovery",
                reason="Interrupted in PENDING state during crash.",
            ),
            PendingApproval(
                execution_key=f"{run_id}:3:tc_manual",
                tool_call_id="tc_manual",
                tool_name="send_receipt",
                arguments_json='{"order_id": 42}',
                kind="approval",
                reason="Deferred after uncertain tool.",
            ),
        ],
        working_state={
            "goal": "Settle order #42 safely",
            "completed_steps": ["read_audit"],
            "constraints": {"no_double_charge": True},
        },
    )


# ---------------------------------------------------------------------------
# AC1：SqliteSessionStore 协议兼容、PRAGMA 配置、18 字段无损往返、高并发安全与关闭卫生
# ---------------------------------------------------------------------------


async def test_ac1_pragma_protocol_and_constructor_validation(tmp_path: Path) -> None:
    """验收 AC1：校验 PRAGMA（journal_mode=wal、busy_timeout=5000、foreign_keys=1）、构造校验与协议方法完备性。"""
    with pytest.raises(ValueError, match="busy_timeout_ms"):
        SqliteSessionStore(tmp_path / "bad_timeout.db", busy_timeout_ms=-1)
    with pytest.raises(ValueError, match="synchronous"):
        SqliteSessionStore(tmp_path / "bad_sync.db", synchronous="OFF")  # type: ignore[arg-type]

    db_path = tmp_path / "nested" / "ac1_pragma.db"
    async with SqliteSessionStore(db_path) as store:
        # 静态协议方法集对齐 SessionStore Protocol
        session_store: SessionStore = store
        assert session_store is store
        assert store.db_path == str(db_path)
        assert store.is_closed is False

        # 在锁保护的工作线程内核验连接真实生效的 PRAGMA 值
        def _inspect_pragmas() -> tuple[str, int, int, int]:
            conn = store._ensure_ready_sync()
            journal_mode = str(conn.execute("PRAGMA journal_mode;").fetchone()[0]).lower()
            busy_timeout = int(conn.execute("PRAGMA busy_timeout;").fetchone()[0])
            foreign_keys = int(conn.execute("PRAGMA foreign_keys;").fetchone()[0])
            synchronous = int(conn.execute("PRAGMA synchronous;").fetchone()[0])
            return journal_mode, busy_timeout, foreign_keys, synchronous

        journal_mode, busy_timeout, foreign_keys, synchronous = await store._run_serialized(
            _inspect_pragmas
        )
        assert journal_mode == "wal"
        assert busy_timeout == 5000
        assert foreign_keys == 1
        assert synchronous == 1  # NORMAL 对应 SQLite 数值 1

        # 重复 init_schema 必须幂等
        await store.init_schema()

    assert store.is_closed is True


async def test_ac1_snapshot_all_18_fields_lossless_roundtrip_and_ordering(tmp_path: Path) -> None:
    """验收 AC1：校验 RunSnapshot 全部 18 字段无损往返、None vs '' 严格区分及 (turn_count DESC, seq DESC) 最新查询。"""
    db_path = tmp_path / "ac1_roundtrip.db"
    original = _build_full_18_field_snapshot("run_rt_18")

    # 1. 内存 JSON 编解码往返校验
    raw_json = serialize_snapshot(original)
    decoded_direct = deserialize_snapshot(raw_json)
    assert decoded_direct == original
    assert decoded_direct.messages[1].content is None
    assert decoded_direct.messages[2].content == ""
    assert decoded_direct.messages[1].tool_calls[0].extra_content == {
        "google": {"thought_signature": "sig-gemini-abc123"}
    }
    assert decoded_direct.messages[1].tool_calls[1].extra_content is None
    assert (
        decoded_direct.messages[1].metadata["reasoning_content"]
        == "Step 1: verify ledger; Step 2: execute debit."
    )

    # 2. 落盘 SQLite 后销毁旧 Store，重建新 Store 跨连接还原并验证多检查点排序
    async with SqliteSessionStore(db_path) as store_writer:
        snap_t1 = RunSnapshot(
            run_id="run_rt_18",
            root_agent="RootRouter",
            active_agent="RootRouter",
            messages=[Message(role="user", content="turn 1")],
            turn_count=1,
            status="running",
        )
        snap_t3_first = RunSnapshot(
            run_id="run_rt_18",
            root_agent="RootRouter",
            active_agent="BillingSpecialist",
            messages=[Message(role="user", content="turn 3 pre")],
            turn_count=3,
            status="running",
        )
        other_run = RunSnapshot(
            run_id="run_other",
            root_agent="Other",
            active_agent="Other",
            messages=[Message(role="user", content="other")],
            turn_count=99,
            status="completed",
        )
        await store_writer.save_snapshot(snap_t1)
        await store_writer.save_snapshot(snap_t3_first)
        await store_writer.save_snapshot(other_run)
        await store_writer.save_snapshot(original)

    async with SqliteSessionStore(db_path) as store_reader:
        loaded = await store_reader.load_latest_snapshot("run_rt_18")
        assert loaded is not None
        assert loaded == original
        assert loaded.messages[1].content is None
        assert loaded.messages[2].content == ""
        assert loaded.last_compact_turn == 2
        assert loaded.final_output_parsed == {
            "order_id": 42,
            "tags": ["billing", "verified"],
            "ok": True,
        }
        assert loaded.working_state == original.working_state
        assert loaded.sandbox_workspace_dir == "/var/run/workspaces/run_full_18"
        assert loaded.sandbox_container_id == "ctr_abcdef012345"
        assert len(loaded.pending_approvals) == 2

        history = await store_reader.list_snapshots("run_rt_18")
        assert len(history) == 3
        assert [s.turn_count for s in history] == [1, 3, 3]
        assert await store_reader.load_latest_snapshot("non_existent_run") is None

    # 3. 损坏 JSON 与非法字段类型应稳定抛出 SessionStoreError
    with pytest.raises(SessionStoreError, match="Corrupted snapshot JSON"):
        deserialize_snapshot("{broken json")
    with pytest.raises(SessionStoreError, match="missing required keys"):
        deserialize_snapshot(json.dumps({"run_id": "x"}))
    with pytest.raises(SessionStoreError, match="must be an integer"):
        deserialize_snapshot(
            json.dumps(
                {
                    "run_id": "x",
                    "root_agent": "A",
                    "active_agent": "A",
                    "messages": [],
                    "status": "running",
                    "turn_count": True,  # 布尔值不得混充 int
                }
            )
        )


async def test_ac1_tool_wal_ledger_operations_and_error_guards(tmp_path: Path) -> None:
    """验收 AC1：校验 WAL 工具账本 CRUD、COALESCE 保值语义、Upsert 重置及缺失主键报错。"""
    db_path = tmp_path / "ac1_wal_crud.db"
    async with SqliteSessionStore(db_path) as store:
        key1 = make_execution_key("run_crud", 1, "tc_1")
        key2 = make_execution_key("run_crud", 1, "tc_2")
        key3 = make_execution_key("run_crud", 2, "tc_3")

        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=key1,
                run_id="run_crud",
                turn_index=1,
                tool_call_id="tc_1",
                tool_name="read_data",
                args_json='{"id": 1}',
                idempotency="idempotent",
                state="PENDING",
            )
        )
        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=key2,
                run_id="run_crud",
                turn_index=1,
                tool_call_id="tc_2",
                tool_name="charge_card",
                args_json='{"amount": 50}',
                idempotency="non_idempotent",
                state="PENDING",
            )
        )
        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=key3,
                run_id="run_crud",
                turn_index=2,
                tool_call_id="tc_3",
                tool_name="audit_log",
                args_json="{}",
                idempotency="idempotent",
                state="PENDING",
            )
        )

        # 更新状态并写入 result_text 与 offload_ref_id，再仅切状态验证 COALESCE 不抹除已有字段
        await store.update_tool_state(
            key1,
            "SUCCEEDED",
            result_text="offloaded summary",
            offload_ref_id="off_abc123",
        )
        await store.update_tool_state(key1, "UNCERTAIN")
        rec1 = await store.load_tool_record(key1)
        assert rec1 is not None
        assert rec1.state == "UNCERTAIN"
        assert rec1.result_text == "offloaded summary"
        assert rec1.offload_ref_id == "off_abc123"

        # Upsert 重置回 PENDING 应覆写旧结果
        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=key1,
                run_id="run_crud",
                turn_index=1,
                tool_call_id="tc_1",
                tool_name="read_data",
                args_json='{"id": 1}',
                idempotency="idempotent",
                state="PENDING",
            )
        )
        rec1_reset = await store.load_tool_record(key1)
        assert rec1_reset is not None
        assert rec1_reset.state == "PENDING"
        assert rec1_reset.result_text is None
        assert rec1_reset.offload_ref_id is None

        # 缺失 execution_key 抛 SessionStoreError
        with pytest.raises(SessionStoreError, match="not found"):
            await store.update_tool_state("run_crud:99:missing", "FAILED", result_text="err")

        # 非法状态枚举触发 SQLite CHECK 约束并包装为 SessionStoreError
        with pytest.raises(SessionStoreError, match="SQLite operation failed"):
            await store.update_tool_state(key2, "INVALID_STATE")  # type: ignore[arg-type]

        turn1_records = await store.list_turn_tool_records("run_crud", 1)
        assert [r.execution_key for r in turn1_records] == [key1, key2]

        all_records = await store.list_run_tool_records("run_crud")
        assert [r.execution_key for r in all_records] == [key1, key2, key3]
        assert await store.load_tool_record("does_not_exist") is None


async def test_ac1_high_concurrency_and_windows_handle_hygiene(tmp_path: Path) -> None:
    """验收 AC1：20+ 路 asyncio.gather 并发读写零锁冲突/跨线程错误，aclose() 幂等且 Windows 可干净删除 DB 文件。"""
    db_path = tmp_path / "ac1_concurrent.db"
    worker_count = 24
    heartbeat_ticks = 0

    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always", ResourceWarning)

        store = SqliteSessionStore(db_path)
        await store.init_schema()

        async def _worker(idx: int) -> None:
            run_id = f"run_conc_{idx % 4}"
            exec_key = make_execution_key(run_id, idx + 1, f"tc_{idx}")
            await store.save_snapshot(
                RunSnapshot(
                    run_id=run_id,
                    root_agent="AgentA",
                    active_agent="AgentA",
                    messages=[Message(role="user", content=f"msg-{idx}")],
                    turn_count=idx + 1,
                    status="running",
                )
            )
            await store.record_tool_pending(
                ToolExecutionRecord(
                    execution_key=exec_key,
                    run_id=run_id,
                    turn_index=idx + 1,
                    tool_call_id=f"tc_{idx}",
                    tool_name="fast_tool",
                    args_json=json.dumps({"idx": idx}),
                    idempotency="idempotent",
                    state="PENDING",
                )
            )
            await store.update_tool_state(exec_key, "SUCCEEDED", result_text=f"res-{idx}")
            loaded_rec = await store.load_tool_record(exec_key)
            assert loaded_rec is not None
            assert loaded_rec.state == "SUCCEEDED"

        async def _heartbeat(done_event: asyncio.Event) -> None:
            nonlocal heartbeat_ticks
            while not done_event.is_set():
                heartbeat_ticks += 1
                await asyncio.sleep(0.001)

        done_event = asyncio.Event()
        hb_task = asyncio.create_task(_heartbeat(done_event))
        try:
            await asyncio.gather(*(_worker(i) for i in range(worker_count)))
        finally:
            done_event.set()
            await hb_task

        assert heartbeat_ticks >= 1
        total_records = 0
        for bucket in range(4):
            recs = await store.list_run_tool_records(f"run_conc_{bucket}")
            total_records += len(recs)
        assert total_records == worker_count

        # 验证 aclose() 幂等，且关闭后一切读写操作立即抛出 SessionStoreError
        await store.aclose()
        await store.aclose()
        assert store.is_closed is True

        with pytest.raises(SessionStoreError, match="already closed"):
            await store.load_latest_snapshot("run_conc_0")
        with pytest.raises(SessionStoreError, match="already closed"):
            await store.save_snapshot(
                RunSnapshot(run_id="x", root_agent="A", active_agent="A", messages=[])
            )

        # Windows 文件句柄卫生校验：关闭后必须可立即干净删除 .db 及可能残留的 -wal / -shm 文件
        for suffix in ("", "-wal", "-shm"):
            candidate = Path(f"{db_path}{suffix}")
            if candidate.exists():
                candidate.unlink()
        assert not db_path.exists()

    resource_warnings = [w for w in caught_warnings if issubclass(w.category, ResourceWarning)]
    assert resource_warnings == []


# ---------------------------------------------------------------------------
# AC2：步级双检查点落盘、即时工具级 WAL（含 BLOCKED / Offload）与同轮崩溃现场
# ---------------------------------------------------------------------------


async def test_ac2_double_checkpoints_blocked_and_offload_wal(tmp_path: Path) -> None:
    """验收 AC2：验证 Pre-tool / Post-turn / Terminal 检查点序列、BLOCKED/FAILED/SUCCEEDED WAL 与 offload_ref_id 记录。"""
    db_path = tmp_path / "ac2_checkpoints.db"
    offload_dir = tmp_path / "offloads"
    offload_store = FileOffloadStore(offload_dir)
    offload_tools = create_offload_tools(offload_store)

    @function_tool(risk="read_only", idempotency="idempotent")
    def dump_big_log() -> str:
        """Produce oversized log text to trigger OffloadMiddleware."""
        return "\n".join(f"line_{i:03d}: verbose diagnostic payload value={i * 17}" for i in range(1, 100))

    @function_tool(risk="write_local", idempotency="non_idempotent")
    def blocked_tool(target: str) -> str:
        """Should be blocked by tool guardrail before execution.

        Args:
            target: Target name.
        """
        return f"SHOULD_NOT_RUN:{target}"

    @function_tool(risk="write_local", idempotency="idempotent")
    def failing_tool() -> str:
        """Raise a regular runtime exception so Runner records FAILED in WAL."""
        raise RuntimeError("boom_controlled_failure")

    @tool_input_guardrail(name="deny_blocked_tool")
    def _deny_guard(call: ToolCall, _spec: ToolSpec, _snap: RunSnapshot) -> GuardrailDecision:
        if call.name == "blocked_tool":
            return GuardrailDecision(tripwire=True, reason="forbidden target")
        return GuardrailDecision(tripwire=False)

    def _script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks(
                [
                    ("tc_big", "dump_big_log", {}, {"google": {"thought_signature": "sig-turn1"}}),
                    ("tc_blk", "blocked_tool", {"target": "prod"}, None),
                    ("tc_err", "failing_tool", {}, None),
                ],
                reasoning_delta="Inspecting logs and testing guardrails.",
            )
        return _text_chunks("Turn 2 finished cleanly.")

    agent = Agent(
        name="AuditAgent",
        instructions="Run diagnostic tools.",
        model="gpt-4o-mini",
        tools=[dump_big_log, blocked_tool, failing_tool, *offload_tools],
        tool_guardrails=[_deny_guard],
    )

    run_id = "run_ac2_full"
    async with SqliteSessionStore(db_path) as store:
        runner = Runner(
            _ScriptedProvider(_script),
            middlewares=[OffloadMiddleware(offload_store)],
            session_store=store,
        )
        final_snap = await runner.run(
            agent,
            "Run full tool diagnostics.",
            run_id=run_id,
            config=RunConfig(offload_token_threshold=80),
        )
        assert final_snap.status == "completed"

        # 核验检查点序列：Initial(turn=0) -> Pre-tool(turn=1) -> Post-turn(turn=1) -> Terminal(turn=2, completed)
        snapshots = await store.list_snapshots(run_id)
        assert len(snapshots) >= 4
        assert snapshots[0].turn_count == 0 and snapshots[0].status == "running"

        pre_tool_snap = snapshots[1]
        assert pre_tool_snap.turn_count == 1
        assert pre_tool_snap.status == "running"
        assert pre_tool_snap.messages[-1].role == "assistant"
        assert len(pre_tool_snap.messages[-1].tool_calls) == 3
        assert pre_tool_snap.messages[-1].tool_calls[0].extra_content == {
            "google": {"thought_signature": "sig-turn1"}
        }
        assert (
            pre_tool_snap.messages[-1].metadata.get("reasoning_content")
            == "Inspecting logs and testing guardrails."
        )

        post_turn_snap = snapshots[2]
        assert post_turn_snap.turn_count == 1
        assert post_turn_snap.status == "running"
        assert sum(1 for m in post_turn_snap.messages if m.role == "tool") == 3

        assert snapshots[-1].status == "completed"
        assert snapshots[-1].turn_count == 2

        # 核验三条工具 WAL 状态及 offload_ref_id 精确同步
        rec_big = await store.load_tool_record(make_execution_key(run_id, 1, "tc_big"))
        rec_blk = await store.load_tool_record(make_execution_key(run_id, 1, "tc_blk"))
        rec_err = await store.load_tool_record(make_execution_key(run_id, 1, "tc_err"))

        assert rec_big is not None
        assert rec_big.state == "SUCCEEDED"
        assert rec_big.offload_ref_id is not None and rec_big.offload_ref_id.startswith("off_")
        assert rec_big.result_text is not None and rec_big.offload_ref_id in rec_big.result_text

        assert rec_blk is not None
        assert rec_blk.state == "BLOCKED"
        assert rec_blk.result_text is not None and "forbidden target" in rec_blk.result_text

        assert rec_err is not None
        assert rec_err.state == "FAILED"
        assert rec_err.result_text is not None and "boom_controlled_failure" in rec_err.result_text


async def test_ac2_turn2_crash_preserves_pretool_snapshot_and_immediate_wal(tmp_path: Path) -> None:
    """验收 AC2：Turn 2 串行 [c1(non_idempotent), c2(non_idempotent)] 在 c2 中途崩溃时，保留 Pre-tool(running) 与 c1=SUCCEEDED / c2=PENDING。"""
    db_path = tmp_path / "ac2_turn2_crash.db"
    c1_calls = 0
    c2_calls = 0

    @function_tool(risk="read_only", idempotency="idempotent")
    def step0_lookup() -> str:
        """Turn 1 read-only lookup."""
        return "lookup_ok"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def c1_charge(order: str) -> str:
        """First non-idempotent action in Turn 2.

        Args:
            order: Order ID.
        """
        nonlocal c1_calls
        c1_calls += 1
        return f"charged:{order}"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def c2_ship(order: str) -> str:
        """Second non-idempotent action in Turn 2 that crashes mid-execution.

        Args:
            order: Order ID.
        """
        nonlocal c2_calls
        c2_calls += 1
        raise _SimulatedCrash("SIGKILL during c2_ship")

    def _script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks([("tc_t1", "step0_lookup", {}, None)])
        return _tool_chunks(
            [
                ("tc_c1", "c1_charge", {"order": "ORD-9"}, {"sig": "turn2-c1"}),
                ("tc_c2", "c2_ship", {"order": "ORD-9"}, {"sig": "turn2-c2"}),
            ],
            reasoning_delta="Executing charge then shipment in Turn 2.",
        )

    agent = Agent(
        name="OrderAgent",
        instructions="Process order.",
        model="gpt-4o-mini",
        tools=[step0_lookup, c1_charge, c2_ship],
    )
    run_id = "run_ac2_turn2_crash"

    async with SqliteSessionStore(db_path) as store:
        runner = Runner(_ScriptedProvider(_script), session_store=store)
        with pytest.raises(_SimulatedCrash, match="SIGKILL during c2_ship"):
            await runner.run(agent, "Process ORD-9", run_id=run_id)

        assert c1_calls == 1
        assert c2_calls == 1

        # 最新快照必须是 Turn 2 的 Pre-tool Checkpoint，且 status 保持 running 未被误覆写为 failed
        latest = await store.load_latest_snapshot(run_id)
        assert latest is not None
        assert latest.turn_count == 2
        assert latest.status == "running"
        assert latest.termination_reason == ""
        assert latest.messages[-1].role == "assistant"
        assert [tc.id for tc in latest.messages[-1].tool_calls] == ["tc_c1", "tc_c2"]
        assert latest.messages[-1].tool_calls[0].extra_content == {"sig": "turn2-c1"}
        assert (
            latest.messages[-1].metadata.get("reasoning_content")
            == "Executing charge then shipment in Turn 2."
        )

        # Turn 2 WAL 账本中 c1 已即时提交 SUCCEEDED，c2 停留在 PENDING
        rec_c1 = await store.load_tool_record(make_execution_key(run_id, 2, "tc_c1"))
        rec_c2 = await store.load_tool_record(make_execution_key(run_id, 2, "tc_c2"))
        assert rec_c1 is not None and rec_c1.state == "SUCCEEDED" and rec_c1.result_text == "charged:ORD-9"
        assert rec_c2 is not None and rec_c2.state == "PENDING" and rec_c2.result_text is None


# ---------------------------------------------------------------------------
# AC3：Runner.resume() 崩溃恢复双策略（pause / inspect）、幂等补跑、非幂等防重放、后续延后与 Handoff 反查
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("decision", ["provide_result", "reject", "approve"])
async def test_ac3_pause_policy_replays_c1_and_resolves_c2_all_decisions(
    tmp_path: Path,
    decision: str,
) -> None:
    """验收 AC3：跨进程重启以 pause 策略恢复，验证 c1 绝不重跑、c2 置 UNCERTAIN 并分别经 provide_result/reject/approve 结清。"""
    db_path = tmp_path / f"ac3_pause_{decision}.db"
    c1_calls = 0
    c2_calls = 0

    @function_tool(risk="read_only", idempotency="idempotent")
    def t1_init() -> str:
        """Turn 1 setup tool."""
        return "init_ready"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def c1_reserve(item: str) -> str:
        """First non-idempotent tool in Turn 2 (succeeds before crash).

        Args:
            item: SKU identifier.
        """
        nonlocal c1_calls
        c1_calls += 1
        return f"reserved:{item}"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def c2_capture(item: str) -> str:
        """Second non-idempotent tool in Turn 2 (crashes on first invocation).

        Args:
            item: SKU identifier.
        """
        nonlocal c2_calls
        c2_calls += 1
        if c2_calls == 1:
            raise _SimulatedCrash("Crash right after PENDING WAL write")
        return f"captured_rerun:{item}"

    agent = Agent(
        name="CheckoutAgent",
        instructions="Reserve and capture payment.",
        model="gpt-4o-mini",
        tools=[t1_init, c1_reserve, c2_capture],
    )
    run_id = f"run_ac3_pause_{decision}"

    # 进程 1：Turn 1 完成 -> Turn 2 执行 c1 成功、c2 崩溃
    def _proc1_script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks([("tc_t1", "t1_init", {}, None)])
        return _tool_chunks(
            [
                ("tc_c1", "c1_reserve", {"item": "SKU-7"}, None),
                ("tc_c2", "c2_capture", {"item": "SKU-7"}, None),
            ]
        )

    async with SqliteSessionStore(db_path) as store_proc1:
        runner_proc1 = Runner(_ScriptedProvider(_proc1_script), session_store=store_proc1)
        with pytest.raises(_SimulatedCrash):
            await runner_proc1.run(agent, "Buy SKU-7", run_id=run_id)

    assert c1_calls == 1
    assert c2_calls == 1

    # 进程 2：全新 SqliteSessionStore + 全新 Runner，按 pause 策略恢复
    tracer_proc2 = JsonlTracer()
    provider_proc2 = _ScriptedProvider(
        lambda _i, _m, _t: _text_chunks(f"Completed after {decision} resolution.")
    )
    c2_key = make_execution_key(run_id, 2, "tc_c2")

    async with SqliteSessionStore(db_path) as store_proc2:
        runner_proc2 = Runner(provider_proc2, tracer=tracer_proc2, session_store=store_proc2)
        paused_snap = await runner_proc2.resume(
            agent,
            run_id,
            config=RunConfig(resume_uncertain_policy="pause"),
        )

        # c1 绝不重跑，c2 原子置 UNCERTAIN 并生成 uncertain_recovery 挂起项
        assert c1_calls == 1
        assert c2_calls == 1
        assert paused_snap.status == "paused"
        assert len(paused_snap.pending_approvals) == 1
        assert paused_snap.pending_approvals[0].execution_key == c2_key
        assert paused_snap.pending_approvals[0].kind == "uncertain_recovery"

        wal_after_pause = await store_proc2.load_tool_record(c2_key)
        assert wal_after_pause is not None and wal_after_pause.state == "UNCERTAIN"
        assert any(ev.event_type == "wal_tool_replayed" for ev in tracer_proc2.events)
        assert any(ev.event_type == "wal_tool_uncertain" for ev in tracer_proc2.events)

        # 构造对应裁决指令结清挂起项
        if decision == "provide_result":
            resolution = ApprovalResolution(
                execution_key=c2_key,
                decision="provide_result",
                result_text="Manual bank check: capture tx-555 already settled.",
            )
            expected_wal_state = "SUCCEEDED"
            expected_c2_calls = 1
        elif decision == "reject":
            resolution = ApprovalResolution(
                execution_key=c2_key,
                decision="reject",
                reason="Operator aborted duplicate capture.",
            )
            expected_wal_state = "BLOCKED"
            expected_c2_calls = 1
        else:
            resolution = ApprovalResolution(
                execution_key=c2_key,
                decision="approve",
                reason="Verified not captured yet; authorize re-execution.",
            )
            expected_wal_state = "SUCCEEDED"
            expected_c2_calls = 2

        completed_snap = await runner_proc2.resume(
            agent,
            run_id,
            resolutions=[resolution],
            config=RunConfig(resume_uncertain_policy="pause"),
        )
        assert completed_snap.status == "completed"
        assert c1_calls == 1
        assert c2_calls == expected_c2_calls

        wal_final = await store_proc2.load_tool_record(c2_key)
        assert wal_final is not None and wal_final.state == expected_wal_state


async def test_ac3_approve_replays_existing_wal_if_crashed_before_snapshot_save(tmp_path: Path) -> None:
    """验收 AC3 边界：若上次 approve 执行完毕写完 WAL 后在保存快照前崩溃，再次 approve 必须直接回放绝不二次执行。"""
    db_path = tmp_path / "ac3_approve_replay.db"
    exec_calls = 0

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def wire_transfer(amount: int) -> str:
        """Non-idempotent wire transfer.

        Args:
            amount: Amount in USD.
        """
        nonlocal exec_calls
        exec_calls += 1
        return f"wired:{amount}"

    agent = Agent(
        name="TreasuryAgent",
        instructions="Transfer funds.",
        model="gpt-4o-mini",
        tools=[wire_transfer],
    )
    run_id = "run_approve_replay"
    exec_key = make_execution_key(run_id, 1, "tc_wire")

    # 人工构造现场：快照仍停留在 paused，但 WAL 已经写入 SUCCEEDED（模拟写完 WAL 后落盘快照前崩溃）
    async with SqliteSessionStore(db_path) as store:
        await store.save_snapshot(
            RunSnapshot(
                run_id=run_id,
                root_agent="TreasuryAgent",
                active_agent="TreasuryAgent",
                messages=[
                    Message(role="user", content="Wire 1000"),
                    Message(
                        role="assistant",
                        content=None,
                        tool_calls=[
                            ToolCall(
                                id="tc_wire",
                                name="wire_transfer",
                                arguments_json='{"amount": 1000}',
                                arguments={"amount": 1000},
                            )
                        ],
                    ),
                ],
                turn_count=1,
                status="paused",
                pending_approvals=[
                    PendingApproval(
                        execution_key=exec_key,
                        tool_call_id="tc_wire",
                        tool_name="wire_transfer",
                        arguments_json='{"amount": 1000}',
                        kind="approval",
                        reason="Need sign-off",
                    )
                ],
            )
        )
        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=exec_key,
                run_id=run_id,
                turn_index=1,
                tool_call_id="tc_wire",
                tool_name="wire_transfer",
                args_json='{"amount": 1000}',
                idempotency="non_idempotent",
                state="SUCCEEDED",
                result_text="wired:1000_already_committed",
            )
        )

    async with SqliteSessionStore(db_path) as store_restarted:
        tracer = JsonlTracer()
        runner = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("Wire already completed.")),
            tracer=tracer,
            session_store=store_restarted,
        )
        done = await runner.resume(
            agent,
            run_id,
            resolutions=[ApprovalResolution(execution_key=exec_key, decision="approve")],
        )
        assert done.status == "completed"
        assert exec_calls == 0  # 严禁二次触发副作用
        assert any(
            m.role == "tool" and m.content == "wired:1000_already_committed" for m in done.messages
        )
        assert any(ev.event_type == "wal_tool_replayed" for ev in tracer.events)


async def test_ac3_inspect_policy_and_idempotent_pending_safe_rerun(tmp_path: Path) -> None:
    """验收 AC3：验证幂等 PENDING 工具安全补跑、已 SUCCEEDED 工具绝不重跑，以及 inspect 策略注入禁止盲目重放警告。"""
    db_path = tmp_path / "ac3_inspect_and_idem.db"
    done_read_calls = 0
    idem_pending_calls = 0
    non_idem_calls = 0

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_done() -> str:
        """Already succeeded read tool."""
        nonlocal done_read_calls
        done_read_calls += 1
        return "done_read_value"

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_retryable(key: str) -> str:
        """Idempotent read tool left PENDING when crash happened.

        Args:
            key: Lookup key.
        """
        nonlocal idem_pending_calls
        idem_pending_calls += 1
        return f"retried_value:{key}"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def post_payment(tx: str) -> str:
        """Non-idempotent tool left PENDING when crash happened.

        Args:
            tx: Transaction ID.
        """
        nonlocal non_idem_calls
        non_idem_calls += 1
        return f"posted:{tx}"

    agent = Agent(
        name="InspectAgent",
        instructions="Verify external state if UNCERTAIN.",
        model="gpt-4o-mini",
        tools=[read_done, read_retryable, post_payment],
    )
    run_id = "run_ac3_inspect_mix"

    # 精准构造崩溃落盘现场：Pre-tool snapshot(running) + [SUCCEEDED, idempotent PENDING, non_idempotent PENDING]
    async with SqliteSessionStore(db_path) as store_crash:
        await store_crash.save_snapshot(
            RunSnapshot(
                run_id=run_id,
                root_agent="InspectAgent",
                active_agent="InspectAgent",
                messages=[
                    Message(role="user", content="Run payment pipeline"),
                    Message(
                        role="assistant",
                        content=None,
                        tool_calls=[
                            ToolCall(id="tc_done", name="read_done", arguments_json="{}", arguments={}),
                            ToolCall(
                                id="tc_idem",
                                name="read_retryable",
                                arguments_json='{"key": "acct-7"}',
                                arguments={"key": "acct-7"},
                            ),
                            ToolCall(
                                id="tc_pay",
                                name="post_payment",
                                arguments_json='{"tx": "tx-7"}',
                                arguments={"tx": "tx-7"},
                            ),
                        ],
                    ),
                ],
                turn_count=1,
                status="running",
            )
        )
        await store_crash.record_tool_pending(
            ToolExecutionRecord(
                execution_key=make_execution_key(run_id, 1, "tc_done"),
                run_id=run_id,
                turn_index=1,
                tool_call_id="tc_done",
                tool_name="read_done",
                args_json="{}",
                idempotency="idempotent",
                state="SUCCEEDED",
                result_text="persisted_done_read_value",
            )
        )
        await store_crash.record_tool_pending(
            ToolExecutionRecord(
                execution_key=make_execution_key(run_id, 1, "tc_idem"),
                run_id=run_id,
                turn_index=1,
                tool_call_id="tc_idem",
                tool_name="read_retryable",
                args_json='{"key": "acct-7"}',
                idempotency="idempotent",
                state="PENDING",
            )
        )
        await store_crash.record_tool_pending(
            ToolExecutionRecord(
                execution_key=make_execution_key(run_id, 1, "tc_pay"),
                run_id=run_id,
                turn_index=1,
                tool_call_id="tc_pay",
                tool_name="post_payment",
                args_json='{"tx": "tx-7"}',
                idempotency="non_idempotent",
                state="PENDING",
            )
        )

    # 重建全新 Store + Runner 以 inspect 策略恢复
    def _inspect_next_turns(
        idx: int, msgs: list[Message], _tools: list[dict[str, Any]]
    ) -> list[ModelChunk]:
        if idx == 0:
            # 确认模型在进入本轮前收到了按 0..2 原序补齐的全部三条 tool 消息
            tool_msgs = [m for m in msgs if m.role == "tool"]
            assert [m.tool_call_id for m in tool_msgs] == ["tc_done", "tc_idem", "tc_pay"]
            assert tool_msgs[0].content == "persisted_done_read_value"
            assert tool_msgs[1].content == "retried_value:acct-7"
            assert "DO NOT blindly re-execute" in (tool_msgs[2].content or "")
            assert "UNCERTAIN" in (tool_msgs[2].content or "")
            return _tool_chunks([("tc_verify", "read_retryable", {"key": "verify-tx-7"}, None)])
        return _text_chunks("Verified tx-7 externally; no duplicate payment triggered.")

    async with SqliteSessionStore(db_path) as store_resume:
        tracer = JsonlTracer()
        runner = Runner(_ScriptedProvider(_inspect_next_turns), tracer=tracer, session_store=store_resume)
        final_snap = await runner.resume(
            agent,
            run_id,
            config=RunConfig(resume_uncertain_policy="inspect"),
        )
        assert final_snap.status == "completed"
        assert done_read_calls == 0  # 已 SUCCEEDED 绝不重跑
        assert idem_pending_calls == 2  # 1 次补跑 PENDING + 1 次下一轮只读查验
        assert non_idem_calls == 0  # 非幂等 PENDING 绝不重放

        rec_idem = await store_resume.load_tool_record(make_execution_key(run_id, 1, "tc_idem"))
        rec_pay = await store_resume.load_tool_record(make_execution_key(run_id, 1, "tc_pay"))
        assert rec_idem is not None and rec_idem.state == "SUCCEEDED"
        assert rec_pay is not None and rec_pay.state == "UNCERTAIN"
        assert rec_pay.result_text is not None and "DO NOT blindly re-execute" in rec_pay.result_text
        assert any(ev.event_type == "wal_tool_retried" for ev in tracer.events)


@pytest.mark.parametrize("policy", ["pause", "inspect"])
async def test_ac3_defer_after_uncertain_protects_unstarted_non_idempotent_tool(
    tmp_path: Path,
    policy: str,
) -> None:
    """验收 AC3：同轮存在前置 UNCERTAIN 非幂等工具时，后续尚未启动的非幂等工具必须安全延后而不错乱触发。"""
    db_path = tmp_path / f"ac3_defer_{policy}.db"
    c1_calls = 0
    c2_calls = 0
    c3_calls = 0

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def step1_reserve() -> str:
        """Step 1 succeeds."""
        nonlocal c1_calls
        c1_calls += 1
        return "step1_ok"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def step2_charge() -> str:
        """Step 2 crashes mid-execution."""
        nonlocal c2_calls
        c2_calls += 1
        if c2_calls == 1:
            raise _SimulatedCrash("Crash in step2_charge")
        return "step2_rerun_ok"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def step3_notify_customer() -> str:
        """Step 3 was never started before crash; must be deferred after UNCERTAIN step2."""
        nonlocal c3_calls
        c3_calls += 1
        return "step3_notified"

    agent = Agent(
        name="PipelineAgent",
        instructions="Run 3-step order pipeline.",
        model="gpt-4o-mini",
        tools=[step1_reserve, step2_charge, step3_notify_customer],
    )
    run_id = f"run_defer_{policy}"

    # 进程 1：step1 成功 -> step2 崩溃 -> step3 未启动（无 WAL）
    async with SqliteSessionStore(db_path) as store_1:
        runner_1 = Runner(
            _ScriptedProvider(
                lambda _i, _m, _t: _tool_chunks(
                    [
                        ("tc_1", "step1_reserve", {}, None),
                        ("tc_2", "step2_charge", {}, None),
                        ("tc_3", "step3_notify_customer", {}, None),
                    ]
                )
            ),
            session_store=store_1,
        )
        with pytest.raises(_SimulatedCrash):
            await runner_1.run(agent, "Execute 3-step pipeline", run_id=run_id)

    assert (c1_calls, c2_calls, c3_calls) == (1, 1, 0)

    # 进程 2：重启恢复并验证 step3 被安全延后
    async with SqliteSessionStore(db_path) as store_2:
        runner_2 = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("Pipeline safely reconciled.")),
            session_store=store_2,
        )
        resumed = await runner_2.resume(
            agent,
            run_id,
            config=RunConfig(resume_uncertain_policy=policy),  # type: ignore[arg-type]
        )

        assert c1_calls == 1
        assert c2_calls == 1
        assert c3_calls == 0  # 无论哪种策略，step3 绝不在前置状态不明时盲目执行

        if policy == "pause":
            assert resumed.status == "paused"
            assert [(p.tool_name, p.kind) for p in resumed.pending_approvals] == [
                ("step2_charge", "uncertain_recovery"),
                ("step3_notify_customer", "approval"),
            ]
            # 人工一次结清 step2(provide_result) + step3(approve)
            final_snap = await runner_2.resume(
                agent,
                run_id,
                resolutions=[
                    ApprovalResolution(
                        execution_key=make_execution_key(run_id, 1, "tc_2"),
                        decision="provide_result",
                        result_text="step2 verified externally",
                    ),
                    ApprovalResolution(
                        execution_key=make_execution_key(run_id, 1, "tc_3"),
                        decision="approve",
                    ),
                ],
                config=RunConfig(resume_uncertain_policy="pause"),
            )
            assert final_snap.status == "completed"
            assert (c1_calls, c2_calls, c3_calls) == (1, 1, 1)
        else:
            assert resumed.status == "completed"
            deferred_msgs = [
                m
                for m in resumed.messages
                if m.role == "tool"
                and m.tool_call_id == "tc_3"
                and "WAL RECOVERY DEFERRED" in (m.content or "")
            ]
            assert len(deferred_msgs) == 1


async def test_ac3_handoff_crash_resolves_active_agent_via_graph_and_registry(tmp_path: Path) -> None:
    """验收 AC3：Handoff 后崩溃可通过 handoffs 图 BFS 或 agent_registry 精准反查回 active_agent（含 resume_streamed）。"""
    db_path = tmp_path / "ac3_handoff_crash.db"
    spec_read_calls = 0
    spec_write_calls = 0

    @function_tool(risk="read_only", idempotency="idempotent")
    def spec_read() -> str:
        """Specialist read tool."""
        nonlocal spec_read_calls
        spec_read_calls += 1
        return "spec_read_ok"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def spec_write() -> str:
        """Specialist non-idempotent write tool that crashes on first run."""
        nonlocal spec_write_calls
        spec_write_calls += 1
        if spec_write_calls == 1:
            raise _SimulatedCrash("Crash inside Specialist tool")
        return "spec_write_ok"

    specialist = Agent(
        name="Specialist",
        instructions="Specialist handles escalated tasks.",
        model="gpt-4o-mini",
        tools=[spec_read, spec_write],
    )
    triage = Agent(
        name="Triage",
        instructions="Route to Specialist.",
        model="gpt-4o-mini",
        handoffs=[specialist],
    )
    # 故意构造一个不连向 Specialist 的孤立根 Agent，用于验证 agent_registry 反查路径
    detached_root = Agent(name="DetachedRoot", instructions="No handoffs.", model="gpt-4o-mini")

    def _crash_script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks([("tc_ho", "transfer_to_specialist", {}, None)])
        return _tool_chunks(
            [
                ("tc_sr", "spec_read", {}, None),
                ("tc_sw", "spec_write", {}, None),
            ]
        )

    # 场景 A：通过 handoffs 图 BFS 反查 Specialist
    run_id_graph = "run_ho_graph"
    async with SqliteSessionStore(db_path) as store_a1:
        runner_a1 = Runner(_ScriptedProvider(_crash_script), session_store=store_a1)
        with pytest.raises(_SimulatedCrash):
            await runner_a1.run(triage, "Escalate to specialist", run_id=run_id_graph)

    async with SqliteSessionStore(db_path) as store_a2:
        runner_a2 = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("Specialist finished via BFS.")),
            session_store=store_a2,
        )
        res_a = await runner_a2.resume(
            triage,
            run_id_graph,
            config=RunConfig(resume_uncertain_policy="inspect"),
        )
        assert res_a.status == "completed"
        assert res_a.active_agent == "Specialist"
        assert res_a.handoff_count == 1
        assert spec_read_calls == 1
        assert spec_write_calls == 1

    # 场景 B：通过 agent_registry 反查 Specialist，并用 resume_streamed 验证流式崩溃续跑
    spec_read_calls = 0
    spec_write_calls = 0
    run_id_reg = "run_ho_registry"
    async with SqliteSessionStore(db_path) as store_b1:
        runner_b1 = Runner(_ScriptedProvider(_crash_script), session_store=store_b1)
        with pytest.raises(_SimulatedCrash):
            await runner_b1.run(triage, "Escalate again", run_id=run_id_reg)

    async with SqliteSessionStore(db_path) as store_b2:
        runner_b2 = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("Specialist finished via registry.")),
            session_store=store_b2,
        )
        stream_result = await runner_b2.resume_streamed(
            detached_root,
            run_id_reg,
            config=RunConfig(resume_uncertain_policy="inspect"),
            agent_registry={"Specialist": specialist},
        )
        events = [ev async for ev in stream_result.stream_events()]
        assert stream_result.snapshot.status == "completed"
        assert stream_result.snapshot.active_agent == "Specialist"
        assert any(ev.kind == "run_end" for ev in events)
        assert spec_read_calls == 1
        assert spec_write_calls == 1


# ---------------------------------------------------------------------------
# AC4：正常多轮续聊（Branch A）+ HITL paused 持久化部分分步裁决（Branch B）+ Fail-Fast
# ---------------------------------------------------------------------------


async def test_ac4_branch_a_multiturn_continuation_preserves_state_across_restart(
    tmp_path: Path,
) -> None:
    """验收 AC4：已 completed 会话重启全新 Runner 后多轮续聊，延续 run_id、历史、累计 Token、last_compact_turn 与 working_state。"""
    db_path = tmp_path / "ac4_branch_a.db"
    guardrail_seen_inputs: list[str] = []

    @input_guardrail(name="record_followup_input", mode="blocking")
    def _record_input_guard(text: str, _snap: RunSnapshot) -> GuardrailDecision:
        guardrail_seen_inputs.append(text)
        return GuardrailDecision(tripwire=False)

    @function_tool(risk="write_local", idempotency="idempotent")
    def save_anchor(ctx: TurnContext, note: str) -> str:
        """Persist task progress in working_state and mark compaction turn.

        Args:
            note: Progress anchor note.
        """
        ctx.snapshot.working_state["note"] = note
        ctx.last_compact_turn = 1
        return f"saved:{note}"

    agent = Agent(
        name="ContinuityAgent",
        instructions="Maintain thread state across sessions.",
        model="gpt-4o-mini",
        tools=[save_anchor],
        input_guardrails=[_record_input_guard],
    )
    run_id = "run_ac4_thread"

    # 进程 1：首轮调用工具写入 working_state 与 last_compact_turn，次轮完成
    def _proc1_script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
        if idx == 0:
            return _tool_chunks(
                [("tc_anchor", "save_anchor", {"note": "phase-1-done"}, None)],
                prompt_tokens=150,
                completion_tokens=20,
            )
        return _text_chunks("Initial task complete.", prompt_tokens=180, completion_tokens=30)

    async with SqliteSessionStore(db_path) as store_1:
        runner_1 = Runner(_ScriptedProvider(_proc1_script), session_store=store_1)
        snap1 = await runner_1.run(agent, "Start phase 1", run_id=run_id)
        assert snap1.status == "completed"
        assert snap1.turn_count == 2
        assert snap1.last_compact_turn == 1
        assert snap1.working_state == {"note": "phase-1-done"}
        assert snap1.total_input_tokens == 330
        assert snap1.total_output_tokens == 50

    # 进程 2：全新 Store + 全新 Runner，续聊同一 run_id
    provider_2 = _ScriptedProvider(
        lambda _i, _m, _t: _text_chunks(
            "Follow-up answered with full memory.",
            prompt_tokens=220,
            completion_tokens=40,
        )
    )
    async with SqliteSessionStore(db_path) as store_2:
        runner_2 = Runner(provider_2, session_store=store_2)
        snap2 = await runner_2.resume(agent, run_id, user_input="What was my phase 1 note?")

        assert snap2.run_id == run_id
        assert snap2.status == "completed"
        assert snap2.turn_count == 3
        assert snap2.last_compact_turn == 1
        assert snap2.working_state == {"note": "phase-1-done"}
        assert snap2.total_input_tokens == 550
        assert snap2.total_output_tokens == 90
        assert guardrail_seen_inputs == ["Start phase 1", "What was my phase 1 note?"]

        # 确认持久化到 SQLite 的最新快照已包含续聊结果
        persisted_latest = await store_2.load_latest_snapshot(run_id)
        assert persisted_latest is not None
        assert persisted_latest.turn_count == 3
        assert persisted_latest.messages[-1].content == "Follow-up answered with full memory."
        assert any(m.role == "user" and m.content == "Start phase 1" for m in persisted_latest.messages)


async def test_ac4_branch_b_hitl_partial_resolutions_across_two_resumes(tmp_path: Path) -> None:
    """验收 AC4：多挂起项分步部分裁决持久化，跨两次重启 Runner.resume() 同步更新 WAL 并最终结清。"""
    db_path = tmp_path / "ac4_branch_b_partial.db"
    exec_log: list[str] = []

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def deploy_region(region: str) -> str:
        """Deploy service to a region (requires human approval).

        Args:
            region: Region name.
        """
        exec_log.append(region)
        return f"deployed:{region}"

    @tool_input_guardrail(name="require_deploy_approval")
    def _pause_deploy(call: ToolCall, _spec: ToolSpec, _snap: RunSnapshot) -> GuardrailDecision:
        if call.name == "deploy_region":
            return GuardrailDecision(
                tripwire=True,
                reason=f"Approval needed for {call.arguments.get('region')}",
                metadata={"action": "pause"},
            )
        return GuardrailDecision(tripwire=False)

    agent = Agent(
        name="ReleaseAgent",
        instructions="Deploy safely across regions.",
        model="gpt-4o-mini",
        tools=[deploy_region],
        tool_guardrails=[_pause_deploy],
    )
    run_id = "run_ac4_partial_hitl"
    key_us = make_execution_key(run_id, 1, "tc_us")
    key_eu = make_execution_key(run_id, 1, "tc_eu")

    # 进程 1：模型请求同时部署 us 与 eu -> 均触发 pause 并持久化 2 条挂起项
    async with SqliteSessionStore(db_path) as store_1:
        runner_1 = Runner(
            _ScriptedProvider(
                lambda _i, _m, _t: _tool_chunks(
                    [
                        ("tc_us", "deploy_region", {"region": "us-east"}, None),
                        ("tc_eu", "deploy_region", {"region": "eu-west"}, None),
                    ]
                )
            ),
            session_store=store_1,
        )
        paused_1 = await runner_1.run(agent, "Deploy to us-east and eu-west.", run_id=run_id)
        assert paused_1.status == "paused"
        assert [p.execution_key for p in paused_1.pending_approvals] == [key_us, key_eu]
        assert exec_log == []

    # 进程 2：仅批准 us-east（部分裁决）-> 持久化仍为 paused 且仅剩 eu-west，不调用模型
    model_called_in_partial = False

    def _fail_if_called(_i: int, _m: list[Message], _t: list[dict[str, Any]]) -> list[ModelChunk]:
        nonlocal model_called_in_partial
        model_called_in_partial = True
        return _text_chunks("should not be called")

    async with SqliteSessionStore(db_path) as store_2:
        runner_2 = Runner(_ScriptedProvider(_fail_if_called), session_store=store_2)
        paused_2 = await runner_2.resume(
            agent,
            run_id,
            resolutions=[ApprovalResolution(execution_key=key_us, decision="approve")],
        )
        assert model_called_in_partial is False
        assert paused_2.status == "paused"
        assert [p.execution_key for p in paused_2.pending_approvals] == [key_eu]
        assert exec_log == ["us-east"]

        wal_us = await store_2.load_tool_record(key_us)
        assert wal_us is not None and wal_us.state == "SUCCEEDED" and wal_us.result_text == "deployed:us-east"

    # 进程 3：拒绝 eu-west -> 全部结清，继续模型推理并完成
    async with SqliteSessionStore(db_path) as store_3:
        runner_3 = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("us-east deployed; eu-west skipped.")),
            session_store=store_3,
        )
        completed = await runner_3.resume(
            agent,
            run_id,
            resolutions=[
                ApprovalResolution(
                    execution_key=key_eu,
                    decision="reject",
                    reason="EU maintenance window active",
                )
            ],
        )
        assert completed.status == "completed"
        assert completed.pending_approvals == []
        assert exec_log == ["us-east"]  # eu-west 绝不执行

        wal_eu = await store_3.load_tool_record(key_eu)
        assert wal_eu is not None and wal_eu.state == "BLOCKED"
        assert wal_eu.result_text is not None and "EU maintenance window active" in wal_eu.result_text


async def test_ac4_resume_fail_fast_errors_without_dirty_writes(tmp_path: Path) -> None:
    """验收 AC4 边界：缺失 session_store、未知 run_id、终态或非法参数组合均 Fail-Fast 抛 UserError 且零脏写。"""
    agent = Agent(name="SimpleAgent", instructions="Hi.", model="gpt-4o-mini")
    dummy_runner = Runner(_ScriptedProvider(lambda _i, _m, _t: _text_chunks("ok")))

    # 未配置 session_store
    with pytest.raises(UserError, match="session_store"):
        await dummy_runner.resume(agent, "run_missing_store")

    db_path = tmp_path / "ac4_fail_fast.db"
    async with SqliteSessionStore(db_path) as store:
        runner = Runner(_ScriptedProvider(lambda _i, _m, _t: _text_chunks("ok")), session_store=store)

        # 未知 run_id
        with pytest.raises(UserError, match="No persisted snapshot"):
            await runner.resume(agent, "unknown_run_id")

        # 终态（tripped / cancelled / failed）不可恢复
        for status in ("tripped", "cancelled", "failed"):
            rid = f"run_term_{status}"
            await store.save_snapshot(
                RunSnapshot(
                    run_id=rid,
                    root_agent="SimpleAgent",
                    active_agent="SimpleAgent",
                    messages=[Message(role="user", content="hi")],
                    turn_count=1,
                    status=status,  # type: ignore[arg-type]
                )
            )
            with pytest.raises(UserError, match="Cannot resume snapshot"):
                await runner.resume(agent, rid)
            assert len(await store.list_snapshots(rid)) == 1

        # running 快照传入 user_input 或 resolutions 立即报错且不脏写
        await store.save_snapshot(
            RunSnapshot(
                run_id="run_running_err",
                root_agent="SimpleAgent",
                active_agent="SimpleAgent",
                messages=[Message(role="user", content="hi")],
                turn_count=1,
                status="running",
            )
        )
        with pytest.raises(UserError, match="recovering a crashed"):
            await runner.resume(agent, "run_running_err", user_input="invalid")
        with pytest.raises(UserError, match="recovering a crashed"):
            await runner.resume(
                agent,
                "run_running_err",
                resolutions=[ApprovalResolution(execution_key="k", decision="reject")],
            )
        assert len(await store.list_snapshots("run_running_err")) == 1

        # completed 快照缺 user_input 或传入 resolutions 立即报错
        await store.save_snapshot(
            RunSnapshot(
                run_id="run_completed_err",
                root_agent="SimpleAgent",
                active_agent="SimpleAgent",
                messages=[Message(role="user", content="hi"), Message(role="assistant", content="done")],
                turn_count=1,
                status="completed",
            )
        )
        with pytest.raises(UserError, match="user_input"):
            await runner.resume(agent, "run_completed_err", user_input="   ")
        with pytest.raises(UserError, match="resolutions"):
            await runner.resume(
                agent,
                "run_completed_err",
                user_input="next",
                resolutions=[ApprovalResolution(execution_key="k", decision="reject")],
            )
        assert len(await store.list_snapshots("run_completed_err")) == 1

        # 找不到 active_agent
        await store.save_snapshot(
            RunSnapshot(
                run_id="run_missing_agent",
                root_agent="SimpleAgent",
                active_agent="GhostAgent",
                messages=[Message(role="user", content="hi")],
                turn_count=1,
                status="running",
            )
        )
        with pytest.raises(UserError, match="GhostAgent"):
            await runner.resume(agent, "run_missing_agent")


# ---------------------------------------------------------------------------
# AC5：反循环论证 Prefix Match Ratio 专项反证、6 场景默认 Eval 套件与报告导出
# ---------------------------------------------------------------------------


async def test_ac5_anti_circular_prefix_match_ratio_detects_mutating_system_prompt() -> None:
    """验收 AC5 反循环论证专项：Mock 写死 prompt_cache_hit_tokens=99999，但每轮篡改 System Prompt 时前缀指标必须真实暴跌。"""
    forged_cache_hits = 99_999

    @function_tool(risk="read_only", idempotency="idempotent")
    def ping(step: int) -> str:
        """Simple echo tool.

        Args:
            step: Step index.
        """
        return f"pong-{step}"

    def _make_forged_provider() -> RecordingModelProvider:
        def _script(idx: int, _msgs: list[Message], _tools: list[dict[str, Any]]) -> list[ModelChunk]:
            if idx < 3:
                return _tool_chunks(
                    [(f"tc_{idx}", "ping", {"step": idx}, None)],
                    prompt_tokens=100_000,
                    completion_tokens=15,
                    cache_hit_tokens=forged_cache_hits,
                )
            return _text_chunks(
                "All pings done.",
                prompt_tokens=100_000,
                completion_tokens=15,
                cache_hit_tokens=forged_cache_hits,
            )

        return RecordingModelProvider(_ScriptedProvider(_script))

    # 对照组 A：静态不可变 System Prompt（真实前缀稳定）
    static_instructions = (
        "You are a deterministic system auditor. "
        "Follow strict compliance rules and never mutate your system prefix across turns. " * 4
    )
    recorder_static = _make_forged_provider()
    tracer_static = JsonlTracer()
    agent_static = Agent(
        name="StaticPromptAgent",
        instructions=static_instructions,
        model="gpt-4o-mini",
        tools=[ping],
    )
    snap_static = await Runner(recorder_static, tracer=tracer_static).run(
        agent_static,
        "Run 3 ping checks.",
    )
    assert snap_static.status == "completed"
    ratio_static, stable_static = compute_prefix_match_metrics(
        recorder_static.requests,
        agent_names=[ev.agent for ev in tracer_static.events if ev.event_type == "model_response"],
    )

    # 实验组 B：同样伪造 prompt_cache_hit_tokens=99999，但每轮在 System Prompt 头部注入动态时间戳/轮次
    mutation_counter = 0

    def _mutating_instructions(_ctx: TurnContext) -> str:
        nonlocal mutation_counter
        mutation_counter += 1
        return f"[TIMESTAMP=2026-12-20T10:00:0{mutation_counter}Z nonce={mutation_counter}] {static_instructions}"

    recorder_mutating = _make_forged_provider()
    tracer_mutating = JsonlTracer()
    agent_mutating = Agent(
        name="MutatingPromptAgent",
        instructions=_mutating_instructions,
        model="gpt-4o-mini",
        tools=[ping],
    )
    snap_mutating = await Runner(recorder_mutating, tracer=tracer_mutating).run(
        agent_mutating,
        "Run 3 ping checks.",
    )
    assert snap_mutating.status == "completed"
    ratio_mutating, stable_mutating = compute_prefix_match_metrics(
        recorder_mutating.requests,
        agent_names=[ev.agent for ev in tracer_mutating.events if ev.event_type == "model_response"],
    )

    # 即使实验组 B 的伪造 API 缓存命中率接近 100%，真实序列化前缀指标也必须立刻暴露破坏！
    assert recorder_mutating.api_cache_hit_rate is not None
    assert recorder_mutating.api_cache_hit_rate > 0.99
    assert stable_static is True
    assert stable_mutating is False
    assert ratio_static is not None and ratio_mutating is not None
    assert ratio_static > 0.7
    assert ratio_mutating < ratio_static - 0.3


async def test_ac5_eval_runner_default_6_suite_reports_and_error_isolation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验收 AC5：运行全部 6 个默认场景套件（100% PASS）、校验 JSON/Markdown 报告导出、单用例异常隔离与在线配置报错。"""
    suite = build_default_eval_suite()
    assert len(suite) == 6
    expected_names = {
        "structured_output_self_heal",
        "multi_agent_handoff",
        "parallel_input_guardrail_cutoff",
        "offload_token_savings",
        "cache_aware_compaction_prefix",
        "wal_crash_recovery_non_idempotent",
    }
    assert {case.name for case in suite} == expected_names

    # 1. 在严格监控 ResourceWarning 下运行全部 6 个默认离线场景
    with warnings.catch_warnings(record=True) as caught_warnings:
        warnings.simplefilter("always", ResourceWarning)
        report = await EvalRunner(mode="offline", model="gpt-4o-mini").run_suite(suite)

    resource_warnings = [w for w in caught_warnings if issubclass(w.category, ResourceWarning)]
    assert resource_warnings == []

    assert report.mode == "offline"
    assert report.summary.total_cases == 6
    assert report.summary.passed_cases == 6
    assert report.summary.task_success_rate == 1.0
    assert report.summary.guardrail_interception_rate == 1.0
    assert report.summary.avg_prefix_match_ratio is not None and report.summary.avg_prefix_match_ratio > 0.5
    assert (
        report.summary.offload_token_savings_ratio is not None
        and report.summary.offload_token_savings_ratio > 0.5
    )
    assert report.summary.wal_recovery_accuracy == 1.0
    # 离线模式绝不写入 api_cache_hit_rate
    assert all(r.api_cache_hit_rate is None for r in report.results)
    assert all(r.passed for r in report.results)

    # 2. 验证 JSON 与 Markdown 报告导出及内容完整性
    json_path = export_report_json(report, tmp_path / "reports" / "eval_report.json")
    md_path = export_report_markdown(report, tmp_path / "reports" / "eval_report.md")
    assert json_path.exists() and md_path.exists()

    parsed_json = json.loads(json_path.read_text(encoding="utf-8"))
    assert parsed_json["mode"] == "offline"
    assert parsed_json["summary"]["passed_cases"] == 6
    assert len(parsed_json["results"]) == 6

    md_text = md_path.read_text(encoding="utf-8")
    assert "## Summary Metrics" in md_text
    assert "## Per-Case Results" in md_text
    assert "Task Success Rate" in md_text
    assert "WAL Recovery Accuracy" in md_text
    for name in expected_names:
        assert f"`{name}`" in md_text
    assert "**PASS**" in md_text

    # 3. 验证单用例异常隔离（普通异常记 FAIL 不中断其余用例；CancelledError 原样向上传播）
    async def _exploding_case(_m: Any, _p: Any, _model: str) -> EvalCaseResult:
        raise RuntimeError("injected case failure")

    async def _passing_case(_m: Any, _p: Any, _model: str) -> EvalCaseResult:
        return EvalCaseResult(
            name="survivor_case",
            category="handoff",
            passed=True,
            duration_ms=1.0,
            details="ok",
        )

    async def _cancelling_case(_m: Any, _p: Any, _model: str) -> EvalCaseResult:
        raise asyncio.CancelledError

    iso_report = await EvalRunner(mode="offline").run_suite(
        [
            EvalCase("bad_case", "guardrail", "explodes", _exploding_case),
            EvalCase("survivor_case", "handoff", "passes", _passing_case),
        ]
    )
    assert iso_report.summary.total_cases == 2
    assert iso_report.summary.passed_cases == 1
    assert iso_report.results[0].passed is False
    assert "RuntimeError: injected case failure" in iso_report.results[0].details
    assert iso_report.results[1].passed is True

    with pytest.raises(asyncio.CancelledError):
        await EvalRunner(mode="offline").run_suite(
            [EvalCase("cancel_case", "handoff", "cancels", _cancelling_case)]
        )

    # 4. 验证在线模式缺失环境变量与缺失 Provider 均抛清晰 UserError
    monkeypatch.delenv("OPENAI_BASE_URL", raising=False)
    monkeypatch.delenv("OPENAI_API_KEY", raising=False)
    with pytest.raises(UserError, match="OPENAI_BASE_URL"):
        create_online_provider_from_env()
    with pytest.raises(UserError, match="online_provider"):
        EvalRunner(mode="online")


def test_ac1_sqlite_direct_wal_file_cleanup_sanity(tmp_path: Path) -> None:
    """补充冒烟验证：确保测试环境中标准库 sqlite3 版本正常支持 WAL 模式与外键约束。"""
    db_path = tmp_path / "sanity.db"
    conn = sqlite3.connect(str(db_path))
    try:
        mode = conn.execute("PRAGMA journal_mode=WAL;").fetchone()[0]
        assert str(mode).lower() == "wal"
    finally:
        conn.close()
    for suffix in ("", "-wal", "-shm"):
        p = Path(f"{db_path}{suffix}")
        if p.exists():
            p.unlink()
    assert not db_path.exists()


async def test_edge_cancellation_persists_cancelled_and_never_masks_error(tmp_path: Path) -> None:
    """边界验证：任务在工具执行中被取消时原样传播 CancelledError，且通过 asyncio.shield 尽力落盘 cancelled 终态。"""
    db_path = tmp_path / "edge_cancel.db"
    started = asyncio.Event()

    @function_tool(risk="read_only", idempotency="idempotent")
    async def slow_tool() -> str:
        """Wait until cancelled."""
        started.set()
        await asyncio.sleep(10.0)
        return "never"

    agent = Agent(name="CancelAgent", instructions="Run slow tool.", model="gpt-4o-mini", tools=[slow_tool])
    run_id = "run_edge_cancel"

    async with SqliteSessionStore(db_path) as store:
        runner = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _tool_chunks([("tc_slow", "slow_tool", {}, None)])),
            session_store=store,
        )
        task = asyncio.create_task(runner.run(agent, "Start slow work", run_id=run_id))
        await started.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task

        latest = await store.load_latest_snapshot(run_id)
        assert latest is not None
        assert latest.status == "cancelled"
        assert latest.termination_reason == "cancelled_by_task"


async def test_edge_crash_midstream_no_unpaired_turn_and_partial_messages_idempotency(
    tmp_path: Path,
) -> None:
    """边界验证：流中崩溃（无未配对 assistant）可直接续跑；已有部分配对 tool 消息 + UNCERTAIN WAL 绝不重复追加。"""
    db_path = tmp_path / "edge_midstream_and_partial.db"

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_item() -> str:
        """Simple read tool."""
        return "item_val"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def write_item() -> str:
        """Non-idempotent write tool."""
        return "should_not_run"

    agent = Agent(name="EdgeAgent", instructions="Handle items.", model="gpt-4o-mini", tools=[read_item, write_item])

    # 1. 首轮流中崩溃（最新快照仅有初始 user 消息，无未配对 assistant）
    run_mid = "run_edge_midstream"
    async with SqliteSessionStore(db_path) as store:
        await store.save_snapshot(
            RunSnapshot(
                run_id=run_mid,
                root_agent="EdgeAgent",
                active_agent="EdgeAgent",
                messages=[Message(role="user", content="hello before crash")],
                turn_count=0,
                status="running",
            )
        )
        runner = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("Recovered from midstream crash.")),
            session_store=store,
        )
        snap = await runner.resume(agent, run_mid)
        assert snap.status == "completed"
        assert snap.messages[-1].content == "Recovered from midstream crash."

    # 2. 快照尾部已有 tc_1 的 role="tool" 回复 + tc_2 在 WAL 已置 UNCERTAIN（模拟二次重启幂等性）
    run_partial = "run_edge_partial_msgs"
    async with SqliteSessionStore(db_path) as store:
        await store.save_snapshot(
            RunSnapshot(
                run_id=run_partial,
                root_agent="EdgeAgent",
                active_agent="EdgeAgent",
                messages=[
                    Message(role="user", content="read and write"),
                    Message(
                        role="assistant",
                        content=None,
                        tool_calls=[
                            ToolCall(id="tc_1", name="read_item", arguments_json="{}", arguments={}),
                            ToolCall(id="tc_2", name="write_item", arguments_json="{}", arguments={}),
                        ],
                    ),
                    Message(role="tool", name="read_item", tool_call_id="tc_1", content="already_paired"),
                ],
                turn_count=1,
                status="running",
            )
        )
        await store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=make_execution_key(run_partial, 1, "tc_2"),
                run_id=run_partial,
                turn_index=1,
                tool_call_id="tc_2",
                tool_name="write_item",
                args_json="{}",
                idempotency="non_idempotent",
                state="UNCERTAIN",
            )
        )
        runner = Runner(
            _ScriptedProvider(lambda _i, _m, _t: _text_chunks("Completed with zero duplicate tool msgs.")),
            session_store=store,
        )
        snap2 = await runner.resume(agent, run_partial, config=RunConfig(resume_uncertain_policy="inspect"))
        assert snap2.status == "completed"
        tc1_msgs = [m for m in snap2.messages if m.role == "tool" and m.tool_call_id == "tc_1"]
        tc2_msgs = [m for m in snap2.messages if m.role == "tool" and m.tool_call_id == "tc_2"]
        assert len(tc1_msgs) == 1
        assert len(tc2_msgs) == 1
        assert "DO NOT blindly re-execute" in (tc2_msgs[0].content or "")


def test_edge_cyclic_handoff_graph_and_cross_agent_prefix_grouping() -> None:
    """边界验证：循环 Handoff 图（A <-> B）反查防死循环；跨 Agent Handoff 请求对不误伤前缀稳定率。"""
    agent_a = Agent(name="AgentA", instructions="A", model="gpt-4o-mini")
    agent_b = Agent(name="AgentB", instructions="B", model="gpt-4o-mini")
    agent_a.handoffs.append(agent_b)
    agent_b.handoffs.append(agent_a)

    assert resolve_active_agent(agent_a, "AgentB") is agent_b
    assert resolve_active_agent(agent_a, "NonExistent") is None

    # 构造 Triage -> Specialist(turn 1) -> Specialist(turn 2) 请求序列，验证跨 Agent 切换不被错误计入同组
    from src.evals.types import RecordedModelRequest

    reqs = [
        RecordedModelRequest(
            call_index=0,
            model="gpt-4o-mini",
            system_content="Triage prompt",
            canonical_prompt="MSG:triage_system\nMSG:user1",
            prompt_chars=27,
        ),
        RecordedModelRequest(
            call_index=1,
            model="gpt-4o-mini",
            system_content="Specialist prompt",
            canonical_prompt="MSG:specialist_system\nMSG:user1\nMSG:ho",
            prompt_chars=38,
        ),
        RecordedModelRequest(
            call_index=2,
            model="gpt-4o-mini",
            system_content="Specialist prompt",
            canonical_prompt="MSG:specialist_system\nMSG:user1\nMSG:ho\nMSG:tool1",
            prompt_chars=48,
        ),
    ]
    ratio, stable = compute_prefix_match_metrics(reqs, agent_names=["Triage", "Specialist", "Specialist"])
    assert stable is True
    assert ratio == round(38 / 48, 4)

