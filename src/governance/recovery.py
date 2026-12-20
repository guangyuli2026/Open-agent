"""WAL 崩溃中段恢复纯逻辑规划器与无副作用辅助函数模块。

架构位置与上下游关系：
  - 位于 `src/governance/` 治理层，仅依赖 `src/core/types.py` 与 `src/core/handoffs.py`，
    不耦合具体存储实现（如 `SqliteSessionStore`），也不反向依赖 `src/core/runner.py`。
  - 供 `Runner` 在双检查点写入、Branch B 审批恢复与 Branch C 崩溃中段续跑时统一生成确定性
    `execution_key`、反查 `active_agent`、检测尾部未配对工具调用，并基于当轮 WAL 账本产出
    无副作用的 `TurnRecoveryPlan`。

核心不变量：
  1. 已终态必回放：WAL 状态为 `SUCCEEDED` / `FAILED` / `BLOCKED` 的工具严格归为 `replay_wal`，绝不重跑。
  2. 非幂等防重放：WAL 状态为 `PENDING` / `UNCERTAIN` 且 `idempotency=="non_idempotent"` 的工具严格按
     `RunConfig.resume_uncertain_policy` 归为 `uncertain_pause` 或 `uncertain_inspect`，绝不盲目重试。
  3. 副作用传播保护：当同轮存在任意前置非幂等 `UNCERTAIN` 工具时，本轮尚未启动的后续非幂等工具统一归为
     `defer_after_uncertain`，避免在前置副作用状态不明时继续制造后续不可逆副作用。
"""

from __future__ import annotations

import re
from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from src.core.handoffs import Handoff, resolve_handoffs
from src.core.types import (
    Agent,
    Message,
    RunConfig,
    RunSnapshot,
    ToolCall,
    ToolExecState,
    ToolExecutionRecord,
    ToolSpec,
)

# 匹配 OffloadMiddleware 标准摘要中的 ref_id 行
_OFFLOAD_SUMMARY_HEADER_MARKER: str = "[Offloaded large output from tool "
_OFFLOAD_SUMMARY_REF_RE: re.Pattern[str] = re.compile(
    r"(?m)^\s*ref_id:\s*([A-Za-z0-9][A-Za-z0-9_.-]{0,127})\b"
)
# 兜底匹配显式以 "off_" 开头的 ref_id（如经过输出护栏改写或测试直接传入紧凑文本）
_OFFLOAD_PREFIXED_REF_RE: re.Pattern[str] = re.compile(
    r"\bref_id:\s*(off_[A-Za-z0-9_.-]{1,124})\b"
)

# 单条崩溃恢复工具调用的确定性处置动作类别
ToolRecoveryKind = Literal[
    "already_in_messages",    # snapshot.messages 尾部已有配对 tool 消息，跳过防重复
    "replay_wal",             # WAL 状态为 SUCCEEDED / FAILED / BLOCKED -> 直接回放 result_text
    "rerun",                  # 安全补跑并更新 WAL（幂等工具，或无前置 UNCERTAIN 的未启动非幂等工具）
    "uncertain_pause",        # 非幂等 PENDING/UNCERTAIN 且 policy=="pause" -> 标 UNCERTAIN 并挂起
    "uncertain_inspect",      # 非幂等 PENDING/UNCERTAIN 且 policy=="inspect" -> 标 UNCERTAIN 并注入警告
    "defer_after_uncertain",  # 非幂等且无 WAL 记录，但同轮已有前置工具进入 UNCERTAIN -> 延后不盲目执行
    "handoff",                # 匹配当前 Agent 的 Handoff
    "unknown",                # 未注册工具
]


@dataclass(frozen=True)
class ToolRecoveryAction:
    """崩溃恢复对单条 `ToolCall` 的确定性处置动作。

    Attributes:
        index: 该调用在 `assistant_message.tool_calls` 中的原始顺序索引（`0..N-1`）。
        call: 待恢复的原始 `ToolCall`。
        kind: 规划器判定的确定性恢复动作类别。
        execution_key: 确定性 WAL 执行主键 `"{run_id}:{turn_index}:{tool_call_id}"`。
        spec: 匹配到的普通工具定义；非普通工具时为 `None`。
        handoff: 匹配到的 `Handoff` 定义；非 Handoff 时为 `None`。
        wal_state: 规划时读取到的既有 WAL 状态；无 WAL 记录时为 `None`。
        replay_text: `kind=="replay_wal"` 时用于直接回填的持久化输出文本。
        had_pending_record: 崩溃前该调用是否已在 WAL 中存在 `PENDING`/`UNCERTAIN` 记录。
    """

    index: int
    call: ToolCall
    kind: ToolRecoveryKind
    execution_key: str
    spec: ToolSpec | None = None
    handoff: Handoff | None = None
    wal_state: ToolExecState | None = None
    replay_text: str | None = None
    had_pending_record: bool = False


@dataclass(frozen=True)
class TurnRecoveryPlan:
    """单轮崩溃中段恢复的完整规划视图（无副作用构建）。

    Attributes:
        assistant_message: 尾部尚未配齐 `role="tool"` 回复的 `assistant(tool_calls)` 消息。
        actions: 按 `assistant_message.tool_calls` 原序排列的不可变恢复动作元组。
        has_uncertain_tools: 本轮是否存在至少一个进入 `UNCERTAIN` 的非幂等工具。
    """

    assistant_message: Message
    actions: tuple[ToolRecoveryAction, ...]
    has_uncertain_tools: bool


def make_execution_key(run_id: str, turn_index: int, tool_call_id: str) -> str:
    """生成确定性工具执行主键：`"{run_id}:{turn_index}:{tool_call_id}"`。

    Args:
        run_id: 当前运行的唯一标识。
        turn_index: 当前轮次编号（1-based）。
        tool_call_id: 模型分配的工具调用 ID。

    Returns:
        全系统统一的确定性 WAL 主键字符串。
    """
    return f"{run_id}:{turn_index}:{tool_call_id}"


def extract_offload_ref_id(output: str) -> str | None:
    """从工具输出文本中提取 `OffloadMiddleware` 写入的 `ref_id`（如 `"off_..."`）。

    Args:
        output: 经后置护栏与中间件处理后的最终工具输出文本。

    Returns:
        命中时返回提取到的 `ref_id` 字符串；未命中返回 `None`。
    """
    if not output:
        return None
    if _OFFLOAD_SUMMARY_HEADER_MARKER in output:
        match = _OFFLOAD_SUMMARY_REF_RE.search(output)
        if match is not None:
            return match.group(1)
    fallback = _OFFLOAD_PREFIXED_REF_RE.search(output)
    return fallback.group(1) if fallback is not None else None


def resolve_active_agent(
    root_agent: Agent,
    target_name: str,
    agent_registry: Mapping[str, Agent] | None = None,
) -> Agent | None:
    """优先查 `agent_registry`，未命中再从 `root_agent` 按 BFS 遍历 `handoffs` 图反查目标 `Agent`。

    使用对象 `id(agent)` 去重防环，同时兼容 `handoffs` 中直接挂载的裸 `Agent` 与 `Handoff.target_agent`。

    Args:
        root_agent: 根入口 `Agent`（或调用方直接传入的活跃 `Agent`）。
        target_name: 快照记录的 `snapshot.active_agent` 名称。
        agent_registry: 可选按名称索引的外部 `Agent` 注册表（优先匹配）。

    Returns:
        匹配到的 `Agent` 实例；均未命中时返回 `None`。
    """
    if agent_registry is not None and target_name in agent_registry:
        return agent_registry[target_name]

    queue: deque[Agent] = deque([root_agent])
    visited_ids: set[int] = {id(root_agent)}

    while queue:
        current = queue.popleft()
        if current.name == target_name:
            return current
        for entry in current.handoffs:
            neighbor = entry.target_agent if isinstance(entry, Handoff) else entry
            neighbor_id = id(neighbor)
            if neighbor_id not in visited_ids:
                visited_ids.add(neighbor_id)
                queue.append(neighbor)
    return None


def find_unpaired_assistant_turn(
    messages: Sequence[Message],
) -> tuple[Message, set[str]] | None:
    """检测消息尾部是否存在尚未配齐全部 `role="tool"` 响应的 `assistant(tool_calls)` 消息。

    Args:
        messages: 快照中持久化的会话消息序列。

    Returns:
        若尾部存在未配齐的 `assistant(tool_calls)`，返回 `(assistant_msg, already_paired_tool_call_ids)`；
        若历史为空、尾部已全部配齐或尾部非工具调用轮次，则返回 `None`。
    """
    if not messages:
        return None

    # 从尾部逆序连续收集已配对的 role="tool" 消息 ID，停在第一条非 tool 消息处
    paired_ids: set[str] = set()
    idx = len(messages) - 1
    while idx >= 0 and messages[idx].role == "tool":
        tc_id = messages[idx].tool_call_id
        if tc_id:
            paired_ids.add(tc_id)
        idx -= 1

    if idx < 0:
        return None

    candidate = messages[idx]
    if candidate.role != "assistant" or not candidate.tool_calls:
        return None

    if all(tc.id in paired_ids for tc in candidate.tool_calls):
        return None
    return candidate, paired_ids


def format_uncertain_inspect_warning(call: ToolCall, execution_key: str) -> str:
    """生成 `resume_uncertain_policy="inspect"` 注入模型的显式防重放警告文本。

    Args:
        call: 崩溃时处于 `PENDING` 状态的非幂等 `ToolCall`。
        execution_key: 对应的 WAL 唯一执行主键。

    Returns:
        包含工具名、`tool_call_id`、`execution_key`、`UNCERTAIN` 说明及禁止盲目重试指令的警告文本。
    """
    return (
        f"[WAL RECOVERY WARNING - STATE: UNCERTAIN] "
        f"Non-idempotent tool '{call.name}' (tool_call_id='{call.id}', "
        f"execution_key='{execution_key}') was in PENDING state when the previous process "
        f"crashed, so its external side effect is unknown and its WAL state is now UNCERTAIN. "
        f"DO NOT blindly re-execute '{call.name}'. Inspect and verify the external state using "
        f"read-only tools first before taking any further action."
    )


def format_uncertain_pause_reason(call: ToolCall, execution_key: str) -> str:
    """生成 `resume_uncertain_policy="pause"` 写入 `PendingApproval.reason` 的说明文本。

    Args:
        call: 崩溃时处于 `PENDING` 状态的非幂等 `ToolCall`。
        execution_key: 对应的 WAL 唯一执行主键。

    Returns:
        供人工审批侧排查与裁决的原因说明文本。
    """
    return (
        f"Non-idempotent tool '{call.name}' (execution_key='{execution_key}') was interrupted "
        f"in PENDING state during a crash and is now UNCERTAIN; human verification is required "
        f"(approve to re-run, reject to block, or provide_result to supply verified outcome)."
    )


def format_deferred_after_uncertain_warning(call: ToolCall) -> str:
    """生成同轮存在前置 `UNCERTAIN` 工具时延后未启动非幂等工具的提示文本。

    Args:
        call: 同轮中崩溃前尚未启动的非幂等 `ToolCall`。

    Returns:
        告知模型该工具因前置副作用不明而被延后执行的提示文本。
    """
    return (
        f"[WAL RECOVERY DEFERRED] Non-idempotent tool '{call.name}' (tool_call_id='{call.id}') "
        f"was not started before the crash and has been deferred because an earlier non-idempotent "
        f"tool in the same turn is in UNCERTAIN state. Verify prior side effects before retrying."
    )


def plan_crashed_turn_recovery(
    snapshot: RunSnapshot,
    active_agent: Agent,
    turn_records: Sequence[ToolExecutionRecord],
    config: RunConfig,
    *,
    assistant_message: Message,
    already_paired_ids: set[str],
) -> TurnRecoveryPlan:
    """结合快照尾部与当轮 WAL 账本，为每条 `tool_call` 生成确定性无副作用恢复动作列表。

    Args:
        snapshot: 处于 `running` 状态的最新持久化运行快照。
        active_agent: 反查定位得到的当前活跃 `Agent`。
        turn_records: 当前轮次（`snapshot.turn_count`）已落盘的 WAL 记录列表。
        config: 本次恢复使用的 `RunConfig`（读取 `resume_uncertain_policy`）。
        assistant_message: 尾部尚未配齐工具回复的 `assistant` 消息。
        already_paired_ids: 快照尾部已存在的 `role="tool"` 消息 `tool_call_id` 集合。

    Returns:
        按 `assistant_message.tool_calls` 原序排列的不可变 `TurnRecoveryPlan`。
    """
    tools_by_name: dict[str, ToolSpec] = {spec.name: spec for spec in active_agent.tools}
    handoffs_by_name: dict[str, Handoff] = {ho.tool_name: ho for ho in resolve_handoffs(active_agent)}
    records_by_key: dict[str, ToolExecutionRecord] = {rec.execution_key: rec for rec in turn_records}

    # 第一遍预扫描：检测本轮未配对工具中是否存在进入 UNCERTAIN 的非幂等调用，用于保护后续未启动副作用工具
    has_uncertain = False
    for call in assistant_message.tool_calls:
        if call.id in already_paired_ids or call.name in handoffs_by_name:
            continue
        spec = tools_by_name.get(call.name)
        if spec is None or spec.idempotency != "non_idempotent":
            continue
        key = make_execution_key(snapshot.run_id, snapshot.turn_count, call.id)
        rec = records_by_key.get(key)
        if rec is not None and rec.state in ("PENDING", "UNCERTAIN"):
            has_uncertain = True
            break

    # 第二遍按 0..N-1 原序为每条 tool_call 生成确定性恢复动作
    actions: list[ToolRecoveryAction] = []
    for idx, call in enumerate(assistant_message.tool_calls):
        key = make_execution_key(snapshot.run_id, snapshot.turn_count, call.id)

        if call.id in already_paired_ids:
            actions.append(
                ToolRecoveryAction(
                    index=idx,
                    call=call,
                    kind="already_in_messages",
                    execution_key=key,
                )
            )
            continue

        handoff = handoffs_by_name.get(call.name)
        if handoff is not None:
            actions.append(
                ToolRecoveryAction(
                    index=idx,
                    call=call,
                    kind="handoff",
                    execution_key=key,
                    handoff=handoff,
                )
            )
            continue

        spec = tools_by_name.get(call.name)
        if spec is None:
            actions.append(
                ToolRecoveryAction(
                    index=idx,
                    call=call,
                    kind="unknown",
                    execution_key=key,
                )
            )
            continue

        rec = records_by_key.get(key)
        if rec is not None and rec.state in ("SUCCEEDED", "FAILED", "BLOCKED"):
            actions.append(
                ToolRecoveryAction(
                    index=idx,
                    call=call,
                    kind="replay_wal",
                    execution_key=key,
                    spec=spec,
                    wal_state=rec.state,
                    replay_text=rec.result_text or "",
                )
            )
            continue

        if rec is not None and rec.state in ("PENDING", "UNCERTAIN"):
            if spec.idempotency == "idempotent":
                actions.append(
                    ToolRecoveryAction(
                        index=idx,
                        call=call,
                        kind="rerun",
                        execution_key=key,
                        spec=spec,
                        wal_state=rec.state,
                        had_pending_record=True,
                    )
                )
            else:
                uncertain_kind: ToolRecoveryKind = (
                    "uncertain_pause"
                    if config.resume_uncertain_policy == "pause"
                    else "uncertain_inspect"
                )
                actions.append(
                    ToolRecoveryAction(
                        index=idx,
                        call=call,
                        kind=uncertain_kind,
                        execution_key=key,
                        spec=spec,
                        wal_state=rec.state,
                        had_pending_record=True,
                    )
                )
            continue

        # WAL 中无记录（崩溃发生于派发该工具之前）
        if spec.idempotency == "non_idempotent" and has_uncertain:
            actions.append(
                ToolRecoveryAction(
                    index=idx,
                    call=call,
                    kind="defer_after_uncertain",
                    execution_key=key,
                    spec=spec,
                )
            )
        else:
            actions.append(
                ToolRecoveryAction(
                    index=idx,
                    call=call,
                    kind="rerun",
                    execution_key=key,
                    spec=spec,
                )
            )

    return TurnRecoveryPlan(
        assistant_message=assistant_message,
        actions=tuple(actions),
        has_uncertain_tools=has_uncertain,
    )
