"""核心 Agent 执行引擎：统一流式主循环、四层护栏、Middleware 管线、分级工具调度与 HITL 挂起恢复。

架构位置与核心设计不变量：
  1. 单循环统一驱动：`Runner.run()`、`Runner.run_streamed()`、`Runner.resume_from_snapshot()`
     与 `Runner.resume_streamed_from_snapshot()` 共用 `_execute_loop()`，避免流式/非流式及
     初跑/恢复语义分叉。
  2. Prompt Cache 稳定前缀：`snapshot.messages` 永不落盘 `system` 消息；每轮按当前
     `active_agent` 动态组装 `request_messages[0]`，既保证 Handoff 干净切换指令，
     又确保同一 Agent 多轮请求前缀字节级稳定。
  3. 四层 Guardrails 与独立取消隔离：
     - 输入护栏支持 `blocking`（零模型调用）与 `parallel`（独立内部 `guardrail_cancel_event`
       中断在途模型流，绝不触碰外部 `cancel_event`，命中必置 `"tripped"` 且不写残缺历史）；
     - 工具输入护栏支持硬阻断与统一 `paused` 挂起审批；
     - 工具输出护栏支持 `metadata["redacted_output"]` 脱敏串联与硬阻断；
     - 最终输出护栏置于 `output_type` 结构化校验通过之后，命中即撤回违规回复并清除解析结果。
  4. 分级工具并发/串行与严格配对：同轮 `read_only` 工具经 `asyncio.gather` 真并发执行，
     非只读工具严格串行执行并施加单工具超时保护，最终按模型原始 `tool_calls` 顺序回填。
  5. Middleware 洋葱模型与零泄漏：正序入、逆序出；任意退出路径（含异常/取消/挂起/部分裁决）
     均在 `finally` 中触发 `cleanup_run(snapshot.run_id)` 清理按 `run_id` 索引的运行态。
"""

from __future__ import annotations

import asyncio
import contextlib
import inspect
import json
import time
import uuid
from collections.abc import AsyncIterator, Callable, Mapping
from dataclasses import dataclass, field, replace
from typing import Any, Literal, cast

from src.core.exceptions import (
    AgentRuntimeError,
    DoomLoopDetected,
    GuardrailTripwireTriggered,
    MaxHandoffsExceeded,
    MaxSubagentDepthExceeded,
    MaxTurnsExceeded,
    ModelBehaviorError,
    OutputValidationError,
    TokenBudgetExceeded,
    ToolTimeoutError,
    UserError,
)
from src.core.handoffs import Handoff, HandoffInputData, resolve_handoffs
from src.core.hooks import DoomLoopMiddleware, MiddlewareChain, TokenBudgetMiddleware
from src.core.output_schema import OutputSchema, build_output_schema
from src.core.protocols import InputGuardrail, Middleware, ModelProvider, SessionStore, TokenCounter
from src.core.tool import function_tool, to_openai_tool_schema
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    ApprovalResolution,
    GuardrailDecision,
    Message,
    ModelChunk,
    ModelResponse,
    PendingApproval,
    RunConfig,
    RunSnapshot,
    StreamEvent,
    TokenUsage,
    ToolCall,
    ToolExecState,
    ToolExecutionRecord,
    ToolIdempotency,
    ToolRisk,
    ToolSpec,
    TurnContext,
)
from src.governance.recovery import (
    extract_offload_ref_id,
    find_unpaired_assistant_turn,
    format_deferred_after_uncertain_warning,
    format_uncertain_inspect_warning,
    format_uncertain_pause_reason,
    make_execution_key,
    plan_crashed_turn_recovery,
    resolve_active_agent,
)
from src.providers.token_counter import create_token_counter


@dataclass(frozen=True)
class _ProcessedResponse:
    """单轮模型响应中已分类的工具调用集合。

    Attributes:
        function_calls: 匹配当前 Agent 已注册普通工具的 `(ToolCall, ToolSpec)` 列表。
        handoff_calls: 匹配当前 Agent 已注册 Handoff 的 `(ToolCall, Handoff)` 列表。
        unknown_calls: 未在当前 Agent 注册的未知工具调用列表。
    """

    function_calls: list[tuple[ToolCall, ToolSpec]] = field(default_factory=list)
    handoff_calls: list[tuple[ToolCall, Handoff]] = field(default_factory=list)
    unknown_calls: list[ToolCall] = field(default_factory=list)

    @property
    def has_actions(self) -> bool:
        """是否存在任意需要执行的工具、Handoff 或未知调用。"""
        return bool(self.function_calls or self.handoff_calls or self.unknown_calls)


@dataclass(frozen=True)
class _NextStepFinalOutput:
    """本轮无工具动作，携带模型最终文本进入结束、结构化校验或输出护栏分支。

    Attributes:
        output: 本轮模型生成的最终文本内容。
    """

    output: str


@dataclass(frozen=True)
class _NextStepHandoff:
    """本轮触发了 Handoff，下一轮切换至 `new_agent`。

    Attributes:
        new_agent: 交接完成后的目标 `Agent` 实例。
    """

    new_agent: Agent


@dataclass(frozen=True)
class _NextStepPaused:
    """本轮存在需人工审批的高危工具调用，暂停运行并等待外部裁决。

    Attributes:
        pending: 本轮收集到的待审批 `PendingApproval` 列表。
    """

    pending: list[PendingApproval]


@dataclass(frozen=True)
class _NextStepRunAgain:
    """本轮已回填工具输出，需继续进入下一轮模型推理。"""


@dataclass(frozen=True)
class _NextStepHandoffLimitReached:
    """触发了 `RunConfig.max_handoffs` 上限，需终止运行。"""


@dataclass(frozen=True)
class _ToolOutputTripRecord:
    """工具输出护栏纯计算阶段记录的单条命中详情（延迟至 Stage 3 按 0..N-1 序发射事件）。"""

    guardrail_name: str
    decision: GuardrailDecision


@dataclass(frozen=True)
class _ToolOutputEvalResult:
    """工具输出护栏纯计算结果：确保在写 WAL 前完成脱敏/阻断且零流事件乱序副作用。"""

    output: str
    trips: tuple[_ToolOutputTripRecord, ...] = ()
    hard_blocked: bool = False
    raise_exc: GuardrailTripwireTriggered | None = None


@dataclass
class _RunLockEntry:
    """带引用计数的 per-`run_id` 异步锁表项，等待归零即淘汰防止内存泄漏。"""

    lock: asyncio.Lock
    refs: int = 0


_RISK_ORDER: dict[ToolRisk, int] = {
    "read_only": 0,
    "write_local": 1,
    "exec_sandbox": 2,
    "destructive": 3,
}


def _derive_subagent_risk(root_agent: Agent) -> ToolRisk:
    """沿子 Agent 工具集及可达 `handoffs` 图推导最高风险等级（带环路防护）。"""
    max_risk: ToolRisk = "read_only"
    max_level = 0
    visited: set[int] = set()
    stack: list[Agent] = [root_agent]
    while stack:
        current = stack.pop()
        obj_id = id(current)
        if obj_id in visited:
            continue
        visited.add(obj_id)
        for spec in current.tools:
            level = _RISK_ORDER[spec.risk]
            if level > max_level:
                max_level = level
                max_risk = spec.risk
                if max_level == 3:
                    return max_risk
        for ho in resolve_handoffs(current):
            stack.append(ho.target_agent)
    return max_risk


def _build_execution_segments(slots: list[_ToolSlot]) -> list[tuple[bool, list[_ToolSlot]]]:
    """按 0..N-1 原序切分工具执行段：连续 `read_only` 合并并发，非只读构成串行屏障。"""
    segments: list[tuple[bool, list[_ToolSlot]]] = []
    ro_buffer: list[_ToolSlot] = []
    for slot in slots:
        if slot.state != "pending_exec":
            continue
        if slot.spec.risk == "read_only":
            ro_buffer.append(slot)
            continue
        if ro_buffer:
            segments.append((True, ro_buffer))
            ro_buffer = []
        segments.append((False, [slot]))
    if ro_buffer:
        segments.append((True, ro_buffer))
    return segments


def _is_unrecoverable_error(exc: Exception) -> tuple[bool, str]:
    """判定异常是否属于不可恢复错误（应写入 `failed` 终态并保留 5xx/网络/崩溃可恢复性）。"""
    if isinstance(exc, UserError):
        return True, f"unrecoverable_error:{type(exc).__name__}"
    status_code = getattr(exc, "status_code", None)
    if (
        isinstance(status_code, int)
        and not isinstance(status_code, bool)
        and 400 <= status_code < 500
        and status_code not in (408, 429)
    ):
        return True, f"provider_http_error:{status_code}"
    return False, ""


@dataclass
class _ToolSlot:
    """单轮批量工具调度的槽位状态，确保并发/串行分级执行后按原始顺序精确回写。

    Attributes:
        index: 在本轮 `function_calls` 中的原始顺序索引。
        call: 经 `before_tool` 处理后的 `ToolCall`。
        spec: 对应工具的 `ToolSpec`。
        state: 槽位生命周期状态（待执行/跳过/挂起/阻断/已执行）。
        output: 工具输出或阻断/跳过提示文本。
        elapsed_ms: 单工具实际执行耗时（毫秒）。
        is_error: 执行结果是否为受控错误（超时、业务异常或跳过）。
        timed_out: 是否因超过 `tool_timeout_sec` 触发超时。
        error_type: 错误类型名称（如 `"ToolTimeoutError"`）。
        output_eval: 纯计算阶段产出的工具输出护栏结果。
    """

    index: int
    call: ToolCall
    spec: ToolSpec
    state: Literal["pending_exec", "skipped", "paused", "blocked", "executed"] = "pending_exec"
    output: str = ""
    elapsed_ms: float = 0.0
    is_error: bool = False
    timed_out: bool = False
    error_type: str | None = None
    output_eval: _ToolOutputEvalResult | None = None


@dataclass(frozen=True)
class _ResumePlan:
    """经前置无副作用校验后的恢复执行计划。

    Attributes:
        mode: 恢复模式：`paused` 表示审批挂起结清，`completed` 表示多轮续聊，`running` 表示崩溃中段续跑。
        resolved_agent: 从 `agent_registry` 或 `handoffs` 图中反查得到的当前活跃 `Agent`。
        resolutions_by_key: 按 `execution_key` 索引的人工裁决映射（仅 `paused` 模式非空）。
        tools_by_name: 当前活跃 `Agent` 的工具查找表（供 `approve` 直接执行）。
    """

    mode: Literal["paused", "completed", "running"]
    resolved_agent: Agent
    resolutions_by_key: dict[str, ApprovalResolution]
    tools_by_name: dict[str, ToolSpec]


_NextStep = (
    _NextStepFinalOutput
    | _NextStepHandoff
    | _NextStepPaused
    | _NextStepHandoffLimitReached
    | _NextStepRunAgain
)
_EventSink = Callable[[StreamEvent], None]
# 流式事件队列结束哨兵，用于通知消费端后台驱动协程已彻底退出
_STREAM_END_SENTINEL = object()


def _extract_final_output(snapshot: RunSnapshot) -> str:
    """从快照消息列表中逆序提取最后一条非空 `assistant` 文本输出。

    当运行因护栏熔断进入 `"tripped"` 终态时，强制返回空串，防止泄露历史旧回复或被拦截内容。

    Args:
        snapshot: 当前或终态 `RunSnapshot`。

    Returns:
        最后一条非空 `assistant` 文本；若处于 `"tripped"` 或无文本则返回空串。
    """
    if snapshot.status == "tripped":
        return ""
    for msg in reversed(snapshot.messages):
        if msg.role == "assistant" and msg.content:
            return msg.content
    return ""


def _extract_latest_user_text(messages: list[Message]) -> str:
    """逆序提取会话历史中最后一条非空 `role=="user"` 文本，供输入护栏校验。

    Args:
        messages: 当前快照会话消息列表。

    Returns:
        最近一条非空用户输入；若不存在则返回空串。
    """
    for msg in reversed(messages):
        if msg.role == "user" and msg.content:
            return msg.content
    return ""


def _parse_arguments_json(raw_args: str) -> dict[str, Any]:
    """将原始工具参数 JSON 文本反序列化为字典；损坏时保留 `_parse_error` 供模型自愈。

    Args:
        raw_args: 原始 JSON 字符串。

    Returns:
        解析后的参数字典（非对象 JSON 包装为 `{"_raw": ...}`，损坏 JSON 包装为 `{"_parse_error": ...}`）。
    """
    text = raw_args or "{}"
    try:
        decoded = json.loads(text)
        return decoded if isinstance(decoded, dict) else {"_raw": decoded}
    except json.JSONDecodeError:
        return {"_parse_error": text}


def _find_agent_in_graph(
    root_agent: Agent,
    target_name: str,
    agent_registry: Mapping[str, Agent] | None = None,
) -> Agent | None:
    """复用治理层 `resolve_active_agent` 按注册表或 BFS 遍查 `handoffs` 图反查目标 `Agent`。"""
    return resolve_active_agent(root_agent, target_name, agent_registry)


async def _resolve_instructions(agent: Agent, ctx: TurnContext) -> str:
    """解析静态字符串或动态同步/异步 `InstructionsProvider` 回调。

    Args:
        agent: 当前活跃 `Agent`。
        ctx: 本轮 `TurnContext`。

    Returns:
        解析后的系统提示词文本。
    """
    if isinstance(agent.instructions, str):
        return agent.instructions
    resolved = agent.instructions(ctx)
    if inspect.isawaitable(resolved):
        return await resolved
    return resolved


def _process_model_response(
    response: ModelResponse,
    tools_by_name: dict[str, ToolSpec],
    handoffs_by_name: dict[str, Handoff],
) -> _ProcessedResponse:
    """将本轮模型返回的 `tool_calls` 分流为普通工具、Handoff 与未知调用。

    Args:
        response: 本轮聚合后的 `ModelResponse`。
        tools_by_name: 当前 Agent 的普通工具查找表。
        handoffs_by_name: 当前 Agent 的 Handoff 查找表。

    Returns:
        分流后的 `_ProcessedResponse` 对象。
    """
    fn_calls: list[tuple[ToolCall, ToolSpec]] = []
    ho_calls: list[tuple[ToolCall, Handoff]] = []
    unknown: list[ToolCall] = []

    for call in response.tool_calls:
        if call.name in handoffs_by_name:
            ho_calls.append((call, handoffs_by_name[call.name]))
        elif call.name in tools_by_name:
            fn_calls.append((call, tools_by_name[call.name]))
        else:
            unknown.append(call)

    return _ProcessedResponse(
        function_calls=fn_calls,
        handoff_calls=ho_calls,
        unknown_calls=unknown,
    )


def _finalize_tool_calls(tc_slots: dict[int, dict[str, Any]]) -> list[ToolCall]:
    """按槽位索引有序收口流式聚合的 `tool_call_delta`，保留损坏 JSON 以便回告模型自愈。

    Args:
        tc_slots: 按 OpenAI `tool_call_index` 累积的原始分片槽字典。

    Returns:
        按索引排序后的标准化 `ToolCall` 列表。
    """
    tool_calls: list[ToolCall] = []
    for idx in sorted(tc_slots):
        slot = tc_slots[idx]
        raw_args = str(slot["arguments"] or "{}")
        tool_calls.append(
            ToolCall(
                id=str(slot["id"] or f"call_{idx}"),
                name=str(slot["name"]),
                arguments_json=raw_args,
                arguments=_parse_arguments_json(raw_args),
                extra_content=slot.get("extra_content"),
            )
        )
    return tool_calls


class StreamedRunResult:
    """`Runner.run_streamed()` / `resume_streamed_from_snapshot()` 返回的流式运行句柄。

    Attributes:
        _queue: 后台驱动协程与消费端之间的无界事件队列（承载事件、异常与结束哨兵）。
        _task: 后台执行主循环或恢复逻辑的 `asyncio.Task`，消费端提前退出时必须取消回收。
        _snapshot: 运行期间就地更新的共享 `RunSnapshot` 实例。
        _cancel_event: 协作式取消信号，供 `cancel()` 与流中断清理使用。
    """

    def __init__(
        self,
        *,
        queue: asyncio.Queue[StreamEvent | BaseException | object],
        task: asyncio.Task[RunSnapshot],
        snapshot: RunSnapshot,
        cancel_event: asyncio.Event,
    ) -> None:
        """初始化流式运行句柄。

        Args:
            queue: 后台协程向消费端推送事件与异常的异步队列。
            task: 后台驱动任务句柄。
            snapshot: 运行期就地更新的快照对象。
            cancel_event: 关联的协作式取消事件。
        """
        self._queue = queue
        self._task = task
        self._snapshot = snapshot
        self._cancel_event = cancel_event
        self._consuming = False
        self._run_end_seen = False

    @property
    def snapshot(self) -> RunSnapshot:
        """返回当前（或在流完成后返回最终）`RunSnapshot`。"""
        return self._snapshot

    @property
    def final_output(self) -> str:
        """返回快照中记录的最后一条 `assistant` 文本输出（护栏熔断时为空串）。"""
        return _extract_final_output(self._snapshot)

    @property
    def final_output_parsed(self) -> Any:
        """返回 `output_type` 校验通过后的 JSON 兼容结构化结果；未消费到 `run_end` 或未完成时为 `None`。"""
        if self._consuming and not self._run_end_seen:
            return None
        if not self._run_end_seen and not self._task.done():
            return None
        return self._snapshot.final_output_parsed

    @property
    def is_complete(self) -> bool:
        """后台运行任务是否已进入完成态（含正常结束、取消或异常）。"""
        return self._task.done()

    def cancel(self) -> None:
        """向运行中的 Agent 主循环发送协作式取消并取消后台任务。"""
        self._cancel_event.set()
        if not self._task.done():
            self._task.cancel()

    async def stream_events(self) -> AsyncIterator[StreamEvent]:
        """持续产出实时 `StreamEvent`；消费端提前跳出或异常时在 `finally` 中回收后台任务。

        Yields:
            运行期间按序产生的 `StreamEvent`。
        """
        self._consuming = True
        try:
            while True:
                item = await self._queue.get()
                if item is _STREAM_END_SENTINEL:
                    break
                if isinstance(item, BaseException):
                    # 提前取走 task 异常引用，避免 Python GC 报告未检索 Task 异常告警
                    if self._task.done() and not self._task.cancelled():
                        _ = self._task.exception()
                    raise item
                assert isinstance(item, StreamEvent)
                if item.kind == "run_end":
                    self._run_end_seen = True
                yield item
            if self._task.done() and not self._task.cancelled():
                self._task.result()
        finally:
            self._consuming = False
            # 消费端提前 break 或抛错时强制终止后台任务，防止悬空协程与 HTTP 流泄漏
            if not self._task.done():
                self._cancel_event.set()
                self._task.cancel()
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await self._task
            elif not self._task.cancelled():
                _ = self._task.exception()


class Runner:
    """纯 asyncio Agent 执行引擎，符合 `AgentRunner` Protocol，支持同实例多协程并发运行。

    Attributes:
        _provider: 流式模型调用接口（可由 `RetryingModelProvider` 装饰）。
        _tracer: 可选结构化 JSONL 观测记录器。
        _token_counter_factory: 按模型名称构造 `TokenCounter` 的工厂函数。
        _token_counters: 按模型名缓存的 `TokenCounter` 映射表，跨轮保留 API 校准系数。
        _include_strict_tool_flag: 是否在 OpenAI 工具定义中附加 `strict: True`。
        _raise_on_limit: 触达轮次/交接/结构化校验/Token 预算/死循环限制时是否抛出异常。
        _middleware_chain: 洋葱模型中间件调度管线。
        _raise_on_guardrail: 输入/工具硬阻断/工具输出/最终输出护栏命中时是否抛出异常。
    """

    def __init__(
        self,
        provider: ModelProvider,
        *,
        tracer: JsonlTracer | None = None,
        token_counter_factory: Callable[[str], TokenCounter] = create_token_counter,
        include_strict_tool_flag: bool = False,
        raise_on_limit: bool = False,
        middlewares: list[Middleware] | None = None,
        raise_on_guardrail: bool = False,
        session_store: SessionStore | None = None,
        enable_default_guards: bool = True,
        buffer_stream_on_output_guardrail: bool = True,
    ) -> None:
        """初始化执行引擎。

        Args:
            provider: 满足 `ModelProvider` 协议的流式模型客户端。
            tracer: 可选 JSONL 观测记录器。
            token_counter_factory: 按模型名创建 `TokenCounter` 的工厂函数。
            include_strict_tool_flag: 是否在工具定义中附带 OpenAI `strict: True` 标志。
            raise_on_limit: 触达轮次/交接/校验重试/Token 预算/死循环/总时长上限时是否抛出受控异常。
            middlewares: 可选 `Middleware` 列表，按正序入、逆序出洋葱模型调度。
            raise_on_guardrail: 护栏命中（不含 `action=="pause"` 正常审批挂起）时是否抛出
                `GuardrailTripwireTriggered`。
            session_store: 可选会话快照与 WAL 工具账本持久化存储；为 `None` 时零持久化开销。
            enable_default_guards: 是否自动补齐缺失的 `TokenBudgetMiddleware`（前置）与
                `DoomLoopMiddleware`（后置，逆序 `after_tool` 先于 Offload 识别报错）。
            buffer_stream_on_output_guardrail: 当 Agent 配置 `output_guardrails` 时是否启用回合级
                流式缓冲以防止违规 `text_delta` 先吐字后拦截（`output_type` 始终强制缓冲）。
        """
        effective_middlewares: list[Middleware] = list(middlewares) if middlewares else []
        if enable_default_guards:
            if not any(isinstance(mw, TokenBudgetMiddleware) for mw in effective_middlewares):
                effective_middlewares.insert(0, TokenBudgetMiddleware())
            if not any(isinstance(mw, DoomLoopMiddleware) for mw in effective_middlewares):
                effective_middlewares.append(DoomLoopMiddleware())

        self._provider = provider
        self._tracer = tracer
        self._token_counter_factory = token_counter_factory
        self._token_counters: dict[str, TokenCounter] = {}
        self._include_strict_tool_flag = include_strict_tool_flag
        self._raise_on_limit = raise_on_limit
        self._middleware_chain = MiddlewareChain(effective_middlewares)
        self._raise_on_guardrail = raise_on_guardrail
        self._session_store = session_store
        self._buffer_stream_on_output_guardrail = buffer_stream_on_output_guardrail
        self._run_locks: dict[str, _RunLockEntry] = {}

    async def _acquire_run_lock(self, run_id: str) -> None:
        """获取指定 `run_id` 的引用计数互斥锁；若等待期间被取消则自动回收引用。"""
        entry = self._run_locks.get(run_id)
        if entry is None:
            entry = _RunLockEntry(lock=asyncio.Lock(), refs=0)
            self._run_locks[run_id] = entry
        entry.refs += 1
        try:
            await entry.lock.acquire()
        except BaseException:
            entry.refs -= 1
            if entry.refs == 0 and self._run_locks.get(run_id) is entry:
                self._run_locks.pop(run_id, None)
            raise

    def _release_run_lock(self, run_id: str) -> None:
        """释放指定 `run_id` 的引用计数互斥锁并在无等待者时淘汰表项。"""
        entry = self._run_locks.get(run_id)
        if entry is None:
            return
        entry.lock.release()
        entry.refs -= 1
        if entry.refs == 0 and self._run_locks.get(run_id) is entry:
            self._run_locks.pop(run_id, None)

    @contextlib.asynccontextmanager
    async def _run_lock_guard(self, run_id: str) -> AsyncIterator[None]:
        """per-`run_id` 异步互斥锁上下文管理器。"""
        await self._acquire_run_lock(run_id)
        try:
            yield
        finally:
            self._release_run_lock(run_id)

    async def _save_snapshot_if_enabled(self, snapshot: RunSnapshot) -> None:
        """当已配置 `session_store` 时将当前快照持久化为检查点；未配置时零开销跳过。"""
        if self._session_store is not None:
            await self._session_store.save_snapshot(snapshot)

    async def _save_cancelled_snapshot_best_effort(self, snapshot: RunSnapshot) -> None:
        """在取消异常处理路径下通过 `asyncio.shield` 尽力持久化 `cancelled` 终态，绝不掩盖原取消异常。"""
        if self._session_store is None:
            return
        with contextlib.suppress(Exception, asyncio.CancelledError):
            await asyncio.shield(self._session_store.save_snapshot(snapshot))

    async def _record_tool_pending(
        self,
        *,
        snapshot: RunSnapshot,
        turn_index: int,
        call: ToolCall,
        spec: ToolSpec,
    ) -> None:
        """在工具派发前向 WAL 账本写入 `PENDING` 记录（未配置 `session_store` 时跳过）。"""
        if self._session_store is None:
            return
        await self._session_store.record_tool_pending(
            ToolExecutionRecord(
                execution_key=make_execution_key(snapshot.run_id, turn_index, call.id),
                run_id=snapshot.run_id,
                turn_index=turn_index,
                tool_call_id=call.id,
                tool_name=call.name,
                args_json=call.arguments_json,
                idempotency=spec.idempotency,
                state="PENDING",
            )
        )

    async def _update_tool_state(
        self,
        *,
        execution_key: str,
        state: ToolExecState,
        result_text: str | None = None,
        offload_ref_id: str | None = None,
    ) -> None:
        """原子更新 WAL 工具状态与可选脱敏/卸载后的最终正文及引用 ID。"""
        if self._session_store is None:
            return
        await self._session_store.update_tool_state(
            execution_key,
            state,
            result_text=result_text,
            offload_ref_id=offload_ref_id,
        )

    def _get_token_counter(self, model: str) -> TokenCounter:
        """获取或惰性创建指定模型对应的 `TokenCounter`。

        Args:
            model: 模型标识符。

        Returns:
            对应模型的 `TokenCounter` 实例。
        """
        counter = self._token_counters.get(model)
        if counter is None:
            counter = self._token_counter_factory(model)
            self._token_counters[model] = counter
        return counter

    def _emit_trace(
        self,
        *,
        run_id: str,
        event_type: str,
        turn_index: int = 0,
        agent: str = "",
        latency_ms: float | None = None,
        data: dict[str, Any] | None = None,
        parent_run_id: str | None = None,
    ) -> None:
        """向已配置的 `JsonlTracer` 写入一条带可选 `parent_run_id` 的观测事件。"""
        if self._tracer is not None:
            self._tracer.emit(
                run_id=run_id,
                event_type=event_type,
                turn_index=turn_index,
                agent=agent,
                latency_ms=latency_ms,
                data=data,
                parent_run_id=parent_run_id,
            )

    def _emit_guardrail_tripwire(
        self,
        *,
        snapshot: RunSnapshot,
        turn_index: int,
        agent_name: str,
        stage: str,
        guardrail_name: str,
        decision: GuardrailDecision,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
        tool_call: ToolCall | None = None,
        extra_data: dict[str, Any] | None = None,
    ) -> None:
        """统一发射护栏触发的 `JsonlTracer` 与 `StreamEvent` 观测事件。"""
        trace_data: dict[str, Any] = {
            "stage": stage,
            "guardrail": guardrail_name,
            "reason": decision.reason,
            "latency_ms": round(decision.latency_ms, 3),
        }
        if extra_data:
            trace_data.update(extra_data)

        self._emit_trace(
            run_id=snapshot.run_id,
            parent_run_id=parent_run_id,
            event_type="guardrail_tripwire",
            turn_index=turn_index,
            agent=agent_name,
            latency_ms=decision.latency_ms,
            data=trace_data,
        )
        if event_sink is not None:
            event_reason = (
                f"{stage}:{guardrail_name}:{decision.reason}"
                if decision.reason
                else f"{stage}:{guardrail_name}"
            )
            event_sink(
                StreamEvent(
                    kind="guardrail_tripwire",
                    turn_index=turn_index,
                    agent=agent_name,
                    tool_call=tool_call,
                    reason=event_reason,
                )
            )

    def _emit_run_end(
        self,
        *,
        snapshot: RunSnapshot,
        t_run_start: float,
        agent_name: str,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
        emit_stream_event: bool = True,
    ) -> None:
        """统一发射 `run_end` 观测事件，并按需推送 `StreamEvent(kind="run_end")`。"""
        self._emit_trace(
            run_id=snapshot.run_id,
            parent_run_id=parent_run_id,
            event_type="run_end",
            turn_index=snapshot.turn_count,
            agent=agent_name,
            latency_ms=(time.perf_counter() - t_run_start) * 1000.0,
            data={
                "status": snapshot.status,
                "reason": snapshot.termination_reason,
                "total_input_tokens": snapshot.total_input_tokens,
                "total_output_tokens": snapshot.total_output_tokens,
                "cached_input_tokens": snapshot.cached_input_tokens,
            },
        )
        if emit_stream_event and event_sink is not None:
            event_sink(
                StreamEvent(
                    kind="run_end",
                    turn_index=snapshot.turn_count,
                    agent=agent_name,
                    snapshot=snapshot,
                )
            )

    def _init_snapshot(
        self,
        agent: Agent,
        user_input: str | None,
        *,
        run_id: str | None,
        messages: list[Message] | None,
        subagent_depth: int,
    ) -> RunSnapshot:
        """根据初始消息与用户输入构造全新 `RunSnapshot`，两者皆空时立即抛出 `UserError`。"""
        initial_messages: list[Message] = list(messages) if messages is not None else []
        if user_input is not None:
            initial_messages.append(Message(role="user", content=user_input))
        if not initial_messages:
            raise UserError("Either `user_input` or a non-empty `messages` history must be provided.")
        return RunSnapshot(
            run_id=run_id or f"run_{uuid.uuid4().hex[:12]}",
            root_agent=agent.name,
            active_agent=agent.name,
            messages=initial_messages,
            subagent_depth=subagent_depth,
            status="running",
        )

    def _validate_resume_request(
        self,
        agent: Agent,
        snapshot: RunSnapshot,
        *,
        resolutions: list[ApprovalResolution] | None,
        user_input: str | None,
        agent_registry: Mapping[str, Agent] | None = None,
        allow_running: bool = False,
    ) -> _ResumePlan:
        """无副作用前置校验恢复参数，任意非法条件立即 Fail-Fast 抛 `UserError` 且不污染原快照。

        Args:
            agent: 根 `Agent` 或当前活跃 `Agent`。
            snapshot: 待恢复的运行快照。
            resolutions: 人工审批裁决列表（仅 `paused` 模式使用）。
            user_input: 新一轮用户输入（仅 `completed` 续聊模式使用）。
            agent_registry: 可选按名称索引的 `Agent` 注册表（优先于 `handoffs` 图 BFS 匹配）。
            allow_running: 是否允许恢复 `status=="running"` 的崩溃快照（仅持久化 `resume()` 开启）。

        Returns:
            校验通过后的不可变 `_ResumePlan`。

        Raises:
            UserError: 活跃 Agent 缺失、快照状态不支持恢复或裁决/续聊参数非法时抛出。
        """
        resolved_agent = resolve_active_agent(agent, snapshot.active_agent, agent_registry)
        if resolved_agent is None:
            raise UserError(
                f"Active agent '{snapshot.active_agent}' not found in agent_registry or "
                f"handoff graph rooted at '{agent.name}'."
            )

        if snapshot.status == "paused":
            if not snapshot.pending_approvals:
                raise UserError(
                    f"Snapshot '{snapshot.run_id}' has status='paused' but no pending approvals."
                )
            if user_input is not None:
                raise UserError(
                    "Cannot supply `user_input` when resuming a 'paused' snapshot; "
                    "resolve pending approvals with `resolutions` first."
                )
            if not resolutions:
                raise UserError(
                    "Non-empty `resolutions` must be provided when resuming a 'paused' snapshot."
                )

            pending_by_key = {p.execution_key: p for p in snapshot.pending_approvals}
            tools_by_name = {spec.name: spec for spec in resolved_agent.tools}
            resolutions_by_key: dict[str, ApprovalResolution] = {}

            for res in resolutions:
                if res.execution_key in resolutions_by_key:
                    raise UserError(
                        f"Duplicate approval resolution for execution_key '{res.execution_key}'."
                    )
                pending = pending_by_key.get(res.execution_key)
                if pending is None:
                    raise UserError(
                        f"Unknown execution_key '{res.execution_key}' not found in pending_approvals."
                    )
                if res.decision not in ("approve", "reject", "provide_result"):
                    raise UserError(
                        f"Unsupported approval decision {res.decision!r} for '{res.execution_key}'."
                    )
                if res.decision == "provide_result" and res.result_text is None:
                    raise UserError(
                        f"`result_text` must not be None when decision='provide_result' "
                        f"(execution_key='{res.execution_key}')."
                    )
                if res.decision == "approve" and pending.tool_name not in tools_by_name:
                    raise UserError(
                        f"Approved tool '{pending.tool_name}' is not registered on "
                        f"active agent '{resolved_agent.name}'."
                    )
                resolutions_by_key[res.execution_key] = res

            return _ResumePlan(
                mode="paused",
                resolved_agent=resolved_agent,
                resolutions_by_key=resolutions_by_key,
                tools_by_name=tools_by_name,
            )

        if snapshot.status == "completed":
            if resolutions:
                raise UserError(
                    "Cannot supply `resolutions` when continuing a 'completed' snapshot."
                )
            if snapshot.pending_approvals:
                raise UserError(
                    f"Snapshot '{snapshot.run_id}' has status='completed' but still has "
                    "pending approvals."
                )
            if user_input is None or not user_input.strip():
                raise UserError(
                    "A non-empty `user_input` must be provided to continue a 'completed' snapshot."
                )
            return _ResumePlan(
                mode="completed",
                resolved_agent=resolved_agent,
                resolutions_by_key={},
                tools_by_name={},
            )

        if allow_running and snapshot.status == "running":
            if resolutions is not None or user_input is not None:
                raise UserError(
                    "Cannot supply `resolutions` or `user_input` when recovering a crashed "
                    "'running' snapshot."
                )
            return _ResumePlan(
                mode="running",
                resolved_agent=resolved_agent,
                resolutions_by_key={},
                tools_by_name={spec.name: spec for spec in resolved_agent.tools},
            )

        allowed_desc = "'running', 'paused', and 'completed'" if allow_running else "'paused' and 'completed'"
        raise UserError(
            f"Cannot resume snapshot '{snapshot.run_id}' from status '{snapshot.status}'; "
            f"only {allowed_desc} snapshots are resumable."
        )

    async def _load_and_validate_persisted_resume(
        self,
        agent: Agent,
        run_id: str,
        *,
        resolutions: list[ApprovalResolution] | None,
        user_input: str | None,
        agent_registry: Mapping[str, Agent] | None,
    ) -> tuple[RunSnapshot, _ResumePlan]:
        """从 `session_store` 加载最新快照并执行无副作用前置校验（Fail-Fast，零 DB 写入）。"""
        if self._session_store is None:
            raise UserError("Runner.resume() requires a configured `session_store`.")
        snapshot = await self._session_store.load_latest_snapshot(run_id)
        if snapshot is None:
            raise UserError(f"No persisted snapshot found for run_id '{run_id}'.")
        plan = self._validate_resume_request(
            agent,
            snapshot,
            resolutions=resolutions,
            user_input=user_input,
            agent_registry=agent_registry,
            allow_running=True,
        )
        return snapshot, plan

    async def run(
        self,
        agent: Agent,
        user_input: str | None = None,
        *,
        run_id: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        messages: list[Message] | None = None,
        user_context: Any = None,
        subagent_depth: int = 0,
    ) -> RunSnapshot:
        """执行单次 Agent 运行直至进入终态或挂起态，返回 `RunSnapshot`。

        Args:
            agent: 入口 `Agent` 配置。
            user_input: 本次追加的用户输入文本（可与 `messages` 组合使用）。
            run_id: 可选外部指定运行 ID；为空时自动生成。
            parent_run_id: 可选父级运行 ID，用于串联子 Agent 观测链路（协程栈隔离传递）。
            config: 运行边界配置，为空时采用默认 `RunConfig()`。
            cancel_event: 可选协作式取消信号。
            messages: 可选历史会话消息列表。
            user_context: 透传给工具与动态指令的业务上下文对象（不发送给 LLM）。
            subagent_depth: 当前子 Agent 嵌套深度，顶层调用为 `0`。

        Returns:
            包含消息历史、Token 汇总、终态/挂起项与可选 `final_output_parsed` 的 `RunSnapshot`。
        """
        run_config = config or RunConfig()
        snapshot = self._init_snapshot(
            agent,
            user_input,
            run_id=run_id,
            messages=messages,
            subagent_depth=subagent_depth,
        )
        return await self._execute_loop(
            agent=agent,
            snapshot=snapshot,
            config=run_config,
            cancel_event=cancel_event,
            user_context=user_context,
            event_sink=None,
            parent_run_id=parent_run_id,
            initial_run_input_guardrails=True,
            save_initial_snapshot=True,
        )

    def run_streamed(
        self,
        agent: Agent,
        user_input: str | None = None,
        *,
        run_id: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        messages: list[Message] | None = None,
        user_context: Any = None,
        subagent_depth: int = 0,
    ) -> StreamedRunResult:
        """在后台启动 Agent 运行并返回可异步迭代 `StreamEvent` 的 `StreamedRunResult`。

        Args:
            agent: 入口 `Agent` 配置。
            user_input: 本次追加的用户输入文本。
            run_id: 可选外部指定运行 ID。
            parent_run_id: 可选父级运行 ID，透传至全链路 `TraceEvent`。
            config: 运行边界配置。
            cancel_event: 可选协作式取消信号。
            messages: 可选历史会话消息列表。
            user_context: 透传给工具与动态指令的业务上下文对象。
            subagent_depth: 当前子 Agent 嵌套深度。

        Returns:
            支持实时流式消费、主动取消及读取 `final_output_parsed` 的句柄对象。
        """
        run_config = config or RunConfig()
        snapshot = self._init_snapshot(
            agent,
            user_input,
            run_id=run_id,
            messages=messages,
            subagent_depth=subagent_depth,
        )
        effective_cancel = cancel_event or asyncio.Event()
        queue: asyncio.Queue[StreamEvent | BaseException | object] = asyncio.Queue()

        async def _driver() -> RunSnapshot:
            try:
                return await self._execute_loop(
                    agent=agent,
                    snapshot=snapshot,
                    config=run_config,
                    cancel_event=effective_cancel,
                    user_context=user_context,
                    event_sink=queue.put_nowait,
                    parent_run_id=parent_run_id,
                    initial_run_input_guardrails=True,
                    save_initial_snapshot=True,
                )
            except BaseException as exc:
                # 将受控异常（如 GuardrailTripwireTriggered / TokenBudgetExceeded 等）转发给流消费端
                queue.put_nowait(exc)
                raise
            finally:
                queue.put_nowait(_STREAM_END_SENTINEL)

        task = asyncio.create_task(_driver())
        return StreamedRunResult(
            queue=queue,
            task=task,
            snapshot=snapshot,
            cancel_event=effective_cancel,
        )

    async def resume_from_snapshot(
        self,
        agent: Agent,
        snapshot: RunSnapshot,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
        agent_registry: Mapping[str, Agent] | None = None,
    ) -> RunSnapshot:
        """从内存态 `RunSnapshot` 恢复运行，统一支持 `paused` 人工审批结清与 `completed` 续聊。

        Args:
            agent: 入口根 `Agent`（即便挂起前经历多跳 Handoff 亦可自动沿图反查 `active_agent`）。
            snapshot: 待恢复的 `paused` 或 `completed` 状态 `RunSnapshot`。
            resolutions: `paused` 模式下的人工审批裁决列表（支持部分分步裁决）。
            user_input: `completed` 模式下追加的新用户输入文本。
            parent_run_id: 可选父级运行 ID。
            config: 可选运行边界配置。
            cancel_event: 可选协作式取消信号。
            user_context: 透传给工具与动态指令的业务上下文对象。
            agent_registry: 可选按名称索引的外部 `Agent` 注册表。

        Returns:
            恢复执行后的最新 `RunSnapshot`（部分裁决仍返回 `paused` 状态）。

        Raises:
            UserError: 快照状态不合法、活跃 Agent 不存在或裁决/续聊参数非法时立即抛出且不修改快照。
        """
        run_config = config or RunConfig()
        async with self._run_lock_guard(snapshot.run_id):
            plan = self._validate_resume_request(
                agent,
                snapshot,
                resolutions=resolutions,
                user_input=user_input,
                agent_registry=agent_registry,
                allow_running=False,
            )
            return await self._execute_resume(
                plan=plan,
                snapshot=snapshot,
                user_input=user_input,
                config=run_config,
                cancel_event=cancel_event,
                user_context=user_context,
                event_sink=None,
                parent_run_id=parent_run_id,
            )

    def resume_streamed_from_snapshot(
        self,
        agent: Agent,
        snapshot: RunSnapshot,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
        agent_registry: Mapping[str, Agent] | None = None,
    ) -> StreamedRunResult:
        """从内存态 `RunSnapshot` 以流式模式恢复运行，前置校验同步 Fail-Fast。

        Args:
            agent: 入口根 `Agent` 或当前活跃 `Agent`。
            snapshot: 待恢复的 `paused` 或 `completed` 状态 `RunSnapshot`。
            resolutions: `paused` 模式下的人工审批裁决列表。
            user_input: `completed` 模式下追加的新用户输入文本。
            parent_run_id: 可选父级运行 ID。
            config: 可选运行边界配置。
            cancel_event: 可选协作式取消信号。
            user_context: 透传给工具与动态指令的业务上下文对象。
            agent_registry: 可选按名称索引的外部 `Agent` 注册表。

        Returns:
            支持实时消费审批执行、续聊文本与终态事件的 `StreamedRunResult`。

        Raises:
            UserError: 前置校验不通过时在启动后台协程前立即抛出且不修改原快照。
        """
        run_config = config or RunConfig()
        plan = self._validate_resume_request(
            agent,
            snapshot,
            resolutions=resolutions,
            user_input=user_input,
            agent_registry=agent_registry,
            allow_running=False,
        )
        effective_cancel = cancel_event or asyncio.Event()
        queue: asyncio.Queue[StreamEvent | BaseException | object] = asyncio.Queue()

        async def _driver() -> RunSnapshot:
            try:
                async with self._run_lock_guard(snapshot.run_id):
                    return await self._execute_resume(
                        plan=plan,
                        snapshot=snapshot,
                        user_input=user_input,
                        config=run_config,
                        cancel_event=effective_cancel,
                        user_context=user_context,
                        event_sink=queue.put_nowait,
                        parent_run_id=parent_run_id,
                    )
            except BaseException as exc:
                queue.put_nowait(exc)
                raise
            finally:
                queue.put_nowait(_STREAM_END_SENTINEL)

        task = asyncio.create_task(_driver())
        return StreamedRunResult(
            queue=queue,
            task=task,
            snapshot=snapshot,
            cancel_event=effective_cancel,
        )

    async def resume(
        self,
        agent: Agent,
        run_id: str,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
        agent_registry: Mapping[str, Agent] | None = None,
    ) -> RunSnapshot:
        """从 `session_store` 加载指定 `run_id` 的最新快照，统一驱动续聊、HITL 恢复与 WAL 崩溃续跑。

        Args:
            agent: 根入口 `Agent`（跨 Handoff 时可经 `agent_registry` 或 `handoffs` 图 BFS 反查 `active_agent`）。
            run_id: 待恢复的持久化运行 ID。
            resolutions: `status=="paused"` 时传入的人工审批/不确定性裁决列表。
            user_input: `status=="completed"` 时传入的新一轮用户输入文本。
            parent_run_id: 可选父级运行 ID。
            config: 本次恢复使用的运行配置（控制 `resume_uncertain_policy` 等策略）。
            cancel_event: 可选协作式取消信号。
            user_context: 透传给工具与动态指令的业务上下文对象。
            agent_registry: 可选按名称索引的外部 `Agent` 注册表。

        Returns:
            恢复运行后的最新 `RunSnapshot`。

        Raises:
            UserError: 未配置 `session_store`、快照不存在、终态不可恢复或参数非法时无副作用抛出。
        """
        run_config = config or RunConfig()
        async with self._run_lock_guard(run_id):
            snapshot, plan = await self._load_and_validate_persisted_resume(
                agent,
                run_id,
                resolutions=resolutions,
                user_input=user_input,
                agent_registry=agent_registry,
            )
            return await self._execute_resume(
                plan=plan,
                snapshot=snapshot,
                user_input=user_input,
                config=run_config,
                cancel_event=cancel_event,
                user_context=user_context,
                event_sink=None,
                parent_run_id=parent_run_id,
            )

    async def resume_streamed(
        self,
        agent: Agent,
        run_id: str,
        *,
        resolutions: list[ApprovalResolution] | None = None,
        user_input: str | None = None,
        parent_run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
        user_context: Any = None,
        agent_registry: Mapping[str, Agent] | None = None,
    ) -> StreamedRunResult:
        """流式版本的持久化 `resume()`：在 per-`run_id` 锁内加载并 Fail-Fast 校验，再移交锁至后台流任务。"""
        run_config = config or RunConfig()
        await self._acquire_run_lock(run_id)
        lock_handed_off = False
        try:
            snapshot, plan = await self._load_and_validate_persisted_resume(
                agent,
                run_id,
                resolutions=resolutions,
                user_input=user_input,
                agent_registry=agent_registry,
            )
            effective_cancel = cancel_event or asyncio.Event()
            queue: asyncio.Queue[StreamEvent | BaseException | object] = asyncio.Queue()

            async def _driver() -> RunSnapshot:
                try:
                    return await self._execute_resume(
                        plan=plan,
                        snapshot=snapshot,
                        user_input=user_input,
                        config=run_config,
                        cancel_event=effective_cancel,
                        user_context=user_context,
                        event_sink=queue.put_nowait,
                        parent_run_id=parent_run_id,
                    )
                except BaseException as exc:
                    queue.put_nowait(exc)
                    raise
                finally:
                    self._release_run_lock(run_id)
                    queue.put_nowait(_STREAM_END_SENTINEL)

            task = asyncio.create_task(_driver())
            lock_handed_off = True
            return StreamedRunResult(
                queue=queue,
                task=task,
                snapshot=snapshot,
                cancel_event=effective_cancel,
            )
        finally:
            if not lock_handed_off:
                self._release_run_lock(run_id)

    def as_tool(
        self,
        agent: Agent,
        *,
        tool_name: str | None = None,
        tool_description: str | None = None,
        risk: ToolRisk | None = None,
        idempotency: ToolIdempotency = "idempotent",
    ) -> ToolSpec:
        """将专家子 `Agent` 封装为可被父 Agent 调用的标准 `ToolSpec`。

        调用时自动推导子 Agent 工具风险、扣减父级剩余 Token 预算、递增 `subagent_depth`、
        以父级 `ctx.snapshot.run_id` 作为 `parent_run_id` 透传观测链路，并在子运行未以
        `"completed"` 收口时显式抛出受控异常而非静默吞掉挂起/熔断/失败状态。
        """
        resolved_name = tool_name or f"ask_{agent.name.lower().replace(' ', '_')}"
        resolved_desc = tool_description or (
            agent.handoff_description or f"Delegate a focused subtask to the {agent.name} agent."
        )
        resolved_risk: ToolRisk = risk if risk is not None else _derive_subagent_risk(agent)

        @function_tool(
            name=resolved_name,
            description=resolved_desc,
            risk=resolved_risk,
            idempotency=idempotency,
        )
        async def _invoke_subagent(ctx: TurnContext, task: str) -> str:
            """Delegate a subtask to a sub-agent.

            Args:
                task: Clear, self-contained instruction for the sub-agent.
            """
            next_depth = ctx.snapshot.subagent_depth + 1
            if next_depth > ctx.config.max_subagent_depth:
                raise MaxSubagentDepthExceeded(
                    f"Sub-agent depth {next_depth} exceeds max_subagent_depth={ctx.config.max_subagent_depth}."
                )

            sub_config = ctx.config
            if ctx.config.max_total_tokens is not None:
                consumed = ctx.snapshot.total_input_tokens + ctx.snapshot.total_output_tokens
                remaining = ctx.config.max_total_tokens - consumed
                if remaining <= 0:
                    raise TokenBudgetExceeded(
                        f"Parent run '{ctx.snapshot.run_id}' has no remaining token budget "
                        f"before invoking sub-agent '{agent.name}' "
                        f"(consumed={consumed}, max_total_tokens={ctx.config.max_total_tokens})."
                    )
                sub_config = replace(ctx.config, max_total_tokens=remaining)

            sub_run_id = f"{ctx.snapshot.run_id}__sub_{agent.name}_{uuid.uuid4().hex[:6]}"
            sub_snapshot = await self.run(
                agent,
                task,
                run_id=sub_run_id,
                parent_run_id=ctx.snapshot.run_id,
                config=sub_config,
                cancel_event=ctx.cancel_event,
                user_context=ctx.user_context,
                subagent_depth=next_depth,
            )
            # 将子 Agent 的真实 Token 统计向上汇总，保障父快照账本完整
            ctx.snapshot.total_input_tokens += sub_snapshot.total_input_tokens
            ctx.snapshot.total_output_tokens += sub_snapshot.total_output_tokens
            ctx.snapshot.cached_input_tokens += sub_snapshot.cached_input_tokens

            if sub_snapshot.status == "completed":
                return _extract_final_output(sub_snapshot)
            if sub_snapshot.status == "failed" and sub_snapshot.termination_reason.startswith(
                "token_budget_exceeded:"
            ):
                raise TokenBudgetExceeded(
                    f"Sub-agent '{agent.name}' ({sub_snapshot.run_id}) exceeded remaining token budget: "
                    f"{sub_snapshot.termination_reason}"
                )
            if sub_snapshot.status == "paused":
                pending_summary = ", ".join(
                    f"{p.tool_name}({p.execution_key})" for p in sub_snapshot.pending_approvals
                )
                raise AgentRuntimeError(
                    f"Sub-agent '{agent.name}' paused for approval "
                    f"(sub_run_id={sub_snapshot.run_id}, reason={sub_snapshot.termination_reason}, "
                    f"pending=[{pending_summary}])."
                )
            raise AgentRuntimeError(
                f"Sub-agent '{agent.name}' did not complete "
                f"(status={sub_snapshot.status}, sub_run_id={sub_snapshot.run_id}, "
                f"reason={sub_snapshot.termination_reason})."
            )

        return _invoke_subagent

    async def _execute_resume(
        self,
        *,
        plan: _ResumePlan,
        snapshot: RunSnapshot,
        user_input: str | None,
        config: RunConfig,
        cancel_event: asyncio.Event | None,
        user_context: Any,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
    ) -> RunSnapshot:
        """执行已通过校验的 `completed` 续聊、`paused` 审批结清或 `running` 崩溃中段续跑。"""
        if plan.mode == "running":
            return await self._execute_crashed_turn_recovery(
                active_agent=plan.resolved_agent,
                snapshot=snapshot,
                config=config,
                cancel_event=cancel_event,
                user_context=user_context,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
            )

        if plan.mode == "completed":
            assert user_input is not None
            snapshot.messages.append(Message(role="user", content=user_input))
            snapshot.status = "running"
            snapshot.termination_reason = ""
            snapshot.final_output_parsed = None
            await self._save_snapshot_if_enabled(snapshot)
            return await self._execute_loop(
                agent=plan.resolved_agent,
                snapshot=snapshot,
                config=config,
                cancel_event=cancel_event,
                user_context=user_context,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                initial_run_input_guardrails=True,
                save_initial_snapshot=False,
            )

        # paused 挂起项结清阶段：仅在未交接给 _execute_loop 时由本方法 finally 负责 cleanup_run
        t_resume_start = time.perf_counter()
        active_agent = plan.resolved_agent
        turn_index = snapshot.turn_count
        ctx = TurnContext(
            snapshot=snapshot,
            agent=active_agent,
            config=config,
            last_compact_turn=snapshot.last_compact_turn,
            user_context=user_context,
            cancel_event=cancel_event,
        )
        # 记录已结清的 execution_key，即使中途抛异常也确保已落盘结果项从待审批队列移除
        resolved_keys: set[str] = set()
        handed_off_to_loop = False

        try:
            # 读取当轮既有 WAL 账本，既支持 approve 崩溃防重放，也便于 reject/provide_result 幂等补齐记录
            wal_records_by_key: dict[str, ToolExecutionRecord] = {}
            if self._session_store is not None:
                turn_records = await self._session_store.list_turn_tool_records(
                    snapshot.run_id,
                    turn_index,
                )
                wal_records_by_key = {rec.execution_key: rec for rec in turn_records}

            for pending in list(snapshot.pending_approvals):
                resolution = plan.resolutions_by_key.get(pending.execution_key)
                if resolution is None:
                    continue

                call = ToolCall(
                    id=pending.tool_call_id,
                    name=pending.tool_name,
                    arguments_json=pending.arguments_json,
                    arguments=_parse_arguments_json(pending.arguments_json),
                )
                existing_wal = wal_records_by_key.get(pending.execution_key)

                if resolution.decision == "approve":
                    spec = plan.tools_by_name[pending.tool_name]
                    if existing_wal is not None and existing_wal.state in (
                        "SUCCEEDED",
                        "FAILED",
                        "BLOCKED",
                    ):
                        # 上次 approve 执行完毕并落盘 WAL 后崩溃：直接回放绝不二次触发副作用
                        output = existing_wal.result_text or ""
                        if active_agent.tool_output_guardrails and existing_wal.state != "BLOCKED":
                            replay_eval = await self._evaluate_tool_output_guardrails(
                                ctx=ctx,
                                call=call,
                                spec=spec,
                                output=output,
                            )
                            output = self._finalize_tool_output_guardrails(
                                ctx=ctx,
                                call=call,
                                eval_result=replay_eval,
                                event_sink=event_sink,
                                parent_run_id=parent_run_id,
                            )
                        snapshot.messages.append(
                            Message(role="tool", name=call.name, tool_call_id=call.id, content=output)
                        )
                        resolved_keys.add(pending.execution_key)
                        self._emit_trace(
                            run_id=snapshot.run_id,
                            parent_run_id=parent_run_id,
                            event_type="wal_tool_replayed",
                            turn_index=turn_index,
                            agent=active_agent.name,
                            data={
                                "execution_key": pending.execution_key,
                                "tool": call.name,
                                "tool_call_id": call.id,
                                "wal_state": existing_wal.state,
                            },
                        )
                        self._emit_trace(
                            run_id=snapshot.run_id,
                            parent_run_id=parent_run_id,
                            event_type="approval_resolved",
                            turn_index=turn_index,
                            agent=active_agent.name,
                            data={
                                "execution_key": pending.execution_key,
                                "tool": call.name,
                                "tool_call_id": call.id,
                                "decision": "approve",
                                "reason": resolution.reason,
                                "replayed_from_wal": True,
                            },
                        )
                        if event_sink is not None:
                            event_sink(
                                StreamEvent(
                                    kind="tool_call_output",
                                    turn_index=turn_index,
                                    agent=active_agent.name,
                                    tool_call=call,
                                    tool_output=output,
                                )
                            )
                        continue

                    pending_record = ToolExecutionRecord(
                        execution_key=pending.execution_key,
                        run_id=snapshot.run_id,
                        turn_index=turn_index,
                        tool_call_id=call.id,
                        tool_name=call.name,
                        args_json=call.arguments_json,
                        idempotency=spec.idempotency,
                        state="PENDING",
                    )
                    if self._session_store is not None:
                        try_claim = getattr(self._session_store, "try_claim_tool_pending", None)
                        if callable(try_claim):
                            claimed = await try_claim(
                                pending_record,
                                allow_overwrite_states=("UNCERTAIN",),
                            )
                            if not claimed:
                                loader = getattr(self._session_store, "load_tool_record", None)
                                latest_wal: ToolExecutionRecord | None = (
                                    await loader(pending.execution_key) if callable(loader) else None
                                )
                                if latest_wal is not None and latest_wal.state in (
                                    "SUCCEEDED",
                                    "FAILED",
                                    "BLOCKED",
                                ):
                                    output = latest_wal.result_text or ""
                                    if (
                                        active_agent.tool_output_guardrails
                                        and latest_wal.state != "BLOCKED"
                                    ):
                                        replay_eval = await self._evaluate_tool_output_guardrails(
                                            ctx=ctx,
                                            call=call,
                                            spec=spec,
                                            output=output,
                                        )
                                        output = self._finalize_tool_output_guardrails(
                                            ctx=ctx,
                                            call=call,
                                            eval_result=replay_eval,
                                            event_sink=event_sink,
                                            parent_run_id=parent_run_id,
                                        )
                                    snapshot.messages.append(
                                        Message(
                                            role="tool",
                                            name=call.name,
                                            tool_call_id=call.id,
                                            content=output,
                                        )
                                    )
                                    resolved_keys.add(pending.execution_key)
                                    self._emit_trace(
                                        run_id=snapshot.run_id,
                                        parent_run_id=parent_run_id,
                                        event_type="wal_tool_replayed",
                                        turn_index=turn_index,
                                        agent=active_agent.name,
                                        data={
                                            "execution_key": pending.execution_key,
                                            "tool": call.name,
                                            "tool_call_id": call.id,
                                            "wal_state": latest_wal.state,
                                        },
                                    )
                                    self._emit_trace(
                                        run_id=snapshot.run_id,
                                        parent_run_id=parent_run_id,
                                        event_type="approval_resolved",
                                        turn_index=turn_index,
                                        agent=active_agent.name,
                                        data={
                                            "execution_key": pending.execution_key,
                                            "tool": call.name,
                                            "tool_call_id": call.id,
                                            "decision": "approve",
                                            "reason": resolution.reason,
                                            "replayed_from_wal": True,
                                        },
                                    )
                                    if event_sink is not None:
                                        event_sink(
                                            StreamEvent(
                                                kind="tool_call_output",
                                                turn_index=turn_index,
                                                agent=active_agent.name,
                                                tool_call=call,
                                                tool_output=output,
                                            )
                                        )
                                    continue
                                raise UserError(
                                    f"Tool execution '{pending.execution_key}' is already being "
                                    "executed concurrently."
                                )
                        else:
                            await self._record_tool_pending(
                                snapshot=snapshot,
                                turn_index=turn_index,
                                call=call,
                                spec=spec,
                            )

                    # 跳过已通过的前置 tool_guardrails，避免重复触发 pause 死循环；仍受超时、输出护栏与 after_tool 保护
                    raw_output, elapsed_ms, is_error, timed_out, error_type = (
                        await self._invoke_tool_with_timeout(
                            ctx=ctx,
                            call=call,
                            spec=spec,
                            event_sink=event_sink,
                        )
                    )
                    # 先纯计算输出护栏，确保未脱敏原文零触盘 WAL
                    eval_result = await self._evaluate_tool_output_guardrails(
                        ctx=ctx,
                        call=call,
                        spec=spec,
                        output=raw_output,
                    )
                    wal_final_state: ToolExecState = (
                        "BLOCKED"
                        if eval_result.hard_blocked
                        else ("FAILED" if is_error else "SUCCEEDED")
                    )
                    await self._update_tool_state(
                        execution_key=pending.execution_key,
                        state=wal_final_state,
                        result_text=eval_result.output,
                    )
                    output = self._finalize_tool_output_guardrails(
                        ctx=ctx,
                        call=call,
                        eval_result=eval_result,
                        event_sink=event_sink,
                        parent_run_id=parent_run_id,
                    )
                    output = await self._middleware_chain.run_after_tool(ctx, call, output)
                    ref_id = extract_offload_ref_id(output)
                    if output != eval_result.output or ref_id is not None:
                        await self._update_tool_state(
                            execution_key=pending.execution_key,
                            state=wal_final_state,
                            result_text=output,
                            offload_ref_id=ref_id,
                        )
                    snapshot.messages.append(
                        Message(role="tool", name=call.name, tool_call_id=call.id, content=output)
                    )
                    resolved_keys.add(pending.execution_key)

                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="approval_resolved",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={
                            "execution_key": pending.execution_key,
                            "tool": call.name,
                            "tool_call_id": call.id,
                            "decision": "approve",
                            "reason": resolution.reason,
                        },
                    )
                    tool_trace_data: dict[str, Any] = {
                        "tool": call.name,
                        "tool_call_id": call.id,
                        "output_chars": len(output),
                    }
                    if timed_out:
                        tool_trace_data["timed_out"] = True
                        tool_trace_data["error_type"] = "ToolTimeoutError"
                    elif error_type is not None:
                        tool_trace_data["error_type"] = error_type
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="tool_error" if is_error else "tool_call",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        latency_ms=elapsed_ms,
                        data=tool_trace_data,
                    )
                    if event_sink is not None:
                        event_sink(
                            StreamEvent(
                                kind="tool_call_output",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                tool_call=call,
                                tool_output=output,
                            )
                        )
                elif resolution.decision == "reject":
                    output = (
                        f"Tool call '{call.name}' rejected by human approval: {resolution.reason}"
                        if resolution.reason
                        else f"Tool call '{call.name}' rejected by human approval."
                    )
                    if self._session_store is not None:
                        if existing_wal is None:
                            maybe_spec = plan.tools_by_name.get(pending.tool_name)
                            await self._session_store.record_tool_pending(
                                ToolExecutionRecord(
                                    execution_key=pending.execution_key,
                                    run_id=snapshot.run_id,
                                    turn_index=turn_index,
                                    tool_call_id=call.id,
                                    tool_name=call.name,
                                    args_json=call.arguments_json,
                                    idempotency=(
                                        maybe_spec.idempotency
                                        if maybe_spec is not None
                                        else "non_idempotent"
                                    ),
                                    state="PENDING",
                                )
                            )
                        await self._update_tool_state(
                            execution_key=pending.execution_key,
                            state="BLOCKED",
                            result_text=output,
                        )
                    snapshot.messages.append(
                        Message(role="tool", name=call.name, tool_call_id=call.id, content=output)
                    )
                    resolved_keys.add(pending.execution_key)
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="approval_resolved",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={
                            "execution_key": pending.execution_key,
                            "tool": call.name,
                            "tool_call_id": call.id,
                            "decision": "reject",
                            "reason": resolution.reason,
                        },
                    )
                    if event_sink is not None:
                        event_sink(
                            StreamEvent(
                                kind="tool_call_output",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                tool_call=call,
                                tool_output=output,
                            )
                        )
                else:
                    assert resolution.result_text is not None
                    output = resolution.result_text
                    if self._session_store is not None:
                        if existing_wal is None:
                            maybe_spec = plan.tools_by_name.get(pending.tool_name)
                            await self._session_store.record_tool_pending(
                                ToolExecutionRecord(
                                    execution_key=pending.execution_key,
                                    run_id=snapshot.run_id,
                                    turn_index=turn_index,
                                    tool_call_id=call.id,
                                    tool_name=call.name,
                                    args_json=call.arguments_json,
                                    idempotency=(
                                        maybe_spec.idempotency
                                        if maybe_spec is not None
                                        else "non_idempotent"
                                    ),
                                    state="PENDING",
                                )
                            )
                        await self._update_tool_state(
                            execution_key=pending.execution_key,
                            state="SUCCEEDED",
                            result_text=output,
                        )
                    snapshot.messages.append(
                        Message(role="tool", name=call.name, tool_call_id=call.id, content=output)
                    )
                    resolved_keys.add(pending.execution_key)
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="approval_resolved",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={
                            "execution_key": pending.execution_key,
                            "tool": call.name,
                            "tool_call_id": call.id,
                            "decision": "provide_result",
                            "reason": resolution.reason,
                        },
                    )
                    if event_sink is not None:
                        event_sink(
                            StreamEvent(
                                kind="tool_call_output",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                tool_call=call,
                                tool_output=output,
                            )
                        )

            snapshot.pending_approvals = [
                p for p in snapshot.pending_approvals if p.execution_key not in resolved_keys
            ]
            snapshot.last_compact_turn = ctx.last_compact_turn

            # 部分裁决：仍有待批项时维持 paused 状态、落盘快照并立即返回（不调用模型）
            if snapshot.pending_approvals:
                pause_reason = (
                    f"uncertain_recovery:{','.join(p.tool_name for p in snapshot.pending_approvals)}"
                    if any(p.kind == "uncertain_recovery" for p in snapshot.pending_approvals)
                    else f"pending_approval:{','.join(p.tool_name for p in snapshot.pending_approvals)}"
                )
                snapshot.status = "paused"
                snapshot.termination_reason = pause_reason
                await self._save_snapshot_if_enabled(snapshot)
                self._emit_trace(
                    run_id=snapshot.run_id,
                    parent_run_id=parent_run_id,
                    event_type="paused",
                    turn_index=turn_index,
                    agent=active_agent.name,
                    data={
                        "pending_count": len(snapshot.pending_approvals),
                        "pending_keys": [p.execution_key for p in snapshot.pending_approvals],
                        "tools": [p.tool_name for p in snapshot.pending_approvals],
                        "reason": pause_reason,
                    },
                )
                if event_sink is not None:
                    event_sink(
                        StreamEvent(
                            kind="paused",
                            turn_index=turn_index,
                            agent=active_agent.name,
                            reason=pause_reason,
                            snapshot=snapshot,
                        )
                    )
                self._emit_run_end(
                    snapshot=snapshot,
                    t_run_start=t_resume_start,
                    agent_name=active_agent.name,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    emit_stream_event=True,
                )
                return snapshot

            # 全部挂起项已结清：切回 running 并落盘检查点，离开本层 try/except 后再进入主循环，
            # 防止 _execute_loop 抛出的受控异常被本层 except 二次捕获与重复记录 Trace
            snapshot.status = "running"
            snapshot.termination_reason = ""
            await self._save_snapshot_if_enabled(snapshot)
            handed_off_to_loop = True
        except TokenBudgetExceeded as exc:
            snapshot.pending_approvals = [
                p for p in snapshot.pending_approvals if p.execution_key not in resolved_keys
            ]
            snapshot.last_compact_turn = ctx.last_compact_turn
            snapshot.status = "failed"
            snapshot.termination_reason = f"token_budget_exceeded:{exc}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="token_budget_exceeded",
                turn_index=turn_index,
                agent=active_agent.name,
                data={
                    "consumed_tokens": snapshot.total_input_tokens + snapshot.total_output_tokens,
                    "max_total_tokens": config.max_total_tokens,
                    "error": str(exc),
                },
            )
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=not self._raise_on_limit,
            )
            if self._raise_on_limit:
                raise
            return snapshot
        except DoomLoopDetected as exc:
            snapshot.pending_approvals = [
                p for p in snapshot.pending_approvals if p.execution_key not in resolved_keys
            ]
            snapshot.last_compact_turn = ctx.last_compact_turn
            snapshot.status = "failed"
            snapshot.termination_reason = f"doom_loop_detected:{exc}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="doom_loop_detected",
                turn_index=turn_index,
                agent=active_agent.name,
                data={"threshold": config.doom_loop_threshold, "error": str(exc)},
            )
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=not self._raise_on_limit,
            )
            if self._raise_on_limit:
                raise
            return snapshot
        except GuardrailTripwireTriggered as exc:
            snapshot.pending_approvals = [
                p for p in snapshot.pending_approvals if p.execution_key not in resolved_keys
            ]
            snapshot.last_compact_turn = ctx.last_compact_turn
            if snapshot.status != "tripped":
                snapshot.status = "tripped"
                snapshot.termination_reason = (
                    f"{exc.stage}_guardrail:{exc.guardrail_name}:{exc.reason}"
                    if exc.reason
                    else f"{exc.stage}_guardrail:{exc.guardrail_name}"
                )
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=False,
            )
            raise
        except asyncio.CancelledError:
            snapshot.pending_approvals = [
                p for p in snapshot.pending_approvals if p.execution_key not in resolved_keys
            ]
            snapshot.last_compact_turn = ctx.last_compact_turn
            snapshot.status = "cancelled"
            snapshot.termination_reason = "cancelled_by_task"
            await self._save_cancelled_snapshot_best_effort(snapshot)
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=False,
            )
            raise
        finally:
            if not handed_off_to_loop:
                snapshot.last_compact_turn = ctx.last_compact_turn
                await self._middleware_chain.cleanup_run(snapshot.run_id)

        return await self._execute_loop(
            agent=active_agent,
            snapshot=snapshot,
            config=config,
            cancel_event=cancel_event,
            user_context=user_context,
            event_sink=event_sink,
            parent_run_id=parent_run_id,
            initial_run_input_guardrails=False,
            save_initial_snapshot=False,
        )

    async def _execute_crashed_turn_recovery(
        self,
        *,
        active_agent: Agent,
        snapshot: RunSnapshot,
        config: RunConfig,
        cancel_event: asyncio.Event | None,
        user_context: Any,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
    ) -> RunSnapshot:
        """执行 Branch C（`status=="running"`）崩溃中段续跑：核对 WAL、回放/补跑/防重放后推进主循环。"""
        unpaired = find_unpaired_assistant_turn(snapshot.messages)
        if unpaired is None:
            # 崩溃发生于模型流中或 Post-turn 之后：历史工具已配齐，直接衔接下一轮模型推理
            return await self._execute_loop(
                agent=active_agent,
                snapshot=snapshot,
                config=config,
                cancel_event=cancel_event,
                user_context=user_context,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                initial_run_input_guardrails=False,
                save_initial_snapshot=False,
            )

        assert self._session_store is not None
        assistant_msg, already_paired_ids = unpaired
        t_resume_start = time.perf_counter()
        turn_index = snapshot.turn_count
        ctx = TurnContext(
            snapshot=snapshot,
            agent=active_agent,
            config=config,
            last_compact_turn=snapshot.last_compact_turn,
            user_context=user_context,
            cancel_event=cancel_event,
        )
        handed_off_to_loop = False
        next_agent: Agent = active_agent
        next_run_input_guardrails = False

        try:
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="wal_recovery_start",
                turn_index=turn_index,
                agent=active_agent.name,
                data={
                    "policy": config.resume_uncertain_policy,
                    "tool_call_count": len(assistant_msg.tool_calls),
                    "already_paired_count": len(already_paired_ids),
                },
            )
            turn_records = await self._session_store.list_turn_tool_records(
                snapshot.run_id,
                turn_index,
            )
            recovery_plan = plan_crashed_turn_recovery(
                snapshot,
                active_agent,
                turn_records,
                config,
                assistant_message=assistant_msg,
                already_paired_ids=already_paired_ids,
            )

            # 按原始索引收集本轮需追加的 role="tool" 消息与挂起项，保证严格 0..N-1 顺序回写
            tool_outputs_by_index: dict[int, tuple[ToolCall, str]] = {}
            pending_by_index: dict[int, PendingApproval] = {}
            rerun_actions: list[tuple[int, ToolCall, ToolSpec, bool]] = []
            handoff_actions: list[tuple[int, ToolCall, Handoff]] = []

            for action in recovery_plan.actions:
                if action.kind == "already_in_messages":
                    continue
                if action.kind == "unknown":
                    err_text = (
                        f"Error: tool '{action.call.name}' is not registered on "
                        f"agent '{active_agent.name}'."
                    )
                    tool_outputs_by_index[action.index] = (action.call, err_text)
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="tool_error",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={"tool": action.call.name, "error": err_text},
                    )
                elif action.kind == "replay_wal":
                    replay_text = action.replay_text or ""
                    if (
                        active_agent.tool_output_guardrails
                        and action.wal_state != "BLOCKED"
                        and action.spec is not None
                    ):
                        replay_eval = await self._evaluate_tool_output_guardrails(
                            ctx=ctx,
                            call=action.call,
                            spec=action.spec,
                            output=replay_text,
                        )
                        replay_text = self._finalize_tool_output_guardrails(
                            ctx=ctx,
                            call=action.call,
                            eval_result=replay_eval,
                            event_sink=event_sink,
                            parent_run_id=parent_run_id,
                        )
                    tool_outputs_by_index[action.index] = (action.call, replay_text)
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="wal_tool_replayed",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={
                            "execution_key": action.execution_key,
                            "tool": action.call.name,
                            "tool_call_id": action.call.id,
                            "wal_state": action.wal_state,
                        },
                    )
                elif action.kind == "uncertain_pause":
                    await self._update_tool_state(
                        execution_key=action.execution_key,
                        state="UNCERTAIN",
                    )
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="wal_tool_uncertain",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={
                            "execution_key": action.execution_key,
                            "tool": action.call.name,
                            "tool_call_id": action.call.id,
                            "policy": "pause",
                        },
                    )
                    pending_by_index[action.index] = PendingApproval(
                        execution_key=action.execution_key,
                        tool_call_id=action.call.id,
                        tool_name=action.call.name,
                        arguments_json=action.call.arguments_json,
                        kind="uncertain_recovery",
                        reason=format_uncertain_pause_reason(action.call, action.execution_key),
                    )
                elif action.kind == "uncertain_inspect":
                    warning = format_uncertain_inspect_warning(action.call, action.execution_key)
                    await self._update_tool_state(
                        execution_key=action.execution_key,
                        state="UNCERTAIN",
                        result_text=warning,
                    )
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="wal_tool_uncertain",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={
                            "execution_key": action.execution_key,
                            "tool": action.call.name,
                            "tool_call_id": action.call.id,
                            "policy": "inspect",
                        },
                    )
                    tool_outputs_by_index[action.index] = (action.call, warning)
                elif action.kind == "defer_after_uncertain":
                    if config.resume_uncertain_policy == "pause":
                        pending_by_index[action.index] = PendingApproval(
                            execution_key=action.execution_key,
                            tool_call_id=action.call.id,
                            tool_name=action.call.name,
                            arguments_json=action.call.arguments_json,
                            kind="approval",
                            reason=(
                                "Deferred due to prior uncertain non-idempotent tool in "
                                f"turn {turn_index}."
                            ),
                        )
                    else:
                        tool_outputs_by_index[action.index] = (
                            action.call,
                            format_deferred_after_uncertain_warning(action.call),
                        )
                elif action.kind == "rerun":
                    assert action.spec is not None
                    rerun_actions.append(
                        (action.index, action.call, action.spec, action.had_pending_record)
                    )
                elif action.kind == "handoff":
                    assert action.handoff is not None
                    handoff_actions.append((action.index, action.call, action.handoff))

            # 安全补跑需重新执行的工具（遇 paused 冻结后续非只读 -> 原序读写屏障分段 -> 后置治理）
            if rerun_actions:
                rerun_slots: list[tuple[_ToolSlot, bool]] = [
                    (_ToolSlot(index=idx, call=call, spec=spec), had_pending)
                    for idx, call, spec, had_pending in rerun_actions
                ]
                first_paused_tool: str | None = (
                    pending_by_index[min(pending_by_index)].tool_name if pending_by_index else None
                )

                for slot, _ in rerun_slots:
                    if cancel_event is not None and cancel_event.is_set():
                        slot.state = "skipped"
                        slot.output = "Tool execution skipped: run was cancelled."
                        slot.is_error = True
                        continue

                    slot.call = await self._middleware_chain.run_before_tool(ctx, slot.call, slot.spec)
                    for gr in active_agent.tool_guardrails:
                        decision = await gr.check(slot.call, slot.spec, snapshot)
                        if not decision.tripwire:
                            continue
                        if decision.metadata.get("action") == "pause":
                            if first_paused_tool is None:
                                first_paused_tool = slot.call.name
                            pending_by_index[slot.index] = PendingApproval(
                                execution_key=make_execution_key(
                                    snapshot.run_id, turn_index, slot.call.id
                                ),
                                tool_call_id=slot.call.id,
                                tool_name=slot.call.name,
                                arguments_json=slot.call.arguments_json,
                                kind="approval",
                                reason=decision.reason,
                            )
                            slot.state = "paused"
                            break

                        self._emit_guardrail_tripwire(
                            snapshot=snapshot,
                            turn_index=turn_index,
                            agent_name=active_agent.name,
                            stage="tool_input",
                            guardrail_name=gr.name,
                            decision=decision,
                            event_sink=event_sink,
                            parent_run_id=parent_run_id,
                            tool_call=slot.call,
                            extra_data={"tool": slot.call.name, "tool_call_id": slot.call.id},
                        )
                        if self._raise_on_guardrail:
                            raise GuardrailTripwireTriggered(gr.name, "tool_input", decision.reason)
                        slot.state = "blocked"
                        slot.output = (
                            f"Tool blocked by guardrail '{gr.name}': {decision.reason}"
                            if decision.reason
                            else f"Tool blocked by guardrail '{gr.name}'."
                        )
                        slot.is_error = True
                        exec_key = make_execution_key(snapshot.run_id, turn_index, slot.call.id)
                        await self._record_tool_pending(
                            snapshot=snapshot,
                            turn_index=turn_index,
                            call=slot.call,
                            spec=slot.spec,
                        )
                        await self._update_tool_state(
                            execution_key=exec_key,
                            state="BLOCKED",
                            result_text=slot.output,
                        )
                        break

                    if (
                        slot.state == "pending_exec"
                        and first_paused_tool is not None
                        and slot.spec.risk != "read_only"
                    ):
                        pending_by_index[slot.index] = PendingApproval(
                            execution_key=make_execution_key(
                                snapshot.run_id, turn_index, slot.call.id
                            ),
                            tool_call_id=slot.call.id,
                            tool_name=slot.call.name,
                            arguments_json=slot.call.arguments_json,
                            kind="approval",
                            reason=(
                                f"Deferred due to prior paused tool '{first_paused_tool}' "
                                f"in turn {turn_index}."
                            ),
                        )
                        slot.state = "paused"

                async def _exec_rerun_slot(slot: _ToolSlot) -> None:
                    if cancel_event is not None and cancel_event.is_set():
                        slot.state = "skipped"
                        slot.output = "Tool execution skipped: run was cancelled."
                        slot.is_error = True
                        return
                    exec_key = make_execution_key(snapshot.run_id, turn_index, slot.call.id)
                    await self._record_tool_pending(
                        snapshot=snapshot,
                        turn_index=turn_index,
                        call=slot.call,
                        spec=slot.spec,
                    )
                    output, elapsed_ms, is_error, timed_out, error_type = (
                        await self._invoke_tool_with_timeout(
                            ctx=ctx,
                            call=slot.call,
                            spec=slot.spec,
                            event_sink=event_sink,
                        )
                    )
                    eval_result = await self._evaluate_tool_output_guardrails(
                        ctx=ctx,
                        call=slot.call,
                        spec=slot.spec,
                        output=output,
                    )
                    wal_state: ToolExecState = (
                        "BLOCKED"
                        if eval_result.hard_blocked
                        else ("FAILED" if is_error else "SUCCEEDED")
                    )
                    await self._update_tool_state(
                        execution_key=exec_key,
                        state=wal_state,
                        result_text=eval_result.output,
                    )
                    slot.state = "executed"
                    slot.output = eval_result.output
                    slot.output_eval = eval_result
                    slot.elapsed_ms = elapsed_ms
                    slot.is_error = is_error
                    slot.timed_out = timed_out
                    slot.error_type = error_type

                for is_concurrent, segment in _build_execution_segments(
                    [slot for slot, _ in rerun_slots]
                ):
                    if is_concurrent:
                        await asyncio.gather(*(_exec_rerun_slot(slot) for slot in segment))
                    else:
                        await _exec_rerun_slot(segment[0])

                for slot, had_pending in rerun_slots:
                    if slot.state == "paused":
                        continue
                    if slot.state in ("blocked", "skipped"):
                        tool_outputs_by_index[slot.index] = (slot.call, slot.output)
                        if slot.state == "skipped":
                            self._emit_trace(
                                run_id=snapshot.run_id,
                                parent_run_id=parent_run_id,
                                event_type="tool_error",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                latency_ms=0.0,
                                data={
                                    "tool": slot.call.name,
                                    "tool_call_id": slot.call.id,
                                    "output_chars": len(slot.output),
                                },
                            )
                        continue

                    assert slot.output_eval is not None
                    wal_state_final: ToolExecState = (
                        "BLOCKED"
                        if slot.output_eval.hard_blocked
                        else ("FAILED" if slot.is_error else "SUCCEEDED")
                    )
                    output = self._finalize_tool_output_guardrails(
                        ctx=ctx,
                        call=slot.call,
                        eval_result=slot.output_eval,
                        event_sink=event_sink,
                        parent_run_id=parent_run_id,
                    )
                    output = await self._middleware_chain.run_after_tool(ctx, slot.call, output)
                    exec_key = make_execution_key(snapshot.run_id, turn_index, slot.call.id)
                    ref_id = extract_offload_ref_id(output)
                    if output != slot.output_eval.output or ref_id is not None:
                        await self._update_tool_state(
                            execution_key=exec_key,
                            state=wal_state_final,
                            result_text=output,
                            offload_ref_id=ref_id,
                        )
                    tool_outputs_by_index[slot.index] = (slot.call, output)
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="wal_tool_retried",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        latency_ms=slot.elapsed_ms,
                        data={
                            "execution_key": exec_key,
                            "tool": slot.call.name,
                            "tool_call_id": slot.call.id,
                            "had_pending_record": had_pending,
                            "is_error": slot.is_error,
                            "output_chars": len(output),
                        },
                    )
                    trace_data: dict[str, Any] = {
                        "tool": slot.call.name,
                        "tool_call_id": slot.call.id,
                        "output_chars": len(output),
                    }
                    if slot.timed_out:
                        trace_data["timed_out"] = True
                        trace_data["error_type"] = "ToolTimeoutError"
                    elif slot.error_type is not None:
                        trace_data["error_type"] = slot.error_type
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="tool_error" if slot.is_error else "tool_call",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        latency_ms=slot.elapsed_ms,
                        data=trace_data,
                    )

            pending_list = [pending_by_index[idx] for idx in sorted(pending_by_index)]

            # 若存在挂起项，推迟同轮 Handoff 以保持 tool_call_id 严格配对，再按 0..N-1 原序回写
            if pending_list:
                for idx, ho_call, _ in handoff_actions:
                    tool_outputs_by_index[idx] = (
                        ho_call,
                        "Handoff deferred: another tool call in this turn requires "
                        "human approval or recovery resolution first.",
                    )
                for idx in sorted(tool_outputs_by_index):
                    call, out_text = tool_outputs_by_index[idx]
                    snapshot.messages.append(
                        Message(role="tool", name=call.name, tool_call_id=call.id, content=out_text)
                    )
                    if event_sink is not None:
                        event_sink(
                            StreamEvent(
                                kind="tool_call_output",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                tool_call=call,
                                tool_output=out_text,
                            )
                        )

                snapshot.pending_approvals.extend(pending_list)
                pause_reason = (
                    f"uncertain_recovery:{','.join(p.tool_name for p in pending_list)}"
                    if any(p.kind == "uncertain_recovery" for p in pending_list)
                    else f"pending_approval:{','.join(p.tool_name for p in pending_list)}"
                )
                snapshot.status = "paused"
                snapshot.termination_reason = pause_reason
                snapshot.last_compact_turn = ctx.last_compact_turn
                await self._save_snapshot_if_enabled(snapshot)
                self._emit_trace(
                    run_id=snapshot.run_id,
                    parent_run_id=parent_run_id,
                    event_type="paused",
                    turn_index=turn_index,
                    agent=active_agent.name,
                    data={
                        "pending_count": len(snapshot.pending_approvals),
                        "pending_keys": [p.execution_key for p in snapshot.pending_approvals],
                        "tools": [p.tool_name for p in snapshot.pending_approvals],
                        "reason": pause_reason,
                    },
                )
                if event_sink is not None:
                    event_sink(
                        StreamEvent(
                            kind="paused",
                            turn_index=turn_index,
                            agent=active_agent.name,
                            reason=pause_reason,
                            snapshot=snapshot,
                        )
                    )
                self._emit_run_end(
                    snapshot=snapshot,
                    t_run_start=t_resume_start,
                    agent_name=active_agent.name,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    emit_stream_event=True,
                )
                return snapshot

            # 无挂起项：严格按 0..N-1 原序将已产出工具消息回写至 snapshot.messages
            for idx in sorted(tool_outputs_by_index):
                call, out_text = tool_outputs_by_index[idx]
                snapshot.messages.append(
                    Message(role="tool", name=call.name, tool_call_id=call.id, content=out_text)
                )
                if event_sink is not None:
                    event_sink(
                        StreamEvent(
                            kind="tool_call_output",
                            turn_index=turn_index,
                            agent=active_agent.name,
                            tool_call=call,
                            tool_output=out_text,
                        )
                    )

            # 按常规规则处理同轮可能存在的 Handoff 调用
            if handoff_actions:
                if snapshot.handoff_count >= config.max_handoffs:
                    for _, ho_call, _ in handoff_actions:
                        snapshot.messages.append(
                            Message(
                                role="tool",
                                name=ho_call.name,
                                tool_call_id=ho_call.id,
                                content=f"Handoff blocked: max_handoffs={config.max_handoffs} reached.",
                            )
                        )
                    snapshot.status = "failed"
                    snapshot.termination_reason = f"max_handoffs_exceeded:{config.max_handoffs}"
                    snapshot.last_compact_turn = ctx.last_compact_turn
                    await self._save_snapshot_if_enabled(snapshot)
                    self._emit_run_end(
                        snapshot=snapshot,
                        t_run_start=t_resume_start,
                        agent_name=active_agent.name,
                        event_sink=event_sink,
                        parent_run_id=parent_run_id,
                        emit_stream_event=not self._raise_on_limit,
                    )
                    if self._raise_on_limit:
                        raise MaxHandoffsExceeded(
                            f"Run '{snapshot.run_id}' exceeded max_handoffs={config.max_handoffs}."
                        )
                    return snapshot

                _, primary_call, primary_handoff = handoff_actions[0]
                for _, extra_call, _ in handoff_actions[1:]:
                    snapshot.messages.append(
                        Message(
                            role="tool",
                            name=extra_call.name,
                            tool_call_id=extra_call.id,
                            content=(
                                f"Multiple handoffs requested in one turn; ignored '{extra_call.name}' "
                                f"because '{primary_call.name}' was already selected."
                            ),
                        )
                    )
                try:
                    target_agent = await primary_handoff.on_invoke_handoff(
                        ctx, primary_call.arguments
                    )
                except ModelBehaviorError as exc:
                    snapshot.messages.append(
                        Message(
                            role="tool",
                            name=primary_call.name,
                            tool_call_id=primary_call.id,
                            content=f"Handoff error: {exc}",
                        )
                    )
                else:
                    snapshot.handoff_count += 1
                    snapshot.messages.append(
                        Message(
                            role="tool",
                            name=primary_call.name,
                            tool_call_id=primary_call.id,
                            content=json.dumps({"assistant": target_agent.name}, ensure_ascii=False),
                        )
                    )
                    if primary_handoff.input_filter is not None:
                        filtered = primary_handoff.input_filter(
                            HandoffInputData(
                                source_agent=active_agent.name,
                                target_agent=target_agent.name,
                                messages=list(snapshot.messages),
                            )
                        )
                        snapshot.messages = list(filtered)
                    self._emit_trace(
                        run_id=snapshot.run_id,
                        parent_run_id=parent_run_id,
                        event_type="handoff",
                        turn_index=turn_index,
                        agent=active_agent.name,
                        data={"from_agent": active_agent.name, "to_agent": target_agent.name},
                    )
                    if event_sink is not None:
                        event_sink(
                            StreamEvent(
                                kind="handoff",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                tool_call=primary_call,
                                target_agent=target_agent.name,
                            )
                        )
                    next_agent = target_agent
                    snapshot.active_agent = target_agent.name
                    next_run_input_guardrails = config.run_handoff_input_guardrails

            snapshot.last_compact_turn = ctx.last_compact_turn
            await self._save_snapshot_if_enabled(snapshot)
            handed_off_to_loop = True
        except TokenBudgetExceeded as exc:
            snapshot.last_compact_turn = ctx.last_compact_turn
            snapshot.status = "failed"
            snapshot.termination_reason = f"token_budget_exceeded:{exc}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="token_budget_exceeded",
                turn_index=turn_index,
                agent=active_agent.name,
                data={
                    "consumed_tokens": snapshot.total_input_tokens + snapshot.total_output_tokens,
                    "max_total_tokens": config.max_total_tokens,
                    "error": str(exc),
                },
            )
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=not self._raise_on_limit,
            )
            if self._raise_on_limit:
                raise
            return snapshot
        except DoomLoopDetected as exc:
            snapshot.last_compact_turn = ctx.last_compact_turn
            snapshot.status = "failed"
            snapshot.termination_reason = f"doom_loop_detected:{exc}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="doom_loop_detected",
                turn_index=turn_index,
                agent=active_agent.name,
                data={"threshold": config.doom_loop_threshold, "error": str(exc)},
            )
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=not self._raise_on_limit,
            )
            if self._raise_on_limit:
                raise
            return snapshot
        except GuardrailTripwireTriggered as exc:
            snapshot.last_compact_turn = ctx.last_compact_turn
            if snapshot.status != "tripped":
                snapshot.status = "tripped"
                snapshot.termination_reason = (
                    f"{exc.stage}_guardrail:{exc.guardrail_name}:{exc.reason}"
                    if exc.reason
                    else f"{exc.stage}_guardrail:{exc.guardrail_name}"
                )
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=False,
            )
            raise
        except asyncio.CancelledError:
            snapshot.last_compact_turn = ctx.last_compact_turn
            snapshot.status = "cancelled"
            snapshot.termination_reason = "cancelled_by_task"
            await self._save_cancelled_snapshot_best_effort(snapshot)
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_resume_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=False,
            )
            raise
        finally:
            if not handed_off_to_loop:
                snapshot.last_compact_turn = ctx.last_compact_turn
                await self._middleware_chain.cleanup_run(snapshot.run_id)

        return await self._execute_loop(
            agent=next_agent,
            snapshot=snapshot,
            config=config,
            cancel_event=cancel_event,
            user_context=user_context,
            event_sink=event_sink,
            parent_run_id=parent_run_id,
            initial_run_input_guardrails=next_run_input_guardrails,
            save_initial_snapshot=False,
        )

    async def _execute_loop(
        self,
        *,
        agent: Agent,
        snapshot: RunSnapshot,
        config: RunConfig,
        cancel_event: asyncio.Event | None,
        user_context: Any,
        event_sink: _EventSink | None,
        parent_run_id: str | None = None,
        initial_run_input_guardrails: bool = True,
        save_initial_snapshot: bool = False,
    ) -> RunSnapshot:
        """统一主循环：驱动输入护栏、中间件、流式推理、分级工具/Handoff 执行、输出护栏与双检查点落盘。"""
        t_run_start = time.perf_counter()
        active_agent = agent
        # 按当前 active_agent 计数的结构化输出自愈重试轮次；Handoff 切换 Agent 时清零
        validation_retries = 0
        # 协程栈局部状态：控制本轮是否需要触发输入护栏（初跑/续聊及按配置 Handoff 后置 True）
        should_run_input_guardrails = initial_run_input_guardrails
        # 本运行作用域内缓存已编译的 OutputSchema，避免同 Agent 多轮重复构建
        compiled_output_type: Any = None
        output_schema: OutputSchema | None = None
        # 标记是否已在循环内落盘终态/挂起检查点，避免退出循环后重复写入同一快照
        terminal_saved = False

        self._emit_trace(
            run_id=snapshot.run_id,
            parent_run_id=parent_run_id,
            event_type="run_start",
            turn_index=snapshot.turn_count,
            agent=active_agent.name,
            data={"subagent_depth": snapshot.subagent_depth, "model": active_agent.model},
        )

        if config.max_duration_sec is not None and config.max_duration_sec <= 0:
            raise UserError(
                f"RunConfig.max_duration_sec must be > 0, got {config.max_duration_sec}."
            )

        try:
            async with (
                asyncio.timeout(config.max_duration_sec)
                if config.max_duration_sec is not None
                else contextlib.nullcontext()
            ):
                # 初始检查点：保底应对首轮流中崩溃，使 run_id 立即可被恢复查询
                if save_initial_snapshot:
                    await self._save_snapshot_if_enabled(snapshot)

                while True:
                    if cancel_event is not None and cancel_event.is_set():
                        snapshot.status = "cancelled"
                        snapshot.termination_reason = "cancelled_by_event"
                        break

                    if snapshot.turn_count >= config.max_turns:
                        snapshot.status = "failed"
                        snapshot.termination_reason = f"max_turns_exceeded:{config.max_turns}"
                        if self._raise_on_limit:
                            await self._save_snapshot_if_enabled(snapshot)
                            self._emit_run_end(
                                snapshot=snapshot,
                                t_run_start=t_run_start,
                                agent_name=active_agent.name,
                                event_sink=event_sink,
                                parent_run_id=parent_run_id,
                                emit_stream_event=False,
                            )
                            raise MaxTurnsExceeded(
                                f"Run '{snapshot.run_id}' exceeded max_turns={config.max_turns}."
                            )
                        break

                    # 每轮调用模型前编译当前 active_agent.output_type，非法类型立即 Fail-Fast 抛 UserError
                    if active_agent.output_type is None:
                        compiled_output_type = None
                        output_schema = None
                    elif active_agent.output_type is not compiled_output_type or output_schema is None:
                        output_schema = build_output_schema(active_agent.output_type)
                        compiled_output_type = active_agent.output_type

                    snapshot.turn_count += 1
                    snapshot.active_agent = active_agent.name
                    turn_index = snapshot.turn_count
                    # 从 snapshot 继承上次压缩轮次，避免每轮新建 TurnContext 冲掉冷却状态
                    ctx = TurnContext(
                        snapshot=snapshot,
                        agent=active_agent,
                        config=config,
                        last_compact_turn=snapshot.last_compact_turn,
                        user_context=user_context,
                        cancel_event=cancel_event,
                        token_counter=self._get_token_counter(active_agent.model),
                    )

                    try:
                        self._emit_trace(
                            run_id=snapshot.run_id,
                            parent_run_id=parent_run_id,
                            event_type="turn_start",
                            turn_index=turn_index,
                            agent=active_agent.name,
                        )
                        if event_sink is not None:
                            event_sink(
                                StreamEvent(
                                    kind="turn_start",
                                    turn_index=turn_index,
                                    agent=active_agent.name,
                                )
                            )

                        # 7. 输入护栏：blocking 先置短路（零模型调用），parallel 留待第 9 步与模型流竞态并发
                        parallel_input_guardrails: list[InputGuardrail] = []
                        input_text = ""
                        if should_run_input_guardrails:
                            should_run_input_guardrails = False
                            if active_agent.input_guardrails:
                                input_text = _extract_latest_user_text(snapshot.messages)
                                blocking_guardrails: list[InputGuardrail] = []
                                for gr in active_agent.input_guardrails:
                                    if gr.mode == "blocking":
                                        blocking_guardrails.append(gr)
                                    elif gr.mode == "parallel":
                                        parallel_input_guardrails.append(gr)
                                    else:
                                        raise UserError(
                                            f"Invalid input guardrail mode {gr.mode!r} on '{gr.name}'."
                                        )

                                tripped_blocking = False
                                for gr in blocking_guardrails:
                                    decision = await gr.check(input_text, snapshot)
                                    if decision.tripwire:
                                        self._emit_guardrail_tripwire(
                                            snapshot=snapshot,
                                            turn_index=turn_index,
                                            agent_name=active_agent.name,
                                            stage="input",
                                            guardrail_name=gr.name,
                                            decision=decision,
                                            event_sink=event_sink,
                                            parent_run_id=parent_run_id,
                                            extra_data={"mode": "blocking"},
                                        )
                                        snapshot.status = "tripped"
                                        snapshot.termination_reason = (
                                            f"input_guardrail:{gr.name}:{decision.reason}"
                                            if decision.reason
                                            else f"input_guardrail:{gr.name}"
                                        )
                                        if self._raise_on_guardrail:
                                            raise GuardrailTripwireTriggered(
                                                gr.name, "input", decision.reason
                                            )
                                        tripped_blocking = True
                                        break
                                if tripped_blocking:
                                    break

                        # 8. Middleware 正序 before_model（如 TokenBudgetMiddleware 收费前熔断）
                        ctx = await self._middleware_chain.run_before_model(ctx)

                        # 9. 模型调用（按需对 output_type / output_guardrails 启用回合级缓冲，防先吐字后拦截）
                        should_buffer_turn_text = event_sink is not None and (
                            output_schema is not None
                            or (
                                bool(active_agent.output_guardrails)
                                and self._buffer_stream_on_output_guardrail
                            )
                        )
                        turn_buffered_events: list[StreamEvent] = []
                        turn_buffer_flushed = False
                        model_event_sink: _EventSink | None = (
                            turn_buffered_events.append if should_buffer_turn_text else event_sink
                        )

                        def _flush_turn_buffered_events(
                            buf: list[StreamEvent] = turn_buffered_events,
                            sink: _EventSink | None = event_sink,
                        ) -> None:
                            nonlocal turn_buffer_flushed
                            if turn_buffer_flushed or sink is None:
                                return
                            turn_buffer_flushed = True
                            for buffered_ev in buf:
                                sink(buffered_ev)
                            buf.clear()

                        if not parallel_input_guardrails:
                            response = await self._call_model_turn(
                                ctx=ctx,
                                output_schema=output_schema,
                                cancel_event=cancel_event,
                                event_sink=model_event_sink,
                                parent_run_id=parent_run_id,
                            )
                            if response is None:
                                snapshot.status = "cancelled"
                                snapshot.termination_reason = "cancelled_midstream"
                                break
                        else:
                            response, tripped_parallel = await self._call_model_with_parallel_guardrails(
                                ctx=ctx,
                                output_schema=output_schema,
                                guardrails=parallel_input_guardrails,
                                input_text=input_text,
                                cancel_event=cancel_event,
                                event_sink=model_event_sink,
                                parent_run_id=parent_run_id,
                            )
                            if tripped_parallel is not None:
                                tripped_gr, decision = tripped_parallel
                                self._emit_guardrail_tripwire(
                                    snapshot=snapshot,
                                    turn_index=turn_index,
                                    agent_name=active_agent.name,
                                    stage="input",
                                    guardrail_name=tripped_gr.name,
                                    decision=decision,
                                    event_sink=event_sink,
                                    parent_run_id=parent_run_id,
                                    extra_data={"mode": "parallel"},
                                )
                                snapshot.status = "tripped"
                                snapshot.termination_reason = (
                                    f"input_guardrail:{tripped_gr.name}:{decision.reason}"
                                    if decision.reason
                                    else f"input_guardrail:{tripped_gr.name}"
                                )
                                if self._raise_on_guardrail:
                                    raise GuardrailTripwireTriggered(
                                        tripped_gr.name, "input", decision.reason
                                    )
                                break
                            if response is None:
                                snapshot.status = "cancelled"
                                snapshot.termination_reason = "cancelled_midstream"
                                break

                        # 10. 累加本轮 Token 账本（置于 after_model 之前确保预算校验精确无重复计费）
                        snapshot.total_input_tokens += response.usage.prompt_tokens
                        snapshot.total_output_tokens += response.usage.completion_tokens
                        snapshot.cached_input_tokens += response.usage.prompt_cache_hit_tokens

                        # 11. Middleware 逆序 after_model（置于追加 assistant 消息之前，防超限遗留悬空 tool_calls）
                        response = await self._middleware_chain.run_after_model(ctx, response)

                        # 12. 原样保留模型文本、tool_calls 与厂商思考链元数据（如 reasoning_content）
                        msg_meta: dict[str, Any] = {}
                        if response.reasoning_content:
                            msg_meta["reasoning_content"] = response.reasoning_content
                        snapshot.messages.append(
                            Message(
                                role="assistant",
                                content=response.content if response.content else None,
                                tool_calls=list(response.tool_calls),
                                metadata=msg_meta,
                            )
                        )
                        # 12b. 检查点 1（Pre-tool Checkpoint）：派发任何工具前落盘，保障工具执行中崩溃可精确续跑
                        if response.tool_calls:
                            snapshot.last_compact_turn = ctx.last_compact_turn
                            await self._save_snapshot_if_enabled(snapshot)
                            if should_buffer_turn_text:
                                _flush_turn_buffered_events()

                        # 13. 执行本轮工具调用或 Handoff
                        next_step = await self._execute_turn_actions(
                            ctx=ctx,
                            response=response,
                            cancel_event=cancel_event,
                            event_sink=event_sink,
                            parent_run_id=parent_run_id,
                        )

                        # 14. 非最终文本分支立即发射 turn_end；最终文本分支待校验与输出护栏通过后再发射
                        if not isinstance(next_step, _NextStepFinalOutput) and event_sink is not None:
                            event_sink(
                                StreamEvent(
                                    kind="turn_end",
                                    turn_index=turn_index,
                                    agent=active_agent.name,
                                    usage=response.usage,
                                )
                            )

                        # 15. 状态转移分支
                        if isinstance(next_step, _NextStepPaused):
                            snapshot.pending_approvals.extend(next_step.pending)
                            pause_reason = (
                                f"pending_approval:{','.join(p.tool_name for p in next_step.pending)}"
                            )
                            snapshot.status = "paused"
                            snapshot.termination_reason = pause_reason
                            snapshot.last_compact_turn = ctx.last_compact_turn
                            await self._save_snapshot_if_enabled(snapshot)
                            terminal_saved = True
                            self._emit_trace(
                                run_id=snapshot.run_id,
                                parent_run_id=parent_run_id,
                                event_type="paused",
                                turn_index=turn_index,
                                agent=active_agent.name,
                                data={
                                    "pending_count": len(snapshot.pending_approvals),
                                    "pending_keys": [p.execution_key for p in snapshot.pending_approvals],
                                    "tools": [p.tool_name for p in snapshot.pending_approvals],
                                    "reason": pause_reason,
                                },
                            )
                            if event_sink is not None:
                                event_sink(
                                    StreamEvent(
                                        kind="paused",
                                        turn_index=turn_index,
                                        agent=active_agent.name,
                                        reason=pause_reason,
                                        snapshot=snapshot,
                                    )
                                )
                            break

                        if isinstance(next_step, _NextStepFinalOutput):
                            parsed_output: Any = None
                            if output_schema is not None:
                                try:
                                    parsed_output = output_schema.validate_text(next_step.output)
                                except OutputValidationError as exc:
                                    err_text = str(exc)
                                    if validation_retries < config.max_output_validation_retries:
                                        validation_retries += 1
                                        snapshot.messages.append(
                                            Message(
                                                role="user",
                                                content=output_schema.build_retry_feedback(err_text),
                                            )
                                        )
                                        self._emit_trace(
                                            run_id=snapshot.run_id,
                                            parent_run_id=parent_run_id,
                                            event_type="output_validation_retry",
                                            turn_index=turn_index,
                                            agent=active_agent.name,
                                            data={
                                                "retry": validation_retries,
                                                "max_retries": config.max_output_validation_retries,
                                                "output_type": output_schema.name,
                                                "error": err_text[:500],
                                            },
                                        )
                                        if event_sink is not None:
                                            event_sink(
                                                StreamEvent(
                                                    kind="turn_end",
                                                    turn_index=turn_index,
                                                    agent=active_agent.name,
                                                    usage=response.usage,
                                                )
                                            )
                                        snapshot.last_compact_turn = ctx.last_compact_turn
                                        await self._save_snapshot_if_enabled(snapshot)
                                        continue

                                    snapshot.status = "failed"
                                    snapshot.termination_reason = "output_validation_failed"
                                    snapshot.last_compact_turn = ctx.last_compact_turn
                                    self._emit_trace(
                                        run_id=snapshot.run_id,
                                        parent_run_id=parent_run_id,
                                        event_type="output_validation_failed",
                                        turn_index=turn_index,
                                        agent=active_agent.name,
                                        data={
                                            "retries": validation_retries,
                                            "max_retries": config.max_output_validation_retries,
                                            "output_type": output_schema.name,
                                            "error": err_text[:500],
                                        },
                                    )
                                    if event_sink is not None:
                                        event_sink(
                                            StreamEvent(
                                                kind="turn_end",
                                                turn_index=turn_index,
                                                agent=active_agent.name,
                                                usage=response.usage,
                                            )
                                        )
                                    if self._raise_on_limit:
                                        await self._save_snapshot_if_enabled(snapshot)
                                        self._emit_run_end(
                                            snapshot=snapshot,
                                            t_run_start=t_run_start,
                                            agent_name=active_agent.name,
                                            event_sink=event_sink,
                                            parent_run_id=parent_run_id,
                                            emit_stream_event=False,
                                        )
                                        raise OutputValidationError(
                                            f"Run '{snapshot.run_id}' failed output validation for "
                                            f"'{output_schema.name}' after {validation_retries} retries: {err_text}"
                                        ) from exc
                                    break

                            # 最终输出护栏置于结构化校验通过之后执行，命中即撤回违规回复并清空解析结果
                            tripped_output = False
                            for out_gr in active_agent.output_guardrails:
                                decision = await out_gr.check(next_step.output, snapshot)
                                if decision.tripwire:
                                    if snapshot.messages and snapshot.messages[-1].role == "assistant":
                                        snapshot.messages.pop()
                                    snapshot.final_output_parsed = None
                                    snapshot.status = "tripped"
                                    snapshot.termination_reason = (
                                        f"output_guardrail:{out_gr.name}:{decision.reason}"
                                        if decision.reason
                                        else f"output_guardrail:{out_gr.name}"
                                    )
                                    self._emit_guardrail_tripwire(
                                        snapshot=snapshot,
                                        turn_index=turn_index,
                                        agent_name=active_agent.name,
                                        stage="output",
                                        guardrail_name=out_gr.name,
                                        decision=decision,
                                        event_sink=event_sink,
                                        parent_run_id=parent_run_id,
                                    )
                                    if event_sink is not None:
                                        event_sink(
                                            StreamEvent(
                                                kind="turn_end",
                                                turn_index=turn_index,
                                                agent=active_agent.name,
                                                usage=response.usage,
                                            )
                                        )
                                    if self._raise_on_guardrail:
                                        raise GuardrailTripwireTriggered(
                                            out_gr.name, "output", decision.reason
                                        )
                                    tripped_output = True
                                    break
                            if tripped_output:
                                break

                            if should_buffer_turn_text:
                                _flush_turn_buffered_events()
                            if event_sink is not None:
                                event_sink(
                                    StreamEvent(
                                        kind="turn_end",
                                        turn_index=turn_index,
                                        agent=active_agent.name,
                                        usage=response.usage,
                                    )
                                )
                            if output_schema is not None:
                                snapshot.final_output_parsed = parsed_output
                            snapshot.status = "completed"
                            snapshot.termination_reason = (
                                f"final_output:{response.finish_reason}"
                                if response.finish_reason in ("length", "content_filter")
                                else "final_output"
                            )
                            break

                        if isinstance(next_step, _NextStepHandoffLimitReached):
                            snapshot.status = "failed"
                            snapshot.termination_reason = f"max_handoffs_exceeded:{config.max_handoffs}"
                            snapshot.last_compact_turn = ctx.last_compact_turn
                            if self._raise_on_limit:
                                await self._save_snapshot_if_enabled(snapshot)
                                self._emit_run_end(
                                    snapshot=snapshot,
                                    t_run_start=t_run_start,
                                    agent_name=active_agent.name,
                                    event_sink=event_sink,
                                    parent_run_id=parent_run_id,
                                    emit_stream_event=False,
                                )
                                raise MaxHandoffsExceeded(
                                    f"Run '{snapshot.run_id}' exceeded max_handoffs={config.max_handoffs}."
                                )
                            break

                        if isinstance(next_step, _NextStepHandoff):
                            active_agent = next_step.new_agent
                            snapshot.active_agent = active_agent.name
                            validation_retries = 0
                            should_run_input_guardrails = config.run_handoff_input_guardrails
                            snapshot.last_compact_turn = ctx.last_compact_turn
                            await self._save_snapshot_if_enabled(snapshot)
                            continue

                        # 检查点 2（Post-turn Checkpoint）：本轮工具已全部配对回写，落盘后进入下一轮推理
                        snapshot.last_compact_turn = ctx.last_compact_turn
                        await self._save_snapshot_if_enabled(snapshot)
                    finally:
                        # 无论正常完成、工具继续、Handoff、暂停、熔断、取消或异常，均可靠回写压缩轮次
                        snapshot.last_compact_turn = ctx.last_compact_turn

                # 检查点 3（Terminal Checkpoint）：正常退出循环后的终态（completed/tripped/cancelled/failed）落盘
                if not terminal_saved:
                    await self._save_snapshot_if_enabled(snapshot)

        except TimeoutError as exc:
            snapshot.status = "failed"
            snapshot.termination_reason = f"max_duration_exceeded:{config.max_duration_sec}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="max_duration_exceeded",
                turn_index=snapshot.turn_count,
                agent=active_agent.name,
                data={
                    "max_duration_sec": config.max_duration_sec,
                    "error": str(exc),
                },
            )
            if self._raise_on_limit:
                self._emit_run_end(
                    snapshot=snapshot,
                    t_run_start=t_run_start,
                    agent_name=active_agent.name,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    emit_stream_event=False,
                )
                raise AgentRuntimeError(
                    f"Run '{snapshot.run_id}' exceeded max_duration_sec={config.max_duration_sec}."
                ) from exc
        except TokenBudgetExceeded as exc:
            snapshot.status = "failed"
            snapshot.termination_reason = f"token_budget_exceeded:{exc}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="token_budget_exceeded",
                turn_index=snapshot.turn_count,
                agent=active_agent.name,
                data={
                    "consumed_tokens": snapshot.total_input_tokens + snapshot.total_output_tokens,
                    "max_total_tokens": config.max_total_tokens,
                    "error": str(exc),
                },
            )
            if self._raise_on_limit:
                self._emit_run_end(
                    snapshot=snapshot,
                    t_run_start=t_run_start,
                    agent_name=active_agent.name,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    emit_stream_event=False,
                )
                raise
        except DoomLoopDetected as exc:
            snapshot.status = "failed"
            snapshot.termination_reason = f"doom_loop_detected:{exc}"
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="doom_loop_detected",
                turn_index=snapshot.turn_count,
                agent=active_agent.name,
                data={"threshold": config.doom_loop_threshold, "error": str(exc)},
            )
            if self._raise_on_limit:
                self._emit_run_end(
                    snapshot=snapshot,
                    t_run_start=t_run_start,
                    agent_name=active_agent.name,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    emit_stream_event=False,
                )
                raise
        except GuardrailTripwireTriggered as exc:
            if snapshot.status != "tripped":
                snapshot.status = "tripped"
                snapshot.termination_reason = (
                    f"{exc.stage}_guardrail:{exc.guardrail_name}:{exc.reason}"
                    if exc.reason
                    else f"{exc.stage}_guardrail:{exc.guardrail_name}"
                )
            await self._save_snapshot_if_enabled(snapshot)
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_run_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=False,
            )
            raise
        except asyncio.CancelledError:
            snapshot.status = "cancelled"
            snapshot.termination_reason = "cancelled_by_task"
            await self._save_cancelled_snapshot_best_effort(snapshot)
            self._emit_run_end(
                snapshot=snapshot,
                t_run_start=t_run_start,
                agent_name=active_agent.name,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                emit_stream_event=False,
            )
            raise
        except Exception as exc:
            unrecoverable, reason = _is_unrecoverable_error(exc)
            if unrecoverable:
                snapshot.status = "failed"
                snapshot.termination_reason = reason
                with contextlib.suppress(Exception):
                    await self._save_snapshot_if_enabled(snapshot)
                self._emit_run_end(
                    snapshot=snapshot,
                    t_run_start=t_run_start,
                    agent_name=active_agent.name,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    emit_stream_event=False,
                )
            raise
        finally:
            # 任意退出路径 100% 释放按 run_id 索引的中间件运行态，确保高并发零泄漏
            await self._middleware_chain.cleanup_run(snapshot.run_id)

        self._emit_run_end(
            snapshot=snapshot,
            t_run_start=t_run_start,
            agent_name=snapshot.active_agent,
            event_sink=event_sink,
            parent_run_id=parent_run_id,
            emit_stream_event=True,
        )
        return snapshot

    async def _call_model_with_parallel_guardrails(
        self,
        *,
        ctx: TurnContext,
        output_schema: OutputSchema | None,
        guardrails: list[InputGuardrail],
        input_text: str,
        cancel_event: asyncio.Event | None,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
    ) -> tuple[ModelResponse | None, tuple[InputGuardrail, GuardrailDecision] | None]:
        """乐观并发运行模型流与所有 `parallel` 输入护栏，严格隔离内部取消与外部取消。

        竞态收口不变量：
          - 严禁调用外部 `cancel_event.set()`，仅通过局部 `guardrail_cancel_event` 中断在途模型流；
          - 优先检查已完成护栏：一旦任意护栏命中 `tripwire=True`，立即取消回收模型流与其余护栏并
            返回 `(None, (guardrail, decision))`；
          - 若模型流早于护栏完成，暂存响应并等待全部剩余护栏均返回 `tripwire=False` 后才放行，
            杜绝“模型快于护栏”绕过安全校验。

        Returns:
            `(ModelResponse, None)` 表示全部护栏通过且推理完成；
            `(None, (guardrail, decision))` 表示护栏熔断；
            `(None, None)` 表示被外部 `cancel_event` 取消。
        """
        # 仅属于本轮 parallel 护栏的内部取消信号，绝不污染调用方外部 cancel_event
        guardrail_cancel_event = asyncio.Event()
        buffered_events: list[StreamEvent] = []
        gate_open = event_sink is None
        passed_gr_tasks: set[asyncio.Task[GuardrailDecision]] = set()

        def _gated_sink(ev: StreamEvent) -> None:
            if event_sink is None:
                return
            if gate_open:
                event_sink(ev)
            else:
                buffered_events.append(ev)

        def _open_gate_and_flush() -> None:
            nonlocal gate_open
            if gate_open or event_sink is None:
                return
            gate_open = True
            for buffered_ev in buffered_events:
                event_sink(buffered_ev)
            buffered_events.clear()

        model_task: asyncio.Task[ModelResponse | None] = asyncio.create_task(
            self._call_model_turn(
                ctx=ctx,
                output_schema=output_schema,
                cancel_event=cancel_event,
                internal_cancel_event=guardrail_cancel_event,
                event_sink=_gated_sink if event_sink is not None else None,
                parent_run_id=parent_run_id,
            )
        )
        gr_tasks_ordered: list[tuple[asyncio.Task[GuardrailDecision], InputGuardrail]] = [
            (asyncio.create_task(gr.check(input_text, ctx.snapshot)), gr) for gr in guardrails
        ]
        pending: set[asyncio.Task[Any]] = {model_task, *(t for t, _ in gr_tasks_ordered)}
        model_response: ModelResponse | None = None

        try:
            while pending:
                done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

                # 优先检查已完成的护栏任务（按声明顺序保证确定性）
                for gr_task, gr in gr_tasks_ordered:
                    if gr_task not in done:
                        continue
                    exc = gr_task.exception()
                    if exc is not None:
                        guardrail_cancel_event.set()
                        raise exc
                    decision = gr_task.result()
                    if decision.tripwire:
                        guardrail_cancel_event.set()
                        buffered_events.clear()
                        return None, (gr, decision)
                    passed_gr_tasks.add(gr_task)

                if len(passed_gr_tasks) == len(gr_tasks_ordered):
                    _open_gate_and_flush()

                if model_task in done:
                    model_exc = model_task.exception()
                    if model_exc is not None:
                        raise model_exc
                    model_response = model_task.result()
                    if model_response is None:
                        # 所有已结束护栏均未命中且模型流被取消 -> 判定为外部取消，回收剩余护栏
                        buffered_events.clear()
                        return None, None
                    # 模型先完成但仍有护栏未完：继续等待剩余护栏全部通过，防安全绕过
            _open_gate_and_flush()
            return model_response, None
        finally:
            if not model_task.done():
                guardrail_cancel_event.set()
                model_task.cancel()
            for gr_task, _ in gr_tasks_ordered:
                if not gr_task.done():
                    gr_task.cancel()
            all_tasks: list[asyncio.Task[Any]] = [model_task, *(t for t, _ in gr_tasks_ordered)]
            for task in all_tasks:
                with contextlib.suppress(asyncio.CancelledError, Exception):
                    await task

    async def _call_model_turn(
        self,
        *,
        ctx: TurnContext,
        output_schema: OutputSchema | None,
        cancel_event: asyncio.Event | None,
        internal_cancel_event: asyncio.Event | None = None,
        event_sink: _EventSink | None = None,
        parent_run_id: str | None = None,
    ) -> ModelResponse | None:
        """组装本轮消息与工具 Schema，按兼容路由下发模型流式请求并支持外部/内部双取消信号。"""
        agent = ctx.agent
        snapshot = ctx.snapshot
        turn_index = snapshot.turn_count

        resolved_handoffs = resolve_handoffs(agent)
        tool_schemas: list[dict[str, Any]] = [
            to_openai_tool_schema(spec, include_strict=self._include_strict_tool_flag)
            for spec in agent.tools
        ]
        tool_schemas.extend(
            ho.to_openai_tool_schema(include_strict=self._include_strict_tool_flag)
            for ho in resolved_handoffs
        )

        # 结构化输出路由：仅在无工具/Handoff、开启原生开关且 Schema 可严格化时透传 response_format，
        # 其余场景降级为动态 system prompt 尾部注入（绝不写入 snapshot.messages）。
        response_format: dict[str, Any] | None = None
        schema_prompt_suffix: str | None = None
        if output_schema is not None:
            native_rf = (
                output_schema.to_openai_response_format()
                if ctx.config.use_native_response_format and not tool_schemas
                else None
            )
            if native_rf is not None:
                response_format = native_rf
            else:
                schema_prompt_suffix = output_schema.build_prompt_instruction()

        if ctx.resolved_system_prompt is not None:
            system_prompt = ctx.resolved_system_prompt
        else:
            system_prompt = await _resolve_instructions(agent, ctx)
            ctx.resolved_system_prompt = system_prompt
        if schema_prompt_suffix:
            system_prompt = (
                f"{system_prompt}\n\n{schema_prompt_suffix}"
                if system_prompt
                else schema_prompt_suffix
            )

        request_messages: list[Message] = []
        if system_prompt:
            request_messages.append(Message(role="system", content=system_prompt))
        request_messages.extend(snapshot.messages)

        # Token 预估必须在动态 system prompt 拼接完成后计算，确保覆盖注入的 Schema Token
        counter = self._get_token_counter(agent.model)
        local_estimate = counter.count_messages(request_messages, tools=tool_schemas or None)

        async def _consume() -> ModelResponse:
            t0 = time.perf_counter()
            first_chunk_t: float | None = None
            text_parts: list[str] = []
            reasoning_parts: list[str] = []
            # 按 OpenAI tool_call index 聚合流式工具调用分片（id / name / arguments / extra_content）
            tc_slots: dict[int, dict[str, Any]] = {}
            usage = TokenUsage()
            observed_finish_reason: str | None = None

            if agent.max_output_tokens is not None:
                stream: AsyncIterator[ModelChunk] = cast(Any, self._provider).stream(
                    request_messages,
                    tool_schemas,
                    agent.model,
                    temperature=agent.temperature,
                    response_format=response_format,
                    max_tokens=agent.max_output_tokens,
                )
            else:
                stream = self._provider.stream(
                    request_messages,
                    tool_schemas,
                    agent.model,
                    temperature=agent.temperature,
                    response_format=response_format,
                )
            try:
                async for chunk in stream:
                    if first_chunk_t is None and chunk.kind in ("text_delta", "tool_call_delta"):
                        first_chunk_t = time.perf_counter()
                    if chunk.finish_reason:
                        observed_finish_reason = chunk.finish_reason
                    self._apply_chunk(
                        chunk=chunk,
                        text_parts=text_parts,
                        reasoning_parts=reasoning_parts,
                        tc_slots=tc_slots,
                        turn_index=turn_index,
                        agent_name=agent.name,
                        event_sink=event_sink,
                    )
                    if chunk.kind == "usage" and chunk.usage is not None:
                        usage = chunk.usage
            finally:
                # 显式关闭底层异步生成器流，确保取消/中断时 HTTP 响应流立即回收而非依赖 GC
                aclose = getattr(stream, "aclose", None)
                if callable(aclose):
                    maybe_coro = aclose()
                    if inspect.isawaitable(maybe_coro):
                        await maybe_coro

            tool_calls = _finalize_tool_calls(tc_slots)
            now = time.perf_counter()
            ttft_ms = (first_chunk_t - t0) * 1000.0 if first_chunk_t is not None else 0.0
            finish_reason = observed_finish_reason or ("tool_calls" if tool_calls else "stop")
            return ModelResponse(
                content="".join(text_parts),
                tool_calls=tool_calls,
                usage=usage,
                finish_reason=finish_reason,
                ttft_ms=ttft_ms,
                total_ms=(now - t0) * 1000.0,
                reasoning_content="".join(reasoning_parts) or None,
            )

        cancel_events = [ev for ev in (cancel_event, internal_cancel_event) if ev is not None]
        if not cancel_events:
            response = await _consume()
        else:
            if any(ev.is_set() for ev in cancel_events):
                return None
            # 将流消费任务与所有取消信号并发竞态；任一取消事件置位即刻取消并回收底层流
            consume_task = asyncio.create_task(_consume())
            wait_tasks = [asyncio.create_task(ev.wait()) for ev in cancel_events]
            try:
                done, _ = await asyncio.wait(
                    {consume_task, *wait_tasks},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if any(wt in done for wt in wait_tasks) and not consume_task.done():
                    consume_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await consume_task
                    return None
                response = await consume_task
            finally:
                for wt in wait_tasks:
                    if not wt.done():
                        wt.cancel()
                        with contextlib.suppress(asyncio.CancelledError):
                            await wt
                if not consume_task.done():
                    consume_task.cancel()
                    with contextlib.suppress(asyncio.CancelledError):
                        await consume_task

        if response.usage.prompt_tokens > 0:
            counter.observe_api_usage(local_estimate, response.usage.prompt_tokens)

        self._emit_trace(
            run_id=snapshot.run_id,
            parent_run_id=parent_run_id,
            event_type="model_response",
            turn_index=turn_index,
            agent=agent.name,
            latency_ms=response.total_ms,
            data={
                "model": agent.model,
                "ttft_ms": round(response.ttft_ms, 3),
                "finish_reason": response.finish_reason,
                "tool_call_count": len(response.tool_calls),
                "local_prompt_estimate": local_estimate,
                "token_counter_accuracy": counter.accuracy,
                "prompt_tokens": response.usage.prompt_tokens,
                "completion_tokens": response.usage.completion_tokens,
                "prompt_cache_hit_tokens": response.usage.prompt_cache_hit_tokens,
            },
        )
        return response

    @staticmethod
    def _apply_chunk(
        *,
        chunk: ModelChunk,
        text_parts: list[str],
        reasoning_parts: list[str],
        tc_slots: dict[int, dict[str, Any]],
        turn_index: int,
        agent_name: str,
        event_sink: _EventSink | None,
    ) -> None:
        """将单个 `ModelChunk` 增量合入文本缓冲、思考链缓冲或工具调用分片槽，并按需推送流事件。"""
        if chunk.kind == "text_delta":
            if chunk.text:
                text_parts.append(chunk.text)
                if event_sink is not None:
                    event_sink(
                        StreamEvent(
                            kind="text_delta",
                            turn_index=turn_index,
                            agent=agent_name,
                            text=chunk.text,
                        )
                    )
            if chunk.reasoning_delta:
                reasoning_parts.append(chunk.reasoning_delta)
        elif chunk.kind == "tool_call_delta":
            idx = chunk.tool_call_index or 0
            slot = tc_slots.setdefault(
                idx,
                {"id": "", "name": "", "arguments": "", "extra_content": None},
            )
            if chunk.tool_call_id:
                slot["id"] = chunk.tool_call_id
            if chunk.tool_name:
                slot["name"] += chunk.tool_name
            if chunk.arguments_delta:
                slot["arguments"] += chunk.arguments_delta
            if chunk.extra_content is not None:
                slot["extra_content"] = chunk.extra_content

    async def _invoke_tool_with_timeout(
        self,
        *,
        ctx: TurnContext,
        call: ToolCall,
        spec: ToolSpec,
        event_sink: _EventSink | None,
    ) -> tuple[str, float, bool, bool, str | None]:
        """执行单个工具并施加超时保护，绝不吞掉 `asyncio.CancelledError`。

        Returns:
            五元组 `(output, elapsed_ms, is_error, timed_out, error_type)`。
        """
        turn_index = ctx.snapshot.turn_count
        agent_name = ctx.agent.name
        if event_sink is not None:
            event_sink(
                StreamEvent(
                    kind="tool_call_start",
                    turn_index=turn_index,
                    agent=agent_name,
                    tool_call=call,
                )
            )
        t0 = time.perf_counter()
        is_error = False
        timed_out = False
        error_type: str | None = None
        try:
            output = await asyncio.wait_for(
                spec.handler(call.arguments, ctx),
                timeout=ctx.config.tool_timeout_sec,
            )
        except (asyncio.CancelledError, TokenBudgetExceeded, GuardrailTripwireTriggered):
            raise
        except TimeoutError:
            timed_out = True
            is_error = True
            error_type = "ToolTimeoutError"
            err = ToolTimeoutError(
                f"Tool '{spec.name}' timed out after {ctx.config.tool_timeout_sec}s."
            )
            output = f"Tool error ({spec.name}): {err}"
        except MaxSubagentDepthExceeded as exc:
            is_error = True
            error_type = type(exc).__name__
            output = f"Tool error ({spec.name}): {exc}"
        except Exception as exc:
            is_error = True
            error_type = type(exc).__name__
            output = f"Tool error ({spec.name}): {exc}"
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        return output, elapsed_ms, is_error, timed_out, error_type

    async def _evaluate_tool_output_guardrails(
        self,
        *,
        ctx: TurnContext,
        call: ToolCall,
        spec: ToolSpec,
        output: str,
    ) -> _ToolOutputEvalResult:
        """纯计算执行 `agent.tool_output_guardrails`（零流/Trace 副作用），供 WAL 落盘前调用。"""
        snapshot = ctx.snapshot
        current = output
        trips: list[_ToolOutputTripRecord] = []
        hard_blocked = False
        raise_exc: GuardrailTripwireTriggered | None = None

        for gr in ctx.agent.tool_output_guardrails:
            decision = await gr.check(call, spec, current, snapshot)
            if not decision.tripwire:
                continue
            trips.append(_ToolOutputTripRecord(guardrail_name=gr.name, decision=decision))
            block_text = (
                f"Tool output blocked by guardrail '{gr.name}': {decision.reason}"
                if decision.reason
                else f"Tool output blocked by guardrail '{gr.name}'."
            )
            if self._raise_on_guardrail:
                raise_exc = GuardrailTripwireTriggered(gr.name, "tool_output", decision.reason)
                current = block_text
                hard_blocked = True
                break
            redacted = decision.metadata.get("redacted_output")
            if isinstance(redacted, str):
                # 脱敏模式：用脱敏文本继续喂给后续 tool_output_guardrails，支持多规则串联
                current = redacted
                continue
            # 阻断模式：替换为安全阻断文案并短路，防止敏感信息落盘或回流上下文
            current = block_text
            hard_blocked = True
            break

        return _ToolOutputEvalResult(
            output=current,
            trips=tuple(trips),
            hard_blocked=hard_blocked,
            raise_exc=raise_exc,
        )

    def _finalize_tool_output_guardrails(
        self,
        *,
        ctx: TurnContext,
        call: ToolCall,
        eval_result: _ToolOutputEvalResult,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
    ) -> str:
        """按 0..N-1 确定性顺序补发 `tool_output` 护栏命中事件，并在严格模式下抛出异常。"""
        snapshot = ctx.snapshot
        turn_index = snapshot.turn_count
        agent_name = ctx.agent.name
        for trip in eval_result.trips:
            self._emit_guardrail_tripwire(
                snapshot=snapshot,
                turn_index=turn_index,
                agent_name=agent_name,
                stage="tool_output",
                guardrail_name=trip.guardrail_name,
                decision=trip.decision,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
                tool_call=call,
                extra_data={"tool": call.name, "tool_call_id": call.id},
            )
        if eval_result.raise_exc is not None:
            raise eval_result.raise_exc
        return eval_result.output

    async def _apply_tool_output_guardrails(
        self,
        *,
        ctx: TurnContext,
        call: ToolCall,
        spec: ToolSpec,
        output: str,
        event_sink: _EventSink | None,
        parent_run_id: str | None,
    ) -> str:
        """依次执行 `agent.tool_output_guardrails`，支持脱敏串联替换与阻断替换。"""
        eval_result = await self._evaluate_tool_output_guardrails(
            ctx=ctx,
            call=call,
            spec=spec,
            output=output,
        )
        return self._finalize_tool_output_guardrails(
            ctx=ctx,
            call=call,
            eval_result=eval_result,
            event_sink=event_sink,
            parent_run_id=parent_run_id,
        )

    async def _execute_turn_actions(
        self,
        *,
        ctx: TurnContext,
        response: ModelResponse,
        cancel_event: asyncio.Event | None,
        event_sink: _EventSink | None,
        parent_run_id: str | None = None,
    ) -> _NextStep:
        """分发并执行本轮工具调用与 Handoff，返回驱动下一轮状态机的 `_NextStep` 决策。"""
        agent = ctx.agent
        snapshot = ctx.snapshot
        turn_index = snapshot.turn_count

        tools_by_name = {spec.name: spec for spec in agent.tools}
        handoffs_by_name = {ho.tool_name: ho for ho in resolve_handoffs(agent)}
        processed = _process_model_response(response, tools_by_name, handoffs_by_name)

        if not processed.has_actions:
            return _NextStepFinalOutput(output=response.content)

        # 1. 对未知工具回填显式错误，维护 tool_call_id 严格配对不变量
        for unknown_call in processed.unknown_calls:
            err_text = f"Error: tool '{unknown_call.name}' is not registered on agent '{agent.name}'."
            snapshot.messages.append(
                Message(role="tool", name=unknown_call.name, tool_call_id=unknown_call.id, content=err_text)
            )
            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="tool_error",
                turn_index=turn_index,
                agent=agent.name,
                data={"tool": unknown_call.name, "error": err_text},
            )

        # 2. 按风控与风险分级执行普通函数工具，收集可能触发的 HITL 挂起审批项
        paused_approvals: list[PendingApproval] = []
        if processed.function_calls:
            paused_approvals = await self._execute_function_tools(
                ctx=ctx,
                calls=processed.function_calls,
                cancel_event=cancel_event,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
            )

        # 若本轮存在任意高危工具需人工审批，推迟同轮附带的 Handoff 并暂停当前运行
        if paused_approvals:
            for call, _ in processed.handoff_calls:
                snapshot.messages.append(
                    Message(
                        role="tool",
                        name=call.name,
                        tool_call_id=call.id,
                        content=(
                            "Handoff deferred: another tool call in this turn requires "
                            "human approval first."
                        ),
                    )
                )
            return _NextStepPaused(pending=paused_approvals)

        # 3. 执行 Handoff：单轮出现多个交接请求时仅采纳首个，其余回填忽略消息以保协议完整
        if processed.handoff_calls:
            if snapshot.handoff_count >= ctx.config.max_handoffs:
                for call, _ in processed.handoff_calls:
                    snapshot.messages.append(
                        Message(
                            role="tool",
                            name=call.name,
                            tool_call_id=call.id,
                            content=f"Handoff blocked: max_handoffs={ctx.config.max_handoffs} reached.",
                        )
                    )
                return _NextStepHandoffLimitReached()

            primary_call, primary_handoff = processed.handoff_calls[0]
            ignored_calls = processed.handoff_calls[1:]

            for extra_call, _ in ignored_calls:
                snapshot.messages.append(
                    Message(
                        role="tool",
                        name=extra_call.name,
                        tool_call_id=extra_call.id,
                        content=(
                            f"Multiple handoffs requested in one turn; ignored '{extra_call.name}' "
                            f"because '{primary_call.name}' was already selected."
                        ),
                    )
                )

            try:
                target_agent = await primary_handoff.on_invoke_handoff(ctx, primary_call.arguments)
            except ModelBehaviorError as exc:
                snapshot.messages.append(
                    Message(
                        role="tool",
                        name=primary_call.name,
                        tool_call_id=primary_call.id,
                        content=f"Handoff error: {exc}",
                    )
                )
                return _NextStepRunAgain()

            snapshot.handoff_count += 1
            snapshot.messages.append(
                Message(
                    role="tool",
                    name=primary_call.name,
                    tool_call_id=primary_call.id,
                    content=json.dumps({"assistant": target_agent.name}, ensure_ascii=False),
                )
            )

            if primary_handoff.input_filter is not None:
                filtered = primary_handoff.input_filter(
                    HandoffInputData(
                        source_agent=agent.name,
                        target_agent=target_agent.name,
                        messages=list(snapshot.messages),
                    )
                )
                snapshot.messages = list(filtered)

            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="handoff",
                turn_index=turn_index,
                agent=agent.name,
                data={"from_agent": agent.name, "to_agent": target_agent.name},
            )
            if event_sink is not None:
                event_sink(
                    StreamEvent(
                        kind="handoff",
                        turn_index=turn_index,
                        agent=agent.name,
                        tool_call=primary_call,
                        target_agent=target_agent.name,
                    )
                )
            return _NextStepHandoff(new_agent=target_agent)

        return _NextStepRunAgain()

    async def _execute_function_tools(
        self,
        *,
        ctx: TurnContext,
        calls: list[tuple[ToolCall, ToolSpec]],
        cancel_event: asyncio.Event | None,
        event_sink: _EventSink | None,
        parent_run_id: str | None = None,
    ) -> list[PendingApproval]:
        """三阶段调度一批函数工具：顺序预处理 -> 分级并发/串行执行与超时 -> 按原序后置治理与回写。

        Returns:
            本轮触发 `action=="pause"` 的待人工审批 `PendingApproval` 列表。
        """
        snapshot = ctx.snapshot
        turn_index = snapshot.turn_count
        agent_name = ctx.agent.name

        slots: list[_ToolSlot] = [
            _ToolSlot(index=idx, call=call, spec=spec) for idx, (call, spec) in enumerate(calls)
        ]
        paused_approvals: list[PendingApproval] = []
        first_paused_tool: str | None = None

        # 阶段 1 — 预处理（严格按 0..N-1 原序串行，遇首个 paused 后冻结后续所有非只读工具）
        for slot in slots:
            if cancel_event is not None and cancel_event.is_set():
                slot.state = "skipped"
                slot.output = "Tool execution skipped: run was cancelled."
                slot.is_error = True
                continue

            slot.call = await self._middleware_chain.run_before_tool(ctx, slot.call, slot.spec)

            for gr in ctx.agent.tool_guardrails:
                decision = await gr.check(slot.call, slot.spec, snapshot)
                if not decision.tripwire:
                    continue
                if decision.metadata.get("action") == "pause":
                    if first_paused_tool is None:
                        first_paused_tool = slot.call.name
                    paused_approvals.append(
                        PendingApproval(
                            execution_key=make_execution_key(
                                snapshot.run_id, turn_index, slot.call.id
                            ),
                            tool_call_id=slot.call.id,
                            tool_name=slot.call.name,
                            arguments_json=slot.call.arguments_json,
                            kind="approval",
                            reason=decision.reason,
                        )
                    )
                    slot.state = "paused"
                    break

                self._emit_guardrail_tripwire(
                    snapshot=snapshot,
                    turn_index=turn_index,
                    agent_name=agent_name,
                    stage="tool_input",
                    guardrail_name=gr.name,
                    decision=decision,
                    event_sink=event_sink,
                    parent_run_id=parent_run_id,
                    tool_call=slot.call,
                    extra_data={"tool": slot.call.name, "tool_call_id": slot.call.id},
                )
                if self._raise_on_guardrail:
                    raise GuardrailTripwireTriggered(gr.name, "tool_input", decision.reason)
                slot.state = "blocked"
                slot.output = (
                    f"Tool blocked by guardrail '{gr.name}': {decision.reason}"
                    if decision.reason
                    else f"Tool blocked by guardrail '{gr.name}'."
                )
                slot.is_error = True
                # 硬阻断即时写入 WAL：PENDING -> BLOCKED，防止崩溃恢复时重跑被拦截工具
                exec_key = make_execution_key(snapshot.run_id, turn_index, slot.call.id)
                await self._record_tool_pending(
                    snapshot=snapshot,
                    turn_index=turn_index,
                    call=slot.call,
                    spec=slot.spec,
                )
                await self._update_tool_state(
                    execution_key=exec_key,
                    state="BLOCKED",
                    result_text=slot.output,
                )
                break

            if (
                slot.state == "pending_exec"
                and first_paused_tool is not None
                and slot.spec.risk != "read_only"
            ):
                paused_approvals.append(
                    PendingApproval(
                        execution_key=make_execution_key(
                            snapshot.run_id, turn_index, slot.call.id
                        ),
                        tool_call_id=slot.call.id,
                        tool_name=slot.call.name,
                        arguments_json=slot.call.arguments_json,
                        kind="approval",
                        reason=(
                            f"Deferred due to prior paused tool '{first_paused_tool}' "
                            f"in turn {turn_index}."
                        ),
                    )
                )
                slot.state = "paused"

        # 阶段 2 — 按原序分段屏障执行：连续 read_only 真并发，非只读构成串行屏障；写 WAL 前完成纯计算脱敏/阻断
        async def _exec_slot(slot: _ToolSlot) -> None:
            if cancel_event is not None and cancel_event.is_set():
                slot.state = "skipped"
                slot.output = "Tool execution skipped: run was cancelled."
                slot.is_error = True
                return
            exec_key = make_execution_key(snapshot.run_id, turn_index, slot.call.id)
            # 执行前落盘 PENDING；若执行期间进程崩溃，WAL 忠实停留在 PENDING 供恢复判定
            await self._record_tool_pending(
                snapshot=snapshot,
                turn_index=turn_index,
                call=slot.call,
                spec=slot.spec,
            )
            output, elapsed_ms, is_error, timed_out, error_type = (
                await self._invoke_tool_with_timeout(
                    ctx=ctx,
                    call=slot.call,
                    spec=slot.spec,
                    event_sink=event_sink,
                )
            )
            eval_result = await self._evaluate_tool_output_guardrails(
                ctx=ctx,
                call=slot.call,
                spec=slot.spec,
                output=output,
            )
            wal_state: ToolExecState = (
                "BLOCKED"
                if eval_result.hard_blocked
                else ("FAILED" if is_error else "SUCCEEDED")
            )
            # 即时提交已脱敏/阻断后的安全输出至 WAL，严禁敏感明文触盘
            await self._update_tool_state(
                execution_key=exec_key,
                state=wal_state,
                result_text=eval_result.output,
            )
            slot.state = "executed"
            slot.output = eval_result.output
            slot.output_eval = eval_result
            slot.elapsed_ms = elapsed_ms
            slot.is_error = is_error
            slot.timed_out = timed_out
            slot.error_type = error_type

        for is_concurrent, segment in _build_execution_segments(slots):
            if is_concurrent:
                await asyncio.gather(*(_exec_slot(slot) for slot in segment))
            else:
                await _exec_slot(segment[0])

        # 阶段 3 — 后置治理与按原序回写（严格 0..N-1）
        for slot in slots:
            if slot.state == "paused":
                continue

            if slot.state == "blocked":
                snapshot.messages.append(
                    Message(
                        role="tool",
                        name=slot.call.name,
                        tool_call_id=slot.call.id,
                        content=slot.output,
                    )
                )
                if event_sink is not None:
                    event_sink(
                        StreamEvent(
                            kind="tool_call_output",
                            turn_index=turn_index,
                            agent=agent_name,
                            tool_call=slot.call,
                            tool_output=slot.output,
                        )
                    )
                continue

            if slot.state == "skipped":
                snapshot.messages.append(
                    Message(
                        role="tool",
                        name=slot.call.name,
                        tool_call_id=slot.call.id,
                        content=slot.output,
                    )
                )
                self._emit_trace(
                    run_id=snapshot.run_id,
                    parent_run_id=parent_run_id,
                    event_type="tool_error",
                    turn_index=turn_index,
                    agent=agent_name,
                    latency_ms=0.0,
                    data={
                        "tool": slot.call.name,
                        "tool_call_id": slot.call.id,
                        "output_chars": len(slot.output),
                    },
                )
                if event_sink is not None:
                    event_sink(
                        StreamEvent(
                            kind="tool_call_output",
                            turn_index=turn_index,
                            agent=agent_name,
                            tool_call=slot.call,
                            tool_output=slot.output,
                        )
                    )
                continue

            # 已执行槽位：按 0..N-1 补发护栏事件/抛错 -> 逆序 after_tool -> 同步卸载 WAL -> 回写历史与事件
            assert slot.output_eval is not None
            wal_state_final: ToolExecState = (
                "BLOCKED"
                if slot.output_eval.hard_blocked
                else ("FAILED" if slot.is_error else "SUCCEEDED")
            )
            output = self._finalize_tool_output_guardrails(
                ctx=ctx,
                call=slot.call,
                eval_result=slot.output_eval,
                event_sink=event_sink,
                parent_run_id=parent_run_id,
            )
            output = await self._middleware_chain.run_after_tool(ctx, slot.call, output)
            ref_id = extract_offload_ref_id(output)
            if output != slot.output_eval.output or ref_id is not None:
                await self._update_tool_state(
                    execution_key=make_execution_key(snapshot.run_id, turn_index, slot.call.id),
                    state=wal_state_final,
                    result_text=output,
                    offload_ref_id=ref_id,
                )

            snapshot.messages.append(
                Message(
                    role="tool",
                    name=slot.call.name,
                    tool_call_id=slot.call.id,
                    content=output,
                )
            )
            trace_data: dict[str, Any] = {
                "tool": slot.call.name,
                "tool_call_id": slot.call.id,
                "output_chars": len(output),
            }
            if slot.timed_out:
                trace_data["timed_out"] = True
                trace_data["error_type"] = "ToolTimeoutError"
            elif slot.error_type is not None:
                trace_data["error_type"] = slot.error_type

            self._emit_trace(
                run_id=snapshot.run_id,
                parent_run_id=parent_run_id,
                event_type="tool_error" if slot.is_error else "tool_call",
                turn_index=turn_index,
                agent=agent_name,
                latency_ms=slot.elapsed_ms,
                data=trace_data,
            )
            if event_sink is not None:
                event_sink(
                    StreamEvent(
                        kind="tool_call_output",
                        turn_index=turn_index,
                        agent=agent_name,
                        tool_call=slot.call,
                        tool_output=output,
                    )
                )

        return paused_approvals
