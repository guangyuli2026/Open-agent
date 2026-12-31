"""运行时 Middleware 管线调度器与内置韧性治理中间件。

架构位置与上下游关系：
  - 基于 `src/core/protocols.py` 中冻结的 `Middleware` Protocol 构建，由 `Runner` 在每轮模型
    调用与工具执行的前后节点统一调度。
  - 提供 `BaseMiddleware` 空实现基类、`MiddlewareChain` 洋葱模型调度器，以及开箱即用的
    `TokenBudgetMiddleware`（硬预算治理）与 `DoomLoopMiddleware`（按 `run_id` 隔离的死循环熔断）。

核心设计不变量：
  1. 洋葱模型执行顺序：对中间件序列 `[M1, M2, M3]`，`before_model` / `before_tool` 严格按
     `M1 -> M2 -> M3` 正序执行；`after_model` / `after_tool` 与 `cleanup_run` 严格按
     `M3 -> M2 -> M1` 逆序执行。
  2. 多协程零串扰与零内存泄漏：有状态中间件（如 `DoomLoopMiddleware`）严格以 `run_id`
     隔离运行态字典，并在 `Runner` 任意退出路径（完成/暂停/熔断/取消/失败/异常）的 `finally`
     中触发 `cleanup_run(run_id)` 释放状态。
  3. 取消安全：`cleanup_run` 绝不吞掉 `asyncio.CancelledError`，单个中间件清理异常不阻断其余清理。
"""

from __future__ import annotations

import asyncio
import inspect
import json
from collections import deque
from collections.abc import Sequence
from dataclasses import dataclass, field

from src.core.exceptions import DoomLoopDetected, TokenBudgetExceeded
from src.core.protocols import Middleware
from src.core.types import ModelResponse, ToolCall, ToolSpec, TurnContext


class BaseMiddleware:
    """`Middleware` Protocol 的默认空实现基类，业务中间件可按需覆写关心的生命周期钩子。

    Attributes:
        name: 中间件唯一标识名称。
    """

    name: str = "base_middleware"

    async def before_model(self, ctx: TurnContext) -> TurnContext:
        """模型流式请求发起前钩子（默认原样透传上下文）。

        Args:
            ctx: 本轮 `TurnContext`。

        Returns:
            可能经中间件加工后的 `TurnContext`。
        """
        return ctx

    async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse:
        """模型流式响应聚合且 Token 记账完成后钩子（默认原样透传响应）。

        Args:
            ctx: 本轮 `TurnContext`。
            response: 本轮聚合后的 `ModelResponse`。

        Returns:
            可能经中间件加工后的 `ModelResponse`。
        """
        return response

    async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall:
        """单个工具进入护栏与执行前的钩子（默认原样透传工具调用）。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 本次模型发起的 `ToolCall`。
            spec: 对应工具的 `ToolSpec`。

        Returns:
            可能经中间件改写或校验后的 `ToolCall`。
        """
        return call

    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
        """单个工具执行并经工具输出护栏处理后的钩子（默认原样透传文本）。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 已执行的 `ToolCall`。
            raw_output: 工具输出文本（可能已由 `ToolOutputGuardrail` 脱敏或阻断）。

        Returns:
            最终写入会话历史的文本结果。
        """
        return raw_output

    def on_run_end(self, run_id: str) -> None:
        """可选生命周期清理钩子：单次运行退出（含异常、取消与挂起）时由 `Runner` 调用。

        Args:
            run_id: 即将结束的运行唯一标识。
        """


class MiddlewareChain:
    """按洋葱模型调度 `Middleware` 管线：`before_*` 正序入，`after_*` 与清理逆序出。

    Attributes:
        _middlewares: 不可变元组形式保存的已注册中间件列表。
    """

    def __init__(self, middlewares: Sequence[Middleware] | None = None) -> None:
        """初始化中间件管线。

        Args:
            middlewares: 可选中间件序列；为空时构成空管线（零开销直通）。
        """
        self._middlewares: tuple[Middleware, ...] = tuple(middlewares) if middlewares else ()

    @property
    def middlewares(self) -> tuple[Middleware, ...]:
        """返回不可变中间件元组视图。"""
        return self._middlewares

    def __len__(self) -> int:
        """返回已注册中间件数量。"""
        return len(self._middlewares)

    def __bool__(self) -> bool:
        """管线中是否存在至少一个中间件。"""
        return bool(self._middlewares)

    async def run_before_model(self, ctx: TurnContext) -> TurnContext:
        """按正序执行所有中间件的 `before_model` 钩子。

        Args:
            ctx: 本轮初始 `TurnContext`。

        Returns:
            依次经过所有中间件处理后的 `TurnContext`。
        """
        current = ctx
        for mw in self._middlewares:
            current = await mw.before_model(current)
        return current

    async def run_after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse:
        """按逆序执行所有中间件的 `after_model` 钩子。

        Args:
            ctx: 本轮 `TurnContext`。
            response: 本轮模型响应。

        Returns:
            依次逆序经过所有中间件处理后的 `ModelResponse`。
        """
        current = response
        for mw in reversed(self._middlewares):
            current = await mw.after_model(ctx, current)
        return current

    async def run_before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall:
        """按正序执行所有中间件的 `before_tool` 钩子。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 本次待执行的 `ToolCall`。
            spec: 目标工具 `ToolSpec`。

        Returns:
            依次经过所有中间件处理后的 `ToolCall`。
        """
        current = call
        for mw in self._middlewares:
            current = await mw.before_tool(ctx, current, spec)
        return current

    async def run_after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
        """按逆序执行所有中间件的 `after_tool` 钩子。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 已执行的 `ToolCall`。
            raw_output: 工具返回文本。

        Returns:
            依次逆序经过所有中间件处理后的输出文本。
        """
        current = raw_output
        for mw in reversed(self._middlewares):
            current = await mw.after_tool(ctx, call, current)
        return current

    async def cleanup_run(self, run_id: str) -> None:
        """按逆序触发所有声明了可选 `on_run_end` 方法的中间件清理逻辑。

        不要求第三方中间件修改冻结的 `Middleware` Protocol；兼容同步与异步 `on_run_end`，
        单个中间件清理异常不会阻断其余中间件释放资源，`asyncio.CancelledError` 原样传播。

        Args:
            run_id: 需要释放状态的运行唯一标识。
        """
        for mw in reversed(self._middlewares):
            hook = getattr(mw, "on_run_end", None)
            if not callable(hook):
                continue
            try:
                maybe_coro = hook(run_id)
                if inspect.isawaitable(maybe_coro):
                    await maybe_coro
            except asyncio.CancelledError:
                raise
            except Exception:
                # 单个清理回调异常不阻断其余中间件回收，防止级联泄漏
                continue


class TokenBudgetMiddleware(BaseMiddleware):
    """基于 `RunConfig.max_total_tokens` 在模型调用前后实施硬预算控制。

    统计口径与阈值语义：
      - `consumed = snapshot.total_input_tokens + snapshot.total_output_tokens`。
      - `before_model`：检查 `limit <= 0` 或 `consumed >= limit`，在发起收费请求前立即熔断。
      - `after_model`：检查 `consumed > limit`（`Runner` 已提前完成本轮 usage 累加），允许刚好
        达到 `consumed == limit` 的最后一轮正常完成最终回复，若继续下一轮则在 `before_model` 拦截。

    Attributes:
        name: 固定为 `"token_budget"`。
    """

    name: str = "token_budget"

    async def before_model(self, ctx: TurnContext) -> TurnContext:
        """在发起模型请求前校验累计消耗是否已触达预算上限。

        Args:
            ctx: 本轮 `TurnContext`。

        Returns:
            校验通过时原样返回 `ctx`。

        Raises:
            TokenBudgetExceeded: `max_total_tokens <= 0` 或已消耗 Token 达到/超过上限时抛出。
        """
        limit = ctx.config.max_total_tokens
        if limit is None:
            return ctx
        consumed = ctx.snapshot.total_input_tokens + ctx.snapshot.total_output_tokens
        if limit <= 0 or consumed >= limit:
            raise TokenBudgetExceeded(
                f"Token budget exceeded before model call: consumed={consumed}, limit={limit}."
            )
        return ctx

    async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse:
        """在本轮模型响应完成且 usage 记账后校验是否超出预算上限。

        Args:
            ctx: 本轮 `TurnContext`。
            response: 本轮聚合后的 `ModelResponse`。

        Returns:
            校验通过时原样返回 `response`。

        Raises:
            TokenBudgetExceeded: 累计消耗严格大于 `max_total_tokens` 时抛出。
        """
        limit = ctx.config.max_total_tokens
        if limit is None:
            return response
        consumed = ctx.snapshot.total_input_tokens + ctx.snapshot.total_output_tokens
        if consumed > limit:
            raise TokenBudgetExceeded(
                f"Token budget exceeded after model call: consumed={consumed}, limit={limit}."
            )
        return response


@dataclass
class _DoomLoopState:
    """单个 `run_id` 作用域内的死循环滑动计数状态。

    Attributes:
        last_signature: 上一次工具调用的规范化签名 `(tool_name, canonical_args_json)`。
        consecutive_same_calls: 连续相同工具调用签名的累计次数。
        consecutive_errors: 连续返回错误前缀输出的累计次数。
    """

    last_signature: tuple[str, str] | None = None
    consecutive_same_calls: int = 0
    consecutive_errors: int = 0
    recent_signatures: deque[tuple[str, str]] = field(default_factory=lambda: deque(maxlen=12))


def _canonicalize_args(call: ToolCall) -> str:
    """将工具调用参数规范化为键序无关的稳定 JSON 串，用于识别语义相同的重复调用。

    Args:
        call: 待计算签名的 `ToolCall`。

    Returns:
        键排序、紧凑编码的 JSON 字符串；若原始 JSON 损坏或不可序列化则回退为 `arguments_json.strip()`。
    """
    if "_parse_error" not in call.arguments:
        try:
            return json.dumps(
                call.arguments,
                sort_keys=True,
                ensure_ascii=False,
                separators=(",", ":"),
            )
        except (TypeError, ValueError):
            pass
    return call.arguments_json.strip()


class DoomLoopMiddleware(BaseMiddleware):
    """按 `run_id` 严格隔离的死循环熔断中间件：检测连续重复工具调用与连续工具报错。

    同一实例可安全挂载于高并发共享 `Runner`，各并发运行的计数状态按 `run_id` 独立隔离，
    运行退出时由 `MiddlewareChain.cleanup_run` 自动回收防内存泄漏。

    Attributes:
        name: 固定为 `"doom_loop"`。
        _error_prefixes: 判定工具输出为报错结果的前缀元组。
        _states: 以 `run_id` 为键的并发隔离运行态字典。
    """

    name: str = "doom_loop"

    def __init__(
        self,
        *,
        error_prefixes: tuple[str, ...] = ("Tool error", "Error:"),
    ) -> None:
        """初始化死循环熔断中间件。

        Args:
            error_prefixes: 用于识别工具错误输出的前缀集合，默认匹配 `"Tool error"` 与 `"Error:"`。
        """
        self._error_prefixes: tuple[str, ...] = tuple(error_prefixes)
        # 按 run_id 索引的运行态追踪表，确保同实例并发零串扰
        self._states: dict[str, _DoomLoopState] = {}

    @property
    def active_run_count(self) -> int:
        """返回当前内存中追踪的活跃 `run_id` 数量（用于验证运行退出后零内存泄漏）。"""
        return len(self._states)

    def on_run_end(self, run_id: str) -> None:
        """清理指定 `run_id` 的内部计数状态，防止长驻进程内存泄漏。

        Args:
            run_id: 已退出运行的唯一标识。
        """
        self._states.pop(run_id, None)

    async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall:
        """在工具执行前检测连续相同 `(tool_name, canonical_args)` 调用死循环。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 本次工具调用对象。
            spec: 对应工具 `ToolSpec`。

        Returns:
            未触发熔断时原样返回 `call`。

        Raises:
            DoomLoopDetected: 连续相同工具调用达到 `config.doom_loop_threshold` 次时抛出。
        """
        threshold = ctx.config.doom_loop_threshold
        if threshold <= 0:
            return call

        state = self._states.setdefault(ctx.snapshot.run_id, _DoomLoopState())
        signature = (call.name, _canonicalize_args(call))
        if state.last_signature == signature:
            state.consecutive_same_calls += 1
        else:
            state.last_signature = signature
            state.consecutive_same_calls = 1

        if state.consecutive_same_calls >= threshold:
            raise DoomLoopDetected(
                f"Doom loop detected: tool '{call.name}' called {state.consecutive_same_calls} "
                f"consecutive times with identical arguments (threshold={threshold})."
            )

        state.recent_signatures.append(signature)
        if threshold >= 2:
            history = list(state.recent_signatures)
            for period in (2, 3):
                needed = period * threshold
                if len(history) < needed:
                    continue
                tail = history[-needed:]
                first_cycle = tail[:period]
                # 排除段内全相同的序列（已由周期 1 连续重复规则负责）
                if len(set(first_cycle)) <= 1:
                    continue
                if all(
                    tail[idx * period : (idx + 1) * period] == first_cycle
                    for idx in range(1, threshold)
                ):
                    raise DoomLoopDetected(
                        f"Doom loop detected: repeating {period}-step tool call oscillation "
                        f"detected ({threshold} cycles ending at '{call.name}')."
                    )
        return call

    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
        """在工具返回后检测连续报错死循环（成功输出自动归零错误计数）。

        Args:
            ctx: 本轮 `TurnContext`。
            call: 已执行的工具调用对象。
            raw_output: 工具返回文本。

        Returns:
            未触发熔断时原样返回 `raw_output`。

        Raises:
            DoomLoopDetected: 连续报错达到 `config.doom_loop_threshold` 次时抛出。
        """
        threshold = ctx.config.doom_loop_threshold
        if threshold <= 0:
            return raw_output

        state = self._states.setdefault(ctx.snapshot.run_id, _DoomLoopState())
        if self._error_prefixes and raw_output.startswith(self._error_prefixes):
            state.consecutive_errors += 1
            if state.consecutive_errors >= threshold:
                raise DoomLoopDetected(
                    f"Doom loop detected: {state.consecutive_errors} consecutive tool errors "
                    f"ending at tool '{call.name}' (threshold={threshold})."
                )
        else:
            state.consecutive_errors = 0
        return raw_output
