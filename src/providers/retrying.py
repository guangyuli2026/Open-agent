"""传输层独立的 `ModelProvider` 重试装饰器。

架构位置与上下游关系：
  - 位于 `src/providers/` 传输层，以装饰器模式包裹任意满足 `ModelProvider` 协议的实例
    （如 `OpenAICompatibleProvider`），对上游 `Runner` 保持完全透明。
  - 重试职责严格限定在传输层，避免与 `Middleware` 钩子顺序及流式消费产生状态耦合。

核心安全不变量：
  1. 半截流绝不重试：一旦底层流产出任意 `text_delta` 或 `tool_call_delta`，立即置位
     `emitted_payload = True`；此后若发生任何断流或超时，严禁重试，防止重复输出污染会话。
  2. 取消信号绝不吞掉：`asyncio.CancelledError` 永不进入重试分支，确保外部取消立即传播。
  3. 底层流可靠回收：每次尝试均在 `finally` 中关闭底层异步流后再进入退避等待或退出。
"""

from __future__ import annotations

import asyncio
import email.utils
import inspect
import math
import random
import time
from collections.abc import AsyncIterator, Awaitable, Callable
from datetime import UTC
from typing import Any, cast

import httpx

from src.core.protocols import ModelProvider
from src.core.trace import JsonlTracer
from src.core.types import Message, ModelChunk
from src.providers.openai_compat import ProviderHTTPError

# 默认允许传输层重试的瞬态 HTTP 状态码集合（超时、限流及 5xx 服务端异常）
DEFAULT_RETRYABLE_STATUS_CODES: frozenset[int] = frozenset({408, 429, 500, 502, 503, 504})

# 重试观测回调签名：(第 N 次重试编号（从 1 开始）, 触发重试的异常, 本次等待秒数)
RetryCallback = Callable[[int, BaseException, float], None]


def parse_retry_after(value: str | None, *, now: float | None = None) -> float | None:
    """解析 HTTP `Retry-After` 响应头，支持非负数字秒数与 RFC 9110 HTTP-date 格式。

    Args:
        value: 原始 `Retry-After` 响应头字符串；为 `None` 或空白时返回 `None`。
        now: 可选当前 Unix 时间戳（秒），供单测确定性校验 HTTP-date 差值；默认取 `time.time()`。

    Returns:
        解析得到的非负等待秒数（已过期日期夹紧为 `0.0`）；格式非法时返回 `None` 以回退指数退避。
    """
    if value is None:
        return None
    stripped = value.strip()
    if not stripped:
        return None

    try:
        parsed_seconds = float(stripped)
    except ValueError:
        parsed_seconds = None

    if parsed_seconds is not None:
        if not math.isfinite(parsed_seconds):
            return None
        return max(0.0, parsed_seconds)

    try:
        dt = email.utils.parsedate_to_datetime(stripped)
    except (TypeError, ValueError, OverflowError):
        return None

    # RFC 9110 HTTP-date 若缺失时区信息，按 UTC 解释
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=UTC)
    current_ts = now if now is not None else time.time()
    return max(0.0, dt.timestamp() - current_ts)


class RetryingModelProvider:
    """遵循 `ModelProvider` 协议的传输层独立重试装饰器。

    支持指数退避 + 双向抖动（jitter）、`Retry-After` 头优先退避、半截流安全保护与底层流关闭。

    Attributes:
        _inner: 被装饰的底层 `ModelProvider` 实例。
        _max_retries: 允许的最大重试次数（总尝试次数上限为 `max_retries + 1`）。
        _base_delay_sec: 指数退避基数（秒）。
        _max_delay_sec: 单次退避等待上限（秒），同时用于夹紧服务端 `Retry-After`。
        _jitter_ratio: 抖动比例，范围 `[0.0, 1.0]`；为 `0.0` 时严格按确定性指数退避。
        _retryable_status_codes: 可重试 HTTP 状态码集合。
        _sleep_fn: 异步等待函数（默认 `asyncio.sleep`，测试可注入桩函数）。
        _rng: 返回 `[0.0, 1.0)` 浮点数的随机源（默认 `random.random`）。
        _on_retry: 每次重试等待前触发的可选观测回调。
    """

    def __init__(
        self,
        inner: ModelProvider,
        *,
        max_retries: int = 3,
        base_delay_sec: float = 0.5,
        max_delay_sec: float = 30.0,
        jitter_ratio: float = 0.25,
        retryable_status_codes: frozenset[int] = DEFAULT_RETRYABLE_STATUS_CODES,
        sleep_fn: Callable[[float], Awaitable[None]] = asyncio.sleep,
        rng: Callable[[], float] = random.random,
        on_retry: RetryCallback | None = None,
        tracer: JsonlTracer | None = None,
    ) -> None:
        """初始化重试装饰器并校验退避参数边界。

        Args:
            inner: 被包裹的底层 `ModelProvider`。
            max_retries: 最大重试次数，必须 `>= 0`。
            base_delay_sec: 初始退避秒数，必须为有限非负数。
            max_delay_sec: 最大退避秒数，必须为有限非负数。
            jitter_ratio: 抖动系数，必须位于 `[0.0, 1.0]`。
            retryable_status_codes: 判定为可重试的 HTTP 状态码集合。
            sleep_fn: 退避等待异步函数。
            rng: `[0.0, 1.0)` 伪随机数生成函数。
            on_retry: 可选重试前钩子，接收 `(retry_number, exc, delay_sec)`。

        Raises:
            ValueError: 任一重试次数、等待时间或抖动系数越界时抛出。
        """
        if max_retries < 0:
            raise ValueError(f"max_retries must be >= 0, got {max_retries}.")
        if not math.isfinite(base_delay_sec) or base_delay_sec < 0.0:
            raise ValueError(f"base_delay_sec must be a finite number >= 0, got {base_delay_sec}.")
        if not math.isfinite(max_delay_sec) or max_delay_sec < 0.0:
            raise ValueError(f"max_delay_sec must be a finite number >= 0, got {max_delay_sec}.")
        if not math.isfinite(jitter_ratio) or not (0.0 <= jitter_ratio <= 1.0):
            raise ValueError(f"jitter_ratio must be within [0.0, 1.0], got {jitter_ratio}.")

        self._inner = inner
        self._max_retries = max_retries
        self._base_delay_sec = base_delay_sec
        self._max_delay_sec = max_delay_sec
        self._jitter_ratio = jitter_ratio
        self._retryable_status_codes = frozenset(retryable_status_codes)
        self._sleep_fn = sleep_fn
        self._rng = rng
        self._on_retry = on_retry
        self._tracer = tracer

    async def aclose(self) -> None:
        """若被装饰 Provider 提供 `aclose()`，则向上代理关闭底层连接池。"""
        close_fn = getattr(self._inner, "aclose", None)
        if callable(close_fn):
            maybe_coro = close_fn()
            if inspect.isawaitable(maybe_coro):
                await maybe_coro

    async def __aenter__(self) -> RetryingModelProvider:
        """进入异步上下文管理器并返回当前重试装饰器实例。"""
        return self

    async def __aexit__(self, *_: object) -> None:
        """退出异步上下文管理器时代理关闭底层 Provider。"""
        await self.aclose()

    def _is_retryable(self, exc: BaseException) -> bool:
        """判定异常是否属于传输层可重试故障（严禁将 `CancelledError` 判为可重试）。

        Args:
            exc: 本次流式调用捕获的异常对象。

        Returns:
            属于可重试状态码或 `httpx` 超时/网络异常时返回 `True`，否则返回 `False`。
        """
        if isinstance(exc, asyncio.CancelledError):
            return False
        if isinstance(exc, ProviderHTTPError):
            return exc.status_code in self._retryable_status_codes
        return isinstance(
            exc,
            (httpx.TimeoutException, httpx.NetworkError, httpx.RemoteProtocolError),
        )

    def _compute_delay(self, attempt: int, exc: BaseException) -> float:
        """计算下一次重试前的退避时长（优先采纳受 `max_delay_sec` 夹紧的 `Retry-After`）。

        Args:
            attempt: 当前失败尝试的从 0 起始编号（首次失败 `attempt == 0`）。
            exc: 触发本次重试的异常对象。

        Returns:
            夹紧在 `[0.0, self._max_delay_sec]` 内的退避等待秒数。
        """
        if isinstance(exc, ProviderHTTPError):
            retry_after_sec = parse_retry_after(exc.retry_after)
            if retry_after_sec is not None:
                return min(self._max_delay_sec, max(0.0, retry_after_sec))

        exp_delay = float(min(self._max_delay_sec, self._base_delay_sec * (2**attempt)))
        if self._jitter_ratio == 0.0:
            return exp_delay
        jitter = exp_delay * self._jitter_ratio * (2.0 * self._rng() - 1.0)
        return min(self._max_delay_sec, max(0.0, exp_delay + jitter))

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
        max_tokens: int | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """流式调用底层 `ModelProvider`，仅在未产出有效载荷前对可重试故障执行退避重试。

        Args:
            messages: 本轮完整会话消息列表。
            tools: OpenAI 协议工具定义列表。
            model: 目标模型标识符。
            temperature: 采样温度。
            response_format: 可选原生结构化输出格式声明。

        Yields:
            从底层 `ModelProvider` 透传的 `ModelChunk` 增量分片。

        Raises:
            asyncio.CancelledError: 外部取消时立即关闭底层流并原样向上传播。
            ProviderHTTPError: 不可重试状态码、已产出半截流或重试耗尽时原样抛出。
            httpx.HTTPError: 已产出半截流或网络/超时重试耗尽时原样抛出。
        """
        # 半截流保护状态位：一旦产出文本或工具调用增量，后续任何异常都禁止重试
        emitted_payload = False

        for attempt in range(self._max_retries + 1):
            inner_stream: AsyncIterator[ModelChunk] | None = None
            retry_exc: Exception | None = None
            try:
                if max_tokens is not None:
                    inner_stream = cast(Any, self._inner).stream(
                        messages,
                        tools,
                        model,
                        temperature=temperature,
                        response_format=response_format,
                        max_tokens=max_tokens,
                    )
                else:
                    inner_stream = self._inner.stream(
                        messages,
                        tools,
                        model,
                        temperature=temperature,
                        response_format=response_format,
                    )
                async for chunk in inner_stream:
                    if chunk.kind in ("text_delta", "tool_call_delta"):
                        emitted_payload = True
                    yield chunk
                return
            except asyncio.CancelledError:
                raise
            except Exception as exc:
                if emitted_payload or attempt >= self._max_retries or not self._is_retryable(exc):
                    raise
                retry_exc = exc
            finally:
                # 无论正常结束、中断、异常或取消，均先彻底关闭底层流再进入退避等待
                if inner_stream is not None:
                    aclose = getattr(inner_stream, "aclose", None)
                    if callable(aclose):
                        maybe_awaitable = aclose()
                        if inspect.isawaitable(maybe_awaitable):
                            await maybe_awaitable

            assert retry_exc is not None
            delay = self._compute_delay(attempt, retry_exc)
            if self._tracer is not None:
                self._tracer.emit(
                    run_id="",
                    event_type="model_retry",
                    data={
                        "retry": attempt + 1,
                        "error_type": type(retry_exc).__name__,
                        "error": str(retry_exc)[:300],
                        "delay_sec": round(delay, 3),
                    },
                )
            if self._on_retry is not None:
                self._on_retry(attempt + 1, retry_exc, delay)
            await self._sleep_fn(delay)
