"""`RetryingModelProvider` 与 `parse_retry_after` 离线单元测试与故障注入测试（AC1）。

覆盖范围：
  1. `parse_retry_after`：数字秒数、负数/零、非法字符串/NaN/Inf、RFC 9110 HTTP-date（含无时区 UTC 解释与过期夹紧）。
  2. 构造参数边界校验（负数/NaN/Inf/越界 jitter_ratio）。
  3. 瞬态可重试故障（408/429/500/502/503/504 与 httpx.TimeoutException/NetworkError）在 max_retries 内重试成功。
  4. 不可重试故障（400/401/403/404/422、普通 ValueError）零重试立即抛出。
  5. 指数退避 + 确定性 jitter 精确数值验证，以及 `OpenAICompatibleProvider` 透传 `Retry-After` 与 `max_delay_sec` 夹紧。
  6. 半截流红线：已吐出 `text_delta` 或 `tool_call_delta` 后发生网络/超时故障绝不重试，绝不重复吐出文本。
  7. 取消红线：流消费期与退避睡眠期触发 `asyncio.CancelledError` 绝不吞掉且底层流可靠关闭。
  8. 异步上下文管理器与 `aclose()` 代理释放。
"""

from __future__ import annotations

import asyncio
import email.utils
import json
from collections.abc import AsyncIterator, Callable
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest

from src.core.types import Message, ModelChunk, TokenUsage
from src.providers.openai_compat import (
    OpenAICompatibleProvider,
    ProviderHTTPError,
    assemble_stream_response,
)
from src.providers.retrying import (
    DEFAULT_RETRYABLE_STATUS_CODES,
    RetryingModelProvider,
    parse_retry_after,
)


def _sse_payload(events: list[dict[str, object]]) -> bytes:
    """构造标准 OpenAI SSE 字节流（附带 `[DONE]` 结束帧）。"""
    lines = [f"data: {json.dumps(ev, ensure_ascii=False)}\n\n" for ev in events]
    lines.append("data: [DONE]\n\n")
    return "".join(lines).encode("utf-8")


class _FaultInjectingProvider:
    """支持按尝试次数注入异常、半截流故障与流关闭计数的离线测试桩 Provider。"""

    def __init__(
        self,
        attempts: list[Callable[[], AsyncIterator[ModelChunk]]],
    ) -> None:
        self._attempts = list(attempts)
        self.call_count = 0
        self.closed_streams = 0
        self.provider_closed = False

    def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """按预设脚本返回本次尝试的异步分片流，并精确统计调用与流关闭次数。"""
        _ = (messages, tools, model, temperature, response_format)
        self.call_count += 1
        assert self._attempts, "FaultInjectingProvider ran out of scripted attempts."
        factory = self._attempts.pop(0)

        async def _wrapped() -> AsyncIterator[ModelChunk]:
            inner = factory()
            try:
                async for chunk in inner:
                    yield chunk
            finally:
                aclose = getattr(inner, "aclose", None)
                if callable(aclose):
                    await aclose()
                self.closed_streams += 1

        return _wrapped()

    async def aclose(self) -> None:
        """记录底层 Provider 连接池被代理关闭。"""
        self.provider_closed = True


def _ok_stream(*texts: str) -> Callable[[], AsyncIterator[ModelChunk]]:
    """构造正常产出文本分片、Token 统计与 done 帧的流工厂。"""

    async def _gen() -> AsyncIterator[ModelChunk]:
        for t in texts:
            yield ModelChunk(kind="text_delta", text=t)
        yield ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=10, completion_tokens=5))
        yield ModelChunk(kind="done")

    return _gen


def _fail_immediately(exc: BaseException) -> Callable[[], AsyncIterator[ModelChunk]]:
    """构造在产出任何载荷前立即抛错的流工厂。"""

    async def _gen() -> AsyncIterator[ModelChunk]:
        raise exc
        yield ModelChunk(kind="done")  # pragma: no cover

    return _gen


def test_parse_retry_after_numeric_http_date_and_invalid_values() -> None:
    """验证 `parse_retry_after` 对数字秒数、HTTP-date、无时区日期、过期日期及非法输入的解析规则。"""
    # 空值与空白串返回 None
    assert parse_retry_after(None) is None
    assert parse_retry_after("") is None
    assert parse_retry_after("   ") is None

    # 非负数字与小数秒数正常解析，负数夹紧为 0.0
    assert parse_retry_after("0") == 0.0
    assert parse_retry_after("2.5") == 2.5
    assert parse_retry_after("  12  ") == 12.0
    assert parse_retry_after("-3.5") == 0.0

    # NaN / Inf / 非法文本回退返回 None
    assert parse_retry_after("nan") is None
    assert parse_retry_after("inf") is None
    assert parse_retry_after("-inf") is None
    assert parse_retry_after("not-a-valid-header") is None

    # RFC 9110 HTTP-date：未来时间精确计算差值，过去时间夹紧为 0.0
    fixed_now = datetime(2026, 12, 19, 12, 0, 0, tzinfo=UTC).timestamp()
    future_date = email.utils.format_datetime(
        datetime(2026, 12, 19, 12, 0, 45, tzinfo=UTC),
        usegmt=True,
    )
    past_date = email.utils.format_datetime(
        datetime(2026, 12, 19, 11, 59, 0, tzinfo=UTC),
        usegmt=True,
    )
    assert parse_retry_after(future_date, now=fixed_now) == pytest.approx(45.0, abs=1e-6)
    assert parse_retry_after(past_date, now=fixed_now) == 0.0

    # 缺失时区信息的日期按 UTC 处理
    naive_future = "Sat, 19 Dec 2026 12:01:00"
    assert parse_retry_after(naive_future, now=fixed_now) == pytest.approx(60.0, abs=1e-6)


def test_retrying_provider_constructor_validation() -> None:
    """验证 `RetryingModelProvider` 构造阶段对非法退避参数执行 Fail-Fast `ValueError` 校验。"""
    dummy = _FaultInjectingProvider([])

    with pytest.raises(ValueError, match="max_retries"):
        RetryingModelProvider(dummy, max_retries=-1)
    with pytest.raises(ValueError, match="base_delay_sec"):
        RetryingModelProvider(dummy, base_delay_sec=-0.1)
    with pytest.raises(ValueError, match="base_delay_sec"):
        RetryingModelProvider(dummy, base_delay_sec=float("inf"))
    with pytest.raises(ValueError, match="max_delay_sec"):
        RetryingModelProvider(dummy, max_delay_sec=-1.0)
    with pytest.raises(ValueError, match="max_delay_sec"):
        RetryingModelProvider(dummy, max_delay_sec=float("nan"))
    with pytest.raises(ValueError, match="jitter_ratio"):
        RetryingModelProvider(dummy, jitter_ratio=-0.01)
    with pytest.raises(ValueError, match="jitter_ratio"):
        RetryingModelProvider(dummy, jitter_ratio=1.01)


@pytest.mark.parametrize("status_code", sorted(DEFAULT_RETRYABLE_STATUS_CODES))
async def test_retrying_retries_all_default_transient_http_status_codes(status_code: int) -> None:
    """验证 408/429/500/502/503/504 瞬态 HTTP 状态码均在重试后成功产出完整响应。"""
    recorded_sleeps: list[float] = []
    retry_events: list[tuple[int, int, float]] = []

    async def fake_sleep(sec: float) -> None:
        recorded_sleeps.append(sec)

    inner = _FaultInjectingProvider(
        [
            _fail_immediately(ProviderHTTPError(status_code, f"transient {status_code}")),
            _ok_stream("recovered-", str(status_code)),
        ]
    )
    provider = RetryingModelProvider(
        inner,
        max_retries=2,
        base_delay_sec=0.5,
        jitter_ratio=0.0,
        sleep_fn=fake_sleep,
        on_retry=lambda n, exc, delay: retry_events.append(
            (n, getattr(exc, "status_code", -1), delay)
        ),
    )

    resp = await assemble_stream_response(
        provider.stream([Message(role="user", content="ping")], [], "test-model")
    )

    assert resp.content == f"recovered-{status_code}"
    assert inner.call_count == 2
    assert inner.closed_streams == 2
    assert recorded_sleeps == [0.5]
    assert retry_events == [(1, status_code, 0.5)]


async def test_retrying_retries_httpx_timeout_and_network_errors_with_backoff_and_jitter() -> None:
    """验证 `httpx.TimeoutException`/`httpx.NetworkError` 重试与指数退避 + 确定性 jitter 精确数值。"""
    recorded_sleeps: list[float] = []
    # 固定随机序列：0.0 -> -jitter；1.0 -> +jitter；0.5 -> 0 jitter
    rng_values = iter([0.0, 1.0, 0.5])

    async def fake_sleep(sec: float) -> None:
        recorded_sleeps.append(sec)

    inner = _FaultInjectingProvider(
        [
            _fail_immediately(httpx.ReadTimeout("read timed out")),
            _fail_immediately(httpx.ConnectError("connection reset")),
            _fail_immediately(httpx.ReadError("socket read failed")),
            _ok_stream("finally-ok"),
        ]
    )
    provider = RetryingModelProvider(
        inner,
        max_retries=3,
        base_delay_sec=1.0,
        max_delay_sec=3.0,
        jitter_ratio=0.25,
        sleep_fn=fake_sleep,
        rng=lambda: next(rng_values),
    )

    resp = await assemble_stream_response(
        provider.stream([Message(role="user", content="hi")], [], "test-model")
    )

    assert resp.content == "finally-ok"
    assert inner.call_count == 4
    # attempt=0: exp=1.0, rng=0.0 -> 1.0 * (1 - 0.25) = 0.75
    # attempt=1: exp=2.0, rng=1.0 -> 2.0 * (1 + 0.25) = 2.5
    # attempt=2: exp=min(3.0, 4.0)=3.0, rng=0.5 -> 3.0
    assert recorded_sleeps == pytest.approx([0.75, 2.5, 3.0])


@pytest.mark.parametrize("status_code", [400, 401, 403, 404, 422])
async def test_retrying_does_not_retry_non_retryable_http_errors(status_code: int) -> None:
    """验证 400/401/403/404/422 等客户端错误零重试，立即原样抛出 `ProviderHTTPError`。"""
    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    inner = _FaultInjectingProvider(
        [
            _fail_immediately(ProviderHTTPError(status_code, "bad request")),
            _ok_stream("should-never-be-called"),
        ]
    )
    provider = RetryingModelProvider(inner, max_retries=3, sleep_fn=fake_sleep)

    with pytest.raises(ProviderHTTPError) as exc_info:
        await assemble_stream_response(
            provider.stream([Message(role="user", content="hi")], [], "test-model")
        )

    assert exc_info.value.status_code == status_code
    assert inner.call_count == 1
    assert sleeps == []


async def test_retrying_does_not_retry_non_transport_exception_and_respects_exhaustion() -> None:
    """验证非传输异常（如 JSON/ValueError）零重试，且可重试错误耗尽 `max_retries` 后抛出最后一次异常。"""
    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    # 非传输异常零重试
    inner_bad = _FaultInjectingProvider([_fail_immediately(ValueError("malformed payload"))])
    provider_bad = RetryingModelProvider(inner_bad, max_retries=3, sleep_fn=fake_sleep)
    with pytest.raises(ValueError, match="malformed payload"):
        await assemble_stream_response(
            provider_bad.stream([Message(role="user", content="hi")], [], "m")
        )
    assert inner_bad.call_count == 1
    assert sleeps == []

    # 可重试异常耗尽 max_retries=2（总尝试 3 次，等待 2 次）
    inner_exhaust = _FaultInjectingProvider(
        [
            _fail_immediately(ProviderHTTPError(503, "busy-1")),
            _fail_immediately(ProviderHTTPError(503, "busy-2")),
            _fail_immediately(ProviderHTTPError(503, "busy-3")),
        ]
    )
    provider_exhaust = RetryingModelProvider(
        inner_exhaust,
        max_retries=2,
        base_delay_sec=0.2,
        jitter_ratio=0.0,
        sleep_fn=fake_sleep,
    )
    with pytest.raises(ProviderHTTPError, match="busy-3"):
        await assemble_stream_response(
            provider_exhaust.stream([Message(role="user", content="hi")], [], "m")
        )
    assert inner_exhaust.call_count == 3
    assert sleeps == pytest.approx([0.2, 0.4])


async def test_openai_compat_retry_after_numeric_http_date_and_clamping() -> None:
    """结合 `httpx.MockTransport` 验证 `OpenAICompatibleProvider` 透传 `Retry-After`（数字/HTTP-date/夹紧）。"""
    recorded_sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        recorded_sleeps.append(sec)

    # 构造约 60 秒后的 HTTP-date，验证会被 max_delay_sec=5.0 夹紧
    far_future_dt = datetime.fromtimestamp(datetime.now(UTC).timestamp() + 60.0, tz=UTC)
    http_date_header = email.utils.format_datetime(far_future_dt, usegmt=True)
    call_idx = 0

    def transport_handler(_request: httpx.Request) -> httpx.Response:
        nonlocal call_idx
        call_idx += 1
        if call_idx == 1:
            # 1) 数字秒数 1.5（小于 max_delay_sec=5.0，直接采用 1.5）
            return httpx.Response(429, text="rate limited 1", headers={"Retry-After": "1.5"})
        if call_idx == 2:
            # 2) HTTP-date 约 60s（超过 max_delay_sec=5.0，应夹紧为 5.0）
            return httpx.Response(503, text="unavailable 2", headers={"retry-after": http_date_header})
        if call_idx == 3:
            # 3) 超大数字 999（应夹紧为 5.0）
            return httpx.Response(429, text="rate limited 3", headers={"Retry-After": "999"})
        return httpx.Response(
            200,
            content=_sse_payload([{"choices": [{"delta": {"content": "all-good"}}]}]),
            headers={"content-type": "text/event-stream"},
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(transport_handler))
    base_provider = OpenAICompatibleProvider("https://api.example.test/v1", "sk-test", client=client)
    retrying = RetryingModelProvider(
        base_provider,
        max_retries=3,
        base_delay_sec=0.1,
        max_delay_sec=5.0,
        jitter_ratio=0.0,
        sleep_fn=fake_sleep,
    )

    resp = await assemble_stream_response(
        retrying.stream([Message(role="user", content="hello")], [], "gpt-test")
    )
    await client.aclose()

    assert resp.content == "all-good"
    assert call_idx == 4
    assert recorded_sleeps == pytest.approx([1.5, 5.0, 5.0])


def test_provider_http_error_extracts_retry_after_case_insensitively() -> None:
    """验证 `ProviderHTTPError` 向后兼容构造与响应头大小写不敏感提取 `Retry-After`。"""
    legacy = ProviderHTTPError(500, "boom")
    assert legacy.status_code == 500
    assert legacy.retry_after is None
    assert legacy.headers == {}

    from_headers = ProviderHTTPError(429, "slow down", headers={"X-Req": "1", "RETRY-AFTER": "7"})
    assert from_headers.retry_after == "7"
    assert from_headers.headers["X-Req"] == "1"

    explicit = ProviderHTTPError(429, "slow down", retry_after="3", headers={"Retry-After": "9"})
    assert explicit.retry_after == "3"


@pytest.mark.parametrize(
    ("first_chunk", "midstream_exc"),
    [
        (ModelChunk(kind="text_delta", text="partial-text"), httpx.ReadError("mid-stream tcp reset")),
        (
            ModelChunk(
                kind="tool_call_delta",
                tool_call_index=0,
                tool_call_id="c1",
                tool_name="lookup",
                arguments_delta='{"q":',
            ),
            httpx.ReadTimeout("mid-stream read timeout"),
        ),
    ],
)
async def test_retrying_never_retries_after_partial_stream_payload(
    first_chunk: ModelChunk,
    midstream_exc: Exception,
) -> None:
    """半截流红线：底层流只要吐出过任意 `text_delta` 或 `tool_call_delta`，后续遇到可重试故障也绝不重试。"""
    sleeps: list[float] = []

    async def fake_sleep(sec: float) -> None:
        sleeps.append(sec)

    async def _half_stream_then_crash() -> AsyncIterator[ModelChunk]:
        yield first_chunk
        raise midstream_exc

    inner = _FaultInjectingProvider(
        [
            _half_stream_then_crash,
            _ok_stream("duplicate-must-never-appear"),
        ]
    )
    provider = RetryingModelProvider(inner, max_retries=3, sleep_fn=fake_sleep)

    received: list[ModelChunk] = []
    with pytest.raises(type(midstream_exc)):
        async for chunk in provider.stream([Message(role="user", content="hi")], [], "m"):
            received.append(chunk)

    # 消费方仅收到首次载荷，无重试、无重复内容，且底层流可靠关闭
    assert received == [first_chunk]
    assert inner.call_count == 1
    assert inner.closed_streams == 1
    assert sleeps == []


async def test_retrying_propagates_cancellation_during_stream_and_closes_underlying_stream() -> None:
    """取消红线 1：流消费期被外部 Task 取消时，`CancelledError` 不被吞掉且底层流立即关闭。"""
    chunk_emitted = asyncio.Event()

    async def _slow_stream() -> AsyncIterator[ModelChunk]:
        yield ModelChunk(kind="text_delta", text="first ")
        chunk_emitted.set()
        await asyncio.sleep(10.0)
        yield ModelChunk(kind="done")

    inner = _FaultInjectingProvider([_slow_stream, _ok_stream("must-not-retry")])
    provider = RetryingModelProvider(inner, max_retries=3)

    received: list[str] = []

    async def _consumer() -> None:
        async for chunk in provider.stream([Message(role="user", content="hi")], [], "m"):
            if chunk.kind == "text_delta":
                received.append(chunk.text)

    task = asyncio.create_task(_consumer())
    await asyncio.wait_for(chunk_emitted.wait(), timeout=2.0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert received == ["first "]
    assert inner.call_count == 1
    assert inner.closed_streams == 1


async def test_retrying_propagates_cancellation_during_backoff_sleep() -> None:
    """取消红线 2：退避睡眠期被外部取消时，`CancelledError` 立即传播、前序流已关闭且不发起下一次尝试。"""
    sleep_entered = asyncio.Event()

    async def blocking_sleep(_sec: float) -> None:
        sleep_entered.set()
        await asyncio.sleep(10.0)

    inner = _FaultInjectingProvider(
        [
            _fail_immediately(ProviderHTTPError(429, "rate limit")),
            _ok_stream("should-not-run"),
        ]
    )
    provider = RetryingModelProvider(inner, max_retries=3, sleep_fn=blocking_sleep)

    async def _consumer() -> None:
        async for _chunk in provider.stream([Message(role="user", content="hi")], [], "m"):
            pass

    task = asyncio.create_task(_consumer())
    await asyncio.wait_for(sleep_entered.wait(), timeout=2.0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task

    assert inner.call_count == 1
    assert inner.closed_streams == 1


async def test_retrying_context_manager_proxies_aclose() -> None:
    """验证 `RetryingModelProvider` 支持 `async with` 并向上代理关闭底层 Provider。"""
    inner = _FaultInjectingProvider([])
    async with RetryingModelProvider(inner) as wrapped:
        assert inner.provider_closed is False
        assert isinstance(wrapped, RetryingModelProvider)
    assert inner.provider_closed is True
