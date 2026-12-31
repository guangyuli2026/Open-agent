"""基于 `httpx.AsyncClient` 的 OpenAI 兼容流式 `ModelProvider` 实现。

支持 OpenAI、DeepSeek、Qwen 及标准中转站端点，核心设计不变量：
  1. 真 SSE 流式解析：增量产出 `text_delta`、`tool_call_delta`、`usage` 与 `done` 分片。
  2. 跨厂商元数据与缓存字段统一：兼容 OpenAI `prompt_tokens_details.cached_tokens` 与
     DeepSeek `prompt_cache_hit_tokens`，并在多轮回传时原样透传 `reasoning_content` 与
     工具级 `extra_content`（如 Gemini `thought_signature`）。
  3. 取消安全与流回收：依赖 `async with self._client.stream(...)` 在 `asyncio.CancelledError`
     发生时立即关闭底层 HTTP 流，且绝不吞掉取消异常。
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator, Mapping
from dataclasses import replace
from typing import Any

import httpx

from src.core.types import Message, ModelChunk, ModelResponse, TokenUsage, ToolCall


class ProviderHTTPError(RuntimeError):
    """上游模型 API 返回非 200 HTTP 状态码时抛出的显式错误。

    Attributes:
        status_code: HTTP 响应状态码。
        body: 响应体错误正文。
        headers: 原始 HTTP 响应头字典副本。
        retry_after: 大小写不敏感提取的 `Retry-After` 响应头值；缺失时为 `None`。
    """

    def __init__(
        self,
        status_code: int,
        body: str,
        *,
        retry_after: str | None = None,
        headers: Mapping[str, str] | None = None,
    ) -> None:
        """初始化 HTTP 错误对象并保留可选响应头与 `Retry-After` 退避提示。

        Args:
            status_code: HTTP 响应状态码。
            body: 响应体错误文本。
            retry_after: 可选显式传入的 `Retry-After` 头值。
            headers: 可选原始 HTTP 响应头映射。
        """
        super().__init__(f"Provider HTTP {status_code}: {body[:400]}")
        self.status_code = status_code
        self.body = body
        self.headers: dict[str, str] = dict(headers) if headers is not None else {}
        # 若未显式传入 retry_after，则从 headers 中大小写不敏感提取
        self.retry_after: str | None = (
            retry_after
            if retry_after is not None
            else next(
                (v for k, v in self.headers.items() if k.lower() == "retry-after"),
                None,
            )
        )


def _serialize_message(msg: Message) -> dict[str, Any]:
    """将内部 `Message` 序列化为 OpenAI Chat Completions 请求体，原样透传厂商扩展字段。"""
    payload: dict[str, Any] = {"role": msg.role}
    if msg.content is not None:
        payload["content"] = msg.content
    elif not msg.tool_calls:
        payload["content"] = ""
    if msg.name:
        payload["name"] = msg.name
    if msg.tool_call_id:
        payload["tool_call_id"] = msg.tool_call_id
    if msg.tool_calls:
        serialized_calls: list[dict[str, Any]] = []
        for tc in msg.tool_calls:
            entry: dict[str, Any] = {
                "id": tc.id,
                "type": "function",
                "function": {"name": tc.name, "arguments": tc.arguments_json},
            }
            # 透传厂商工具级扩展字段（如 Gemini thought_signature），防止多轮校验报错
            if tc.extra_content is not None:
                entry["extra_content"] = tc.extra_content
            serialized_calls.append(entry)
        payload["tool_calls"] = serialized_calls
    # 透传深度思考链内容（如 DeepSeek/Gemini reasoning_content）以保持多轮推理协议完整
    reasoning = msg.metadata.get("reasoning_content")
    if isinstance(reasoning, str) and reasoning:
        payload["reasoning_content"] = reasoning
    return payload


def _parse_usage(raw_usage: dict[str, Any]) -> TokenUsage:
    """将 OpenAI（`prompt_tokens_details.cached_tokens`）与 DeepSeek 缓存统计统一规整为 `TokenUsage`。"""
    prompt_tokens = int(raw_usage.get("prompt_tokens") or 0)
    completion_tokens = int(raw_usage.get("completion_tokens") or 0)
    total_tokens = int(raw_usage.get("total_tokens") or (prompt_tokens + completion_tokens))

    details = raw_usage.get("prompt_tokens_details")
    if isinstance(details, dict) and details.get("cached_tokens") is not None:
        cache_hit = int(details["cached_tokens"])
        cache_miss = max(0, prompt_tokens - cache_hit)
    elif raw_usage.get("prompt_cache_hit_tokens") is not None:
        cache_hit = int(raw_usage["prompt_cache_hit_tokens"])
        cache_miss = int(
            raw_usage.get("prompt_cache_miss_tokens") or max(0, prompt_tokens - cache_hit)
        )
    else:
        cache_hit = 0
        cache_miss = prompt_tokens

    return TokenUsage(
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
        total_tokens=total_tokens,
        prompt_cache_hit_tokens=cache_hit,
        prompt_cache_miss_tokens=cache_miss,
    )


class OpenAICompatibleProvider:
    """遵循 `ModelProvider` 协议的流式 Chat Completions 客户端，支持复用外部 `httpx.AsyncClient`。"""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout_sec: float = 90.0,
        include_usage: bool = True,
        max_output_tokens: int | None = None,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        if max_output_tokens is not None and max_output_tokens <= 0:
            raise ValueError(f"max_output_tokens must be > 0, got {max_output_tokens}.")
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._include_usage = include_usage
        self._max_output_tokens = max_output_tokens
        # 仅当客户端由本实例内部创建时，aclose() 才负责关闭，避免误关调用方共享连接池
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec, connect=15.0)
        )

    async def aclose(self) -> None:
        """关闭内部持有的 `httpx.AsyncClient` 连接池（外部注入客户端由调用方自行管理）。"""
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> OpenAICompatibleProvider:
        return self

    async def __aexit__(self, *_: object) -> None:
        await self.aclose()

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
        """流式请求上游 Chat Completions 接口，消费者取消时确保关闭底层 HTTP 流。"""
        payload: dict[str, Any] = {
            "model": model,
            "messages": [_serialize_message(m) for m in messages],
            "temperature": temperature,
            "stream": True,
        }
        effective_max_tokens = (
            max_tokens if max_tokens is not None else self._max_output_tokens
        )
        if effective_max_tokens is not None:
            payload["max_tokens"] = effective_max_tokens
        if self._include_usage:
            payload["stream_options"] = {"include_usage": True}
        if tools:
            payload["tools"] = tools
        if response_format is not None:
            payload["response_format"] = response_format

        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }
        url = f"{self._base_url}/chat/completions"

        try:
            async with self._client.stream("POST", url, headers=headers, json=payload) as resp:
                if resp.status_code != 200:
                    raw_err = await resp.aread()
                    raise ProviderHTTPError(
                        resp.status_code,
                        raw_err.decode("utf-8", errors="replace"),
                        retry_after=resp.headers.get("retry-after"),
                        headers=dict(resp.headers),
                    )
                async for raw_line in resp.aiter_lines():
                    line = raw_line.strip()
                    if not line or not line.startswith("data:"):
                        continue
                    data_str = line[5:].strip()
                    if data_str == "[DONE]":
                        yield ModelChunk(kind="done")
                        return
                    try:
                        event = json.loads(data_str)
                    except json.JSONDecodeError as exc:
                        raise ProviderHTTPError(
                            502,
                            f"Malformed SSE JSON payload: {data_str[:200]}",
                        ) from exc
                    if not isinstance(event, dict):
                        raise ProviderHTTPError(
                            502,
                            f"Unexpected SSE JSON event type {type(event).__name__}: {data_str[:200]}",
                        )
                    for chunk in self._decode_event(event):
                        yield chunk
        except asyncio.CancelledError:
            # 上方 async with 退出时已关闭底层 HTTP 响应流；严禁吞掉取消信号
            raise

    @staticmethod
    def _decode_event(event: dict[str, Any]) -> list[ModelChunk]:
        """将单条 SSE JSON 事件解码为一个或多个内部 `ModelChunk`（兼容 error/finish_reason/text/reasoning/tool_calls/usage）。"""
        raw_error = event.get("error")
        if raw_error is not None:
            err_status = 502
            if isinstance(raw_error, dict):
                raw_code = raw_error.get("code")
                raw_http_status = raw_error.get("status")
                for candidate in (raw_http_status, raw_code):
                    if (
                        isinstance(candidate, int)
                        and not isinstance(candidate, bool)
                        and 400 <= candidate <= 599
                    ):
                        err_status = candidate
                        break
                err_body = json.dumps(raw_error, ensure_ascii=False)
            else:
                err_body = str(raw_error)
            raise ProviderHTTPError(err_status, err_body)

        chunks: list[ModelChunk] = []
        raw_finish: str | None = None
        choices = event.get("choices") or []
        if choices:
            choice0 = choices[0]
            finish_val = choice0.get("finish_reason")
            if isinstance(finish_val, str) and finish_val:
                raw_finish = finish_val
            delta = choice0.get("delta") or {}
            text = delta.get("content")
            reasoning = delta.get("reasoning_content")
            if text or reasoning:
                chunks.append(
                    ModelChunk(
                        kind="text_delta",
                        text=str(text) if text else "",
                        reasoning_delta=str(reasoning) if reasoning else "",
                    )
                )
            for tc in delta.get("tool_calls") or []:
                fn = tc.get("function") or {}
                raw_extra = tc.get("extra_content")
                extra_content = raw_extra if isinstance(raw_extra, dict) else None
                chunks.append(
                    ModelChunk(
                        kind="tool_call_delta",
                        tool_call_index=int(tc.get("index", 0)),
                        tool_call_id=tc.get("id"),
                        tool_name=fn.get("name"),
                        arguments_delta=str(fn.get("arguments") or ""),
                        extra_content=extra_content,
                    )
                )
        raw_usage = event.get("usage")
        if isinstance(raw_usage, dict):
            chunks.append(ModelChunk(kind="usage", usage=_parse_usage(raw_usage)))
        if raw_finish is not None:
            if chunks:
                chunks[-1] = replace(chunks[-1], finish_reason=raw_finish)
            else:
                chunks.append(ModelChunk(kind="done", finish_reason=raw_finish))
        return chunks


async def assemble_stream_response(chunks: AsyncIterator[ModelChunk]) -> ModelResponse:
    """消费完整 `ModelChunk` 异步流并聚合为 `ModelResponse`（含 TTFT、总耗时与工具分片拼接）。"""
    t0 = time.perf_counter()
    first_chunk_t: float | None = None
    text_parts: list[str] = []
    reasoning_parts: list[str] = []
    # 按 tool_call_index 聚合跨 SSE 帧拆分的工具名称、参数 JSON 与 extra_content
    tc_slots: dict[int, dict[str, Any]] = {}
    usage = TokenUsage()
    observed_finish_reason: str | None = None

    async for chunk in chunks:
        if first_chunk_t is None and chunk.kind in ("text_delta", "tool_call_delta"):
            first_chunk_t = time.perf_counter()
        if chunk.finish_reason:
            observed_finish_reason = chunk.finish_reason
        if chunk.kind == "text_delta":
            if chunk.text:
                text_parts.append(chunk.text)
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
        elif chunk.kind == "usage" and chunk.usage is not None:
            usage = chunk.usage

    tool_calls: list[ToolCall] = []
    for idx in sorted(tc_slots):
        slot = tc_slots[idx]
        raw_args = str(slot["arguments"] or "{}")
        parsed_args: dict[str, Any]
        try:
            decoded = json.loads(raw_args)
            parsed_args = decoded if isinstance(decoded, dict) else {"_raw": decoded}
        except json.JSONDecodeError:
            parsed_args = {"_parse_error": raw_args}
        tool_calls.append(
            ToolCall(
                id=str(slot["id"] or f"call_{idx}"),
                name=str(slot["name"]),
                arguments_json=raw_args,
                arguments=parsed_args,
                extra_content=slot["extra_content"],
            )
        )

    now = time.perf_counter()
    ttft_ms = (first_chunk_t - t0) * 1000 if first_chunk_t is not None else 0.0
    finish_reason = observed_finish_reason or ("tool_calls" if tool_calls else "stop")
    return ModelResponse(
        content="".join(text_parts),
        tool_calls=tool_calls,
        usage=usage,
        finish_reason=finish_reason,
        ttft_ms=ttft_ms,
        total_ms=(now - t0) * 1000,
        reasoning_content="".join(reasoning_parts) or None,
    )
