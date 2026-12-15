"""OpenAI-compatible streaming ModelProvider built on httpx.AsyncClient.

Supports OpenAI, DeepSeek, Qwen, and OpenAI-compatible relay endpoints with:
  - True SSE streaming for text and tool_calls deltas
  - Unified cached_tokens parsing (OpenAI prompt_tokens_details & DeepSeek prompt_cache_hit_tokens)
  - Guaranteed HTTP stream teardown on asyncio.CancelledError without swallowing cancellation
"""

from __future__ import annotations

import asyncio
import json
import time
from collections.abc import AsyncIterator
from typing import Any

import httpx

from src.core.types import Message, ModelChunk, ModelResponse, TokenUsage, ToolCall


class ProviderHTTPError(RuntimeError):
    """Raised when the upstream model API returns a non-200 HTTP response."""

    def __init__(self, status_code: int, body: str) -> None:
        super().__init__(f"Provider HTTP {status_code}: {body[:400]}")
        self.status_code = status_code
        self.body = body


def _serialize_message(msg: Message) -> dict[str, Any]:
    """Convert internal Message dataclass to OpenAI Chat Completions dict."""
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
        payload["tool_calls"] = [
            {
                "id": tc.id,
                "type": "function",
                "function": {"name": tc.name, "arguments": tc.arguments_json},
            }
            for tc in msg.tool_calls
        ]
    return payload


def _parse_usage(raw_usage: dict[str, Any]) -> TokenUsage:
    """Normalize OpenAI and DeepSeek usage blocks into TokenUsage."""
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
    """Streaming Chat Completions client conforming to ModelProvider protocol."""

    def __init__(
        self,
        base_url: str,
        api_key: str,
        *,
        timeout_sec: float = 90.0,
        include_usage: bool = True,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._include_usage = include_usage
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(
            timeout=httpx.Timeout(timeout_sec, connect=15.0)
        )

    async def aclose(self) -> None:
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
    ) -> AsyncIterator[ModelChunk]:
        """Stream ModelChunk events; guarantees stream close when consumer cancels."""
        payload: dict[str, Any] = {
            "model": model,
            "messages": [_serialize_message(m) for m in messages],
            "temperature": temperature,
            "stream": True,
        }
        if self._include_usage:
            payload["stream_options"] = {"include_usage": True}
        if tools:
            payload["tools"] = tools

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
                        resp.status_code, raw_err.decode("utf-8", errors="replace")
                    )
                async for raw_line in resp.aiter_lines():
                    line = raw_line.strip()
                    if not line or not line.startswith("data:"):
                        continue
                    data_str = line[5:].strip()
                    if data_str == "[DONE]":
                        yield ModelChunk(kind="done")
                        return
                    event = json.loads(data_str)
                    for chunk in self._decode_event(event):
                        yield chunk
        except asyncio.CancelledError:
            # async with above already exited and closed the response stream; never swallow cancel.
            raise

    @staticmethod
    def _decode_event(event: dict[str, Any]) -> list[ModelChunk]:
        chunks: list[ModelChunk] = []
        choices = event.get("choices") or []
        if choices:
            delta = choices[0].get("delta") or {}
            text = delta.get("content")
            if text:
                chunks.append(ModelChunk(kind="text_delta", text=str(text)))
            for tc in delta.get("tool_calls") or []:
                fn = tc.get("function") or {}
                chunks.append(
                    ModelChunk(
                        kind="tool_call_delta",
                        tool_call_index=int(tc.get("index", 0)),
                        tool_call_id=tc.get("id"),
                        tool_name=fn.get("name"),
                        arguments_delta=str(fn.get("arguments") or ""),
                    )
                )
        raw_usage = event.get("usage")
        if isinstance(raw_usage, dict):
            chunks.append(ModelChunk(kind="usage", usage=_parse_usage(raw_usage)))
        return chunks


async def assemble_stream_response(chunks: AsyncIterator[ModelChunk]) -> ModelResponse:
    """Consume a ModelChunk stream into a complete ModelResponse with TTFT timing."""
    t0 = time.perf_counter()
    first_chunk_t: float | None = None
    text_parts: list[str] = []
    tc_slots: dict[int, dict[str, str]] = {}
    usage = TokenUsage()

    async for chunk in chunks:
        if first_chunk_t is None and chunk.kind in ("text_delta", "tool_call_delta"):
            first_chunk_t = time.perf_counter()
        if chunk.kind == "text_delta":
            text_parts.append(chunk.text)
        elif chunk.kind == "tool_call_delta":
            idx = chunk.tool_call_index or 0
            slot = tc_slots.setdefault(idx, {"id": "", "name": "", "arguments": ""})
            if chunk.tool_call_id:
                slot["id"] = chunk.tool_call_id
            if chunk.tool_name:
                slot["name"] += chunk.tool_name
            if chunk.arguments_delta:
                slot["arguments"] += chunk.arguments_delta
        elif chunk.kind == "usage" and chunk.usage is not None:
            usage = chunk.usage

    tool_calls: list[ToolCall] = []
    for idx in sorted(tc_slots):
        slot = tc_slots[idx]
        raw_args = slot["arguments"] or "{}"
        parsed_args: dict[str, Any]
        try:
            decoded = json.loads(raw_args)
            parsed_args = decoded if isinstance(decoded, dict) else {"_raw": decoded}
        except json.JSONDecodeError:
            parsed_args = {"_parse_error": raw_args}
        tool_calls.append(
            ToolCall(
                id=slot["id"] or f"call_{idx}",
                name=slot["name"],
                arguments_json=raw_args,
                arguments=parsed_args,
            )
        )

    now = time.perf_counter()
    ttft_ms = (first_chunk_t - t0) * 1000 if first_chunk_t is not None else 0.0
    finish_reason = "tool_calls" if tool_calls else "stop"
    return ModelResponse(
        content="".join(text_parts),
        tool_calls=tool_calls,
        usage=usage,
        finish_reason=finish_reason,
        ttft_ms=ttft_ms,
        total_ms=(now - t0) * 1000,
    )
