"""Offline unit tests for OpenAICompatibleProvider using httpx.MockTransport."""

from __future__ import annotations

import asyncio
import json
from collections.abc import AsyncIterator

import httpx
import pytest

from src.core.types import Message
from src.providers.openai_compat import (
    OpenAICompatibleProvider,
    ProviderHTTPError,
    assemble_stream_response,
)


def _sse_lines(events: list[dict[str, object]], *, include_done: bool = True) -> bytes:
    lines = [f"data: {json.dumps(ev, ensure_ascii=False)}\n\n" for ev in events]
    if include_done:
        lines.append("data: [DONE]\n\n")
    return "".join(lines).encode("utf-8")


async def test_stream_text_and_openai_cached_usage() -> None:
    sse_payload = _sse_lines(
        [
            {"choices": [{"delta": {"content": "Hello "}}]},
            {"choices": [{"delta": {"content": "world!"}}]},
            {
                "choices": [],
                "usage": {
                    "prompt_tokens": 1500,
                    "completion_tokens": 20,
                    "total_tokens": 1520,
                    "prompt_tokens_details": {"cached_tokens": 1024},
                },
            },
        ]
    )

    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content.decode("utf-8"))
        assert body["stream"] is True
        assert body["stream_options"] == {"include_usage": True}
        return httpx.Response(200, content=sse_payload, headers={"content-type": "text/event-stream"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)

    resp = await assemble_stream_response(
        provider.stream([Message(role="user", content="hi")], [], "gpt-6.2-sol")
    )
    await client.aclose()

    assert resp.content == "Hello world!"
    assert resp.finish_reason == "stop"
    assert resp.usage.prompt_tokens == 1500
    assert resp.usage.completion_tokens == 20
    assert resp.usage.prompt_cache_hit_tokens == 1024
    assert resp.usage.prompt_cache_miss_tokens == 476


async def test_stream_deepseek_usage_and_null_prompt_details() -> None:
    sse_payload = _sse_lines(
        [
            {"choices": [{"delta": {"content": "OK"}}]},
            {
                "choices": [],
                "usage": {
                    "prompt_tokens": 800,
                    "completion_tokens": 10,
                    "prompt_tokens_details": None,
                    "prompt_cache_hit_tokens": 600,
                    "prompt_cache_miss_tokens": 200,
                },
            },
        ]
    )
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=sse_payload))
    )
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)

    resp = await assemble_stream_response(
        provider.stream([Message(role="user", content="ping")], [], "deepseek-chat")
    )
    await client.aclose()

    assert resp.usage.prompt_cache_hit_tokens == 600
    assert resp.usage.prompt_cache_miss_tokens == 200
    assert resp.usage.total_tokens == 810


async def test_stream_tool_calls_delta_assembly() -> None:
    sse_payload = _sse_lines(
        [
            {
                "choices": [
                    {
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "call_abc123",
                                    "function": {"name": "sandbox_", "arguments": '{"cmd":'},
                                }
                            ]
                        }
                    }
                ]
            },
            {
                "choices": [
                    {
                        "delta": {
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "function": {"name": "exec", "arguments": '"echo hi"}'},
                                }
                            ]
                        }
                    }
                ]
            },
        ]
    )
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=sse_payload))
    )
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)

    resp = await assemble_stream_response(
        provider.stream([Message(role="user", content="run")], [], "gpt-6.2-sol")
    )
    await client.aclose()

    assert resp.finish_reason == "tool_calls"
    assert len(resp.tool_calls) == 1
    tc = resp.tool_calls[0]
    assert tc.id == "call_abc123"
    assert tc.name == "sandbox_exec"
    assert tc.arguments == {"cmd": "echo hi"}


async def test_provider_non_200_raises_explicit_error() -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(429, text="rate limit exceeded"))
    )
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)

    with pytest.raises(ProviderHTTPError) as exc_info:
        await assemble_stream_response(
            provider.stream([Message(role="user", content="hi")], [], "gpt-6.2-sol")
        )
    await client.aclose()
    assert exc_info.value.status_code == 429


async def test_midstream_cancel_closes_underlying_http_stream() -> None:
    stream_closed = False

    class SlowSSEStream(httpx.AsyncByteStream):
        async def __aiter__(self) -> AsyncIterator[bytes]:
            for idx in range(50):
                line = json.dumps({"choices": [{"delta": {"content": f"tok{idx} "}}]})
                yield f"data: {line}\n\n".encode()
                await asyncio.sleep(0.02)
            yield b"data: [DONE]\n\n"

        async def aclose(self) -> None:
            nonlocal stream_closed
            stream_closed = True

    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, stream=SlowSSEStream()))
    )
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)

    seen: list[str] = []
    ready = asyncio.Event()

    async def consumer() -> None:
        async for chunk in provider.stream([Message(role="user", content="long")], [], "gpt-6.2-sol"):
            if chunk.kind == "text_delta":
                seen.append(chunk.text)
                if len(seen) >= 3:
                    ready.set()

    task = asyncio.create_task(consumer())
    await asyncio.wait_for(ready.wait(), timeout=2.0)
    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task
    await client.aclose()

    assert len(seen) >= 3
    assert stream_closed is True


async def test_stream_preserves_and_replays_extra_content_and_reasoning() -> None:
    sse_payload = _sse_lines(
        [
            {
                "choices": [
                    {
                        "delta": {
                            "reasoning_content": "checking order first",
                            "tool_calls": [
                                {
                                    "index": 0,
                                    "id": "call_gem_1",
                                    "extra_content": {"google": {"thought_signature": "sig_xyz"}},
                                    "function": {"name": "lookup", "arguments": '{"id":"1"}'},
                                }
                            ],
                        }
                    }
                ]
            }
        ]
    )
    captured_bodies: list[dict[str, object]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        captured_bodies.append(json.loads(request.content.decode("utf-8")))
        return httpx.Response(200, content=sse_payload, headers={"content-type": "text/event-stream"})

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider("https://example.test/v1", "sk-test", client=client)

    resp = await assemble_stream_response(
        provider.stream([Message(role="user", content="check")], [], "gemini-3.5-flash-lite")
    )
    assert resp.reasoning_content == "checking order first"
    assert resp.tool_calls[0].extra_content == {"google": {"thought_signature": "sig_xyz"}}

    # Replay the assistant message on turn 2 and ensure vendor metadata is preserved verbatim.
    replay_msgs = [
        Message(role="user", content="check"),
        Message(
            role="assistant",
            content=None,
            tool_calls=resp.tool_calls,
            metadata={"reasoning_content": resp.reasoning_content},
        ),
        Message(role="tool", name="lookup", tool_call_id="call_gem_1", content="ok"),
    ]
    await assemble_stream_response(provider.stream(replay_msgs, [], "gemini-3.5-flash-lite"))
    await client.aclose()

    turn2_messages = captured_bodies[1]["messages"]
    assert isinstance(turn2_messages, list)
    assistant_wire = turn2_messages[1]
    assert assistant_wire["reasoning_content"] == "checking order first"
    assert assistant_wire["tool_calls"][0]["extra_content"] == {"google": {"thought_signature": "sig_xyz"}}

