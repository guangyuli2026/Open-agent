"""Phase 0 - Probe 1: Relay SSE streaming, usage passthrough, tool_calls deltas, and Task.cancel().

Tests against OPENAI_BASE_URL (e.g. https://beeapi.ai/v1) with DEFAULT_MODEL (e.g. gpt-6.2-sol):
  1a. True SSE streaming vs whole-response buffering + stream_options.include_usage passthrough.
  1b. Streaming tool_calls delta schema compatibility.
  1c. Mid-stream asyncio.Task.cancel() at chunk #20 -> abort latency & httpx connection cleanup.

Run:
    python scripts/probes/probe1_stream_cancel.py
"""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import itertools
import json
import os
import statistics
import time
from typing import Any

import httpx
from dotenv import load_dotenv

load_dotenv()

BASE_URL = os.environ["OPENAI_BASE_URL"].rstrip("/")
API_KEY = os.environ["OPENAI_API_KEY"]
MODEL = os.getenv("DEFAULT_MODEL", "gpt-6.2-sol")


def _headers() -> dict[str, str]:
    return {
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/json",
    }


async def _iter_sse_json(response: httpx.Response):
    """Yield parsed JSON payloads from an OpenAI-compatible SSE stream."""
    async for raw_line in response.aiter_lines():
        line = raw_line.strip()
        if not line or not line.startswith("data:"):
            continue
        data = line[5:].strip()
        if data == "[DONE]":
            return
        yield json.loads(data)


async def probe_1a_streaming_and_usage(client: httpx.AsyncClient) -> None:
    print("\n=== [Probe 1a] True SSE Streaming & stream_options.include_usage ===")
    payload: dict[str, Any] = {
        "model": MODEL,
        "temperature": 0,
        "max_tokens": 220,
        "stream": True,
        "stream_options": {"include_usage": True},
        "messages": [
            {"role": "user", "content": "用中文分 5 点简明解释 Python asyncio 的事件循环原理。"}
        ],
    }

    t0 = time.perf_counter()
    chunk_times: list[float] = []
    text_parts: list[str] = []
    usage_payload: dict[str, Any] | None = None

    # <-- BREAKPOINT 1: Step into client.stream to observe async context manager lifecycle
    async with client.stream("POST", f"{BASE_URL}/chat/completions", headers=_headers(), json=payload) as resp:
        if resp.status_code != 200:
            body = await resp.aread()
            print(f"[ERROR] HTTP {resp.status_code}: {body.decode('utf-8', errors='replace')[:400]}")
            return
        async for event in _iter_sse_json(resp):
            now = time.perf_counter()
            choices = event.get("choices") or []
            if choices:
                delta = choices[0].get("delta") or {}
                content = delta.get("content")
                if content:
                    chunk_times.append(now)
                    text_parts.append(content)
            if event.get("usage"):
                usage_payload = event["usage"]

    total_ms = (time.perf_counter() - t0) * 1000
    ttft_ms = (chunk_times[0] - t0) * 1000 if chunk_times else -1.0
    gaps_ms = [(b - a) * 1000 for a, b in itertools.pairwise(chunk_times)]
    median_gap = statistics.median(gaps_ms) if gaps_ms else 0.0
    span_ms = (chunk_times[-1] - chunk_times[0]) * 1000 if len(chunk_times) >= 2 else 0.0

    print(f"Model           : {MODEL}")
    print(f"Text chunks     : {len(chunk_times)} (chars={sum(len(p) for p in text_parts)})")
    print(f"TTFT            : {ttft_ms:.1f} ms | Total: {total_ms:.1f} ms | Stream span: {span_ms:.1f} ms")
    print(f"Inter-chunk p50 : {median_gap:.2f} ms -> {'TRUE SSE' if span_ms > 200 and len(chunk_times) > 10 else 'SUSPECT BUFFERING'}")
    print(f"Usage chunk     : {json.dumps(usage_payload, ensure_ascii=False)}")


async def probe_1b_tool_call_deltas(client: httpx.AsyncClient) -> None:
    print("\n=== [Probe 1b] Streaming tool_calls Delta Schema ===")
    payload: dict[str, Any] = {
        "model": MODEL,
        "temperature": 0,
        "stream": True,
        "messages": [{"role": "user", "content": "请调用 sandbox_exec 工具执行命令 echo hello_probe"}],
        "tools": [
            {
                "type": "function",
                "function": {
                    "name": "sandbox_exec",
                    "description": "Execute a shell command in sandbox.",
                    "parameters": {
                        "type": "object",
                        "properties": {"cmd": {"type": "string"}},
                        "required": ["cmd"],
                    },
                },
            }
        ],
    }

    assembled: dict[int, dict[str, str]] = {}
    delta_count = 0
    async with client.stream("POST", f"{BASE_URL}/chat/completions", headers=_headers(), json=payload) as resp:
        if resp.status_code != 200:
            body = await resp.aread()
            print(f"[ERROR] HTTP {resp.status_code}: {body.decode('utf-8', errors='replace')[:400]}")
            return
        async for event in _iter_sse_json(resp):
            choices = event.get("choices") or []
            if not choices:
                continue
            for tc in (choices[0].get("delta") or {}).get("tool_calls") or []:
                delta_count += 1
                idx = tc.get("index", 0)
                slot = assembled.setdefault(idx, {"id": "", "name": "", "arguments": ""})
                if tc.get("id"):
                    slot["id"] = tc["id"]
                fn = tc.get("function") or {}
                if fn.get("name"):
                    slot["name"] += fn["name"]
                if fn.get("arguments"):
                    slot["arguments"] += fn["arguments"]

    print(f"tool_call delta events : {delta_count}")
    print(f"Assembled tool_calls   : {json.dumps(assembled, ensure_ascii=False)}")


async def probe_1c_midstream_cancel(client: httpx.AsyncClient, cancel_at_chunks: int = 20) -> None:
    print(f"\n=== [Probe 1c] Mid-Stream Task.cancel() at chunk #{cancel_at_chunks} ===")
    payload: dict[str, Any] = {
        "model": MODEL,
        "temperature": 0,
        "max_tokens": 1200,
        "stream": True,
        "messages": [
            {"role": "user", "content": "请直接用中文分 10 条列出 Python asyncio 常见坑点，每条 50 字左右。"}
        ],
    }

    ready_to_cancel = asyncio.Event()
    received_chunks: list[str] = []
    finally_ran = False
    t_start = time.perf_counter()

    async def stream_worker() -> None:
        nonlocal finally_ran
        try:
            async with client.stream("POST", f"{BASE_URL}/chat/completions", headers=_headers(), json=payload) as resp:
                if resp.status_code != 200:
                    body = await resp.aread()
                    raise RuntimeError(f"HTTP {resp.status_code}: {body.decode('utf-8', errors='replace')[:400]}")
                async for event in _iter_sse_json(resp):
                    choices = event.get("choices") or []
                    if not choices:
                        continue
                    delta = choices[0].get("delta") or {}
                    chunk_text = delta.get("content") or delta.get("reasoning_content")
                    if chunk_text:
                        received_chunks.append(chunk_text)
                        if len(received_chunks) >= cancel_at_chunks:
                            ready_to_cancel.set()
                            await asyncio.sleep(0)
        except asyncio.CancelledError:
            # <-- BREAKPOINT 2: Never swallow CancelledError; log & re-raise after async with closes stream
            print(f"[worker] Caught CancelledError cleanly after {len(received_chunks)} chunks.")
            raise
        finally:
            finally_ran = True

    task = asyncio.create_task(stream_worker())
    wait_task = asyncio.create_task(ready_to_cancel.wait())
    try:
        done, _ = await asyncio.wait(
            {task, wait_task},
            timeout=90.0,
            return_when=asyncio.FIRST_COMPLETED,
        )
        if not done:
            raise TimeoutError(f"Timed out after 90s waiting for {cancel_at_chunks} chunks (got {len(received_chunks)})")
        if task in done and not ready_to_cancel.is_set():
            exc = task.exception()
            if exc is not None:
                raise exc
            raise RuntimeError(f"Stream ended early after {len(received_chunks)} chunks (needed {cancel_at_chunks})")

        ttft_plus_20_ms = (time.perf_counter() - t_start) * 1000
        t_cancel = time.perf_counter()
        # <-- BREAKPOINT 3: Deliver cancellation to the in-flight streaming task
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        abort_ms = (time.perf_counter() - t_cancel) * 1000

        pool = getattr(getattr(client, "_transport", None), "_pool", None)
        conns = list(getattr(pool, "connections", [])) if pool is not None else []
        conn_states = [repr(c) for c in conns]

        print(f"Reached {cancel_at_chunks} chunks : {ttft_plus_20_ms:.1f} ms")
        print(f"Abort latency        : {abort_ms:.2f} ms")
        print(f"finally block ran    : {finally_ran}")
        print(f"Received preview     : {''.join(received_chunks)[:80]!r}...")
        print(f"HTTPX pool state     : {conn_states}")
        print("[MANUAL CHECK] 请前往 beeapi.ai 消费明细对比本次 1c（20 chunks 中断）与 1a 的实际扣费 Token 数！")
    finally:
        if not wait_task.done():
            wait_task.cancel()
            await asyncio.gather(wait_task, return_exceptions=True)
        if not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)


async def main(only_1c: bool = False) -> None:
    async with httpx.AsyncClient(timeout=httpx.Timeout(120.0, connect=15.0)) as client:
        if not only_1c:
            await probe_1a_streaming_and_usage(client)
            await probe_1b_tool_call_deltas(client)
        await probe_1c_midstream_cancel(client, cancel_at_chunks=20)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--only-1c", action="store_true", help="Run only Probe 1c mid-stream cancel test")
    args = parser.parse_args()
    asyncio.run(main(only_1c=args.only_1c))
