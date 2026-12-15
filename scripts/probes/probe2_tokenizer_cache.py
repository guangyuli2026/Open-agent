"""Phase 0 - Probe 2: Tokenizer accuracy (o200k_base vs cl100k_base vs API usage) & Prompt Cache hit check.

Tests against OPENAI_BASE_URL with DEFAULT_MODEL (e.g. gpt-6.2-sol):
  2a. Whether tiktoken.encoding_for_model(DEFAULT_MODEL) recognizes the model alias.
  2b. Local token counts (o200k_base & cl100k_base) vs API-reported usage.prompt_tokens on a >1,200-token
      mixed Chinese + English + Python traceback prompt.
  2c. Two back-to-back requests with identical >1,200-token prefix to inspect cached_tokens passthrough.

Run:
    python scripts/probes/probe2_tokenizer_cache.py
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any

import httpx
import tiktoken
from dotenv import load_dotenv

load_dotenv()

BASE_URL = os.environ["OPENAI_BASE_URL"].rstrip("/")
API_KEY = os.environ["OPENAI_API_KEY"]
MODEL = os.getenv("DEFAULT_MODEL", "gpt-6.2-sol")


def _build_large_system_prompt() -> str:
    """Build a realistic >1,200-token mixed ZH/EN/Code system prompt (above OpenAI 1,024-token cache floor)."""
    block = (
        "你是一个严谨的后端与大模型运行时排错专家。以下是沙箱日志审计规范与示例堆栈：\n"
        "Rule: Never modify /sandbox/uploads (read-only). Always validate tool_call_id pairing.\n"
        "Traceback (most recent call last):\n"
        "  File '/sandbox/workspace/runner.py', line 142, in execute_turn\n"
        "    result = await asyncio.wait_for(sandbox.exec_cmd(cmd), timeout=30)\n"
        "TimeoutError: container execution exceeded 30s limit; orphan process reaped.\n"
        "诊断要点：检查异步取消链路是否吞掉 asyncio.CancelledError，确认 SQLite WAL 写入前状态为 PENDING。\n"
    )
    return "\n".join(f"[Section {i:02d}] {block}" for i in range(1, 14))


def _count_messages_approx_openai(encoding: tiktoken.Encoding, messages: list[dict[str, str]]) -> int:
    """Standard OpenAI chat-format token accounting: +3 tokens per message + 3 priming tokens."""
    total = 3
    for msg in messages:
        total += 3
        for val in msg.values():
            total += len(encoding.encode(val))
    return total


async def _call_once(client: httpx.AsyncClient, messages: list[dict[str, str]]) -> dict[str, Any]:
    headers = {
        "Authorization": f"Bearer {API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": MODEL,
        "temperature": 0,
        "max_tokens": 32,
        "messages": messages,
    }
    resp = await client.post(f"{BASE_URL}/chat/completions", headers=headers, json=payload)
    if resp.status_code != 200:
        raise RuntimeError(f"HTTP {resp.status_code}: {resp.text[:400]}")
    return resp.json()


def _extract_cached_tokens(usage: dict[str, Any]) -> int:
    details = usage.get("prompt_tokens_details") or {}
    if "cached_tokens" in details:
        return int(details["cached_tokens"])
    return int(usage.get("prompt_cache_hit_tokens", 0))


async def main() -> None:
    print(f"=== [Probe 2] Tokenizer Accuracy & Prompt Cache Check ({MODEL}) ===")
    try:
        native_enc = tiktoken.encoding_for_model(MODEL)
        print(f"tiktoken.encoding_for_model({MODEL!r}) -> {native_enc.name}")
    except KeyError:
        print(f"tiktoken.encoding_for_model({MODEL!r}) -> KeyError (alias unknown; will compare o200k vs cl100k)")

    enc_o200k = tiktoken.get_encoding("o200k_base")
    enc_cl100k = tiktoken.get_encoding("cl100k_base")

    sys_prompt = _build_large_system_prompt()
    msgs_cold = [
        {"role": "system", "content": sys_prompt},
        {"role": "user", "content": "请仅用 10 个字回答：哪个目录是只读的？"},
    ]
    msgs_warm = [
        {"role": "system", "content": sys_prompt},
        {"role": "user", "content": "请仅用 10 个字回答：写入前 WAL 状态是什么？"},
    ]

    local_o200k = _count_messages_approx_openai(enc_o200k, msgs_cold)
    local_cl100k = _count_messages_approx_openai(enc_cl100k, msgs_cold)

    async with httpx.AsyncClient(timeout=60.0) as client:
        # <-- BREAKPOINT 1: Cold request establishes prefix cache
        r1 = await _call_once(client, msgs_cold)
        await asyncio.sleep(1.5)
        # <-- BREAKPOINT 2: Warm request reuses identical >1,200-token system prompt prefix
        r2 = await _call_once(client, msgs_warm)

    u1 = r1.get("usage") or {}
    u2 = r2.get("usage") or {}
    api_prompt_1 = int(u1.get("prompt_tokens", 0))

    print(f"\n[Request #1 - Cold] usage = {json.dumps(u1, ensure_ascii=False)}")
    print(f"[Request #2 - Warm] usage = {json.dumps(u2, ensure_ascii=False)}")

    if api_prompt_1 > 0:
        err_o200k = abs(local_o200k - api_prompt_1) / api_prompt_1 * 100
        err_cl100k = abs(local_cl100k - api_prompt_1) / api_prompt_1 * 100
        print("\n--- Tokenizer Accuracy vs API usage.prompt_tokens ---")
        print(f"API prompt_tokens : {api_prompt_1}")
        print(f"o200k_base local  : {local_o200k} (diff={local_o200k - api_prompt_1:+d}, MAPE={err_o200k:.2f}%)")
        print(f"cl100k_base local : {local_cl100k} (diff={local_cl100k - api_prompt_1:+d}, MAPE={err_cl100k:.2f}%)")
        verdict = "PASS (<3% -> TiktokenCounter o200k_base)" if err_o200k < 3.0 else "CALIBRATE (>=3% -> ApiCalibratedCounter)"
        print(f"Tokenizer verdict : {verdict}")

    c1, c2 = _extract_cached_tokens(u1), _extract_cached_tokens(u2)
    print("\n--- Prompt Cache Observability ---")
    print(f"Cold cached_tokens: {c1} | Warm cached_tokens: {c2}")
    if c2 > 0:
        print(f"Cache hit rate    : {c2 / max(1, int(u2.get('prompt_tokens', 1))) * 100:.1f}% (PASSTHROUGH CONFIRMED)")
    else:
        print("Cache hit rate    : 0% (relay may omit cached_tokens, or upstream cache missed on 2nd hit)")


if __name__ == "__main__":
    asyncio.run(main())
