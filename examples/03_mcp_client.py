"""Step 3 端到端演示：纯 asyncio stdio MCP 客户端 + MCPToolkit + 无状态 Agent / Runner。

运行方式（在仓库根目录执行）：
  - 零外网离线模式（无需 API Key，真实拉起 `_demo_mcp_server.py` 子进程）：
      python examples/03_mcp_client.py --offline
  - 在线模型模式（需配置 `.env` 中的 `OPENAI_BASE_URL` / `OPENAI_API_KEY`）：
      python examples/03_mcp_client.py
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import sys
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.core.protocols import ModelProvider
from src.core.runner import Runner
from src.core.trace import JsonlTracer
from src.core.types import Agent, Message, ModelChunk, RunConfig, TokenUsage
from src.mcp import MCPServerClient, MCPToolkit, StdioServerParams, StdioTransport
from src.providers.openai_compat import OpenAICompatibleProvider

load_dotenv()


class _OfflineScriptedProvider:
    """零外网离线演示用脚本化 `ModelProvider`：首轮并行发起两路 MCP 只读工具调用，次轮汇总输出。"""

    def __init__(self) -> None:
        self._turn = 0

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """按轮次产出脚本化流式 `ModelChunk`，驱动 `Runner` 调用真实 stdio MCP 工具。"""
        del tools, model, temperature, response_format
        self._turn += 1

        if self._turn == 1:
            yield ModelChunk(
                kind="tool_call_delta",
                tool_call_index=0,
                tool_call_id="call_mcp_weather",
                tool_name="lookup_weather",
                arguments_delta=json.dumps({"city": "Shanghai", "unit": "celsius"}),
            )
            yield ModelChunk(
                kind="tool_call_delta",
                tool_call_index=1,
                tool_call_id="call_mcp_add",
                tool_name="add_numbers",
                arguments_delta=json.dumps({"a": 19, "b": 23}),
            )
            yield ModelChunk(
                kind="usage",
                usage=TokenUsage(prompt_tokens=64, completion_tokens=28, total_tokens=92),
            )
            yield ModelChunk(kind="done")
            return

        tool_outputs = [
            f"- {msg.name}: {msg.content}"
            for msg in messages
            if msg.role == "tool" and msg.content is not None
        ]
        summary = (
            "已完成本地 stdio MCP Server 工具调用，汇总如下：\n"
            + ("\n".join(tool_outputs) if tool_outputs else "(no tool outputs)")
        )
        for idx in range(0, len(summary), 24):
            yield ModelChunk(kind="text_delta", text=summary[idx : idx + 24])
            await asyncio.sleep(0)
        yield ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=110, completion_tokens=42, total_tokens=152),
        )
        yield ModelChunk(kind="done")


async def _run_with_provider(
    provider: ModelProvider,
    *,
    model: str,
    trace_path: Path,
) -> None:
    """在 `MCPToolkit` 上下文内拉起真实 stdio MCP Server，完成工具发现、流式执行与进程回收校验。"""
    demo_server_path = Path(__file__).resolve().with_name("_demo_mcp_server.py")
    params = StdioServerParams(
        command=sys.executable,
        args=[str(demo_server_path)],
    )
    client = MCPServerClient.from_stdio(params, name="demo")
    tracer = JsonlTracer(log_path=trace_path)

    async with MCPToolkit(
        clients=[client],
        allowlist=["lookup_weather", "add_numbers"],
        risk_overrides={
            "lookup_weather": "read_only",
            "add_numbers": "read_only",
        },
    ) as toolkit:
        print("=== Discovered & Filtered MCP Tools ===")
        for spec in toolkit.tools:
            print(
                f"  - {spec.name} | risk={spec.risk} | idempotency={spec.idempotency} "
                f"| strict_json_schema={spec.strict_json_schema}"
            )
            print(f"    description: {spec.description}")

        # 无状态 Agent 仅持有标准 ToolSpec 列表，绝不耦合活跃 MCP 连接对象
        agent = Agent(
            name="MCPDemoAgent",
            instructions=(
                "You are a concise assistant equipped with MCP tools. "
                "Use `lookup_weather` and `add_numbers` to answer the user's request."
            ),
            model=model,
            tools=toolkit.tools,
        )

        runner = Runner(provider, tracer=tracer)
        stream = runner.run_streamed(
            agent,
            "Please check the weather in Shanghai (celsius) and compute 19 + 23.",
            config=RunConfig(tool_timeout_sec=15.0),
        )

        print("\n=== Live Stream Events ===")
        async for ev in stream.stream_events():
            if ev.kind == "turn_start":
                print(f"\n[Turn {ev.turn_index} | Agent={ev.agent}] ", end="", flush=True)
            elif ev.kind == "text_delta":
                print(ev.text, end="", flush=True)
            elif ev.kind == "tool_call_start" and ev.tool_call is not None:
                print(f"\n  -> calling MCP tool: {ev.tool_call.name}({ev.tool_call.arguments_json})")
            elif ev.kind == "tool_call_output" and ev.tool_call is not None:
                print(f"  <- MCP tool output : {ev.tool_output}")
            elif ev.kind == "run_end":
                print("\n\n=== Run Summary ===")
                print(f"Status       : {stream.snapshot.status} ({stream.snapshot.termination_reason})")
                print(
                    f"Active Agent : {stream.snapshot.active_agent} | "
                    f"Turns={stream.snapshot.turn_count}"
                )
                print(f"Trace Stats  : {tracer.summarize()}")
                print(f"Trace JSONL  : {trace_path}")

    # 退出 MCPToolkit 后验证子进程已优雅退出且无僵尸进程残留
    transport = client.transport
    if isinstance(transport, StdioTransport):
        print(
            f"\n=== Subprocess Cleanup ===\n"
            f"PID={transport.pid} | returncode={transport.returncode} | is_started={transport.is_started}"
        )


async def main(argv: list[str] | None = None) -> None:
    """解析命令行参数并运行离线或在线 MCP 客户端端到端演示。"""
    parser = argparse.ArgumentParser(description="Step 3 MCP client end-to-end demo.")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Run fully offline with a scripted ModelProvider and real stdio MCP subprocess.",
    )
    args = parser.parse_args(argv)

    trace_path = Path(".runtime_data/examples/step3_mcp_trace.jsonl")
    if args.offline:
        provider = _OfflineScriptedProvider()
        await _run_with_provider(provider, model="offline-scripted", trace_path=trace_path)
        return

    base_url = os.environ["OPENAI_BASE_URL"]
    api_key = os.environ["OPENAI_API_KEY"]
    model = os.getenv("DEFAULT_MODEL", "gpt-6.2-sol")
    async with OpenAICompatibleProvider(base_url=base_url, api_key=api_key) as online_provider:
        await _run_with_provider(online_provider, model=model, trace_path=trace_path)


if __name__ == "__main__":
    asyncio.run(main())
