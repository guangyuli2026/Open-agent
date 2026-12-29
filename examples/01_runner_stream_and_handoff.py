"""Stage 1 Demo: Streaming Runner + @function_tool + Multi-Agent Handoff.

Run (from repository root, with .env configured):
    python examples/01_runner_stream_and_handoff.py
"""

from __future__ import annotations

import asyncio
import os
from pathlib import Path

from dotenv import load_dotenv

from src.core.handoffs import handoff, remove_all_tools
from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import Agent, TurnContext
from src.providers.openai_compat import OpenAICompatibleProvider

load_dotenv()


@function_tool(risk="read_only", idempotency="idempotent")#idempotent幂等 = 做 1 次和做 100 次，结果一模一样，没有额外副作用。
def get_order_status(ctx: TurnContext, order_id: str) -> dict[str, str]:
    """Query the current status of a customer order.

    Args:
        order_id: Order identifier such as ORD-1001.
    """
    tenant = str(ctx.user_context or "default")
    return {"tenant": tenant, "order_id": order_id, "status": "delivered", "amount": "$49.00"}


async def main() -> None:
    base_url = os.environ["OPENAI_BASE_URL"]
    api_key = os.environ["OPENAI_API_KEY"]
    model = os.getenv("DEFAULT_MODEL", "gpt-6.2-sol")

    refund_agent = Agent(#退款专员
        name="RefundSpecialist",
        instructions=(
            "You are a concise refund specialist. Acknowledge the order details already "
            "gathered and confirm that a full refund has been initiated in 2 short sentences."
        ),
        model=model,
        handoff_description="Handles customer refund approvals after order lookup.",
    )

    triage_agent = Agent(#前台客服
        name="TriageAgent",
        instructions=(
            "You are a support triage assistant. First call `get_order_status` for the user's "
            "order ID, then immediately hand off to RefundSpecialist when the user asks for a refund."
        ),
        model=model,
        tools=[get_order_status],
        handoffs=[handoff(refund_agent, input_filter=remove_all_tools)],
    )
    
    trace_path = Path(".runtime_data/examples/stage1_trace.jsonl")
    tracer = JsonlTracer(log_path=trace_path)#黑匣子
    async with OpenAICompatibleProvider(base_url=base_url, api_key=api_key) as provider:#异步 HTTP连接
        runner = Runner(provider, tracer=tracer)#记录
        stream = runner.run_streamed(
            triage_agent,
            "My order ORD-1001 arrived damaged. Please check its status and issue a refund.",
            user_context="demo-store",
        )

        print("=== Live Stream Events ===")
        async for ev in stream.stream_events():#展示给前端
            if ev.kind == "turn_start":
                print(f"\n[Turn {ev.turn_index} | Agent={ev.agent}] ", end="", flush=True)
            elif ev.kind == "text_delta":
                print(ev.text, end="", flush=True)
            elif ev.kind == "tool_call_start" and ev.tool_call is not None:
                print(f"\n  -> calling tool: {ev.tool_call.name}({ev.tool_call.arguments_json})")
            elif ev.kind == "tool_call_output" and ev.tool_call is not None:
                print(f"  <- tool output : {ev.tool_output}")
            elif ev.kind == "handoff":
                print(f"\n  => HANDOFF: {ev.agent} -> {ev.target_agent}")
            elif ev.kind == "run_end":
                print("\n\n=== Run Summary ===")
                print(f"Status       : {stream.snapshot.status} ({stream.snapshot.termination_reason})")
                print(f"Active Agent : {stream.snapshot.active_agent} | Turns={stream.snapshot.turn_count} | Handoffs={stream.snapshot.handoff_count}")
                print(f"Trace Stats  : {tracer.summarize()}")
                print(f"Trace JSONL  : {trace_path}")


if __name__ == "__main__":
    asyncio.run(main())
