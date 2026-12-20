"""Step 6 端到端演示：SQLite 双检查点 WAL 崩溃续跑、跨实例多轮续聊与 6 场景 Eval 回归套件。

运行方式（在仓库根目录执行）：
  1. 默认离线零密钥一键演示（WAL pause/inspect 双策略 + 多轮续聊 + 6 场景 Eval 报告）：
     python examples/06_wal_resume_and_eval.py
     python examples/06_wal_resume_and_eval.py --offline
  2. 导出 JSON & Markdown 报告：
     python examples/06_wal_resume_and_eval.py --report-dir .runtime_data/examples/step6/reports
  3. 使用 .env 真实模型端点运行在线 Eval 回归：
     python examples/06_wal_resume_and_eval.py --online
"""

from __future__ import annotations

import argparse
import asyncio
import json
import tempfile
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.core.runner import Runner
from src.core.tool import function_tool
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    ApprovalResolution,
    Message,
    ModelChunk,
    RunConfig,
    TokenUsage,
)
from src.evals import (
    EvalRunner,
    build_default_eval_suite,
    create_online_provider_from_env,
    export_report_json,
    export_report_markdown,
)
from src.governance import SqliteSessionStore, make_execution_key


class _DemoSimulatedCrash(BaseException):
    """演示专用模拟进程骤停异常（非 Exception，保留 Pre-tool Checkpoint 与 PENDING WAL）。"""


_ScriptHandler = Callable[[int, list[Message]], list[ModelChunk]]


class _ScriptedDemoProvider:
    """确定性离线脚本化 Provider，用于零密钥复现崩溃、恢复与续聊全链路。"""

    def __init__(self, handler: _ScriptHandler) -> None:
        self._handler = handler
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
        idx = self._turn
        self._turn += 1
        for chunk in self._handler(idx, messages):
            yield chunk


def _make_text_chunks(text: str, prompt_tokens: int = 120, completion_tokens: int = 35) -> list[ModelChunk]:
    """构造单轮纯文本流式分片。"""
    return [
        ModelChunk(kind="text_delta", text=text),
        ModelChunk(
            kind="usage",
            usage=TokenUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
            ),
        ),
        ModelChunk(kind="done"),
    ]


def _make_tool_chunks(
    calls: list[tuple[str, str, dict[str, Any]]],
    prompt_tokens: int = 150,
    completion_tokens: int = 25,
) -> list[ModelChunk]:
    """构造单轮工具调用流式分片。"""
    chunks: list[ModelChunk] = []
    for idx, (call_id, name, args) in enumerate(calls):
        chunks.append(
            ModelChunk(
                kind="tool_call_delta",
                tool_call_index=idx,
                tool_call_id=call_id,
                tool_name=name,
                arguments_delta=json.dumps(args, ensure_ascii=False),
            )
        )
    chunks.append(
        ModelChunk(
            kind="usage",
            usage=TokenUsage(
                prompt_tokens=prompt_tokens,
                completion_tokens=completion_tokens,
                total_tokens=prompt_tokens + completion_tokens,
            ),
        )
    )
    chunks.append(ModelChunk(kind="done"))
    return chunks


async def _demo_wal_pause_policy(db_path: Path) -> str:
    """演示 1：WAL 崩溃恢复 — `pause` 策略（只读回放 + 非幂等置 UNCERTAIN 挂起 + 人工结清）。"""
    print("=== Demo 1: WAL Crash Recovery (policy='pause') ===")
    read_calls = 0
    debit_calls = 0

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_balance(account: str) -> str:
        """Read current balance for an account.

        Args:
            account: Account ID.
        """
        nonlocal read_calls
        read_calls += 1
        return f"account={account} balance=1000.00 USD"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def debit_account(account: str, amount: float) -> str:
        """Execute a non-idempotent debit operation (simulates crash on first run).

        Args:
            account: Account ID.
            amount: Debit amount in USD.
        """
        nonlocal debit_calls
        debit_calls += 1
        if debit_calls == 1:
            raise _DemoSimulatedCrash("Process killed right after PENDING WAL write")
        return f"debited {amount} USD from {account}"

    agent = Agent(
        name="BillingAgent",
        instructions="Read balance and execute debit safely.",
        model="gpt-4o-mini",
        tools=[read_balance, debit_account],
    )
    run_id = "demo_wal_pause_001"

    # 进程 1：执行首轮工具调用并在非幂等扣款处骤停
    async with SqliteSessionStore(db_path) as store_proc1:
        runner_proc1 = Runner(
            _ScriptedDemoProvider(
                lambda _i, _m: _make_tool_chunks(
                    [
                        ("tc_bal_1", "read_balance", {"account": "acct-88"}),
                        ("tc_deb_1", "debit_account", {"account": "acct-88", "amount": 120.0}),
                    ]
                )
            ),
            session_store=store_proc1,
        )
        try:
            await runner_proc1.run(agent, "Check acct-88 balance and debit 120 USD.", run_id=run_id)
        except _DemoSimulatedCrash as exc:
            print(f"  [Proc 1] Simulated crash: {exc}")

    # 进程 2：全新 Store + 全新 Runner 指向同一 SQLite 文件，使用 pause 策略恢复
    tracer_proc2 = JsonlTracer()
    async with SqliteSessionStore(db_path) as store_proc2:
        runner_proc2 = Runner(
            _ScriptedDemoProvider(
                lambda _i, _m: _make_text_chunks(
                    "Debit tx-7788 verified via human resolution; final balance is 880.00 USD."
                )
            ),
            tracer=tracer_proc2,
            session_store=store_proc2,
        )
        paused = await runner_proc2.resume(
            agent,
            run_id,
            config=RunConfig(resume_uncertain_policy="pause"),
        )
        debit_key = make_execution_key(run_id, 1, "tc_deb_1")
        wal_after_pause = await store_proc2.load_tool_record(debit_key)
        print(
            f"  [Proc 2] After crash resume -> status={paused.status}, "
            f"pending={[(p.tool_name, p.kind) for p in paused.pending_approvals]}"
        )
        print(
            f"  [Proc 2] Replay audit -> read_balance calls={read_calls} (no re-run), "
            f"debit_account calls={debit_calls} (zero replay), wal_state={wal_after_pause.state if wal_after_pause else None}"
        )

        # 人工核实账务后通过 provide_result 结清挂起项
        completed = await runner_proc2.resume(
            agent,
            run_id,
            resolutions=[
                ApprovalResolution(
                    execution_key=debit_key,
                    decision="provide_result",
                    result_text="External ledger confirmed tx-7788 settled (-120.00 USD).",
                )
            ],
            config=RunConfig(resume_uncertain_policy="pause"),
        )
        wal_final = await store_proc2.load_tool_record(debit_key)
        print(
            f"  [Proc 2] After provide_result -> status={completed.status}, "
            f"wal_state={wal_final.state if wal_final else None}, "
            f"debit_calls={debit_calls}"
        )
        print(f"  [Proc 2] Final reply -> {completed.messages[-1].content}\n")
    return run_id


async def _demo_wal_inspect_policy(db_path: Path) -> None:
    """演示 2：WAL 崩溃恢复 — `inspect` 策略（注入防重放警告 -> 只读查账 -> 收口完成）。"""
    print("=== Demo 2: WAL Crash Recovery (policy='inspect') ===")
    read_calls = 0
    debit_calls = 0

    @function_tool(risk="read_only", idempotency="idempotent")
    def read_balance(account: str) -> str:
        """Read current balance for an account.

        Args:
            account: Account ID.
        """
        nonlocal read_calls
        read_calls += 1
        return f"account={account} balance=880.00 USD (tx-7799 already settled)"

    @function_tool(risk="destructive", idempotency="non_idempotent")
    def debit_account(account: str, amount: float) -> str:
        """Execute a non-idempotent debit operation (simulates crash on first run).

        Args:
            account: Account ID.
            amount: Debit amount in USD.
        """
        nonlocal debit_calls
        debit_calls += 1
        if debit_calls == 1:
            raise _DemoSimulatedCrash("Process killed mid-debit (inspect demo)")
        return f"debited {amount} USD from {account}"

    agent = Agent(
        name="BillingInspectAgent",
        instructions="Always inspect external state via read_balance if a tool enters UNCERTAIN.",
        model="gpt-4o-mini",
        tools=[read_balance, debit_account],
    )
    run_id = "demo_wal_inspect_001"

    async with SqliteSessionStore(db_path) as store_proc1:
        runner_proc1 = Runner(
            _ScriptedDemoProvider(
                lambda _i, _m: _make_tool_chunks(
                    [
                        ("tc_bal_2", "read_balance", {"account": "acct-99"}),
                        ("tc_deb_2", "debit_account", {"account": "acct-99", "amount": 120.0}),
                    ]
                )
            ),
            session_store=store_proc1,
        )
        try:
            await runner_proc1.run(agent, "Check acct-99 and debit 120 USD.", run_id=run_id)
        except _DemoSimulatedCrash as exc:
            print(f"  [Proc 1] Simulated crash: {exc}")

    def _inspect_script(idx: int, _msgs: list[Message]) -> list[ModelChunk]:
        if idx == 0:
            return _make_tool_chunks([("tc_verify_2", "read_balance", {"account": "acct-99"})])
        return _make_text_chunks(
            "Inspected acct-99 via read_balance: tx-7799 already settled, skipped duplicate debit."
        )

    async with SqliteSessionStore(db_path) as store_proc2:
        runner_proc2 = Runner(_ScriptedDemoProvider(_inspect_script), session_store=store_proc2)
        completed = await runner_proc2.resume(
            agent,
            run_id,
            config=RunConfig(resume_uncertain_policy="inspect"),
        )
        debit_key = make_execution_key(run_id, 1, "tc_deb_2")
        wal_rec = await store_proc2.load_tool_record(debit_key)
        print(
            f"  [Proc 2] Inspect resume -> status={completed.status}, "
            f"read_balance calls={read_calls} (1 crashed + 1 verify), "
            f"debit_account calls={debit_calls} (zero replay), "
            f"wal_state={wal_rec.state if wal_rec else None}"
        )
        print(f"  [Proc 2] Final reply -> {completed.messages[-1].content}\n")


async def _demo_multiturn_continuation(db_path: Path, run_id: str) -> None:
    """演示 3：跨实例正常多轮续聊（Branch A：`status=='completed'` + `user_input`）。"""
    print("=== Demo 3: Cross-Instance Multi-Turn Continuation (Branch A) ===")
    agent = Agent(
        name="BillingAgent",
        instructions="Read balance and answer follow-up billing questions.",
        model="gpt-4o-mini",
    )
    async with SqliteSessionStore(db_path) as store_proc3:
        before = await store_proc3.load_latest_snapshot(run_id)
        assert before is not None
        runner_proc3 = Runner(
            _ScriptedDemoProvider(
                lambda _i, _m: _make_text_chunks(
                    "Receipt #RCPT-7788 generated for acct-88 (-120.00 USD, remaining 880.00 USD).",
                    prompt_tokens=210,
                    completion_tokens=28,
                )
            ),
            session_store=store_proc3,
        )
        continued = await runner_proc3.resume(
            agent,
            run_id,
            user_input="Please generate a concise receipt summary for that debit.",
        )
        snapshots = await store_proc3.list_snapshots(run_id)
        print(
            f"  [Proc 3] Continued run_id={continued.run_id} -> status={continued.status}, "
            f"turns={before.turn_count} -> {continued.turn_count}, "
            f"tokens={before.total_input_tokens + before.total_output_tokens} -> "
            f"{continued.total_input_tokens + continued.total_output_tokens}, "
            f"persisted_checkpoints={len(snapshots)}"
        )
        print(f"  [Proc 3] Follow-up reply -> {continued.messages[-1].content}\n")


async def _demo_eval_suite(*, online: bool, report_dir: Path | None) -> int:
    """演示 4：运行完整 6 场景 Eval 回归套件，打印 Markdown 报告并按需导出文件。"""
    print("=== Demo 4: 6-Scenario Eval Regression Suite ===")
    online_provider = None
    model = "gpt-4o-mini"
    try:
        if online:
            load_dotenv()
            online_provider, model = create_online_provider_from_env()
            eval_runner = EvalRunner(mode="online", online_provider=online_provider, model=model)
        else:
            eval_runner = EvalRunner(mode="offline", model=model)

        report = await eval_runner.run_suite(build_default_eval_suite())
        print(report.to_markdown())
        print()

        if report_dir is not None:
            json_path = export_report_json(report, report_dir / "eval_report.json")
            md_path = export_report_markdown(report, report_dir / "eval_report.md")
            print(f"Exported JSON report     : {json_path}")
            print(f"Exported Markdown report : {md_path}")

        return 0 if report.summary.passed_cases == report.summary.total_cases else 1
    finally:
        if online_provider is not None:
            aclose = getattr(online_provider, "aclose", None)
            if callable(aclose):
                maybe_coro = aclose()
                if asyncio.iscoroutine(maybe_coro):
                    await maybe_coro


async def main(*, online: bool, report_dir: Path | None) -> int:
    """串行执行 WAL 双策略崩溃恢复、跨实例多轮续聊与 6 场景 Eval 回归套件演示。"""
    with tempfile.TemporaryDirectory(prefix="open_agent_step6_demo_") as tmp_dir:
        db_path = Path(tmp_dir) / "step6_demo.db"
        pause_run_id = await _demo_wal_pause_policy(db_path)
        await _demo_wal_inspect_policy(db_path)
        await _demo_multiturn_continuation(db_path, pause_run_id)
    return await _demo_eval_suite(online=online, report_dir=report_dir)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(
        description="Step 6 SQLite WAL Crash Recovery, Multi-Turn Resume & Eval Regression Demo"
    )
    mode_group = parser.add_mutually_exclusive_group()
    mode_group.add_argument(
        "--offline",
        action="store_true",
        help="Run fully offline with zero API keys (default).",
    )
    mode_group.add_argument(
        "--online",
        action="store_true",
        help="Run the Eval regression suite against the live endpoint configured in .env.",
    )
    parser.add_argument(
        "--report-dir",
        type=Path,
        default=None,
        help="Optional directory to export eval_report.json and eval_report.md.",
    )
    cli_args = parser.parse_args()
    raise SystemExit(asyncio.run(main(online=cli_args.online, report_dir=cli_args.report_dir)))
