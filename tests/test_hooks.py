"""Middleware 管线、`TokenBudgetMiddleware` 与 `DoomLoopMiddleware` 离线单元测试（AC5）。

覆盖范围：
  1. `MiddlewareChain` 洋葱模型执行顺序：`before_model`/`before_tool` 正序（M1->M2->M3），
     `after_model`/`after_tool` 与 `cleanup_run` 逆序（M3->M2->M1），以及链式值透传与改写。
  2. `cleanup_run` 兼容同步/异步 `on_run_end` 与未实现 `on_run_end` 的第三方中间件；
     单个清理回调抛异常不阻断其余中间件清理；`asyncio.CancelledError` 绝不吞掉。
  3. `TokenBudgetMiddleware`：无预算直通、`limit <= 0` 拦截、`before_model`（`>=`）与
     `after_model`（`>`，恰好用满 `consumed == limit` 末轮放行）边界精度验证。
  4. `DoomLoopMiddleware`：连续相同工具调用（含 JSON 键序差异归并与损坏 JSON 回退）、
     连续报错前缀熔断与成功重置、阈值 `<= 0` 禁用、并发多 `run_id` 严格隔离及
     `on_run_end` 清理后 `active_run_count == 0`。
"""

from __future__ import annotations

import asyncio
from dataclasses import replace

import pytest

from src.core.exceptions import DoomLoopDetected, TokenBudgetExceeded
from src.core.hooks import (
    BaseMiddleware,
    DoomLoopMiddleware,
    MiddlewareChain,
    TokenBudgetMiddleware,
)
from src.core.types import (
    Agent,
    Message,
    ModelResponse,
    RunConfig,
    RunSnapshot,
    ToolCall,
    ToolSpec,
    TurnContext,
)


def _make_ctx(
    *,
    run_id: str = "run_hooks",
    input_tokens: int = 0,
    output_tokens: int = 0,
    max_total_tokens: int | None = None,
    doom_loop_threshold: int = 3,
) -> TurnContext:
    """构造最小测试 `TurnContext`，便于精准控制 Token 消耗、预算与死循环阈值。"""
    agent = Agent(name="Worker", instructions="test", model="test-model")
    snap = RunSnapshot(
        run_id=run_id,
        root_agent=agent.name,
        active_agent=agent.name,
        messages=[Message(role="user", content="go")],
        total_input_tokens=input_tokens,
        total_output_tokens=output_tokens,
    )
    cfg = RunConfig(
        max_total_tokens=max_total_tokens,
        doom_loop_threshold=doom_loop_threshold,
    )
    return TurnContext(snapshot=snap, agent=agent, config=cfg)


def _make_spec(name: str = "search") -> ToolSpec:
    """构造最小只读 `ToolSpec`。"""

    async def _noop(_args: dict[str, object], _ctx: TurnContext) -> str:
        return "ok"

    return ToolSpec(
        name=name,
        description="test tool",
        parameters={"type": "object", "properties": {}, "required": []},
        risk="read_only",
        idempotency="idempotent",
        handler=_noop,
    )


async def test_middleware_chain_onion_order_and_value_chaining() -> None:
    """验证 `[M1, M2, M3]` 严格按正序执行 `before_*`、逆序执行 `after_*` 与 `cleanup_run`。"""
    events: list[str] = []

    class _RecordingMiddleware(BaseMiddleware):
        def __init__(self, tag: str) -> None:
            self.name = tag

        async def before_model(self, ctx: TurnContext) -> TurnContext:
            events.append(f"before_model:{self.name}")
            ctx.user_context = f"{ctx.user_context or ''}[bm:{self.name}]"
            return ctx

        async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse:
            events.append(f"after_model:{self.name}")
            response.content = f"{response.content}[am:{self.name}]"
            return response

        async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall:
            events.append(f"before_tool:{self.name}")
            return replace(call, arguments={**call.arguments, self.name: True})

        async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
            events.append(f"after_tool:{self.name}")
            return f"{raw_output}[at:{self.name}]"

        def on_run_end(self, run_id: str) -> None:
            events.append(f"cleanup:{self.name}:{run_id}")

    chain = MiddlewareChain(
        [_RecordingMiddleware("M1"), _RecordingMiddleware("M2"), _RecordingMiddleware("M3")]
    )
    assert len(chain) == 3
    assert bool(chain) is True
    assert [m.name for m in chain.middlewares] == ["M1", "M2", "M3"]

    ctx = _make_ctx(run_id="r_onion")
    spec = _make_spec("lookup")
    call = ToolCall(id="c1", name="lookup", arguments_json="{}", arguments={})
    resp = ModelResponse(content="base")

    ctx_out = await chain.run_before_model(ctx)
    resp_out = await chain.run_after_model(ctx_out, resp)
    call_out = await chain.run_before_tool(ctx_out, call, spec)
    tool_out = await chain.run_after_tool(ctx_out, call_out, "raw")
    await chain.cleanup_run("r_onion")

    assert events == [
        "before_model:M1",
        "before_model:M2",
        "before_model:M3",
        "after_model:M3",
        "after_model:M2",
        "after_model:M1",
        "before_tool:M1",
        "before_tool:M2",
        "before_tool:M3",
        "after_tool:M3",
        "after_tool:M2",
        "after_tool:M1",
        "cleanup:M3:r_onion",
        "cleanup:M2:r_onion",
        "cleanup:M1:r_onion",
    ]
    assert ctx_out.user_context == "[bm:M1][bm:M2][bm:M3]"
    assert resp_out.content == "base[am:M3][am:M2][am:M1]"
    assert call_out.arguments == {"M1": True, "M2": True, "M3": True}
    assert tool_out == "raw[at:M3][at:M2][at:M1]"


async def test_middleware_chain_cleanup_isolation_async_and_cancellation() -> None:
    """验证 `cleanup_run` 跳过无钩子中间件、支持异步清理、隔离单点异常且绝不吞 `CancelledError`。"""
    cleaned: list[str] = []

    class _NoCleanupMiddleware:
        """第三方中间件：未声明 `on_run_end`，不应导致属性报错。"""

        name = "third_party"

        async def before_model(self, ctx: TurnContext) -> TurnContext:
            return ctx

        async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse:
            return response

        async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall:
            return call

        async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str:
            return raw_output

    class _AsyncCleanupMiddleware(BaseMiddleware):
        name = "async_clean"

        async def on_run_end(self, run_id: str) -> None:  # type: ignore[override]
            await asyncio.sleep(0.001)
            cleaned.append(f"async:{run_id}")

    class _BrokenCleanupMiddleware(BaseMiddleware):
        name = "broken_clean"

        def on_run_end(self, run_id: str) -> None:
            cleaned.append(f"broken:{run_id}")
            raise RuntimeError("cleanup boom")

    class _SyncCleanupMiddleware(BaseMiddleware):
        name = "sync_clean"

        def on_run_end(self, run_id: str) -> None:
            cleaned.append(f"sync:{run_id}")

    # 逆序清理：sync -> broken（抛异常被隔离）-> async -> third_party（自动跳过）
    chain = MiddlewareChain(
        [
            _NoCleanupMiddleware(),
            _AsyncCleanupMiddleware(),
            _BrokenCleanupMiddleware(),
            _SyncCleanupMiddleware(),
        ]
    )
    await chain.cleanup_run("r_clean")
    assert cleaned == ["sync:r_clean", "broken:r_clean", "async:r_clean"]

    # cleanup 中抛出 CancelledError 必须直接传播
    class _CancelCleanupMiddleware(BaseMiddleware):
        name = "cancel_clean"

        async def on_run_end(self, run_id: str) -> None:  # type: ignore[override]
            raise asyncio.CancelledError

    cancel_chain = MiddlewareChain([_CancelCleanupMiddleware()])
    with pytest.raises(asyncio.CancelledError):
        await cancel_chain.cleanup_run("r_cancel")

    # 空管线断言
    empty_chain = MiddlewareChain()
    assert len(empty_chain) == 0
    assert bool(empty_chain) is False


async def test_token_budget_middleware_boundaries_including_exact_limit_final_turn() -> None:
    """验证 `TokenBudgetMiddleware` 无限制、<=0、`before_model`（>=）与 `after_model`（>）精确边界。"""
    mw = TokenBudgetMiddleware()
    resp = ModelResponse(content="final reply")

    # 1. max_total_tokens=None 时完全放行
    ctx_unlimited = _make_ctx(input_tokens=999_999, output_tokens=999_999, max_total_tokens=None)
    assert await mw.before_model(ctx_unlimited) is ctx_unlimited
    assert await mw.after_model(ctx_unlimited, resp) is resp

    # 2. max_total_tokens <= 0 在 before_model 收费前即刻熔断
    for bad_limit in (0, -10):
        ctx_zero = _make_ctx(input_tokens=0, output_tokens=0, max_total_tokens=bad_limit)
        with pytest.raises(TokenBudgetExceeded, match="before model call"):
            await mw.before_model(ctx_zero)

    # 3. 恰好耗尽预算（consumed == limit）：after_model 放行允许末轮完成，但下轮 before_model 拦截
    ctx_exact = _make_ctx(input_tokens=80, output_tokens=20, max_total_tokens=100)
    assert await mw.after_model(ctx_exact, resp) is resp
    with pytest.raises(TokenBudgetExceeded, match="before model call"):
        await mw.before_model(ctx_exact)

    # 4. 未达预算（consumed < limit）：before_model 与 after_model 均放行
    ctx_under = _make_ctx(input_tokens=60, output_tokens=39, max_total_tokens=100)
    assert await mw.before_model(ctx_under) is ctx_under
    assert await mw.after_model(ctx_under, resp) is resp

    # 5. 超出预算（consumed > limit）：after_model 立即拦截
    ctx_over = _make_ctx(input_tokens=60, output_tokens=41, max_total_tokens=100)
    with pytest.raises(TokenBudgetExceeded, match="after model call"):
        await mw.after_model(ctx_over, resp)


async def test_doom_loop_middleware_repeated_calls_and_canonical_key_order() -> None:
    """验证 `DoomLoopMiddleware` 识别键序不同的等价重复调用、损坏 JSON 回退以及参数变更重置。"""
    mw = DoomLoopMiddleware()
    ctx = _make_ctx(run_id="run_repeat", doom_loop_threshold=3)
    spec = _make_spec("query_db")

    # 键序不同但语义等价的两次调用应累加为 2 次，第 3 次达到阈值 3 触发熔断
    c1 = ToolCall(id="c1", name="query_db", arguments_json='{"a": 1, "b": 2}', arguments={"a": 1, "b": 2})
    c2 = ToolCall(id="c2", name="query_db", arguments_json='{"b":2,"a":1}', arguments={"b": 2, "a": 1})
    c3 = ToolCall(id="c3", name="query_db", arguments_json='{"a":1,"b":2}', arguments={"a": 1, "b": 2})

    await mw.before_tool(ctx, c1, spec)
    await mw.before_tool(ctx, c2, spec)
    assert mw.active_run_count == 1

    # 中途换成不同参数应重置连续计数为 1
    c_diff = ToolCall(id="c_diff", name="query_db", arguments_json='{"a": 9}', arguments={"a": 9})
    await mw.before_tool(ctx, c_diff, spec)

    # 再次连续 3 次等价调用触发熔断
    await mw.before_tool(ctx, c1, spec)
    await mw.before_tool(ctx, c2, spec)
    with pytest.raises(DoomLoopDetected, match="3 consecutive times"):
        await mw.before_tool(ctx, c3, spec)

    # 损坏 JSON（含 _parse_error）回退按 arguments_json.strip() 匹配
    ctx_broken = _make_ctx(run_id="run_broken_json", doom_loop_threshold=2)
    bad1 = ToolCall(id="b1", name="query_db", arguments_json=" {bad ", arguments={"_parse_error": "{bad"})
    bad2 = ToolCall(id="b2", name="query_db", arguments_json="{bad", arguments={"_parse_error": "{bad"})
    await mw.before_tool(ctx_broken, bad1, spec)
    with pytest.raises(DoomLoopDetected):
        await mw.before_tool(ctx_broken, bad2, spec)

    # 清理后 active_run_count 精确归零
    mw.on_run_end("run_repeat")
    mw.on_run_end("run_broken_json")
    mw.on_run_end("nonexistent_run_id")  # 幂等安全
    assert mw.active_run_count == 0


async def test_doom_loop_middleware_consecutive_errors_and_disable_threshold() -> None:
    """验证 `DoomLoopMiddleware` 连续报错熔断、成功输出重置与 `threshold <= 0` 禁用行为。"""
    mw = DoomLoopMiddleware(error_prefixes=("Tool error", "Error:", "FATAL:"))
    ctx = _make_ctx(run_id="run_err", doom_loop_threshold=3)
    call = ToolCall(id="c1", name="exec_cmd", arguments_json="{}", arguments={})

    await mw.after_tool(ctx, call, "Tool error (exec_cmd): timeout")
    await mw.after_tool(ctx, call, "Error: exit code 1")
    # 穿插一次成功输出应把 consecutive_errors 归零
    assert await mw.after_tool(ctx, call, "command succeeded") == "command succeeded"

    await mw.after_tool(ctx, call, "Tool error (exec_cmd): fail 1")
    await mw.after_tool(ctx, call, "FATAL: disk full")
    with pytest.raises(DoomLoopDetected, match="3 consecutive tool errors"):
        await mw.after_tool(ctx, call, "Error: fail 3")

    # threshold <= 0 时禁用检测（不创建活跃状态且不抛错）
    ctx_disabled = _make_ctx(run_id="run_disabled", doom_loop_threshold=0)
    spec = _make_spec("exec_cmd")
    for _ in range(5):
        await mw.before_tool(ctx_disabled, call, spec)
        await mw.after_tool(ctx_disabled, call, "Tool error: ignored")

    mw.on_run_end("run_err")
    assert mw.active_run_count == 0


async def test_doom_loop_middleware_concurrent_run_id_isolation_and_cleanup() -> None:
    """验证同一 `DoomLoopMiddleware` 实例在多协程并发交错 `run_id` 下零串扰且回收后 `active_run_count == 0`。"""
    mw = DoomLoopMiddleware()
    spec = _make_spec("fetch")
    barrier_step1 = asyncio.Event()
    barrier_step2 = asyncio.Event()

    async def _run_a_loops() -> bool:
        ctx_a = _make_ctx(run_id="run_A", doom_loop_threshold=3)
        same_call = ToolCall(id="a", name="fetch", arguments_json='{"k":"x"}', arguments={"k": "x"})
        try:
            await mw.before_tool(ctx_a, same_call, spec)
            barrier_step1.set()
            await barrier_step2.wait()
            await mw.before_tool(ctx_a, same_call, spec)
            with pytest.raises(DoomLoopDetected):
                await mw.before_tool(ctx_a, same_call, spec)
            return True
        finally:
            mw.on_run_end("run_A")

    async def _run_b_healthy() -> str:
        ctx_b = _make_ctx(run_id="run_B", doom_loop_threshold=3)
        try:
            await barrier_step1.wait()
            # Run B 在 Run A 连续相同调用中间交错执行相同工具与不同参数，绝不应干扰 Run A 计数，也不应受其影响
            for idx in range(4):
                call_b = ToolCall(
                    id=f"b{idx}",
                    name="fetch",
                    arguments_json=f'{{"k":"{idx}"}}',
                    arguments={"k": str(idx)},
                )
                await mw.before_tool(ctx_b, call_b, spec)
                await mw.after_tool(ctx_b, call_b, f"ok:{idx}")
                if idx == 0:
                    assert mw.active_run_count == 2
                    barrier_step2.set()
            return "run_B_ok"
        finally:
            mw.on_run_end("run_B")

    res_a, res_b = await asyncio.gather(_run_a_loops(), _run_b_healthy())
    assert res_a is True
    assert res_b == "run_B_ok"
    assert mw.active_run_count == 0
