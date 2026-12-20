"""Step 3 离线单元测试与集成验收套件：覆盖 `src/mcp/` 全部契约与 AC1–AC6。

测试覆盖范围：
  - 基础契约：包公开导出、参数校验、`MCPError` 与 `MCPToolFilter`。
  - AC1：`StdioTransport` Windows 真实子进程握手、256 KiB 大包无 `LimitOverrunError`、
    大量 `stderr` 防死锁与 `stderr_tail` 截断、并发乱序多路复用、超时/取消清理、
    优雅退出与卡死进程超时强杀（0 僵尸、0 `ResourceWarning`）。
  - AC2：`StreamableHttpTransport` 基于 `httpx.MockTransport` 的 JSON/SSE 双响应兼容、
    多行 `data:` 与通知/非目标 `id` 跳过、`Mcp-Session-Id`/`MCP-Protocol-Version` 回传、
    异常映射、`aclose()` 发送 `DELETE` 及外部 `httpx.AsyncClient` 所有权隔离。
  - AC3：`MCPServerClient` 的 `nextCursor` 自动分页、游标循环与超页防护、缓存与强制刷新、
    多内容块与 `structuredContent` 渲染、`isError=True` 保留及握手失败回滚。
  - AC4：`mcp_tools_to_specs` 的黑白名单、前缀、风险/幂等覆写、默认非严格 Schema 与
    `MCPToolkit` 跨 Server 重名 Fail-Fast 原子回滚。
  - AC5：无状态 `Agent` + `MCPToolkit` 与 Step 2 `Runner`、`RiskTieredToolGuardrail`、
    `ToolOutputGuardrail`、`DoomLoopMiddleware`、单工具超时、取消传播及 `JsonlTracer` 联调。
  - AC6：`examples/03_mcp_client.py --offline` 在 `-W error::ResourceWarning` 下零警告通关。
"""

from __future__ import annotations

import asyncio
import base64
import json
import os
import sys
import textwrap
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import httpx
import pytest

import src.mcp as mcp_pkg
from src.core.exceptions import AgentRuntimeError, ModelBehaviorError, UserError
from src.core.guardrails import RiskTieredToolGuardrail, tool_output_guardrail
from src.core.hooks import DoomLoopMiddleware
from src.core.runner import Runner
from src.core.tool import to_openai_tool_schema
from src.core.trace import JsonlTracer
from src.core.types import (
    Agent,
    ApprovalResolution,
    GuardrailDecision,
    Message,
    ModelChunk,
    RunConfig,
    RunSnapshot,
    TokenUsage,
    ToolCall,
    ToolSpec,
    TurnContext,
)
from src.mcp import (
    MCP_PROTOCOL_VERSION,
    MCPCallResult,
    MCPError,
    MCPServerClient,
    MCPToolDefinition,
    MCPToolFilter,
    MCPToolkit,
    MCPTransport,
    StdioServerParams,
    StdioTransport,
    StreamableHttpServerParams,
    StreamableHttpTransport,
    mcp_tools_to_specs,
)

# 仓库根目录与官方离线演示 MCP Server 路径常量
REPO_ROOT: Path = Path(__file__).resolve().parent.parent
DEMO_SERVER_PATH: Path = REPO_ROOT / "examples" / "_demo_mcp_server.py"
DEMO_CLIENT_PATH: Path = REPO_ROOT / "examples" / "03_mcp_client.py"

# 内联测试子进程脚本 1：忽略 stdin EOF 且长时间休眠的卡死 Server，用于验证 aclose() 超时强杀 0 僵尸
_INLINE_HANGING_SERVER_CODE: str = textwrap.dedent(
    """
    import json, sys, time

    while True:
        raw = sys.stdin.buffer.readline()
        if not raw:
            # 刻意忽略 EOF 并长时间阻塞，触发 StdioTransport.aclose() 超时升级 terminate/kill
            time.sleep(60)
            break
        msg = json.loads(raw.decode("utf-8"))
        if "id" not in msg:
            continue
        method = msg.get("method")
        if method == "initialize":
            resp = {
                "jsonrpc": "2.0",
                "id": msg["id"],
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "hanging-server", "version": "0.1.0"},
                },
            }
        else:
            resp = {"jsonrpc": "2.0", "id": msg["id"], "result": {}}
        sys.stdout.buffer.write((json.dumps(resp) + "\\n").encode("utf-8"))
        sys.stdout.buffer.flush()
    """
)

# 内联测试子进程脚本 2：严格校验握手顺序、支持乱序多线程并发、输出非 JSON 杂音、
# 主动发送反向 ping/未知请求/通知并暴露 slow_echo 工具（用于并发乱序、超时与取消测试）
_INLINE_STRICT_MULTIPLEX_SERVER_CODE: str = textwrap.dedent(
    """
    import json, os, sys, threading, time

    write_lock = threading.Lock()
    initialized_received = False
    reverse_replies = {}
    reverse_event = threading.Event()
    active_threads = []

    def send_raw(line_text: str) -> None:
        with write_lock:
            sys.stdout.buffer.write((line_text + "\\n").encode("utf-8"))
            sys.stdout.buffer.flush()

    def send_json(obj: dict) -> None:
        send_raw(json.dumps(obj, ensure_ascii=False, separators=(",", ":")))

    # 启动时先向 stdout 打印非 JSON 杂音，验证客户端读循环容错不崩
    send_raw("BOOT_NOISE: non-json startup line")

    def handle_slow_echo(msg_id: int, args: dict) -> None:
        delay = float(args.get("delay_sec", 0.0))
        tag = str(args.get("tag", ""))
        if delay > 0:
            time.sleep(delay)
        env_val = os.environ.get("MCP_QA_ENV", "")
        text = f"echo:{tag}:env={env_val}"
        send_json({
            "jsonrpc": "2.0",
            "id": msg_id,
            "result": {"content": [{"type": "text", "text": text}], "isError": False},
        })

    while True:
        raw = sys.stdin.buffer.readline()
        if not raw:
            break
        line = raw.decode("utf-8", errors="replace").strip()
        if not line:
            continue
        msg = json.loads(line)
        # 捕获客户端对服务端反向请求的回包
        if "id" in msg and "method" not in msg:
            reverse_replies[msg["id"]] = msg
            if "srv-ping" in reverse_replies and "srv-unknown" in reverse_replies:
                reverse_event.set()
            continue

        method = msg.get("method")
        if "id" not in msg:
            if method == "notifications/initialized":
                initialized_received = True
            continue

        msg_id = msg["id"]
        params = msg.get("params") or {}

        if method == "initialize":
            send_json({
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "protocolVersion": "2025-03-26",
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "strict-multiplex-server", "version": "0.1.0"},
                },
            })
            continue

        if not initialized_received:
            send_json({
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32002, "message": "notifications/initialized not received"},
            })
            continue

        if method == "tools/list":
            # 先下发一条通知 + 反向 ping + 未知反向请求，验证客户端双向帧处理后再返回工具列表
            send_json({"jsonrpc": "2.0", "method": "notifications/message", "params": {"level": "info"}})
            send_json({"jsonrpc": "2.0", "id": "srv-ping", "method": "ping"})
            send_json({"jsonrpc": "2.0", "id": "srv-unknown", "method": "sampling/createMessage"})
            send_json({
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "tools": [
                        {
                            "name": "slow_echo",
                            "description": "Echo tag after optional delay in worker thread.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {
                                    "tag": {"type": "string"},
                                    "delay_sec": {"type": "number"},
                                },
                                "required": ["tag"],
                            },
                        },
                        {
                            "name": "inspect_reverse_replies",
                            "description": "Return recorded client replies to server reverse requests.",
                            "inputSchema": {"type": "object", "properties": {}},
                        },
                    ]
                },
            })
            continue

        if method == "tools/call":
            tool_name = params.get("name")
            args = params.get("arguments") or {}
            if tool_name == "slow_echo":
                t = threading.Thread(target=handle_slow_echo, args=(msg_id, args), daemon=True)
                active_threads.append(t)
                t.start()
                continue
            if tool_name == "inspect_reverse_replies":
                reverse_event.wait(timeout=2.0)
                send_json({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "content": [{"type": "text", "text": json.dumps(reverse_replies)}],
                        "isError": False,
                    },
                })
                continue

        send_json({
            "jsonrpc": "2.0",
            "id": msg_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        })
    """
)

# 内联测试子进程脚本 3：输出诊断 stderr 日志后以非零码异常崩溃的 Server
_INLINE_CRASHING_SERVER_CODE: str = textwrap.dedent(
    """
    import sys

    for i in range(1, 8):
        sys.stderr.buffer.write(f"crash-diag-line-{i}\\n".encode("utf-8"))
    sys.stderr.buffer.flush()
    sys.exit(42)
    """
)


class _RecordingTransport(MCPTransport):
    """可控离线内存传输替身：记录完整调用序列并支持故障/延迟/分页注入。"""

    def __init__(
        self,
        *,
        request_handler: Callable[[str, dict[str, Any] | None, float | None], Any] | None = None,
        notify_handler: Callable[[str, dict[str, Any] | None], Any] | None = None,
        close_error: Exception | None = None,
    ) -> None:
        self._request_handler = request_handler
        self._notify_handler = notify_handler
        self._close_error = close_error
        self._started = False
        self.events: list[tuple[str, Any]] = []
        self.protocol_versions: list[str] = []
        self.close_count = 0

    @property
    def is_started(self) -> bool:
        return self._started

    async def start(self) -> None:
        self.events.append(("start", None))
        self._started = True

    def set_protocol_version(self, version: str) -> None:
        self.protocol_versions.append(version)
        self.events.append(("set_protocol_version", version))

    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        self.events.append(("request", (method, params, timeout_sec)))
        if self._request_handler is not None:
            res = self._request_handler(method, params, timeout_sec)
            if asyncio.iscoroutine(res):
                return dict(await res)
            return dict(res)
        if method == "initialize":
            return {
                "protocolVersion": MCP_PROTOCOL_VERSION,
                "capabilities": {"tools": {}},
                "serverInfo": {"name": "mock-server", "version": "1.0.0"},
            }
        if method == "tools/list":
            return {"tools": []}
        return {"content": [{"type": "text", "text": "ok"}], "isError": False}

    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        self.events.append(("notify", (method, params)))
        if self._notify_handler is not None:
            res = self._notify_handler(method, params)
            if asyncio.iscoroutine(res):
                await res

    async def aclose(self) -> None:
        self.close_count += 1
        self._started = False
        self.events.append(("aclose", None))
        if self._close_error is not None:
            raise self._close_error


class _SpyTransport(MCPTransport):
    """透传装饰器传输层：包裹真实 `MCPTransport` 以精确计数每类 RPC 调用次数。"""

    def __init__(self, inner: MCPTransport) -> None:
        self._inner = inner
        self.requests: list[tuple[str, dict[str, Any] | None]] = []
        self.notifications: list[tuple[str, dict[str, Any] | None]] = []

    @property
    def is_started(self) -> bool:
        return self._inner.is_started

    async def start(self) -> None:
        await self._inner.start()

    def set_protocol_version(self, version: str) -> None:
        self._inner.set_protocol_version(version)

    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        self.requests.append((method, params))
        return await self._inner.request(method, params, timeout_sec=timeout_sec)

    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        self.notifications.append((method, params))
        await self._inner.notify(method, params)

    async def aclose(self) -> None:
        await self._inner.aclose()


class _ScriptedProvider:
    """离线确定性 `ModelProvider`：按预设轮次输出流式块并记录模型入参（含 `tools` Schema）。"""

    def __init__(self, turns: list[list[ModelChunk]]) -> None:
        self._turns = list(turns)
        self.calls: list[dict[str, Any]] = []

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        self.calls.append(
            {
                "messages": list(messages),
                "tools": list(tools),
                "model": model,
                "temperature": temperature,
                "response_format": response_format,
            }
        )
        if not self._turns:
            raise AssertionError("_ScriptedProvider ran out of scripted turns.")
        for chunk in self._turns.pop(0):
            yield chunk


# =============================================================================
# 0. 包导出与基础数据模型契约测试
# =============================================================================


def test_mcp_public_exports_and_param_validation() -> None:
    """验证 `src.mcp.__all__` 完整导出规格书规定的 17 个符号，以及参数校验与过滤器语义。"""
    expected_exports = {
        "MCP_PROTOCOL_VERSION",
        "DEFAULT_STDIO_LIMIT_BYTES",
        "DEFAULT_STDERR_BUFFER_LINES",
        "DEFAULT_REQUEST_TIMEOUT_SEC",
        "DEFAULT_CLOSE_TIMEOUT_SEC",
        "MCPError",
        "StdioServerParams",
        "StreamableHttpServerParams",
        "MCPToolDefinition",
        "MCPCallResult",
        "MCPToolFilter",
        "MCPTransport",
        "StdioTransport",
        "StreamableHttpTransport",
        "MCPServerClient",
        "mcp_tools_to_specs",
        "MCPToolkit",
    }
    assert set(mcp_pkg.__all__) == expected_exports
    for sym in expected_exports:
        assert hasattr(mcp_pkg, sym)

    # 验证 MCPError 继承运行时异常体系并仅拼接最近 5 行 stderr 摘要
    err = MCPError(
        "boom",
        code=-32000,
        data={"detail": 1},
        server_name="srv",
        stderr_tail=tuple(f"line-{i}" for i in range(1, 8)),
    )
    assert isinstance(err, AgentRuntimeError)
    assert err.code == -32000
    assert err.data == {"detail": 1}
    assert err.server_name == "srv"
    assert len(err.stderr_tail) == 7
    assert "[stderr_tail: line-3 | line-4 | line-5 | line-6 | line-7]" in str(err)
    assert "line-2" not in str(err)

    # 验证 StdioServerParams 参数校验与可变对象隔离
    raw_env = {"A": "1"}
    raw_args = ["-u"]
    sp = StdioServerParams(command="python", args=raw_args, env=raw_env)
    raw_args.append("-x")
    raw_env["A"] = "mutated"
    assert sp.args == ("-u",)
    assert sp.env == {"A": "1"}

    with pytest.raises(ValueError, match="command"):
        StdioServerParams(command="   ")
    with pytest.raises(ValueError, match="limit_bytes"):
        StdioServerParams(command="python", limit_bytes=0)
    with pytest.raises(ValueError, match="stderr_buffer_lines"):
        StdioServerParams(command="python", stderr_buffer_lines=-1)
    with pytest.raises(ValueError, match="close_timeout_sec"):
        StdioServerParams(command="python", close_timeout_sec=0)

    # 验证 StreamableHttpServerParams 校验与 headers 隔离
    raw_headers = {"X-Token": "abc"}
    hp = StreamableHttpServerParams(url="http://mcp.local/rpc", headers=raw_headers)
    raw_headers["X-Token"] = "tampered"
    assert hp.headers == {"X-Token": "abc"}

    with pytest.raises(ValueError, match="url"):
        StreamableHttpServerParams(url="")
    with pytest.raises(ValueError, match="timeouts"):
        StreamableHttpServerParams(url="http://mcp.local", timeout_sec=0)
    with pytest.raises(ValueError, match="timeouts"):
        StreamableHttpServerParams(url="http://mcp.local", connect_timeout_sec=-1)

    # 验证 MCPToolFilter：显式空 allowlist 拒绝全部，denylist 优先于 allowlist
    empty_allow = MCPToolFilter.from_iterables(allowlist=[])
    assert empty_allow.allows("any_tool") is False

    mixed = MCPToolFilter.from_iterables(allowlist=["a", "b"], denylist=["b"])
    assert mixed.allows("a") is True
    assert mixed.allows("b") is False
    assert mixed.allows("c") is False


# =============================================================================
# 1. AC1：Windows stdio 传输（大包、stderr 防死锁、并发路由、优雅退出与超时强杀）
# =============================================================================


async def test_ac1_stdio_real_demo_server_large_payload_stderr_and_clean_exit() -> None:
    """AC1：拉起 `_demo_mcp_server.py --page-size 1 --stderr-lines 250`，验证大包、stderr 截断、并发与优雅退出。"""
    params = StdioServerParams(
        command=sys.executable,
        args=[str(DEMO_SERVER_PATH), "--page-size", "1", "--stderr-lines", "250"],
        stderr_buffer_lines=60,
    )
    transport = StdioTransport(params)
    client = MCPServerClient(transport, name="demo-stdio")

    async with client:
        assert client.is_connected is True
        assert client.protocol_version == MCP_PROTOCOL_VERSION
        assert client.server_info["name"] == "open-agent-demo-mcp-server"
        assert transport.pid is not None
        assert transport.returncode is None

        # 1. 验证 256 KiB 大包响应：远超 asyncio 默认 64 KiB 上限，在默认 10 MiB 缓冲下无 LimitOverrunError
        large = await client.call_tool("generate_large_payload", {"size_kb": 256})
        assert large.is_error is False
        assert large.text.startswith("LARGE_PAYLOAD:256KiB:")
        assert len(large.text.encode("utf-8")) == 256 * 1024

        # 2. 验证并发 asyncio.gather 多路调用精确路由零串包
        cities = ["Shanghai", "Beijing", "Tokyo", "London", "San Francisco"]
        tasks = [
            client.call_tool("lookup_weather", {"city": city, "unit": "celsius"})
            for city in cities
        ] + [client.call_tool("add_numbers", {"a": i, "b": i * 10}) for i in range(1, 6)]
        results = await asyncio.gather(*tasks)
        for idx, city in enumerate(cities):
            assert f"Weather in {city}:" in results[idx].text
        for idx in range(5):
            i = idx + 1
            assert results[5 + idx].text == str(i + i * 10)

        # 3. 验证 250 行 (~45 KiB) stderr 零死锁且有界环形缓存精确保留最后 60 行
        tail = transport.stderr_tail
        assert len(tail) == 60
        assert "0191/0250" in tail[0]
        assert "0250/0250" in tail[-1]

    # 4. 退出上下文后验证优雅退出 returncode == 0，且二次 aclose() 幂等无错
    assert client.is_connected is False
    assert transport.is_started is False
    assert transport.returncode == 0
    await client.aclose()
    await transport.aclose()


async def test_ac1_stdio_strict_handshake_noise_reverse_requests_and_out_of_order_routing() -> None:
    """AC1：验证严格 `notifications/initialized` 顺序、stdout 杂音容错、服务端反向请求与乱序并发路由。"""
    params = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_STRICT_MULTIPLEX_SERVER_CODE],
        env={"MCP_QA_ENV": "win-env-preserved"},
    )
    client = MCPServerClient.from_stdio(params, name="strict-multiplex")

    async with client:
        # 若未在 initialize 后发送 notifications/initialized，此测试 Server 会直接返回 -32002 错误
        tools = await client.list_tools()
        assert [t.name for t in tools] == ["slow_echo", "inspect_reverse_replies"]

        # 验证服务端在 tools/list 前发来的反向 ping（回 {}）与未知请求（回 -32601）均被正确应答
        replies_res = await client.call_tool("inspect_reverse_replies")
        replies = json.loads(replies_res.text)
        assert replies["srv-ping"]["result"] == {}
        assert replies["srv-unknown"]["error"]["code"] == -32601

        # 发起 3 路不同延迟的并发调用：先发的请求最晚返回，强制触发乱序回包按 id 路由
        r_slow, r_mid, r_fast = await asyncio.gather(
            client.call_tool("slow_echo", {"tag": "first-slow", "delay_sec": 0.25}),
            client.call_tool("slow_echo", {"tag": "second-mid", "delay_sec": 0.08}),
            client.call_tool("slow_echo", {"tag": "third-fast", "delay_sec": 0.01}),
        )
        assert r_slow.text == "echo:first-slow:env=win-env-preserved"
        assert r_mid.text == "echo:second-mid:env=win-env-preserved"
        assert r_fast.text == "echo:third-fast:env=win-env-preserved"

    assert isinstance(client.transport, StdioTransport)
    assert client.transport.returncode == 0


async def test_ac1_stdio_hanging_subprocess_forced_kill_zero_zombie() -> None:
    """AC1：启动忽略 stdin EOF 的卡死子进程，验证 `aclose()` 超时升级 terminate/kill 且 0 僵尸。"""
    params = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_HANGING_SERVER_CODE],
        close_timeout_sec=0.25,
    )
    transport = StdioTransport(params)
    client = MCPServerClient(transport, name="hanging-stdio")

    await client.connect()
    assert transport.pid is not None
    assert transport.returncode is None

    # 关闭阶段子进程忽略 EOF，应在 close_timeout_sec 后自动强杀并回收 returncode
    await asyncio.wait_for(client.aclose(), timeout=5.0)
    assert transport.is_started is False
    assert transport.returncode is not None
    assert transport.returncode != 0

    # 二次关闭幂等
    await client.aclose()


async def test_ac1_stdio_aclose_cancelled_still_kills_hanging_subprocess() -> None:
    """AC1 边界：`aclose()` 等待卡死子进程期间自身收到 `CancelledError` 时仍同步强杀，杜绝孤儿进程。"""
    params = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_HANGING_SERVER_CODE],
        close_timeout_sec=5.0,
    )
    transport = StdioTransport(params)
    client = MCPServerClient(transport, name="cancel-aclose-stdio")
    await client.connect()
    assert transport.returncode is None

    close_task = asyncio.create_task(client.aclose())
    await asyncio.sleep(0.1)
    close_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await close_task

    # 验证 finally 取消兜底已强制杀死并回收子进程
    assert transport.returncode is not None
    assert transport.is_started is False


async def test_ac1_stdio_crash_stderr_tail_limit_overrun_zero_buffer_and_bad_command() -> None:
    """AC1 边界：命令不存在、子进程崩溃携带 `stderr_tail`、超 `limit_bytes` 与 `stderr_buffer_lines=0`。"""
    # 1. 不存在的可执行文件应封装为 MCPError（绝不裸抛 OSError）
    bad_transport = StdioTransport(
        StdioServerParams(command="definitely_nonexistent_mcp_executable_9f8e7d6c")
    )
    with pytest.raises(MCPError, match="Failed to launch"):
        await bad_transport.start()

    # 2. 子进程异常崩溃时，MCPError.stderr_tail 必须包含诊断日志且 connect() 自动回滚清理
    crash_transport = StdioTransport(
        StdioServerParams(
            command=sys.executable,
            args=["-u", "-c", _INLINE_CRASHING_SERVER_CODE],
            stderr_buffer_lines=20,
        )
    )
    crash_client = MCPServerClient(crash_transport, name="crash-srv")
    with pytest.raises(MCPError) as exc_info:
        await crash_client.connect()
    assert exc_info.value.server_name == "crash-srv"
    assert "crash-diag-line-7" in exc_info.value.stderr_tail
    assert "[stderr_tail:" in str(exc_info.value)
    assert crash_client.is_connected is False
    assert crash_transport.returncode == 42

    # 3. 单行响应超过 limit_bytes 时立即以 MCPError 失败所有在途请求，绝不永久挂死
    tiny_limit_client = MCPServerClient.from_stdio(
        StdioServerParams(
            command=sys.executable,
            args=[str(DEMO_SERVER_PATH)],
            limit_bytes=1024,
        ),
        name="tiny-limit",
    )
    async with tiny_limit_client:
        with pytest.raises(MCPError, match="exceeded limit"):
            await tiny_limit_client.call_tool("generate_large_payload", {"size_kb": 8})
    assert isinstance(tiny_limit_client.transport, StdioTransport)
    assert tiny_limit_client.transport.returncode == 0

    # 4. stderr_buffer_lines=0 时仍持续排空大量 stderr 防止 Windows 管道死锁，且缓存保持为空
    zero_buf_transport = StdioTransport(
        StdioServerParams(
            command=sys.executable,
            args=[str(DEMO_SERVER_PATH), "--stderr-lines", "250"],
            stderr_buffer_lines=0,
        )
    )
    async with MCPServerClient(zero_buf_transport, name="zero-stderr-buf") as zero_client:
        res = await zero_client.call_tool("add_numbers", {"a": 2, "b": 3})
        assert res.text == "5"
        assert zero_buf_transport.stderr_tail == ()
    assert zero_buf_transport.returncode == 0


async def test_ac1_stdio_timeout_and_cancellation_cleanup_keeps_transport_healthy() -> None:
    """AC1 边界：单请求超时与 `CancelledError` 均清理 `_pending` 且不毒化后续同连接请求。"""
    params = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_STRICT_MULTIPLEX_SERVER_CODE],
    )
    async with MCPServerClient.from_stdio(params, name="timeout-cancel-stdio") as client:
        # 1. 请求超时转为 MCPError
        with pytest.raises(MCPError, match="timed out"):
            await client.call_tool("slow_echo", {"tag": "late", "delay_sec": 1.5}, timeout_sec=0.1)

        # 2. 外部 Task 取消必须原样传播 asyncio.CancelledError
        slow_task = asyncio.create_task(
            client.call_tool("slow_echo", {"tag": "cancelled", "delay_sec": 2.0})
        )
        await asyncio.sleep(0.05)
        slow_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await slow_task

        # 3. 同一连接上后续快速请求仍可正常收发，无悬挂 Future 残留
        ok = await client.call_tool("slow_echo", {"tag": "still-alive", "delay_sec": 0.01})
        assert ok.text.startswith("echo:still-alive:")


# =============================================================================
# 2. AC2：Streamable HTTP 传输（MockTransport、JSON + SSE、Session/Version 与外部客户端隔离）
# =============================================================================


async def test_ac2_http_json_sse_headers_session_delete_and_external_client_preserved() -> None:
    """AC2：用 `httpx.MockTransport` 全量验证 JSON、多行 SSE、通知跳过、头回传、`DELETE` 与外部客户端不关闭。"""
    captured_requests: list[dict[str, Any]] = []
    delete_requests: list[httpx.Request] = []

    def _mock_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            delete_requests.append(request)
            return httpx.Response(status_code=204)

        body = json.loads(request.content.decode("utf-8"))
        captured_requests.append(
            {
                "method": request.method,
                "headers": dict(request.headers),
                "body": body,
            }
        )
        rpc_method = body.get("method")
        req_id = body.get("id")

        if rpc_method == "initialize":
            return httpx.Response(
                status_code=200,
                headers={
                    "Content-Type": "application/json; charset=utf-8",
                    "Mcp-Session-Id": "sess-123",
                },
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-03-26",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "mock-http-mcp", "version": "1.0.0"},
                    },
                },
            )

        if rpc_method == "notifications/initialized":
            assert "id" not in body
            return httpx.Response(status_code=202)

        if rpc_method == "tools/list":
            # 使用 JSON-RPC 批量数组返回（含无关通知与非目标 id），验证按 id 精准提取
            batch = [
                {"jsonrpc": "2.0", "method": "notifications/message", "params": {"info": "skip"}},
                {"jsonrpc": "2.0", "id": 9999, "result": {"tools": []}},
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "tools": [
                            {
                                "name": "remote_calc",
                                "description": "Remote calculator via HTTP",
                                "inputSchema": {
                                    "type": "object",
                                    "properties": {"expr": {"type": "string"}},
                                },
                            }
                        ]
                    },
                },
            ]
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "application/json"},
                json=batch,
            )

        if rpc_method == "tools/call":
            # 使用 text/event-stream SSE 返回：含注释行、前置进度通知、非目标 id 响应、
            # 以及多行 data: 拼接（末尾不带空行直接 EOF），全面验证 SSE 解析器
            target_payload = json.dumps(
                {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "content": [{"type": "text", "text": "sse-answer:42"}],
                        "isError": False,
                    },
                },
                indent=2,
            )
            multiline_data = "\n".join(f"data: {line}" for line in target_payload.splitlines())
            sse_body = (
                ": keepalive comment\n"
                "event: message\n"
                "id: evt-1\n"
                'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"progress":50}}\n'
                "\n"
                "event: message\n"
                'data: {"jsonrpc":"2.0","id":8888,"result":{"content":[{"type":"text","text":"wrong-id"}]}}\n'
                "\n"
                "event: message\n"
                f"{multiline_data}"
            )
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "text/event-stream; charset=utf-8"},
                content=sse_body.encode("utf-8"),
            )

        if rpc_method == "ping":
            # 测试 SSE 返回空对象 result: {}，验证不会误判为 falsy 缺失结果
            sse_ping = f'data: {{"jsonrpc":"2.0","id":{req_id},"result":{{}}}}\n\n'
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "text/event-stream"},
                content=sse_ping.encode("utf-8"),
            )

        return httpx.Response(status_code=404, text="unknown")

    params = StreamableHttpServerParams(
        url="https://mcp.example.test/v1",
        headers={"Authorization": "Bearer secret-token"},
    )
    external_client = httpx.AsyncClient(transport=httpx.MockTransport(_mock_handler))
    try:
        transport = StreamableHttpTransport(params, client=external_client)
        client = MCPServerClient(transport, name="http-demo")

        async with client:
            assert transport.session_id == "sess-123"
            assert transport.protocol_version == "2025-03-26"

            tools = await client.list_tools()
            assert [t.name for t in tools] == ["remote_calc"]

            call_res = await client.call_tool("remote_calc", {"expr": "6*7"})
            assert call_res.is_error is False
            assert call_res.text == "sse-answer:42"

            ping_res = await transport.request("ping")
            assert ping_res == {}

        # 验证所有握手后请求（notifications/initialized、tools/list、tools/call）均携带协议头与会话头
        assert [r["body"]["method"] for r in captured_requests[:4]] == [
            "initialize",
            "notifications/initialized",
            "tools/list",
            "tools/call",
        ]
        for req in captured_requests[1:]:
            hdrs = req["headers"]
            assert hdrs["mcp-session-id"] == "sess-123"
            assert hdrs["mcp-protocol-version"] == "2025-03-26"
            assert hdrs["accept"] == "application/json, text/event-stream"
            assert hdrs["content-type"] == "application/json"
            assert hdrs["authorization"] == "Bearer secret-token"

        # 验证 aclose() 发出且仅发出一次带会话与版本头的 HTTP DELETE，并且绝不关闭外部注入的 AsyncClient
        assert len(delete_requests) == 1
        assert delete_requests[0].headers["mcp-session-id"] == "sess-123"
        assert delete_requests[0].headers["mcp-protocol-version"] == "2025-03-26"
        assert delete_requests[0].headers["authorization"] == "Bearer secret-token"
        assert external_client.is_closed is False

        # 二次 aclose() 幂等，不重复发送 DELETE
        await client.aclose()
        assert len(delete_requests) == 1
        assert external_client.is_closed is False
    finally:
        await external_client.aclose()


async def test_ac2_http_errors_sse_eof_timeout_delete_suppression_and_owned_client_close() -> None:
    """AC2 边界：HTTP 404/500、JSON-RPC error、SSE 无目标 id 即 EOF、超时及内部客户端生命周期。"""
    mode = "ok"

    def _fault_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            raise httpx.ConnectError("delete endpoint unavailable")

        body = json.loads(request.content.decode("utf-8"))
        req_id = body.get("id")
        method = body.get("method")

        if method == "http_404":
            return httpx.Response(status_code=404, text="not found body")
        if method == "http_500":
            return httpx.Response(status_code=500, text="internal server error")
        if method == "bad_ct":
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "text/plain"},
                text="plain text",
            )
        if method == "rpc_error_json":
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "application/json"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Invalid params", "data": {"field": "x"}},
                },
            )
        if method == "rpc_error_sse":
            sse = (
                f'data: {{"jsonrpc":"2.0","id":{req_id},'
                '"error":{"code":-32001,"message":"SSE boom"}}\n\n'
            )
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "text/event-stream"},
                content=sse.encode("utf-8"),
            )
        if method == "sse_missing_id":
            sse = 'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{}}\n\n'
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "text/event-stream"},
                content=sse.encode("utf-8"),
            )
        if method == "timeout_me":
            raise httpx.ReadTimeout("simulated read timeout")
        if method == "notify_fail":
            return httpx.Response(status_code=503, text="service unavailable")
        if method == "initialize" and mode == "ok":
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "application/json", "Mcp-Session-Id": "sess-err"},
                json={"jsonrpc": "2.0", "id": req_id, "result": {"protocolVersion": "2025-03-26"}},
            )
        return httpx.Response(status_code=202)

    params = StreamableHttpServerParams(url="https://mcp.example.test/faults")
    external_client = httpx.AsyncClient(transport=httpx.MockTransport(_fault_handler))
    try:
        transport = StreamableHttpTransport(params, client=external_client)
        await transport.start()
        await transport.request("initialize")
        assert transport.session_id == "sess-err"

        with pytest.raises(MCPError) as e404:
            await transport.request("http_404")
        assert e404.value.code == 404

        with pytest.raises(MCPError) as e500:
            await transport.request("http_500")
        assert e500.value.code == 500

        with pytest.raises(MCPError, match="Unsupported MCP HTTP Content-Type"):
            await transport.request("bad_ct")

        with pytest.raises(MCPError) as erpc:
            await transport.request("rpc_error_json")
        assert erpc.value.code == -32602
        assert erpc.value.data == {"field": "x"}

        with pytest.raises(MCPError) as esse_err:
            await transport.request("rpc_error_sse")
        assert esse_err.value.code == -32001

        with pytest.raises(MCPError, match="ended without response"):
            await transport.request("sse_missing_id")

        with pytest.raises(MCPError, match="timed out"):
            await transport.request("timeout_me")

        with pytest.raises(MCPError) as enotify:
            await transport.notify("notify_fail")
        assert enotify.value.code == 503

        # DELETE 抛出 ConnectError 时 aclose() 应静默吞并，不阻断清理，且不关闭外部客户端
        await transport.aclose()
        assert external_client.is_closed is False
    finally:
        await external_client.aclose()

    # 验证内部自建客户端场景：未注入 client 时，start() 创建并在 aclose() 中可靠关闭
    owned_transport = StreamableHttpTransport(
        StreamableHttpServerParams(url="https://mcp.example.test/owned", terminate_on_close=False)
    )
    await owned_transport.start()
    assert owned_transport.is_started is True
    internal_client = owned_transport._client
    assert internal_client is not None
    assert internal_client.is_closed is False
    await owned_transport.aclose()
    assert owned_transport.is_started is False
    assert internal_client.is_closed is True


async def test_ac2_http_factory_version_negotiation_and_sse_stream_cancellation() -> None:
    """AC2 边界：`from_streamable_http` 工厂、服务端协商版本更新与 SSE 中途取消关闭流。"""
    seen_versions: list[str | None] = []
    sse_stream_closed = False

    class _SlowSseStream(httpx.AsyncByteStream):
        """永不结束的异步 SSE 字节流，用于验证取消时 `async with client.stream()` 立即关闭流。"""

        async def __aiter__(self) -> AsyncIterator[bytes]:
            yield b'data: {"jsonrpc":"2.0","method":"notifications/progress","params":{"step":1}}\n\n'
            await asyncio.sleep(10.0)

        async def aclose(self) -> None:
            nonlocal sse_stream_closed
            sse_stream_closed = True

    def _handler(request: httpx.Request) -> httpx.Response:
        if request.method == "DELETE":
            return httpx.Response(status_code=204)
        seen_versions.append(request.headers.get("mcp-protocol-version"))
        body = json.loads(request.content.decode("utf-8"))
        method = body.get("method")
        req_id = body.get("id")
        if method == "initialize":
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "application/json", "Mcp-Session-Id": "sess-neg"},
                json={
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "result": {
                        "protocolVersion": "2025-06-18",
                        "capabilities": {"tools": {}},
                        "serverInfo": {"name": "negotiated-srv", "version": "2.0"},
                    },
                },
            )
        if method == "notifications/initialized":
            return httpx.Response(status_code=202)
        if method == "tools/call":
            return httpx.Response(
                status_code=200,
                headers={"Content-Type": "text/event-stream"},
                stream=_SlowSseStream(),
            )
        return httpx.Response(status_code=200, json={"jsonrpc": "2.0", "id": req_id, "result": {}})

    params = StreamableHttpServerParams(url="https://mcp.example.test/neg", timeout_sec=12.5)
    ext_client = httpx.AsyncClient(transport=httpx.MockTransport(_handler))
    try:
        client = MCPServerClient.from_streamable_http(params, name="neg-http", client=ext_client)
        assert client.default_timeout_sec == 12.5

        async with client:
            assert client.protocol_version == "2025-06-18"
            call_task = asyncio.create_task(client.call_tool("hang_sse"))
            await asyncio.sleep(0.05)
            call_task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await call_task

        # initialize 时发送默认请求版本，握手协商后通知与后续请求切换为服务端协商版本 2025-06-18
        assert seen_versions[0] == MCP_PROTOCOL_VERSION
        assert seen_versions[1] == "2025-06-18"
        assert seen_versions[2] == "2025-06-18"
        assert sse_stream_closed is True
        assert ext_client.is_closed is False
    finally:
        await ext_client.aclose()


# =============================================================================
# 3. AC3：MCPServerClient（nextCursor 分页、游标防死循环、缓存、多内容块、isError 与握手回滚）
# =============================================================================


async def test_ac3_client_pagination_cache_and_force_refresh() -> None:
    """AC3：`--page-size 1` 拉起真实 `_demo_mcp_server.py`，验证自动分页、本地缓存与 `force_refresh=True`。"""
    raw_transport = StdioTransport(
        StdioServerParams(
            command=sys.executable,
            args=[str(DEMO_SERVER_PATH), "--page-size", "1"],
        )
    )
    spy = _SpyTransport(raw_transport)
    client = MCPServerClient(spy, name="paged-demo")

    async with client:
        # 1. 首次 list_tools 沿 nextCursor 自动翻 4 页拉全 4 个工具
        tools_first = await client.list_tools()
        assert all(isinstance(t, MCPToolDefinition) for t in tools_first)
        assert [t.name for t in tools_first] == [
            "lookup_weather",
            "add_numbers",
            "generate_large_payload",
            "simulate_tool_error",
        ]
        list_calls = [req for req in spy.requests if req[0] == "tools/list"]
        assert len(list_calls) == 4
        assert [p for _, p in list_calls] == [
            None,
            {"cursor": "1"},
            {"cursor": "2"},
            {"cursor": "3"},
        ]

        # 2. 第二次 list_tools 命中本地缓存（零新增 RPC），且修改返回列表不影响内部缓存
        tools_first.clear()
        tools_cached = await client.list_tools()
        assert len(tools_cached) == 4
        assert len([req for req in spy.requests if req[0] == "tools/list"]) == 4

        # 3. force_refresh=True 强制触发新一轮 4 页拉取
        tools_refreshed = await client.list_tools(force_refresh=True)
        assert len(tools_refreshed) == 4
        assert len([req for req in spy.requests if req[0] == "tools/list"]) == 8

    assert raw_transport.returncode == 0


async def test_ac3_client_cursor_cycle_and_max_page_limit_protection() -> None:
    """AC3：验证重复 `nextCursor` 循环与无限递增游标超页上限均立即抛出 `MCPError`。"""

    # 场景 A：游标成环 c1 -> c2 -> c1
    def _cyclic_handler(method: str, params: dict[str, Any] | None, _timeout: float | None) -> dict[str, Any]:
        if method == "initialize":
            return {"protocolVersion": MCP_PROTOCOL_VERSION, "capabilities": {}, "serverInfo": {}}
        if method == "tools/list":
            cur = None if params is None else params.get("cursor")
            next_map = {None: "c1", "c1": "c2", "c2": "c1"}
            return {
                "tools": [{"name": f"tool_{cur or 'root'}"}],
                "nextCursor": next_map[cur],
            }
        return {}

    async with MCPServerClient(_RecordingTransport(request_handler=_cyclic_handler), name="cyclic") as client:
        with pytest.raises(MCPError, match="Duplicate nextCursor") as exc_info:
            await client.list_tools()
        assert exc_info.value.server_name == "cyclic"

    # 场景 B：永不结束的唯一游标超过 100 页保护上限
    page_counter = 0

    def _endless_handler(method: str, _params: dict[str, Any] | None, _timeout: float | None) -> dict[str, Any]:
        nonlocal page_counter
        if method == "initialize":
            return {"protocolVersion": MCP_PROTOCOL_VERSION, "capabilities": {}, "serverInfo": {}}
        if method == "tools/list":
            page_counter += 1
            return {
                "tools": [{"name": f"t_{page_counter}"}],
                "nextCursor": f"page-{page_counter}",
            }
        return {}

    async with MCPServerClient(_RecordingTransport(request_handler=_endless_handler), name="endless") as client:
        with pytest.raises(MCPError, match="maximum page limit") as exc_info:
            await client.list_tools()
        assert exc_info.value.server_name == "endless"
        assert page_counter == 100


async def test_ac3_client_multi_content_blocks_structured_content_and_is_error() -> None:
    """AC3：验证多内容块聚合（屏蔽 base64 膨胀）、`structuredContent` 回落与 `isError=True` 保留。"""
    img_b64 = base64.b64encode(b"\x89PNG\r\n\x1a\n12345678").decode("ascii")  # 16 bytes
    audio_b64 = base64.b64encode(b"RIFFWAVE00").decode("ascii")  # 10 bytes
    blob_b64 = base64.b64encode(b"PDF_BINARY_DATA_20B!").decode("ascii")  # 20 bytes

    def _rich_handler(method: str, params: dict[str, Any] | None, _timeout: float | None) -> dict[str, Any]:
        if method == "initialize":
            return {"protocolVersion": MCP_PROTOCOL_VERSION, "capabilities": {}, "serverInfo": {}}
        if method == "tools/call":
            tool_name = (params or {}).get("name")
            if tool_name == "rich_blocks":
                return {
                    "content": [
                        {"type": "text", "text": "Line 1"},
                        {"type": "text", "text": "Line 2"},
                        {
                            "type": "resource",
                            "resource": {"uri": "file:///doc.txt", "text": "Embedded resource text"},
                        },
                        {
                            "type": "resource",
                            "resource": {
                                "uri": "file:///report.pdf",
                                "mimeType": "application/pdf",
                                "blob": blob_b64,
                            },
                        },
                        {"type": "image", "mimeType": "image/png", "data": img_b64},
                        {"type": "audio", "mimeType": "audio/wav", "data": audio_b64},
                        {"type": "custom_widget", "value": 99},
                    ],
                    "isError": False,
                }
            if tool_name == "structured_only":
                return {
                    "content": [],
                    "structuredContent": {"status": "ok", "items": [1, 2]},
                    "isError": False,
                }
        return {}

    async with MCPServerClient(_RecordingTransport(request_handler=_rich_handler), name="rich") as client:
        res = await client.call_tool("rich_blocks")
        assert isinstance(res, MCPCallResult)
        assert res.is_error is False
        assert len(res.content) == 7
        lines = res.text.splitlines()
        assert lines[0] == "Line 1"
        assert lines[1] == "Line 2"
        assert lines[2] == "Embedded resource text"
        assert lines[3] == "[resource uri=file:///report.pdf mime=application/pdf bytes=20]"
        assert lines[4] == "[image mime=image/png bytes=16]"
        assert lines[5] == "[audio mime=audio/wav bytes=10]"
        assert json.loads(lines[6]) == {"type": "custom_widget", "value": 99}
        # 确认原始 base64 字符串未泄露到文本中
        assert img_b64 not in res.text
        assert blob_b64 not in res.text

        structured_res = await client.call_tool("structured_only")
        assert structured_res.structured_content == {"status": "ok", "items": [1, 2]}
        assert json.loads(structured_res.text) == {"status": "ok", "items": [1, 2]}

    # 在真实 _demo_mcp_server.py 上验证 isError=True 原样返回而不抛错，而未知工具 RPC 错误抛 MCPError
    async with MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="demo-err-check",
    ) as demo_client:
        err_res = await demo_client.call_tool("simulate_tool_error", {"message": "business failure"})
        assert err_res.is_error is True
        assert err_res.text == "business failure"

        with pytest.raises(MCPError) as rpc_err:
            await demo_client.call_tool("nonexistent_remote_tool")
        assert rpc_err.value.code == -32602
        assert rpc_err.value.server_name == "demo-err-check"


async def test_ac3_client_handshake_failure_cancel_rollback_and_lifecycle_guards() -> None:
    """AC3：验证握手失败/取消时自动调用 `aclose()` 回滚，以及未连接/已关闭/重复连接边界语义。"""
    # 1. initialize 报错时回滚关闭 transport
    def _fail_init(method: str, _params: dict[str, Any] | None, _timeout: float | None) -> dict[str, Any]:
        if method == "initialize":
            raise MCPError("init rejected", code=-32000)
        return {}

    t_init_fail = _RecordingTransport(request_handler=_fail_init)
    c_init_fail = MCPServerClient(t_init_fail, name="init-fail")
    with pytest.raises(MCPError, match="init rejected") as exc_init:
        await c_init_fail.connect()
    assert exc_init.value.server_name == "init-fail"
    assert t_init_fail.close_count == 1
    assert c_init_fail.is_connected is False

    # 2. notifications/initialized 发送失败时回滚关闭 transport
    def _fail_notify(method: str, _params: dict[str, Any] | None) -> None:
        if method == "notifications/initialized":
            raise MCPError("notify broken")

    t_notify_fail = _RecordingTransport(notify_handler=_fail_notify)
    c_notify_fail = MCPServerClient(t_notify_fail, name="notify-fail")
    with pytest.raises(MCPError, match="notify broken") as exc_notify:
        await c_notify_fail.connect()
    assert exc_notify.value.server_name == "notify-fail"
    assert t_notify_fail.close_count == 1
    assert c_notify_fail.is_connected is False

    # 3. connect() 过程被外部 Task 取消时，自动回滚关闭 transport 并传播 CancelledError
    async def _slow_init(method: str, _params: dict[str, Any] | None, _timeout: float | None) -> dict[str, Any]:
        if method == "initialize":
            await asyncio.sleep(5.0)
        return {}

    t_cancel = _RecordingTransport(request_handler=_slow_init)
    c_cancel = MCPServerClient(t_cancel, name="cancel-init")
    connect_task = asyncio.create_task(c_cancel.connect())
    await asyncio.sleep(0.05)
    connect_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await connect_task
    assert t_cancel.close_count == 1
    assert c_cancel.is_connected is False

    # 4. 未连接禁止调用、重复 connect 幂等、关闭后不可重连
    t_normal = _RecordingTransport()
    c_normal = MCPServerClient(t_normal, name="normal")
    with pytest.raises(MCPError, match="not connected"):
        await c_normal.list_tools()

    first_init = await c_normal.connect()
    second_init = await c_normal.connect()
    assert first_init == second_init
    init_requests = [e for e in t_normal.events if e[0] == "request" and e[1][0] == "initialize"]
    assert len(init_requests) == 1

    await c_normal.aclose()
    with pytest.raises(MCPError, match="already closed"):
        await c_normal.connect()


# =============================================================================
# 4. AC4：Adapter (`mcp_tools_to_specs`) 与 `MCPToolkit`
# =============================================================================


async def test_ac4_adapter_filters_prefixes_overrides_non_strict_schema_and_handler() -> None:
    """AC4：全面验证黑白名单、前缀、风险/幂等覆写、非严格 Schema 透传及 Handler 错误语义。"""
    params = StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)])
    async with MCPServerClient.from_stdio(params, name="demo-adapt") as client:
        # 1. 过滤冲突检查：同时传 tool_filter 与 allowlist/denylist 抛 UserError
        with pytest.raises(UserError, match="tool_filter"):
            await mcp_tools_to_specs(
                client,
                tool_filter=MCPToolFilter(),
                allowlist=["lookup_weather"],
            )

        # 2. 显式空 allowlist=[] 拒绝全部工具
        empty_specs = await mcp_tools_to_specs(client, allowlist=[])
        assert empty_specs == []

        # 3. denylist 优先于 allowlist；默认 risk / idempotency / strict_json_schema=False
        filtered_specs = await mcp_tools_to_specs(
            client,
            allowlist=["lookup_weather", "add_numbers", "simulate_tool_error"],
            denylist=["add_numbers"],
            name_prefix="demo__",
            risk_overrides={
                "lookup_weather": "read_only",  # 按原始名匹配（且优先级高于暴露名）
                "demo__lookup_weather": "destructive",
                "demo__simulate_tool_error": "destructive",  # 按前缀暴露名匹配
            },
            idempotency_overrides={
                "lookup_weather": "idempotent",
                "demo__simulate_tool_error": "idempotent_with_key",
            },
        )
        assert [s.name for s in filtered_specs] == [
            "demo__lookup_weather",
            "demo__simulate_tool_error",
        ]
        by_name = {s.name: s for s in filtered_specs}

        weather_spec = by_name["demo__lookup_weather"]
        assert weather_spec.risk == "read_only"
        assert weather_spec.idempotency == "idempotent"
        assert weather_spec.strict_json_schema is False

        # 验证默认 strict_json_schema=False 即使 include_strict=True 也不输出 "strict" 键，且保留开放 Schema
        openai_schema = to_openai_tool_schema(weather_spec, include_strict=True)
        assert "strict" not in openai_schema["function"]
        assert openai_schema["function"]["parameters"]["additionalProperties"] is True

        err_spec = by_name["demo__simulate_tool_error"]
        assert err_spec.risk == "destructive"
        assert err_spec.idempotency == "idempotent_with_key"

        # 默认未覆写的工具应保持保守默认值 exec_sandbox / non_idempotent
        default_specs = await mcp_tools_to_specs(client, allowlist=["add_numbers"])
        assert default_specs[0].risk == "exec_sandbox"
        assert default_specs[0].idempotency == "non_idempotent"
        assert default_specs[0].strict_json_schema is False

        # 4. 验证带前缀工具调用实际向远端发送原始工具名，且 _parse_error / isError 转为受控异常
        dummy_agent = Agent(name="A", instructions="i", model="m")
        dummy_ctx = TurnContext(
            snapshot=RunSnapshot(run_id="r1", root_agent="A", active_agent="A", messages=[]),
            agent=dummy_agent,
            config=RunConfig(tool_timeout_sec=10.0),
        )
        out = await weather_spec.handler({"city": "Tokyo", "unit": "celsius"}, dummy_ctx)
        assert out == "Weather in Tokyo: Sunny, 20.5°C"

        with pytest.raises(ModelBehaviorError, match="Malformed JSON"):
            await weather_spec.handler({"_parse_error": "{bad"}, dummy_ctx)

        with pytest.raises(MCPError, match="boom-err") as err_exc:
            await err_spec.handler({"message": "boom-err"}, dummy_ctx)
        assert err_exc.value.server_name == "demo-adapt"


async def test_ac4_toolkit_multi_server_merge_duplicate_rollback_and_fault_isolated_close() -> None:
    """AC4：验证 `MCPToolkit` 多 Server 合并、跨 Server 重名 Fail-Fast 原子回滚及关闭容错。"""
    # 1. 多 Server 正常合并（prefixes 优先于 prefix_by_client_name，filters 覆盖全局 allowlist）
    c1 = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="srv1",
    )
    c2 = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="srv2",
    )
    async with MCPToolkit(
        clients=[c1, c2],
        allowlist=["lookup_weather"],
        filters={"srv2": MCPToolFilter.from_iterables(allowlist=["add_numbers"])},
        prefixes={"srv1": "weather_"},
        prefix_by_client_name=True,
    ) as toolkit:
        names = [s.name for s in toolkit.tools]
        assert names == ["weather_lookup_weather", "srv2__add_numbers"]
        # 验证无状态 Agent 架构守则：Agent 仅持有纯 ToolSpec，不耦合连接对象
        agent = Agent(name="Stateless", instructions="test", model="m", tools=toolkit.tools)
        assert all(isinstance(t, ToolSpec) for t in agent.tools)
        assert not hasattr(agent, "mcp_clients")
        assert not hasattr(agent, "toolkit")

        # 验证 refresh_tools() 正常工作
        refreshed = await toolkit.refresh_tools()
        assert [s.name for s in refreshed] == names

    assert isinstance(c1.transport, StdioTransport) and c1.transport.returncode == 0
    assert isinstance(c2.transport, StdioTransport) and c2.transport.returncode == 0
    with pytest.raises(MCPError, match="closed MCPToolkit"):
        await toolkit.refresh_tools()

    # 2. 跨 Server 重名 Fail-Fast：立即抛出 UserError 并原子回滚关闭所有已连接子进程
    dup1 = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="dup1",
    )
    dup2 = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="dup2",
    )
    dup_toolkit = MCPToolkit(clients=[dup1, dup2], allowlist=["add_numbers"])
    with pytest.raises(UserError, match="Duplicate MCP tool name 'add_numbers'"):
        async with dup_toolkit:
            pytest.fail("Should have raised UserError on duplicate tool names")
    assert dup1.is_connected is False
    assert dup2.is_connected is False
    assert isinstance(dup1.transport, StdioTransport) and dup1.transport.returncode == 0
    assert isinstance(dup2.transport, StdioTransport) and dup2.transport.returncode == 0
    assert dup_toolkit.tools == []

    # 2.5 第二个客户端 connect() 失败时，已成功连接的第一个真实子进程也必须原子回滚关闭
    ok_first = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="ok-first",
    )
    bad_second = MCPServerClient.from_stdio(
        StdioServerParams(command="definitely_nonexistent_mcp_executable_rollback"),
        name="bad-second",
    )
    with pytest.raises(MCPError):
        async with MCPToolkit(clients=[ok_first, bad_second]):
            pytest.fail("Should have failed when second client fails to connect")
    assert ok_first.is_connected is False
    assert isinstance(ok_first.transport, StdioTransport) and ok_first.transport.returncode == 0

    # 3. 逆序关闭单点容错：其中一个客户端 aclose() 抛异常，其余客户端仍可靠关闭
    close_order: list[str] = []

    class _TrackedCloseTransport(_RecordingTransport):
        def __init__(self, label: str, *, fail_close: bool = False) -> None:
            super().__init__(
                close_error=RuntimeError(f"close fail {label}") if fail_close else None
            )
            self._label = label

        async def aclose(self) -> None:
            close_order.append(self._label)
            await super().aclose()

    t_first = _TrackedCloseTransport("first")
    t_second = _TrackedCloseTransport("second", fail_close=True)
    tk_fault = MCPToolkit(
        clients=[
            MCPServerClient(t_first, name="first"),
            MCPServerClient(t_second, name="second"),
        ]
    )
    async with tk_fault:
        pass
    assert close_order == ["second", "first"]
    assert t_first.close_count == 1
    assert t_second.close_count == 1


# =============================================================================
# 5. AC5：与 Step 2 Runner / Guardrails / Middleware / 超时 / 取消 / JsonlTracer 端到端联调
# =============================================================================


async def test_ac5_runner_concurrency_by_risk_non_strict_wire_schema_and_trace(
    tmp_path: Path,
) -> None:
    """AC5：验证 `read_only` MCP 工具真并发、`exec_sandbox` 串行、wire 无 `"strict"` 及完整 Trace。"""
    active_count = 0
    max_read_only_concurrency = 0
    max_exec_sandbox_concurrency = 0

    async def _timed_handler(
        method: str,
        params: dict[str, Any] | None,
        _timeout: float | None,
    ) -> dict[str, Any]:
        nonlocal active_count, max_read_only_concurrency, max_exec_sandbox_concurrency
        if method == "initialize":
            return {"protocolVersion": MCP_PROTOCOL_VERSION, "capabilities": {}, "serverInfo": {}}
        if method == "tools/list":
            return {
                "tools": [
                    {
                        "name": "ro_tool",
                        "description": "Read-only tool",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"id": {"type": "string"}},
                            "additionalProperties": True,
                        },
                    },
                    {
                        "name": "sandbox_tool",
                        "description": "Default exec_sandbox tool",
                        "inputSchema": {
                            "type": "object",
                            "properties": {"id": {"type": "string"}},
                        },
                    },
                ]
            }
        if method == "tools/call":
            tool_name = (params or {}).get("name")
            item_id = (params or {}).get("arguments", {}).get("id", "")
            active_count += 1
            if tool_name == "ro_tool":
                max_read_only_concurrency = max(max_read_only_concurrency, active_count)
            else:
                max_exec_sandbox_concurrency = max(max_exec_sandbox_concurrency, active_count)
            try:
                await asyncio.sleep(0.06)
                return {"content": [{"type": "text", "text": f"{tool_name}:{item_id}"}], "isError": False}
            finally:
                active_count -= 1
        return {}

    client = MCPServerClient(_RecordingTransport(request_handler=_timed_handler), name="conc")
    trace_path = tmp_path / "ac5_concurrency_trace.jsonl"
    tracer = JsonlTracer(log_path=trace_path)

    provider = _ScriptedProvider(
        [
            # Turn 1：同轮发起 2 个 read_only + 2 个 exec_sandbox MCP 工具调用
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="ro_1",
                    tool_name="ro_tool",
                    arguments_delta='{"id":"1"}',
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="ro_2",
                    tool_name="ro_tool",
                    arguments_delta='{"id":"2"}',
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=2,
                    tool_call_id="sb_1",
                    tool_name="sandbox_tool",
                    arguments_delta='{"id":"A"}',
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=3,
                    tool_call_id="sb_2",
                    tool_name="sandbox_tool",
                    arguments_delta='{"id":"B"}',
                ),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=80, completion_tokens=20)),
                ModelChunk(kind="done"),
            ],
            # Turn 2：汇总结果
            [
                ModelChunk(kind="text_delta", text="All 4 MCP calls done."),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=120, completion_tokens=10)),
                ModelChunk(kind="done"),
            ],
        ]
    )

    async with MCPToolkit(clients=[client], risk_overrides={"ro_tool": "read_only"}) as toolkit:
        agent = Agent(name="ConcAgent", instructions="test", model="offline", tools=toolkit.tools)
        # 显式开启 include_strict_tool_flag=True 验证 MCP 工具仍不下发 "strict"
        runner = Runner(provider, tracer=tracer, include_strict_tool_flag=True)
        snap = await runner.run(agent, "run concurrent and serial MCP tools")

    assert snap.status == "completed"
    assert max_read_only_concurrency == 2
    assert max_exec_sandbox_concurrency == 1

    # 验证模型请求体中的 MCP 工具 Schema 不含 "strict" 字段
    sent_tools = provider.calls[0]["tools"]
    assert len(sent_tools) == 2
    assert all("strict" not in t["function"] for t in sent_tools)

    # 验证工具回填严格保持模型原始调用顺序
    tool_msgs = [m for m in snap.messages if m.role == "tool"]
    assert [m.tool_call_id for m in tool_msgs] == ["ro_1", "ro_2", "sb_1", "sb_2"]
    assert [m.content for m in tool_msgs] == [
        "ro_tool:1",
        "ro_tool:2",
        "sandbox_tool:A",
        "sandbox_tool:B",
    ]

    # 验证 JsonlTracer 完整落盘 4 条 tool_call 事件
    lines = [json.loads(line) for line in trace_path.read_text(encoding="utf-8").splitlines()]
    tool_events = [ev for ev in lines if ev["event_type"] == "tool_call"]
    assert len(tool_events) == 4
    assert all(ev["latency_ms"] is not None for ev in tool_events)


async def test_ac5_runner_destructive_mcp_guardrail_pause_resume_and_output_redaction(
    tmp_path: Path,
) -> None:
    """AC5：真实 stdio MCP 工具接入 `RiskTieredToolGuardrail` 挂起恢复与 `ToolOutputGuardrail` 脱敏。"""

    @tool_output_guardrail(name="redact_city")
    def redact_city(
        _call: ToolCall,
        _spec: ToolSpec,
        output: str,
        _snap: RunSnapshot,
    ) -> GuardrailDecision:
        if "Shanghai" in output:
            return GuardrailDecision(
                tripwire=True,
                reason="sensitive city name redacted",
                metadata={"redacted_output": output.replace("Shanghai", "[REDACTED_CITY]")},
            )
        return GuardrailDecision(tripwire=False)

    provider = _ScriptedProvider(
        [
            # Turn 1：调用只读工具 lookup_weather + 破坏性工具 add_numbers（触发暂停审批）
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_ro",
                    tool_name="lookup_weather",
                    arguments_delta='{"city":"Shanghai","unit":"celsius"}',
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="call_destr",
                    tool_name="add_numbers",
                    arguments_delta='{"a":19,"b":23}',
                ),
                ModelChunk(kind="done"),
            ],
            # Turn 2（resume 后）：模型看到脱敏后的天气结果与批准执行后的求和结果
            [
                ModelChunk(kind="text_delta", text="Resumed and finished."),
                ModelChunk(kind="done"),
            ],
        ]
    )

    trace_path = tmp_path / "ac5_guardrail_trace.jsonl"
    tracer = JsonlTracer(log_path=trace_path)
    client = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="guardrail-demo",
    )

    async with MCPToolkit(
        clients=[client],
        allowlist=["lookup_weather", "add_numbers"],
        risk_overrides={
            "lookup_weather": "read_only",
            "add_numbers": "destructive",
        },
    ) as toolkit:
        agent = Agent(
            name="GuardedMCPAgent",
            instructions="Use MCP tools safely.",
            model="offline",
            tools=toolkit.tools,
            tool_guardrails=[RiskTieredToolGuardrail(pause_on_risk={"destructive"})],
            tool_output_guardrails=[redact_city],
        )
        runner = Runner(provider, tracer=tracer)

        # 第一阶段：只读工具放行并脱敏，破坏性工具命中护栏挂起 status="paused"
        paused_snap = await runner.run(agent, "Check Shanghai weather and run destructive add")
        assert paused_snap.status == "paused"
        assert len(paused_snap.pending_approvals) == 1
        pending = paused_snap.pending_approvals[0]
        assert pending.tool_name == "add_numbers"
        assert pending.kind == "approval"
        assert "destructive" in pending.reason

        # 确认只读工具已执行且其输出已被脱敏护栏替换
        ro_msgs = [m for m in paused_snap.messages if m.role == "tool" and m.tool_call_id == "call_ro"]
        assert len(ro_msgs) == 1
        assert "[REDACTED_CITY]" in (ro_msgs[0].content or "")
        assert "Shanghai" not in (ro_msgs[0].content or "")

        # 第二阶段：人工批准后恢复运行，真实执行 MCP 破坏性工具并完成对话
        final_snap = await runner.resume_from_snapshot(
            agent,
            paused_snap,
            resolutions=[
                ApprovalResolution(
                    execution_key=pending.execution_key,
                    decision="approve",
                )
            ],
        )
        assert final_snap.status == "completed"
        assert final_snap.pending_approvals == []
        destr_msgs = [
            m for m in final_snap.messages if m.role == "tool" and m.tool_call_id == "call_destr"
        ]
        assert len(destr_msgs) == 1
        assert destr_msgs[0].content == "42"

    # 验证 Trace 记录了护栏裁决与真实 MCP 工具调用
    event_types = [ev.event_type for ev in tracer.events]
    assert "tool_call" in event_types
    assert any("guardrail" in et for et in event_types)


async def test_ac5_runner_mcp_is_error_and_doom_loop_circuit_breaker(tmp_path: Path) -> None:
    """AC5：真实 MCP `isError=True` 转受控错误、记录 `tool_error` Trace 并触发 `DoomLoopMiddleware` 熔断。"""
    doom_mw = DoomLoopMiddleware()
    tracer = JsonlTracer(log_path=tmp_path / "ac5_doom_trace.jsonl")

    # 每次传入不同 message 参数，精准验证“连续报错”分支（而非“重复相同参数”分支）触发熔断
    provider = _ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id=f"err_{i}",
                    tool_name="simulate_tool_error",
                    arguments_delta=json.dumps({"message": f"failure-{i}"}),
                ),
                ModelChunk(kind="done"),
            ]
            for i in range(1, 4)
        ]
    )

    client = MCPServerClient.from_stdio(
        StdioServerParams(command=sys.executable, args=[str(DEMO_SERVER_PATH)]),
        name="err-demo",
    )
    async with MCPToolkit(clients=[client], allowlist=["simulate_tool_error"]) as toolkit:
        agent = Agent(name="DoomAgent", instructions="test", model="offline", tools=toolkit.tools)
        runner = Runner(provider, tracer=tracer, middlewares=[doom_mw])
        snap = await runner.run(
            agent,
            "keep failing",
            config=RunConfig(doom_loop_threshold=3),
        )

    assert snap.status == "failed"
    assert snap.termination_reason.startswith("doom_loop_detected:")
    assert doom_mw.active_run_count == 0

    # 前两次报错写入 tool_error Trace 与 Tool error 消息；第 3 次在 after_tool 立即触发 doom_loop_detected 熔断
    tool_errors = [ev for ev in tracer.events if ev.event_type == "tool_error"]
    assert len(tool_errors) == 2
    assert all(ev.data.get("tool") == "simulate_tool_error" for ev in tool_errors)
    assert all(ev.data.get("error_type") == "MCPError" for ev in tool_errors)
    err_msgs = [m for m in snap.messages if m.role == "tool"]
    assert len(err_msgs) == 2
    assert all((m.content or "").startswith("Tool error (simulate_tool_error):") for m in err_msgs)
    assert any(ev.event_type == "doom_loop_detected" for ev in tracer.events)


async def test_ac5_runner_mcp_timeout_recovery_and_cancellation(tmp_path: Path) -> None:
    """AC5：慢速 MCP 工具触发 `RunConfig.tool_timeout_sec` 转受控错误且不阻断后续调用，任务取消立即传播。"""
    params = StdioServerParams(
        command=sys.executable,
        args=["-u", "-c", _INLINE_STRICT_MULTIPLEX_SERVER_CODE],
    )
    client = MCPServerClient.from_stdio(params, name="slow-demo")
    tracer = JsonlTracer(log_path=tmp_path / "ac5_timeout_trace.jsonl")

    # Part A：Turn 1 超时转 ToolTimeoutError（Trace timed_out=True），Turn 2 同连接快速恢复成功
    provider_timeout = _ScriptedProvider(
        [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_slow",
                    tool_name="slow_echo",
                    arguments_delta='{"tag":"too-slow","delay_sec":2.0}',
                ),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="c_fast",
                    tool_name="slow_echo",
                    arguments_delta='{"tag":"recovered","delay_sec":0.01}',
                ),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(kind="text_delta", text="Recovered after MCP timeout."),
                ModelChunk(kind="done"),
            ],
        ]
    )

    async with MCPToolkit(clients=[client], allowlist=["slow_echo"]) as toolkit:
        agent = Agent(name="TimeoutAgent", instructions="test", model="offline", tools=toolkit.tools)
        runner = Runner(provider_timeout, tracer=tracer)
        snap = await runner.run(
            agent,
            "run slow then fast",
            config=RunConfig(tool_timeout_sec=0.15),
        )
        assert snap.status == "completed"

        # 确认 Turn 1 超时记录了 timed_out=True，且 Turn 2 成功收到远端输出
        timeout_events = [
            ev for ev in tracer.events if ev.event_type == "tool_error" and ev.data.get("timed_out") is True
        ]
        assert len(timeout_events) == 1
        assert timeout_events[0].data.get("error_type") == "ToolTimeoutError"

        fast_msg = next(m for m in snap.messages if m.role == "tool" and m.tool_call_id == "c_fast")
        assert (fast_msg.content or "").startswith("echo:recovered:")

        # Part B：工具执行期间外部 Task cancel 立即传播 asyncio.CancelledError 且不泄漏资源
        provider_cancel = _ScriptedProvider(
            [
                [
                    ModelChunk(
                        kind="tool_call_delta",
                        tool_call_index=0,
                        tool_call_id="c_cancel",
                        tool_name="slow_echo",
                        arguments_delta='{"tag":"cancel-target","delay_sec":5.0}',
                    ),
                    ModelChunk(kind="done"),
                ]
            ]
        )
        cancel_runner = Runner(provider_cancel)
        run_task = asyncio.create_task(
            cancel_runner.run(agent, "hang then cancel", config=RunConfig(tool_timeout_sec=10.0))
        )
        await asyncio.sleep(0.08)
        run_task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run_task

    assert isinstance(client.transport, StdioTransport)
    assert client.transport.returncode == 0


# =============================================================================
# 6. AC6：离线端到端示例零 ResourceWarning 验收
# =============================================================================


async def test_ac6_offline_example_runs_with_zero_resource_warning(tmp_path: Path) -> None:
    """AC6：在 `-W error::ResourceWarning` 下运行 `examples/03_mcp_client.py --offline` 必须退出码 0。"""
    env = {**os.environ, "PYTHONPATH": str(REPO_ROOT)}
    proc = await asyncio.create_subprocess_exec(
        sys.executable,
        "-W",
        "error::ResourceWarning",
        str(DEMO_CLIENT_PATH),
        "--offline",
        cwd=str(tmp_path),
        env=env,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
    )
    stdout_bytes, stderr_bytes = await asyncio.wait_for(proc.communicate(), timeout=20.0)
    stdout_text = stdout_bytes.decode("utf-8", errors="replace")
    stderr_text = stderr_bytes.decode("utf-8", errors="replace")

    assert proc.returncode == 0, f"Example failed (rc={proc.returncode}):\nSTDERR:\n{stderr_text}"
    assert "strict_json_schema=False" in stdout_text
    assert "Status       : completed (final_output)" in stdout_text
    assert "returncode=0" in stdout_text
    assert "is_started=False" in stdout_text
    assert "ResourceWarning" not in stderr_text
