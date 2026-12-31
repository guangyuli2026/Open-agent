"""MCP JSON-RPC 2.0 底层传输层实现（纯 asyncio `stdio` 与 `httpx` Streamable HTTP）。

架构位置与核心设计不变量：
  - 定义 `MCPTransport` 抽象基类，向下隔离进程管道与 HTTP/SSE 协议细节，向上为
    `MCPServerClient` 提供统一的 `start / request / notify / aclose` 契约。
  - `StdioTransport` 面向 Windows `ProactorEventLoop` 深度加固：默认 10 MiB 行缓冲、
    后台独立排空 `stderr` 防 4 KiB 匿名管道死锁、写锁 + 请求 ID 多路复用防并发串包、
    四步递进关闭确保 0 僵尸子进程与 0 句柄泄漏。
  - `StreamableHttpTransport` 兼容 `application/json` 与 `text/event-stream`（SSE）双响应，
    自动捕获/回传 `Mcp-Session-Id` 与 `MCP-Protocol-Version`，并严格隔离外部注入的
    `httpx.AsyncClient` 所有权。
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import os
from abc import ABC, abstractmethod
from collections import deque
from typing import Any

import httpx

from src.mcp.types import (
    DEFAULT_STDIO_ENV_ALLOWLIST,
    MCPError,
    StdioServerParams,
    StreamableHttpServerParams,
)


def _build_stdio_env(params: StdioServerParams) -> dict[str, str]:
    """按安全白名单构造 stdio 子进程环境变量，防止默认泄露宿主机密钥。"""
    if params.inherit_env:
        env = dict(os.environ)
    else:
        env = {
            key: value
            for key, value in os.environ.items()
            if key.upper() in DEFAULT_STDIO_ENV_ALLOWLIST
        }
    if params.env is not None:
        env.update(params.env)
    return env


def _is_matching_req_id(msg_id: object, req_id: int) -> bool:
    """严格比对 JSON-RPC 响应 `id`（排除 Python 中 `True == 1` 的布尔误匹配）。"""
    return not isinstance(msg_id, bool) and msg_id == req_id


def _extract_jsonrpc_result(
    msg: dict[str, Any],
    *,
    method: str,
    stderr_tail: tuple[str, ...] = (),
) -> dict[str, Any]:
    """校验单条 JSON-RPC 2.0 响应字典并提取 `result` 对象。

    Args:
        msg: 已解析的 JSON-RPC 响应字典。
        method: 发起请求的 RPC 方法名，用于拼接高可读性错误信息。
        stderr_tail: 可选子进程 stderr 尾部快照。

    Returns:
        JSON-RPC 响应中的 `result` 字典（`result` 为 `None` 时规整为空字典）。

    Raises:
        MCPError: 响应携带 `error` 对象、缺失 `result` 或 `result` 非 JSON 对象时抛出。
    """
    err = msg.get("error")
    if err is not None:
        if isinstance(err, dict):
            raw_code = err.get("code")
            code = raw_code if isinstance(raw_code, int) and not isinstance(raw_code, bool) else None
            err_msg = str(err.get("message") or "Unknown JSON-RPC error")
            data = err.get("data")
        else:
            code = None
            err_msg = str(err)
            data = None
        raise MCPError(
            f"MCP JSON-RPC error for '{method}': {err_msg}",
            code=code,
            data=data,
            stderr_tail=stderr_tail,
        )

    if "result" not in msg:
        raise MCPError(
            f"Invalid MCP JSON-RPC response for '{method}': missing 'result' and 'error'.",
            stderr_tail=stderr_tail,
        )
    result = msg["result"]
    if result is None:
        return {}
    if not isinstance(result, dict):
        raise MCPError(
            f"Invalid MCP JSON-RPC result for '{method}': expected object, got {type(result).__name__}.",
            stderr_tail=stderr_tail,
        )
    return dict(result)


def _find_matching_jsonrpc_response(parsed: Any, *, req_id: int) -> dict[str, Any] | None:
    """从单条 JSON-RPC 对象或批量列表中定位匹配 `req_id` 的响应字典（自动跳过通知与反向请求）。"""
    candidates: list[Any]
    if isinstance(parsed, dict):
        candidates = [parsed]
    elif isinstance(parsed, list):
        candidates = parsed
    else:
        return None

    for item in candidates:
        if (
            isinstance(item, dict)
            and "id" in item
            and "method" not in item
            and _is_matching_req_id(item.get("id"), req_id)
        ):
            return item
    return None


class MCPTransport(ABC):
    """MCP JSON-RPC 2.0 底层传输抽象（由 `StdioTransport` 与 `StreamableHttpTransport` 实现）。"""

    @property
    @abstractmethod
    def is_started(self) -> bool:
        """传输层当前是否处于可用状态。"""

    @abstractmethod
    async def start(self) -> None:
        """初始化并启动底层传输（如拉起子进程与读写任务，或就绪 HTTP 客户端）。"""

    @abstractmethod
    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        """发送 JSON-RPC 2.0 请求并等待匹配 `id` 的 `result` 字典；错误或超时抛出 `MCPError`。

        Args:
            method: JSON-RPC 方法名（如 `initialize`、`tools/list`、`tools/call`）。
            params: 可选 JSON-RPC `params` 字典。
            timeout_sec: 可选单次请求超时秒数；为 `None` 时使用传输层默认策略。

        Returns:
            远端返回的 `result` 字典。

        Raises:
            MCPError: 传输未启动、连接断开、超时或远端返回 JSON-RPC 错误时抛出。
        """

    @abstractmethod
    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        """发送无 `id` 的 JSON-RPC 2.0 通知（如 `notifications/initialized`）。

        Args:
            method: JSON-RPC 通知方法名。
            params: 可选通知参数字典。

        Raises:
            MCPError: 传输未启动或发送失败时抛出。
        """

    def set_protocol_version(self, version: str) -> None:
        """更新协商后的 MCP 协议版本（Streamable HTTP 用于后续请求头回传；stdio 默认为空操作）。

        Args:
            version: 协商生效的 MCP 协议版本号字符串。
        """
        del version

    @abstractmethod
    async def aclose(self) -> None:
        """幂等释放全部底层连接、子进程与后台 Task。"""


class StdioTransport(MCPTransport):
    """基于纯 `asyncio` 子进程 stdin/stdout 管道的 MCP JSON-RPC 传输实现。

    并发与 Windows 安全不变量：
      1. 使用 `asyncio.create_subprocess_exec(..., limit=limit_bytes)`，避免 shell 注入、孤儿孙进程与
         64 KiB `LimitOverrunError`。
      2. 启动后立即创建独立 `_stderr_task` 持续排空 `stderr`，根除 Windows 4 KiB 匿名管道死锁。
      3. 请求按单调递增 `id` 在写前注册 `_pending[id]`，写侧由 `_write_lock` 串行化，读侧由
         `_stdout_task` 按 `id` 多路分发，天然支持并发与乱序响应。
      4. `aclose()` 遵循「先关 stdin → 等待优雅退出 → terminate → kill + wait → 回收后台 Task」
         并在取消路径同步兜底 `kill()`，确保 0 僵尸进程与 0 `ResourceWarning`。
    """

    def __init__(self, params: StdioServerParams) -> None:
        """初始化 stdio 传输层实例（延迟至 `start()` 时才实际拉起子进程）。

        Args:
            params: 已校验的本地 stdio MCP Server 启动参数。
        """
        self._params = params
        self._proc: asyncio.subprocess.Process | None = None
        # 后台独立读任务：分别负责 stdout 多路分发与 stderr 持续排空防死锁
        self._stdout_task: asyncio.Task[None] | None = None
        self._stderr_task: asyncio.Task[None] | None = None
        # 写锁：串行化多协程并发写入 stdin，防止 JSON 帧交错损坏
        self._write_lock = asyncio.Lock()
        # 在途请求映射表：req_id -> (等待响应的 Future, RPC 方法名)
        self._pending: dict[int, tuple[asyncio.Future[dict[str, Any]], str]] = {}
        self._next_id = 0
        # 有界环形 stderr 诊断日志缓冲（stderr_buffer_lines == 0 时 maxlen=0 仅排空不占内存）
        self._stderr_buffer: deque[str] = deque(maxlen=params.stderr_buffer_lines)
        self._started = False
        self._closed = False

    @property
    def is_started(self) -> bool:
        """传输层是否已启动且子进程仍在运行。"""
        return (
            self._started
            and not self._closed
            and self._proc is not None
            and self._proc.returncode is None
        )

    @property
    def pid(self) -> int | None:
        """子进程 PID（未启动时为 `None`）。"""
        return self._proc.pid if self._proc is not None else None

    @property
    def returncode(self) -> int | None:
        """子进程退出码（运行中或未启动时为 `None`，退出后保持可读以便验证 0 僵尸）。"""
        return self._proc.returncode if self._proc is not None else None

    @property
    def stderr_tail(self) -> tuple[str, ...]:
        """环形缓存中保留的最近 N 行 stderr 文本（供故障诊断）。"""
        return tuple(self._stderr_buffer)

    async def start(self) -> None:
        """拉起子进程并立即启动后台 `stderr` 排空与 `stdout` 读分发任务。

        Raises:
            MCPError: 传输已关闭或子进程启动触发 `OSError` 时抛出。
        """
        if self._closed:
            raise MCPError("Cannot start a closed StdioTransport.")
        if self._started:
            return

        # 默认仅继承安全系统环境变量白名单，防止宿主机 API Key / DB 密钥泄露给子进程
        merged_env = _build_stdio_env(self._params)
        try:
            proc = await asyncio.create_subprocess_exec(
                self._params.command,
                *self._params.args,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=self._params.cwd,
                env=merged_env,
                limit=self._params.limit_bytes,
            )
        except OSError as exc:
            raise MCPError(
                f"Failed to launch MCP stdio server '{self._params.command}': {exc}"
            ) from exc

        if proc.stdin is None or proc.stdout is None or proc.stderr is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
            await proc.wait()
            raise MCPError("MCP stdio subprocess failed to attach stdin/stdout/stderr pipes.")

        self._proc = proc
        self._started = True
        self._stderr_task = asyncio.create_task(
            self._drain_stderr(),
            name=f"mcp-stdio-stderr-{proc.pid}",
        )
        self._stdout_task = asyncio.create_task(
            self._stdout_reader_loop(),
            name=f"mcp-stdio-stdout-{proc.pid}",
        )

    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        """发送 JSON-RPC 2.0 请求并按 `id` 等待对应响应（支持并发乱序回包与取消传播）。

        Args:
            method: RPC 方法名。
            params: 可选请求参数字典。
            timeout_sec: 可选超时秒数。

        Returns:
            匹配 `id` 的远端 `result` 字典。

        Raises:
            MCPError: 传输未启动、子进程提前退出、响应超时或远端返回错误时抛出。
        """
        await self._ensure_active_for_io()

        self._next_id += 1
        req_id = self._next_id
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params

        # 发包前先注册 Future，彻底消除高速本地子进程在写入完成前即回包导致的竞态丢失
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self._pending[req_id] = (fut, method)
        completed_normally = False
        try:
            await self._write_message(payload)
            if timeout_sec is not None:
                try:
                    result = await asyncio.wait_for(fut, timeout=timeout_sec)
                except TimeoutError as exc:
                    raise MCPError(
                        f"MCP stdio request '{method}' (id={req_id}) timed out after {timeout_sec}s.",
                        stderr_tail=self.stderr_tail,
                    ) from exc
            else:
                result = await fut
            completed_normally = True
            return result
        finally:
            self._pending.pop(req_id, None)
            # 若因超时/取消退出且 fut 已被读循环写入异常，消费其异常避免 Python 报未检索警告
            if not completed_normally and fut.done() and not fut.cancelled():
                _ = fut.exception()

    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        """向子进程 `stdin` 发送无 `id` 的 JSON-RPC 2.0 通知帧。

        Args:
            method: 通知方法名。
            params: 可选通知参数字典。

        Raises:
            MCPError: 传输未就绪或写入管道失败时抛出。
        """
        await self._ensure_active_for_io()
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params
        await self._write_message(payload)

    async def aclose(self) -> None:
        """幂等关闭子进程管道、递进终止进程并回收全部后台读写 Task。"""
        if self._closed:
            return
        self._closed = True
        self._started = False
        self._fail_all_pending(
            MCPError("MCP stdio transport closed.", stderr_tail=self.stderr_tail)
        )

        proc = self._proc
        tasks = [t for t in (self._stdout_task, self._stderr_task) if t is not None]
        try:
            if proc is not None:
                # 1. 先关 stdin 发出 EOF，让标准 MCP Server 有机会自行刷盘并优雅退出
                if proc.stdin is not None:
                    with contextlib.suppress(OSError):
                        proc.stdin.close()
                    # Windows ProactorEventLoop 在对端已先关闭管道时 wait_closed 可能抛 BrokenPipe/ConnectionReset
                    with contextlib.suppress(OSError):
                        await proc.stdin.wait_closed()

                # 2. 等待子进程优雅退出；超时则依次升级 terminate() -> kill()
                if proc.returncode is None:
                    try:
                        await asyncio.wait_for(
                            proc.wait(),
                            timeout=self._params.close_timeout_sec,
                        )
                    except TimeoutError:
                        with contextlib.suppress(ProcessLookupError, OSError):
                            proc.terminate()
                        try:
                            await asyncio.wait_for(
                                proc.wait(),
                                timeout=min(2.0, self._params.close_timeout_sec),
                            )
                        except TimeoutError:
                            with contextlib.suppress(ProcessLookupError, OSError):
                                proc.kill()
                            await proc.wait()
        finally:
            # 3. 取消兜底：即便 aclose() 期间收到 CancelledError，也同步 kill 防止残留孤儿进程
            if proc is not None and proc.returncode is None:
                with contextlib.suppress(ProcessLookupError, OSError):
                    proc.kill()

            # 4. 回收后台 stdout/stderr 任务，防止 Windows 事件循环退出时报 ResourceWarning
            pending_tasks = [t for t in tasks if not t.done()]
            if pending_tasks and (proc is None or proc.returncode is not None):
                _, remaining = await asyncio.wait(pending_tasks, timeout=0.2)
                pending_tasks = list(remaining)
            for task in pending_tasks:
                task.cancel()
            if tasks:
                await asyncio.gather(*tasks, return_exceptions=True)

            # 若前面是取消路径触发的同步 kill，最后补一次短等待确保 OS 进程句柄完成回收
            if proc is not None and proc.returncode is None:
                with contextlib.suppress(OSError, TimeoutError):
                    await asyncio.wait_for(proc.wait(), timeout=1.0)

            self._stdout_task = None
            self._stderr_task = None

    async def _ensure_active_for_io(self) -> None:
        """校验子进程与 stdout 读循环仍存活，否则等待 stderr 排空后快速抛 `MCPError`。"""
        if not self._started or self._closed or self._proc is None:
            raise MCPError(
                "MCP stdio transport is not started.",
                stderr_tail=self.stderr_tail,
            )
        if self._proc.returncode is not None or (
            self._stdout_task is not None and self._stdout_task.done()
        ):
            await self._wait_stderr_briefly()
            raise MCPError(
                f"MCP stdio subprocess is not running (returncode={self._proc.returncode}).",
                stderr_tail=self.stderr_tail,
            )

    async def _wait_stderr_briefly(self, timeout: float = 0.1) -> None:
        """在子进程异常退出路径短暂等待 `_stderr_task` 落盘尾部日志，避免错误缺失 stderr 上下文。"""
        if self._stderr_task is not None and not self._stderr_task.done():
            await asyncio.wait({self._stderr_task}, timeout=timeout)

    async def _write_message(self, payload: dict[str, Any]) -> None:
        """在写锁保护下将单行紧凑 JSON-RPC 帧写入 `stdin` 并刷新管道。"""
        proc = self._proc
        if proc is None or proc.stdin is None or self._closed:
            raise MCPError("MCP stdio transport is closed.", stderr_tail=self.stderr_tail)

        encoded = (
            json.dumps(payload, ensure_ascii=False, separators=(",", ":")) + "\n"
        ).encode(self._params.encoding)

        try:
            async with self._write_lock:
                if self._closed or proc.stdin.is_closing():
                    raise MCPError(
                        "MCP stdio stdin pipe is closing.",
                        stderr_tail=self.stderr_tail,
                    )
                proc.stdin.write(encoded)
                await proc.stdin.drain()
        except OSError as exc:
            await self._wait_stderr_briefly()
            raise MCPError(
                f"Failed to write MCP stdio message: {exc}",
                stderr_tail=self.stderr_tail,
            ) from exc

    def _fail_all_pending(self, error: MCPError) -> None:
        """以同一受控 `MCPError` 统一终止全部在途请求 Future 并清空映射表。"""
        pending_items = list(self._pending.values())
        self._pending.clear()
        for fut, _ in pending_items:
            if not fut.done():
                fut.set_exception(error)

    async def _drain_stderr(self) -> None:
        """后台持续读取并丢弃/缓存子进程 `stderr`，彻底杜绝 Windows 管道写满引发死锁。"""
        assert self._proc is not None and self._proc.stderr is not None
        stderr = self._proc.stderr
        keep_lines = self._params.stderr_buffer_lines > 0
        try:
            while True:
                try:
                    raw_line = await stderr.readline()
                except ValueError:
                    # 极端情况：单行 stderr 超过 limit_bytes，按块排空以保持管道畅通
                    chunk = await stderr.read(65536)
                    if not chunk:
                        break
                    continue
                if not raw_line:
                    break
                if keep_lines:
                    text = raw_line.decode(self._params.encoding, errors="replace").rstrip("\r\n")
                    self._stderr_buffer.append(text)
        except OSError:
            return

    async def _stdout_reader_loop(self) -> None:
        """后台持续读取子进程 `stdout`，按 JSON-RPC `id` 多路分发响应并响应服务端 `ping`。"""
        assert self._proc is not None and self._proc.stdout is not None
        stdout = self._proc.stdout
        while True:
            try:
                raw_line = await stdout.readline()
            except ValueError as exc:
                # StreamReader.readline() 将 LimitOverrunError 包装为 ValueError，帧超限不可恢复
                await self._wait_stderr_briefly()
                self._fail_all_pending(
                    MCPError(
                        f"MCP stdio response frame exceeded limit ({self._params.limit_bytes} bytes): {exc}",
                        stderr_tail=self.stderr_tail,
                    )
                )
                return
            except OSError as exc:
                await self._wait_stderr_briefly()
                self._fail_all_pending(
                    MCPError(
                        f"MCP stdio stdout read failed: {exc}",
                        stderr_tail=self.stderr_tail,
                    )
                )
                return

            if not raw_line:
                # 进程崩溃时 stderr 管道可能略晚于 stdout EOF 排空，若有在途请求则短等确保日志完整
                if self._pending:
                    await self._wait_stderr_briefly()
                self._fail_all_pending(
                    MCPError(
                        "MCP stdio subprocess closed stdout unexpectedly.",
                        stderr_tail=self.stderr_tail,
                    )
                )
                return

            line = raw_line.decode(self._params.encoding, errors="replace").strip()
            if not line:
                continue

            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                # 容忍第三方 MCP Server 误输出到 stdout 的非 JSON 启动日志
                continue

            if not isinstance(msg, dict):
                continue

            await self._dispatch_stdout_message(msg)

    async def _dispatch_stdout_message(self, msg: dict[str, Any]) -> None:
        """分派单条从 `stdout` 解析出的 JSON-RPC 字典（响应、反向请求或通知）。"""
        has_id = "id" in msg
        has_method = "method" in msg

        if has_id and not has_method:
            raw_id = msg.get("id")
            if not isinstance(raw_id, int) or isinstance(raw_id, bool):
                return
            entry = self._pending.pop(raw_id, None)
            if entry is None:
                return
            fut, method = entry
            if fut.done():
                return
            try:
                result = _extract_jsonrpc_result(
                    msg,
                    method=method,
                    stderr_tail=self.stderr_tail,
                )
            except MCPError as exc:
                fut.set_exception(exc)
            else:
                fut.set_result(result)
            return

        if has_id and has_method:
            # 服务端反向请求：仅自动应答 ping，其余未实现能力按规范返回 -32601
            method_name = msg.get("method")
            msg_id = msg.get("id")
            if method_name == "ping":
                reply: dict[str, Any] = {"jsonrpc": "2.0", "id": msg_id, "result": {}}
            else:
                reply = {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {
                        "code": -32601,
                        "message": f"Method not found: {method_name}",
                    },
                }
            with contextlib.suppress(MCPError):
                await self._write_message(reply)
            return

        # 无 id 的服务端通知（如 notifications/progress、notifications/message）：静默忽略


class StreamableHttpTransport(MCPTransport):
    """基于 `httpx.AsyncClient` 的 MCP Streamable HTTP（POST JSON / SSE）传输实现。

    核心协议与资源边界：
      1. 统一 `POST` 发送 JSON-RPC 请求与通知，自动携带 `Accept: application/json, text/event-stream`、
         `MCP-Protocol-Version` 与已捕获的 `Mcp-Session-Id`。
      2. 同时支持 `application/json`（单对象或批量数组）与 `text/event-stream`（多行 `data:` 拼接、
         跳过通知与非目标 `id`、EOF 刷新）两种响应体。
      3. 严格区分外部注入与内部自建 `httpx.AsyncClient` 所有权：`aclose()` 仅关闭自建客户端，
         绝不误关调用方共享连接池（含 `httpx.MockTransport` 测试客户端）。
    """

    def __init__(
        self,
        params: StreamableHttpServerParams,
        *,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        """初始化 Streamable HTTP 传输层实例。

        Args:
            params: 远程端点 URL、附加请求头与超时配置。
            client: 可选外部共享 `httpx.AsyncClient`；为 `None` 时在 `start()` 中按需创建。
        """
        self._params = params
        # 所有权隔离：仅内部自建客户端在 aclose() 中关闭，与 OpenAICompatibleProvider 保持一致
        self._owns_client = client is None
        self._client: httpx.AsyncClient | None = client
        self._session_id: str | None = None
        self._protocol_version: str | None = None
        self._next_id = 0
        self._started = False
        self._closed = False

    @property
    def is_started(self) -> bool:
        """传输层是否已启动且底层 `httpx.AsyncClient` 未关闭。"""
        return (
            self._started
            and not self._closed
            and self._client is not None
            and not self._client.is_closed
        )

    @property
    def session_id(self) -> str | None:
        """最近一次从 HTTP 响应头捕获的 `Mcp-Session-Id`。"""
        return self._session_id

    @property
    def protocol_version(self) -> str | None:
        """当前生效并在请求头回传的 `MCP-Protocol-Version`。"""
        return self._protocol_version

    def set_protocol_version(self, version: str) -> None:
        """设置后续 HTTP 请求回传的 `MCP-Protocol-Version` 头值。

        Args:
            version: 协商后的 MCP 协议版本字符串。
        """
        self._protocol_version = version

    async def start(self) -> None:
        """准备底层 `httpx.AsyncClient`（未注入外部客户端时按配置惰性创建）。

        Raises:
            MCPError: 传输层已关闭时抛出。
        """
        if self._closed:
            raise MCPError("Cannot start a closed StreamableHttpTransport.")
        if self._started:
            return
        if self._client is None:
            self._client = httpx.AsyncClient(
                timeout=httpx.Timeout(
                    self._params.timeout_sec,
                    connect=self._params.connect_timeout_sec,
                )
            )
        self._started = True

    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]:
        """以 `POST` 发送 JSON-RPC 2.0 请求，并按响应 `Content-Type` 解码 JSON 或 SSE 流。

        Args:
            method: JSON-RPC 方法名。
            params: 可选请求参数字典。
            timeout_sec: 可选单次请求超时秒数。

        Returns:
            匹配当前请求 `id` 的远端 `result` 字典。

        Raises:
            MCPError: 传输未启动、HTTP 非 200/201、不支持的媒体类型、SSE 提前 EOF、
                超时或远端返回 JSON-RPC 错误时抛出。
        """
        client = self._require_client()
        self._next_id += 1
        req_id = self._next_id
        payload: dict[str, Any] = {"jsonrpc": "2.0", "id": req_id, "method": method}
        if params is not None:
            payload["params"] = params

        headers = self._build_headers(include_content_headers=True)
        effective_timeout = self._build_timeout(timeout_sec)

        try:
            # 使用 stream() 上下文，保证外部触发 CancelledError 时立即关闭底层 HTTP 流
            async with client.stream(
                "POST",
                self._params.url,
                headers=headers,
                json=payload,
                timeout=effective_timeout,
            ) as resp:
                self._capture_session_id(resp.headers)
                if resp.status_code not in (200, 201):
                    raw_err = await resp.aread()
                    body = raw_err.decode("utf-8", errors="replace")
                    raise MCPError(
                        f"MCP HTTP {resp.status_code} for '{method}': {body[:400]}",
                        code=resp.status_code,
                    )

                media_type = resp.headers.get("content-type", "").split(";", 1)[0].strip().lower()
                if media_type == "application/json" or media_type.endswith("+json"):
                    raw_body = await resp.aread()
                    return self._parse_json_response(raw_body, req_id=req_id, method=method)
                if media_type == "text/event-stream":
                    return await self._parse_sse_response(resp, req_id=req_id, method=method)

                raise MCPError(
                    f"Unsupported MCP HTTP Content-Type '{media_type or 'missing'}' for '{method}'.",
                    code=resp.status_code,
                )
        except httpx.TimeoutException as exc:
            raise MCPError(
                f"MCP HTTP request '{method}' (id={req_id}) timed out: {exc}"
            ) from exc
        except httpx.HTTPError as exc:
            raise MCPError(f"MCP HTTP transport error for '{method}': {exc}") from exc

    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        """以 `POST` 发送无 `id` 的 JSON-RPC 2.0 通知（兼容 HTTP `200`/`202`/`204`）。

        Args:
            method: 通知方法名。
            params: 可选通知参数字典。

        Raises:
            MCPError: 传输未启动、HTTP 返回非 2xx 或底层网络异常时抛出。
        """
        client = self._require_client()
        payload: dict[str, Any] = {"jsonrpc": "2.0", "method": method}
        if params is not None:
            payload["params"] = params

        headers = self._build_headers(include_content_headers=True)
        try:
            resp = await client.post(
                self._params.url,
                headers=headers,
                json=payload,
                timeout=self._build_timeout(None),
            )
        except httpx.TimeoutException as exc:
            raise MCPError(f"MCP HTTP notification '{method}' timed out: {exc}") from exc
        except httpx.HTTPError as exc:
            raise MCPError(f"MCP HTTP notification '{method}' failed: {exc}") from exc

        self._capture_session_id(resp.headers)
        if not (200 <= resp.status_code < 300):
            raise MCPError(
                f"MCP HTTP {resp.status_code} for notification '{method}': {resp.text[:400]}",
                code=resp.status_code,
            )

    async def aclose(self) -> None:
        """幂等结束远程会话（尽力发送 `HTTP DELETE`）并按所有权释放内部 `httpx.AsyncClient`。"""
        if self._closed:
            return
        self._closed = True
        self._started = False

        client = self._client
        try:
            if (
                self._params.terminate_on_close
                and self._session_id
                and client is not None
                and not client.is_closed
            ):
                headers = self._build_headers(include_content_headers=False)
                delete_timeout = min(5.0, self._params.timeout_sec)
                with contextlib.suppress(httpx.HTTPError):
                    await client.delete(
                        self._params.url,
                        headers=headers,
                        timeout=delete_timeout,
                    )
        finally:
            if self._owns_client and client is not None and not client.is_closed:
                await client.aclose()

    def _require_client(self) -> httpx.AsyncClient:
        """返回可用的 `httpx.AsyncClient` 实例，否则抛出 `MCPError`。"""
        if not self.is_started or self._client is None:
            raise MCPError("MCP Streamable HTTP transport is not started.")
        return self._client

    def _build_headers(self, *, include_content_headers: bool) -> dict[str, str]:
        """组装 Streamable HTTP 请求头（附加认证头、媒体协商头、版本与会话头）。"""
        headers = dict(self._params.headers)
        if include_content_headers:
            headers["Content-Type"] = "application/json"
            headers["Accept"] = "application/json, text/event-stream"
        if self._protocol_version:
            headers["MCP-Protocol-Version"] = self._protocol_version
        if self._session_id:
            headers["Mcp-Session-Id"] = self._session_id
        return headers

    def _build_timeout(self, timeout_sec: float | None) -> httpx.Timeout:
        """根据调用覆盖值与默认配置构造 `httpx.Timeout`（确保 connect 超时不大于总超时）。"""
        total = timeout_sec if timeout_sec is not None else self._params.timeout_sec
        connect = min(total, self._params.connect_timeout_sec)
        return httpx.Timeout(total, connect=connect)

    def _capture_session_id(self, headers: httpx.Headers) -> None:
        """大小写不敏感提取并更新 `Mcp-Session-Id` 会话标识。"""
        sid = headers.get("mcp-session-id")
        if sid is not None and sid.strip():
            self._session_id = sid.strip()

    @staticmethod
    def _parse_json_response(
        raw_body: bytes,
        *,
        req_id: int,
        method: str,
    ) -> dict[str, Any]:
        """解析 `application/json` 响应体（支持单响应字典与 JSON-RPC 批量列表）。"""
        try:
            parsed = json.loads(raw_body.decode("utf-8", errors="replace"))
        except json.JSONDecodeError as exc:
            raise MCPError(
                f"Invalid JSON in MCP HTTP response for '{method}': {exc}"
            ) from exc

        matched = _find_matching_jsonrpc_response(parsed, req_id=req_id)
        if matched is None:
            raise MCPError(
                f"MCP HTTP JSON response for '{method}' did not contain matching id={req_id}."
            )
        return _extract_jsonrpc_result(matched, method=method)

    @staticmethod
    async def _parse_sse_response(
        resp: httpx.Response,
        *,
        req_id: int,
        method: str,
    ) -> dict[str, Any]:
        """按标准 SSE 帧格式增量解析 `text/event-stream` 响应，命中目标 `req_id` 即刻返回。"""
        # 当前 SSE 事件缓冲的多条 data: 行；遇空行或 EOF 时以 '\n' 拼接并派发
        data_lines: list[str] = []

        def _flush_event() -> dict[str, Any] | None:
            if not data_lines:
                return None
            payload_text = "\n".join(data_lines)
            data_lines.clear()
            if not payload_text.strip():
                return None
            try:
                parsed = json.loads(payload_text)
            except json.JSONDecodeError as exc:
                raise MCPError(
                    f"Invalid JSON in MCP SSE event for '{method}': {exc}"
                ) from exc
            matched = _find_matching_jsonrpc_response(parsed, req_id=req_id)
            if matched is None:
                return None
            return _extract_jsonrpc_result(matched, method=method)

        async for raw_line in resp.aiter_lines():
            line = raw_line.rstrip("\r")
            if line == "":
                result = _flush_event()
                if result is not None:
                    return result
                continue
            if line.startswith(":"):
                # SSE 注释/保活行，按规范忽略
                continue
            if line.startswith("data:"):
                value = line[5:]
                if value.startswith(" "):
                    value = value[1:]
                data_lines.append(value)

        # 流在未补尾部空行时直接 EOF，仍需刷新最后一组未派发的 data 缓冲
        result = _flush_event()
        if result is not None:
            return result

        raise MCPError(
            f"MCP SSE stream ended without response for id={req_id} ('{method}')."
        )
