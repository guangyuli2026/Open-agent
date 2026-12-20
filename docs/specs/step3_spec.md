# Step 3 规格书：精简纯 asyncio MCP 协议客户端集成

- **状态**：待开发实现（基于已生效的 [ADR-001](../adr/ADR-001-contract-extensions.md)、[Step 1 规格书](./step1_spec.md) 与 [Step 2 规格书](./step2_spec.md)）
- **日期**：2026-12-19
- **适用范围**：
  - `src/mcp/__init__.py`、`src/mcp/types.py`、`src/mcp/transport.py`、`src/mcp/client.py`、`src/mcp/adapter.py`（全部新增）
  - `examples/_demo_mcp_server.py`、`examples/03_mcp_client.py`（新增）及离线单测 `tests/`

---

## 1. 核心目标与非目标

### 1.1 核心目标
1. **零外部 MCP SDK 依赖的纯 `asyncio` 协议客户端（`src/mcp/`）**：仅使用 Python 3.12 标准库 `asyncio` + 项目既有依赖 `httpx`，实现标准 MCP（Model Context Protocol，JSON-RPC 2.0）的 `stdio` 与 `Streamable HTTP` 双传输层，彻底规避重型 SDK 的版本碎片化与隐蔽事件循环冲突。
2. **Windows `ProactorEventLoop` 一等公民级可靠性**：
   - 突破 `asyncio.create_subprocess_exec` 默认 64 KiB `StreamReader` 缓冲上限（默认提升至 `10 MiB`），避免大工具响应触发 `LimitOverrunError`；
   - 后台独立 Task 持续排空子进程 `stderr` 并写入有界环形缓存，根除 Windows 匿名管道（~4 KiB）写满导致的父子进程双向死锁；
   - 关闭阶段执行「先关 `stdin` → 等待优雅退出 → 超时 `terminate()` → 再超时 `kill()` + `wait()` + 回收读写 Task」四步清理，确保 **0 僵尸子进程、0 句柄泄漏、0 `ResourceWarning`**。
3. **标准 Streamable HTTP 传输实现**：统一 `POST` 发送 JSON-RPC 2.0 请求与通知，同时兼容 `application/json` 与 `text/event-stream`（SSE）响应，自动捕获并回传 `Mcp-Session-Id` 与 `MCP-Protocol-Version` 头，支持注入自定义 `httpx.AsyncClient`（配合 `httpx.MockTransport` 实现 100% 离线测试）。
4. **无侵入工具适配与无状态 `Agent` 架构守则**：将远端 MCP 工具转换为标准 `ToolSpec`（默认 `strict_json_schema=False`、`risk="exec_sandbox"`、`idempotency="non_idempotent"`），天然融入 `Runner` 的四层 Guardrails、Middleware、单工具超时与 `JsonlTracer` 管线；保持 `Agent` 无状态，通过 `async with MCPToolkit(clients=[...])` 统一管理多 Server 连接生命周期与工具集合并。
5. **零外网离线端到端闭环**：提供极简纯标准库 stdio MCP Server（`examples/_demo_mcp_server.py`）与支持 `--offline` 的演示脚本（`examples/03_mcp_client.py`），在 Windows/Linux/macOS 上均可离线拉起真实子进程跑通完整 Agent 工具调用链路。

### 1.2 非目标（严控复杂度）
- **零修改核心契约与执行引擎**：Step 3 **禁止修改** `src/core/` 与 `src/providers/` 下任何文件（`Agent` 不持有活跃 MCP 连接，`ToolSpec.strict_json_schema` 与 `Runner` 工具治理已原生完备）。
- **不引入外部 `mcp` / `anyio` SDK 依赖**：`pyproject.toml` 零新增第三方依赖。
- **不实现 MCP Server SDK / Resources / Prompts / Sampling / Roots 双向协商**：Step 3 聚焦 Agent 运行时核心工具链路（`initialize`、`notifications/initialized`、`ping`、`tools/list`、`tools/call`）；对服务端主动发来的 `notifications/*` 静默忽略，对服务端主动发起的 `ping` 自动回复 `{}`，其余反向请求返回 JSON-RPC `-32601`。
- **不实现旧版独立 SSE（HTTP+SSE 2024-11-05 双端点）或 OAuth 2.1 令牌刷新流**：远程端点统一采用 MCP Streamable HTTP（`2025-03-26`），认证凭据由调用方通过 `StreamableHttpServerParams.headers` 注入。
- **不做自动重连状态机**：连接异常通过结构化 `MCPError` 显式暴露给上层策略（如 `Runner` 回告模型自愈或调用方重建 `MCPServerClient`），避免在未知副作用下静默重放非幂等工具。

---

## 2. 模块清单与改动边界

| 文件路径 | 变更类型 | 核心职责 |
| :--- | :--- | :--- |
| `src/mcp/types.py` | **新增** | 协议常量、`MCPError`、`StdioServerParams`、`StreamableHttpServerParams`、`MCPToolDefinition`、`MCPCallResult`、`MCPToolFilter` |
| `src/mcp/transport.py` | **新增** | `MCPTransport` 抽象基类、`StdioTransport`（Windows 防死锁与大包规约）、`StreamableHttpTransport`（JSON/SSE + Session/Version 头） |
| `src/mcp/client.py` | **新增** | `MCPServerClient`（`async with` 生命周期、`initialize` + `notifications/initialized` 握手、`tools/list` 分页与缓存、`tools/call` 多块解析与 `isError`） |
| `src/mcp/adapter.py` | **新增** | `mcp_tools_to_specs`（`ToolSpec` 转换、过滤、风险/幂等覆写、默认非严格 Schema）、`MCPToolkit`（多客户端合并与生命周期托管） |
| `src/mcp/__init__.py` | **新增** | 统一导出 `src/mcp` 公开类型、传输层、客户端与适配器符号 |
| `examples/_demo_mcp_server.py` | **新增** | 纯标准库 stdio MCP Server（UTF-8 二进制帧、支持分页参数、大包响应、stderr 日志与 `isError` 工具，供演示与离线测试共用） |
| `examples/03_mcp_client.py` | **新增** | 支持 `--offline` 的端到端演示脚本（拉起 `_demo_mcp_server.py`，通过 `MCPToolkit` + `Agent` + `Runner` 完成调用） |
| `tests/` | **新增测试** | 离线单元测试与子进程集成测试，严格覆盖 AC1–AC6 |

> 全部新增代码须遵循 `from __future__ import annotations`，通过 `mypy src`（strict）与 `ruff check src tests examples`，并保持高信噪比中文注释（仅说明模块职责、协议不变量与 Windows 并发/资源边界）。

---

## 3. 精确模块设计与类型契约

### 3.1 `src/mcp/types.py`

#### 3.1.1 常量与异常

```python
from __future__ import annotations

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from src.core.exceptions import AgentRuntimeError

MCP_PROTOCOL_VERSION: str = "2025-03-26"
DEFAULT_STDIO_LIMIT_BYTES: int = 10 * 1024 * 1024  # 10 MiB，规避 asyncio 默认 64 KiB LimitOverrunError
DEFAULT_STDERR_BUFFER_LINES: int = 100
DEFAULT_REQUEST_TIMEOUT_SEC: float = 30.0
DEFAULT_CLOSE_TIMEOUT_SEC: float = 5.0


class MCPError(AgentRuntimeError):
    """MCP 传输故障、握手失败、请求超时或远端 JSON-RPC / 工具执行错误。"""

    def __init__(
        self,
        message: str,
        *,
        code: int | None = None,
        data: Any = None,
        server_name: str | None = None,
        stderr_tail: tuple[str, ...] = (),
    ) -> None:
        self.code = code
        self.data = data
        self.server_name = server_name
        self.stderr_tail = tuple(stderr_tail)
        # 若携带 stderr 尾部日志，附带最近最多 5 行摘要以便排障
        full_message = message
        if self.stderr_tail:
            tail_preview = " | ".join(self.stderr_tail[-5:])
            full_message = f"{message} [stderr_tail: {tail_preview}]"
        super().__init__(full_message)
```

> 继承 `src.core.exceptions.AgentRuntimeError` 使其自动归入运行时统一受控异常体系，无需改动 `src/core/exceptions.py`。

#### 3.1.2 连接参数与数据模型

```python
@dataclass(frozen=True)
class StdioServerParams:
    """本地 stdio MCP Server 启动参数。"""

    command: str
    args: Sequence[str] = ()
    env: Mapping[str, str] | None = None  # 非 None 时合并到当前 os.environ 副本（保留 Windows PATH/SYSTEMROOT）
    cwd: str | None = None
    encoding: str = "utf-8"
    limit_bytes: int = DEFAULT_STDIO_LIMIT_BYTES
    stderr_buffer_lines: int = DEFAULT_STDERR_BUFFER_LINES
    close_timeout_sec: float = DEFAULT_CLOSE_TIMEOUT_SEC

    def __post_init__(self) -> None:
        if not self.command or not self.command.strip():
            raise ValueError("StdioServerParams.command must be a non-empty string.")
        if self.limit_bytes <= 0:
            raise ValueError("StdioServerParams.limit_bytes must be positive.")
        if self.stderr_buffer_lines < 0:
            raise ValueError("StdioServerParams.stderr_buffer_lines must be >= 0.")
        if self.close_timeout_sec <= 0:
            raise ValueError("StdioServerParams.close_timeout_sec must be positive.")
        object.__setattr__(self, "args", tuple(self.args))
        if self.env is not None:
            object.__setattr__(self, "env", dict(self.env))


@dataclass(frozen=True)
class StreamableHttpServerParams:
    """远程 MCP Streamable HTTP 连接参数。"""

    url: str
    headers: Mapping[str, str] = field(default_factory=dict)
    timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC
    connect_timeout_sec: float = 15.0
    terminate_on_close: bool = True  # aclose() 时若持有 Mcp-Session-Id，尽最大努力发送 HTTP DELETE

    def __post_init__(self) -> None:
        if not self.url or not self.url.strip():
            raise ValueError("StreamableHttpServerParams.url must be a non-empty URL.")
        if self.timeout_sec <= 0 or self.connect_timeout_sec <= 0:
            raise ValueError("StreamableHttpServerParams timeouts must be positive.")
        object.__setattr__(self, "headers", dict(self.headers))


@dataclass(frozen=True)
class MCPToolDefinition:
    """MCP `tools/list` 返回的标准化工具定义。"""

    name: str
    description: str = ""
    input_schema: dict[str, Any] = field(
        default_factory=lambda: {"type": "object", "properties": {}}
    )
    annotations: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class MCPCallResult:
    """MCP `tools/call` 返回的原始内容块、聚合可读文本与错误标记。"""

    content: tuple[dict[str, Any], ...]
    text: str
    is_error: bool = False
    structured_content: dict[str, Any] | None = None


@dataclass(frozen=True)
class MCPToolFilter:
    """基于 allowlist / denylist 的工具过滤器（始终按原始 MCP 工具名匹配）。"""

    allowlist: frozenset[str] | None = None
    denylist: frozenset[str] = frozenset()

    @classmethod
    def from_iterables(
        cls,
        *,
        allowlist: Iterable[str] | None = None,
        denylist: Iterable[str] | None = None,
    ) -> MCPToolFilter:
        return cls(
            allowlist=frozenset(allowlist) if allowlist is not None else None,
            denylist=frozenset(denylist) if denylist is not None else frozenset(),
        )

    def allows(self, tool_name: str) -> bool:
        """白名单优先过滤，黑名单二次剔除（denylist 优先于 allowlist；空 allowlist 拒绝全部工具）。"""
        if self.allowlist is not None and tool_name not in self.allowlist:
            return False
        return tool_name not in self.denylist
```

---

### 3.2 `src/mcp/transport.py`

#### 3.2.1 `MCPTransport` 抽象接口

```python
class MCPTransport(ABC):
    """MCP JSON-RPC 2.0 底层传输抽象（由 StdioTransport 与 StreamableHttpTransport 实现）。"""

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
        """发送 JSON-RPC 2.0 请求并等待匹配 id 的 result 字典；错误或超时抛出 MCPError。"""

    @abstractmethod
    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None:
        """发送无 id 的 JSON-RPC 2.0 通知（如 notifications/initialized）。"""

    def set_protocol_version(self, version: str) -> None:
        """更新协商后的 MCP 协议版本（Streamable HTTP 用于后续请求头回传；stdio 默认为空操作）。"""

    @abstractmethod
    async def aclose(self) -> None:
        """幂等释放全部底层连接、子进程与后台 Task。"""
```

#### 3.2.2 `StdioTransport`（Windows 安全强制规约）

```python
class StdioTransport(MCPTransport):
    """基于纯 asyncio 子进程 stdin/stdout 管道的 MCP JSON-RPC 传输实现。"""

    def __init__(self, params: StdioServerParams) -> None: ...

    @property
    def is_started(self) -> bool: ...

    @property
    def pid(self) -> int | None:
        """子进程 PID（未启动或已清理时返回对应状态）。"""

    @property
    def returncode(self) -> int | None:
        """子进程退出码（运行中或未启动时为 None）。"""

    @property
    def stderr_tail(self) -> tuple[str, ...]:
        """环形缓存中保留的最近 N 行 stderr 文本（供故障诊断）。"""

    async def start(self) -> None: ...
    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]: ...
    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None: ...
    async def aclose(self) -> None: ...
```

**Windows 与并发强制规约（实现必须 100% 遵守）**：
1. **子进程拉起与 10 MiB 缓冲上限**：
   - 必须使用 `asyncio.create_subprocess_exec`（严禁使用 `create_subprocess_shell`，避免 `cmd.exe` 引号转义漏洞与孤儿孙进程）：
     ```python
     merged_env = {**os.environ, **self._params.env} if self._params.env is not None else None
     self._proc = await asyncio.create_subprocess_exec(
         self._params.command,
         *self._params.args,
         stdin=asyncio.subprocess.PIPE,
         stdout=asyncio.subprocess.PIPE,
         stderr=asyncio.subprocess.PIPE,
         cwd=self._params.cwd,
         env=merged_env,
         limit=self._params.limit_bytes,  # 默认 10 * 1024 * 1024
     )
     ```
   - `env` 合并 `os.environ` 防止 Windows 子进程丢失 `PATH` / `SYSTEMROOT` / `COMSPEC` / `TEMP` 导致启动即崩溃。
   - 若 `create_subprocess_exec` 抛 `OSError`（如命令不存在），包装为 `MCPError` 抛出。
2. **独立后台 Task 排空 `stderr` 防死锁**：
   - `start()` 立即启动 `self._stderr_task = asyncio.create_task(self._drain_stderr())`。
   - `_drain_stderr()` 持续循环 `line = await stderr.readline()` 直至 `b""`（EOF），解码并去除行尾 `\r\n`；当 `stderr_buffer_lines > 0` 时写入 `collections.deque(maxlen=self._params.stderr_buffer_lines)`（即使 `stderr_buffer_lines == 0` 也必须继续读取丢弃，严禁阻塞管道）。
3. **全双工多路复用读取（`_stdout_reader_loop`）与写锁序列化**：
   - `start()` 同步启动 `self._stdout_task = asyncio.create_task(self._stdout_reader_loop())`。
   - 请求 `id` 单调递增整数（从 `1` 开始），发包前先在 `self._pending[req_id] = loop.create_future()` 注册占位，再经 `async with self._write_lock:` 将单行紧凑 JSON（`separators=(",", ":")`）+ `b"\n"` 写入 `proc.stdin` 并 `await proc.stdin.drain()`，防止并发工具调用交错写坏 JSON 帧或竞态丢失回包。
   - `_stdout_reader_loop` 逐行读取 `stdout`：
     - 读到 `b""`（EOF）：跳出循环，将 `self._pending` 中全部未决 `Future` 统一 `set_exception(MCPError(..., stderr_tail=self.stderr_tail))` 并清空；
     - 触发 `ValueError`（含 `asyncio.LimitOverrunError`）：判定帧超限不可恢复，立即以 `MCPError` 失败全部未决 `Future` 并退出循环；
     - 非 JSON 杂音行（部分第三方 MCP Server 启动日志误打到 stdout）：忽略不崩读循环；
     - 合法 JSON 字典：
       - 若含 `"id"` 且不含 `"method"`（JSON-RPC 响应）：按 `msg["id"]` 弹出对应 `Future` 并完成（若含 `"error"` 则注入 `MCPError(message, code=..., data=..., stderr_tail=...)`，否则解析 `"result"`）；
       - 若含 `"id"` 且含 `"method"`（服务端反向请求）：若 `method == "ping"` 自动回写 `{"jsonrpc": "2.0", "id": msg["id"], "result": {}}`，其余返回 JSON-RPC `-32601 Method not found`；
       - 若无 `"id"`（服务端通知，如 `notifications/message` / `notifications/progress`）：静默忽略。
4. **单请求超时与取消卫生**：
   - `request()` 在 `finally` 中必执行 `self._pending.pop(req_id, None)`，防止超时/取消泄漏悬挂 `Future`。
   - `TimeoutError` 转换为 `MCPError(f"MCP stdio request '{method}' (id={req_id}) timed out after {timeout_sec}s.", stderr_tail=self.stderr_tail)`。
   - `asyncio.CancelledError` **严禁吞掉**，清理 `_pending` 后直接向上传播。
5. **优雅关闭与 0 僵尸子进程规约（`aclose()`）**：
   - 幂等可重复调用（二次调用直接返回）。
   - 关闭顺序严格固定：
     1. 标记关闭，立即以 `MCPError("MCP stdio transport closed.", stderr_tail=self.stderr_tail)` 失败所有剩余 `_pending` 请求；
     2. **先关闭 `stdin`**：调用 `proc.stdin.close()` 并 `await proc.stdin.wait_closed()`（必须包裹 `contextlib.suppress(OSError)`，规避 Windows `ProactorEventLoop` 在对端已关闭管道时抛 `ConnectionResetError` / `BrokenPipeError`）；
     3. **等待子进程优雅退出**：`await asyncio.wait_for(proc.wait(), timeout=self._params.close_timeout_sec)`；
     4. **超时升级强杀**：捕获 `TimeoutError` 后先 `proc.terminate()`（忽略 `ProcessLookupError`）并短等 `min(2.0, close_timeout_sec)`；若仍未退出则 `proc.kill()` 并 `await proc.wait()`，确保退出时 `proc.returncode is not None`；
     5. **回收后台 Task**：在 `finally` 中等待/取消并 `await` 回收 `_stdout_task` 与 `_stderr_task`（捕获 `CancelledError`），避免 Windows 事件循环关闭时触发 `ResourceWarning: unclosed transport`；
     6. **取消兜底**：即便 `aclose()` 执行期间自身收到 `asyncio.CancelledError`，`finally` 中若 `proc.returncode is None` 仍必须同步调用 `proc.kill()`，杜绝孤儿进程残留。

#### 3.2.3 `StreamableHttpTransport`（JSON / SSE 与会话头规约）

```python
class StreamableHttpTransport(MCPTransport):
    """基于 httpx.AsyncClient 的 MCP Streamable HTTP（POST JSON / SSE）传输实现。"""

    def __init__(
        self,
        params: StreamableHttpServerParams,
        *,
        client: httpx.AsyncClient | None = None,
    ) -> None: ...

    @property
    def is_started(self) -> bool: ...

    @property
    def session_id(self) -> str | None:
        """最近一次从响应头捕获的 `Mcp-Session-Id`。"""

    @property
    def protocol_version(self) -> str | None:
        """当前生效并在请求头回传的 `MCP-Protocol-Version`。"""

    def set_protocol_version(self, version: str) -> None: ...
    async def start(self) -> None: ...
    async def request(
        self,
        method: str,
        params: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> dict[str, Any]: ...
    async def notify(
        self,
        method: str,
        params: dict[str, Any] | None = None,
    ) -> None: ...
    async def aclose(self) -> None: ...
```

**Streamable HTTP 强制规约**：
1. **外部 `httpx.AsyncClient` 注入与所有权隔离**：
   - 与 `OpenAICompatibleProvider` 保持完全一致的所有权约定：`self._owns_client = client is None`。
   - 外部传入 `client`（如挂载 `httpx.MockTransport` 的离线测试客户端）时，`aclose()` **绝不关闭**该客户端；仅当内部自行创建时由 `aclose()` 负责关闭。
   - 若外部未传入 `client`，在 `start()` 时惰性创建 `httpx.AsyncClient(timeout=httpx.Timeout(params.timeout_sec, connect=params.connect_timeout_sec))`。
2. **协议头自动维护与回传**：
   - 每次 `POST` 请求自动组装请求头：
     - 合并 `params.headers`（业务认证头等）；
     - `Content-Type: application/json`；
     - `Accept: application/json, text/event-stream`（MCP Streamable HTTP 协议强制要求）；
     - 若 `self._protocol_version` 非空：附加 `MCP-Protocol-Version: <version>`；
     - 若 `self._session_id` 非空：附加 `Mcp-Session-Id: <session_id>`。
   - 任意 HTTP 响应（含 `initialize`、`202 Accepted`、JSON 或 SSE）均大小写不敏感读取 `resp.headers.get("mcp-session-id")`，非空即更新 `self._session_id`。
3. **双响应体兼容（`application/json` 与 `text/event-stream`）**：
   - `request()` 使用 `async with client.stream("POST", url, headers=headers, json=payload, timeout=effective_timeout) as resp:` 发起请求（确保 `asyncio.CancelledError` 时立即关闭底层 HTTP 流）。
   - 非 2xx 状态码（或非 `200`/`201`）：读取错误体并抛出 `MCPError(f"MCP HTTP {resp.status_code} for '{method}': {body[:400]}", code=resp.status_code)`。
   - 提取主媒体类型 `media_type = resp.headers.get("content-type", "").split(";", 1)[0].strip().lower()`：
     - **`application/json`**：`await resp.aread()` → `json.loads` → 支持单 JSON-RPC 响应字典或 JSON-RPC 批量列表（按 `id == req_id` 定位），校验错误并提取 `result`。
     - **`text/event-stream`**：按标准 SSE 帧解析 `resp.aiter_lines()`：
       - 忽略注释行（`:` 开头）与非 `data:` 控制字段；
       - 同一事件内多条 `data:` 行按 `\n` 拼接（去除 `data:` 后最多 1 个前导空格）；
       - 遇到空行或流结束 EOF 时派发当前非空数据缓冲：解析 JSON（兼容单字典与列表），跳过无 `"id"` 的服务端通知（如进度/日志通知）或不匹配 `id` 的消息，命中 `msg.get("id") == req_id` 时立即校验 `"error"` / `"result"` 并退出 `async with` 关闭流返回；
       - 若流至 EOF 仍未收到匹配 `req_id` 的响应，抛出 `MCPError(f"MCP SSE stream ended without response for id={req_id} ('{method}').")`。
     - 其他不支持的 `Content-Type`：抛出 `MCPError`。
   - `httpx.TimeoutException` / `httpx.HTTPError` 统一转为 `MCPError`；`asyncio.CancelledError` 直接传播。
4. **通知发送（`notify()`）**：
   - `POST` 发送无 `"id"` 的 JSON-RPC 通知体，接受 HTTP `200` / `202` / `204`（优先符合 MCP Streamable HTTP 的 `202 Accepted`），同时捕获响应头中的 `Mcp-Session-Id`；非 2xx 抛 `MCPError`。
5. **会话清理（`aclose()`）**：
   - 幂等；若 `params.terminate_on_close` 为 `True` 且 `self._session_id` 非空且客户端未关闭，尽最大努力发送带 `Mcp-Session-Id` 与 `MCP-Protocol-Version` 头的 `HTTP DELETE`（短超时 `min(5.0, params.timeout_sec)`，忽略 404/405 及 `httpx.HTTPError`）；随后在 `finally` 中按所有权关闭内部 `httpx.AsyncClient`。

---

### 3.3 `src/mcp/client.py`

```python
class MCPServerClient:
    """面向单个 MCP Server 的协议客户端，托管握手、分页工具发现、工具调用与幂等清理。"""

    def __init__(
        self,
        transport: MCPTransport,
        *,
        name: str = "mcp",
        client_name: str = "open-agent",
        client_version: str = "0.1.0",
        protocol_version: str = MCP_PROTOCOL_VERSION,
        default_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC,
    ) -> None: ...

    @classmethod
    def from_stdio(
        cls,
        params: StdioServerParams,
        *,
        name: str = "stdio",
        client_name: str = "open-agent",
        client_version: str = "0.1.0",
        protocol_version: str = MCP_PROTOCOL_VERSION,
        default_timeout_sec: float = DEFAULT_REQUEST_TIMEOUT_SEC,
    ) -> MCPServerClient: ...

    @classmethod
    def from_streamable_http(
        cls,
        params: StreamableHttpServerParams,
        *,
        name: str = "http",
        client: httpx.AsyncClient | None = None,
        client_name: str = "open-agent",
        client_version: str = "0.1.0",
        protocol_version: str = MCP_PROTOCOL_VERSION,
        default_timeout_sec: float | None = None,
    ) -> MCPServerClient: ...

    @property
    def name(self) -> str: ...
    @property
    def transport(self) -> MCPTransport: ...
    @property
    def is_connected(self) -> bool: ...
    @property
    def protocol_version(self) -> str: ...
    @property
    def default_timeout_sec(self) -> float: ...
    @property
    def server_info(self) -> dict[str, Any]: ...
    @property
    def server_capabilities(self) -> dict[str, Any]: ...

    async def __aenter__(self) -> MCPServerClient: ...
    async def __aexit__(self, *_: object) -> None: ...

    async def connect(self) -> dict[str, Any]:
        """启动传输层，执行 `initialize` 握手并立即发送 `notifications/initialized` 通知。"""

    async def list_tools(self, force_refresh: bool = False) -> list[MCPToolDefinition]:
        """拉取全部 MCP 工具（自动沿 `nextCursor` 翻页并本地缓存）。"""

    async def call_tool(
        self,
        name: str,
        arguments: dict[str, Any] | None = None,
        *,
        timeout_sec: float | None = None,
    ) -> MCPCallResult:
        """执行 `tools/call` 并解析文本/多内容块与 `isError` 标记。"""

    async def aclose(self) -> None:
        """幂等清理本地缓存、底层传输连接与后台 Task。"""
```

**关键方法语义与不变量**：
1. **`connect()` 严格握手序列**：
   - 若已连接，幂等返回已缓存的 `initialize` 结果副本；若已关闭再连则抛 `MCPError`。
   - 调用序列严格固定：
     1. `await self._transport.start()`；
     2. `self._transport.set_protocol_version(self._requested_protocol_version)`；
     3. `init_result = await self._transport.request("initialize", {"protocolVersion": ..., "capabilities": {}, "clientInfo": {"name": ..., "version": ...}}, timeout_sec=self._default_timeout_sec)`；
     4. 记录 `serverInfo`、`capabilities` 与协商后的 `protocolVersion`（若服务端返回非空字符串，同步调用 `self._transport.set_protocol_version(negotiated)`）；
     5. **立即发送** `await self._transport.notify("notifications/initialized")`；
     6. 置 `self._connected = True`。
   - **失败回滚**：上述第 1–5 步任意阶段抛出 `BaseException`（含超时或取消），必先 `await self.aclose()` 彻底清理已拉起的子进程/连接后再重新抛出，绝不泄漏资源。
2. **`list_tools(force_refresh: bool = False)` 分页与缓存**：
   - 未连接调用立即抛 `MCPError`。
   - `not force_refresh` 且本地缓存非空时，直接返回浅拷贝 `list(self._tools_cache)`（零网络/IPC 开销）。
   - 分页循环沿 `result.get("nextCursor")` 翻页，传递 `params={"cursor": cursor}`（首页 `params=None`）。
   - **防死循环保护**：维护 `seen_cursors: set[str]` 与最大页数上限（`100`）；检测到重复游标或超页立即抛 `MCPError`。
   - 每个工具条目校验 `name` 为非空字符串，深拷贝 `inputSchema`（缺失时回落为 `{"type": "object", "properties": {}}`），提取可选 `annotations`。
3. **`call_tool(name, arguments=None, *, timeout_sec=None)` 多内容块与 `isError` 解析**：
   - 未连接调用立即抛 `MCPError`。
   - `effective_timeout = timeout_sec if timeout_sec is not None else self._default_timeout_sec`。
   - 发送 `tools/call`，`params={"name": name, "arguments": dict(arguments) if arguments is not None else {}}`。
   - 内容块聚合规则（`_render_mcp_content`）：
     - `type == "text"`：取 `str(block.get("text", ""))`；
     - `type == "resource"`：若内嵌 `resource.text` 为字符串则取其正文；若为二进制 `blob` 则生成紧凑占位摘要 `[resource uri=... mime=... bytes=...]`；
     - `type == "image"` / `"audio"`：生成紧凑占位摘要 `[image mime=... bytes=...]` / `[audio mime=... bytes=...]`（严禁将数 MB base64 原始字节注入 LLM 文本上下文）；
     - 其余未知块类型：回退为 `json.dumps(block, ensure_ascii=False)`；
     - 将全部非空片段以 `"\n"` 拼接；若 `content` 为空但存在 `structuredContent` 字典，序列化 `structuredContent` 作为 `text`。
   - 远端返回 `"isError": true` 时，`call_tool()` **不抛出异常**，原样返回 `MCPCallResult(..., is_error=True)`，保留完整结果供直接调用方检验；仅当发生传输故障、超时或 JSON-RPC `error` 对象时抛出 `MCPError`。
4. **`aclose()`**：
   - 幂等，重置 `_connected = False`、清空 `_tools_cache = None` 并调用 `await self._transport.aclose()`。

---

### 3.4 `src/mcp/adapter.py`

#### 3.4.1 `mcp_tools_to_specs`

```python
async def mcp_tools_to_specs(
    client: MCPServerClient,
    *,
    allowlist: Iterable[str] | None = None,
    denylist: Iterable[str] | None = None,
    tool_filter: MCPToolFilter | None = None,
    name_prefix: str = "",
    default_risk: ToolRisk = "exec_sandbox",
    default_idempotency: ToolIdempotency = "non_idempotent",
    risk_overrides: Mapping[str, ToolRisk] | None = None,
    idempotency_overrides: Mapping[str, ToolIdempotency] | None = None,
    strict_json_schema: bool = False,
    force_refresh: bool = False,
) -> list[ToolSpec]:
    """将已连接的 MCPServerClient 暴露的工具转换为标准 `ToolSpec` 列表。"""
```

**精确转换规则**：
1. **过滤冲突检查**：若同时显式传入 `tool_filter` 与 `allowlist`/`denylist`，立即抛出 `UserError`，避免过滤语义冲突；否则由 `allowlist`/`denylist` 构造 `MCPToolFilter.from_iterables(...)`。
2. **工具拉取与过滤**：调用 `await client.list_tools(force_refresh=force_refresh)`，按**原始 MCP 工具名 `tool_def.name`** 执行 `effective_filter.allows(tool_def.name)` 过滤。
3. **命名与风险/幂等覆写解析**：
   - 对外暴露名称：`exposed_name = f"{name_prefix}{tool_def.name}"`；远端调用始终使用原始 `tool_def.name`！
   - 风险等级查找优先级：`risk_overrides[tool_def.name]` → `risk_overrides[exposed_name]` → `default_risk`（默认 `"exec_sandbox"`）。
   - 幂等性查找优先级：`idempotency_overrides[tool_def.name]` → `idempotency_overrides[exposed_name]` → `default_idempotency`（默认 `"non_idempotent"`）。
4. **Schema 规整（默认 `strict_json_schema=False`）**：
   - 深拷贝 `tool_def.input_schema`（空字典补齐 `{"type": "object", "properties": {}}`）；
   - 仅当调用方显式指定 `strict_json_schema=True` 时，调用 `ensure_strict_json_schema(schema)`；默认 `False` 时保留原始外部 Schema 原样透传，且 `ToolSpec.strict_json_schema = False`，确保即使 `Runner(include_strict_tool_flag=True)` 也不会向 LLM 下发 `"strict": true` 触发非严格 Schema 拒收。
5. **生成 `ToolSpec.handler` 契约**：
   ```python
   async def _handler(raw_args: dict[str, Any], ctx: TurnContext) -> str:
       if "_parse_error" in raw_args:
           raise ModelBehaviorError(
               f"Malformed JSON arguments for MCP tool '{exposed_name}': {raw_args['_parse_error']}"
           )
       # 内部 RPC 超时略大于 Runner 的 ctx.config.tool_timeout_sec，保证在 Runner 内运行时
       # 优先由 Runner.wait_for 触发标准 ToolTimeoutError 与 Trace(timed_out=True)，同时
       # 允许调大 RunConfig.tool_timeout_sec 覆盖 client 默认短超时。
       rpc_timeout = (
           max(client.default_timeout_sec, ctx.config.tool_timeout_sec + 1.0)
           if ctx.config.tool_timeout_sec > 0
           else client.default_timeout_sec
       )
       result = await client.call_tool(tool_def.name, raw_args, timeout_sec=rpc_timeout)
       if result.is_error:
           err_detail = result.text or "MCP server returned isError=true without details."
           raise MCPError(
               f"MCP tool '{tool_def.name}' returned error: {err_detail}",
               server_name=client.name,
           )
       return result.text
   ```

#### 3.4.2 `MCPToolkit`（无状态 `Agent` 的多 Server 工具集生命周期管理器）

```python
class MCPToolkit:
    """多 MCPServerClient 统一上下文管理器：负责连接、合并校验 ToolSpec 并在退出时可靠释放。"""

    def __init__(
        self,
        clients: Sequence[MCPServerClient],
        *,
        allowlist: Iterable[str] | None = None,
        denylist: Iterable[str] | None = None,
        filters: Mapping[str, MCPToolFilter] | None = None,
        prefixes: Mapping[str, str] | None = None,
        prefix_by_client_name: bool = False,
        default_risk: ToolRisk = "exec_sandbox",
        default_idempotency: ToolIdempotency = "non_idempotent",
        risk_overrides: Mapping[str, ToolRisk] | None = None,
        idempotency_overrides: Mapping[str, ToolIdempotency] | None = None,
        strict_json_schema: bool = False,
    ) -> None: ...

    @property
    def clients(self) -> tuple[MCPServerClient, ...]: ...

    @property
    def tools(self) -> list[ToolSpec]:
        """返回已合并的 `ToolSpec` 列表浅拷贝（可直接传入 `Agent(tools=...)`）。"""

    async def connect(self) -> list[ToolSpec]:
        """依次连接未连接的客户端、加载并校验合并全部工具集；任一步失败自动回滚关闭。"""

    async def refresh_tools(self) -> list[ToolSpec]:
        """强制刷新所有已连接客户端的工具缓存并重建合并列表。"""

    async def aclose(self) -> None:
        """幂等按逆序关闭全部客户端；单个客户端关闭异常不阻塞其余客户端释放。"""

    async def __aenter__(self) -> MCPToolkit: ...
    async def __aexit__(self, *_: object) -> None: ...
```

**`MCPToolkit` 关键不变量**：
- **前缀解析**：优先取 `prefixes.get(client.name)`；未指定时若 `prefix_by_client_name=True` 则使用 `f"{client.name}__"`，否则 `""`。
- **过滤解析**：优先取 `filters.get(client.name)`；未指定时回退使用 toolkit 级 `allowlist`/`denylist`。
- **跨 Server 重名保护（Fail-Fast）**：合并各客户端产出的 `ToolSpec` 时检测 `seen_names: set[str]`；发现重复暴露名称立即抛出 `UserError`（提示配置 `prefixes` 或 `prefix_by_client_name=True`），并在退出 `connect()` 前回滚关闭本次已建立的连接。
- **架构守则**：`Agent` 仅接收 `toolkit.tools`（纯 `list[ToolSpec]`），绝不在 `Agent` 字段上挂载 `MCPServerClient` 或 `MCPToolkit` 引用；运行结束退出 `async with MCPToolkit(...)` 即完成全部子进程与连接池回收。

### 3.5 `src/mcp/__init__.py`（包公开导出清单）

统一导出以下公开符号并在 `__all__` 中显式声明：
- `src/mcp/types.py`：`MCP_PROTOCOL_VERSION`、`DEFAULT_STDIO_LIMIT_BYTES`、`DEFAULT_STDERR_BUFFER_LINES`、`DEFAULT_REQUEST_TIMEOUT_SEC`、`DEFAULT_CLOSE_TIMEOUT_SEC`、`MCPError`、`StdioServerParams`、`StreamableHttpServerParams`、`MCPToolDefinition`、`MCPCallResult`、`MCPToolFilter`
- `src/mcp/transport.py`：`MCPTransport`、`StdioTransport`、`StreamableHttpTransport`
- `src/mcp/client.py`：`MCPServerClient`
- `src/mcp/adapter.py`：`mcp_tools_to_specs`、`MCPToolkit`

---

## 4. 与现有 `Runner` / `Provider` / `Tracer` 的集成契约

```
async with MCPToolkit(clients=[client_stdio, client_http]) as toolkit:
    agent = Agent(
        name="OpsAgent",
        instructions="...",
        model=model,
        tools=[*local_tools, *toolkit.tools],  # 无状态 Agent，仅持有标准 ToolSpec
        tool_guardrails=[RiskTieredToolGuardrail(...)],
        tool_output_guardrails=[redact_secret_guardrail],
    )
    snapshot = await runner.run(agent, user_input, config=RunConfig(tool_timeout_sec=15.0))
```

1. **与 `Provider` / Schema 下发集成**：
   - `Runner._call_model_turn` 调用 `to_openai_tool_schema(spec, include_strict=self._include_strict_tool_flag)`；
   - 因 MCP 生成的 `ToolSpec.strict_json_schema` 默认为 `False`，无论 `include_strict_tool_flag` 为 `True` 或 `False`，均不会向模型下发 `"strict": true`，100% 兼容外部 MCP Server 的开放字典、可选属性与自由 Schema。
2. **与 `Runner` 工具调度、Guardrails、Middleware 与超时集成**：
   - `before_tool`（含 `DoomLoopMiddleware`）→ `tool_guardrails`（含 `RiskTieredToolGuardrail` 阻断或 HITL `paused -> resume`）→ 风险分级调度（`risk_overrides` 标记为 `"read_only"` 的 MCP 工具自动走 `asyncio.gather` 并发，默认 `"exec_sandbox"` / `"destructive"` 走串行）→ `asyncio.wait_for(..., timeout=config.tool_timeout_sec)` 超时保护 → `tool_output_guardrails`（脱敏/阻断）→ `after_tool`（逆序）→ 回填 `Message(role="tool", ...)`。
   - 当 MCP 服务端返回 `isError=True` 或底层抛 `MCPError` 时，`Runner` 捕获并转为 `output = f"Tool error ({spec.name}): {exc}"`、标记 `is_error=True`，既记录 `tool_error` Trace、触发 `DoomLoopMiddleware` 连续报错计数，又能通过 `tool_output_guardrails` 后安全回告模型自愈。
   - 当 MCP 工具执行超过 `config.tool_timeout_sec` 时，`Runner` 取消 `_handler` 协程：`StdioTransport.request` 在 `finally` 中摘除 `_pending[req_id]`，`StreamableHttpTransport.request` 退出 `async with client.stream(...)` 立即断开 HTTP 流，`Runner` 捕获 `TimeoutError` 生成标准 `ToolTimeoutError` 并写入 `timed_out=True` Trace。
3. **与 `JsonlTracer` 集成**：
   - 所有 MCP 工具调用自动沿用 `Runner` 的 `tool_call` / `tool_error` Trace 事件（含 `run_id`、`parent_run_id`、`turn_index`、`latency_ms`、`tool`、`tool_call_id`、`output_chars`），零额外适配成本。

---

## 5. 边界条件、错误兜底与并发/取消要求

1. **Windows 管道与子进程边界**：
   - 单行超过 `64 KiB`（最高至 `10 MiB`）响应正常解码；超过 `limit_bytes` 时立即以 `MCPError` 失败所有在途请求，绝不永久挂死。
   - 子进程持续大量输出 `stderr`（远超 Windows 4 KiB 管道缓冲）不会死锁；异常退出时 `MCPError.stderr_tail` 携带最近 N 行日志。
   - `aclose()` 对正常退出进程经 `stdin` 关闭在毫秒级回收；对忽略 EOF 的卡死子进程在 `close_timeout_sec` 后自动 `terminate()` / `kill()` 并 `wait()`，确保 `returncode is not None`。
2. **并发与乱序响应安全**：
   - 同一 `MCPServerClient`（无论 stdio 还是 Streamable HTTP）支持被多个并发 `read_only` 工具或并发 `Runner.run()` 同时调用：`StdioTransport` 通过 `_write_lock` + `_pending[id]` 按请求 `id` 精确路由乱序回包，`StreamableHttpTransport` 依托 `httpx.AsyncClient` 原生并发连接池。
3. **取消传播红线**：
   - `StdioTransport.request`、`StreamableHttpTransport.request`、`MCPServerClient.connect/list_tools/call_tool` **严禁吞掉 `asyncio.CancelledError`**；
   - `connect()` 阶段若被取消或报错，自动在回滚路径调用 `aclose()` 销毁子进程/连接池后再重抛。
4. **JSON-RPC 与 HTTP 协议容错**：
   - 服务端在 SSE 流中先推送多条 `notifications/progress` / `notifications/message` 再返回目标 `id` 响应，或采用多行 `data:` 拼接、无尾部空行即关闭流，均必须正确提取目标响应；
   - `tools/list` 遇重复 `nextCursor` 或超最大页数立即 Fail-Fast 抛 `MCPError`，防止无限请求循环。
5. **外部 `httpx.AsyncClient` 生命周期边界**：
   - 注入自定义 `httpx.AsyncClient` 时，`StreamableHttpTransport.aclose()` 仅做最佳努力会话 `DELETE`，**不得关闭**外部客户端；未注入时由 `aclose()` 完整关闭自建客户端。

---

## 6. 离线演示程序范围（`examples/_demo_mcp_server.py` 与 `examples/03_mcp_client.py`）

### 6.1 `examples/_demo_mcp_server.py`（纯标准库 stdio MCP Server）
- **零外部依赖**（仅 `argparse`、`json`、`sys`），通过 `sys.stdin.buffer` / `sys.stdout.buffer` 二进制 UTF-8 逐行读写（规避 Windows GBK 编码与 CRLF 换行错乱），遇到 `stdin` EOF 立即干净退出（返回码 `0`）。
- 支持可选命令行参数：`--page-size <int>`（用于启用 `tools/list` `nextCursor` 分页）、`--stderr-lines <int>`（启动时向 `stderr` 打印指定行数测试日志）。
- 实现标准方法：`initialize`、`notifications/initialized`、`ping`、`tools/list`、`tools/call`（未知方法返回 `-32601`）。
- 内置 4 个零外网确定性工具：
  1. `lookup_weather(city: str, unit: str = "celsius")`：返回确定性天气文本（Schema 刻意包含可选参数与 `additionalProperties: true`，验证 `strict_json_schema=False` 兼容）；
  2. `add_numbers(a: float, b: float)`：返回两数之和文本；
  3. `generate_large_payload(size_kb: int = 128)`：生成指定 KiB 大小的文本负载（验证突破 64 KiB 默认上限）；
  4. `simulate_tool_error(message: str = "simulated failure")`：返回 `{"content": [{"type": "text", "text": message}], "isError": true}`（验证 `isError` 链路）。

### 6.2 `examples/03_mcp_client.py`
- 命令行支持 `--offline`（使用内置轻量 scripted `ModelProvider`，零 API Key、零外网即可完整跑通真实 stdio 子进程交互）与默认在线模式（读取 `.env` 使用 `OpenAICompatibleProvider`）。
- 流程：
  1. 通过 `StdioServerParams(command=sys.executable, args=[str(demo_server_path)])` 创建 `MCPServerClient.from_stdio(..., name="demo")`；
  2. 进入 `async with MCPToolkit(clients=[client], allowlist=["lookup_weather", "add_numbers"], risk_overrides={"lookup_weather": "read_only", "add_numbers": "read_only"}) as toolkit:`；
  3. 打印已发现并过滤后的 `ToolSpec` 列表（展示 `strict_json_schema=False` 与风险等级）；
  4. 构造无状态 `Agent(..., tools=toolkit.tools)`，通过 `Runner(provider, tracer=JsonlTracer(...)).run_streamed(...)` 执行并打印实时流事件与 Trace 汇总，退出上下文后确认子进程已干净回收。

---

## 7. 可测验收清单（AC1–AC6）

供开发自测与 QA 逐项核验（AC1–AC6 全部 100% 离线可测，零外网依赖）：

- **AC1（`StdioTransport` Windows 大包、stderr 防死锁、并发路由与 0 僵尸清理）**：
  - 拉起真实子进程 `examples/_demo_mcp_server.py`，验证 `connect()` 严格按 `initialize` → `notifications/initialized` 顺序完成握手。
  - 调用 `generate_large_payload(size_kb=256)` 返回 >256 KiB 单行 JSON-RPC 负载，在默认 `limit_bytes=10 * 1024 * 1024` 下无 `LimitOverrunError` 正常解析。
  - 启动子进程输出 >200 行 / >32 KiB `stderr` 日志（远超 Windows 4 KiB 管道缓冲），验证父子进程零死锁且 `transport.stderr_tail` 正确保留最近 N 行（且当子进程异常崩溃时，抛出的 `MCPError.stderr_tail` 包含诊断日志）。
  - 并发 `asyncio.gather` 同时发起多路 `tools/call`（含服务端乱序返回模拟），验证每路按 `id` 精确匹配、零串包。
  - 验证 `async with` / `aclose()` 退出后 `transport.returncode == 0`（优雅关闭，0 僵尸进程）；另启动一个忽略 `stdin` EOF 且持续 sleep 的测试子进程，验证 `aclose()` 在 `close_timeout_sec` 后自动 `terminate()`/`kill()` 并使 `returncode is not None`；二次调用 `aclose()` 幂等无错。

- **AC2（`StreamableHttpTransport`：JSON + SSE 双兼容、Session/Version 头与 `MockTransport` 离线测试）**：
  - 通过外部注入 `httpx.AsyncClient(transport=httpx.MockTransport(...))` 离线验证：
    - `initialize` 返回 `Mcp-Session-Id: sess-123` 与 `protocolVersion: "2025-03-26"` 后，紧接发送的 `notifications/initialized`（服务端返回 `202 Accepted`）以及后续 `tools/list`、`tools/call` 均自动携带 `Mcp-Session-Id: sess-123`、`MCP-Protocol-Version: 2025-03-26` 与 `Accept: application/json, text/event-stream`。
    - 分别测试 `Content-Type: application/json` 与 `Content-Type: text/event-stream`（含前置 `notifications/progress` 事件、多行 `data:` 拼接、非目标 `id` 跳过与精准命中目标 `id`），均正确解出 `result`。
    - 验证 HTTP 404/500、JSON-RPC `error`、SSE 未返回目标 `id` 即 EOF、请求超时均抛出带 `code` 或清晰信息的 `MCPError`。
    - 验证 `aclose()` 发出带 `Mcp-Session-Id` 的 `HTTP DELETE`，且**不关闭**外部注入的 `httpx.AsyncClient`（`not external_client.is_closed`）；内部自建客户端场景则正常关闭。

- **AC3（`MCPServerClient`：`tools/list` 分页/缓存与 `tools/call` 多内容块/`isError`）**：
  - 使用 `--page-size 1` 拉起 `_demo_mcp_server.py`（或 mock 传输），验证 `list_tools()` 沿 `nextCursor` 自动拉全全部工具；第二次调用 `list_tools()` 命中本地缓存（零新增 RPC）；`list_tools(force_refresh=True)` 触发重新拉取。
  - 构造返回循环 `nextCursor` 的 mock 服务端，验证立即抛出 `MCPError`（防死循环）。
  - 验证 `call_tool()` 正确解析并聚合单文本、多文本块、`resource`（text/blob）、`image`/`audio` 占位摘要及 `structuredContent`；调用 `simulate_tool_error` 返回 `MCPCallResult(is_error=True, text=...)` 而非抛错。

- **AC4（`mcp_tools_to_specs` 适配规则、非严格 Schema 与 `MCPToolkit` 多 Server 合并）**：
  - 验证 `allowlist`（含 `allowlist=[]` 全拒）、`denylist`（同在黑白名单时黑名单胜出）、`name_prefix`（对外名带前缀、实际 RPC 发送原始 MCP 工具名）、默认 `risk="exec_sandbox"` / `idempotency="non_idempotent"` 及 `risk_overrides` / `idempotency_overrides`（兼容按原始名或前缀名配置）。
  - 验证产出的 `ToolSpec.strict_json_schema is False`；含 `additionalProperties: true` 与可选参数的外部 Schema 经 `to_openai_tool_schema(spec, include_strict=True)` 正常产出且不含 `"strict": true`。
  - 验证 `async with MCPToolkit(clients=[c1, c2])` 正确合并多 Server 工具；重名冲突时立即抛 `UserError` 且已连接客户端均被回滚关闭；退出 `async with` 时所有客户端均关闭（即使其中一个 `aclose()` 抛错也不影响其余释放）。验证 `Agent` 仅持有 `list[ToolSpec]`，无连接状态耦合。

- **AC5（`Runner` 端到端集成：Guardrails、Middleware、超时、取消与 Trace）**：
  - 将真实 stdio MCP Server 转换的 `ToolSpec` 挂载到无状态 `Agent`，经 `Runner` + 离线 scripted `ModelProvider` 执行，验证：
    - 标记为 `read_only` 的 MCP 工具并发执行，默认 `exec_sandbox` 工具串行执行；
    - `ToolGuardrail`（硬阻断或 HITL `paused -> resume`）与 `ToolOutputGuardrail`（脱敏/阻断）完整生效；
    - MCP 工具返回 `isError=True` 时，经 `Runner` 捕获为 `tool_error` Trace 与 `"Tool error (...)"` 消息回告模型，且连续报错触发 `DoomLoopMiddleware` 熔断；
    - 慢速 MCP 工具触发 `RunConfig.tool_timeout_sec` 超时，生成 `ToolTimeoutError`（Trace 含 `timed_out=True`）且底层 pending 请求被清理、不阻断后续调用；外部 `cancel_event` / Task cancel 立即传播不吞异常；
    - `JsonlTracer` 完整记录 `tool_call` / `tool_error` 与耗时。

- **AC6（离线端到端示例与质量门禁）**：
  - 离线执行 `python examples/03_mcp_client.py --offline` 成功跑完真实 stdio 子进程交互并退出码为 `0`，无僵尸进程残留与未关闭句柄警告。
  - `pytest`（覆盖 AC1–AC6 全部离线用例）、`mypy src`（strict）与 `ruff check src tests examples` 全部 0 错误通过；`src/core/` 与 `src/providers/` 保持 0 修改。
