# Open-Agent Step 3 深度代码 Review 文档：精简纯 `asyncio` MCP 协议客户端集成

> **适用范围**：Step 3（零外部 MCP SDK 的纯 `asyncio` MCP 客户端：`stdio` Windows 防死锁大包传输、`httpx` Streamable HTTP JSON/SSE 双兼容传输、`MCPServerClient` 协议状态机、`mcp_tools_to_specs` 与 `MCPToolkit` 无侵入适配、纯标准库离线 Demo Server 与端到端示例）  
> **依据契约**：[ADR-001-contract-extensions.md](../../docs/adr/ADR-001-contract-extensions.md#L1-L22) · [step3_spec.md](../../docs/specs/step3_spec.md#L1-L729)  
> **代码基线验证**：`pytest tests/test_mcp.py -v` **21 passed (5.26s)** · 全量 `pytest -q` **165 passed (6.56s)** · `mypy src` (**strict=true**, 29 source files, 0 issues) · `ruff check src tests examples` (0 issues) · `python -W error::ResourceWarning examples/03_mcp_client.py --offline` (退出码 `0`，0 警告)

---

## 目录

1. [阶段目标与架构全景](#1-阶段目标与架构全景)
2. [核心设计决策与工程权衡（Why）](#2-核心设计决策与工程权衡why)
3. [文件变更地图与推荐阅读顺序](#3-文件变更地图与推荐阅读顺序)
4. [逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解](#4-逐文件--逐类--逐核心变量--逐核心函数深度拆解)
   - [4.1 `src/mcp/types.py` — 协议常量、受控异常与不可变数据模型](#41-srcmcptypespy--协议常量受控异常与不可变数据模型)
   - [4.2 `src/mcp/transport.py` — JSON-RPC 2.0 `stdio` 与 Streamable HTTP 双传输层](#42-srcmcptransportpy--json-rpc-20-stdio-与-streamable-http-双传输层)
   - [4.3 `src/mcp/client.py` — 单 Server 协议状态机、分页缓存与多内容块规整](#43-srcmcpclientpy--单-server-协议状态机分页缓存与多内容块规整)
   - [4.4 `src/mcp/adapter.py` — `ToolSpec` 无侵入适配器与 `MCPToolkit` 多 Server 生命周期托管](#44-srcmcpadapterpy--toolspec-无侵入适配器与-mcptoolkit-多-server-生命周期托管)
   - [4.5 `examples/_demo_mcp_server.py` — 纯标准库零外网 UTF-8 stdio MCP Demo Server](#45-examples_demo_mcp_serverpy--纯标准库零外网-utf-8-stdio-mcp-demo-server)
   - [4.6 包导出入口 `src/mcp/__init__.py` 与端到端示例 `examples/03_mcp_client.py` 速览](#46-包导出入口-srcmcp__init__py-与端到端示例-examples03_mcp_clientpy-速览)
5. [慢动作单步走查（Step-by-Step Walkthrough）](#5-慢动作单步走查step-by-step-walkthrough)
6. [测试覆盖矩阵与验证实录](#6-测试覆盖矩阵与验证实录)
7. [人工 Review 检查清单与断点建议](#7-人工-review-检查清单与断点建议)

---

## 1. 阶段目标与架构全景

### 1.1 阶段定位与上下游衔接

Open-Agent 采用“契约冻结、外围解耦、逐层叠代”的演进路线：

- **前序阶段（Step 1 + Step 2）奠定的核心基座**：
  - **Step 1（核心执行内核）**：确立了无状态声明式 [Agent](../../src/core/types.py#L289-L304)、带 `strict_json_schema` 开关的 [ToolSpec](../../src/core/types.py#L276-L286)、[to_openai_tool_schema](../../src/core/tool.py#L278-L287) 协议转换、统一异常基类 [AgentRuntimeError](../../src/core/exceptions.py#L6-L7) 与单循环流式 `Runner`。
  - **Step 2（护栏、中间件与韧性执行）**：在 [Runner._execute_function_tools](../../src/core/runner.py#L2368-L2588) 与 [Runner._invoke_tool_with_timeout](../../src/core/runner.py#L2119-L2171) 中完整落地了三阶段工具管线（`before_tool` / `DoomLoopMiddleware` → `ToolGuardrail` 阻断或 `paused` 人工审批 → 按 `risk` 区分 `read_only` 并发与非只读串行 + `asyncio.wait_for` 单工具超时 → `ToolOutputGuardrail` 脱敏/阻断 → 逆序 `after_tool` → `JsonlTracer` 落盘）。
- **本阶段（Step 3）核心目标与零侵入边界**：
  1. **零新增第三方依赖的纯 `asyncio` MCP 客户端（`src/mcp/`）**：仅依托 Python 3.12 标准库 `asyncio` + 既有依赖 `httpx`（见 [pyproject.toml#L10-L15](../../pyproject.toml#L10-L15)），实现标准 MCP（`2025-03-26`）的 `stdio` 与 `Streamable HTTP` 双传输层。
  2. **Windows `ProactorEventLoop` 一等公民可靠性**：突破默认 64 KiB `StreamReader` 上限（默认 `10 MiB`）、独立 Task 排空 `stderr` 防 4 KiB 管道死锁、写锁 + 请求 `id` 多路复用支持乱序并发、四步递进关闭与取消兜底强杀确保 **0 僵尸进程 / 0 `ResourceWarning`**。
  3. **零修改核心引擎契约**：Step 3 **完全不改动** `src/core/` 与 `src/providers/` 任何文件；通过 [mcp_tools_to_specs](../../src/mcp/adapter.py#L69-L164) 将外部 MCP 工具编译为原生 `ToolSpec`，天然继承 Step 2 全部风控治理与可观测能力。
  4. **无状态 `Agent` 与托管生命周期分离**：`Agent` 仅接收 `toolkit.tools`（纯 `list[ToolSpec]`），所有底层子进程与 HTTP 会话由 `async with MCPToolkit(...)` 统一建连、校验去重、异常原子回滚及逆序释放。
- **对后续阶段（Step 4–Step 6）的承接接口**：
  - **Step 4（上下文卸载与压缩）**：MCP 工具（如大文件内容、256 KiB 查询响应）返回的超长文本直接经 `Runner` 管道进入后续 `OffloadStore` 磁盘卸载与滑动窗口治理，无需单独适配。
  - **Step 6（SQLite WAL 崩溃恢复与 HITL 审批）**：正因为 `Agent` 不持有活跃 MCP 连接且默认 `idempotency="non_idempotent"`，挂起恢复或崩溃重启时 `RunSnapshot` 保持 100% 可 JSON 序列化，WAL 账本可自动识别 MCP 工具的非幂等语义，避免在未知远端副作用下错误重放。

### 1.2 系统架构与数据/控制流全景图

```mermaid
flowchart TD
    Caller["调用方 / 业务协程"] --> EnterTK["async with MCPToolkit(clients=[c1, c2])"]

    subgraph Lifecycle["生命周期托管与多 Server 合并层 (src/mcp/adapter.py)"]
        EnterTK --> ConnectLoop["MCPToolkit.connect(): 依次连接各 MCPServerClient"]
        ConnectLoop --> BuildTools["MCPToolkit._build_merged_tools(): 解析前缀与过滤器"]
        BuildTools --> Adapt["mcp_tools_to_specs(): 过滤 / 覆写 risk 与 idempotency / strict_json_schema=False"]
        Adapt --> DupCheck{"跨 Server 暴露名重名检查 (seen_names)?"}
        DupCheck -- "重名冲突" --> Rollback["抛 UserError -> except BaseException 触发 aclose() 逆序原子回滚"]
        DupCheck -- "无冲突" --> PureSpecs["产出纯 list[ToolSpec] (closure 绑定 client + remote_name)"]
    end

    subgraph Protocol["单 Server 协议状态机层 (src/mcp/client.py)"]
        ConnectLoop -. "connect()" .-> Handshake["MCPServerClient.connect(): start -> initialize -> 协商版本 -> notifications/initialized"]
        Handshake -- "任一步异常/取消" --> ClientRollback["aclose() 清理底层传输后再重抛"]
        Adapt -. "list_tools()" .-> Paging["MCPServerClient.list_tools(): nextCursor 自动翻页 + 游标环/100页防护 + 本地缓存"]
        HandlerCall["ToolSpec._handler(raw_args, ctx)"] -. "call_tool(remote_name)" .-> CallTool["MCPServerClient.call_tool(): 多内容块聚合 + base64 占位摘要 + 保留 isError"]
    end

    subgraph Transport["双传输层实现 (src/mcp/transport.py)"]
        Handshake --> TSwitch{"MCPTransport 具体实现"}
        Paging --> TSwitch
        CallTool --> TSwitch

        TSwitch -- "本地子进程" --> Stdio["StdioTransport (limit=10MiB)"]
        Stdio --> WriteLock["_write_lock + 先注册 _pending[id] 再写 stdin"]
        Stdio --> StdoutLoop["_stdout_task: 逐行解码 / 按 id 路由 / 应答 ping / 容忍杂音"]
        Stdio --> StderrLoop["_stderr_task: 持续排空 stderr -> deque(maxlen=N) 防 4KiB 死锁"]
        Stdio --> Subproc["本地 MCP Server 子进程 (如 _demo_mcp_server.py)"]

        TSwitch -- "远程端点" --> Http["StreamableHttpTransport (httpx.AsyncClient)"]
        Http --> HttpPost["client.stream('POST') + Accept + MCP-Protocol-Version + Mcp-Session-Id"]
        HttpPost --> MediaSwitch{"响应 Content-Type"}
        MediaSwitch -- "application/json" --> ParseJson["_parse_json_response(): 单对象或批量列表匹配 req_id"]
        MediaSwitch -- "text/event-stream" --> ParseSse["_parse_sse_response(): 忽略注释/通知 -> 多行 data: 拼接 -> 命中 req_id 即关流"]
    end

    subgraph CoreEngine["Step 1/2 核心引擎 (src/core/, 零修改)"]
        PureSpecs --> StatelessAgent["无状态 Agent(tools=toolkit.tools)"]
        StatelessAgent --> RunnerLoop["Runner.run() / run_streamed()"]
        RunnerLoop --> SchemaWire["to_openai_tool_schema(spec, include_strict=...) -> strict_json_schema=False 永不下发 strict:true"]
        RunnerLoop --> PreStage["阶段1: before_tool (DoomLoopMiddleware) -> ToolGuardrail (阻断 / pause)"]
        PreStage --> ExecStage["阶段2: read_only 走 asyncio.gather 并发 / exec_sandbox 串行 + wait_for(tool_timeout_sec)"]
        ExecStage --> HandlerCall
        HandlerCall -- "isError=True -> 抛 MCPError / 超时取消 -> ToolTimeoutError" --> PostStage["阶段3: ToolOutputGuardrail (脱敏/阻断) -> 逆序 after_tool -> Message(role='tool')"]
        PostStage --> TraceSink["JsonlTracer: 记录 tool_call / tool_error (含 timed_out / error_type)"]
    end

    RunnerLoop --> ExitTK["退出 async with MCPToolkit -> 逆序 aclose()"]
    ExitTK --> StdioClose["Stdio 四步关闭: 关 stdin -> wait -> terminate -> kill+wait -> 回收 Task"]
    ExitTK --> HttpClose["HTTP 关闭: 尽力 DELETE 会话 -> 仅关闭自建 httpx.AsyncClient"]
```

### 1.3 端到端全生命周期时序图（初始化 → 工具调用 → 护栏与超时 → 资源清理）

```mermaid
sequenceDiagram
    autonumber
    participant App as "业务调用方"
    participant TK as "MCPToolkit"
    participant Client as "MCPServerClient"
    participant Trans as "Stdio / StreamableHttpTransport"
    participant Srv as "远端 MCP Server"
    participant Run as "Runner + Guardrails + Tracer"

    App->>TK: "async with MCPToolkit(clients=[client], risk_overrides=...)"
    TK->>Client: "connect()"
    Client->>Trans: "start() + set_protocol_version('2025-03-26')"
    Note over Trans: "Stdio: 拉起子进程(limit=10MiB) + 启动 _stderr_task 与 _stdout_task / HTTP: 准备 AsyncClient"
    Client->>Trans: "request('initialize', {protocolVersion, capabilities, clientInfo})"
    Trans->>Srv: "JSON-RPC id=1 initialize"
    Srv-->>Trans: "result={protocolVersion, capabilities, serverInfo} (+ HTTP Mcp-Session-Id)"
    Trans-->>Client: "返回 init_result"
    Client->>Trans: "set_protocol_version(negotiated) + notify('notifications/initialized')"
    Trans->>Srv: "无 id 通知 notifications/initialized (HTTP 返 202)"
    Client-->>TK: "握手完成 (_connected=True)"

    TK->>Client: "list_tools(force_refresh=False)"
    loop "沿 nextCursor 翻页 (防重复游标 & 上限 100 页)"
        Client->>Trans: "request('tools/list', {'cursor': ...} 或 None)"
        Trans->>Srv: "JSON-RPC tools/list"
        Srv-->>Trans: "tools + nextCursor"
    end
    Client-->>TK: "缓存并返回 list[MCPToolDefinition]"
    TK->>TK: "mcp_tools_to_specs(): 过滤 + 前缀 + 覆写风险 + 跨 Server 重名校验"
    TK-->>App: "暴露纯 list[ToolSpec] (toolkit.tools)"

    App->>Run: "Agent(tools=toolkit.tools) -> Runner.run_streamed()"
    Run->>Run: "to_openai_tool_schema(strict_json_schema=False) -> 模型发起 MCP tool_call"
    Run->>Run: "阶段1: before_tool(DoomLoop) -> ToolGuardrail(放行 / pause / 阻断)"
    Run->>Client: "阶段2: asyncio.wait_for(_handler, tool_timeout_sec) -> call_tool(remote_name, rpc_timeout=max(default, tool_timeout+1))"
    Client->>Trans: "request('tools/call', {name: remote_name, arguments})"
    Trans->>Srv: "JSON-RPC tools/call"
    Srv-->>Trans: "content=[text/resource/image...] + isError"
    Trans-->>Client: "按 id 精确唤醒对应 Future / SSE 命中即关流"
    Client-->>Run: "MCPCallResult (isError=True 在 _handler 转 MCPError)"
    Run->>Run: "阶段3: ToolOutputGuardrail(脱敏) -> after_tool -> 写 Message(role='tool') & JsonlTracer"
    Run-->>App: "返回 RunSnapshot / StreamEvent(run_end)"

    App->>TK: "退出 async with -> aclose()"
    TK->>Client: "逆序调用 client.aclose() (单点异常记录告警不阻塞其余)"
    Client->>Trans: "aclose()"
    Note over Trans,Srv: "Stdio: 关stdin -> wait -> terminate -> kill+wait -> 回收Task / HTTP: 尽力DELETE + 按所有权关闭AsyncClient"
```

---

## 2. 核心设计决策与工程权衡（Why）

### 2.1 为何放弃官方重型 MCP Python SDK，坚持纯 `asyncio` + `httpx` 自研？

| 维度 | 官方 `mcp` Python SDK（依赖 `anyio` / `starlette` / `sse-starlette`） | Open-Agent `src/mcp/`（纯 `asyncio` + 既有 `httpx`） | 借鉴思想与规避的生产坑点 |
| :--- | :--- | :--- | :--- |
| **依赖体积与版本稳定性** | 引入 `anyio`、`uvicorn`、`starlette`、`pydantic-settings` 等十余个传递依赖；API 在 `0.x/1.x` 快速迭代易破坏兼容 | **零新增第三方依赖**，仅依赖 Python 3.12 标准库 `asyncio` + 项目已有的 `httpx` | 借鉴 `OpenSandbox` 最小依赖原则；彻底杜绝第三方 SDK 破坏性升级导致的锁依赖与 CI 抖动 |
| **异步取消与事件循环语义** | 基于 `anyio.CancelScope` / `TaskGroup` 封装，在纯 `asyncio.wait_for` 与 `asyncio.Task.cancel()` 混合使用时，跨 Task 退出上下文极易触发 `RuntimeError: Attempted to exit cancel scope in a different task` | 全链路 100% 原生 `asyncio`（`Future`、`Lock`、`create_task`、`wait_for`），`CancelledError` 绝不吞没 | 直接对齐 `Runner` 的协作式取消与超时语义（见 [runner.py#L2148-L2153](../../src/core/runner.py#L2148-L2153)），跨协程取消干净利落 |
| **Windows 管道与子进程控制** | `anyio.open_process` 在 Windows 上难以直接控制 `StreamReader` 的 `limit` 缓冲，且进程树退出与 `stderr` 排空常留 `ResourceWarning` | 直接调用 `asyncio.create_subprocess_exec(..., limit=10 MiB)`，完全掌控 `stdin`/`stdout`/`stderr` 管道与四步关闭 | 借鉴 `OpenSandbox` 异步进程资源管控哲学，从根源消灭 Windows 64 KiB 截断、4 KiB 死锁与僵尸进程 |
| **可测试性与协议边界** | 离线单元测试通常需起本地端口或复杂 patch SDK 内部私有对象 | `StreamableHttpTransport` 原生支持外部注入 `httpx.AsyncClient(transport=httpx.MockTransport(...))`；`MCPServerClient` 依赖抽象 `MCPTransport` | 与 `OpenAICompatibleProvider` 保持一致的测试友好设计，AC1–AC6 达成 **100% 离线确定性验收** |
| **协议范围裁剪** | 同时包含 Server SDK、Resources、Prompts、Sampling、Roots、OAuth 2.1 与旧版双端点 SSE | 聚焦 Agent 工具调用核心子集（`initialize`、`notifications/initialized`、`ping`、`tools/list`、`tools/call`）与 `2025-03-26` Streamable HTTP | 借鉴 `openai-agents` 的务实裁剪：对服务端反向 `ping` 自动回 `{}`、其他反向请求回 `-32601`、通知静默忽略，总代码量控制在 ~1,970 行以内 |

### 2.2 Windows `ProactorEventLoop` stdio 的两大“隐形杀手”与根治方案

Windows 上 `asyncio` 默认使用 `ProactorEventLoop`（基于 IOCP 重叠 I/O），在对接本地 stdio MCP Server 子进程时存在两个高频且致命的生产坑点：

1. **坑点一：默认 64 KiB `StreamReader` 缓冲上限导致大工具响应直接崩溃**
   - **根因**：Python 标准库 `asyncio.create_subprocess_exec` 默认 `limit = 64 * 1024`（64 KiB）。MCP stdio 协议要求每条 JSON-RPC 消息为**不含嵌入式换行的单行 JSON 帧**。一旦 MCP 工具返回源码文件、数据库查询集或长日志（轻松超过 100 KiB），`await stdout.readline()` 在未遇 `\n` 时缓冲溢出会先触发 `asyncio.LimitOverrunError`，并被 `StreamReader.readline()` 包装为 `ValueError` 抛出。如果读循环未处理或未放宽阈值，客户端会永久挂死或直接崩溃。
   - **方案**：
     - [types.py#L20](../../src/mcp/types.py#L20) 将 `DEFAULT_STDIO_LIMIT_BYTES` 提升至 `10 * 1024 * 1024`（10 MiB），并在 [transport.py#L254](../../src/mcp/transport.py#L254) 透传给 `create_subprocess_exec(..., limit=self._params.limit_bytes)`。
     - 当极端响应仍超过用户自定义的 `limit_bytes` 时，[_stdout_reader_loop](../../src/mcp/transport.py#L500-L509) 立即捕获 `ValueError`，以带 `stderr_tail` 的 `MCPError` 唤醒并失败全部 `_pending` Future 后退出读循环，绝不永久挂死。
2. **坑点二：Windows 匿名管道 ~4 KiB 缓冲区写满引发父子进程双向死锁**
   - **根因**：创建子进程时若指定 `stderr=asyncio.subprocess.PIPE` 却没有持续异步读取 `proc.stderr`，Windows 匿名管道内核缓冲（通常仅 4 KiB）在子进程打印几十行启动/调试日志后即被填满。此时子进程阻塞在 `stderr.write()` 无法继续处理 `stdin` 请求，而父进程阻塞在等待 `stdout` 回包——双方形成**经典双向死锁**。
   - **方案**：
     - [StdioTransport.start()](../../src/mcp/transport.py#L269-L272) 拉起子进程后立即启动独立后台协程 `self._stderr_task = asyncio.create_task(self._drain_stderr())`。
     - [_drain_stderr()](../../src/mcp/transport.py#L470-L491) 无论 `stderr_buffer_lines` 是否为 `0` 都会持续消费直至 EOF；若单行 stderr 极端超限触及 `ValueError`，自动降级为 `await stderr.read(65536)` 按块排空，保证管道永不堵塞；正常行写入有界 `collections.deque(maxlen=stderr_buffer_lines)`，在子进程崩溃时自动注入 `MCPError.stderr_tail` 供排障。
3. **补充 Windows 专项加固**：
   - **禁止 `create_subprocess_shell`**：强制使用 `create_subprocess_exec`（[transport.py#L246](../../src/mcp/transport.py#L246)），彻底消除 Windows `cmd.exe` 引号转义注入，且避免 `kill()` 只杀死外壳 `cmd.exe` 而残留真实 Server 孤儿孙进程。
   - **合并 `os.environ` 副本**：当 `params.env` 非 `None` 时执行 `{**os.environ, **self._params.env}`（[transport.py#L242-L244](../../src/mcp/transport.py#L242-L244)），防止 Windows 子进程丢失 `PATH` / `SYSTEMROOT` / `COMSPEC` / `TEMP` 导致 Python / Node 解释器启动即崩溃。
   - **忽略 Windows 管道关闭 `OSError`**：关闭阶段 `proc.stdin.wait_closed()` 在对端已先行退出时会在 `ProactorEventLoop` 上抛出 `ConnectionResetError` / `BrokenPipeError`，故严格包裹 `contextlib.suppress(OSError)`（[transport.py#L366-L370](../../src/mcp/transport.py#L366-L370)）。

### 2.3 为何握手必须严格遵循 `initialize` → `notifications/initialized` 与失败自动回滚？

- **协议状态机约束**：MCP 规范明确要求生命周期分为三阶段：客户端发 `initialize` 请求 → 服务端返回 `protocolVersion` / `capabilities` / `serverInfo` → **客户端必须立即发送无 `id` 的 `notifications/initialized` 通知**。许多严格合规范的 MCP Server（以及本步内联测试 Server `_INLINE_STRICT_MULTIPLEX_SERVER_CODE`，见 [test_mcp.py#L180-L186](../../tests/test_mcp.py#L180-L186)）在收到 `notifications/initialized` 前会拒绝一切 `tools/list` / `tools/call` 请求（返回 JSON-RPC `-32002`）。
- **版本回传时机**：[MCPServerClient.connect()](../../src/mcp/client.py#L287-L315) 在发送 `initialize` 前先设置请求版本，在收到 `initialize` 响应后、发送 `notifications/initialized` **之前**立刻将服务端协商后的 `protocolVersion` 同步给 `self._transport.set_protocol_version(...)`，确保紧随其后的 `notifications/initialized` HTTP 请求头已携带正确的 `MCP-Protocol-Version`。
- **异常原子回滚**：握手任一步（`start`、`initialize`、`notifications/initialized`）抛出任何 `BaseException`（含 `TimeoutError` 与 `asyncio.CancelledError`），[client.py#L318-L323](../../src/mcp/client.py#L318-L323) 都会先执行 `await self.aclose()` 杀死已拉起但未就绪的子进程或关闭自建连接池后再重抛，防止半初始化状态泄漏系统句柄。

### 2.4 为何 Streamable HTTP 同时兼容 JSON 与 SSE，并严格隔离外部 `httpx.AsyncClient` 所有权？

1. **MCP `2025-03-26` Streamable HTTP 双响应模式**：新规范淘汰了旧版“独立 GET SSE 通道 + POST 通道”双端点架构，统一收口为单端点 `POST`：
   - 客户端每次 `POST` 必须声明 `Accept: application/json, text/event-stream`（[transport.py#L821](../../src/mcp/transport.py#L821)）；
   - 简单同步工具通常直接返回 `Content-Type: application/json`（单对象或 JSON-RPC 批量数组）；
   - 耗时工具或流式上报进度的服务端会升级为 `Content-Type: text/event-stream`，先通过 SSE 推送多条 `notifications/progress` / `notifications/message`，最后再发送匹配 `req_id` 的 JSON-RPC 响应。
   - 因此 [StreamableHttpTransport.request()](../../src/mcp/transport.py#L710-L736) 统一用 `async with client.stream("POST", ...)` 发起请求，既能在外部 `CancelledError` 时瞬间关闭底层 TCP/HTTP 流，又能按 `Content-Type` 零拷贝分流到 `_parse_json_response` 或 `_parse_sse_response`。
2. **会话与协议头全自动维护**：无论响应来自 `initialize`、`202 Accepted` 通知还是普通请求，[_capture_session_id](../../src/mcp/transport.py#L834-L838) 均大小写不敏感提取 `Mcp-Session-Id` 并回传；`aclose()` 时若开启 `terminate_on_close=True` 且持有会话 ID，按规范尽最大努力发送 `HTTP DELETE` 主动释放服务端会话内存（容忍 `404`/`405` 与网络错误）。
3. **连接池所有权隔离（借鉴 `OpenAICompatibleProvider`）**：通过 `self._owns_client = client is None`（[transport.py#L622](../../src/mcp/transport.py#L622)）区分所有权。生产中多个 MCP 客户端可共享一个外部 `httpx.AsyncClient` 连接池，离线测试则注入 `httpx.MockTransport` 客户端——`aclose()` 绝不误关外部客户端，避免破坏兄弟协程或测试断言。

### 2.5 为何默认 `strict_json_schema=False`、保守风控默认值及超时分层 `+1.0s`？

1. **为何 `strict_json_schema` 默认为 `False`？**
   - 本地 `@function_tool` 由我们自己的 Python 类型签名生成，默认 `strict_json_schema=True` 可以安全满足 OpenAI Strict Mode 全部苛刻要求（所有对象 `additionalProperties: false`、所有属性必填、`default` 剥离等）。
   - 然而外部第三方 MCP Server 的 `inputSchema` 极其多样，普遍包含可选参数、`additionalProperties: true`（例如 [_demo_mcp_server.py#L48](../../examples/_demo_mcp_server.py#L48) 中的 `lookup_weather`）、自由 `dict` 或不规范嵌套结构。强行跑 `ensure_strict_json_schema()` 会大面积抛 `UserError` 或破坏服务端参数语义。
   - [adapter.py#L146](../../src/mcp/adapter.py#L146) 与 [adapter.py#L160](../../src/mcp/adapter.py#L160) 默认透传原始 Schema 并令 `ToolSpec.strict_json_schema = False`。配合 Step 1 已有的 [to_openai_tool_schema](../../src/core/tool.py#L285-L286)（`if include_strict and spec.strict_json_schema:`），即使 `Runner(include_strict_tool_flag=True)` 也不会向 LLM 下发 `"strict": true`，同时仍允许开发者对规范 Server 显式传入 `strict_json_schema=True`。
2. **为何默认 `risk="exec_sandbox"` 与 `idempotency="non_idempotent"`？**
   - 外部 MCP Server 属于不可信或未知副作用边界（可能写数据库、发 HTTP、改文件）。默认 `risk="exec_sandbox"` 可让 `Runner` 自动对其**串行执行**（防止同类工具并发竞态）并受 `RiskTieredToolGuardrail` 治理；默认 `idempotency="non_idempotent"` 则保护 Step 6 WAL 崩溃恢复绝不擅自重放。对确认为纯读的工具（如 `lookup_weather`），调用方通过 `risk_overrides={"lookup_weather": "read_only"}` 即可精准解锁 `asyncio.gather` 真并发。
3. **为何内部 RPC 超时采用 `max(client.default_timeout_sec, ctx.config.tool_timeout_sec + 1.0)`？**
   - 见 [_make_mcp_tool_handler](../../src/mcp/adapter.py#L52-L56)：当 MCP 工具在 `Runner` 内运行时，外层有 `asyncio.wait_for(spec.handler(...), timeout=ctx.config.tool_timeout_sec)`（[runner.py#L2148-L2151](../../src/core/runner.py#L2148-L2151)）。
   - 如果内部 `client.call_tool` 先于 `Runner` 超时，抛出的将是普通 `MCPError`，导致 `Runner` 无法识别为 `ToolTimeoutError`、Trace 丢失 `timed_out=True` 标记；同时如果用户把 `RunConfig.tool_timeout_sec` 调大到 120s 却被 `client.default_timeout_sec=30s` 截断，也会违背直觉。
   - 取 `max(client.default_timeout_sec, ctx.config.tool_timeout_sec + 1.0)` 一举两得：**永远保证 `Runner.wait_for` 先触发标准 `ToolTimeoutError` 并通过取消协程干净回收底层 `_pending` 或 HTTP 流**，又允许调大 `RunConfig.tool_timeout_sec` 生效。

### 2.6 为何坚持无状态 `Agent` 不持有连接，而由 `MCPToolkit` 外部托管？

- **与 `openai-agents` 的关键差异**：`openai-agents` 在 `Agent(mcp_servers=[...])` 上直接挂载 `MCPServer` 连接引用，导致 `Agent` 既承担声明式配置又耦合进程/网络句柄。
- **Open-Agent 的架构红线**：本项目的 `Agent` 是纯声明式无状态数据对象（见 [types.py#L289-L304](../../src/core/types.py#L289-L304)），支撑并发多请求共享同一 `Agent` 定义、Handoff 自由切换以及 Step 6 的 `RunSnapshot` 持久化暂停与跨进程恢复。
- 通过 `async with MCPToolkit(clients=[...]) as toolkit:` 将连接生命周期显式外置于运行作用域边界，向 `Agent` 仅注入不可变 `ToolSpec` 列表（`tools=toolkit.tools`），既保持 `src/core/` 零污染，又通过 `MCPToolkit` 提供了多 Server 合并、跨 Server 重名 Fail-Fast 与原子回滚保护。

---

## 3. 文件变更地图与推荐阅读顺序

### 3.1 推荐阅读路线（自底向上，约 45–60 分钟完整掌握）

```text
第 1 站：规格基线与数据模型（8 min）
  step3_spec.md -> src/mcp/types.py -> src/mcp/__init__.py

第 2 站：双传输层并发与 Windows 防死锁核心（18 min）
  src/mcp/transport.py (先看辅助函数与 MCPTransport -> 再细读 StdioTransport -> 再读 StreamableHttpTransport)

第 3 站：单 Server 协议状态机与多内容块解析（10 min）
  src/mcp/client.py

第 4 站：ToolSpec 无侵入适配与 MCPToolkit 原子托管（10 min）
  src/mcp/adapter.py (对照 src/core/tool.py#L278-L287 与 src/core/runner.py#L2119-L2171)

第 5 站：纯标准库 Demo Server、示例与 21 项全离线验收测试（14 min）
  examples/_demo_mcp_server.py -> examples/03_mcp_client.py -> tests/test_mcp.py
```

### 3.2 文件与核心符号精确行号索引

> 以下全部行号均经逐行 `read_file` 实地核实；同时经核查，`src/core/` 与 `src/providers/` 在 Step 3 中保持 **0 修改**。

| 序号 | 文件路径（可点击跳转） | 变更类型 | 总行数 | 核心类 / 函数与精确行号 |
| :---: | :--- | :---: | :---: | :--- |
| 1 | [step3_spec.md](../../docs/specs/step3_spec.md#L1-L729) | 规格基线 | 729 | 目标与边界 ([L11-L29](../../docs/specs/step3_spec.md#L11-L29)) · 契约设计 ([L49-L620](../../docs/specs/step3_spec.md#L49-L620)) · AC1–AC6 ([L691-L729](../../docs/specs/step3_spec.md#L691-L729)) |
| 2 | [src/mcp/types.py](../../src/mcp/types.py#L1-L226) | 新增 | 226 | 协议常量 ([L18-L26](../../src/mcp/types.py#L18-L26)) · `MCPError` ([L29-L68](../../src/mcp/types.py#L29-L68)) · `StdioServerParams` ([L71-L112](../../src/mcp/types.py#L71-L112)) · `StreamableHttpServerParams` ([L115-L143](../../src/mcp/types.py#L115-L143)) · `MCPToolDefinition` ([L146-L162](../../src/mcp/types.py#L146-L162)) · `MCPCallResult` ([L165-L179](../../src/mcp/types.py#L165-L179)) · `MCPToolFilter` ([L182-L226](../../src/mcp/types.py#L182-L226)) |
| 3 | [src/mcp/transport.py](../../src/mcp/transport.py#L1-L914) | 新增 | 914 | JSON-RPC 辅助 ([L29-L105](../../src/mcp/transport.py#L29-L105)) · `MCPTransport` ([L108-L168](../../src/mcp/transport.py#L108-L168)) · `StdioTransport` ([L171-L594](../../src/mcp/transport.py#L171-L594)) · `StreamableHttpTransport` ([L596-L914](../../src/mcp/transport.py#L596-L914)) |
| 4 | [src/mcp/client.py](../../src/mcp/client.py#L1-L502) | 新增 | 502 | `_estimate_binary_bytes` ([L37-L49](../../src/mcp/client.py#L37-L49)) · `_render_mcp_content` ([L52-L99](../../src/mcp/client.py#L52-L99)) · `MCPServerClient` ([L102-L502](../../src/mcp/client.py#L102-L502)) · `connect` ([L268-L323](../../src/mcp/client.py#L268-L323)) · `list_tools` ([L325-L419](../../src/mcp/client.py#L325-L419)) · `call_tool` ([L421-L487](../../src/mcp/client.py#L421-L487)) |
| 5 | [src/mcp/adapter.py](../../src/mcp/adapter.py#L1-L336) | 新增 | 336 | `_make_mcp_tool_handler` ([L27-L66](../../src/mcp/adapter.py#L27-L66)) · `mcp_tools_to_specs` ([L69-L164](../../src/mcp/adapter.py#L69-L164)) · `MCPToolkit` ([L167-L336](../../src/mcp/adapter.py#L167-L336)) |
| 6 | [src/mcp/\_\_init\_\_.py](../../src/mcp/__init__.py#L1-L44) | 新增 | 44 | 17 个公开导出符号与 `__all__` ([L9-L44](../../src/mcp/__init__.py#L9-L44)) |
| 7 | [examples/_demo_mcp_server.py](../../examples/_demo_mcp_server.py#L1-L314) | 新增 | 314 | `_TOOLS` ([L28-L91](../../examples/_demo_mcp_server.py#L28-L91)) · `_write_json_line` ([L94-L100](../../examples/_demo_mcp_server.py#L94-L100)) · `_emit_startup_stderr` ([L103-L111](../../examples/_demo_mcp_server.py#L103-L111)) · `_call_builtin_tool` ([L114-L161](../../examples/_demo_mcp_server.py#L114-L161)) · `_handle_request` ([L164-L256](../../examples/_demo_mcp_server.py#L164-L256)) · `main` ([L259-L310](../../examples/_demo_mcp_server.py#L259-L310)) |
| 8 | [examples/03_mcp_client.py](../../examples/03_mcp_client.py#L1-L195) | 新增 | 195 | `_OfflineScriptedProvider` ([L33-L90](../../examples/03_mcp_client.py#L33-L90)) · `_run_with_provider` ([L93-L168](../../examples/03_mcp_client.py#L93-L168)) · `main` ([L171-L191](../../examples/03_mcp_client.py#L171-L191)) |
| 9 | [tests/test_mcp.py](../../tests/test_mcp.py#L1-L1898) | 新增 | 1898 | 3 套内联测试 Server ([L77-L258](../../tests/test_mcp.py#L77-L258)) · 3 个离线替身 ([L261-L401](../../tests/test_mcp.py#L261-L401)) · 21 个离线验收测试 ([L409-L1898](../../tests/test_mcp.py#L409-L1898)) |
| — | [src/core/tool.py](../../src/core/tool.py#L278-L287) · [src/core/runner.py](../../src/core/runner.py#L2119-L2588) | 零修改对接 | — | `to_openai_tool_schema` ([L278-L287](../../src/core/tool.py#L278-L287)) · `_invoke_tool_with_timeout` ([L2119-L2171](../../src/core/runner.py#L2119-L2171)) · `_execute_function_tools` ([L2368-L2588](../../src/core/runner.py#L2368-L2588)) |

---

## 4. 逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解

### 4.1 `src/mcp/types.py` — 协议常量、受控异常与不可变数据模型

模块定位：位于 `src/mcp/` 最底层，仅依赖 Python 标准库与 `src.core.exceptions.AgentRuntimeError`（[types.py#L1-L15](../../src/mcp/types.py#L1-L15)），为整个 MCP 包定义协议常量、统一异常和参数校验数据结构。

#### 4.1.1 常量、类字段与状态变量一览表

| 归属作用域 | 名称 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| 模块常量 ([L18](../../src/mcp/types.py#L18)) | `MCP_PROTOCOL_VERSION` | `str` | 默认协商 MCP 协议版本 `"2025-03-26"` | 模块加载时固定，只读 |
| 模块常量 ([L20](../../src/mcp/types.py#L20)) | `DEFAULT_STDIO_LIMIT_BYTES` | `int` | `StreamReader` 默认单行上限 `10 * 1024 * 1024`（10 MiB） | 模块加载时固定，突破 `asyncio` 64 KiB 默认值 |
| 模块常量 ([L22](../../src/mcp/types.py#L22)) | `DEFAULT_STDERR_BUFFER_LINES` | `int` | `stderr` 环形诊断缓冲默认保留行数 `100` | 模块加载时固定 |
| 模块常量 ([L24](../../src/mcp/types.py#L24)) | `DEFAULT_REQUEST_TIMEOUT_SEC` | `float` | 单次 JSON-RPC 请求默认超时 `30.0` 秒 | 模块加载时固定 |
| 模块常量 ([L26](../../src/mcp/types.py#L26)) | `DEFAULT_CLOSE_TIMEOUT_SEC` | `float` | stdio 关闭等待优雅退出默认超时 `5.0` 秒 | 模块加载时固定 |
| `MCPError` ([L60-L63](../../src/mcp/types.py#L60-L63)) | `code` / `data` / `server_name` / `stderr_tail` | `int \| None` / `Any` / `str \| None` / `tuple[str, ...]` | 错误码（JSON-RPC 码或 HTTP 状态码）、附加载荷、服务端逻辑名、子进程 `stderr` 尾部日志元组 | 构造时初始化；`server_name` 可在 `MCPServerClient` 捕获传播时按需补齐（当为 `None` 时） |
| `StdioServerParams` ([L87-L94](../../src/mcp/types.py#L87-L94)) | `command`, `args`, `env`, `cwd`, `encoding`, `limit_bytes`, `stderr_buffer_lines`, `close_timeout_sec` | 见源码字段注解 | 本地子进程可执行文件、参数元组、附加环境变量、工作目录、编码(`utf-8`)、缓冲上限、stderr 保留行数、关闭超时 | `frozen=True`；`__post_init__` 中校验合法性并将 `args` 冻结为 `tuple`、`env` 浅拷贝为独立 `dict` |
| `StreamableHttpServerParams` ([L127-L131](../../src/mcp/types.py#L127-L131)) | `url`, `headers`, `timeout_sec`, `connect_timeout_sec`, `terminate_on_close` | `str`, `Mapping[str, str]`, `float`, `float`, `bool` | 远程统一端点 URL、自定义请求头（如鉴权）、读写总超时(`30.0`)、建连超时(`15.0`)、关闭是否发 `DELETE`(`True`) | `frozen=True`；`__post_init__` 中校验非空与正超时，并将 `headers` 拷贝隔离 |
| `MCPToolDefinition` ([L157-L162](../../src/mcp/types.py#L157-L162)) | `name`, `description`, `input_schema`, `annotations` | `str`, `str`, `dict[str, Any]`, `dict[str, Any]` | MCP 原始工具名、功能描述、入参 JSON Schema 副本、服务端元数据注解 | 由 `MCPServerClient.list_tools()` 构建并缓存，直至 `force_refresh` 或 `aclose()` |
| `MCPCallResult` ([L176-L179](../../src/mcp/types.py#L176-L179)) | `content`, `text`, `is_error`, `structured_content` | `tuple[dict[str, Any], ...]`, `str`, `bool`, `dict[str, Any] \| None` | 原始内容块元组（深拷贝）、聚合可读文本、`isError` 业务错标记、可选结构化载荷 | 由 `MCPServerClient.call_tool()` 构造返回，不可变 |
| `MCPToolFilter` ([L191-L192](../../src/mcp/types.py#L191-L192)) | `allowlist`, `denylist` | `frozenset[str] \| None`, `frozenset[str]` | 白名单集合（`None` 不限，空集全拒）与黑名单集合（优先于白名单） | 冻结不可变，用于过滤原始 MCP 工具名 |

#### 4.1.2 核心类与方法逐一剖析

1. **`MCPError.__init__`**（[types.py#L42-L68](../../src/mcp/types.py#L42-L68)）
   - **输入 / 行为**：接收 `message` 及关键字参数 `code`、`data`、`server_name`、`stderr_tail`。将 `stderr_tail` 规整为 `tuple(stderr_tail)` 完整保存在实例属性上，但在拼接异常消息 `full_message` 时**仅截取最近 5 行**（`self.stderr_tail[-5:]`）并用 `" | "` 连接成 `[stderr_tail: ...]` 后缀。
   - **工程意义**：既保留完整 `stderr_tail`（最多 100 行）供程序化排查，又防止异常被 `Runner` 转为 `Tool error (...): {exc}` 回填给 LLM 时把大量子进程启动日志灌爆上下文窗口。
2. **`StdioServerParams.__post_init__`**（[types.py#L96-L112](../../src/mcp/types.py#L96-L112)）
   - **逻辑分支**：依次检查 `command.strip()` 非空、`limit_bytes > 0`、`stderr_buffer_lines >= 0`（允许 `0` 表示只排空不缓存）、`close_timeout_sec > 0`，违规即抛 `ValueError`；随后通过 `object.__setattr__` 将 `args` 转为 `tuple`、将 `env` 复制为新 `dict`，防止调用方构造后修改外部 `list`/`dict` 污染配置。
3. **`StreamableHttpServerParams.__post_init__`**（[types.py#L133-L143](../../src/mcp/types.py#L133-L143)）
   - **逻辑分支**：校验 `url.strip()` 非空及 `timeout_sec > 0 and connect_timeout_sec > 0`，并拷贝隔离 `headers`。
4. **`MCPToolFilter.from_iterables` 与 `allows`**（[types.py#L194-L226](../../src/mcp/types.py#L194-L226)）
   - **关键不变量**：`allowlist=None` 表示“未启用白名单”，而 `allowlist=[]` 会转为 `frozenset()`（非 `None`），从而在 `allows()` 中命中 `self.allowlist is not None and tool_name not in self.allowlist` 返回 `False`（**显式空白名单 = 拒绝全部工具**，防范误把空列表当“全放行”的安全漏洞）；随后再判 `tool_name not in self.denylist`，确保黑名单优先级始终高于白名单。

---

### 4.2 `src/mcp/transport.py` — JSON-RPC 2.0 `stdio` 与 Streamable HTTP 双传输层

模块定位：Step 3 复杂度最高、最核心的并发与网络基础设施（914 行），向上提供统一抽象 [MCPTransport](../../src/mcp/transport.py#L108-L168)，向下落地 [StdioTransport](../../src/mcp/transport.py#L171-L594) 与 [StreamableHttpTransport](../../src/mcp/transport.py#L596-L914)。

#### 4.2.1 核心状态变量与字段一览表

| 所属类 | 变量名 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `StdioTransport` ([L190-L203](../../src/mcp/transport.py#L190-L203)) | `_params` | `StdioServerParams` | 子进程启动与管道安全配置 | 构造时绑定，只读 |
| `StdioTransport` | `_proc` | `asyncio.subprocess.Process \| None` | 底层子进程句柄 | `start()` 创建并赋值；`aclose()` 后**有意保留引用**以使 `pid` 与 `returncode` 退出后仍可审计 |
| `StdioTransport` | `_stdout_task` / `_stderr_task` | `asyncio.Task[None] \| None` | 后台 stdout 读分发任务与 stderr 持续排空任务 | `start()` 创建并命名（含 PID）；`aclose()` 回收后置 `None` |
| `StdioTransport` | `_write_lock` | `asyncio.Lock` | `stdin` 写入互斥锁，防止并发请求/反向应答交错写坏 JSON 帧 | 构造时初始化；每次 `_write_message()` 持有直至 `drain()` 完成 |
| `StdioTransport` | `_pending` | `dict[int, tuple[asyncio.Future[dict[str, Any]], str]]` | 在途请求路由表：`req_id -> (Future, method)` | `request()` 发包前注册；`_dispatch_stdout_message` 弹出完成，或在 `request()` `finally` / `_fail_all_pending()` 中清理 |
| `StdioTransport` | `_next_id` | `int` | 单调递增 JSON-RPC 请求 ID 计数器 | 初始 `0`，每次 `request()` 原子自增（单事件循环线程无需锁） |
| `StdioTransport` | `_stderr_buffer` | `deque[str]` | 有界环形 `stderr` 诊断日志缓冲（`maxlen=stderr_buffer_lines`） | `_drain_stderr()` 持续追加；超 `maxlen` 自动淘汰最旧行 |
| `StdioTransport` | `_started` / `_closed` | `bool` | 启动标志与关闭终态标志（单向不可逆） | `start()` 置 `_started=True`；`aclose()` 置 `_closed=True, _started=False`，关闭后禁止重连 |
| `StreamableHttpTransport` ([L620-L628](../../src/mcp/transport.py#L620-L628)) | `_params` | `StreamableHttpServerParams` | 远程端点 URL、请求头与超时配置 | 构造时绑定 |
| `StreamableHttpTransport` | `_owns_client` | `bool` | 是否拥有底层 `httpx.AsyncClient` 关闭权（`client is None`） | 构造时固定；`aclose()` 仅当 `True` 时关闭 `_client` |
| `StreamableHttpTransport` | `_client` | `httpx.AsyncClient \| None` | 底层异步 HTTP 客户端 | 外部注入或 `start()` 惰性创建 |
| `StreamableHttpTransport` | `_session_id` | `str \| None` | 从 HTTP 响应头捕获的 `Mcp-Session-Id` | `_capture_session_id()` 在任意响应中动态更新 |
| `StreamableHttpTransport` | `_protocol_version` | `str \| None` | 请求头回传的 `MCP-Protocol-Version` | 由 `set_protocol_version()` 写入（`connect()` 握手前后更新） |
| `StreamableHttpTransport` | `_next_id` / `_started` / `_closed` | `int` / `bool` / `bool` | 请求 ID 计数器、启动与关闭终态标志 | 同 `StdioTransport` 单向生命周期 |

#### 4.2.2 公共 JSON-RPC 辅助函数拆解

1. **`_is_matching_req_id(msg_id, req_id)`**（[transport.py#L29-L31](../../src/mcp/transport.py#L29-L31)）
   - **逻辑**：`return not isinstance(msg_id, bool) and msg_id == req_id`。
   - **避坑**：Python 中 `bool` 是 `int` 子类（`True == 1`、`False == 0`），显式排除 `bool` 防止服务端非法返回 `"id": true` 误命中 `req_id=1`。
2. **`_extract_jsonrpc_result(msg, *, method, stderr_tail=())`**（[transport.py#L34-L84](../../src/mcp/transport.py#L34-L84)）
   - **分支拆解**：
     - 存在非 `None` 的 `msg["error"]`：兼容标准对象 `{"code", "message", "data"}` 与非对象异常格式，严格过滤 `code` 排除 `bool`，抛带 `code`/`data`/`stderr_tail` 的 `MCPError`。
     - 缺失 `"result"` 键：抛 `MCPError`。
     - `result is None`：规整返回 `{}`（兼容部分宽松实现）。
     - `result` 非 `dict`：抛 `MCPError`（MCP 规范要求 `result` 必为 JSON 对象）；合法时返回浅拷贝 `dict(result)`。
3. **`_find_matching_jsonrpc_response(parsed, *, req_id)`**（[transport.py#L87-L105](../../src/mcp/transport.py#L87-L105)）
   - **分支拆解**：同时接受单字典或 JSON-RPC 2.0 批量数组（`list`），遍历筛选满足 `"id" in item and "method" not in item and _is_matching_req_id(item.get("id"), req_id)` 的条目，天然跳过批量体或 SSE 中的通知（无 `"id"`）与反向请求（有 `"method"`）。

#### 4.2.3 `StdioTransport` 核心方法逐一拆解

1. **`start()`**（[transport.py#L230-L276](../../src/mcp/transport.py#L230-L276)）
   - **逻辑分支**：若 `_closed` 抛 `MCPError`（防止复用已销毁传输）；若 `_started` 幂等返回；合并 `os.environ` 后以 `create_subprocess_exec(..., limit=limit_bytes)` 启动子进程；将 `OSError`（如可执行文件不存在）封装为 `MCPError`；若三管道任一为 `None` 则强杀回收并报错；最后赋值 `_proc`、`_started=True` 并立即拉起带 PID 名称的 `_stderr_task` 与 `_stdout_task`。
2. **`request(method, params=None, *, timeout_sec=None)`**（[transport.py#L278-L328](../../src/mcp/transport.py#L278-L328)）
   - **核心并发顺序（极其关键）**：
     1. `_ensure_active_for_io()` 快速检测子进程与 `_stdout_task` 存活。
     2. 分配 `req_id` 并**先在 `self._pending[req_id] = (fut, method)` 占位，再调用 `await self._write_message(payload)`**（[L307-L311](../../src/mcp/transport.py#L307-L311)）。这根除了高速本地子进程在 `stdin.drain()` 返回前就把响应写回 `stdout`、导致读协程查表扑空的竞态漏洞。
     3. 若传入 `timeout_sec`，经 `asyncio.wait_for(fut, timeout=timeout_sec)` 等待，将 `TimeoutError` 转为带 `stderr_tail` 的 `MCPError`；`asyncio.CancelledError` 不做捕获，经 `finally` 清理后原样传播。
     4. **`finally` 卫生处理**（[L324-L328](../../src/mcp/transport.py#L324-L328)）：无条件 `self._pending.pop(req_id, None)` 防止内存与悬挂 Future 泄漏；并且当 `not completed_normally and fut.done() and not fut.cancelled()` 时主动读取 `_ = fut.exception()`，消除超时/取消瞬间与读循环 `set_exception` 竞态引发的 `"Future exception was never retrieved"` 运行时告警。
3. **`notify(method, params=None)`**（[transport.py#L330-L348](../../src/mcp/transport.py#L330-L348)）
   - **行为**：确认连接存活后构造不含 `"id"` 的 JSON-RPC 2.0 字典，通过 `_write_message` 写入 `stdin` 并刷新，不注册 `_pending`。
4. **`aclose()`**（[transport.py#L350-L413](../../src/mcp/transport.py#L350-L413)）
   - **四步递进清理 + 取消兜底**：
     - **入口幂等与在途清理**（[L352-L358](../../src/mcp/transport.py#L352-L358)）：若已 `_closed` 直接返回；否则置 `_closed=True, _started=False` 并立即用 `_fail_all_pending` 唤醒全部在途 `request()`，防止调用方无限等待。
     - **步骤 1：优雅关 `stdin`**（[L365-L370](../../src/mcp/transport.py#L365-L370)）：`proc.stdin.close()` + `await proc.stdin.wait_closed()`（双 `suppress(OSError)` 规避 Windows 管道已断报错），向子进程发出 EOF。
     - **步骤 2：等待 → `terminate()` → `kill()` 递进终止**（[L373-L390](../../src/mcp/transport.py#L373-L390)）：先等 `close_timeout_sec`；超时则 `proc.terminate()` 并最多再等 `min(2.0, close_timeout_sec)`；仍未退出则 `proc.kill()` + `await proc.wait()`。
     - **步骤 3（`finally`）：取消兜底同步强杀**（[L392-L395](../../src/mcp/transport.py#L392-L395)）：即便 `aclose()` 在 `wait_for` 阶段自身被外部取消（`CancelledError`），`finally` 中若 `proc.returncode is None` 仍立即同步 `proc.kill()`。
     - **步骤 4（`finally`）：Task 回收与进程句柄收尾**（[L397-L413](../../src/mcp/transport.py#L397-L413)）：若子进程已退出先给 0.2s 让 `_stdout_task`/`_stderr_task` 自然读到 EOF 结束；未结束的 task 执行 `cancel()` 并统一 `await asyncio.gather(*tasks, return_exceptions=True)`；若前面是取消路径的同步 `kill()` 导致 `returncode` 尚未回填，再补一次 `wait_for(proc.wait(), timeout=1.0)` 确保 OS 句柄完全释放，从而实现 0 僵尸进程与 0 `ResourceWarning`。
5. **内部支撑方法**：
   - **`_ensure_active_for_io()` 与 `_wait_stderr_briefly()`**（[L415-L434](../../src/mcp/transport.py#L415-L434)）：除检查 `_proc.returncode` 外，还检查 `_stdout_task.done()`（防止帧超限读循环提前退出后后续请求误等）；发现进程已退时短等 `_stderr_task` 最多 0.1s，确保崩溃日志已落入 `_stderr_buffer`。
   - **`_write_message(payload)`**（[L436-L460](../../src/mcp/transport.py#L436-L460)）：**先在锁外完成 `json.dumps(..., separators=(",", ":")) + "\n"` 编码**减少持锁时长；进入 `async with self._write_lock` 后二次校验 `self._closed or proc.stdin.is_closing()`（防止等锁期间 `aclose()` 已关流），写入并 `drain()`，把 `OSError` 转为带 `stderr_tail` 的 `MCPError`。
   - **`_drain_stderr()`**（[L470-L491](../../src/mcp/transport.py#L470-L491)）：持续 `readline()` 至 `b""`；遇单行超 `limit_bytes` 的 `ValueError` 自动切换 `stderr.read(65536)` 排空防死锁；仅当 `stderr_buffer_lines > 0` 时解码追加环形缓冲。
   - **`_stdout_reader_loop()` 与 `_dispatch_stdout_message()`**（[L493-L593](../../src/mcp/transport.py#L493-L593)）：
     - 遇 `ValueError`（帧超限）/ `OSError` / EOF（`not raw_line`）：短等 stderr 后调用 `_fail_all_pending(MCPError(...))` 并退出循环。
     - 遇空白行、非 JSON 启动杂音（`JSONDecodeError`）或非字典 JSON：容错 `continue` 不崩读循环。
     - 分派三类合法 JSON 字典：
       - **响应（`has_id and not has_method`）**：排除非 `int` 与 `bool` 的 `id`，从 `_pending` 弹出 `(fut, method)`，校验未 `done()` 后经 `_extract_jsonrpc_result` 写入结果或异常；
       - **服务端反向请求（`has_id and has_method`）**：`method == "ping"` 自动回 `{}`，其余按 JSON-RPC 规范回 `-32601 Method not found`（写失败时 `suppress(MCPError)` 不崩读循环）；
       - **服务端通知（无 `id`）**：静默忽略。

#### 4.2.4 `StreamableHttpTransport` 核心方法逐一拆解

1. **`start()`**（[transport.py#L658-L675](../../src/mcp/transport.py#L658-L675)）：禁止重启已关闭实例；幂等；未注入外部 `client` 时按 `timeout_sec` 与 `connect_timeout_sec` 惰性创建 `httpx.AsyncClient`。
2. **`request(method, params=None, *, timeout_sec=None)`**（[transport.py#L677-L742](../../src/mcp/transport.py#L677-L742)）：
   - 构造 JSON-RPC 请求与协议头（含业务头、`Content-Type`、`Accept`、`MCP-Protocol-Version`、`Mcp-Session-Id`）；
   - 通过 `async with client.stream("POST", ...)` 发起流式请求——一旦外部取消，离开上下文即立刻断开底层连接；
   - 第一时间 `_capture_session_id(resp.headers)`（即使非 200 也捕获，覆盖服务端在首包下发 Session ID 的场景）；
   - 非 `200`/`201` 状态码读取错误体前 400 字符抛带 `code=resp.status_code` 的 `MCPError`；
   - 剥离 `Content-Type` 的 `; charset=...` 参数后路由：`application/json` 或 `*+json` → `_parse_json_response`；`text/event-stream` → `_parse_sse_response`；其余抛 `MCPError`；
   - `httpx.TimeoutException` 与 `httpx.HTTPError` 转为 `MCPError`；`asyncio.CancelledError` 直接穿透。
3. **`notify(method, params=None)`**（[transport.py#L744-L781](../../src/mcp/transport.py#L744-L781)）：`POST` 发送无 `id` 通知，捕获 `Mcp-Session-Id`，接受任意 `2xx`（兼容标准 `202 Accepted`、`200 OK`、`204 No Content`），非 2xx 抛带状态码的 `MCPError`。
4. **`aclose()`**（[transport.py#L783-L808](../../src/mcp/transport.py#L783-L808)）：幂等；若 `terminate_on_close and _session_id and client and not client.is_closed`，发送带认证/版本/会话头（不含 `Content-Type`/`Accept`）的 `HTTP DELETE`（超时上限 `min(5.0, timeout_sec)`，`suppress(httpx.HTTPError)`）；`finally` 中**严格按 `self._owns_client` 决定是否调用 `await client.aclose()`**。
5. **`_parse_sse_response(resp, *, req_id, method)`**（[transport.py#L862-L914](../../src/mcp/transport.py#L862-L914)）：
   - 逐行消费 `resp.aiter_lines()` 并去除行尾 `\r`（兼容 CRLF）；
   - 跳过 `:` 注释/保活行及非 `data:` 控制行（如 `event:`、`id:`、`retry:`）；
   - 对 `data:` 行切片 `line[5:]` 并按 WHATWG SSE 规范剥离最多 1 个前导空格后存入 `data_lines`；
   - 遇空行 `""` 或流结束 EOF（兼容未补尾部空行的服务端）时调用闭包 `_flush_event()`：用 `"\n"` 拼接多行 `data:` → `json.loads` → `_find_matching_jsonrpc_response`（自动跳过通知与非目标 `id`）→ 命中则 `_extract_jsonrpc_result` 返回。
   - **极关键细节**（[L895](../../src/mcp/transport.py#L895) 与 [L909](../../src/mcp/transport.py#L909)）：判断 `if result is not None:` 而非 `if result:`，避免把合法的空结果字典 `{}`（如 `ping` 响应）误判为 falsy 而丢失！
   - 若到达 EOF 仍未命中 `req_id`，抛出明确错误信息 `"MCP SSE stream ended without response for id=..."`。

---

### 4.3 `src/mcp/client.py` — 单 Server 协议状态机、分页缓存与多内容块规整

模块定位：位于 `transport.py` 与 `adapter.py` 之间（502 行），封装面向单个 MCP Server 的握手协商、工具分页发现、本地缓存与多内容块工具调用契约。

#### 4.3.1 常量与类核心状态变量一览表

| 归属作用域 | 名称 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| 模块常量 ([L34](../../src/mcp/client.py#L34)) | `_MAX_TOOL_LIST_PAGES` | `int` | `tools/list` 分页最大页数保护上限 `100` | 模块加载时固定，防服务端无限游标死循环 |
| `MCPServerClient` ([L137-L143](../../src/mcp/client.py#L137-L143)) | `_transport`, `_name`, `_client_name`, `_client_version`, `_requested_protocol_version`, `_default_timeout_sec` | 对应构造参数类型 | 底层传输、客户端逻辑名、握手上报信息、请求协议版本、默认 RPC 超时 | 构造时校验 `default_timeout_sec > 0` 并绑定，运行期不变 |
| `MCPServerClient` ([L142](../../src/mcp/client.py#L142)) | `_protocol_version` | `str` | 当前生效的 MCP 协议版本 | 初始等于请求版本；`connect()` 收到服务端 `protocolVersion` 后更新并回传给 `_transport` |
| `MCPServerClient` ([L145-L146](../../src/mcp/client.py#L145-L146)) | `_connected` / `_closed` | `bool` | 握手完成标志 / 已关闭终态标志 | `connect()` 末尾置 `_connected=True`；`aclose()` 置 `_closed=True, _connected=False` |
| `MCPServerClient` ([L147-L149](../../src/mcp/client.py#L147-L149)) | `_init_result`, `_server_info`, `_server_capabilities` | `dict[str, Any] \| None` / `dict[str, Any]` | 握手返回结果、服务端元信息与能力声明缓存 | `connect()` 深拷贝留存；只读属性对外返回 `copy.deepcopy` 防止外部篡改 |
| `MCPServerClient` ([L151](../../src/mcp/client.py#L151)) | `_tools_cache` | `list[MCPToolDefinition] \| None` | `tools/list` 分页聚合后的本地缓存 | 首次 `list_tools()` 或 `force_refresh=True` 完整翻页成功后写入；`aclose()` 清空为 `None` |

#### 4.3.2 核心函数与方法逐一拆解

1. **`_estimate_binary_bytes(raw_data)`**（[client.py#L37-L49](../../src/mcp/client.py#L37-L49)）
   - **逻辑**：对 `bytes`/`bytearray` 直接返回 `len`；对字符串先尝试 `base64.b64decode(stripped, validate=True)` 精确计算原始二进制字节数，若非标准 base64 则平滑回退为 `len(stripped.encode("utf-8"))`，绝不因脏数据抛异常。
2. **`_render_mcp_content(content, *, structured_content=None)`**（[client.py#L52-L99](../../src/mcp/client.py#L52-L99)）
   - **五类内容块分支**：
     - `type == "text"`：提取非空文本。
     - `type == "resource"`：若 `resource.text` 为字符串取其正文；若为二进制 `resource.blob` 生成紧凑占位 `[resource uri=... mime=... bytes=...]`；结构残缺时回退 `json.dumps`。
     - `type in ("image", "audio")`：生成 `[image mime=... bytes=...]` / `[audio mime=... bytes=...]`，**彻底阻止数 MB base64 原始编码涌入 LLM 上下文消耗巨额 Token**。
     - 其他未知块类型：`json.dumps(block, ensure_ascii=False)` 兜底不丢信息。
     - **聚合与回落**：所有非空片段以 `"\n"` 拼接；若结果为空且存在 `structured_content` 字典，序列化 `structured_content` 作为 `text` 返回。
3. **工厂方法 `from_stdio()` 与 `from_streamable_http()`**（[client.py#L153-L222](../../src/mcp/client.py#L153-L222)）
   - **细节**：`from_streamable_http` 若未显式传 `default_timeout_sec`，自动沿用 `params.timeout_sec`（[L212-L214](../../src/mcp/client.py#L212-L214)），消除双处超时配置不一致的隐患。
4. **`connect()`**（[client.py#L268-L323](../../src/mcp/client.py#L268-L323)）
   - **顺序与回滚语义**：
     - 已关闭 → 抛带 `server_name` 的 `MCPError`；已连接 → 幂等返回 `_init_result` 深拷贝。
     - `try` 内严格按序：`start()` → `set_protocol_version(requested)` → `request("initialize")` → 协商更新 `protocolVersion` 与 `_server_info`/`_server_capabilities` → `notify("notifications/initialized")` → `_connected = True`。
     - `except BaseException as exc`：为缺失 `server_name` 的 `MCPError` 补齐归属 Server 标识 → **调用 `await self.aclose()` 彻底回滚清理已拉起子进程或连接池** → 原样 `raise`（绝不吞 `CancelledError`）。
5. **`list_tools(force_refresh=False)`**（[client.py#L325-L419](../../src/mcp/client.py#L325-L419)）
   - **核心逻辑与死循环防护**：
     - 校验 `_require_connected()`；未强制刷新且 `_tools_cache is not None` 时返回浅拷贝 `list(self._tools_cache)`（防调用方 `.clear()` 破坏缓存）。
     - `for _ in range(_MAX_TOOL_LIST_PAGES)` 循环：首页传 `params=None`，后续页传 `params={"cursor": cursor}`；严格校验 `tools` 为列表、每项为含非空 `name` 的字典，深拷贝 `inputSchema`（空/缺失时回落 `{"type": "object", "properties": {}}`）与 `annotations`。
     - 检查 `nextCursor`：`None` 或 `""` 正常 `break`；非 `str` 抛 `MCPError`；命中 `seen_cursors` 立即抛 `Duplicate nextCursor`；若循环跑满 100 次仍未 `break`，触发 `for ... else` 抛 `exceeded maximum page limit (100)`。
     - 仅在全部分页正常完成后才原子替换 `self._tools_cache = collected`。
6. **`call_tool(name, arguments=None, *, timeout_sec=None)`**（[client.py#L421-L487](../../src/mcp/client.py#L421-L487)）
   - **语义边界**：校验已连接；将 `arguments` 浅拷贝（`None` 转 `{}`）后发 `tools/call`；传输/RPC 异常补齐 `server_name` 后抛出；正常响应校验 `content` 为列表（`None` 规整为 `[]`），深拷贝每个内容块（非字典块兜底包为 `text` 块），经 `_render_mcp_content` 生成 `rendered_text`，原样保留 `is_error = bool(result.get("isError", False))` 并返回 `MCPCallResult`（**不在此层抛异常**，以便直接调用 `MCPServerClient` 的业务方可检查原始结构与 `is_error`）。
7. **`aclose()` 与 `is_connected`**（[client.py#L235-L237](../../src/mcp/client.py#L235-L237)、[L489-L494](../../src/mcp/client.py#L489-L494)）
   - `is_connected` 联合判定 `self._connected and not self._closed and self._transport.is_started`（子进程意外崩溃时实时反映为 `False`）；`aclose()` 幂等清状态、清缓存并委托关闭 `_transport`。

---

### 4.4 `src/mcp/adapter.py` — `ToolSpec` 无侵入适配器与 `MCPToolkit` 多 Server 生命周期托管

模块定位：位于 `src/mcp/` 最上层（336 行），是衔接 MCP 协议世界与 Step 1/2 `Runner` 世界（`ToolSpec` / `Agent` / `Guardrails` / `Middleware` / `Tracer`）的桥梁。

#### 4.4.1 核心变量与字段一览表

| 归属作用域 | 名称 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| 模块变量 ([L24](../../src/mcp/adapter.py#L24)) | `_logger` | `logging.Logger` | 模块日志记录器，用于在 `MCPToolkit.aclose()` 某个客户端清理失败时记录告警 | 模块加载时创建 |
| `MCPToolkit` ([L209](../../src/mcp/adapter.py#L209)) | `_clients` | `tuple[MCPServerClient, ...]` | 受托管的全部 MCP 客户端不可变元组 | 构造时冻结 |
| `MCPToolkit` ([L210-L216](../../src/mcp/adapter.py#L210-L216)) | `_default_filter`, `_filters`, `_prefixes`, `_prefix_by_client_name` | `MCPToolFilter`, `dict[str, MCPToolFilter]`, `dict[str, str]`, `bool` | toolkit 级默认过滤器、按 `client.name` 独立过滤覆写、按 `client.name` 前缀覆写、是否启用自动 `f"{client.name}__"` 前缀 | 构造时隔离拷贝，用于 `_build_merged_tools()` |
| `MCPToolkit` ([L217-L225](../../src/mcp/adapter.py#L217-L225)) | `_default_risk`, `_default_idempotency`, `_risk_overrides`, `_idempotency_overrides`, `_strict_json_schema` | 见源码类型注解 | 默认风险等级(`exec_sandbox`)、默认幂等性(`non_idempotent`)、覆写表、严格 Schema 开关(`False`) | 构造时隔离拷贝 |
| `MCPToolkit` ([L227-L228](../../src/mcp/adapter.py#L227-L228)) | `_tools` / `_closed` | `list[ToolSpec]` / `bool` | 已通过重名校验的合并 `ToolSpec` 列表 / 工具集关闭标志 | `connect()` / `refresh_tools()` 构建更新；`aclose()` 清空 `_tools=[]` 并置 `_closed=True` |

#### 4.4.2 核心函数与类方法逐一拆解

1. **`_make_mcp_tool_handler(client, *, remote_name, exposed_name)`**（[adapter.py#L27-L66](../../src/mcp/adapter.py#L27-L66)）
   - **独立工厂防闭包陷阱**：在 `for tool_def in tool_defs:` 循环外提取独立工厂函数，避免 Python 闭包晚绑定导致所有工具共享循环最后一个 `tool_def`。
   - **内部 `_handler(raw_args, ctx)` 四步执行流**：
     1. 检查 `"_parse_error" in raw_args` → 抛 `ModelBehaviorError`（与本地 `@function_tool` 对齐，由 `Runner` 回告模型重新生成合法 JSON）；
     2. 计算超时分层：`rpc_timeout = max(client.default_timeout_sec, ctx.config.tool_timeout_sec + 1.0)`（当 `tool_timeout_sec > 0`），保证 `Runner` 外层 `wait_for` 先于底层 RPC 触发标准 `ToolTimeoutError`；
     3. 始终以原始 `remote_name` 调用 `await client.call_tool(remote_name, raw_args, timeout_sec=rpc_timeout)`（彻底解耦对外暴露前缀与远端名称）；
     4. 若 `result.is_error` 为 `True`，转为 `raise MCPError(f"MCP tool '{remote_name}' returned error: {err_detail}", server_name=client.name)`，无缝融入 `Runner` 的 `tool_error` Trace、`DoomLoopMiddleware` 连续报错计数与模型自愈回告；否则返回 `result.text`。
2. **`mcp_tools_to_specs(...)`**（[adapter.py#L69-L164](../../src/mcp/adapter.py#L69-L164)）
   - **冲突检查**：同时传入 `tool_filter` 与 `allowlist`/`denylist` 立即抛 `UserError`（[L108-L111](../../src/mcp/adapter.py#L108-L111)）。
   - **过滤与覆写优先级**：先按原始 `tool_def.name` 过 `effective_filter.allows(...)`；拼接 `exposed_name = f"{name_prefix}{tool_def.name}"`；`risk_overrides` 与 `idempotency_overrides` 均遵循 **原始名 `tool_def.name` 优先 → 暴露名 `exposed_name` 次之 → 默认值兜底**（[L127-L139](../../src/mcp/adapter.py#L127-L139)）。
   - **Schema 处理**：深拷贝 `input_schema`，仅 `strict_json_schema=True` 时经 `ensure_strict_json_schema` 规整，并同步设置 `ToolSpec.strict_json_schema=strict_json_schema`。
3. **`MCPToolkit.connect()` / `refresh_tools()` / `aclose()` / `_build_merged_tools()`**（[adapter.py#L240-L336](../../src/mcp/adapter.py#L240-L336)）
   - **`connect()` 原子回滚**（[L240-L259](../../src/mcp/adapter.py#L240-L259)）：顺序连接所有尚未连接的客户端，随后调用 `_build_merged_tools(force_refresh=False)`。只要任一客户端连接报错、被取消，或工具合并阶段发现重名抛 `UserError`，`except BaseException` 均会先执行 `await self.aclose()` 逆序关闭全部已连接客户端再重抛，杜绝半截孤儿进程。
   - **`_build_merged_tools()` 命名解析与重名 Fail-Fast**（[L302-L336](../../src/mcp/adapter.py#L302-L336)）：前缀优先级为 `self._prefixes[client.name]` > `f"{client.name}__"`（当 `prefix_by_client_name=True`）> `""`；过滤器优先级为 `self._filters[client.name]` > `self._default_filter`；通过 `seen_names: set[str]` 检测到任意重复暴露名立即抛 `UserError`，并在错误信息中明确引导用户配置 `prefixes` 或 `prefix_by_client_name=True`。
   - **`aclose()` 逆序单点容错与取消透明**（[L276-L291](../../src/mcp/adapter.py#L276-L291)）：幂等；按 `reversed(self._clients)` 逆序释放；`try ... except Exception:` 捕获常规关闭异常并打 `warning` 日志（不阻断其余客户端释放），但**故意不捕获 `BaseException`（即绝不吞掉 `asyncio.CancelledError`）**。

---

### 4.5 `examples/_demo_mcp_server.py` — 纯标准库零外网 UTF-8 stdio MCP Demo Server

模块定位：零外部依赖（仅 `argparse`、`json`、`sys`）的真实 stdio MCP Server（314 行），供 `examples/03_mcp_client.py` 端到端演示与 `tests/test_mcp.py` 离线集成测试共用。

#### 4.5.1 核心常量与内置工具一览表

| 符号名 | 行号 | 类型 | 中文含义与设计意图 |
| :--- | :---: | :--- | :--- |
| `_WEATHER_TABLE` | [L19-L25](../../examples/_demo_mcp_server.py#L19-L25) | `dict[str, tuple[str, float]]` | 5 个城市的离线确定性天气数据表（零外网） |
| `_TOOLS` | [L28-L91](../../examples/_demo_mcp_server.py#L28-L91) | `list[dict[str, Any]]` | 4 个内置工具定义：`lookup_weather`（刻意保留 `additionalProperties: True` 与可选 `unit`）、`add_numbers`、`generate_large_payload`（默认 128 KiB）、`simulate_tool_error`（固定返回 `isError: True`） |

#### 4.5.2 核心函数拆解

1. **`_write_json_line(payload)`**（[L94-L100](../../examples/_demo_mcp_server.py#L94-L100)）：直接操作 `sys.stdout.buffer` 写入 UTF-8 紧凑单行字节帧 + `b"\n"` 并立即 `flush()`，彻底避开 Windows 默认 GBK 编码错误（如温度符号 `°C`）与文本模式 `\r\n` 换行转换问题。
2. **`_emit_startup_stderr(line_count)`**（[L103-L111](../../examples/_demo_mcp_server.py#L103-L111)）：启动时以 `sys.stderr.buffer` 输出 `line_count` 行填充日志（每行 >180B；250 行约 45 KiB，超过 Windows 4 KiB 管道 10 倍以上），用于实战压测 `StdioTransport._drain_stderr()` 防死锁。
3. **`_call_builtin_tool(name, arguments)`**（[L114-L161](../../examples/_demo_mcp_server.py#L114-L161)）：确定性执行 4 个工具；其中 `generate_large_payload` 构造精确 `size_kb * 1024` 字节的 UTF-8 负载；缺失必填参数抛 `ValueError`，未知工具抛 `KeyError`。
4. **`_handle_request(msg, *, page_size)`**（[L164-L256](../../examples/_demo_mcp_server.py#L164-L256)）：
   - 无 `"id"` 通知（如 `notifications/initialized`）返回 `None`（按规范不回包）；
   - `initialize` 回显协商 `protocolVersion`、`capabilities` 与 `serverInfo`；
   - `ping` 返回空结果 `{}`；
   - `tools/list` 支持 `--page-size > 0` 按整数偏移量切片生成字符串 `nextCursor`，非法或越界游标返回 JSON-RPC `-32602`；
   - `tools/call` 将 `KeyError`/`ValueError` 映射为 `-32602`；未知方法返回 `-32601`。
5. **`main(argv=None)`**（[L259-L310](../../examples/_demo_mcp_server.py#L259-L310)）：解析 `--page-size` 与 `--stderr-lines`，循环读取 `sys.stdin.buffer.readline()`，遇到 `b""`（客户端关 `stdin` 发来的 EOF）立即跳出并返回 `0`；畸形 JSON 返回 `-32700 Parse error`；写回遇 `OSError`（对端管道已关闭）优雅退出而不打印 traceback。

---

### 4.6 包导出入口 `src/mcp/__init__.py` 与端到端示例 `examples/03_mcp_client.py` 速览

- **[src/mcp/\_\_init\_\_.py](../../src/mcp/__init__.py#L1-L44)**：集中重导出 17 个公开符号并声明 `__all__`（5 个协议/阈值常量 + 6 个异常/模型类 + 3 个传输层类 + `MCPServerClient` + `mcp_tools_to_specs` + `MCPToolkit`），与规格书 §3.5 100% 一致。
- **[examples/03_mcp_client.py](../../examples/03_mcp_client.py#L1-L195)**：
  - `_OfflineScriptedProvider`（[L33-L90](../../examples/03_mcp_client.py#L33-L90)）：双轮脚本化离线 `ModelProvider`，Turn 1 并行发起 `lookup_weather` 与 `add_numbers`，Turn 2 按 24 字符分片流式汇总工具输出。
  - `_run_with_provider()`（[L93-L168](../../examples/03_mcp_client.py#L93-L168)）：真实拉起 `_demo_mcp_server.py`，经 `MCPToolkit` 白名单过滤并将两工具覆写为 `read_only`，装配无状态 `Agent` 与 `Runner(..., tracer=JsonlTracer(...)).run_streamed(...)`，退出 `async with` 后实时打印 `PID`、`returncode=0`、`is_started=False` 验证 0 僵尸进程回收。
  - `main()`（[L171-L191](../../examples/03_mcp_client.py#L171-L191)）：支持 `--offline` 零外网运行或自动读取 `.env` 连接真实 `OpenAICompatibleProvider`。

---

## 5. 慢动作单步走查（Step-by-Step Walkthrough）

本节选取 **1 条完整端到端主链路** 与 **2 条高频生产异常/边界链路**，按真实执行栈逐帧追踪函数进入、关键变量跃迁、异步调度交错与最终状态收敛。

### 5.1 正常主链路：本地 `stdio` 握手 + `nextCursor` 分页发现 + `MCPToolkit` 适配 + `Runner` 并发调用与优雅退出

> **对应场景**：以 `examples/03_mcp_client.py --offline`（[03_mcp_client.py#L93-L168](../../examples/03_mcp_client.py#L93-L168)）叠加 `--page-size 1` 分页参数（[test_mcp.py#L1076-L1117](../../tests/test_mcp.py#L1076-L1117)）为例，追踪从拉起 `_demo_mcp_server.py` 子进程到 `Runner` 并行执行两个只读 MCP 工具并干净退出的完整闭环。

1. **参数冻结与对象装配**
   - 构造 `StdioServerParams(command=sys.executable, args=[str(demo_server_path), "--page-size", "1"])`：
     - [StdioServerParams.\_\_post\_init\_\_](../../src/mcp/types.py#L96-L112) 校验 `command` 非空、`limit_bytes=10_485_760 > 0`、`stderr_buffer_lines=100 >= 0`、`close_timeout_sec=5.0 > 0`，并将 `args` 冻结为 `tuple`。
   - 调用 `MCPServerClient.from_stdio(params, name="demo")`（[client.py#L154-L184](../../src/mcp/client.py#L154-L184)）：
     - 创建 `StdioTransport(params)`，此时 `_proc=None, _started=False, _closed=False, _next_id=0, _pending={}`（**尚未拉起子进程**）。
     - 创建 `MCPServerClient`，此时 `_connected=False, _closed=False, _tools_cache=None, _protocol_version="2025-03-26"`。
2. **进入 `async with MCPToolkit(...)` 与子进程启动**
   - 调用 [MCPToolkit.\_\_aenter\_\_](../../src/mcp/adapter.py#L293-L296) → [MCPToolkit.connect()](../../src/mcp/adapter.py#L240-L259)：
     - 置 `self._closed = False`，检测到 `not client.is_connected`，调用 `await client.connect()`。
   - [MCPServerClient.connect()](../../src/mcp/client.py#L268-L317) 调用 `await self._transport.start()`：
     - [StdioTransport.start()](../../src/mcp/transport.py#L230-L276) 以 `create_subprocess_exec(..., stdin=PIPE, stdout=PIPE, stderr=PIPE, limit=10_485_760)` 拉起真实子进程（无 shell 包装）。
     - 赋值 `self._proc = proc`、`self._started = True`，并立即调度两个带 PID 命名的后台协程：`mcp-stdio-stderr-{pid}`（[_drain_stderr](../../src/mcp/transport.py#L470-L491)）与 `mcp-stdio-stdout-{pid}`（[_stdout_reader_loop](../../src/mcp/transport.py#L493-L545)）。
3. **严格顺序握手：`initialize` → 版本协商 → `notifications/initialized`**
   - [client.py#L287-L299](../../src/mcp/client.py#L287-L299) 先调用 `self._transport.set_protocol_version("2025-03-26")`（stdio 为空操作），再发起 `request("initialize", {...}, timeout_sec=30.0)`：
     - [StdioTransport.request()](../../src/mcp/transport.py#L298-L328) 将 `_next_id` 从 `0` 增至 `1`，**先执行 `self._pending[1] = (fut, "initialize")`**（[L308](../../src/mcp/transport.py#L308)），再调用 `_write_message()` 在 `_write_lock` 内向 `stdin` 写入紧凑单行 JSON + `\n` 并 `drain()`。
     - 子进程 [_handle_request](../../examples/_demo_mcp_server.py#L180-L195) 解析 `method=="initialize"`，向 `stdout.buffer` 写入含 `protocolVersion="2025-03-26"` 与 `serverInfo={"name": "open-agent-demo-mcp-server", "version": "0.1.0"}` 的单行 JSON 帧。
     - 父进程 `_stdout_reader_loop` 读到该行 → [_dispatch_stdout_message](../../src/mcp/transport.py#L552-L572) 判定 `has_id and not has_method`，弹出 `_pending.pop(1)`，经 `_extract_jsonrpc_result` 校验后调用 `fut.set_result(result)`。
     - `request()` 的 `finally` 执行 `_pending.pop(1, None)`（幂等安全）并返回 `init_result`。
   - [client.py#L301-L316](../../src/mcp/client.py#L301-L316) 深拷贝缓存 `_server_info`、`_server_capabilities`、`_init_result`，更新 `_protocol_version`，然后立即调用 `await self._transport.notify("notifications/initialized")`（[transport.py#L330-L348](../../src/mcp/transport.py#L330-L348)，构造**不含 `"id"`** 的 JSON 帧写入 `stdin`；子进程 [_handle_request#L177-L178](../../examples/_demo_mcp_server.py#L177-L178) 识别为通知静默不回包）。最后置 `self._connected = True`。
4. **`nextCursor` 自动分页发现与 `ToolSpec` 无侵入编译**
   - `MCPToolkit.connect()` 进入 [_build_merged_tools(force_refresh=False)](../../src/mcp/adapter.py#L302-L336) → [mcp_tools_to_specs()](../../src/mcp/adapter.py#L69-L164) → [client.list_tools(force_refresh=False)](../../src/mcp/client.py#L325-L419)：
     - `_tools_cache` 初始为 `None`，进入 `for _ in range(100):` 翻页循环：
       - 第 1 页（`req_id=2`）：`params=None` → 服务端切片 `_TOOLS[0:1]` 返回 `["lookup_weather"]` + `nextCursor="1"` → `seen_cursors={"1"}`, `cursor="1"`。
       - 第 2 页（`req_id=3`）：`params={"cursor": "1"}` → 返回 `["add_numbers"]` + `nextCursor="2"` → `seen_cursors={"1", "2"}`, `cursor="2"`。
       - 第 3 页（`req_id=4`）：`params={"cursor": "2"}` → 返回 `["generate_large_payload"]` + `nextCursor="3"` → `seen_cursors={"1", "2", "3"}`, `cursor="3"`。
       - 第 4 页（`req_id=5`）：`params={"cursor": "3"}` → 返回 `["simulate_tool_error"]`，`next_offset == 4 == len(_TOOLS)` 故**无 `nextCursor`** → 触发 `if next_cursor is None or next_cursor == "": break`（[client.py#L398-L399](../../src/mcp/client.py#L398-L399)）。
     - 4 个 `MCPToolDefinition` 原子写入 `self._tools_cache` 并返回浅拷贝（后续不带 `force_refresh=True` 的 `list_tools()` 均零 RPC 命中缓存）。
   - `mcp_tools_to_specs` 执行白名单过滤（`allowlist=["lookup_weather", "add_numbers"]`）：
     - 剔除 `generate_large_payload` 与 `simulate_tool_error`；
     - 命中的两项查 `risk_overrides` 由默认 `"exec_sandbox"` 覆写为 `"read_only"`，`idempotency` 保持 `"non_idempotent"`，`strict_json_schema` 保持 `False`（完整保留 `lookup_weather` 的 `additionalProperties: True`）；
     - 经 [_make_mcp_tool_handler](../../src/mcp/adapter.py#L27-L66) 为每个工具生成独立闭包绑定 `remote_name`；
     - `_build_merged_tools` 的 `seen_names` 校验无重名，将 `[ToolSpec(lookup_weather), ToolSpec(add_numbers)]` 写入 `toolkit._tools`。
5. **无状态 `Agent` 装配与 `Runner` 三阶段并发调用**
   - 业务代码构造 `Agent(name="MCPDemoAgent", ..., tools=toolkit.tools)`（纯声明式无状态对象），调用 `Runner(provider, tracer=tracer).run_streamed(agent, ..., config=RunConfig(tool_timeout_sec=15.0))`。
   - **Schema 下发**：[to_openai_tool_schema](../../src/core/tool.py#L278-L287) 因 `spec.strict_json_schema is False` 绝不附加 `"strict": true`。
   - **Turn 1 模型输出两路并行 `tool_call`**：`lookup_weather({"city": "Shanghai", "unit": "celsius"})` 与 `add_numbers({"a": 19, "b": 23})`。
   - **[Runner.\_execute\_function\_tools](../../src/core/runner.py#L2368-L2500)**：
     - **阶段 1（串行预处理）**：按索引 `0, 1` 依次跑 `before_tool` 与 `tool_guardrails`，因两者 `spec.risk == "read_only"`，全部归入 `read_only_batch`（[runner.py#L2445-L2446](../../src/core/runner.py#L2445-L2446)）。
     - **阶段 2（真并发执行与超时分层）**：[runner.py#L2472-L2473](../../src/core/runner.py#L2472-L2473) 调用 `asyncio.gather(*(_exec_slot(slot) for slot in read_only_batch))` 同时拉起两路 [_invoke_tool_with_timeout](../../src/core/runner.py#L2148-L2151)（`timeout=15.0`）：
       - 两个闭包 `_handler` 分别计算 `rpc_timeout = max(30.0, 15.0 + 1.0) = 30.0`（[adapter.py#L52-L56](../../src/mcp/adapter.py#L52-L56)），并并发进入 `client.call_tool` → `StdioTransport.request`。
       - `req_id=6` 与 `req_id=7` 先后在 `_pending` 注册，通过 `_write_lock` 串行写出两帧不交错；`_stdout_reader_loop` 按回包 `id` 精准唤醒对应 Future，即便远端乱序返回也绝不串包。
       - `call_tool` 经 `_render_mcp_content` 产出 `MCPCallResult(text="Weather in Shanghai: Partly Cloudy, 22.0°C", is_error=False)` 与 `MCPCallResult(text="42", is_error=False)`；`_handler` 返回 `result.text`。
     - **阶段 3（按原序回写与落盘）**：执行 `ToolOutputGuardrail`、`after_tool`，按 `0, 1` 原序写入 `Message(role="tool")` 并向 `JsonlTracer` 写入 2 条带 `latency_ms` 的 `tool_call` 事件。
   - **Turn 2**：模型基于两条工具结果流式生成中文总结，`StreamEvent(kind="run_end")` 落地，`snapshot.status == "completed"`。
6. **退出 `async with MCPToolkit` 优雅清理**
   - [MCPToolkit.aclose()](../../src/mcp/adapter.py#L276-L291) 置 `_closed=True, _tools=[]`，逆序调用 `client.aclose()` → `StdioTransport.aclose()`：
     - 置 `_closed=True, _started=False`，关闭 `proc.stdin` 发送 EOF；
     - 子进程 `sys.stdin.buffer.readline()` 读到 `b""`（[_demo_mcp_server.py#L279-L281](../../examples/_demo_mcp_server.py#L279-L281)），跳出主循环返回退出码 `0`；
     - `await asyncio.wait_for(proc.wait(), timeout=5.0)` 瞬间返回 `0`；
     - `asyncio.wait(pending_tasks, timeout=0.2)` 让 `_stdout_task` 与 `_stderr_task` 自然读到 EOF 退出，统一 `gather(..., return_exceptions=True)` 后置 `None`；
     - 退出上下文后验证 `transport.pid` 有效、`transport.returncode == 0`、`transport.is_started is False`——0 僵尸、0 `ResourceWarning`。

---

### 5.2 异常链路一：Windows 256 KiB 大包 / `limit_bytes` 超限防挂死 + 忽略 EOF 卡死子进程四步强杀与取消兜底

> **对应场景**：综合走查 AC1 的两类 Windows 致命生产故障（对应 [test_mcp.py#L496-L543](../../tests/test_mcp.py#L496-L543)、[L580-L624](../../tests/test_mcp.py#L580-L624)、[L627-L680](../../tests/test_mcp.py#L627-L680)）。

#### 5.2.1 子链路 A：256 KiB 大包正常解码 vs `limit_bytes=1024` 单行超限 Fail-Fast

| 阶段 | 256 KiB 默认配置 (`limit_bytes=10 MiB`, `--stderr-lines 250`, `stderr_buffer_lines=60`) | 极端超限配置 (`limit_bytes=1024`, 请求 `size_kb=8`) |
| :--- | :--- | :--- |
| **子进程启动期** | 子进程 `_emit_startup_stderr(250)` 立即向 `stderr` 倾倒 ~45 KiB（>10 倍 Windows 4 KiB 匿名管道上限）；后台 `_drain_stderr()` 持续消费，无任何阻塞，`_stderr_buffer`（`deque(maxlen=60)`）自动淘汰前 190 行，精确保留 `0191/0250`..`0250/0250` | 正常握手（`initialize` 响应帧 < 300B，小于 1024B） |
| **大帧到达 `stdout`** | `generate_large_payload(size_kb=256)` 写出 ~262,250B 单行 JSON 帧；因 `StreamReader` 创建时已透传 `limit=10_485_760`，`await stdout.readline()` 完整读取无 `LimitOverrunError` | `generate_large_payload(size_kb=8)` 写出 ~8,300B 单行 JSON 帧；`await stdout.readline()`（[transport.py#L499](../../src/mcp/transport.py#L499)）触达 1024B 上限抛出 `ValueError`（标准库对 `LimitOverrunError` 的包装） |
| **读循环处置** | 正常 JSON 解析并按 `id` 唤醒 `Future`，调用方拿到精确 `262144` 字节文本 | 命中 [transport.py#L500-L509](../../src/mcp/transport.py#L500-L509)：先 `await self._wait_stderr_briefly()` 等待 stderr 日志落盘，再调 `_fail_all_pending(MCPError("MCP stdio response frame exceeded limit (1024 bytes): ...", stderr_tail=...))`，随后 `return` 终止 `_stdout_task` |
| **在途与后续请求** | 连接持续健康，后续 10 路并发调用零串包 | 在途 `request()` 立即被 `fut.set_exception(err)` 唤醒抛 `MCPError`（绝不永久挂死至 30s 超时）；`finally` 清空 `_pending[req_id]`；若业务方继续发新请求，[_ensure_active_for_io](../../src/mcp/transport.py#L422-L429) 检测到 `self._stdout_task.done()` 立即快败，最后退出 `async with` 优雅回收子进程（`returncode == 0`） |

#### 5.2.2 子链路 B：忽略 `stdin` EOF 卡死子进程的四步递进强杀 + `aclose()` 期间被外部取消兜底

1. **故障注入**：拉起内联脚本 `_INLINE_HANGING_SERVER_CODE`（[test_mcp.py#L77-L106](../../tests/test_mcp.py#L77-L106)），完成 `initialize` 握手后，一旦客户端关闭 `stdin` 令 `readline()` 返回 `b""`，该恶意/卡死子进程刻意进入 `time.sleep(60)` 拒不退出。
2. **路径 1 — 常规关闭超时升级（`close_timeout_sec=0.25`）**：
   - 进入 [StdioTransport.aclose()](../../src/mcp/transport.py#L350-L413)：置 `_closed=True, _started=False`，调 `_fail_all_pending(...)` 唤醒全部在途调用。
   - **步骤 1（优雅 EOF，[L365-L370](../../src/mcp/transport.py#L365-L370)）**：`proc.stdin.close()` + `await proc.stdin.wait_closed()`（双 `suppress(OSError)` 吸收 Windows `ProactorEventLoop` 可能抛出的 `ConnectionResetError` / `BrokenPipeError`）。此时子进程进入 `time.sleep(60)`。
   - **步骤 2a（等待优雅退出，[L374-L379](../../src/mcp/transport.py#L374-L379)）**：`await asyncio.wait_for(proc.wait(), timeout=0.25)` 到达 `0.25s` 抛 `TimeoutError`。
   - **步骤 2b（温和终止 `terminate()`，[L380-L387](../../src/mcp/transport.py#L380-L387)）**：调用 `proc.terminate()`（Windows 上等价 `TerminateProcess`，子进程立即终止返回非零退出码；POSIX 上发 `SIGTERM` 并最多再等 `min(2.0, 0.25)=0.25s`）。
   - **步骤 2c（强制击杀 `kill()`，[L388-L390](../../src/mcp/transport.py#L388-L390)）**：若 `terminate()` 后仍超时，执行 `proc.kill()` + `await proc.wait()`，确保回收 `returncode`。
   - **步骤 4（任务回收，[L397-L413](../../src/mcp/transport.py#L397-L413)）**：子进程已死，给 `_stdout_task`/`_stderr_task` 最多 `0.2s` 读 EOF 自然退出；未结束则 `cancel()` 并 `await asyncio.gather(*tasks, return_exceptions=True)`，置空任务引用。结果：`transport.returncode != 0`、`transport.is_started is False`、二次 `aclose()` 命中 `if self._closed: return` 幂等返回。
3. **路径 2 — `aclose()` 等待期间自身收到 `asyncio.CancelledError`（`close_timeout_sec=5.0`，`0.1s` 时外部取消）**：
   - `close_task` 停在步骤 2a 的 `await asyncio.wait_for(proc.wait(), timeout=5.0)`；`0.1s` 后调用方触发 `close_task.cancel()`，协程立即抛出 `CancelledError` 跳过 `except TimeoutError:` 直接冲入 `finally:` 块（[L391-L413](../../src/mcp/transport.py#L391-L413)）。
   - **步骤 3（同步强杀兜底，[L393-L395](../../src/mcp/transport.py#L393-L395)）**：检测到 `proc is not None and proc.returncode is None`，**同步执行 `proc.kill()`**（不依赖 `await`，绝不会因再次取消而漏杀）。
   - **步骤 4（回收 Task 与补等退出码，[L398-L413](../../src/mcp/transport.py#L398-L413)）**：取消并 `gather` 后台读写 Task；随后 [L408-L410](../../src/mcp/transport.py#L408-L410) 发现 `proc.returncode is None` 时补一次 `await asyncio.wait_for(proc.wait(), timeout=1.0)` 拿回操作系统退出码释放句柄；最后 `CancelledError` 原样向上传播。结果：调用方捕获 `CancelledError` 后立即检查 `transport.returncode is not None` 且 `transport.is_started is False`——彻底杜绝孤儿进程与 `ResourceWarning`。

---

### 5.3 异常与边界链路二：Streamable HTTP SSE 多行分帧解析与 `MCPToolkit` 跨 Server 重名原子回滚

> **对应场景**：分别走查 AC2 的 HTTP/SSE 复杂分帧与取消断流（[test_mcp.py#L713-L878](../../tests/test_mcp.py#L713-L878)、[L1000-L1068](../../tests/test_mcp.py#L1000-L1068)），以及 AC4 的 `MCPToolkit` 多 Server 重名冲突原子回滚（[test_mcp.py#L1419-L1480](../../tests/test_mcp.py#L1419-L1480)）。

#### 5.3.1 子链路 A：Streamable HTTP SSE 多行 `data:` 拼接、空 `{}` 防误判与中途取消立即断流

1. **会话头捕获与版本动态切换**：
   - `MCPServerClient.from_streamable_http(params, client=external_client)` 创建 `StreamableHttpTransport`，记 `self._owns_client = False`（[transport.py#L622](../../src/mcp/transport.py#L622)）。
   - `initialize` 发出首包：`MCP-Protocol-Version: 2025-03-26`，无 `Mcp-Session-Id`。
   - 响应头返回 `Mcp-Session-Id: sess-123`（或协商新版本 `protocolVersion: "2025-06-18"`）：
     - [_capture_session_id](../../src/mcp/transport.py#L834-L838) 大小写不敏感提取 `self._session_id = "sess-123"`；
     - `MCPServerClient.connect()` 立刻调用 `self._transport.set_protocol_version(negotiated)`（[client.py#L304](../../src/mcp/client.py#L304)），保证紧随其后的 `notifications/initialized`（服务端返回 `202 Accepted`）以及后续所有 `tools/list` / `tools/call` 请求头均同步携带最新 `MCP-Protocol-Version` 与 `Mcp-Session-Id`。
2. **SSE 逐行增量解析状态转移**（[transport.py#L863-L914](../../src/mcp/transport.py#L863-L914)，假设当前 `req_id=3`）：

| 读入的 `raw_line`（剥离 `\r` 后） | 命中分支（精确行号） | `data_lines` 状态变化 | 动作与返回判定 |
| :--- | :--- | :--- | :--- |
| `": keepalive comment"` | `line.startswith(":")` ([L898](../../src/mcp/transport.py#L898)) | `[]`（不变） | 按 SSE 规范忽略保活注释 |
| `"event: message"` / `"id: evt-1"` | 无匹配控制行，继续循环 | `[]`（不变） | 跳过非 `data:` 元数据行 |
| `'data: {"jsonrpc":"2.0","method":"notifications/progress",...}'` | `line.startswith("data:")` ([L901-L905](../../src/mcp/transport.py#L901-L905)) | `['{"jsonrpc":"2.0","method":"notifications/progress",...}']` | 切掉 `"data:"` 并剥离最多 1 个前导空格后入缓冲 |
| `""`（空行，事件边界） | `line == ""` ([L893-L897](../../src/mcp/transport.py#L893-L897)) | 清空为 `[]` | `_flush_event()` 解析 JSON → `_find_matching_jsonrpc_response` 发现无 `"id"`（为通知）返回 `None` → 继续读流 |
| `'data: {"jsonrpc":"2.0","id":8888,"result":...}'` + `""` | 收集并触发 `_flush_event()` | 清空为 `[]` | `_is_matching_req_id(8888, 3)` 为 `False` → 返回 `None` 跳过非目标 `id` |
| 多行美化 JSON 的 `data: {`、`data:   "jsonrpc": "2.0",` … `data: }`（**末尾无空行直接 EOF**） | 逐行剥离 1 个前导空格追加至 `data_lines` | 累积多行片段 | `async for` 结束触发 EOF 补刷（[L908-L910](../../src/mcp/transport.py#L908-L910)）：`"\n".join(data_lines)` 拼回合法 JSON → 命中 `id==3` → `_extract_jsonrpc_result` 提取结果返回 |
| 特例：`ping` 返回 `{"jsonrpc":"2.0","id":4,"result":{}}` | `_flush_event()` 返回 `{}` | 清空为 `[]` | 命中 `if result is not None:`（[L895](../../src/mcp/transport.py#L895) / [L909](../../src/mcp/transport.py#L909)），**不会被 falsy 空字典误判丢弃** |

3. **SSE 中途取消与外部客户端所有权隔离**：
   - 当远端 SSE 流（如 `_SlowSseStream`）在推送完进度通知后挂起、外层 `call_task.cancel()` 触发时，`CancelledError` 在 `async for raw_line in resp.aiter_lines():` 处抛出，立刻退出 `async with client.stream("POST", ...)` 上下文（[transport.py#L710](../../src/mcp/transport.py#L710)），瞬间触发 `_SlowSseStream.aclose()` 切断底层连接且原样传播 `CancelledError`。
   - 退出 `async with client:` 时，[StreamableHttpTransport.aclose()](../../src/mcp/transport.py#L783-L808) 发送带 `Mcp-Session-Id` + `MCP-Protocol-Version` + `Authorization` 的 `HTTP DELETE`（若网络出错由 `suppress(httpx.HTTPError)` 吸收），并在 `finally` 因 `self._owns_client is False` **保留外部 `httpx.AsyncClient` 不关闭**。

#### 5.3.2 子链路 B：`MCPToolkit` 跨 Server 工具重名 Fail-Fast 原子回滚

1. **冲突场景**：两个独立 stdio 客户端 `dup1` 与 `dup2` 均指向 `_demo_mcp_server.py`，调用 `async with MCPToolkit(clients=[dup1, dup2], allowlist=["add_numbers"])`（未配置 `prefixes` 或 `prefix_by_client_name=True`）。
2. **连接阶段**：[MCPToolkit.connect()](../../src/mcp/adapter.py#L250-L256) 顺序完成 `await dup1.connect()`（拉起真实子进程 PID1）与 `await dup2.connect()`（拉起真实子进程 PID2），此时两子进程均处于运行态。
3. **合并重名检测触发 Fail-Fast**：进入 [_build_merged_tools](../../src/mcp/adapter.py#L302-L336)：
   - 处理 `dup1`：`prefix = ""`，生成 `ToolSpec(name="add_numbers")`，写入 `seen_names = {"add_numbers"}`、`merged = [spec1]`；
   - 处理 `dup2`：`prefix = ""`，生成 `ToolSpec(name="add_numbers")`，命中 `if spec.name in seen_names:`（[adapter.py#L328-L332](../../src/mcp/adapter.py#L328-L332)），立即抛出 `UserError("Duplicate MCP tool name 'add_numbers' detected from client 'dup2'. Configure 'prefixes' or set 'prefix_by_client_name=True' to disambiguate.")`。
4. **原子回滚零泄漏**：
   - `MCPToolkit.connect()` 的 `except BaseException:`（[adapter.py#L257-L259](../../src/mcp/adapter.py#L257-L259)）捕获该 `UserError`（同理也覆盖第二个客户端 `connect()` 失败或中途 `CancelledError`）；
   - 调用 `await self.aclose()`（[adapter.py#L276-L291](../../src/mcp/adapter.py#L276-L291)）：置 `_closed=True, _tools=[]`，按 `reversed(self._clients)` 逆序先关 `dup2` 再关 `dup1`，每个子进程均优雅关闭 `stdin` 并退出（`returncode == 0`）；若某客户端关闭时抛出普通 `Exception`，仅记录 `_logger.warning(...)` 不阻断其余客户端释放（而 `CancelledError` 不被捕获）；
   - 最后原样重抛 `UserError`。调用方捕获后验证：`dup1.is_connected is False`、`dup2.is_connected is False`、两者 `returncode == 0`、`dup_toolkit.tools == []`——实现严格的 **All-or-Nothing 原子语义**。

---

## 6. 测试覆盖矩阵与验证实录

### 6.1 全部 21 项离线测试与验收标准（AC1–AC6）覆盖矩阵

> 测试套件位于 [tests/test_mcp.py](../../tests/test_mcp.py#L1-L1898)（1,898 行），内含 3 套确定性内联测试 Server（[L77-L258](../../tests/test_mcp.py#L77-L258)）与 3 个轻量内存测试替身（[L261-L401](../../tests/test_mcp.py#L261-L401)），**100% 离线零外网、零 API Key 可重复验证**。

| 编号 | 对应验收项 | 测试函数名（精确行号链接） | 模拟场景与故障注入 | 核心验证不变量 |
| :---: | :---: | :--- | :--- | :--- |
| 1 | 基础契约 | [test_mcp_public_exports_and_param_validation](../../tests/test_mcp.py#L409-L489) | 检查 `src.mcp.__all__`、构造超 5 行 `stderr_tail` 的 `MCPError`、篡改外部 `args`/`env`/`headers`、传非法阈值、测黑白名单边界 | 17 个公开符号全覆盖；`MCPError` 继承 `AgentRuntimeError` 且消息仅拼最近 5 行 stderr；参数配置不可变隔离与 `ValueError` 守卫；`allowlist=[]` 全拒且 `denylist` 优先 |
| 2 | AC1 | [test_ac1_stdio_real_demo_server_large_payload_stderr_and_clean_exit](../../tests/test_mcp.py#L496-L543) | 真实拉起 `_demo_mcp_server.py --page-size 1 --stderr-lines 250`（`stderr_buffer_lines=60`），调 `generate_large_payload(256)` + 10 路 `asyncio.gather` | 256 KiB 单行响应零 `LimitOverrunError`；45 KiB stderr 零死锁且 `stderr_tail` 精确保留 `0191..0250`；10 路并发零串包；退出后 `returncode == 0` 且二次 `aclose()` 幂等 |
| 3 | AC1 | [test_ac1_stdio_strict_handshake_noise_reverse_requests_and_out_of_order_routing](../../tests/test_mcp.py#L546-L577) | 拉起 `_INLINE_STRICT_MULTIPLEX_SERVER_CODE`（强制校验 `notifications/initialized`、启动打非 JSON 杂音、发反向 `ping`/未知请求、多线程乱序回包），注入 `MCP_QA_ENV` | 握手严格顺序通过；非 JSON 启动杂音不崩读循环；反向 `ping` 回 `{}`、未知反向请求回 `-32601`；3 路不同延迟并发乱序回包精确按 `id` 路由；自定义环境变量与 Windows 基础环境正确合并 |
| 4 | AC1 | [test_ac1_stdio_hanging_subprocess_forced_kill_zero_zombie](../../tests/test_mcp.py#L580-L601) | 拉起 `_INLINE_HANGING_SERVER_CODE`（收到 EOF 后 `time.sleep(60)`），`close_timeout_sec=0.25` | `aclose()` 在超时后自动升级 `terminate()`/`kill()` 并回收非零 `returncode`，5s 内收敛，0 僵尸且二次关闭幂等 |
| 5 | AC1 | [test_ac1_stdio_aclose_cancelled_still_kills_hanging_subprocess](../../tests/test_mcp.py#L604-L624) | 卡死子进程 `close_timeout_sec=5.0`，在 `aclose()` 等待 `0.1s` 时外部 `cancel()` | `CancelledError` 原样传播，且 `finally` 同步强杀兜底确保 `transport.returncode is not None`、`is_started is False` |
| 6 | AC1 | [test_ac1_stdio_crash_stderr_tail_limit_overrun_zero_buffer_and_bad_command](../../tests/test_mcp.py#L627-L680) | 不存在的可执行文件、退出码 42 的崩溃脚本、`limit_bytes=1024` 读 8 KiB 大包、`stderr_buffer_lines=0` 排 250 行 stderr | `OSError` 封装为 `MCPError`；崩溃 `connect()` 自动回滚且 `MCPError.stderr_tail` 含 `crash-diag-line-7`；超 `limit_bytes` 立即失败全部在途请求；`stderr_buffer_lines=0` 仍排空防死锁且缓存为空 |
| 7 | AC1 | [test_ac1_stdio_timeout_and_cancellation_cleanup_keeps_transport_healthy](../../tests/test_mcp.py#L683-L705) | 对 `slow_echo` 分别触发 `timeout_sec=0.1` 超时与外部 `Task.cancel()`，随后在同一连接继续发快请求 | 超时转 `MCPError`、取消原样传播 `CancelledError`，`_pending` 干净清理且不毒化后续同连接 RPC |
| 8 | AC2 | [test_ac2_http_json_sse_headers_session_delete_and_external_client_preserved](../../tests/test_mcp.py#L713-L878) | `httpx.MockTransport` 模拟 JSON 批量响应、带注释/通知/非目标 `id`/无尾空行多行 `data:` 的 SSE 响应、空 `{}` `ping` SSE、`202 Accepted` 通知与 `DELETE` | 握手后全部请求自动携带 `Mcp-Session-Id`、`MCP-Protocol-Version`、`Accept`、`Authorization`；JSON 与 SSE 精准匹配 `req_id` 且空 `{}` 不丢失；`aclose()` 发且仅发 1 次 `DELETE`，绝不关闭外部 `httpx.AsyncClient` |
| 9 | AC2 | [test_ac2_http_errors_sse_eof_timeout_delete_suppression_and_owned_client_close](../../tests/test_mcp.py#L881-L997) | 注入 HTTP 404/500/503、非法 `text/plain`、JSON/SSE `error`、SSE 缺目标 `id` EOF、`ReadTimeout`、`DELETE` 抛 `ConnectError` 以及内部自建客户端 | 各类故障均映射为带状态码或 RPC 码的 `MCPError`；`DELETE` 失败静默吞并不阻断清理；内部自建 `httpx.AsyncClient` 在 `aclose()` 中可靠关闭 |
| 10 | AC2 | [test_ac2_http_factory_version_negotiation_and_sse_stream_cancellation](../../tests/test_mcp.py#L1000-L1068) | `from_streamable_http` 服务端协商新版本 `"2025-06-18"`，并以永不结束的 `_SlowSseStream` 测中途 `Task.cancel()` | 沿用 `params.timeout_sec`；握手后通知与调用立即切换至 `"2025-06-18"`；取消时立即触发 `_SlowSseStream.aclose()` 且保留外部客户端 |
| 11 | AC3 | [test_ac3_client_pagination_cache_and_force_refresh](../../tests/test_mcp.py#L1076-L1117) | `_SpyTransport` 包装 `--page-size 1` 真实 `_demo_mcp_server.py`，测首次翻页、二次缓存、破坏返回列表、`force_refresh=True` | 首次 `list_tools()` 沿 `None -> "1" -> "2" -> "3"` 精确发 4 次 RPC 拉全 4 工具；二次命中缓存 0 新增 RPC 且隔离外部 `.clear()`；强制刷新再发 4 次 RPC |
| 12 | AC3 | [test_ac3_client_cursor_cycle_and_max_page_limit_protection](../../tests/test_mcp.py#L1120-L1160) | Mock 服务端分别返回成环游标 `c1 -> c2 -> c1` 与无限递增唯一游标 `page-1, page-2, ...` | 重复游标立即抛 `Duplicate nextCursor`；无限游标精确在第 100 页后抛 `maximum page limit`，防死循环 |
| 13 | AC3 | [test_ac3_client_multi_content_blocks_structured_content_and_is_error](../../tests/test_mcp.py#L1163-L1238) | Mock 返回 7 类混合内容块（text/resource text/resource blob/image/audio/custom）+ 纯 `structuredContent`；真实 Server 调 `simulate_tool_error` 与不存在工具 | base64 原始串零泄露、按精确字节数生成占位摘要；空 `content` 回落序列化 `structuredContent`；`isError=True` 原样返回不抛错，JSON-RPC `-32602` 抛带 `server_name` 的 `MCPError` |
| 14 | AC3 | [test_ac3_client_handshake_failure_cancel_rollback_and_lifecycle_guards](../../tests/test_mcp.py#L1241-L1300) | 分别在 `initialize` 失败、`notifications/initialized` 失败、`initialize` 期间被取消，及测未连接/重复连接/关闭后重连 | 任一步握手异常/取消必自动调用 `aclose()` 回滚；未连接调 `list_tools` 抛 `MCPError`；重复 `connect()` 幂等（仅 1 次 `initialize`）；关闭后禁止重连 |
| 15 | AC4 | [test_ac4_adapter_filters_prefixes_overrides_non_strict_schema_and_handler](../../tests/test_mcp.py#L1308-L1381) | 测过滤参数冲突、`allowlist=[]`、黑白名单叠加、`name_prefix="demo__"`、原始名/暴露名双重覆写、`_parse_error` 与 `isError=True` | 冲突抛 `UserError`；原始名覆写优先于暴露名；未覆写默认 `exec_sandbox`/`non_idempotent`；`strict_json_schema=False` 经 `to_openai_tool_schema(..., include_strict=True)` 仍无 `"strict"` 且保留 `additionalProperties: True`；带前缀调用远端发原始名，`_parse_error` 转 `ModelBehaviorError`，`isError` 转 `MCPError` |
| 16 | AC4 | [test_ac4_toolkit_multi_server_merge_duplicate_rollback_and_fault_isolated_close](../../tests/test_mcp.py#L1384-L1479) | 多真实子进程合并、`prefixes`/`filters`/`prefix_by_client_name` 组合、跨 Server 重名冲突、第二个客户端启动失败、逆序关闭单点异常 | 合并命名与 `refresh_tools()` 符合优先级；无状态 `Agent` 不含连接属性；重名抛 `UserError` 且双子进程原子回滚 `returncode==0`；后连失败回滚先连子进程；逆序 `aclose()` 单点报错不阻塞其余释放 |
| 17 | AC5 | [test_ac5_runner_concurrency_by_risk_non_strict_wire_schema_and_trace](../../tests/test_mcp.py#L1487-L1617) | `Runner(include_strict_tool_flag=True)` 单轮同时调 2 个 `read_only` + 2 个默认 `exec_sandbox` MCP 工具，统计实时并发峰值 | `max_read_only_concurrency == 2`、`max_exec_sandbox_concurrency == 1`；wire 工具 Schema 均无 `"strict"`；`tool` 消息严格保持原序；`JsonlTracer` 落盘 4 条带 `latency_ms` 的 `tool_call` 事件 |
| 18 | AC5 | [test_ac5_runner_destructive_mcp_guardrail_pause_resume_and_output_redaction](../../tests/test_mcp.py#L1620-L1730) | 真实 stdio MCP 工具接入 `RiskTieredToolGuardrail(pause_on_risk={"destructive"})` 与自定义 `redact_city` 输出护栏，测暂停与人工批准恢复 | `lookup_weather` 放行并脱敏替换 `"Shanghai"`→`"[REDACTED_CITY]"`；`add_numbers` 挂起 `status="paused"` 生成 `PendingApproval`；`resume_from_snapshot` 批准后真实执行并返回 `"42"` |
| 19 | AC5 | [test_ac5_runner_mcp_is_error_and_doom_loop_circuit_breaker](../../tests/test_mcp.py#L1733-L1780) | 真实 stdio Server 连续 3 轮以不同参数调 `simulate_tool_error`（`doom_loop_threshold=3`） | 精准命中连续报错分支熔断：`status="failed"`、`termination_reason` 以 `doom_loop_detected:` 开头、前 2 次写 `tool_error`（`error_type="MCPError"`），`active_run_count == 0` |
| 20 | AC5 | [test_ac5_runner_mcp_timeout_recovery_and_cancellation](../../tests/test_mcp.py#L1783-L1867) | `RunConfig(tool_timeout_sec=0.15)` 下 Turn 1 调 2.0s 慢工具、Turn 2 同连接调 0.01s 快工具；随后另起任务在执行中途 `cancel()` | Turn 1 触发 `ToolTimeoutError`（Trace `timed_out=True`），Turn 2 同连接恢复成功；外部取消立即传播 `CancelledError` 且退出后 `returncode == 0` |
| 21 | AC6 | [test_ac6_offline_example_runs_with_zero_resource_warning](../../tests/test_mcp.py#L1875-L1898) | 独立子进程以 `python -W error::ResourceWarning examples/03_mcp_client.py --offline` 运行完整端到端脚本 | 进程退出码为 `0`；标准输出含 `strict_json_schema=False`、`completed (final_output)`、`returncode=0`、`is_started=False`；`stderr` 零 `ResourceWarning` |

### 6.2 质量门禁实测验证实录

以下为在 Windows 平台（Python 3.12.8，`ProactorEventLoop`）下最新实地复跑的全部质量门禁命令与结果汇总：

| 检查项 | 执行命令 | 实测结果 | 备注 |
| :--- | :--- | :---: | :--- |
| **Step 3 专项离线验收套件** | `.\.venv\Scripts\python.exe -m pytest tests/test_mcp.py -v` | **21 passed in 4.31s**（通过） | 100% 离线覆盖 AC1–AC6 全部子项 |
| **全仓回归测试** | `.\.venv\Scripts\python.exe -m pytest -q` | **242 passed, 1 skipped in 11.51s**（通过） | Step 3 初始基线为 165 passed；当前仓库全量持续 0 回归 |
| **严格静态类型检查** | `.\.venv\Scripts\python.exe -m mypy src` | **Success: no issues found in 30 source files**（通过） | `pyproject.toml` 全仓开启 `strict = true`（Step 3 新增 5 个源码文件全过） |
| **代码规范与 Lint** | `.\.venv\Scripts\python.exe -m ruff check src tests examples` | **All checks passed!**（通过） | 0 告警、0 错误 |
| **端到端示例 + 零句柄告警门禁** | `$env:PYTHONPATH="."; .\.venv\Scripts\python.exe -W error::ResourceWarning examples/03_mcp_client.py --offline` | **EXIT=0，0 `ResourceWarning`**（通过） | 实测输出 `Status: completed (final_output)`、`Trace Stats: 8 events (tool_call=2)`、`PID=29440 \| returncode=0 \| is_started=False` |
| **零侵入核心边界核查** | 检查 `src/core/` 与 `src/providers/` 变更 | **0 修改**（通过） | Step 3 全部代码封装在 `src/mcp/`、示例与测试文件内 |

---

## 7. 人工 Review 检查清单与断点建议

建议 Code Reviewer 在 IDE（VS Code / PyCharm）中按以下 **8 个高价值核查点** 挂断点单步跟踪（推荐配合 `pytest tests/test_mcp.py -k <关键词>` 触发），重点确认并发竞态、异步取消、资源所有权与架构红线：

1. **高速子进程“发包前注册 `_pending`”与 `Future` 异常检索卫生**
   - **断点位置**：[src/mcp/transport.py#L307-L328](../../src/mcp/transport.py#L307-L328) 与 [src/mcp/transport.py#L552-L572](../../src/mcp/transport.py#L552-L572)
   - **核查要点**：确认 `self._pending[req_id] = (fut, method)` 严格发生在 `await self._write_message(payload)` **之前**；重点观察 `finally` 中的 `if not completed_normally and fut.done() and not fut.cancelled(): _ = fut.exception()`——如果在请求超时或取消的同一事件循环 tick 中读循环刚好对 `fut` 调用了 `set_exception`，此行可彻底消除 Python 异步运行时常见的 `"Future exception was never retrieved"` 幽灵告警。
2. **Windows `ProactorEventLoop` 取消期间的 `aclose()` 孤儿进程与孙进程边界**
   - **断点位置**：[src/mcp/transport.py#L365-L413](../../src/mcp/transport.py#L365-L413)
   - **核查要点**：用 `test_ac1_stdio_aclose_cancelled_still_kills_hanging_subprocess` 命中断点，观察 `close_task.cancel()` 后如何直接跳入 `finally` 的同步 `proc.kill()` 与末尾 1.0s `proc.wait()` 句柄回收。**延伸风险提示**：当前 `proc.kill()` 仅终止直接子进程；如果未来接入某些会自行 `fork`/`spawn` 子工作进程（孙进程）的第三方 stdio MCP Server（例如 `npx` 包装层），在 Windows 上可评估引入 Win32 Job Object（`JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE`）实现整棵进程树回收。
3. **读循环内联回复服务端反向请求时的 `_write_lock` 反压/死锁风险**
   - **断点位置**：[src/mcp/transport.py#L574-L591](../../src/mcp/transport.py#L574-L591) 与 [src/mcp/transport.py#L447-L454](../../src/mcp/transport.py#L447-L454)
   - **核查要点**：当前 `_dispatch_stdout_message` 在收到服务端反向 `ping` 或未知请求时，于 `_stdout_reader_loop` 协程内直接 `await self._write_message(reply)`。正常场景回复体极小（<100B），但在极端病态场景（恶意/故障子进程停止读自己 `stdin` 令管道写满，同时持续向 `stdout` 灌反向请求）下，`proc.stdin.drain()` 会阻塞读循环进而拖累其他响应。评审时可确认该边界是否需在后续演进中改为带有限并发/超时的后台回包或写入超时保护。
4. **Streamable HTTP SSE 空结果 `{}` 判空陷阱、布尔 `id` 误匹配与 `httpx.AsyncClient` 所有权**
   - **断点位置**：[src/mcp/transport.py#L29-L31](../../src/mcp/transport.py#L29-L31)、[L622](../../src/mcp/transport.py#L622)、[L807-L808](../../src/mcp/transport.py#L807-L808) 与 [L873-L914](../../src/mcp/transport.py#L873-L914)
   - **核查要点**：核实 `_is_matching_req_id` 显式排除了 `isinstance(msg_id, bool)`（防范 `True == 1`）；核实 `_parse_sse_response` 两处均为 `if result is not None:` 而非 `if result:`（防止合法空结果 `{}` 被吞掉）；核实 `aclose()` 仅在 `self._owns_client` 为 `True` 时关闭 `httpx.AsyncClient`，且发 `DELETE` 时 `include_content_headers=False`（不冗余携带 `Content-Type: application/json`）。
5. **`tools/list` 游标死循环守卫与本地缓存的可变对象隔离边界**
   - **断点位置**：[src/mcp/client.py#L337-L419](../../src/mcp/client.py#L337-L419)
   - **核查要点**：核对 `seen_cursors` 去重集合与 `for _ in range(_MAX_TOOL_LIST_PAGES): ... else: raise MCPError(...)` 的联动逻辑，确认失败中途不会污染 `self._tools_cache`。同时注意 [L339](../../src/mcp/client.py#L339) 返回的是 `list(self._tools_cache)` 浅拷贝：`mcp_tools_to_specs`（[adapter.py#L142](../../src/mcp/adapter.py#L142)）已主动深拷贝 `tool_def.input_schema`，但若业务代码直接调用 `client.list_tools()`，需谨记不可原地修改 `MCPToolDefinition.input_schema` 或 `annotations` 字典。
6. **`Runner` 外层超时与底层 MCP RPC 超时的 `+1.0s` 分层协同**
   - **断点位置**：[src/mcp/adapter.py#L52-L57](../../src/mcp/adapter.py#L52-L57) 与 [src/core/runner.py#L2147-L2169](../../src/core/runner.py#L2147-L2169)
   - **核查要点**：用 `test_ac5_runner_mcp_timeout_recovery_and_cancellation` 单步跟踪 `ctx.config.tool_timeout_sec=0.15` 时 `rpc_timeout` 如何算得 `30.0`，从而确保外层 `Runner` 的 `asyncio.wait_for(..., timeout=0.15)` 永远先触发 `TimeoutError` → 记 `error_type="ToolTimeoutError"` 与 `timed_out=True`，并向内层传播 `CancelledError` 触发 `StdioTransport.request()` 的 `finally` 清理 `_pending` 或 `StreamableHttpTransport` 立即关闭 HTTP 流。反向验证当用户设置 `tool_timeout_sec=120.0` 时，`rpc_timeout` 自动抬升为 `121.0`，不会被 `client.default_timeout_sec=30.0` 提前截断。
7. **`MCPToolkit` 原子回滚、逆序释放的取消透明性与同名客户端碰撞边界**
   - **断点位置**：[src/mcp/adapter.py#L250-L291](../../src/mcp/adapter.py#L250-L291) 与 [src/mcp/adapter.py#L307-L335](../../src/mcp/adapter.py#L307-L335)
   - **核查要点**：对比 `connect()` 捕获 `BaseException`（确保 `CancelledError` 也触发 `aclose()` 回滚）与 `aclose()` 仅捕获 `Exception`（确保单个客户端清理报错不阻断其余客户端，同时绝不吞掉 `CancelledError`）的精确区分。另外核查：若用户传入两个 `name` 相同的 `MCPServerClient`，即使开启 `prefix_by_client_name=True`，同名工具仍会被 [L328-L332](../../src/mcp/adapter.py#L328-L332) 的 `seen_names` 拦截并原子回滚，不存在静默覆盖风险。
8. **非严格 JSON Schema 透传、大二进制块防 Token 爆炸与无状态 `Agent` 架构红线**
   - **断点位置**：[src/mcp/adapter.py#L141-L162](../../src/mcp/adapter.py#L141-L162)、[src/core/tool.py#L278-L287](../../src/core/tool.py#L278-L287) 与 [src/mcp/client.py#L52-L99](../../src/mcp/client.py#L52-L99)
   - **核查要点**：确认外部 MCP 工具默认 `strict_json_schema=False`，即使 `Runner(include_strict_tool_flag=True)` 也不会发 `"strict": true` 导致 OpenAI 兼容端点拒绝开放 Schema；确认 `_render_mcp_content` 对 `image`/`audio`/`resource.blob` 仅输出字节统计占位符，绝不把数 MB base64 塞进模型上下文；最后确认 `Agent` 与 `RunSnapshot` 中没有任何连接句柄字段，完全兼容后续 Step 4 上下文卸载与 Step 6 WAL 崩溃恢复。

