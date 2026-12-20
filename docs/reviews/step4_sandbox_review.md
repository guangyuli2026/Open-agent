# Open-Agent Step 4 深度代码 Review 文档：轻量异步 Docker 沙箱（宿主机控制面 / 容器 `execd` 数据面 / 纵深路径防护）

> **适用范围**：Step 4（宿主机三分区目录模型与 Windows/WSL2 逐级反符号链接路径守卫 `path_guard.py`、零外部依赖独立容器执行守护脚本 `execd.py`、纯 `asyncio` 宿主机控制面 `DockerSandbox` 与 TTL 孤儿回收 `manager.py`、无状态 `ToolSpec` 工厂 `tools.py`、公开导出入口 `__init__.py`、离线/真机双模演示 `04_async_docker_sandbox.py` 与全量测试套件 `test_sandbox.py`）  
> **依据契约**：[ADR-001-contract-extensions.md](../../docs/adr/ADR-001-contract-extensions.md) · [step4_spec.md](../../docs/specs/step4_spec.md#L1-L664) · [protocols.py](../../src/core/protocols.py#L171-L190)  
> **Step 4 验收基线**：`pytest tests/test_sandbox.py -v` **58 PASSED, 1 SKIPPED**（`reason="Docker Desktop daemon is not running"`，共计 59 项测试） · `src/sandbox/` 5 源码文件 `mypy --strict` 0 issues · `ruff check src/sandbox tests/test_sandbox.py examples/04_async_docker_sandbox.py` **All checks passed (0 issues)** · `python examples/04_async_docker_sandbox.py --offline` 退出码 `0` · **`src/core/` 与 `src/providers/` 零修改、`pyproject.toml` 零新增第三方依赖**

---

## 目录

1. [阶段目标与架构全景](#1-阶段目标与架构全景)
   - [1.1 阶段定位与上下游数据/控制流关系](#11-阶段定位与上下游数据控制流关系)
   - [1.2 宿主机控制面 / 容器数据面 / 三道纵深防御架构全景图](#12-宿主机控制面--容器数据面--三道纵深防御架构全景图)
   - [1.3 端到端全生命周期时序图（启动 → 三道防线 → `execd` 进程树托管 → 销毁与持久化）](#13-端到端全生命周期时序图启动--三道防线--execd-进程树托管--销毁与持久化)
2. [核心设计决策与工程权衡（Why）](#2-核心设计决策与工程权衡why)
   - [2.1 借鉴 OpenSandbox 控制/数据面分离思想而非黑盒调 Docker SDK](#21-借鉴-opensandbox-控制数据面分离思想而非黑盒调-docker-sdk)
   - [2.2 `--network none` + Windows Docker Desktop 下选用 `docker exec -i` + `stdin` 取消/EOF 触发 `os.killpg`](#22---network-none--windows-docker-desktop-下选用-docker-exec--i--stdin-取消eof-触发-oskillpg)
   - [2.3 `execd.py` 纯标准库只读挂载、4 KiB 增量 UTF-8 解码与 Windows `os.read` 防崩溃](#23-execdpy-纯标准库只读挂载4-kib-增量-utf-8-解码与-windows-osread-防崩溃)
   - [2.4 Windows WSL2 `IO_REPARSE_TAG_LX_SYMLINK` 逐级 Fail-Closed 反符号链接机制](#24-windows-wsl2-io_reparse_tag_lx_symlink-逐级-fail-closed-反符号链接机制)
   - [2.5 无状态 `Agent` 与 Ephemeral Compute + Persistent Volume 解耦](#25-无状态-agent-与-ephemeral-compute--persistent-volume-解耦)
   - [2.6 QA 实测捕获并闭环的 2 处真实缺陷复盘](#26-qa-实测捕获并闭环的-2-处真实缺陷复盘)
3. [文件变更地图与推荐阅读顺序](#3-文件变更地图与推荐阅读顺序)
   - [3.1 新增文件地图与核心锚点索引](#31-新增文件地图与核心锚点索引)
   - [3.2 推荐代码阅读路线](#32-推荐代码阅读路线)
4. [逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解](#4-逐文件--逐类--逐核心变量--逐核心函数深度拆解)
   - [4.1 `src/sandbox/path_guard.py` — 三分区模型与逐级反符号链接路径守卫](#41-srcsandboxpath_guardpy--三分区模型与逐级反符号链接路径守卫)
   - [4.2 `src/sandbox/execd.py` — 容器内零外部依赖命令执行守护脚本](#42-srcsandboxexecdpy--容器内零外部依赖命令执行守护脚本)
   - [4.3 `src/sandbox/manager.py` — 宿主机异步控制面 `DockerSandbox` 与 TTL 巡检](#43-srcsandboxmanagerpy--宿主机异步控制面-dockersandbox-与-ttl-巡检)
   - [4.4 `src/sandbox/tools.py` — 无侵入沙箱工具工厂与 `RunSnapshot` 同步](#44-srcsandboxtoolspy--无侵入沙箱工具工厂与-runsnapshot-同步)
   - [4.5 `src/sandbox/__init__.py` 与 `examples/04_async_docker_sandbox.py` 速览](#45-srcsandbox__init__py-与-examples04_async_docker_sandboxpy-速览)
5. [慢动作单步走查（Step-by-Step Walkthrough）](#5-慢动作单步走查step-by-step-walkthrough)
   - [5.1 主链路：三分区初始化 → 读 `uploads/` → `execd` 执行 → 写 `outputs/` → 销毁后产物持久读取](#51-主链路三分区初始化--读-uploads--execd-执行--写-outputs--销毁后产物持久读取)
   - [5.2 异常链路一：超时、`cancel_event` 与外部 `Task.cancel()` 下整棵进程树 `SIGTERM -> SIGKILL` 清理](#52-异常链路一超时cancel_event-与外部-taskcancel-下整棵进程树-sigterm---sigkill-清理)
   - [5.3 异常链路二：容器 OOM 崩溃重建 `recreate()` 无损卷续跑 + 路径穿越 / WSL2 symlink 拦截](#53-异常链路二容器-oom-崩溃重建-recreate-无损卷续跑--路径穿越--wsl2-symlink-拦截)
6. [测试覆盖矩阵与验证实录](#6-测试覆盖矩阵与验证实录)
   - [6.1 AC1–AC6 至 `tests/test_sandbox.py` 全量 59 项测试覆盖矩阵](#61-ac1ac6-至-teststest_sandboxpy-全量-59-项测试覆盖矩阵)
   - [6.2 质量门禁与实测验证实录](#62-质量门禁与实测验证实录)
7. [人工 Review 检查清单与断点建议](#7-人工-review-检查清单与断点建议)

---

## 1. 阶段目标与架构全景

### 1.1 阶段定位与上下游数据/控制流关系

Open-Agent 延续“冻结核心契约、零核心入侵、逐层外围叠代”的工程架构。Step 4 在不修改 `src/core/` 与 `src/providers/` 任何一行代码、不新增任何第三方依赖的前提下，补齐了隔离代码执行与三分区宿主机文件治理能力：

- **承接前序步骤（Step 1 / Step 2 / Step 3）的冻结契约**：
  - **Step 1（核心协议与类型）**：[DockerSandbox](../../src/sandbox/manager.py#L415-L1150) 100% 静态满足 [Sandbox](../../src/core/protocols.py#L172-L190) Protocol，命令执行返回冻结的 [ExecResult](../../src/core/types.py#L157-L166)，异常体系通过 [SandboxError](../../src/sandbox/path_guard.py#L63-L64) 直接继承 [AgentRuntimeError](../../src/core/exceptions.py#L6-L7)，快照绑定仅写入 [RunSnapshot](../../src/core/types.py#L206-L229) 已预留的纯字符串字段 `sandbox_workspace_dir` 与 `sandbox_container_id`。
  - **Step 2（护栏、分级调度与取消传播）**：[create_sandbox_tools](../../src/sandbox/tools.py#L27-L138) 生成的 3 个标准 `ToolSpec` 天然进入 `Runner` 的三阶段管线：
    - **第一道逻辑防线**：[RiskTieredToolGuardrail](../../src/core/guardrails.py#L815-L985) 拦截 `sandbox_exec` 中的高危 Shell 命令黑名单（如 `rm -rf /`、fork bomb、`curl | sh`）及向只读目录写入企图；
    - **分级并发/串行调度**：`sandbox_read_file` 标记为 `risk="read_only"` / `idempotency="idempotent"`，在同轮多工具调用中享受 `asyncio.gather` 并发读取；`sandbox_exec`（`exec_sandbox` / `non_idempotent`）与 `sandbox_write_file`（`write_local` / `idempotent`）保持串行执行，避免工作区写竞态；
    - **取消信号贯通**：`Runner` 注入 [TurnContext.cancel_event](../../src/core/types.py#L261-L269)，由 `sandbox_exec` 自动透传给 `DockerSandbox.exec_cmd(..., cancel_event=ctx.cancel_event)`；`Runner` 单工具超时触发 `asyncio.CancelledError` 时，`exec_cmd` 同样清理容器进程树后再原样传播取消。
  - **Step 3（Windows `ProactorEventLoop` 子进程最佳实践）**：延续 Step 3 `StdioTransport` 验证通过的 10 MiB `StreamReader` 上限、独立 Task 排空 `stderr` 防 4 KiB 管道死锁、以及 `finally` 强制回收所有 `Task` 与子进程句柄避免 `ResourceWarning` 的工程纪律。
- **面向后续步骤（Step 5 / Step 6）的解耦接口**：
  - **Step 5（上下文卸载与压缩）**：`sandbox_exec` 截断上限（默认 128 KiB）与 `sandbox_read_file` 文件上限（默认 2 MiB）先在沙箱边界做第一道防 OOM 限流，再由 `Runner` 将超长工具输出交给 `OffloadStore` 磁盘卸载。
  - **Step 6（SQLite WAL 崩溃恢复与 HITL 挂起恢复）**：`Agent` 严禁持有 `DockerSandbox` 活跃实例，`RunSnapshot` 仅持久化纯 JSON 字符串 `sandbox_workspace_dir`（即宿主机 `run_root`）与 `sandbox_container_id`；进程重启或容器 OOM 后，恢复逻辑可依据 `run_root` 调用 `DockerSandbox.recreate()` 挂载原三分区无缝续跑，且 `sandbox_exec` 的 `non_idempotent` 元数据可保护 WAL 账本在崩溃恢复时不误重放带副作用命令。

### 1.2 宿主机控制面 / 容器数据面 / 三道纵深防御架构全景图

```mermaid
flowchart TD
    Caller["调用方 / AgentRunner"] --> ToolsFactory["create_sandbox_tools(sandbox, bind_snapshot=True) [src/sandbox/tools.py]"]
    ToolsFactory --> StatelessAgent["无状态 Agent(tools=[sandbox_exec, sandbox_read_file, sandbox_write_file])"]
    StatelessAgent --> Runner["Runner.run() / run_streamed() (src/core/runner.py)"]

    subgraph Defense1["第一道防线: 逻辑层风控护栏 (src/core/guardrails.py)"]
        Runner --> Guardrail["RiskTieredToolGuardrail.check()"]
        Guardrail -- "命中高危 Shell 或 readonly_paths" --> ToolErr1["阻断并回填 role='tool' 助模型自愈"]
    end

    Guardrail -- "放行" --> Dispatch{"按 ToolSpec.risk 分级调度"}
    Dispatch -- "read_only (并发)" --> ToolRead["sandbox_read_file(rel_path)"]
    Dispatch -- "write_local (串行)" --> ToolWrite["sandbox_write_file(rel_path, content)"]
    Dispatch -- "exec_sandbox (串行)" --> ToolExec["sandbox_exec(cmd, timeout_sec) 透传 ctx.cancel_event"]

    ToolRead --> SyncSnap["_sync_snapshot(ctx): 写入 RunSnapshot 纯 JSON 字段"]
    ToolWrite --> SyncSnap
    ToolExec --> SyncSnap

    subgraph HostControl["宿主机异步控制面 (src/sandbox/manager.py)"]
        SyncSnap --> Manager["DockerSandbox (实现 Sandbox Protocol)"]
        Manager -- "start() / recreate()" --> DockerRun["docker run -d --rm (硬化参数 + TTL 标签)"]
        Manager -- "destroy() / cleanup_expired_containers()" --> DockerRm["docker ps / docker rm -f (幂等回收)"]
        Manager -- "exec_cmd()" --> DockerExec["asyncio.create_subprocess_exec: docker exec -i cid python3 /sandbox/_execd.py (limit=10MiB + stderr_task 排空)"]
        Manager -- "read_file() / write_file()" --> ToThread["asyncio.to_thread() 非阻塞文件 I/O (max_file_bytes + POSIX O_NOFOLLOW)"]
    end

    subgraph Defense2["第二道防线: 宿主机路径守卫 (src/sandbox/path_guard.py)"]
        ToThread --> PathGuard["resolve_sandbox_path(run_root, rel_path, allow_write)"]
        PathGuard --> Step123["Step 1-3: 拒绝对路径 / .. / ADS / 保留名 / uploads 写入"]
        Step123 --> Step456["Step 4-6: 逐级 is_forbidden_link() (symlink + junction + WSL2 0xA000001D) + is_relative_to"]
        Step456 -- "命中非法路径/重解析点" --> ToolErr2["抛 SandboxPathError -> Runner 转为 tool_error"]
        Step456 -- "通过校验" --> HostFS["宿主机持久化三分区目录: workspace_root/run_id/{uploads,workspace,outputs}"]
    end

    subgraph Defense3["第三道防线: 容器内核隔离与数据面进程组 (Docker + src/sandbox/execd.py)"]
        DockerRun --> Container["python:3.12-slim 容器 (--network none --read-only --cap-drop ALL --pids-limit 64 --security-opt no-new-privileges --tmpfs /tmp:rw,noexec,nosuid,size=64m)"]
        HostFS -. "-v uploads:ro / workspace:rw / outputs:rw" .-> Container
        ExecdFile["宿主机 src/sandbox/execd.py (纯 Python 3.12 标准库)"] -. "-v ...:/sandbox/_execd.py:ro" .-> Container
        DockerExec <-- "stdin: 启动帧 / cancel 帧 / EOF ; stdout: JSON-Lines 输出帧 + exit 终态帧" --> ExecdProc["容器内 per-exec _execd.py"]
        ExecdProc --> WatchStdin["_watch_stdin 线程: 监听 cancel 帧与 stdin EOF"]
        ExecdProc --> PumpThreads["_pump_stream 双线程: 4 KiB 块读 + 增量 UTF-8 + 字节截断排空"]
        ExecdProc --> ChildGroup["spawn_command: /bin/sh -c (start_new_session=True, pgid == proc.pid, stdin=DEVNULL)"]
        WatchStdin -- "cancel / EOF / timeout" --> KillPG["terminate_process_tree: os.killpg(SIGTERM -> grace -> SIGKILL)"]
        KillPG --> ChildGroup
    end
```

### 1.3 端到端全生命周期时序图（启动 → 三道防线 → `execd` 进程树托管 → 销毁与持久化）

```mermaid
sequenceDiagram
    autonumber
    participant App as "业务调用方"
    participant SB as "DockerSandbox (manager.py)"
    participant PG as "path_guard.py"
    participant Run as "Runner + RiskTieredToolGuardrail"
    participant Cli as "docker CLI 子进程"
    participant Exd as "容器内 _execd.py"
    participant Tree as "用户命令进程树 (pgid)"

    App->>SB: "async with DockerSandbox() as sandbox; await sandbox.start(run_id, workspace_root)"
    SB->>PG: "ensure_run_dirs(workspace_root, run_id)"
    PG-->>SB: "返回 RunSandboxDirs(uploads / workspace / outputs)"
    SB->>Cli: "docker run -d --rm --network none --read-only ... -v execd.py:/sandbox/_execd.py:ro ... sleep infinity"
    Cli-->>SB: "返回 container_id"

    App->>Run: "runner.run_streamed(agent(tools=create_sandbox_tools(sandbox)), prompt, cancel_event)"
    Run->>Run: "第 1 道防线: RiskTieredToolGuardrail.check() 放行或阻断"
    Run->>SB: "sandbox_exec -> _sync_snapshot(ctx) -> sandbox.exec_cmd(cmd, timeout_sec, cancel_event)"
    SB->>Cli: "docker exec -i cid python3 /sandbox/_execd.py (limit=10MiB)"
    activate Exd
    SB->>SB: "启动 stderr_task 后台排空 proc.stderr"
    SB->>Exd: "写入首行启动 JSON 帧 {cmd, cwd, timeout_sec, max_output_bytes, kill_grace_sec} (保持 stdin 打开)"
    Exd->>Tree: "spawn_command: /bin/sh -c cmd (start_new_session=True, stdin=DEVNULL)"
    activate Tree

    loop "实时流式执行与字节预算控制"
        Tree-->>Exd: "stdout/stderr 原始字节流"
        Exd->>Exd: "_pump_stream: 4 KiB 块读 + 增量 UTF-8 + budget_lock 截断/排空"
        Exd-->>SB: "JSON-Lines 帧: {'stream':'stdout','data':'...'}"
        SB->>SB: "_read_execd_frames: 宿主机二次字节兜底校验"
    end

    alt "正常完成"
        Tree-->>Exd: "进程退出 (returncode)"
        deactivate Tree
        Exd->>Exd: "排空双流读取线程 (若后台孤儿占管则 killpg 清理)"
        Exd-->>SB: "终态帧: {'type':'exit','exit_code':0,'timed_out':false,'cancelled':false,...}"
        deactivate Exd
        SB-->>Run: "返回 ExecResult -> JSON 字符串回填 role='tool'"
    else "运行中触发 cancel_event 或外部 Task.cancel()"
        Run->>SB: "cancel_event.set() 或 asyncio.CancelledError"
        SB->>Exd: "写入 {'action':'cancel'} + drain + 关闭 stdin (送出 EOF)"
        Exd->>Tree: "_watch_stdin 唤醒主循环 -> terminate_process_tree(SIGTERM -> grace -> SIGKILL)"
        Exd-->>SB: "终态帧: {'type':'exit','exit_code':130,'cancelled':true,...}"
        SB-->>Run: "返回 ExecResult(cancelled=True) 或清理后原样重抛 CancelledError"
    end

    Run->>SB: "sandbox_write_file('outputs/summary.txt', text)"
    SB->>PG: "to_thread -> resolve_sandbox_path(run_root, rel_path, allow_write=True)"
    PG-->>SB: "逐级非链接校验通过 -> 写入宿主机 outputs/summary.txt"

    App->>SB: "退出 async with -> await sandbox.destroy()"
    SB->>Cli: "docker rm -f cid (清空 _container_id，保留 _dirs)"
    App->>SB: "await sandbox.read_file('outputs/summary.txt') (容器销毁后产物仍持久可读)"
```

---

## 2. 核心设计决策与工程权衡（Why）

### 2.1 借鉴 OpenSandbox 控制/数据面分离思想而非黑盒调 Docker SDK

OpenSandbox 的核心架构价值在于将**宿主机控制面**（容器编排、配额、TTL 生命周期、卷隔离）与**容器内执行面 `execd`**（命令拉起、流式回传、超时/取消信号下发与进程树回收）清晰解耦。但我们在引入该思想时做了面向轻量 Agent Runtime 的务实裁剪：

| 维度 | 重型方案（`docker-py`/`aiodocker` + 容器常驻 HTTP `execd`） | Step 4 落地架构（`asyncio.create_subprocess_exec("docker")` + per-exec 只读挂载 `execd.py`） | 工程权衡与规避的坑点 |
| :--- | :--- | :--- | :--- |
| **依赖与体积** | 引入 `docker` / `aiohttp` 等大型依赖树，`docker-py` 默认同步阻塞事件循环 | **零新增第三方依赖**，仅依赖 Python 3.12 标准库 `asyncio` | 避免 Windows Named Pipe（`npipe:////./pipe/docker_engine`）在 `aiodocker` 中的兼容性雷区与同步 SDK 阻塞 `ProactorEventLoop` |
| **容器攻击面** | 需开放容器网络/端口或挂载 Unix Socket，容器内常驻监听进程 | 坚持 **`--network none`** 完全断网，零端口暴露、零常驻 HTTP Server | 彻底消除“Agent 写代码本地请求 `127.0.0.1` 攻击常驻 `execd` API”的横向逃逸路径 |
| **镜像维护成本** | 必须维护自定义 Dockerfile 镜像构建与分发流水线 | 直接复原官方 `python:3.12-slim`，以 `-v execd.py:/sandbox/_execd.py:ro` 注入 | 零镜像构建成本，且只读挂载保证容器内恶意代码无法篡改 `_execd.py` |
| **可测试性** | 强耦合真实 Docker Daemon，CI 无 Docker 环境难以验证核心协议 | 注入 `AsyncSubprocessRunner`，离线直接桥接本机真实 `execd.py` 子进程 | 无 Docker Desktop 环境也能 100% 实测 JSON-Lines 分帧、4 KiB 截断、孙进程树 `SIGTERM->SIGKILL` |

### 2.2 `--network none` + Windows Docker Desktop 下选用 `docker exec -i` + `stdin` 取消/EOF 触发 `os.killpg`

在 `--network none` 隔离容器与 Windows Docker Desktop（WSL2 后端）组合下，**宿主机杀掉 `docker exec` 客户端进程并不会自动杀死容器内的命令进程树**——`docker exec` 客户端在 Windows 上只是一个连接到 Docker Engine API 的中继进程，宿主机强杀它后，容器内的 `python3` 及其派生的孙进程会变成孤儿继续空转消耗 CPU/内存直至容器销毁。

Step 4 采用 **全双工 `docker exec -i` + 宿主机保持 `stdin` 开启** 的双保险控制协议彻底解决该痛点：
1. **显式控制帧**：运行期宿主机触发 `cancel_event` 或遭遇 `asyncio.CancelledError` 时，立即向 `proc.stdin` 写入 `{"action":"cancel"}\n` 并 `drain()`；
2. **隐式断连兜底（`stdin` EOF）**：紧随其后关闭 `proc.stdin`；即便宿主机进程意外崩溃（被任务管理器 `SIGKILL` 强杀），操作系统也会关闭管道写端，Docker Engine 将 `EOF` 透传到容器内 `_execd.py` 的 `stdin`；
3. **进程组原子清剿**：容器内 `_execd.py` 的后台守护线程 `_watch_stdin` 只要读到 `{"action":"cancel"}` **或** `stdin` EOF，立即唤醒主循环调用 `terminate_process_tree()`：因为 `spawn_command()` 创建子进程时指定了 `start_new_session=True`（Unix 下子进程自动成为新会话与新进程组组长 `pgid == proc.pid`），`os.killpg(pgid, SIGTERM)` → 宽限等待 → `os.killpg(pgid, SIGKILL)` 能够将子进程及所有孙进程一锅端，且通过 `stdin=subprocess.DEVNULL` 严防用户命令抢读控制通道。

### 2.3 `execd.py` 纯标准库只读挂载、4 KiB 增量 UTF-8 解码与 Windows `os.read` 防崩溃

- **纯标准库与 AST 静态门禁**：[execd.py](../../src/sandbox/execd.py#L17-L28) 仅导入 11 个标准库模块，严禁 `src.*` 或第三方包导入（甚至特意未导入 `math`，而是自写 4 行 [_is_finite_number](../../src/sandbox/execd.py#L37-L49)）。测试套件通过 [test_ac2_execd_zero_external_dependencies_ast](../../tests/test_sandbox.py#L800-L833) 做 AST 静态白名单锁死，确保该文件永远可单独挂载进任意干净容器。
- **4 KiB 固定块读 + 增量 UTF-8 解码 + 截断后持续排空**：
  - 若使用 `pipe.readline()`，用户代码执行 `print("X" * 500_000_000, end="")`（无换行大输出）会在遇到 `\n` 前撑爆容器内存（OOMKilled）；改为 `pipe.read(4096)`（[execd.py#L334](../../src/sandbox/execd.py#L334)）将单次内存驻留锁死在 4 KiB。
  - 若对每个 4 KiB 块直接 `.decode("utf-8", errors="replace")`，3 字节中文字符跨 4096 字节边界时会被劈碎为 `\ufffd` 乱码；改为每个流独立维护 `codecs.getincrementaldecoder("utf-8")(errors="replace")`（[execd.py#L330](../../src/sandbox/execd.py#L330)），跨块多字节自动暂存拼接。
  - 达到 `max_output_bytes` 后，绝不直接退出读循环或关闭管道（否则写端触发 `SIGPIPE` 或填满 4 KiB/64 KiB OS 管道缓冲区引发子进程永久阻塞死锁），而是置 `local_truncated = True` 后继续 `pipe.read(4096)` 丢弃直至 EOF（[execd.py#L337-L339](../../src/sandbox/execd.py#L337-L339)）。
- **底层 `os.read(stdin_fd, ...)` 规避 Windows 退出期访问冲突**：[execd.py#L276-L297](../../src/sandbox/execd.py#L276-L297) 与 [execd.py#L403-L428](../../src/sandbox/execd.py#L403-L428) 优先提取 `stdin_fd = sys.stdin.buffer.fileno()` 并配合 `stdin_pending` 缓冲区直接调用 `os.read(stdin_fd, READ_CHUNK_BYTES)`。这是针对 Windows CPython 的真实生产级防御：当守护线程阻塞在 `sys.stdin.buffer.readline()`（持有 `io.BufferedReader` C 层内部锁与缓冲区）时，若主线程率先结束触发解释器销毁，Windows 下可能触发 `0xC0000005` 访问冲突崩溃；改用无缓冲底层 `os.read` 后彻底消除该竞态。
- **宿主机同步防御 4 KiB 死锁与 64 KiB 行截断**：[manager.py](../../src/sandbox/manager.py#L106-L122) 中所有 `asyncio.create_subprocess_exec` 显式传入 `limit=cfg.stream_limit_bytes`（默认 `10 MiB`，突破 Python 默认 `64 KiB` 行上限），并在子进程拉起瞬间立即创建后台 `stderr_task` 持续排空 `proc.stderr`，杜绝 Windows 4 KiB 匿名管道死锁。

### 2.4 Windows WSL2 `IO_REPARSE_TAG_LX_SYMLINK` 逐级 Fail-Closed 反符号链接机制

这是一个在跨平台（Windows 宿主机 + Linux 容器）Docker 沙箱中极易踩中的高危安全盲区：
- **漏洞成因**：容器内恶意代码执行 `ln -s /etc/passwd /sandbox/workspace/evil_link` 后，在 Windows + Docker Desktop (WSL2) 的绑定挂载卷上，该条目会表现为带 `IO_REPARSE_TAG_LX_SYMLINK (0xA000001D)` 重解析点标签的文件对象，且指向 Linux 路径 `/etc/passwd`（在 Windows 宿主机看来属于“悬空目标”或非标准 NTFS 链接）。如果宿主机代码天真地依赖 `Path.resolve()`，在 Windows 上 `Path.resolve()` 可能**不会解析 Linux 风格的符号链接**，误以为它仍位于 `<run_root>/workspace/evil_link` 内部从而放行！
- **纵深拦截方案（[path_guard.py#L131-L172](../../src/sandbox/path_guard.py#L131-L172) & [L321-L328](../../src/sandbox/path_guard.py#L321-L328)）**：
  1. [is_forbidden_link](../../src/sandbox/path_guard.py#L131-L172) 依次检测：① `path.is_symlink()`；② Python 3.12 `path.is_junction()`（Windows NTFS 目录联接点，无需管理员权限即可通过 `mklink /J` 创建）；③ `os.lstat(path)` 的 `stat.S_ISLNK(st.st_mode)` 与 `getattr(st, "st_reparse_tag", 0) in {0xA000000C, 0xA0000003, 0xA000001D}`；
  2. [resolve_sandbox_path](../../src/sandbox/path_guard.py#L321-L328) 的 Step 5 从规范锚点 `base_root` 起，对拆解出的**每一个路径组件**逐级调用 `is_forbidden_link(current)`——即便访问的是尚不存在的深层路径 `workspace/lx_escape/nested/new.txt`，在首次步进到中间目录 `lx_escape` 时就会立即拦截抛 `SandboxPathError`；
  3. 宿主机 `read_file` 与 `write_file` 在实际 `open` 前还会二次检查 `is_forbidden_link`，且在 POSIX 平台额外加上 `os.O_NOFOLLOW` 标志（捕获 `ELOOP` 转为 `SandboxPathError`），将 TOCTOU 竞争窗口压至最低。

### 2.5 无状态 `Agent` 与 Ephemeral Compute + Persistent Volume 解耦

- **无状态 `Agent`**：`DockerSandbox` 实例由外部调用方通过 `async with DockerSandbox() as sandbox:` 托管，仅通过闭包注入到 [create_sandbox_tools](../../src/sandbox/tools.py#L27-L138) 产出的 3 个纯 `ToolSpec` 中。`Agent` 对象本身无 `sandbox` 属性（见 [test_sandbox.py#L1627](../../tests/test_sandbox.py#L1627) 断言）。
- **计算容器短暂化 + 宿主机三分区持久化**：`destroy()` 仅执行 `docker rm -f <cid>` 并清空 `self._container_id = None`，**刻意保留** `self._dirs`、`self._run_id`、`self._workspace_root` 与宿主机磁盘文件（[manager.py#L1082-L1103](../../src/sandbox/manager.py#L1082-L1103)）。这带来了两个核心工程收益：
  1. 退出 `async with DockerSandbox()` 销毁容器释放算力后，业务方仍可继续安全调用 `await sandbox.read_file("outputs/summary.txt")` 采集最终交付物；
  2. 容器遭遇 OOMKilled 或异常崩溃后，调用 `await sandbox.recreate()` 即可在百毫秒级挂载同一三分区拉起新容器续跑，`workspace/` 中的中间代码与检查点零丢失。

### 2.6 QA 实测捕获并闭环的 2 处真实缺陷复盘

在 Step 4 实现后的 QA 攻防与回归实测中，共捕获并彻底闭环了 2 处极具代表性的真实工程缺陷，现记录其根因与修复锚点：

1. **缺陷 #1：`path_guard.py` 中 `is_forbidden_link()` 权限异常与 Windows 损坏重解析点 Fail-Closed 缺口**
   - **原始隐患**：早期实现仅对 `os.lstat(path)` 包裹了 `try...except OSError`，但把 `path.is_symlink()` 与 `path.is_junction()` 放在了 `try` 块之外；在真实内核返回 `PermissionError(EACCES)` 或 Windows 损坏重解析点错误 `WinError 1920 (ERROR_CANT_ACCESS_FILE)` 时，若底层 `os.stat`/`os.lstat` 在前置探测阶段抛出未捕获异常（或被不同 Python 版本 `pathlib` 静默降级为 `False`），可能导致未受控异常泄漏或误判放行，违背 Fail-Closed 安全原则。
   - **修复方案**（[path_guard.py#L148-L165](../../src/sandbox/path_guard.py#L148-L165)）：将 `path.is_symlink()`、`is_junction()` 与 `os.lstat(path)` 全部统一收口至同一个 `try` 块中；仅允许 `(FileNotFoundError, NotADirectoryError)` 表示路径尚未创建而返回 `False`，其余任意 `OSError` 一律强制包装抛出 `SandboxPathError`。
   - **回归测试锚点**：[test_ac1_is_forbidden_link_fail_closed_on_stat_permission_and_corrupt_reparse_error](../../tests/test_sandbox.py#L762-L793) 同时 patch `os.stat` 与 `os.lstat` 注入 `EACCES` 与 `WinError 1920`，验证 100% 抛出 `SandboxPathError`。

2. **缺陷 #2：`manager.py` 中 `exec_cmd()` 遭遇 `asyncio.CancelledError` 时过早强杀 `execd` 导致孙进程孤儿泄漏**
   - **原始隐患**：当外部调用 `Task.cancel()` 或 `Runner` 触发 `tool_timeout_sec` 取消 `exec_cmd()` 协程时，早期 `except asyncio.CancelledError:` 仅写入 `{"action":"cancel"}\n` 并同步 `close()` 后就立刻 `proc.kill()`（或直接坠入 `finally` 的 `_kill_and_reap(proc)`）。结果宿主机在毫秒级杀死了 `execd.py`（或 `docker exec`），导致 `execd.py` 还没来得及执行完 `terminate_process_tree()`（`SIGTERM -> grace -> SIGKILL` / Windows `taskkill /T /F`）就已毙命，其派生的孙进程（如 `sleeper_task.py` 下的子 Python 进程）沦为孤儿进程永久残留！
   - **修复方案**（[manager.py#L904-L925](../../src/sandbox/manager.py#L904-L925)）：
     1. 先以 200 ms 有界超时 `await asyncio.wait_for(proc.stdin.drain(), timeout=0.2)` 尽力将 `{"action":"cancel"}\n` 刷出内核缓冲，随后关闭 `proc.stdin` 送出 EOF；
     2. 计算清理等待窗口 `cancel_wait_sec = min(self._config.host_cancel_grace_sec, max(0.5, self._config.execd_kill_grace_sec + 1.0))`，执行 `await asyncio.wait_for(proc.wait(), timeout=cancel_wait_sec)`，给 `execd.py` 留足完成整棵进程树 `SIGTERM -> SIGKILL` 清理并自行退出的时间；
     3. 若 `execd.py` 在窗口内正常退出则置 `reaped = True`，否则才降级 `proc.kill()` 兜底；最后严守取消传播红线原样 `raise`。
   - **回归测试锚点**：[test_ac3_exec_cmd_cancel_event_and_task_cancel_propagation](../../tests/test_sandbox.py#L1293-L1336) 拉起真实双层进程树并在 `coro_task.cancel()` 后用 Windows `OpenProcess` / POSIX `os.kill(pid, 0)` 断言孙进程 PID 彻底消亡。

---

## 3. 文件变更地图与推荐阅读顺序

### 3.1 新增文件地图与核心锚点索引

Step 4 共新增 8 个文件（`src/core/`、`src/providers/` 与 `pyproject.toml` 零改动）：

| 序号 | 文件路径 | 行数 | 角色定位 | 核心类与关键函数精确锚点 |
| :---: | :--- | :---: | :--- | :--- |
| 1 | [src/sandbox/path_guard.py](../../src/sandbox/path_guard.py#L1-L338) | 338 | 三分区目录模型与逐级反符号链接路径守卫（最底层安全基座） | [SandboxError](../../src/sandbox/path_guard.py#L63-L64) · [SandboxPathError](../../src/sandbox/path_guard.py#L67-L68) · [RunSandboxDirs](../../src/sandbox/path_guard.py#L71-L87) · [validate_run_id](../../src/sandbox/path_guard.py#L104-L128) · [is_forbidden_link](../../src/sandbox/path_guard.py#L131-L172) · [ensure_run_dirs](../../src/sandbox/path_guard.py#L198-L234) · [resolve_sandbox_path](../../src/sandbox/path_guard.py#L237-L338) |
| 2 | [src/sandbox/execd.py](../../src/sandbox/execd.py#L1-L534) | 534 | 容器内独立零依赖执行守护脚本（只读挂载 `/sandbox/_execd.py:ro`） | [_is_finite_number](../../src/sandbox/execd.py#L37-L49) · [spawn_command](../../src/sandbox/execd.py#L52-L86) · [terminate_process_tree](../../src/sandbox/execd.py#L89-L181) · [_parse_launch_frame](../../src/sandbox/execd.py#L184-L230) · [run_execd](../../src/sandbox/execd.py#L233-L530) |
| 3 | [src/sandbox/manager.py](../../src/sandbox/manager.py#L1-L1263) | 1263 | 宿主机纯 `asyncio` 控制面、TTL 巡检与 Docker 可用性探测 | [AsyncProcessHandle](../../src/sandbox/manager.py#L54-L87) · [AsyncSubprocessRunner](../../src/sandbox/manager.py#L90-L103) · [DockerSandboxConfig](../../src/sandbox/manager.py#L125-L221) · [_run_docker_command](../../src/sandbox/manager.py#L328-L404) · [DockerSandbox](../../src/sandbox/manager.py#L415-L1150) · [exec_cmd](../../src/sandbox/manager.py#L595-L930) · [read_file](../../src/sandbox/manager.py#L932-L997) · [write_file](../../src/sandbox/manager.py#L999-L1080) · [recreate](../../src/sandbox/manager.py#L1105-L1122) · [cleanup_expired_containers](../../src/sandbox/manager.py#L1152-L1233) · [check_docker_available](../../src/sandbox/manager.py#L1236-L1263) |
| 4 | [src/sandbox/tools.py](../../src/sandbox/tools.py#L1-L138) | 138 | 无侵入工具工厂与 `RunSnapshot` 同步 | [create_sandbox_tools](../../src/sandbox/tools.py#L27-L138) · [_sync_snapshot](../../src/sandbox/tools.py#L55-L61) · [sandbox_exec](../../src/sandbox/tools.py#L69-L96) · [sandbox_read_file](../../src/sandbox/tools.py#L104-L111) · [sandbox_write_file](../../src/sandbox/tools.py#L119-L136) |
| 5 | [src/sandbox/\_\_init\_\_.py](../../src/sandbox/__init__.py#L1-L58) | 58 | 包统一导出入口（20 个公开符号，刻意隔离 `execd.py`） | [`__all__`](../../src/sandbox/__init__.py#L37-L58) |
| 6 | [examples/04_async_docker_sandbox.py](../../examples/04_async_docker_sandbox.py#L1-L571) | 571 | 离线（桥接真实 `execd.py`）/ 真机 Docker 双模式端到端示例 | [_OfflineDockerBridgeRunner](../../examples/04_async_docker_sandbox.py#L190-L258) · [_OfflineScriptedSandboxProvider](../../examples/04_async_docker_sandbox.py#L261-L371) · [_run_agent_pipeline](../../examples/04_async_docker_sandbox.py#L391-L445) · [_run_offline_demo](../../examples/04_async_docker_sandbox.py#L448-L482) · [_run_real_docker_demo](../../examples/04_async_docker_sandbox.py#L485-L551) |
| 7 | [tests/test_sandbox.py](../../tests/test_sandbox.py#L1-L1849) | 1849 | AC1–AC6 全量 59 项测试（离线单测 + 真实 `execd` 子进程 + 显式 `skipif` 真机 Docker 集成） | [_OfflineDockerHarness](../../tests/test_sandbox.py#L362-L461) · AC1 ([L504-L793](../../tests/test_sandbox.py#L504-L793)) · AC2 ([L800-L1053](../../tests/test_sandbox.py#L800-L1053)) · AC3/AC4 ([L1061-L1471](../../tests/test_sandbox.py#L1061-L1471)) · AC5 ([L1479-L1777](../../tests/test_sandbox.py#L1479-L1777)) · AC6 ([L1785-L1849](../../tests/test_sandbox.py#L1785-L1849)) |
| 8 | [docs/specs/step4_spec.md](../../docs/specs/step4_spec.md#L1-L664) | 664 | Step 4 冻结设计规格与 AC1–AC6 验收标准 | 精确契约 ([L53-L562](../../docs/specs/step4_spec.md#L53-L562)) · 验收清单 ([L634-L664](../../docs/specs/step4_spec.md#L634-L664)) |

### 3.2 推荐代码阅读路线

建议按**自底向上、由静到动**的顺序阅读，约 35–45 分钟可完全吃透全部细节：

1. **安全基座（5 分钟）**：先读 [path_guard.py](../../src/sandbox/path_guard.py#L27-L338)，重点掌握 `is_forbidden_link` 的三层探测逻辑和 `resolve_sandbox_path` 的 6 步流水线；
2. **容器执行面（10 分钟）**：再读 [execd.py](../../src/sandbox/execd.py#L30-L534)，弄清 JSON-Lines 有线协议、4 线程协同模型（`stdout`/`stderr`/`wait`/`stdin`）以及进程树强杀顺序；
3. **宿主机控制面（15 分钟）**：精读 [manager.py](../../src/sandbox/manager.py#L125-L1263)，重点关注 `_build_docker_run_args` 的硬化参数矩阵、`exec_cmd` 的三大分支（A 取消 / B 兜底超时 / C 正常或崩溃）与 `CancelledError` 清理窗口，以及 `read_file`/`write_file` 的 `O_NOFOLLOW`；
4. **工具与端到端联调（5 分钟）**：读 [tools.py](../../src/sandbox/tools.py#L27-L138) 和 [04_async_docker_sandbox.py](../../examples/04_async_docker_sandbox.py#L190-L551)，理解无状态 `Agent` 集成与离线桥接真实 `execd.py` 的精巧测试架构；
5. **攻防测试印证（5 分钟）**：最后对照 [test_sandbox.py](../../tests/test_sandbox.py#L504-L1849) 核查每一个边界用例。

---

## 4. 逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解

### 4.1 `src/sandbox/path_guard.py` — 三分区模型与逐级反符号链接路径守卫

#### 4.1.1 常量、异常与数据模型字段表

| 符号名称 | 行号 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :---: | :--- | :--- | :--- |
| `SANDBOX_ZONES` | [L28](../../src/sandbox/path_guard.py#L28) | `tuple[str, ...]` | 三分区顶层目录白名单 `("uploads", "workspace", "outputs")` | 模块常量，不可变 |
| `WRITABLE_ZONES` | [L30](../../src/sandbox/path_guard.py#L30) | `frozenset[str]` | 允许写入的分区集合 `{"workspace", "outputs"}` | 模块常量，不可变 |
| `READONLY_ZONES` | [L32](../../src/sandbox/path_guard.py#L32) | `frozenset[str]` | 只读输入分区集合 `{"uploads"}` | 模块常量，不可变 |
| `CONTAINER_SANDBOX_ROOT` | [L35](../../src/sandbox/path_guard.py#L35) | `str` | 容器内沙箱根目录 `"/sandbox"` | 模块常量，供 `manager.py` 拼装卷与校验 `cwd` |
| `CONTAINER_EXECD_PATH` | [L36](../../src/sandbox/path_guard.py#L36) | `str` | 容器内只读挂载的守护脚本路径 `"/sandbox/_execd.py"` | 模块常量，供 `docker run` 与 `docker exec` 引用 |
| `_RUN_ID_RE` | [L39](../../src/sandbox/path_guard.py#L39) | `re.Pattern[str]` | 合法 `run_id` 正则 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`（1..128 字符） | 模块导入期预编译 |
| `_WINDOWS_FORBIDDEN_REPARSE_TAGS` | [L42-L48](../../src/sandbox/path_guard.py#L42-L48) | `frozenset[int]` | Windows 禁止穿越重解析点标签：`0xA000000C`（NTFS symlink）、`0xA0000003`（mount point / junction）、`0xA000001D`（WSL2 `IO_REPARSE_TAG_LX_SYMLINK`） | 模块常量，供 `is_forbidden_link` 匹配 `st.st_reparse_tag` |
| `_WINDOWS_RESERVED_STEMS` | [L51-L60](../../src/sandbox/path_guard.py#L51-L60) | `frozenset[str]` | Windows 保留设备名集合（`CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9`） | 模块常量，防设备名拒绝服务与文件覆盖异常 |
| `SandboxError` | [L63-L64](../../src/sandbox/path_guard.py#L63-L64) | `class(AgentRuntimeError)` | 沙箱生命周期、执行协议或基础设施受控异常基类 | 归入 `src.core.exceptions` 统一受控异常体系 |
| `SandboxPathError` | [L67-L68](../../src/sandbox/path_guard.py#L67-L68) | `class(SandboxError)` | 路径越界、只读区写入、符号链接逃逸或非法目录异常 | 被 `Runner` 捕获转为 `tool_error` 回告模型 |
| `RunSandboxDirs.run_id` | [L83](../../src/sandbox/path_guard.py#L83) | `str` | 经校验的运行唯一标识 | `frozen=True` 不可变实例字段，由 `ensure_run_dirs` 构造 |
| `RunSandboxDirs.run_root` | [L84](../../src/sandbox/path_guard.py#L84) | `Path` | `<workspace_root>/<run_id>` 的宿主机规范绝对路径 | `frozen=True`，容器销毁后仍由 `DockerSandbox` 持有 |
| `RunSandboxDirs.uploads_dir` | [L85](../../src/sandbox/path_guard.py#L85) | `Path` | `<run_root>/uploads`，容器挂载 `:ro` | `frozen=True` |
| `RunSandboxDirs.workspace_dir` | [L86](../../src/sandbox/path_guard.py#L86) | `Path` | `<run_root>/workspace`，容器挂载 `:rw` | `frozen=True` |
| `RunSandboxDirs.outputs_dir` | [L87](../../src/sandbox/path_guard.py#L87) | `Path` | `<run_root>/outputs`，容器挂载 `:rw` | `frozen=True` |

#### 4.1.2 核心函数逐个拆解

1. **`_is_windows_reserved_name(segment: str) -> bool`**（[L90-L101](../../src/sandbox/path_guard.py#L90-L101)）
   - **逻辑**：按 Windows Win32 命名规则取首个 `.` 之前的主名并转大写（`segment.split(".", 1)[0].upper()`），判断是否命中 `_WINDOWS_RESERVED_STEMS`。因此 `CON`、`nul.txt`、`COM1.log`、`prn.tar.gz` 都会被准确拦截。

2. **`validate_run_id(run_id: str) -> str`**（[L104-L128](../../src/sandbox/path_guard.py#L104-L128)）
   - **输入/返回**：`run_id: str` → 合法原字符串。
   - **四道拒绝分支**：① 非字符串或不匹配 `_RUN_ID_RE`（禁止空串、前导 `-`/`.`、空白、斜杠、`=` 等防 Docker `--label` 注入及超 128 字符）；② 包含 `".."` 子串；③ 以 `"."` 结尾（Windows 会静默剥离目录名末尾点号导致歧义）；④ 命中 `_is_windows_reserved_name`。任一失败即抛 `SandboxPathError`。

3. **`is_forbidden_link(path: Path) -> bool`**（[L131-L172](../../src/sandbox/path_guard.py#L131-L172)）
   - **核心探测流水线**：
     1. 统一在 `try:` 块内依次执行：`path.is_symlink()` → `getattr(path, "is_junction", None)`（兼容非 Windows / 低版本缺失属性）→ `st = os.lstat(path)`；
     2. **异常处理（Fail-Closed）**：仅 `(FileNotFoundError, NotADirectoryError)` 视为目标尚不存在返回 `False`；其他所有 `OSError`（如权限不足 `EACCES`、Windows 损坏重解析点 `WinError 1920`）立即包装抛出 `SandboxPathError`；
     3. **底层位与重解析点判断**：检查 `stat.S_ISLNK(st.st_mode)`，最后跨平台安全读取 `reparse_tag = getattr(st, "st_reparse_tag", 0)`，判断是否为整型且落在 `_WINDOWS_FORBIDDEN_REPARSE_TAGS` 内（涵盖 WSL2 `0xA000001D`）。

4. **`_ensure_safe_dir(target: Path, *, parents: bool = False) -> None`**（[L175-L195](../../src/sandbox/path_guard.py#L175-L195)）
   - **前置 + 后置双检防竞争**：先查 `is_forbidden_link(target)` 与 `target.exists() and not target.is_dir()`（防分区位置被预放普通文件）；再 `target.mkdir(parents=parents, exist_ok=True)`（`OSError` 转 `SandboxPathError`）；创建后**再次**校验 `is_forbidden_link(target) or not target.is_dir()` 降低并发替换风险。

5. **`ensure_run_dirs(workspace_root: str | Path, run_id: str) -> RunSandboxDirs`**（[L198-L234](../../src/sandbox/path_guard.py#L198-L234)）
   - **流程**：先 `validate_run_id(run_id)` → 拒绝空/空白/含 `\x00` 的 `workspace_root` → 安全创建 `workspace_root_path`（`parents=True`）并取规范锚点 `root_base = workspace_root_path.resolve()` → 安全创建 `run_root = root_base / validated_run_id` → 遍历 `SANDBOX_ZONES` 依次安全创建 `uploads`、`workspace`、`outputs` → 返回冻结的 `RunSandboxDirs`。

6. **`resolve_sandbox_path(run_root: str | Path, rel_path: str, *, allow_write: bool) -> Path`**（[L237-L338](../../src/sandbox/path_guard.py#L237-L338)）
   - **6 步纵深校验流水线**：
     - **Step 1（[L265-L277](../../src/sandbox/path_guard.py#L265-L277)）**：校验非空字符串、无 NUL 字节 `\x00`；反斜杠规整为 `/` 得到 `normalized`；四条件联合拒绝绝对路径与驱动器路径（`normalized.startswith("/")`、`PurePosixPath.is_absolute()`、`PureWindowsPath.is_absolute()`、`PureWindowsPath.drive != ""`），完整覆盖 `/etc/passwd`、`C:\Windows`、`C:workspace/a.txt`（Windows 驱动器相对路径）与 `\\server\share` UNC 路径；
     - **Step 2（[L280-L302](../../src/sandbox/path_guard.py#L280-L302)）**：按 `/` 拆分；**只要任意原始段为 `".."` 立即抛 `SandboxPathError`**（绝不静默折叠 `workspace/../uploads`）；跳过空段与 `"."`；逐段拦截 `":"`（防 NTFS ADS 如 `file.txt:Zone.Identifier`）、尾部空格或点号（`seg.endswith((" ", "."))`）及 `_is_windows_reserved_name`；有效段列表为空则拒绝；
     - **Step 3（[L305-L311](../../src/sandbox/path_guard.py#L305-L311)）**：校验 `zone = parts[0]` 必须在 `SANDBOX_ZONES` 白名单中（拦截 `_execd.py`、`etc/passwd` 等）；当 `allow_write=True` 且 `zone not in WRITABLE_ZONES` 时立即拒写 `uploads/`；
     - **Step 4（[L314-L319](../../src/sandbox/path_guard.py#L314-L319)）**：检查宿主机锚点 `run_root_path` 本身非禁止链接，取 `base_root = run_root_path.resolve()`；
     - **Step 5（[L322-L328](../../src/sandbox/path_guard.py#L322-L328)）**：从 `current = base_root` 沿 `parts` 逐级拼接，每级调用 `is_forbidden_link(current)`，一旦命中即报具体逃逸组件名；
     - **Step 6（[L331-L338](../../src/sandbox/path_guard.py#L331-L338)）**：双重兜底验证 `current.resolve(strict=False).is_relative_to((base_root / zone).resolve(strict=False))`，防止跨分区逃逸，通过后返回宿主机绝对 `Path`。

---

### 4.2 `src/sandbox/execd.py` — 容器内零外部依赖命令执行守护脚本

#### 4.2.1 模块常量与 `run_execd` 核心同步/状态变量表

| 变量 / 常量名 | 行号 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :---: | :--- | :--- | :--- |
| `DEFAULT_TIMEOUT_SEC` | [L31](../../src/sandbox/execd.py#L31) | `float` | 默认单次命令超时秒数 `30.0` | 模块常量 |
| `DEFAULT_MAX_OUTPUT_BYTES` | [L32](../../src/sandbox/execd.py#L32) | `int` | 默认合并输出字节上限 `131_072`（128 KiB） | 模块常量 |
| `DEFAULT_KILL_GRACE_SEC` | [L33](../../src/sandbox/execd.py#L33) | `float` | `SIGTERM` 到 `SIGKILL` 宽限秒数 `1.0` | 模块常量 |
| `READ_CHUNK_BYTES` | [L34](../../src/sandbox/execd.py#L34) | `int` | 管道单次块读大小 `4096`（4 KiB） | 模块常量 |
| `write_lock` | [L247](../../src/sandbox/execd.py#L247) | `threading.Lock` | 串行化多线程写 `sys.stdout.buffer` 的互斥锁 | `run_execd` 全程有效，防 stdout/stderr 帧字节交错 |
| `stdin_fd` / `stdin_pending` | [L276-L280](../../src/sandbox/execd.py#L276-L280) | `int \| None` / `bytearray` | 底层标准输入文件描述符及跨行剩余字节缓冲 | 供首行启动帧读取与 `_watch_stdin` 共享复用（若首包已粘包携带取消帧不会丢失！） |
| `budget_lock` | [L314](../../src/sandbox/execd.py#L314) | `threading.Lock` | 保护 `emitted_bytes` 与 `truncated` 的互斥锁 | `stdout_thread`、`stderr_thread` 与主线程终态汇总共享 |
| `emitted_bytes` | [L315](../../src/sandbox/execd.py#L315) | `int` | `stdout` + `stderr` 累计已核准转发的原始字节数 | 仅单调递增，触达 `max_output_bytes` 后停止增长 |
| `truncated` | [L316](../../src/sandbox/execd.py#L316) | `bool` | 是否发生字节预算截断 | 任一流触达上限时在锁内翻转为 `True`，写入最终 `exit` 帧 |
| `cancel_requested` | [L319](../../src/sandbox/execd.py#L319) | `threading.Event` | 取消请求标志 | `_watch_stdin` 收到 `cancel` 帧或 `stdin` EOF 时置位 |
| `proc_exited` | [L320](../../src/sandbox/execd.py#L320) | `threading.Event` | 子进程主进程退出标志 | `_wait_proc` 在 `proc.wait()` 返回后 `finally` 置位 |
| `finished_event` | [L321](../../src/sandbox/execd.py#L321) | `threading.Event` | 主循环已收口标志 | 主循环 `break` 后立即置位，阻止收尾阶段关闭 `stdin` 误判为取消 |
| `wake_event` | [L322](../../src/sandbox/execd.py#L322) | `threading.Event` | 主循环事件驱动唤醒信号 | `_watch_stdin` 或 `_wait_proc` 任意事件发生时置位，免轮询空转 |

#### 4.2.2 核心函数逐个拆解

1. **`_is_finite_number(value: object) -> bool`**（[L37-L49](../../src/sandbox/execd.py#L37-L49)）
   - 拒绝 `bool`（Python 中 `isinstance(True, int)` 为真）、`NaN`（`num == num` 为假）与 `±inf`，免引入 `math` 模块。

2. **`spawn_command(cmd: str, *, cwd: str | None = None) -> subprocess.Popen[bytes]`**（[L52-L86](../../src/sandbox/execd.py#L52-L86)）
   - **安全不变量**：双平台均强制 `stdin=subprocess.DEVNULL`，杜绝用户命令窃读 `execd.py` 控制帧。
   - **Windows 路径（[L66-L77](../../src/sandbox/execd.py#L66-L77)）**：使用 `f'"{comspec}" /d /s /c "{cmd}"'`（`/d` 禁用 AutoRun 注册表污染，`/s` 确保正确剥离最外层双引号从而兼容含嵌套引号的 Python 命令）+ `creationflags=subprocess.CREATE_NEW_PROCESS_GROUP`。
   - **POSIX 路径（[L79-L86](../../src/sandbox/execd.py#L79-L86)）**：使用 `["/bin/sh", "-c", cmd]` + `start_new_session=True`，保证 `pgid == proc.pid`。

3. **`terminate_process_tree(proc: subprocess.Popen[bytes], *, grace_sec: float = DEFAULT_KILL_GRACE_SEC) -> None`**（[L89-L181](../../src/sandbox/execd.py#L89-L181)）
   - **Windows 分支（[L106-L141](../../src/sandbox/execd.py#L106-L141)）**：
     1. 若 `proc.poll() is None`：先温和执行 `taskkill /PID <pid> /T`（2s 超时），等待 `min(effective_grace, 0.5)`；
     2. 若仍存活：升级 `taskkill /PID <pid> /T /F`（3s 超时）整树强杀；若 `taskkill` 返回非零或不可用则回退 `proc.kill()`，最后 `proc.wait(timeout=2.0)` 回收句柄。
   - **POSIX 分支（[L143-L181](../../src/sandbox/execd.py#L143-L181)）**：
     1. 发送 `os.killpg(proc.pid, signal.SIGTERM)`：若捕获 `ProcessLookupError` 说明整个进程组已消亡，回收主进程后返回；其他 `OSError` 回退 `proc.terminate()`；
     2. **精妙的孤儿进程组检测（[L157-L171](../../src/sandbox/execd.py#L157-L171)）**：若主进程仍在运行则等待 `effective_grace`；**即使主进程已退出**，也通过 `os.killpg(pgid, 0)` 轮询最多 `min(effective_grace, 0.3)` 秒检查进程组内是否还藏着占住管道的后台孙进程；
     3. 最后向整个进程组补发 `os.killpg(pgid, signal.SIGKILL)` 彻底清剿忽略 `SIGTERM` 的顽固孙进程，再兜底 `proc.kill()` + `proc.wait(timeout=2.0)`。

4. **`_parse_launch_frame(raw_line: bytes) -> tuple[str, str | None, float, int, float]`**（[L184-L230](../../src/sandbox/execd.py#L184-L230)）
   - 严格校验启动 JSON 帧为 `dict`、`cmd` 非空、`cwd` 为 `None` 或非空串、`timeout_sec` 有限且 `> 0`、`max_output_bytes` 为非布尔整数且 `>= 0`、`kill_grace_sec` 有限且 `>= 0`。失败均抛 `ValueError`，由 `run_execd` 转为协议错误帧 `exit_code=2`。

5. **`run_execd() -> int`**（[L233-L530](../../src/sandbox/execd.py#L233-L530)）
   - **内部闭包 `_emit_frame` & `_emit_error_and_exit`（[L249-L273](../../src/sandbox/execd.py#L249-L273)）**：紧凑 JSON 序列化 + `\n` 编码 UTF-8，持 `write_lock` 写入并立即 `flush()`（捕获写端已关闭的 `OSError` 防止清理中断）。启动错误先发 `stderr` 诊断帧再发 `exit_code=2` 终态帧，自身以返回码 `0` 退出以区分业务错误与 Docker 故障。
   - **步骤 1（首行启动帧读取，[L275-L304](../../src/sandbox/execd.py#L275-L304)）**：优先经 `os.read(stdin_fd, 4096)` 读至首个 `\n`，多余粘包字节留在 `stdin_pending` 交由后续 `_watch_stdin` 处理。
   - **步骤 2（拉起子进程，[L306-L311](../../src/sandbox/execd.py#L306-L311)）**：调用 `spawn_command(cmd, cwd=cwd)`，`OSError`（例如不存在的 `cwd`）发诊断帧并 `exit_code=2`。
   - **步骤 3（四并发守护线程，[L324-L457](../../src/sandbox/execd.py#L324-L457)）**：
     - `_pump_stream(stream_name, pipe)`（[L324-L369](../../src/sandbox/execd.py#L324-L369)）：4 KiB 块读 + 独立增量 UTF-8 解码器；在 `budget_lock` 内核算 `remaining = max_output_bytes - emitted_bytes`：若超限则截断末尾片并 `final=True` 刷出，后续循环空读丢弃至 EOF；正常结束时在 `finally` 中 `decoder.decode(b"", final=True)` 刷出尾字节并关闭管道。
     - `_watch_stdin()`（[L371-L428](../../src/sandbox/execd.py#L371-L428)）：持续消费 `stdin_pending` 与底层 `os.read(stdin_fd, 4096)`；命中 `{"action": "cancel"}` 或 EOF/读取 `OSError`（且 `not finished_event.is_set()`）立即置位 `cancel_requested` 与 `wake_event`；未知 JSON 行静默忽略不崩线程。
     - `_wait_proc()`（[L430-L436](../../src/sandbox/execd.py#L430-L436)）：阻塞 `proc.wait()` 并在 `finally` 置位 `proc_exited` 与 `wake_event`。
   - **步骤 4（主循环竞态收敛，[L459-L486](../../src/sandbox/execd.py#L459-L486)）**：
     - 严格按 **取消优先 > 正常退出 > 超时触发** 顺序判定；
     - **经典的防丢失唤醒模式（[L480-L484](../../src/sandbox/execd.py#L480-L484)）**：先 `wake_event.clear()`，随即**二次检查** `if proc_exited.is_set() or cancel_requested.is_set(): continue`，再 `wake_event.wait(timeout=remaining)`，彻底杜绝“检查为假 → 后台线程置位 → 主线程 clear 吞掉信号”的经典并发死等 Bug；
     - 退出循环后立刻 `finished_event.set()`。
   - **步骤 5（防孤儿占管排空，[L488-L506](../../src/sandbox/execd.py#L488-L506)）**：在有限 `drain_budget` 内 join `stdout_thread` 与 `stderr_thread`；如果主进程已退出但任一读线程仍存活（典型场景：命令 `sleep 100 &` 派生的后台孤儿继承了 `stdout`/`stderr` fd 未关闭），立即主动调用 `terminate_process_tree(proc, grace_sec=min(kill_grace_sec, 0.5))` 清理同组孤儿，极端情况下再关闭宿主机读端防挂死。
   - **步骤 6（确定性终态帧，[L508-L530](../../src/sandbox/execd.py#L508-L530)）**：取消 → `130`，超时 → `124`，正常 → `int(proc.returncode)`，附带 `timed_out`/`cancelled`/`truncated`/`duration_ms` 输出最终 JSON-Line 并返回 `0`。

---

### 4.3 `src/sandbox/manager.py` — 宿主机异步控制面 `DockerSandbox` 与 TTL 巡检

#### 4.3.1 模块常量、配置字段与 `DockerSandbox` 实例状态表

| 类 / 符号 | 字段 / 常量名 | 行号 | 类型 | 默认值 / 含义 | 约束 / 生命周期 |
| :--- | :--- | :---: | :--- | :--- | :--- |
| 模块常量 | `TRUNCATION_NOTICE_TEMPLATE` | [L48](../../src/sandbox/manager.py#L48) | `str` | `"[sandbox output truncated: exceeded {max_bytes} bytes]"` | 截断时附加于 `ExecResult.stderr` 末尾，不污染 `stdout` |
| 模块常量 | `_DOCKER_STDERR_MAX_BYTES` | [L50](../../src/sandbox/manager.py#L50) | `int` | `8192`（8 KiB） | Docker CLI 控制命令及 `docker exec` 自身 stderr 有界诊断上限 |
| 模块常量 | `_DOCKER_STDOUT_MAX_BYTES` | [L51](../../src/sandbox/manager.py#L51) | `int` | `1_048_576`（1 MiB） | `docker ps` / `run` 等短命令 stdout 保留上限 |
| `DockerSandboxConfig` | `image` | [L149](../../src/sandbox/manager.py#L149) | `str` | `"python:3.12-slim"` | 非空串（`__post_init__` 强校验） |
| `DockerSandboxConfig` | `docker_bin` | [L150](../../src/sandbox/manager.py#L150) | `str` | `"docker"` | 非空串 |
| `DockerSandboxConfig` | `cpus` / `memory` | [L151-L152](../../src/sandbox/manager.py#L151-L152) | `str` | `"1.0"` / `"256m"` | 非空串，透传 `--cpus` / `--memory` |
| `DockerSandboxConfig` | `pids_limit` | [L153](../../src/sandbox/manager.py#L153) | `int` | `64` | 非布尔且 `> 0`，防 fork bomb |
| `DockerSandboxConfig` | `tmpfs_spec` | [L154](../../src/sandbox/manager.py#L154) | `str` | `"/tmp:rw,noexec,nosuid,size=64m"` | 非空串，只读根文件系统下的唯一无执行权限临时区 |
| `DockerSandboxConfig` | `network` | [L155](../../src/sandbox/manager.py#L155) | `str` | `"none"` | 非空串，默认完全断网 |
| `DockerSandboxConfig` | `ttl_sec` | [L156](../../src/sandbox/manager.py#L156) | `int` | `1800`（30 分钟） | 非布尔且 `> 0`，写入 `<prefix>.expires_at` 标签 |
| `DockerSandboxConfig` | `default_timeout_sec` | [L157](../../src/sandbox/manager.py#L157) | `int` | `30` | 非布尔且 `> 0` |
| `DockerSandboxConfig` | `max_output_bytes` | [L158](../../src/sandbox/manager.py#L158) | `int` | `131_072`（128 KiB） | 非布尔且 `>= 0`（允许 0 字节静默上限） |
| `DockerSandboxConfig` | `max_file_bytes` | [L159](../../src/sandbox/manager.py#L159) | `int` | `2 * 1024 * 1024`（2 MiB） | 非布尔且 `> 0`，保护宿主机 `read_file`/`write_file` |
| `DockerSandboxConfig` | `stream_limit_bytes` | [L160](../../src/sandbox/manager.py#L160) | `int` | `10 * 1024 * 1024`（10 MiB） | 非布尔且 `> 0`，传给 `asyncio.create_subprocess_exec(..., limit=)` |
| `DockerSandboxConfig` | `execd_kill_grace_sec` | [L161](../../src/sandbox/manager.py#L161) | `float` | `1.0` | 有限非负，传给 `execd.py` 启动帧 `kill_grace_sec` |
| `DockerSandboxConfig` | `host_cancel_grace_sec` | [L162](../../src/sandbox/manager.py#L162) | `float` | `3.0` | 有限非负，宿主机等待 `execd.py` 终态帧宽限秒数 |
| `DockerSandboxConfig` | `docker_cmd_timeout_sec` | [L163](../../src/sandbox/manager.py#L163) | `float` | `30.0` | 有限且 `> 0`，控制命令 `run`/`rm`/`ps` 超时 |
| `DockerSandboxConfig` | `label_prefix` | [L164](../../src/sandbox/manager.py#L164) | `str` | `"agent_runtime"` | 非空串，受管容器标签命名空间前缀 |
| `DockerSandboxConfig` | `execd_host_path` | [L165](../../src/sandbox/manager.py#L165) | `Path \| None` | `None` | 为 `None` 时 [resolve_execd_host_path](../../src/sandbox/manager.py#L213-L221) 解析同目录 `execd.py` |
| `DockerSandbox` | `_config` / `_process_runner` / `_clock` | [L437-L439](../../src/sandbox/manager.py#L437-L439) | 配置 / 启动器 / 时钟 | 实例不可变依赖注入项 | 构造期初始化，全生命周期只读 |
| `DockerSandbox` | `_run_id` / `_workspace_root` / `_dirs` | [L441-L443](../../src/sandbox/manager.py#L441-L443) | `str \| None` / `Path \| None` / `RunSandboxDirs \| None` | 绑定运行 ID、宿主机总根与三分区目录集合 | `start()` 时写入，**`destroy()` 后刻意保留**以支持产物读取与 `recreate()` |
| `DockerSandbox` | `_container_id` | [L444](../../src/sandbox/manager.py#L444) | `str \| None` | 当前活跃容器 ID | `start()`/`recreate()` 写入，`destroy()` 置 `None`，决定 `is_running` 属性 |

#### 4.3.2 模块级辅助函数拆解

- **`_default_process_runner`**（[L106-L122](../../src/sandbox/manager.py#L106-L122)）：直接透传至 `asyncio.create_subprocess_exec` 并显式传递 `limit`，避免默认 64 KiB `LimitOverrunError`。
- **`_is_no_such_container_error`**（[L224-L227](../../src/sandbox/manager.py#L224-L227)）：匹配 `"no such container"` 与 `"is already in progress"`（容器 `--rm` 正在并发清理中），支撑 `destroy()` 与 `cleanup_expired_containers()` 幂等性。
- **`_validate_container_cwd`**（[L230-L258](../../src/sandbox/manager.py#L230-L258)）：拒绝空串、NUL、非 `/` 开头路径、任意 `..` 段，折叠后强制验证等于 `/sandbox` 或以 `/sandbox/` 开头，否则抛 `SandboxPathError`。
- **`_drain_stream`**（[L261-L295](../../src/sandbox/manager.py#L261-L295)）：持续循环 `read(4096)`（或桩对象 `readline()`）直至 EOF，仅在内存保留前 `max_bytes` 字节，超出丢弃不阻塞。
- **`_close_stdin` / `_cancel_tasks` / `_kill_and_reap`**（[L298-L325](../../src/sandbox/manager.py#L298-L325)）：全套防御性异步资源回收原语，所有 `OSError`/`RuntimeError`/`ProcessLookupError`/`TimeoutError` 均受控吞掉，确保 `finally` 块永不遮蔽原始业务异常或 `CancelledError`。
- **`_run_docker_command`**（[L328-L404](../../src/sandbox/manager.py#L328-L404)）：短生命周期控制命令统一执行器（`run`/`rm`/`ps`/`version`）。强制 `stdin=DEVNULL`、拉起即并发创建 `stdout_task` + `stderr_task` 并用 `asyncio.wait_for(asyncio.gather(...), timeout=timeout_sec)` 等待；超时时 `_kill_and_reap` + `_cancel_tasks` 后抛 `SandboxError`；遇 `asyncio.CancelledError` 时先 `kill()` 再回收两读任务与进程并**原样 `raise`**；`finally` 二次兜底防泄漏。
- **`_format_truncation_stderr`**（[L407-L412](../../src/sandbox/manager.py#L407-L412)）：在已有 `stderr` 末尾自动补换行（若非空且未以 `\n` 结尾）并拼接截断提示标记。

#### 4.3.3 `DockerSandbox` 核心方法深度拆解

1. **`_build_docker_run_args` & `_launch_container` & `start`**（[L489-L593](../../src/sandbox/manager.py#L489-L593)）
   - **重入防护**：`start()` 首先校验 `if self.is_running:` 立即抛 `SandboxError`，防覆盖 `_container_id` 泄漏孤儿容器；
   - **目录与脚本前置校验**：先调用 `ensure_run_dirs(workspace_root, run_id)`，再在 `_launch_container` 校验 `execd_host_path.is_file()`；
   - **纵深硬化参数矩阵（[L502-L540](../../src/sandbox/manager.py#L502-L540)）**：完整组装 `--rm`、3 个受管标签（`managed=true`、`run_id`、`expires_at=int(clock())+ttl_sec`）、`--network none`、`--read-only`、`--tmpfs /tmp:rw,noexec,nosuid,size=64m`、`--cpus`、`--memory`、`--pids-limit`、`--cap-drop ALL`、`--security-opt no-new-privileges`、4 条 `-v`（`_execd.py:ro`、`uploads:ro`、`workspace:rw`、`outputs:rw`）、`-w /sandbox/workspace` 与 `sleep infinity`；
   - **容器 ID 提取（[L561-L564](../../src/sandbox/manager.py#L561-L564)）**：过滤空行取最后一行（兼容镜像首次自动拉取时前面可能输出提示行），空输出则抛 `SandboxError`。

2. **`exec_cmd(...) -> ExecResult`**（[L595-L930](../../src/sandbox/manager.py#L595-L930)）— **全模块并发与取消最核心方法**
   - **前置校验与快路径（[L625-L649](../../src/sandbox/manager.py#L625-L649)）**：
     - 未启动抛 `SandboxError`；非法 `cmd` / `timeout_sec`（含 `bool`、`NaN`/`inf`、`<=0`）/ `max_output_bytes` 抛 `ValueError`；非法 `cwd` 经 `_validate_container_cwd` 抛 `SandboxPathError`；
     - **零开销前置取消**：若 `cancel_event.is_set()`，直接返回 `ExecResult(exit_code=130, ..., cancelled=True, duration_ms=0.0)`，不拉起任何子进程。
   - **拉起与流式读取协程（[L654-L743](../../src/sandbox/manager.py#L654-L743)）**：
     - 启动 `docker exec -i <cid> python3 /sandbox/_execd.py`（`limit=cfg.stream_limit_bytes`），立即创建 `stderr_task` 后台排空 `proc.stderr`；
     - `_read_execd_frames()` 逐行读取 `proc.stdout.readline()`（捕获 `ValueError` 即单帧超 `stream_limit_bytes` 转 `SandboxError`），解析 JSON-Lines：收到 `type == "exit"` 记录 `exit_frame` 并跳出循环；对 `stdout`/`stderr` 帧在宿主机侧维护 `host_bytes` 与 `host_truncated` **二次字节预算兜底**（即便受损容器篡改回传帧，也绝不撑爆宿主机内存；截取尾部采用 `errors="ignore"` 避免截出半截多字节乱码）。
   - **发送启动帧与竞态等待（[L750-L785](../../src/sandbox/manager.py#L750-L785)）**：
     - 写入启动 JSON 帧并 `drain()`，保持 `proc.stdin` 打开；
     - 将 `reader_task` 与可选 `cancel_task = asyncio.create_task(cancel_event.wait())` 放入 `asyncio.wait(..., timeout=host_deadline_sec, return_when=FIRST_COMPLETED)`，其中宿主机兜底安全超时 `host_deadline_sec = float(timeout_sec) + cfg.execd_kill_grace_sec + cfg.host_cancel_grace_sec`（略大于容器内超时，优先让 `execd.py` 优雅完成自身超时收口）。
   - **三大返回分支 + 外部取消 + 终态清理**：
     - **分支 A — 运行中 `cancel_event` 触发（[L787-L827](../../src/sandbox/manager.py#L787-L827)）**：调用 `_send_cancel_and_close_stdin()` 同时送出 `{"action":"cancel"}\n` 与 EOF → 在 `cancel_grace_sec` 内等待 `reader_task` 收齐 `execd.py` 终态帧（超时则 `_kill_and_reap`）→ 回收进程 → 返回 `ExecResult(cancelled=True, timed_out=False, ...)`（保留截断标记）。
     - **分支 B — 宿主机兜底超时（[L830-L856](../../src/sandbox/manager.py#L830-L856)）**：`reader_task not in done` 且未命中取消 → 发送 `cancel` 帧并关 `stdin` → 最多等 1.0 秒收尾 → `_kill_and_reap(proc)` → 返回 `ExecResult(exit_code=124, timed_out=True, cancelled=False, ...)`。
     - **分支 C — `reader_task` 率先结束（[L858-L902](../../src/sandbox/manager.py#L858-L902)）**：先 `reader_task.result()` 传播帧超限等读取异常 → 关闭 `stdin` 并回收进程与 `stderr_task`；若 `exit_frame is None`（容器 OOMKilled / 被强杀 / Docker Daemon 断连）→ 立即抛 `SandboxError` 并附带 `docker_exit` 与 `docker_stderr`；否则整合 `exit_frame` 与宿主机截断标志返回 `ExecResult`。
     - **外部 `asyncio.CancelledError` 清理（[L904-L925](../../src/sandbox/manager.py#L904-L925)）**：尽力 200ms 内刷出 `{"action":"cancel"}\n` 并 `close()` `stdin` → 等待 `cancel_wait_sec = min(host_cancel_grace_sec, max(0.5, execd_kill_grace_sec + 1.0))` 让 `execd.py` 杀净孙进程树 → 超时才 `proc.kill()` → **原样 `raise`**。
     - **`finally` 零泄漏兜底（[L926-L930](../../src/sandbox/manager.py#L926-L930)）**：无条件关闭 `stdin`、取消并回收 `(cancel_task, reader_task, stderr_task)`、若 `not reaped` 则 `_kill_and_reap(proc)`。

3. **`read_file(rel_path: str) -> str`**（[L932-L997](../../src/sandbox/manager.py#L932-L997)）
   - 仅校验 `self._dirs is not None`（允许在 `destroy()` 之后仍收集宿主机持久化产物）；
   - 全部磁盘操作包裹于 `_read_sync()` 经 `await asyncio.to_thread(_read_sync)` 下沉线程池；
   - 内部 5 重防护：① `resolve_sandbox_path(..., allow_write=False)`；② `is_forbidden_link` 二次检查 + 存在性/非目录检查；③ `os.lstat` 检查 `S_ISLNK` 与 `st_size <= max_file_bytes`；④ POSIX 使用 `os.open(..., O_RDONLY | O_NOFOLLOW)`（Windows 打开前再查 `is_forbidden_link`），且只读 `max_file_bytes + 1` 字节防读取瞬间文件膨胀 OOM；⑤ 捕获 `ELOOP` 转 `SandboxPathError`，超限抛 `SandboxError`，UTF-8 解码返回。

4. **`write_file(rel_path: str, content: str) -> None`**（[L999-L1080](../../src/sandbox/manager.py#L999-L1080)）
   - 先在事件循环中编码 UTF-8 并拦截 `len(raw_bytes) > max_file_bytes`；
   - 下沉 `asyncio.to_thread(_write_sync)`：① `resolve_sandbox_path(..., allow_write=True)`（阻断 `uploads/`）；② 禁止直接写分区根目录本身（`len(rel_from_run.parts) < 2`）；③ 从 `zone_root` 向 `target.parent` **逐级检查非链接与非普通文件并 `mkdir(exist_ok=True)`，创建后再次验链接**；④ 检查叶节点非链接且非目录；⑤ POSIX 以 `O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW` 写入（Windows 写入前再查 `is_forbidden_link`），捕获 `ELOOP` 转 `SandboxPathError`。

5. **`destroy()` & `recreate()`**（[L1082-L1122](../../src/sandbox/manager.py#L1082-L1122)）
   - `destroy()`：先原子取出 `cid = self._container_id` 并立即置 `self._container_id = None`（保证即便下方 `docker rm -f` 抛错或被取消也不会陷入半死不活状态），若 `cid is None` 则幂等返回；执行 `docker rm -f <cid>`，仅对非 `_is_no_such_container_error` 的非零退出码抛 `SandboxError`。
   - `recreate()`：要求已调用过 `start()`；依次 `await self.destroy()` → `ensure_run_dirs(self._workspace_root, self._run_id)`（二次校验目录未被篡改为 symlink）→ `await self._launch_container(dirs)` → 更新 `self._dirs` 与 `self._container_id` 并返回新容器 ID。

6. **`cleanup_expired_containers` & `check_docker_available`**（[L1124-L1263](../../src/sandbox/manager.py#L1124-L1263)）
   - `cleanup_expired_containers`：执行 `docker ps -a --filter label=<prefix>.managed=true --format '{{.ID}}\t{{.Label "<prefix>.expires_at"}}'`；逐行按 `\t` 分割，严格跳过缺标签、空值、非数字、`NaN`/`inf` 及 `expires_ts > current_ts` 的健康容器；仅对 `expires_ts <= current_ts` 的过期孤儿执行 `docker rm -f <cid>`，其中并发已删除（`No such container`）静默跳过不计入结果，其余错误抛 `SandboxError`。
   - `check_docker_available`：执行 `docker version --format {{.Server.Version}}`（5s 超时、64 KiB 缓冲），捕获 `(SandboxError, OSError, TimeoutError)` 返回 `False`，仅退出码 0 且服务端版本号非空时返回 `True`。

---

### 4.4 `src/sandbox/tools.py` — 无侵入沙箱工具工厂与 `RunSnapshot` 同步

#### 4.4.1 生成工具契约对照表

| 工具名 | 行号 | `risk` | `idempotency` | `strict_json_schema` | LLM 可见参数 | 核心行为与返回值 |
| :--- | :---: | :--- | :--- | :---: | :--- | :--- |
| `sandbox_exec` | [L63-L96](../../src/sandbox/tools.py#L63-L96) | `"exec_sandbox"` | `"non_idempotent"` | `True` | `cmd: str`, `timeout_sec: int = 30` | 校验 `1 <= timeout_sec <= max_timeout_sec`（非法抛 `ValueError`）；`_sync_snapshot(ctx)`；自动透传 `cancel_event=ctx.cancel_event` 调用 `sandbox.exec_cmd()`；返回 6 字段确定性 JSON 字符串 |
| `sandbox_read_file` | [L98-L111](../../src/sandbox/tools.py#L98-L111) | `"read_only"` | `"idempotent"` | `True` | `rel_path: str` | `_sync_snapshot(ctx)`；调用 `await sandbox.read_file(rel_path)` 并原样返回文本；在 `Runner` 中天然并发调度 |
| `sandbox_write_file` | [L113-L136](../../src/sandbox/tools.py#L113-L136) | `"write_local"` | `"idempotent"` | `True` | `rel_path: str`, `content: str` | `_sync_snapshot(ctx)`；调用 `await sandbox.write_file(rel_path, content)`；返回 `{"status": "ok", "rel_path": ..., "bytes_written": ...}` JSON 字符串 |

#### 4.4.2 关键实现细节

- **构造期 Fail-Fast（[L52-L53](../../src/sandbox/tools.py#L52-L53)）**：拦截 `isinstance(max_timeout_sec, bool) or max_timeout_sec < 1`，立即抛 `ValueError`。
- **快照同步闭包 `_sync_snapshot(ctx: TurnContext)`（[L55-L61](../../src/sandbox/tools.py#L55-L61)）**：当 `bind_snapshot=False` 时零副作用直接返回；当 `bind_snapshot=True` 时，将 `str(sandbox.dirs.run_root)` 与 `sandbox.container_id` 写入 `ctx.snapshot.sandbox_workspace_dir` 与 `ctx.snapshot.sandbox_container_id`。即使途中发生 `recreate()` 更换了容器 ID，下一次工具调用也会自动把最新 `container_id` 刷新到快照中。
- **隐藏上下文参数**：通过 `@function_tool`（Step 1 核心装饰器），`ctx: TurnContext` 由框架自动注入而不暴露给 LLM JSON Schema，确保 `strict_json_schema=True` 100% 合法。

---

### 4.5 `src/sandbox/__init__.py` 与 `examples/04_async_docker_sandbox.py` 速览

- **[src/sandbox/\_\_init\_\_.py](../../src/sandbox/__init__.py#L1-L58)**：通过 `__all__` 显式导出全部 20 个稳定公开符号（`path_guard.py` 12 个、`manager.py` 7 个、`tools.py` 1 个）。文件头特别注明**刻意不导入 `execd.py`**，防止任何包导入副作用破坏其单文件只读挂载的零依赖特性。
- **[examples/04_async_docker_sandbox.py](../../examples/04_async_docker_sandbox.py#L1-L571)**：
  - **离线模式（`--offline`，[L448-L482](../../examples/04_async_docker_sandbox.py#L448-L482)）**：通过 [_OfflineDockerBridgeRunner](../../examples/04_async_docker_sandbox.py#L190-L258) 拦截 `docker run/rm/ps` 并在解析 `-v` 挂载参数后记录容器路径到宿主机三分区路径的映射；拦截 `docker exec` 时**真实启动本机 `sys.executable src/sandbox/execd.py` 子进程**，再由 [_CwdTranslatingStdin](../../examples/04_async_docker_sandbox.py#L115-L154) 仅重写首行启动帧里的 `/sandbox/...` `cwd` 路径、透传后续取消帧。配合 [_OfflineScriptedSandboxProvider](../../examples/04_async_docker_sandbox.py#L261-L371) 在零 Docker、零 API Key 环境下真实跑通 4 轮 Agent 工具调用、`RiskTieredToolGuardrail` 联调与 `JsonlTracer` 落盘。
  - **真机 Docker 模式（[L485-L551](../../examples/04_async_docker_sandbox.py#L485-L551)）**：先调 `check_docker_available()` 探测，不可用时打印清晰指引；可用时拉起真实 `python:3.12-slim` 容器，完整实测宿主机 `path_guard`、容器内 `touch /sandbox/uploads/denied.txt`（`:ro` 拒绝）、`recreate()` 卷续跑、以及自动切换在线 `OpenAICompatibleProvider` 或离线脚本模型运行 Agent 流水线。

---

## 5. 慢动作单步走查（Step-by-Step Walkthrough）

### 5.1 主链路：三分区初始化 → 读 `uploads/` → `execd` 执行 → 写 `outputs/` → 销毁后产物持久读取

以 `examples/04_async_docker_sandbox.py --offline`（以及真机 Docker 等价执行路径）为例，按实际函数调用顺序单步追踪：

1. **步骤 1 — 构造控制面并创建三分区（[manager.py#L423-L593](../../src/sandbox/manager.py#L423-L593)）**
   - 调用方执行 `async with DockerSandbox(config=cfg, process_runner=bridge) as sandbox:`，`__aenter__` 返回自身，此时 `_run_id = _dirs = _container_id = None`，`is_running == False`。
   - 调用 `await sandbox.start(run_id="demo_step4_offline", workspace_root=".runtime_data/examples/step4_sandbox_offline")`：
     - 进入 [ensure_run_dirs](../../src/sandbox/path_guard.py#L198-L234)：`validate_run_id` 校验通过 → `_ensure_safe_dir` 依次确认并创建总根、`<run_root>` 及 `uploads/`、`workspace/`、`outputs/` → 返回 `RunSandboxDirs`。
     - 进入 `_launch_container`：解析宿主机 `execd.py` 存在 → `_build_docker_run_args` 拼装含 `--rm`、`--network none`、`--read-only`、`--cap-drop ALL`、`--label agent_runtime.expires_at=...` 与 4 条 `-v` 的 `argv` → `_run_docker_command` 并发排空 stdout/stderr 并获取新容器 ID `cid`。
     - 更新状态：`self._run_id = "demo_step4_offline"`、`self._dirs = dirs`、`self._container_id = cid`、`is_running == True`。
   - 宿主机预置只读输入文件 `uploads/sample.csv`。

2. **步骤 2 — 生成无状态工具并进入 Turn 1 读取 `uploads/sample.csv`（[tools.py#L98-L111](../../src/sandbox/tools.py#L98-L111)）**
   - `create_sandbox_tools(sandbox, bind_snapshot=True)` 返回 `[sandbox_exec, sandbox_read_file, sandbox_write_file]`，挂载到无状态 `Agent` 与 `RiskTieredToolGuardrail(readonly_paths=("/sandbox/uploads", "uploads"))`。
   - Turn 1 模型发出 `sandbox_read_file(rel_path="uploads/sample.csv")`：
     - `RiskTieredToolGuardrail.check()` 见 `risk == "read_only"` 且无高危命令，放行；
     - `Runner` 调度 `sandbox_read_file`：`_sync_snapshot(ctx)` 将 `ctx.snapshot.sandbox_workspace_dir` 设为 `str(sandbox.dirs.run_root)`、`sandbox_container_id` 设为 `cid`；
     - 进入 [DockerSandbox.read_file](../../src/sandbox/manager.py#L932-L997) → `asyncio.to_thread(_read_sync)` → `resolve_sandbox_path(run_root, "uploads/sample.csv", allow_write=False)` 通过 6 步检验 → `os.lstat` 检查体积 `<= 2 MiB` → 读出 CSV 原文回填给模型。

3. **步骤 3 — Turn 2 通过 `docker exec -i` + `execd.py` 执行隔离计算脚本（[manager.py#L595-L902](../../src/sandbox/manager.py#L595-L902) ↔ [execd.py#L233-L530](../../src/sandbox/execd.py#L233-L530)）**
   - Turn 2 模型发出 `sandbox_exec(cmd="<python> -c \"...csv...\"", timeout_sec=15)`：
     - `sandbox_exec` 校验 `1 <= 15 <= 300`，同步快照并调用 `sandbox.exec_cmd(cmd, timeout_sec=15, cancel_event=ctx.cancel_event)`；
     - 宿主机拉起 `docker exec -i <cid> python3 /sandbox/_execd.py`（`limit=10 MiB`），立刻启动 `stderr_task`；
     - 宿主机写入单行启动帧 `{"cmd":...,"cwd":"/sandbox/workspace","timeout_sec":15.0,"max_output_bytes":131072,"kill_grace_sec":1.0}\n` 并 `drain()`，保持 `stdin` 开启；
     - 容器内 `execd.py` 经 `os.read(stdin_fd, 4096)` 读到启动帧并解析 → `spawn_command` 在独立进程组（`stdin=DEVNULL`）启动计算脚本 → 4 个守护线程并发工作；
     - 脚本计算总营收输出 `{"items": 3, "total_revenue": 107.5}\n` → `stdout_thread` 以 4 KiB 块读 + 增量 UTF-8 解码 + 核减 `emitted_bytes` 后持 `write_lock` 输出 `{"stream":"stdout","data":"{\"items\": 3, \"total_revenue\": 107.5}\n"}\n`；
     - 脚本退出码 0 → `wait_thread` 置位 `proc_exited` & `wake_event` → 主循环退出并置 `finished_event` → 排空双流线程 → 发送终态帧 `{"type":"exit","exit_code":0,"timed_out":false,"cancelled":false,"truncated":false,"duration_ms":...}\n` 后以返回码 `0` 退出；
     - 宿主机 `reader_task` 收到 `exit_frame` 跳出循环 → 进入**分支 C** → 关 `stdin`、回收 `proc` 与 `stderr_task` → 返回 `ExecResult(exit_code=0, stdout='{"items": 3, "total_revenue": 107.5}\n', ...)` → `sandbox_exec` 序列化为 JSON 字符串回填消息。

4. **步骤 4 — Turn 3 写入交付产物与退出销毁后持久读取（[manager.py#L999-L1103](../../src/sandbox/manager.py#L999-L1103)）**
   - Turn 3 模型调用 `sandbox_write_file(rel_path="outputs/summary.txt", content=...)`：经 `resolve_sandbox_path(..., allow_write=True)` 核验属于 `WRITABLE_ZONES`，逐级非链接建父目录并写入宿主机 `<run_root>/outputs/summary.txt`，返回 `{"status": "ok", "rel_path": "outputs/summary.txt", "bytes_written": ...}`。
   - Turn 4 模型输出总结，运行进入 `completed` 终态。
   - 退出 `async with DockerSandbox()`：`__aexit__` 调用 `await sandbox.destroy()` → 将 `_container_id` 置 `None`（`is_running == False`）并执行 `docker rm -f <cid>`；但 `_dirs` 完好保留，外部随即调用 `await sandbox.read_file("outputs/summary.txt")` 仍可零障碍读取持久化交付报告。

---

### 5.2 异常链路一：超时、`cancel_event` 与外部 `Task.cancel()` 下整棵进程树 `SIGTERM -> SIGKILL` 清理

假设容器内正在执行一个派生了孙进程的长耗时脚本（父脚本 `Popen` 出 `sleep 30` 孙进程并自身 `sleep 30`）：

1. **路径 2A — 命令触达 `timeout_sec`（例如 `0.8s`）**
   - 宿主机设置的兜底超时 `host_deadline_sec = 0.8 + 1.0 + 3.0 = 4.8s`，先由容器内 `execd.py` 率先触达 `deadline = cmd_started_at + 0.8`；
   - `execd.py` 主循环（[execd.py#L473-L478](../../src/sandbox/execd.py#L473-L478)）检测到 `remaining <= 0.0` 且 `not proc_exited.is_set()` → 置 `timed_out = True` → 调用 `terminate_process_tree(proc, grace_sec=kill_grace_sec)`；
   - POSIX 下 `os.killpg(proc.pid, SIGTERM)` 同时打向父进程与孙进程，等待 `grace_sec` 后补发 `os.killpg(proc.pid, SIGKILL)`（Windows 离线桥接下执行 `taskkill /PID <pid> /T` → `taskkill /PID <pid> /T /F`）；
   - 输出终态帧 `{"type":"exit","exit_code":124,"timed_out":true,"cancelled":false,...}`；宿主机分支 C 收到后返回 `ExecResult(exit_code=124, timed_out=True, cancelled=False)`。
   - *兜底防御*：万一 `execd.py` 自身卡死超过 `4.8s`，宿主机触发**分支 B**（[manager.py#L830-L856](../../src/sandbox/manager.py#L830-L856)），发 cancel 帧 + 关 `stdin` + `_kill_and_reap(proc)`，仍确定性返回 `ExecResult(exit_code=124, timed_out=True)`。

2. **路径 2B — 运行期间业务方触发 `cancel_event.set()`（或 `StreamedRunResult.cancel()`）**
   - 宿主机 `asyncio.wait({reader_task, cancel_task}, return_when=FIRST_COMPLETED)` 立即因 `cancel_task` 完成而唤醒，进入**分支 A**（[manager.py#L787-L827](../../src/sandbox/manager.py#L787-L827)）；
   - 调用 `_send_cancel_and_close_stdin()`：先写入 `{"action":"cancel"}\n` 并 `drain()`，紧接着关闭 `proc.stdin` 并 `wait_closed()`（同时发出控制帧与 EOF 双信号）；
   - 容器内 `execd.py` 的 `_watch_stdin` 线程立即收到控制帧（或 EOF），置位 `cancel_requested` & `wake_event`；主循环命中**取消优先**分支（[execd.py#L465-L468](../../src/sandbox/execd.py#L465-L468)），调用 `terminate_process_tree` 杀净整棵进程树并回传 `exit_code=130, cancelled=True`；
   - 宿主机在 `cancel_grace_sec` 内收齐终态帧，回收子进程并返回 `ExecResult(exit_code=130, cancelled=True, timed_out=False)`；`Runner` 随即检测到 `cancel_event.is_set()` 将快照状态收口为 `status="cancelled"`。

3. **路径 2C — 外部直接 `coro_task.cancel()` 或 `Runner` 触发 `config.tool_timeout_sec`**
   - `exec_cmd` 在 `asyncio.wait(...)` 处收到 `asyncio.CancelledError`，直接跳入 `except asyncio.CancelledError:`（[manager.py#L904-L925](../../src/sandbox/manager.py#L904-L925)）；
   - 在 200ms 限时内刷出 `{"action":"cancel"}\n` 并 `proc.stdin.close()` 触发容器内 `execd.py` 杀树；
   - **关键防孤儿宽限**：等待 `cancel_wait_sec = min(host_cancel_grace_sec, max(0.5, execd_kill_grace_sec + 1.0))` 让 `execd.py` 跑完 `terminate_process_tree` 自然退出（置 `reaped = True`），超时才强杀 `proc.kill()`；
   - 执行 `finally` 取消 `cancel_task`/`reader_task`/`stderr_task` 并确保子进程已 `reaped`；
   - **原样 `raise` 传播 `asyncio.CancelledError`**，不吞取消且孙进程 PID 100% 消亡。

---

### 5.3 异常链路二：容器 OOM 崩溃重建 `recreate()` 无损卷续跑 + 路径穿越 / WSL2 symlink 拦截

1. **容器 OOMKilled 崩溃检测与 `recreate()` 无损卷续跑**
   - 容器此前已在宿主机持久化卷中写入 `workspace/checkpoint.txt`（`"state_v1"`）与 `outputs/part1.txt`（`"artifact_v1"`）；
   - 运行某重内存命令时容器触发 `--memory 256m` 被内核 OOMKilled（或被外部强杀）：
     - `docker exec` 管道在未输出任何 `{"type": "exit"}` 帧前即断开 EOF，Docker stderr 输出 `container OOMKilled`，退出码 `137`；
     - 宿主机 `exec_cmd` 进入**分支 C**（[manager.py#L873-L878](../../src/sandbox/manager.py#L873-L878)），发现 `exit_frame is None`，立即抛出 `SandboxError("Sandbox exec ended without exit frame (docker_exit=137): ... OOMKilled")`——精准区分“基础设施/容器崩溃”与“用户命令正常返回非零码”；
   - 上层捕获 `SandboxError` 后调用 `new_cid = await sandbox.recreate()`（[manager.py#L1105-L1122](../../src/sandbox/manager.py#L1105-L1122)）：
     - `destroy()` 强删旧容器（即使旧容器已因 `--rm` 自动清除返回 `No such container`，`_is_no_such_container_error` 仍保证幂等成功）；
     - `ensure_run_dirs` 重新校验原宿主机三分区无 symlink 篡改；
     - `_launch_container` 拉起新容器 `new_cid != old_cid` 并重新挂载原 `uploads:ro` / `workspace:rw` / `outputs:rw`；
     - 随后的 `sandbox.read_file("workspace/checkpoint.txt")` 与容器内 `exec_cmd` 均读回 `"state_v1"`，计算无缝续跑。

2. **三道防线协同阻断路径穿越、只读写与 WSL2 symlink 逃逸**
   - **场景 A（模型尝试 `sandbox_write_file("uploads/hack.txt", "bad")`）**：
     - 若配置了 `RiskTieredToolGuardrail(readonly_paths=("/sandbox/uploads", "uploads"))`，第一道防线直接拦截返回 `tripwire=True`，零 I/O 开销；
     - 即便只启用默认 `RiskTieredToolGuardrail()`（仅声明 `"/sandbox/uploads"` 放过了相对路径 `"uploads/bypass.txt"`），请求落入 `sandbox_write_file` → `resolve_sandbox_path(..., allow_write=True)` **Step 3**（[path_guard.py#L310-L311](../../src/sandbox/path_guard.py#L310-L311)），立即抛出 `SandboxPathError("Write access to read-only zone 'uploads' is prohibited.")`，由 `Runner` 捕获回填 `Tool error` 促使模型自愈。
   - **场景 B（容器内恶意创建 `ln -s /etc/passwd /sandbox/workspace/lx_escape` 或 Windows NTFS junction）**：
     - 容器内通过 `sandbox_exec` 执行 `ln -s` 在绑定卷上生成带 `IO_REPARSE_TAG_LX_SYMLINK (0xA000001D)` 标签的条目；
     - 随后模型调用 `sandbox_read_file("workspace/lx_escape")` 或 `sandbox_write_file("workspace/lx_escape/nested/new.txt", "x")`；
     - 进入 `resolve_sandbox_path` **Step 5**（[path_guard.py#L322-L328](../../src/sandbox/path_guard.py#L322-L328)），当循环步进至组件 `comp = "lx_escape"` 时，`is_forbidden_link(base_root / "workspace" / "lx_escape")` 经 `os.lstat` 命中 `st_reparse_tag == 0xA000001D`（或 `S_ISLNK` / `is_junction()`）返回 `True`，立即抛出 `SandboxPathError("Symlink or reparse point is forbidden at component 'lx_escape' ...")`，根本不会进入后续组件或 `Path.resolve()`，彻底封堵逃逸。

---

## 6. 测试覆盖矩阵与验证实录

### 6.1 AC1–AC6 至 `tests/test_sandbox.py` 全量 59 项测试覆盖矩阵

`tests/test_sandbox.py` 共包含 **23 个测试函数、59 个独立收集测试项**（含 AC1 36 项参数化恶意路径矩阵与 AC2 2 项参数化取消模式），完整覆盖规格书全部 AC1–AC6：

| 验收项 | 测试函数名（精确行号） | 测试项数 | 模拟场景与夹具 | 验证的核心不变量 |
| :---: | :--- | :---: | :--- | :--- |
| **AC1** | [test_ac1_public_exports_and_exception_hierarchy](../../tests/test_sandbox.py#L504-L538) | 1 | 检查 `src.sandbox.__all__` 与异常继承链 | 20 个公开导出符号完整无缺；三分区常量与容器路径精确一致；`SandboxPathError < SandboxError < AgentRuntimeError` |
| **AC1** | [test_ac1_validate_run_id_and_ensure_run_dirs](../../tests/test_sandbox.py#L541-L596) | 1 | 3 类合法边界 `run_id`（1~128 字符）+ 19 类非法 `run_id` + 非法 `workspace_root` + 分区位置预放普通文件冲突 | 拒绝前导 `-`/`.`、斜杠、`..`、尾点、超长、Windows 保留名；三分区创建幂等；普通文件冲突抛 `SandboxPathError` |
| **AC1** | [test_ac1_resolve_sandbox_path_valid_zones_and_normalization](../../tests/test_sandbox.py#L599-L612) | 1 | `uploads/` 只读 + `workspace\` 混合反斜杠/冗余斜杠/单点 + `outputs/` 嵌套写入 | 三分区合法相对路径正确解析并规整至对应宿主机子目录 |
| **AC1** | [test_ac1_resolve_sandbox_path_blocks_malicious_inputs](../../tests/test_sandbox.py#L615-L672) | **36** | `@pytest.mark.parametrize` 36 组攻击向量：空/空白/`.`/NUL（5）、POSIX/Win/驱动器相对/UNC 绝对路径（7）、`..` 穿越（5）、非三分区顶层（4）、NTFS ADS 冒号（2）、尾部空格/点（2）、Windows 保留设备名（8）、`uploads/` 写入（3） | 全部 36 组攻击向量 100% 抛出 `SandboxPathError`，严禁折叠或静默放行 |
| **AC1** | [test_ac1_is_forbidden_link_symlink_junction_wsl_reparse_and_fail_closed](../../tests/test_sandbox.py#L675-L759) | 1 | 普通文件/缺失路径 + monkeypatch `os.lstat` 注入 `0xA000001D`/`0xA000000C`/`0xA0000003`/`S_IFLNK` + patch `is_junction`/`is_symlink` + Windows 真机 `mklink /J` NTFS junction + `lstat` `EACCES` | 逐级首次触达中间非法组件即阻断；Windows 真机无管理员权限创建的真实 NTFS junction 被拦截；权限错误 Fail-Closed |
| **AC1** | [test_ac1_is_forbidden_link_fail_closed_on_stat_permission_and_corrupt_reparse_error](../../tests/test_sandbox.py#L762-L793) | 1 | **QA 缺陷 #1 回归测试**：同时 patch `os.stat` 与 `os.lstat` 抛出 `PermissionError(EACCES)` 与 `WinError 1920` | `is_forbidden_link` 严守 Fail-Closed 统一抛出 `SandboxPathError` |
| **AC2** | [test_ac2_execd_zero_external_dependencies_ast](../../tests/test_sandbox.py#L800-L833) | 1 | AST 静态解析 `src/sandbox/execd.py` 全部 `import` / `from ... import` | 零相对导入、零 `src.*` 导入、导入根集合为 `sys.stdlib_module_names` 及 11 个白名单标准库的子集 |
| **AC2** | [test_ac2_execd_real_subprocess_stdout_stderr_and_error_frames](../../tests/test_sandbox.py#L836-L887) | 1 | 真实启动 `execd.py` 子进程：双流输出 + 退出码 7；非法 JSON / 空 `cmd` / 不存在 `cwd` | stdout/stderr JSON-Lines 准确分离；非零退出码原样透传；非法启动帧输出 `stderr` 诊断帧 + `exit_code=2`，`execd` 进程自身返回 `0` |
| **AC2** | [test_ac2_execd_real_subprocess_utf8_multibyte_across_4kib_boundary](../../tests/test_sandbox.py#L890-L921) | 1 | 真实 `execd.py` 子进程输出 `"A" + "中" * 3500`（10501 字节，精准撕裂 4096/8192 边界） | 经至少 2 帧分片回传，拼接结果无 `\ufffd` 且逐字一致 |
| **AC2** | [test_ac2_execd_real_subprocess_truncation_and_drain_no_deadlock](../../tests/test_sandbox.py#L924-L963) | 1 | 真实 `execd.py` 子进程输出 256 KiB 无换行字节，测试 `max_output_bytes=1024` 与 `max_output_bytes=0` | 严格截取 1024 / 0 字节，`truncated=True`，持续排空无管道死锁无 OOM |
| **AC2** | [test_ac2_execd_real_subprocess_timeout_kills_process_tree](../../tests/test_sandbox.py#L966-L1003) | 1 | 真实 `execd.py` 运行派生 `sleep 30` 孙进程的脚本，`timeout_sec=0.8` | 触发 `timed_out=True, exit_code=124`，实测验证孙进程 PID 彻底消亡 |
| **AC2** | [test_ac2_execd_real_subprocess_cancel_frame_and_stdin_eof](../../tests/test_sandbox.py#L1006-L1053) | **2** | `@pytest.mark.parametrize("cancel_mode", ["cancel_frame", "stdin_eof"])`：发送 `{"action":"cancel"}\n` 或直接关闭 `stdin` | 两种方式均触发 `cancelled=True, exit_code=130`，且孙进程 PID 100% 消亡无泄漏 |
| **AC3** | [test_ac3_sandbox_protocol_and_config_fail_fast](../../tests/test_sandbox.py#L1061-L1091) | 1 | `sandbox: Sandbox = DockerSandbox()` 静态赋值 + 19 组非法 `DockerSandboxConfig` 参数（含 `bool`/`NaN`/`inf`） | 静态 100% 满足 `Sandbox` Protocol；所有非法配置构造期即抛 `ValueError` |
| **AC3** | [test_ac3_docker_run_hardened_args_and_lifecycle_state_machine](../../tests/test_sandbox.py#L1094-L1181) | 1 | `_OfflineDockerHarness` + 固定 `clock` 验证 `start()` 前/中/重入/`destroy()` 幂等与销毁后行为 | 全部 14 项 `docker run` 安全硬化参数与 3 标签 4 卷挂载精准一致；`destroy()` 容忍 `No such container`、幂等且保留三分区可读 |
| **AC3** | [test_ac3_exec_cmd_bridged_real_execd_normal_truncation_and_crash](../../tests/test_sandbox.py#L1184-L1236) | 1 | 桥接真实 `execd.py` 验证正常执行、32 字节截断、非法 `cwd`/参数及模拟 OOMKilled 无 `exit` 帧崩溃 | `docker exec -i` 参数与 `limit=10 MiB` 准确；截断标记仅附着 `stderr` 不污染 `stdout`；无终态帧抛带 `OOMKilled` 诊断的 `SandboxError` |
| **AC3** | [test_ac3_exec_cmd_cancel_event_and_task_cancel_propagation](../../tests/test_sandbox.py#L1239-L1336) | 1 | 前置已取消快路径 + 运行期 `cancel_event.set()` + **QA 缺陷 #2 回归测试** 外部 `coro_task.cancel()`（均含真实双层孙进程树） | 快路径零子进程；两种取消均发出 `{"action":"cancel"}\n` + 关闭 `stdin` 并彻底杀死孙进程 PID；外部取消原样重抛 `asyncio.CancelledError` |
| **AC3** | [test_ac3_host_read_write_file_and_max_file_bytes](../../tests/test_sandbox.py#L1339-L1377) | 1 | `max_file_bytes=64` 下的三分区读写、递归建子目录、目录读写拦截与超限文件校验 | `uploads/` 可读不可写；`workspace/`/`outputs/` 递归安全写入；超限读写均抛 `SandboxError` |
| **AC4** | [test_ac4_recreate_volume_persistence_and_container_rotation](../../tests/test_sandbox.py#L1380-L1406) | 1 | `start()` → 写 `workspace/checkpoint.txt` & `outputs/part1.txt` → `recreate()` → 容器内与宿主机读取 | 强删旧容器、分配新 `cid2 != cid1`，挂载原三分区文件无损续跑 |
| **AC4** | [test_ac4_cleanup_expired_containers_and_check_docker_available](../../tests/test_sandbox.py#L1409-L1471) | 1 | 9 行混合 `docker ps` 输出（过期/刚好到期/并发已删/未过期/空标签/非法/`nan`/`inf`/畸形行）+ 错误注入 + `docker version` 3 种返回 | 精确只删 `expires_at <= now` 的过期受管容器，跳过未过期及非法标签，并发 404 静默跳过，权限错误抛 `SandboxError`；`check_docker_available` 返回精准布尔值 |
| **AC5** | [test_ac5_create_sandbox_tools_metadata_and_validation](../../tests/test_sandbox.py#L1479-L1516) | 1 | `create_sandbox_tools` 非法 `max_timeout_sec` 与 `sandbox_exec` 超范围 `timeout_sec` | 3 个 `ToolSpec` 精确匹配 `risk`/`idempotency`/`strict_json_schema=True`；非法超时抛 `ValueError` |
| **AC5** | [test_ac5_runner_guardrails_snapshot_binding_and_self_healing](../../tests/test_sandbox.py#L1544-L1683) | 1 | 4 轮脚本模型 + `Runner` + `RiskTieredToolGuardrail` + `JsonlTracer` + 默认护栏第二道防线验证 | Turn 1 拦截 `rm -rf /` 与 `uploads/hack.txt`，Turn 2-4 自愈完成读写算交；`Agent` 无 `sandbox` 状态；`bind_snapshot=True` 同步快照；默认护栏放过相对路径时仍由 `path_guard` 第二道防线拦截 |
| **AC5** | [test_ac5_bind_snapshot_false_and_ctx_cancel_event_passthrough](../../tests/test_sandbox.py#L1686-L1777) | 1 | `bind_snapshot=False` 读文件 + `Runner(..., cancel_event=cancel_ev)` 运行含孙进程长命令时触发取消 | `bind_snapshot=False` 保持快照沙箱字段为 `None`；`Runner` 取消透传触发容器进程树清理、快照进入 `cancelled` 且孙进程彻底消亡 |
| **AC6** | [test_ac6_real_docker_isolation_symlink_cancel_recreate_and_cleanup](../../tests/test_sandbox.py#L1785-L1849) | 1 | `@pytest.mark.skipif(not _DOCKER_READY, reason="Docker Desktop daemon is not running")` 真机 Docker 容器全流程 | 真机验证事件循环零阻塞心跳、`uploads:ro` 写拒、容器 `ln -s /etc/passwd` 宿主机拦截、超时/取消杀树、`recreate()` 续跑与 0 残留容器 |

**合计**：41（AC1）+ 7（AC2）+ 5（AC3）+ 2（AC4）+ 3（AC5）+ 1（AC6）= **59 项测试**。

### 6.2 质量门禁与实测验证实录

> **诚实透明声明**：本机验收环境未启动 Docker Desktop Daemon，因此 AC6 真机 Docker 集成测试严格按规格书 6.2 节要求以 `@pytest.mark.skipif` 明确报告 **`SKIPPED`**，绝不伪装 `PASSED`。

| 验证项 | 执行命令 | Step 4 定稿验收实测结果 | 备注与透明说明 |
| :--- | :--- | :--- | :--- |
| **Step 4 专项测试** | `pytest tests/test_sandbox.py -v` | **58 PASSED, 1 SKIPPED**（共 59 项） | 唯一跳过项：`test_ac6_real_docker_isolation_symlink_cancel_recreate_and_cleanup` (`reason="Docker Desktop daemon is not running"`) |
| **静态类型检查** | `mypy src`（`strict = true`） | **Step 4 全部 5 个 `src/sandbox/*.py` 文件 0 error** | `DockerSandbox` 静态满足 `src.core.protocols.Sandbox`；`execd.py` 严格类型标注通过 |
| **代码规范检查** | `ruff check src/sandbox tests/test_sandbox.py examples/04_async_docker_sandbox.py` | **All checks passed! (0 errors)** | 无未使用导入、无风格/复杂度/安全告警 |
| **端到端离线演示** | `python examples/04_async_docker_sandbox.py --offline` | **退出码 `0`** | 真实拉起本机 `execd.py` 子进程，完整演练 3 项路径拦截 + 4 轮 Agent 流式分析 + 销毁后读取 `outputs/summary.txt`（`total_revenue: 107.5`） |
| **零侵入红线核查** | `git diff src/core/ src/providers/ pyproject.toml` | **Step 4 零改动** | Step 4 仅新增 `src/sandbox/*`、`examples/04_async_docker_sandbox.py` 与 `tests/test_sandbox.py` |

> **文档撰写期复核注记**：在本次编写 Review 文档期间（仓库正同步推进后续 Step 6 对 `src/core/runner.py` 的改造），独立复跑 `ruff check src/sandbox tests/test_sandbox.py examples/04_async_docker_sandbox.py` 仍保持 **0 issues**；`pytest --collect-only tests/test_sandbox.py -q` 精确收集 **59 items**；全部 56 项不依赖 `Runner.run()` 的测试全部瞬时 `PASSED`、AC6 为 `1 SKIPPED`（仅 2 项 AC5 联调测试受并行开发中 `src/core/runner.py:866` 暂未合入完的 `save_initial_snapshot` 关键字参数影响，与 Step 4 自身实现无关）。

---

## 7. 人工 Review 检查清单与断点建议

建议评审者在 IDE 中按以下 **8 条高价值核查项** 逐一打断点或走读验证，既可快速排查潜在边界风险，也能最深程度掌握 Step 4 的并发与安全设计精髓：

1. **核查 `is_forbidden_link()` 的 Fail-Closed 与跨平台重解析点覆盖**
   - **断点位置**：[path_guard.py#L148-L172](../../src/sandbox/path_guard.py#L148-L172)
   - **核查要点**：确认 `path.is_symlink()`、`is_junction()` 与 `os.lstat(path)` 全部位于同一 `try` 块内；检查除 `(FileNotFoundError, NotADirectoryError)` 外的所有 `OSError`（包括 Windows `WinError 1920` 损坏重解析点）是否均转为 `SandboxPathError`；核对 `0xA000001D`（`IO_REPARSE_TAG_LX_SYMLINK`）是否不会被 `sys.platform` 条件误绕过（当前代码用 `getattr(st, "st_reparse_tag", 0)` 跨平台统一检查，同时方便 Linux/macOS CI 单测）。

2. **核查 `resolve_sandbox_path()` 对 `..` 与中间目录悬空符号链接的逐级拦截**
   - **断点位置**：[path_guard.py#L280-L336](../../src/sandbox/path_guard.py#L280-L336)
   - **核查要点**：验证 `workspace/../uploads/a.txt` 是否在 Step 2 即被直接拒绝而非折叠后放行；验证访问 `workspace/lx_escape/sub/new.txt`（`sub/new.txt` 尚不存在）时，Step 5 是否在步进到 `lx_escape` 时就率先抛错，而非依赖 Step 6 的 `Path.resolve()`。

3. **核查 `execd.py` 跨 4 KiB 块边界多字节解码与截断后持续排空管道**
   - **断点位置**：[execd.py#L330-L369](../../src/sandbox/execd.py#L330-L369)
   - **核查要点**：观察 `remaining < len(raw)` 时是否只对 `raw[:remaining]` 执行 `decoder.decode(..., final=True)` 且后续循环仍继续 `pipe.read(4096)` 丢弃直至 EOF；思考：若某个 3 字节中文字符恰好落在 `max_output_bytes` 截断边界上，`errors="replace"` 会产生一个尾随 `\ufffd` 且 `emitted_bytes` 精确封顶，是否符合预期？

4. **核查 `execd.py` 主循环的防丢失唤醒与“主进程已死但孙进程占管”排空逻辑**
   - **断点位置**：[execd.py#L464-L505](../../src/sandbox/execd.py#L464-L505)
   - **核查要点**：重点检查 `L480-L484` 的 `wake_event.clear()` 后为何必须二次检查 `proc_exited.is_set() or cancel_requested.is_set()`；并检查 `L495-L504` 当用户执行 `sh -c "sleep 60 & echo done"` 时，主 shell 虽已退出但后台 `sleep 60` 仍继承了 `stdout` 管道，`execd.py` 如何在等待 `drain_budget` 后自动触发 `terminate_process_tree` 避免永久挂死。

5. **核查 `DockerSandbox.exec_cmd()` 的 `CancelledError` 清理窗口与零孤儿保障**
   - **断点位置**：[manager.py#L904-L930](../../src/sandbox/manager.py#L904-L930)
   - **核查要点**：确认收到 `asyncio.CancelledError` 时没有立刻 `proc.kill()`，而是先限时 200ms `drain()` 刷出 `{"action":"cancel"}\n`、再 `close()` 送出 EOF，并留出 `cancel_wait_sec` 等待 `execd.py` 杀净孙进程树；确认 `finally` 块中若发生二次取消不会遗漏 `_kill_and_reap` 且原始 `CancelledError` 未被吞掉。

6. **核查宿主机 `exec_cmd()` 的二次字节预算兜底与容器崩溃异常边界**
   - **断点位置**：[manager.py#L713-L735](../../src/sandbox/manager.py#L713-L735) & [manager.py#L873-L878](../../src/sandbox/manager.py#L873-L878)
   - **核查要点**：假设容器内进程被攻破并向 `stdout` 伪造发送海量 JSON-Lines 帧（绕过容器内截断），确认宿主机 `host_bytes` 是否能硬拦截防 OOM；确认容器被外部强杀或 OOMKilled 时因 `exit_frame is None` 会抛 `SandboxError`（而非伪造 `exit_code=0` 或 `1`），供上层触发 `recreate()`。

7. **核查 `read_file` / `write_file` 的防 TOCTOU 竞态与 `destroy()` 后可读语义**
   - **断点位置**：[manager.py#L953-L996](../../src/sandbox/manager.py#L953-L996) & [manager.py#L1024-L1079](../../src/sandbox/manager.py#L1024-L1079)
   - **核查要点**：检查 `write_file` 在递归创建多级父目录时是否逐级检查并复核 `is_forbidden_link`；检查 POSIX 路径是否带上 `os.O_NOFOLLOW` 并将 `ELOOP` 映射为 `SandboxPathError`；确认 `destroy()` 仅清 `_container_id` 保留 `_dirs`，使销毁容器后 `read_file("outputs/...")` 仍可收集交付物而 `exec_cmd()` 会被立即拒绝。

8. **核查 `cleanup_expired_containers()` 对畸形标签与并发删除的容错边界**
   - **断点位置**：[manager.py#L1198-L1233](../../src/sandbox/manager.py#L1198-L1233)
   - **核查要点**：核对 `expires_at` 为空、非数字、`nan`、`inf` 或大于 `current_ts` 时是否严格 `continue` 不误删任何容器；核对仅筛选 `label=<prefix>.managed=true` 以免误伤宿主机上用户的其他 Docker 容器；核对 `docker rm -f` 遇并发 `No such container` 时静默跳过而不中断剩余过期容器的回收循环。
