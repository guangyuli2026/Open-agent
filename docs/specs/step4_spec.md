# Step 4 规格书：轻量异步 Docker 沙箱（参考 OpenSandbox 核心机制与 Windows 纵深防护）

- **状态**：待开发实现（基于已冻结的 [ADR-001](../adr/ADR-001-contract-extensions.md)、[Phase 0 探针实测报告](../phase0_probes.md) 与 [Step 1–Step 3 规格书](./step3_spec.md)）
- **日期**：2026-12-19
- **适用范围**：
  - `src/sandbox/__init__.py`、`src/sandbox/path_guard.py`、`src/sandbox/execd.py`、`src/sandbox/manager.py`、`src/sandbox/tools.py`（全部新增）
  - `examples/04_async_docker_sandbox.py`（新增）及离线单测 / 显式真机 Docker 集成测试 `tests/`
- **架构红线**：**零核心入侵，禁止修改 `src/core/` 与 `src/providers/` 下任何文件；`pyproject.toml` 零新增第三方依赖**。

---

## 1. 核心目标与非目标

### 1.1 核心目标
1. **三分区宿主机目录模型与反符号链接逃逸守卫（`src/sandbox/path_guard.py`）**：
   - 按 `run_id` 在 `<workspace_root>/<run_id>/` 下严格划分为 `uploads/`（`:ro` 只读输入区，严禁任何写入）、`workspace/`（`:rw` 主工作区）、`outputs/`（`:rw` 交付产物区）；
   - 实现 `resolve_sandbox_path(run_root, rel_path, *, allow_write)`：彻底拦截绝对路径（POSIX/Windows/UNC）、`..` 越界、非三分区路径、NTFS ADS / Windows 保留设备名，并**逐级对每一层路径组件执行符号链接与重解析点检测**（含 `is_symlink()`、`is_junction()` 与 WSL2/Docker Desktop `IO_REPARSE_TAG_LX_SYMLINK`），彻底堵死容器内 `ln -s /etc/passwd` 在 Windows 宿主机 `Path.resolve()` 漏判的安全漏洞。
2. **容器内独立极简执行守护脚本（`src/sandbox/execd.py`）**：
   - 借鉴 OpenSandbox `execd` 的控制面/执行面解耦思想，**仅依赖 Python 3.12 标准库，零第三方依赖、零 `src.*` 导入**，可直接以 `-v execd.py:/sandbox/_execd.py:ro` 只读挂载进任意 `python:3.12-slim` 容器运行；
   - 实现 per-exec 托管协议：通过 `stdin` 接收启动 JSON 帧，在独立进程组（Unix `start_new_session=True`，Windows 单测降级为 `CREATE_NEW_PROCESS_GROUP` + 进程树终止）下执行命令，以 4 KiB 固定块读取子进程 `stdout`/`stderr` 并按 **JSON-Lines 分帧** 实时回传，严格落实 `max_output_bytes` 防 OOM 截断；
   - 后台线程持续监听 `stdin`：收到 `{"action": "cancel"}` 控制帧、收到 **`stdin` EOF**（宿主机断连/取消）或触达 `timeout_sec` 时，立即对整个进程组发 `SIGTERM` → 等待宽限期（默认 `1.0s`）→ 仍存活则发 `SIGKILL`，彻底消灭容器内孤儿与僵尸进程树，最后必输出标准终态 `exit` 帧。
3. **宿主机异步控制面（`src/sandbox/manager.py`）**：
   - `DockerSandbox` 100% 实现 `src/core/protocols.py` 中冻结的 `Sandbox` Protocol，基于纯 `asyncio.create_subprocess_exec("docker", ...)` 驱动，Windows `ProactorEventLoop` 事件循环零阻塞、零 4 KiB 管道死锁、零 64 KiB 缓冲截断、零僵尸句柄；
   - 落实容器纵深硬化启动参数（`--rm`、`--network none`、`--read-only`、`--tmpfs /tmp:rw,noexec,nosuid,size=64m`、`--cpus`、`--memory`、`--pids-limit`、`--cap-drop ALL`、`--security-opt no-new-privileges`、只读挂载 `_execd.py` 与三分区卷、受管标签与 TTL `expires_at`）；
   - 实现崩溃重建卷续跑 `recreate()`、TTL 孤儿巡检回收 `cleanup_expired_containers()`，并支持注入自定义异步子进程启动器 `process_runner`，实现 100% 离线 Mock 单测（亦可离线桥接真实 `execd.py` 管道）。
4. **无侵入工具适配与快照绑定（`src/sandbox/tools.py`）**：
   - `create_sandbox_tools(sandbox, *, bind_snapshot=True)` 生成 `sandbox_exec`、`sandbox_read_file`、`sandbox_write_file` 三个标准 `ToolSpec`，天然融入 `Runner` 的四层 Guardrails（含 `RiskTieredToolGuardrail`）、Middleware、分级并发/串行调度、取消传播（自动透传 `ctx.cancel_event`）与 `RunSnapshot` 状态同步，保持 `Agent` 严格无状态。

### 1.2 非目标（严控复杂度）
- **零修改核心引擎与冻结契约**：严禁修改 `src/core/types.py`、`src/core/protocols.py`、`src/core/exceptions.py`、`src/core/runner.py`、`src/core/trace.py` 与 `src/providers/`（`ExecResult` 保持冻结，输出截断通过确定性 `stderr` 提示标记传递）。
- **不引入外部 Docker SDK（如 `docker-py` / `aiodocker`）或 OpenSandbox 重型 HTTP Daemon 进程**：坚持 Phase 0 Probe 3 证伪通过的 `asyncio.create_subprocess_exec("docker", ...)` + per-exec 只读挂载 `execd.py` 极简架构，零第三方依赖、零容器端口映射暴露、零容器内常驻 HTTP Server 攻击面。
- **不做自定义 Docker 镜像构建流水线、容器池预热或跨主机分布式调度**：直接使用标准 `python:3.12-slim`（支持通过 `DockerSandboxConfig.image` 替换自定义镜像），冷启动 ~300–450 ms 已满足 Agent 交互延迟要求。
- **不将 `DockerSandbox` 实例挂入 `Agent` 字段或 `RunSnapshot`**：`Agent` 仅持有 `create_sandbox_tools()` 产出的纯 `list[ToolSpec]`；`RunSnapshot` 仅持久化纯 JSON 字符串字段 `sandbox_workspace_dir` 与 `sandbox_container_id`。

---

## 2. 模块清单与改动边界

| 文件路径 | 变更类型 | 核心职责 |
| :--- | :--- | :--- |
| `src/sandbox/path_guard.py` | **新增** | 三分区常量、`SandboxError` / `SandboxPathError`、`RunSandboxDirs`、`validate_run_id`、`ensure_run_dirs`、`resolve_sandbox_path`（逐级 symlink/junction/WSL reparse 拦截） |
| `src/sandbox/execd.py` | **新增** | 零外部依赖独立容器执行守护脚本（per-exec JSON-Lines 协议、独立进程组、4 KiB 块读与字节截断、`stdin` cancel/EOF 与超时 `SIGTERM -> SIGKILL` 杀进程树） |
| `src/sandbox/manager.py` | **新增** | `DockerSandboxConfig`、`AsyncProcessHandle` / `AsyncSubprocessRunner`、`DockerSandbox`（实现 `Sandbox` Protocol + `recreate()` + `cleanup_expired_containers()`）、`check_docker_available()` |
| `src/sandbox/tools.py` | **新增** | `create_sandbox_tools(sandbox, *, bind_snapshot=True)` 生成 `sandbox_exec` / `sandbox_read_file` / `sandbox_write_file` |
| `src/sandbox/__init__.py` | **新增** | 统一导出 `src/sandbox` 公开异常、配置、控制面与工具工厂符号 |
| `examples/04_async_docker_sandbox.py` | **新增** | 支持 `--offline`（零 API Key、零 Docker Daemon 跑通路径防护、真实 `execd.py` 与 `Runner` 工具调用）与真机 Docker 实测模式 |
| `tests/` | **新增测试** | 全量离线单测（含真实 `execd.py` 子进程测试 + 全 Mock Docker 边界）+ 显式 `skipif(not DOCKER_AVAILABLE)` 真机 Docker 集成测试，严格覆盖 AC1–AC6 |

> 全部新增代码须遵循 `from __future__ import annotations`，通过 `mypy src`（strict）与 `ruff check src tests examples`，并保持高信噪比中文注释（仅说明模块职责、安全不变量与 Windows/容器进程边界）。

---

## 3. 精确模块设计与类型契约

### 3.1 `src/sandbox/path_guard.py`

#### 3.1.1 常量、异常与目录模型

```python
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from src.core.exceptions import AgentRuntimeError

SANDBOX_ZONES: tuple[str, ...] = ("uploads", "workspace", "outputs")
WRITABLE_ZONES: frozenset[str] = frozenset({"workspace", "outputs"})
READONLY_ZONES: frozenset[str] = frozenset({"uploads"})

CONTAINER_SANDBOX_ROOT: str = "/sandbox"
CONTAINER_EXECD_PATH: str = "/sandbox/_execd.py"

# Windows 禁止穿越的重解析点标签：NTFS symlink、目录联接点（junction）、WSL2/Docker Linux symlink
_WINDOWS_FORBIDDEN_REPARSE_TAGS: frozenset[int] = frozenset(
    {
        0xA000000C,  # IO_REPARSE_TAG_SYMLINK
        0xA0000003,  # IO_REPARSE_TAG_MOUNT_POINT
        0xA000001D,  # IO_REPARSE_TAG_LX_SYMLINK
    }
)

# Windows 设备保留名（不区分大小写，去除扩展名后匹配）
_WINDOWS_RESERVED_STEMS: frozenset[str] = frozenset(
    {
        "CON", "PRN", "AUX", "NUL",
        *(f"COM{i}" for i in range(1, 10)),
        *(f"LPT{i}" for i in range(1, 10)),
    }
)


class SandboxError(AgentRuntimeError):
    """沙箱容器生命周期、执行协议或基础设施受控异常基类。"""


class SandboxPathError(SandboxError):
    """沙箱路径越界、只读区写入、符号链接逃逸或非法目录操作异常。"""


@dataclass(frozen=True)
class RunSandboxDirs:
    """单个 run_id 对应的宿主机三分区绑定目录集合。"""

    run_id: str
    run_root: Path
    uploads_dir: Path
    workspace_dir: Path
    outputs_dir: Path
```

> `SandboxError` 直接继承 `src.core.exceptions.AgentRuntimeError`，零侵入归入运行时统一受控异常体系。

#### 3.1.2 核心函数精确签名与安全不变量

```python
def validate_run_id(run_id: str) -> str:
    """校验 run_id 合法性，防止目录穿越与 Docker label 注入。"""


def ensure_run_dirs(workspace_root: str | Path, run_id: str) -> RunSandboxDirs:
    """创建并校验 `<workspace_root>/<run_id>/{uploads,workspace,outputs}` 三分区目录。"""


def is_forbidden_link(path: Path) -> bool:
    """检测目标路径是否为符号链接、Windows 目录联接点（junction）或 WSL2 Linux symlink。"""


def resolve_sandbox_path(
    run_root: str | Path,
    rel_path: str,
    *,
    allow_write: bool,
) -> Path:
    """将沙箱相对路径解析为宿主机安全绝对路径，逐级拦截符号链接、越界与只读区写入。"""
```

**强制安全规约（实现必须 100% 遵守）**：
1. **`validate_run_id(run_id)`**：
   - 必须匹配 `^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$`，且不包含 `".."` 子串、不命中 Windows 保留设备名；否则抛 `SandboxPathError`。
2. **`is_forbidden_link(path)`（防 Windows `Path.resolve()` 漏判核心原语）**：
   - 必须按以下顺序检测：
     1. `path.is_symlink()` 为 `True` → 返回 `True`（对悬空 symlink 同样生效）；
     2. 若 `hasattr(path, "is_junction")` 且 `path.is_junction()` 为 `True` → 返回 `True`（Python 3.12 Windows NTFS junction）；
     3. 调用 `os.lstat(path)`：
        - 捕获 `FileNotFoundError` / `NotADirectoryError` → 路径尚不存在，返回 `False`；
        - 捕获其他 `OSError`（如无法识别的损坏重解析点或权限异常）→ **Fail-Closed**，立即抛出 `SandboxPathError`；
        - 若 `stat.S_ISLNK(st.st_mode)` 为 `True` → 返回 `True`；
        - 若 `sys.platform == "win32"` 且 `getattr(st, "st_reparse_tag", 0) in _WINDOWS_FORBIDDEN_REPARSE_TAGS` → 返回 `True`。
3. **`ensure_run_dirs(workspace_root, run_id)`**：
   - 调用 `validate_run_id(run_id)`；
   - 要求 `workspace_root` 非空字符串/路径；校验 `workspace_root_path` 本身非符号链接后 `mkdir(parents=True, exist_ok=True)`，取规范锚点 `root_base = workspace_root_path.resolve()`；
   - 构造 `run_root = root_base / run_id`，检查 `not is_forbidden_link(run_root)` 后创建，校验 `run_root.is_dir()`；
   - 依次对 `uploads`、`workspace`、`outputs` 检查 `not is_forbidden_link(zone_dir)` 后 `mkdir(exist_ok=True)` 并校验 `zone_dir.is_dir()`；任一为符号链接或普通文件立即抛 `SandboxPathError`。
4. **`resolve_sandbox_path(run_root, rel_path, *, allow_write)` 精确 6 步流水线**：
   - **Step 1（原始文本清洗与绝对路径拦截）**：
     - `rel_path` 必须为非空、去首尾空白后非空的字符串，严禁包含 NUL 字节 `"\x00"`；
     - 将 `\` 统一替换为 `/` 得到 `normalized`；
     - 若 `normalized.startswith("/")`、`PurePosixPath(normalized).is_absolute()`、`PureWindowsPath(rel_path).is_absolute()` 或 `PureWindowsPath(rel_path).drive != ""`（覆盖 `/etc/passwd`、`/sandbox/workspace/a.txt`、`C:\Windows`、`C:foo`、`\\server\share`），立即抛 `SandboxPathError`。
   - **Step 2（分段拆解与 `..` / 保留名拦截）**：
     - 按 `/` 拆分，过滤空段与 `"."` 段，但**只要任一原始段等于 `".."` 立即抛 `SandboxPathError`**（严禁使用 `normpath` 吞掉 `workspace/../uploads/a.txt`）；
     - 校验每个保留段不含 `":"`（防 Windows 驱动器相对路径与 NTFS ADS `file.txt:stream`）、不以空格或 `.` 结尾且去除扩展名后不在 `_WINDOWS_RESERVED_STEMS` 中（仅在段为纯设备名如 `CON`、`NUL.txt` 时拒绝）；
     - 若有效段列表 `parts` 为空，抛 `SandboxPathError`。
   - **Step 3（三分区白名单与 `uploads/` 写保护）**：
     - `zone = parts[0]`；若 `zone not in SANDBOX_ZONES`（仅允许 `uploads`、`workspace`、`outputs`），立即抛 `SandboxPathError`；
     - 若 `allow_write` 为 `True` 且 `zone not in WRITABLE_ZONES`（即 `zone == "uploads"`），立即抛 `SandboxPathError("Write access to read-only zone 'uploads' is prohibited.")`。
   - **Step 4（宿主机锚点校验）**：
     - 检验 `run_root_path = Path(run_root)` 非禁止链接（`is_forbidden_link(run_root_path)` → 抛 `SandboxPathError`），取 `base_root = run_root_path.resolve()`。
   - **Step 5（逐级组件符号链接检测 — 核心防线）**：
     - 从 `current = base_root` 起，对 `parts` 中的**每一个组件 `comp`** 依次执行：
       ```python
       current = current / comp
       if is_forbidden_link(current):
           raise SandboxPathError(
               f"Symlink or reparse point is forbidden at component '{comp}' in '{rel_path}'."
           )
       ```
     - 即使中间目录是悬空 Linux symlink（例如容器内 `ln -s /etc/passwd /sandbox/workspace/escape` 后宿主机访问 `workspace/escape` 或 `workspace/escape/sub`），也会在首次触达 `escape` 时立即失败，绝不依赖 `Path.resolve()`。
   - **Step 6（最终归属边界双重兜底）**：
     - 计算 `zone_root = (base_root / zone).resolve(strict=False)` 与 `resolved = current.resolve(strict=False)`；
     - 校验 `resolved.is_relative_to(zone_root)`，不满足立即抛 `SandboxPathError`；
     - 返回 `resolved`。

---

### 3.2 `src/sandbox/execd.py`（容器内独立零依赖执行守护脚本）

#### 3.2.1 零依赖红线
- **仅允许导入 Python 3.12 标准库**：`__future__`、`codecs`、`contextlib`、`json`、`os`、`signal`、`subprocess`、`sys`、`threading`、`time`、`typing`。
- **严禁任何 `src.*` 或第三方包导入**，确保单文件直接通过 `-v <host>/execd.py:/sandbox/_execd.py:ro` 挂载进干净 `python:3.12-slim` 容器即可零配置运行。
- 采用 `subprocess.Popen` + 轻量 `threading` + 二进制缓冲 `sys.stdin.buffer` / `sys.stdout.buffer`（强制 UTF-8 + `\n` 换行），既 100% 适配 Linux 容器，又可在 Windows 宿主机直接拉起真实子进程做离线单测（规避 Windows `ProactorEventLoop` 不支持 `connect_read_pipe(sys.stdin)` 的平台限制）。

#### 3.2.2 JSON-Lines 有线协议（Per-Exec Wire Protocol）

宿主机通过 `docker exec -i <cid> python3 /sandbox/_execd.py` 启动，每次命令执行对应一个独立的短生命周期 `execd.py` 实例：

1. **宿主机 → `execd.py`（`stdin`，UTF-8 JSON-Lines）**：
   - **首行启动帧（必填，宿主机发送后必须保持 `stdin` 打开直至收到终态帧或主动取消）**：
     ```json
     {
       "cmd": "python3 script.py",
       "cwd": "/sandbox/workspace",
       "timeout_sec": 30.0,
       "max_output_bytes": 131072,
       "kill_grace_sec": 1.0
     }
     ```
     - `cmd: str`（必填，非空字符串）；
     - `cwd: str | None`（可选，默认 `None` 沿用容器 `-w /sandbox/workspace`）；
     - `timeout_sec: float`（可选，默认 `30.0`，必须 `> 0`）；
     - `max_output_bytes: int`（可选，默认 `131072` = 128 KiB，必须 `>= 0`，`stdout` + `stderr` 合并字节上限）；
     - `kill_grace_sec: float`（可选，默认 `1.0`，必须 `>= 0`，`SIGTERM` 到 `SIGKILL` 宽限秒数）。
   - **取消控制帧（可选，运行期间任意时刻发送）**：
     ```json
     {"action": "cancel"}
     ```
   - **`stdin` EOF**：宿主机主动关闭 `stdin`、任务被取消或宿主机进程异常断开时，`execd.py` 等同于收到取消信号。

2. **`execd.py` → 宿主机（`stdout`，UTF-8 二进制 JSON-Lines，每帧后立即 `flush()`）**：
   - **实时输出帧（0..N 条）**：
     ```json
     {"stream": "stdout", "data": "hello world\n"}
     {"stream": "stderr", "data": "warning: ...\n"}
     ```
   - **终态退出帧（必然作为最后一行输出）**：
     ```json
     {
       "type": "exit",
       "exit_code": 0,
       "timed_out": false,
       "cancelled": false,
       "truncated": false,
       "duration_ms": 14.285
     }
     ```
   - **确定性退出码约定**：
     - 正常退出：`exit_code = int(proc.returncode)`；
     - 触发超时：`timed_out = True`，`exit_code = 124`（与 POSIX `timeout` / Probe 3 保持一致）；
     - 触发取消（控制帧或 `stdin` EOF）：`cancelled = True`，`exit_code = 130`；
     - 启动帧格式错误 / 命令无法启动（如 `cwd` 不存在）：先输出 `{"stream": "stderr", "data": "..."}` 诊断帧，再输出 `{"type": "exit", "exit_code": 2, "timed_out": false, "cancelled": false, "truncated": false, "duration_ms": ...}` 后正常退出（进程返回码 `0`，与 Docker 基础设施故障区分）。

#### 3.2.3 核心内部函数与执行流程

```python
DEFAULT_TIMEOUT_SEC: float = 30.0
DEFAULT_MAX_OUTPUT_BYTES: int = 131_072
DEFAULT_KILL_GRACE_SEC: float = 1.0
READ_CHUNK_BYTES: int = 4096


def spawn_command(cmd: str, *, cwd: str | None = None) -> subprocess.Popen[bytes]:
    """跨平台启动子进程：POSIX 使用 `/bin/sh -c` + `start_new_session=True`，Windows 降级为 `cmd.exe` + `CREATE_NEW_PROCESS_GROUP`。"""


def terminate_process_tree(proc: subprocess.Popen[bytes], *, grace_sec: float = DEFAULT_KILL_GRACE_SEC) -> None:
    """优雅终止并升级强杀整个子进程树：POSIX `killpg(SIGTERM -> grace -> SIGKILL)`；Windows 进程树 `taskkill /T` 兜底。"""


def run_execd() -> int:
    """主入口：读取启动帧、并发转发输出、监听超时与 stdin cancel/EOF、回收进程树并输出终态帧。"""
```

**关键并发与防死锁/防孤儿不变量**：
1. **子进程 `stdin` 隔离**：`spawn_command` 必须传 `stdin=subprocess.DEVNULL`，严禁子命令继承或抢读 `execd.py` 自身的 `sys.stdin` 控制通道。
2. **固定 4 KiB 块读 + 增量 UTF-8 解码 + 严格字节截断**：
   - `stdout` 与 `stderr` 各起一个独立读取线程，循环 `raw = pipe.read(4096)`（**禁止 `readline()`**，防止无换行巨型单行输出撑爆容器内存）；
   - 每个流独立维护 `codecs.getincrementaldecoder("utf-8")(errors="replace")`，确保多字节 UTF-8 字符（如中文）跨越 4 KiB 块边界不产生乱码；
   - 共享字节计数器 `emitted_bytes` 与 `truncated` 标志由 `budget_lock` 保护：
     - 当 `remaining = max_output_bytes - emitted_bytes <= 0` 时，置 `truncated = True`，**不再缓冲或写帧，但继续读取丢弃管道剩余字节直至 EOF**，防止子进程写满管道死锁；
     - 当 `0 < remaining < len(raw)` 时，仅截取 `raw[:remaining]` 增量解码并 flush 译码器写最后一帧，置 `truncated = True`，后续全部丢弃；
   - 所有向 `sys.stdout.buffer` 写 JSON-Line 帧的操作由 `write_lock` 严格串行化并在每帧后 `flush()`，杜绝多线程写帧交错损坏 JSON。
3. **后台 `stdin` 监听与竞争收敛**：
   - 启动命令后立即起守护线程 `_watch_stdin()` 持续 `line = sys.stdin.buffer.readline()`：
     - 读到 `b""`（EOF）→ 若子进程尚未完成（`not finished_event.is_set()`），立即置 `cancel_requested.set()` 并唤醒主调度事件 `wake_event.set()`；
     - 读到合法 JSON 且 `msg.get("action") == "cancel"` → 立即置 `cancel_requested.set()` 与 `wake_event.set()`；
     - 其余未知行忽略，不崩监控线程。
   - 同时起轻量等待线程 `_wait_proc()` 执行 `proc.wait()` 后置 `proc_exited.set()` 与 `wake_event.set()`。
   - 主线程循环 `wake_event.wait(timeout=remaining_timeout)`，任一条件命中立即收口：
     - **取消优先**：`cancel_requested.is_set()` 且 `not proc_exited.is_set()` → `cancelled = True` → `terminate_process_tree(proc, grace_sec=kill_grace_sec)`；
     - **超时触发**：`remaining_timeout <= 0` 且 `not proc_exited.is_set()` → `timed_out = True` → `terminate_process_tree(proc, grace_sec=kill_grace_sec)`；
     - **正常退出**：`proc_exited.is_set()` → 等待 `stdout`/`stderr` 读取线程排空（上限 `min(2.0, max(0.5, remaining_timeout))`）；若超时后管道仍被子进程派生的后台孤儿占着不释放，主动调用 `terminate_process_tree` 清理同组孤儿后再 join 读取线程，杜绝挂死。
4. **Windows 本地单测兼容细节**：
   - `os.name == "posix"`：`["/bin/sh", "-c", cmd]` + `start_new_session=True`，终止时 `os.killpg(proc.pid, signal.SIGTERM)` → `proc.wait(timeout=grace_sec)` → `os.killpg(proc.pid, signal.SIGKILL)` → `proc.wait(timeout=2.0)`；
   - `os.name == "nt"`：使用 `comspec = os.environ.get("COMSPEC", "cmd.exe")` 以 `f'"{comspec}" /d /s /c "{cmd}"'` + `creationflags=subprocess.CREATE_NEW_PROCESS_GROUP` 启动（`/s` 保证稳定剥离外层双引号，兼容含引号的 Python 命令），终止时先 `taskkill /PID <pid> /T` 温和尝试并等待 `min(grace_sec, 0.5)`，仍存活则 `taskkill /PID <pid> /T /F`（失败回退 `proc.kill()`）并 `proc.wait(timeout=2.0)`，确保 Windows 本地单测零孤儿 `python.exe` 残留。

---

### 3.3 `src/sandbox/manager.py`（宿主机异步控制面 `DockerSandbox`）

#### 3.3.1 配置与可注入子进程协议

```python
from __future__ import annotations

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Protocol

from src.core.types import ExecResult
from src.sandbox.path_guard import (
    CONTAINER_EXECD_PATH,
    CONTAINER_SANDBOX_ROOT,
    RunSandboxDirs,
    SandboxError,
    SandboxPathError,
    ensure_run_dirs,
    resolve_sandbox_path,
)

TRUNCATION_NOTICE_TEMPLATE: str = "[sandbox output truncated: exceeded {max_bytes} bytes]"


class AsyncProcessHandle(Protocol):
    """与 asyncio.subprocess.Process 对齐的最小异步子进程协议（便于离线 Mock 与真进程统一）。"""

    @property
    def stdin(self) -> Any: ...
    @property
    def stdout(self) -> Any: ...
    @property
    def stderr(self) -> Any: ...
    @property
    def returncode(self) -> int | None: ...

    async def wait(self) -> int: ...
    def terminate(self) -> None: ...
    def kill(self) -> None: ...


class AsyncSubprocessRunner(Protocol):
    """可注入异步子进程启动器（默认委托给 asyncio.create_subprocess_exec）。"""

    async def __call__(
        self,
        program: str,
        *args: str,
        stdin: int | None = None,
        stdout: int | None = None,
        stderr: int | None = None,
        limit: int = ...,
    ) -> AsyncProcessHandle: ...


@dataclass(frozen=True)
class DockerSandboxConfig:
    """Docker 沙箱容器安全硬化、资源配额、输出上限与生命周期配置。"""

    image: str = "python:3.12-slim"
    docker_bin: str = "docker"
    cpus: str = "1.0"
    memory: str = "256m"
    pids_limit: int = 64
    tmpfs_spec: str = "/tmp:rw,noexec,nosuid,size=64m"
    network: str = "none"
    ttl_sec: int = 1800
    default_timeout_sec: int = 30
    max_output_bytes: int = 131_072
    max_file_bytes: int = 2 * 1024 * 1024
    stream_limit_bytes: int = 10 * 1024 * 1024
    execd_kill_grace_sec: float = 1.0
    host_cancel_grace_sec: float = 3.0
    docker_cmd_timeout_sec: float = 30.0
    label_prefix: str = "agent_runtime"
    execd_host_path: Path | None = None  # None 时默认解析为同目录 src/sandbox/execd.py

    def __post_init__(self) -> None:
        # 校验关键正数/非空配置，非法参数构造期即 Fail-Fast 抛 ValueError
        ...
```

#### 3.3.2 `DockerSandbox` 与控制面函数签名

```python
class DockerSandbox:
    """宿主机异步 Docker 沙箱控制面，严格实现 `src.core.protocols.Sandbox` Protocol。"""

    def __init__(
        self,
        config: DockerSandboxConfig | None = None,
        *,
        process_runner: AsyncSubprocessRunner | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None: ...

    @property
    def config(self) -> DockerSandboxConfig: ...
    @property
    def run_id(self) -> str | None: ...
    @property
    def container_id(self) -> str | None: ...
    @property
    def dirs(self) -> RunSandboxDirs | None: ...
    @property
    def workspace_root(self) -> Path | None: ...
    @property
    def run_root(self) -> Path | None: ...
    @property
    def is_running(self) -> bool: ...

    async def __aenter__(self) -> DockerSandbox: ...
    async def __aexit__(self, *_: object) -> None: ...

    async def start(self, run_id: str, workspace_root: str) -> str:
        """创建三分区目录并启动硬化只读容器，返回 container_id。"""

    async def exec_cmd(
        self,
        cmd: str,
        *,
        timeout_sec: int | float = 30,
        cancel_event: asyncio.Event | None = None,
        cwd: str = "/sandbox/workspace",
        max_output_bytes: int | None = None,
    ) -> ExecResult:
        """通过 `docker exec -i` + `execd.py` 托管执行命令，支持超时、截断与取消杀进程树。"""

    async def read_file(self, rel_path: str) -> str:
        """在宿主机经 `path_guard` 校验后异步读取三分区内 UTF-8 文本文件（受 max_file_bytes 限制）。"""

    async def write_file(self, rel_path: str, content: str) -> None:
        """在宿主机经 `path_guard` 校验后向 workspace/ 或 outputs/ 异步写入 UTF-8 文本（严禁写 uploads/）。"""

    async def destroy(self) -> None:
        """幂等强删容器（docker rm -f），保留宿主机持久化三分区目录。"""

    async def recreate(self) -> str:
        """崩溃重建卷续跑：强删旧容器后挂载原宿主机三分区启动全新容器，返回新 container_id。"""

    @classmethod
    async def cleanup_expired_containers(
        cls,
        *,
        config: DockerSandboxConfig | None = None,
        now: float | None = None,
        process_runner: AsyncSubprocessRunner | None = None,
    ) -> list[str]:
        """巡检所有带 `<label_prefix>.managed=true` 的容器，强删 `expires_at <= now` 的过期孤儿容器。"""


async def cleanup_expired_containers(
    *,
    config: DockerSandboxConfig | None = None,
    now: float | None = None,
    process_runner: AsyncSubprocessRunner | None = None,
) -> list[str]:
    """模块级 TTL 孤儿回收入口（与 `DockerSandbox.cleanup_expired_containers` 语义一致）。"""


async def check_docker_available(
    docker_bin: str = "docker",
    *,
    timeout_sec: float = 5.0,
    process_runner: AsyncSubprocessRunner | None = None,
) -> bool:
    """检测本机 Docker Daemon 是否处于可连接运行态（执行 `docker version --format {{.Server.Version}}`）。"""
```

> **Protocol 兼容性说明**：`DockerSandbox.exec_cmd` 的参数 `timeout_sec: int | float = 30` 对 `Sandbox.exec_cmd(..., timeout_sec: int = 30)` 是逆变超集，附加可选关键字参数 `cwd` / `max_output_bytes` 均有默认值，在 `mypy --strict` 下 `sandbox: Sandbox = DockerSandbox()` 100% 静态通过。

#### 3.3.3 容器纵深硬化 `docker run` 参数表

`start(run_id, workspace_root)` 组装的精确命令行参数如下（禁止 shell 拼接，全程 `argv` 列表传递）：

```python
[
    "run", "-d", "--rm",
    "--label", f"{prefix}.managed=true",
    "--label", f"{prefix}.run_id={dirs.run_id}",
    "--label", f"{prefix}.expires_at={expires_at}",
    "--network", cfg.network,                        # 默认 "none"
    "--read-only",
    "--tmpfs", cfg.tmpfs_spec,                       # 默认 "/tmp:rw,noexec,nosuid,size=64m"
    "--cpus", cfg.cpus,                              # 默认 "1.0"
    "--memory", cfg.memory,                          # 默认 "256m"
    "--pids-limit", str(cfg.pids_limit),             # 默认 "64"
    "--cap-drop", "ALL",
    "--security-opt", "no-new-privileges",
    "-v", f"{execd_host_path}:{CONTAINER_EXECD_PATH}:ro",
    "-v", f"{dirs.uploads_dir}:{CONTAINER_SANDBOX_ROOT}/uploads:ro",
    "-v", f"{dirs.workspace_dir}:{CONTAINER_SANDBOX_ROOT}/workspace:rw",
    "-v", f"{dirs.outputs_dir}:{CONTAINER_SANDBOX_ROOT}/outputs:rw",
    "-w", f"{CONTAINER_SANDBOX_ROOT}/workspace",
    cfg.image,
    "sleep", "infinity",
]
```

#### 3.3.4 宿主机控制面核心状态与并发规约

1. **生命周期状态机**：
   - 未调用 `start()` 前调用 `exec_cmd` / `read_file` / `write_file` / `recreate` → 立即抛出 `SandboxError`；
   - 已处于 `is_running == True` 时再次调用 `start()` → 立即抛出 `SandboxError`（防止覆盖 `container_id` 泄漏前一个容器）；
   - `destroy()` 幂等：先保存旧 `cid` 并将 `self._container_id = None`，再执行 `docker rm -f <cid>`（忽略 `No such container` 错误）；**保留 `self._dirs`、`self._run_id`、`self._workspace_root` 与宿主机三分区文件**，以便调用方在容器销毁后仍可经 `read_file("outputs/...")` 收集产物或调用 `recreate()` 重建容器；
   - `destroy()` 后再调用 `exec_cmd()` → 因 `self._container_id is None` 抛出 `SandboxError`。
2. **`exec_cmd()` 全双工托管与主动取消协议**：
   - 参数校验：`cmd` 必须为非空字符串，`timeout_sec > 0`，`effective_max_bytes = max_output_bytes if max_output_bytes is not None else cfg.max_output_bytes`（须 `>= 0`），`cwd` 必须规整后位于 `/sandbox` 下且不含 `..`（默认 `"/sandbox/workspace"`）。
   - **前置已取消快路径**：若 `cancel_event is not None and cancel_event.is_set()`，不拉起 `docker exec`，直接返回 `ExecResult(exit_code=130, stdout="", stderr="", timed_out=False, cancelled=True, duration_ms=0.0)`。
   - 启动 `docker exec -i <cid> python3 /sandbox/_execd.py`（`limit=cfg.stream_limit_bytes`，默认 `10 MiB`）：
     1. 立即启动后台任务 `stderr_task` 持续排空 `proc.stderr`（写入有界摘要），根除 Windows 4 KiB 管道死锁；
     2. 向 `proc.stdin` 写入单行启动 JSON 帧 + `\n` 并 `await proc.stdin.drain()`，**保持 `proc.stdin` 打开**；
     3. 启动 `reader_task` 逐行读取 `proc.stdout` JSON-Lines：
        - 聚合 `stream == "stdout"` / `"stderr"` 数据，并实施宿主机侧二次字节预算兜底（防受损容器发送超限帧撑爆宿主机内存）；
        - 收到 `type == "exit"` 终态帧立即退出读循环；
     4. 并发等待 `reader_task` 与（可选）`cancel_event.wait()`，附带宿主机兜底安全超时 `host_deadline = float(timeout_sec) + cfg.execd_kill_grace_sec + cfg.host_cancel_grace_sec`：
        - **收到 `cancel_event` 触发**：主动向 `proc.stdin` 写入 `{"action":"cancel"}\n` 并 `drain()`（`suppress(OSError)`），随即关闭 `proc.stdin` 并 `wait_closed()`（`suppress(OSError)`）同时送出控制帧与 EOF 触发容器内 `killpg`；等待 `reader_task` 在宽限期 `cfg.execd_kill_grace_sec + cfg.host_cancel_grace_sec` 内收齐 `execd.py` 终态帧，超时则强制 `proc.kill()`；返回 `ExecResult(..., cancelled=True)`；
        - **触达宿主机兜底超时（`execd.py` 未按时返回终态帧）**：执行与取消相同的 `cancel` 帧 + 关 `stdin` + 强杀回收，返回 `ExecResult(exit_code=124, ..., timed_out=True)`；
        - **遇到 `asyncio.CancelledError`（如 `Runner` 的 `tool_timeout_sec` 或外部 `Task.cancel()`）**：立即尽力向 `proc.stdin` 写入 `{"action":"cancel"}\n` 并同步 `proc.stdin.close()` 触发容器内 `killpg`，若子进程未退出则 `proc.kill()`，取消并回收 `reader_task` / `stderr_task` 后**原样重新抛出 `asyncio.CancelledError`**（严禁吞掉取消！）；
        - **`reader_task` 读到 EOF 却未收到 `exit` 终态帧**：收集 `proc.wait()` 退出码与 `stderr_task` 错误信息，抛出 `SandboxError`（明确区分容器崩溃/OOM/Daemon 故障与命令正常非零退出）；
     5. 若终态帧 `truncated == True`（或宿主机二次字节兜底命中），在返回的 `ExecResult.stderr` 末尾附加确定性提示 `TRUNCATION_NOTICE_TEMPLATE.format(max_bytes=effective_max_bytes)`（保持 `stdout` 不被污染，同时让 LLM 与测试可明确观测截断发生）。
3. **`read_file` / `write_file` 非阻塞 I/O 与防 OOM 守卫**：
   - 文件读写均经 `asyncio.to_thread` 下沉线程池，绝不阻塞 `asyncio` 事件循环；
   - `read_file`：调用 `resolve_sandbox_path(run_root, rel_path, allow_write=False)` → 检查文件存在且非目录 → 读取前二次确认 `not is_forbidden_link(target)` → 校验 `stat().st_size <= cfg.max_file_bytes` → 读取并 `decode("utf-8", errors="replace")`；
   - `write_file`：校验 `len(content.encode("utf-8")) <= cfg.max_file_bytes` → 调用 `resolve_sandbox_path(run_root, rel_path, allow_write=True)` → 从所属分区根目录向 `target.parent` 逐级检查非符号链接并 `mkdir(exist_ok=True)` → 校验 `target` 非目录且非符号链接 → 写入 UTF-8 字节（POSIX 使用 `os.O_NOFOLLOW` 降低 TOCTOU 风险）。
4. **`cleanup_expired_containers()` TTL 巡检逻辑**：
   - 执行 `docker ps -a --filter label=<prefix>.managed=true --format "{{.ID}}\t{{.Label \"<prefix>.expires_at\"}}"`；
   - 逐行解析 `(cid, expires_raw)`：`expires_raw` 可解析为有限浮点数且 `float(expires_raw) <= current_ts` 时执行 `docker rm -f <cid>`（单条删除遇 `No such container` 静默跳过，其余错误抛出 `SandboxError`）；
   - 未过期容器以及缺少/非法 `expires_at` 标签的容器严格跳过不误删；返回已删除的 `list[str]` 容器 ID。

---

### 3.4 `src/sandbox/tools.py`

```python
from __future__ import annotations

from src.core.types import ToolSpec
from src.sandbox.manager import DockerSandbox


def create_sandbox_tools(
    sandbox: DockerSandbox,
    *,
    bind_snapshot: bool = True,
    max_timeout_sec: int = 300,
) -> list[ToolSpec]:
    """为指定 DockerSandbox 生成 3 个标准 ToolSpec（保持 Agent 无状态）。"""
```

生成的 3 个 `ToolSpec` 精确契约（均基于 `src.core.tool.function_tool` 构建，默认 `strict_json_schema=True`）：

| 工具名 | `risk` | `idempotency` | LLM 可见参数 | 关键行为与返回约定 |
| :--- | :--- | :--- | :--- | :--- |
| `sandbox_exec` | `"exec_sandbox"` | `"non_idempotent"` | `cmd: str`, `timeout_sec: int = 30` | 校验 `1 <= timeout_sec <= max_timeout_sec`；`bind_snapshot=True` 时同步 `ctx.snapshot.sandbox_workspace_dir` 与 `sandbox_container_id`；自动透传 `cancel_event=ctx.cancel_event` 调用 `sandbox.exec_cmd(...)`；返回确定性 JSON 字符串 `{"exit_code", "stdout", "stderr", "timed_out", "cancelled", "duration_ms"}` |
| `sandbox_read_file` | `"read_only"` | `"idempotent"` | `rel_path: str` | `bind_snapshot=True` 时同步快照绑定字段；调用 `await sandbox.read_file(rel_path)` 并原样返回文件文本；支持 `Runner` 并发调度 |
| `sandbox_write_file` | `"write_local"` | `"idempotent"` | `rel_path: str`, `content: str` | `bind_snapshot=True` 时同步快照绑定字段；调用 `await sandbox.write_file(rel_path, content)`（写入 `uploads/` 立即抛 `SandboxPathError`）；返回 JSON 字符串 `{"status": "ok", "rel_path": ..., "bytes_written": ...}` |

**快照同步精确约定（`_sync_snapshot`）**：
- 当 `bind_snapshot=True` 时：
  - 若 `sandbox.dirs is not None`：`ctx.snapshot.sandbox_workspace_dir = str(sandbox.dirs.run_root)`（指向包含三分区 `uploads/workspace/outputs` 的宿主机 `run_root` 目录，便于 Step 6 持久化快照与恢复重建）；
  - `ctx.snapshot.sandbox_container_id = sandbox.container_id`。
- 当 `bind_snapshot=False` 时：绝不修改 `ctx.snapshot.sandbox_workspace_dir` 与 `ctx.snapshot.sandbox_container_id`。

### 3.5 `src/sandbox/__init__.py`（公开导出清单）

统一导出以下公开符号并在 `__all__` 中显式声明：
- `path_guard.py`：`SANDBOX_ZONES`、`WRITABLE_ZONES`、`READONLY_ZONES`、`CONTAINER_SANDBOX_ROOT`、`CONTAINER_EXECD_PATH`、`SandboxError`、`SandboxPathError`、`RunSandboxDirs`、`validate_run_id`、`ensure_run_dirs`、`is_forbidden_link`、`resolve_sandbox_path`
- `manager.py`：`TRUNCATION_NOTICE_TEMPLATE`、`AsyncProcessHandle`、`AsyncSubprocessRunner`、`DockerSandboxConfig`、`DockerSandbox`、`cleanup_expired_containers`、`check_docker_available`
- `tools.py`：`create_sandbox_tools`

---

## 4. 与现有 `Runner` / `Provider` / `Tracer` 的集成契约

```python
async with DockerSandbox() as sandbox:
    await sandbox.start(run_id="run_demo_01", workspace_root=".runtime_data/sandboxes")
    agent = Agent(
        name="SandboxAnalyst",
        instructions="Inspect uploads/ (read-only), run scripts in workspace/, save deliverables to outputs/.",
        model=model,
        tools=create_sandbox_tools(sandbox, bind_snapshot=True),  # 无状态 Agent，仅持有标准 ToolSpec
        tool_guardrails=[RiskTieredToolGuardrail()],
    )
    snapshot = await runner.run(agent, user_input, run_id="run_demo_01", cancel_event=cancel_event)
```

1. **与 `Runner` 调度、取消与超时集成**：
   - `sandbox_read_file` 标记为 `risk="read_only"`，多文件读取时自动享受并发执行；`sandbox_exec`（`exec_sandbox`）与 `sandbox_write_file`（`write_local`）保持串行，避免竞态修改工作区状态。
   - `Runner` 将本次运行的 `cancel_event` 注入 `TurnContext.cancel_event`，`sandbox_exec` 自动透传给 `DockerSandbox.exec_cmd(..., cancel_event=ctx.cancel_event)`：调用方触发 `cancel_event.set()` 或 `StreamedRunResult.cancel()` 时，宿主机立即向容器 `execd.py` 发送 `{"action":"cancel"}` 并关闭 `stdin`，在毫秒~宽限期内强杀容器内整棵进程树。
   - 当 `Runner` 侧触发 `config.tool_timeout_sec` 取消工具协程时，`exec_cmd` 在 `CancelledError` 清理路径同样写入 cancel 帧并关闭 `stdin` 终止容器进程树，随后传播 `CancelledError`，避免容器后台算力泄漏。
2. **与四层 Guardrails 的纵深防御协同**：
   - **第一道防线（逻辑层）**：Step 2 的 `RiskTieredToolGuardrail` 依据参数名 `cmd` / `rel_path` 拦截高危 Shell 黑名单与 `/sandbox/uploads` 写入企图；
   - **第二道防线（宿主机路径守卫）**：`path_guard.resolve_sandbox_path` 在宿主机直接阻断 `uploads/` 写入、路径穿越、绝对路径与逐级符号链接逃逸；
   - **第三道防线（Linux 内核/容器隔离）**：Docker `--read-only`、`uploads:ro`、`--network none`、`--cap-drop ALL`、`--pids-limit`、`--security-opt no-new-privileges` 兜底容器内任意代码行为。
   - 任何路径拦截抛出的 `SandboxPathError` 或基础设施故障抛出的 `SandboxError` 均被 `Runner` 捕获转为 `Tool error (<tool_name>): ...` 回填 `role="tool"` 并记录 `tool_error` Trace，支持模型自愈纠错。
3. **与 `RunSnapshot` / `JsonlTracer` 集成**：
   - `bind_snapshot=True` 自动维护 `snapshot.sandbox_workspace_dir` 与 `snapshot.sandbox_container_id`（纯 JSON 字符串，与 Step 6 SQLite 持久化 100% 兼容）；
   - 工具调用耗时、输出长度与异常天然进入 `JsonlTracer` 的 `tool_call` / `tool_error` 事件，零额外侵入代码。

---

## 5. 边界条件、错误兜底与并发/取消要求

1. **Windows + Docker 符号链接逃逸专项**：
   - 容器内执行 `ln -s /etc/passwd /sandbox/workspace/leak.txt` 或 `ln -s /sandbox/uploads /sandbox/workspace/up_link` 后，宿主机无论处于 Windows（NTFS symlink / junction / WSL2 `IO_REPARSE_TAG_LX_SYMLINK`）还是 Linux/macOS，调用 `resolve_sandbox_path` / `read_file` / `write_file` 必须 100% 抛出 `SandboxPathError`；
   - 悬空 symlink、嵌套中间目录 symlink（如 `workspace/dir_link/new_file.txt` 的写操作）同样在首次步进到 `dir_link` 时即被阻断。
2. **高并发调用与进程隔离**：
   - 同一 `DockerSandbox` 容器支持多个并发 `exec_cmd`（每次独立一个 `docker exec -i ... python3 /sandbox/_execd.py` 实例与独立容器内进程组，互不干扰 `killpg`）；
   - 宿主机 `read_file` / `write_file` 走 `asyncio.to_thread`，不阻塞同事件循环中的模型流消费与心跳任务。
3. **取消传播与零资源泄漏红线**：
   - `DockerSandbox.start`、`exec_cmd`、`destroy`、`recreate`、`cleanup_expired_containers` **严禁吞掉 `asyncio.CancelledError`**；
   - 无论正常结束、超时、取消还是异常，所有内部子进程 `stdin` 均带 `suppress(OSError)` 关闭，所有后台 `reader_task` / `stderr_task` / `cancel_task` 必在 `finally` 中回收，运行中未退出的子进程必 `kill()` + `await wait()`，保证 Windows `ProactorEventLoop` 退出时 **0 僵尸进程、0 `ResourceWarning`**。
4. **容器意外崩溃恢复（Ephemeral Compute + Persistent Volume）**：
   - 若容器运行期间被外部强杀或 OOMKilled，`exec_cmd` 因未收到 `execd.py` 终态帧立即抛出 `SandboxError`（附带 Docker stderr 诊断）；上层调用 `await sandbox.recreate()` 即可在百毫秒级挂载同一宿主机三分区拉起新容器无缝续跑。

---

## 6. 演示程序与分层测试策略

### 6.1 演示程序（`examples/04_async_docker_sandbox.py`）
- **离线模式（`python examples/04_async_docker_sandbox.py --offline`）**：
  - 零 API Key、零 Docker Daemon：向 `DockerSandbox` 注入一个轻量离线 `process_runner`（拦截 `docker run`/`rm`/`ps` 返回模拟容器 ID，并将 `docker exec -i ... python3 /sandbox/_execd.py` 透明路由到本机 `sys.executable src/sandbox/execd.py` 真实运行！），配合内置 scripted `ModelProvider` 完整演示：
    1. 三分区目录初始化与 `uploads/sample.csv` 预置；
    2. 路径越界与 `uploads/` 写入拦截演示；
    3. `create_sandbox_tools(sandbox, bind_snapshot=True)` + 无状态 `Agent` + `Runner.run_streamed()` 完成「读 `uploads/` → 执行命令处理 → 写 `outputs/summary.txt`」，打印 `snapshot.sandbox_workspace_dir`、`snapshot.sandbox_container_id` 与 `JsonlTracer` 汇总。
- **真机 Docker 模式（`python examples/04_async_docker_sandbox.py`）**：
  - 自动检测 `check_docker_available()`：若本机 Docker Daemon 可用，拉起真实 `python:3.12-slim` 容器执行隔离读写、`uploads:ro` 写拦截、`recreate()` 卷续跑与零残留清理（若 `.env` 已配置模型凭据则使用 `OpenAICompatibleProvider`，否则自动使用离线 scripted `ModelProvider` 驱动真实 Docker 沙箱）；若 Docker Daemon 不可用，打印清晰提示引导启动 Docker Desktop 或追加 `--offline`。

### 6.2 分层测试策略（离线全量 + 显式真机集成）
1. **第一层：100% 离线单元测试（无 Docker Daemon、无外网，CI 必跑必绿）**：
   - `tests/test_sandbox_path_guard.py`：三分区初始化、`run_id` 校验、路径穿越/绝对路径/保留名/`uploads/` 写保护、真实 symlink/junction 与 Mock `lstat`（含 `IO_REPARSE_TAG_LX_SYMLINK`）逐级拦截测试；
   - `tests/test_sandbox_execd.py`：AST 零外部依赖静态校验 + **真实启动 `sys.executable src/sandbox/execd.py` 子进程**，验证 JSON-Lines 流式分帧、多字节 UTF-8 跨块解码、无换行大负载 `max_output_bytes` 截断、超时强杀进程树、主动 `{"action": "cancel"}` 取消与直接关闭 `stdin` EOF 取消；
   - `tests/test_sandbox_manager.py`：注入离线 Mock `process_runner`（及桥接真实 `execd.py` 句柄）全覆盖 `DockerSandbox` 安全启动参数、Protocol 静态合规、`exec_cmd` 正常/截断/超时/`cancel_event`/`Task.cancel()`/无终态帧崩溃、`read_file`/`write_file` 字节上限与防护、`destroy()` 幂等、`recreate()` 卷续跑与 `cleanup_expired_containers()` TTL 精确回收；
   - `tests/test_sandbox_tools.py`：`create_sandbox_tools` 元数据校验、`bind_snapshot=True/False`、`ctx.cancel_event` 透传、与 `Runner` / `JsonlTracer` 离线端到端联动及 `examples/04_async_docker_sandbox.py --offline` 冒烟校验。
2. **第二层：显式标注的真机 Docker 集成测试（`tests/test_sandbox_docker_integration.py`）**：
   - 模块顶部同步探测本机 Docker Daemon 与 `python:3.12-slim` 镜像可用性，统一使用 `@pytest.mark.skipif(not DOCKER_INTEGRATION_READY, reason="Docker daemon or python:3.12-slim image unavailable")` 显式标记；
   - **严禁在测试体内用 `if not docker: return` 静默伪装 PASSED**，确保在无 Docker 环境下 pytest 报告明确输出 `SKIPPED` 及原因，在有 Docker 环境下全量实跑真机容器攻防与生命周期测试。

---

## 7. 可测验收清单（AC1–AC6）

供开发自测与 QA 逐项核验：

- **AC1（三分区模型与逐级防符号链接路径守卫 — `path_guard.py`）**：
  - `ensure_run_dirs` 正确创建 `<workspace_root>/<run_id>/{uploads,workspace,outputs}` 并拒绝非法 `run_id`（含 `../`、`/`、空白、超长）。
  - `resolve_sandbox_path` 放行 `uploads/` 只读访问及 `workspace/`、`outputs/` 读写访问；对 `uploads/` 写操作（`allow_write=True`）、POSIX/Windows/UNC 绝对路径、`..` 越界、非三分区顶层路径、NUL/ADS `:`/Windows 保留名均抛出 `SandboxPathError`。
  - 对目录级、叶文件级、悬空 Linux 目标（`/etc/passwd`）符号链接及 Windows `is_junction()` / `IO_REPARSE_TAG_LX_SYMLINK` 均逐级命中并抛出 `SandboxPathError`（绝不依赖 `Path.resolve()` 漏判）。

- **AC2（独立零依赖 `execd.py` 真实子进程协议、截断、超时与取消杀树）**：
  - AST 静态校验 `src/sandbox/execd.py` 仅导入 Python 标准库，零 `src.*` 与第三方依赖。
  - 真实运行 `execd.py` 子进程，验证 `{"stream": "stdout"|"stderr", "data": "..."}` JSON-Lines 实时分帧、中文多字节跨 4 KiB 块无乱码与终态 `{"type": "exit", ...}` 字段完整准确。
  - 验证无换行超限输出被 `max_output_bytes` 严格截断并报告 `truncated=true`，无死锁无 OOM。
  - 验证 `timeout_sec` 超时（`timed_out=true, exit_code=124`）、显式 `{"action": "cancel"}` 帧与直接关闭 `stdin`（EOF）均能可靠终止子进程树（`cancelled=true`），无孤儿/僵尸进程残留。

- **AC3（`DockerSandbox` 硬化参数、Protocol 兼容与离线全链路控制面）**：
  - `DockerSandbox` 静态满足 `src.core.protocols.Sandbox` Protocol。
  - 离线 Mock `process_runner` 断言 `start()` 生成的 `docker run` 参数完整包含 `--rm`、`--network none`、`--read-only`、`--tmpfs /tmp:rw,noexec,nosuid,size=64m`、`--cpus`、`--memory`、`--pids-limit`、`--cap-drop ALL`、`--security-opt no-new-privileges`、`-v <execd.py>:/sandbox/_execd.py:ro`、三分区卷挂载（`uploads:ro`、`workspace:rw`、`outputs:rw`）、`-w /sandbox/workspace` 与 `managed` / `run_id` / `expires_at` 三个标签。
  - 验证 `exec_cmd` 通过 `docker exec -i <cid> python3 /sandbox/_execd.py` 运行，响应 `cancel_event` 主动写入 `{"action":"cancel"}\n` 并关闭 `stdin`；响应 `Task.cancel()` 不吞 `asyncio.CancelledError` 并彻底清理子进程与读写 Task；容器崩溃无终态帧抛 `SandboxError`；截断场景在 `ExecResult.stderr` 附带确定性截断提示；`read_file`/`write_file` 落实 `path_guard` 与 `max_file_bytes`；`destroy()` 幂等且保留宿主机卷目录。

- **AC4（崩溃重建 `recreate()` 卷续跑与 `cleanup_expired_containers()` TTL 孤儿回收）**：
  - 验证 `start()` → 写入 `workspace/checkpoint.txt` → `recreate()` 后强删旧容器、分配新 `container_id`、挂载原宿主机三分区且原文件无损可读。
  - 验证 `cleanup_expired_containers(now=...)` 仅强删 `agent_runtime.managed=true` 且 `expires_at <= now` 的过期容器，保留未过期及标签无效容器，并准确返回删除列表。

- **AC5（`create_sandbox_tools` 与无状态 `Agent` / `Runner` 集成 + 离线示例）**：
  - 验证 `create_sandbox_tools(sandbox, bind_snapshot=True)` 返回的 3 个 `ToolSpec` 精确风险与幂等属性：`sandbox_exec`（`exec_sandbox` / `non_idempotent`）、`sandbox_read_file`（`read_only` / `idempotent`）、`sandbox_write_file`（`write_local` / `idempotent`）。
  - 在 `Runner` 离线端到端运行中，验证 `ctx.cancel_event` 透传、`bind_snapshot=True` 自动更新 `snapshot.sandbox_workspace_dir` 与 `sandbox_container_id`（`bind_snapshot=False` 保持不修改）、`uploads/` 写拒绝经 `tool_error` 回告模型自愈、`Agent` 保持无状态，以及 `examples/04_async_docker_sandbox.py --offline` 成功跑通。

- **AC6（显式真机 Docker 集成测试与全仓库质量门禁）**：
  - `tests/test_sandbox_docker_integration.py` 使用显式 `skipif(not DOCKER_INTEGRATION_READY, reason=...)`（绝不静默掩盖 SKIPPED）；当真机 Docker 与 `python:3.12-slim` 可用时，实测事件循环零阻塞、容器内 `uploads:ro` 写拒、`ln -s /etc/passwd /sandbox/workspace/evil_link` 宿主机 `read_file` 攻防拦截、`exec_cmd` 超时与 `cancel_event` 杀容器内孤儿进程树、`recreate()` 无损卷续跑与 `destroy()` 后 0 受管残留容器。
  - `src/core/` 与 `src/providers/` 零修改；`mypy src`（strict）0 error、`ruff check src tests examples` 0 error，且全量离线单测（含 Step 1–Step 3 既有测试）100% 通过。
