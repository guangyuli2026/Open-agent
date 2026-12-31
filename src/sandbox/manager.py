"""宿主机异步 Docker 沙箱控制面（`DockerSandbox`、TTL 巡检与可用性探测）。

架构位置与上下游关系：
  - 严格实现 `src/core/protocols.py` 中冻结的 `Sandbox` Protocol，零修改核心层。
  - 下游依赖 `src/sandbox/path_guard.py` 强制执行三分区目录初始化与逐级反符号链接校验，
    并通过 `asyncio.create_subprocess_exec("docker", ...)` + 只读挂载 `src/sandbox/execd.py` 驱动容器执行面。
  - 上游由 `src/sandbox/tools.py` 封装为无状态 `ToolSpec` 列表交由 `Agent` 与 `Runner` 调度。

核心并发与安全不变量：
  1. 纵深硬化容器启动：`--rm`、`--network none`、`--read-only`、`--tmpfs`、`--cpus`、`--memory`、
     `--pids-limit`、`--cap-drop ALL`、`--security-opt no-new-privileges`、只读 `_execd.py` 与三分区卷，
     全程 `argv` 列表传递，绝不经由 Shell 拼接。
  2. Windows `ProactorEventLoop` 加固：所有子进程管道显式设置 `limit=stream_limit_bytes`（默认 10 MiB），
     拉起后立即启动后台 `stderr` 排空任务根除 4 KiB 匿名管道死锁，所有文件 I/O 经 `asyncio.to_thread` 下沉。
  3. 取消传播与零僵尸：`cancel_event` 与 `asyncio.CancelledError` 均主动发送 `{"action":"cancel"}\n` 并关闭
     `stdin` 触发容器内 `execd.py` 强杀进程树；严禁吞掉 `asyncio.CancelledError`；`finally` 必回收全部任务与子进程。
"""

from __future__ import annotations

import asyncio
import contextlib
import errno
import json
import math
import os
import stat
import sys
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
    is_forbidden_link,
    resolve_sandbox_path,
)

# 输出触达 max_output_bytes 截断时附加至 ExecResult.stderr 末尾的确定性标记模板
TRUNCATION_NOTICE_TEMPLATE: str = "[sandbox output truncated: exceeded {max_bytes} bytes]"
# Docker CLI 控制命令与 docker exec 宿主机 stderr 有界诊断摘要上限（防止异常输出撑爆内存）
_DOCKER_STDERR_MAX_BYTES: int = 8192
_DOCKER_STDOUT_MAX_BYTES: int = 1024 * 1024


class AsyncProcessHandle(Protocol):
    """与 `asyncio.subprocess.Process` 对齐的最小异步子进程协议（便于离线 Mock 与真进程统一）。"""

    @property
    def stdin(self) -> Any:
        """可写异步输入流（`StreamWriter` 或等价测试桩），未启用管道时为 `None`。"""
        ...

    @property
    def stdout(self) -> Any:
        """可读异步标准输出流（`StreamReader` 或等价测试桩），未启用管道时为 `None`。"""
        ...

    @property
    def stderr(self) -> Any:
        """可读异步标准错误流（`StreamReader` 或等价测试桩），未启用管道时为 `None`。"""
        ...

    @property
    def returncode(self) -> int | None:
        """子进程退出码；仍在运行时为 `None`。"""
        ...

    async def wait(self) -> int:
        """异步等待子进程退出并返回退出码。"""
        ...

    def terminate(self) -> None:
        """向子进程发送温和终止信号。"""
        ...

    def kill(self) -> None:
        """强制杀死子进程。"""
        ...


class AsyncSubprocessRunner(Protocol):
    """可注入异步子进程启动器协议（默认委托给 `asyncio.create_subprocess_exec`）。"""

    async def __call__(
        self,
        program: str,
        *args: str,
        stdin: int | None = None,
        stdout: int | None = None,
        stderr: int | None = None,
        limit: int = ...,
    ) -> AsyncProcessHandle:
        """按无 Shell 的 `argv` 方式异步拉起子进程并返回进程句柄。"""
        ...


async def _default_process_runner(
    program: str,
    *args: str,
    stdin: int | None = None,
    stdout: int | None = None,
    stderr: int | None = None,
    limit: int = 10 * 1024 * 1024,
) -> AsyncProcessHandle:
    """默认子进程启动器：直接调用 `asyncio.create_subprocess_exec` 并显式传递行缓冲上限。"""
    return await asyncio.create_subprocess_exec(
        program,
        *args,
        stdin=stdin,
        stdout=stdout,
        stderr=stderr,
        limit=limit,
    )


@dataclass(frozen=True)
class DockerSandboxConfig:
    """Docker 沙箱容器安全硬化、资源配额、输出上限与生命周期配置。

    Attributes:
        image: 容器基础镜像名称（默认 `python:3.12-slim`）。
        docker_bin: 宿主机 Docker CLI 可执行文件名或路径（默认 `"docker"`）。
        cpus: 容器 CPU 配额字符串（传给 `--cpus`，默认 `"1.0"`）。
        memory: 容器内存上限字符串（传给 `--memory`，默认 `"256m"`）。
        pids_limit: 容器进程数上限（传给 `--pids-limit`，防 fork bomb，默认 `64`）。
        tmpfs_spec: 可写临时目录挂载规格（传给 `--tmpfs`，默认禁用执行与 suid）。
        network: 容器网络模式（传给 `--network`，默认 `"none"` 完全断网）。
        ttl_sec: 容器受管标签过期时间窗口秒数（用于孤儿巡检清理，默认 `1800`）。
        default_timeout_sec: 默认命令执行超时秒数（默认 `30`）。
        max_output_bytes: 单次命令合并输出（stdout + stderr）字节上限（默认 `131_072` = 128 KiB）。
        max_file_bytes: 宿主机 `read_file` / `write_file` 单文件最大字节上限（默认 2 MiB）。
        stream_limit_bytes: `asyncio.create_subprocess_exec` 管道流缓冲区上限（默认 10 MiB）。
        execd_kill_grace_sec: 容器内 `execd.py` 从 `SIGTERM` 升级至 `SIGKILL` 的宽限秒数（默认 `1.0`）。
        host_cancel_grace_sec: 宿主机发出取消帧后等待 `execd.py` 回传终态帧的宽限秒数（默认 `3.0`）。
        docker_cmd_timeout_sec: `docker run` / `rm` / `ps` 等控制命令超时秒数（默认 `30.0`）。
        label_prefix: 容器受管标签命名空间前缀（默认 `"agent_runtime"`）。
        execd_host_path: 宿主机 `execd.py` 文件路径；为 `None` 时默认解析为同目录 `src/sandbox/execd.py`。
    """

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
    execd_host_path: Path | None = None
    memory_swap: str | None = None
    ulimit_fsize: int | None = 50 * 1024 * 1024
    ulimit_nofile: int | None = 256
    max_workspace_bytes: int | None = None
    max_workspace_files: int | None = None

    def __post_init__(self) -> None:
        """构造期 Fail-Fast 校验全部关键配置字段，非法参数立即抛出 `ValueError`。"""
        non_empty_fields = (
            ("image", self.image),
            ("docker_bin", self.docker_bin),
            ("cpus", self.cpus),
            ("memory", self.memory),
            ("tmpfs_spec", self.tmpfs_spec),
            ("network", self.network),
            ("label_prefix", self.label_prefix),
        )
        for field_name, val in non_empty_fields:
            if not isinstance(val, str) or not val.strip():
                raise ValueError(f"DockerSandboxConfig.{field_name} must be a non-empty string.")

        if isinstance(self.pids_limit, bool) or self.pids_limit <= 0:
            raise ValueError("DockerSandboxConfig.pids_limit must be > 0.")
        if isinstance(self.ttl_sec, bool) or self.ttl_sec <= 0:
            raise ValueError("DockerSandboxConfig.ttl_sec must be > 0.")
        if isinstance(self.default_timeout_sec, bool) or self.default_timeout_sec <= 0:
            raise ValueError("DockerSandboxConfig.default_timeout_sec must be > 0.")
        if isinstance(self.max_output_bytes, bool) or self.max_output_bytes < 0:
            raise ValueError("DockerSandboxConfig.max_output_bytes must be >= 0.")
        if isinstance(self.max_file_bytes, bool) or self.max_file_bytes <= 0:
            raise ValueError("DockerSandboxConfig.max_file_bytes must be > 0.")
        if isinstance(self.stream_limit_bytes, bool) or self.stream_limit_bytes <= 0:
            raise ValueError("DockerSandboxConfig.stream_limit_bytes must be > 0.")
        if (
            isinstance(self.execd_kill_grace_sec, bool)
            or not math.isfinite(self.execd_kill_grace_sec)
            or self.execd_kill_grace_sec < 0.0
        ):
            raise ValueError("DockerSandboxConfig.execd_kill_grace_sec must be a finite number >= 0.")
        if (
            isinstance(self.host_cancel_grace_sec, bool)
            or not math.isfinite(self.host_cancel_grace_sec)
            or self.host_cancel_grace_sec < 0.0
        ):
            raise ValueError("DockerSandboxConfig.host_cancel_grace_sec must be a finite number >= 0.")
        if (
            isinstance(self.docker_cmd_timeout_sec, bool)
            or not math.isfinite(self.docker_cmd_timeout_sec)
            or self.docker_cmd_timeout_sec <= 0.0
        ):
            raise ValueError("DockerSandboxConfig.docker_cmd_timeout_sec must be a finite number > 0.")
        if self.memory_swap is not None and (
            not isinstance(self.memory_swap, str) or not self.memory_swap.strip()
        ):
            raise ValueError("DockerSandboxConfig.memory_swap must be a non-empty string or None.")
        for opt_name, opt_val in (
            ("ulimit_fsize", self.ulimit_fsize),
            ("ulimit_nofile", self.ulimit_nofile),
            ("max_workspace_bytes", self.max_workspace_bytes),
            ("max_workspace_files", self.max_workspace_files),
        ):
            if opt_val is not None and (isinstance(opt_val, bool) or opt_val <= 0):
                raise ValueError(f"DockerSandboxConfig.{opt_name} must be > 0 or None.")

    def resolve_execd_host_path(self) -> Path:
        """解析宿主机 `execd.py` 绝对路径（默认指向同目录 `src/sandbox/execd.py`）。

        Returns:
            宿主机 `execd.py` 脚本的规范绝对路径。
        """
        if self.execd_host_path is not None:
            return Path(self.execd_host_path).resolve()
        return Path(__file__).resolve().with_name("execd.py")


def _is_no_such_container_error(stderr_text: str) -> bool:
    """判断 Docker CLI 错误文本是否表示目标容器已不存在或正在移除中。"""
    lowered = stderr_text.lower()
    return "no such container" in lowered or "is already in progress" in lowered


def _validate_container_cwd(cwd: str) -> str:
    """校验并规整容器内工作目录，确保严格位于 `/sandbox` 之下且不含 `..` 穿越。

    Args:
        cwd: 调用方指定的容器内工作目录路径。

    Returns:
        规整后的 POSIX 绝对路径（如 `"/sandbox/workspace"`）。

    Raises:
        SandboxPathError: 路径为空、含 NUL、非绝对路径、含 `..` 或逃逸出 `/sandbox` 时抛出。
    """
    if not isinstance(cwd, str) or not cwd.strip() or "\x00" in cwd:
        raise SandboxPathError(f"Invalid container cwd: {cwd!r}")
    normalized_raw = cwd.replace("\\", "/")
    if not normalized_raw.startswith("/"):
        raise SandboxPathError(
            f"Container cwd must be an absolute path under '{CONTAINER_SANDBOX_ROOT}': {cwd!r}"
        )
    raw_segments = normalized_raw.split("/")
    if any(seg == ".." for seg in raw_segments):
        raise SandboxPathError(f"Parent traversal ('..') is forbidden in container cwd: {cwd!r}")
    clean_segments = [seg for seg in raw_segments if seg not in ("", ".")]
    normalized = "/" + "/".join(clean_segments)
    if normalized != CONTAINER_SANDBOX_ROOT and not normalized.startswith(f"{CONTAINER_SANDBOX_ROOT}/"):
        raise SandboxPathError(
            f"Container cwd must be inside '{CONTAINER_SANDBOX_ROOT}', got {cwd!r}."
        )
    return normalized


async def _drain_stream(stream: Any, *, max_bytes: int = _DOCKER_STDERR_MAX_BYTES) -> bytes:
    """持续异步排空管道直至 EOF，并仅保留前 `max_bytes` 字节诊断内容（防 4 KiB 管道死锁与 OOM）。

    Args:
        stream: 异步输出流（`asyncio.StreamReader` 或具备 `read`/`readline` 的测试桩）。
        max_bytes: 内存中最多保留的字节上限，超出部分继续读取并丢弃。

    Returns:
        截取后的字节串。
    """
    if stream is None:
        return b""
    chunks: list[bytes] = []
    kept = 0
    read_fn = getattr(stream, "read", None)
    readline_fn = getattr(stream, "readline", None)
    try:
        while True:
            if callable(read_fn):
                data = await read_fn(4096)
            elif callable(readline_fn):
                data = await readline_fn()
            else:
                break
            if not data:
                break
            if isinstance(data, str):
                data = data.encode("utf-8", errors="replace")
            if kept < max_bytes:
                take = data[: max_bytes - kept]
                chunks.append(take)
                kept += len(take)
    except (OSError, RuntimeError):
        pass
    return b"".join(chunks)


async def _close_stdin(stdin: Any, *, wait: bool = True) -> None:
    """幂等安全关闭子进程 `stdin` 流，吞掉管道断开类 `OSError`。"""
    if stdin is None:
        return
    with contextlib.suppress(OSError, RuntimeError):
        if hasattr(stdin, "close"):
            stdin.close()
    if wait and hasattr(stdin, "wait_closed"):
        with contextlib.suppress(OSError, RuntimeError):
            await stdin.wait_closed()


async def _cancel_tasks(*tasks: asyncio.Task[Any] | None) -> None:
    """取消所有尚未完成的后台 `Task` 并等待其彻底退出（吞掉子任务异常以防泄露）。"""
    active = [task for task in tasks if task is not None and not task.done()]
    for task in active:
        task.cancel()
    if active:
        await asyncio.gather(*active, return_exceptions=True)


async def _kill_and_reap(proc: AsyncProcessHandle, *, wait_timeout: float = 2.0) -> None:
    """强制杀死尚未退出的子进程并限时回收，杜绝 Windows 僵尸句柄与 `ResourceWarning`。"""
    if proc.returncode is None:
        with contextlib.suppress(ProcessLookupError, OSError):
            proc.kill()
    with contextlib.suppress(TimeoutError, OSError):
        await asyncio.wait_for(proc.wait(), timeout=wait_timeout)


async def _run_docker_command(
    docker_bin: str,
    args: list[str],
    *,
    timeout_sec: float,
    stream_limit_bytes: int,
    process_runner: AsyncSubprocessRunner,
    max_stdout_bytes: int = _DOCKER_STDOUT_MAX_BYTES,
) -> tuple[int, str, str]:
    """执行短生命周期 Docker CLI 控制命令（`run`/`rm`/`ps`/`version`），同步排空双流并严守取消传播。

    Args:
        docker_bin: Docker 可执行文件名或路径。
        args: 传递给 Docker 的参数列表（不含程序名本身）。
        timeout_sec: 命令超时秒数。
        stream_limit_bytes: 子进程流缓冲上限。
        process_runner: 注入或默认的异步子进程启动器。
        max_stdout_bytes: 标准输出内存保留上限。

    Returns:
        `(returncode, stdout_text, stderr_text)` 三元组。

    Raises:
        SandboxError: 拉起进程失败或超时时抛出。
        asyncio.CancelledError: 外层任务取消时立即强杀子进程并原样传播。
    """
    try:
        proc = await process_runner(
            docker_bin,
            *args,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            limit=stream_limit_bytes,
        )
    except OSError as exc:
        raise SandboxError(f"Failed to invoke '{docker_bin} {' '.join(args[:2])}': {exc}") from exc

    # 拉起后立即并发排空 stdout 与 stderr，彻底规避 Windows 4 KiB 管道死锁
    stdout_task: asyncio.Task[bytes] = asyncio.create_task(
        _drain_stream(proc.stdout, max_bytes=max_stdout_bytes)
    )
    stderr_task: asyncio.Task[bytes] = asyncio.create_task(
        _drain_stream(proc.stderr, max_bytes=_DOCKER_STDERR_MAX_BYTES)
    )
    reaped = False

    try:
        stdout_bytes, stderr_bytes, returncode = await asyncio.wait_for(
            asyncio.gather(stdout_task, stderr_task, proc.wait()),
            timeout=timeout_sec,
        )
        reaped = True
        return (
            int(returncode),
            stdout_bytes.decode("utf-8", errors="replace"),
            stderr_bytes.decode("utf-8", errors="replace"),
        )
    except TimeoutError as exc:
        await _kill_and_reap(proc)
        reaped = True
        await _cancel_tasks(stdout_task, stderr_task)
        raise SandboxError(
            f"Docker command timed out after {timeout_sec}s: {docker_bin} {' '.join(args[:3])}"
        ) from exc
    except asyncio.CancelledError:
        if proc.returncode is None:
            with contextlib.suppress(ProcessLookupError, OSError):
                proc.kill()
        await _cancel_tasks(stdout_task, stderr_task)
        await _kill_and_reap(proc, wait_timeout=1.0)
        reaped = True
        raise
    finally:
        await _cancel_tasks(stdout_task, stderr_task)
        if not reaped:
            await _kill_and_reap(proc)


def _format_truncation_stderr(stderr_text: str, *, max_bytes: int) -> str:
    """在 `stderr` 末尾追加确定性截断标记（不污染 `stdout`）。"""
    notice = TRUNCATION_NOTICE_TEMPLATE.format(max_bytes=max_bytes)
    if stderr_text and not stderr_text.endswith("\n"):
        return f"{stderr_text}\n{notice}"
    return f"{stderr_text}{notice}"


class DockerSandbox:
    """宿主机异步 Docker 沙箱控制面，严格实现 `src.core.protocols.Sandbox` Protocol。

    支持临时计算容器（ephemeral compute）与宿主机三分区持久化目录（persistent host mounts）解耦：
    容器崩溃或主动 `destroy()` 后宿主机三分区完整保留，可随时通过 `read_file("outputs/...")` 收集交付物，
    或调用 `recreate()` 在原目录上无缝拉起全新容器续跑。
    """

    def __init__(
        self,
        config: DockerSandboxConfig | None = None,
        *,
        process_runner: AsyncSubprocessRunner | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """初始化异步 Docker 沙箱控制面（延迟至 `start()` 时创建目录并启动容器）。

        Args:
            config: 可选沙箱安全与配额配置；为 `None` 时使用默认硬化配置。
            process_runner: 可选异步子进程启动器（离线测试与无 Docker 演示可注入自定义桩）。
            clock: 返回 Unix 秒级时间戳的时钟函数（便于确定性测试 TTL `expires_at`）。
        """
        self._config: DockerSandboxConfig = config or DockerSandboxConfig()
        self._process_runner: AsyncSubprocessRunner = process_runner or _default_process_runner
        self._clock: Callable[[], float] = clock
        # 运行期状态：destroy() 仅清空 _container_id，保留 _dirs/_run_id/_workspace_root 以便卷续跑
        self._run_id: str | None = None
        self._workspace_root: Path | None = None
        self._dirs: RunSandboxDirs | None = None
        self._container_id: str | None = None

    @property
    def config(self) -> DockerSandboxConfig:
        """只读访问当前生效的 `DockerSandboxConfig` 配置对象。"""
        return self._config

    @property
    def run_id(self) -> str | None:
        """当前绑定的 `run_id`（未调用 `start()` 前为 `None`）。"""
        return self._run_id

    @property
    def container_id(self) -> str | None:
        """当前活跃容器 ID（未启动或已 `destroy()` 后为 `None`）。"""
        return self._container_id

    @property
    def dirs(self) -> RunSandboxDirs | None:
        """当前 `run_id` 对应的宿主机三分区目录集合（未启动前为 `None`）。"""
        return self._dirs

    @property
    def workspace_root(self) -> Path | None:
        """宿主机沙箱总工作区根路径（未启动前为 `None`）。"""
        return self._workspace_root

    @property
    def run_root(self) -> Path | None:
        """当前 `run_id` 的宿主机根目录路径（`<workspace_root>/<run_id>`）。"""
        return self._dirs.run_root if self._dirs is not None else None

    @property
    def is_running(self) -> bool:
        """当前是否持有活跃容器 ID。"""
        return self._container_id is not None

    async def __aenter__(self) -> DockerSandbox:
        """进入异步上下文管理器，返回自身以便退出时自动 `destroy()`。"""
        return self

    async def __aexit__(self, *_: object) -> None:
        """退出异步上下文时幂等清理容器（不吞业务异常，保留宿主机持久化三分区目录）。"""
        await self.destroy()

    def _build_docker_run_args(self, dirs: RunSandboxDirs, execd_host_path: Path) -> list[str]:
        """组装纵深硬化 `docker run` 参数列表（无 Shell 拼接）。

        Args:
            dirs: 已创建校验的宿主机三分区目录集合。
            execd_host_path: 宿主机 `execd.py` 脚本绝对路径。

        Returns:
            不含程序名的 `docker` 参数列表。
        """
        cfg = self._config
        prefix = cfg.label_prefix
        expires_at = int(self._clock()) + cfg.ttl_sec
        args = [
            "run",
            "-d",
            "--rm",
            "--label",
            f"{prefix}.managed=true",
            "--label",
            f"{prefix}.run_id={dirs.run_id}",
            "--label",
            f"{prefix}.expires_at={expires_at}",
            "--network",
            cfg.network,
            "--read-only",
            "--tmpfs",
            cfg.tmpfs_spec,
            "--cpus",
            cfg.cpus,
            "--memory",
            cfg.memory,
            "--memory-swap",
            cfg.memory_swap if cfg.memory_swap is not None else cfg.memory,
            "--pids-limit",
            str(cfg.pids_limit),
        ]
        if cfg.ulimit_fsize is not None:
            args.extend(["--ulimit", f"fsize={cfg.ulimit_fsize}:{cfg.ulimit_fsize}"])
        if cfg.ulimit_nofile is not None:
            args.extend(["--ulimit", f"nofile={cfg.ulimit_nofile}:{cfg.ulimit_nofile}"])
        args.extend(
            [
                "--cap-drop",
                "ALL",
                "--security-opt",
                "no-new-privileges",
                "-v",
                f"{execd_host_path}:{CONTAINER_EXECD_PATH}:ro",
                "-v",
                f"{dirs.uploads_dir}:{CONTAINER_SANDBOX_ROOT}/uploads:ro",
                "-v",
                f"{dirs.workspace_dir}:{CONTAINER_SANDBOX_ROOT}/workspace:rw",
                "-v",
                f"{dirs.outputs_dir}:{CONTAINER_SANDBOX_ROOT}/outputs:rw",
                "-w",
                f"{CONTAINER_SANDBOX_ROOT}/workspace",
                cfg.image,
                "sleep",
                "infinity",
            ]
        )
        return args

    def _check_workspace_quota_sync(
        self,
        dirs: RunSandboxDirs,
        *,
        extra_bytes: int = 0,
        extra_files: int = 0,
    ) -> None:
        """巡检宿主机可写分区（`workspace/` 与 `outputs/`）的总字节数与文件数配额（跳过符号链接）。"""
        max_bytes = self._config.max_workspace_bytes
        max_files = self._config.max_workspace_files
        if max_bytes is None and max_files is None:
            return
        total_bytes = max(0, extra_bytes)
        total_files = max(0, extra_files)
        for zone_dir in (dirs.workspace_dir, dirs.outputs_dir):
            if not zone_dir.exists() or is_forbidden_link(zone_dir):
                continue
            for root, dirnames, filenames in os.walk(zone_dir, followlinks=False):
                root_path = Path(root)
                dirnames[:] = [d for d in dirnames if not is_forbidden_link(root_path / d)]
                for fname in filenames:
                    fpath = root_path / fname
                    if is_forbidden_link(fpath):
                        continue
                    try:
                        st = os.lstat(fpath)
                    except OSError:
                        continue
                    if not stat.S_ISREG(st.st_mode):
                        continue
                    total_bytes += st.st_size
                    total_files += 1
                    if max_bytes is not None and total_bytes > max_bytes:
                        raise SandboxError(
                            f"Sandbox workspace quota exceeded: {total_bytes} bytes > max_workspace_bytes ({max_bytes})."
                        )
                    if max_files is not None and total_files > max_files:
                        raise SandboxError(
                            f"Sandbox workspace file count exceeded: {total_files} files > max_workspace_files ({max_files})."
                        )
        if max_bytes is not None and total_bytes > max_bytes:
            raise SandboxError(
                f"Sandbox workspace quota exceeded: {total_bytes} bytes > max_workspace_bytes ({max_bytes})."
            )
        if max_files is not None and total_files > max_files:
            raise SandboxError(
                f"Sandbox workspace file count exceeded: {total_files} files > max_workspace_files ({max_files})."
            )

    async def _launch_container(self, dirs: RunSandboxDirs) -> str:
        """校验 `execd.py` 存在并以硬化参数启动容器，返回新容器 ID。"""
        execd_host_path = self._config.resolve_execd_host_path()
        if not execd_host_path.is_file():
            raise SandboxError(f"Sandbox execd script does not exist: '{execd_host_path}'.")

        run_args = self._build_docker_run_args(dirs, execd_host_path)
        returncode, stdout_text, stderr_text = await _run_docker_command(
            self._config.docker_bin,
            run_args,
            timeout_sec=self._config.docker_cmd_timeout_sec,
            stream_limit_bytes=self._config.stream_limit_bytes,
            process_runner=self._process_runner,
        )
        if returncode != 0:
            raise SandboxError(
                f"Failed to start Docker sandbox container (exit={returncode}): {stderr_text.strip()}"
            )

        lines = [line.strip() for line in stdout_text.splitlines() if line.strip()]
        if not lines:
            raise SandboxError("Docker run succeeded but returned an empty container ID.")
        return lines[-1]

    async def start(self, run_id: str, workspace_root: str) -> str:
        """创建三分区宿主机目录并启动硬化只读容器，返回 `container_id`。

        Args:
            run_id: 运行唯一标识（将经 `validate_run_id` 校验）。
            workspace_root: 宿主机沙箱工作区根路径。

        Returns:
            Docker 返回的容器 ID 字符串。

        Raises:
            SandboxError: 容器已处于运行态，或 `docker run` 执行失败时抛出。
            SandboxPathError: `run_id` / `workspace_root` 非法或命中符号链接时抛出。
        """
        if self.is_running:
            raise SandboxError(
                f"DockerSandbox is already running (container_id={self._container_id}); "
                "call destroy() or recreate() first."
            )

        dirs = ensure_run_dirs(workspace_root, run_id)
        cid = await self._launch_container(dirs)

        self._run_id = dirs.run_id
        self._workspace_root = Path(workspace_root).resolve()
        self._dirs = dirs
        self._container_id = cid
        return cid

    async def exec_cmd(
        self,
        cmd: str,
        *,
        timeout_sec: int | float = 30,
        cancel_event: asyncio.Event | None = None,
        cwd: str = "/sandbox/workspace",
        max_output_bytes: int | None = None,
    ) -> ExecResult:
        """通过 `docker exec -i <cid> python3 /sandbox/_execd.py` 托管执行命令。

        支持超时强杀、合并输出字节上限截断、`cancel_event` 主动取消与 `asyncio.CancelledError`
        传播清理；执行期间事件循环全程零阻塞。

        Args:
            cmd: 待在容器内执行的 Shell 命令字符串（不能为空）。
            timeout_sec: 单次命令超时秒数（必须 `> 0`，兼容 `Sandbox` Protocol 的 `int` 约束）。
            cancel_event: 可选协作式取消信号；触发后立即发 `{"action":"cancel"}` 并关 `stdin`。
            cwd: 容器内工作目录，必须位于 `/sandbox` 之下且不含 `..`（默认 `"/sandbox/workspace"`）。
            max_output_bytes: 可选覆盖合并输出字节上限；为 `None` 时沿用配置 `max_output_bytes`。

        Returns:
            包含 `exit_code`、`stdout`、`stderr`、`timed_out`、`cancelled`、`duration_ms` 的 `ExecResult`。

        Raises:
            SandboxError: 容器未运行、拉起 `docker exec` 失败或容器异常退出未发送终态帧时抛出。
            SandboxPathError: `cwd` 越界或非法时抛出。
            ValueError: `cmd`、`timeout_sec` 或 `max_output_bytes` 参数不合法时抛出。
            asyncio.CancelledError: 协程被外部取消时尽力终止容器内进程树并原样重新抛出。
        """
        if self._container_id is None:
            raise SandboxError("DockerSandbox is not running; call start() before exec_cmd().")

        if not isinstance(cmd, str) or not cmd.strip():
            raise ValueError("cmd must be a non-empty string.")
        if isinstance(timeout_sec, bool) or not math.isfinite(float(timeout_sec)) or float(timeout_sec) <= 0.0:
            raise ValueError(f"timeout_sec must be a finite number > 0, got {timeout_sec!r}.")

        cfg = self._config
        effective_max_bytes = cfg.max_output_bytes if max_output_bytes is None else max_output_bytes
        if isinstance(effective_max_bytes, bool) or not isinstance(effective_max_bytes, int) or effective_max_bytes < 0:
            raise ValueError(f"max_output_bytes must be an integer >= 0, got {effective_max_bytes!r}.")

        validated_cwd = _validate_container_cwd(cwd)

        # 前置已取消快路径：零子进程开销直接返回取消终态
        if cancel_event is not None and cancel_event.is_set():
            if self._dirs is not None and (
                self._config.max_workspace_bytes is not None
                or self._config.max_workspace_files is not None
            ):
                await asyncio.to_thread(self._check_workspace_quota_sync, self._dirs)

            return ExecResult(
                exit_code=130,
                stdout="",
                stderr="",
                timed_out=False,
                cancelled=True,
                duration_ms=0.0,
            )

        cid = self._container_id
        started_at = time.perf_counter()

        try:
            proc = await self._process_runner(
                cfg.docker_bin,
                "exec",
                "-i",
                cid,
                "python3",
                CONTAINER_EXECD_PATH,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                limit=cfg.stream_limit_bytes,
            )
        except OSError as exc:
            raise SandboxError(f"Failed to start docker exec process: {exc}") from exc

        if proc.stdin is None or proc.stdout is None:
            await _kill_and_reap(proc)
            raise SandboxError("docker exec subprocess missing required stdin/stdout pipes.")

        # 立即启动后台 stderr 排空任务，防止 Docker CLI 诊断信息填满 Windows 4 KiB 管道导致死锁
        stderr_task: asyncio.Task[bytes] = asyncio.create_task(
            _drain_stream(proc.stderr, max_bytes=_DOCKER_STDERR_MAX_BYTES)
        )

        # 流式累加器与宿主机侧二次字节预算兜底状态（防受损容器发送超限帧撑爆宿主机内存）
        stdout_parts: list[str] = []
        stderr_parts: list[str] = []
        host_bytes = 0
        host_truncated = False
        exit_frame: dict[str, Any] | None = None

        async def _read_execd_frames() -> None:
            nonlocal host_bytes, host_truncated, exit_frame
            while True:
                try:
                    raw_line = await proc.stdout.readline()
                except ValueError as exc:
                    raise SandboxError(
                        f"Sandbox execd frame exceeded stream_limit_bytes ({cfg.stream_limit_bytes}): {exc}"
                    ) from exc
                if not raw_line:
                    break
                if isinstance(raw_line, str):
                    line_str = raw_line.strip()
                else:
                    line_str = raw_line.decode("utf-8", errors="replace").strip()
                if not line_str:
                    continue
                try:
                    frame = json.loads(line_str)
                except json.JSONDecodeError:
                    continue
                if not isinstance(frame, dict):
                    continue
                if frame.get("type") == "exit":
                    exit_frame = frame
                    break

                stream_name = frame.get("stream")
                data = frame.get("data")
                if stream_name in ("stdout", "stderr") and isinstance(data, str) and data:
                    data_bytes = data.encode("utf-8", errors="replace")
                    remaining = effective_max_bytes - host_bytes
                    if remaining <= 0:
                        host_truncated = True
                        continue
                    if len(data_bytes) > remaining:
                        clipped = data_bytes[:remaining].decode("utf-8", errors="ignore")
                        host_bytes += remaining
                        host_truncated = True
                        if clipped:
                            if stream_name == "stdout":
                                stdout_parts.append(clipped)
                            else:
                                stderr_parts.append(clipped)
                    else:
                        host_bytes += len(data_bytes)
                        if stream_name == "stdout":
                            stdout_parts.append(data)
                        else:
                            stderr_parts.append(data)

        async def _send_cancel_and_close_stdin() -> None:
            if proc.stdin is not None:
                with contextlib.suppress(OSError, RuntimeError):
                    proc.stdin.write(b'{"action":"cancel"}\n')
                    if hasattr(proc.stdin, "drain"):
                        await proc.stdin.drain()
            await _close_stdin(proc.stdin, wait=True)

        reader_task: asyncio.Task[None] | None = None
        cancel_task: asyncio.Task[bool] | None = None
        reaped = False

        try:
            # 1. 发送单行启动 JSON 帧后保持 stdin 打开，直至收到终态帧或触发取消
            launch_payload = (
                json.dumps(
                    {
                        "cmd": cmd,
                        "cwd": validated_cwd,
                        "timeout_sec": float(timeout_sec),
                        "max_output_bytes": effective_max_bytes,
                        "kill_grace_sec": cfg.execd_kill_grace_sec,
                    },
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
                + "\n"
            ).encode("utf-8")
            with contextlib.suppress(OSError, RuntimeError):
                proc.stdin.write(launch_payload)
                if hasattr(proc.stdin, "drain"):
                    await proc.stdin.drain()

            # 2. 启动 JSON-Lines 读取协程并与可选 cancel_event 并发竞态等待
            reader_task = asyncio.create_task(_read_execd_frames())
            wait_targets: set[asyncio.Task[Any]] = {reader_task}
            if cancel_event is not None:
                cancel_task = asyncio.create_task(cancel_event.wait())
                wait_targets.add(cancel_task)

            host_deadline_sec = float(timeout_sec) + cfg.execd_kill_grace_sec + cfg.host_cancel_grace_sec
            cancel_grace_sec = cfg.execd_kill_grace_sec + cfg.host_cancel_grace_sec

            done, _ = await asyncio.wait(
                wait_targets,
                timeout=host_deadline_sec,
                return_when=asyncio.FIRST_COMPLETED,
            )

            # 分支 A：主动收到 cancel_event 信号（优先于超时）
            if cancel_task is not None and cancel_task in done and reader_task not in done:
                await _send_cancel_and_close_stdin()
                try:
                    await asyncio.wait_for(reader_task, timeout=cancel_grace_sec)
                except TimeoutError:
                    await _kill_and_reap(proc)
                    reaped = True

                if not reaped:
                    try:
                        await asyncio.wait_for(proc.wait(), timeout=min(2.0, max(0.5, cfg.host_cancel_grace_sec)))
                        reaped = True
                    except TimeoutError:
                        await _kill_and_reap(proc)
                        reaped = True

                elapsed_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
                is_truncated = host_truncated or bool(exit_frame and exit_frame.get("truncated"))
                stdout_text = "".join(stdout_parts)
                stderr_text = "".join(stderr_parts)
                if is_truncated:
                    stderr_text = _format_truncation_stderr(stderr_text, max_bytes=effective_max_bytes)

                final_exit_code = (
                    int(exit_frame.get("exit_code", 130))
                    if exit_frame is not None and bool(exit_frame.get("cancelled"))
                    else 130
                )
                duration_ms = (
                    float(exit_frame["duration_ms"])
                    if exit_frame is not None and isinstance(exit_frame.get("duration_ms"), (int, float))
                    else elapsed_ms
                )
                if self._dirs is not None and (
                    self._config.max_workspace_bytes is not None
                    or self._config.max_workspace_files is not None
                ):
                    await asyncio.to_thread(self._check_workspace_quota_sync, self._dirs)

                return ExecResult(
                    exit_code=final_exit_code,
                    stdout=stdout_text,
                    stderr=stderr_text,
                    timed_out=False,
                    cancelled=True,
                    duration_ms=duration_ms,
                )

            # 分支 B：宿主机兜底超时（execd.py 未按时返回终态帧）
            if reader_task not in done:
                await _send_cancel_and_close_stdin()
                try:
                    await asyncio.wait_for(reader_task, timeout=min(1.0, cfg.host_cancel_grace_sec))
                except TimeoutError:
                    await _kill_and_reap(proc)
                    reaped = True

                if not reaped:
                    await _kill_and_reap(proc)
                    reaped = True

                elapsed_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
                is_truncated = host_truncated or bool(exit_frame and exit_frame.get("truncated"))
                stdout_text = "".join(stdout_parts)
                stderr_text = "".join(stderr_parts)
                if is_truncated:
                    stderr_text = _format_truncation_stderr(stderr_text, max_bytes=effective_max_bytes)

                if self._dirs is not None and (
                    self._config.max_workspace_bytes is not None
                    or self._config.max_workspace_files is not None
                ):
                    await asyncio.to_thread(self._check_workspace_quota_sync, self._dirs)

                return ExecResult(
                    exit_code=124,
                    stdout=stdout_text,
                    stderr=stderr_text,
                    timed_out=True,
                    cancelled=False,
                    duration_ms=elapsed_ms,
                )

            # 分支 C：reader_task 正常结束（可能收到 exit 帧，或因容器崩溃读到 EOF）
            reader_task.result()
            await _close_stdin(proc.stdin, wait=True)
            try:
                await asyncio.wait_for(proc.wait(), timeout=min(2.0, max(0.5, cfg.host_cancel_grace_sec)))
                reaped = True
            except TimeoutError:
                await _kill_and_reap(proc)
                reaped = True

            docker_stderr_bytes = b""
            with contextlib.suppress(TimeoutError, OSError):
                docker_stderr_bytes = await asyncio.wait_for(stderr_task, timeout=1.0)
            docker_stderr = docker_stderr_bytes.decode("utf-8", errors="replace").strip()

            if exit_frame is None:
                # 容器被强杀、OOMKilled 或 Docker Daemon 故障：未收到 execd.py 终态帧，必须抛 SandboxError
                raise SandboxError(
                    f"Sandbox exec ended without exit frame (docker_exit={proc.returncode}): "
                    f"{docker_stderr or 'container terminated unexpectedly'}"
                )

            elapsed_ms = round((time.perf_counter() - started_at) * 1000.0, 3)
            is_truncated = host_truncated or bool(exit_frame.get("truncated"))
            stdout_text = "".join(stdout_parts)
            stderr_text = "".join(stderr_parts)
            if is_truncated:
                stderr_text = _format_truncation_stderr(stderr_text, max_bytes=effective_max_bytes)

            raw_exit_code = exit_frame.get("exit_code", 1)
            exit_code = int(raw_exit_code) if isinstance(raw_exit_code, int) and not isinstance(raw_exit_code, bool) else 1
            raw_duration = exit_frame.get("duration_ms")
            duration_ms = (
                float(raw_duration)
                if isinstance(raw_duration, (int, float)) and not isinstance(raw_duration, bool)
                else elapsed_ms
            )
            if self._dirs is not None and (
                self._config.max_workspace_bytes is not None
                or self._config.max_workspace_files is not None
            ):
                await asyncio.to_thread(self._check_workspace_quota_sync, self._dirs)

            return ExecResult(
                exit_code=exit_code,
                stdout=stdout_text,
                stderr=stderr_text,
                timed_out=bool(exit_frame.get("timed_out", False)),
                cancelled=bool(exit_frame.get("cancelled", False)),
                duration_ms=duration_ms,
            )

        except asyncio.CancelledError:
            # 外部 Task.cancel() / Runner tool_timeout_sec：尽力刷出取消帧并关闭 stdin 触发容器内整树 killpg
            if proc.stdin is not None:
                with contextlib.suppress(OSError, RuntimeError, TimeoutError):
                    proc.stdin.write(b'{"action":"cancel"}\n')
                    await asyncio.wait_for(proc.stdin.drain(), timeout=0.2)
                with contextlib.suppress(OSError, RuntimeError):
                    proc.stdin.close()
            if proc.returncode is None:
                # 留足 execd 完成 SIGTERM -> grace -> SIGKILL 进程树清理的窗口，再强杀兜底
                cancel_wait_sec = min(
                    self._config.host_cancel_grace_sec,
                    max(0.5, self._config.execd_kill_grace_sec + 1.0),
                )
                with contextlib.suppress(TimeoutError, OSError):
                    await asyncio.wait_for(proc.wait(), timeout=cancel_wait_sec)
                if proc.returncode is None:
                    with contextlib.suppress(ProcessLookupError, OSError):
                        proc.kill()
                else:
                    reaped = True
            raise
        finally:
            await _close_stdin(proc.stdin, wait=False)
            await _cancel_tasks(cancel_task, reader_task, stderr_task)
            if not reaped:
                await _kill_and_reap(proc)

    async def read_file(self, rel_path: str) -> str:
        """在宿主机经 `path_guard` 校验后异步读取三分区内 UTF-8 文本文件（受 `max_file_bytes` 限制）。

        即使容器已调用 `destroy()`，只要曾经 `start()` 过仍可读取宿主机持久化的三分区产物。

        Args:
            rel_path: 沙箱三分区相对路径（如 `uploads/data.csv`、`outputs/summary.txt`）。

        Returns:
            UTF-8 解码后的文件文本内容。

        Raises:
            SandboxError: 沙箱尚未初始化、文件超出 `max_file_bytes` 或读取失败时抛出。
            SandboxPathError: 路径越界、命中符号链接/重解析点、文件不存在或为目录时抛出。
        """
        if self._dirs is None:
            raise SandboxError("DockerSandbox has not been started; call start() before read_file().")

        dirs = self._dirs
        max_file_bytes = self._config.max_file_bytes

        def _read_sync() -> str:
            target = resolve_sandbox_path(dirs.run_root, rel_path, allow_write=False)
            if is_forbidden_link(target):
                raise SandboxPathError(f"Refusing to read symlink or reparse point: {rel_path!r}")
            if not target.exists():
                raise SandboxPathError(f"Sandbox file does not exist: {rel_path!r}")
            if target.is_dir():
                raise SandboxPathError(f"Cannot read directory as file: {rel_path!r}")
            try:
                st = os.lstat(target)
            except OSError as exc:
                raise SandboxPathError(f"Failed to inspect sandbox file {rel_path!r}: {exc}") from exc
            if stat.S_ISLNK(st.st_mode):
                raise SandboxPathError(f"Refusing to read symlink: {rel_path!r}")
            if st.st_size > max_file_bytes:
                raise SandboxError(
                    f"Sandbox file {rel_path!r} size ({st.st_size} bytes) exceeds max_file_bytes ({max_file_bytes})."
                )

            try:
                if sys.platform != "win32":
                    # POSIX 使用 O_NOFOLLOW 降低打开瞬间的符号链接 TOCTOU 竞争窗口
                    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
                    fd = os.open(target, flags)
                    with os.fdopen(fd, "rb") as fh:
                        raw = fh.read(max_file_bytes + 1)
                else:
                    if is_forbidden_link(target):
                        raise SandboxPathError(f"Refusing to read symlink or reparse point: {rel_path!r}")
                    with target.open("rb") as fh:
                        raw = fh.read(max_file_bytes + 1)
            except SandboxPathError:
                raise
            except OSError as exc:
                if exc.errno == getattr(errno, "ELOOP", -1):
                    raise SandboxPathError(f"Refusing to follow symlink at {rel_path!r}: {exc}") from exc
                raise SandboxError(f"Failed to read sandbox file {rel_path!r}: {exc}") from exc

            if len(raw) > max_file_bytes:
                raise SandboxError(
                    f"Sandbox file {rel_path!r} exceeds max_file_bytes ({max_file_bytes})."
                )
            return raw.decode("utf-8", errors="replace")

        return await asyncio.to_thread(_read_sync)

    async def write_file(self, rel_path: str, content: str) -> None:
        """在宿主机经 `path_guard` 校验后向 `workspace/` 或 `outputs/` 异步写入 UTF-8 文本。

        严禁写入 `uploads/` 只读分区；逐级创建父目录时对每一级均执行反符号链接检测。

        Args:
            rel_path: 沙箱相对路径（仅允许 `workspace/...` 或 `outputs/...`）。
            content: 待写入的 UTF-8 文本内容（字节数不得超过 `max_file_bytes`）。

        Raises:
            SandboxError: 沙箱尚未初始化、内容超过 `max_file_bytes` 或写入失败时抛出。
            SandboxPathError: 写入 `uploads/`、路径越界、命中符号链接/重解析点或目标为目录时抛出。
        """
        if self._dirs is None:
            raise SandboxError("DockerSandbox has not been started; call start() before write_file().")

        raw_bytes = content.encode("utf-8")
        max_file_bytes = self._config.max_file_bytes
        if len(raw_bytes) > max_file_bytes:
            raise SandboxError(
                f"Content size ({len(raw_bytes)} bytes) exceeds max_file_bytes ({max_file_bytes})."
            )

        dirs = self._dirs

        def _write_sync() -> None:
            target = resolve_sandbox_path(dirs.run_root, rel_path, allow_write=True)
            base_root = dirs.run_root.resolve()
            rel_from_run = target.relative_to(base_root)
            if len(rel_from_run.parts) < 2:
                raise SandboxPathError(f"Cannot write directly to sandbox zone directory: {rel_path!r}")

            zone_name = rel_from_run.parts[0]
            zone_root = base_root / zone_name
            if is_forbidden_link(zone_root):
                raise SandboxPathError(f"Sandbox zone directory is a forbidden link: '{zone_root}'.")

            # 从所属分区根起逐级检查并创建缺失父目录，防止任意中间目录被替换为符号链接
            cur = zone_root
            for parent_part in rel_from_run.parts[1:-1]:
                cur = cur / parent_part
                if is_forbidden_link(cur):
                    raise SandboxPathError(
                        f"Symlink or reparse point is forbidden at component '{parent_part}' in '{rel_path}'."
                    )
                if cur.exists() and not cur.is_dir():
                    raise SandboxPathError(
                        f"Parent path component '{parent_part}' is not a directory in '{rel_path}'."
                    )
                try:
                    cur.mkdir(exist_ok=True)
                except OSError as exc:
                    raise SandboxError(f"Failed to create parent directory '{cur}': {exc}") from exc
                if is_forbidden_link(cur):
                    raise SandboxPathError(
                        f"Symlink or reparse point detected at '{parent_part}' in '{rel_path}'."
                    )

            if is_forbidden_link(target):
                raise SandboxPathError(f"Refusing to write to symlink or reparse point: {rel_path!r}")
            if target.exists() and target.is_dir():
                raise SandboxPathError(f"Cannot overwrite directory with file: {rel_path!r}")

            if (
                self._config.max_workspace_bytes is not None
                or self._config.max_workspace_files is not None
            ):
                existing_size = 0
                is_new_file = True
                if target.exists():
                    try:
                        st = os.lstat(target)
                        if stat.S_ISREG(st.st_mode):
                            existing_size = st.st_size
                            is_new_file = False
                    except OSError:
                        pass
                self._check_workspace_quota_sync(
                    dirs,
                    extra_bytes=max(0, len(raw_bytes) - existing_size),
                    extra_files=1 if is_new_file else 0,
                )

            try:
                if sys.platform != "win32":
                    flags = os.O_WRONLY | os.O_CREAT | os.O_TRUNC | getattr(os, "O_NOFOLLOW", 0)
                    fd = os.open(target, flags, 0o644)
                    with os.fdopen(fd, "wb") as fh:
                        fh.write(raw_bytes)
                else:
                    if is_forbidden_link(target):
                        raise SandboxPathError(f"Refusing to write to symlink or reparse point: {rel_path!r}")
                    with target.open("wb") as fh:
                        fh.write(raw_bytes)
            except SandboxPathError:
                raise
            except OSError as exc:
                if exc.errno == getattr(errno, "ELOOP", -1):
                    raise SandboxPathError(f"Refusing to follow symlink at {rel_path!r}: {exc}") from exc
                raise SandboxError(f"Failed to write sandbox file {rel_path!r}: {exc}") from exc

        await asyncio.to_thread(_write_sync)

    async def destroy(self) -> None:
        """幂等强删当前活跃容器（`docker rm -f`），保留宿主机三分区持久化目录。

        Raises:
            SandboxError: `docker rm -f` 遭遇除“容器不存在”外的错误时抛出。
        """
        cid = self._container_id
        self._container_id = None
        if cid is None:
            return

        returncode, _stdout_text, stderr_text = await _run_docker_command(
            self._config.docker_bin,
            ["rm", "-f", cid],
            timeout_sec=self._config.docker_cmd_timeout_sec,
            stream_limit_bytes=self._config.stream_limit_bytes,
            process_runner=self._process_runner,
        )
        if returncode != 0 and not _is_no_such_container_error(stderr_text):
            raise SandboxError(
                f"Failed to remove Docker sandbox container '{cid}' (exit={returncode}): {stderr_text.strip()}"
            )

    async def recreate(self) -> str:
        """崩溃重建卷续跑：强删旧容器后挂载原宿主机三分区启动全新容器，返回新 `container_id`。

        Returns:
            全新容器的 `container_id`。

        Raises:
            SandboxError: 尚未调用 `start()` 或容器重建失败时抛出。
        """
        if self._dirs is None or self._run_id is None or self._workspace_root is None:
            raise SandboxError("Cannot recreate DockerSandbox before start() has been called.")

        await self.destroy()
        dirs = ensure_run_dirs(self._workspace_root, self._run_id)
        new_cid = await self._launch_container(dirs)
        self._dirs = dirs
        self._container_id = new_cid
        return new_cid

    @classmethod
    async def cleanup_expired_containers(
        cls,
        *,
        config: DockerSandboxConfig | None = None,
        now: float | None = None,
        process_runner: AsyncSubprocessRunner | None = None,
    ) -> list[str]:
        """巡检所有带 `<label_prefix>.managed=true` 的容器，强删 `expires_at <= now` 的过期孤儿容器。

        Args:
            config: 可选配置对象（决定 `docker_bin`、`label_prefix` 与超时参数）。
            now: 可选当前 Unix 时间戳（默认 `time.time()`，测试可注入固定值）。
            process_runner: 可选异步子进程启动器（便于离线测试）。

        Returns:
            本次巡检实际成功删除的容器 ID 列表。

        Raises:
            SandboxError: `docker ps` 失败，或单条 `docker rm -f` 遇非“容器不存在”错误时抛出。
        """
        return await cleanup_expired_containers(
            config=config,
            now=now,
            process_runner=process_runner,
        )


async def cleanup_expired_containers(
    *,
    config: DockerSandboxConfig | None = None,
    now: float | None = None,
    process_runner: AsyncSubprocessRunner | None = None,
) -> list[str]:
    """模块级 TTL 孤儿巡检回收入口（仅强删带受管标签且 `expires_at <= now` 的容器）。

    缺少或非法 `expires_at` 标签以及尚未过期的容器严格跳过不误删。

    Args:
        config: 可选配置对象（默认 `DockerSandboxConfig()`）。
        now: 可选 Unix 秒级时间戳（默认 `time.time()`）。
        process_runner: 可选异步子进程启动器。

    Returns:
        已删除的容器 ID 列表。

    Raises:
        SandboxError: `docker ps` 或 `docker rm -f` 返回异常时抛出。
    """
    cfg = config or DockerSandboxConfig()
    current_ts = time.time() if now is None else float(now)
    runner = process_runner or _default_process_runner
    prefix = cfg.label_prefix

    ps_args = [
        "ps",
        "-a",
        "--filter",
        f"label={prefix}.managed=true",
        "--format",
        f'{{{{.ID}}}}\t{{{{.Label "{prefix}.expires_at"}}}}',
    ]
    returncode, stdout_text, stderr_text = await _run_docker_command(
        cfg.docker_bin,
        ps_args,
        timeout_sec=cfg.docker_cmd_timeout_sec,
        stream_limit_bytes=cfg.stream_limit_bytes,
        process_runner=runner,
    )
    if returncode != 0:
        raise SandboxError(
            f"Failed to list managed Docker containers (exit={returncode}): {stderr_text.strip()}"
        )

    removed: list[str] = []
    for raw_line in stdout_text.splitlines():
        if not raw_line.strip():
            continue
        parts = raw_line.split("\t", 1)
        if len(parts) != 2:
            continue
        cid = parts[0].strip()
        expires_raw = parts[1].strip()
        if not cid or not expires_raw:
            continue
        try:
            expires_ts = float(expires_raw)
        except ValueError:
            continue
        if not math.isfinite(expires_ts) or expires_ts > current_ts:
            continue

        rm_rc, _rm_out, rm_err = await _run_docker_command(
            cfg.docker_bin,
            ["rm", "-f", cid],
            timeout_sec=cfg.docker_cmd_timeout_sec,
            stream_limit_bytes=cfg.stream_limit_bytes,
            process_runner=runner,
        )
        if rm_rc == 0:
            removed.append(cid)
        elif _is_no_such_container_error(rm_err):
            # 并发已被其他巡检或 --rm 自动清理，静默跳过
            continue
        else:
            raise SandboxError(
                f"Failed to remove expired container '{cid}' (exit={rm_rc}): {rm_err.strip()}"
            )

    return removed


async def check_docker_available(
    docker_bin: str = "docker",
    *,
    timeout_sec: float = 5.0,
    process_runner: AsyncSubprocessRunner | None = None,
) -> bool:
    """检测本机 Docker Daemon 是否处于可连接运行态（执行 `docker version --format {{.Server.Version}}`）。

    Args:
        docker_bin: Docker CLI 可执行文件名或路径（默认 `"docker"`）。
        timeout_sec: 探测超时秒数（默认 `5.0`）。
        process_runner: 可选异步子进程启动器（用于离线测试）。

    Returns:
        Docker Daemon 可连接且返回非空服务端版本号时返回 `True`，否则返回 `False`。
    """
    runner = process_runner or _default_process_runner
    try:
        returncode, stdout_text, _stderr_text = await _run_docker_command(
            docker_bin,
            ["version", "--format", "{{.Server.Version}}"],
            timeout_sec=timeout_sec,
            stream_limit_bytes=64 * 1024,
            process_runner=runner,
        )
    except (SandboxError, OSError, TimeoutError):
        return False
    return returncode == 0 and bool(stdout_text.strip())
