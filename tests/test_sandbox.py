"""Step 4 轻量异步 Docker 沙箱全面单元测试与显式真机集成测试（AC1–AC6）。

覆盖范围：
  1. AC1（`path_guard.py`）：三分区初始化、`validate_run_id` 边界校验、`resolve_sandbox_path`
     对 POSIX/Windows/UNC 绝对路径、`..` 穿越、非三分区顶层、NTFS ADS `:`、Windows 保留设备名、
     `uploads/` 写入保护；`is_forbidden_link` 拦截符号链接、Windows junction、WSL2/Docker
     `IO_REPARSE_TAG_LX_SYMLINK (0xA000001D)` 及 Fail-Closed 异常语义。
  2. AC2（`execd.py`）：AST 静态断言零第三方/零 `src.*` 依赖；真实拉起 `sys.executable src/sandbox/execd.py`
     子进程验证 stdout/stderr JSON-Lines 分帧、跨 4 KiB 块边界多字节中文 UTF-8 不断字、
     `max_output_bytes` 无换行大负载截断且持续排空不死锁、超时（`exit_code=124`）与
     `{"action":"cancel"}` / `stdin` EOF（`exit_code=130`）彻底清理子进程树。
  3. AC3/AC4（`manager.py`）：`DockerSandbox` 静态满足 `Sandbox` Protocol、`docker run` 全量硬化参数与
     TTL 标签校验、注入 `AsyncSubprocessRunner` 桥接真实 `execd.py` 验证正常执行/截断提示附着 `stderr`/
     `cancel_event` 主动取消/`Task.cancel()` 不吞 `asyncio.CancelledError`/容器无终态帧崩溃抛 `SandboxError`/
     宿主机 `read_file` 与 `write_file` + `max_file_bytes`、`recreate()` 卷续跑、`cleanup_expired_containers()`
     TTL 巡检与 `check_docker_available()`。
  4. AC5（`tools.py` + `Runner` + `RiskTieredToolGuardrail`）：3 个工具的风险/幂等元数据校验、
     `bind_snapshot=True/False`、`ctx.cancel_event` 透传、高危命令与 `uploads/` 写入双层纵深拦截及模型自愈。
  5. AC6（真机 Docker 集成测试）：使用 `@pytest.mark.skipif(not _DOCKER_READY, reason=...)` 显式透明门禁，
     绝不伪装通过。
"""

from __future__ import annotations

import ast
import asyncio
import contextlib
import ctypes
import errno
import json
import os
import shlex
import stat
import subprocess
import sys
import time
from collections.abc import AsyncIterator
from dataclasses import dataclass
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pytest

import src.sandbox as sandbox_pkg
from src.core.exceptions import AgentRuntimeError
from src.core.guardrails import RiskTieredToolGuardrail
from src.core.protocols import Sandbox
from src.core.runner import Runner
from src.core.trace import JsonlTracer
from src.core.types import Agent, Message, ModelChunk, RunConfig, RunSnapshot, TokenUsage, TurnContext
from src.sandbox import (
    CONTAINER_EXECD_PATH,
    CONTAINER_SANDBOX_ROOT,
    READONLY_ZONES,
    SANDBOX_ZONES,
    TRUNCATION_NOTICE_TEMPLATE,
    WRITABLE_ZONES,
    AsyncProcessHandle,
    DockerSandbox,
    DockerSandboxConfig,
    SandboxError,
    SandboxPathError,
    check_docker_available,
    cleanup_expired_containers,
    create_sandbox_tools,
    ensure_run_dirs,
    is_forbidden_link,
    resolve_sandbox_path,
    validate_run_id,
)

# 项目根目录与独立 execd.py 宿主机绝对路径
_REPO_ROOT: Path = Path(__file__).resolve().parent.parent
_EXECD_PATH: Path = _REPO_ROOT / "src" / "sandbox" / "execd.py"


def _probe_docker_ready() -> bool:
    """同步探测本机 Docker Desktop Daemon 是否处于可连接运行态（仅用于 AC6 显式 skipif 门禁）。"""
    try:
        res = subprocess.run(
            ["docker", "version", "--format", "{{.Server.Version}}"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=5.0,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return res.returncode == 0 and bool(res.stdout.strip())


# AC6 真机 Docker 门禁标志：不可用时pytest 明确报告 SKIPPED，绝不静默伪装 PASSED
_DOCKER_READY: bool = _probe_docker_ready()


# ---------------------------------------------------------------------------
# 测试辅助工具：进程存活检测、跨平台 Python 单行命令构造与离线 Docker 子进程桩
# ---------------------------------------------------------------------------


def _py_cmd(code: str) -> str:
    """构造在当前平台（Windows cmd.exe / POSIX /bin/sh）下均可稳定执行的 Python 单行命令。"""
    if sys.platform == "win32":
        escaped = code.replace('"', r"\"")
        return f'"{sys.executable}" -c "{escaped}"'
    return f"{shlex.quote(sys.executable)} -c {shlex.quote(code)}"


def _is_pid_alive(pid: int) -> bool:
    """精准检测指定 PID 进程当前是否仍存活（用于验证超时/取消后无孙进程残留）。"""
    if pid <= 0:
        return False
    if sys.platform == "win32":
        # Windows 通过 OpenProcess + GetExitCodeProcess 检查，PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
        STILL_ACTIVE = 259
        kernel32 = ctypes.windll.kernel32
        handle = kernel32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, int(pid))
        if not handle:
            return False
        try:
            exit_code = ctypes.c_ulong(0)
            if not kernel32.GetExitCodeProcess(handle, ctypes.byref(exit_code)):
                return False
            return exit_code.value == STILL_ACTIVE
        finally:
            kernel32.CloseHandle(handle)
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


async def _wait_for_pid_file(pid_file: Path, *, timeout_sec: float = 5.0) -> int:
    """轮询等待子进程将孙进程 PID 写入指定文件并返回整数 PID。"""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if pid_file.is_file():
            raw = pid_file.read_text(encoding="utf-8").strip()
            if raw.isdigit():
                return int(raw)
        await asyncio.sleep(0.02)
    raise AssertionError(f"Timed out waiting for grandchild PID file: {pid_file}")


async def _wait_until_pid_dead(pid: int, *, timeout_sec: float = 3.0) -> bool:
    """限时等待指定 PID 彻底退出，返回 True 表示已确认终止。"""
    deadline = time.monotonic() + timeout_sec
    while time.monotonic() < deadline:
        if not _is_pid_alive(pid):
            return True
        await asyncio.sleep(0.05)
    return not _is_pid_alive(pid)


class _StaticBytesReader:
    """离线 Mock 子进程用的最小异步字节流读取器（支持 `read` 与 `readline`）。"""

    def __init__(self, payload: bytes) -> None:
        self._buf = payload
        self._pos = 0

    async def read(self, n: int = -1) -> bytes:
        """按块返回字节内容，耗尽后返回空字节串。"""
        if self._pos >= len(self._buf):
            return b""
        if n < 0:
            out = self._buf[self._pos :]
            self._pos = len(self._buf)
            return out
        out = self._buf[self._pos : self._pos + n]
        self._pos += len(out)
        return out

    async def readline(self) -> bytes:
        """按行返回字节内容，耗尽后返回空字节串。"""
        if self._pos >= len(self._buf):
            return b""
        nl = self._buf.find(b"\n", self._pos)
        if nl == -1:
            out = self._buf[self._pos :]
            self._pos = len(self._buf)
            return out
        out = self._buf[self._pos : nl + 1]
        self._pos = nl + 1
        return out


class _MockStdinWriter:
    """记录宿主机写入的所有字节与关闭事件的离线 `stdin` 桩。"""

    def __init__(self) -> None:
        self.written = bytearray()
        self.closed = False

    def write(self, data: bytes) -> None:
        self.written.extend(data)

    async def drain(self) -> None:
        await asyncio.sleep(0)

    def close(self) -> None:
        self.closed = True

    async def wait_closed(self) -> None:
        self.closed = True


class _StaticMockProcess:
    """离线 Mock 短命令或故障注入用的 `AsyncProcessHandle` 实现。"""

    def __init__(
        self,
        *,
        returncode: int = 0,
        stdout: bytes = b"",
        stderr: bytes = b"",
        with_stdin: bool = False,
        hang_until_killed: bool = False,
    ) -> None:
        self._returncode: int | None = None if hang_until_killed else returncode
        self._stdout = _StaticBytesReader(stdout)
        self._stderr = _StaticBytesReader(stderr)
        self._stdin = _MockStdinWriter() if with_stdin else None
        self._killed = False
        self._terminated = False
        self._done_event = asyncio.Event()
        if not hang_until_killed:
            self._done_event.set()

    @property
    def stdin(self) -> Any:
        return self._stdin

    @property
    def stdout(self) -> Any:
        return self._stdout

    @property
    def stderr(self) -> Any:
        return self._stderr

    @property
    def returncode(self) -> int | None:
        return self._returncode

    async def wait(self) -> int:
        await self._done_event.wait()
        return self._returncode if self._returncode is not None else -9

    def terminate(self) -> None:
        self._terminated = True
        if self._returncode is None:
            self._returncode = -15
        self._done_event.set()

    def kill(self) -> None:
        self._killed = True
        if self._returncode is None:
            self._returncode = -9
        self._done_event.set()


class _RecordingCwdTranslatingStdin:
    """包装真实 `execd.py` 子进程 `stdin`：转换首帧 `/sandbox/...` 路径并记录所有发送帧与关闭动作。"""

    def __init__(self, inner: Any, host_zone_map: dict[str, Path]) -> None:
        self._inner = inner
        self._host_zone_map = host_zone_map
        self._translated_first = False
        # 记录宿主机原始发送的全部字节与关闭标志，便于断言 cancel 帧和 stdin EOF
        self.recorded_writes: list[bytes] = []
        self.closed: bool = False

    def write(self, data: bytes) -> None:
        self.recorded_writes.append(bytes(data))
        if not self._translated_first:
            self._translated_first = True
            try:
                frame = json.loads(data.decode("utf-8"))
            except (UnicodeDecodeError, json.JSONDecodeError):
                self._inner.write(data)
                return
            if isinstance(frame, dict) and isinstance(frame.get("cwd"), str):
                raw_cwd: str = frame["cwd"]
                for container_prefix, host_dir in self._host_zone_map.items():
                    if raw_cwd == container_prefix:
                        frame["cwd"] = str(host_dir)
                        break
                    if raw_cwd.startswith(f"{container_prefix}/"):
                        suffix = raw_cwd[len(container_prefix) + 1 :]
                        frame["cwd"] = str(host_dir / suffix)
                        break
                rewritten = (json.dumps(frame, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
                self._inner.write(rewritten)
                return
        self._inner.write(data)

    async def drain(self) -> None:
        await self._inner.drain()

    def close(self) -> None:
        self.closed = True
        self._inner.close()

    async def wait_closed(self) -> None:
        self.closed = True
        await self._inner.wait_closed()


class _BridgedExecdHandle:
    """将 `docker exec -i ... _execd.py` 路由到本机真实 `execd.py` 子进程的句柄包装。"""

    def __init__(self, proc: asyncio.subprocess.Process, host_zone_map: dict[str, Path]) -> None:
        self._proc = proc
        self._stdin = (
            _RecordingCwdTranslatingStdin(proc.stdin, host_zone_map)
            if proc.stdin is not None
            else None
        )

    @property
    def stdin(self) -> Any:
        return self._stdin

    @property
    def stdout(self) -> Any:
        return self._proc.stdout

    @property
    def stderr(self) -> Any:
        return self._proc.stderr

    @property
    def returncode(self) -> int | None:
        return self._proc.returncode

    async def wait(self) -> int:
        return await self._proc.wait()

    def terminate(self) -> None:
        self._proc.terminate()

    def kill(self) -> None:
        self._proc.kill()


@dataclass
class _RecordedCall:
    """记录每次调用 `AsyncSubprocessRunner` 的程序名与完整 `argv`。"""

    program: str
    args: tuple[str, ...]
    limit: int


class _OfflineDockerHarness:
    """离线 Docker 子进程测试夹具：记录所有 CLI 参数，并将 `docker exec` 桥接至真实 `execd.py`。"""

    def __init__(self) -> None:
        self.calls: list[_RecordedCall] = []
        self.exec_handles: list[_BridgedExecdHandle] = []
        self._counter = 0
        self.containers: dict[str, dict[str, Path]] = {}
        # 故障注入开关
        self.fail_exec_without_exit_frame: bool = False
        self.fail_rm_not_found_cids: set[str] = set()
        self.fail_rm_error_cids: set[str] = set()
        self.ps_stdout: bytes = b""
        self.ps_returncode: int = 0
        self.ps_stderr: bytes = b""

    async def __call__(
        self,
        program: str,
        *args: str,
        stdin: int | None = None,
        stdout: int | None = None,
        stderr: int | None = None,
        limit: int = 10 * 1024 * 1024,
    ) -> AsyncProcessHandle:
        self.calls.append(_RecordedCall(program=program, args=args, limit=limit))
        if not args:
            return _StaticMockProcess(returncode=1, stderr=b"missing subcommand")

        subcmd = args[0]
        if subcmd == "run":
            self._counter += 1
            cid = f"mock-cid-{self._counter:04d}"
            zone_map: dict[str, Path] = {}
            idx = 0
            while idx < len(args):
                if args[idx] == "-v" and idx + 1 < len(args):
                    spec = args[idx + 1]
                    for zone in SANDBOX_ZONES:
                        marker = f":{CONTAINER_SANDBOX_ROOT}/{zone}:"
                        if marker in spec:
                            host_part = spec.split(marker, 1)[0]
                            zone_map[f"{CONTAINER_SANDBOX_ROOT}/{zone}"] = Path(host_part)
                    idx += 2
                    continue
                idx += 1
            self.containers[cid] = zone_map
            return _StaticMockProcess(returncode=0, stdout=f"{cid}\n".encode())

        if subcmd == "rm":
            cid = args[-1]
            self.containers.pop(cid, None)
            if cid in self.fail_rm_not_found_cids:
                return _StaticMockProcess(
                    returncode=1,
                    stderr=f"Error response from daemon: No such container: {cid}\n".encode(),
                )
            if cid in self.fail_rm_error_cids:
                return _StaticMockProcess(
                    returncode=1,
                    stderr=f"Error response from daemon: permission denied removing {cid}\n".encode(),
                )
            return _StaticMockProcess(returncode=0, stdout=f"{cid}\n".encode())

        if subcmd == "ps":
            return _StaticMockProcess(
                returncode=self.ps_returncode,
                stdout=self.ps_stdout,
                stderr=self.ps_stderr,
            )

        if subcmd == "exec":
            cid = args[2] if len(args) >= 3 else ""
            if self.fail_exec_without_exit_frame:
                # 模拟容器 OOMKilled 或被强杀：未输出任何 exit 帧即 EOF
                return _StaticMockProcess(
                    returncode=137,
                    stdout=b'{"stream":"stdout","data":"partial output"}\n',
                    stderr=b"Error response from daemon: container OOMKilled\n",
                    with_stdin=True,
                )
            if cid not in self.containers:
                return _StaticMockProcess(
                    returncode=1,
                    stderr=f"Error response from daemon: No such container: {cid}\n".encode(),
                    with_stdin=True,
                )
            real_proc = await asyncio.create_subprocess_exec(
                sys.executable,
                str(_EXECD_PATH),
                stdin=stdin,
                stdout=stdout,
                stderr=stderr,
                limit=limit,
            )
            handle = _BridgedExecdHandle(real_proc, self.containers[cid])
            self.exec_handles.append(handle)
            return handle

        return _StaticMockProcess(returncode=1, stderr=f"unexpected command: {subcmd}\n".encode())


async def _spawn_real_execd() -> asyncio.subprocess.Process:
    """直接拉起本机真实 `src/sandbox/execd.py` 子进程，用于 AC2 协议测试。"""
    return await asyncio.create_subprocess_exec(
        sys.executable,
        str(_EXECD_PATH),
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        limit=10 * 1024 * 1024,
    )


async def _read_all_execd_frames(
    proc: asyncio.subprocess.Process,
    *,
    timeout_sec: float = 10.0,
) -> list[dict[str, Any]]:
    """逐行读取 `execd.py` 的全部 JSON-Lines 帧直至 EOF。"""
    assert proc.stdout is not None
    frames: list[dict[str, Any]] = []

    async def _collect() -> None:
        assert proc.stdout is not None
        while True:
            raw = await proc.stdout.readline()
            if not raw:
                break
            line = raw.decode("utf-8").strip()
            if line:
                frames.append(json.loads(line))

    await asyncio.wait_for(_collect(), timeout=timeout_sec)
    return frames


# ===========================================================================
# 第一部分：AC1 — src/sandbox/path_guard.py 与公开导出
# ===========================================================================


def test_ac1_public_exports_and_exception_hierarchy() -> None:
    """验证 `src.sandbox.__all__` 完整导出规格书全部 20 个公开符号及异常继承体系。"""
    expected_exports = {
        "SANDBOX_ZONES",
        "WRITABLE_ZONES",
        "READONLY_ZONES",
        "CONTAINER_SANDBOX_ROOT",
        "CONTAINER_EXECD_PATH",
        "SandboxError",
        "SandboxPathError",
        "RunSandboxDirs",
        "validate_run_id",
        "ensure_run_dirs",
        "is_forbidden_link",
        "resolve_sandbox_path",
        "TRUNCATION_NOTICE_TEMPLATE",
        "AsyncProcessHandle",
        "AsyncSubprocessRunner",
        "DockerSandboxConfig",
        "DockerSandbox",
        "cleanup_expired_containers",
        "check_docker_available",
        "create_sandbox_tools",
    }
    assert set(sandbox_pkg.__all__) == expected_exports
    for name in expected_exports:
        assert hasattr(sandbox_pkg, name), f"Missing export: {name}"

    assert SANDBOX_ZONES == ("uploads", "workspace", "outputs")
    assert frozenset({"workspace", "outputs"}) == WRITABLE_ZONES
    assert frozenset({"uploads"}) == READONLY_ZONES
    assert CONTAINER_SANDBOX_ROOT == "/sandbox"
    assert CONTAINER_EXECD_PATH == "/sandbox/_execd.py"
    assert issubclass(SandboxError, AgentRuntimeError)
    assert issubclass(SandboxPathError, SandboxError)


def test_ac1_validate_run_id_and_ensure_run_dirs(tmp_path: Path) -> None:
    """验证 `validate_run_id` 与 `ensure_run_dirs` 三分区目录创建、幂等性与非法输入拦截。"""
    # 合法 run_id：最短 1 字符、最长 128 字符、含合法标点
    assert validate_run_id("a") == "a"
    max_len_id = "r" + "0" * 127
    assert validate_run_id(max_len_id) == max_len_id
    assert validate_run_id("run_2026-12.01") == "run_2026-12.01"

    # 非法 run_id：空串、空白、路径分隔符、..、尾点、超长、Windows 保留设备名
    invalid_run_ids = [
        "",
        "   ",
        "-leading-dash",
        ".leading-dot",
        "run/slash",
        "run\\backslash",
        "run..escape",
        "run.",
        "run with space",
        "r" * 129,
        "CON",
        "con.txt",
        "NUL",
        "PRN.log",
        "AUX",
        "COM1",
        "com9.dat",
        "LPT1",
        "lpt9.out",
    ]
    for bad_id in invalid_run_ids:
        with pytest.raises(SandboxPathError):
            validate_run_id(bad_id)

    # 正常创建三分区目录并校验幂等性
    dirs = ensure_run_dirs(tmp_path / "sb_root", "run_valid_01")
    assert dirs.run_id == "run_valid_01"
    assert dirs.run_root == (tmp_path / "sb_root" / "run_valid_01").resolve()
    assert dirs.uploads_dir.is_dir()
    assert dirs.workspace_dir.is_dir()
    assert dirs.outputs_dir.is_dir()

    dirs_again = ensure_run_dirs(tmp_path / "sb_root", "run_valid_01")
    assert dirs_again == dirs

    # 非法 workspace_root（空/空白/NUL）
    for bad_root in ("", "   ", "bad\x00root"):
        with pytest.raises(SandboxPathError):
            ensure_run_dirs(bad_root, "run_ok")

    # 若某一分区位置已存在普通文件而非目录，必须拦截抛 SandboxPathError
    corrupted_root = tmp_path / "corrupted"
    (corrupted_root / "run_file_conflict").mkdir(parents=True)
    (corrupted_root / "run_file_conflict" / "uploads").write_text("not a dir", encoding="utf-8")
    with pytest.raises(SandboxPathError):
        ensure_run_dirs(corrupted_root, "run_file_conflict")


def test_ac1_resolve_sandbox_path_valid_zones_and_normalization(tmp_path: Path) -> None:
    """验证三分区合法相对路径解析、分隔符与 `.` 段规整及读写权限区分。"""
    dirs = ensure_run_dirs(tmp_path, "run_norm")

    # uploads 仅允许只读访问
    p_up = resolve_sandbox_path(dirs.run_root, "uploads/data.csv", allow_write=False)
    assert p_up == (dirs.uploads_dir / "data.csv").resolve()

    # workspace 与 outputs 支持读写访问及反斜杠/冗余斜杠/单点规整
    p_ws = resolve_sandbox_path(dirs.run_root, r"workspace\./sub//script.py", allow_write=True)
    assert p_ws == (dirs.workspace_dir / "sub" / "script.py").resolve()

    p_out = resolve_sandbox_path(dirs.run_root, "outputs/reports/final.md", allow_write=True)
    assert p_out == (dirs.outputs_dir / "reports" / "final.md").resolve()


@pytest.mark.parametrize(
    ("bad_rel_path", "allow_write"),
    [
        # 空路径、空白、NUL 字节、仅当前目录
        ("", False),
        ("   ", True),
        (".", False),
        ("./", False),
        ("workspace/a\x00b.txt", True),
        # POSIX / Windows / UNC 绝对路径与驱动器相对路径
        ("/etc/passwd", False),
        ("/sandbox/workspace/a.txt", False),
        (r"C:\Windows\System32\drivers\etc\hosts", False),
        ("C:/Windows/win.ini", False),
        ("C:workspace/a.txt", True),
        (r"\\server\share\secret.txt", False),
        ("//server/share/secret.txt", False),
        # `..` 父目录穿越（含先合法分区再回退）
        ("..", False),
        ("../etc/passwd", False),
        ("workspace/../uploads/a.txt", False),
        ("workspace/sub/../../outputs/a.txt", True),
        (r"outputs\..\secret.txt", True),
        # 非三分区顶层目录
        ("etc/passwd", False),
        ("_execd.py", False),
        ("tmp/scratch.txt", True),
        ("work/a.txt", True),
        # NTFS ADS 冒号注入
        ("workspace/file.txt:Zone.Identifier", True),
        ("outputs/data:hidden", False),
        # Windows 尾部空白或点号
        ("workspace/trailing_space ", True),
        ("workspace/trailing_dot.", True),
        # Windows 设备保留名（不区分大小写、带扩展名同样拒绝）
        ("workspace/CON", True),
        ("workspace/nul.txt", False),
        ("outputs/Prn.log", True),
        ("outputs/AUX", True),
        ("workspace/COM1", True),
        ("workspace/com9.dat", False),
        ("outputs/LPT1.txt", True),
        ("outputs/lpt9", True),
        # uploads 只读区禁止任何写入
        ("uploads/tamper.txt", True),
        ("uploads/nested/file.csv", True),
        ("uploads", True),
    ],
)
def test_ac1_resolve_sandbox_path_blocks_malicious_inputs(
    tmp_path: Path,
    bad_rel_path: str,
    allow_write: bool,
) -> None:
    """参数化验证所有越界、绝对路径、ADS、保留设备名与 `uploads/` 写入攻击均抛 `SandboxPathError`。"""
    dirs = ensure_run_dirs(tmp_path, "run_sec")
    with pytest.raises(SandboxPathError):
        resolve_sandbox_path(dirs.run_root, bad_rel_path, allow_write=allow_write)


def test_ac1_is_forbidden_link_symlink_junction_wsl_reparse_and_fail_closed(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """验证 `is_forbidden_link` 逐级拦截 symlink、junction、WSL2 `0xA000001D` 重解析点及 Fail-Closed。"""
    dirs = ensure_run_dirs(tmp_path, "run_link")
    normal_file = dirs.workspace_dir / "ok.txt"
    normal_file.write_text("safe", encoding="utf-8")

    # 1. 普通文件、普通目录与尚不存在的路径均放行（返回 False）
    assert is_forbidden_link(normal_file) is False
    assert is_forbidden_link(dirs.workspace_dir) is False
    assert is_forbidden_link(dirs.workspace_dir / "does_not_exist.txt") is False

    # 2. 通过 monkeypatch 模拟 WSL2/Docker Linux symlink (IO_REPARSE_TAG_LX_SYMLINK = 0xA000001D)
    #    以及 NTFS symlink (0xA000000C) 与 mount point / junction (0xA0000003)
    evil_dir = dirs.workspace_dir / "lx_escape"
    evil_dir.mkdir()
    orig_lstat = os.lstat

    for tag in (0xA000001D, 0xA000000C, 0xA0000003):
        def _fake_lstat(p: Any, *, _tag: int = tag) -> Any:
            if Path(p) == evil_dir:
                return SimpleNamespace(st_mode=stat.S_IFDIR | 0o755, st_reparse_tag=_tag)
            return orig_lstat(p)

        monkeypatch.setattr(os, "lstat", _fake_lstat)
        assert is_forbidden_link(evil_dir) is True
        # 逐级检测：访问中间组件为 lx_escape 的尚不存在子路径时，首次步进至 lx_escape 即阻断
        with pytest.raises(SandboxPathError, match="lx_escape"):
            resolve_sandbox_path(dirs.run_root, "workspace/lx_escape/nested/new.txt", allow_write=True)

    # 3. 模拟 os.lstat 返回 S_IFLNK（悬空符号链接场景）
    def _fake_lstat_symlink(p: Any) -> Any:
        if Path(p) == evil_dir:
            return SimpleNamespace(st_mode=stat.S_IFLNK | 0o777, st_reparse_tag=0)
        return orig_lstat(p)

    monkeypatch.setattr(os, "lstat", _fake_lstat_symlink)
    assert is_forbidden_link(evil_dir) is True
    with pytest.raises(SandboxPathError):
        resolve_sandbox_path(dirs.run_root, "workspace/lx_escape", allow_write=False)

    # 4. 恢复 lstat，测试 Path.is_junction() 与 run_root 为符号链接拦截
    monkeypatch.setattr(os, "lstat", orig_lstat)
    with patch.object(Path, "is_junction", lambda self: self == evil_dir):
        assert is_forbidden_link(evil_dir) is True
        with pytest.raises(SandboxPathError):
            resolve_sandbox_path(dirs.run_root, "workspace/lx_escape/file.txt", allow_write=False)

    with (
        patch.object(Path, "is_symlink", lambda self: self == dirs.run_root),
        pytest.raises(SandboxPathError),
    ):
        resolve_sandbox_path(dirs.run_root, "workspace/ok.txt", allow_write=False)

    # 5. Windows 真机创建真实 NTFS 目录联接点（junction）实测拦截（无需管理员权限）
    if sys.platform == "win32":
        outside_dir = tmp_path / "outside_secret"
        outside_dir.mkdir()
        (outside_dir / "secret.txt").write_text("TOP_SECRET", encoding="utf-8")
        junction_path = dirs.workspace_dir / "real_junction"
        mk = subprocess.run(
            ["cmd", "/c", "mklink", "/J", str(junction_path), str(outside_dir)],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            check=False,
        )
        if mk.returncode == 0 and junction_path.exists():
            try:
                assert is_forbidden_link(junction_path) is True
                with pytest.raises(SandboxPathError):
                    resolve_sandbox_path(dirs.run_root, "workspace/real_junction/secret.txt", allow_write=False)
            finally:
                subprocess.run(["cmd", "/c", "rmdir", str(junction_path)], check=False)

    # 6. Fail-Closed：os.lstat 抛出非 FileNotFoundError/NotADirectoryError 的 OSError 必须转抛 SandboxPathError
    def _fake_lstat_eperm(p: Any) -> Any:
        if Path(p) == normal_file:
            raise PermissionError(errno.EACCES, "Access denied")
        return orig_lstat(p)

    monkeypatch.setattr(os, "lstat", _fake_lstat_eperm)
    with pytest.raises(SandboxPathError):
        is_forbidden_link(normal_file)


def test_ac1_is_forbidden_link_fail_closed_on_stat_permission_and_corrupt_reparse_error(
    tmp_path: Path,
) -> None:
    """回归验证：当底层 `os.stat`（`Path.is_symlink` 内部调用）与 `os.lstat` 同时遇到权限错误或
    Windows 损坏重解析点（WinError 1920）时，`is_forbidden_link` 必须严格 Fail-Closed 抛 `SandboxPathError`。"""
    target = tmp_path / "locked_entry"
    target.write_text("x", encoding="utf-8")

    # 模拟真实的内核权限错误（同时影响 Path.is_symlink -> os.stat 与 os.lstat）
    def _raise_eacces(*_args: Any, **_kwargs: Any) -> Any:
        raise PermissionError(errno.EACCES, "Access denied")

    with (
        patch("os.stat", side_effect=_raise_eacces),
        patch("os.lstat", side_effect=_raise_eacces),
        pytest.raises(SandboxPathError),
    ):
        is_forbidden_link(target)

    # 模拟 Windows 损坏重解析点错误 WinError 1920 (ERROR_CANT_ACCESS_FILE)
    def _raise_corrupt_reparse(*_args: Any, **_kwargs: Any) -> Any:
        err = OSError(errno.EINVAL, "The file cannot be accessed by the system")
        err.winerror = 1920  # type: ignore[attr-defined]
        raise err

    with (
        patch("os.stat", side_effect=_raise_corrupt_reparse),
        patch("os.lstat", side_effect=_raise_corrupt_reparse),
        pytest.raises(SandboxPathError),
    ):
        is_forbidden_link(target)


# ===========================================================================
# 第二部分：AC2 — src/sandbox/execd.py（零外部依赖 AST + 真实子进程协议）
# ===========================================================================


def test_ac2_execd_zero_external_dependencies_ast() -> None:
    """AST 静态断言 `src/sandbox/execd.py` 仅导入 Python 标准库，零 `src.*` 或第三方依赖。"""
    source = _EXECD_PATH.read_text(encoding="utf-8")
    tree = ast.parse(source, filename=str(_EXECD_PATH))

    allowed_stdlib = {
        "__future__",
        "codecs",
        "contextlib",
        "json",
        "os",
        "signal",
        "subprocess",
        "sys",
        "threading",
        "time",
        "typing",
    }
    imported_roots: set[str] = set()

    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                root = alias.name.split(".", 1)[0]
                imported_roots.add(root)
        elif isinstance(node, ast.ImportFrom):
            assert node.level == 0, f"Relative import forbidden in execd.py: level={node.level}"
            assert node.module is not None
            root = node.module.split(".", 1)[0]
            imported_roots.add(root)

    assert "src" not in imported_roots
    assert imported_roots <= sys.stdlib_module_names
    assert imported_roots <= allowed_stdlib


async def test_ac2_execd_real_subprocess_stdout_stderr_and_error_frames(tmp_path: Path) -> None:
    """真实拉起 `execd.py` 子进程，验证 stdout/stderr 分帧、非零退出码与非法启动帧协议。"""
    # 1. 正常命令同时输出 stdout 与 stderr 并以退出码 7 结束
    proc = await _spawn_real_execd()
    assert proc.stdin is not None
    launch = {
        "cmd": _py_cmd("import sys; sys.stdout.write('out_line\\n'); sys.stderr.write('err_line\\n'); sys.exit(7)"),
        "cwd": str(tmp_path),
        "timeout_sec": 10.0,
        "max_output_bytes": 65536,
        "kill_grace_sec": 0.5,
    }
    proc.stdin.write((json.dumps(launch) + "\n").encode("utf-8"))
    await proc.stdin.drain()

    frames = await _read_all_execd_frames(proc)
    rc = await asyncio.wait_for(proc.wait(), timeout=5.0)
    assert rc == 0

    stdout_text = "".join(f["data"] for f in frames if f.get("stream") == "stdout")
    stderr_text = "".join(f["data"] for f in frames if f.get("stream") == "stderr")
    assert "out_line" in stdout_text
    assert "err_line" in stderr_text

    exit_frame = frames[-1]
    assert exit_frame["type"] == "exit"
    assert exit_frame["exit_code"] == 7
    assert exit_frame["timed_out"] is False
    assert exit_frame["cancelled"] is False
    assert exit_frame["truncated"] is False
    assert isinstance(exit_frame["duration_ms"], (int, float))
    assert exit_frame["duration_ms"] >= 0.0

    # 2. 非法启动帧与不存在 cwd：应返回 stderr 诊断帧 + exit_code=2 终态帧，execd 进程本身返回 0
    for bad_payload in (
        b"not-valid-json\n",
        (json.dumps({"cmd": ""}) + "\n").encode("utf-8"),
        (json.dumps({"cmd": _py_cmd("print(1)"), "cwd": str(tmp_path / "missing_dir")}) + "\n").encode("utf-8"),
    ):
        proc_bad = await _spawn_real_execd()
        assert proc_bad.stdin is not None
        proc_bad.stdin.write(bad_payload)
        await proc_bad.stdin.drain()
        proc_bad.stdin.close()
        bad_frames = await _read_all_execd_frames(proc_bad)
        bad_rc = await asyncio.wait_for(proc_bad.wait(), timeout=5.0)
        assert bad_rc == 0
        assert any(f.get("stream") == "stderr" and f.get("data") for f in bad_frames)
        assert bad_frames[-1]["type"] == "exit"
        assert bad_frames[-1]["exit_code"] == 2
        assert bad_frames[-1]["timed_out"] is False
        assert bad_frames[-1]["cancelled"] is False


async def test_ac2_execd_real_subprocess_utf8_multibyte_across_4kib_boundary(tmp_path: Path) -> None:
    """验证 4 KiB 固定块读 + 增量 UTF-8 解码在多字节中文字符跨越 4096 字节边界时零乱码。"""
    # 前缀 1 字节 ASCII + 3500 个 3 字节中文字符（总计 10501 字节），确保在 4096 与 8192 字节处切裂 UTF-8 字符
    expected = "A" + ("中" * 3500)
    script_file = tmp_path / "emit_utf8.py"
    script_file.write_text(
        "import sys\n"
        "payload = ('A' + '中' * 3500).encode('utf-8')\n"
        "sys.stdout.buffer.write(payload)\n"
        "sys.stdout.buffer.flush()\n",
        encoding="utf-8",
    )

    proc = await _spawn_real_execd()
    assert proc.stdin is not None
    cmd = f'"{sys.executable}" "{script_file}"' if sys.platform == "win32" else f"{shlex.quote(sys.executable)} {shlex.quote(str(script_file))}"
    launch = {"cmd": cmd, "cwd": str(tmp_path), "timeout_sec": 10.0, "max_output_bytes": 65536}
    proc.stdin.write((json.dumps(launch) + "\n").encode("utf-8"))
    await proc.stdin.drain()

    frames = await _read_all_execd_frames(proc)
    await asyncio.wait_for(proc.wait(), timeout=5.0)

    stdout_chunks = [f["data"] for f in frames if f.get("stream") == "stdout"]
    # 超过 10 KiB 必须经多次 4 KiB 块分帧输出
    assert len(stdout_chunks) >= 2
    combined = "".join(stdout_chunks)
    assert "\ufffd" not in combined
    assert combined == expected
    assert frames[-1]["type"] == "exit"
    assert frames[-1]["exit_code"] == 0
    assert frames[-1]["truncated"] is False


async def test_ac2_execd_real_subprocess_truncation_and_drain_no_deadlock(tmp_path: Path) -> None:
    """验证无换行大输出被 `max_output_bytes` 严格截断并持续排空防管道死锁（含 `max_output_bytes=0`）。"""
    # 写入 256 KiB 无换行字节，远超 Windows 4 KiB / Linux 64 KiB OS 管道缓冲
    script_file = tmp_path / "flood.py"
    script_file.write_text(
        "import sys\n"
        "sys.stdout.buffer.write(b'X' * (256 * 1024))\n"
        "sys.stdout.buffer.flush()\n",
        encoding="utf-8",
    )
    cmd = f'"{sys.executable}" "{script_file}"' if sys.platform == "win32" else f"{shlex.quote(sys.executable)} {shlex.quote(str(script_file))}"

    # 用例 1：max_output_bytes = 1024
    proc = await _spawn_real_execd()
    assert proc.stdin is not None
    launch = {"cmd": cmd, "cwd": str(tmp_path), "timeout_sec": 10.0, "max_output_bytes": 1024}
    proc.stdin.write((json.dumps(launch) + "\n").encode("utf-8"))
    await proc.stdin.drain()

    frames = await _read_all_execd_frames(proc, timeout_sec=10.0)
    assert await asyncio.wait_for(proc.wait(), timeout=5.0) == 0

    combined = "".join(f["data"] for f in frames if f.get("stream") in ("stdout", "stderr"))
    assert len(combined.encode("utf-8")) == 1024
    assert frames[-1]["type"] == "exit"
    assert frames[-1]["exit_code"] == 0
    assert frames[-1]["truncated"] is True

    # 用例 2：max_output_bytes = 0（零字节上限，仍须排空防死锁）
    proc0 = await _spawn_real_execd()
    assert proc0.stdin is not None
    launch0 = {"cmd": cmd, "cwd": str(tmp_path), "timeout_sec": 10.0, "max_output_bytes": 0}
    proc0.stdin.write((json.dumps(launch0) + "\n").encode("utf-8"))
    await proc0.stdin.drain()

    frames0 = await _read_all_execd_frames(proc0, timeout_sec=10.0)
    assert await asyncio.wait_for(proc0.wait(), timeout=5.0) == 0
    assert [f for f in frames0 if f.get("stream") in ("stdout", "stderr")] == []
    assert frames0[-1]["type"] == "exit"
    assert frames0[-1]["truncated"] is True


async def test_ac2_execd_real_subprocess_timeout_kills_process_tree(tmp_path: Path) -> None:
    """验证 `execd.py` 超时触发 `timed_out=True, exit_code=124` 并彻底杀死孙子进程树。"""
    pid_file = tmp_path / "grandchild_timeout.pid"
    parent_script = tmp_path / "spawn_sleeper.py"
    parent_script.write_text(
        "import pathlib, subprocess, sys, time\n"
        f"child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(child.pid), encoding='utf-8')\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    cmd = (
        f'"{sys.executable}" "{parent_script}"'
        if sys.platform == "win32"
        else f"{shlex.quote(sys.executable)} {shlex.quote(str(parent_script))}"
    )

    proc = await _spawn_real_execd()
    assert proc.stdin is not None
    t0 = time.monotonic()
    launch = {"cmd": cmd, "cwd": str(tmp_path), "timeout_sec": 0.8, "kill_grace_sec": 0.2}
    proc.stdin.write((json.dumps(launch) + "\n").encode("utf-8"))
    await proc.stdin.drain()

    grandchild_pid = await _wait_for_pid_file(pid_file, timeout_sec=4.0)
    frames = await _read_all_execd_frames(proc, timeout_sec=10.0)
    elapsed = time.monotonic() - t0
    assert await asyncio.wait_for(proc.wait(), timeout=5.0) == 0

    exit_frame = frames[-1]
    assert exit_frame["type"] == "exit"
    assert exit_frame["timed_out"] is True
    assert exit_frame["cancelled"] is False
    assert exit_frame["exit_code"] == 124
    assert elapsed < 8.0
    assert await _wait_until_pid_dead(grandchild_pid, timeout_sec=3.0), (
        f"Grandchild PID {grandchild_pid} leaked after execd timeout"
    )


@pytest.mark.parametrize("cancel_mode", ["cancel_frame", "stdin_eof"])
async def test_ac2_execd_real_subprocess_cancel_frame_and_stdin_eof(
    tmp_path: Path,
    cancel_mode: str,
) -> None:
    """验证向 `stdin` 发送 `{"action":"cancel"}` 或直接关闭 `stdin`（EOF）均触发 `cancelled=True, exit_code=130` 并杀进程树。"""
    pid_file = tmp_path / f"grandchild_{cancel_mode}.pid"
    parent_script = tmp_path / f"spawn_cancel_{cancel_mode}.py"
    parent_script.write_text(
        "import pathlib, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
        f"pathlib.Path({str(pid_file)!r}).write_text(str(child.pid), encoding='utf-8')\n"
        "time.sleep(30)\n",
        encoding="utf-8",
    )
    cmd = (
        f'"{sys.executable}" "{parent_script}"'
        if sys.platform == "win32"
        else f"{shlex.quote(sys.executable)} {shlex.quote(str(parent_script))}"
    )

    proc = await _spawn_real_execd()
    assert proc.stdin is not None
    launch = {"cmd": cmd, "cwd": str(tmp_path), "timeout_sec": 30.0, "kill_grace_sec": 0.2}
    proc.stdin.write((json.dumps(launch) + "\n").encode("utf-8"))
    await proc.stdin.drain()

    grandchild_pid = await _wait_for_pid_file(pid_file, timeout_sec=4.0)

    if cancel_mode == "cancel_frame":
        proc.stdin.write(b'{"action":"cancel"}\n')
        await proc.stdin.drain()
    else:
        proc.stdin.close()
        with contextlib.suppress(OSError):
            await proc.stdin.wait_closed()

    frames = await _read_all_execd_frames(proc, timeout_sec=10.0)
    assert await asyncio.wait_for(proc.wait(), timeout=5.0) == 0

    exit_frame = frames[-1]
    assert exit_frame["type"] == "exit"
    assert exit_frame["cancelled"] is True
    assert exit_frame["timed_out"] is False
    assert exit_frame["exit_code"] == 130
    assert await _wait_until_pid_dead(grandchild_pid, timeout_sec=3.0), (
        f"Grandchild PID {grandchild_pid} leaked after {cancel_mode}"
    )


# ===========================================================================
# 第三部分：AC3 & AC4 — src/sandbox/manager.py（DockerSandbox 离线控制面）
# ===========================================================================


def test_ac3_sandbox_protocol_and_config_fail_fast() -> None:
    """验证 `DockerSandbox` 兼容 `Sandbox` Protocol 且 `DockerSandboxConfig` 非法参数构造期 Fail-Fast。"""
    # 静态类型契约检查（mypy --strict 校验）
    sandbox_as_protocol: Sandbox = DockerSandbox()
    assert sandbox_as_protocol is not None

    # 非法配置项必须构造期抛 ValueError
    bad_configs: list[dict[str, Any]] = [
        {"image": ""},
        {"docker_bin": "   "},
        {"cpus": ""},
        {"memory": ""},
        {"tmpfs_spec": ""},
        {"network": ""},
        {"label_prefix": ""},
        {"pids_limit": 0},
        {"pids_limit": True},
        {"ttl_sec": 0},
        {"default_timeout_sec": -1},
        {"max_output_bytes": -1},
        {"max_output_bytes": False},
        {"max_file_bytes": 0},
        {"stream_limit_bytes": 0},
        {"execd_kill_grace_sec": -0.1},
        {"execd_kill_grace_sec": float("nan")},
        {"host_cancel_grace_sec": float("inf")},
        {"docker_cmd_timeout_sec": 0.0},
    ]
    for kwargs in bad_configs:
        with pytest.raises(ValueError):
            DockerSandboxConfig(**kwargs)


async def test_ac3_docker_run_hardened_args_and_lifecycle_state_machine(tmp_path: Path) -> None:
    """验证 `docker run` 全量安全硬化参数、TTL 标签与生命周期状态机（未启动/重入/幂等销毁）。"""
    harness = _OfflineDockerHarness()
    cfg = DockerSandboxConfig(
        image="python:3.12-slim",
        cpus="1.5",
        memory="512m",
        pids_limit=96,
        ttl_sec=600,
        label_prefix="agent_runtime",
    )
    sandbox = DockerSandbox(config=cfg, process_runner=harness, clock=lambda: 1_700_000_000.0)

    # 1. 未启动前调用受控方法一律抛 SandboxError
    assert sandbox.is_running is False
    with pytest.raises(SandboxError):
        await sandbox.exec_cmd("echo hi")
    with pytest.raises(SandboxError):
        await sandbox.read_file("workspace/a.txt")
    with pytest.raises(SandboxError):
        await sandbox.write_file("workspace/a.txt", "hi")
    with pytest.raises(SandboxError):
        await sandbox.recreate()

    # 2. 启动容器并核验全部硬化参数
    cid = await sandbox.start("run_hardened_01", str(tmp_path))
    assert cid == "mock-cid-0001"
    assert sandbox.is_running is True
    assert sandbox.run_id == "run_hardened_01"
    assert sandbox.dirs is not None

    run_call = harness.calls[0]
    assert run_call.program == "docker"
    args = list(run_call.args)

    # 逐项校验标志与参数对
    assert args[:3] == ["run", "-d", "--rm"]
    assert "--read-only" in args
    assert args[-3:] == ["python:3.12-slim", "sleep", "infinity"]

    def _pair_values(flag: str) -> list[str]:
        return [args[i + 1] for i in range(len(args) - 1) if args[i] == flag]

    assert _pair_values("--network") == ["none"]
    assert _pair_values("--tmpfs") == ["/tmp:rw,noexec,nosuid,size=64m"]
    assert _pair_values("--cpus") == ["1.5"]
    assert _pair_values("--memory") == ["512m"]
    assert _pair_values("--pids-limit") == ["96"]
    assert _pair_values("--cap-drop") == ["ALL"]
    assert _pair_values("--security-opt") == ["no-new-privileges"]
    assert _pair_values("-w") == ["/sandbox/workspace"]

    labels = set(_pair_values("--label"))
    assert labels == {
        "agent_runtime.managed=true",
        "agent_runtime.run_id=run_hardened_01",
        "agent_runtime.expires_at=1700000600",
    }

    volumes = set(_pair_values("-v"))
    assert volumes == {
        f"{_EXECD_PATH.resolve()}:{CONTAINER_EXECD_PATH}:ro",
        f"{sandbox.dirs.uploads_dir}:{CONTAINER_SANDBOX_ROOT}/uploads:ro",
        f"{sandbox.dirs.workspace_dir}:{CONTAINER_SANDBOX_ROOT}/workspace:rw",
        f"{sandbox.dirs.outputs_dir}:{CONTAINER_SANDBOX_ROOT}/outputs:rw",
    }

    # 3. 已运行状态下禁止重复 start()
    with pytest.raises(SandboxError):
        await sandbox.start("run_hardened_02", str(tmp_path))

    # 4. 销毁前写交付文件；销毁时即使遇 No such container 亦幂等成功且保留宿主机目录
    await sandbox.write_file("outputs/final.txt", "persisted_result")
    harness.fail_rm_not_found_cids.add(cid)
    await sandbox.destroy()
    assert sandbox.is_running is False
    assert sandbox.container_id is None

    # 二次 destroy() 为纯幂等空操作（不追加 docker rm 调用）
    rm_count_before = sum(1 for c in harness.calls if c.args and c.args[0] == "rm")
    await sandbox.destroy()
    rm_count_after = sum(1 for c in harness.calls if c.args and c.args[0] == "rm")
    assert rm_count_after == rm_count_before

    # 容器销毁后宿主机三分区文件仍可读，但 exec_cmd 必须抛 SandboxError
    assert await sandbox.read_file("outputs/final.txt") == "persisted_result"
    with pytest.raises(SandboxError):
        await sandbox.exec_cmd("echo after_destroy")


async def test_ac3_exec_cmd_bridged_real_execd_normal_truncation_and_crash(tmp_path: Path) -> None:
    """桥接真实 `execd.py`，验证 `exec_cmd` 正常执行、截断标记附着 `stderr`、参数校验与无终态帧崩溃。"""
    harness = _OfflineDockerHarness()
    cfg = DockerSandboxConfig(max_output_bytes=64)

    async with DockerSandbox(config=cfg, process_runner=harness) as sandbox:
        cid = await sandbox.start("run_exec_bridge", str(tmp_path))

        # 1. 正常命令执行并核验 docker exec argv
        res = await sandbox.exec_cmd(
            _py_cmd("import sys; sys.stdout.write('hello_sb'); sys.stderr.write('warn_sb')"),
            timeout_sec=10,
        )
        assert res.exit_code == 0
        assert res.stdout == "hello_sb"
        assert res.stderr == "warn_sb"
        assert res.timed_out is False
        assert res.cancelled is False
        assert res.duration_ms >= 0.0

        exec_call = next(c for c in harness.calls if c.args and c.args[0] == "exec")
        assert list(exec_call.args) == ["exec", "-i", cid, "python3", CONTAINER_EXECD_PATH]
        assert exec_call.limit == cfg.stream_limit_bytes

        # 2. 截断场景：stdout 不被污染，确定性截断标记附着于 stderr 末尾
        trunc_res = await sandbox.exec_cmd(
            _py_cmd("import sys; sys.stdout.write('A' * 200)"),
            timeout_sec=10,
            max_output_bytes=32,
        )
        assert trunc_res.exit_code == 0
        assert trunc_res.stdout == "A" * 32
        expected_notice = TRUNCATION_NOTICE_TEMPLATE.format(max_bytes=32)
        assert expected_notice in trunc_res.stderr
        assert expected_notice not in trunc_res.stdout

        # 3. 非法 cwd 与非法参数校验
        for bad_cwd in ("/etc", "/sandbox/../etc", "workspace", "", "/sandbox\x00/workspace"):
            with pytest.raises(SandboxPathError):
                await sandbox.exec_cmd("echo hi", cwd=bad_cwd)
        for bad_kwargs in (
            {"cmd": "   "},
            {"cmd": "echo hi", "timeout_sec": 0},
            {"cmd": "echo hi", "timeout_sec": True},
            {"cmd": "echo hi", "max_output_bytes": -5},
        ):
            with pytest.raises(ValueError):
                await sandbox.exec_cmd(**bad_kwargs)

        # 4. 容器崩溃未发 exit 终态帧 -> 抛 SandboxError 并附带 Docker stderr 诊断
        harness.fail_exec_without_exit_frame = True
        with pytest.raises(SandboxError, match="OOMKilled"):
            await sandbox.exec_cmd("echo doomed", timeout_sec=5)


async def test_ac3_exec_cmd_cancel_event_and_task_cancel_propagation(tmp_path: Path) -> None:
    """验证前置取消快路径、运行中 `cancel_event` 主动发 cancel 帧+关 stdin，以及 `Task.cancel()` 不吞 `CancelledError`。"""
    harness = _OfflineDockerHarness()
    cfg = DockerSandboxConfig(execd_kill_grace_sec=0.2, host_cancel_grace_sec=2.0)

    async with DockerSandbox(config=cfg, process_runner=harness) as sandbox:
        await sandbox.start("run_cancel", str(tmp_path))
        assert sandbox.dirs is not None

        # 1. 前置已取消快路径：不产生任何 docker exec 调用
        already_cancelled = asyncio.Event()
        already_cancelled.set()
        exec_calls_before = sum(1 for c in harness.calls if c.args and c.args[0] == "exec")
        fast_res = await sandbox.exec_cmd("echo never", cancel_event=already_cancelled)
        exec_calls_after = sum(1 for c in harness.calls if c.args and c.args[0] == "exec")
        assert exec_calls_after == exec_calls_before
        assert fast_res.cancelled is True
        assert fast_res.exit_code == 130
        assert fast_res.duration_ms == 0.0

        # 2. 运行中触发 cancel_event：发 {"action":"cancel"}\n + 关闭 stdin 并清理子进程树
        pid_file_1 = sandbox.dirs.workspace_dir / "cancel_ev.pid"
        sleeper_1 = sandbox.dirs.workspace_dir / "sleeper_ev.py"
        sleeper_1.write_text(
            "import pathlib, subprocess, sys, time\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"pathlib.Path({str(pid_file_1)!r}).write_text(str(child.pid), encoding='utf-8')\n"
            "time.sleep(30)\n",
            encoding="utf-8",
        )
        cmd_1 = (
            f'"{sys.executable}" "{sleeper_1}"'
            if sys.platform == "win32"
            else f"{shlex.quote(sys.executable)} {shlex.quote(str(sleeper_1))}"
        )

        cancel_ev = asyncio.Event()
        exec_task = asyncio.create_task(
            sandbox.exec_cmd(cmd_1, timeout_sec=30, cancel_event=cancel_ev)
        )
        gc_pid_1 = await _wait_for_pid_file(pid_file_1, timeout_sec=4.0)
        cancel_ev.set()

        cancel_res = await asyncio.wait_for(exec_task, timeout=8.0)
        assert cancel_res.cancelled is True
        assert cancel_res.timed_out is False
        assert cancel_res.exit_code == 130

        handle_1 = harness.exec_handles[-1]
        assert handle_1.stdin is not None
        assert b'{"action":"cancel"}\n' in handle_1.stdin.recorded_writes
        assert handle_1.stdin.closed is True
        assert await _wait_until_pid_dead(gc_pid_1, timeout_sec=3.0)

        # 3. 外部 Task.cancel()：必须发送 cancel 帧 + 关 stdin、清理子进程，并原样传播 asyncio.CancelledError
        pid_file_2 = sandbox.dirs.workspace_dir / "task_cancel.pid"
        sleeper_2 = sandbox.dirs.workspace_dir / "sleeper_task.py"
        sleeper_2.write_text(
            "import pathlib, subprocess, sys, time\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"pathlib.Path({str(pid_file_2)!r}).write_text(str(child.pid), encoding='utf-8')\n"
            "time.sleep(30)\n",
            encoding="utf-8",
        )
        cmd_2 = (
            f'"{sys.executable}" "{sleeper_2}"'
            if sys.platform == "win32"
            else f"{shlex.quote(sys.executable)} {shlex.quote(str(sleeper_2))}"
        )

        coro_task = asyncio.create_task(sandbox.exec_cmd(cmd_2, timeout_sec=30))
        gc_pid_2 = await _wait_for_pid_file(pid_file_2, timeout_sec=4.0)
        coro_task.cancel()

        with pytest.raises(asyncio.CancelledError):
            await coro_task

        handle_2 = harness.exec_handles[-1]
        assert handle_2.stdin is not None
        assert b'{"action":"cancel"}\n' in handle_2.stdin.recorded_writes
        assert handle_2.stdin.closed is True
        try:
            assert await _wait_until_pid_dead(gc_pid_2, timeout_sec=3.0), (
                f"Grandchild PID {gc_pid_2} leaked after Task.cancel() "
                "(manager.py killed execd before execd finished terminate_process_tree)"
            )
        finally:
            if _is_pid_alive(gc_pid_2):
                with contextlib.suppress(OSError, subprocess.SubprocessError):
                    if sys.platform == "win32":
                        subprocess.run(
                            ["taskkill", "/PID", str(gc_pid_2), "/T", "/F"],
                            stdin=subprocess.DEVNULL,
                            capture_output=True,
                            check=False,
                        )
                    else:
                        os.kill(gc_pid_2, 9)


async def test_ac3_host_read_write_file_and_max_file_bytes(tmp_path: Path) -> None:
    """验证宿主机 `read_file` / `write_file` 三分区权限、自动建子目录与 `max_file_bytes` 限制。"""
    harness = _OfflineDockerHarness()
    cfg = DockerSandboxConfig(max_file_bytes=64)

    async with DockerSandbox(config=cfg, process_runner=harness) as sandbox:
        await sandbox.start("run_io", str(tmp_path))
        assert sandbox.dirs is not None

        # 宿主机预置 uploads/input.txt（只读区可读不可写）
        (sandbox.dirs.uploads_dir / "input.txt").write_text("readonly_data", encoding="utf-8")
        assert await sandbox.read_file("uploads/input.txt") == "readonly_data"

        with pytest.raises(SandboxPathError):
            await sandbox.write_file("uploads/input.txt", "overwrite")

        # workspace 与 outputs 正常递归创建父目录并写入
        await sandbox.write_file("workspace/nested/a/note.txt", "你好沙箱")
        assert await sandbox.read_file("workspace/nested/a/note.txt") == "你好沙箱"

        await sandbox.write_file("outputs/report.txt", "ok")
        assert await sandbox.read_file("outputs/report.txt") == "ok"

        # 禁止直接写分区目录或读目录/不存在文件
        with pytest.raises(SandboxPathError):
            await sandbox.write_file("workspace", "bad")
        with pytest.raises(SandboxPathError):
            await sandbox.read_file("workspace")
        with pytest.raises(SandboxPathError):
            await sandbox.read_file("workspace/missing.txt")

        # 写入超 max_file_bytes 抛 SandboxError
        with pytest.raises(SandboxError, match="max_file_bytes"):
            await sandbox.write_file("workspace/too_big.txt", "B" * 65)

        # 宿主机已存在超过 max_file_bytes 的文件，读取时抛 SandboxError
        (sandbox.dirs.uploads_dir / "huge.txt").write_bytes(b"Z" * 100)
        with pytest.raises(SandboxError, match="max_file_bytes"):
            await sandbox.read_file("uploads/huge.txt")


async def test_ac4_recreate_volume_persistence_and_container_rotation(tmp_path: Path) -> None:
    """验证 `recreate()` 强删旧容器、分配新 `container_id` 并挂载原三分区无损续跑。"""
    harness = _OfflineDockerHarness()

    async with DockerSandbox(process_runner=harness) as sandbox:
        cid1 = await sandbox.start("run_recreate", str(tmp_path))
        await sandbox.write_file("workspace/checkpoint.txt", "state_v1")
        await sandbox.write_file("outputs/part1.txt", "artifact_v1")

        cid2 = await sandbox.recreate()
        assert cid2 != cid1
        assert sandbox.container_id == cid2
        assert sandbox.is_running is True

        # 确认旧容器已被 docker rm -f 删除
        rm_calls = [list(c.args) for c in harness.calls if c.args and c.args[0] == "rm"]
        assert ["rm", "-f", cid1] in rm_calls

        # 原宿主机三分区数据完好无损，且新容器可直接执行读取
        assert await sandbox.read_file("workspace/checkpoint.txt") == "state_v1"
        assert await sandbox.read_file("outputs/part1.txt") == "artifact_v1"
        res = await sandbox.exec_cmd(
            _py_cmd("import pathlib; print(pathlib.Path('checkpoint.txt').read_text(encoding='utf-8'))"),
            timeout_sec=10,
        )
        assert res.exit_code == 0
        assert res.stdout.strip() == "state_v1"


async def test_ac4_cleanup_expired_containers_and_check_docker_available() -> None:
    """验证 `cleanup_expired_containers()` TTL 精确巡检回收边界与 `check_docker_available()` 探测。"""
    harness = _OfflineDockerHarness()
    now_ts = 1_700_001_000.0
    harness.ps_stdout = (
        b"cid_expired_old\t1700000500\n"
        b"cid_expired_exact\t1700001000\n"
        b"cid_already_gone\t1700000100\n"
        b"cid_alive_future\t1700002000\n"
        b"cid_missing_label\t\n"
        b"cid_bad_label\tnot_a_number\n"
        b"cid_nan_label\tnan\n"
        b"cid_inf_label\tinf\n"
        b"malformed_no_tab_line\n"
    )
    harness.fail_rm_not_found_cids.add("cid_already_gone")

    # 1. 模块级与类方法均仅删除 expired 且存在的容器
    removed = await DockerSandbox.cleanup_expired_containers(
        now=now_ts,
        process_runner=harness,
    )
    assert removed == ["cid_expired_old", "cid_expired_exact"]

    ps_call = harness.calls[0]
    assert list(ps_call.args) == [
        "ps",
        "-a",
        "--filter",
        "label=agent_runtime.managed=true",
        "--format",
        '{{.ID}}\t{{.Label "agent_runtime.expires_at"}}',
    ]
    rm_targets = [c.args[-1] for c in harness.calls if c.args and c.args[0] == "rm"]
    assert rm_targets == ["cid_expired_old", "cid_expired_exact", "cid_already_gone"]

    # 2. docker rm -f 遭遇非 404 错误时抛出 SandboxError
    harness_err = _OfflineDockerHarness()
    harness_err.ps_stdout = b"cid_perm_err\t100\n"
    harness_err.fail_rm_error_cids.add("cid_perm_err")
    with pytest.raises(SandboxError, match="permission denied"):
        await cleanup_expired_containers(now=200.0, process_runner=harness_err)

    # 3. docker ps 失败抛出 SandboxError
    harness_ps_fail = _OfflineDockerHarness()
    harness_ps_fail.ps_returncode = 1
    harness_ps_fail.ps_stderr = b"Cannot connect to the Docker daemon"
    with pytest.raises(SandboxError, match="Cannot connect"):
        await cleanup_expired_containers(now=200.0, process_runner=harness_ps_fail)

    # 4. check_docker_available 探测逻辑
    async def _ok_version(*_a: Any, **_kw: Any) -> AsyncProcessHandle:
        return _StaticMockProcess(returncode=0, stdout=b"27.3.1\n")

    async def _empty_version(*_a: Any, **_kw: Any) -> AsyncProcessHandle:
        return _StaticMockProcess(returncode=0, stdout=b"   \n")

    async def _fail_version(*_a: Any, **_kw: Any) -> AsyncProcessHandle:
        raise FileNotFoundError("docker not installed")

    assert await check_docker_available(process_runner=_ok_version) is True
    assert await check_docker_available(process_runner=_empty_version) is False
    assert await check_docker_available(process_runner=_fail_version) is False


# ===========================================================================
# 第四部分：AC5 — src/sandbox/tools.py 与 Runner / RiskTieredToolGuardrail 联调
# ===========================================================================


async def test_ac5_create_sandbox_tools_metadata_and_validation(tmp_path: Path) -> None:
    """验证 3 个沙箱 `ToolSpec` 的风险等级、幂等属性、strict schema 与参数校验。"""
    harness = _OfflineDockerHarness()
    sandbox = DockerSandbox(process_runner=harness)

    with pytest.raises(ValueError):
        create_sandbox_tools(sandbox, max_timeout_sec=0)
    with pytest.raises(ValueError):
        create_sandbox_tools(sandbox, max_timeout_sec=True)

    tools = create_sandbox_tools(sandbox, bind_snapshot=True, max_timeout_sec=60)
    by_name = {t.name: t for t in tools}
    assert list(by_name.keys()) == ["sandbox_exec", "sandbox_read_file", "sandbox_write_file"]

    assert by_name["sandbox_exec"].risk == "exec_sandbox"
    assert by_name["sandbox_exec"].idempotency == "non_idempotent"
    assert by_name["sandbox_exec"].strict_json_schema is True

    assert by_name["sandbox_read_file"].risk == "read_only"
    assert by_name["sandbox_read_file"].idempotency == "idempotent"
    assert by_name["sandbox_read_file"].strict_json_schema is True

    assert by_name["sandbox_write_file"].risk == "write_local"
    assert by_name["sandbox_write_file"].idempotency == "idempotent"
    assert by_name["sandbox_write_file"].strict_json_schema is True

    # 超出 [1, max_timeout_sec] 的 timeout_sec 必须抛出 ValueError
    await sandbox.start("run_tool_val", str(tmp_path))
    try:
        snap = RunSnapshot(run_id="run_tool_val", root_agent="A", active_agent="A", messages=[])
        dummy_agent = Agent(name="A", instructions="test", model="mock")
        ctx = TurnContext(snapshot=snap, agent=dummy_agent, config=RunConfig())
        with pytest.raises(ValueError):
            await by_name["sandbox_exec"].handler({"cmd": "echo hi", "timeout_sec": 0}, ctx)
        with pytest.raises(ValueError):
            await by_name["sandbox_exec"].handler({"cmd": "echo hi", "timeout_sec": 61}, ctx)
    finally:
        await sandbox.destroy()


class _ScriptedSandboxAgentProvider:
    """脚本化离线 `ModelProvider`：按预设轮次产出工具调用与最终回答，覆盖护栏拦截与自愈。"""

    def __init__(self, turns: list[list[ModelChunk]]) -> None:
        self._turns = turns
        self._idx = 0
        self.seen_messages: list[list[Message]] = []

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        del tools, model, temperature, response_format
        self.seen_messages.append(list(messages))
        chunks = self._turns[self._idx]
        self._idx += 1
        for chunk in chunks:
            yield chunk


async def test_ac5_runner_guardrails_snapshot_binding_and_self_healing(tmp_path: Path) -> None:
    """端到端联调 `Runner` + `RiskTieredToolGuardrail` + `create_sandbox_tools(bind_snapshot=True)`。"""
    harness = _OfflineDockerHarness()
    trace_path = tmp_path / "trace_ac5.jsonl"

    async with DockerSandbox(process_runner=harness) as sandbox:
        cid = await sandbox.start("run_ac5_e2e", str(tmp_path))
        assert sandbox.dirs is not None
        (sandbox.dirs.uploads_dir / "data.txt").write_text("42", encoding="utf-8")

        calc_cmd = _py_cmd(
            "import pathlib; v = int(pathlib.Path('../uploads/data.txt').read_text(encoding='utf-8')); print(v * 2)"
        )

        # Turn 1：触发高危命令拦截（rm -rf /）与 uploads 写拦截（RiskTieredToolGuardrail）
        # Turn 2：模型自愈，读取 uploads/data.txt 并执行安全计算命令
        # Turn 3：将计算结果写入 outputs/answer.txt
        # Turn 4：输出最终答复
        turns: list[list[ModelChunk]] = [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_danger_cmd",
                    tool_name="sandbox_exec",
                    arguments_delta=json.dumps({"cmd": "rm -rf /", "timeout_sec": 5}),
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="call_ro_write",
                    tool_name="sandbox_write_file",
                    arguments_delta=json.dumps({"rel_path": "uploads/hack.txt", "content": "bad"}),
                ),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=20, completion_tokens=10, total_tokens=30)),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_read_ok",
                    tool_name="sandbox_read_file",
                    arguments_delta=json.dumps({"rel_path": "uploads/data.txt"}),
                ),
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=1,
                    tool_call_id="call_exec_ok",
                    tool_name="sandbox_exec",
                    arguments_delta=json.dumps({"cmd": calc_cmd, "timeout_sec": 10}),
                ),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=30, completion_tokens=12, total_tokens=42)),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_write_out",
                    tool_name="sandbox_write_file",
                    arguments_delta=json.dumps({"rel_path": "outputs/answer.txt", "content": "answer=84"}),
                ),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=40, completion_tokens=10, total_tokens=50)),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(kind="text_delta", text="Done: answer=84"),
                ModelChunk(kind="usage", usage=TokenUsage(prompt_tokens=50, completion_tokens=8, total_tokens=58)),
                ModelChunk(kind="done"),
            ],
        ]

        provider = _ScriptedSandboxAgentProvider(turns)
        tools = create_sandbox_tools(sandbox, bind_snapshot=True)
        agent = Agent(
            name="SandboxAgent",
            instructions="Work safely in sandbox.",
            model="offline-mock",
            tools=tools,
            tool_guardrails=[RiskTieredToolGuardrail(readonly_paths=("/sandbox/uploads", "uploads"))],
        )
        # 验证 Agent 保持严格无状态（未挂载 sandbox 实例字段）
        assert not hasattr(agent, "sandbox")

        tracer = JsonlTracer(log_path=trace_path)
        runner = Runner(provider, tracer=tracer)
        snapshot = await runner.run(agent, "Compute answer", run_id="run_ac5_e2e")

        assert snapshot.status == "completed"
        assert snapshot.messages[-1].role == "assistant"
        assert snapshot.messages[-1].content == "Done: answer=84"
        # bind_snapshot=True 自动同步纯 JSON 路径与容器 ID
        assert snapshot.sandbox_workspace_dir == str(sandbox.dirs.run_root)
        assert snapshot.sandbox_container_id == cid

        # 验证高危命令与 uploads 写入均被护栏拦截且未真正触达 docker exec / uploads 文件系统
        assert not (sandbox.dirs.uploads_dir / "hack.txt").exists()
        tool_msgs = {m.tool_call_id: (m.content or "") for m in snapshot.messages if m.role == "tool"}
        assert "Blocked dangerous shell command" in tool_msgs["call_danger_cmd"]
        assert "read-only path" in tool_msgs["call_ro_write"]
        assert tool_msgs["call_read_ok"] == "42"
        assert json.loads(tool_msgs["call_exec_ok"])["stdout"].strip() == "84"
        assert json.loads(tool_msgs["call_write_out"]) == {
            "status": "ok",
            "rel_path": "outputs/answer.txt",
            "bytes_written": 9,
        }
        assert await sandbox.read_file("outputs/answer.txt") == "answer=84"

        # 额外验证第二道防线：即使使用默认 RiskTieredToolGuardrail()（仅保护 /sandbox/uploads），
        # sandbox_write_file("uploads/bypass.txt", ...) 仍会被 path_guard 拦截并作为 Tool error 回填模型
        turns_layer2: list[list[ModelChunk]] = [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_pg_block",
                    tool_name="sandbox_write_file",
                    arguments_delta=json.dumps({"rel_path": "uploads/bypass.txt", "content": "nope"}),
                ),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(kind="text_delta", text="Handled path_guard denial"),
                ModelChunk(kind="done"),
            ],
        ]
        agent_l2 = Agent(
            name="Layer2Agent",
            instructions="Test path_guard fallback.",
            model="offline-mock",
            tools=create_sandbox_tools(sandbox, bind_snapshot=True),
            tool_guardrails=[RiskTieredToolGuardrail()],
        )
        snap_l2 = await Runner(_ScriptedSandboxAgentProvider(turns_layer2)).run(agent_l2, "Try write uploads")
        assert snap_l2.status == "completed"
        l2_tool_msg = next(m.content or "" for m in snap_l2.messages if m.tool_call_id == "call_pg_block")
        assert "uploads" in l2_tool_msg.lower()
        assert not (sandbox.dirs.uploads_dir / "bypass.txt").exists()


async def test_ac5_bind_snapshot_false_and_ctx_cancel_event_passthrough(tmp_path: Path) -> None:
    """验证 `bind_snapshot=False` 不修改快照字段，以及 `Runner` 透传 `ctx.cancel_event` 杀容器进程树。"""
    harness = _OfflineDockerHarness()
    cfg = DockerSandboxConfig(execd_kill_grace_sec=0.2, host_cancel_grace_sec=2.0)

    async with DockerSandbox(config=cfg, process_runner=harness) as sandbox:
        await sandbox.start("run_ac5_cancel", str(tmp_path))
        assert sandbox.dirs is not None
        (sandbox.dirs.uploads_dir / "hello.txt").write_text("hi", encoding="utf-8")

        # 1. bind_snapshot=False 时 snapshot 沙箱字段保持 None
        turns_no_bind: list[list[ModelChunk]] = [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_r",
                    tool_name="sandbox_read_file",
                    arguments_delta=json.dumps({"rel_path": "uploads/hello.txt"}),
                ),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(kind="text_delta", text="read ok"),
                ModelChunk(kind="done"),
            ],
        ]
        agent_no_bind = Agent(
            name="NoBindAgent",
            instructions="Read file.",
            model="offline-mock",
            tools=create_sandbox_tools(sandbox, bind_snapshot=False),
        )
        snap_no_bind = await Runner(_ScriptedSandboxAgentProvider(turns_no_bind)).run(agent_no_bind, "go")
        assert snap_no_bind.status == "completed"
        assert snap_no_bind.sandbox_workspace_dir is None
        assert snap_no_bind.sandbox_container_id is None

        # 2. 通过 Runner 透传 cancel_event：运行长命令时触发 cancel_event.set()，立即取消并回收孙进程
        pid_file = sandbox.dirs.workspace_dir / "runner_cancel.pid"
        sleeper = sandbox.dirs.workspace_dir / "runner_sleeper.py"
        sleeper.write_text(
            "import pathlib, subprocess, sys, time\n"
            "child = subprocess.Popen([sys.executable, '-c', 'import time; time.sleep(30)'])\n"
            f"pathlib.Path({str(pid_file)!r}).write_text(str(child.pid), encoding='utf-8')\n"
            "time.sleep(30)\n",
            encoding="utf-8",
        )
        cmd = (
            f'"{sys.executable}" "{sleeper}"'
            if sys.platform == "win32"
            else f"{shlex.quote(sys.executable)} {shlex.quote(str(sleeper))}"
        )

        turns_cancel: list[list[ModelChunk]] = [
            [
                ModelChunk(
                    kind="tool_call_delta",
                    tool_call_index=0,
                    tool_call_id="call_long_exec",
                    tool_name="sandbox_exec",
                    arguments_delta=json.dumps({"cmd": cmd, "timeout_sec": 30}),
                ),
                ModelChunk(kind="done"),
            ],
            [
                ModelChunk(kind="text_delta", text="should not reach"),
                ModelChunk(kind="done"),
            ],
        ]
        agent_cancel = Agent(
            name="CancelAgent",
            instructions="Run command.",
            model="offline-mock",
            tools=create_sandbox_tools(sandbox, bind_snapshot=True),
        )
        cancel_ev = asyncio.Event()
        run_task = asyncio.create_task(
            Runner(_ScriptedSandboxAgentProvider(turns_cancel)).run(
                agent_cancel,
                "start long command",
                run_id="run_ac5_cancel",
                config=RunConfig(tool_timeout_sec=30.0),
                cancel_event=cancel_ev,
            )
        )

        gc_pid = await _wait_for_pid_file(pid_file, timeout_sec=4.0)
        cancel_ev.set()
        cancelled_snap = await asyncio.wait_for(run_task, timeout=10.0)
        assert cancelled_snap.status == "cancelled"
        assert await _wait_until_pid_dead(gc_pid, timeout_sec=3.0)


# ===========================================================================
# 第五部分：AC6 — 真机 Docker 集成测试（显式 skipif 透明门禁）
# ===========================================================================


@pytest.mark.skipif(not _DOCKER_READY, reason="Docker Desktop daemon is not running")
async def test_ac6_real_docker_isolation_symlink_cancel_recreate_and_cleanup(tmp_path: Path) -> None:
    """真机 Docker 容器集成测试：验证零阻塞、只读隔离、容器 symlink 宿主机拦截、超时/取消、卷续跑与零残留。"""
    cfg = DockerSandboxConfig(label_prefix="agent_runtime_qa_test", execd_kill_grace_sec=0.3)

    async with DockerSandbox(config=cfg) as sandbox:
        cid1 = await sandbox.start("qa_real_docker_01", str(tmp_path))
        assert sandbox.dirs is not None
        (sandbox.dirs.uploads_dir / "seed.txt").write_text("seed_payload", encoding="utf-8")

        # 1. 事件循环零阻塞心跳验证
        ticks = 0

        async def _heartbeat() -> None:
            nonlocal ticks
            for _ in range(10):
                await asyncio.sleep(0.03)
                ticks += 1

        hb_task = asyncio.create_task(_heartbeat())
        res = await sandbox.exec_cmd("python3 -c \"import time; time.sleep(0.35); print('ok')\"", timeout_sec=10)
        await hb_task
        assert res.exit_code == 0
        assert res.stdout.strip() == "ok"
        assert ticks >= 5

        # 2. 容器内 /sandbox/uploads 为 :ro 只读挂载
        ro_res = await sandbox.exec_cmd("touch /sandbox/uploads/denied.txt", timeout_sec=10)
        assert ro_res.exit_code != 0

        # 3. 攻防实测：容器内创建指向 /etc/passwd 的符号链接，宿主机 read_file 必须 100% 拦截
        ln_res = await sandbox.exec_cmd("ln -s /etc/passwd /sandbox/workspace/evil_link", timeout_sec=10)
        assert ln_res.exit_code == 0
        with pytest.raises(SandboxPathError):
            await sandbox.read_file("workspace/evil_link")

        # 4. 超时与 cancel_event 终止容器内进程树
        timeout_res = await sandbox.exec_cmd("sleep 20", timeout_sec=1)
        assert timeout_res.timed_out is True
        assert timeout_res.exit_code == 124

        cancel_ev = asyncio.Event()
        exec_task = asyncio.create_task(sandbox.exec_cmd("sleep 20", timeout_sec=20, cancel_event=cancel_ev))
        await asyncio.sleep(0.25)
        cancel_ev.set()
        cancel_res = await asyncio.wait_for(exec_task, timeout=10.0)
        assert cancel_res.cancelled is True
        assert cancel_res.exit_code == 130

        # 5. recreate() 崩溃重建卷续跑
        await sandbox.write_file("workspace/checkpoint.txt", "docker_recreate_ok")
        cid2 = await sandbox.recreate()
        assert cid2 != cid1
        assert await sandbox.read_file("workspace/checkpoint.txt") == "docker_recreate_ok"

    # 6. 退出上下文后无残留受管容器
    ps_out = subprocess.run(
        ["docker", "ps", "-aq", "--filter", f"label={cfg.label_prefix}.managed=true"],
        stdin=subprocess.DEVNULL,
        capture_output=True,
        timeout=10.0,
        check=False,
    )
    assert ps_out.returncode == 0
    assert ps_out.stdout.decode("utf-8", errors="replace").strip() == ""
