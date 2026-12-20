"""容器内独立零依赖命令执行守护脚本（借鉴 OpenSandbox `execd` 执行面解耦设计）。

架构位置与红线约束：
  - 本文件以 `-v <host>/execd.py:/sandbox/_execd.py:ro` 只读挂载进干净容器运行，
    亦可在 Windows 宿主机以 `sys.executable src/sandbox/execd.py` 直接拉起做离线实测。
  - **强红线**：仅允许导入 Python 3.12 标准库，严禁任何第三方库或 `src.*` 导入。

核心并发与安全不变量：
  1. Per-Exec JSON-Lines 协议：首行经 `stdin` 读取启动参数帧后保持 `stdin` 开启，实时以
     JSON-Lines 经 `stdout` 逐帧回传输出，退出前必输出终态 `{"type": "exit", ...}` 帧。
  2. 防 OOM 与防死锁：对子进程 `stdout`/`stderr` 采用固定 4 KiB 块读 + 增量 UTF-8 解码，
     达到 `max_output_bytes` 后立即停止缓冲并继续排空管道直至 EOF，彻底规避无换行巨型输出与管道写满死锁。
  3. 进程树强杀：`stdin` 收到 `{"action": "cancel"}`、宿主机断连触发 `stdin` EOF 或触达 `timeout_sec` 时，
     立即对整个子进程组执行 `SIGTERM -> grace -> SIGKILL`（Windows 降级 `taskkill /T -> /T /F`），消灭孤儿进程。
"""

from __future__ import annotations

import codecs
import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from typing import IO, Any

# 默认单次命令超时秒数、合并输出字节上限（128 KiB）、强杀宽限秒数与单次块读大小（4 KiB）
DEFAULT_TIMEOUT_SEC: float = 30.0
DEFAULT_MAX_OUTPUT_BYTES: int = 131_072
DEFAULT_KILL_GRACE_SEC: float = 1.0
READ_CHUNK_BYTES: int = 4096


def _is_finite_number(value: object) -> bool:
    """判断对象是否为非布尔的有限整数或浮点数（避免引入额外模块）。

    Args:
        value: 待校验的任意 JSON 解析值。

    Returns:
        为有限 `int`/`float` 且非 `bool` 时返回 `True`，否则返回 `False`。
    """
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return False
    num = float(value)
    return num == num and num != float("inf") and num != float("-inf")


def spawn_command(cmd: str, *, cwd: str | None = None) -> subprocess.Popen[bytes]:
    """跨平台在独立进程组中启动子命令，并强制隔离 `stdin`。

    - POSIX（Linux/macOS 容器及宿主机）：使用 `["/bin/sh", "-c", cmd]` 配合 `start_new_session=True`，
      确保子进程成为独立进程组组长（`pgid == proc.pid`），便于后续 `os.killpg` 整树回收。
    - Windows（离线单测降级路径）：使用 `cmd.exe /d /s /c "{cmd}"` 配合 `CREATE_NEW_PROCESS_GROUP`。

    Args:
        cmd: 待执行的 Shell 命令字符串。
        cwd: 可选子进程工作目录；为 `None` 时继承当前工作目录。

    Returns:
        已启动的二进制流 `subprocess.Popen[bytes]` 句柄（`stdin` 固定为 `DEVNULL`）。
    """
    if sys.platform == "win32":
        comspec = os.environ.get("COMSPEC", "cmd.exe")
        # `/s` 保证稳定剥离外层双引号，兼容含嵌套双引号的 Python 单行命令
        cmdline = f'"{comspec}" /d /s /c "{cmd}"'
        return subprocess.Popen(
            cmdline,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            cwd=cwd,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP,
        )

    return subprocess.Popen(
        ["/bin/sh", "-c", cmd],
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        cwd=cwd,
        start_new_session=True,
    )


def terminate_process_tree(
    proc: subprocess.Popen[bytes],
    *,
    grace_sec: float = DEFAULT_KILL_GRACE_SEC,
) -> None:
    """优雅终止并升级强杀整个子进程树，彻底消灭容器与宿主机孤儿/僵尸进程。

    - POSIX：`os.killpg(proc.pid, SIGTERM)` → 等待 `grace_sec` → `os.killpg(proc.pid, SIGKILL)` → `wait`。
    - Windows：`taskkill /PID <pid> /T` 温和尝试 → 等待 `min(grace_sec, 0.5)` →
      仍存活则 `taskkill /PID <pid> /T /F`（失败回退 `proc.kill()`）→ `wait`。

    Args:
        proc: 由 `spawn_command` 启动的子进程句柄。
        grace_sec: 优雅终止信号后等待升级强杀的宽限秒数（`>= 0`）。
    """
    effective_grace = max(0.0, float(grace_sec))

    if sys.platform == "win32":
        if proc.poll() is None:
            # 1. 温和尝试按进程树终止，给子进程机会清理退出
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                subprocess.run(
                    ["taskkill", "/PID", str(proc.pid), "/T"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=2.0,
                    check=False,
                )
            wait_sec = min(effective_grace, 0.5)
            if wait_sec > 0.0 and proc.poll() is None:
                with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                    proc.wait(timeout=wait_sec)

        # 2. 仍存活时升级 `taskkill /T /F` 强制清空整棵子进程树，失败回退 `proc.kill()`
        if proc.poll() is None:
            killed_via_taskkill = False
            with contextlib.suppress(OSError, subprocess.SubprocessError):
                res = subprocess.run(
                    ["taskkill", "/PID", str(proc.pid), "/T", "/F"],
                    stdin=subprocess.DEVNULL,
                    stdout=subprocess.DEVNULL,
                    stderr=subprocess.DEVNULL,
                    timeout=3.0,
                    check=False,
                )
                killed_via_taskkill = res.returncode == 0
            if not killed_via_taskkill and proc.poll() is None:
                with contextlib.suppress(OSError):
                    proc.kill()
            with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                proc.wait(timeout=2.0)
        return

    # POSIX：因 start_new_session=True，子进程 PID 即为其进程组 PGID
    pgid = proc.pid
    try:
        os.killpg(pgid, signal.SIGTERM)
    except ProcessLookupError:
        # 整个进程组已退出，直接回收可能残留的僵尸主进程
        if proc.poll() is None:
            with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                proc.wait(timeout=2.0)
        return
    except OSError:
        with contextlib.suppress(OSError):
            proc.terminate()

    if proc.poll() is None:
        if effective_grace > 0.0:
            with contextlib.suppress(subprocess.TimeoutExpired, OSError):
                proc.wait(timeout=effective_grace)
    else:
        # 主子进程已退出但可能存在占住管道的同组后台孤儿，短暂等待后升级 SIGKILL
        orphan_deadline = time.monotonic() + min(effective_grace, 0.3)
        while time.monotonic() < orphan_deadline:
            try:
                os.killpg(pgid, 0)
            except ProcessLookupError:
                return
            except OSError:
                break
            time.sleep(0.02)

    # 无论主子进程是否刚退出，向整个进程组补发 SIGKILL 彻底消灭忽略 SIGTERM 的孙进程
    with contextlib.suppress(ProcessLookupError, PermissionError, OSError):
        os.killpg(pgid, signal.SIGKILL)

    if proc.poll() is None:
        with contextlib.suppress(OSError):
            proc.kill()
        with contextlib.suppress(subprocess.TimeoutExpired, OSError):
            proc.wait(timeout=2.0)


def _parse_launch_frame(raw_line: bytes) -> tuple[str, str | None, float, int, float]:
    """解析并校验宿主机发送的首行启动 JSON 帧。

    Args:
        raw_line: 从 `sys.stdin.buffer.readline()` 读取的原始字节行。

    Returns:
        校验通过的 `(cmd, cwd, timeout_sec, max_output_bytes, kill_grace_sec)` 五元组。

    Raises:
        ValueError: 首行为空、非合法 JSON 对象或任一参数类型/范围不合法时抛出。
    """
    if not raw_line:
        raise ValueError("execd: missing launch JSON frame on stdin.")
    try:
        decoded = raw_line.decode("utf-8")
        req = json.loads(decoded)
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ValueError(f"execd: invalid launch JSON frame: {exc}") from exc

    if not isinstance(req, dict):
        raise ValueError("execd: launch JSON frame must be a JSON object.")

    cmd = req.get("cmd")
    if not isinstance(cmd, str) or not cmd.strip():
        raise ValueError("execd: 'cmd' must be a non-empty string.")

    cwd = req.get("cwd")
    if cwd is not None and (not isinstance(cwd, str) or not cwd.strip()):
        raise ValueError("execd: 'cwd' must be a non-empty string or null.")

    raw_timeout = req.get("timeout_sec", DEFAULT_TIMEOUT_SEC)
    if not _is_finite_number(raw_timeout) or float(raw_timeout) <= 0.0:
        raise ValueError("execd: 'timeout_sec' must be a finite number > 0.")
    timeout_sec = float(raw_timeout)

    raw_max_bytes = req.get("max_output_bytes", DEFAULT_MAX_OUTPUT_BYTES)
    if isinstance(raw_max_bytes, bool) or not isinstance(raw_max_bytes, int) or raw_max_bytes < 0:
        raise ValueError("execd: 'max_output_bytes' must be an integer >= 0.")
    max_output_bytes = raw_max_bytes

    raw_grace = req.get("kill_grace_sec", DEFAULT_KILL_GRACE_SEC)
    if not _is_finite_number(raw_grace) or float(raw_grace) < 0.0:
        raise ValueError("execd: 'kill_grace_sec' must be a finite number >= 0.")
    kill_grace_sec = float(raw_grace)

    return cmd, cwd, timeout_sec, max_output_bytes, kill_grace_sec


def run_execd() -> int:
    """`execd.py` 主入口：读取启动帧、并发流式转发输出、监听超时与取消并回收进程树。

    协议约定：
      - 任何参数错误或启动失败均会先发一条 `stderr` 诊断帧再发 `exit_code=2` 终态帧，
        并让 `execd.py` 自身以返回码 `0` 退出，以便宿主机区分业务启动错误与 Docker 故障。
      - 命令正常退出返回 `proc.returncode`；超时返回 `exit_code=124, timed_out=True`；
        收到 `{"action": "cancel"}` 或 `stdin` EOF 返回 `exit_code=130, cancelled=True`。

    Returns:
        进程退出码（协议受控退出恒返回 `0`）。
    """
    entry_started_at = time.monotonic()
    # 写锁：串行化多线程向 sys.stdout.buffer 写入 JSON-Lines，防止帧交错损坏 JSON
    write_lock = threading.Lock()

    def _emit_frame(frame: dict[str, Any]) -> None:
        payload = (json.dumps(frame, ensure_ascii=False, separators=(",", ":")) + "\n").encode("utf-8")
        with write_lock:
            try:
                sys.stdout.buffer.write(payload)
                sys.stdout.buffer.flush()
            except OSError:
                # 宿主机关闭 stdout 读端后忽略写错，确保后台清理流程正常完成
                pass

    def _emit_error_and_exit(message: str, started_at: float) -> int:
        text = message if message.endswith("\n") else f"{message}\n"
        _emit_frame({"stream": "stderr", "data": text})
        elapsed_ms = round((time.monotonic() - started_at) * 1000.0, 3)
        _emit_frame(
            {
                "type": "exit",
                "exit_code": 2,
                "timed_out": False,
                "cancelled": False,
                "truncated": False,
                "duration_ms": elapsed_ms,
            }
        )
        return 0

    # 1. 读取首行启动 JSON 帧（优先通过底层 fd 读取，规避 Windows 退出期 BufferedReader 竞态崩溃）
    stdin_fd: int | None = None
    with contextlib.suppress(AttributeError, OSError, ValueError):
        stdin_fd = sys.stdin.buffer.fileno()

    stdin_pending = bytearray()
    try:
        if stdin_fd is None:
            raw_launch = sys.stdin.buffer.readline()
        else:
            raw_launch = b""
            while True:
                nl_idx = stdin_pending.find(b"\n")
                if nl_idx != -1:
                    raw_launch = bytes(stdin_pending[: nl_idx + 1])
                    del stdin_pending[: nl_idx + 1]
                    break
                chunk = os.read(stdin_fd, READ_CHUNK_BYTES)
                if not chunk:
                    raw_launch = bytes(stdin_pending)
                    stdin_pending.clear()
                    break
                stdin_pending.extend(chunk)
    except OSError as exc:
        return _emit_error_and_exit(f"execd: failed to read launch frame: {exc}", entry_started_at)

    try:
        cmd, cwd, timeout_sec, max_output_bytes, kill_grace_sec = _parse_launch_frame(raw_launch)
    except ValueError as exc:
        return _emit_error_and_exit(str(exc), entry_started_at)

    # 2. 在独立进程组内拉起命令
    cmd_started_at = time.monotonic()
    try:
        proc = spawn_command(cmd, cwd=cwd)
    except OSError as exc:
        return _emit_error_and_exit(f"execd: failed to spawn command: {exc}", cmd_started_at)

    # 共享字节预算状态（由 budget_lock 保护，stdout 与 stderr 合并计数）
    budget_lock = threading.Lock()
    emitted_bytes = 0
    truncated = False

    # 并发调度同步事件：cancel_requested / proc_exited / finished_event / wake_event
    cancel_requested = threading.Event()
    proc_exited = threading.Event()
    finished_event = threading.Event()
    wake_event = threading.Event()

    def _pump_stream(stream_name: str, pipe: IO[bytes] | None) -> None:
        """按 4 KiB 块读取单个管道并做增量 UTF-8 解码与字节预算截断。"""
        nonlocal emitted_bytes, truncated
        if pipe is None:
            return
        # 增量 UTF-8 解码器确保中文等多字节字符跨越 4 KiB 边界时零乱码
        decoder = codecs.getincrementaldecoder("utf-8")(errors="replace")
        local_truncated = False
        try:
            while True:
                raw = pipe.read(READ_CHUNK_BYTES)
                if not raw:
                    break
                if local_truncated:
                    # 截断后继续消费丢弃直至 EOF，防止子进程写满 OS 管道死锁
                    continue

                hit_limit_now = False
                with budget_lock:
                    remaining = max_output_bytes - emitted_bytes
                    if remaining <= 0:
                        truncated = True
                        local_truncated = True
                        continue
                    if len(raw) > remaining:
                        chunk_to_decode = raw[:remaining]
                        emitted_bytes += remaining
                        truncated = True
                        local_truncated = True
                        hit_limit_now = True
                    else:
                        chunk_to_decode = raw
                        emitted_bytes += len(raw)

                text = decoder.decode(chunk_to_decode, final=hit_limit_now)
                if text:
                    _emit_frame({"stream": stream_name, "data": text})
        except OSError:
            pass
        finally:
            if not local_truncated:
                tail = decoder.decode(b"", final=True)
                if tail:
                    _emit_frame({"stream": stream_name, "data": tail})
            with contextlib.suppress(OSError):
                pipe.close()

    def _watch_stdin() -> None:
        """守护线程监听 stdin 取消控制帧与 EOF（宿主机断连），即时触发进程树终止。"""

        def _handle_control_line(line: bytes) -> bool:
            try:
                msg = json.loads(line.decode("utf-8", errors="replace"))
            except json.JSONDecodeError:
                return False
            if isinstance(msg, dict) and msg.get("action") == "cancel":
                cancel_requested.set()
                wake_event.set()
                return True
            return False

        if stdin_fd is None:
            while not finished_event.is_set():
                try:
                    line = sys.stdin.buffer.readline()
                except OSError:
                    if not finished_event.is_set():
                        cancel_requested.set()
                        wake_event.set()
                    return
                if not line:
                    if not finished_event.is_set():
                        cancel_requested.set()
                        wake_event.set()
                    return
                if _handle_control_line(line):
                    return
            return

        # 直接通过底层 os.read 监听 fd，彻底规避 Windows 解释器退出时 BufferedReader 访问冲突（0xC0000005）
        while not finished_event.is_set():
            while True:
                nl_idx = stdin_pending.find(b"\n")
                if nl_idx == -1:
                    break
                line = bytes(stdin_pending[: nl_idx + 1])
                del stdin_pending[: nl_idx + 1]
                if _handle_control_line(line):
                    return
            try:
                chunk = os.read(stdin_fd, READ_CHUNK_BYTES)
            except OSError:
                if not finished_event.is_set():
                    cancel_requested.set()
                    wake_event.set()
                return
            if not chunk:
                # 宿主机关闭 stdin 或异常断开 -> 等同于取消信号
                if stdin_pending and _handle_control_line(bytes(stdin_pending)):
                    return
                if not finished_event.is_set():
                    cancel_requested.set()
                    wake_event.set()
                return
            stdin_pending.extend(chunk)

    def _wait_proc() -> None:
        """轻量等待线程：子进程退出即唤醒主线程收口。"""
        try:
            proc.wait()
        finally:
            proc_exited.set()
            wake_event.set()

    # 3. 并行拉起输出读取、进程等待与 stdin 控制监听线程
    stdout_thread = threading.Thread(
        target=_pump_stream,
        args=("stdout", proc.stdout),
        name="execd-stdout",
        daemon=True,
    )
    stderr_thread = threading.Thread(
        target=_pump_stream,
        args=("stderr", proc.stderr),
        name="execd-stderr",
        daemon=True,
    )
    wait_thread = threading.Thread(target=_wait_proc, name="execd-wait", daemon=True)
    stdin_thread = threading.Thread(target=_watch_stdin, name="execd-stdin", daemon=True)

    stdout_thread.start()
    stderr_thread.start()
    wait_thread.start()
    stdin_thread.start()

    # 4. 主循环按取消优先 > 正常退出 > 超时收口，避免唤醒丢失竞态
    deadline = cmd_started_at + timeout_sec
    timed_out = False
    cancelled = False

    while True:
        if cancel_requested.is_set() and not proc_exited.is_set():
            cancelled = True
            terminate_process_tree(proc, grace_sec=kill_grace_sec)
            break

        if proc_exited.is_set():
            break

        remaining = deadline - time.monotonic()
        if remaining <= 0.0:
            if not proc_exited.is_set():
                timed_out = True
                terminate_process_tree(proc, grace_sec=kill_grace_sec)
            break

        wake_event.clear()
        # 二次检查：防止 clear() 与后台线程 set() 交错造成丢失唤醒
        if proc_exited.is_set() or cancel_requested.is_set():
            continue
        wake_event.wait(timeout=remaining)

    finished_event.set()

    # 5. 排空输出线程；若后台孤儿进程占住 stdout/stderr 不释放，立即清理同组孤儿防挂死
    drain_budget = 1.0 if cancelled or timed_out else min(2.0, max(0.5, deadline - time.monotonic()))
    drain_deadline = time.monotonic() + drain_budget
    for reader in (stdout_thread, stderr_thread):
        left = max(0.0, drain_deadline - time.monotonic())
        reader.join(timeout=left)

    if stdout_thread.is_alive() or stderr_thread.is_alive():
        terminate_process_tree(proc, grace_sec=min(kill_grace_sec, 0.5))
        for reader in (stdout_thread, stderr_thread):
            reader.join(timeout=1.0)
        if stdout_thread.is_alive() and proc.stdout is not None:
            with contextlib.suppress(OSError):
                proc.stdout.close()
        if stderr_thread.is_alive() and proc.stderr is not None:
            with contextlib.suppress(OSError):
                proc.stderr.close()

    wait_thread.join(timeout=1.0)

    # 6. 按确定性退出码约定输出终态 JSON 帧
    if cancelled:
        exit_code = 130
    elif timed_out:
        exit_code = 124
    else:
        exit_code = int(proc.returncode) if proc.returncode is not None else 1

    duration_ms = round((time.monotonic() - cmd_started_at) * 1000.0, 3)
    with budget_lock:
        is_truncated = truncated

    _emit_frame(
        {
            "type": "exit",
            "exit_code": exit_code,
            "timed_out": timed_out,
            "cancelled": cancelled,
            "truncated": is_truncated,
            "duration_ms": duration_ms,
        }
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(run_execd())
