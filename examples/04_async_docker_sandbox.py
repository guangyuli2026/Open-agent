"""Step 4 端到端演示：轻量异步 Docker 沙箱 + 路径守卫 + 真实 `execd.py` + 无状态 Agent / Runner。

运行方式（在仓库根目录执行）：
  - 零 Docker Daemon、零 API Key 离线模式（真实拉起本机 `src/sandbox/execd.py` 子进程）：
      python examples/04_async_docker_sandbox.py --offline
  - 真机 Docker 模式（自动检测 Docker Daemon；若 `.env` 已配置凭据则调用在线模型，否则用内置脚本模型驱动真机容器）：
      python examples/04_async_docker_sandbox.py
"""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import shlex
import sys
from collections.abc import AsyncIterator, Awaitable, Callable
from pathlib import Path
from typing import Any

from dotenv import load_dotenv

from src.core.protocols import ModelProvider, ToolGuardrail
from src.core.runner import Runner
from src.core.trace import JsonlTracer
from src.core.types import Agent, Message, ModelChunk, RunConfig, TokenUsage
from src.providers.openai_compat import OpenAICompatibleProvider
from src.sandbox import (
    CONTAINER_SANDBOX_ROOT,
    AsyncProcessHandle,
    DockerSandbox,
    DockerSandboxConfig,
    SandboxPathError,
    check_docker_available,
    create_sandbox_tools,
)

# 可选联动 Step 2 的 RiskTieredToolGuardrail（未合入或独立运行时平滑降级）
try:
    from src.core.guardrails import RiskTieredToolGuardrail
except ImportError:  # pragma: no cover - 仅在未合入 Step 2 时触发
    RiskTieredToolGuardrail = None  # type: ignore[misc, assignment]

load_dotenv()


class _StaticBytesReader:
    """离线 Mock 进程用的最小异步字节读流（支持 `read` 与 `readline`）。"""

    def __init__(self, payload: bytes) -> None:
        self._buf = payload
        self._pos = 0

    async def read(self, n: int = -1) -> bytes:
        """按字节块返回剩余数据，耗尽后返回空字节串。"""
        if self._pos >= len(self._buf):
            return b""
        if n < 0:
            chunk = self._buf[self._pos :]
            self._pos = len(self._buf)
            return chunk
        chunk = self._buf[self._pos : self._pos + n]
        self._pos += len(chunk)
        return chunk

    async def readline(self) -> bytes:
        """按行返回剩余数据。"""
        if self._pos >= len(self._buf):
            return b""
        nl = self._buf.find(b"\n", self._pos)
        if nl == -1:
            chunk = self._buf[self._pos :]
            self._pos = len(self._buf)
            return chunk
        chunk = self._buf[self._pos : nl + 1]
        self._pos = nl + 1
        return chunk


class _StaticMockProcess:
    """离线拦截 `docker run/rm/ps` 用的最小 `AsyncProcessHandle` 桩。"""

    def __init__(self, returncode: int = 0, stdout: bytes = b"", stderr: bytes = b"") -> None:
        self._returncode = returncode
        self._stdout = _StaticBytesReader(stdout)
        self._stderr = _StaticBytesReader(stderr)

    @property
    def stdin(self) -> Any:
        return None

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
        return self._returncode

    def terminate(self) -> None:
        return None

    def kill(self) -> None:
        return None


class _CwdTranslatingStdin:
    """离线桥接包装器：将首行启动帧里的 `/sandbox/...` 容器路径映射为宿主机真实三分区目录。"""

    def __init__(self, inner: Any, host_zone_map: dict[str, Path]) -> None:
        self._inner = inner
        self._host_zone_map = host_zone_map
        self._translated_first = False

    def write(self, data: bytes) -> None:
        """拦截首行启动 JSON 帧转换 `cwd`，后续取消控制帧原样透传给真实 `execd.py`。"""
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
        self._inner.close()

    async def wait_closed(self) -> None:
        await self._inner.wait_closed()


class _BridgedExecdProcess:
    """将 `docker exec -i ... _execd.py` 透明路由到本机真实 `execd.py` 子进程的句柄包装。"""

    def __init__(self, proc: asyncio.subprocess.Process, host_zone_map: dict[str, Path]) -> None:
        self._proc = proc
        self._stdin = _CwdTranslatingStdin(proc.stdin, host_zone_map) if proc.stdin is not None else None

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


class _OfflineDockerBridgeRunner:
    """零 Docker Daemon 离线子进程路由器：模拟 `run/rm/ps`，并真实拉起本机 `src/sandbox/execd.py`。"""

    def __init__(self, execd_script: Path) -> None:
        self._execd_script = execd_script
        self._counter = 0
        # 模拟容器 ID -> 容器挂载前缀到宿主机三分区路径的映射表
        self._containers: dict[str, dict[str, Path]] = {}

    async def __call__(
        self,
        program: str,
        *args: str,
        stdin: int | None = None,
        stdout: int | None = None,
        stderr: int | None = None,
        limit: int = 10 * 1024 * 1024,
    ) -> AsyncProcessHandle:
        """拦截 Docker CLI 子命令，将 `docker exec` 桥接至本机真实 `execd.py`。"""
        del program
        if not args:
            return _StaticMockProcess(returncode=1, stderr=b"missing docker subcommand")

        subcmd = args[0]
        if subcmd == "run":
            self._counter += 1
            cid = f"offline-cid-{self._counter:04d}"
            zone_map: dict[str, Path] = {}
            idx = 0
            while idx < len(args):
                if args[idx] == "-v" and idx + 1 < len(args):
                    spec = args[idx + 1]
                    for zone in ("uploads", "workspace", "outputs"):
                        marker = f":{CONTAINER_SANDBOX_ROOT}/{zone}:"
                        if marker in spec:
                            host_part = spec.split(marker, 1)[0]
                            zone_map[f"{CONTAINER_SANDBOX_ROOT}/{zone}"] = Path(host_part)
                    idx += 2
                    continue
                idx += 1
            self._containers[cid] = zone_map
            return _StaticMockProcess(returncode=0, stdout=f"{cid}\n".encode())

        if subcmd == "rm":
            cid = args[-1]
            self._containers.pop(cid, None)
            return _StaticMockProcess(returncode=0, stdout=f"{cid}\n".encode())

        if subcmd == "ps":
            return _StaticMockProcess(returncode=0, stdout=b"")

        if subcmd == "exec":
            cid = args[2] if len(args) >= 3 else ""
            if cid not in self._containers:
                return _StaticMockProcess(
                    returncode=1,
                    stderr=f"Error response from daemon: No such container: {cid}\n".encode(),
                )
            real_proc = await asyncio.create_subprocess_exec(
                sys.executable,
                str(self._execd_script),
                stdin=stdin,
                stdout=stdout,
                stderr=stderr,
                limit=limit,
            )
            return _BridgedExecdProcess(real_proc, self._containers[cid])

        return _StaticMockProcess(returncode=1, stderr=f"unsupported offline command: {subcmd}\n".encode())


class _OfflineScriptedSandboxProvider:
    """零 API Key 离线脚本化 `ModelProvider`：编排「读 uploads → 执行脚本 → 写 outputs → 汇总」。"""

    def __init__(self, *, python_bin: str) -> None:
        self._python_bin = python_bin
        self._turn = 0
        self._computed_summary = ""

    async def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """按轮次驱动真实沙箱工具调用并汇总最终结果。"""
        del tools, model, temperature, response_format
        self._turn += 1

        if self._turn == 1:
            # 第 1 轮：只读加载 uploads/sample.csv
            yield ModelChunk(
                kind="tool_call_delta",
                tool_call_index=0,
                tool_call_id="call_sb_read",
                tool_name="sandbox_read_file",
                arguments_delta=json.dumps({"rel_path": "uploads/sample.csv"}),
            )
            yield ModelChunk(
                kind="usage",
                usage=TokenUsage(prompt_tokens=80, completion_tokens=18, total_tokens=98),
            )
            yield ModelChunk(kind="done")
            return

        if self._turn == 2:
            # 第 2 轮：在 workspace/ 目录执行真实 Python 脚本统计 ../uploads/sample.csv
            py_code = (
                "import csv, json, pathlib; "
                "rows = list(csv.DictReader(pathlib.Path('../uploads/sample.csv').open(encoding='utf-8'))); "
                "total = sum(int(r['qty']) * float(r['unit_price']) for r in rows); "
                "print(json.dumps({'items': len(rows), 'total_revenue': round(total, 2)}, ensure_ascii=False))"
            )
            if os.name == "nt" and self._python_bin != "python3":
                cmd = f'"{self._python_bin}" -c "{py_code}"'
            else:
                cmd = f"{self._python_bin} -c {shlex.quote(py_code)}"
            yield ModelChunk(
                kind="tool_call_delta",
                tool_call_index=0,
                tool_call_id="call_sb_exec",
                tool_name="sandbox_exec",
                arguments_delta=json.dumps({"cmd": cmd, "timeout_sec": 15}),
            )
            yield ModelChunk(
                kind="usage",
                usage=TokenUsage(prompt_tokens=120, completion_tokens=32, total_tokens=152),
            )
            yield ModelChunk(kind="done")
            return

        if self._turn == 3:
            # 第 3 轮：解析 sandbox_exec 返回结果并将交付报告写入 outputs/summary.txt
            exec_output = ""
            for msg in reversed(messages):
                if msg.role == "tool" and msg.name == "sandbox_exec" and msg.content:
                    exec_output = msg.content
                    break
            parsed_stdout = exec_output
            try:
                exec_json = json.loads(exec_output)
                parsed_stdout = str(exec_json.get("stdout", "")).strip()
            except json.JSONDecodeError:
                pass
            self._computed_summary = f"Sales Summary (computed in sandbox): {parsed_stdout}\n"
            yield ModelChunk(
                kind="tool_call_delta",
                tool_call_index=0,
                tool_call_id="call_sb_write",
                tool_name="sandbox_write_file",
                arguments_delta=json.dumps(
                    {
                        "rel_path": "outputs/summary.txt",
                        "content": self._computed_summary,
                    },
                    ensure_ascii=False,
                ),
            )
            yield ModelChunk(
                kind="usage",
                usage=TokenUsage(prompt_tokens=160, completion_tokens=28, total_tokens=188),
            )
            yield ModelChunk(kind="done")
            return

        # 第 4 轮：向用户输出简洁总结
        final_text = (
            "已完成沙箱隔离数据分析：\n"
            f"- 统计结果：{self._computed_summary.strip()}\n"
            "- 交付产物已写入 `outputs/summary.txt`。"
        )
        for idx in range(0, len(final_text), 24):
            yield ModelChunk(kind="text_delta", text=final_text[idx : idx + 24])
            await asyncio.sleep(0)
        yield ModelChunk(
            kind="usage",
            usage=TokenUsage(prompt_tokens=195, completion_tokens=36, total_tokens=231),
        )
        yield ModelChunk(kind="done")


async def _demonstrate_path_guard(sandbox: DockerSandbox) -> None:
    """演示宿主机 `path_guard` 对越界路径、绝对路径与 `uploads/` 写入的强拦截。"""
    print("\n=== 1. Path Guard Security Checks ===")
    blocked_cases: list[tuple[str, Callable[[], Awaitable[object]]]] = [
        ("read traversal '../etc/passwd'", lambda: sandbox.read_file("../etc/passwd")),
        ("read absolute '/etc/passwd'", lambda: sandbox.read_file("/etc/passwd")),
        ("write read-only 'uploads/tamper.txt'", lambda: sandbox.write_file("uploads/tamper.txt", "bad")),
    ]
    for label, coro_factory in blocked_cases:
        try:
            await coro_factory()
        except SandboxPathError as exc:
            print(f"  [BLOCKED] {label} -> {exc}")
        else:
            raise AssertionError(f"Expected SandboxPathError for {label}")


async def _run_agent_pipeline(
    sandbox: DockerSandbox,
    provider: ModelProvider,
    *,
    model: str,
    run_id: str,
    trace_path: Path,
) -> None:
    """使用 `create_sandbox_tools` + 无状态 `Agent` + `Runner.run_streamed()` 跑通分析交付链路。"""
    tool_guardrails: list[ToolGuardrail] = []
    if RiskTieredToolGuardrail is not None:
        tool_guardrails.append(
            RiskTieredToolGuardrail(readonly_paths=("/sandbox/uploads", "uploads"))
        )

    tools = create_sandbox_tools(sandbox, bind_snapshot=True)
    agent = Agent(
        name="SandboxAnalyst",
        instructions=(
            "You are a concise data analyst running inside an isolated Docker sandbox. "
            "Read uploads/sample.csv (read-only), compute total revenue via sandbox_exec in workspace/, "
            "and write the final summary to outputs/summary.txt."
        ),
        model=model,
        tools=tools,
        tool_guardrails=tool_guardrails,
    )

    tracer = JsonlTracer(log_path=trace_path)
    runner = Runner(provider, tracer=tracer)
    stream = runner.run_streamed(
        agent,
        "Please analyze uploads/sample.csv and save the summary to outputs/summary.txt.",
        run_id=run_id,
        config=RunConfig(tool_timeout_sec=30.0),
    )

    print("\n=== 2. Live Agent + Sandbox Stream Events ===")
    async for ev in stream.stream_events():
        if ev.kind == "turn_start":
            print(f"\n[Turn {ev.turn_index} | Agent={ev.agent}] ", end="", flush=True)
        elif ev.kind == "text_delta":
            print(ev.text, end="", flush=True)
        elif ev.kind == "tool_call_start" and ev.tool_call is not None:
            print(f"\n  -> tool call  : {ev.tool_call.name}({ev.tool_call.arguments_json})")
        elif ev.kind == "tool_call_output" and ev.tool_call is not None:
            print(f"  <- tool output: {ev.tool_output}")
        elif ev.kind == "run_end":
            print("\n\n=== 3. Snapshot & Trace Summary ===")
            print(f"Status                : {stream.snapshot.status} ({stream.snapshot.termination_reason})")
            print(f"Turns                 : {stream.snapshot.turn_count}")
            print(f"sandbox_workspace_dir : {stream.snapshot.sandbox_workspace_dir}")
            print(f"sandbox_container_id  : {stream.snapshot.sandbox_container_id}")
            print(f"Trace Stats           : {tracer.summarize()}")
            print(f"Trace JSONL           : {trace_path}")


async def _run_offline_demo() -> None:
    """零 Docker Daemon、零 API Key 离线端到端演示（桥接真实 `src/sandbox/execd.py`）。"""
    workspace_root = Path(".runtime_data/examples/step4_sandbox_offline")
    trace_path = Path(".runtime_data/examples/step4_sandbox_offline_trace.jsonl")
    run_id = "demo_step4_offline"

    cfg = DockerSandboxConfig()
    bridge = _OfflineDockerBridgeRunner(cfg.resolve_execd_host_path())

    async with DockerSandbox(config=cfg, process_runner=bridge) as sandbox:
        cid = await sandbox.start(run_id=run_id, workspace_root=str(workspace_root))
        assert sandbox.dirs is not None
        print("=== Step 4 Async Docker Sandbox Demo (OFFLINE mode + real execd.py) ===")
        print(f"Run Root     : {sandbox.dirs.run_root}")
        print(f"Container ID : {cid}")

        # 宿主机预置只读输入数据 uploads/sample.csv
        sample_csv = "item,qty,unit_price\nwidget_a,3,12.5\nwidget_b,2,25.0\nwidget_c,5,4.0\n"
        (sandbox.dirs.uploads_dir / "sample.csv").write_text(sample_csv, encoding="utf-8")

        await _demonstrate_path_guard(sandbox)

        provider = _OfflineScriptedSandboxProvider(python_bin=sys.executable)
        await _run_agent_pipeline(
            sandbox,
            provider,
            model="offline-scripted",
            run_id=run_id,
            trace_path=trace_path,
        )

    # 退出上下文后容器已销毁，但宿主机三分区产物依然持久化可读
    delivered = await sandbox.read_file("outputs/summary.txt")
    print("\n=== 4. Persistent Output After Container Destroy ===")
    print(f"is_running={sandbox.is_running} | outputs/summary.txt -> {delivered.strip()}")


async def _run_real_docker_demo() -> None:
    """真机 Docker 模式：自动探测本机 Docker Daemon 并演练只读隔离、崩溃卷续跑与 Agent 链路。"""
    if not await check_docker_available():
        print(
            "Docker daemon is unavailable on this machine.\n"
            "Please start Docker Desktop (with python:3.12-slim available) or run:\n"
            "  python examples/04_async_docker_sandbox.py --offline"
        )
        return

    workspace_root = Path(".runtime_data/examples/step4_sandbox_docker")
    trace_path = Path(".runtime_data/examples/step4_sandbox_docker_trace.jsonl")
    run_id = "demo_step4_docker"

    async with DockerSandbox() as sandbox:
        cid1 = await sandbox.start(run_id=run_id, workspace_root=str(workspace_root))
        assert sandbox.dirs is not None
        print("=== Step 4 Async Docker Sandbox Demo (REAL Docker mode) ===")
        print(f"Run Root       : {sandbox.dirs.run_root}")
        print(f"Container #1   : {cid1}")

        sample_csv = "item,qty,unit_price\nwidget_a,3,12.5\nwidget_b,2,25.0\nwidget_c,5,4.0\n"
        (sandbox.dirs.uploads_dir / "sample.csv").write_text(sample_csv, encoding="utf-8")

        await _demonstrate_path_guard(sandbox)

        # 真机容器内只读隔离验证（/sandbox/uploads 挂载为 :ro）
        ro_res = await sandbox.exec_cmd("touch /sandbox/uploads/denied.txt", timeout_sec=10)
        print(
            f"\n=== Container :ro Check ===\n"
            f"exit_code={ro_res.exit_code} | stderr={ro_res.stderr.strip()}"
        )

        # 崩溃重建卷续跑验证（recreate 后 workspace/checkpoint.txt 保持无损）
        await sandbox.write_file("workspace/checkpoint.txt", "survived_container_recreate")
        cid2 = await sandbox.recreate()
        restored = await sandbox.read_file("workspace/checkpoint.txt")
        print(
            f"\n=== Crash Recovery Recreate Check ===\n"
            f"Container #1 -> #2: {cid1[:12]} -> {cid2[:12]} | checkpoint={restored!r}"
        )

        base_url = os.getenv("OPENAI_BASE_URL")
        api_key = os.getenv("OPENAI_API_KEY")
        if base_url and api_key:
            model = os.getenv("DEFAULT_MODEL", "gpt-6.2-sol")
            async with OpenAICompatibleProvider(base_url=base_url, api_key=api_key) as provider:
                await _run_agent_pipeline(
                    sandbox,
                    provider,
                    model=model,
                    run_id=run_id,
                    trace_path=trace_path,
                )
        else:
            provider_offline = _OfflineScriptedSandboxProvider(python_bin="python3")
            await _run_agent_pipeline(
                sandbox,
                provider_offline,
                model="offline-scripted",
                run_id=run_id,
                trace_path=trace_path,
            )

    delivered = await sandbox.read_file("outputs/summary.txt")
    print("\n=== 4. Persistent Output After Container Destroy ===")
    print(f"is_running={sandbox.is_running} | outputs/summary.txt -> {delivered.strip()}")


async def main(argv: list[str] | None = None) -> None:
    """解析命令行参数并运行离线或真机 Docker 沙箱演示。"""
    parser = argparse.ArgumentParser(description="Step 4 async Docker sandbox end-to-end demo.")
    parser.add_argument(
        "--offline",
        action="store_true",
        help="Run fully offline without Docker Daemon or API keys (routes exec to real local execd.py).",
    )
    args = parser.parse_args(argv)

    if args.offline:
        await _run_offline_demo()
    else:
        await _run_real_docker_demo()


if __name__ == "__main__":
    asyncio.run(main())
