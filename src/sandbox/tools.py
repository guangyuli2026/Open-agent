"""无侵入 Docker 沙箱工具工厂（将 `DockerSandbox` 封装为标准 `ToolSpec` 列表）。

架构位置与上下游关系：
  - 上游承接 `Agent(tools=create_sandbox_tools(sandbox))` 与 `Runner` 的分级调度、四层 Guardrails、
    取消信号（`TurnContext.cancel_event`）和 `RunSnapshot` 状态同步，保持 `Agent` 严格无状态。
  - 下游委托 `src/sandbox/manager.py` 的 `DockerSandbox` 完成隔离命令执行与经 `path_guard` 校验的文件读写。

核心设计不变量：
  1. 精准风险与幂等分级：`sandbox_read_file` 标记为 `read_only` / `idempotent` 以享同轮并发；
     `sandbox_exec`（`exec_sandbox` / `non_idempotent`）与 `sandbox_write_file`（`write_local` / `idempotent`）
     保持串行，防止并发竞态破坏工作区状态。
  2. 取消自动透传：`sandbox_exec` 将 `ctx.cancel_event` 透传给 `sandbox.exec_cmd()`，
     配合 `Runner` 的取消与工具超时自动终止容器内进程树。
  3. 纯 JSON 快照绑定：`bind_snapshot=True` 时仅向 `RunSnapshot` 写入纯字符串路径与容器 ID，
     绝不向 `Agent` 或 `RunSnapshot` 挂载活跃对象引用。
"""

from __future__ import annotations

import json
from collections.abc import Callable

from src.core.tool import function_tool
from src.core.types import ToolSpec, TurnContext
from src.sandbox.manager import DockerSandbox


def create_sandbox_tools(
    sandbox: DockerSandbox | Callable[[TurnContext], DockerSandbox],
    *,
    bind_snapshot: bool = True,
    max_timeout_sec: int = 300,
) -> list[ToolSpec]:
    """为指定 `DockerSandbox`（或按 `TurnContext` 动态解析的沙箱工厂）生成 3 个标准 `ToolSpec`。

    生成的工具清单：
      - `sandbox_exec`（`exec_sandbox` / `non_idempotent`）：在隔离容器内执行命令并返回结构化 JSON。
      - `sandbox_read_file`（`read_only` / `idempotent`）：安全读取三分区（`uploads/`、`workspace/`、`outputs/`）文件。
      - `sandbox_write_file`（`write_local` / `idempotent`）：安全写入 `workspace/` 或 `outputs/`（严禁写 `uploads/`）。

    Args:
        sandbox: `DockerSandbox` 实例，或 `Callable[[TurnContext], DockerSandbox]`（便于无状态
            `Agent` 跨并发请求按 `run_id` 路由到各自隔离的沙箱实例）。
        bind_snapshot: 为 `True` 时在每次工具调用时同步更新 `ctx.snapshot.sandbox_workspace_dir`
            与 `ctx.snapshot.sandbox_container_id`；为 `False` 时保持快照字段不被修改。
        max_timeout_sec: `sandbox_exec` 允许 LLM 请求的最大单次命令超时秒数（必须 `>= 1`）。

    Returns:
        包含 `[sandbox_exec, sandbox_read_file, sandbox_write_file]` 的 `list[ToolSpec]`。

    Raises:
        ValueError: `max_timeout_sec < 1` 时立即抛出。
    """
    if isinstance(max_timeout_sec, bool) or max_timeout_sec < 1:
        raise ValueError(f"max_timeout_sec must be an integer >= 1, got {max_timeout_sec!r}.")

    def _resolve_sandbox(ctx: TurnContext) -> DockerSandbox:
        return sandbox(ctx) if callable(sandbox) else sandbox

    def _sync_snapshot(ctx: TurnContext, active_sandbox: DockerSandbox) -> None:
        """按配置将当前沙箱宿主机根目录与活跃容器 ID 同步至 `RunSnapshot` 纯 JSON 字段。"""
        if not bind_snapshot:
            return
        if active_sandbox.dirs is not None:
            ctx.snapshot.sandbox_workspace_dir = str(active_sandbox.dirs.run_root)
        ctx.snapshot.sandbox_container_id = active_sandbox.container_id

    @function_tool(
        name="sandbox_exec",
        risk="exec_sandbox",
        idempotency="non_idempotent",
        strict_json_schema=True,
    )
    async def sandbox_exec(ctx: TurnContext, cmd: str, timeout_sec: int = 30) -> str:
        """Execute a shell command inside the isolated Docker sandbox (/sandbox/workspace).

        Args:
            cmd: Shell command to execute in the sandbox container.
            timeout_sec: Command execution timeout in seconds (1 to max_timeout_sec).
        """
        if timeout_sec < 1 or timeout_sec > max_timeout_sec:
            raise ValueError(
                f"timeout_sec must be between 1 and {max_timeout_sec}, got {timeout_sec}."
            )
        active_sandbox = _resolve_sandbox(ctx)
        _sync_snapshot(ctx, active_sandbox)
        result = await active_sandbox.exec_cmd(
            cmd,
            timeout_sec=timeout_sec,
            cancel_event=ctx.cancel_event,
        )
        return json.dumps(
            {
                "exit_code": result.exit_code,
                "stdout": result.stdout,
                "stderr": result.stderr,
                "timed_out": result.timed_out,
                "cancelled": result.cancelled,
                "duration_ms": result.duration_ms,
            },
            ensure_ascii=False,
        )

    @function_tool(
        name="sandbox_read_file",
        risk="read_only",
        idempotency="idempotent",
        strict_json_schema=True,
    )
    async def sandbox_read_file(ctx: TurnContext, rel_path: str) -> str:
        """Read a UTF-8 text file from sandbox uploads/, workspace/, or outputs/.

        Args:
            rel_path: Relative sandbox path starting with uploads/, workspace/, or outputs/.
        """
        active_sandbox = _resolve_sandbox(ctx)
        _sync_snapshot(ctx, active_sandbox)
        return await active_sandbox.read_file(rel_path)

    @function_tool(
        name="sandbox_write_file",
        risk="write_local",
        idempotency="idempotent",
        strict_json_schema=True,
    )
    async def sandbox_write_file(ctx: TurnContext, rel_path: str, content: str) -> str:
        """Write a UTF-8 text file into sandbox workspace/ or outputs/ (uploads/ is read-only).

        Args:
            rel_path: Relative sandbox path starting with workspace/ or outputs/.
            content: UTF-8 text content to write.
        """
        active_sandbox = _resolve_sandbox(ctx)
        _sync_snapshot(ctx, active_sandbox)
        await active_sandbox.write_file(rel_path, content)
        bytes_written = len(content.encode("utf-8"))
        return json.dumps(
            {
                "status": "ok",
                "rel_path": rel_path,
                "bytes_written": bytes_written,
            },
            ensure_ascii=False,
        )

    return [sandbox_exec, sandbox_read_file, sandbox_write_file]
