"""核心 Protocol 契约定义（已按 ADR-001 升级：新增 response_format 与 ToolOutputGuardrail）。"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator
from typing import Any, Literal, Protocol

from src.core.types import (
    Agent,
    ExecResult,
    GuardrailDecision,
    GuardrailMode,
    Message,
    ModelChunk,
    ModelResponse,
    OffloadRef,
    RunConfig,
    RunSnapshot,
    SliceResult,
    ToolCall,
    ToolExecState,
    ToolExecutionRecord,
    ToolSpec,
    TurnContext,
)


# 1. Streaming model provider abstraction (must close underlying stream on cancellation)
class ModelProvider(Protocol):
    """Unified streaming LLM provider interface."""

    def stream(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]],
        model: str,
        *,
        temperature: float = 0.0,
        response_format: dict[str, Any] | None = None,
    ) -> AsyncIterator[ModelChunk]:
        """Yield incremental ModelChunk items; close HTTP stream in finally on cancel."""
        ...


# 2. Model-matched token counter (tiktoken, HF tokenizers, or API-calibrated)
class TokenCounter(Protocol):
    """Model-specific token accounting interface."""

    accuracy: Literal["exact", "calibrated"]

    def count_text(self, text: str) -> int: ...

    def count_messages(
        self,
        messages: list[Message],
        tools: list[dict[str, Any]] | None = None,
    ) -> int: ...

    def observe_api_usage(self, local_estimate: int, api_prompt_tokens: int) -> None: ...


# 3. Input guardrail (supports optimistic parallel streaming or pre-flight blocking)
class InputGuardrail(Protocol):
    """Validates user or handoff input before or concurrently with model execution."""

    name: str
    mode: GuardrailMode

    async def check(self, text: str, snapshot: RunSnapshot) -> GuardrailDecision: ...


# 4. Structured tool-level guardrail (always blocking before tool execution)
class ToolGuardrail(Protocol):
    """Validates structured tool call arguments and risk before execution."""

    name: str

    async def check(
        self,
        call: ToolCall,
        spec: ToolSpec,
        snapshot: RunSnapshot,
    ) -> GuardrailDecision: ...


# 4b. 工具输出级护栏（工具执行后、回填消息前做脱敏/安全校验）
class ToolOutputGuardrail(Protocol):
    """在工具执行完成后校验其输出内容，防止敏感泄漏或恶意注入回流上下文。"""

    name: str

    async def check(
        self,
        call: ToolCall,
        spec: ToolSpec,
        output: str,
        snapshot: RunSnapshot,
    ) -> GuardrailDecision: ...


# 5. Output guardrail (blocking check before returning final assistant text)
class OutputGuardrail(Protocol):
    """Validates final assistant output before run completion."""

    name: str

    async def check(self, output: str, snapshot: RunSnapshot) -> GuardrailDecision: ...


# 6. Offload storage with bounded slice/keyword retrieval
class OffloadStore(Protocol):
    """Persists oversized tool outputs and serves paginated slices."""

    async def put(self, run_id: str, tool_call_id: str, raw_output: str) -> OffloadRef: ...

    async def read_slice(
        self,
        run_id: str,
        ref_id: str,
        *,
        offset: int = 1,
        limit: int = 80,
        keyword: str | None = None,
    ) -> SliceResult: ...


# 7. Harness governance middleware pipeline
class Middleware(Protocol):
    """Lifecycle hooks around model calls and tool executions."""

    name: str

    async def before_model(self, ctx: TurnContext) -> TurnContext: ...

    async def after_model(self, ctx: TurnContext, response: ModelResponse) -> ModelResponse: ...

    async def before_tool(self, ctx: TurnContext, call: ToolCall, spec: ToolSpec) -> ToolCall: ...

    async def after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str: ...


# 8. Durable session and WAL tool-execution ledger
class SessionStore(Protocol):
    """Persists turn snapshots and step-level tool execution states."""

    async def init_schema(self) -> None: ...

    async def save_snapshot(self, snapshot: RunSnapshot) -> None: ...

    async def load_latest_snapshot(self, run_id: str) -> RunSnapshot | None: ...

    async def record_tool_pending(self, record: ToolExecutionRecord) -> None: ...

    async def update_tool_state(
        self,
        execution_key: str,
        state: ToolExecState,
        *,
        result_text: str | None = None,
        offload_ref_id: str | None = None,
    ) -> None: ...

    async def list_turn_tool_records(
        self,
        run_id: str,
        turn_index: int,
    ) -> list[ToolExecutionRecord]: ...


# 9. Isolated async sandbox execution (ephemeral compute + persistent host mounts)
class Sandbox(Protocol):
    """Manages container lifecycle and isolated file/command execution."""

    async def start(self, run_id: str, workspace_root: str) -> str: ...

    async def exec_cmd(
        self,
        cmd: str,
        *,
        timeout_sec: int = 30,
        cancel_event: asyncio.Event | None = None,
    ) -> ExecResult: ...

    async def read_file(self, rel_path: str) -> str: ...

    async def write_file(self, rel_path: str, content: str) -> None: ...

    async def destroy(self) -> None: ...


# 10. Runtime entrypoint protocol
class AgentRunner(Protocol):
    """Executes or resumes an Agent run with governance and cancellation support."""

    async def run(
        self,
        agent: Agent,
        user_input: str | None = None,
        *,
        run_id: str | None = None,
        config: RunConfig | None = None,
        cancel_event: asyncio.Event | None = None,
    ) -> RunSnapshot: ...
