"""Frozen core data structures and configuration types for the Agent Runtime.

This module is frozen after Phase 0; do not modify signatures or field names
without an explicit contract change record (ADR).
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from src.core.protocols import InputGuardrail, OutputGuardrail, ToolGuardrail

ToolRisk = Literal["read_only", "write_local", "exec_sandbox", "destructive"]
ToolIdempotency = Literal["idempotent", "non_idempotent"]
RunStatus = Literal["running", "paused", "completed", "tripped", "cancelled", "failed"]
ToolExecState = Literal["PENDING", "SUCCEEDED", "FAILED", "BLOCKED", "UNCERTAIN"]
GuardrailMode = Literal["parallel", "blocking"]
ResumeUncertainPolicy = Literal["inspect", "pause"]


@dataclass(frozen=True)
class ToolCall:
    """Normalized model tool invocation."""

    id: str
    name: str
    arguments_json: str
    arguments: dict[str, Any] = field(default_factory=dict)


@dataclass
class Message:
    """OpenAI-compatible conversation message with tool-call tracking."""

    role: Literal["system", "user", "assistant", "tool"]
    content: str | None = None
    name: str | None = None
    tool_call_id: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class TokenUsage:
    """Normalized token usage reported by upstream provider APIs."""

    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    prompt_cache_hit_tokens: int = 0
    prompt_cache_miss_tokens: int = 0


@dataclass(frozen=True)
class ModelChunk:
    """Incremental streaming event yielded by a ModelProvider."""

    kind: Literal["text_delta", "tool_call_delta", "usage", "done"]
    text: str = ""
    tool_call_index: int | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    arguments_delta: str = ""
    usage: TokenUsage | None = None


@dataclass
class ModelResponse:
    """Assembled model turn response after stream completion."""

    content: str
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: TokenUsage = field(default_factory=TokenUsage)
    finish_reason: str = "stop"
    ttft_ms: float = 0.0
    total_ms: float = 0.0


@dataclass(frozen=True)
class GuardrailDecision:
    """Result returned by input, tool, or output guardrails."""

    tripwire: bool
    reason: str = ""
    latency_ms: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class OffloadRef:
    """Metadata pointer to an offloaded raw tool output on disk."""

    ref_id: str
    run_id: str
    tool_call_id: str
    byte_size: int
    line_count: int
    token_count: int
    preview: str


@dataclass(frozen=True)
class SliceResult:
    """Paginated or keyword-filtered slice read from an OffloadStore."""

    ref_id: str
    content: str
    start_line: int
    end_line: int
    total_lines: int
    truncated: bool
    matched_lines: int | None = None


@dataclass(frozen=True)
class ExecResult:
    """Outcome of a sandboxed command execution."""

    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False
    cancelled: bool = False
    duration_ms: float = 0.0


@dataclass
class ToolExecutionRecord:
    """Write-ahead log record preventing non-idempotent replay across crashes."""

    execution_key: str
    run_id: str
    turn_index: int
    tool_call_id: str
    tool_name: str
    args_json: str
    idempotency: ToolIdempotency
    state: ToolExecState
    result_text: str | None = None
    offload_ref_id: str | None = None


@dataclass(frozen=True)
class RunConfig:
    """Runtime execution, governance, and recovery configuration."""

    max_turns: int = 12
    max_handoffs: int = 4
    max_subagent_depth: int = 2
    run_handoff_input_guardrails: bool = True
    max_context_tokens: int = 32_000
    offload_token_threshold: int = 1_500
    compact_high_watermark_ratio: float = 0.75
    compact_cooldown_turns: int = 3
    resume_uncertain_policy: ResumeUncertainPolicy = "inspect"


@dataclass
class RunSnapshot:
    """Per-turn consistent state snapshot persisted alongside WAL tool records."""

    run_id: str
    root_agent: str
    active_agent: str
    messages: list[Message]
    turn_count: int = 0
    handoff_count: int = 0
    subagent_depth: int = 0
    sandbox_workspace_dir: str | None = None
    sandbox_container_id: str | None = None
    total_input_tokens: int = 0
    total_output_tokens: int = 0
    cached_input_tokens: int = 0
    status: RunStatus = "running"
    termination_reason: str = ""


@dataclass
class TurnContext:
    """Mutable per-turn envelope passed through middleware hooks and tool handlers."""

    snapshot: RunSnapshot
    agent: Agent
    config: RunConfig
    last_compact_turn: int = -999


ToolHandler = Callable[[dict[str, Any], TurnContext], Awaitable[str]]


@dataclass(frozen=True)
class ToolSpec:
    """Declarative tool definition with explicit risk and idempotency metadata."""

    name: str
    description: str
    parameters: dict[str, Any]
    risk: ToolRisk
    idempotency: ToolIdempotency
    handler: ToolHandler


@dataclass
class Agent:
    """Declarative Agent configuration; holds no mutable runtime state."""

    name: str
    instructions: str
    model: str
    tools: list[ToolSpec] = field(default_factory=list)
    handoffs: list[Agent] = field(default_factory=list)
    input_guardrails: list[InputGuardrail] = field(default_factory=list)
    tool_guardrails: list[ToolGuardrail] = field(default_factory=list)
    output_guardrails: list[OutputGuardrail] = field(default_factory=list)
