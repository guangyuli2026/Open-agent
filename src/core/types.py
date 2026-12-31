"""核心运行时数据结构与配置定义（已按 ADR-001 完成 Step 1–Step 6 统一增量契约）。"""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any, Literal

if TYPE_CHECKING:
    from src.core.handoffs import Handoff
    from src.core.protocols import (
        InputGuardrail,
        OutputGuardrail,
        TokenCounter,
        ToolGuardrail,
        ToolOutputGuardrail,
    )

# 工具风险等级：read_only 允许并发执行；其余非只读等级默认串行以防竞态破坏外部/沙箱状态
ToolRisk = Literal["read_only", "write_local", "exec_sandbox", "destructive"]
# 工具幂等性：用于 WAL 崩溃恢复判断 PENDING 记录是否可安全重跑
ToolIdempotency = Literal["idempotent", "non_idempotent"]
# 运行终态/过程态：paused 统一承载高危工具审批挂起与 WAL UNCERTAIN 人工裁决
RunStatus = Literal["running", "paused", "completed", "tripped", "cancelled", "failed"]
# WAL 工具执行状态机
ToolExecState = Literal["PENDING", "SUCCEEDED", "FAILED", "BLOCKED", "UNCERTAIN"]
# 输入护栏模式：parallel 乐观并行（命中时中断在途模型流），blocking 前置阻塞
GuardrailMode = Literal["parallel", "blocking"]
# 崩溃恢复遇到非幂等 PENDING 时的处理策略
ResumeUncertainPolicy = Literal["inspect", "pause"]
# 挂起项类型与人工裁决动作
PendingKind = Literal["approval", "uncertain_recovery"]
ResolutionDecision = Literal["approve", "reject", "provide_result"]


@dataclass(frozen=True)
class ToolCall:
    """标准化后的模型工具调用请求。"""

    id: str  # 上游分配的 tool_call_id，必须与 role="tool" 响应严格配对
    name: str  # 工具函数名或 Handoff 工具名
    arguments_json: str  # 原始 JSON 参数字符串
    arguments: dict[str, Any] = field(default_factory=dict)  # 解析后的字典参数
    # 厂商扩展字段（如 Gemini thought_signature），多轮回传时必须原样保留
    extra_content: dict[str, Any] | None = None


@dataclass
class Message:
    """OpenAI 兼容会话消息结构，支持工具调用与厂商元数据透传。"""

    role: Literal["system", "user", "assistant", "tool"]
    content: str | None = None
    name: str | None = None
    tool_call_id: str | None = None
    tool_calls: list[ToolCall] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)  # 存放 reasoning_content 等扩展元数据


@dataclass(frozen=True)
class TokenUsage:
    """跨厂商标准化 Token 统计（统一 OpenAI cached_tokens 与 DeepSeek cache_hit 字段）。"""

    prompt_tokens: int = 0
    completion_tokens: int = 0
    total_tokens: int = 0
    prompt_cache_hit_tokens: int = 0
    prompt_cache_miss_tokens: int = 0


@dataclass(frozen=True)
class ModelChunk:
    """ModelProvider 流式产出的增量事件。"""

    kind: Literal["text_delta", "tool_call_delta", "usage", "done"]
    text: str = ""
    tool_call_index: int | None = None
    tool_call_id: str | None = None
    tool_name: str | None = None
    arguments_delta: str = ""
    usage: TokenUsage | None = None
    extra_content: dict[str, Any] | None = None
    reasoning_delta: str = ""
    finish_reason: str | None = None


@dataclass
class ModelResponse:
    """单轮模型流消费完成后的聚合响应对象。"""

    content: str
    tool_calls: list[ToolCall] = field(default_factory=list)
    usage: TokenUsage = field(default_factory=TokenUsage)
    finish_reason: str = "stop"
    ttft_ms: float = 0.0  # 首 Token 延迟（毫秒）
    total_ms: float = 0.0  # 本轮流总耗时（毫秒）
    reasoning_content: str | None = None


@dataclass(frozen=True)
class GuardrailDecision:
    """输入、工具或输出护栏返回的裁决结果。"""

    tripwire: bool  # True 表示触发熔断/拦截
    reason: str = ""
    latency_ms: float = 0.0
    metadata: dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class PendingApproval:
    """持久化挂起记录，用于高危工具 HITL 审批或 WAL UNCERTAIN 人工裁决。"""

    execution_key: str  # 确定性主键，格式为 "{run_id}:{turn_index}:{tool_call_id}"
    tool_call_id: str
    tool_name: str
    arguments_json: str
    kind: PendingKind
    reason: str = ""


@dataclass(frozen=True)
class ApprovalResolution:
    """人工恢复 paused 运行时传入的裁决指令。"""

    execution_key: str
    decision: ResolutionDecision  # approve=放行执行 / reject=拒绝并回告模型 / provide_result=注入人工结果
    reason: str = ""
    result_text: str | None = None


@dataclass(frozen=True)
class OffloadRef:
    """磁盘卸载大工具输出的元数据指针。"""

    ref_id: str
    run_id: str
    tool_call_id: str
    byte_size: int
    line_count: int
    token_count: int
    preview: str


@dataclass(frozen=True)
class SliceResult:
    """从 OffloadStore 按分页或关键词读取的受控切片结果。"""

    ref_id: str
    content: str
    start_line: int
    end_line: int
    total_lines: int
    truncated: bool
    matched_lines: int | None = None


@dataclass(frozen=True)
class ExecResult:
    """沙箱命令执行结果。"""

    exit_code: int
    stdout: str
    stderr: str
    timed_out: bool = False
    cancelled: bool = False
    duration_ms: float = 0.0


@dataclass
class ToolExecutionRecord:
    """预写日志（WAL）工具执行记录，防止进程崩溃后重放非幂等副作用。"""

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
    """运行时执行边界、上下文治理、韧性与恢复配置。"""

    max_turns: int = 12
    max_handoffs: int = 4
    max_subagent_depth: int = 2
    run_handoff_input_guardrails: bool = True
    max_context_tokens: int = 32_000
    offload_token_threshold: int = 1_500
    compact_high_watermark_ratio: float = 0.75
    compact_cooldown_turns: int = 3
    resume_uncertain_policy: ResumeUncertainPolicy = "inspect"
    # ADR-001 增量运行边界配置
    max_output_validation_retries: int = 2  # output_type 校验失败后自动自愈重试上限
    max_total_tokens: int | None = None  # 全局 Token 预算上限（None 表示不限）
    tool_timeout_sec: float = 60.0  # 单次工具执行超时（秒）
    doom_loop_threshold: int = 3  # 连续重复工具调用或连续报错熔断阈值
    use_native_response_format: bool = True  # 是否在兼容场景向 Provider 透传 response_format
    max_duration_sec: float | None = None  # 单次 run/resume 总墙钟超时上限（秒，None 表示不限）
    compact_hard_watermark_ratio: float | None = None  # 硬水位逃生比例（绕过冷却强压，None 禁用）


@dataclass
class RunSnapshot:
    """可 JSON 序列化的运行状态快照，与 SQLite WAL 账本配合支持双检查点恢复。"""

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
    # ADR-001 增量持久化状态（严格保证可 JSON 序列化）
    last_compact_turn: int = -999  # 上次触发压缩的轮次，跨轮与崩溃恢复持久化
    final_output_parsed: Any = None  # output_type 校验通过后的 JSON 兼容结构（dict/list/基础类型）
    pending_approvals: list[PendingApproval] = field(default_factory=list)  # 等待人工裁决的挂起队列
    working_state: dict[str, Any] = field(default_factory=dict)  # 抗压缩保护的结构化任务进度锚点


StreamEventKind = Literal[
    "turn_start",
    "text_delta",
    "tool_call_start",
    "tool_call_output",
    "handoff",
    "guardrail_tripwire",
    "paused",
    "turn_end",
    "run_end",
]


@dataclass(frozen=True)
class StreamEvent:
    """Runner.run_streamed() 向消费端推送的高层流式运行事件。"""

    kind: StreamEventKind
    turn_index: int
    agent: str
    text: str = ""
    tool_call: ToolCall | None = None
    tool_output: str | None = None
    target_agent: str | None = None
    usage: TokenUsage | None = None
    snapshot: RunSnapshot | None = None
    reason: str = ""


@dataclass
class TurnContext:
    """单轮执行上下文信封，在 Middleware、Guardrail 与工具函数之间传递。"""

    snapshot: RunSnapshot#运行快照、对话历史
    agent: Agent#agent实例
    config: RunConfig#本次运行配置
    last_compact_turn: int = -999  # 与 snapshot.last_compact_turn 保持双向同步
    user_context: Any = None  # 透传给工具的业务依赖对象（不发给 LLM）
    cancel_event: asyncio.Event | None = None  # 外部/本轮协作式取消信号
    token_counter: TokenCounter | None = None  # Runner 与治理中间件共享的已校准 TokenCounter
    resolved_system_prompt: str | None = None  # 本轮已解析的原始 system prompt 缓存（不含 schema 后缀）


ToolHandler = Callable[[dict[str, Any], TurnContext], Awaitable[str]]
InstructionsProvider = Callable[[TurnContext], str | Awaitable[str]]


@dataclass(frozen=True)
class ToolSpec:
    """声明式工具定义，附带风险等级、幂等性与严格 Schema 开关。"""

    name: str
    description: str
    parameters: dict[str, Any]
    risk: ToolRisk
    idempotency: ToolIdempotency
    handler: ToolHandler
    strict_json_schema: bool = True


@dataclass
class Agent:
    """声明式无状态 Agent 配置对象，不直接持有活跃连接或可变运行状态。"""

    name: str
    instructions: str | InstructionsProvider
    model: str
    tools: list[ToolSpec] = field(default_factory=list)
    handoffs: list[Agent | Handoff] = field(default_factory=list)
    input_guardrails: list[InputGuardrail] = field(default_factory=list)
    tool_guardrails: list[ToolGuardrail] = field(default_factory=list)
    tool_output_guardrails: list[ToolOutputGuardrail] = field(default_factory=list)
    output_guardrails: list[OutputGuardrail] = field(default_factory=list)
    handoff_description: str = ""
    temperature: float = 0.0
    output_type: type[Any] | None = None  # 可选 Pydantic BaseModel，用于结构化输出约束与校验
    max_output_tokens: int | None = None  # 可选单轮最大输出 Token 上限（透传 max_tokens）
