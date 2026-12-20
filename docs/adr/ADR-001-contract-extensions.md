# ADR-001：核心运行契约增量扩展（面向 Step 1–Step 6 统一升级）

- **状态**：已批准并生效
- **日期**：2026-12-19
- **背景**：Phase 0 冻结了 `src/core/types.py` 与 `src/core/protocols.py`。经架构审计，为避免 Step 1–Step 6 每步反复修改底层契约引发级联返工，本 ADR 一次性完成全部向后兼容的增量字段与协议扩展（全部新增字段均提供安全默认值）。

## 关键变更摘要

1. **`src/core/types.py`**
   - 新增 `PendingApproval` 与 `ApprovalResolution`（纯 JSON 可序列化），统一 Step 2 高危工具人工审批与 Step 6 WAL `UNCERTAIN` 恢复的 `paused -> resume` 状态机。
   - `RunConfig` 新增：`max_output_validation_retries`、`max_total_tokens`、`tool_timeout_sec`、`doom_loop_threshold`、`use_native_response_format`。
   - `RunSnapshot` 新增：`last_compact_turn`（解决每轮重建 `TurnContext` 冲掉压缩冷却轮次的隐蔽 Bug）、`final_output_parsed`（存 JSON 兼容结构以确保 SQLite 可直接落盘）、`pending_approvals`、`working_state`（抗压缩任务锚点）。
   - `Agent` 新增：`output_type`（结构化输出模型）、`tool_output_guardrails`（工具输出护栏）；保持 `Agent` 无状态，不直接持有活跃外部连接。
   - `StreamEventKind` 新增 `"guardrail_tripwire"` 与 `"paused"`，`StreamEvent` 新增 `reason`。
2. **`src/core/protocols.py`**
   - `ModelProvider.stream(...)` 新增可选关键字参数 `response_format: dict[str, Any] | None = None`。
   - 新增 `ToolOutputGuardrail` Protocol（与 `ToolGuardrail` 输入护栏对称）。
   - `Middleware` 保持分离的 `before_model / after_model / before_tool / after_tool` 钩子；HTTP 429/5xx 重试明确交由独立的 `RetryingModelProvider` 装饰器实现。
3. **`src/core/trace.py`**
   - `TraceEvent` 与 `JsonlTracer.emit(...)` 新增可选 `parent_run_id: str | None = None`，支持子 Agent 与父 Run 的 Span 链路关联。
4. **`src/core/exceptions.py`**
   - 补齐 `GuardrailTripwireTriggered`、`OutputValidationError`、`TokenBudgetExceeded`、`DoomLoopDetected`、`ToolTimeoutError`。
