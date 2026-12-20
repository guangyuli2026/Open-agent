# Open-Agent Step 1 深度代码 Review 文档：核心执行引擎与结构化输出闭环

> **适用范围**：Step 1（核心引擎补强：结构化输出闭环、跨轮状态同步、全链路 `parent_run_id` 透传、流式工具与 Handoff 引擎、6 大核心模块中文注释规范化）  
> **依据契约**：[ADR-001-contract-extensions.md](../../docs/adr/ADR-001-contract-extensions.md#L1-L22) · [step1_spec.md](../../docs/specs/step1_spec.md#L1-L309)  
> **代码基线验证**：Step 1 结项基线 `pytest` **43 passed**；全 6 步定稿后全仓回归 `pytest` **265 passed, 1 skipped** · `mypy src` (**strict=true**, 36 files, 0 issues) · `ruff check .` (0 issues)
>
> > [!NOTE]
> > **终稿共享文件行号校准（`src/core/runner.py`）**：正文第 4–7 节记录的是 Step 1 结项快照时的行号；由于 Step 2 与 Step 6 在 [runner.py](../../src/core/runner.py) 中增量合入了护栏、Middleware 与 WAL 恢复逻辑（终稿共 3,681 行），建议查阅 `runner.py` 时优先使用下方**终稿精确符号锚点**（其余 5 个 Step 1 文件行号基本无偏移）：
> > - [`_ProcessedResponse`](../../src/core/runner.py#L86) · [`_extract_final_output`](../../src/core/runner.py#L204) · [`_resolve_instructions`](../../src/core/runner.py#L264) · [`_process_model_response`](../../src/core/runner.py#L282) · [`_finalize_tool_calls`](../../src/core/runner.py#L316)
> > - [`StreamedRunResult`](../../src/core/runner.py#L341) · [`Runner`](../../src/core/runner.py#L429) · [`Runner.run`](../../src/core/runner.py#L829) · [`Runner.run_streamed`](../../src/core/runner.py#L878) · [`Runner.as_tool`](../../src/core/runner.py#L1170)
> > - [`Runner._execute_loop`](../../src/core/runner.py#L2389) · [`Runner._call_model_turn`](../../src/core/runner.py#L2968) · [`Runner._apply_chunk`](../../src/core/runner.py#L3134) · [`Runner._execute_turn_actions`](../../src/core/runner.py#L3275) · [`Runner._execute_function_tools`](../../src/core/runner.py#L3423)

---

## 目录

1. [阶段目标与架构全景](#1-阶段目标与架构全景)
2. [核心设计决策与工程权衡（Why）](#2-核心设计决策与工程权衡why)
3. [文件变更地图与推荐阅读顺序](#3-文件变更地图与推荐阅读顺序)
4. [逐文件 / 逐类 / 逐变量 / 逐函数深度拆解](#4-逐文件--逐类--逐变量--逐函数深度拆解)
   - [4.1 `src/core/output_schema.py` — 结构化输出 Schema 编译与容错校验](#41-srccoreoutput_schemapy--结构化输出-schema-编译与容错校验)
   - [4.2 `src/core/runner.py` — 统一流式主循环、路由与取消引擎](#42-srccorerunnerpy--统一流式主循环路由与取消引擎)
   - [4.3 `src/core/tool.py` — `@function_tool` 反射装饰器与参数校验](#43-srccoretoolpy--function_tool-反射装饰器与参数校验)
   - [4.4 `src/core/handoffs.py` — 多 Agent Handoff 与历史过滤](#44-srccorehandoffspy--多-agent-handoff-与历史过滤)
   - [4.5 `src/core/strict_schema.py` — OpenAI 严格 JSON Schema 规整器](#45-srccorestrict_schemapy--openai-严格-json-schema-规整器)
   - [4.6 `src/providers/openai_compat.py` — 纯 `httpx` SSE 流式 Provider](#46-srcprovidersopenai_compatpy--纯-httpx-sse-流式-provider)
   - [4.7 支撑契约、导出入口与示例衔接速览](#47-支撑契约导出入口与示例衔接速览)
5. [慢动作单步走查（Step-by-Step Walkthrough）](#5-慢动作单步走查step-by-step-walkthrough)
6. [测试覆盖矩阵与验证实录](#6-测试覆盖矩阵与验证实录)
7. [人工 Review 检查清单与断点建议](#7-人工-review-检查清单与断点建议)

---

## 1. 阶段目标与架构全景

### 1.1 阶段定位与上下游衔接

Open-Agent 的架构演进采用“契约先行、分层递进”的策略：

- **前序阶段（Phase 0 + ADR-001）**：
  - Phase 0 通过最小证伪探针（见 [phase0_probes.md](../../docs/phase0_probes.md#L1-L52)）验证了 Windows 异步 Docker、`o200k_base` 精确计数（`MAPE = 0.05%`）以及 SSE 流式解析与中断关闭。
  - [ADR-001](../../docs/adr/ADR-001-contract-extensions.md#L1-L22) 一次性完成了面向 Step 1–Step 6 的向后兼容增量契约扩展，冻结了 `src/core/types.py`、`src/core/protocols.py`、`src/core/exceptions.py`、`src/core/trace.py` 四个底层文件。
- **本阶段（Step 1）核心目标**：
  1. **构建完整的单循环流式执行内核**：`Runner.run()` 与 `Runner.run_streamed()` 共用 `_execute_loop()`，覆盖多轮推理、流式 `tool_call_delta` 分片拼接、`@function_tool` 强类型校验、并发工具调度、`Handoff` 控制权交接与 `as_tool()` 子 Agent 委派。
  2. **打通 `Agent.output_type` 结构化输出闭环**：新增 `src/core/output_schema.py`，实现 `BaseModel` Fail-Fast 校验、原生 `response_format` 与动态 `system prompt` 注入双轨兼容路由、多形态容错 JSON 提取、`model_dump(mode="json")` 无损落盘、失败自愈重试以及 Handoff 后的动态 Schema 切换。
  3. **消除隐蔽运行时状态与观测缺陷**：修复 `RunSnapshot.last_compact_turn` 与 `TurnContext.last_compact_turn` 的跨轮双向同步（含单轮 `finally` 兜底）；实现 `parent_run_id` 在 `run()`、`run_streamed()`、`as_tool()` 及全部 `JsonlTracer.emit()` 埋点中的协程栈隔离全链路透传。
  4. **6 大核心源码高信噪比中文注释规范化**：覆盖 `output_schema.py`、`runner.py`、`tool.py`、`handoffs.py`、`strict_schema.py`、`openai_compat.py`。
- **对后续阶段（Step 2–Step 6）的承接接口**：
  - Step 2（护栏与 Middleware / 韧性）：将直接在 `Runner._execute_loop` / `_call_model_turn` / `_execute_function_tools` 中挂载 `InputGuardrail`、`ToolGuardrail`、`ToolOutputGuardrail`、`OutputGuardrail`、`Middleware` 与 `RetryingModelProvider`，以及按 `ToolSpec.risk` 区分串/并发与 `tool_timeout_sec`。
  - Step 3–4（上下文卸载与压缩）：依赖本步修复的 `last_compact_turn` 双向同步与 `TokenCounter` 前置估算。
  - Step 6（SQLite WAL 崩溃恢复与 HITL 审批）：依赖本步 `RunSnapshot.final_output_parsed` 的纯 JSON 兼容契约（`model_dump(mode="json")`）与无状态 `Agent` 设计。

### 1.2 系统控制流与数据流全景图

```mermaid
flowchart TD
    Caller["调用方 / 上层业务"] --> EntryRun["Runner.run()"]
    Caller --> EntryStream["Runner.run_streamed() -> StreamedRunResult"]
    EntryRun --> InitSnap["Runner._init_snapshot(): 初始化 RunSnapshot (不含 system 消息)"]
    EntryStream --> InitSnap
    EntryStream --> Driver["_driver() 后台 Task + asyncio.Queue + _STREAM_END_SENTINEL"]
    InitSnap --> LoopStart

    subgraph CoreLoop["Runner._execute_loop() 统一主循环 (协程栈局部: validation_retries, output_schema, parent_run_id)"]
        LoopStart["循环顶部检查: cancel_event.is_set() / turn_count >= max_turns"] --> CompileSchema["按 active_agent.output_type 缓存/编译 build_output_schema() (非法即抛 UserError)"]
        CompileSchema --> BuildCtx["turn_count += 1; 构造 TurnContext (继承 snapshot.last_compact_turn)"]
        BuildCtx --> CallModel["Runner._call_model_turn()"]

        subgraph ModelTurn["单轮模型请求与流式消费"]
            CallModel --> ResolveTools["resolve_handoffs() + to_openai_tool_schema() 合并 tool_schemas"]
            ResolveTools --> RouteRF{"output_schema 非空?"}
            RouteRF -- "无 tool_schemas 且 use_native_response_format=True 且 strict_json_schema 非空" --> NativeRF["透传 response_format (json_schema, strict=True)"]
            RouteRF -- "携带工具/Handoff 或 关闭原生开关 或 含开放字典" --> PromptInject["降级: build_prompt_instruction() 动态拼接至 system_prompt 尾部"]
            RouteRF -- "output_schema 为 None" --> PlainReq["不附加结构化约束"]
            NativeRF --> AssembleReq["组装临时 request_messages = [system] + snapshot.messages"]
            PromptInject --> AssembleReq
            PlainReq --> AssembleReq
            AssembleReq --> CountTok["TokenCounter.count_messages(request_messages, tools) 前置估算"]
            CountTok --> StreamRace["asyncio.wait(consume_task, cancel_task, FIRST_COMPLETED)"]
            StreamRace -- "cancel_task 先完成" --> MidCancel["cancel consume_task -> 关闭 HTTP 流 -> 返回 None"]
            StreamRace -- "consume_task 完成" --> ParseResp["SSE 解码 + _apply_chunk + _finalize_tool_calls -> ModelResponse"]
        end

        MidCancel --> CancelledExit["status='cancelled', reason='cancelled_midstream'"]
        ParseResp --> AppendAsst["累加 Token; 追加 assistant Message (保留 reasoning_content 与 extra_content)"]
        AppendAsst --> ExecActions["Runner._execute_turn_actions()"]

        subgraph ActionDispatch["动作分类与分发"]
            ExecActions --> Classify["_process_model_response(): 分流 unknown / function_calls / handoff_calls"]
            Classify --> UnknownTools["unknown_calls: 回填 role='tool' 错误消息 (保 tool_call_id 配对)"]
            Classify --> FuncTools["function_calls: _execute_function_tools() asyncio.gather 并发执行"]
            FuncTools --> SubAgent["若为 as_tool(): 递归 Runner.run(parent_run_id=ctx.snapshot.run_id)"]
            Classify --> HandoffExec["handoff_calls: 校验 max_handoffs -> 忽略多余交接 -> on_invoke_handoff -> input_filter"]
        end

        ExecActions --> NextStepSwitch{"_NextStep 决策分发"}
        NextStepSwitch -- "_NextStepRunAgain" --> FinallySync["finally: snapshot.last_compact_turn = ctx.last_compact_turn"]
        NextStepSwitch -- "_NextStepHandoff" --> SwitchAgent["切换 active_agent; validation_retries = 0"] --> FinallySync
        NextStepSwitch -- "_NextStepHandoffLimitReached" --> FailHandoff["status='failed' / 抛 MaxHandoffsExceeded"] --> FinallySync
        NextStepSwitch -- "_NextStepFinalOutput" --> ValidateCheck{"output_schema 非空?"}
        ValidateCheck -- "否" --> Completed["status='completed', reason='final_output'"] --> FinallySync
        ValidateCheck -- "是: output_schema.validate_text()" --> ValidOk{"校验通过?"}
        ValidOk -- "通过: model_dump(mode='json')" --> WriteParsed["snapshot.final_output_parsed = parsed; status='completed'"] --> FinallySync
        ValidOk -- "失败: OutputValidationError" --> RetryCheck{"validation_retries < max_output_validation_retries?"}
        RetryCheck -- "是" --> RetryAppend["validation_retries += 1; 追加纠偏 user Message; Trace(output_validation_retry)"] --> FinallySync
        RetryCheck -- "否 (重试耗尽)" --> FailValid["status='failed', reason='output_validation_failed'; Trace(output_validation_failed); 按 raise_on_limit 抛错"] --> FinallySync
        CancelledExit --> FinallySync
        FinallySync -- "继续循环" --> LoopStart
    end

    FinallySync -- "跳出循环" --> EmitEnd["JsonlTracer.emit(run_end, parent_run_id) + StreamEvent(run_end)"]
    EmitEnd --> ReturnSnap["返回 RunSnapshot"]
```

### 1.3 典型端到端交互时序图（工具 + Handoff + 原生结构化输出 + 自愈）

```mermaid
sequenceDiagram
    autonumber
    participant Caller as "调用方"
    participant Runner as "Runner / StreamedRunResult"
    participant Schema as "OutputSchema"
    participant Prov as "OpenAICompatibleProvider"
    participant ToolHO as "ToolSpec / Handoff"
    participant Tracer as "JsonlTracer"

    Caller->>Runner: "run_streamed(triage_agent, user_input, parent_run_id)"
    Runner->>Tracer: "emit('run_start', parent_run_id)"

    Note over Runner,Prov: "Turn 1: TriageAgent (tools + handoff, output_type=None)"
    Runner->>Tracer: "emit('turn_start', turn=1)"
    Runner->>Prov: "stream(request_messages=[sys,user], tools=[tool,ho], response_format=None)"
    Prov-->>Runner: "ModelChunk(tool_call_delta x N) + usage + done"
    Runner->>Tracer: "emit('model_response', ttft_ms, prompt_tokens, cache_hit)"
    Runner->>ToolHO: "并发执行 function_tool + 校验并触发 Handoff(on_invoke_handoff + input_filter)"
    ToolHO-->>Runner: "tool_output + target_agent=Specialist"
    Runner->>Tracer: "emit('tool_call') & emit('handoff', from=Triage, to=Specialist)"
    Runner-->>Caller: "StreamEvent(tool_call_start / tool_call_output / handoff / turn_end)"
    Note over Runner: "切换 active_agent=Specialist; validation_retries=0; finally 回写 last_compact_turn"

    Note over Runner,Schema: "Turn 2: Specialist (无工具, output_type=ReportModel)"
    Runner->>Schema: "build_output_schema(ReportModel) -> strict_json_schema"
    Runner->>Schema: "to_openai_response_format() -> json_schema(strict=True)"
    Runner->>Prov: "stream(request_messages=[specialist_sys,...], tools=[], response_format=rf)"
    Prov-->>Runner: "ModelChunk(text_delta='invalid json') + done"
    Runner->>Schema: "validate_text('invalid json')"
    Schema-->>Runner: "raise OutputValidationError(精简错误摘要)"
    Runner->>Schema: "build_retry_feedback(err_text) -> 追加 role='user' 纠偏消息"
    Runner->>Tracer: "emit('output_validation_retry', retry=1, max_retries=2)"

    Note over Runner,Schema: "Turn 3: Specialist 自愈重试"
    Runner->>Prov: "stream(request_messages=[..., bad_asst, retry_user], response_format=rf)"
    Prov-->>Runner: "ModelChunk(text_delta=valid_json) + done"
    Runner->>Schema: "validate_text(valid_json) -> model_dump(mode='json')"
    Schema-->>Runner: "JSON 兼容 dict"
    Note over Runner: "snapshot.final_output_parsed = dict; status='completed'"
    Runner->>Tracer: "emit('run_end', status='completed', parent_run_id)"
    Runner-->>Caller: "StreamEvent(run_end) + _STREAM_END_SENTINEL"
    Caller->>Runner: "读取 streamed.final_output_parsed"
```

---

## 2. 核心设计决策与工程权衡（Why）

### 2.1 为何复用 `openai-agents` 架构精华而非整包照搬？

| 维度 | 借鉴 `openai-agents` 的核心思想 | Open-Agent 的裁剪与增强 | 规避的生产坑点 |
| :--- | :--- | :--- | :--- |
| **执行引擎** | 无状态声明式 `Agent` + `Runner` 单循环状态机 + `_NextStep` 判别联合 + `StreamedRunResult`（后台 Task + Queue） | 剥离对官方 `openai` Python SDK 与 Responses API 的强耦合；引入显式可 JSON 序列化的 `RunSnapshot` 与每轮 `TurnContext` | 避免被绑定在单一厂商专有 API；确保运行快照无活跃连接、可直接落盘 SQLite WAL 支持崩溃恢复与人工审批（Step 6） |
| **工具系统** | `@function_tool` 反射函数签名 + Pydantic 动态建模 + `ensure_strict_json_schema` 规整 | 去掉 `griffe` 重型 AST 依赖，用 3 条轻量正则支持 Google/Sphinx docstring；内置 `ToolRisk` 与 `ToolIdempotency` 一等公民元数据 | 减少传递依赖与冷启动开销；提前为 Step 2 工具护栏/审批与 Step 6 幂等 WAL 重放埋好结构化元信息 |
| **多 Agent 编排** | `Handoff` 伪装为标准 function tool（`transfer_to_<name>`）+ `input_filter`；`as_tool()` 树形委派 | `normalize_handoff_tool_name` 对中文/非 ASCII Agent 名采用确定性 SHA-1 前缀回退；`as_tool()` 自动汇总子 Agent Token 至父快照并透传 `parent_run_id` | 防止中文 Agent 名导致 OpenAI function name 正则报错；防止子 Agent 成本在父账本上“隐身”及 Trace 树断链 |
| **模型接入与计数** | — | 基于纯 `httpx.AsyncClient` 实现 `OpenAICompatibleProvider`，内置多厂商缓存字段统一与 `TokenCounter`（`tiktoken` + API 校准） | 彻底掌握 SSE 底层 HTTP 流取消时机（`async with` 立即关流），规避 SDK 黑盒重试吞掉 `CancelledError` 或忽略中转站特殊字段 |

### 2.2 为何 `system` Prompt 采用动态拼接而不写入 `snapshot.messages`？

在 [runner.py#L793-L804](../../src/core/runner.py#L793-L804) 中，`system_prompt` 每轮现算并插入临时列表 `request_messages[0]`，**绝不落盘到 `snapshot.messages`**：

1. **Handoff 切换零污染**：多 Agent 交接（如 `TriageAgent` → `RefundSpecialist`）时，每轮只需读取当前 `active_agent.instructions`（含同步/异步动态 `InstructionsProvider`），无需在历史消息中做脆弱的“查找旧 system → 替换新 system”原地修改。
2. **Prompt Cache 字节级前缀稳定**：同一 Agent 连续多轮（如工具调用、自愈重试）时，只要 `instructions` 稳定且 `build_prompt_instruction()` 使用 `sort_keys=True, separators=(",", ":")` 确定性序列化（见 [output_schema.py#L191-L196](../../src/core/output_schema.py#L191-L196)），第 1 条 `system` 消息与历史前缀保持字节级一致，最大化服务端 KV Cache 命中率。
3. **Token 估算准确覆盖注入开销**：[runner.py#L806-L808](../../src/core/runner.py#L806-L808) 强制在 `schema_prompt_suffix` 拼接到 `system_prompt` **之后**才调用 `counter.count_messages(request_messages, tools=tool_schemas or None)`，避免降级注入大 Schema 时本地估算系统性偏低。

### 2.3 为何设计原生 `response_format` vs 动态 Prompt 注入双轨路由？

在 [runner.py#L778-L791](../../src/core/runner.py#L778-L791) 与 [output_schema.py#L269-L274](../../src/core/output_schema.py#L269-L274) 中，结构化输出并非无脑下发 `response_format`，而是采用 **3 条件与门** 路由：

```text
下发原生 response_format  <==>  (not tool_schemas) AND config.use_native_response_format AND (output_schema.strict_json_schema is not None)
否则降级为动态 system prompt 注入 (build_prompt_instruction)
```

其背后规避了 4 个真实生产坑点：

1. **坑点一：工具调用与 `response_format` 冲突**：多数 OpenAI 兼容端点与中转站在请求同时传入 `tools`（包括 `handoffs` 转换出的工具）与 `response_format: {"type": "json_schema", "strict": true}` 时，要么直接返回 HTTP 400，要么由约束解码器强行锁死输出为 JSON 而导致模型永远无法发起工具调用。因此在 `bool(tool_schemas) == True` 时强制降级为 Prompt 注入，且文案明确告知 *"When producing your final response (and not calling any tools)"*（[output_schema.py#L199](../../src/core/output_schema.py#L199)），保护模型工具调用意愿。
2. **坑点二：开放字典 `dict[str, Any]` 与 OpenAI strict 冲突**：`ensure_strict_json_schema` 遇到 `additionalProperties: true` 会抛出 `UserError`（[strict_schema.py#L95-L99](../../src/core/strict_schema.py#L95-L99)）。`build_output_schema` 捕获该 `UserError` 后将 `strict_json_schema` 置为 `None`（[output_schema.py#L270-L273](../../src/core/output_schema.py#L270-L273)），使合法的业务 `BaseModel` 自动平滑降级到 `raw_json_schema` Prompt 注入，而不是阻断开发。
3. **坑点三：中转站不兼容或静默忽略 `response_format`**：`RunConfig.use_native_response_format=False` 允许按端点一键关闭原生参数；更重要的是，**即使走原生路径，`_execute_loop` 仍然强制执行本地 `output_schema.validate_text()` 校验与自愈重试**（[runner.py#L642-L643](../../src/core/runner.py#L642-L643)），兜底某些网关静默忽略约束或返回 Markdown 包裹 JSON 的异常。
4. **坑点四：复杂 Pydantic 类型无法直接写 SQLite/JSON**：`validate_text` 返回 `validated.model_dump(mode="json")`（[output_schema.py#L246](../../src/core/output_schema.py#L246)），提前将 `UUID`、`datetime`、`Decimal`、`StrEnum`、嵌套 `BaseModel` 转换为纯 JSON 原生结构，确保 `RunSnapshot.final_output_parsed` 在 Step 6 落盘 SQLite 时零序列化异常。

### 2.4 为何必须透传 Gemini `thought_signature`（`extra_content`）与 DeepSeek `reasoning_content`？

多厂商思考模型（Reasoning Models）在多轮工具调用（Interleaved Thinking）协议上存在隐蔽但致命的兼容性坑点：

- **Gemini `extra_content`（含 `google.thought_signature`）**：Gemini 2.5 / 3.x 通过 OpenAI 兼容网关发起 function call 时，会在流式 `delta.tool_calls[i].extra_content` 中携带加密思维签名。如果在下一轮提交对话历史时只序列化标准 `id/type/function` 而丢弃 `extra_content`，上游网关会直接拒绝请求（HTTP 400）或导致模型丧失上一轮推理状态。
- **DeepSeek / 思考模型 `reasoning_content`**：推理模型在 `delta.reasoning_content` 中流式返回思考链。部分推理 API 要求在多轮工具调用未完成前，将本轮 `assistant` 消息的 `reasoning_content` 原样回传，以保持上下文连贯。

Open-Agent 打通了 4 步全链路透传（均为可选零侵入字段）：
1. **流式解码**：[openai_compat.py#L184-L205](../../src/providers/openai_compat.py#L184-L205) 将 `delta.reasoning_content` 存入 `ModelChunk.reasoning_delta`，将 `tc.extra_content` 存入 `ModelChunk.extra_content`。
2. **分片聚合**：[runner.py#L933-L948](../../src/core/runner.py#L933-L948) 与 [runner.py#L172](../../src/core/runner.py#L172) 将其聚合到 `ModelResponse.reasoning_content` 与 `ToolCall.extra_content`。
3. **快照留存**：[runner.py#L606-L616](../../src/core/runner.py#L606-L616) 将 `reasoning_content` 写入 `Message.metadata["reasoning_content"]`，`extra_content` 随 `ToolCall` 留存。
4. **下轮回放**：[openai_compat.py#L54-L61](../../src/providers/openai_compat.py#L54-L61) 的 `_serialize_message` 在构造下一轮 HTTP JSON body 时原样还原 `tool_calls[i]["extra_content"]` 与 `payload["reasoning_content"]`。

### 2.5 为何将 `last_compact_turn` 上移至 `RunSnapshot` 并用 `finally` 双向同步？

这是一个极其典型的“隐藏状态被每轮重构冲掉”的架构缺陷修复：

- **缺陷成因**：在 `Runner._execute_loop()` 中，为了保持每轮上下文干净，每进入新的一轮都会构造全新的 `TurnContext(...)`（[runner.py#L563-L570](../../src/core/runner.py#L563-L570)）。此前如果 `last_compact_turn` 仅存在于 `TurnContext` 上，当第 1 轮压缩中间件将 `ctx.last_compact_turn = 1` 后，第 2 轮新建 `TurnContext` 会将其重新初始化为 `-999`，导致 `RunConfig.compact_cooldown_turns = 3` 冷却机制彻底形同虚设，高水位上下文会在连续每轮重复触发昂贵的摘要压缩。
- **持久化刚需**：Step 6 进程崩溃恢复后，从 SQLite 恢复的是 `RunSnapshot` 而非内存态的 `TurnContext`，将 `last_compact_turn: int = -999` 提升至 `RunSnapshot`（[types.py#L225](../../src/core/types.py#L225)）即可天然落盘恢复。
- **双向同步防漏**：每轮入口以 `last_compact_turn=snapshot.last_compact_turn` 初始化 `ctx`（[runner.py#L567](../../src/core/runner.py#L567)），并在覆盖整轮逻辑的 `try ... finally` 块里无条件执行 `snapshot.last_compact_turn = ctx.last_compact_turn`（[runner.py#L710-L712](../../src/core/runner.py#L710-L712)），确保即便中途遇到工具继续、Handoff、`cancelled_midstream`、`CancelledError` 或未捕获异常，写回依然 100% 生效。

### 2.6 并发安全与自愈重试防振荡设计

1. **`parent_run_id` 与 `validation_retries` 严禁挂在 `Runner` 实例 `self` 上**：同一 `Runner` 实例会被并发调用多个 `run()` / `run_streamed()`，且单轮内可通过 `asyncio.gather` 并行派生多个 `as_tool()` 子 Agent（甚至 2 层嵌套）。将 `parent_run_id` 显式作为参数穿透 `_execute_loop` / `_call_model_turn` / `_execute_turn_actions` / `_execute_function_tools` / `_emit_trace`，将 `validation_retries` 驻留于 `_execute_loop` 协程栈帧，从根本上消除协程切换引发的状态串扰。
2. **`validation_retries` 的重置策略**：
   - 触发 `_NextStepHandoff` 切换 `active_agent` 时清零 `validation_retries = 0`（[runner.py#L708](../../src/core/runner.py#L708)），因为新专家 Agent 拥有独立的输出契约与重试配额。
   - 触发 `_NextStepRunAgain`（普通工具调用）时**刻意不重置** `validation_retries`，防止失控模型陷入“输出非法 JSON → 被纠偏 → 改调一次工具 → 再输出非法 JSON”的无限振荡以绕过 `max_output_validation_retries`。
3. **协作取消与 HTTP 流回收（借鉴 OpenSandbox 异步资源管理原则）**：仅靠轮询 `cancel_event.is_set()` 无法打断阻塞在 `resp.aiter_lines()` 的在途网络流。`_call_model_turn` 使用 `asyncio.wait({consume_task, cancel_task}, return_when=asyncio.FIRST_COMPLETED)`（[runner.py#L862-L883](../../src/core/runner.py#L862-L883)），一旦取消信号到达立即取消并 `await` 回收 `consume_task`，促使 `OpenAICompatibleProvider.stream` 退出 `async with self._client.stream(...)` 立刻关闭底层 HTTP 连接，且严禁吞掉 `asyncio.CancelledError`。

---

## 3. 文件变更地图与推荐阅读顺序

### 3.1 推荐阅读路线（自底向上，约 40–60 分钟完整掌握）

```text
第 1 站：设计蓝图与契约边界（5 min）
  ADR-001-contract-extensions.md -> step1_spec.md -> types.py -> protocols.py -> exceptions.py -> trace.py

第 2 站：Schema 规整、工具与结构化输出三剑客（15 min）
  strict_schema.py -> output_schema.py -> tool.py -> handoffs.py

第 3 站：网络流与跨厂商兼容层（8 min）
  openai_compat.py

第 4 站：核心状态机与异步取消引擎（15 min）
  runner.py -> __init__.py

第 5 站：示例与离线验收测试（10 min）
  01_runner_stream_and_handoff.py -> test_output_schema.py -> test_runner.py -> test_openai_compat.py -> test_tool.py -> test_handoffs.py
```

### 3.2 文件与核心符号精确行号索引

| 序号 | 文件路径（可点击跳转） | Step 1 状态 | 核心类 / 函数与精确行号 |
| :---: | :--- | :---: | :--- |
| 1 | [ADR-001-contract-extensions.md](../../docs/adr/ADR-001-contract-extensions.md#L1-L22) | 契约依据 | `types.py` / `protocols.py` / `trace.py` / `exceptions.py` 增量清单 ([L7-L22](../../docs/adr/ADR-001-contract-extensions.md#L7-L22)) |
| 2 | [step1_spec.md](../../docs/specs/step1_spec.md#L1-L309) | 规格基线 | 路由矩阵 ([L174-L190](../../docs/specs/step1_spec.md#L174-L190)) · 状态机 ([L191-L238](../../docs/specs/step1_spec.md#L191-L238)) · AC1–AC6 ([L286-L309](../../docs/specs/step1_spec.md#L286-L309)) |
| 3 | [types.py](../../src/core/types.py#L1-L304) | ADR-001 冻结 | `ToolCall` ([L36-L45](../../src/core/types.py#L36-L45)) · `Message` ([L48-L57](../../src/core/types.py#L48-L57)) · `ModelChunk` ([L71-L83](../../src/core/types.py#L71-L83)) · `RunConfig` ([L185-L203](../../src/core/types.py#L185-L203)) · `RunSnapshot` ([L206-L228](../../src/core/types.py#L206-L228)) · `TurnContext` ([L260-L269](../../src/core/types.py#L260-L269)) · `Agent` ([L289-L304](../../src/core/types.py#L289-L304)) |
| 4 | [protocols.py](../../src/core/protocols.py#L1-L204) | ADR-001 冻结 | `ModelProvider` ([L30-L43](../../src/core/protocols.py#L30-L43)) · `TokenCounter` ([L47-L60](../../src/core/protocols.py#L47-L60)) · `ToolOutputGuardrail` ([L88-L99](../../src/core/protocols.py#L88-L99)) · `AgentRunner` ([L193-L204](../../src/core/protocols.py#L193-L204)) |
| 5 | [exceptions.py](../../src/core/exceptions.py#L1-L53) | ADR-001 冻结 | `UserError` ([L10-L11](../../src/core/exceptions.py#L10-L11)) · `ModelBehaviorError` ([L14-L15](../../src/core/exceptions.py#L14-L15)) · `OutputValidationError` ([L18-L19](../../src/core/exceptions.py#L18-L19)) · `MaxTurnsExceeded` ([L22-L23](../../src/core/exceptions.py#L22-L23)) · `MaxHandoffsExceeded` ([L26-L27](../../src/core/exceptions.py#L26-L27)) · `MaxSubagentDepthExceeded` ([L30-L31](../../src/core/exceptions.py#L30-L31)) |
| 6 | [trace.py](../../src/core/trace.py#L1-L95) | ADR-001 冻结 | `TraceEvent` ([L12-L23](../../src/core/trace.py#L12-L23)) · `JsonlTracer.emit` ([L43-L71](../../src/core/trace.py#L43-L71)) · `summarize` ([L73-L95](../../src/core/trace.py#L73-L95)) |
| 7 | [strict_schema.py](../../src/core/strict_schema.py#L1-L157) | 注释规范化 | `_resolve_ref` ([L35-L55](../../src/core/strict_schema.py#L35-L55)) · `ensure_strict_json_schema` ([L58-L73](../../src/core/strict_schema.py#L58-L73)) · `_ensure_strict` ([L76-L157](../../src/core/strict_schema.py#L76-L157)) |
| 8 | [output_schema.py](../../src/core/output_schema.py#L1-L280) | **Step 1 新增** | `_normalize_schema_name` ([L38-L41](../../src/core/output_schema.py#L38-L41)) · `_format_validation_error` ([L44-L69](../../src/core/output_schema.py#L44-L69)) · `extract_json_payload` ([L72-L139](../../src/core/output_schema.py#L72-L139)) · `OutputSchema` ([L142-L246](../../src/core/output_schema.py#L142-L246)) · `build_output_schema` ([L249-L280](../../src/core/output_schema.py#L249-L280)) |
| 9 | [tool.py](../../src/core/tool.py#L1-L361) | 注释规范化 | `FuncSchema` ([L42-L76](../../src/core/tool.py#L42-L76)) · `parse_func_docstring` ([L79-L136](../../src/core/tool.py#L79-L136)) · `_collect_localns` ([L152-L174](../../src/core/tool.py#L152-L174)) · `build_function_schema` ([L185-L262](../../src/core/tool.py#L185-L262)) · `serialize_tool_output` ([L265-L275](../../src/core/tool.py#L265-L275)) · `function_tool` ([L305-L361](../../src/core/tool.py#L305-L361)) |
| 10 | [handoffs.py](../../src/core/handoffs.py#L1-L214) | 注释规范化 | `normalize_handoff_tool_name` ([L44-L54](../../src/core/handoffs.py#L44-L54)) · `remove_all_tools` ([L65-L80](../../src/core/handoffs.py#L65-L80)) · `Handoff` ([L83-L114](../../src/core/handoffs.py#L83-L114)) · `handoff` ([L117-L197](../../src/core/handoffs.py#L117-L197)) · `resolve_handoffs` ([L200-L214](../../src/core/handoffs.py#L200-L214)) |
| 11 | [openai_compat.py](../../src/providers/openai_compat.py#L1-L279) | 注释规范化 | `ProviderHTTPError` ([L25-L31](../../src/providers/openai_compat.py#L25-L31)) · `_serialize_message` ([L34-L62](../../src/providers/openai_compat.py#L34-L62)) · `_parse_usage` ([L65-L90](../../src/providers/openai_compat.py#L65-L90)) · `OpenAICompatibleProvider.stream` ([L125-L174](../../src/providers/openai_compat.py#L125-L174)) · `_decode_event` ([L176-L210](../../src/providers/openai_compat.py#L176-L210)) · `assemble_stream_response` ([L213-L279](../../src/providers/openai_compat.py#L213-L279)) |
| 12 | [runner.py](../../src/core/runner.py#L1-L1146) | **Step 1 核心改造** | `StreamedRunResult` ([L178-L251](../../src/core/runner.py#L178-L251)) · `Runner.run` ([L338-L383](../../src/core/runner.py#L338-L383)) · `run_streamed` ([L385-L449](../../src/core/runner.py#L385-L449)) · `as_tool` ([L451-L504](../../src/core/runner.py#L451-L504)) · `_execute_loop` ([L506-L752](../../src/core/runner.py#L506-L752)) · `_call_model_turn` ([L754-L907](../../src/core/runner.py#L754-L907)) · `_apply_chunk` ([L909-L948](../../src/core/runner.py#L909-L948)) · `_execute_turn_actions` ([L950-L1079](../../src/core/runner.py#L950-L1079)) · `_execute_function_tools` ([L1081-L1146](../../src/core/runner.py#L1081-L1146)) |
| 13 | [`__init__.py`](../../src/core/__init__.py#L1-L161) | **Step 1 更新导出** | 新增导出 `OutputSchema`、`build_output_schema`、`extract_json_payload` ([L25-L29](../../src/core/__init__.py#L25-L29), [L117](../../src/core/__init__.py#L117), [L150-L152](../../src/core/__init__.py#L150-L152)) |
| 14 | [01_runner_stream_and_handoff.py](../../examples/01_runner_stream_and_handoff.py#L1-L94) | 示例脚本 | `get_order_status` ([L25-L33](../../examples/01_runner_stream_and_handoff.py#L25-L33)) · `main` ([L36-L90](../../examples/01_runner_stream_and_handoff.py#L36-L90)) |
| 15 | [test_output_schema.py](../../tests/test_output_schema.py#L1-L1457) | **Step 1 新增测试** | 17 个离线测试，全量覆盖 AC1–AC5 与 QA 深度边界（1,457 行） |
| 16 | [test_runner.py](../../tests/test_runner.py#L1-L392) | 既有核心测试 | `ScriptedProvider` ([L20-L56](../../tests/test_runner.py#L20-L56)) + 6 个 Runner 核心场景测试 |
| 17 | [test_openai_compat.py](../../tests/test_openai_compat.py#L1-L261) | 既有 Provider 测试 | 6 个 SSE / 缓存 / 取消 / 元数据回放测试 |
| 18 | [test_tool.py](../../tests/test_tool.py#L1-L113) | 既有工具测试 | 5 个 `strict_schema` 与 `@function_tool` 测试 |
| 19 | [test_handoffs.py](../../tests/test_handoffs.py#L1-L93) | 既有 Handoff 测试 | 4 个命名规整、过滤器、载荷回调与冲突检测测试 |

---

## 4. 逐文件 / 逐类 / 逐变量 / 逐函数深度拆解

### 4.1 `src/core/output_schema.py` — 结构化输出 Schema 编译与容错校验

文件入口：[src/core/output_schema.py](../../src/core/output_schema.py#L1-L280)

#### 4.1.1 常量、类字段与关键局部变量全表

| 名称 | 所属作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_SCHEMA_NAME_RE` | 模块常量 ([L30](../../src/core/output_schema.py#L30)) | `re.Pattern[str]` | 匹配非法 Schema 名称字符 `[^a-zA-Z0-9_-]+` | 模块导入期编译，不可变 |
| `_FENCED_BLOCK_RE` | 模块常量 ([L32](../../src/core/output_schema.py#L32)) | `re.Pattern[str]` | 匹配 Markdown 围栏代码块（捕获组 1 为 `json`/`JSON` 可选语言标记，组 2 为非贪婪正文，`re.DOTALL`） | 模块导入期编译，不可变 |
| `_MAX_VALIDATION_ERROR_ITEMS` | 模块常量 ([L34](../../src/core/output_schema.py#L34)) | `int` (`8`) | 校验失败摘要最多保留的错误条目数 | 防止大量字段缺失淹没自愈上下文 |
| `_MAX_VALIDATION_ERROR_CHARS` | 模块常量 ([L35](../../src/core/output_schema.py#L35)) | `int` (`1000`) | 校验失败摘要总字符数硬上限 | 超长时截断为 `summary[:997] + "..."` |
| `OutputSchema.model_cls` | `OutputSchema` ([L154](../../src/core/output_schema.py#L154)) | `type[BaseModel]` | 开发者声明的 `pydantic.BaseModel` 子类 | 冻结 dataclass，由 `build_output_schema` 构造 |
| `OutputSchema.name` | `OutputSchema` ([L155](../../src/core/output_schema.py#L155)) | `str` | 规整后的 Schema 名称（ASCII、≤64 字符、空回退 `"structured_output"`） | 构造后只读，用于 `response_format` 与提示词 |
| `OutputSchema.raw_json_schema` | `OutputSchema` ([L156](../../src/core/output_schema.py#L156)) | `dict[str, Any]` | Pydantic 原始 JSON Schema（已移除顶层 `"title"`） | 严格化失败时的降级提示词数据源 |
| `OutputSchema.strict_json_schema` | `OutputSchema` ([L157](../../src/core/output_schema.py#L157)) | `dict[str, Any] \| None` | 经 `ensure_strict_json_schema` 规整后的严格 Schema；不可严格化时为 `None` | 决定 `to_openai_response_format()` 能否走原生路径 |
| `tagged_blocks` / `untagged_blocks` | `extract_json_payload` ([L101-L102](../../src/core/output_schema.py#L101-L102)) | `list[str]` | 显式标记 `json`/`JSON` 与无语言标记的 Markdown 代码块正文列表 | 单次提取内收集，拼接为 `ordered_blocks` 保障标记块优先 |
| `decoder` / `search_pos` / `brace_idx` | `extract_json_payload` ([L123-L136](../../src/core/output_schema.py#L123-L136)) | `JSONDecoder` / `int` | 裸 JSON 对象扫描解码器与游标 | 循环向后推进直到首个合法 `dict` 或无 `"{"` |
| `schema_source` / `schema_json` | `build_prompt_instruction` ([L186-L196](../../src/core/output_schema.py#L186-L196)) | `dict[str, Any]` / `str` | 优先选 `strict_json_schema`，降级选 `raw_json_schema`；按 key 排序紧凑序列化 | 保证同一 Agent 多轮请求的 `system` 提示词字节级稳定 |

#### 4.1.2 核心函数与方法逐项剖析

1. **`_normalize_schema_name(model_cls: type[BaseModel]) -> str`** ([output_schema.py#L38-L41](../../src/core/output_schema.py#L38-L41))
   - **逻辑**：将 `model_cls.__name__` 中的非 `[a-zA-Z0-9_-]` 连续字符替换为 `"_"`，去除首尾 `"_"` 并截断至 64 字符；若结果为空串（如纯中文类名 `class 中文输出(BaseModel)`），兜底返回 `"structured_output"`。
   - **异常语义**：纯字符串计算，无异常。

2. **`_format_validation_error(schema_name: str, exc: ValidationError) -> str`** ([output_schema.py#L44-L69](../../src/core/output_schema.py#L44-L69))
   - **输入/输出**：接收 Schema 名与 Pydantic `ValidationError`，返回受控摘要文本。
   - **核心逻辑分支**：
     - 调用 `exc.errors(include_url=False)` 去掉 Pydantic 官网文档链接，节省 Token。
     - 最多遍历前 8 条错误，将 `loc` 元组拼接为点分路径（空元组显示 `<root>`），格式化为 `- {loc}: {msg} ({err_type})`。
     - 若总错数 > 8，追加省略计数行 `- ... ({omitted} more errors omitted)`。
     - 拼装头部 `Output validation failed for '{schema_name}':\n...`，超过 1000 字符时硬截断为前 997 字符 + `"..."`。

3. **`extract_json_payload(raw_text: str) -> str`** ([output_schema.py#L72-L139](../../src/core/output_schema.py#L72-L139))
   - **5 级确定性提取优先级**：
     - **Step 1 ([L89-L91](../../src/core/output_schema.py#L89-L91))**：`raw_text.strip()` 为空则直接返回 `""`。
     - **Step 2 ([L93-L98](../../src/core/output_schema.py#L93-L98))**：尝试 `json.loads(text)`，成功即走纯 JSON 快速路径返回 `text`。
     - **Step 3 ([L100-L120](../../src/core/output_schema.py#L100-L120))**：正则遍历所有 Markdown 围栏块，按 `[*tagged_blocks, *untagged_blocks]` 排序。依次跳过空块并尝试 `json.loads(block)`，命中即返回；若存在围栏块但全部有 JSON 语法错误，则返回 `ordered_blocks[0]`（而非回退原文），以便后续 Pydantic 校验报出围绕该块正文的精确语法错误。
     - **Step 4 ([L122-L136](../../src/core/output_schema.py#L122-L136))**：用 `json.JSONDecoder().raw_decode(text, brace_idx)` 从每个 `"{"` 处扫描完整 JSON 值，仅当解码结果为 `dict` 时返回切片 `text[brace_idx:end_idx]`。由于使用标准词法解析器而非括号计数，JSON 字符串内部包含花括号或转义引号（如 `"say \"hi {world}\""`）不会被误切。
     - **Step 5 ([L138-L139](../../src/core/output_schema.py#L138-L139))**：全部未命中时原样返回去空白后的 `text`，交由 `validate_text` 统一抛出 `OutputValidationError`。

4. **`OutputSchema.to_openai_response_format(self) -> dict[str, Any] | None`** ([output_schema.py#L159-L174](../../src/core/output_schema.py#L159-L174))
   - 若 `self.strict_json_schema is None` 返回 `None`；否则返回标准 OpenAI `json_schema` 字典并对 `schema` 执行 `copy.deepcopy`，避免上游 Provider 或调用方修改字典污染缓存的 `OutputSchema`。

5. **`OutputSchema.build_prompt_instruction(self) -> str`** ([output_schema.py#L176-L203](../../src/core/output_schema.py#L176-L203))
   - 优先选用 `strict_json_schema`，降级使用 `raw_json_schema`；启用 `ensure_ascii=False, sort_keys=True, separators=(",", ":")` 保证跨轮确定性序列化；提示词显式强调“仅在产出最终回复（不调用工具）时输出单个合法 JSON 对象，不加解释或围栏”。

6. **`OutputSchema.build_retry_feedback(self, error_detail: str) -> str`** ([output_schema.py#L205-L219](../../src/core/output_schema.py#L205-L219))
   - 构造 `role="user"` 纠偏消息，嵌入目标 Schema 名与精简错误摘要，引导模型修正后仅回复单个合法 JSON 对象。

7. **`OutputSchema.validate_text(self, raw_text: str) -> Any`** ([output_schema.py#L221-L246](../../src/core/output_schema.py#L221-L246))
   - 先执行 `extract_json_payload(raw_text)`；若候选串为空则抛 `OutputValidationError("Empty model output; ...")`。
   - 调用 `self.model_cls.model_validate_json(candidate)`：同步覆盖 JSON 语法解析、顶层类型校验（拒绝数组/null/标量）与 Pydantic 字段约束。
   - 捕获 `ValidationError` 后通过 `_format_validation_error` 包装为 `OutputValidationError` 抛出（保留异常链 `from exc`）。
   - 校验通过后返回 `validated.model_dump(mode="json")`，保证结果可直接 `json.dumps` 持久化。

8. **`build_output_schema(output_type: type[Any]) -> OutputSchema`** ([output_schema.py#L249-L280](../../src/core/output_schema.py#L249-L280))
   - **Fail-Fast 校验 ([L261-L264](../../src/core/output_schema.py#L261-L264))**：严格检查 `isinstance(output_type, type) and issubclass(output_type, BaseModel)`，拦截 `int`/`dict`/`list[int]`/`TypedDict`/`dataclass`/`BaseModel` 实例/`None` 等非法入参并立即抛 `UserError`。
   - **编译与降级 ([L266-L280](../../src/core/output_schema.py#L266-L280))**：生成 `raw_schema` 并移除顶层 `"title"`；尝试 `ensure_strict_json_schema(raw_schema)`，捕获 `UserError`（如 `dict[str, Any]` 产生 `additionalProperties: True`）时令 `strict_schema = None` 实现平滑降级。

---

### 4.2 `src/core/runner.py` — 统一流式主循环、路由与取消引擎

文件入口：[src/core/runner.py](../../src/core/runner.py#L1-L1146)

#### 4.2.1 常量、类字段与关键局部变量全表

| 名称 | 所属作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_STREAM_END_SENTINEL` | 模块常量 ([L107](../../src/core/runner.py#L107)) | `object` | 流式事件队列结束哨兵单例 | `_driver()` `finally` 推送，通知 `stream_events()` 终止消费 |
| `_NextStep` | 类型别名 ([L99-L104](../../src/core/runner.py#L99-L104)) | 联合类型 | 单轮动作决策判别联合（`FinalOutput` / `Handoff` / `HandoffLimitReached` / `RunAgain`） | `_execute_turn_actions` 返回，`_execute_loop` 分支消费 |
| `_ProcessedResponse` | 内部 dataclass ([L61-L72](../../src/core/runner.py#L61-L72)) | `function_calls` / `handoff_calls` / `unknown_calls` | 本轮模型 `tool_calls` 分类容器 | 每轮动作分发期创建，冻结不可变 |
| `StreamedRunResult._queue` | `StreamedRunResult` ([L196](../../src/core/runner.py#L196)) | `asyncio.Queue[StreamEvent \| BaseException \| object]` | 后台驱动与前端消费之间的无界异步队列 | `run_streamed` 创建，承载事件、异常与哨兵 |
| `StreamedRunResult._task` | `StreamedRunResult` ([L197](../../src/core/runner.py#L197)) | `asyncio.Task[RunSnapshot]` | 执行 `_driver()` 的后台 Task | `run_streamed` 调度，结束或提前 `break` 时回收 |
| `StreamedRunResult._snapshot` | `StreamedRunResult` ([L198](../../src/core/runner.py#L198)) | `RunSnapshot` | 与主循环共享的实时快照引用 | 随轮次推进就地更新，通过只读属性暴露 |
| `StreamedRunResult._cancel_event` | `StreamedRunResult` ([L199](../../src/core/runner.py#L199)) | `asyncio.Event` | 协作式取消信号（外部传入或自动新建） | `cancel()` 或 `stream_events()` 提前退出时置位 |
| `Runner._provider` | `Runner` ([L275](../../src/core/runner.py#L275)) | `ModelProvider` | 底层流式 LLM Provider | `Runner` 构造期注入，无可变状态 |
| `Runner._tracer` | `Runner` ([L276](../../src/core/runner.py#L276)) | `JsonlTracer \| None` | 可选 JSONL 观测记录器 | `Runner` 构造期注入 |
| `Runner._token_counters` | `Runner` ([L279](../../src/core/runner.py#L279)) | `dict[str, TokenCounter]` | 按模型名缓存的计数器表（跨轮保留 EWMA 校准系数） | `_get_token_counter` 惰性填充 |
| `Runner._include_strict_tool_flag` | `Runner` ([L280](../../src/core/runner.py#L280)) | `bool` | 是否在 OpenAI `tools` 条目里附带 `"strict": True` | 构造期配置（默认 `False` 以兼容中转站） |
| `Runner._raise_on_limit` | `Runner` ([L281](../../src/core/runner.py#L281)) | `bool` | 触达 `max_turns`/`max_handoffs` 或校验重试耗尽时是否抛异常 | `False` 时写 `snapshot.status="failed"` 优雅返回 |
| `active_agent` | `_execute_loop` ([L519](../../src/core/runner.py#L519)) | `Agent` | 当前活跃执行 Agent | 初始为入口 `agent`，Handoff 时切换为 `next_step.new_agent` |
| `validation_retries` | `_execute_loop` ([L521](../../src/core/runner.py#L521)) | `int` | 当前 `active_agent` 的结构化校验重试计数 | 每次重试 `+1`；Handoff 切 Agent 时清 `0`；普通工具调用不清 `0` |
| `compiled_output_type` / `output_schema` | `_execute_loop` ([L523-L524](../../src/core/runner.py#L523-L524)) | `Any` / `OutputSchema \| None` | 本次运行作用域内缓存的已编译 Schema | 每轮顶部按对象身份 `is` 检测是否切换或清空 |
| `parent_run_id` | `_execute_loop` 等 ([L515](../../src/core/runner.py#L515)) | `str \| None` | 父级运行 ID，串联子 Agent 观测链路 | 纯协程栈参数穿透，并发绝对隔离 |
| `ctx` | `_execute_loop` ([L563](../../src/core/runner.py#L563)) | `TurnContext` | 单轮执行上下文信封 | 每轮重建（读入 `snapshot.last_compact_turn`），轮末 `finally` 写回 |
| `tc_slots` | `_call_model_turn._consume` ([L816](../../src/core/runner.py#L816)) | `dict[int, dict[str, Any]]` | 按 `tool_call_index` 聚合 SSE 分片的槽位字典 | 消费流期累积 `id`/`name`/`arguments`/`extra_content`，流末有序收口 |
| `consume_task` / `cancel_task` | `_call_model_turn` ([L862-L863](../../src/core/runner.py#L862-L863)) | `asyncio.Task` | 流消费任务与取消事件等待任务 | `FIRST_COMPLETED` 竞态，双方均在 `finally` 保证取消并 `await` 回收 |

#### 4.2.2 核心函数与方法逐项剖析

1. **模块级辅助函数**
   - `_extract_final_output(snapshot)` ([L110-L115](../../src/core/runner.py#L110-L115))：逆序查找最后一条非空 `assistant` 消息文本；为空时返回 `""`。用于 `StreamedRunResult.final_output` 与 `as_tool()` 返回值。
   - `_resolve_instructions(agent, ctx)` ([L118-L125](../../src/core/runner.py#L118-L125))：兼容静态字符串、同步回调与异步 `InstructionsProvider` 回调。
   - `_process_model_response(response, tools_by_name, handoffs_by_name)` ([L128-L150](../../src/core/runner.py#L128-L150))：将 `response.tool_calls` 分流为 `handoff_calls`、`function_calls` 与 `unknown_calls`（因 `resolve_handoffs` 已禁止重名，分类互斥确定）。
   - `_finalize_tool_calls(tc_slots)` ([L153-L175](../../src/core/runner.py#L153-L175))：按 `sorted(tc_slots)` 有序收口流式工具调用；空参数默认 `"{}"`；非对象 JSON 包装为 `{"_raw": decoded}`；**损坏 JSON 不立即崩溃**，而是写入 `{"_parse_error": raw_args}`，交由工具/Handoff 处理器转为 `ModelBehaviorError` 后回填 `role="tool"` 让模型自愈；同时完整保留 `extra_content`。

2. **`StreamedRunResult`（流式句柄）** ([runner.py#L178-L251](../../src/core/runner.py#L178-L251))
   - **只读属性**：`snapshot` ([L202](../../src/core/runner.py#L202))、`final_output` ([L207](../../src/core/runner.py#L207))、Step 1 新增 `final_output_parsed` ([L212-L214](../../src/core/runner.py#L212-L214))（运行中保持 `None`，校验通过后返回 JSON 兼容结构）、`is_complete` ([L217](../../src/core/runner.py#L217))。
   - **`cancel()`** ([L221-L225](../../src/core/runner.py#L221-L225))：先置位 `_cancel_event` 再取消未完成的 `_task`，兼顾协作式与强制取消。
   - **`stream_events()`** ([L227-L251](../../src/core/runner.py#L227-L251))：
     - 循环从 `_queue.get()` 读取元素：遇到 `_STREAM_END_SENTINEL` 正常退出；遇到 `BaseException` 时先调用 `self._task.exception()` 消费 Task 异常引用（防止 Python GC 打印 `Task exception was never retrieved` 警告）再重新抛出。
     - **`finally` 强回收语义 ([L243-L251](../../src/core/runner.py#L243-L251))**：消费端提前 `break` 或消费逻辑抛错时，若 `_task` 仍在运行，立即置位 `_cancel_event`、调用 `_task.cancel()` 并 `await self._task`（抑制 `CancelledError/Exception`），彻底杜绝悬空后台协程与 HTTP 连接泄漏。

3. **公开入口方法：`run` / `run_streamed` / `as_tool`**
   - **`_init_snapshot(...)`** ([L314-L336](../../src/core/runner.py#L314-L336))：浅拷贝外部 `messages` 避免修改调用方列表，按需追加 `user_input`；两者皆空则 Fail-Fast 抛 `UserError`；自动生成 `run_{uuid12}`。
   - **`run(...)`** ([L338-L383](../../src/core/runner.py#L338-L383))：新增关键字参数 `parent_run_id: str | None = None`，调用 `_execute_loop(..., event_sink=None, parent_run_id=parent_run_id)`。
   - **`run_streamed(...)`** ([L385-L449](../../src/core/runner.py#L385-L449))：同步方法（需在活跃事件循环内调用）。构造 `effective_cancel` 与无界 `queue`，启动后台 `_driver()` Task：正常执行 `_execute_loop(..., event_sink=queue.put_nowait, parent_run_id=parent_run_id)`；若抛任何 `BaseException`（含 `OutputValidationError` / `UserError` / `CancelledError`）先 `queue.put_nowait(exc)` 再 `raise`；`finally` 必推 `_STREAM_END_SENTINEL`。
   - **`as_tool(...)`** ([L451-L504](../../src/core/runner.py#L451-L504))：用 `@function_tool` 包装内部协程 `_invoke_subagent(ctx: TurnContext, task: str) -> str`。
     - 校验 `next_depth = ctx.snapshot.subagent_depth + 1 > ctx.config.max_subagent_depth` 时抛 `MaxSubagentDepthExceeded`。
     - 生成带父 ID 前缀的 `sub_run_id`，调用 `self.run(..., parent_run_id=ctx.snapshot.run_id, cancel_event=ctx.cancel_event, user_context=ctx.user_context, subagent_depth=next_depth)`。
     - 将子运行的 `total_input_tokens`、`total_output_tokens`、`cached_input_tokens` 向上累加到 `ctx.snapshot`，保持父快照 Token 账本准确；返回值维持 `_extract_final_output(sub_snapshot)` 纯文本契约。

4. **核心状态机：`Runner._execute_loop(...)`** ([runner.py#L506-L752](../../src/core/runner.py#L506-L752))
   - **进入前 ([L518-L533](../../src/core/runner.py#L518-L533))**：记录 `t_run_start`，初始化协程栈局部变量 `active_agent`、`validation_retries = 0`、`compiled_output_type = None`、`output_schema = None`，发送 `run_start` Trace（携带 `parent_run_id`）。
   - **循环顶部卫兵 ([L537-L558](../../src/core/runner.py#L537-L558))**：
     1. 检查 `cancel_event.is_set()` → 标记 `status="cancelled"`, `termination_reason="cancelled_by_event"` 并 `break`。
     2. 检查 `snapshot.turn_count >= config.max_turns` → 标记 `status="failed"`, `termination_reason=f"max_turns_exceeded:{config.max_turns}"`（按 `_raise_on_limit` 抛 `MaxTurnsExceeded`）并 `break`。**注意：该检查位于自愈重试之前，确保 `max_turns` 硬上限永远优先于 `max_output_validation_retries`**。
     3. 编译/缓存 `active_agent.output_type` → 若为 `None` 则清空缓存；若与 `compiled_output_type` 非同一对象则调用 `build_output_schema`（非法类型在此立即抛 `UserError`，零模型调用）。
   - **单轮执行与 `finally` 同步 ([L559-L712](../../src/core/runner.py#L559-L712))**：
     - 递增 `turn_count`，构造 `TurnContext(..., last_compact_turn=snapshot.last_compact_turn)`，发送 `turn_start` Trace + StreamEvent。
     - 调用 `_call_model_turn(...)`：若返回 `None` 说明流消费中途取消，设置 `status="cancelled"`, `termination_reason="cancelled_midstream"` 并 `break`。
     - 累加 3 项 Token，将本轮 `assistant` 消息（保留原文本、`tool_calls` 与 `metadata["reasoning_content"]`）追加到 `snapshot.messages`。
     - 调用 `_execute_turn_actions(...)` 并推送 `turn_end` StreamEvent。
     - **4 路 `_NextStep` 分发 ([L636-L709](../../src/core/runner.py#L636-L709))**：
       - `_NextStepFinalOutput`：无 `output_schema` 直接 `completed`；有 `output_schema` 则执行 `validate_text`。通过时写 `snapshot.final_output_parsed = parsed_output` 并 `completed`；抛 `OutputValidationError` 时：若 `validation_retries < config.max_output_validation_retries` 则 `validation_retries += 1`、追加纠偏 `user` 消息、写 `output_validation_retry` Trace（`error` 截断 500 字符）并 `continue`；耗尽时设 `status="failed"`, `termination_reason="output_validation_failed"`、写 `output_validation_failed` Trace，按 `_raise_on_limit` 抛 `OutputValidationError` 或 `break`。
       - `_NextStepHandoffLimitReached`：设 `status="failed"`, `termination_reason=f"max_handoffs_exceeded:{config.max_handoffs}"`，按 `_raise_on_limit` 抛 `MaxHandoffsExceeded` 或 `break`。
       - `_NextStepHandoff`：切换 `active_agent`、更新 `snapshot.active_agent`、**重置 `validation_retries = 0`** 并 `continue`。
       - `_NextStepRunAgain`：隐式进入下一轮（不重置 `validation_retries`）。
     - **`finally` 兜底 ([L710-L712](../../src/core/runner.py#L710-L712))**：无条件 `snapshot.last_compact_turn = ctx.last_compact_turn`。
   - **外部 `CancelledError` 捕获与收尾 ([L714-L752](../../src/core/runner.py#L714-L752))**：
     - 捕获 `asyncio.CancelledError` 时置 `status="cancelled"`, `termination_reason="cancelled_by_task"`，发 `run_end` Trace（带 `parent_run_id`），并**原样 `raise`**（严禁吞掉取消信号）。
     - 正常/软失败/协作取消退出循环后，发 `run_end` Trace（附完整 Token 汇总）与 `StreamEvent(kind="run_end", snapshot=snapshot)`，返回 `snapshot`。

5. **单轮模型调用：`Runner._call_model_turn(...)`** ([runner.py#L754-L907](../../src/core/runner.py#L754-L907))
   - 解析 `resolved_handoffs = resolve_handoffs(agent)`（顺带检测工具与 Handoff 重名冲突）并合并 `tool_schemas`。
   - 执行结构化输出双轨路由（[L780-L791](../../src/core/runner.py#L780-L791)）：决定下发 `response_format` 还是 `schema_prompt_suffix`。
   - 解析 `system_prompt` 并在降级时追加 `schema_prompt_suffix`（若原指令为空则直接以 `schema_prompt_suffix` 作为 `system` 消息），构造临时 `request_messages`。
   - 调用 `counter.count_messages(request_messages, tools=tool_schemas or None)` 计算 `local_estimate`。
   - 内部 `_consume()` 消费 `self._provider.stream(...)`：记录首包时间 `first_chunk_t` 计算 `ttft_ms`，委托 `_apply_chunk` 累积文本/思考链/工具分片并实时推送 `text_delta`，流末调用 `_finalize_tool_calls(tc_slots)` 组装 `ModelResponse`。
   - 若 `cancel_event is not None`：先快速检查 `cancel_event.is_set()`；否则并发起 `consume_task` 与 `cancel_task` 竞态（[L862-L883](../../src/core/runner.py#L862-L883)），若 `cancel_task` 先胜且 `consume_task` 未完成，取消并 `await consume_task` 后返回 `None`；`finally` 保证双方无一残留。
   - 若 API 返回了 `prompt_tokens > 0`，调用 `counter.observe_api_usage(local_estimate, response.usage.prompt_tokens)` 触发校准；写 `model_response` Trace（带 `parent_run_id`、`ttft_ms`、`local_prompt_estimate`、缓存命中数等）。

6. **分片合入：`Runner._apply_chunk(...)`** ([runner.py#L909-L948](../../src/core/runner.py#L909-L948))
   - `text_delta`：非空 `text` 追加到 `text_parts` 并实时推送 `StreamEvent(kind="text_delta")`；非空 `reasoning_delta` 追加到 `reasoning_parts`（不向前端文本流泄出思考链）。
   - `tool_call_delta`：按 `idx = chunk.tool_call_index or 0` 定位槽位，覆盖 `id`、拼接 `name` 与 `arguments`、覆盖 `extra_content`。

7. **动作分发：`Runner._execute_turn_actions(...)`** ([runner.py#L950-L1079](../../src/core/runner.py#L950-L1079))
   - 无任何工具/Handoff/未知调用 → 返回 `_NextStepFinalOutput(output=response.content)`。
   - **步骤 1（未知工具，[L972-L984](../../src/core/runner.py#L972-L984)）**：逐条回填 `role="tool"` 错误消息并记录 `tool_error` Trace，严格维持 `tool_call_id` 配对。
   - **步骤 2（普通工具，[L987-L994](../../src/core/runner.py#L987-L994)）**：委托 `_execute_function_tools` 并发执行。
   - **步骤 3（Handoff，[L997-L1077](../../src/core/runner.py#L997-L1077)）**：
     - 优先检查 `snapshot.handoff_count >= ctx.config.max_handoffs`（**在调用 `on_handoff` 回调之前拦截**）：为所有交接调用回填阻塞消息并返回 `_NextStepHandoffLimitReached()`。
     - 单轮存在多个 Handoff 请求时仅采纳首个 `primary_handoff`，对其余 `ignored_calls` 回填忽略说明以维持 OpenAI 协议合法性。
     - 调用 `await primary_handoff.on_invoke_handoff(ctx, primary_call.arguments)`：若载荷校验失败抛出 `ModelBehaviorError`，回填 `Handoff error: ...` 并返回 `_NextStepRunAgain()` 让模型重试。
     - 递增 `handoff_count`，回填 `{"assistant": target_agent.name}` 工具消息；若配置了 `input_filter`，传入 `HandoffInputData` 重塑 `snapshot.messages`；发出 `handoff` Trace 与 StreamEvent，返回 `_NextStepHandoff(new_agent=target_agent)`。
   - 否则（仅普通工具/未知工具）返回 `_NextStepRunAgain()`。

8. **工具并发执行：`Runner._execute_function_tools(...)`** ([runner.py#L1081-L1146](../../src/core/runner.py#L1081-L1146))
   - 内部 `_run_one`：若 `cancel_event.is_set()` 直接跳过并返回取消说明；否则推送 `tool_call_start`、计时执行 `await spec.handler(call.arguments, ctx)`。
   - **异常语义**：`asyncio.CancelledError` 原样重新抛出；`MaxSubagentDepthExceeded` 与其他 `Exception` 均捕获转为 `Tool error ({spec.name}): {exc}` 并置 `is_error = True` 回告模型自愈。
   - `await asyncio.gather(...)` 并发执行所有工具，按调用原顺序依次写入 `snapshot.messages`、写 `tool_call` / `tool_error` Trace（带 `parent_run_id`）并推送 `tool_call_output` StreamEvent。

---

### 4.3 `src/core/tool.py` — `@function_tool` 反射装饰器与参数校验

文件入口：[src/core/tool.py](../../src/core/tool.py#L1-L361)

#### 4.3.1 常量、类字段与关键局部变量全表

| 名称 | 所属作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_GOOGLE_SECTION_RE` | 模块常量 ([L28](../../src/core/tool.py#L28)) | `re.Pattern[str]` | 匹配 Google docstring 段落头（`Args:`/`Returns:`/`Raises:` 等） | 模块加载期编译 |
| `_GOOGLE_PARAM_RE` | 模块常量 ([L29](../../src/core/tool.py#L29)) | `re.Pattern[str]` | 匹配 Google 参数行 `name (type): desc` | 模块加载期编译 |
| `_SPHINX_PARAM_RE` | 模块常量 ([L30](../../src/core/tool.py#L30)) | `re.Pattern[str]` | 匹配 Sphinx `:param name: desc` 行 | 模块加载期编译 |
| `FuncDocumentation` | dataclass ([L33-L39](../../src/core/tool.py#L33-L39)) | `name`, `description`, `param_descriptions` | docstring 解析产出结果 | 仅在 `build_function_schema` 内瞬时使用 |
| `FuncSchema.params_model` | `FuncSchema` ([L58](../../src/core/tool.py#L58)) | `type[BaseModel]` | `pydantic.create_model` 动态生成的参数校验类 | 随 `_handler` 闭包常驻，供每次工具调用校验 |
| `FuncSchema.params_json_schema` | `FuncSchema` ([L59](../../src/core/tool.py#L59)) | `dict[str, Any]` | 暴露给 LLM 的参数 JSON Schema（按需严格化） | 存入 `ToolSpec.parameters` |
| `FuncSchema.takes_context` | `FuncSchema` ([L61](../../src/core/tool.py#L61)) | `bool` | 首参是否为运行时自动注入的 `TurnContext` | 决定是否从 LLM Schema 隐藏首参以及调用时是否前置 `[ctx]` |
| `frames` / `frame` | `_collect_localns` ([L156-L168](../../src/core/tool.py#L156-L168)) | `list[Any]` | 向上回溯最多 8 层的 Python 栈帧列表 | 用于解析 PEP 563 局部模型注解；`finally` 显式 `del frame` 防循环引用 |

#### 4.3.2 核心函数与方法逐项剖析

1. **`FuncSchema.to_call_args(self, data: BaseModel)`** ([tool.py#L64-L76](../../src/core/tool.py#L64-L76))
   - 按 `self.signature.parameters` 原顺序还原 `(positional, keyword)`：当 `self.takes_context and idx == 0` 时跳过首参；`POSITIONAL_ONLY` 与 `POSITIONAL_OR_KEYWORD` 进位置列表，其余进关键字字典。

2. **`parse_func_docstring(func)`** ([tool.py#L79-L136](../../src/core/tool.py#L79-L136))
   - 零外部依赖状态机（`in_args_section`、`current_param`、`reached_section`）：遇到段落/参数前归为摘要 `summary_lines`；兼容 Google 风格多行续写参数描述与 Sphinx `:param` 语法；遇到 `:return`/`:rtype`/`:raises` 或非参数段落时停止收集参数。

3. **`_is_context_annotation(annotation)`** ([tool.py#L139-L149](../../src/core/tool.py#L139-L149))
   - 3 路兼容检测：直接类比 `annotation is TurnContext`、PEP 563 字符串形式（末段等于 `"TurnContext"`）、以及 `Annotated[TurnContext, ...]` 递归解包。

4. **`_collect_localns(func)` 与 `_resolve_type_hints(func)`** ([tool.py#L152-L182](../../src/core/tool.py#L152-L182))
   - 在 `from __future__ import annotations` 场景下，函数内部（如测试函数或工厂函数）定义的局部 `BaseModel` 无法通过模块全局命名空间解析。`_collect_localns` 向上收集最多 8 层调用帧 `f_locals`（近层覆盖远层）以及函数闭包变量 `closure.globals / nonlocals`，传入 `get_type_hints(func, localns=localns, include_extras=True)`；解析失败时静默降级返回 `{}`（回退至 `inspect.Signature` 原始注解）。

5. **`build_function_schema(func, ...)`** ([tool.py#L185-L262](../../src/core/tool.py#L185-L262))
   - 检测并剥离首参 `TurnContext`（[L214-L221](../../src/core/tool.py#L214-L221)），绝不暴露给 LLM。
   - 遍历剩余参数：遇到 `*args` 或 `**kwargs` 立即 Fail-Fast 抛 `UserError`（[L225-L229](../../src/core/tool.py#L225-L229)）；未标注类型退化为 `Any`；尊重 `Annotated[..., Field(...)]` 已有的 `FieldInfo`，否则把 docstring 参数说明注入 `Field(default=..., description=...)`。
   - 调用 `pydantic.create_model(f"{tool_name}_Args", **fields)` 生成动态校验类，导出 JSON Schema、移除顶层 `"title"`，并在 `strict_json_schema=True` 时过 `ensure_strict_json_schema`。

6. **`serialize_tool_output(result)` & `to_openai_tool_schema(spec, include_strict=False)`** ([tool.py#L265-L287](../../src/core/tool.py#L265-L287))
   - `serialize_tool_output` 按优先级序列化：`None -> ""`、`str -> 原样`、`BaseModel -> model_dump_json()`、基础容器/标量 -> `json.dumps(..., ensure_ascii=False)`、其余 -> `str(result)`。
   - `to_openai_tool_schema` 构造标准 `{"type": "function", "function": {...}}`，仅在 `include_strict and spec.strict_json_schema` 同为真时附加 `"strict": True`。

7. **`function_tool(...)`** ([tool.py#L290-L361](../../src/core/tool.py#L290-L361))
   - 通过 `@overload` 同时支持无参 `@function_tool` 与带参 `@function_tool(name=..., risk=..., idempotency=...)`。
   - 内部 `_handler(raw_args, ctx)` ([L330-L347](../../src/core/tool.py#L330-L347))：
     1. 检查 `"_parse_error" in raw_args` → 抛 `ModelBehaviorError`（对应流式收口阶段标记的损坏 JSON）。
     2. 执行 `schema.params_model.model_validate(raw_args)` → 捕获 `ValidationError` 转为 `ModelBehaviorError`。
     3. 通过 `schema.to_call_args(validated)` 还原实参，若 `takes_context` 则前置注入 `[ctx, *pos_args]`。
     4. 根据 `is_async = inspect.iscoroutinefunction(fn)` 分发 `await fn(...)` 或同步 `fn(...)`，最后经 `serialize_tool_output` 转为文本。

---

### 4.4 `src/core/handoffs.py` — 多 Agent Handoff 与历史过滤

文件入口：[src/core/handoffs.py](../../src/core/handoffs.py#L1-L214)

#### 4.4.1 常量、类字段与关键局部变量全表

| 名称 | 所属作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_NON_IDENT_RE` | 模块常量 ([L28](../../src/core/handoffs.py#L28)) | `re.Pattern[str]` | 匹配非法工具名字符 `[^a-zA-Z0-9_-]+` | 模块加载期编译 |
| `HandoffInputData` | 冻结 dataclass ([L31-L37](../../src/core/handoffs.py#L31-L37)) | `source_agent`, `target_agent`, `messages` | 传给 `input_filter` 的交接上下文快照 | 交接触发瞬间构造 |
| `Handoff.target_agent` | `Handoff` ([L97](../../src/core/handoffs.py#L97)) | `Agent` | 交接目标 Agent | 编译期绑定 |
| `Handoff.tool_name` / `tool_description` | `Handoff` ([L98-L99](../../src/core/handoffs.py#L98-L99)) | `str` | 暴露给路由模型的函数名与说明 | 默认 `transfer_to_<slug>` 与自动拼接 `handoff_description` |
| `Handoff.input_json_schema` | `Handoff` ([L100](../../src/core/handoffs.py#L100)) | `dict[str, Any]` | 交接载荷参数 Schema（无载荷时为空对象严格模板） | 由 `TypeAdapter(input_type).json_schema()` 或 `{}` 规整而来 |
| `Handoff.on_invoke_handoff` | `Handoff` ([L101](../../src/core/handoffs.py#L101)) | `Callable[[TurnContext, dict[str, Any]], Awaitable[Agent]]` | 校验载荷、执行 `on_handoff` 并返回目标 `Agent` 的异步入口 | 闭包捕获 `type_adapter`、`on_handoff` 与 `agent` |
| `Handoff.input_filter` | `Handoff` ([L102](../../src/core/handoffs.py#L102)) | `HandoffInputFilter \| None` | 交接瞬间重塑 `snapshot.messages` 的可选过滤器 | 如内置 `remove_all_tools` |

#### 4.4.2 核心函数与方法逐项剖析

1. **`normalize_handoff_tool_name(agent_name)`** ([handoffs.py#L44-L54](../../src/core/handoffs.py#L44-L54))：规整为全小写 ASCII `transfer_to_<slug>` 并截断 64 字符；纯非 ASCII 名称（如 `"代码评审专家"`）生成稳定 SHA-1 前 8 位哈希 `transfer_to_agent_<digest>`。
2. **`default_handoff_description(agent)`** ([handoffs.py#L57-L62](../../src/core/handoffs.py#L57-L62))：基础模板 + 可选拼接 `agent.handoff_description`。
3. **`remove_all_tools(data: HandoffInputData)`** ([handoffs.py#L65-L80](../../src/core/handoffs.py#L65-L80))：剔除全部 `role="tool"` 消息；对包含 `tool_calls` 的 `assistant` 消息，若含正文 `content` 则剥离 `tool_calls` 保留纯文本副本，否则整条丢弃，使下游专家 Agent 获得干净对话视图。
4. **`handoff(agent, ...)`** ([handoffs.py#L117-L197](../../src/core/handoffs.py#L117-L197))：
   - **配置期 Fail-Fast 签名检查 ([L145-L162](../../src/core/handoffs.py#L145-L162))**：
     - 设置了 `input_type` 但未提供 `on_handoff` → 抛 `UserError`（避免载荷无人消费）。
     - 设置了 `input_type` 时 `on_handoff` 必须恰好 2 个参数 `(ctx, input_data)`；省略 `input_type` 时 `on_handoff` 必须恰好 1 个参数 `(ctx)`，否则立即抛 `UserError`。
   - 使用 `pydantic.TypeAdapter(input_type)` 生成载荷 Schema，移除 `"title"`，按 `strict_json_schema` 规整（无 `input_type` 时 `raw_schema={}` 经严格化得到标准空对象模板）。
   - 内部 `_invoke(ctx, raw_args)` ([L168-L187](../../src/core/handoffs.py#L168-L187))：检查 `"_parse_error"`、调用 `type_adapter.validate_python(raw_args)`（失败抛 `ModelBehaviorError` 交由 Runner 回告模型）、兼容同步/异步 `on_handoff` 回调，最后返回 `agent`。
5. **`resolve_handoffs(agent)`** ([handoffs.py#L200-L214](../../src/core/handoffs.py#L200-L214))：将 `agent.handoffs` 中的裸 `Agent` 自动包装为 `handoff(entry)`，并用 `seen_names`（预填 `agent.tools` 名称集合）检测工具与 Handoff 或多个 Handoff 之间的重名冲突，命中即抛 `UserError`。

---

### 4.5 `src/core/strict_schema.py` — OpenAI 严格 JSON Schema 规整器

文件入口：[src/core/strict_schema.py](../../src/core/strict_schema.py#L1-L157)

#### 4.5.1 常量与关键变量表

| 名称 | 所属作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_EMPTY_SCHEMA` | 模块常量 ([L19-L24](../../src/core/strict_schema.py#L19-L24)) | `dict[str, Any]` | 空对象默认严格 Schema 模板（`additionalProperties: False`, `properties: {}`, `required: []`） | 输入为空字典时深拷贝返回 |
| `path` | `_ensure_strict` ([L79](../../src/core/strict_schema.py#L79)) | `tuple[str, ...]` | 当前递归节点的 JSON 路径面包屑 | 仅用于生成高可读性错误诊断路径 |
| `root` | `_ensure_strict` ([L80](../../src/core/strict_schema.py#L80)) | `dict[str, Any]` | 整棵已深拷贝 Schema 的根节点引用 | 供 `$ref` 本地 JSON Pointer 解析查找 `#/$defs/...` |

#### 4.5.2 核心函数逐项剖析

1. **`_resolve_ref(*, root, ref)`** ([strict_schema.py#L35-L55](../../src/core/strict_schema.py#L35-L55))：校验 `ref.startswith("#/")`（拒绝远程/非本地引用抛 `UserError`），按 `"/"` 分段逐层下钻 `root`，任一段缺失抛 `UserError`。
2. **`ensure_strict_json_schema(schema)`** ([strict_schema.py#L58-L73](../../src/core/strict_schema.py#L58-L73))：空字典返回 `_EMPTY_SCHEMA` 深拷贝；非空时先 `copy.deepcopy(schema)` 保护调用方入参不被污染，再启动递归 `_ensure_strict`。
3. **`_ensure_strict(json_schema, *, path, root)`** ([strict_schema.py#L76-L157](../../src/core/strict_schema.py#L76-L157)) — 依次执行 8 项 OpenAI Strict 规整规则：
   - 规则 1 ([L86-L90](../../src/core/strict_schema.py#L86-L90))：递归规整 `$defs` 与 `definitions` 下的所有子定义。
   - 规则 2 ([L92-L99](../../src/core/strict_schema.py#L92-L99))：对 `type == "object"` 补齐 `additionalProperties: False`；若显式存在 `additionalProperties is True` 立即抛 `UserError`（此异常也是 `build_output_schema` 触发 Prompt 降级的核心信号）。
   - 规则 3 ([L101-L107](../../src/core/strict_schema.py#L101-L107))：强制将 `required` 设为 `list(properties.keys())` 并递归规整每个属性。
   - 规则 4 ([L109-L118](../../src/core/strict_schema.py#L109-L118))：递归规整数组 `items` 与 `anyOf` 分支。
   - 规则 5 ([L120-L130](../../src/core/strict_schema.py#L120-L130))：将 OpenAI strict 不支持的 `oneOf` 全部规整并合并到 `anyOf`，随后弹出 `oneOf`。
   - 规则 6 ([L132-L142](../../src/core/strict_schema.py#L132-L142))：若 `allOf` 仅有 1 个分支则直接展平并入当前节点；多分支则逐个递归。
   - 规则 7 ([L144-L145](../../src/core/strict_schema.py#L144-L145))：移除 `default: None`（OpenAI strict 模式禁止 `default: null`）。
   - 规则 8 ([L147-L155](../../src/core/strict_schema.py#L147-L155))：若节点同时包含 `$ref` 与其他兄弟字段（如 Pydantic 常见的 `{"$ref": "#/$defs/Item", "description": "..."}`），解析目标定义深拷贝合并（兄弟字段覆盖目标同名键），并递归重新执行 `_ensure_strict`。

---

### 4.6 `src/providers/openai_compat.py` — 纯 `httpx` SSE 流式 Provider

文件入口：[src/providers/openai_compat.py](../../src/providers/openai_compat.py#L1-L279)

#### 4.6.1 类字段与关键局部变量全表

| 名称 | 所属作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `ProviderHTTPError.status_code` / `body` | `ProviderHTTPError` ([L30-L31](../../src/providers/openai_compat.py#L30-L31)) | `int` / `str` | 上游非 200 HTTP 状态码与原始响应体 | 上游报错时抛出，错误消息截取前 400 字符 |
| `OpenAICompatibleProvider._base_url` | 实例字段 ([L105](../../src/providers/openai_compat.py#L105)) | `str` | 去除末尾 `/` 后的 API 基址 | 构造期规范化 |
| `OpenAICompatibleProvider._include_usage` | 实例字段 ([L107](../../src/providers/openai_compat.py#L107)) | `bool` | 是否附带 `stream_options: {"include_usage": True}` | 默认 `True` 以获取流末精确 Token 与缓存统计 |
| `OpenAICompatibleProvider._owns_client` | 实例字段 ([L109](../../src/providers/openai_compat.py#L109)) | `bool` | 是否拥有 `httpx.AsyncClient` 生命周期所有权 | 外部注入 `client`（如测试 `MockTransport` 或共享连接池）时为 `False`，`aclose()` 不误关 |
| `OpenAICompatibleProvider._client` | 实例字段 ([L110-L112](../../src/providers/openai_compat.py#L110-L112)) | `httpx.AsyncClient` | 异步 HTTP 连接池客户端（默认读超时 90s，连接超时 15s） | 复用连接，支持 `async with` 上下文管理 |
| `payload` | `stream()` ([L135-L146](../../src/providers/openai_compat.py#L135-L146)) | `dict[str, Any]` | 发送至 `/chat/completions` 的 JSON 请求体 | 按需附加 `stream_options`、`tools` 与 `response_format` |
| `tc_slots` | `assemble_stream_response` ([L220](../../src/providers/openai_compat.py#L220)) | `dict[int, dict[str, Any]]` | 独立消费流聚合工具分片的槽位字典 | 与 `Runner._call_model_turn` 同构，供独立调用与单元测试使用 |

#### 4.6.2 核心函数与方法逐项剖析

1. **`_serialize_message(msg: Message)`** ([openai_compat.py#L34-L62](../../src/providers/openai_compat.py#L34-L62))
   - 当 `content is None` 且无 `tool_calls` 时补 `""`（兼容严格要求 `content` 字段的网关）；存在 `tool_calls` 时不强塞空字符串。
   - 序列化每个 `ToolCall` 时，若 `tc.extra_content is not None` 则原样附带 `entry["extra_content"]`（透传 Gemini `thought_signature`）。
   - 若 `msg.metadata.get("reasoning_content")` 为非空字符串，则附带 `payload["reasoning_content"]`（透传 DeepSeek 思考链）。

2. **`_parse_usage(raw_usage)`** ([openai_compat.py#L65-L90](../../src/providers/openai_compat.py#L65-L90))
   - 统一双厂商缓存统计口径：
     - 优先识别 OpenAI 风格 `prompt_tokens_details.cached_tokens`（对 `prompt_tokens_details: null` 判 `isinstance(details, dict)` 防空指针，见 Phase 0 实测坑点）；
     - 次选 DeepSeek 风格 `prompt_cache_hit_tokens` / `prompt_cache_miss_tokens`；
     - 均缺失时回落为 `cache_hit = 0, cache_miss = prompt_tokens`。

3. **`OpenAICompatibleProvider.stream(...)`** ([openai_compat.py#L125-L174](../../src/providers/openai_compat.py#L125-L174))
   - 仅当 `tools` 非空时写入 `payload["tools"]`；仅当 `response_format is not None` 时写入 `payload["response_format"]`（确保降级路径的 HTTP 报文不含多余的 `response_format: null` 字段）。
   - 使用 `async with self._client.stream("POST", url, headers=headers, json=payload) as resp:`：
     - 非 200 时先 `await resp.aread()` 读取错误体再抛 `ProviderHTTPError`。
     - 逐行消费 `resp.aiter_lines()`：忽略空行与非 `data:` 行；遇到 `data: [DONE]` 产出 `ModelChunk(kind="done")` 并 `return`；其余行 `json.loads` 后交 `_decode_event` 逐个 `yield`。
   - **取消语义 ([L172-L174](../../src/providers/openai_compat.py#L172-L174))**：当外部 `Task.cancel()` 注入 `asyncio.CancelledError` 时，`async with` 上下文自动调用 `resp.aclose()` 立即断开底层流，`except asyncio.CancelledError: raise` 确保取消信号零吞咽。

4. **`OpenAICompatibleProvider._decode_event(event)`** ([openai_compat.py#L176-L210](../../src/providers/openai_compat.py#L176-L210))
   - 单条 SSE 帧可能同时包含 `choices[0].delta` 与 `usage`，故返回 `list[ModelChunk]`：
     - 合并抽取 `delta.content` 与 `delta.reasoning_content` 至 `text_delta` 分片；
     - 遍历 `delta.tool_calls` 产出 `tool_call_delta`（透传字典型 `extra_content`）；
     - 提取 `event.usage` 经 `_parse_usage` 产出 `usage` 分片。

5. **`assemble_stream_response(chunks)`** ([openai_compat.py#L213-L279](../../src/providers/openai_compat.py#L213-L279))
   - 独立的流聚合工具函数（无 Runner 依赖），计算 `ttft_ms` / `total_ms`、拼接文本/思考链/工具调用分片并收口损坏 JSON 为 `{"_parse_error": raw_args}`，返回完整 `ModelResponse`。

---

### 4.7 支撑契约、导出入口与示例衔接速览

- **[src/core/types.py](../../src/core/types.py#L185-L304)**：Step 1 重点消费了 ADR-001 增补的 `RunConfig.max_output_validation_retries` (`2`)、[L203](../../src/core/types.py#L203) `use_native_response_format` (`True`)、[L225](../../src/core/types.py#L225) `RunSnapshot.last_compact_turn` (`-999`)、[L226](../../src/core/types.py#L226) `final_output_parsed` (`None`) 以及 [L304](../../src/core/types.py#L304) `Agent.output_type` (`None`)。
- **[src/core/trace.py](../../src/core/trace.py#L12-L71)**：`TraceEvent.parent_run_id` 与 `JsonlTracer.emit(..., parent_run_id=...)` 负责将 `Runner` 穿透下来的父子运行血缘追加写入内存列表与 JSONL 文件（每条立即 `flush` 保证崩溃安全）。
- **[src/core/__init__.py](../../src/core/__init__.py#L25-L29)**：统一重导出 `OutputSchema`、`build_output_schema`、`extract_json_payload`，调用方可统一 `from src.core import ...`。
- **[examples/01_runner_stream_and_handoff.py](../../examples/01_runner_stream_and_handoff.py#L1-L94)**：端到端展示了 `@function_tool`（隐藏 `ctx: TurnContext`、读取 `ctx.user_context`）、`handoff(refund_agent, input_filter=remove_all_tools)`、`OpenAICompatibleProvider` 上下文管理、`Runner.run_streamed()` 实时事件渲染与 `JsonlTracer` 汇总落盘。

---

## 5. 慢动作单步走查（Step-by-Step Walkthrough）

### 5.1 主链路 A：流式工具调用 + Handoff 过滤 + 原生结构化输出落盘

**场景设定**：`Triage(tools=[lookup], handoffs=[handoff(Specialist, input_filter=remove_all_tools)], output_type=None)` 收到用户请求 `"Check ORD-1 and report"`；Turn 1 调用 `lookup` 并交接给 `Specialist(tools=[], output_type=ReportModel)`；Turn 2 `Specialist` 通过原生 `response_format` 返回合法嵌套 JSON 完成运行。

| 步序 | 入口函数与精确行号 | 关键状态与变量变化 | 核心动作说明 |
| :---: | :--- | :--- | :--- |
| 1 | `Runner.run_streamed` ([runner.py#L385-L449](../../src/core/runner.py#L385-L449)) | `snapshot.run_id="run_xxxx"`, `messages=[Message(role="user", ...)]`, `last_compact_turn=-999`, `final_output_parsed=None` | `_init_snapshot` 构造快照，创建 `queue` 与 `effective_cancel`，调度后台 `_driver()` Task 并立即返回 `StreamedRunResult`。 |
| 2 | `Runner._execute_loop` ([runner.py#L518-L570](../../src/core/runner.py#L518-L570)) | `active_agent=Triage`, `validation_retries=0`, `output_schema=None`, `turn_count=1`, `ctx.last_compact_turn=-999` | 写 `run_start` Trace；检查未取消且 `0 < max_turns`；`Triage.output_type is None` 跳过编译；构造 Turn 1 `TurnContext`，发送 `turn_start` Trace + StreamEvent。 |
| 3 | `Runner._call_model_turn` ([runner.py#L768-L808](../../src/core/runner.py#L768-L808)) | `tool_schemas=[lookup, transfer_to_specialist]`, `response_format=None`, `request_messages=[sys(Triage), user]` | 解析 Handoff 并检测无重名；无 `output_schema` 故 `response_format=None`；动态拼接 `request_messages[0]`；前置估算 `local_estimate`。 |
| 4 | `OpenAICompatibleProvider.stream` & `_apply_chunk` ([openai_compat.py#L155-L210](../../src/providers/openai_compat.py#L155-L210), [runner.py#L810-L853](../../src/core/runner.py#L810-L853)) | `tc_slots={0: lookup, 1: transfer_to_specialist}`, `usage=TokenUsage(...)` | SSE 增量解析为 `tool_call_delta`，经 `_apply_chunk` 写入 `tc_slots`；流末 `_finalize_tool_calls` 按索引有序收口为 2 个 `ToolCall`，回填 `observe_api_usage` 并写 `model_response` Trace。 |
| 5 | `_execute_loop` 追加消息 ([runner.py#L601-L616](../../src/core/runner.py#L601-L616)) | `snapshot.messages` 长度变为 `2`（`user`, `assistant[tool_calls]`） | 累加 Token，原样留存 `assistant` 消息（含可能存在的 `reasoning_content` 与 `extra_content`）。 |
| 6 | `_execute_turn_actions` ([runner.py#L964-L1077](../../src/core/runner.py#L964-L1077)) | `processed.function_calls=[lookup]`, `processed.handoff_calls=[transfer_to_specialist]`, `snapshot.handoff_count=1` | 先并发执行 `lookup`（`tool.py` 自动校验参数并注入 `ctx`），写 `role="tool"` + `tool_call_output`；再检查 `handoff_count < max_handoffs`，调用 `on_invoke_handoff` 返回 `Specialist`，写入交接 `role="tool"` 后执行 `remove_all_tools` 重塑 `snapshot.messages`（仅剩 `[user]`），发 `handoff` Trace & StreamEvent，返回 `_NextStepHandoff(Specialist)`。 |
| 7 | `_execute_loop` 切换与 `finally` ([runner.py#L705-L712](../../src/core/runner.py#L705-L712)) | `active_agent=Specialist`, `snapshot.active_agent="Specialist"`, `validation_retries=0`, `snapshot.last_compact_turn=ctx.last_compact_turn` | 推送 `turn_end`；完成 Agent 切换并清零重试配额；执行 `finally` 写回 `last_compact_turn` 后 `continue` 进入 Turn 2。 |
| 8 | `_execute_loop` Turn 2 编译 Schema ([runner.py#L552-L558](../../src/core/runner.py#L552-L558), [output_schema.py#L249-L280](../../src/core/output_schema.py#L249-L280)) | `compiled_output_type=ReportModel`, `output_schema.strict_json_schema={..., "additionalProperties": False}` | 检测到 `ReportModel is not None`，编译并缓存 `OutputSchema`（含嵌套 `$defs.Finding` 严格化）。 |
| 9 | `_call_model_turn` Turn 2 路由 ([runner.py#L778-L799](../../src/core/runner.py#L778-L799)) | `tool_schemas=[]`, `response_format={"type":"json_schema","json_schema":{"name":"ReportModel","strict":True,...}}`, `schema_prompt_suffix=None` | 满足 3 条件与门（无工具 + 原生开启 + 可严格化），透传 `response_format`，`Specialist` 的 `system_prompt` **不追加** Schema 提示文本。 |
| 10 | 校验落盘与流终结 ([runner.py#L636-L694](../../src/core/runner.py#L636-L694), [output_schema.py#L221-L246](../../src/core/output_schema.py#L221-L246)) | `snapshot.final_output_parsed={"report_id":"...", "created_at":"...", ...}`, `status="completed"`, `termination_reason="final_output"` | 模型流式推送 JSON 文本分片（消费端此时读 `final_output_parsed` 仍为 `None`）；无工具调用返回 `_NextStepFinalOutput`；`validate_text` 经 `model_validate_json` 校验并 `model_dump(mode="json")` 落盘；写 `run_end` Trace + `StreamEvent(run_end)`；`_driver` `finally` 推送 `_STREAM_END_SENTINEL`，消费端退出循环后读取 `streamed.final_output_parsed` 得 JSON 兼容字典。 |

---

### 5.2 异常链路 B：`output_type` 校验失败自愈重试与耗尽抛错（`run_streamed` + `raise_on_limit=True`）

**场景设定**：`Agent(tools=[ping], output_type=SimpleAnswer)`，配置 `RunConfig(max_output_validation_retries=1)`，`Runner(..., raise_on_limit=True)`；Turn 1 返回空文本，Turn 2 虽被纠偏但仍返回 `confidence=999`（超 `le=100` 约束）。

| 步序 | 入口函数与精确行号 | 关键状态与变量变化 | 核心动作说明 |
| :---: | :--- | :--- | :--- |
| 1 | `_call_model_turn` Turn 1 ([runner.py#L778-L804](../../src/core/runner.py#L778-L804)) | `tool_schemas=[ping]`, `response_format=None`, `schema_prompt_suffix="Structured Output Requirement:..."` | 因携带 `tools`，自动降级为动态 `system_prompt` 尾部追加确定性 JSON Schema 指令；`snapshot.messages` 不含该 `system` 消息。 |
| 2 | Turn 1 模型空输出与校验失败 ([runner.py#L642-L645](../../src/core/runner.py#L642-L645), [output_schema.py#L237-L241](../../src/core/output_schema.py#L237-L241)) | `response.content=""`, `snapshot.messages` 追加 `Message(role="assistant", content=None)`, 抛出 `OutputValidationError("Empty model output...")` | 保留失败 `assistant` 消息；`extract_json_payload("")` 返回 `""`，`validate_text` 抛出受控 `OutputValidationError`。 |
| 3 | 触发自愈重试 ([runner.py#L646-L667](../../src/core/runner.py#L646-L667)) | `validation_retries: 0 -> 1`, `snapshot.messages` 追加 `Message(role="user", content="Your previous response did not match...")` | 判定 `0 < 1` 允许重试：递增 `validation_retries`，通过 `build_retry_feedback` 追加 `user` 纠偏消息，发 `output_validation_retry` Trace（带 `parent_run_id` 与截断 500 字符的 `error`），`finally` 回写 `last_compact_turn` 后 `continue`。 |
| 4 | Turn 2 再次校验失败且重试耗尽 ([runner.py#L642-L689](../../src/core/runner.py#L642-L689), [output_schema.py#L44-L69](../../src/core/output_schema.py#L44-L69)) | `validation_retries == 1 == max_retries`, `snapshot.status="failed"`, `termination_reason="output_validation_failed"`, `final_output_parsed=None` | Turn 2 `request_messages[0]` 与 Turn 1 **字节级一致**（命中 Prompt Cache）；`model_validate_json` 因 `confidence=999` 抛 `ValidationError`，`_format_validation_error` 提炼 `- confidence: Input should be less than or equal to 100 (less_than_equal)`；`1 < 1` 为假，不再追加纠偏消息，记录 `output_validation_failed` Trace；因 `self._raise_on_limit=True` 抛出新包装的 `OutputValidationError(...) from exc`。 |
| 5 | `run_streamed` 异常转发与无泄漏收尾 ([runner.py#L436-L441](../../src/core/runner.py#L436-L441), [runner.py#L234-L251](../../src/core/runner.py#L234-L251)) | `queue` 收到 `[..., OutputValidationError, _STREAM_END_SENTINEL]`, `streamed.is_complete=True` | `_driver()` 捕获异常推入队列并重新抛出（`finally` 必推哨兵）；消费端 `stream_events()` 读到异常对象后先调用 `self._task.exception()` 消解 GC 未检索告警，再向调用方 `raise OutputValidationError`；此时 `streamed.snapshot.final_output_parsed` 保持干净的 `None`。 |

*(补充变体：若本步设置 `max_turns=1` 但 `max_output_validation_retries=5`，Turn 1 失败追加纠偏进入循环顶部后，[runner.py#L542-L549](../../src/core/runner.py#L542-L549) 优先触发 `max_turns_exceeded:1` / `MaxTurnsExceeded`，硬上限不被重试配额突破。)*

---

### 5.3 异常链路 C：流消费中途 `cancel_event.set()` 断流与底层连接回收

**场景设定**：模型正以慢速 SSE 流推送 40 个 `text_delta` 分片，消费端收到第 3 个 `text_delta` 时调用 `cancel_event.set()`，同时本轮动态指令回调已将 `ctx.last_compact_turn = 3`。

| 步序 | 入口函数与精确行号 | 关键状态与变量变化 | 核心动作说明 |
| :---: | :--- | :--- | :--- |
| 1 | `_execute_loop` & `_call_model_turn` ([runner.py#L563-L595](../../src/core/runner.py#L563-L595), [runner.py#L793](../../src/core/runner.py#L793)) | `ctx.last_compact_turn=3`（此时 `snapshot.last_compact_turn` 仍为 `-999`） | 动态指令回调更新了 `ctx.last_compact_turn = 3`；进入流消费前启动 `consume_task = create_task(_consume())` 与 `cancel_task = create_task(cancel_event.wait())`。 |
| 2 | 竞态触发断流 ([runner.py#L865-L873](../../src/core/runner.py#L865-L873)) | `done={cancel_task}`, `consume_task.done() == False` | 消费端收到第 3 帧触发 `cancel_event.set()`，`asyncio.wait(..., FIRST_COMPLETED)` 立即唤醒；命中 `cancel_task in done and not consume_task.done()`，执行 `consume_task.cancel()` 并 `await consume_task`。 |
| 3 | 底层 HTTP 流即时关闭 ([openai_compat.py#L155-L174](../../src/providers/openai_compat.py#L155-L174)) | `resp.aclose()` 被调用，底层 TCP/HTTP 流关闭 | `CancelledError` 注入到 `async for raw_line in resp.aiter_lines()`；`async with self._client.stream(...)` 的 `__aexit__` 立即关闭底层 `AsyncByteStream`；`except asyncio.CancelledError: raise` 不吞咽异常，随后被 `_call_model_turn` 的 `with contextlib.suppress(asyncio.CancelledError)` 安全收敛，`_call_model_turn` 返回 `None`。 |
| 4 | 主循环取消收口与状态写回 ([runner.py#L596-L599](../../src/core/runner.py#L596-L599), [runner.py#L710-L712](../../src/core/runner.py#L710-L712), [runner.py#L728-L752](../../src/core/runner.py#L728-L752)) | `snapshot.status="cancelled"`, `termination_reason="cancelled_midstream"`, `snapshot.last_compact_turn=3` | 检测到 `response is None` 立即设置取消终态并 `break`；离开单轮 `try` 时触发 `finally` 将 `ctx.last_compact_turn=3` 可靠回写至 `snapshot`；退出主循环后发出 `run_end` Trace（带 `parent_run_id`）与 `StreamEvent(kind="run_end")`；`_driver` 推入 `_STREAM_END_SENTINEL` 结束消费。 |

*(对比 `streamed.cancel()` / 消费端提前 `break`：调用 `streamed.cancel()` 会同时 `cancel_event.set()` 并 `self._task.cancel()`，触发 `_execute_loop` 外层 [runner.py#L714-L726](../../src/core/runner.py#L714-L726) 的 `except asyncio.CancelledError`，将终态记为 `cancelled_by_task`、同样在单轮 `finally` 回写 `last_compact_turn` 并补发带 `parent_run_id` 的 `run_end` Trace 后原样重抛 `CancelledError`。)*

---

## 6. 测试覆盖矩阵与验证实录

### 6.1 Step 1 验收条款（AC1–AC6）与测试函数映射总表

#### A. Step 1 新增测试集：[tests/test_output_schema.py](../../tests/test_output_schema.py#L1-L1457)（17 项）

| 验收项 | 测试函数名与精确行号 | 模拟场景 | 验证的核心不变量 |
| :---: | :--- | :--- | :--- |
| **AC1 / AC2** | `test_build_output_schema_validation_name_and_strict_downgrade` ([L67-L105](../../tests/test_output_schema.py#L67-L105)) | 非 `BaseModel` 入参、正常模型、开放字典模型、中文类名、80 字符超长类名 | 非法类型 Fail-Fast 抛 `UserError`；剥离顶层 `title`；`to_openai_response_format()` 深拷贝隔离；`dict[str, Any]` 平滑降级 `strict_json_schema=None`；中文名回退 `"structured_output"`，超长名截断 64 字符 |
| **AC2 / AC3** | `test_extract_json_payload_variants_and_error_truncation` ([L108-L155](../../tests/test_output_schema.py#L108-L155)) | 空白串、纯 JSON、`json`/`JSON`/无标记围栏、多围栏优先级、坏围栏、文本包裹含内嵌花括号、10 字段缺失 | 5 级提取优先级完全符合规格；`json` 标记块优先于前置无标记块；校验错误超 8 条触发省略行且总长 ≤ 1000 字符 |
| **AC1** | `test_ac1_native_response_format_and_streamed_parsed_output` ([L163-L216](../../tests/test_output_schema.py#L163-L216)) | 无工具 `ReportModel`（含 `UUID`/`datetime`/`Decimal`/`StrEnum`/嵌套模型），覆盖 `run()` 与 `run_streamed()` | 原生 `response_format` 满足 `strict=True` / `additionalProperties=False` / 全量 `required`；`system` 无追加 Schema；`final_output_parsed == model_dump(mode="json")` 且可 `json.dumps`；`StreamedRunResult.final_output_parsed` 一致 |
| **AC1** | `test_ac1_openai_compat_wire_payload_includes_response_format` ([L219-L241](../../tests/test_output_schema.py#L219-L241)) | 真实 `OpenAICompatibleProvider` + `httpx.MockTransport` | HTTP 线协议 JSON body 真实携带 `response_format.type == "json_schema"` 与 `strict=True` |
| **AC2** | `test_ac2_tool_agent_downgrades_to_stable_prompt_and_markdown_extraction` ([L249-L292](../../tests/test_output_schema.py#L249-L292)) | 携带工具的 `SimpleAnswer` Agent 2 轮推理，返回 ```` ```json ... ``` ```` | 两轮 `response_format is None`；动态 `system` 字节级一致（Prompt Cache 友好）；`snapshot.messages` 不含 `system` 且保留原始 Markdown 文本 |
| **AC2** | `test_ac2_downgrade_on_flag_off_open_dict_and_handoffs_and_fail_fast` ([L295-L341](../../tests/test_output_schema.py#L295-L341)) | `use_native_response_format=False` + 空 `instructions`；开放字典；仅带 `handoffs`；非法 `output_type=dict` | 3 种降级场景均不发 `response_format` 且注入确定性 Schema 指令；文本包裹与无标记围栏均能提取；非法类型在 0 次 Provider 调用前抛 `UserError` |
| **AC3** | `test_ac3_self_healing_retry_then_success` ([L349-L379](../../tests/test_output_schema.py#L349-L379)) | Turn 1 空文本 → Turn 2 缺字段 → Turn 3 合法 JSON | 原生模式下仍做本地校验；保留失败 `assistant` 历史；追加含具体错误的纠偏 `user` 消息；记录 2 条 `output_validation_retry`（`error` ≤ 500 字符）；第 3 轮成功落盘 |
| **AC3** | `test_ac3_exhausted_retries_zero_retry_and_streamed_exception` ([L382-L494](../../tests/test_output_schema.py#L382-L494)) | `max_retries=0`；`raise_on_limit=True`（`run` 与 `run_streamed`）；`max_turns` 截断；重试中途 `cancel_event` 拦截 | 零重试不追加纠偏消息且记录 `output_validation_failed`；耗尽抛 `OutputValidationError` 且 `final_output_parsed is None`；`max_turns` 硬上限优先；自愈循环响应 `cancel_event` 立即中止 |
| **AC4** | `test_ac4_handoff_switches_output_type_and_resets_retry_budget` ([L502-L644](../../tests/test_output_schema.py#L502-L644)) | `None -> Model`、失败后 `ModelA -> ModelB`（验证重置）、反向 `Model -> None`、失败后调工具 `_NextStepRunAgain`（验证不重置） | 交接后无缝切换 `active_agent.output_type` 与路由模式；Handoff 重置 `validation_retries=0`；普通工具调用**不重置**以防无限振荡 |
| **AC5** | `test_ac5_last_compact_turn_bidirectional_sync_and_finally_writeback` ([L652-L700](../../tests/test_output_schema.py#L652-L700)) | Turn 1 工具写 `ctx.last_compact_turn=1` 并在 Turn 2 观测；动态指令改值后抛 `RuntimeError` | Turn 2 正确继承 `last_compact_turn=1`；异常退出路径下 `finally` 依然可靠写回 `snapshot.last_compact_turn=7` |
| **AC5** | `test_ac5_parent_run_id_propagation_concurrent_and_nested_subagents` ([L703-L827](../../tests/test_output_schema.py#L703-L827)) | 显式 `parent_run_id` 传入 `run`/`run_streamed`；同一 `Runner` 并发 2 顶层运行 + 并行 `as_tool` + 2 层嵌套子 Agent | 全部 `TraceEvent` 严格携带各自直属父 `run_id`，高并发下零串扰 |
| **AC5** | `test_ac5_parent_run_id_on_all_trace_event_types_including_cancel_and_validation` ([L830-L906](../../tests/test_output_schema.py#L830-L906)) | 单次运行触发全 8 类 Trace 事件 + 单独测试 `streamed.cancel()` 的 `CancelledError` 路径 | 8 类 Trace 事件及取消路径 `run_end` 100% 携带 `parent_run_id`，且取消时 `last_compact_turn=4` 可靠写回 |
| **QA-AC1/2** | `test_qa_output_schema_edge_cases_and_char_truncation` ([L914-L982](../../tests/test_output_schema.py#L914-L982)) | `TypedDict`/`dataclass`/实例/`dict[str,Any]`/`None`、嵌套开放字典、嵌套 `$defs` 严格校验、非对象 JSON、转义引号+花括号、1500 字超长单条错 | 全面封堵类型、嵌套 Schema、转义词法与 1000 字符硬截断边界 |
| **QA-AC1/2** | `test_qa_ac1_ac2_streamed_pending_parsed_wire_downgrade_and_token_estimate` ([L985-L1097](../../tests/test_output_schema.py#L985-L1097)) | 流未完成期探针；真实 HTTP 降级报文验证；原生 vs Prompt 注入的 `local_prompt_estimate` 对比 | 未完成时 `final_output_parsed is None`；降级 HTTP 报文不含 `"response_format"` 键；Prompt 注入后本地 Token 估算严格增大 |
| **QA-AC2/3** | `test_qa_ac2_ac3_run_streamed_fail_fast_and_multi_retry_lifecycle` ([L1100-L1152](../../tests/test_output_schema.py#L1100-L1152)) | `run_streamed` 非法 `output_type`、1 轮失败后自愈成功、多轮耗尽抛 `OutputValidationError` | `run_streamed` 异常转发、流事件完整性及 `is_complete=True` 无悬空 Task |
| **QA-AC4** | `test_qa_ac4_handoff_distinct_models_and_invalid_target_fail_fast` ([L1155-L1222](../../tests/test_output_schema.py#L1155-L1222)) | `SimpleAnswer -> ReportModel` 跨不同模型交接；交接至含非法 `output_type=dict` 的目标 Agent | 交接后重新编译新模型 Schema 并切换原生路由；非法目标在 Turn 2 调模型前 Fail-Fast 抛 `UserError` |
| **QA-AC5** | `test_qa_ac5_compact_turn_midstream_cancel_handoff_and_subagent_isolation` ([L1225-L1457](../../tests/test_output_schema.py#L1225-L1457)) | `cancelled_midstream` 写回；Handoff 跨 Agent 继承 `last_compact_turn`；正常+异常工具 `parent_run_id`；单父并发 2 个多轮子 Agent（含结构化输出子 Agent） | 所有取消/交接/异常路径同步不丢失；并发多轮子 Agent `parent_run_id` 零串扰且 `as_tool()` 保持纯文本返回契约 |

#### B. 核心基线回归测试集（26 项，全量通过）

| 测试文件 | 测试函数与精确行号 | 验证重点 |
| :--- | :--- | :--- |
| [test_runner.py](../../tests/test_runner.py#L59-L392) (6 项) | `test_runner_parallel_tool_calls_and_tracing` ([L59-L127](../../tests/test_runner.py#L59-L127)) · `test_runner_streamed_events_and_handoff_with_filter` ([L130-L200](../../tests/test_runner.py#L130-L200)) · `test_runner_multiple_handoffs_and_unknown_tool_stay_protocol_safe` ([L203-L244](../../tests/test_runner.py#L203-L244)) · `test_runner_as_tool_and_subagent_depth_limit` ([L247-L317](../../tests/test_runner.py#L247-L317)) · `test_runner_max_turns_and_max_handoffs_limits` ([L320-L368](../../tests/test_runner.py#L320-L368)) · `test_runner_midstream_cancel_event_closes_provider_stream` ([L371-L392](../../tests/test_runner.py#L371-L392)) | 并发工具 `tool_call_id` 配对与缓存命中率汇总；流式事件与 `remove_all_tools`；多 Handoff + 未知工具协议安全；子 Agent Token 向上汇总与深度上限；`max_turns`/`max_handoffs`（先于 `on_handoff` 拦截）；中途 `cancel_event` 关闭底层流 |
| [test_openai_compat.py](../../tests/test_openai_compat.py#L27-L260) (6 项) | `test_stream_text_and_openai_cached_usage` ([L27-L63](../../tests/test_openai_compat.py#L27-L63)) · `test_stream_deepseek_usage_and_null_prompt_details` ([L66-L94](../../tests/test_openai_compat.py#L66-L94)) · `test_stream_tool_calls_delta_assembly` ([L97-L146](../../tests/test_openai_compat.py#L97-L146)) · `test_provider_non_200_raises_explicit_error` ([L149-L160](../../tests/test_openai_compat.py#L149-L160)) · `test_midstream_cancel_closes_underlying_http_stream` ([L163-L202](../../tests/test_openai_compat.py#L163-L202)) · `test_stream_preserves_and_replays_extra_content_and_reasoning` ([L205-L260](../../tests/test_openai_compat.py#L205-L260)) | OpenAI/DeepSeek 缓存口径与 `null` 防护；SSE 工具分片拼接；429 显式异常；取消时 `AsyncByteStream.aclose()` 触发；Gemini `thought_signature` 与 `reasoning_content` 完整回放 |
| [test_tool.py](../../tests/test_tool.py#L22-L113) (5 项) | `test_ensure_strict_json_schema_normalizes_objects_refs_and_oneof` ([L22-L50](../../tests/test_tool.py#L22-L50)) · `test_ensure_strict_json_schema_rejects_additional_properties_true` ([L53-L55](../../tests/test_tool.py#L53-L55)) · `test_function_tool_sync_google_docstring_and_validation` ([L58-L86](../../tests/test_tool.py#L58-L86)) · `test_function_tool_hides_turn_context_and_supports_pydantic_models` ([L89-L105](../../tests/test_tool.py#L89-L105)) · `test_function_tool_rejects_varargs` ([L108-L113](../../tests/test_tool.py#L108-L113)) | `strict_schema` `$ref` 内联/`oneOf`/不污染原 dict；开放字典拒绝；Google docstring 提取与入参校验；`TurnContext` 隐藏注入与局部模型；`*args` 拦截 |
| [test_handoffs.py](../../tests/test_handoffs.py#L20-L93) (4 项) | `test_normalize_handoff_tool_name_ascii_and_unicode` ([L20-L25](../../tests/test_handoffs.py#L20-L25)) · `test_remove_all_tools_strips_tool_messages_and_tool_calls` ([L28-L41](../../tests/test_handoffs.py#L28-L41)) · `test_handoff_with_typed_payload_and_callback` ([L44-L69](../../tests/test_handoffs.py#L44-L69)) · `test_handoff_validation_and_duplicate_name_detection` ([L72-L93](../../tests/test_handoffs.py#L72-L93)) | ASCII/中文命名规整；工具消息裁剪；结构化交接载荷与回调；配置校验与重名冲突检测 |
| [test_token_counter.py](../../tests/test_token_counter.py#L18-L98) (4 项) | `test_create_token_counter_resolves_model_families` ([L18-L30](../../tests/test_token_counter.py#L18-L30)) · `test_tiktoken_counter_accounts_for_messages_tools_and_tool_calls` ([L33-L70](../../tests/test_token_counter.py#L33-L70)) · `test_api_calibrated_counter_converges_via_ewma` ([L73-L93](../../tests/test_token_counter.py#L73-L93)) · `test_hf_tokenizers_counter_missing_file_raises` ([L96-L98](../../tests/test_token_counter.py#L96-L98)) | 模型族编码映射（`gpt-6.2-sol -> o200k_base`）；工具与消息计数；EWMA 校准收敛与钳位；HF 分词器缺失报错 |
| [test_trace.py](../../tests/test_trace.py#L11-L55) (1 项) | `test_jsonl_tracer_persists_and_summarizes` ([L11-L55](../../tests/test_trace.py#L11-L55)) | JSONL 逐行落盘、`latency_ms` 三位小数舍入与缓存命中率聚合 |

### 6.2 门禁命令实测记录（AC6）

在 `D:\Open-agent\Open-agent` 虚拟环境（Python `3.12.8`，`pytest 9.2.0`，`pyproject.toml` 已配置 `[tool.mypy] strict = true`）下实测输出：

| 检查项 | 执行命令 | 实测结果 | 退出码 |
| :--- | :--- | :--- | :---: |
| **全量单元测试** | `.venv\Scripts\pytest.exe -v` | `43 passed in 0.95s`（零跳过、零警告） | `0` |
| **严格类型检查** | `.venv\Scripts\mypy.exe src` | `Success: no issues found in 14 source files` | `0` |
| **静态代码规范** | `.venv\Scripts\ruff.exe check src tests` | `All checks passed!` | `0` |
| **中文注释审计（AC6）** | 人工逐行核查 6 个核心模块 | `output_schema.py`、`runner.py`、`tool.py`、`handoffs.py`、`strict_schema.py`、`openai_compat.py` 均含模块头不变量、核心类/函数中文 Docstring 及高信噪比状态注释，无注水注释，未破坏既有错误语义与 docstring 正则 | 通过 |
| **示例脚本说明** | `examples/01_runner_stream_and_handoff.py` | 依赖实网 `.env`（`OPENAI_BASE_URL` / `OPENAI_API_KEY`）运行；其涵盖的流式工具调用、`TurnContext` 注入、`remove_all_tools` Handoff 与 `JsonlTracer` 汇总均已由上述离线测试完整等价覆盖 | 需配置 `.env` 实网运行 |

---

## 7. 人工 Review 检查清单与断点建议

以下 8 条核查项均对应代码中的关键不变量或未来演进的潜在边界风险，建议人工 Review 时逐项打断点单步验证：

| 序号 | 核查焦点与核心问题 | 建议断点位置（精确行号） | 风险评估与关注要点 |
| :---: | :--- | :--- | :--- |
| **1** | **同轮“工具调用 + `remove_all_tools` Handoff”是否会擦除刚查到的工具结果？** | [runner.py#L987-L1057](../../src/core/runner.py#L987-L1057) · [01_runner_stream_and_handoff.py#L59](../../examples/01_runner_stream_and_handoff.py#L59) | 如果上游模型在**同一轮**里同时调用了 `get_order_status` 和 `transfer_to_refundspecialist`，`_execute_turn_actions` 执行完工具追加 `role="tool"` 后会立刻执行 `remove_all_tools`，把刚刚查出的订单状态整条过滤掉，导致下游 `RefundSpecialist` 看不到订单信息！使用 `remove_all_tools` 时需确认路由 Agent 是否分两轮先查工具再文字总结交接，或改用自定义 `input_filter` / 带载荷 `Handoff(input_type=...)`。 |
| **2** | **`output_type` 流式输出场景下，中途 `text_delta` 提前外发与 `turn_end` 顺序** | [runner.py#L626-L667](../../src/core/runner.py#L626-L667) · [runner.py#L921-L932](../../src/core/runner.py#L921-L932) | 当前在流消费期间会实时向消费端推送 `text_delta` 并先发 `turn_end`，随后才做 `validate_text()`。若本轮 JSON 非法触发自愈重试，消费端已收到一段作废草稿。需确认上层 UI/API 协议明确约定：启用 `output_type` 时仅把 `text_delta` 当作进度提示，以 `run_end` 后的 `streamed.final_output_parsed` 作为最终权威数据。 |
| **3** | **JSON 字段内嵌 Markdown 围栏（```` ``` ````）对 `extract_json_payload` 的影响** | [output_schema.py#L32](../../src/core/output_schema.py#L32) · [output_schema.py#L103-L120](../../src/core/output_schema.py#L103-L120) | 若模型输出的外层是 ```` ```json\n{"code": "```py\nprint(1)\n```"}\n``` ````，非贪婪正则 `_FENCED_BLOCK_RE` 会被内部反引号提前截断导致 `json.loads` 失败，且由于 `ordered_blocks` 非空会在 [L120](../../src/core/output_schema.py#L120) 直接返回被截断的片段而未进入 Step 4 的 `raw_decode` 兜底。若业务模型常在 JSON 字段里返回代码片段，建议关注此边界。 |
| **4** | **自引用递归 Pydantic 模型触发 `$ref` 兄弟字段无限递归风险** | [strict_schema.py#L148-L155](../../src/core/strict_schema.py#L148-L155) · [output_schema.py#L270-L273](../../src/core/output_schema.py#L270-L273) | `_ensure_strict` 在 `$ref` 存在兄弟键（如 `description`）时直接深拷贝目标并无环检测递归展开；若定义递归模型（如树节点 `children: list[Node]` 并加 `Field(description=...)`），会抛 `RecursionError` 而非 `UserError`，从而绕过 `build_output_schema` 的 `except UserError` 降级保护。建议确认项目是否需要支持递归输出模型，若需要则应在 `_ensure_strict` 维护 `seen_refs` 集合防环。 |
| **5** | **工具全部无条件 `asyncio.gather` 并发且同步工具未下沉线程池（Step 2 衔接项）** | [runner.py#L1110-L1123](../../src/core/runner.py#L1110-L1123) · [tool.py#L346](../../src/core/tool.py#L346) | Step 1 尚未按 `ToolSpec.risk` 区分 `read_only` 并发与非只读串行，也未挂载 `RunConfig.tool_timeout_sec`（规划于 Step 2 实现）；另外同步工具直接 `fn(*pos_args, **kw_args)` 在事件循环主线程执行。Review 时需确认当前所有高耗时阻塞同步工具均已写成 `async def`（或后续评估 `asyncio.to_thread`）。 |
| **6** | **中转站非标准 SSE 行或重复回传 `function.name` 的兼容性边界** | [openai_compat.py#L165-L171](../../src/providers/openai_compat.py#L165-L171) · [runner.py#L943-L944](../../src/core/runner.py#L943-L944) | ① `stream()` 对所有 `data:` 行直接 `json.loads`，若某些中转站发送心跳文本或非 JSON 错误帧会直接抛 `JSONDecodeError`；② `_apply_chunk` 与 `assemble_stream_response` 使用 `slot["name"] += chunk.tool_name`，符合标准增量分片协议，但若个别非标网关在后续 arguments delta 中重复携带完整 `function.name` 会拼出重名工具。对接新中转站时建议在此打断点抽查原始 SSE 帧。 |
| **7** | **`consume_task` 与 `cancel_task` 同 tick 完成竞态 + 消费端提前 `break` 回收** | [runner.py#L865-L883](../../src/core/runner.py#L865-L883) · [runner.py#L243-L251](../../src/core/runner.py#L243-L251) | 当 `cancel_event.set()` 与流最后 `[DONE]` 恰好落在同一事件循环 tick 时，`consume_task.done()` 为 `True`，代码优先保留已完成的 `response`（不过会在下一轮顶部检查到 `cancel_event` 退出）。可打断点核查 `cancel_task` 是否总在 `finally` 干净取消，以及消费端在 `async for ev in streamed.stream_events(): break` 后 `_task` 与底层 HTTP 连接是否立即归零。 |
| **8** | **子 Agent 深度超限（`MaxSubagentDepthExceeded`）的软降级策略与 `output_type` 对象缓存语义** | [runner.py#L482-L486](../../src/core/runner.py#L482-L486) · [runner.py#L1114-L1119](../../src/core/runner.py#L1114-L1119) · [runner.py#L552-L558](../../src/core/runner.py#L552-L558) | 注意 `_execute_function_tools` 将 `MaxSubagentDepthExceeded` 捕获后转为 `Tool error (...)` 字符串回告父 Agent（而非向上中止父运行），使父 Agent 有机会自行兜底回答；同时确认 `L1114` 与 `L1117` 两个 `except` 分支目前处理一致，后续若希望在 `raise_on_limit=True` 时向上硬抛深度超限异常，此处即为精确改动点。 |
