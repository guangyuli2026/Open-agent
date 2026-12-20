# Open-Agent Step 2 深度代码 Review 文档：四层 Guardrails、Middleware 管线、独立重试装饰器与统一 HITL 挂起恢复

> **适用范围**：Step 2（传输层独立重试装饰器 `RetryingModelProvider`、`ProviderHTTPError` 响应头透传、四层 Guardrails 包装器/装饰器与 `RiskTieredToolGuardrail`、洋葱模型 `MiddlewareChain` 与 `TokenBudgetMiddleware` / `DoomLoopMiddleware`、`Runner` 生产级集成与内存态统一 `paused -> resume` / `completed` 续聊）  
> **依据契约**：[ADR-001-contract-extensions.md](../../docs/adr/ADR-001-contract-extensions.md#L1-L22) · [step2_spec.md](../../docs/specs/step2_spec.md#L1-L829)  
> **代码基线验证**：Step 2 专属单测 **101 passed (0.90s)** · 全仓回归 `pytest` **265 passed, 1 skipped (12.75s)** · `mypy src` (**strict=true**, 36 source files, 0 issues) · `ruff check src tests examples` (0 issues) · `examples/02_guardrails_and_middleware.py --offline` 3 场景端到端通过

---

## 目录

1. [阶段目标与架构全景](#1-阶段目标与架构全景)
2. [核心设计决策与工程权衡（Why）](#2-核心设计决策与工程权衡why)
3. [文件变更地图与推荐阅读顺序](#3-文件变更地图与推荐阅读顺序)
4. [逐文件 / 逐类 / 逐变量 / 逐函数深度拆解](#4-逐文件--逐类--逐变量--逐函数深度拆解)
   - [4.1 `src/providers/openai_compat.py`（Step 2 增量）— `ProviderHTTPError` 透传 `Retry-After` 与原始响应头](#41-srcprovidersopenai_compatpystep-2-增量--providerhttperror-透传-retry-after-与原始响应头)
   - [4.2 `src/providers/retrying.py` — 传输层独立重试装饰器与 `Retry-After` 解析](#42-srcprovidersretryingpy--传输层独立重试装饰器与-retry-after-解析)
   - [4.3 `src/core/guardrails.py` — 四层护栏包装器、装饰器与 `RiskTieredToolGuardrail`](#43-srccoreguardrailspy--四层护栏包装器装饰器与-risktieredtoolguardrail)
   - [4.4 `src/core/hooks.py` — 洋葱模型 `MiddlewareChain` 与内置韧性治理中间件](#44-srccorehookspy--洋葱模型-middlewarechain-与内置韧性治理中间件)
   - [4.5 `src/core/runner.py`（Step 2 核心增量）— 护栏/中间件集成、并发竞态取消、三阶段工具调度与统一 HITL 恢复](#45-srccorerunnerpystep-2-核心增量--护栏中间件集成并发竞态取消三阶段工具调度与统一-hitl-恢复)
   - [4.6 示例演示与导出入口衔接速览](#46-示例演示与导出入口衔接速览)
5. [慢动作单步走查（Step-by-Step Walkthrough）](#5-慢动作单步走查step-by-step-walkthrough)
   - [5.1 正常主链路：429 重试 + 读写混合并发/串行工具 + 输出脱敏 + 高危工具 `paused -> approve -> resume`](#51-正常主链路429-重试--读写混合并发串行工具--输出脱敏--高危工具-paused---approve---resume)
   - [5.2 异常链路 A：`parallel` 输入护栏慢流断流与“快模型 + 慢护栏”竞态拦截](#52-异常链路-aparallel-输入护栏慢流断流与快模型--慢护栏竞态拦截)
   - [5.3 异常链路 B：`DoomLoopMiddleware` 连续超时熔断与 `TokenBudgetMiddleware` 防悬空 `tool_calls` 熔断及零泄漏清理](#53-异常链路-bdoomloopmiddleware-连续超时熔断与-tokenbudgetmiddleware-防悬空-tool_calls-熔断及零泄漏清理)
6. [测试覆盖矩阵与验证实录](#6-测试覆盖矩阵与验证实录)
7. [人工 Review 检查清单与断点建议](#7-人工-review-检查清单与断点建议)

---

## 1. 阶段目标与架构全景

### 1.1 阶段定位与上下游衔接

Open-Agent 按“契约冻结 → 执行内核 → 生产护栏与韧性 → 协议扩展/沙箱/上下文治理/持久化”的路径演进。Step 2 承担的是**运行时安全边界、抗故障韧性与人工介入（HITL）控制平面**的完整落地：

- **对前序阶段（ADR-001 + Step 1）的继承与零破坏**：
  - 严格遵守 [step2_spec.md](../../docs/specs/step2_spec.md#L24-L28) 的“非目标”红线：**零改动** ADR-001 已冻结的 4 个底层契约文件（[types.py](../../src/core/types.py#L1-L304)、[protocols.py](../../src/core/protocols.py#L1-L204)、[exceptions.py](../../src/core/exceptions.py#L1-L53)、`trace.py`）。
  - 完全复用 Step 1 构建的单循环流式内核（`Runner.run` / `run_streamed` / `as_tool` / `_execute_loop`）、动态 `system` 前缀组装（Prompt Cache 稳定前缀）、`output_type` 结构化校验与自愈重试、`last_compact_turn` 双向同步及 `parent_run_id` 协程栈透传。
- **本阶段（Step 2）核心交付**：
  1. **传输层独立重试装饰器（[retrying.py](../../src/providers/retrying.py#L1-L259) + [openai_compat.py](../../src/providers/openai_compat.py#L25-L64)）**：以透明 `ModelProvider` 装饰器隔离 HTTP 408/429/5xx 与 `httpx` 超时/网络异常的指数退避 + 双向 jitter + `Retry-After` 解析，坚守“已吐半截流绝不重试”与“绝不吞 `CancelledError`”两条安全红线。
  2. **四层 Guardrails 与分级风控（[guardrails.py](../../src/core/guardrails.py#L1-L985)）**：落地 `InputGuardrail`、`ToolGuardrail`、`ToolOutputGuardrail`、`OutputGuardrail` 四个装饰器/函数包装器（统一同步/异步适配与 `latency_ms` 自动回填），以及内置不可绕过 Shell 黑名单、只读挂载目录写保护与分级审批/挂起的 `RiskTieredToolGuardrail`。
  3. **洋葱模型 Middleware 与内置韧性中间件（[hooks.py](../../src/core/hooks.py#L1-L411)）**：实现 `BaseMiddleware`、`MiddlewareChain`（`before_*` 正序、`after_*` 与 `cleanup_run` 逆序）、`TokenBudgetMiddleware`（硬 Token 预算控制）与按 `run_id` 严格隔离、全退出路径零泄漏的 `DoomLoopMiddleware`。
  4. **Runner 生产级集成与统一内存 HITL 状态机（[runner.py](../../src/core/runner.py#L1-L3681)）**：集成 `blocking` / `parallel` 输入护栏（独立 `guardrail_cancel_event`）、三阶段工具调度（顺序预处理 → `read_only` 真并发 + 非只读严格串行 + 单工具超时 → 按原序输出护栏/后置中间件/回写）、`output_type` 后置输出护栏，以及统一的 `resume_from_snapshot()` / `resume_streamed_from_snapshot()` 恢复入口。
- **对后续阶段（Step 3–Step 6）的承接能力**：
  - Step 3（MCP 工具桥接）与 Step 4（Docker 沙箱）：复用本步的 `ToolSpec.risk` 分级并发/串行调度、单工具 `tool_timeout_sec` 超时保护与 `RiskTieredToolGuardrail`（`/sandbox/uploads` 只读目录硬保护 + 高危 Shell 黑名单）。
  - Step 5（上下文卸载与压缩）：`OffloadMiddleware` 与 `ContextCompactionMiddleware` 直接挂载到本步的 `MiddlewareChain`（`after_tool` 与 `before_model` 钩子）。
  - Step 6（SQLite WAL 崩溃恢复）：直接复用本步冻结的 `PendingApproval`、`ApprovalResolution`、`make_execution_key`、`resolve_active_agent` 与 `_validate_resume_request` / `_execute_resume` 主体框架（注：当前仓库最终定稿的 `runner.py` 已在 Step 2 框架上叠加了 Step 6 的可选 `session_store` 双检查点与 WAL 钩子；当 `session_store=None` 时为纯零开销内存路径，本文所有行号均以最终定稿文件精确核实）。

### 1.2 系统控制流与数据流全景图

```mermaid
flowchart TD
    Caller["调用方 / 业务服务"] --> EntryRun["Runner.run() / run_streamed()"]
    Caller --> EntryResume["Runner.resume_from_snapshot() / resume_streamed_from_snapshot()"]

    EntryResume --> ValidateResume["_validate_resume_request() (无副作用 Fail-Fast 校验 + BFS 环图反查 active_agent)"]
    ValidateResume -- "status=='paused'" --> SettlePaused["_execute_resume(): 逐项结清 approve / reject / provide_result"]
    SettlePaused -- "仍有待批项 (部分裁决)" --> StayPaused["保持 status='paused' -> 发射 paused/run_end -> finally cleanup_run()"]
    SettlePaused -- "全部结清 (handed_off_to_loop=True)" --> LoopTop
    ValidateResume -- "status=='completed'" --> AppendFollowup["追加新 user 消息, 清空 final_output_parsed, initial_run_input_guardrails=True"]
    AppendFollowup --> LoopTop

    EntryRun --> InitSnap["_init_snapshot(): 初始化 RunSnapshot (不含 system 消息)"] --> LoopTop

    subgraph ExecuteLoop["Runner._execute_loop() 统一主循环"]
        LoopTop["循环顶部: 检查外部 cancel_event / max_turns / 编译 output_type"] --> TurnStart["turn_count += 1; 构造 TurnContext; 发射 turn_start"]
        TurnStart --> BlockingIn{"should_run_input_guardrails 且存在 blocking 输入护栏?"}
        BlockingIn -- "命中 tripwire=True" --> TripInBlock["零模型调用! status='tripped' -> guardrail_tripwire -> 可选抛 GuardrailTripwireTriggered"]
        BlockingIn -- "全部通过或跳过" --> BeforeModel["MiddlewareChain.run_before_model(ctx) (正序 M1->M2, 如 TokenBudgetMiddleware >= 拦截)"]

        BeforeModel --> HasParallel{"存在 parallel 输入护栏?"}
        HasParallel -- "否" --> DirectModel["_call_model_turn() -> RetryingModelProvider.stream()"]
        HasParallel -- "是" --> ParallelRace["_call_model_with_parallel_guardrails(): model_task 与 gr_tasks 并发竞态"]

        subgraph TransportLayer["传输层独立装饰器: RetryingModelProvider.stream()"]
            DirectModel -.-> RetryLoop["捕获 408/429/5xx 或 httpx 超时/网络错"]
            ParallelRace -.-> RetryLoop
            RetryLoop --> HalfStreamGuard{"emitted_payload == True (已吐 text/tool delta)?"}
            HalfStreamGuard -- "是 (半截流红线)" --> ReRaiseNoRetry["严禁重试! finally 关闭底层流并立即抛出"]
            HalfStreamGuard -- "否 且 attempt < max_retries" --> BackoffWait["parse_retry_after 优先 (受 max_delay_sec 夹紧) / 指数退避+jitter -> sleep_fn"]
            BackoffWait --> RetryLoop
        end

        ParallelRace -- "任一 parallel 护栏命中 (含慢护栏竞态)" --> TripInPar["局部 guardrail_cancel_event.set() (绝不碰外部 cancel_event) -> 关流丢弃响应 -> status='tripped'"]
        ParallelRace -- "外部 cancel_event 触发且护栏未命中" --> CancelMid["status='cancelled' (cancelled_midstream)"]
        DirectModel -- "返回 None" --> CancelMid

        DirectModel -- "ModelResponse" --> AccountUsage["累加 prompt/completion/cached tokens 到 snapshot"]
        ParallelRace -- "全部通过 + ModelResponse" --> AccountUsage
        AccountUsage --> AfterModel["MiddlewareChain.run_after_model(ctx, response) (逆序 M2->M1, 置于追加 assistant 之前防悬空 tool_calls)"]
        AfterModel --> AppendAsst["追加 assistant Message 至 snapshot.messages"]
        AppendAsst --> TurnActions["_execute_turn_actions()"]

        subgraph ToolScheduler["三阶段工具调度: _execute_function_tools()"]
            TurnActions --> Stage1["阶段 1 (串行 0..N-1): run_before_tool (DoomLoop 计数) -> tool_guardrails (RiskTiered 硬黑名单/只读保护/pause)"]
            Stage1 --> Stage2Read["阶段 2a: read_only_batch 经 asyncio.gather 真并发 + _invoke_tool_with_timeout()"]
            Stage2Read --> Stage2Serial["阶段 2b: serial_batch (write_local/exec_sandbox/destructive) 严格串行 + 超时保护"]
            Stage2Serial --> Stage3["阶段 3 (严格原序 0..N-1): paused 跳过 / blocked 回填 / executed 经 tool_output_guardrails 脱敏或阻断 -> 逆序 after_tool -> 回写"]
        end

        Stage3 --> StepBranch{"_NextStep 决策分支"}
        StepBranch -- "_NextStepPaused" --> PauseExit["写入 pending_approvals; 推迟同轮 Handoff; status='paused'; 发射 paused"]
        StepBranch -- "_NextStepHandoff" --> HandoffNext["切换 active_agent; validation_retries=0; 按 run_handoff_input_guardrails 置位输入护栏"] --> LoopTop
        StepBranch -- "_NextStepRunAgain" --> LoopTop
        StepBranch -- "_NextStepFinalOutput" --> StructCheck["若配置 output_type: validate_text() + 自愈重试 (失败不触发 output_guardrails)"]
        StructCheck -- "校验通过或无 output_type" --> OutGuard["顺序执行 output_guardrails"]
        OutGuard -- "命中 tripwire=True" --> TripOut["pop 违规 assistant 消息; final_output_parsed=None; status='tripped'"]
        OutGuard -- "全部通过" --> CompleteExit["写入 final_output_parsed; status='completed'"]
    end

    LoopTop -. "任意退出路径 (含异常/取消/挂起/熔断)" .-> FinalCleanup["外层 finally: MiddlewareChain.cleanup_run(snapshot.run_id) 逆序调用 on_run_end (零内存泄漏)"]
```

### 1.3 典型端到端协作时序图

下图完整展示一次包含 **429 瞬态限流重试 + 读写混合并发/串行工具 + 工具输出脱敏 + 高危工具 `paused -> approve -> resume` 闭环** 的跨组件调用时序：

```mermaid
sequenceDiagram
    autonumber
    actor Operator as "调用方 / 人工审批员"
    participant Runner as "Runner"
    participant MW as "MiddlewareChain (Budget + DoomLoop)"
    participant Guard as "四层 Guardrails (Input/RiskTiered/ToolOut/Output)"
    participant Retry as "RetryingModelProvider"
    participant Inner as "OpenAICompatibleProvider"

    Operator->>Runner: run_streamed(agent, user_input)
    Runner->>Guard: blocking input_guardrails.check(input_text, snapshot)
    Guard-->>Runner: GuardrailDecision(tripwire=False)
    Runner->>MW: run_before_model(ctx) [正序]
    MW-->>Runner: ctx (预算未超限)

    Runner->>Retry: stream(request_messages, tool_schemas, model)
    Retry->>Inner: attempt 0 -> stream(...)
    Inner-->>Retry: raise ProviderHTTPError(429, retry_after="0.01")
    Note over Retry: emitted_payload==False 且 429 可重试; finally 关闭底层流 -> sleep_fn(0.01)
    Retry->>Inner: attempt 1 -> stream(...)
    Inner-->>Retry: yield tool_call_delta(inspect_read), tool_call_delta(restart_destructive), usage, done
    Retry-->>Runner: 透传全部 ModelChunk (emitted_payload=True)

    Runner->>Runner: 累加 usage -> snapshot.total_*_tokens
    Runner->>MW: run_after_model(ctx, response) [逆序]
    MW-->>Runner: response (未超预算)
    Runner->>Runner: 追加 assistant(tool_calls) 至 snapshot.messages

    Note over Runner,Guard: 阶段 1 串行预处理 (0..N-1)
    Runner->>MW: run_before_tool(inspect) -> run_before_tool(restart)
    Runner->>Guard: RiskTieredToolGuardrail.check(inspect, read_only)
    Guard-->>Runner: allow -> 归入 read_only_batch
    Runner->>Guard: RiskTieredToolGuardrail.check(restart, destructive)
    Guard-->>Runner: tripwire=True, metadata.action="pause" -> slot="paused"

    Note over Runner: 阶段 2 分级执行 + 阶段 3 按原序回写
    Runner->>Runner: asyncio.gather 执行 read_only_batch (inspect 返回含 sk-xxx)
    Runner->>Guard: tool_output_guardrails.check(inspect, raw_output)
    Guard-->>Runner: tripwire=True, metadata.redacted_output="[REDACTED]"
    Runner->>MW: run_after_tool(inspect, redacted_output) [逆序]
    Runner->>Runner: 追加 role="tool"(inspect) -> 跳过 paused 槽位 -> status="paused"
    Runner->>MW: finally cleanup_run(run_id) [逆序释放 DoomLoop 状态]
    Runner-->>Operator: RunSnapshot(status="paused", pending_approvals=[restart])

    Operator->>Runner: resume_from_snapshot(root_agent, paused_snap, resolutions=[approve])
    Runner->>Runner: _validate_resume_request() Fail-Fast + BFS 反查 active_agent
    Runner->>Runner: 直接执行 restart (跳过前置 tool_guardrails 防死循环) + 超时/输出护栏/after_tool
    Runner->>Runner: 追加 role="tool"(restart), 清空 pending_approvals, handed_off_to_loop=True
    Runner->>Runner: 离开 _execute_resume try 块 -> 进入 _execute_loop() Turn 2
    Runner->>Retry: stream(...) -> 返回最终汇总文本
    Runner->>Guard: output_guardrails.check(final_text, snapshot)
    Guard-->>Runner: GuardrailDecision(tripwire=False)
    Runner->>MW: finally cleanup_run(run_id) [active_run_count == 0]
    Runner-->>Operator: RunSnapshot(status="completed")
```

---

## 2. 核心设计决策与工程权衡（Why）

本节从架构演进视角阐明 Step 2 的 7 项关键工程决策——不仅解释“代码长什么样”，更阐明“为什么不采用看似更简单的替代方案”，以及 QA 实测中暴露并修复的 2 个高隐蔽度生产缺陷。

### 2.1 为何 429/5xx 退避重试独立为 `RetryingModelProvider` 且“半截流绝不重试”？

1. **借鉴与解耦**：借鉴 `openai-agents` 与 HTTP SDK 的分层思想，将传输层瞬态故障重试彻底隔离在 `src/providers/retrying.py`，以**装饰器模式**包裹任意满足 `ModelProvider` Protocol 的客户端，对 `Runner` 与 `Middleware` 100% 透明。
2. **为何不放进 `Middleware`**：
   - `Middleware` 的钩子契约是 `before_model(ctx)` 与 `after_model(ctx, response)`，它观测的是“整轮流聚合之后”的 `ModelResponse`，无法介入 `async for chunk in stream` 的逐帧消费；
   - 若将重试强塞进 `Runner` 或 `Middleware`，每次重试会引发 `before_model` 重复触发（如重复记账、重复压缩、重复发射观测事件）并污染状态。
3. **半截流红线（`emitted_payload`）**：
   - 一旦底层流产出任意 `chunk.kind in ("text_delta", "tool_call_delta")`（见 [retrying.py](../../src/providers/retrying.py#L236-L237)），说明增量文本已经通过 `event_sink` 实时推送给了前端 SSE/终端，或工具参数分片已开始拼接。此时若网络断开并悄悄重试，客户端将看到拼贴重复的半截回复（如 `"Hello worHello world"`），灾难性破坏流式体验与工具参数完整性。因此必须以 `emitted_payload = True` 锁死重试开关，此后任何故障立即向上抛出。
4. **`Retry-After` 夹紧与流关闭**：
   - 服务端 429/503 返回的 `Retry-After`（支持数字秒数与 RFC 9110 HTTP-date）优先于指数退避，但必须经 `min(self._max_delay_sec, max(0.0, retry_after_sec))` 夹紧（[retrying.py](../../src/providers/retrying.py#L184-L187)），防止恶意或配置错误的上游返回 `Retry-After: 86400` 导致工作协程挂死一整天；
   - 每次失败尝试都在 `finally` 中显式 `await inner_stream.aclose()`（[retrying.py](../../src/providers/retrying.py#L246-L253)），确保在 `sleep_fn` 退避睡眠前即归还 HTTP 连接池槽位，避免在限流风暴期把连接池打满。

### 2.2 为何 `parallel` 输入护栏绝不能调用外部 `cancel_event.set()`？

1. **借鉴 `openai-agents` 的乐观并行护栏**：传统阻塞式内容安全审查（如调用小模型分类器耗时 300ms）会直接叠加到主模型的 TTFT（首字延迟）上。`mode="parallel"` 允许护栏与主模型流同时启动，99% 的正常请求享有零额外 TTFT，仅在 1% 违规请求触发 `tripwire=True` 时立即切断在途模型流。
2. **为何必须独立创建局部 `guardrail_cancel_event = asyncio.Event()`**（[runner.py](../../src/core/runner.py#L2911-L2922)）：
   - **避免终态语义污染**：若护栏命中时错误地调用了外部传入的 `cancel_event.set()`，调用方持有的取消信号会被框架反向篡改（`external_cancel.is_set()` 变成 `True`）；更严重的是，若同一 `cancel_event` 被父级任务或兄弟协程共享，单次护栏拦截会误杀整棵任务树，且难以区分“用户主动点停止（`status="cancelled"`）”与“安全护栏拦截（`status="tripped"`）”。
   - **双事件竞态监听**：`_call_model_turn()` 同时接收外部 `cancel_event` 与内部 `internal_cancel_event`（[runner.py](../../src/core/runner.py#L3078-L3108)），两者任一置位都会立刻 `consume_task.cancel()` 并触发底层 `stream.aclose()` 及时止损 Token 费用；但上层 `_call_model_with_parallel_guardrails()` 依据“护栏是否命中”而非取消信号本身来决定返回 `(None, (gr, decision))`（`"tripped"`）还是 `(None, None)`（`"cancelled"`）。
3. **慢护栏竞态防绕过**：
   - 若脚本/快速模型在 20ms 内吐完全部响应，而异步审核护栏 50ms 才返回 `tripwire=True`，如果 `model_task` 先完成就直接 `return`，就会产生严重的安全绕过漏洞。因此竞态循环在 `model_task in done` 返回有效 `ModelResponse` 时**绝不提前返回**，而是暂存 `model_response` 并继续 `while pending` 等待全部剩余护栏均返回 `tripwire=False` 后才放行（[runner.py](../../src/core/runner.py#L2946-L2955)）。

### 2.3 为何高危 Shell 黑名单与只读挂载路径写保护不可被 `approval_handler` 绕过？

1. **借鉴 OpenSandbox 的纵深防御思想**：容器/沙箱隔离是底层防线，而 Agent Runtime 层的 `RiskTieredToolGuardrail` 则是“调用前第一道逻辑防线”。
2. **硬红线 vs 软策略分层**（[guardrails.py](../../src/core/guardrails.py#L881-L979)）：
   - 生产环境中业务方常会为测试或自动化流水线注入一个宽松的 `approval_handler`（例如基于白名单自动放行 `destructive` 操作）。如果把高危 Shell 黑名单（`rm -rf /`、fork bomb、`mkfs`、`dd if=`、`curl | sh`、`chmod 777 /`、`shutdown/reboot`）和只读挂载路径（默认 `/sandbox/uploads`）写保护放在 `approval_handler` 之后，一个疏忽的回调就会直接摧毁宿主机/沙箱数据或篡改用户原始上传证据。
   - 因此 `RiskTieredToolGuardrail.check()` 严格固化 **5 级优先级顺序**：`高危 Shell 正则黑名单` → `只读挂载路径写保护` → `blocked_risks` → `pause_on_risk（审批/挂起）` → `默认放行`。前两级命中直接返回 `action="block"`，根本不调用 `approval_handler`。
3. **只读保护的工程精度（防路径穿越 + 零误伤读命令）**：
   - 路径规整函数 `_normalize_posix_path()`（[guardrails.py](../../src/core/guardrails.py#L489-L503)）特意处理了 Python 标准库 `posixpath.normpath("//sandbox/uploads/a.txt")` 遵循 POSIX UNC 约定保留前导 `//` 的经典坑点：先用 `_MULTI_SLASH_RE` 折叠连续斜杠，再调 `posixpath.normpath`，彻底封堵 `//sandbox/uploads/...`、`\sandbox\uploads\...`、`/sandbox/work/../uploads/...` 等绕过手法；
   - 对 `exec_sandbox` / `destructive` 命令使用 `shlex` POSIX 词法分词 + 命令语义表（`_DIRECT_WRITE_COMMANDS`、`_TARGET_ONLY_WRITE_COMMANDS`、`sed -i`、`dd of=`、输出重定向符）而非粗暴的字符串子串匹配，确保 `cat /sandbox/uploads/data.csv`、`cp /sandbox/uploads/data.csv /sandbox/work/` 与不带 `-i` 的 `sed` 100% 放行零误伤；且当遇到未闭合引号导致 `shlex` 抛出 `ValueError` 时自动降级到 `_FALLBACK_REDIRECT_RE` / `_DD_OF_RE` 正则兜底（[guardrails.py](../../src/core/guardrails.py#L756-L769)）。

### 2.4 为何采用“三阶段串并行工具调度”而非全并发或全串行？

- **全并发的风险**：若同轮模型同时发出 `write_file("a.py", ...)` 与 `run_tests("pytest")`，或连续两个 `exec_sandbox` 命令，全并发会导致文件未写完测试已启动、甚至并发写损坏同一文件。
- **全串行的代价**：研究/巡检型 Agent 经常在一轮并发查询 3–5 个只读接口（搜索、读日志、查指标、读文档），全串行会使延迟线性放大 3–5 倍。
- **三阶段设计的最优解**（[runner.py](../../src/core/runner.py#L3423-L3681)）：
  - **阶段 1（按原序 `0..N-1` 串行预处理）**：确保 `before_tool`（尤其是 `DoomLoopMiddleware` 的连续重复调用计数）和 `tool_guardrails` 严格按模型声明顺序确定性执行，并分流为 `read_only_batch` 与 `serial_batch`（同时标记 `skipped` / `paused` / `blocked` 槽位）；
  - **阶段 2（分级执行 + 单工具超时）**：`read_only_batch` 经 `asyncio.gather` 真并发提速，`serial_batch` 严格按序逐个 `await` 防写竞态；所有调用统一经 `_invoke_tool_with_timeout` 受 `tool_timeout_sec` 保护（超时转受控错误供模型自愈，但 `CancelledError` 绝不吞掉）；
  - **阶段 3（按原序 `0..N-1` 后置治理与回写）**：遍历 `slots` 依次执行 `tool_output_guardrails` 脱敏/阻断与 `after_tool`（保证 `DoomLoopMiddleware` 连续报错统计顺序完全确定），再按模型原始 `tool_calls` 顺序追加 `role="tool"` 消息。

### 2.5 为何 `DoomLoopMiddleware` 按 `run_id` 隔离并在 `finally` 触发 `on_run_end`？

1. **共享无状态 `Runner` 的并发诉求**：在生产 Web 服务中，应用启动时通常构造一个全局 `Runner` 实例挂载 `[TokenBudgetMiddleware(), DoomLoopMiddleware()]`，并发服务数百个用户请求。若 `DoomLoopMiddleware` 直接用 `self._consecutive_errors` 保存标量状态，Run A 的报错会瞬间串扰并误杀健康的 Run B。因此必须以 `self._states: dict[str, _DoomLoopState]` 按 `ctx.snapshot.run_id` 严格隔离（[hooks.py](../../src/core/hooks.py#L335)）。
2. **长驻服务防 OOM**：按 `run_id` 建表如果不清理，每跑一次会话就会永久残留一个 `_DoomLoopState`，长驻进程必发内存泄漏。
3. **不破坏冻结的 `Middleware` Protocol**：遵循 ADR-001 不改 `protocols.py` 的原则，`MiddlewareChain.cleanup_run(run_id)` 通过鸭子类型 `getattr(mw, "on_run_end", None)` 逆序探测可选清理钩子（[hooks.py](../../src/core/hooks.py#L187-L208)），第三方未实现 `on_run_end` 的中间件自动跳过，单个清理回调抛异常不阻断其他中间件清理，且 `Runner` 在 `_execute_loop` 与 `_execute_resume` 的最外层 `finally` 中 100% 触发清理，确保任意退出路径（`completed`/`paused`/`tripped`/`cancelled`/`failed`/未捕获异常/部分裁决）结束后 `active_run_count == 0`。

### 2.6 为何 `TokenBudgetMiddleware` 区分 `>=` / `>` 且 `after_model` 置于追加 `assistant` 之前？

1. **`before_model` 用 `>=`，`after_model` 用 `>`**（[hooks.py](../../src/core/hooks.py#L242-L268)）：
   - 预算刚好用满（例如 `max_total_tokens=100`，本轮响应后累计 `consumed == 100`）：如果模型已经给出最终文本回复，应当允许本轮优雅结束（`completed`），而不是把已经花钱算出来的完美答案扔掉报错；但如果模型还想继续调工具进入下一轮，则会在下轮 `before_model` 因 `consumed >= limit` 被零成本拦截。
   - `limit <= 0` 在 `before_model` 立即拦截，防止发送零预算请求。
2. **`after_model` 置于 `snapshot.messages.append(assistant)` 之前**（[runner.py](../../src/core/runner.py#L2586-L2605)）：
   - 若本轮响应既超过 Token 预算又包含 `tool_calls`，如果先把 `assistant(tool_calls)` 写入 `snapshot.messages` 再在 `after_model` 抛 `TokenBudgetExceeded`，快照尾部就会残留一条没有任何 `role="tool"` 配对响应的“悬空 `tool_calls`”消息，违反 OpenAI Chat Completions 协议不变量。将其前置于追加动作之前，既完成了本轮真实费用记账，又保证了会话历史协议纯净。

### 2.7 QA 实测捕获并关闭的 2 个真实缺陷复盘

Step 2 开发完成后，QA 交叉审查与故障注入实测捕获了 2 个非常隐蔽的真实边界缺陷，现已全部根治并沉淀为永久回归测试：

#### 缺陷复盘 1：`_execute_resume()` 结清进入 `_execute_loop()` 后受控异常被二次捕获，导致重复 Trace 与重复 `run_end`

- **原始缺陷场景**：当调用 `resume_from_snapshot()` 恢复一个 `paused` 快照并结清全部挂起审批项后，如果直接在 `_execute_resume()` 的 `try:` 块内部写 `return await self._execute_loop(...)`，一旦进入主循环后触发受控异常（例如 Turn 2 `before_model` 抛出 `TokenBudgetExceeded`、`DoomLoopDetected`、`GuardrailTripwireTriggered` 或 `CancelledError`，且开启 `raise_on_limit=True` / `raise_on_guardrail=True`）：
  1. `_execute_loop()` 内部的 `except TokenBudgetExceeded:` 先发射一次 `token_budget_exceeded`（`turn_index=2`）与一次 `run_end` 后 `raise`；
  2. 异常冒泡回外层 `_execute_resume()` 的 `except TokenBudgetExceeded:`，又被**二次捕获**，以旧的 `turn_index=1` 再发射一次重复的 `token_budget_exceeded`、一次重复的 `run_end`，甚至在 `raise_on_limit=False` 之外再叠加不必要的状态覆盖！
- **根治方案**（见 [runner.py](../../src/core/runner.py#L1282)、[runner.py](../../src/core/runner.py#L1608-L1614)、[runner.py](../../src/core/runner.py#L1711-L1726)）：
  - 引入局部布尔标记 `handed_off_to_loop = False`；
  - 仅在 `try:` 块内完成挂起项结清、更新 `snapshot.status = "running"` 并置 `handed_off_to_loop = True`；
  - 在 `finally:` 块中判断 `if not handed_off_to_loop:` 才执行 `cleanup_run(snapshot.run_id)`（交接给 `_execute_loop` 后，清理职责自然转移给 `_execute_loop` 的外层 `finally`，且不提前清除中途挂起恢复期累积的 `after_tool` 中间件状态）；
  - **彻底离开 `_execute_resume()` 的 `try/except/finally` 之后**（第 1716 行），再 `return await self._execute_loop(...)`！
- **回归锁死**：[test_runner_step2.py#L1383-L1443](../../tests/test_runner_step2.py#L1383-L1443)（`test_ac6_resume_loop_exception_emits_single_trace_not_duplicated`）精准断言新产生的 `token_budget_exceeded` 与 `run_end` 均**严格等于 1 条**且 `turn_index == 2`，同时 `doom_mw.active_run_count == 0`。

#### 缺陷复盘 2：`sudo -u root rm /sandbox/uploads/a.csv` 等带值选项的命令包装前缀绕过只读目录写保护

- **原始缺陷场景**：初版 `_extract_command_write_targets()` 识别 `sudo` / `env` / `nice` / `timeout` 等包装前缀后，仅用 `while tokens[idx].startswith("-"): idx += 1` 跳过选项。遇到 `sudo -u root rm /sandbox/uploads/a.csv`、`sudo -Eu root rm ...`、`env -u PATH rm ...`、`nice -n 10 rm ...` 或 `timeout -k 1 5s rm ...` 时：
  1. 跳过 `-u` 后，下一个 token 是选项值 `"root"`（不以 `-` 开头）；
  2. 解析器提前退出选项跳过循环，把 `"root"`（或 `"PATH"` / `"10"` / `"5s"`）误判为真实执行的命令名 `cmd`；
  3. `"root"` 不在 `_DIRECT_WRITE_COMMANDS` 中，函数返回 `[]`，导致后续的 `rm /sandbox/uploads/a.csv` 彻底逃逸只读目录写保护！
- **根治方案**（见 [guardrails.py](../../src/core/guardrails.py#L93-L141)、[guardrails.py](../../src/core/guardrails.py#L633-L663)）：
  - 定义各包装前缀的带值选项表 `_WRAPPER_VALUE_OPTIONS`（覆盖 `sudo`、`env`、`nice`、`timeout`、`stdbuf`、`ionice`、`time`）；
  - 解析包装器选项时精确区分 4 种形态：`--` 终止符、`--opt=val` 内联单 token、`opt in wrapper_value_opts` 跳过 2 个 token、以及组合短选项（如 `-Eu root` 中末尾字符 `-u` 带值则跳过 2 个 token，而 `-uroot` 中 `-u` 非末尾字符则紧贴内联仅跳过 1 个 token）；
  - 对 `timeout` 在选项解析完毕后额外识别 `_TIMEOUT_DURATION_RE` 跳过首个位置时长参数（如 `5` / `5.5s` / `2m`），同时支持多层嵌套包装（如 `sudo -Eu root timeout -k 1 5s rm /sandbox/uploads/a.csv`）。
- **回归锁死**：[test_guardrails.py#L321-L328](../../tests/test_guardrails.py#L321-L328) 与 [test_guardrails.py#L354-L355](../../tests/test_guardrails.py#L354-L355) 覆盖 6 组带值/组合短选项/多层包装写命令拦截 + 2 组带包装前缀只读命令放行。

---

## 3. 文件变更地图与推荐阅读顺序

### 3.1 推荐 6 步阅读路线

建议按“底层错误透传 → 独立重试装饰器 → 四层护栏与风控 → 中间件管线 → Runner 核心集成 → 示例与离线测试”的顺序通读源码，耗时约 35–45 分钟即可建立完整的端到端心智模型：

1. **第 1 步（传输层错误头透传）**：[openai_compat.py](../../src/providers/openai_compat.py#L25-L64) 与 `#L188-L195` —— 确认 `ProviderHTTPError` 如何向后兼容扩展并大小写不敏感提取 `Retry-After`。
2. **第 2 步（独立传输重试装饰器）**：[retrying.py](../../src/providers/retrying.py#L1-L259) —— 掌握 `parse_retry_after`、指数退避 + jitter、`emitted_payload` 半截流红线与 `finally` 流关闭。
3. **第 3 步（四层 Guardrails 与分级风控）**：[guardrails.py](../../src/core/guardrails.py#L1-L985) —— 先读四层包装器与装饰器（`#L184-L486`），再读路径归一化与 Shell 写分析（`#L489-L808`），最后通读 `RiskTieredToolGuardrail` 5 级优先评估流水线（`#L810-L985`）。
4. **第 4 步（Middleware 洋葱管线与韧性治理）**：[hooks.py](../../src/core/hooks.py#L1-L411) —— 掌握 `MiddlewareChain` 正逆序调度、`cleanup_run` 异常隔离、`TokenBudgetMiddleware` 边界精度与 `DoomLoopMiddleware` 的 `run_id` 隔离设计。
5. **第 5 步（Runner 生产级集成与 HITL 恢复）**：[runner.py](../../src/core/runner.py#L127-L190) → `#L679-L803` → `#L946-L1066` → `#L1225-L1727` → `#L2389-L3681` —— 聚焦 4 条主脉络：输入护栏双模式与竞态取消、三阶段工具调度与超时、输出护栏与 `output_type` 顺序、统一内存恢复 `_validate_resume_request` + `_execute_resume`。
6. **第 6 步（端到端示例与测试断言）**：[02_guardrails_and_middleware.py](../../examples/02_guardrails_and_middleware.py#L1-L345) → 4 个测试文件，验证所有不变量与边界契约。

### 3.2 文件变更与精确符号行号导航表

| 序号 | 文件路径 | 变更类型 | 核心类 / 函数与精确行号链接 | 核心职责摘要 |
| :---: | :--- | :---: | :--- | :--- |
| 1 | [openai_compat.py](../../src/providers/openai_compat.py#L1-L314) | 微调 | [ProviderHTTPError](../../src/providers/openai_compat.py#L25-L64)、[stream 非 200 透传](../../src/providers/openai_compat.py#L188-L195) | 扩展可选 `retry_after` / `headers` 参数，大小写不敏感提取 `Retry-After` 响应头 |
| 2 | [retrying.py](../../src/providers/retrying.py#L1-L259) | 新增 | [DEFAULT_RETRYABLE_STATUS_CODES](../../src/providers/retrying.py#L34-L37)、[parse_retry_after](../../src/providers/retrying.py#L40-L75)、[RetryingModelProvider](../../src/providers/retrying.py#L78-L259) | 独立 `ModelProvider` 重试装饰器、指数退避+jitter、`Retry-After` 夹紧、半截流红线与取消传播 |
| 3 | [providers/__init__.py](../../src/providers/__init__.py#L1-L33) | 修改 | [导出声明](../../src/providers/__init__.py#L8-L33) | 公开导出 `RetryingModelProvider`、`DEFAULT_RETRYABLE_STATUS_CODES`、`parse_retry_after`、`RetryCallback` |
| 4 | [guardrails.py](../../src/core/guardrails.py#L1-L985) | 新增 | [DEFAULT_DANGEROUS_SHELL_PATTERNS](../../src/core/guardrails.py#L52-L79)、[四层包装器](../../src/core/guardrails.py#L200-L337)、[四层装饰器](../../src/core/guardrails.py#L339-L486)、[Shell 写分析](../../src/core/guardrails.py#L489-L808)、[RiskTieredToolGuardrail](../../src/core/guardrails.py#L810-L985) | 四层护栏装饰器/包装器、`latency_ms` 自动回填、不可绕过 Shell 黑名单、只读目录写保护与分级审批/挂起 |
| 5 | [hooks.py](../../src/core/hooks.py#L1-L411) | 新增 | [BaseMiddleware](../../src/core/hooks.py#L32-L96)、[MiddlewareChain](../../src/core/hooks.py#L98-L209)、[TokenBudgetMiddleware](../../src/core/hooks.py#L211-L270)、[DoomLoopMiddleware](../../src/core/hooks.py#L309-L411) | 洋葱模型中间件调度器、逆序安全清理、Token 硬预算熔断、按 `run_id` 隔离的死循环熔断 |
| 6 | [runner.py](../../src/core/runner.py#L1-L3681) | 扩展 | [_ToolSlot / _ResumePlan](../../src/core/runner.py#L148-L190)、[_validate_resume_request](../../src/core/runner.py#L679-L802)、[resume_from_snapshot / resume_streamed_from_snapshot](../../src/core/runner.py#L946-L1066)、[_execute_resume](../../src/core/runner.py#L1225-L1726)、[_execute_loop](../../src/core/runner.py#L2389-L2884)、[_call_model_with_parallel_guardrails](../../src/core/runner.py#L2886-L2966)、[_call_model_turn](../../src/core/runner.py#L2968-L3131)、[_invoke_tool_with_timeout](../../src/core/runner.py#L3174-L3226)、[_apply_tool_output_guardrails](../../src/core/runner.py#L3228-L3273)、[_execute_function_tools](../../src/core/runner.py#L3423-L3681) | 四层 Guardrails 接入、独立 `guardrail_cancel_event`、三阶段串并行工具调度与超时、Middleware 管线集成、统一 HITL `paused -> resume` 与 `completed` 续聊 |
| 7 | [recovery.py](../../src/governance/recovery.py#L103-L170) | 复用辅助 | [make_execution_key](../../src/governance/recovery.py#L103-L114)、[resolve_active_agent](../../src/governance/recovery.py#L136-L169) | 最终定稿将确定性 `execution_key` 构造与 BFS 环图反查 `active_agent` 下沉为公共无副作用函数供 `runner.py` 复用 |
| 8 | [core/__init__.py](../../src/core/__init__.py#L1-L205) | 修改 | [Guardrails & Hooks 导出](../../src/core/__init__.py#L16-L48) | 统一导出 Step 2 全部公开类型、装饰器与中间件类 |
| 9 | [02_guardrails_and_middleware.py](../../examples/02_guardrails_and_middleware.py#L1-L345) | 新增 | [main](../../examples/02_guardrails_and_middleware.py#L216-L335)、[_OfflineDemoProvider](../../examples/02_guardrails_and_middleware.py#L114-L194) | 支持 `--offline` 零密钥与真实端点双模式的 3 场景端到端演示 |
| 10 | [test_retrying.py](../../tests/test_retrying.py#L1-L497) | 新增测试 | 12 个测试函数（含参数化共 **22 项**） | AC1 传输重试、`Retry-After`、半截流红线与取消传播全覆盖 |
| 11 | [test_guardrails.py](../../tests/test_guardrails.py#L1-L437) | 新增测试 | 8 个测试函数（含参数化共 **56 项**） | AC2/AC3/AC6 四层装饰器、Shell 黑名单、只读目录写保护（含包装前缀带值选项）与审批回调全覆盖 |
| 12 | [test_hooks.py](../../tests/test_hooks.py#L1-L367) | 新增测试 | 6 个测试函数（共 **6 项**） | AC5 `MiddlewareChain` 洋葱顺序、异步清理与异常隔离、`TokenBudgetMiddleware`、`DoomLoopMiddleware` |
| 13 | [test_runner_step2.py](../../tests/test_runner_step2.py#L1-L1443) | 新增测试 | 17 个测试函数（共 **17 项**） | AC2–AC6 `Runner` 全集成、慢流/慢护栏竞态、真并发/串行实测、超时、HITL 恢复、环图反查与异常单次 Trace 回归 |

---

## 4. 逐文件 / 逐类 / 逐变量 / 逐函数深度拆解

### 4.1 `src/providers/openai_compat.py`（Step 2 增量）— `ProviderHTTPError` 透传 `Retry-After` 与原始响应头

Step 2 仅对该文件做了一处严格向后兼容的微调：让非 200 HTTP 响应将 `Retry-After` 与完整响应头透传给上层 `RetryingModelProvider`，原有 `ProviderHTTPError(status_code, body)` 调用 100% 兼容。

#### 关键类属性与增量字段表

| 符号名称 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- |
| `ProviderHTTPError.status_code` | `int` | 上游返回的非 200 HTTP 状态码 | `__init__` 初始化，不可变读取（[L52](../../src/providers/openai_compat.py#L52)） |
| `ProviderHTTPError.body` | `str` | 解码后的错误响应正文（`super().__init__` 摘要截断前 400 字符） | `__init__` 初始化（[L51-L53](../../src/providers/openai_compat.py#L51-L53)） |
| `ProviderHTTPError.headers` | `dict[str, str]` | 原始 HTTP 响应头的独立字典副本（未传时默认 `{}`） | `__init__` 通过 `dict(headers)` 防御性拷贝（[L54](../../src/providers/openai_compat.py#L54)） |
| `ProviderHTTPError.retry_after` | `str \| None` | `Retry-After` 响应头值；显式传入优先，否则从 `headers` 大小写不敏感检索 | `__init__` 一次计算完成后只读（[L56-L63](../../src/providers/openai_compat.py#L56-L63)） |

#### 核心方法增量拆解

1. **`ProviderHTTPError.__init__`**（[openai_compat.py#L35-L63](../../src/providers/openai_compat.py#L35-L63)）：
   - **参数**：`(self, status_code: int, body: str, *, retry_after: str | None = None, headers: Mapping[str, str] | None = None)`。新增参数全部为关键字可选参数，确保所有既有两参调用零破坏。
   - **核心逻辑**：若调用方显式给出 `retry_after`（哪怕 `headers` 里另有不同值），以显式值为准；若 `retry_after is None`，则遍历 `self.headers.items()` 寻找首个 `k.lower() == "retry-after"` 的值，兼容 `Retry-After`、`RETRY-AFTER`、`retry-after` 等任意大小写变体。
2. **`OpenAICompatibleProvider.stream` 非 200 分支**（[openai_compat.py#L188-L195](../../src/providers/openai_compat.py#L188-L195)）：
   - 在 `resp.status_code != 200` 时先 `raw_err = await resp.aread()` 读完错误体，随后构造 `ProviderHTTPError(resp.status_code, raw_err.decode("utf-8", errors="replace"), retry_after=resp.headers.get("retry-after"), headers=dict(resp.headers))` 抛出（`httpx.Headers.get()` 本身大小写不敏感）。

---

### 4.2 `src/providers/retrying.py` — 传输层独立重试装饰器与 `Retry-After` 解析

#### 模块常量、类字段与关键局部变量表

| 符号名称 | 作用域 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `DEFAULT_RETRYABLE_STATUS_CODES` | 模块常量 | `frozenset[int]` | 默认可重试瞬态 HTTP 状态码：`{408, 429, 500, 502, 503, 504}` | 模块加载期冻结（[L34](../../src/providers/retrying.py#L34)） |
| `RetryCallback` | 类型别名 | `Callable[[int, BaseException, float], None]` | 重试观测钩子签名 `(retry_number, exc, delay_sec)` | 模块级类型契约（[L37](../../src/providers/retrying.py#L37)） |
| `_inner` | `RetryingModelProvider` | `ModelProvider` | 被装饰的底层流式模型客户端 | `__init__` 注入，贯穿实例生命周期（[L133](../../src/providers/retrying.py#L133)） |
| `_max_retries` | `RetryingModelProvider` | `int` | 最大重试次数（总尝试上限为 `_max_retries + 1`），要求 `>= 0` | `__init__` 校验后固化（[L124-L134](../../src/providers/retrying.py#L124-L134)） |
| `_base_delay_sec` | `RetryingModelProvider` | `float` | 指数退避基数（秒），要求有限非负 | `__init__` 经 `math.isfinite` 校验后固化（[L126-L135](../../src/providers/retrying.py#L126-L135)） |
| `_max_delay_sec` | `RetryingModelProvider` | `float` | 单次退避等待上限（秒），同时用于夹紧 `Retry-After` | `__init__` 校验后固化（[L128-L136](../../src/providers/retrying.py#L128-L136)） |
| `_jitter_ratio` | `RetryingModelProvider` | `float` | 双向抖动比例，要求处于 `[0.0, 1.0]`；`0.0` 为纯确定性指数退避 | `__init__` 校验后固化（[L130-L137](../../src/providers/retrying.py#L130-L137)） |
| `_retryable_status_codes` | `RetryingModelProvider` | `frozenset[int]` | 本实例允许重试的状态码集合（防御性转 `frozenset`） | `__init__` 冻结（[L138](../../src/providers/retrying.py#L138)） |
| `_sleep_fn` / `_rng` / `_on_retry` | `RetryingModelProvider` | 可调用对象 | 可注入异步等待函数、随机源与重试观测回调（方便离线确定性单测） | `__init__` 绑定（[L139-L141](../../src/providers/retrying.py#L139-L141)） |
| `emitted_payload` | `stream()` 局部变量 | `bool` | **半截流保护红线标志**：首次产出 `text_delta` 或 `tool_call_delta` 时置 `True` | 单次 `stream()` 局部栈变量，初始 `False`，一旦置 `True` 永不复位（[L222, L236-L237](../../src/providers/retrying.py#L222-L238)） |
| `inner_stream` | `stream()` 循环局部变量 | `AsyncIterator[ModelChunk] \| None` | 当前尝试持有的底层异步流迭代器 | 每次 `attempt` 重建，本轮 `finally` 中必调 `aclose()` 回收（[L225, L248-L253](../../src/providers/retrying.py#L225-L253)） |
| `retry_exc` | `stream()` 循环局部变量 | `Exception \| None` | 本次尝试触发重试的可重试异常对象 | 仅当进入重试分支时赋值，用于退避计算与 `on_retry` 上报（[L226, L245, L255-L258](../../src/providers/retrying.py#L226-L258)） |

#### 逐函数 / 方法深度拆解

1. **`parse_retry_after(value, *, now=None) -> float | None`**（[retrying.py#L40-L75](../../src/providers/retrying.py#L40-L75)）：
   - **逻辑分支**：
     1. `value is None` 或 `strip()` 为空 → 返回 `None`；
     2. 优先尝试 `float(stripped)`：成功但非有限数（`nan` / `inf` / `-inf`）→ 返回 `None`；否则返回 `max(0.0, parsed_seconds)`（负秒数夹紧为 `0.0`）；
     3. 否则尝试 `email.utils.parsedate_to_datetime(stripped)` 解析 RFC 9110 HTTP-date；捕获 `(TypeError, ValueError, OverflowError)` 返回 `None`；
     4. 若解析出的 `dt.tzinfo is None`（无时区朴素时间），按 RFC 9110 规范强制 `dt.replace(tzinfo=UTC)`；计算 `dt.timestamp() - (now or time.time())` 并夹紧为 `max(0.0, ...)`（已过期日期返回 `0.0`）。
2. **`RetryingModelProvider.__init__`**（[retrying.py#L95-L141](../../src/providers/retrying.py#L95-L141)）：
   - 对 `max_retries`、`base_delay_sec`、`max_delay_sec`、`jitter_ratio` 执行严格 Fail-Fast 边界校验（包含 `math.isfinite` 防 `NaN`/`Inf` 静默绕过比较运算），任一越界立即抛 `ValueError`。
3. **`aclose()` / `__aenter__()` / `__aexit__()`**（[retrying.py#L143-L157](../../src/providers/retrying.py#L143-L157)）：
   - 通过 `getattr(self._inner, "aclose", None)` 向下代理关闭底层连接池（兼容无 `aclose` 的脚本桩与同步/异步 `aclose`），使装饰器可直接用于 `async with RetryingModelProvider(...) as provider:`。
4. **`_is_retryable(exc) -> bool`**（[retrying.py#L159-L172](../../src/providers/retrying.py#L159-L172)）：
   - 显式第一条：`isinstance(exc, asyncio.CancelledError)` → `False`（虽然 Python 3.8+ 中 `CancelledError` 继承自 `BaseException`，但双重显式防御杜绝误判）；
   - `ProviderHTTPError` → 仅当 `exc.status_code in self._retryable_status_codes` 为 `True`（400/401/403/404/422 立即返回 `False`）；
   - 其他异常 → 仅 `isinstance(exc, (httpx.TimeoutException, httpx.NetworkError))` 返回 `True`（`ValueError` / `json.JSONDecodeError` 等均不重试）。
5. **`_compute_delay(attempt, exc) -> float`**（[retrying.py#L174-L193](../../src/providers/retrying.py#L174-L193)）：
   - 优先路径：若 `exc` 为 `ProviderHTTPError` 且 `parse_retry_after(exc.retry_after)` 非 `None`，返回 `min(self._max_delay_sec, max(0.0, retry_after_sec))`；
   - 回退路径：`exp_delay = min(self._max_delay_sec, self._base_delay_sec * (2**attempt))`；当 `_jitter_ratio == 0.0` 直接返回 `exp_delay`；否则按对称区间 `[-jitter_ratio, +jitter_ratio]` 计算 `jitter = exp_delay * self._jitter_ratio * (2.0 * self._rng() - 1.0)`，最终夹紧在 `[0.0, self._max_delay_sec]`。
6. **`stream(...) -> AsyncIterator[ModelChunk]`**（[retrying.py#L195-L259](../../src/providers/retrying.py#L195-L259)）：
   - 外层循环 `for attempt in range(self._max_retries + 1):`；
   - `try` 内获取 `inner_stream = self._inner.stream(...)`，迭代 `async for chunk in inner_stream:`：遇到 `chunk.kind in ("text_delta", "tool_call_delta")` 立即置 `emitted_payload = True`，再 `yield chunk`；自然消费结束直接 `return`；
   - `except asyncio.CancelledError: raise`：原样传播取消异常；
   - `except Exception as exc:`：三条不满足即立刻 `raise` —— `emitted_payload` 已为 `True`、或 `attempt >= self._max_retries`（重试耗尽）、或 `not self._is_retryable(exc)`；否则记录 `retry_exc = exc`；
   - **`finally` 关键时序**：在进入 `await self._sleep_fn(delay)` **之前**即执行 `inner_stream.aclose()`，确保退避睡眠期不占着底层失效 TCP/HTTP 连接；若在睡眠期遭遇 `Task.cancel()`，由于已离开 `try`，前序流已经关闭，且 `sleep_fn` 抛出的 `CancelledError` 直接穿透给调用方。

---

### 4.3 `src/core/guardrails.py` — 四层护栏包装器、装饰器与 `RiskTieredToolGuardrail`

#### 关键常量、正则与表驱动配置清单

| 符号名称 | 类型 | 行号 | 中文含义与工程作用 |
| :--- | :--- | :---: | :--- |
| `InputGuardrailFn` / `OutputGuardrailFn` / `ToolGuardrailFn` / `ToolOutputGuardrailFn` | `Callable` 类型别名 | [L33-L42](../../src/core/guardrails.py#L33-L42) | 四层护栏用户回调签名，统一兼容同步返回 `GuardrailDecision` 与异步返回 `Awaitable[GuardrailDecision]` |
| `ApprovalDecision` / `ApprovalHandler` | `Literal` / `Callable` | [L45-L49](../../src/core/guardrails.py#L45-L49) | 分级审批回调返回契约（`"approve" \| "reject" \| "pause" \| bool` 及异步变体） |
| `DEFAULT_DANGEROUS_SHELL_PATTERNS` | `tuple[tuple[str, Pattern[str]], ...]` | [L52-L79](../../src/core/guardrails.py#L52-L79) | 7 类不可绕过的高危 Shell 正则黑名单：`rm_root`、`fork_bomb`、`mkfs`、`dd_raw`、`pipe_to_shell`、`chmod_777_root`、`system_power` |
| `_COMMAND_ARG_KEYS` | `frozenset[str]` | [L82](../../src/core/guardrails.py#L82) | `{"cmd", "command", "shell", "script"}`；对 `read_only`/`write_local` 工具仅检查这些命令字段，避免普通备注文本误触发黑名单 |
| `_MULTI_SLASH_RE` | `re.Pattern[str]` | [L84](../../src/core/guardrails.py#L84) | `r"/+"`，在调用 `posixpath.normpath` 前折叠重复斜杠，修复开头 `//` 不折叠的 POSIX UNC 边角 |
| `_SHELL_SEPARATORS` | `frozenset[str]` | [L86](../../src/core/guardrails.py#L86) | `{";", "|", "&&", "||", "&", "\n"}`，拆分复合 Shell 命令为独立子命令 |
| `_ENV_ASSIGN_RE` | `re.Pattern[str]` | [L88](../../src/core/guardrails.py#L88) | 匹配前置环境变量赋值（如 `FOO=bar rm ...`），解析真实命令名时跳过 |
| `_COMMAND_WRAPPERS` | `frozenset[str]` | [L90-L92](../../src/core/guardrails.py#L90-L92) | 9 种常见命令包装前缀：`sudo`, `env`, `command`, `nohup`, `time`, `nice`, `timeout`, `stdbuf`, `ionice` |
| `_WRAPPER_VALUE_OPTIONS` | `dict[str, frozenset[str]]` | [L94-L139](../../src/core/guardrails.py#L94-L139) | 各包装命令带独立参数值的短/长选项表（如 `sudo -u`、`env -u`、`nice -n`、`timeout -k`），根治 QA 缺陷 #2 |
| `_TIMEOUT_DURATION_RE` | `re.Pattern[str]` | [L141](../../src/core/guardrails.py#L141) | 匹配 `timeout` 命令选项后的时长位置参数（如 `5`、`5.5s`、`2m`） |
| `_DIRECT_WRITE_COMMANDS` | `frozenset[str]` | [L143-L158](../../src/core/guardrails.py#L143-L158) | 任意非选项位置参数即构成写/删/改的 12 个命令：`tee`, `rm`, `unlink`, `shred`, `mv`, `touch`, `mkdir`, `rmdir`, `chmod`, `chown`, `chgrp`, `truncate` |
| `_TARGET_ONLY_WRITE_COMMANDS` | `frozenset[str]` | [L160](../../src/core/guardrails.py#L160) | 仅目标路径构成写入的 3 个命令：`cp`, `install`, `ln`（确保 `cp /sandbox/uploads/a.csv /sandbox/work/` 放行） |
| `_COMMANDS_VALUE_OPTIONS` | `dict[str, frozenset[str]]` | [L162-L174](../../src/core/guardrails.py#L162-L174) | 各写命令带值选项表（如 `truncate -s`、`mkdir -m`、`sed -e/-f`），避免把选项值误当作位置路径 |
| `_FALLBACK_REDIRECT_RE` / `_DD_OF_RE` | `re.Pattern[str]` | [L176-L181](../../src/core/guardrails.py#L176-L181) | 当未闭合引号导致 `shlex` 抛 `ValueError` 时的兜底正则，仍可拦截输出重定向与 `dd of=` 写入只读目录 |

#### 四层函数包装器与装饰器拆解

1. **`_finalize_decision(decision, started_at)`**（[guardrails.py#L184-L197](../../src/core/guardrails.py#L184-L197)）：
   - 当回调返回的 `decision.latency_ms == 0.0` 时，通过 `dataclasses.replace(decision, latency_ms=(time.perf_counter() - started_at) * 1000.0)` 自动回填实测毫秒数；若回调已显式填写非零 `latency_ms`，原样保留。
2. **四个包装器类**：
   - `FunctionInputGuardrail`（[L200-L237](../../src/core/guardrails.py#L200-L237)）：字段 `func`, `name`, `mode: GuardrailMode = "parallel"`；`__post_init__` 校验 `mode in ("parallel", "blocking")`，非法即抛 `UserError`。**设计细节**：冻结的 `InputGuardrail` Protocol 将 `name` / `mode` 声明为普通可变属性（非只读 `@property`），因此包装器特意采用非 frozen `@dataclass`（见类 docstring [L204-L205](../../src/core/guardrails.py#L204-L205)），在 `mypy --strict` 下无任何类型忽略地满足结构化子类型检查。
   - `FunctionOutputGuardrail`（[L240-L265](../../src/core/guardrails.py#L240-L265)）、`FunctionToolGuardrail`（[L268-L299](../../src/core/guardrails.py#L268-L299)）、`FunctionToolOutputGuardrail`（[L302-L336](../../src/core/guardrails.py#L302-L336)）：结构对称，各自实现对应 Protocol 的 `async def check(...)`，统一通过 `inspect.isawaitable(result)` 兼容同步/异步用户函数并调用 `_finalize_decision`。
3. **四个 `@overload` 装饰器**：
   - `input_guardrail`（[L339-L381](../../src/core/guardrails.py#L339-L381)）、`output_guardrail`（[L384-L416](../../src/core/guardrails.py#L384-L416)）、`tool_input_guardrail`（[L419-L451](../../src/core/guardrails.py#L419-L451)）、`tool_output_guardrail`（[L454-L486](../../src/core/guardrails.py#L454-L486)）。
   - 均提供双 `@overload` 签名，既支持无参 `@input_guardrail` 也支持带参 `@input_guardrail(name=..., mode="blocking")`；`name` 为空时默认取 `getattr(fn, "__name__", "unnamed_guardrail")`。

#### 路径规整与 Shell 写入分析辅助函数拆解

1. **`_normalize_posix_path(raw)` & `_is_within_readonly(path_candidate, readonly_root)`**（[guardrails.py#L489-L521](../../src/core/guardrails.py#L489-L521)）：
   - 去除首尾空白与单双引号 → 将 `\` 替换为 `/` → `_MULTI_SLASH_RE.sub("/", cleaned)` → `posixpath.normpath`。
   - 目录包含判定使用 `normalized == readonly_root or normalized.startswith(f"{readonly_root}/")`（根目录 `"/"` 特判 `startswith("/")`），杜绝 `/sandbox/uploads_extra` 兄弟目录前缀误拦。
2. **`_iter_strings(obj)` & `_iter_command_strings(obj)`**（[guardrails.py#L524-L560](../../src/core/guardrails.py#L524-L560)）：
   - 前者递归遍历任意嵌套字典/列表/集合中的所有字符串（用于 `exec_sandbox`/`destructive` 全参数扫描和 `write_local` 路径扫描）；
   - 后者仅提取键名（小写后）落入 `_COMMAND_ARG_KEYS` 的字段字符串（用于 `read_only`/`write_local` 精准扫描命令字段）。
3. **`_tokenize_shell(command)` & `_is_output_redirect_token(token)`**（[guardrails.py#L579-L607](../../src/core/guardrails.py#L579-L607)）：
   - 使用 `shlex.shlex(command, posix=True, punctuation_chars=";&|><")` 并置 `whitespace_split = True`，精准保留 `;`、`&&`、`||`、`|`、`>`、`>>`、`2>`、`&>` 等控制符；遇到未闭合引号捕获 `ValueError` 返回 `None` 触发正则兜底。
4. **`_extract_command_write_targets(tokens) -> list[str]`**（[guardrails.py#L610-L740](../../src/core/guardrails.py#L610-L740)）：
   - **步骤 A（剥离环境变量与包装前缀，[L626-L663](../../src/core/guardrails.py#L626-L663)）**：跳过 `FOO=bar` 与 `_COMMAND_WRAPPERS`（支持嵌套包装、带值选项、组合短选项如 `-Eu root` 与 `timeout` 时长参数）；
   - **步骤 B（按真实命令名提取写目标）**：
     - `dd`（[L671-L676](../../src/core/guardrails.py#L671-L676)）：提取全部 `of=...` 后的路径；
     - `sed`（[L678-L707](../../src/core/guardrails.py#L678-L707)）：仅当检测到 `-i` / `--in-place` / 含 `i` 短选项组合（如 `-Ei`）时才视为写操作；且根据是否存在 `-e`/`-f` 精准区分首个位置参数是脚本还是目标文件；
     - `_DIRECT_WRITE_COMMANDS` 与 `_TARGET_ONLY_WRITE_COMMANDS`（[L709-L738](../../src/core/guardrails.py#L709-L738)）：正确识别 `--`、`-t` / `--target-directory` 及 `_COMMANDS_VALUE_OPTIONS`；直接写命令返回 `explicit_targets + positional`，而 `cp`/`install`/`ln` 若提供 `-t` 返回 `explicit_targets`，否则仅返回 `[positional[-1]]`（前提 `len(positional) >= 2`），确保只读源复制放行；
     - 其他只读命令（`cat`/`ls`/`head`/`grep` 等）直接返回 `[]`。
5. **`_find_shell_readonly_write(command, readonly_paths) -> str | None`**（[guardrails.py#L743-L807](../../src/core/guardrails.py#L743-L807)）：
   - `shlex` 成功时顺序扫描 token 流：遇到 `_SHELL_SEPARATORS` 立即结算当前子命令的写目标；遇到输出重定向符时剔除可能独立的数字 fd 前缀（如 `2 >` 中的 `2`）并检查紧随的重定向目标路径；循环结束后结算最后一条子命令。

#### `RiskTieredToolGuardrail` 字段与 `check()` 5 级流水线拆解

| 属性名 | 类型 | 生命周期 / 说明 |
| :--- | :--- | :--- |
| `name` | `str` | 实例属性（默认 `"risk_tiered_tool_guardrail"`），严格满足 `ToolGuardrail` Protocol（[L849](../../src/core/guardrails.py#L849)） |
| `_blocked_risks` | `frozenset[ToolRisk]` | 策略黑名单风险等级集合（默认空集，[L850](../../src/core/guardrails.py#L850)） |
| `_pause_on_risk` | `frozenset[ToolRisk]` | 触发审批/挂起的风险等级集合（默认 `frozenset({"destructive"})`，[L851](../../src/core/guardrails.py#L851)） |
| `_readonly_paths` | `tuple[str, ...]` | 初始化时即经 `_normalize_posix_path` 规整后的只读目录元组（默认 `("/sandbox/uploads",)`，[L852-L854](../../src/core/guardrails.py#L852-L854)） |
| `_shell_patterns` | `tuple[tuple[str, Pattern[str]], ...]` | `DEFAULT_DANGEROUS_SHELL_PATTERNS + extra_shell_patterns`（[L855-L857](../../src/core/guardrails.py#L855-L857)） |
| `_approval_handler` | `ApprovalHandler \| None` | 可选同步/异步策略或即时人工审批回调（[L858](../../src/core/guardrails.py#L858)） |

**`RiskTieredToolGuardrail.check(call, spec, snapshot)`**（[guardrails.py#L860-L985](../../src/core/guardrails.py#L860-L985)）严格按以下 5 个优先级依次短路：
1. **高危 Shell 黑名单**（[L881-L895](../../src/core/guardrails.py#L881-L895)）：命中返回 `tripwire=True, metadata={"action": "block", "rule": rule_name, "risk": spec.risk}`；
2. **只读挂载路径写保护**（[L897-L929](../../src/core/guardrails.py#L897-L929)）：`write_local`/`destructive` 走全参数路径匹配，`exec_sandbox`/`destructive` 走 `_find_shell_readonly_write`；命中返回 `tripwire=True, metadata={"action": "block", "rule": "readonly_path_protection", "path": ro_hit, "risk": spec.risk}`；
3. **`blocked_risks` 策略阻断**（[L931-L938](../../src/core/guardrails.py#L931-L938)）：命中返回 `tripwire=True, metadata={"action": "block", "risk": spec.risk}`；
4. **`pause_on_risk` 审批/挂起**（[L940-L978](../../src/core/guardrails.py#L940-L978)）：
   - 若配置了 `_approval_handler`：调用并兼容 `await`；`True`/`"approve"` → `tripwire=False, action="approve"`；`False`/`"reject"` → `tripwire=True, action="block"`；`"pause"` → `tripwire=True, action="pause"`；其他任意返回值立即抛 `UserError`；
   - 未配置 `_approval_handler`：直接返回 `tripwire=True, metadata={"action": "pause", "risk": spec.risk}`，交由 `Runner` 进入统一 HITL `paused` 流程；
5. **默认放行**（[L980-L985](../../src/core/guardrails.py#L980-L985)）：返回 `tripwire=False, metadata={"action": "allow", "risk": spec.risk}`。

---

### 4.4 `src/core/hooks.py` — 洋葱模型 `MiddlewareChain` 与内置韧性治理中间件

#### 核心类字段与状态变量表

| 类名 | 字段 / 变量名 | 类型 | 行号 | 中文含义与生命周期 |
| :--- | :--- | :--- | :---: | :--- |
| `BaseMiddleware` | `name` | `str` | [L39](../../src/core/hooks.py#L39) | 默认 `"base_middleware"`，子类覆写标识名 |
| `MiddlewareChain` | `_middlewares` | `tuple[Middleware, ...]` | [L111](../../src/core/hooks.py#L111) | 不可变中间件元组，注册后不可在运行期篡改，保证并发安全 |
| `TokenBudgetMiddleware` | `name` | `str` | [L224](../../src/core/hooks.py#L224) | 固定为 `"token_budget"`；完全无状态，天然线程/协程安全 |
| `_DoomLoopState` | `last_signature` | `tuple[str, str] \| None` | [L282](../../src/core/hooks.py#L282) | 上一次工具调用规范化签名 `(tool_name, canonical_args_json)` |
| `_DoomLoopState` | `consecutive_same_calls` | `int` | [L283](../../src/core/hooks.py#L283) | 连续相同签名的累计次数；签名变化时重置为 `1` |
| `_DoomLoopState` | `consecutive_errors` | `int` | [L284](../../src/core/hooks.py#L284) | 连续命中错误前缀的输出次数；出现一次非错误输出立即归 `0` |
| `DoomLoopMiddleware` | `_error_prefixes` | `tuple[str, ...]` | [L333](../../src/core/hooks.py#L333) | 错误输出前缀元组，默认 `("Tool error", "Error:")` |
| `DoomLoopMiddleware` | `_states` | `dict[str, _DoomLoopState]` | [L335](../../src/core/hooks.py#L335) | 按 `run_id` 严格隔离的运行态表；首次工具触发 `setdefault` 创建，`on_run_end(run_id)` 执行 `pop(run_id, None)` 释放 |

#### 逐类 / 逐方法深度拆解

1. **`BaseMiddleware`**（[hooks.py#L32-L96](../../src/core/hooks.py#L32-L96)）：
   - 提供 `before_model`、`after_model`、`before_tool`、`after_tool` 的原样透传空实现，外加可选同步清理方法 `on_run_end(self, run_id: str) -> None`，大幅降低业务自定义中间件样板代码量。
2. **`MiddlewareChain`**（[hooks.py#L98-L209](../../src/core/hooks.py#L98-L209)）：
   - **容器协议**：`middlewares` 只读属性、`__len__`、`__bool__`（[L113-L124](../../src/core/hooks.py#L113-L124)）。
   - **正序入**：`run_before_model`（[L126-L138](../../src/core/hooks.py#L126-L138)）与 `run_before_tool`（[L155-L169](../../src/core/hooks.py#L155-L169)）遍历 `self._middlewares` 链式传递返回值；
   - **逆序出**：`run_after_model`（[L140-L153](../../src/core/hooks.py#L140-L153)）与 `run_after_tool`（[L171-L185](../../src/core/hooks.py#L171-L185)）遍历 `reversed(self._middlewares)` 链式传递返回值；
   - **安全清理 `cleanup_run(run_id)`**（[L187-L208](../../src/core/hooks.py#L187-L208)）：逆序遍历中间件，若 `callable(getattr(mw, "on_run_end", None))` 则调用并自动 `await` 异步结果；捕获 `asyncio.CancelledError` 直接 `raise`，捕获普通 `Exception` 吞掉继续清理剩余中间件，避免单点清理报错导致级联内存泄漏。
3. **`TokenBudgetMiddleware`**（[hooks.py#L211-L270](../../src/core/hooks.py#L211-L270)）：
   - `before_model`（[L226-L246](../../src/core/hooks.py#L226-L246)）：`limit is None` 直通；否则计算 `consumed = total_input_tokens + total_output_tokens`，当 `limit <= 0 or consumed >= limit` 时抛 `TokenBudgetExceeded`。
   - `after_model`（[L248-L269](../../src/core/hooks.py#L248-L269)）：`limit is None` 直通；当 `consumed > limit` 时抛 `TokenBudgetExceeded`（注意严格大于 `>`，允许末轮恰好耗尽预算后正常输出）。
4. **`_canonicalize_args(call)` & `DoomLoopMiddleware`**（[hooks.py#L287-L411](../../src/core/hooks.py#L287-L411)）：
   - `_canonicalize_args`（[L287-L306](../../src/core/hooks.py#L287-L306)）：仅当 `"_parse_error" not in call.arguments` 时执行 `json.dumps(call.arguments, sort_keys=True, ensure_ascii=False, separators=(",", ":"))`，将 `{"a": 1, "b": 2}` 与 `{"b":2,"a":1}` 归并为完全一致的签名；若参数是损坏 JSON 或含不可序列化对象，平滑降级为 `call.arguments_json.strip()`。
   - `active_run_count`（[L337-L340](../../src/core/hooks.py#L337-L340)）与 `on_run_end(run_id)`（[L342-L348](../../src/core/hooks.py#L342-L348)）：提供可测试的零泄漏观测口与幂等释放方法。
   - `before_tool`（[L350-L381](../../src/core/hooks.py#L350-L381)）：`threshold <= 0` 直接返回（不建状态条目）；否则更新连续同签名计数，达到 `>= threshold` 立即抛 `DoomLoopDetected`。
   - `after_tool`（[L383-L411](../../src/core/hooks.py#L383-L411)）：`threshold <= 0` 直接返回；若 `self._error_prefixes and raw_output.startswith(self._error_prefixes)` 则 `consecutive_errors += 1` 并在 `>= threshold` 时抛 `DoomLoopDetected`，否则归零 `consecutive_errors = 0`。

---

### 4.5 `src/core/runner.py`（Step 2 核心增量）— 护栏/中间件集成、并发竞态取消、三阶段工具调度与统一 HITL 恢复

> **版本说明**：仓库最终定稿的 `src/core/runner.py`（共 3681 行）在 Step 2 架构之上无缝叠加了 Step 6 可选的 `session_store` 双检查点与 WAL 钩子（默认 `session_store=None` 时全部为无操作跳过）。下表与逐函数拆解聚焦 Step 2 全部核心结构与逻辑，并精确对应最终定稿文件的真实行号。

#### Step 2 新增内部数据结构、实例字段与关键局部变量表

| 符号名称 | 作用域 | 类型 | 行号 | 中文含义与生命周期 |
| :--- | :--- | :--- | :---: | :--- |
| `_NextStepPaused` | 内部状态联合体成员 | `@dataclass(frozen=True)` | [L127-L136](../../src/core/runner.py#L127-L136) | 携带 `pending: list[PendingApproval]`，驱动主循环进入 `status="paused"` |
| `_ToolSlot` | 三阶段调度槽位 | `@dataclass` | [L148-L173](../../src/core/runner.py#L148-L173) | 承载单条工具调用的 `index`、`call`、`spec`、`state`（`pending_exec`/`skipped`/`paused`/`blocked`/`executed`）、`output`、`elapsed_ms`、`is_error`、`timed_out`、`error_type` |
| `_ResumePlan` | 恢复前置校验输出 | `@dataclass(frozen=True)` | [L175-L190](../../src/core/runner.py#L175-L190) | 不可变恢复执行计划：`mode`（`paused`/`completed`/`running`）、`resolved_agent`、`resolutions_by_key`、`tools_by_name` |
| `Runner._middleware_chain` | `Runner` 实例字段 | `MiddlewareChain` | [L474](../../src/core/runner.py#L474) | 由 `__init__(..., middlewares=...)` 封装的不可变洋葱中间件管线 |
| `Runner._raise_on_guardrail` | `Runner` 实例字段 | `bool` | [L475](../../src/core/runner.py#L475) | 控制护栏硬熔断是否抛出 `GuardrailTripwireTriggered`（不影响 `action=="pause"` 正常挂起） |
| `should_run_input_guardrails` | `_execute_loop` 局部变量 | `bool` | [L2408](../../src/core/runner.py#L2408) | 协程栈局部开关：初跑/`completed` 续聊为 `True`，`paused` 恢复为 `False`，Handoff 后按 `config.run_handoff_input_guardrails` 更新 |
| `guardrail_cancel_event` | `_call_model_with_parallel_guardrails` 局部变量 | `asyncio.Event` | [L2912](../../src/core/runner.py#L2912) | 仅供本轮 `parallel` 输入护栏使用的内部取消事件，与外部 `cancel_event` 彻底物理隔离 |
| `resolved_keys` / `handed_off_to_loop` | `_execute_resume` 局部变量 | `set[str]` / `bool` | [L1281-L1282](../../src/core/runner.py#L1281-L1282) | 追踪本次恢复已结清主键（中途异常时仍清理已落盘项）与是否已移交 `_execute_loop`（避免二次捕获异常与提前 `cleanup_run`） |

#### 逐核心函数 / 方法深度拆解

1. **终态安全提取与基础辅助**：
   - **`_extract_final_output(snapshot)`**（[runner.py#L204-L220](../../src/core/runner.py#L204-L220)）：当 `snapshot.status == "tripped"` 时**强制返回 `""`**，防止 `StreamedRunResult.final_output` 泄露历史旧回复或被拦截文本；
   - **`_extract_latest_user_text(messages)`**（[runner.py#L223-L235](../../src/core/runner.py#L223-L235)）：逆序取最后一条非空 `role == "user"` 内容供输入护栏校验；
   - **`_parse_arguments_json(raw_args)`**（[runner.py#L238-L252](../../src/core/runner.py#L238-L252)）：统一在流式收口与 `paused` 恢复重建 `ToolCall` 时反序列化参数 JSON，损坏时保底为 `{"_parse_error": text}`；
   - **`_find_agent_in_graph(root_agent, target_name, agent_registry)`**（[runner.py#L255-L261](../../src/core/runner.py#L255-L261)）：委托至 [recovery.py#L136-L169](../../src/governance/recovery.py#L136-L169) 的 `resolve_active_agent()`，优先查 `agent_registry`，未命中则从 `root_agent` 出发 BFS 遍历 `handoffs` 图（同时解包裸 `Agent` 与 `Handoff.target_agent`，并以 `visited_ids: set[int] = {id(root_agent)}` 防止循环引用图死循环）。
2. **统一观测埋点封装**：
   - **`_emit_guardrail_tripwire(...)`**（[runner.py#L570-L617](../../src/core/runner.py#L570-L617)）：同时向 `JsonlTracer`（事件类型 `"guardrail_tripwire"`，含 `stage`/`guardrail`/`reason`/`latency_ms` 及可选 `mode`/`tool`/`tool_call_id`）与 `event_sink`（`StreamEvent(kind="guardrail_tripwire", reason=f"{stage}:{guardrail_name}:{decision.reason}")`）写入观测数据；
   - **`_emit_run_end(...)`**（[runner.py#L619-L653](../../src/core/runner.py#L619-L653)）：统一发射 `run_end` Trace，并按 `emit_stream_event` 决定是否推送 `StreamEvent(kind="run_end")`（抛异常路径为 `False`，避免重复或干扰异常转发）。
3. **无副作用恢复前置校验与双入口**：
   - **`_validate_resume_request(...) -> _ResumePlan`**（[runner.py#L679-L802](../../src/core/runner.py#L679-L802)）：
     - 先查 `resolved_agent`，缺失立即抛 `UserError`；
     - `status == "paused"` 分支（[L712-L762](../../src/core/runner.py#L712-L762)）：逐项检查 `pending_approvals` 非空、`user_input is None`、`resolutions` 非空、无重复 `execution_key`、全部 key 均在 `pending_by_key` 中、`decision` 合法、`provide_result` 必须提供非 `None` 的 `result_text`、`approve` 工具名必须存在于 `active_agent.tools`；
     - `status == "completed"` 分支（[L764-L783](../../src/core/runner.py#L764-L783)）：禁止传 `resolutions`、要求 `pending_approvals` 为空且 `user_input` 非空非全空白；
     - 内存恢复入口传入 `allow_running=False`，对 `"running"`/`"tripped"`/`"cancelled"`/`"failed"` 全部 Fail-Fast 抛 `UserError` 且**零字段修改原 `snapshot`**。
   - **`resume_from_snapshot(...)`**（[runner.py#L946-L996](../../src/core/runner.py#L946-L996)）与 **`resume_streamed_from_snapshot(...)`**（[runner.py#L998-L1066](../../src/core/runner.py#L998-L1066)）：
     - 两者均先同步执行 `_validate_resume_request(..., allow_running=False)`——因此即便是流式 `resume_streamed_from_snapshot`，非法参数也会在创建后台 `asyncio.Task` 之前同步抛 `UserError`；随后流式入口在 `_driver()` 中复用与 `run_streamed()` 完全一致的 `queue + _STREAM_END_SENTINEL` 异常转发协议。
4. **`_execute_resume(...)`**（[runner.py#L1225-L1726](../../src/core/runner.py#L1225-L1726)）：
   - **`mode == "completed"`（多轮续聊，[L1249-L1266](../../src/core/runner.py#L1249-L1266)）**：追加新 `Message(role="user", content=user_input)`，重置 `status="running"`、`termination_reason=""`、`final_output_parsed=None`（保留历史消息、累计 Token、`turn_count` 单调递增与 `last_compact_turn`），以 `initial_run_input_guardrails=True` 进入 `_execute_loop()`。
   - **`mode == "paused"`（挂起项结清，[L1268-L1726](../../src/core/runner.py#L1268-L1726)）**：
     - 按 `snapshot.pending_approvals` 原序遍历命中本次 `resolutions` 的挂起项：
       - `approve`（[L1307-L1445](../../src/core/runner.py#L1307-L1445)）：直接调用 `_invoke_tool_with_timeout()`（**刻意跳过前置 `tool_guardrails` 避免再次 `pause` 死循环**），再依次执行 `_apply_tool_output_guardrails()` 与 `run_after_tool()`，回写 `role="tool"` 消息并发射 `approval_resolved` + `tool_call`/`tool_error` Trace 与 `tool_call_output` 流事件；
       - `reject`（[L1446-L1503](../../src/core/runner.py#L1446-L1503)）：零工具执行，回填拒绝说明并写 `approval_resolved` Trace；
       - `provide_result`（[L1504-L1558](../../src/core/runner.py#L1504-L1558)）：零工具执行，直接注入 `resolution.result_text` 并写 `approval_resolved` Trace；
     - 从 `snapshot.pending_approvals` 剔除 `resolved_keys`（[L1560-L1562](../../src/core/runner.py#L1560-L1562)）：
       - **部分裁决**（[L1566-L1606](../../src/core/runner.py#L1566-L1606)）：若仍有未结清项，维持 `status="paused"`、发射 `paused` 与 `run_end` 后返回（`finally` 执行 `cleanup_run`，绝不调用模型）；
       - **全部结清**（[L1608-L1613, L1711-L1726](../../src/core/runner.py#L1608-L1613)）：置 `status="running"` 与 `handed_off_to_loop=True`，离开本层 `try/except/finally` 之后，再以 `initial_run_input_guardrails=False` 调 `_execute_loop()`，根治二次异常捕获缺陷。
5. **`_execute_loop(...)` Step 2 集成主脉络**（[runner.py#L2389-L2884](../../src/core/runner.py#L2389-L2884)）：
   - **步骤 7 — 输入护栏分流与 `blocking` 短路**（[L2483-L2530](../../src/core/runner.py#L2483-L2530)）：消耗 `should_run_input_guardrails = False`，按 `gr.mode` 分流 `blocking` 与 `parallel`（非法 `mode` 抛 `UserError`）；`blocking` 顺序短路执行，命中即置 `status="tripped"`、发射 `guardrail_tripwire(stage="input", mode="blocking")`，在模型调用之前直接 `break`（或 `raise GuardrailTripwireTriggered`）；
   - **步骤 8 — Middleware 正序 `before_model`**（[L2531-L2532](../../src/core/runner.py#L2531-L2532)）；
   - **步骤 9 — 模型调用 / `parallel` 护栏竞态**（[L2534-L2584](../../src/core/runner.py#L2534-L2584)）：存在 `parallel_input_guardrails` 时走 `_call_model_with_parallel_guardrails()`，若返回 `tripped_parallel` 立即写 `"tripped"`（绝不写入残缺 `assistant` 消息），若返回 `response is None` 写 `"cancelled"`；
   - **步骤 10–12 — Usage 累加 → 逆序 `after_model` → 追加 `assistant` 消息**（[L2586-L2605](../../src/core/runner.py#L2586-L2605)）；
   - **步骤 15 — 状态转移新增分支**：
     - `_NextStepPaused`（[L2632-L2665](../../src/core/runner.py#L2632-L2665)）：追加 `pending_approvals`，置 `status="paused"`，发射 `paused` Trace 与 StreamEvent；
     - `_NextStepFinalOutput` 中的 `output_guardrails`（[L2723-L2760](../../src/core/runner.py#L2723-L2760)）：严格置于 `output_schema.validate_text()` 通过之后；命中即 `snapshot.messages.pop()` 撤回违规回复、清空 `final_output_parsed = None`、置 `status="tripped"`、发射 `guardrail_tripwire(stage="output")`；
     - `_NextStepHandoff`（[L2773-L2780](../../src/core/runner.py#L2773-L2780)）：重置 `validation_retries = 0` 并同步 `should_run_input_guardrails = config.run_handoff_input_guardrails`；
   - **外层受控异常收口与零泄漏 `finally`**（[L2793-L2875](../../src/core/runner.py#L2793-L2875)）：统一捕获 `TokenBudgetExceeded`、`DoomLoopDetected`、`GuardrailTripwireTriggered`、`asyncio.CancelledError`，并在最外层 `finally` 100% 调用 `await self._middleware_chain.cleanup_run(snapshot.run_id)`。
6. **`_call_model_with_parallel_guardrails(...)`**（[runner.py#L2886-L2966](../../src/core/runner.py#L2886-L2966)）：
   - 构造独立局部 `guardrail_cancel_event = asyncio.Event()`，并发创建 `model_task` 与全部 `gr_tasks_ordered`；
   - 每次 `asyncio.wait(pending, return_when=FIRST_COMPLETED)` 后**优先按声明顺序遍历 `gr_tasks_ordered`**：
     - 护栏抛异常 → `guardrail_cancel_event.set()` 并重新抛出；
     - 护栏命中 `tripwire=True` → `guardrail_cancel_event.set()` 并返回 `(None, (gr, decision))`；
   - 再检查 `model_task in done`：抛异常直接重抛；返回 `None` 说明被外部取消，返回 `(None, None)`；返回有效 `ModelResponse` 时暂存 `model_response`，继续等待剩余 `pending` 护栏完成；
   - **`finally` 强制回收**（[L2956-L2966](../../src/core/runner.py#L2956-L2966)）：若 `model_task` 未完先置 `guardrail_cancel_event.set()` 再 `cancel()`，取消所有未完护栏，逐一 `await` 回收（屏蔽取消与次生异常），彻底杜绝悬空任务与 HTTP 连接泄漏。
7. **`_call_model_turn(...)` 双取消信号竞态**（[runner.py#L2968-L3131](../../src/core/runner.py#L2968-L3131)）：
   - 聚合 `cancel_events = [ev for ev in (cancel_event, internal_cancel_event) if ev is not None]`（[L3078](../../src/core/runner.py#L3078)）；
   - 任一事件已置位立即返回 `None`；否则将 `consume_task` 与全部 `wait_tasks` 并发 `FIRST_COMPLETED` 竞态，任一取消触发即刻 `consume_task.cancel()` 并触发 `_consume()` 内层 `finally` 调用 `stream.aclose()` 关闭底层 HTTP 流。
8. **`_invoke_tool_with_timeout(...)` & `_apply_tool_output_guardrails(...)`**（[runner.py#L3174-L3273](../../src/core/runner.py#L3174-L3273)）：
   - `_invoke_tool_with_timeout` 发射 `tool_call_start`，用 `asyncio.wait_for(spec.handler(call.arguments, ctx), timeout=ctx.config.tool_timeout_sec)` 执行工具；显式 `except asyncio.CancelledError: raise`；捕获 `TimeoutError` 构造 `ToolTimeoutError` 格式化为 `"Tool error ({spec.name}): ..."` 并返回五元组 `(output, elapsed_ms, is_error, timed_out, error_type)`。
   - `_apply_tool_output_guardrails` 顺序调用 `tool_output_guardrails`：命中时发射 `guardrail_tripwire(stage="tool_output")`；若 `raise_on_guardrail` 抛 `GuardrailTripwireTriggered`；若 `isinstance(decision.metadata.get("redacted_output"), str)` 则替换 `current` 并 `continue` 支持多规则串联脱敏；否则替换为阻断说明并 `break` 短路。
9. **`_execute_turn_actions(...)` 混合暂停保护与 `_execute_function_tools(...)` 三阶段调度**（[runner.py#L3275-L3681](../../src/core/runner.py#L3275-L3681)）：
   - `_execute_turn_actions` 在同轮既有 `paused_approvals` 又附带 `handoff_calls` 时（[L3323-L3336](../../src/core/runner.py#L3323-L3336)），对每个 Handoff 调用回填 `"Handoff deferred: another tool call in this turn requires human approval first."` 维护 `tool_call_id` 配对且保持 `active_agent` 不变，返回 `_NextStepPaused`；
   - `_execute_function_tools` 严格按三阶段执行：
     - **阶段 1（[L3448-L3518](../../src/core/runner.py#L3448-L3518)）**：顺序检查外部取消 → `run_before_tool` → `tool_guardrails`（区分 `action=="pause"` 写入 `paused_approvals` vs 硬阻断记录 `blocked` / 抛异常）→ 按 `spec.risk == "read_only"` 分桶至 `read_only_batch` 或 `serial_batch`；
     - **阶段 2（[L3520-L3560](../../src/core/runner.py#L3520-L3560)）**：`asyncio.gather` 真并发执行 `read_only_batch`，再 `for slot in serial_batch: await _exec_slot(slot)` 严格串行执行写/沙箱/破坏性工具；
     - **阶段 3（[L3562-L3679](../../src/core/runner.py#L3562-L3679)）**：按原始 `slots` 顺序 `0..N-1` 跳过 `paused`、直接回填 `blocked`/`skipped`，并对 `executed` 槽位依次过 `_apply_tool_output_guardrails` → 逆序 `run_after_tool` → 回写 `snapshot.messages`、发射 Trace 与 `tool_call_output` 流事件。

---

### 4.6 示例演示与导出入口衔接速览

- **`src/providers/__init__.py`**（[L8-L33](../../src/providers/__init__.py#L8-L33)）与 **`src/core/__init__.py`**（[L16-L48](../../src/core/__init__.py#L16-L48)）：集中重导出所有新增装饰器、护栏、中间件与重试装饰器，用户可直接从顶层包导入。
- **`examples/02_guardrails_and_middleware.py`**（[L1-L345](../../examples/02_guardrails_and_middleware.py#L1-L345)）：
  - 装配 `RetryingModelProvider` + `[TokenBudgetMiddleware(), DoomLoopMiddleware()]` + 四层护栏（`block_prompt_injection`、`RiskTieredToolGuardrail`、`redact_tool_secrets`、`block_secret_in_final_output`）；
  - 完整演示 3 大场景：场景 A（`blocking` 输入拦截，零模型调用）→ 场景 B（首轮 429 重试 + 只读工具输出密钥脱敏 + 高危重启 `paused -> approve -> resume_from_snapshot`）→ 场景 C（`completed` 续聊 + 最终输出护栏熔断 + `active_run_count == 0` 泄漏核验）。

---

## 5. 慢动作单步走查（Step-by-Step Walkthrough）

### 5.1 正常主链路：429 重试 + 读写混合并发/串行工具 + 输出脱敏 + 高危工具 `paused -> approve -> resume`

以类似 `examples/02_guardrails_and_middleware.py` 的生产巡检场景为例：用户发送 `"Inspect billing-api & metrics, then restart billing-api"`，Agent 配置了 `blocking` 输入护栏、`RiskTieredToolGuardrail(pause_on_risk={"destructive"})`、`redact_tool_secrets` 工具输出护栏与 `output_guardrail`，Runner 挂载 `RetryingModelProvider(max_retries=2)` 与 `[TokenBudgetMiddleware(), DoomLoopMiddleware()]`。

| 步骤 | 进入函数与代码位置 | 关键局部变量 / 状态快照变化 | 产出与观测事件 |
| :---: | :--- | :--- | :--- |
| 1 | `Runner.run_streamed()` ([runner.py#L878-L944](../../src/core/runner.py#L878-L944)) | `_init_snapshot` 创建 `snapshot(status="running", turn_count=0, messages=[user])`；启动后台 `_driver()` Task | 返回 `StreamedRunResult` 句柄 |
| 2 | `_execute_loop()` Turn 1 入口 ([runner.py#L2453-L2532](../../src/core/runner.py#L2453-L2532)) | `turn_count=1`，`should_run_input_guardrails` 从 `True -> False`；`blocking` 护栏返回 `tripwire=False`；`TokenBudgetMiddleware.before_model` 检查 `0 < 20000` 放行 | 发射 `run_start`、`turn_start` |
| 3 | `RetryingModelProvider.stream()` Attempt 0 ([retrying.py#L222-L259](../../src/providers/retrying.py#L222-L259)) | `emitted_payload=False`；底层抛 `ProviderHTTPError(429, retry_after="0.01")`；`_is_retryable` 为 `True`；`finally` 关闭底层流；`parse_retry_after("0.01") -> 0.01` | 触发 `on_retry(1, exc, 0.01)`；`await sleep_fn(0.01)` |
| 4 | `RetryingModelProvider.stream()` Attempt 1 ([retrying.py#L228-L239](../../src/providers/retrying.py#L228-L239)) | 底层依次 yield `tool_call_delta(c_r1: read_config)`、`tool_call_delta(c_r2: read_metrics)`、`tool_call_delta(c_w1: write_note)`、`tool_call_delta(c_d1: restart_prod)`、`usage(120, 30)`、`done`；首帧即置 `emitted_payload=True` | `_call_model_turn` 聚合为 `ModelResponse(tool_calls=[c_r1, c_r2, c_w1, c_d1])` |
| 5 | Usage 记账与 `after_model` ([runner.py#L2587-L2605](../../src/core/runner.py#L2587-L2605)) | `total_input_tokens=120, total_output_tokens=30`；逆序执行 `DoomLoop.after_model` → `TokenBudget.after_model(150 <= 20000)` 通过；追加 `assistant(tool_calls)` 至 `snapshot.messages` | 发射 `model_response` Trace |
| 6 | `_execute_function_tools()` 阶段 1 ([runner.py#L3448-L3518](../../src/core/runner.py#L3448-L3518)) | 串行 `0..3` 预处理：`DoomLoop.before_tool` 依次记录 4 个不同签名；`RiskTieredToolGuardrail` 放行 `c_r1`/`c_r2` 入 `read_only_batch`，放行 `c_w1` 入 `serial_batch`，拦截 `c_d1(destructive)` 返回 `action="pause"` → `slot[3].state="paused"`，`paused_approvals=[PendingApproval("run_x:1:c_d1", ...)]` | `restart_prod` 零执行 |
| 7 | `_execute_function_tools()` 阶段 2 ([runner.py#L3556-L3560](../../src/core/runner.py#L3556-L3560)) | `asyncio.gather` 真并发执行 `c_r1` 与 `c_r2`（其中 `c_r1` 返回 `"api_key=sk-demo99"`）；随后串行执行 `c_w1`；三者均受 `tool_timeout_sec` 保护 | `slot[0..2].state = "executed"` |
| 8 | `_execute_function_tools()` 阶段 3 ([runner.py#L3563-L3679](../../src/core/runner.py#L3563-L3679)) | 严格按 `0..3` 回写：`c_r1` 经 `redact_tool_secrets` 将 `sk-demo99` 脱敏为 `[REDACTED]` → 经 `DoomLoop.after_tool` → 写入 `role="tool"`；`c_r2`、`c_w1` 依次写入；`slot[3]` 为 `"paused"` 跳过不写 `role="tool"` | 发射 `guardrail_tripwire(stage="tool_output")`、`tool_call` Trace 与 `tool_call_output` 流事件 |
| 9 | `_NextStepPaused` 收口 ([runner.py#L2632-L2665, L2872-L2884](../../src/core/runner.py#L2632-L2665)) | `snapshot.pending_approvals=[c_d1]`、`snapshot.status="paused"`；外层 `finally` 调用 `cleanup_run(run_id)`，清空 `DoomLoop._states[run_id]`（`active_run_count == 0`） | 发射 `paused` + `run_end`，返回挂起快照 |
| 10 | `resume_from_snapshot()` 校验与结清 ([runner.py#L979-L996, L1307-L1445](../../src/core/runner.py#L1307-L1445)) | 人工传入 `ApprovalResolution("run_x:1:c_d1", decision="approve")`；`_validate_resume_request` 无副作用通过；`_execute_resume` 直接执行 `restart_prod`（跳过前置 `tool_guardrails`）→ 过输出护栏与 `after_tool` → 写入 `role="tool"(c_d1)` → 清空 `pending_approvals` → 置 `status="running"`、`handed_off_to_loop=True` | 发射 `approval_resolved`、`tool_call` Trace |
| 11 | 移交 `_execute_loop()` Turn 2 ([runner.py#L1716-L1726, L2723-L2760](../../src/core/runner.py#L2723-L2760)) | 离开 `_execute_resume` `try` 块后进入主循环（`initial_run_input_guardrails=False`）；Turn 2 推理生成汇总文本 → 通过 `output_guardrails` → `status="completed"` → `finally` 再次 `cleanup_run(run_id)` | 返回终态 `completed` 快照，`active_run_count == 0` |

---

### 5.2 异常链路 A：`parallel` 输入护栏慢流断流与“快模型 + 慢护栏”竞态拦截

#### 路径 A1：慢速流中途被 `parallel` 护栏断流（对照 [test_runner_step2.py#L217-L275](../../tests/test_runner_step2.py#L217-L275)）

1. 调用方传入外部 `external_cancel = asyncio.Event()`（`is_set() == False`），Agent 挂载 `@input_guardrail(mode="parallel")`。
2. `_execute_loop()` 第 7 步将护栏归入 `parallel_input_guardrails`，第 9 步调用 `_call_model_with_parallel_guardrails()`（[runner.py#L2548-L2556](../../src/core/runner.py#L2548-L2556)）。
3. 函数内部创建**局部** `guardrail_cancel_event = asyncio.Event()`，并发启动 `model_task`（传入 `cancel_event=external_cancel, internal_cancel_event=guardrail_cancel_event`）与 `gr_task`。
4. 模型流先产出第 1 个分片 `"part0 "`；此时 `gr_task` 完成并返回 `GuardrailDecision(tripwire=True, reason="unsafe topic")`。
5. `asyncio.wait(..., FIRST_COMPLETED)` 唤醒，`gr_task in done` 优先被检查（[runner.py#L2934-L2944](../../src/core/runner.py#L2934-L2944)）：
   - 执行 `guardrail_cancel_event.set()`（**绝不碰 `external_cancel`**）；
   - 返回 `(None, (gr, decision))`；
   - 进入 `finally`（[runner.py#L2956-L2966](../../src/core/runner.py#L2956-L2966)）：`model_task.cancel()` 并 `await model_task`；`_call_model_turn` 内的 `consume_task` 被取消，触发 `_consume()` 的 `finally` 执行 `await stream.aclose()`（底层 HTTP 流立即关闭，`stream_closed_count == 1`）。
6. 回到 `_execute_loop()`（[runner.py#L2557-L2580](../../src/core/runner.py#L2557-L2580)）：发射 `guardrail_tripwire(stage="input", mode="parallel")`，置 `snapshot.status = "tripped"`，直接 `break` 跳出循环——**跳过第 10–12 步，不记残缺 Token、不向 `snapshot.messages` 写入任何残缺 `assistant` 消息**。
7. 最终不变量：`external_cancel.is_set() is False`、`snapshot.status == "tripped"`、`streamed.final_output == ""`、底层流已关闭。

#### 路径 A2：“快模型 + 慢护栏”竞态拦截（对照 [test_runner_step2.py#L277-L305](../../tests/test_runner_step2.py#L277-L305)）

1. 模型流在 1ms 内完成返回 `ModelResponse("Fast model answer...")`，而异步分类护栏耗时 50ms 才返回 `tripwire=True`。
2. 第一次 `asyncio.wait(pending, FIRST_COMPLETED)` 返回 `done = {model_task}`, `pending = {gr_task}`。
3. [runner.py#L2946-L2954](../../src/core/runner.py#L2946-L2954) 检查 `model_task.result()` 非 `None`，将其**暂存**至局部 `model_response`，由于 `pending` 仍非空，**不返回**，继续下一轮 `while pending`。
4. 50ms 后 `gr_task` 完成并返回 `tripwire=True`，循环命中 [L2942-L2944](../../src/core/runner.py#L2942-L2944) 直接返回 `(None, (gr, decision))`，将暂存的 `model_response` 彻底丢弃。
5. 结果：`snapshot.status == "tripped"` 且违规回答零落盘、零回流。

---

### 5.3 异常链路 B：`DoomLoopMiddleware` 连续超时熔断与 `TokenBudgetMiddleware` 防悬空 `tool_calls` 熔断及零泄漏清理

#### 路径 B1：`DoomLoopMiddleware` 连续超时熔断 + 并发隔离清理（对照 [test_runner_step2.py#L804-L923](../../tests/test_runner_step2.py#L804-L923)）

1. Run A（`run_id="run_iso_A"`）与 Run B（`run_id="run_iso_B"`）共享同一 `DoomLoopMiddleware` 实例，并发执行（`doom_loop_threshold=2, tool_timeout_sec=0.04`）。
2. Run A Turn 1 调用 `timeout_by_id(req_id=1)`：
   - `_invoke_tool_with_timeout` 捕获 `TimeoutError` → 返回 `output="Tool error (timeout_by_id): Tool 'timeout_by_id' timed out after 0.04s."`，`is_error=True, timed_out=True, error_type="ToolTimeoutError"`（[runner.py#L3209-L3216](../../src/core/runner.py#L3209-L3216)）；
   - 阶段 3 调用 `DoomLoopMiddleware.after_tool`：查 `self._states["run_iso_A"]`，匹配前缀 `"Tool error"` → `consecutive_errors = 1`；
   - 同一时刻 Run B 正常调用返回 `"ok:fast1"`，操作的是 `self._states["run_iso_B"]`，彼此完全零串扰。
3. Run A Turn 2 调用 `timeout_by_id(req_id=2)`（不同参数绕过 `before_tool` 重复检测）再次超时：
   - 阶段 3 调用 `DoomLoopMiddleware.after_tool`：`consecutive_errors` 递增至 `2 >= threshold(2)` → 抛出 `DoomLoopDetected`（[hooks.py#L403-L408](../../src/core/hooks.py#L403-L408)）。
4. 异常穿透 `_execute_function_tools` → `_execute_turn_actions` → 被 `_execute_loop` 外层 `except DoomLoopDetected` 捕获（[runner.py#L2819-L2840](../../src/core/runner.py#L2819-L2840)）：
   - 置 `snapshot.status = "failed"`、`termination_reason = "doom_loop_detected:..."`，发射 `doom_loop_detected` Trace；
   - 若 `raise_on_limit=True`，发 `run_end` Trace 并 `raise`；若 `False`，走正常收口发 `run_end` 返回快照。
5. 无论是否抛异常，Run A 与 Run B 均在 `_execute_loop` 最外层 `finally` 执行 `await self._middleware_chain.cleanup_run(snapshot.run_id)`（[runner.py#L2872-L2874](../../src/core/runner.py#L2872-L2874)），调用 `DoomLoopMiddleware.on_run_end` 将各自状态 `pop`，最终 `doom_mw.active_run_count == 0`。

#### 路径 B2：`TokenBudgetMiddleware` 在 `after_model` 超限且响应含 `tool_calls`（防悬空 `tool_calls`，对照 [test_runner_step2.py#L786-L802](../../tests/test_runner_step2.py#L786-L802)）

1. 配置 `max_total_tokens=100`；Turn 1 模型返回 `tool_calls=[ping]` 且 `usage=(90, 30)`。
2. `_execute_loop()` 第 10 步先累加 `total_input_tokens=90, total_output_tokens=30`（总计 120，[runner.py#L2587-L2589](../../src/core/runner.py#L2587-L2589)）。
3. 第 11 步调用 `run_after_model(ctx, response)`（**位于第 12 步追加 `assistant` 消息之前**）：`TokenBudgetMiddleware.after_model` 判定 `120 > 100`，立即抛出 `TokenBudgetExceeded`。
4. 外层 `except TokenBudgetExceeded`（[runner.py#L2793-L2818](../../src/core/runner.py#L2793-L2818)）捕获后置 `status="failed"` 并记录 `token_budget_exceeded` Trace，此时 `snapshot.messages` 中**绝无**悬空的 `assistant(tool_calls)` 消息，历史会话保持完全合规。

---

## 6. 测试覆盖矩阵与验证实录

### 6.1 AC1–AC7 与 101 项 Step 2 单元测试完整映射矩阵

#### A. `tests/test_retrying.py`（12 个测试函数，参数化展开 **22 项**，对应 **AC1**）

| 测试函数名与行号 | 用例数 | 模拟场景 | 验证的核心不变量 |
| :--- | :---: | :--- | :--- |
| [test_parse_retry_after_numeric_http_date_and_invalid_values](../../tests/test_retrying.py#L113-L148) | 1 | `None`/空串、正负小数、`nan`/`inf`/非法串、未来/过去/无时区 HTTP-date | 非法回退 `None`，负数/过期夹紧 `0.0`，无时区按 UTC 精确算差值 |
| [test_retrying_provider_constructor_validation](../../tests/test_retrying.py#L150-L168) | 1 | 构造传入负值、`inf`/`nan`、越界 `jitter_ratio` | Fail-Fast 抛 `ValueError` |
| [test_retrying_retries_all_default_transient_http_status_codes](../../tests/test_retrying.py#L170-L205) | 6 | 参数化覆盖 408/429/500/502/503/504 首轮失败、次轮成功 | `call_count==2`, `closed_streams==2`, `on_retry` 与 `sleep` 精确匹配 |
| [test_retrying_retries_httpx_timeout_and_network_errors_with_backoff_and_jitter](../../tests/test_retrying.py#L207-L244) | 1 | 连续 `ReadTimeout`/`ConnectError`/`ReadError` 后成功，注入固定 `rng` | 指数退避 + 双向 jitter 精确等于 `[0.75, 2.5, 3.0]` |
| [test_retrying_does_not_retry_non_retryable_http_errors](../../tests/test_retrying.py#L246-L270) | 5 | 参数化覆盖 400/401/403/404/422 客户端错误 | 零重试（`call_count==1`, `sleeps==[]`），原样抛 `ProviderHTTPError` |
| [test_retrying_does_not_retry_non_transport_exception_and_respects_exhaustion](../../tests/test_retrying.py#L272-L310) | 1 | `ValueError` 非传输异常 & 连续 3 次 503 耗尽 `max_retries=2` | 非传输异常零重试；耗尽后尝试 `max_retries+1` 次并抛最后一次异常 |
| [test_openai_compat_retry_after_numeric_http_date_and_clamping](../../tests/test_retrying.py#L312-L361) | 1 | `httpx.MockTransport` 返回数字/HTTP-date/超大数字 `Retry-After` | `OpenAICompatibleProvider` 透传响应头，`Retry-After` 优先且受 `max_delay_sec=5.0` 夹紧 |
| [test_provider_http_error_extracts_retry_after_case_insensitively](../../tests/test_retrying.py#L363-L376) | 1 | 两参旧构造、`RETRY-AFTER` 头提取、显式覆盖优先 | 100% 向后兼容，大小写不敏感提取 |
| [test_retrying_never_retries_after_partial_stream_payload](../../tests/test_retrying.py#L378-L426) | 2 | 参数化：吐出 `text_delta` / `tool_call_delta` 后抛 `ReadError` / `ReadTimeout` | **半截流红线**：`call_count==1`, `sleeps==[]`, `closed_streams==1`，消费方无重复文本 |
| [test_retrying_propagates_cancellation_during_stream_and_closes_underlying_stream](../../tests/test_retrying.py#L428-L458) | 1 | 流消费中途外部 `task.cancel()` | `CancelledError` 直接传播，`call_count==1`, `closed_streams==1` |
| [test_retrying_propagates_cancellation_during_backoff_sleep](../../tests/test_retrying.py#L460-L489) | 1 | 429 后退避睡眠期外部 `task.cancel()` | `CancelledError` 立即传播，前序流已关闭且不发起下次尝试 |
| [test_retrying_context_manager_proxies_aclose](../../tests/test_retrying.py#L491-L497) | 1 | `async with RetryingModelProvider(inner)` | 退出上下文时代理关闭底层 Provider |

#### B. `tests/test_guardrails.py`（8 个测试函数，参数化展开 **56 项**，对应 **AC2 / AC3 / AC6**）

| 测试函数名与行号 | 用例数 | 模拟场景 | 验证的核心不变量 |
| :--- | :---: | :--- | :--- |
| [test_four_layer_decorators_sync_and_async_latency_and_validation](../../tests/test_guardrails.py#L72-L166) | 1 | 四层装饰器无参/带参、同步/异步、`latency_ms` 自动回填与保留、非法 `mode` | 同步/异步统一适配，自定义非零耗时不覆盖，非法 `mode` 抛 `UserError` |
| [test_risk_tiered_blocks_dangerous_shell_even_with_always_approve_handler](../../tests/test_guardrails.py#L168-L210) | 13 | 参数化覆盖 7 大类 13 条高危命令 + 恒定 `"approve"` 审批回调 | **硬红线不可绕过**：全部 `action=="block"` 且 `approval_called is False` |
| [test_risk_tiered_shell_blacklist_avoids_false_positives_and_supports_extra_patterns](../../tests/test_guardrails.py#L212-L246) | 1 | `rm -rf /sandbox/work/tmp`、`read_only` 备注字段、命令键名、自定义 `extra_shell_patterns` | 工作区删除与普通备注零误伤，扩展规则准确拦截 |
| [test_risk_tiered_readonly_path_blocks_structured_write_and_traversal](../../tests/test_guardrails.py#L248-L276) | 6 | `/sandbox/uploads`、子文件、`..` 路径穿越、`//` 双斜杠、`\` Windows 分隔符 | 全部经 POSIX 规整硬阻断，即使有恒放行回调也不可绕过 |
| [test_risk_tiered_readonly_path_allows_outside_and_prefix_sibling_paths](../../tests/test_guardrails.py#L278-L299) | 3 | `/sandbox/work/output.txt`、兄弟目录 `/sandbox/uploads_extra`、穿越出只读目录到 `/sandbox/work` | 正常放行，无兄弟前缀误伤 |
| [test_risk_tiered_readonly_path_blocks_shell_write_commands](../../tests/test_guardrails.py#L301-L343) | 23 | 重定向、`tee`/`rm`/`mv`/`cp`/`cp -t`/`touch`/`mkdir`/`rmdir`/`chmod`/`truncate`/`sed -i`/`dd of=`、未闭合引号兜底、及 **6 组 `sudo -u`/`-Eu`/`env -u`/`nice -n`/`timeout -k` 包装前缀** | 全部精确命中 `readonly_path_protection` 硬阻断（含 QA 缺陷 #2 回归） |
| [test_risk_tiered_readonly_path_allows_shell_read_commands](../../tests/test_guardrails.py#L345-L370) | 8 | `cat`/`ls`/`head`/`grep`/只读 `sed`/只读源 `cp`/带 `sudo -Eu` 与 `timeout -k` 的 `cat` | 只读命令全部放行（零误拦） |
| [test_risk_tiered_blocked_risks_and_approval_handler_states](../../tests/test_guardrails.py#L372-L437) | 1 | `blocked_risks`、无 handler 默认 `pause`、同步/异步 handler 三态与 `bool`、非法返回值 | 优先级正确、全形态裁决一致、非法值抛 `UserError` |

#### C. `tests/test_hooks.py`（6 个测试函数，共 **6 项**，对应 **AC5**）

| 测试函数名与行号 | 用例数 | 模拟场景 | 验证的核心不变量 |
| :--- | :---: | :--- | :--- |
| [test_middleware_chain_onion_order_and_value_chaining](../../tests/test_hooks.py#L82-L150) | 1 | 3 层 `[M1, M2, M3]` 完整调用链与值改写 | `before_*` 严格 `M1->M2->M3`，`after_*` 与 `cleanup_run` 严格 `M3->M2->M1` |
| [test_middleware_chain_cleanup_isolation_async_and_cancellation](../../tests/test_hooks.py#L152-L220) | 1 | 混装无 `on_run_end` 第三方/异步/抛错/同步/抛 `CancelledError` 中间件 | 单点清理异常不阻断其余回收，`CancelledError` 绝不吞掉 |
| [test_token_budget_middleware_boundaries_including_exact_limit_final_turn](../../tests/test_hooks.py#L222-L253) | 1 | `None`、`<=0`、`< limit`、`== limit`、`> limit` 5 种边界 | 恰好用满预算 `after_model` 放行，下轮 `before_model` 拦截 |
| [test_doom_loop_middleware_repeated_calls_and_canonical_key_order](../../tests/test_hooks.py#L255-L293) | 1 | 键序不同的等价 JSON、参数变更重置、损坏 JSON 回退、清理幂等 | 规范化归并准确，达到阈值抛 `DoomLoopDetected`，清理后 `active_run_count==0` |
| [test_doom_loop_middleware_consecutive_errors_and_disable_threshold](../../tests/test_hooks.py#L295-L320) | 1 | 连续错误前缀、穿插成功重置、自定义前缀、`threshold=0` 禁用 | 连续错误触发熔断，成功归零，`threshold<=0` 不建状态 |
| [test_doom_loop_middleware_concurrent_run_id_isolation_and_cleanup](../../tests/test_hooks.py#L322-L367) | 1 | 双协程借助 `asyncio.Event` 栅栏确定性交错操作同一实例 | Run A 熔断不串扰 Run B，双退出后 `active_run_count==0` |

#### D. `tests/test_runner_step2.py`（17 个测试函数，共 **17 项**，对应 **AC2–AC6**）

| 测试函数名与行号 | 对应 AC | 模拟场景与核心不变量 |
| :--- | :---: | :--- |
| [test_ac2_blocking_input_guardrail_zero_model_calls_and_raise_mode](../../tests/test_runner_step2.py#L158-L215) | AC2 | `blocking` 短路：零模型调用、不执行后续护栏、发射事件、`raise_on_guardrail=True` 在 `run()`/`run_streamed()` 均抛异常 |
| [test_ac2_parallel_input_guardrail_cancels_slow_stream_without_touching_external_cancel_event](../../tests/test_runner_step2.py#L217-L275) | AC2 | `parallel` 慢流断流：`external_cancel.is_set() is False`、`stream_closed_count==1`、`status=="tripped"`、无残缺 `assistant` 消息 |
| [test_ac2_parallel_slow_guardrail_race_still_trips_after_fast_model_completes](../../tests/test_runner_step2.py#L277-L305) | AC2 | “模型先完、护栏后命”竞态：仍置 `"tripped"` 且丢弃响应不入历史 |
| [test_ac2_parallel_external_cancel_sets_cancelled_not_tripped](../../tests/test_runner_step2.py#L307-L346) | AC2 | 并行护栏存在时外部取消：置 `"cancelled"`（非 `"tripped"`）并取消回收护栏任务 |
| [test_ac2_handoff_input_guardrails_toggle_true_and_false](../../tests/test_runner_step2.py#L348-L391) | AC2 | `run_handoff_input_guardrails` 开关精确控制 Handoff 后是否执行目标 Agent 输入护栏 |
| [test_ac3_read_only_true_concurrency_vs_non_readonly_strict_serial_and_original_order](../../tests/test_runner_step2.py#L398-L487) | AC3 | 栅栏实测 3 个 `read_only` 真并发度 `==3`、非只读并发度 `==1` 严格串行、混合批按 `c0..c4` 原序回写 |
| [test_ac3_tool_timeout_controlled_error_trace_and_cancel_propagation](../../tests/test_runner_step2.py#L489-L538) | AC3 | 单工具超时回填受控错误并记 `timed_out=True, error_type="ToolTimeoutError"`；外部 `Task.cancel()` 直接传播 `CancelledError` |
| [test_ac3_tool_input_and_output_guardrails_redaction_blocking_and_raise_mode](../../tests/test_runner_step2.py#L540-L661) | AC3 | 同轮验证工具输入硬阻断、双规则脱敏串联、工具输出硬阻断、`after_tool` 仅见脱敏文本与 `raise_on_guardrail=True` |
| [test_ac4_output_guardrail_runs_after_output_type_validation_and_clears_parsed_output](../../tests/test_runner_step2.py#L675-L746) | AC4 | 第 1 轮无效 JSON 自愈重试不触发 `output_guardrail`；第 2 轮校验通过后命中护栏，撤回消息且 `final_output_parsed is None` |
| [test_ac5_runner_token_budget_exact_final_turn_and_dangling_tool_call_prevention](../../tests/test_runner_step2.py#L753-L802) | AC5 | 刚好用满预算末轮完成、下轮 `before_model` 零调用拦截、`after_model` 超限不遗留悬空 `tool_calls` |
| [test_ac5_runner_doom_loop_timeout_errors_concurrent_isolation_and_zero_leak_all_exits](../../tests/test_runner_step2.py#L804-L923) | AC5 | 连续超时触发 `DoomLoopDetected`、并发双 Run 隔离，以及 `completed`/`failed`/`paused`/`cancelled`/未捕获异常退出后 `active_run_count==0` |
| [test_ac6_mixed_turn_pause_defers_handoff_preserves_readonly_and_is_json_serializable](../../tests/test_runner_step2.py#L930-L994) | AC6 | 混合轮挂起：保留只读输出、推迟同轮 Handoff、`raise_on_guardrail=True` 仍干净暂停、`json.dumps(asdict(snap))` 成功 |
| [test_ac6_resume_resolves_active_agent_in_cyclic_handoff_graph_and_all_three_decisions](../../tests/test_runner_step2.py#L996-L1113) | AC6 | 循环 Handoff 图 `Root->A->B->A` 传入 Root 反查 `AgentB` 防死循环；完整验证 `approve`（含脱敏与 `after_tool`）/`reject`/`provide_result` |
| [test_ac6_partial_resolution_step_by_step_streamed](../../tests/test_runner_step2.py#L1115-L1184) | AC6 | 2 个挂起项分步流式结清：首步维持 `paused`（零新模型调用、零泄漏），次步全部结清后流式完成 |
| [test_ac6_resume_fail_fast_validation_does_not_mutate_snapshot](../../tests/test_runner_step2.py#L1186-L1319) | AC6 | 9 类非法恢复入参在同步与流式入口均 Fail-Fast 抛 `UserError` 且原 `snapshot` 字节级零修改 |
| [test_ac6_completed_snapshot_thread_continuation_and_input_guardrails](../../tests/test_runner_step2.py#L1321-L1381) | AC6 | `completed` 多轮续聊：跨 Handoff 反查、保留账本、`turn_count` 递增、清空旧 `final_output_parsed`、重跑输入护栏 |
| [test_ac6_resume_loop_exception_emits_single_trace_not_duplicated](../../tests/test_runner_step2.py#L1383-L1443) | AC6 | **QA 缺陷 #1 回归**：恢复进入主循环抛 `TokenBudgetExceeded` 仅记录 1 次错误 Trace 与 1 次 `run_end`（`turn_index==2`） |

### 6.2 工程门禁与示例脚本实测实录（AC7）

在仓库虚拟环境 `D:\Open-agent\Open-agent\.venv` 中实测全部门禁均一次性通过：

| 检查项 | 执行命令 | 实测结果 |
| :--- | :--- | :--- |
| Step 2 专属单测 | `pytest tests/test_retrying.py tests/test_guardrails.py tests/test_hooks.py tests/test_runner_step2.py -q` | **101 passed in 0.90s**（22 + 56 + 6 + 17 = 101） |
| 全仓回归测试 | `pytest -q` | **265 passed, 1 skipped in 12.75s**（零回归） |
| 静态类型检查 | `mypy src`（`strict = true`） | **Success: no issues found in 36 source files** |
| 代码规范检查 | `ruff check src tests examples` | **All checks passed!** |
| 离线端到端示例 | `python examples/02_guardrails_and_middleware.py --offline` | 3 场景全通：`Scenario A status=tripped (messages=1)`；`Scenario B retry #1 after 0.010s -> secret redacted -> paused -> approve resume completed`；`Scenario C continuation completed -> output guardrail tripped`；Trace 统计 `total_events=26, guardrail_tripwire=3, paused=1, approval_resolved=1, prompt_cache_hit_rate=0.6081`，`doom_loop.active_run_count=0` |

---

## 7. 人工 Review 检查清单与断点建议

以下 8 条高价值核查问题可直接用于人工 Code Review 与 IDE 断点单步验证，帮助快速确认并发边界、安全防线与状态机不变量：

1. **半截流红线与连接池归还顺序核查**：
   - **断点建议**：[retrying.py#L235-L259](../../src/providers/retrying.py#L235-L259)
   - **核查要点**：确认（a）`emitted_payload = True` 仅由 `text_delta` / `tool_call_delta` 触发，而在异常发生在 `finally` 之后才调用 `sleep_fn`，确保退避等待期间失效 HTTP 流已经关闭释放连接；（b）若上游先发一个空的 `usage` 帧再断网，业务上是否允许重试（当前策略仅对文本与工具调用增量锁死，语义合理）。
2. **`parallel` 输入护栏取消隔离与慢护栏竞态核查**：
   - **断点建议**：[runner.py#L2911-L2966](../../src/core/runner.py#L2911-L2966) 与 [runner.py#L3078-L3108](../../src/core/runner.py#L3078-L3108)
   - **核查要点**：确认全函数中对外部 `cancel_event` 只有只读监听（`is_set()` / `wait()`），绝无 `cancel_event.set()`；并单步追踪 `model_task` 先完成但仍有慢护栏处于 `pending` 时循环是否继续等待，以及 `finally` 中 `guardrail_cancel_event.set()` + `cancel()` + `await` 是否完全清理子任务。
3. **只读目录写保护的复杂 Shell 绕过边界核查**：
   - **断点建议**：[guardrails.py#L626-L740](../../src/core/guardrails.py#L626-L740) 与 [guardrails.py#L756-L807](../../src/core/guardrails.py#L756-L807)
   - **核查要点**：尝试构造复合命令（如 `FOO=1 sudo -Eu root timeout -k 1 5s sed -i 's/a/b/' /sandbox/uploads/x`、`cat /sandbox/uploads/a.csv > /sandbox/work/out.csv`、`echo x | python -c "open('/sandbox/uploads/a','w').write('x')"`）。注意：Shell 词法解析器对标准 UNIX 写命令与重定向覆盖完备，而对脚本解释器（`python -c` / `bash -c`）内的动态文件写操作需依赖 Step 4 容器只读挂载（`:ro`）构成第二道内核级物理防线（纵深防御职责分工清晰）。
4. **硬安全红线 vs 审批回调的短路优先级核查**：
   - **断点建议**：[guardrails.py#L881-L978](../../src/core/guardrails.py#L881-L978)
   - **核查要点**：核对当工具同时满足 `risk="destructive"`、携带 `rm -rf /` 或写入 `/sandbox/uploads` 且配置了恒定返回 `True` 的 `approval_handler` 时，代码是否在第 1、2 步即直接 `return`，完全不触达第 4 步 `_approval_handler`。
5. **三阶段工具调度中“并发写竞态”与“原序回写”核查**：
   - **断点建议**：[runner.py#L3514-L3649](../../src/core/runner.py#L3514-L3649)
   - **核查要点**：核对混合批次 `[write_local, read_only, exec_sandbox, read_only]` 执行时：（a）阶段 1 串行预处理保证 `DoomLoopMiddleware.before_tool` 计数不受调度抖动影响；（b）阶段 2 先并发跑完 `read_only_batch` 再严格串行跑 `serial_batch`；（c）阶段 3 遍历原始 `slots` 列表，确保 `role="tool"` 顺序与模型 `tool_calls` 顺序严格一致，且 `blocked` 槽位不会误进入 `tool_output_guardrails` 与 `after_tool`。
6. **`output_guardrails` 撤回违规消息与 `output_type` 顺序核查**：
   - **断点建议**：[runner.py#L2667-L2760](../../src/core/runner.py#L2667-L2760)
   - **核查要点**：确认（a）`output_schema.validate_text()` 失败触发自愈重试走 `continue` 分支，不会提前执行 `output_guardrails`；（b）`output_guardrails` 命中时，第 2728–2730 行是否准确 `pop()` 掉本轮刚追加的违规 `assistant` 消息并置 `final_output_parsed = None`；（c）结合 `_extract_final_output()`（[runner.py#L215-L216](../../src/core/runner.py#L215-L216)）验证 `StreamedRunResult.final_output` 在 `"tripped"` 下永不泄露上一轮旧回答。
7. **`paused -> resume` 交接边界防二次异常捕获与防重复 `pause` 核查**：
   - **断点建议**：[runner.py#L1366-L1390](../../src/core/runner.py#L1366-L1390) 与 [runner.py#L1608-L1726](../../src/core/runner.py#L1608-L1726)
   - **核查要点**：确认（a）`approve` 分支刻意跳过 `tool_guardrails` 防止再次触发 `pause` 死循环，但仍完整套用超时保护、`tool_output_guardrails` 与 `after_tool`；（b）`handed_off_to_loop = True` 退出 `try/except/finally` 后再调 `_execute_loop()`，确保主循环异常只记录单次 Trace 与单次 `run_end`，且部分裁决分支（`handed_off_to_loop == False`）退出时必调 `cleanup_run`。
8. **全退出路径中间件零泄漏与 `TokenBudgetMiddleware` 防悬空 `tool_calls` 核查**：
   - **断点建议**：[runner.py#L2586-L2605](../../src/core/runner.py#L2586-L2605)、[runner.py#L2872-L2875](../../src/core/runner.py#L2872-L2875) 与 [hooks.py#L187-L208](../../src/core/hooks.py#L187-L208)
   - **核查要点**：确认 `after_model` 严格位于 `snapshot.messages.append(assistant)` 之前；并确认无论运行以 `completed`、`paused`、`tripped`、`cancelled`、`failed`、未捕获异常还是 `Task.cancel()` 结束，`cleanup_run` 都会逆序清理 `DoomLoopMiddleware._states[run_id]`，同时不吞掉 `CancelledError`。
