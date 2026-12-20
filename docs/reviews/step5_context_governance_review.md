# Open-Agent Step 5 深度代码 Review 文档：Cache-Aware 上下文治理（Offload 落盘切片 + 高水位带冷却压缩 + 抗压缩工作状态锚点）

> **适用范围**：Step 5 上下文治理层——安全落盘与受控切片检索（[src/governance/offload.py](../../src/governance/offload.py#L1-L873)）、Cache-Aware 高水位带冷却压缩与抗压缩任务锚点（[src/governance/compaction.py](../../src/governance/compaction.py#L1-L754)）、统一公开导出入口（[src/governance/\_\_init\_\_.py](../../src/governance/__init__.py#L1-L90)）、离线/在线双模演示脚本（[examples/05_context_governance.py](../../examples/05_context_governance.py#L1-L574)）及全量离线单元测试套件（[tests/test_governance.py](../../tests/test_governance.py#L1-L1838)）。  
> **依据契约**：[ADR-001-contract-extensions.md](../../docs/adr/ADR-001-contract-extensions.md) · [step5_spec.md](../../docs/specs/step5_spec.md#L1-L558) · [protocols.py](../../src/core/protocols.py#L111-L141) · [types.py](../../src/core/types.py#L131-L270)  
> **Step 5 验收实测基线**：`pytest tests/test_governance.py -v` **19 PASSED in 0.61s** · 全量 `pytest -q` **242 passed, 1 skipped in 11.51s** · `mypy src`（strict）**Success: no issues found in 36 source files** · `ruff check src tests examples` **All checks passed!** · `python examples/05_context_governance.py --offline` 退出码 `0`（场景 A 节省 `3133` Tokens 且无递归卸载；场景 B 第 5 轮压缩节省 `615` Tokens、第 6 轮水位 `132.1%` 被滞回冷却拦截、6 轮 System Prefix SHA-256 恒为 `fb628591c83a9aef`） · **Step 5 实施严格恪守架构红线：不侵入修改核心 `Runner` 契约与 `pyproject.toml`，完全基于 ADR-001 冻结接口实现**。

---

## 目录

1. [阶段目标与架构全景](#1-阶段目标与架构全景)
   - [1.1 阶段定位与上下游数据/控制流关系](#11-阶段定位与上下游数据控制流关系)
   - [1.2 上下文治理全景架构与推荐洋葱装配图](#12-上下文治理全景架构与推荐洋葱装配图)
   - [1.3 端到端全生命周期时序图](#13-端到端全生命周期时序图)
2. [核心设计决策与工程权衡（Why）](#2-核心设计决策与工程权衡why)
   - [2.1 为何按 Token 阈值卸载且强制跳过 `read_offload_slice` 防递归卸载](#21-为何按-token-阈值卸载且强制跳过-read_offload_slice-防递归卸载)
   - [2.2 为何 `read_offload_slice` 强制取 `ctx.snapshot.run_id` 阻断跨 Run 越权](#22-为何-read_offload_slice-强制取-ctxsnapshotrun_id-阻断跨-run-越权)
   - [2.3 为何全量水位必须计入动态 `system_prompt` + 工具/Handoff Schema + 降级 `output_type` 指令](#23-为何全量水位必须计入动态-system_prompt--工具handoff-schema--降级-output_type-指令)
   - [2.4 为何引入 `compact_cooldown_turns` 滞回冷却与不可变 System Prefix 保护 Prompt Cache](#24-为何引入-compact_cooldown_turns-滞回冷却与不可变-system-prefix-保护-prompt-cache)
   - [2.5 为何 `assistant(tool_calls)` 与配对 `tool` 必须原子成组及边界防御](#25-为何-assistanttool_calls-与配对-tool-必须原子成组及边界防御)
   - [2.6 为何 `working_state` 锚点可抗长程目标漂移及可插拔 `Summarizer` 隔离权衡](#26-为何-working_state-锚点可抗长程目标漂移及可插拔-summarizer-隔离权衡)
3. [文件变更地图与推荐阅读顺序](#3-文件变更地图与推荐阅读顺序)
   - [3.1 文件变更地图与核心符号精确行号索引](#31-文件变更地图与核心符号精确行号索引)
   - [3.2 推荐代码阅读路线](#32-推荐代码阅读路线)
4. [逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解](#4-逐文件--逐类--逐核心变量--逐核心函数深度拆解)
   - [4.1 `src/governance/offload.py` — 大工具输出安全落盘与受控切片检索](#41-srcgovernanceoffloadpy--大工具输出安全落盘与受控切片检索)
   - [4.2 `src/governance/compaction.py` — Cache-Aware 高水位冷却压缩与任务状态锚点](#42-srcgovernancecompactionpy--cache-aware-高水位冷却压缩与任务状态锚点)
   - [4.3 `src/governance/__init__.py` — 治理模块统一公开导出入口](#43-srcgovernance__init__py--治理模块统一公开导出入口)
   - [4.4 `examples/05_context_governance.py` — 离线/在线双模上下文治理端到端示例](#44-examples05_context_governancepy--离线在线双模上下文治理端到端示例)
5. [慢动作单步走查（Step-by-Step Walkthrough）](#5-慢动作单步走查step-by-step-walkthrough)
   - [5.1 主链路：120 行日志自动 Offload 落盘 → `read_offload_slice` 关键词过滤与翻页定位](#51-主链路120-行日志自动-offload-落盘--read_offload_slice-关键词过滤与翻页定位)
   - [5.2 边界链路一：全量高水位触发压缩 + 冷却期跳过 + Prefix 哈希恒定 + `working_state` 跨多轮无损保留](#52-边界链路一全量高水位触发压缩--冷却期跳过--prefix-哈希恒定--working_state-跨多轮无损保留)
   - [5.3 异常链路二：磁盘 `OSError` 内存截断兜底 + 自定义 `Summarizer` 异常降级 + `CancelledError` 零脏写](#53-异常链路二磁盘-oserror-内存截断兜底--自定义-summarizer-异常降级--cancellederror-零脏写)
6. [测试覆盖矩阵与验证实录](#6-测试覆盖矩阵与验证实录)
   - [6.1 AC1–AC6 至 `tests/test_governance.py` 全部 19 项单测映射矩阵](#61-ac1ac6-至-teststest_governancepy-全部-19-项单测映射矩阵)
   - [6.2 质量门禁与端到端实测验证实录](#62-质量门禁与端到端实测验证实录)
7. [人工 Review 检查清单与断点建议](#7-人工-review-检查清单与断点建议)

---

## 1. 阶段目标与架构全景

### 1.1 阶段定位与上下游数据/控制流关系

在长程多轮 Agent 执行过程中，上下文膨胀主要由两类来源引发：**单次大工具输出瞬时打爆上下文**（如一次日志拉取、代码搜索、MCP 查询或沙箱命令返回数万 Token），以及**多轮交互累积触及模型上下文窗口上限**。若简单粗暴地按字符硬截断或每轮滑动丢弃旧消息，将同时触发四大生产事故：① 丢失关键诊断行却无法回查；② 破坏 `assistant(tool_calls)` 与 `role="tool"` 的配对协议导致 LLM API 返回 `400 Bad Request`；③ 每轮改动消息前缀导致上游 Prompt KV Cache 命中率暴跌、首字延迟与推理成本成倍放大；④ 多次折叠后丢失核心任务目标与硬性约束（长程目标漂移）。

Step 5 在**完全复用 ADR-001 冻结契约、零新增第三方依赖**的前提下，落地了双支柱上下文治理体系：

- **向上承接前序步骤（Step 1–Step 4）的冻结接口**：
  - **Step 1（核心契约与 Token 统计）**：[FileOffloadStore](../../src/governance/offload.py#L186-L617) 100% 静态满足 [OffloadStore](../../src/core/protocols.py#L112-L125) Protocol，产出 [OffloadRef](../../src/core/types.py#L131-L141) 与 [SliceResult](../../src/core/types.py#L144-L154)；[OffloadMiddleware](../../src/governance/offload.py#L645-L778) 与 [CompactionMiddleware](../../src/governance/compaction.py#L513-L754) 继承 [BaseMiddleware](../../src/core/hooks.py#L32-L96)，无缝插入 [MiddlewareChain](../../src/core/hooks.py#L98-L209) 的洋葱模型调度；阈值与冷却配置直接读取 [RunConfig](../../src/core/types.py#L185-L204) 已冻结字段（`offload_token_threshold`、`max_context_tokens`、`compact_high_watermark_ratio`、`compact_cooldown_turns`、`use_native_response_format`）；冷却轮次与工作状态锚点直接持久化在 [RunSnapshot](../../src/core/types.py#L206-L229) 的 `last_compact_turn` 与 `working_state`，并由 `Runner` 在每轮退出路径同步 [TurnContext.last_compact_turn](../../src/core/types.py#L261-L269)（见 [runner.py#L2461](../../src/core/runner.py#L2461) 与 [runner.py#L2783](../../src/core/runner.py#L2783)）。
  - **Step 2（护栏与韧性中间件协同）**：在推荐洋葱装配顺序下，`Runner` 固定先执行 [\_apply\_tool\_output\_guardrails](../../src/core/runner.py#L3228-L3275) 脱敏敏感密钥，再逆序执行 `after_tool`（先经 [DoomLoopMiddleware](../../src/core/hooks.py#L256-L411) 观察原始 `"Tool error"` 前缀，再经 [OffloadMiddleware](../../src/governance/offload.py#L645-L778) 落盘）；`before_model` 正序执行（先经 [TokenBudgetMiddleware](../../src/core/hooks.py#L211-L254) 硬预算熔断，再经 [CompactionMiddleware](../../src/governance/compaction.py#L513-L754) 执行全量水位评估与 Cache-Aware 压缩）。
  - **Step 3 / Step 4（MCP 与 Docker 沙箱大输出下游承接）**：Step 3 MCP 工具与 Step 4 `sandbox_exec` / `sandbox_read_file` 先在传输与沙箱边界做字节级防 OOM 限流，返回给 `Runner` 后的超 Token 大文本随即由 Step 5 `OffloadMiddleware` 卸载落盘，模型再借 `read_offload_slice` 按需精读，形成“边界防 OOM → Token 级卸载 → 精确按行/关键词回查”的三级漏斗。
- **向下赋能后续步骤（Step 6 SQLite WAL 持久化与崩溃恢复）**：
  - `OffloadMiddleware` 生成的固定格式 `ref_id: <off_...>` 可被 Step 6 恢复逻辑提取并回填至 `ToolExecutionRecord.offload_ref_id`；
  - `read_offload_slice` 标注 `risk="read_only"` 与 `idempotency="idempotent"`，在 `Runner` 中享受同轮并发且在 WAL 崩溃恢复中支持安全幂等重放；
  - `CompactionMiddleware` 零实例级 per-run 状态，所有冷却与锚点状态全部收敛至纯 JSON 可序列化的 `RunSnapshot.last_compact_turn` 与 `RunSnapshot.working_state`，保证 `resume_from_snapshot` 与进程重启后冷却保护与任务锚点 100% 延续。

> **术语说明**：架构设计中常将上下文压缩组件称作“Cache-Aware Compactor（缓存友好压缩器）”。在 Step 5 源码实现中，该职责完整承载于 [CompactionMiddleware](../../src/governance/compaction.py#L513-L754) 与其纯函数协作管线（`estimate_turn_context_tokens`、`group_messages_atomically`、`format_working_state_anchor`、`deterministic_rule_summarizer`、`build_anchored_summary_message`），源码中并不存在独立的 `CacheAwareCompactor` 类。

### 1.2 上下文治理全景架构与推荐洋葱装配图

```mermaid
flowchart TD
    Caller["调用方 / AgentRunner"] --> Runner["Runner.run() / resume_from_snapshot() (src/core/runner.py)"]

    subgraph BeforeModel["before_model 阶段: MiddlewareChain 正序入 (M1 -> M2 -> M3 -> M4)"]
        direction LR
        M1_BM["M1: TokenBudgetMiddleware.before_model (硬预算超限立即熔断)"]
        M2_BM["M2: OffloadMiddleware (默认透传)"]
        M3_BM["M3: DoomLoopMiddleware (默认透传)"]
        M4_BM["M4: CompactionMiddleware.before_model (Cache-Aware Compactor 核心)"]
        M1_BM --> M2_BM --> M3_BM --> M4_BM
    end

    Runner --> M1_BM

    subgraph CompactionCore["CompactionMiddleware 9 步压缩管线 (src/governance/compaction.py)"]
        C_Check["Step 1-3: cancel_event / 配置边界 / 滞回冷却 (turn - last_compact >= cooldown)"]
        C_Est["Step 4: estimate_turn_context_tokens (动态 system + output_type 降级 + tools/handoffs Schema + messages)"]
        C_Group["Step 5: 剥离前导 system + group_messages_atomically (tool_call_id 原子成组 + 孤儿清理 + 防无效重折叠)"]
        C_Sum["Step 6: Summarizer 回调 (深拷贝只读 working_state 视图 + 失败自动降级 deterministic_rule_summarizer)"]
        C_Anchor["Step 7-8: build_anchored_summary_message (role='user' + Working State Anchor) -> 原子替换 snapshot.messages + 双向同步 last_compact_turn + Trace"]
        C_Check --> C_Est --> C_Group --> C_Sum --> C_Anchor
    end

    M4_BM --> C_Check
    C_Anchor --> ModelCall["Runner._call_model_turn(): 拼装不变的首条 role='system' 前缀 -> ModelProvider.stream()"]

    ModelCall -- "发起工具调用" --> ToolExec["分级调度执行工具 (含只读并发工具 read_offload_slice)"]
    ToolExec --> OutputGuard["Runner._apply_tool_output_guardrails(): 先脱敏敏感密钥 (磁盘零明文)"]

    subgraph AfterTool["after_tool 阶段: MiddlewareChain 逆序出 (M4 -> M3 -> M2 -> M1)"]
        direction LR
        M4_AT["M4: CompactionMiddleware (默认透传)"]
        M3_AT["M3: DoomLoopMiddleware.after_tool (先观测原始 'Tool error' 前缀触发熔断)"]
        M2_AT["M2: OffloadMiddleware.after_tool (跳过 read_offload_slice -> Token 超阈值落盘)"]
        M1_AT["M1: TokenBudgetMiddleware (默认透传)"]
        M4_AT --> M3_AT --> M2_AT --> M1_AT
    end

    OutputGuard --> M4_AT

    subgraph OffloadCore["Offload 落盘与受控切片子系统 (src/governance/offload.py)"]
        O_Put["FileOffloadStore.put(): asyncio.to_thread + validate_offload_id + 四级反 symlink/junction + .tmp 原子 os.replace"]
        O_Disk[("本地隔离存储: base_dir / run_id / offloads / ref_id.txt")]
        O_Summary["format_offload_summary(): 紧凑指针摘要 (ref_id + 头尾预览 + read_offload_slice 指引)"]
        O_Tool["create_offload_tools(store) -> read_offload_slice (Schema 零暴露 run_id, 强制取 ctx.snapshot.run_id)"]
        O_Read["FileOffloadStore.read_slice(): asyncio.to_thread 流式逐行扫描 (1-based 行号 + keyword 过滤 + max_slice_chars)"]
        O_Put --> O_Disk
        O_Put --> O_Summary
        O_Tool --> O_Read
        O_Read --> O_Disk
    end

    M2_AT -- "raw_tokens > offload_token_threshold" --> O_Put
    M2_AT -. "OSError 兜底: 内存有界头尾截断 + context_offload_failed" .-> M1_AT
    O_Summary --> M1_AT
    ToolExec -. "模型按 ref_id 回查" .-> O_Tool
    M1_AT --> NextTurn["回写 role='tool' 消息 -> 进入下一轮 before_model"]
```

### 1.3 端到端全生命周期时序图

```mermaid
sequenceDiagram
    autonumber
    participant Run as "Runner (src/core/runner.py)"
    participant TB as "TokenBudgetMiddleware"
    participant CM as "CompactionMiddleware"
    participant LLM as "ModelProvider.stream()"
    participant Tool as "业务工具 / read_offload_slice"
    participant GR as "ToolOutputGuardrail"
    participant DL as "DoomLoopMiddleware"
    participant OM as "OffloadMiddleware"
    participant FS as "FileOffloadStore (to_thread)"

    Note over Run,FS: === 轮次 N: 工具产出大日志 -> 脱敏 -> 逆序 after_tool -> 自动 Offload ===
    Run->>TB: before_model(ctx) [正序 #1]
    TB-->>Run: 预算充足, 放行 ctx
    Run->>CM: before_model(ctx) [正序 #4]
    CM->>CM: estimate_turn_context_tokens() (含动态 system + tools/handoffs + output_type + messages)
    CM-->>Run: 未达高水位 (或冷却期内), 原样返回 ctx
    Run->>LLM: stream([system(稳定前缀), ...snapshot.messages], tools)
    LLM-->>Run: 返回 tool_call: fetch_service_logs("checkout-api")
    Run->>Tool: 执行 fetch_service_logs() -> 120 行原始日志 (3509 Tokens)
    Tool-->>Run: raw_output
    Run->>GR: _apply_tool_output_guardrails(raw_output)
    GR-->>Run: redacted_output (敏感密钥已脱敏)
    Run->>DL: after_tool(ctx, call, redacted_output) [逆序 #2]
    DL-->>Run: 非 Tool error 前缀, 计数清零并透传
    Run->>OM: after_tool(ctx, call, redacted_output) [逆序 #3]
    OM->>OM: call.name != "read_offload_slice" 且 raw_tokens (3509) > threshold (120)
    OM->>FS: await store.put(ctx.snapshot.run_id, call.id, redacted_output)
    FS->>FS: validate_offload_id + 四级反 symlink + .tmp 写盘 + os.replace
    FS-->>OM: OffloadRef(ref_id, line_count=120, token_count=3509, preview)
    OM->>OM: format_offload_summary() + emit("context_offload", saved_tokens=3133)
    OM-->>Run: 紧凑指针摘要 (376 Tokens) 写入 role="tool"

    Note over Run,FS: === 轮次 N+1: 模型按 ref_id 检索切片 -> 跨 Run 隔离 + 防递归卸载 ===
    Run->>LLM: stream([system(同 SHA-256 前缀), ..., role="tool"(摘要)])
    LLM-->>Run: 返回 tool_call: read_offload_slice(ref_id="off_...", offset=1, limit=2, keyword="ERROR")
    Run->>Tool: read_offload_slice(ctx, ref_id, offset=1, limit=2, keyword="ERROR")
    Tool->>FS: await store.read_slice(ctx.snapshot.run_id, ref_id, ...)
    FS-->>Tool: SliceResult(L18/L45, end_line=45, total_lines=120, matched_lines=4, truncated=True)
    Tool-->>Run: 格式化带行号正文 + 下一页建议 offset=46
    Run->>OM: after_tool(ctx, call="read_offload_slice", slice_text)
    OM-->>Run: 命中 _skip_tool_names 立即原样透传 (零递归落盘)

    Note over Run,FS: === 轮次 M: 累积多轮后触发高水位压缩 -> 冷却保护 -> System Prefix 字节级不变 ===
    Run->>CM: before_model(ctx) [turn_count=5]
    CM->>CM: cooldown 通过 & total_tokens / max_context_tokens >= 0.75
    CM->>CM: group_messages_atomically() + Summarizer + build_anchored_summary_message(role="user")
    CM->>CM: 原子替换 snapshot.messages & 双向同步 last_compact_turn=5 + emit("context_compacted")
    CM-->>Run: 压紧后的 ctx
    Run->>LLM: stream([system(字节级 100% 不变), summary(role="user", 含 working_state 锚点), ...recent_groups])
```

---

## 2. 核心设计决策与工程权衡（Why）

### 2.1 为何按 Token 阈值卸载且强制跳过 `read_offload_slice` 防递归卸载

- **按 Token 数而非字节/字符数判定阈值**：中英文混合文本、JSON 符号密集日志、代码片段的字节与 Token 换算比例可相差 3–4 倍（中文每字符约 1–2 Token，压缩 JSON 符号几乎每字符 1 Token，普通英文约 4 字符 1 Token）。直接按 `TokenCounter.count_text(raw_output) > ctx.config.offload_token_threshold` 判定，与上下文窗口的真实计量单位完全一致；同时通过惰性缓存 `self._token_counters[model]` 复用按模型名构造的 `TokenCounter`（[offload.py#L691-L699](../../src/governance/offload.py#L691-L699)），并允许传入与 `Runner` 共享的 `token_counter_factory` 闭包以共享 `ApiCalibratedCounter` 的 EWMA 校准系数。
- **不可绕过的防递归卸载红线**：若 `offload_token_threshold` 配置较小（例如测试或紧凑窗口中设为 `120` Tokens），而 `read_offload_slice` 单页返回 80 行内容（可能达 `600+` Tokens），一旦 `OffloadMiddleware` 也卸载了 `read_offload_slice` 的输出，模型将收到“切片结果的卸载摘要”，随后再次调用 `read_offload_slice` 去读切片摘要，陷入无限递归卸载死循环。因此 [OffloadMiddleware.\_\_init\_\_](../../src/governance/offload.py#L686-L689) 强制将 `READ_OFFLOAD_SLICE_TOOL_NAME` 合并入不可变集合 `self._skip_tool_names`，即使调用方自定义 `skip_tool_names` 也无法移除该保护项。
- **防爆仓双保险（有界切片取代二次卸载）**：跳过 `read_offload_slice` 并不意味着放任切片撑爆上下文，而是由 `FileOffloadStore` 的 `max_slice_limit`（默认 `500`）与 `max_slice_chars`（默认 `16_000`）以及 `create_offload_tools` 的 `max_limit`（默认 `200`）在**读取源头**做确定性硬上限约束，连单行 100 KB 压缩 JSON 也会在首行被安全截断并置 `truncated=True`（[offload.py#L537-L545](../../src/governance/offload.py#L537-L545)）。

### 2.2 为何 `read_offload_slice` 强制取 `ctx.snapshot.run_id` 阻断跨 Run 越权

- **能力隔离优先于 Prompt 约束（借鉴 OpenSandbox / Capability-Based Security 思想）**：在多租户或多并发会话部署中，不同 Run 共享同一个 `FileOffloadStore` 根目录。若将 `run_id` 暴露给 LLM 作为工具参数，提示词注入（Prompt Injection）即可诱导模型传入其他租户的 `run_id` 与猜解/泄漏的 `ref_id` 读取敏感日志。
- **协议层零暴露 + 运行时强制注入**：[create\_offload\_tools](../../src/governance/offload.py#L815-L821) 声明首参 `ctx: TurnContext`，由 `src/core/tool.py` 的 `@function_tool` 自动将其从 LLM 可见 JSON Schema 中剥离，模型仅能看到 `{ref_id, offset, limit, keyword}` 四个参数；执行时强制执行 `store.read_slice(ctx.snapshot.run_id, ref_id, ...)`（[offload.py#L838-L844](../../src/governance/offload.py#L838-L844)）。哪怕 Run B 完整获知 Run A 的真实 `ref_id`，也只会在 `<base_dir>/run_B/offloads/<ref_a>.txt` 中查无此文件并抛出 `OffloadNotFoundError`（在 `Runner` 中转化为受控 `"Tool error (read_offload_slice): ..."`）。
- **纵深路径防穿越**：沿用 Step 4 `path_guard.py` 积累的跨平台（含 Windows/WSL2）安全工程经验：
  1. [validate\_offload\_id](../../src/governance/offload.py#L83-L108) 采用 `\A...\Z` 锚定正则（避免 `$` 允许末尾 `\n` 的经典 Python 正则绕过坑）、拒绝 `".."` 子串、拒绝 NTFS ADS 冒号 `:` 与 Windows 保留设备名（`CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9`）；
  2. [\_is\_forbidden\_link](../../src/governance/offload.py#L111-L141) 对 `base_dir`、`run_dir`、`offloads_dir`、`target_path` 及 `.tmp` 临时文件五处逐级检测 `is_symlink()`、`is_junction()`、`os.lstat` `S_ISLNK` 与 Windows NTFS 重解析点标签（含 WSL2 `0xA000001D`），权限报错 Fail-Closed 抛 `OffloadPathError`；
  3. [\_resolve\_artifact\_paths](../../src/governance/offload.py#L293-L301) 以 `resolve(strict=False).is_relative_to(...)` 做双重归属边界兜底。

### 2.3 为何全量水位必须计入动态 `system_prompt` + 工具/Handoff Schema + 降级 `output_type` 指令

- **解决审计硬伤 3（仅算 `messages` 导致严重低估）**：在工具密集型企业 Agent 中，静态或动态（如按租户注入策略的异步 `InstructionsProvider`）System Prompt + 10 个以上工具/Handoff JSON Schema + 当存在工具时自动降级注入 System Prompt 的 Pydantic `output_type` JSON Schema 提示词，往往本身就占用了上下文窗口的 **40%–60%**。若压缩器只统计 `snapshot.messages`，会出现 `messages` 占比仅 35%、但真实送入模型的总 Token 已达 95% 甚至直接触发 Provider `context_length_exceeded` 400 崩溃的严重生产缺陷。
- **与 `Runner._call_model_turn` 100% 口径对齐**：[\_estimate\_turn\_context\_tokens\_internal](../../src/governance/compaction.py#L93-L170) 完整复现了 `Runner._call_model_turn`（[runner.py#L2968](../../src/core/runner.py#L2968)）的四步请求构造逻辑：① `resolve_handoffs(agent)` + `to_openai_tool_schema(..., include_strict=...)` 拼装完整 `tool_schemas`；② 严格按 `ctx.config.use_native_response_format and not tool_schemas` 判定是否走原生 `response_format`，否则拼接 `compiled.build_prompt_instruction()`；③ 执行同步或异步 `agent.instructions(ctx)`；④ 拼装临时 `[Message(role="system", content=system_prompt), *snapshot.messages]` 调用 `counter.count_messages(..., tools=tool_schemas or None)`。
- **零污染与性能权衡**：拼装的 `system_prompt` 仅停留在临时 `ContextTokenEstimate` 中用于计数与压缩后 `after_tokens` 重算，**绝不写回 `ctx.agent` 或 `ctx.snapshot.messages`**；同时 `CompactionMiddleware` 维护只读字典 `self._output_schemas[output_type]` 缓存编译结果（[compaction.py#L585-L593](../../src/governance/compaction.py#L585-L593)），避免多轮重复编译 Pydantic Schema。

### 2.4 为何引入 `compact_cooldown_turns` 滞回冷却与不可变 System Prefix 保护 Prompt Cache

- **KV Cache 精确前缀匹配经济学**：OpenAI、DeepSeek、Anthropic 等主流推理引擎的 Prompt Caching 均依赖请求 Token 序列的**字节级严格前缀匹配**。一旦某轮压缩重写了中段消息，该位置之后的 KV Cache 立即失效；如果压缩后上下文水位依然接近阈值（如从 82% 降到 74%），下一轮刚新增少量文本又突破 75%，**没有冷却机制会导致每一轮都反复触发压缩，彻底摧毁所有中间轮次的 Prompt Cache 命中率**，引发推理成本与延迟的雪崩。
- **滞回冷却（Hysteresis Cooldown）与跨恢复持久化**：
  - [CompactionMiddleware.before\_model](../../src/governance/compaction.py#L617-L621) 强制校验 `(ctx.snapshot.turn_count - max(ctx.snapshot.last_compact_turn, ctx.last_compact_turn)) < cooldown`；
  - 压缩完成后同时回写 `ctx.last_compact_turn` 与 `ctx.snapshot.last_compact_turn`（[compaction.py#L714-L715](../../src/governance/compaction.py#L714-L715)），这样既在 `Runner` 单轮 `finally` 同步下保持一致，也在 `resume_from_snapshot` 续聊与独立单测场景下完全生效，防止进程重启后打破冷却周期。
- **为何锚定摘要采用 `role="user"` 而非 `role="system"`**：
  1. 保证送往模型的 `request_messages[0]`（由 `Agent.instructions` 生成的 System Prompt）以及 `snapshot.messages` 头部可能存在的手动前导 `role="system"` 消息跨压缩前后**字节级 100% 不变**，稳保最昂贵的 System + Tool Schema 黄金缓存前缀；
  2. 100% 兼容禁止在对话中段出现 `role="system"` 消息的 OpenAI/DeepSeek/Gemini 兼容端点（避免协议级 400 拒绝）。

### 2.5 为何 `assistant(tool_calls)` 与配对 `tool` 必须原子成组及边界防御

- **LLM 协议硬约束**：几乎所有兼容 OpenAI Chat Completions 协议的模型端点都强制要求：每条 `role="tool"` 的 `tool_call_id` 必须在前文紧邻的 `assistant(tool_calls=[...])` 中出现，且该 `assistant` 声明的所有 `tool_call_id` 都必须有配对的 `role="tool"` 响应。按消息条数或 Token 边界做朴素切片（例如“保留最后 6 条消息”），极易把并发多工具轮从中间腰斩，直接导致后续每轮模型请求全部报 400 崩溃。
- **四层原子成组防线**：
  1. **常规并发吸纳**：[group\_messages\_atomically](../../src/governance/compaction.py#L219-L237) 遇到含 `tool_calls` 的 `assistant` 时，收集 `expected_ids`，连续吸纳其后全部配对 `role="tool"` 形成不可拆分原子组；
  2. **乱序历史回溯合并**：通过 `call_id_to_group_idx` 索引，若异常外部历史中某条 `role="tool"` 被其他消息隔开后才出现，将 `groups[target_idx:]` 与当前 `msg` 整体吞并为一个大原子组并同步回写索引（[compaction.py#L239-L254](../../src/governance/compaction.py#L239-L254)），确保任意切分点都不横跨配对区间；
  3. **孤立 `tool` 头部净化**：切分 `recent_groups` 后，若保留区首组是外部传入的孤立 `role="tool"` 且 `len(recent_groups) > 1`，通过 `while` 循环将其移入 `middle_groups` 折叠（[compaction.py#L654-L655](../../src/governance/compaction.py#L654-L655)），保证保留历史永不以孤儿 `tool` 开头；
  4. **无效重折叠短路**：若 `middle_messages` 仅包含 1 条旧的 `compaction_summary` 消息（没有新增可折叠历史），直接跳过返回 `ctx`，**不更新 `last_compact_turn` 也不发 Trace**（[compaction.py#L661-L665](../../src/governance/compaction.py#L661-L665)），避免空转损耗与误刷新冷却计时器。

### 2.6 为何 `working_state` 锚点可抗长程目标漂移及可插拔 `Summarizer` 隔离权衡

- **消除长程“传话失真（Telephone Game）”**：在 20+ 轮任务中，经过 3–4 次历史摘要再摘要，最初的用户硬性约束、已完成里程碑和关键产物 ID 很容易在二次概括中被模型平滑掉。Step 5 将结构化进度提升至独立于对话消息的 `RunSnapshot.working_state` 字典，并由 [build\_anchored\_summary\_message](../../src/governance/compaction.py#L470-L510) 在每次压缩时**强制重新渲染并拼接 `## Working State Anchor` 区块**——不依赖默认规则或自定义 LLM `Summarizer` 是否记得复述；二次压缩时，[\_extract\_previous\_summary\_entries](../../src/governance/compaction.py#L325-L338) 又只抽取前次摘要的 `## Folded History Summary` 正文，从而实现**锚点零失真、标题零嵌套膨胀**。
- **防已落盘产物“失联”**：[deterministic\_rule\_summarizer](../../src/governance/compaction.py#L450-L462) 扫描每条待折叠的 `role="tool"` 消息，通过 `_OFFLOAD_REF_RE` 提取全部 `ref_id` 并前置保留在摘录开头，防止单行 220 字符截断把 `ref_id` 切掉，确保多轮压缩后模型依然可以调用 `read_offload_slice` 找回早年落盘的原始证据。
- **防御式隔离与故障韧性**：向自定义 `Summarizer` 传参时，构造 `MappingProxyType(copy.deepcopy(dict(ctx.snapshot.working_state)))` 只读深拷贝视图（[compaction.py#L672-L674](../../src/governance/compaction.py#L672-L674)），连嵌套列表的就地 `append` 也无法污染 `ctx.snapshot.working_state`；若自定义摘要器抛出网络超时或业务异常，自动降级为 `deterministic_rule_summarizer` 并在 Trace 记录 `summarizer_fallback=True`；而遇到 `asyncio.CancelledError` 则立即传播，且由于 `snapshot.messages` 仅在摘要完整产出后才原子替换（[compaction.py#L711-L715](../../src/governance/compaction.py#L711-L715)），保证取消时零脏写。

---

## 3. 文件变更地图与推荐阅读顺序

### 3.1 文件变更地图与核心符号精确行号索引

| 文件路径 | 变更类型 | 核心职责与关键符号精确锚点 |
| :--- | :--- | :--- |
| [docs/specs/step5_spec.md](../../docs/specs/step5_spec.md#L1-L558) | 契约规格 | Step 5 目标/非目标（[L12-L35](../../docs/specs/step5_spec.md#L12-L35)）、精确类型契约（[L52-L406](../../docs/specs/step5_spec.md#L52-L406)）、9 步执行管线与洋葱装配（[L409-L497](../../docs/specs/step5_spec.md#L409-L497)）、边界兜底与 AC1–AC6（[L507-L558](../../docs/specs/step5_spec.md#L507-L558)） |
| [src/governance/offload.py](../../src/governance/offload.py#L1-L873) | 新增核心 | 常量与异常（[L39-L80](../../src/governance/offload.py#L39-L80)）· `validate_offload_id`（[L83-L108](../../src/governance/offload.py#L83-L108)）· `_is_forbidden_link`（[L111-L141](../../src/governance/offload.py#L111-L141)）· `_truncate_head_tail`（[L144-L169](../../src/governance/offload.py#L144-L169)）· `_build_safe_ref_id`（[L172-L183](../../src/governance/offload.py#L172-L183)）· **`FileOffloadStore`**（[L186-L617](../../src/governance/offload.py#L186-L617)）· `format_offload_summary`（[L619-L642](../../src/governance/offload.py#L619-L642)）· **`OffloadMiddleware`**（[L645-L778](../../src/governance/offload.py#L645-L778)）· **`create_offload_tools`**（[L780-L873](../../src/governance/offload.py#L780-L873)） |
| [src/governance/compaction.py](../../src/governance/compaction.py#L1-L754) | 新增核心 | 常量与 `Summarizer` / `ContextTokenEstimate`（[L44-L90](../../src/governance/compaction.py#L44-L90)）· **`estimate_turn_context_tokens`**（[L93-L193](../../src/governance/compaction.py#L93-L193)）· **`group_messages_atomically`**（[L196-L264](../../src/governance/compaction.py#L196-L264)）· `format_working_state_anchor`（[L267-L312](../../src/governance/compaction.py#L267-L312)）· **`deterministic_rule_summarizer`**（[L315-L467](../../src/governance/compaction.py#L315-L467)）· **`build_anchored_summary_message`**（[L470-L510](../../src/governance/compaction.py#L470-L510)）· **`CompactionMiddleware`**（[L513-L754](../../src/governance/compaction.py#L513-L754)） |
| [src/governance/\_\_init\_\_.py](../../src/governance/__init__.py#L1-L90) | 公开导出 | 统一导出 Step 5 的 18 个上下文治理符号（[L12-L33](../../src/governance/__init__.py#L12-L33)）及后续 Step 6 同包合入的 WAL/恢复符号（[L34-L53](../../src/governance/__init__.py#L34-L53)），`__all__` 见 [L55-L90](../../src/governance/__init__.py#L55-L90) |
| [examples/05_context_governance.py](../../examples/05_context_governance.py#L1-L574) | 新增示例 | 3 个业务演示工具（[L56-L114](../../examples/05_context_governance.py#L56-L114)）· `_PrefixAuditingProvider`（[L117-L153](../../examples/05_context_governance.py#L117-L153)）· `_OfflineOffloadDemoProvider`（[L156-L251](../../examples/05_context_governance.py#L156-L251)）· `_OfflineCompactionDemoProvider`（[L254-L360](../../examples/05_context_governance.py#L254-L360)）· `_run_offline_demo`（[L363-L497](../../examples/05_context_governance.py#L363-L497)）· `_run_live_demo`（[L500-L550](../../examples/05_context_governance.py#L500-L550)）· CLI 入口（[L553-L574](../../examples/05_context_governance.py#L553-L574)） |
| [tests/test_governance.py](../../tests/test_governance.py#L1-L1838) | 新增单测 | 离线测试夹具（[L90-L230](../../tests/test_governance.py#L90-L230)）· AC1 6 项（[L237-L648](../../tests/test_governance.py#L237-L648)）· AC2 4 项（[L655-L847](../../tests/test_governance.py#L655-L847)）· AC3 2 项（[L854-L1092](../../tests/test_governance.py#L854-L1092)）· AC4 2 项（[L1099-L1254](../../tests/test_governance.py#L1099-L1254)）· AC5 3 项（[L1261-L1631](../../tests/test_governance.py#L1261-L1631)）· AC6 2 项（[L1638-L1838](../../tests/test_governance.py#L1638-L1838)） |

### 3.2 推荐代码阅读路线

1. **先看冻结边界（3 分钟）**：快速确认 [protocols.py#L112-L141](../../src/core/protocols.py#L112-L141) 的 `OffloadStore`/`Middleware` 契约与 [types.py#L131-L229](../../src/core/types.py#L131-L229) 的 `OffloadRef`/`SliceResult`/`RunConfig`/`RunSnapshot` 字段，理解“零核心改动”的接口基座。
2. **精读 Offload 存储层（10 分钟）**：从 [offload.py#L83-L183](../../src/governance/offload.py#L83-L183) 的安全辅助函数切入，重点细看 `FileOffloadStore._resolve_artifact_paths`（[L259-L303](../../src/governance/offload.py#L259-L303)）、`_put_sync`（[L381-L435](../../src/governance/offload.py#L381-L435)）与 `_read_slice_sync`（[L455-L573](../../src/governance/offload.py#L455-L573)）的 1-based 行号与 `max_slice_chars` 状态机。
3. **精读 Offload 中间件与工具工厂（6 分钟）**：读完 [OffloadMiddleware.after\_tool](../../src/governance/offload.py#L701-L777)（重点看递归跳过与 `OSError` / `OffloadPathError` / `CancelledError` 三分支）以及 [create\_offload\_tools](../../src/governance/offload.py#L780-L873) 的跨 Run 隔离机制。
4. **精读 Compaction 纯函数构建块（10 分钟）**：依次读 [compaction.py#L93-L193](../../src/governance/compaction.py#L93-L193) 全量水位估算、[compaction.py#L196-L264](../../src/governance/compaction.py#L196-L264) 原子成组切分、[compaction.py#L278-L510](../../src/governance/compaction.py#L278-L510) 工作状态锚点与规则摘要器。
5. **精读 CompactionMiddleware 主管线（8 分钟）**：重点逐行对照 [CompactionMiddleware.before\_model](../../src/governance/compaction.py#L595-L754) 的 9 个编号步骤，核查并发无状态设计与取消零脏写边界。
6. **串联示例与回归测试（8 分钟）**：先看 [examples/05\_context\_governance.py#L363-L497](../../examples/05_context_governance.py#L363-L497) 建立直观感受，再重点抽查 [test\_ac3\_full\_watermark\_regression](../../tests/test_governance.py#L978-L1092) 与 [test\_ac6\_full\_middleware\_stack](../../tests/test_governance.py#L1638-L1809) 的集成不变量验证。

---

## 4. 逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解

### 4.1 `src/governance/offload.py` — 大工具输出安全落盘与受控切片检索

#### 4.1.1 常量、受控异常与核心变量表

| 符号名称 | 归属 / 行号 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `READ_OFFLOAD_SLICE_TOOL_NAME` | 模块常量 ([L39](../../src/governance/offload.py#L39)) | `str` | 固定值 `"read_offload_slice"`，切片检索工具名 | 模块加载期冻结；被 `OffloadMiddleware` 强制纳入跳过名单 |
| `_OFFLOAD_ID_RE` | 模块常量 ([L42](../../src/governance/offload.py#L42)) | `re.Pattern[str]` | `\A[A-Za-z0-9][A-Za-z0-9_.-]{0,127}\Z`，合法 ID 正则 | 模块加载期预编译，每次 `validate_offload_id` 只读复用 |
| `_REF_PREFIX_STRIP_RE` | 模块常量 ([L44](../../src/governance/offload.py#L44)) | `re.Pattern[str]` | `[^A-Za-z0-9_-]+`，清洗 `tool_call_id` 非法字符 | 模块加载期预编译，仅 `_build_safe_ref_id` 只读使用 |
| `_WINDOWS_RESERVED_STEMS` | 模块常量 ([L47-L56](../../src/governance/offload.py#L47-L56)) | `frozenset[str]` | `CON`/`PRN`/`AUX`/`NUL`/`COM1..9`/`LPT1..9` 保留名 | 模块加载期冻结，供 `validate_offload_id` 大小写不敏感查表 |
| `_WINDOWS_FORBIDDEN_REPARSE_TAGS` | 模块常量 ([L59-L65](../../src/governance/offload.py#L59-L65)) | `frozenset[int]` | Windows NTFS `SYMLINK`(0xA000000C)、`MOUNT_POINT`(0xA0000003)、WSL2 `LX_SYMLINK`(0xA000001D) 标签集 | 模块加载期冻结，供 `_is_forbidden_link` 匹配 `os.lstat().st_reparse_tag` |
| `_FALLBACK_TRUNCATE_MAX_CHARS` | 模块常量 ([L68](../../src/governance/offload.py#L68)) | `int` | `1_600`，磁盘 `OSError` 降级内存截断时的总字符上限 | 模块加载期冻结，确保故障提示与截断正文总长不超 1600 字符 |
| `OffloadError` / `OffloadPathError` / `OffloadNotFoundError` | 异常体系 ([L71-L80](../../src/governance/offload.py#L71-L80)) | `class(AgentRuntimeError)` | Offload 受控异常基类、路径安全/越界异常、产物不存在异常 | 继承 `AgentRuntimeError`，可在 `Runner` 中被识别为受控工具错误或显式传播 |
| `FileOffloadStore._base_dir` | 实例只读字段 ([L239](../../src/governance/offload.py#L239)) | `Path` | Offload 持久化根目录，各 Run 隔离于 `<base_dir>/<run_id>/offloads/` | 构造期校验非空/无 `\x00` 后赋值，整个实例生命周期不变 |
| `FileOffloadStore._token_counter` | 实例只读字段 ([L240-L242](../../src/governance/offload.py#L240-L242)) | `TokenCounter` | 落盘统计用 Token 计数器（默认 `TiktokenCounter("o200k_base")`） | 构造期初始化，供 `_put_sync` 在工作线程计算 `token_count` |
| `FileOffloadStore._preview_head_lines` / `_preview_tail_lines` / `_preview_max_chars` | 实例只读字段 ([L243-L245](../../src/governance/offload.py#L243-L245)) | `int` | 预览头行数（默认 `6`）、尾行数（默认 `4`）、总字符硬上限（默认 `800`） | 构造期做边界校验（`>=0` / `>0`）后只读保存 |
| `FileOffloadStore._max_slice_limit` / `_max_slice_chars` | 实例只读字段 ([L246-L247](../../src/governance/offload.py#L246-L247)) | `int` | 单次 `read_slice` 行数硬上限（默认 `500`）与字符数硬上限（默认 `16_000`） | 构造期校验 `>0` 后只读保存，运行时夹紧所有调用方 `limit` |
| `_read_slice_sync` 状态局部变量：`total_lines` / `total_matched` / `has_more_matches` / `collected_lines` / `collected_chars` / `first_lineno` / `last_lineno` / `char_truncated` / `stopped_collecting` | 函数局部变量 ([L491-L500](../../src/governance/offload.py#L491-L500)) | `int` / `bool` / `list[str]` | 流式单遍扫描状态机：即使达到页长/字符上限置 `stopped_collecting=True`，循环仍继续扫描文件尾部以精确累加 `total_lines`、`total_matched` 与 `has_more_matches` | 每次 `_read_slice_sync` 调用在工作线程栈上全新创建，无共享可变状态 |
| `OffloadMiddleware._store` | 实例字段 ([L681](../../src/governance/offload.py#L681)) | `OffloadStore` | 底层遵循 `OffloadStore` Protocol 的存储后端 | 构造期注入，多线程/多协程共享只读引用 |
| `OffloadMiddleware._token_counter` / `_token_counter_factory` / `_token_counters` | 实例字段 ([L682-L684](../../src/governance/offload.py#L682-L684)) | `TokenCounter \| None` / `Callable` / `dict[str, TokenCounter]` | 可选固定计数器、按模型名工厂及惰性缓存表 | `_token_counters` 仅在首次遇到新模型名时懒写入一次，无 per-run 状态 |
| `OffloadMiddleware._tracer` | 实例字段 ([L685](../../src/governance/offload.py#L685)) | `JsonlTracer \| None` | 可选观测记录器，发射 `context_offload` / `context_offload_failed` | 构造期注入，只读引用 |
| `OffloadMiddleware._skip_tool_names` | 实例只读字段 ([L687-L689](../../src/governance/offload.py#L687-L689)) | `frozenset[str]` | 永不触发卸载的工具名集合，构造期强制并入 `READ_OFFLOAD_SLICE_TOOL_NAME` | 构造期冻结，彻底杜绝外部误覆盖造成递归卸载 |

#### 4.1.2 核心函数与方法逐项深度拆解

1. **`validate_offload_id(value: str, *, kind: str = "id") -> str`**（[offload.py#L83-L108](../../src/governance/offload.py#L83-L108)）
   - **输入 / 返回**：接收待检 `run_id` 或 `ref_id` 及类别说明 `kind`；通过全部检查后原样返回 `value`。
   - **核心逻辑分支**：
     1. 非 `str` 或未通过 `_OFFLOAD_ID_RE.fullmatch(value)`（首字符须为字母数字，总长 1–128，仅允许 `A-Za-z0-9_.-`，自动封杀 `/`、`\`、`:`、空格、`\x00`、末尾 `\n`）→ 抛 `OffloadPathError`；
     2. 包含 `".."` 子串（无论首中尾，如 `"run..id"`）→ 抛 `OffloadPathError`；
     3. `value.split(".", 1)[0].upper()` 命中 `_WINDOWS_RESERVED_STEMS`（例如 `"NUL.txt"`、`"com9.dat"`）→ 抛 `OffloadPathError`。
   - **异常语义**：纯同步无副作用，Fail-Fast 抛 `OffloadPathError`。

2. **`_is_forbidden_link(path: Path) -> bool`**（[offload.py#L111-L141](../../src/governance/offload.py#L111-L141)）
   - **输入 / 返回**：检测宿主机 `path` 是否为符号链接、Windows 目录联接点或禁止重解析点；命中返回 `True`，不存在或普通文件/目录返回 `False`。
   - **核心逻辑分支**：① `path.is_symlink()`；② 动态探测 Python 3.12 `Path.is_junction()`；③ 调用 `os.lstat(path)`（不跟随符号链接），若遇 `FileNotFoundError`/`NotADirectoryError` 返回 `False`，**若遇其他 `OSError`（如权限拒绝）执行 Fail-Closed 抛 `OffloadPathError`**；④ 检测 `stat.S_ISLNK(st.st_mode)` 以及 Windows `st.st_reparse_tag in _WINDOWS_FORBIDDEN_REPARSE_TAGS`。

3. **`_truncate_head_tail(text: str, max_chars: int, *, marker: str = "\n... [truncated] ...\n") -> str`**（[offload.py#L144-L169](../../src/governance/offload.py#L144-L169)）
   - **核心逻辑**：若 `len(text) <= max_chars` 原样返回；若 `max_chars <= len(marker)` 直接返回 `text[:max_chars]`；否则将剩余预算 `budget = max_chars - len(marker)` 按 `head_budget = (budget + 1) // 2` 与 `tail_budget = budget - head_budget` 对称分配给头尾，严格保证 `len(result) <= max_chars`。

4. **`_build_safe_ref_id(tool_call_id: str) -> str`**（[offload.py#L172-L183](../../src/governance/offload.py#L172-L183)）
   - **核心逻辑**：剥离 `tool_call_id` 中所有非 `[A-Za-z0-9_-]` 字符并截前 24 字符（为空时回退 `"call"`），拼装 `f"off_{safe_prefix}_{uuid.uuid4().hex[:8]}"`，最后再经 `validate_offload_id` 双重确认后返回。因为固定带 `"off_"` 前缀，永远不会碰撞 Windows 保留设备名，也不会引入 `".."`。

5. **`FileOffloadStore._resolve_artifact_paths(self, run_id: str, ref_id: str) -> tuple[Path, Path, Path]`**（[offload.py#L259-L303](../../src/governance/offload.py#L259-L303)）
   - **核心逻辑**：先对 `run_id` 与 `ref_id` 执行 `validate_offload_id`；接着逐级检查 `self._base_dir`、`run_dir = base_root / safe_run_id`、`offloads_dir = run_dir / "offloads"`、`target_path = offloads_dir / f"{safe_ref_id}.txt"` 四层路径，任一层命中 `_is_forbidden_link` 立即抛 `OffloadPathError`；最后验证 `offloads_resolved.is_relative_to(base_root)` 与 `target_resolved.is_relative_to(offloads_resolved)` 构成双重逃逸兜底。

6. **`FileOffloadStore._ensure_safe_dir(self, directory: Path, *, parents: bool = False) -> None`**（[offload.py#L305-L322](../../src/governance/offload.py#L305-L322)）
   - **核心逻辑**：创建前检查非链接且非普通文件 → `directory.mkdir(parents=parents, exist_ok=True)` → **创建后二次校验** `_is_forbidden_link(directory) or not directory.is_dir()`，缩小并发目录替换 TOCTOU 竞争窗口。

7. **`FileOffloadStore._build_preview(self, lines: list[str]) -> str`**（[offload.py#L324-L379](../../src/governance/offload.py#L324-L379)）
   - **核心逻辑分支**：
     - 空列表返回 `""`；
     - 当 `total_lines <= preview_head_lines + preview_tail_lines`：直接拼接全文并调用 `_truncate_head_tail(..., max_chars)`（覆盖单行 100 KB 压缩 JSON 场景）；
     - 当行数超出头尾之和：切片 `head_lines` 与 `tail_lines`，根据二者是否非空拼装省略提示分隔符 `sep`；若 `len(combined) <= max_chars` 直接返回；否则进入**超长行二次字符配额裁剪**（[L364-L379](../../src/governance/offload.py#L364-L379)）：若一端较短则将富余配额让渡给另一端，严格保证 `len(preview) <= preview_max_chars` 且不丢失省略行数提示。

8. **`FileOffloadStore._put_sync` 与 `async put`**（[offload.py#L381-L453](../../src/governance/offload.py#L381-L453)）
   - **异步与原子落盘语义**：`put()` 先在事件循环线程做轻量 `validate_offload_id` 与 `_build_safe_ref_id`，随后经 `await asyncio.to_thread(self._put_sync, ...)` 将目录创建、文件 I/O、UTF-8 编码统计与 tiktoken 计数全部卸载至工作线程。`_put_sync` 逐级安全创建目录，检查 `.{ref_id}.tmp` 非符号链接后以 `encoding="utf-8", newline=""`（保留原始换行符不篡改）写入并 `flush()`，通过 `os.replace(tmp_path, target_path)` 原子发布；任意异常在 `except Exception` 中尽力 `unlink()` 清理 `.tmp` 文件后再重抛，避免残留垃圾或半截文件。

9. **`FileOffloadStore._read_slice_sync` 与 `async read_slice`**（[offload.py#L455-L616](../../src/governance/offload.py#L455-L616)）
   - **前置校验**：`read_slice` 先校验 `run_id`/`ref_id`（非法抛 `OffloadPathError`）和 `offset >= 1`、`limit >= 1`（非法抛 `ValueError`），将 `effective_limit = min(limit, self._max_slice_limit)` 后经 `asyncio.to_thread` 调用 `_read_slice_sync`。
   - **流式扫描状态机分支**：
     - 文件不存在或非普通文件 → 抛 `OffloadNotFoundError`；
     - 以 `encoding="utf-8", errors="replace"` 流式逐行读取（`enumerate(fh, start=1)`），不一次性 `readlines()` 防大文件内存峰值；
     - **关键词模式（`use_keyword=True`）**：大小写不敏感匹配 `kw_lower in line_text.lower()`，所有匹配行均累加 `total_matched`；`lineno < offset` 跳过收集；若 `stopped_collecting` 或已达 `effective_limit` 则置 `has_more_matches = True` 并继续扫完文件；
     - **普通分页模式（`use_keyword=False`）**：`stopped_collecting` 或 `lineno < offset` 跳过，达 `effective_limit` 置 `stopped_collecting = True`；
     - **字符硬上限保护（[L527-L549](../../src/governance/offload.py#L527-L549)）**：计算 `formatted = f"L{lineno}: {line_text}"` 加入后的总字符 `projected`。若未超 `max_slice_chars` 正常收集并更新 `first_lineno`/`last_lineno`；若**首行自身即超上限**（`not collected_lines`），强制截断首行至 `max_slice_chars` 并置 `char_truncated=True, stopped_collecting=True`；若非首行超上限，则停止收集并置 `char_truncated=True`（关键词模式下同步置 `has_more_matches=True`，因当前匹配行未能收入本页）；
     - **返回值与翻页不变量**：空页返回 `content="", start_line=0, end_line=0, truncated=False`（关键词模式仍返回全文件 `matched_lines=total_matched`）；非空页在关键词模式下 `truncated = has_more_matches or char_truncated`，普通模式下 `truncated = (last_lineno < total_lines) or char_truncated`。

10. **`format_offload_summary(ref: OffloadRef, *, tool_name: str) -> str`**（[offload.py#L619-L642](../../src/governance/offload.py#L619-L642)）
    - **核心逻辑**：渲染标准头部（含 `[Offloaded large output from tool '...']`、独立行 `ref_id: <id>`、行数/字节数/Token 数、以及 `read_offload_slice(ref_id="...", offset=1, limit=80, keyword=None)` 调用模板）；若 `ref.preview` 非空再拼接 `Preview:\n...`。其中 `ref_id: <id>` 行格式同时服务于 LLM 提取与 `CompactionMiddleware` 规则摘要器的 `_OFFLOAD_REF_RE` 匹配。

11. **`OffloadMiddleware.after_tool(self, ctx: TurnContext, call: ToolCall, raw_output: str) -> str`**（[offload.py#L701-L777](../../src/governance/offload.py#L701-L777)）
    - **核心分支**：
      1. `call.name in self._skip_tool_names` → 立即原样返回（防递归红线）；
      2. `not raw_output or threshold <= 0` → 原样返回（禁用或空输出零开销）；
      3. `raw_tokens <= threshold` → 原样返回（零磁盘写入、零 Trace）；
      4. `raw_tokens > threshold` → 调用 `await self._store.put(...)`：
         - 捕获 `(asyncio.CancelledError, OffloadPathError)` → **原样向上传播**（绝不吞取消与路径安全告警）；
         - 捕获 `OSError` → 若配置 `tracer` 则发射 `context_offload_failed`，并构造受 `_FALLBACK_TRUNCATE_MAX_CHARS` 约束的内存头尾截断文本返回，保活主流程；
      5. 落盘成功 → 调用 `format_offload_summary` 计算 `summary_tokens` 与 `saved_tokens = max(0, raw_tokens - summary_tokens)`，按需发射 `context_offload` Trace，返回 `summary`。

12. **`create_offload_tools(store, *, default_limit=80, max_limit=200) -> list[ToolSpec]`**（[offload.py#L780-L873](../../src/governance/offload.py#L780-L873)）
    - **构造校验**：要求 `1 <= default_limit <= max_limit`，否则抛 `ValueError`。
    - **内嵌工具 `read_offload_slice`（[L809-L871](../../src/governance/offload.py#L809-L871)）**：以 `@function_tool(name="read_offload_slice", risk="read_only", idempotency="idempotent", strict_json_schema=True)` 装饰；若模型传入 `offset < 1` 或 `limit < 1`，抛 `ModelBehaviorError` 引导模型自愈修正；夹紧 `effective_limit = min(limit, max_limit)` 后以 `ctx.snapshot.run_id` 调用 `store.read_slice`；拼装 `[offload_slice ref_id=... lines=start-end/total truncated=...]` 元数据头、正文（空页给出清晰空结果提示）以及 `truncated and end_line > 0` 时的下一页调用指引 `offset = result.end_line + 1`。

---

### 4.2 `src/governance/compaction.py` — Cache-Aware 高水位冷却压缩与任务状态锚点

#### 4.2.1 常量、数据类型与核心变量表

| 符号名称 | 归属 / 行号 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `COMPACTION_SUMMARY_META_KEY` | 模块常量 ([L44](../../src/governance/compaction.py#L44)) | `str` | `"compaction_summary"`，标记锚定摘要消息的 `Message.metadata` 键 | 模块加载期冻结，用于防无效重折叠及二次压缩正文提取 |
| `_WORKING_STATE_HEADER` / `_SUMMARY_SECTION_HEADER` | 模块常量 ([L47-L48](../../src/governance/compaction.py#L47-L48)) | `str` | `"## Working State Anchor"` 与 `"## Folded History Summary"` 固定分节标题 | 模块加载期冻结，确保二次压缩精准剥离旧锚点仅承接折叠正文 |
| `_CANONICAL_WORKING_STATE_KEYS` | 模块常量 ([L51-L58](../../src/governance/compaction.py#L51-L58)) | `tuple[str, ...]` | `("goal", "completed_milestones", "current_step", "blockers", "constraints", "artifacts")` | 模块加载期冻结，定义锚点渲染的固定优先顺序 |
| `_OFFLOAD_REF_RE` | 模块常量 ([L61-L63](../../src/governance/compaction.py#L61-L63)) | `re.Pattern[str]` | 兼容 `ref_id: off_...` 与 `ref_id="off_..."` 的 Offload 指针提取正则 | 模块加载期预编译，供 `_extract_offload_ref_ids` 保序去重提取 |
| `_SINGLE_ENTRY_MAX_CHARS` | 模块常量 ([L66](../../src/governance/compaction.py#L66)) | `int` | `220`，默认规则摘要器单条消息摘录的字符软上限 | 模块加载期冻结，防单条长消息挤占整个摘要配额 |
| `Summarizer` | 类型别名 ([L69-L72](../../src/governance/compaction.py#L69-L72)) | `Callable[[Sequence[Message], Mapping[str, Any], TurnContext], str \| Awaitable[str]]` | 可插拔摘要器回调协议，同时兼容同步与异步实现 | 静态类型契约 |
| `ContextTokenEstimate` | 冻结数据类 ([L75-L90](../../src/governance/compaction.py#L75-L90)) | `@dataclass(frozen=True)` | 包含 `total_tokens: int`、`messages_tokens: int`、`system_prompt: str`、`tool_schemas: tuple[dict[str, Any], ...]` | 每轮估算生成不可变快照，供水位判定与压缩后同口径重算 `after_tokens` 复用 |
| `CompactionMiddleware._keep_recent_groups` | 实例只读字段 ([L565](../../src/governance/compaction.py#L565)) | `int` | 尾部完整保留的最近原子分组数（默认 `3`，须 `>= 1`） | 构造期校验后只读 |
| `CompactionMiddleware._summarizer` | 实例只读字段 ([L566](../../src/governance/compaction.py#L566)) | `Summarizer \| None` | 可选自定义摘要回调；`None` 时走 `deterministic_rule_summarizer` | 构造期注入，只读 |
| `CompactionMiddleware._max_summary_chars` | 实例只读字段 ([L567](../../src/governance/compaction.py#L567)) | `int` | 默认规则摘要器正文字符上限（默认 `2_400`，须 `> 0`） | 构造期校验后只读 |
| `CompactionMiddleware._token_counter` / `_token_counter_factory` / `_token_counters` | 实例字段 ([L568-L570](../../src/governance/compaction.py#L568-L570)) | `TokenCounter \| None` / `Callable` / `dict[str, TokenCounter]` | 模型匹配计数器及其惰性缓存 | 仅按模型名惰性写入一次，零 per-run 状态 |
| `CompactionMiddleware._output_schemas` | 实例字段 ([L571](../../src/governance/compaction.py#L571)) | `dict[type[Any], OutputSchema]` | 按 `Agent.output_type` 缓存已编译的 `OutputSchema` | 仅在首次见到新 `output_type` 类时编译并缓存 |
| `CompactionMiddleware._tracer` / `_include_strict_tool_flag` | 实例只读字段 ([L572-L573](../../src/governance/compaction.py#L572-L573)) | `JsonlTracer \| None` / `bool` | 可选 Trace 记录器与工具 Schema `strict` 标志开关 | 构造期注入，需与 `Runner(include_strict_tool_flag=...)` 保持一致 |
| `before_model` 关键状态变量：`last_compact` / `estimate` / `leading_system` / `middle_groups` / `recent_groups` / `working_state_view` / `used_fallback` / `fallback_error` | 函数局部变量 ([L618-L728](../../src/governance/compaction.py#L618-L728)) | 局部分配变量 | 单轮压缩事务暂存状态；摘要成功产出前不修改 `ctx.snapshot.messages` 或 `last_compact_turn` | 协程栈局部变量，高并发多 Run 共享同一中间件实例完全零串扰 |

#### 4.2.2 核心函数与方法逐项深度拆解

1. **`_estimate_turn_context_tokens_internal` 与 `estimate_turn_context_tokens`**（[compaction.py#L93-L193](../../src/governance/compaction.py#L93-L193)）
   - **输入 / 返回**：接收 `ctx`、`counter`、可选 `include_strict_tool_flag` 与内部预编译缓存 `output_schema`，异步返回 `ContextTokenEstimate`。
   - **4 步精确口径复现**：
     1. 组装普通工具与 `resolve_handoffs(agent)` 的全部 OpenAI Tool Schema（[L115-L123](../../src/governance/compaction.py#L115-L123)）；
     2. 若 `agent.output_type is not None`，判定 `native_rf`（仅在 `use_native_response_format and not tool_schemas` 时尝试原生 `to_openai_response_format()`）；当 `native_rf is None` 时取 `compiled.build_prompt_instruction()` 作为 `schema_prompt_suffix`（[L126-L137](../../src/governance/compaction.py#L126-L137)）；
     3. 解析静态字符串或同步/异步 `agent.instructions(ctx)`，按需将 `schema_prompt_suffix` 以 `\n\n` 拼在 `system_prompt` 尾部（[L140-L154](../../src/governance/compaction.py#L140-L154)）；
     4. 构造临时 `request_messages`（`system_prompt` 非空时前置 `Message(role="system", content=system_prompt)`），分别计算全量 `total_tokens`（带 `tools`）与纯消息 `messages_tokens`（不带 `tools`）（[L157-L163](../../src/governance/compaction.py#L157-L163)）。

2. **`group_messages_atomically(messages: Sequence[Message]) -> list[list[Message]]`**（[compaction.py#L196-L259](../../src/governance/compaction.py#L196-L259)）
   - **核心逻辑分支**：
     - 分支 A（`assistant` 含 `tool_calls`）：提取 `expected_ids`，顺序贪心吸纳紧随其后且 `tool_call_id in expected_ids` 的 `role="tool"` 消息构成原子组，并记录所有 `cid -> group_idx` 映射（[L219-L237](../../src/governance/compaction.py#L219-L237)）；
     - 分支 B（乱序出现的 `role="tool"`）：若其 `tool_call_id` 存在于 `call_id_to_group_idx` 指向 `target_idx`，则将 `groups[target_idx:]` 与当前 `msg` 展平合并为单一原子组，并更新所有 `existing_idx >= target_idx` 的映射指向 `target_idx`；否则作为孤立单元素组 `[msg]` 入列（[L239-L254](../../src/governance/compaction.py#L239-L254)）；
     - 分支 C（其他 `user` / 无 `tool_calls` 的 `assistant` 等）：单元素成组 `[msg]`（[L256-L257](../../src/governance/compaction.py#L256-L257)）。
   - **配套辅助 `_is_orphan_tool_group(group)`**（[L262-L264](../../src/governance/compaction.py#L262-L264)）：判定 `len(group) == 1 and group[0].role == "tool"`。

3. **`_format_anchor_value` 与 `format_working_state_anchor(working_state)`**（[compaction.py#L267-L312](../../src/governance/compaction.py#L267-L312)）
   - **核心逻辑**：空映射返回 `""`；先按 `_CANONICAL_WORKING_STATE_KEYS` 固定序提取存在的规范键，再将剩余自定义键按 `sorted(...)` 字母序追加；列表/元组为空渲染为 `- key: []`，非空渲染为二级 Markdown 列表；字典以 `json.dumps(dict(val), sort_keys=True, ensure_ascii=False, default=str)` 确定性序列化；布尔值渲染为小写 `"true"`/`"false"`。确保**全字段零丢弃、跨进程字节级确定性**。

4. **规则摘要器构建链（`_collapse_excerpt`、`_extract_previous_summary_entries`、`_extract_offload_ref_ids`、`_bound_summary_entries`、`deterministic_rule_summarizer`）**（[compaction.py#L315-L467](../../src/governance/compaction.py#L315-L467)）
   - **`_extract_previous_summary_entries`**（[L325-L338](../../src/governance/compaction.py#L325-L338)）：定位 `## Folded History Summary` 之后的内容，跳过空行与旧的 `... (N earlier entries omitted) ...` 占位行，避免多轮压缩出现重复锚点与过时省略计数。
   - **`_extract_offload_ref_ids`**（[L341-L350](../../src/governance/compaction.py#L341-L350)）：用 `_OFFLOAD_REF_RE` 保序去重提取工具输出中全部 `ref_id`。
   - **`_bound_summary_entries`**（[L353-L391](../../src/governance/compaction.py#L353-L391)）：全文不超 `max_summary_chars` 直接返回；超限时**从后往前优先保留最新条目**并动态计算顶部 `... (N earlier entries omitted) ...` 占位长度；若连最后一条都放不下，则回退为省略头 + 截断末条，严格保证输出长度 `<= max_summary_chars`。
   - **`deterministic_rule_summarizer`**（[L394-L467](../../src/governance/compaction.py#L394-L467)）：按消息类型分发：① 既有 `compaction_summary` 抽取旧正文条目；② `user` 压平单行；③ `assistant` 组合文本摘录（160 字符）与工具调用列表（每参数 60 字符）；④ `tool` 若含 `ref_id` 则强制输出 `- [tool:<name>] ref_id: <id> | <120 chars excerpt>`，否则输出常规摘录；最终经 `_bound_summary_entries` 限长收敛。

5. **`build_anchored_summary_message(...) -> Message`**（[compaction.py#L470-L510](../../src/governance/compaction.py#L470-L510)）
   - **核心逻辑**：按序组装三段：① `[Context Compaction Summary | turn=<n> | folded_messages=<k>]` 标头；② 若 `working_state` 非空，强制拼接 `## Working State Anchor\n...`；③ 拼接 `## Folded History Summary\n...`；返回 `Message(role="user", content=..., metadata={COMPACTION_SUMMARY_META_KEY: True, "compacted_at_turn": turn_index, "folded_message_count": folded_count, "has_working_state": bool(working_state)})`。

6. **`CompactionMiddleware.before_model(self, ctx: TurnContext) -> TurnContext`**（[compaction.py#L595-L754](../../src/governance/compaction.py#L595-L754)）
   - 完整 9 步流水线如下：
     - **Step 1（协作取消检查，[L608-L609](../../src/governance/compaction.py#L608-L609)）**：`ctx.cancel_event` 已置位则立即返回。
     - **Step 2（配置边界检查，[L612-L615](../../src/governance/compaction.py#L612-L615)）**：`max_context_tokens <= 0` 或 `compact_high_watermark_ratio <= 0.0` 视为禁用，防除零直接返回。
     - **Step 3（滞回冷却检查，[L618-L621](../../src/governance/compaction.py#L618-L621)）**：取 `last_compact = max(ctx.snapshot.last_compact_turn, ctx.last_compact_turn)`，若 `cooldown > 0 and (turn_count - last_compact) < cooldown` 直接返回保护 KV Cache。
     - **Step 4（全量真实水位计算，[L624-L634](../../src/governance/compaction.py#L624-L634)）**：获取缓存 `TokenCounter` 与 `OutputSchema`，调用 `_estimate_turn_context_tokens_internal`，若 `before_tokens / max_tokens < ratio` 直接返回。
     - **Step 5（前导 System 剥离 + 原子成组 + 孤儿清理 + 防无效重折叠，[L637-L665](../../src/governance/compaction.py#L637-L665)）**：剥离头部连续 `role="system"` → `group_messages_atomically(body_messages)` → 组数 `<= keep_recent_groups` 直接返回 → 切分 `middle_groups` / `recent_groups` → `while` 移走保留区头部孤立 `tool` → 中段仅剩单条旧摘要直接返回。
     - **Step 6（摘要生成与异常/取消治理，[L668-L709](../../src/governance/compaction.py#L668-L709)）**：构造深拷贝只读 `working_state_view`；若配置自定义 `summarizer` 则支持同步/异步调用并将非字符串返回值安全 `str()`；`asyncio.CancelledError` 立即重抛（此时 `snapshot` 未被修改，零脏写）；其他 `Exception` 置 `used_fallback=True` 并记录 `fallback_error` 后降级调用 `deterministic_rule_summarizer`；最终由 `build_anchored_summary_message` 组装锚定摘要消息。
     - **Step 7（原子提交，[L712-L715](../../src/governance/compaction.py#L712-L715)）**：一次性替换 `ctx.snapshot.messages = [*leading_system, summary_msg, *recent_messages]`，并双向同步 `ctx.last_compact_turn = ctx.snapshot.last_compact_turn = ctx.snapshot.turn_count`。
     - **Step 8–9（同口径重算 + Trace + 返回，[L718-L754](../../src/governance/compaction.py#L718-L754)）**：复用 `estimate.system_prompt` 与 `estimate.tool_schemas` 计算 `after_tokens` 与 `saved_tokens = max(0, before_tokens - after_tokens)`，发射含完整指标及 `latency_ms` 的 `context_compacted` Trace 事件，返回 `ctx`。

---

### 4.3 `src/governance/__init__.py` — 治理模块统一公开导出入口

[src/governance/\_\_init\_\_.py](../../src/governance/__init__.py#L1-L90) 作为整个 `src.governance` 包的门面：
- **Step 5 公开导出的 18 个核心符号**（[L12-L33](../../src/governance/__init__.py#L12-L33)）：
  - 来自 `compaction.py`（9 个）：`COMPACTION_SUMMARY_META_KEY`、`CompactionMiddleware`、`ContextTokenEstimate`、`Summarizer`、`build_anchored_summary_message`、`deterministic_rule_summarizer`、`estimate_turn_context_tokens`、`format_working_state_anchor`、`group_messages_atomically`。
  - 来自 `offload.py`（9 个）：`READ_OFFLOAD_SLICE_TOOL_NAME`、`FileOffloadStore`、`OffloadError`、`OffloadMiddleware`、`OffloadNotFoundError`、`OffloadPathError`、`create_offload_tools`、`format_offload_summary`、`validate_offload_id`。
- **与后续 Step 6 同包合入演进说明**：当前仓库已包含 Step 6 新增的 `wal_store.py` 与 `recovery.py` 导出（[L34-L53](../../src/governance/__init__.py#L34-L53)），两者共享同一治理包命名空间而彼此解耦，[test\_ac6\_governance\_public\_exports\_and\_exception\_hierarchy](../../tests/test_governance.py#L1811-L1838) 使用 `expected_exports.issubset(set(gov.__all__))` 验证 Step 5 导出契约完备无缺失。

---

### 4.4 `examples/05_context_governance.py` — 离线/在线双模上下文治理端到端示例

#### 核心组件与职责表

| 组件 / 函数 | 精确行号 | 职责与核心逻辑拆解 |
| :--- | :--- | :--- |
| `_REF_ID_RE` / `_NEXT_OFFSET_RE` | [L52-L53](../../examples/05_context_governance.py#L52-L53) | 在离线脚本化 Provider 中动态提取真实落盘 `ref_id` 与切片返回提示中的下一页 `offset`，证明端到端协议真实闭环而非硬编码 |
| `fetch_service_logs(service)` | [L56-L78](../../examples/05_context_governance.py#L56-L78) | `@function_tool(risk="read_only", idempotency="idempotent")`；生成 120 行生产日志（仅 L18/L45/L82/L109 为 `ERROR`，其余 116 行为 `INFO`），约 `3509` Tokens，稳定越过 `offload_token_threshold=120` |
| `update_working_state(ctx, step, milestone)` | [L81-L97](../../examples/05_context_governance.py#L81-L97) | `@function_tool(risk="write_local", idempotency="idempotent")`；演示业务工具如何通过隐藏首参 `ctx: TurnContext` 将 `goal`、`completed_milestones`、`current_step`、`blockers`、`constraints` 写入 `ctx.snapshot.working_state` |
| `fetch_batch_report(batch_id, verbose=False)` | [L100-L114](../../examples/05_context_governance.py#L100-L114) | 生成 18 或 26 行账单对账明细（`verbose=True` 更大），配合 `offload_token_threshold=4_000` 不触发单次卸载，从而把上下文平稳推高至 `max_context_tokens=2_900` 的 75% 高水位以上 |
| `_PrefixAuditingProvider` | [L117-L153](../../examples/05_context_governance.py#L117-L153) | 透明审计代理 Provider；每次转发 `stream(...)` 前对 `messages[0].content`（`role="system"`）计算 SHA-256 前 16 位并存入 `system_hashes`，同时记录 `turn_message_counts`，用于断言跨压缩前后 System Prefix 字节级不变 |
| `_OfflineOffloadDemoProvider` | [L156-L251](../../examples/05_context_governance.py#L156-L251) | 场景 A 的 4 轮脚本化 Provider：Turn 1 调 `fetch_service_logs` → Turn 2 从摘要正则抓取 `ref_id` 并调 `read_offload_slice(offset=1, limit=2, keyword="ERROR")` → Turn 3 从切片提示抓取 `offset=46` 翻第 2 页 → Turn 4 汇总 4 条 ERROR |
| `_OfflineCompactionDemoProvider` | [L254-L360](../../examples/05_context_governance.py#L254-L360) | 场景 B 的 6 轮脚本化 Provider：Turn 1 写入 `working_state` → Turn 2–4 依次拉取 `B-01`/`B-02`/`B-03` → Turn 5 进 `before_model` 时触发首次压缩并继续拉取 `B-04(verbose=True)` → Turn 6 虽再次超 75%（实测 `132.1%`）但处于冷却期（`6 - 5 = 1 < 3`）跳过二次压缩并收尾 |
| `_run_offline_demo(demo_root)` | [L363-L497](../../examples/05_context_governance.py#L363-L497) | 串联场景 A 与场景 B，按推荐洋葱顺序 `[TokenBudgetMiddleware, OffloadMiddleware, DoomLoopMiddleware, CompactionMiddleware]` 装配 `Runner`，内置 9 条 `assert` 硬断言（单次卸载无递归、单次压缩 `saved_tokens > 0`、Turn 6 确已超 75% 水位、System Prefix 哈希唯一、`working_state` 关键约束存活），并输出 Trace 汇总 |
| `_run_live_demo(demo_root)` | [L500-L550](../../examples/05_context_governance.py#L500-L550) | 连接 `.env` 指定的真实 OpenAI 兼容模型端点演示联合治理，并在 `finally` 中 `await provider.aclose()` 释放连接池 |
| `main` 与 `__main__` | [L553-L574](../../examples/05_context_governance.py#L553-L574) | 每次运行前清理并重建 `.runtime_data/examples/step5`，通过 `argparse` 解析 `--offline` 参数启动对应模式 |

---

## 5. 慢动作单步走查（Step-by-Step Walkthrough）

### 5.1 主链路：120 行日志自动 Offload 落盘 → `read_offload_slice` 关键词过滤与翻页定位

以 `python examples/05_context_governance.py --offline` 场景 A（[05\_context\_governance.py#L373-L412](../../examples/05_context_governance.py#L373-L412)）为例，逐步追踪每帧状态变化：

1. **初始化与装配**：
   - `store = FileOffloadStore(".runtime_data/examples/step5/offload_store")`；
   - `offload_tools = create_offload_tools(store, default_limit=20, max_limit=100)` 生成唯一工具 `read_offload_slice`（`parameters["properties"]` 仅含 `ref_id/offset/limit/keyword`，零暴露 `run_id`）；
   - `RunConfig(max_turns=8, offload_token_threshold=120, max_context_tokens=32_000)`；
   - `Runner` 挂载推荐洋葱链 `[TokenBudgetMiddleware(), OffloadMiddleware(store, tracer=tracer), DoomLoopMiddleware(), CompactionMiddleware(tracer=tracer)]`。
2. **Turn 1 — 触发大输出自动 Offload**：
   - `before_model` 正序执行：`TokenBudgetMiddleware`（无预算上限透传）→ `OffloadMiddleware`（空实现）→ `DoomLoopMiddleware`（空实现）→ `CompactionMiddleware`（总 Token 远低于 `32_000 * 0.75`，跳过）；
   - 模型返回工具调用 `ToolCall(id="call_logs_1", name="fetch_service_logs", arguments_json='{"service":"checkout-api"}')`；
   - `fetch_service_logs` 返回 120 行拼接字符串（仅 L18、L45、L82、L109 含 `ERROR`）；
   - `Runner._apply_tool_output_guardrails` 透传（本场景无工具输出护栏）；
   - `MiddlewareChain.run_after_tool` 逆序执行：`CompactionMiddleware` → `DoomLoopMiddleware`（非 `"Tool error"` 前缀，放行）→ 进入 [OffloadMiddleware.after\_tool](../../src/governance/offload.py#L701-L777)：
     - `"fetch_service_logs" not in self._skip_tool_names`（通过）；
     - `counter = self._get_token_counter("gpt-4o-mini")` 惰性创建 `TiktokenCounter("o200k_base")`；
     - `raw_tokens = counter.count_text(raw_output) = 3509 > threshold(120)` → 触发卸载；
     - 调用 `await self._store.put("demo_step5_offload", "call_logs_1", raw_output)`：
       - `validate_offload_id("demo_step5_offload")` 通过；
       - `_build_safe_ref_id("call_logs_1")` 生成如 `off_call_logs_1_2f196e96`；
       - 工作线程 `_put_sync` 执行四级反链接校验，安全创建 `.../demo_step5_offload/offloads/`，写入 `.off_call_logs_1_2f196e96.tmp` 并 `os.replace` 原子切换为 `off_call_logs_1_2f196e96.txt`；
       - `_build_preview(lines)` 取前 6 行 + `\n... (110 lines omitted) ...\n` + 后 4 行（裁剪在 `800` 字符内）；
       - 返回 `OffloadRef(ref_id="off_call_logs_1_2f196e96", line_count=120, token_count=3509, ...)`；
     - `format_offload_summary` 生成紧凑摘要，实测 `summary_tokens = 376`，`saved_tokens = 3509 - 376 = 3133`；
     - 发射 `context_offload` Trace，将 376 Tokens 摘要写入 `snapshot.messages` 作为 `role="tool"`。
3. **Turn 2 — 首页关键词检索（`offset=1, limit=2, keyword="ERROR"`）**：
   - 模型从摘要提取 `ref_id`，发起 `read_offload_slice(ref_id="off_call_logs_1_2f196e96", offset=1, limit=2, keyword="ERROR")`；
   - 工具内部强制绑定 `ctx.snapshot.run_id == "demo_step5_offload"`，调用 `store.read_slice`；
   - 工作线程 `_read_slice_sync` 流式扫完 120 行：
     - 第 18 行匹配 → 收入 `collected_lines[0] = "L18: ..."`，`first_lineno = 18`，`total_matched = 1`；
     - 第 45 行匹配 → 收入 `collected_lines[1] = "L45: ..."`，`last_lineno = 45`，`total_matched = 2`；
     - 第 82 行匹配 → 因 `len(collected_lines) == 2 >= effective_limit`，置 `stopped_collecting = True, has_more_matches = True`，`total_matched = 3`；
     - 第 109 行匹配 → `stopped_collecting` 为真，仅累加 `total_matched = 4`；
     - 扫至第 120 行结束：`total_lines = 120`, `matched_lines = 4`, `start_line = 18`, `end_line = 45`, `truncated = True`；
   - 工具格式化输出附带下一页提示：`[More lines available: call read_offload_slice(ref_id="...", offset=46, limit=2, keyword='ERROR')]`；
   - 进入 `OffloadMiddleware.after_tool`：命中 `call.name in self._skip_tool_names`（[offload.py#L717-L718](../../src/governance/offload.py#L717-L718)），立即原样透传，**不发生递归卸载**。
4. **Turn 3–4 — 翻页闭环与汇总**：
   - 模型严格遵守翻页不变量发起 `offset=46, limit=2, keyword="ERROR"`，`_read_slice_sync` 返回 L82、L109，`has_more_matches = False`, `truncated = False`, `matched_lines = 4`；
   - Turn 4 模型汇总全部 4 条 `ERROR` 并结束，全过程 `context_offload` 恰好 `1` 次。

---

### 5.2 边界链路一：全量高水位触发压缩 + 冷却期跳过 + Prefix 哈希恒定 + `working_state` 跨多轮无损保留

结合场景 B（[05\_context\_governance.py#L417-L493](../../examples/05_context_governance.py#L417-L493)）与多轮二次压缩单测（[test\_governance.py#L1359-L1444](../../tests/test_governance.py#L1359-L1444)）追踪关键状态迁移：

1. **配置**：`max_context_tokens=2_900`、`compact_high_watermark_ratio=0.75`（触发红线 `2175` Tokens）、`compact_cooldown_turns=3`、`keep_recent_groups=2`、`offload_token_threshold=4_000`（单条报告不卸载）。
2. **Turn 1–4 — 锚点写入与上下文攀升**：
   - Turn 1 执行 `update_working_state`，向 `ctx.snapshot.working_state` 写入 `goal`、`completed_milestones`、`current_step`、`blockers`、`constraints`；
   - Turn 2–4 依次拉取 `B-01`、`B-02`、`B-03(verbose=True)`，每轮 `before_model` 计算全量 Token（含系统指令 + 4 个工具 Schema + `messages`）均 `< 2175`，未触发压缩；同时 `_PrefixAuditingProvider` 记录每轮 `request_messages[0]` SHA-256 均为 `fb628591c83a9aef`。
3. **Turn 5 — 越过 75% 高水位触发首次压缩**：
   - 进入 `CompactionMiddleware.before_model`（`turn_count=5`, `last_compact=-999`）：
     - 冷却校验：`5 - (-999) >= 3` → 通过；
     - `estimate_turn_context_tokens` 算得 `before_tokens = 3275`，水位 `3275 / 2900 = 112.9% >= 75%` → 触发压缩；
     - `group_messages_atomically` 将前 4 轮拆分为 5 个原子组：`[user_init]`、`[asst(ws)+tool(ws)]`、`[asst(B01)+tool(B01)]`、`[asst(B02)+tool(B02)]`、`[asst(B03)+tool(B03)]`；
     - 保留最近 `keep_recent_groups=2` 组（即 `B-02` 与 `B-03` 完整工具配对组），将前 3 组（共 `folded_messages=5` 条消息）送入 `deterministic_rule_summarizer`；
     - `build_anchored_summary_message` 产出单条 `role="user"` 锚定摘要消息（同时包含 `## Working State Anchor` 与 `## Folded History Summary`），原子替换 `ctx.snapshot.messages = [summary_msg, *recent_messages]`；
     - 双向写入 `ctx.last_compact_turn = 5` 与 `ctx.snapshot.last_compact_turn = 5`；
     - 同口径重算 `after_tokens = 2660`（`saved_tokens = 615`），发射 `context_compacted` Trace；
   - 随后 `Runner._call_model_turn` 发送请求，`request_messages[0]` 仍为原始 `Agent.instructions`，SHA-256 依旧为 `fb628591c83a9aef`；本轮继续拉取 `B-04(verbose=True)`。
4. **Turn 6 — 高水位下滞回冷却强制跳过**：
   - 进入 `CompactionMiddleware.before_model`（`turn_count=6`, `last_compact=5`）：
     - 此时全量水位已升至 `132.1%`（远超 `75%`）；
     - 但在 Step 3（[compaction.py#L620](../../src/governance/compaction.py#L620)）命中 `(6 - 5) < 3`，**直接跳过计算与压缩**，保护刚刚建立的 KV Cache 前缀；
   - 最终 6 轮运行结束，`set(auditing_provider.system_hashes) == {"fb628591c83a9aef"}`，`total_compactions == 1`。
5. **延伸至第 2 次压缩（冷却期满后）**：
   - 当轮次推进至 `turn_count >= 8` 再次触发压缩时，前次 `summary_msg` 进入 `middle_messages`；
   - `deterministic_rule_summarizer` 识别 `msg.metadata["compaction_summary"] is True`，调用 `_extract_previous_summary_entries` 仅剥出旧折叠条目（不含旧 `## Working State Anchor` 区块），同时前置保留其中已卸载产物的 `ref_id`；
   - 外层 `build_anchored_summary_message` 依据当前 `ctx.snapshot.working_state` 重新渲染唯一一份 `## Working State Anchor`，实现 `count("## Working State Anchor") == 1`、`count("## Folded History Summary") == 1`，目标、约束与 Offload `ref_id` 经多轮压缩 100% 无损保留。

---

### 5.3 异常链路二：磁盘 `OSError` 内存截断兜底 + 自定义 `Summarizer` 异常降级 + `CancelledError` 零脏写

1. **分支 A — `OffloadMiddleware` 遭遇磁盘只读/满（`OSError`）vs 安全/取消异常**：
   - 进入 [offload.py#L729-L753](../../src/governance/offload.py#L729-L753)，`raw_tokens > threshold` 调用 `await self._store.put(...)`：
     - **若抛出 `OSError("No space left on device")`**：被 `except OSError as exc` 捕获 → 发射 `context_offload_failed` Trace（附 `error_type="OSError"`、`raw_tokens`、`threshold`）→ 拼装 `notice = "[Offload storage error: ...; output truncated in memory]\n"` → 计算 `body_budget = max(1, 1600 - len(notice))` → 调用 `_truncate_head_tail(raw_output, body_budget)` 返回保留头尾标记且总长 `<= 1600` 字符的受控输出，**主 Agent 运行不中断且上下文不被撑爆**；
     - **若抛出 `OffloadPathError` 或 `asyncio.CancelledError`**：先于 `OSError` 被 `except (asyncio.CancelledError, OffloadPathError): raise` 显式放行，绝不静默吞掉路径攻击告警或任务取消信号。
2. **分支 B — 自定义 `Summarizer` 异常降级**：
   - 进入 [compaction.py#L676-L695](../../src/governance/compaction.py#L676-L695)，调用外部异步摘要器 `broken_summarizer` 抛出 `RuntimeError("upstream summarizer 503")`：
     - `except Exception as exc` 捕获并记录 `used_fallback = True`、`fallback_error = "RuntimeError: upstream summarizer 503"`；
     - 立即回退至零外部依赖的 `deterministic_rule_summarizer(...)`；
     - 照常由 `build_anchored_summary_message` 拼接 `working_state` 锚点并原子替换 `snapshot.messages`，在 `context_compacted` Trace 中写入 `summarizer_fallback=True` 与 `fallback_error`，保障高可用。
3. **分支 C — 异步 `Summarizer` 中途收到 `asyncio.CancelledError`（零脏写证明）**：
   - 在 `await maybe_summary` 挂起期间收到取消信号，[compaction.py#L685-L686](../../src/governance/compaction.py#L685-L686) 立即 `raise`；
   - 关键时序观察：**直到 [L713-L715](../../src/governance/compaction.py#L713-L715) 才会改写 `ctx.snapshot.messages`、`ctx.last_compact_turn` 与 `ctx.snapshot.last_compact_turn`**；因此取消传播出 `before_model` 时，原 `snapshot.messages` 内容、顺序与冷却轮次保持 100% 原始状态，无任何半成品消息污染或误刷新冷却状态。

---

## 6. 测试覆盖矩阵与验证实录

### 6.1 AC1–AC6 至 `tests/test_governance.py` 全部 19 项单测映射矩阵

| # | AC 归属 | 测试函数名与精确行号 | 模拟场景 | 验证的核心不变量 |
| :-: | :-: | :--- | :--- | :--- |
| 1 | **AC1** | [test\_ac1\_validate\_offload\_id\_accepts\_valid\_and\_rejects\_malicious](../../tests/test_governance.py#L237-L289) | 8 个合法边界 ID（1 字符、128 字符、`COM0`/`CONSOLE`）vs 31 个恶意 ID（`..`、斜杠、NTFS `:`、`\x00`、`\n`、Windows 保留设备名） | 合法 ID 原样返回；全部 31 个恶意输入均抛 `OffloadPathError` |
| 2 | **AC1** | [test\_ac1\_file\_offload\_store\_constructor\_validation\_and\_protocol](../../tests/test_governance.py#L292-L317) | 正常构造 + 8 组非法 `base_dir` / 负数或零限额参数 | 静态满足 `OffloadStore` Protocol，默认使用 `TiktokenCounter`，非法参数全部立即抛 `ValueError` |
| 3 | **AC1** | [test\_ac1\_put\_atomic\_write\_exact\_counts\_and\_preview\_bounds](../../tests/test_governance.py#L320-L400) | 多行中文日志 + 100 KB 单行 JSON + 超长多行 + 空文本 + 0 行预览 + `monkeypatch os.replace` 抛 `OSError` | 清洗恶意 `tool_call_id`、无残留 `.tmp`、字节/行/Token 精确一致、`len(preview) <= preview_max_chars`、原子替换失败自动清理 `.tmp` |
| 4 | **AC1** | [test\_ac1\_symlink\_and\_reparse\_point\_escape\_blocked](../../tests/test_governance.py#L403-L468) | 真实 OS symlink（若权限允许）+ 四级路径 `Path.is_symlink` mock + Windows `0xA0000003` 重解析点 `os.lstat` mock | `base_dir`/`run_dir`/`offloads_dir`/`target_path` 任意一级命中链接或重解析点一律抛 `OffloadPathError` |
| 5 | **AC1** | [test\_ac1\_read\_slice\_pagination\_keyword\_char\_cap\_and\_errors](../../tests/test_governance.py#L471-L598) | 连续全量翻页 + `limit` 超上限夹紧 + 大小写不敏感关键词翻页 + 越界空页/零匹配 + 单行/多行 `max_slice_chars` 截断 + 非法参数 | 严格满足 `offset = end_line + 1` 无漏无重翻页、精确全局 `matched_lines`、单行超长截断置 `truncated=True`、`ValueError`/`OffloadNotFoundError`/`OffloadPathError` 精确抛出 |
| 6 | **AC1** | [test\_ac1\_non\_blocking\_async\_io\_via\_to\_thread](../../tests/test_governance.py#L601-L647) | `_put_sync`/`_read_slice_sync` 注入 50ms 睡眠 + 并发 10ms 心跳协程 | 工作线程 ID 均不等于主事件循环线程 ID，且阻塞期间心跳协程调度 `>= 3` 次 |
| 7 | **AC2** | [test\_ac2\_offload\_middleware\_threshold\_summary\_and\_trace](../../tests/test_governance.py#L655-L705) | 小输出 / 空输出 / `threshold=0` vs 超阈值 79 行大输出 | 低阈值零落盘零 Trace；超阈值落盘返回规范摘要并发射 `context_offload`（`saved_tokens == raw_tokens - summary_tokens > 0`） |
| 8 | **AC2** | [test\_ac2\_offload\_middleware\_prevents\_recursive\_offload](../../tests/test_governance.py#L708-L727) | `read_offload_slice` 与自定义 `skip_tool_names` 返回远超阈值（20 Tokens）的 99 行输出 | 原样透传、零磁盘目录创建、零 Trace，彻底杜绝递归卸载 |
| 9 | **AC2** | [test\_ac2\_create\_offload\_tools\_schema\_security\_and\_cross\_run\_isolation](../../tests/test_governance.py#L730-L798) | 参数校验 + OpenAI Schema 检查 + Run A 分页夹紧 + 非法参数 + Run B 跨 Run 窃取（直接调用 & 经 `Runner`） | `risk="read_only"`/`idempotency="idempotent"`、Schema 不含 `ctx`/`run_id`、越界 `offset/limit` 抛 `ModelBehaviorError`、Run B 读 Run A 必失败且不泄漏 `secret_A` |
| 10 | **AC2** | [test\_ac2\_offload\_middleware\_oserror\_fallback\_and\_critical\_errors\_propagate](../../tests/test_governance.py#L801-L846) | 注入 `_FaultyStore` 分别抛 `OSError`、`OffloadPathError`、`asyncio.CancelledError` | `OSError` 降级为 `<= 1600` 字符头尾截断文本并发 `context_offload_failed`；后两者原样向上传播 |
| 11 | **AC3** | [test\_ac3\_estimate\_turn\_context\_tokens\_matches\_runner\_with\_dynamic\_prompt\_schema\_and\_handoffs](../../tests/test_governance.py#L863-L975) | 异步 `InstructionsProvider` + 工具 + Handoff + `_AuditReport` 结构化输出 + `Runner` 实跑对比 + `use_native_response_format` 开关对比 | `estimate.total_tokens == model_response.data["local_prompt_estimate"]` 精确相等；零污染 `snapshot.messages`；原生与降级模式分流准确 |
| 12 | **AC3** | [test\_ac3\_full\_watermark\_regression\_triggers\_even\_when\_messages\_alone\_below\_ratio](../../tests/test_governance.py#L978-L1091) | 审计硬伤 3 专项回归：`messages` 自身 `< 35%`，叠加重型动态 System + 2 工具 + Handoff + `output_type` 后总占比 `~85%` vs 提高预算至 `70%` | 85% 精准触发压缩且 `before_tokens == est.total_tokens`；70% 绝不误触发 |
| 13 | **AC4** | [test\_ac4\_cooldown\_hysteresis\_and\_resume\_from\_snapshot\_persistence](../../tests/test_governance.py#L1099-L1182) | 阶段 1（5 轮）首次压缩后冷却跳过 → `resume_from_snapshot` 阶段 2（续聊 3 轮跨越冷却边界）+ 单测双向同步验证 | 两次压缩间隔 `>= compact_cooldown_turns`；冷却状态跨恢复持久化；仅单侧 `ctx.last_compact_turn` 较新也能生效并在触发后双向回写 |
| 14 | **AC4** | [test\_ac4\_immutable\_system\_prefix\_and\_leading\_system\_messages\_preserved](../../tests/test_governance.py#L1185-L1253) | 6 轮多工具运行触发 `>= 2` 次压缩 + 含手动前导 `role="system"` 的独立压缩验证 | 全部 6 轮 `request_messages[0]` SHA-256 100% 相同且中段零 `system` 消息；手动前导 `system` 原对象保留在索引 0 |
| 15 | **AC5** | [test\_ac5\_atomic\_tool\_call\_grouping\_concurrent\_and\_out\_of\_order\_zero\_orphans](../../tests/test_governance.py#L1261-L1356) | 并发多工具配对 + 乱序历史交错 + 保留区头部孤立 `tool` + 单旧摘要重折叠 + 组数不足跳过 | 全部切分点零孤儿 `tool`、零悬空 `tool_calls`；乱序合并为单原子组；孤立 `tool` 移入中段；无效重折叠与少组不刷新 `last_compact_turn` |
| 16 | **AC5** | [test\_ac5\_working\_state\_anchor\_survives\_multi\_round\_compaction\_and\_offload\_ref\_preserved](../../tests/test_governance.py#L1359-L1457) | 全字段 `working_state`（含自定义键/嵌套 dict/空列表）+ 真实落盘 `ref_id` + 连续 2 次压缩 + 超长历史限长 + 构造校验 | 字段渲染顺序确定；2 次压缩后无重复标题、全字段与 `ref_id` 无损保留、可继续 `read_slice` 查回原内容；规则摘要严格 `<= max_summary_chars` |
| 17 | **AC5** | [test\_ac5\_pluggable\_summarizer\_sync\_async\_fallback\_cancel\_and\_concurrency](../../tests/test_governance.py#L1460-L1630) | 同步/异步 `Summarizer` + 试图篡改 `working_state` + 抛 `RuntimeError` 降级 + 抛 `CancelledError` + `cancel_event` / 禁用配置 + 双 Run `asyncio.gather` 并发共享 | 只读深拷贝防篡改；普通异常降级规则摘要器且 Trace 标 `summarizer_fallback=True`；`CancelledError` 零脏写；并发双 Run 零串扰 |
| 18 | **AC6** | [test\_ac6\_full\_middleware\_stack\_redaction\_doom\_loop\_and\_budget\_order](../../tests/test_governance.py#L1638-L1808) | 推荐 4 层洋葱装配 + `ToolOutputGuardrail` 全栈联调（3 子验证：明文密钥脱敏落盘、超大连续报错熔断、预算超限短路压缩） | 磁盘与摘要零明文密钥；前 2 次报错卸载、第 3 次报错先被 `DoomLoopMiddleware` 熔断且 `active_run_count == 0`；超预算时 `summarizer_calls == 0` |
| 19 | **AC6** | [test\_ac6\_governance\_public\_exports\_and\_exception\_hierarchy](../../tests/test_governance.py#L1811-L1838) | 导入 `src.governance` 检查 `__all__`、异常继承与摘要角色 | 全部 18 个 Step 5 公开符号完整导出，`OffloadPathError`/`OffloadNotFoundError` 继承 `OffloadError`，摘要消息 `role == "user"` |

### 6.2 质量门禁与端到端实测验证实录

全部命令均在仓库根目录 `D:\Open-agent\Open-agent` 的 `.venv` 虚拟环境（Python 3.12.8、pytest 9.2.0）中实测执行：

| 验证项 | 执行命令 | 实测结果 |
| :--- | :--- | :--- |
| Step 5 专项单测 | `.\.venv\Scripts\pytest.exe tests/test_governance.py -v` | **`19 passed in 0.61s`**（AC1–AC6 全部绿灯） |
| 仓库全量回归测试 | `.\.venv\Scripts\pytest.exe -q` | **`242 passed, 1 skipped in 11.51s`**（1 项 skipped 为 Docker Desktop 未启动时的沙箱真机用例） |
| 严格静态类型检查 | `.\.venv\Scripts\mypy.exe src` | **`Success: no issues found in 36 source files`** |
| 代码风格与静态规范 | `.\.venv\Scripts\ruff.exe check src tests examples` | **`All checks passed!`** |
| 离线端到端示例 | `.\.venv\Scripts\python.exe examples/05_context_governance.py --offline` | **退出码 `0`**，全部 9 条内置断言通过 |

`examples/05_context_governance.py --offline` 实测关键输出摘录：

```text
=== Scenario A: Automatic Offload + Paginated Keyword Slice Retrieval ===
  Status          : completed (turns=4)
  Offload Event   : ref_id=off_call_logs_1_2f196e96 lines=120 raw_tokens=3509 -> summary_tokens=376 (saved=3133)
  No Recursion    : context_offload_count=1 (read_offload_slice skipped)
  Final Output    : Located all 4 ERROR entries in offloaded artifact off_call_logs_1_2f196e96: L18 (payment_gateway timeout), L45 (db_pool exhausted), L82 (ledger-rpc 503), and L109 (circuit_breaker opened).

=== Scenario B: Full-Context Watermark Compaction + Cooldown + Immutable Prefix ===
  Status          : completed (turns=6)
  Compaction Evt  : turn=5 before_tokens=3275 -> after_tokens=2660 (saved=615, folded_messages=5)
  Cooldown Check  : last_compact_turn=5, turn6_ratio=132.1% (>= 75% skipped by cooldown), total_compactions=1
  System Prefix   : sha256_prefix=fb628591c83a9aef identical across all 6 turns
  Working State   : {"goal": "Complete multi-batch billing anomaly audit without losing constraints", "completed_milestones": ["initialized_audit_scope"], "current_step": "audit-batches", "blockers": ["Awaiting final ledger parity verification"], "constraints": ["Never drop audit trail IDs", "Keep system prompt immutable"]}
  Final Output    : Audit complete across B-01..B-04 with working_state constraints preserved and system prompt prefix unchanged.

=== Trace Summary ===
  Stats           : {'total_events': 34, 'event_counts': {'run_start': 2, 'turn_start': 10, 'model_response': 10, 'context_offload': 1, 'tool_call': 8, 'run_end': 2, 'context_compacted': 1}, 'prompt_tokens': 4810, 'completion_tokens': 230, 'prompt_cache_hit_tokens': 2850, 'prompt_cache_hit_rate': 0.5925}
  Trace JSONL     : .runtime_data\examples\step5\step5_trace.jsonl
```

---

## 7. 人工 Review 检查清单与断点建议

以下 8 条高价值核查点建议在人工 Code Review 或单步调试时优先落断点检查，既能把关生产边界，也能加深对底层不变量的理解：

1. **核查点 1 — `CompactionMiddleware` 与 `Runner` 的 `include_strict_tool_flag` 与 `token_counter_factory` 是否对齐**
   - **风险**：若 `Runner` 开启了 `include_strict_tool_flag=True` 或注入了共享 EWMA 校准的 `token_counter_factory`，而 `CompactionMiddleware` / `OffloadMiddleware` 仍用默认构造，会导致全量水位估算与 `Runner._call_model_turn` 产生系统性偏差（尤其是 DeepSeek/Claude 等走 `ApiCalibratedCounter` 的非 OpenAI 模型）。
   - **建议断点**：[src/governance/compaction.py#L116-L123](../../src/governance/compaction.py#L116-L123)、[src/governance/compaction.py#L575-L583](../../src/governance/compaction.py#L575-L583) 与 [src/governance/offload.py#L691-L699](../../src/governance/offload.py#L691-L699)。

2. **核查点 2 — 推荐洋葱装配顺序一旦写反引发的静默安全/熔断失效**
   - **风险**：如果误将 `OffloadMiddleware` 写在 `DoomLoopMiddleware` 之后（内层），则 `after_tool` 逆序执行时 `OffloadMiddleware` 会先把超长 `"Tool error (...)"` 替换成 `"[Offloaded large output ...]"`，导致 `DoomLoopMiddleware` 无法识别 `"Tool error"` 前缀而错过连续报错熔断；如果把 `CompactionMiddleware` 写在 `TokenBudgetMiddleware` 之前，则会先白跑昂贵的自定义 LLM 摘要器再被预算熔断。
   - **建议断点**：[src/core/hooks.py#L171-L185](../../src/core/hooks.py#L171-L185) 与 [tests/test\_governance.py#L1731-L1761](../../tests/test_governance.py#L1731-L1761)。

3. **核查点 3 — 单行超长文本（如 100 KB 压缩 JSON）被 `max_slice_chars` 截断后的翻页语义**
   - **观察点**：当第 1 行本身超过 `max_slice_chars` 时，[offload.py#L537-L545](../../src/governance/offload.py#L537-L545) 会截断该行至 `max_slice_chars` 并置 `last_lineno = 1, truncated = True`。此时 `read_offload_slice` 给出的下一页提示是 `offset = end_line + 1 = 2`（[offload.py#L864-L870](../../src/governance/offload.py#L864-L870)）。如果文件只有 1 行（`total_lines == 1`），模型按提示翻到 `offset=2` 会得到空页，而该超长单行的后半部分无法通过按行 `offset` 继续读出（这是行级切片协议的刻意取舍，复杂单行 JSON 应借沙箱脚本解析）。Review 时需确认业务侧是否接受该语义边界。
   - **建议断点**：[src/governance/offload.py#L531-L550](../../src/governance/offload.py#L531-L550) 与 [src/governance/offload.py#L864-L871](../../src/governance/offload.py#L864-L871)。

4. **核查点 4 — `_read_slice_sync` 全文件扫描统计 `total_lines` / `matched_lines` 的延迟特征**
   - **观察点**：即使本页已收满 20 行，`_read_slice_sync` 仍会流式读完文件余下部分以返回精确 `total_lines` 与全文件 `matched_lines`（[offload.py#L499-L526](../../src/governance/offload.py#L499-L526)）。因为运行在 `asyncio.to_thread` 中不阻塞事件循环，对数 MB 级日志延迟在毫秒级；但若未来某个工具一次落盘数百 MB 文件，需评估是否在上游限制单次落盘体积或引入行数缓存索引。
   - **建议断点**：[src/governance/offload.py#L502-L526](../../src/governance/offload.py#L502-L526)。

5. **核查点 5 — `FileOffloadStore.token_counter` 与 `OffloadMiddleware._token_counter` 计量口径差异**
   - **观察点**：`OffloadRef.token_count` 由 `FileOffloadStore._token_counter`（默认 `TiktokenCounter("o200k_base")`）计算，而 `OffloadMiddleware` 发射的 `context_offload` Trace 中的 `raw_tokens` 由按 `ctx.agent.model` 选取的 `self._get_token_counter(ctx.agent.model)` 计算。当使用非 `o200k_base` 编码模型时，摘要正文中的 `token_count` 与 Trace 中的 `raw_tokens` 可能存在小幅差异；如需完全一致，建议将同一模型匹配的 `TokenCounter` 同时注入两者。
   - **建议断点**：[src/governance/offload.py#L424](../../src/governance/offload.py#L424) 与 [src/governance/offload.py#L724-L775](../../src/governance/offload.py#L724-L775)。

6. **核查点 6 — 极短中段消息 + 庞大 `working_state` 下压缩出现 `saved_tokens == 0` 的边界**
   - **观察点**：如果中段只有几条极短消息（如 60 Tokens），但 `ctx.snapshot.working_state` 非常庞大（如 400 Tokens），压缩替换后 `after_tokens` 可能反而大于 `before_tokens`（此时 `saved_tokens = max(0, before_tokens - after_tokens) == 0`，[compaction.py#L727](../../src/governance/compaction.py#L727)），但 `last_compact_turn` 仍会被更新进入冷却期。Review 时应检查业务写入 `working_state` 的体积纪律（仅放高信噪比结构化进度，切忌把大段原文塞进 `working_state`）。
   - **建议断点**：[src/governance/compaction.py#L704-L728](../../src/governance/compaction.py#L704-L728)。

7. **核查点 7 — `working_state` 含不可深拷贝对象时 `copy.deepcopy` 的行为边界**
   - **风险**：[compaction.py#L672-L674](../../src/governance/compaction.py#L672-L674) 执行 `copy.deepcopy(dict(ctx.snapshot.working_state))` 以防止自定义 `Summarizer` 篡改嵌套容器。ADR-001 要求 `RunSnapshot.working_state` 严格为可 JSON 序列化数据（天然可 `deepcopy`），但若业务工具不慎将句柄、锁或生成器塞入 `working_state`，此处会先于 `try` 块抛出 `TypeError`。核查工具层应确保只写入纯 JSON 兼容类型。
   - **建议断点**：[src/governance/compaction.py#L671-L675](../../src/governance/compaction.py#L671-L675)。

8. **核查点 8 — `group_messages_atomically` 乱序合并与孤立 `tool` 清理对外部历史回放的兼容性**
   - **核查要点**：确认当外部异常历史中 `assistant(c1, c2)` 后穿插了一条 `user` 消息再出现 `tool(c2)` 时，[compaction.py#L239-L250](../../src/governance/compaction.py#L239-L250) 不仅合并了 `groups[target_idx:]`，还正确把被吞并区间里**所有** `existing_idx >= target_idx` 的 `tool_call_id` 索引同步回写为 `target_idx`，防止后续再有配对 `tool` 抵达时出现 `IndexError`；同时核查 [compaction.py#L654-L655](../../src/governance/compaction.py#L654-L655) 中 `len(recent_groups) > 1` 守卫不会把 `recent_groups` 掏空。
   - **建议断点**：[src/governance/compaction.py#L239-L254](../../src/governance/compaction.py#L239-L254) 与 [src/governance/compaction.py#L650-L665](../../src/governance/compaction.py#L650-L665)。
