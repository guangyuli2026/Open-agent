# Step 6 代码深度 Review 文档：SQLite 双检查点 WAL 崩溃续跑、多轮续聊与轻量反循环论证 Eval 套件

- **Review 范围**：Step 6 最终定稿全部源码、规格书、离线端到端示例与 23 项验收测试
- **关联规格书**：[step6_spec.md](../../docs/specs/step6_spec.md)
- **核心架构红线核验**：零新增第三方依赖（未改 `pyproject.toml`，持久化仅用 Python 3.12 标准库 `sqlite3`）；冻结契约文件（[types.py](../../src/core/types.py)、[protocols.py](../../src/core/protocols.py)、`src/core/exceptions.py`、`src/core/trace.py`）零改动；`Runner` 仅依赖 `SessionStore` Protocol 与纯函数规划器 `src/governance/recovery.py`，彻底解耦具体 SQLite 实现。

---

## 1. 阶段目标与架构全景

Step 6 是 Open-Agent 核心运行时演进的收官闭环阶段，在既有 Step 1–Step 5 能力之上补齐最后两块生产级基础设施：

1. **步级双检查点持久化与防重放 WAL 崩溃续跑（`src/governance/wal_store.py` + `src/governance/recovery.py` + `src/core/runner.py` 最小增量）**：
   - 将 Step 1 冻结的 `SessionStore` Protocol（[protocols.py](../../src/core/protocols.py#L144-L168)）落地为零第三方依赖的 `SqliteSessionStore`；
   - 修复审计硬伤 1：在 `Runner` 执行主循环中严格落实 **初始检查点 → Pre-tool Checkpoint → 即时工具级 WAL（`PENDING -> SUCCEEDED/FAILED/BLOCKED`，后置脱敏/Offload 同步 `offload_ref_id`）→ Post-turn / Paused / Terminal Checkpoint**；
   - 提供统一持久化恢复入口 `Runner.resume()` 与 `Runner.resume_streamed()`，一次收口 **Branch A（`completed` 跨实例多轮续聊）**、**Branch B（`paused` HITL/UNCERTAIN 分步裁决与 WAL 同步）**、**Branch C（`running` 崩溃中段续跑：已成回放、幂等补跑、非幂等防重放双策略 `pause` / `inspect` 与后续非幂等延后保护）**。
2. **轻量、反循环论证的离线/在线 Eval 回归套件（`src/evals/`）**：
   - 通过透明装饰器 `RecordingModelProvider` 捕获真实发往上游的序列化请求（复用 `src/providers/openai_compat._serialize_message`），基于逐字符最长公共前缀（LCP）计算跨轮真实 `prefix_match_ratio` 与 `system_prefix_stable`，彻底杜绝离线 Mock 写死 `prompt_cache_hit_tokens` 自证缓存友好的循环论证；
   - 内置覆盖 Step 1–Step 6 六大工程能力的确定性回归套件，输出五大核心汇总指标并支持 JSON / Markdown 报告一键导出。

### 1.1 与前序步骤的控制流与数据流关系

- **承接 Step 1（Streaming / Provider / 冻结契约）**：`SqliteSessionStore` 完整实现 `SessionStore` Protocol 且无损序列化 `RunSnapshot` 全部 18 个字段（含 `ToolCall.extra_content` 如 Gemini `thought_signature` 与 `Message.metadata["reasoning_content"]`）；`RecordingModelProvider` 实现 `ModelProvider` Protocol 并复用 `_serialize_message`。
- **承接 Step 2（Runner / Handoff / HITL）**：`Runner.resume()` 复用 `_validate_resume_request` 与 `_execute_resume`，通过 `resolve_active_agent` 按 `agent_registry` 或 `handoffs` 图 BFS 反查多跳交接后的 `active_agent`，并将 `PendingApproval.kind="uncertain_recovery"` 统一融入既有 HITL 审批闭环。
- **承接 Step 3（四层 Guardrails / Middleware 洋葱模型）**：`tool_guardrails` 硬阻断写入 `BLOCKED` WAL；`tool_output_guardrails` 脱敏/拦截与 `after_tool` 中间件改写后的正文同步回写 WAL；所有退出路径（含突发 `BaseException` 崩溃与 `CancelledError`）均在 `finally` 中可靠执行 `cleanup_run(snapshot.run_id)`。
- **承接 Step 5（Offload & Cache-Aware Compaction）**：工具输出触发 `OffloadMiddleware` 后，`extract_offload_ref_id` 提取 `off_...` 引用写入 WAL 的 `offload_ref_id` 列；`snapshot.last_compact_turn` 与 `snapshot.working_state` 随双检查点持久化并在跨实例续聊与崩溃恢复后无损延续；`CompactionMiddleware` 与 `OffloadMiddleware` 的真实收益均纳入默认 6 场景 Eval 回归。

### 1.2 双检查点 WAL 状态机与 `Runner.resume()` 三分支恢复全景图

```mermaid
flowchart TD
    Start["Runner.run / run_streamed"] --> InitCP["初始检查点: save_snapshot(status=running, turn=0)"]
    InitCP --> LoopStart["进入 _execute_loop 轮次循环"]
    LoopStart --> ModelCall["输入护栏 -> before_model -> 模型流 -> usage累加 -> after_model"]
    ModelCall --> AppendAsst["snapshot.messages.append(assistant_msg)"]
    AppendAsst --> HasTools{"response.tool_calls 非空?"}

    HasTools -- 否 --> FinalCheck["结构化校验(重试落盘) -> 输出护栏 -> status=completed/tripped/failed"]
    FinalCheck --> TermCP["检查点 3: Terminal Checkpoint 落盘"]

    HasTools -- 是 --> PreToolCP["检查点 1: Pre-tool Checkpoint 落盘(status=running)"]
    PreToolCP --> Stage1["阶段 1 预处理: before_tool + tool_guardrails"]
    Stage1 --> Blocked["硬阻断 -> WAL: PENDING -> BLOCKED"]
    Stage1 --> PausedG["action=pause -> 收集 PendingApproval(不写WAL)"]
    Stage1 --> Stage2["阶段 2 分级执行: read_only 并发 / 非只读串行"]

    Stage2 --> WalPending["执行前原子写入 WAL: state=PENDING"]
    WalPending --> Invoke["执行 _invoke_tool_with_timeout"]
    Invoke -- "突发 BaseException(进程骤停)" --> CrashStop["原样上抛(不覆写 failed), 保留 Pre-tool + PENDING WAL"]
    Invoke -- "正常/受控错误/超时" --> WalCommit["即时提交 WAL: SUCCEEDED 或 FAILED"]
    WalCommit --> Stage3["阶段 3 后置治理: tool_output_guardrails -> after_tool(脱敏/Offload)"]
    Stage3 --> WalSync{"output 变更或含 offload_ref_id?"}
    WalSync -- 是 --> WalSyncWrite["二次更新 WAL: 最终 result_text + offload_ref_id"]
    WalSync -- 否 --> AppendToolMsg["按 0..N-1 原序追加 role=tool 消息"]
    WalSyncWrite --> AppendToolMsg
    Blocked --> AppendToolMsg

    AppendToolMsg --> NextDecision{"_NextStep 决策"}
    NextDecision -- "_NextStepPaused" --> PausedCP["检查点 3: Paused Checkpoint(status=paused)"]
    NextDecision -- "_NextStepHandoff / RunAgain" --> PostTurnCP["检查点 2: Post-turn Checkpoint 落盘"]
    PostTurnCP --> LoopStart

    CancelErr["asyncio.CancelledError"] --> ShieldCP["asyncio.shield 尽力落盘 status=cancelled 后原样传播"]

    ResumeEntry["Runner.resume / resume_streamed(run_id)"] --> LoadValidate["加载最新快照 + Fail-Fast 校验 + resolve_active_agent"]
    LoadValidate --> Branch{"snapshot.status 分流"}

    Branch -- "completed (分支 A: 多轮续聊)" --> BranchA["追加 user_input -> status=running -> 落盘 -> _execute_loop(含输入护栏)"]
    Branch -- "paused (分支 B: HITL/UNCERTAIN 裁决)" --> BranchB["按序结清 approve(先查WAL防重放)/reject(BLOCKED)/provide_result(SUCCEEDED)"]
    BranchB --> PartialCheck{"仍有未裁决项?"}
    PartialCheck -- 是 --> PartialSave["保持 status=paused 落盘返回(零模型调用)"]
    PartialCheck -- 否 --> AllResolved["切回 running 落盘 -> _execute_loop"]

    Branch -- "running (分支 C: 崩溃中段续跑)" --> UnpairedCheck{"find_unpaired_assistant_turn"}
    UnpairedCheck -- "None(流中或Post-turn崩溃)" --> LoopStart
    UnpairedCheck -- "存在未配对 assistant(tool_calls)" --> PlanRec["plan_crashed_turn_recovery(纯函数规划)"]
    PlanRec --> ActReplay["SUCCEEDED/FAILED/BLOCKED -> replay_wal(零重跑)"]
    PlanRec --> ActRerun["幂等或无前置UNCERTAIN -> rerun(补跑并更新WAL)"]
    PlanRec --> ActUncertain{"非幂等 PENDING/UNCERTAIN"}
    ActUncertain -- "policy=pause" --> ActPause["WAL置UNCERTAIN + PendingApproval(uncertain_recovery) -> paused落盘"]
    ActUncertain -- "policy=inspect" --> ActInspect["WAL置UNCERTAIN + 注入防重放警告 -> 推迟同轮未启动非幂等 -> _execute_loop"]
```

### 1.3 反循环论证 Eval 回归架构图

```mermaid
flowchart LR
    Suite["build_default_eval_suite (6 个核心场景)"] --> Runner["EvalRunner.run_suite (串行执行 + 单用例异常隔离)"]
    Env["create_online_provider_from_env (可选 .env 在线模式)"] -. "mode=online" .-> Runner

    Runner --> CaseExec["单个 EvalCase 执行器"]
    CaseExec --> RecProv["RecordingModelProvider (透明 ModelProvider 装饰器)"]
    RecProv --> Inner["离线 _ScriptedEvalProvider 或 在线 OpenAICompatibleProvider"]

    RecProv --> Ser["serialize_request_for_prefix (复用 _serialize_message)"]
    Ser --> ReqLog["RecordedModelRequest 序列 (system_content + canonical_prompt)"]
    Tracer["JsonlTracer (提取 model_response 对应 agent_names)"] --> PrefixCalc["compute_prefix_match_metrics (逐字符 LCP 计算)"]
    ReqLog --> PrefixCalc
    PrefixCalc --> CaseRes["EvalCaseResult (真实 prefix_match_ratio + system_prefix_stable)"]

    CaseRes --> Summary["EvalSuiteSummary (任务成功率/护栏拦截率/前缀稳定率/Offload省Token率/WAL恢复率)"]
    Summary --> Report["EvalReport (to_dict / to_json / to_markdown)"]
    Report --> Export["export_report_json & export_report_markdown"]
```

### 1.4 Turn 2 串行工具中途崩溃与跨进程双策略恢复时序图

```mermaid
sequenceDiagram
    autonumber
    participant Proc1 as "进程 1: Runner + SqliteSessionStore"
    participant DB as "SQLite (WAL 模式)"
    participant T1 as "工具 c1 (non_idempotent)"
    participant T2 as "工具 c2 (non_idempotent)"
    participant Proc2 as "进程 2: 新建 Store + Runner"

    Proc1->>DB: "save_snapshot(Turn 2 Pre-tool Checkpoint, status=running)"
    Proc1->>DB: "record_tool_pending(c1, state=PENDING)"
    Proc1->>T1: "调用 c1(item=SKU-7)"
    T1-->>Proc1: "返回 reserved:SKU-7"
    Proc1->>DB: "update_tool_state(c1, state=SUCCEEDED, result_text=reserved:SKU-7)"
    Proc1->>DB: "record_tool_pending(c2, state=PENDING)"
    Proc1->>T2: "调用 c2(item=SKU-7)"
    T2--xProc1: "抛出 _SimulatedCrash (模拟 SIGKILL/断电)"
    Note over Proc1,DB: "严禁捕获覆写 failed; DB 忠实保留 Turn 2 Pre-tool(running), c1=SUCCEEDED, c2=PENDING"

    Proc2->>DB: "load_latest_snapshot(run_id) -> Turn 2 Pre-tool(running)"
    Proc2->>DB: "list_turn_tool_records(run_id, 2) -> [c1=SUCCEEDED, c2=PENDING]"
    Note over Proc2: "plan_crashed_turn_recovery 判定: c1=replay_wal (零重跑), c2=uncertain_pause 或 uncertain_inspect"

    alt "策略 A: resume_uncertain_policy = pause"
        Proc2->>DB: "update_tool_state(c2, state=UNCERTAIN)"
        Proc2->>DB: "save_snapshot(status=paused, pending=[c2(uncertain_recovery)], messages含c1回放)"
        Note over Proc2: "人工核查外部账本后传入 ApprovalResolution(provide_result/reject/approve)"
        Proc2->>DB: "更新 c2 WAL (SUCCEEDED/BLOCKED) 并切回 running 继续 Turn 3 完成"
    else "策略 B: resume_uncertain_policy = inspect"
        Proc2->>DB: "update_tool_state(c2, state=UNCERTAIN, result_text=防重放警告)"
        Proc2->>DB: "save_snapshot(Post-turn, messages含c1回放+c2禁止盲目重放警告)"
        Proc2->>Proc2: "进入 Turn 3 模型推理 -> 模型调用只读查验工具 -> 零重放完成"
    end
```

---

## 2. 核心设计决策与工程权衡（Why）

| 序号 | 设计决策 | 借鉴来源与针对的生产坑点 | 工程权衡与裁剪取舍 |
| :-: | :--- | :--- | :--- |
| 1 | **双检查点持久化（Pre-tool + Post-turn + Terminal）且突发 `BaseException` 不覆写 `failed`** | 修复前序架构审计硬伤 1。若只在每轮末尾保存单检查点，一旦工具执行期间进程被 `SIGKILL`/OOM 杀掉，磁盘上仅剩上一轮快照，重启后模型会重新推理并发起全新 `tool_call_id`，导致前序已落库 WAL 主键完全失配、重复扣款。 | 在 `assistant_msg` 入历史后、派发任何工具前立即落盘 Pre-tool Checkpoint（[runner.py](../../src/core/runner.py#L2607-L2609)）；同时只对受控异常写 `failed`/`tripped`/`cancelled`，对未捕获 `BaseException` 放行上抛（仍由外层 `finally` 执行 `cleanup_run` 防泄漏），让重启后数据库忠实停留在 `status="running"` + 未配对尾部现场。 |
| 2 | **同轮单工具即时提交 WAL + Stage 3 脱敏/Offload 后二次同步** | 若等整批工具执行完统一提交 WAL，当同轮串行工具 `[c1, c2]` 在 `c2` 中途崩溃时，已成功执行的 `c1` 在 DB 中仍停留在 `PENDING`，重启后会被误判为 `UNCERTAIN`。反之，若只在 Stage 2 提交原始输出，则 `OffloadMiddleware` 卸载后的摘要与 `offload_ref_id` 或 `tool_output_guardrails` 脱敏结果在回放时会丢失，甚至泄露未脱敏原文。 | 在 `_exec_slot` 工具返回瞬间立即 `update_tool_state(SUCCEEDED/FAILED, result_text=output)`（[runner.py](../../src/core/runner.py#L3544-L3548)）；随后在 Stage 3 后置治理完成后，仅当 `output != raw_output or ref_id is not None` 时才二次覆盖 WAL 并写入 `offload_ref_id`（[runner.py](../../src/core/runner.py#L3634-L3640)），兼顾崩溃即时性与脱敏/卸载一致性。 |
| 3 | **零依赖标准库 `sqlite3` + 单连接 `check_same_thread=False` + 实例级 `asyncio.Lock` + `asyncio.to_thread` + WAL/busy_timeout** | 借鉴轻量单机 Agent 引擎（对比重型 ORM/PostgreSQL）并规避三大生产坑点：① 并发 `read_only` 工具或并发多 Run 共享多连接写 SQLite 极易触发 `sqlite3.OperationalError: database is locked`；② 直接在协程内调同步 `sqlite3` 会阻塞事件循环；③ Python 线程池复用不同线程操作默认连接会触发 `ProgrammingError`；④ Windows 下未显式 `close()` 会导致临时 `-wal`/`-shm`/`.db` 文件删除报 `WinError 32`。 | 严守零新依赖红线，不引 `aiosqlite` / `sqlalchemy`；单连接 + `_lock` 串行化确保任一时刻至多一个工作线程访问连接；`PRAGMA journal_mode=WAL` + `busy_timeout=5000` + `foreign_keys=ON` 保障多进程读并发与锁容忍；`aclose()` / `__aexit__` 在锁内可靠关连接（[wal_store.py](../../src/governance/wal_store.py#L464-L509)）。牺牲了单实例内的多线程并行写吞吐，换取单机 100% 零锁冲突与零依赖简洁性；分布式场景可通过实现冻结的 `SessionStore` Protocol 无缝替换。 |
| 4 | **非幂等崩溃双策略（`pause` / `inspect`）+ `defer_after_uncertain` 副作用传播保护 + Branch B `approve` 复查 WAL** | 借鉴分布式事务 Saga/人工兜底与 `openai-agents` HITL 思路。非幂等工具（扣款、发邮件、写库）停留在 `PENDING` 时，系统在物理上不可能判定外部副作用是否已发生：自动重跑=双倍扣款，静默吞掉=业务断裂。此外，若同轮存在 `[step1_reserve(SUCCEEDED), step2_charge(PENDING->CRASH), step3_notify(未启动)]`，盲目在恢复时先跑 `step3_notify` 会把未确认成功的账单通知给客户。 | `plan_crashed_turn_recovery` 先做第一遍预扫描计算 `has_uncertain`（[recovery.py](../../src/governance/recovery.py#L288-L299)），将同轮尚未启动的非幂等工具归为 `defer_after_uncertain`；对 `UNCERTAIN` 本身提供金融级严控 `pause`（复用 `PendingApproval(kind="uncertain_recovery")`）与自主查验 `inspect`（注入含 `DO NOT blindly re-execute` 的警告消息）。同时 Branch B 处理 `approve` 前先查 WAL，若已是终态直接回放，彻底堵死“写完 WAL 后存快照前二次崩溃”的重复执行漏洞（[runner.py](../../src/core/runner.py#L1309-L1358)）。 |
| 5 | **`asyncio.CancelledError` 使用 `asyncio.shield` 尽力持久化，绝不掩盖取消信号** | 生产中用户主动取消或上游超时取消协程时，若在 `except asyncio.CancelledError:` 直接 `await save_snapshot`，第二次取消可能打断落盘，而落盘过程中的 DB 异常又绝不能吞掉原始 `CancelledError`。 | 抽取 `_save_cancelled_snapshot_best_effort`（[runner.py](../../src/core/runner.py#L483-L488)），以 `with contextlib.suppress(Exception, asyncio.CancelledError): await asyncio.shield(...)` 尽力落盘 `status="cancelled"` 后原样 `raise`，严格保持 asyncio 取消契约。 |
| 6 | **离线 Eval 基于真实序列化请求计算 `prefix_match_ratio`（杜绝循环论证）+ `.env` 显式隔离** | 采纳架构审计第 7 点。很多评测框架用离线 Mock 写死 `prompt_cache_hit_tokens` 来“证明”自家 Prompt Cache 命中率高，这是典型的循环论证——哪怕 System Prompt 每轮都在拼接动态时间戳，测试依然绿灯。另一个测试坑点是 `create_online_provider_from_env()` 若无条件调用 `load_dotenv()`，开发者本地的 `.env` 会污染单测 `monkeypatch.delenv`。 | `RecordingModelProvider` 拦截真实传入的 `messages` 与 `tools`，复用 `openai_compat._serialize_message` 构造规范化串 `canonical_prompt`（[runner.py](../../src/evals/runner.py#L39-L68)），`compute_prefix_match_metrics` 完全不读 `prompt_cache_hit_tokens`，直接以相邻同 Agent 请求的 LCP 比率量化真实前缀稳定度；`create_online_provider_from_env` 仅在显式传入 `dotenv_path` 时加载文件（[runner.py](../../src/evals/runner.py#L222-L260)），CLI 示例则由外层 `examples/06_wal_resume_and_eval.py` 按 `--online` 加载 `.env`。 |

---

## 3. 文件变更地图与推荐阅读顺序

### 3.1 文件变更总览表

| 文件路径 | 变更类型 | 总行数 | 核心职责 |
| :--- | :---: | :---: | :--- |
| [step6_spec.md](../../docs/specs/step6_spec.md#L1-L857) | 规格文档 | 857 | Step 6 精确接口契约、双检查点时序、三分支恢复状态机与 AC1–AC6 验收标准 |
| [wal_store.py](../../src/governance/wal_store.py#L1-L737) | **新增** | 737 | `SessionStoreError`、18 字段无损 JSON 序列化、`SqliteSessionStore`（标准库 `sqlite3` + WAL + 单锁串行 `to_thread`） |
| [recovery.py](../../src/governance/recovery.py#L1-L415) | **新增** | 415 | 纯逻辑无副作用 WAL 键生成、`resolve_active_agent` BFS、`find_unpaired_assistant_turn` 与 `plan_crashed_turn_recovery` |
| [governance/__init__.py](../../src/governance/__init__.py#L1-L90) | **修改** | 90 | 统一公开导出 Step 5（Offload/Compaction）与 Step 6（`wal_store`/`recovery`）全部 34 个符号 |
| [core/runner.py](../../src/core/runner.py#L1-L3681) | **增量修改** | 3681 | 接入可选 `session_store`、双检查点与即时 WAL、取消 `shield` 落盘、`resume()`/`resume_streamed()` 三分支恢复 |
| [evals/types.py](../../src/evals/types.py#L1-L211) | **新增** | 211 | `RecordedModelRequest`、`EvalCaseResult`、`EvalSuiteSummary`、`EvalReport`（JSON/Markdown 导出）与 `EvalCase` |
| [evals/runner.py](../../src/evals/runner.py#L1-L387) | **新增** | 387 | `serialize_request_for_prefix`、`compute_prefix_match_metrics`、`RecordingModelProvider`、`EvalRunner`、在线工厂与导出函数 |
| [evals/suites.py](../../src/evals/suites.py#L1-L805) | **新增** | 805 | 内置 6 个核心回归场景与 `build_default_eval_suite()`（100% 离线确定性通过，兼容在线模式） |
| [evals/__init__.py](../../src/evals/__init__.py#L1-L51) | **新增** | 51 | `src/evals` 统一公开导出入口（17 个符号） |
| [06_wal_resume_and_eval.py](../../examples/06_wal_resume_and_eval.py#L1-L413) | **新增** | 413 | 零 API Key 一键演示 WAL `pause`/`inspect` 双策略恢复、跨实例多轮续聊与 6 场景 Eval 回归 |
| [test_wal_and_eval.py](../../tests/test_wal_and_eval.py#L1-L2018) | **新增** | 2018 | 覆盖 AC1–AC6 及并发、取消、循环图、防循环论证反证等 23 项全量离线验收测试 |

### 3.2 推荐 6 步阅读路线（附核心符号精确行号链接）

1. **第 1 站：回顾冻结契约（零改动锚点）**
   - `SessionStore` Protocol：[protocols.py](../../src/core/protocols.py#L144-L168)
   - `ToolExecutionRecord` / `RunConfig` / `RunSnapshot`（18 字段）：[types.py](../../src/core/types.py#L169-L229)
2. **第 2 站：精读持久化底层（`src/governance/wal_store.py`）**
   - 常量白名单与 DDL：[wal_store.py](../../src/governance/wal_store.py#L43-L95)
   - 18 字段编解码：[serialize_snapshot](../../src/governance/wal_store.py#L243-L279) / [deserialize_snapshot](../../src/governance/wal_store.py#L282-L373)
   - 核心存储类：[SqliteSessionStore](../../src/governance/wal_store.py#L398-L737)（重点看 [_ensure_ready_sync](../../src/governance/wal_store.py#L474-L497)、[_run_serialized](../../src/governance/wal_store.py#L499-L509)、[record_tool_pending](../../src/governance/wal_store.py#L565-L606)、[update_tool_state](../../src/governance/wal_store.py#L608-L657)）
3. **第 3 站：精读纯函数恢复规划器（`src/governance/recovery.py`）**
   - 恢复动作模型：[ToolRecoveryAction](../../src/governance/recovery.py#L61-L86) / [TurnRecoveryPlan](../../src/governance/recovery.py#L88-L100)
   - 核心算法：[extract_offload_ref_id](../../src/governance/recovery.py#L117-L133)、[resolve_active_agent](../../src/governance/recovery.py#L136-L169)、[find_unpaired_assistant_turn](../../src/governance/recovery.py#L172-L205)、[plan_crashed_turn_recovery](../../src/governance/recovery.py#L261-L415)
4. **第 4 站：精读引擎集成点（`src/core/runner.py` Step 6 增量）**
   - 持久化辅助：[Runner.__init__ 及 4 个辅助方法](../../src/core/runner.py#L443-L530)
   - 入口校验与加载：[_validate_resume_request](../../src/core/runner.py#L679-L802)、[_load_and_validate_persisted_resume](../../src/core/runner.py#L804-L827)、[resume](../../src/core/runner.py#L1068-L1117)、[resume_streamed](../../src/core/runner.py#L1119-L1168)
   - 三分支执行：[_execute_resume](../../src/core/runner.py#L1225-L1726) 与 [_execute_crashed_turn_recovery](../../src/core/runner.py#L1728-L2387)
   - 主循环双检查点与工具 WAL：[_execute_loop 落盘点](../../src/core/runner.py#L2425-L2875) 与 [_execute_function_tools 三阶段 WAL](../../src/core/runner.py#L3423-L3681)
5. **第 5 站：精读反循环论证评测引擎（`src/evals/`）**
   - 数据与报告：[EvalReport](../../src/evals/types.py#L123-L190)
   - 前缀指标与录制器：[serialize_request_for_prefix](../../src/evals/runner.py#L39-L68)、[compute_prefix_match_metrics](../../src/evals/runner.py#L88-L131)、[RecordingModelProvider](../../src/evals/runner.py#L134-L219)、[EvalRunner](../../src/evals/runner.py#L263-L371)
   - 6 大默认回归场景：[build_default_eval_suite](../../src/evals/suites.py#L766-L805)
6. **第 6 站：对照演示与验收测试验证闭环**
   - 端到端示例：[06_wal_resume_and_eval.py](../../examples/06_wal_resume_and_eval.py#L122-L389)
   - 23 项测试套件：[test_wal_and_eval.py](../../tests/test_wal_and_eval.py#L260-L2018)

---

## 4. 逐文件 / 逐类 / 逐核心变量 / 逐核心函数深度拆解

### 4.1 `src/governance/wal_store.py`

文件定位：[wal_store.py](../../src/governance/wal_store.py#L1-L737)。实现冻结的 `SessionStore` Protocol，提供 18 字段无损快照序列化与并发安全的 SQLite WAL 工具账本持久化。

#### 4.1.1 常量、白名单、异常与实例字段清单

| 符号/字段名 | 类型 | 精确行号 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `SNAPSHOT_SCHEMA_VERSION` | `int` (`1`) | [L44](../../src/governance/wal_store.py#L44-L44) | 快照 JSON 格式版本号 | 模块常量，每次 `serialize_snapshot` 写入顶层 `"schema_version"` |
| `_VALID_RUN_STATUSES` | `frozenset[str]` | [L47-L49](../../src/governance/wal_store.py#L47-L49) | 合法 `RunStatus` 6 枚举白名单 | 模块常量，`deserialize_snapshot` 校验 `status` |
| `_VALID_ROLES` | `frozenset[str]` | [L50](../../src/governance/wal_store.py#L50-L50) | 合法 `Message.role` 4 枚举白名单 | 模块常量，`_deserialize_message` 校验 `role` |
| `_VALID_PENDING_KINDS` | `frozenset[str]` | [L51](../../src/governance/wal_store.py#L51-L51) | 合法 `PendingKind` 2 枚举白名单 | 模块常量，`_deserialize_pending_approval` 校验 `kind` |
| `_VALID_IDEMPOTENCIES` | `frozenset[str]` | [L52](../../src/governance/wal_store.py#L52-L52) | 合法 `ToolIdempotency` 白名单 | 模块常量，`_row_to_tool_record` 读取校验 |
| `_VALID_TOOL_STATES` | `frozenset[str]` | [L53-L55](../../src/governance/wal_store.py#L53-L55) | 合法 `ToolExecState` 5 状态白名单 | 模块常量，`_row_to_tool_record` 读取校验 |
| `_VALID_SYNCHRONOUS_MODES` | `frozenset[str]` | [L56](../../src/governance/wal_store.py#L56-L56) | `PRAGMA synchronous` 白名单（`NORMAL`/`FULL`） | 模块常量，`SqliteSessionStore.__init__` 构造校验 |
| `_DDL_STATEMENTS` | `tuple[str, ...]` | [L59-L95](../../src/governance/wal_store.py#L59-L95) | 4 条幂等建表与建索引 DDL（`run_snapshots`、`idx_run_snapshots_lookup`、`tool_executions`、`idx_tool_executions_run_turn`） | 模块常量，`_ensure_ready_sync` 单事务执行 |
| `SessionStoreError` | `class(AgentRuntimeError)` | [L100-L101](../../src/governance/wal_store.py#L100-L101) | 持久化领域受控异常（连接已关闭、JSON 损坏、记录缺失、SQLite 错误） | 按需抛出 |
| `SqliteSessionStore._db_path` | `str` | [L433](../../src/governance/wal_store.py#L433-L433) | 数据库文件路径字符串或 `":memory:"` | 构造期不可变 |
| `SqliteSessionStore._busy_timeout_ms` | `int` | [L434](../../src/governance/wal_store.py#L434-L434) | SQLite 锁等待毫秒数（默认 `5000`） | 构造期校验 `>= 0` 后不可变 |
| `SqliteSessionStore._synchronous` | `Literal["NORMAL", "FULL"]` | [L435](../../src/governance/wal_store.py#L435-L435) | `PRAGMA synchronous` 落盘策略 | 构造期校验后不可变 |
| `SqliteSessionStore._lock` | `asyncio.Lock` | [L436](../../src/governance/wal_store.py#L436-L436) | 实例级互斥锁，串行化所有线程池 DB I/O | 构造期创建，伴随整个实例生命周期 |
| `SqliteSessionStore._conn` | `sqlite3.Connection \| None` | [L437](../../src/governance/wal_store.py#L437-L437) | 惰性打开的单连接（`check_same_thread=False`） | 首次读写打开，`aclose()` 置 `None` 并关闭 |
| `SqliteSessionStore._schema_ready` | `bool` | [L438](../../src/governance/wal_store.py#L438-L438) | 建表就绪标志 | `_ensure_ready_sync` 置 `True`，`aclose()` 置 `False` |
| `SqliteSessionStore._closed` | `bool` | [L439](../../src/governance/wal_store.py#L439-L439) | 实例已关闭标志 | `aclose()` 置 `True`，此后一切 `_run_serialized` 立即抛 `SessionStoreError` |

#### 4.1.2 核心函数与方法逐一拆解

- **`_serialize_tool_call` / `_deserialize_tool_call`**（[L109-L143](../../src/governance/wal_store.py#L109-L143)）：
  - 输入/输出：`ToolCall <-> dict[str, Any]`。
  - 核心逻辑：完整保留 `id`、`name`、`arguments_json`、`arguments` 及 `extra_content`；严格区分 `extra_content=None` 与 `{...}`，并在反序列化时做浅拷贝 `dict(...)` 避免共享引用，任何非 `dict` / 缺失字符串必需字段抛 `SessionStoreError`。
- **`_serialize_message` / `_deserialize_message`**（[L146-L195](../../src/governance/wal_store.py#L146-L195)）：
  - 输入/输出：`Message <-> dict[str, Any]`。
  - 核心逻辑：显式保留 `content=None`（如纯工具调用的 assistant 消息）与 `content=""`（空字符串输出）的差异；校验 `role in _VALID_ROLES`、`tool_calls` 列表与 `metadata` 字典（保留 `reasoning_content`、`compaction_summary` 等扩展键值）。
- **`_serialize_pending_approval` / `_deserialize_pending_approval`**（[L198-L240](../../src/governance/wal_store.py#L198-L240)）：
  - 输入/输出：`PendingApproval <-> dict[str, Any]`。
  - 核心逻辑：校验 5 个字符串字段与 `kind in _VALID_PENDING_KINDS`（`"approval"` / `"uncertain_recovery"`）。
- **`serialize_snapshot(snapshot)`**（[L243-L279](../../src/governance/wal_store.py#L243-L279)）：
  - 输入：`RunSnapshot`；输出：UTF-8 JSON 字符串（`ensure_ascii=False`）。
  - 核心逻辑：将 `RunSnapshot` 全部 18 个字段与 `schema_version=1` 打包为 `payload`；若 `working_state` 或 `final_output_parsed` 含不可序列化对象，捕获 `(TypeError, ValueError)` 统一转为 `SessionStoreError`。
- **`deserialize_snapshot(raw_json)`**（[L282-L373](../../src/governance/wal_store.py#L282-L373)）：
  - 输入：JSON 字符串；输出：`RunSnapshot`。
  - 核心逻辑：先 `json.loads` 捕获 `JSONDecodeError`；强制检查顶层 5 必需键 `("run_id", "root_agent", "active_agent", "messages", "status")`；内置局部辅助 `_require_int(key, default)`（[L347-L352](../../src/governance/wal_store.py#L347-L352)）刻意用 `isinstance(val, bool) or not isinstance(val, int)` 排除 Python 中 `bool` 是 `int` 子类的经典坑点；所有可选字段按 `RunSnapshot` 默认值（如 `last_compact_turn=-999`）安全回填。
- **`_row_to_tool_record(row)`**（[L376-L395](../../src/governance/wal_store.py#L376-L395)）：
  - 将 `sqlite3.Row` 映射为 `ToolExecutionRecord`，对 `idempotency` 与 `state` 做枚举白名单双保险校验。
- **`SqliteSessionStore.__aenter__` / `__aexit__` / `aclose`**（[L451-L472](../../src/governance/wal_store.py#L451-L472)）：
  - `__aenter__` 调 `init_schema()`，若初始化过程抛出任意 `BaseException` 立即 `await self.aclose()` 防半开句柄泄漏；
  - `aclose()` 在 `async with self._lock:` 中先将 `self._conn = None`、`self._schema_ready = False`、`self._closed = True` 再经 `asyncio.to_thread(conn.close)` 关闭连接，保证幂等且释放 Windows 文件锁。
- **`SqliteSessionStore._ensure_ready_sync` 与 `_run_serialized`**（[L474-L509](../../src/governance/wal_store.py#L474-L509)）：
  - `_ensure_ready_sync` 仅在持锁的工作线程内运行：非 `":memory:"` 时自动 `mkdir(parents=True, exist_ok=True)`，以 `timeout=busy_timeout_ms / 1000.0, check_same_thread=False` 建连，设置 `row_factory = sqlite3.Row`，按序执行 4 条 `PRAGMA`（`journal_mode=WAL`、`busy_timeout`、`foreign_keys=ON`、`synchronous`），并在单事务内幂等执行 `_DDL_STATEMENTS`。
  - `_run_serialized` 统一加锁检查 `self._closed`，卸载同步函数到 `asyncio.to_thread`，将底层 `sqlite3.Error`（如 `CHECK` 约束失败、磁盘满）包装为 `SessionStoreError`。
- **Protocol 6 大持久化方法与 3 个只读查询辅助**：
  - `init_schema()`（[L513-L518](../../src/governance/wal_store.py#L513-L518)）：传 `force_schema=True` 幂等建表。
  - `save_snapshot(snapshot)`（[L520-L543](../../src/governance/wal_store.py#L520-L543)）：追加不可变行至 `run_snapshots`（依靠 `seq INTEGER PRIMARY KEY AUTOINCREMENT` 形成单调落盘序）。
  - `load_latest_snapshot(run_id)`（[L545-L563](../../src/governance/wal_store.py#L545-L563)）：命中联合索引 `idx_run_snapshots_lookup`，按 `ORDER BY turn_count DESC, seq DESC LIMIT 1` 取最新检查点。
  - `record_tool_pending(record)`（[L565-L606](../../src/governance/wal_store.py#L565-L606)）：基于主键 `execution_key` 执行 `ON CONFLICT(execution_key) DO UPDATE`，保留原 `created_at`、刷新 `updated_at` 与其余全部字段（包括重置 `result_text`/`offload_ref_id`，支持幂等补跑与 `approve` 将 `UNCERTAIN` 重置回 `PENDING`）。
  - `update_tool_state(execution_key, state, *, result_text=None, offload_ref_id=None)`（[L608-L657](../../src/governance/wal_store.py#L608-L657)）：使用 `COALESCE(?, result_text)` 与 `COALESCE(?, offload_ref_id)` 语义——仅当显式传入非 `None` 值时覆写，传入 `None` 时保留既有列值；若 `cursor.rowcount == 0` 立即抛出 `SessionStoreError`。
  - `list_turn_tool_records(run_id, turn_index)`（[L659-L683](../../src/governance/wal_store.py#L659-L683)）：按 `ORDER BY rowid ASC` 返回当轮 WAL 列表。
  - `load_tool_record(execution_key)`（[L687-L702](../../src/governance/wal_store.py#L687-L702)）、`list_run_tool_records(run_id)`（[L704-L720](../../src/governance/wal_store.py#L704-L720)）、`list_snapshots(run_id)`（[L722-L737](../../src/governance/wal_store.py#L722-L737)）：供恢复校验、审计与测试使用。

---

### 4.2 `src/governance/recovery.py`

文件定位：[recovery.py](../../src/governance/recovery.py#L1-L415)。纯逻辑、零 I/O 副作用的恢复规划器与工具函数集。

#### 4.2.1 常量、枚举与数据类字段清单

| 符号/字段名 | 类型 | 精确行号 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_OFFLOAD_SUMMARY_HEADER_MARKER` | `str` | [L39](../../src/governance/recovery.py#L39-L39) | `OffloadMiddleware` 标准摘要头标识 `"[Offloaded large output from tool "` | 模块常量，优先匹配标准摘要 |
| `_OFFLOAD_SUMMARY_REF_RE` | `re.Pattern[str]` | [L40-L42](../../src/governance/recovery.py#L40-L42) | 多行匹配 `ref_id: <id>` 的正则 | 模块常量 |
| `_OFFLOAD_PREFIXED_REF_RE` | `re.Pattern[str]` | [L44-L46](../../src/governance/recovery.py#L44-L46) | 兜底匹配显式 `off_` 前缀 `ref_id` 的正则（应对输出护栏改写摘要头的场景） | 模块常量 |
| `ToolRecoveryKind` | `Literal[8 枚举]` | [L49-L58](../../src/governance/recovery.py#L49-L58) | 单条调用恢复动作类别：`already_in_messages` / `replay_wal` / `rerun` / `uncertain_pause` / `uncertain_inspect` / `defer_after_uncertain` / `handoff` / `unknown` | 类型别名 |
| `ToolRecoveryAction.index` | `int` | [L77](../../src/governance/recovery.py#L77-L77) | 调用在 `assistant_message.tool_calls` 中的原始索引 `0..N-1` | 冻结不可变，用于回写排序 |
| `ToolRecoveryAction.call` | `ToolCall` | [L78](../../src/governance/recovery.py#L78-L78) | 待恢复的原始 `ToolCall` | 冻结不可变 |
| `ToolRecoveryAction.kind` | `ToolRecoveryKind` | [L79](../../src/governance/recovery.py#L79-L79) | 规划器判定的确定性动作 | 冻结不可变 |
| `ToolRecoveryAction.execution_key` | `str` | [L80](../../src/governance/recovery.py#L80-L80) | `"{run_id}:{turn_index}:{tool_call_id}"` | 冻结不可变 |
| `ToolRecoveryAction.spec` / `handoff` | `ToolSpec \| None` / `Handoff \| None` | [L81-L82](../../src/governance/recovery.py#L81-L82) | 匹配到的普通工具或交接定义 | 冻结不可变 |
| `ToolRecoveryAction.wal_state` | `ToolExecState \| None` | [L83](../../src/governance/recovery.py#L83-L83) | 崩溃前既有 WAL 状态 | 冻结不可变 |
| `ToolRecoveryAction.replay_text` | `str \| None` | [L84](../../src/governance/recovery.py#L84-L84) | `replay_wal` 时直接回填的持久化文本 | 冻结不可变 |
| `ToolRecoveryAction.had_pending_record` | `bool` | [L85](../../src/governance/recovery.py#L85-L85) | 崩溃前是否已有 `PENDING`/`UNCERTAIN` WAL 记录 | 冻结不可变，透传至 `wal_tool_retried` Trace |
| `TurnRecoveryPlan` | `@dataclass(frozen=True)` | [L88-L100](../../src/governance/recovery.py#L88-L100) | 整轮规划视图：`assistant_message`、`actions: tuple[ToolRecoveryAction, ...]`、`has_uncertain_tools: bool` | `plan_crashed_turn_recovery` 返回值 |

#### 4.2.2 核心函数逐一拆解

- **`make_execution_key(run_id, turn_index, tool_call_id)`**（[L103-L114](../../src/governance/recovery.py#L103-L114)）：全仓唯一执行主键生成器，格式 `f"{run_id}:{turn_index}:{tool_call_id}"`，保证 `PendingApproval.execution_key` 与 `ToolExecutionRecord.execution_key` 100% 对齐。
- **`extract_offload_ref_id(output)`**（[L117-L133](../../src/governance/recovery.py#L117-L133)）：两级正则提取——优先匹配包含 `_OFFLOAD_SUMMARY_HEADER_MARKER` 的标准摘要行，未命中再兜底匹配 `ref_id: off_...`，规避普通工具输出偶然出现 `ref_id: 123` 导致误识别。
- **`resolve_active_agent(root_agent, target_name, agent_registry=None)`**（[L136-L169](../../src/governance/recovery.py#L136-L169)）：
  - 先查 `agent_registry[target_name]`（O(1) 优先命中，支持孤立/动态构建的 Agent 恢复）；
  - 未命中再以 `deque([root_agent])` 与 `visited_ids = {id(root_agent)}` 执行 BFS 遍历 `current.handoffs`（同时兼容 `Handoff.target_agent` 与裸 `Agent`），以对象内存 `id` 防环，避免 `A <-> B` 双向交接图死循环。
- **`find_unpaired_assistant_turn(messages)`**（[L172-L205](../../src/governance/recovery.py#L172-L205)）：
  - 从尾部逆序扫描连续的 `role == "tool"` 消息收集 `paired_ids`，停在第一条非 `tool` 消息 `candidate`；
  - 仅当 `candidate.role == "assistant"` 且 `bool(candidate.tool_calls)` 且存在至少一个 `tc.id not in paired_ids` 时返回 `(candidate, paired_ids)`，否则返回 `None`。
- **3 个文案格式化函数**：
  - `format_uncertain_inspect_warning(call, execution_key)`（[L208-L225](../../src/governance/recovery.py#L208-L225)）：强制包含 `STATE: UNCERTAIN`、工具名、`tool_call_id`、`execution_key` 与 `DO NOT blindly re-execute` 指令。
  - `format_uncertain_pause_reason(call, execution_key)`（[L228-L242](../../src/governance/recovery.py#L228-L242)）：生成人工审核原因，说明 `approve` / `reject` / `provide_result` 三种裁决语义。
  - `format_deferred_after_uncertain_warning(call)`（[L245-L258](../../src/governance/recovery.py#L245-L258)）：生成 `[WAL RECOVERY DEFERRED]` 延后提示。
- **`plan_crashed_turn_recovery(...)`**（[L261-L415](../../src/governance/recovery.py#L261-L415)）：
  - **第一遍预扫描**（[L288-L299](../../src/governance/recovery.py#L288-L299)）：检测本轮未配对工具中是否存在任意 `spec.idempotency == "non_idempotent"` 且 `rec.state in ("PENDING", "UNCERTAIN")` 的调用，算出 `has_uncertain`。
  - **第二遍按原序 `0..N-1` 决策矩阵**（[L302-L409](../../src/governance/recovery.py#L302-L409)）：

| 命中条件 | WAL 记录状态 | 工具幂等性 | `has_uncertain` / `policy` | 判定 `kind` | 是否重跑真实 Handler |
| :--- | :--- | :--- | :--- | :--- | :---: |
| `call.id in already_paired_ids` | 任意 | 任意 | 任意 | `already_in_messages` | 否（跳过防重复） |
| `call.name in handoffs_by_name` | 任意 | — | 任意 | `handoff` | 交由 Handoff 分支 |
| `call.name not in tools_by_name` | 任意 | — | 任意 | `unknown` | 否（回填未注册错误） |
| 匹配 `ToolSpec` | `SUCCEEDED` / `FAILED` / `BLOCKED` | 任意 | 任意 | `replay_wal` | **绝不重跑**（直接回放） |
| 匹配 `ToolSpec` | `PENDING` / `UNCERTAIN` | `idempotent` | 任意 | `rerun` (`had_pending_record=True`) | 安全补跑并更新 WAL |
| 匹配 `ToolSpec` | `PENDING` / `UNCERTAIN` | `non_idempotent` | `policy == "pause"` | `uncertain_pause` | **绝不重跑**（置 `UNCERTAIN` + 挂起） |
| 匹配 `ToolSpec` | `PENDING` / `UNCERTAIN` | `non_idempotent` | `policy == "inspect"` | `uncertain_inspect` | **绝不重跑**（置 `UNCERTAIN` + 警告） |
| 匹配 `ToolSpec` | 无记录（未启动） | `idempotent` | 任意 | `rerun` | 安全执行并写 WAL |
| 匹配 `ToolSpec` | 无记录（未启动） | `non_idempotent` | `has_uncertain is True` | `defer_after_uncertain` | **延后不执行**（按策略挂起或提示） |
| 匹配 `ToolSpec` | 无记录（未启动） | `non_idempotent` | `has_uncertain is False` | `rerun` | 正常执行并写 WAL |

---

### 4.3 `src/governance/__init__.py`

文件定位：[governance/__init__.py](../../src/governance/__init__.py#L1-L90)。统一重导出 `compaction.py`、`offload.py`、`recovery.py`（[L34-L46](../../src/governance/__init__.py#L34-L46)）与 `wal_store.py`（[L47-L53](../../src/governance/__init__.py#L47-L53)）全部公开符号，并按字母序维护 `__all__`（[L55-L90](../../src/governance/__init__.py#L55-L90)）。

---

### 4.4 `src/core/runner.py`（Step 6 最小增量全景）

文件定位：[core/runner.py](../../src/core/runner.py#L1-L3681)。仅引入 `SessionStore` Protocol（[L49](../../src/core/runner.py#L49-L49)）与 `src/governance/recovery.py` 纯函数（[L72-L81](../../src/core/runner.py#L72-L81)），未耦合 `SqliteSessionStore`。

#### 4.4.1 Step 6 新增/扩展字段与关键局部变量清单

| 符号/变量名 | 所在位置与行号 | 类型 | 中文含义 | 生命周期 / 更新时机 |
| :--- | :--- | :--- | :--- | :--- |
| `_ResumePlan.mode` | [L186](../../src/core/runner.py#L186-L186) | `Literal["paused", "completed", "running"]` | 恢复模式三分支枚举（Step 6 扩展 `"running"`） | `_validate_resume_request` 产出 |
| `Runner._session_store` | [L453, L476](../../src/core/runner.py#L453-L476) | `SessionStore \| None` | 可选会话与 WAL 存储；为 `None` 时零持久化开销 | 构造期注入 |
| `wal_records_by_key` | `_execute_resume` [L1286-L1292](../../src/core/runner.py#L1286-L1292) | `dict[str, ToolExecutionRecord]` | Branch B 加载的当轮 WAL 查找表（用于 `approve` 崩溃防重放） | Branch B 单次恢复期局部 |
| `handed_off_to_loop` | `_execute_resume` [L1282](../../src/core/runner.py#L1282-L1282) & `_execute_crashed_turn_recovery` [L1767](../../src/core/runner.py#L1767-L1767) | `bool` | 标记是否已交接给 `_execute_loop`；未交接时由本方法 `finally` 负责 `cleanup_run`，防双重清理或遗漏清理 | 交接前 `False`，离开 `try` 前置 `True` |
| `tool_outputs_by_index` / `pending_by_index` | `_execute_crashed_turn_recovery` [L1798-L1799](../../src/core/runner.py#L1798-L1799) | `dict[int, ...]` | 按原始索引 `0..N-1` 暂存恢复输出与挂起项，确保消息与 `pending_approvals` 严格保序 | Branch C 恢复期局部 |
| `terminal_saved` | `_execute_loop` [L2413](../../src/core/runner.py#L2413-L2413) | `bool` | 标记 `_NextStepPaused` 是否已在循环内写过检查点，防止出循环后 [L2790](../../src/core/runner.py#L2790-L2791) 重复保存同一快照 | 仅 `_NextStepPaused` 置 `True` |

#### 4.4.2 Step 6 核心方法与落盘点逐一拆解

1. **4 个零侵入持久化辅助方法**（[L478-L530](../../src/core/runner.py#L478-L530)）：
   - `_save_snapshot_if_enabled`（[L478-L481](../../src/core/runner.py#L478-L481)）：`self._session_store is None` 时零开销跳过。
   - `_save_cancelled_snapshot_best_effort`（[L483-L488](../../src/core/runner.py#L483-L488)）：通过 `asyncio.shield` 尽力持久化 `"cancelled"` 终态，并用 `contextlib.suppress(Exception, asyncio.CancelledError)` 保证任何 DB 错误或二次取消都不掩盖原 `CancelledError`。
   - `_record_tool_pending`（[L490-L512](../../src/core/runner.py#L490-L512)）：构造 `ToolExecutionRecord(..., state="PENDING")` 写入 WAL。
   - `_update_tool_state`（[L514-L530](../../src/core/runner.py#L514-L530)）：转发 `state`、`result_text`、`offload_ref_id` 到 `session_store.update_tool_state`。

2. **统一前置校验与持久化加载**：
   - `_validate_resume_request`（[L679-L802](../../src/core/runner.py#L679-L802)）：新增 `agent_registry` 与 `allow_running: bool = False`。内存态 `resume_from_snapshot` 保持 `allow_running=False`（兼容 Step 2 语义）；持久化 `resume()` 开启 `allow_running=True`，允许 `status=="running"` 进入 Branch C，并强制校验 `resolutions is None and user_input is None`（[L785-L796](../../src/core/runner.py#L785-L796)），任意终态（`tripped`/`cancelled`/`failed`）直接 Fail-Fast 抛 `UserError`。
   - `_load_and_validate_persisted_resume`（[L804-L827](../../src/core/runner.py#L804-L827)）：检查 `session_store is not None` → `load_latest_snapshot(run_id)` → `_validate_resume_request(..., allow_running=True)`，全程零 DB 写入。
   - `Runner.resume()`（[L1068-L1117](../../src/core/runner.py#L1068-L1117)）与 `Runner.resume_streamed()`（[L1119-L1168](../../src/core/runner.py#L1119-L1168)）：先异步加载并 Fail-Fast 校验，再交由 `_execute_resume`；`resume_streamed` 创建后台 `_driver` 任务并透传 `queue.put_nowait`，异常与 `_STREAM_END_SENTINEL` 收口语义与 `run_streamed` 100% 一致。

3. **三分支调度 `_execute_resume`**（[L1225-L1726](../../src/core/runner.py#L1225-L1726)）：
   - **Branch C（`plan.mode == "running"`）**（[L1238-L1247](../../src/core/runner.py#L1238-L1247)）：直接委派 `_execute_crashed_turn_recovery`。
   - **Branch A（`plan.mode == "completed"`）**（[L1249-L1266](../../src/core/runner.py#L1249-L1266)）：追加新 `Message(role="user", content=user_input)`，重置 `status="running"`、`termination_reason=""`、`final_output_parsed=None`，保留原 `run_id`、累计 Token、`last_compact_turn`、`working_state` 与历史，先落盘续聊初始检查点（[L1255](../../src/core/runner.py#L1255-L1255)），再以 `initial_run_input_guardrails=True, save_initial_snapshot=False` 进入 `_execute_loop`。
   - **Branch B（`plan.mode == "paused"`）**（[L1268-L1726](../../src/core/runner.py#L1268-L1726)）：
     - 先加载 `wal_records_by_key`；
     - `decision == "approve"`（[L1307-L1445](../../src/core/runner.py#L1307-L1445)）：若 WAL 已为 `SUCCEEDED`/`FAILED`/`BLOCKED` 直接回放 `result_text` 并发射 `wal_tool_replayed`（[L1309-L1358](../../src/core/runner.py#L1309-L1358)）；否则 `record_tool_pending` → `_invoke_tool_with_timeout` → 即时 `update_tool_state(SUCCEEDED/FAILED)` → 输出护栏 + `after_tool` → 变更/含 `offload_ref_id` 时二次同步 WAL；
     - `decision == "reject"`（[L1446-L1503](../../src/core/runner.py#L1446-L1503)）：WAL 无记录先补写 `PENDING`（兼容 `tool_guardrails(action="pause")` 初次未写 WAL 的场景），再原子更新为 `BLOCKED`；
     - `decision == "provide_result"`（[L1504-L1558](../../src/core/runner.py#L1504-L1558)）：同理补写（若无）后原子更新为 `SUCCEEDED` 并保存人工结果；
     - **部分裁决**（[L1566-L1606](../../src/core/runner.py#L1566-L1606)）：移除已结清键后仍有残留 `pending_approvals`，更新 `termination_reason`（含 `uncertain_recovery:` 前缀判断）、持久化快照并立即返回，零模型调用；
     - **全部结清**（[L1610-L1613](../../src/core/runner.py#L1610-L1613)）：切回 `status="running"` 落盘，置 `handed_off_to_loop = True` 离开本层 `try/except` 后进入 `_execute_loop`（防止 `_execute_loop` 受控异常被本层重复捕获）。

4. **崩溃中段续跑 `_execute_crashed_turn_recovery`**（[L1728-L2387](../../src/core/runner.py#L1728-L2387)）：
   - 先调 `find_unpaired_assistant_turn(snapshot.messages)`（[L1740-L1753](../../src/core/runner.py#L1740-L1753)）：若返回 `None`（首轮流中崩溃或 Post-turn 后崩溃），直接衔接 `_execute_loop`；
   - 否则发射 `wal_recovery_start`，加载 `turn_records`，调用 `plan_crashed_turn_recovery`（[L1788-L1795](../../src/core/runner.py#L1788-L1795)）；
   - 按动作分流（[L1803-L1909](../../src/core/runner.py#L1803-L1909)）：
     - `replay_wal`：零重跑，取 `replay_text`，发射 `wal_tool_replayed`；
     - `uncertain_pause`：`update_tool_state(key, "UNCERTAIN")`，发射 `wal_tool_uncertain(policy="pause")`，构建 `PendingApproval(..., kind="uncertain_recovery")`；
     - `uncertain_inspect`：`update_tool_state(key, "UNCERTAIN", result_text=warning)`，发射 `wal_tool_uncertain(policy="inspect")`，直接回填警告文本；
     - `defer_after_uncertain`：`policy=="pause"` 生成 `PendingApproval(kind="approval")`，`policy=="inspect"` 回填 `format_deferred_after_uncertain_warning`；
     - `rerun`（[L1911-L2099](../../src/core/runner.py#L1911-L2099)）：完整复用 `before_tool` → `tool_guardrails` → `read_only` 并发 / 非只读串行（执行前 `PENDING`、完成后即时提交 WAL）→ `tool_output_guardrails` → `after_tool` → 同步脱敏/卸载 WAL，发射 `wal_tool_retried`；
   - 收口三出口（[L2104-L2286](../../src/core/runner.py#L2104-L2286)）：
     - 有 `pending_list`：推迟同轮 `handoff_actions` 保 `tool_call_id` 配对 → 按 `0..N-1` 追加已产出 `tool` 消息 → 置 `status="paused"` 落盘返回；
     - 无挂起且有 `handoff_actions`：校验 `max_handoffs`、执行首个 Handoff、更新 `active_agent` 并落盘 → 进 `_execute_loop`；
     - 无挂起无 Handoff：落盘 Post-turn Checkpoint → 进 `_execute_loop`。

5. **主循环双检查点与工具三阶段 WAL 精确行号索引**：
   - 初始检查点：[_execute_loop L2426-L2427](../../src/core/runner.py#L2426-L2427)
   - **检查点 1（Pre-tool Checkpoint）**：[_execute_loop L2607-L2609](../../src/core/runner.py#L2607-L2609)（`assistant_msg` 入列后、调用 `_execute_turn_actions` 之前）
   - 阶段 1 `tool_guardrails` 硬阻断 WAL（`PENDING -> BLOCKED`）：[_execute_function_tools L3500-L3511](../../src/core/runner.py#L3500-L3511)
   - 阶段 2 单工具执行前 `PENDING` 与完成后即时提交 `SUCCEEDED`/`FAILED`：[_execute_function_tools L3527-L3548](../../src/core/runner.py#L3527-L3548)
   - 阶段 3 脱敏/Offload 后二次同步 WAL 与 `offload_ref_id`：[_execute_function_tools L3633-L3640](../../src/core/runner.py#L3633-L3640)
   - **检查点 2（Post-turn / Handoff / Validation Retry Checkpoint）**：[L2696](../../src/core/runner.py#L2695-L2696)、[L2779](../../src/core/runner.py#L2778-L2779)、[L2784](../../src/core/runner.py#L2783-L2784)
   - **检查点 3（Paused / Terminal / 受控异常 / Shield 取消）**：`paused`（[L2640-L2641](../../src/core/runner.py#L2640-L2641)）、正常退出循环终态（[L2790-L2791](../../src/core/runner.py#L2790-L2791)）、受控超限与护栏异常（[L2439](../../src/core/runner.py#L2439-L2439)、[L2716](../../src/core/runner.py#L2716-L2716)、[L2767](../../src/core/runner.py#L2767-L2767)、[L2796](../../src/core/runner.py#L2796-L2796)、[L2822](../../src/core/runner.py#L2822-L2822)、[L2849](../../src/core/runner.py#L2849-L2849)）、取消 `shield` 落盘（[L2862](../../src/core/runner.py#L2862-L2862)）。

---

### 4.5 `src/evals/` 轻量反循环论证评测套件

#### 4.5.1 `src/evals/types.py`

文件定位：[evals/types.py](../../src/evals/types.py#L1-L211)。全部为 `@dataclass(frozen=True)` 不可变数据契约：

| 类 / 函数名 | 精确行号 | 核心字段与职责 |
| :--- | :--- | :--- |
| `EvalMode` / `EvalCategory` | [L19-L29](../../src/evals/types.py#L19-L29) | 运行模式（`offline`/`online`）与 6 大能力类别枚举 |
| `RecordedModelRequest` | [L32-L48](../../src/evals/types.py#L32-L48) | 单次真实上游请求快照：`call_index`、`model`、`system_content`、`canonical_prompt`、`prompt_chars` |
| `EvalCaseResult` | [L51-L83](../../src/evals/types.py#L51-L83) | 逐场景结果，区分通用字段（`name`/`category`/`passed`/`duration_ms`/`details`）与专项可选指标（`prefix_match_ratio`/`system_prefix_stable`/`guardrail_intercepted`/`offload_raw_tokens`/`offload_saved_tokens`/`wal_recovery_ok`/`api_cache_hit_rate`/`metrics`）；不适用场景置 `None` 避免拉偏汇总均值 |
| `EvalSuiteSummary` | [L86-L108](../../src/evals/types.py#L86-L108) | 五大核心汇总指标：`task_success_rate`、`guardrail_interception_rate`、`avg_prefix_match_ratio`、`offload_token_savings_ratio`、`wal_recovery_accuracy` 及耗时/计数 |
| `EvalReport` | [L123-L190](../../src/evals/types.py#L123-L190) | 完整报告载体：`to_dict()`（[L141-L149](../../src/evals/types.py#L141-L149)）、`to_json()`（[L151-L153](../../src/evals/types.py#L151-L153)）、`to_markdown()`（[L155-L190](../../src/evals/types.py#L155-L190)，对 `details` 转义 `\|` 与 `\n` 防止破坏 Markdown 表格） |
| `EvalCase` / `EvalCaseFn` | [L194-L211](../../src/evals/types.py#L194-L211) | 可注册评测用例定义，执行器签名 `(EvalMode, ModelProvider \| None, str) -> Awaitable[EvalCaseResult]` |

#### 4.5.2 `src/evals/runner.py`

文件定位：[evals/runner.py](../../src/evals/runner.py#L1-L387)。

| 函数 / 类 | 精确行号 | 输入 / 返回 / 核心逻辑与异常语义 |
| :--- | :--- | :--- |
| `serialize_request_for_prefix(messages, tools)` | [L39-L68](../../src/evals/runner.py#L39-L68) | 非空 `tools` 首行写 `"TOOLS:" + json.dumps(..., sort_keys=True, separators=(",", ":"))`，再逐条复用 `openai_compat._serialize_message(msg)` 写 `"MSG:" + json.dumps(...)`，以 `"\n"` 拼接，保证键序确定性 |
| `common_prefix_len(a, b)` | [L71-L85](../../src/evals/runner.py#L71-L85) | 逐字符比较返回两字符串最长公共前缀长度 `idx` |
| `compute_prefix_match_metrics(requests, *, agent_names=None)` | [L88-L131](../../src/evals/runner.py#L88-L131) | 仅比较同组相邻请求对（提供等长 `agent_names` 时按 `agent_names[i] == agent_names[i-1]` 过滤，规避跨 Handoff 误伤；否则按 `model` 分组）；逐对计算 `lcp / max(1, len(curr.canonical_prompt))` 与 `prev.system_content == curr.system_content`；返回 `(round(avg, 4), all(sys_ok))`，无有效对返回 `(None, None)` |
| `RecordingModelProvider` | [L134-L219](../../src/evals/runner.py#L134-L219) | 透明装饰任意 `ModelProvider`：`stream()`（[L167-L211](../../src/evals/runner.py#L167-L211)）先录制 `RecordedModelRequest` 再转发流，在 `finally` 中可靠调用 `inner_stream.aclose()` 防取消泄漏；累计 `prompt_tokens` / `prompt_cache_hit_tokens` 仅供在线模式 `api_cache_hit_rate` 观测 |
| `create_online_provider_from_env(*, dotenv_path=None)` | [L222-L260](../../src/evals/runner.py#L222-L260) | 仅在显式传入 `dotenv_path` 时 `load_dotenv(..., override=False)`；读取 `OPENAI_BASE_URL`、`OPENAI_API_KEY` 与 `OPENAI_MODEL`/`DEFAULT_MODEL`（兜底 `"gpt-4o-mini"`）；缺失前二者时一次性列出缺失项抛 `UserError` |
| `EvalRunner` | [L263-L371](../../src/evals/runner.py#L263-L371) | 构造校验 `mode=="online"` 必传 `online_provider`；`run_suite()`（[L295-L371](../../src/evals/runner.py#L295-L371)）串行执行全部用例，遇到 `asyncio.CancelledError` 原样上抛，遇到普通 `Exception` 隔离记为 `passed=False` 并记录异常类型与消息，最后按有效子集汇总 5 项核心指标 |
| `export_report_json` / `export_report_markdown` | [L374-L387](../../src/evals/runner.py#L374-L387) | 自动 `mkdir(parents=True, exist_ok=True)` 并以 UTF-8 写入（末尾补 `\n`） |

#### 4.5.3 `src/evals/suites.py` 与 `src/evals/__init__.py`

文件定位：[evals/suites.py](../../src/evals/suites.py#L1-L805)、[evals/__init__.py](../../src/evals/__init__.py#L1-L51)。

离线辅助基础设施：`_IncidentReport` Pydantic 模型（[L50-L55](../../src/evals/suites.py#L50-L55)）、`_EvalSimulatedCrash(BaseException)`（[L58-L59](../../src/evals/suites.py#L58-L59)）、`_ScriptedEvalProvider`（[L66-L89](../../src/evals/suites.py#L66-L89)）、`_text_chunks` / `_tool_chunks`（[L92-L141](../../src/evals/suites.py#L92-L141)，刻意将离线 `prompt_cache_hit_tokens` 写死为 `0` 彻底杜绝循环论证）与 `_extract_model_response_agents`（[L144-L146](../../src/evals/suites.py#L144-L146)）。

内置 6 个回归场景（由 `build_default_eval_suite()` [L766-L805](../../src/evals/suites.py#L766-L805) 汇总注册）：

| # | 函数名与精确行号 | 场景名 (`name`) | 核心验收断言与产出指标 |
| :-: | :--- | :--- | :--- |
| 1 | [_case_structured_output_self_heal](../../src/evals/suites.py#L149-L211) | `structured_output_self_heal` | 离线首轮输出非法 JSON 触发 `output_validation_retry`，次轮自愈通过 Pydantic 校验；产出 2 轮真实 `prefix_match_ratio` 与 `system_prefix_stable` |
| 2 | [_case_multi_agent_handoff](../../src/evals/suites.py#L214-L269) | `multi_agent_handoff` | `Triage -> Specialist` 交接；验证 `status=="completed"`、`handoff_count >= 1`、`active_agent == "Specialist"` 且发射 `handoff` Trace |
| 3 | [_case_parallel_input_guardrail_cutoff](../../src/evals/suites.py#L272-L336) | `parallel_input_guardrail_cutoff` | `parallel` 输入护栏（10ms 触发）竞态慢流模型（50ms/chunk）；验证 `status=="tripped"`、外部 `external_cancel` 保持未置位、零残缺 assistant 写入，产出 `guardrail_intercepted=True` |
| 4 | [_case_offload_token_savings](../../src/evals/suites.py#L339-L428) | `offload_token_savings` | 90 行服务日志触发 `OffloadMiddleware` 落盘，随后模型调 `read_offload_slice(keyword="ERROR")` 定位；从 `context_offload` Trace 提取真实 `raw_tokens`/`saved_tokens` 校验节省率 `> 0.5`，并计算 3 轮真实 `prefix_match_ratio` |
| 5 | [_case_cache_aware_compaction_prefix](../../src/evals/suites.py#L431-L542) | `cache_aware_compaction_prefix` | `record_progress` 写 `working_state` + 4 轮大批量查询触发 1 次压缩并在 4 轮冷却期内跳过重复压缩；校验 `last_compact_turn` 精确同步、`working_state` 存活、`prefix_match_ratio > 0.5` 且 `system_prefix_stable is True` |
| 6 | [_case_wal_crash_recovery_non_idempotent](../../src/evals/suites.py#L545-L763) | `wal_crash_recovery_non_idempotent` | 真实临时 `SqliteSessionStore` + 跨实例重建 `Runner`，依次完整跑通 `pause`（`read_balance_a` 零重跑、`debit_account_a` 置 `UNCERTAIN` 挂起 + `provide_result` 结清）与 `inspect`（`debit_account_b` 零重放 + 警告注入 + 只读查账完成），产出 `wal_recovery_ok=True` |

---

### 4.6 `examples/06_wal_resume_and_eval.py`

文件定位：[06_wal_resume_and_eval.py](../../examples/06_wal_resume_and_eval.py#L1-L413)。零 API Key 一键 CLI 演示脚本：
- `_demo_wal_pause_policy(db_path)`（[L122-L227](../../examples/06_wal_resume_and_eval.py#L122-L227)）：展示 `Proc 1` 扣款骤停 → `Proc 2` 重启挂起 `uncertain_recovery` → `provide_result` 结清并返回 `run_id`；
- `_demo_wal_inspect_policy(db_path)`（[L230-L308](../../examples/06_wal_resume_and_eval.py#L230-L308)）：展示同崩溃场景以 `inspect` 策略注入警告、先只读查账再收口；
- `_demo_multiturn_continuation(db_path, run_id)`（[L311-L345](../../examples/06_wal_resume_and_eval.py#L311-L345)）：对 Demo 1 已完成的 `run_id` 新建 `Proc 3` 续聊，展示轮次 `2 -> 3`、Token 累加 `330 -> 568` 与 7 条检查点落盘；
- `_demo_eval_suite(*, online, report_dir)`（[L348-L378](../../examples/06_wal_resume_and_eval.py#L348-L378)）：按 `--offline`/`--online` 驱动 6 场景 Eval 打印 Markdown 报告并按 `--report-dir` 落盘，在 `finally` 中回收在线 Provider；
- CLI 入口（[L391-L413](../../examples/06_wal_resume_and_eval.py#L391-L413)）：互斥参数组 `--offline` / `--online` + 可选 `--report-dir`，全部通过退出码 `0`。

---

## 5. 慢动作单步走查（Step-by-Step Walkthrough）

### 5.1 链路 1（正常主链路）：双检查点落盘 → 进程重启 → Branch A 多轮续聊

以 `test_ac4_branch_a_multiturn_continuation_preserves_state_across_restart`（[test_wal_and_eval.py](../../tests/test_wal_and_eval.py#L1371-L1450)）为例，逐步追踪进程 1 与进程 2 跨 SQLite 重启的状态演变：

1. **进程 1 启动 `runner_1.run(agent, "Start phase 1", run_id="run_ac4_thread")`**（[runner.py](../../src/core/runner.py#L858-L876)）：
   - `_init_snapshot` 构造初始快照：`turn_count=0, status="running", messages=[user("Start phase 1")], last_compact_turn=-999, working_state={}`。
   - 进入 `_execute_loop(..., save_initial_snapshot=True)`，于 [L2427](../../src/core/runner.py#L2426-L2427) 落盘 **快照 #1（Initial, turn=0, running）**。
2. **Turn 1（工具调用轮）**：
   - `snapshot.turn_count` 递增至 `1`；`blocking` 输入护栏记录 `"Start phase 1"` 并放行。
   - 模型流返回 `tool_calls=[ToolCall(id="tc_anchor", name="save_anchor", arguments={"note": "phase-1-done"})]`，`usage=(150, 20)` 累加至快照。
   - `assistant_msg` 追加至 `snapshot.messages` 后，触发 [L2607-L2609](../../src/core/runner.py#L2607-L2609) 落盘 **快照 #2（检查点 1 Pre-tool, turn=1, running，尾部为未配对 assistant）**。
   - `_execute_function_tools` 阶段 2（[L3529-L3548](../../src/core/runner.py#L3529-L3548)）：先写入 WAL `run_ac4_thread:1:tc_anchor -> PENDING`；执行 `save_anchor` 修改 `ctx.snapshot.working_state["note"] = "phase-1-done"` 与 `ctx.last_compact_turn = 1`；随即原子提交 WAL `state="SUCCEEDED", result_text="saved:phase-1-done"`。
   - 阶段 3 追加 `Message(role="tool", tool_call_id="tc_anchor", content="saved:phase-1-done")`。
   - 返回 `_NextStepRunAgain`，[L2783-L2784](../../src/core/runner.py#L2783-L2784) 将 `ctx.last_compact_turn=1` 同步回 `snapshot.last_compact_turn`，落盘 **快照 #3（检查点 2 Post-turn, turn=1, running）**。
3. **Turn 2（终态轮）**：
   - `snapshot.turn_count` 递增至 `2`；模型返回最终文本 `"Initial task complete."`，Token 累计至 `(330, 50)`。
   - `_NextStepFinalOutput` 置 `status="completed", termination_reason="final_output"` 跳出循环；[L2790-L2791](../../src/core/runner.py#L2790-L2791) 落盘 **快照 #4（检查点 3 Terminal, turn=2, completed）**。
   - `async with SqliteSessionStore` 退出，调用 `aclose()` 彻底释放文件句柄。
4. **进程 2 重启并调用 `runner_2.resume(agent, "run_ac4_thread", user_input="What was my phase 1 note?")`**（[runner.py](../../src/core/runner.py#L1068-L1117)）：
   - `_load_and_validate_persisted_resume` 按 `ORDER BY turn_count DESC, seq DESC LIMIT 1` 加载快照 #4，校验通过返回 `_ResumePlan(mode="completed", resolved_agent=agent)`。
   - `_execute_resume` 分支 A（[L1249-L1266](../../src/core/runner.py#L1249-L1266)）：追加新 `user` 消息，切 `status="running"`，保留 `turn_count=2`、`last_compact_turn=1`、`working_state={"note": "phase-1-done"}` 与 `(330, 50)` Token 账本，落盘 **快照 #5（续聊启动检查点）**，再以 `initial_run_input_guardrails=True` 进入 `_execute_loop`。
   - **Turn 3**：输入护栏再次校验 `"What was my phase 1 note?"`；模型流消费 `(220, 40)` Token 返回答复；最终落盘 **快照 #6（turn=3, completed, total_input=550, total_output=90）**。

---

### 5.2 链路 2（故障恢复核心链路）：Turn 2 串行 `[c1, c2]` 中途崩溃 → 跨进程 `pause` / `inspect` 双策略结清

以 `test_ac3_pause_policy_replays_c1_and_resolves_c2_all_decisions`（[test_wal_and_eval.py](../../tests/test_wal_and_eval.py#L774-L906)）与 `test_ac3_defer_after_uncertain_protects_unstarted_non_idempotent_tool`（[L1154-L1266](../../tests/test_wal_and_eval.py#L1154-L1266)）为例：

1. **崩溃现场形成（进程 1）**：
   - Turn 1 正常完成并落盘 Post-turn Checkpoint（`turn_count=1`）。
   - Turn 2 模型返回两个非只读、非幂等工具 `[c1_reserve("tc_c1"), c2_capture("tc_c2")]`（若还有未启动的 `c3_notify("tc_c3")` 亦同）。
   - `assistant_msg` 入历史后，[L2607-L2609](../../src/core/runner.py#L2607-L2609) 落盘 **Turn 2 Pre-tool Checkpoint（`turn_count=2, status="running"`）**。
   - `_execute_function_tools` 将两者归入 `serial_batch` 严格串行执行：
     - `c1_reserve`：写入 WAL `run:2:tc_c1 -> PENDING` → 执行返回 `"reserved:SKU-7"`（`c1_calls=1`）→ **立即提交 WAL `state="SUCCEEDED", result_text="reserved:SKU-7"`**（[L3544-L3548](../../src/core/runner.py#L3544-L3548)）；
     - `c2_capture`：写入 WAL `run:2:tc_c2 -> PENDING` → 执行内部抛出 `_SimulatedCrash(BaseException)`（`c2_calls=1`）。
   - `_invoke_tool_with_timeout` 仅捕获 `TimeoutError` / `Exception`，不拦截 `BaseException`；`_execute_loop` 外层仅捕获受控异常与 `CancelledError`，因此 `_SimulatedCrash` 直接穿透上抛（仅外层 `finally` 执行 `cleanup_run`）。**SQLite 最终现场**：最新快照停在 Turn 2 Pre-tool（`status="running"`），WAL 为 `[c1=SUCCEEDED, c2=PENDING]`（`c3` 无记录）。

2. **进程 2 重启与规划（Branch C）**：
   - 全新 `SqliteSessionStore` + `Runner` 调用 `runner_proc2.resume(agent, run_id, config=RunConfig(resume_uncertain_policy=...))`。
   - `_load_and_validate_persisted_resume` 加载 Turn 2 Pre-tool 快照，产出 `_ResumePlan(mode="running")` → 进入 `_execute_crashed_turn_recovery`（[L1728](../../src/core/runner.py#L1728-L1795)）。
   - `find_unpaired_assistant_turn` 返回 `(turn2_assistant_msg, set())`；`list_turn_tool_records(run_id, 2)` 查得 `[c1=SUCCEEDED, c2=PENDING]`。
   - `plan_crashed_turn_recovery` 第一遍扫描发现 `c2` 是非幂等 `PENDING`，置 `has_uncertain=True`；第二遍按索引 `0..N-1` 产出：
     - `index=0 (c1)`：`kind="replay_wal"`, `replay_text="reserved:SKU-7"`；
     - `index=1 (c2)`：`kind="uncertain_pause"`（若 `policy=="pause"`）或 `"uncertain_inspect"`（若 `policy=="inspect"`）；
     - `index=2 (c3, 若存在未启动非幂等)`：`kind="defer_after_uncertain"`（因 `has_uncertain is True`）。

3. **子路径 2A：`policy == "pause"` 闭环**：
   - `c1` 直接填入 `tool_outputs_by_index[0]` 并记 `wal_tool_replayed` Trace（**`c1_calls` 保持 1，零重跑**）；
   - `c2` 原子执行 `update_tool_state(c2_key, "UNCERTAIN")`（[L1837-L1840](../../src/core/runner.py#L1837-L1840)），发射 `wal_tool_uncertain(policy="pause")`，构建 `PendingApproval(..., kind="uncertain_recovery")` 放入 `pending_by_index[1]`（`c3` 放入 `kind="approval"` 挂起）；
   - [L2111-L2136](../../src/core/runner.py#L2111-L2136) 先将 `c1` 回放消息追加至 `snapshot.messages`，将挂起列表并入 `snapshot.pending_approvals`，置 `status="paused", termination_reason="uncertain_recovery:c2_capture"` 落盘返回；
   - 外部操作员核实账务后二次调用 `runner_proc2.resume(..., resolutions=[...])` 进入 Branch B：
     - `provide_result`：WAL `UNCERTAIN -> SUCCEEDED`（`c2_calls` 仍为 1）；
     - `reject`：WAL `UNCERTAIN -> BLOCKED`（`c2_calls` 仍为 1）；
     - `approve`：先核查 WAL 非终态 → `record_tool_pending(PENDING)` → 重跑一次（`c2_calls` 变为 2）→ `SUCCEEDED`；若在写完 WAL 后存快照前再次崩溃，第三次 `approve` 命中 [L1309-L1358](../../src/core/runner.py#L1309-L1358) 直接回放 `result_text`，绝不三次扣款！

4. **子路径 2B：`policy == "inspect"` 闭环**：
   - `c1` 回放（零重跑）；`c2` 生成 `warning = format_uncertain_inspect_warning(...)`，原子执行 `update_tool_state(c2_key, "UNCERTAIN", result_text=warning)` 并将警告文本填入 `tool_outputs_by_index[1]`（`c3` 填入 `[WAL RECOVERY DEFERRED]`）；
   - [L2171-L2185](../../src/core/runner.py#L2171-L2185) 按 `0..N-1` 原序回填全部 `role="tool"` 消息，落盘 Post-turn Checkpoint 后直接进入 `_execute_loop` Turn 3；
   - Turn 3 模型收到 `DO NOT blindly re-execute` 警告，先调用只读查验工具确认状态，最终直接收口完成，`c2` 全程零重放。

---

### 5.3 链路 3（反循环论证反证链路）：`RecordingModelProvider` 拆穿伪造 `prompt_cache_hit_tokens=99999`

以 `test_ac5_anti_circular_prefix_match_ratio_detects_mutating_system_prompt`（[test_wal_and_eval.py](../../tests/test_wal_and_eval.py#L1652-L1740)）为例：

1. **构造极端作弊 Mock**：无论是静态对照组 A 还是动态篡改实验组 B，底层 `_ScriptedProvider` 在每轮均伪造 `prompt_tokens=100_000, prompt_cache_hit_tokens=99_999`，因此 `recorder_mutating.api_cache_hit_rate == 0.9999`（> 99%）。
2. **录制真实序列化前缀**（[evals/runner.py](../../src/evals/runner.py#L177-L191)）：
   - 每轮调用 `RecordingModelProvider.stream(messages, tools, model)` 时，先抽取 `system_content = messages[0].content`，再调用 `serialize_request_for_prefix(messages, tools)` 生成形如 `"TOOLS:[...]\nMSG:{\"content\":...,\"role\":\"system\"}\nMSG:..."` 的规范化字符串 `canonical_prompt`。
3. **对照组 A（静态 System Prompt，4 轮）**：
   - 相邻两轮的 `TOOLS:` 与前序全部 `MSG:` 字节级完全一致，仅末尾新增本轮 `assistant` + `tool` 消息；
   - `compute_prefix_match_metrics` 计算得到 `stable_static is True` 且 `ratio_static > 0.7`（实测约 `0.85+`）。
4. **实验组 B（每轮 System Prompt 头部注入 `[TIMESTAMP=... nonce=k]`）**：
   - 第 `i-1` 轮与第 `i` 轮在 `TOOLS:` 行结束后，刚进入第一条 `MSG:`（`role="system"`）的第 20+ 个字符处即因时间戳变化发生字节分叉；
   - `common_prefix_len` 立即停在分叉点，`pair_ratio` 仅剩 `TOOLS:` 头部占比，实测比对照组暴跌超过 `0.3`（断言 `ratio_mutating < ratio_static - 0.3`）且 `stable_mutating is False`——**彻底证明评测指标完全独立于伪造的 `prompt_cache_hit_tokens`**。

---

## 6. 测试覆盖矩阵与验证实录

### 6.1 AC1–AC6 至 23 项单测完整映射矩阵

测试文件：[test_wal_and_eval.py](../../tests/test_wal_and_eval.py#L1-L2018)（19 个测试函数，其中 2 个参数化展开为 5 项，总计 **23 项独立用例**）。

| # | 对应 AC | 测试函数名（含参数化实例） | 精确行号 | 模拟场景与核心验证不变量 |
| :-: | :-: | :--- | :--- | :--- |
| 1 | AC1 | `test_ac1_pragma_protocol_and_constructor_validation` | [L260-L295](../../tests/test_wal_and_eval.py#L260-L295) | 负超时/非法 `synchronous` 抛 `ValueError`；静态兼容 `SessionStore`；磁盘库实查 `journal_mode=="wal"`、`busy_timeout==5000`、`foreign_keys==1`、`synchronous==1`；`init_schema` 幂等 |
| 2 | AC1 | `test_ac1_snapshot_all_18_fields_lossless_roundtrip_and_ordering` | [L298-L388](../../tests/test_wal_and_eval.py#L298-L388) | 18 字段全满快照往返相等；区分 `content=None` 与 `""`；保留 `extra_content` 与 `reasoning_content`；跨连接按 `(turn_count DESC, seq DESC)` 取最新；损坏 JSON / 缺必需键 / `turn_count=True` 抛 `SessionStoreError` |
| 3 | AC1 | `test_ac1_tool_wal_ledger_operations_and_error_guards` | [L391-L482](../../tests/test_wal_and_eval.py#L391-L482) | WAL CRUD、`COALESCE` 保值（仅切状态不抹除 `result_text`/`offload_ref_id`）、Upsert 重置回 `PENDING`、缺失主键报错、非法状态触发 SQLite `CHECK` 包装为 `SessionStoreError` |
| 4 | AC1 | `test_ac1_high_concurrency_and_windows_handle_hygiene` | [L485-L568](../../tests/test_wal_and_eval.py#L485-L568) | 24 路 `asyncio.gather` 并发快照与 WAL 读写零锁冲突/零跨线程错、事件循环心跳 `>= 1`、`aclose()` 幂等、关后读写抛 `SessionStoreError`、Windows 下立即可删 `.db/-wal/-shm` 且零 `ResourceWarning` |
| 5 | AC1 | `test_ac1_sqlite_direct_wal_file_cleanup_sanity` | [L1843-L1856](../../tests/test_wal_and_eval.py#L1843-L1856) | 环境冒烟：验证当前 Python 标准库 `sqlite3` 正常启用 WAL 且关闭后文件可删 |
| 6 | AC2 | `test_ac2_double_checkpoints_blocked_and_offload_wal` | [L576-L685](../../tests/test_wal_and_eval.py#L576-L685) | 核验 `Initial -> Pre-tool(含 extra_content/reasoning_content) -> Post-turn -> Terminal` 完整检查点序列；同步验证 `OffloadMiddleware` 写入 `offload_ref_id`、`tool_guardrails` 写 `BLOCKED`、受控异常写 `FAILED` |
| 7 | AC2 | `test_ac2_turn2_crash_preserves_pretool_snapshot_and_immediate_wal` | [L688-L766](../../tests/test_wal_and_eval.py#L688-L766) | Turn 2 串行 `[c1, c2]` 在 `c2` 抛 `_SimulatedCrash` 后，最新快照忠实保留 Turn 2 Pre-tool（`status="running"` 未覆写 `failed`），且 WAL 为 `c1=SUCCEEDED`、`c2=PENDING` |
| 8–10 | AC3 | `test_ac3_pause_policy_replays_c1_and_resolves_c2_all_decisions` (`provide_result` / `reject` / `approve`) | [L774-L905](../../tests/test_wal_and_eval.py#L774-L905) | **3 组参数化用例**：跨进程重启按 `pause` 恢复，`c1` 回放零重跑、`c2` 置 `UNCERTAIN` 并生成 `uncertain_recovery` 挂起；分别验证 `provide_result`（`SUCCEEDED`, 1 次调用）、`reject`（`BLOCKED`, 1 次调用）、`approve`（`SUCCEEDED`, 重跑 1 次）全闭环 |
| 11 | AC3 | `test_ac3_approve_replays_existing_wal_if_crashed_before_snapshot_save` | [L908-L1000](../../tests/test_wal_and_eval.py#L908-L1000) | 边界：快照仍为 `paused` 但 WAL 已为 `SUCCEEDED`（模拟写 WAL 后存快照前二次崩溃），再次 `approve` 直接回放，`exec_calls == 0` |
| 12 | AC3 | `test_ac3_inspect_policy_and_idempotent_pending_safe_rerun` | [L1003-L1151](../../tests/test_wal_and_eval.py#L1003-L1151) | 同轮混合 `[SUCCEEDED, idempotent PENDING, non_idempotent PENDING]`：`inspect` 策略下已成回放（0 重跑）、幂等安全补跑更新 `SUCCEEDED`、非幂等置 `UNCERTAIN` 注入 `DO NOT blindly re-execute` 警告且 0 重放，按 `0..2` 原序回填 |
| 13–14 | AC3 | `test_ac3_defer_after_uncertain_protects_unstarted_non_idempotent_tool` (`pause` / `inspect`) | [L1154-L1265](../../tests/test_wal_and_eval.py#L1154-L1265) | **2 组参数化用例**：`[step1(SUCCEEDED), step2(CRASH), step3(未启动非幂等)]` 恢复时 `step3` 绝不盲目执行；`pause` 生成第 2 条 `approval` 挂起、`inspect` 注入 `WAL RECOVERY DEFERRED` 提示 |
| 15 | AC3 | `test_ac3_handoff_crash_resolves_active_agent_via_graph_and_registry` | [L1268-L1363](../../tests/test_wal_and_eval.py#L1268-L1363) | `Triage -> Specialist` Handoff 后崩溃，分别验证 `handoffs` 图 BFS 反查与孤立根 Agent + `agent_registry` 反查，并实测 `Runner.resume_streamed()` 流式崩溃恢复 |
| 16 | AC4 | `test_ac4_branch_a_multiturn_continuation_preserves_state_across_restart` | [L1371-L1449](../../tests/test_wal_and_eval.py#L1371-L1449) | Branch A 跨进程重启续聊：延续 `run_id`、完整历史、累计 Token（330->550 / 50->90）、`last_compact_turn=1`、`working_state`，新用户输入再次经过输入护栏并落盘最新终态 |
| 17 | AC4 | `test_ac4_branch_b_hitl_partial_resolutions_across_two_resumes` | [L1452-L1552](../../tests/test_wal_and_eval.py#L1452-L1552) | Branch B 跨三次进程重启分步裁决：先 `approve` `us-east`（WAL=`SUCCEEDED`，仍 `paused` 且零模型调用），再 `reject` `eu-west`（WAL=`BLOCKED`，0 执行）全部结清完成 |
| 18 | AC4 | `test_ac4_resume_fail_fast_errors_without_dirty_writes` | [L1555-L1644](../../tests/test_wal_and_eval.py#L1555-L1644) | 缺失 `session_store`、未知 `run_id`、3 种终态（`tripped`/`cancelled`/`failed`）、`running`/`completed` 非法参数组合、缺失 `active_agent` 均 Fail-Fast 抛 `UserError` 且快照数量零增长 |
| 19 | AC5 | `test_ac5_anti_circular_prefix_match_ratio_detects_mutating_system_prompt` | [L1652-L1739](../../tests/test_wal_and_eval.py#L1652-L1739) | 反循环论证反证：Mock 写死 `cache_hit=99999`（`api_cache_hit_rate > 0.99`），动态注入时间戳时真实 `prefix_match_ratio` 暴跌超 0.3 且 `system_prefix_stable is False` |
| 20 | AC5 | `test_ac5_eval_runner_default_6_suite_reports_and_error_isolation` | [L1742-L1840](../../tests/test_wal_and_eval.py#L1742-L1840) | 6 默认场景 100% PASS（零 `ResourceWarning`）、离线 `api_cache_hit_rate` 恒为 `None`、JSON/Markdown 导出完整、单用例普通异常隔离不中断套件、`CancelledError` 原样上抛、在线缺环境变量/Provider 抛 `UserError` |
| 21 | Edge | `test_edge_cancellation_persists_cancelled_and_never_masks_error` | [L1859-L1888](../../tests/test_wal_and_eval.py#L1859-L1888) | 异步工具执行中被 `task.cancel()`：`CancelledError` 原样传播，且经 `asyncio.shield` 可靠落盘 `status="cancelled", termination_reason="cancelled_by_task"` |
| 22 | Edge | `test_edge_crash_midstream_no_unpaired_turn_and_partial_messages_idempotency` | [L1891-L1976](../../tests/test_wal_and_eval.py#L1891-L1976) | 首轮流中崩溃（无未配对 assistant）直接续跑完成；尾部已有部分 `role="tool"` + WAL `UNCERTAIN` 二次重启零重复追加 |
| 23 | Edge | `test_edge_cyclic_handoff_graph_and_cross_agent_prefix_grouping` | [L1979-L2017](../../tests/test_wal_and_eval.py#L1979-L2017) | `A <-> B` 循环 Handoff 图反查不死循环；跨 Agent 切换（`Triage -> Specialist -> Specialist`）请求对仅按同 Agent 计算前缀比率（`38/48`） |

### 6.2 质量门禁与示例脚本实测实录

| 检查项 | 实测命令 | 实测结果 | 状态 |
| :--- | :--- | :--- | :---: |
| Step 6 专项验收测试 | `.\.venv\Scripts\python.exe -m pytest -v tests/test_wal_and_eval.py` | **23 passed in 1.36s** | PASS |
| 全仓回归测试（Step 1–6） | `.\.venv\Scripts\python.exe -m pytest -q` | **265 passed, 1 skipped in 12.84s** | PASS |
| 严格静态类型检查 | `.\.venv\Scripts\python.exe -m mypy --strict src` | **Success: no issues found in 36 source files** | PASS |
| 代码风格与 lint 门禁 | `.\.venv\Scripts\ruff.exe check src tests examples` | **All checks passed!** | PASS |
| Step 6 离线端到端示例 | `.\.venv\Scripts\python.exe examples/06_wal_resume_and_eval.py --offline` | 退出码 **0**，4 大演示全通过 | PASS |

**`06_wal_resume_and_eval.py --offline` 实测核心指标明细（2026-12-20 实跑记录）**：
- **Demo 1（WAL `pause` 策略）**：`read_balance calls=1`（零重跑）、`debit_account calls=1`（零重放）、恢复挂起 `wal_state=UNCERTAIN`、`provide_result` 后 `status=completed, wal_state=SUCCEEDED`。
- **Demo 2（WAL `inspect` 策略）**：`read_balance calls=2`（崩溃前 1 次 + 恢复后查账 1 次）、`debit_account calls=1`（零重放）、`status=completed, wal_state=UNCERTAIN`。
- **Demo 3（Branch A 跨实例续聊）**：`run_id=demo_wal_pause_001`，`turns=2 -> 3`，`tokens=330 -> 568`，`persisted_checkpoints=7`。
- **Demo 4（6 场景离线 Eval 回归报告，总耗时 `93.58 ms`）**：
  - `Task Success Rate`: **100.00%** (`6/6`)
  - `Guardrail Interception Rate`: **100.00%**
  - `Avg Prefix Match Ratio (Real Serialized)`: **57.79%**（`structured_output_self_heal`: 39.78% / `offload_token_savings`: 68.21% / `cache_aware_compaction_prefix`: 65.39%，全部 `System Stable = Yes`）
  - `Offload Token Savings Ratio`: **85.07%**（净省 `2062 / 2424` tokens）
  - `WAL Recovery Accuracy`: **100.00%**（`pause_policy_ok=True, inspect_policy_ok=True, debit_replays=0`）

---

## 7. 人工 Review 检查清单与断点建议

以下 8 条高价值核查点建议在 IDE 中逐一设断点单步跟读，以确认最易隐藏边界隐患的关键路径：

1. **检查点 1：突发崩溃 vs 主动取消的双轨语义边界**
   - **建议断点**：[runner.py L2607-L2618](../../src/core/runner.py#L2607-L2618) 与 [runner.py L2859-L2875](../../src/core/runner.py#L2859-L2875)
   - **核查要点**：确认普通 `BaseException`（非 `CancelledError`，模拟骤停）穿透 `_execute_loop` 时不会落盘 `status="failed"`，但外层 `finally` 仍会执行 `cleanup_run`；而 `CancelledError` 会经 `_save_cancelled_snapshot_best_effort`（[L483-L488](../../src/core/runner.py#L483-L488)）的 `asyncio.shield` 落盘 `"cancelled"` 且绝不压制原取消信号。

2. **检查点 2：Stage 2 即时提交与 Stage 3 脱敏/卸载二次同步的崩溃窗口**
   - **建议断点**：[runner.py L3529-L3548](../../src/core/runner.py#L3529-L3548) 与 [runner.py L3623-L3640](../../src/core/runner.py#L3623-L3640)
   - **核查要点**：思考如果进程恰好在 Stage 2 写完原始 `SUCCEEDED` 之后、Stage 3 执行脱敏/Offload 之前崩溃，重启 `replay_wal` 会回放未经脱敏/卸载的原始输出。评估当前生产是否需要把脱敏移入 `_exec_slot` 内部，或确认在当前架构下保持 Stage 2 最小化即时提交与 Stage 3 保序治理的权衡是否符合预期。

3. **检查点 3：Branch B `approve` 复查 WAL 的幂等防重放闭环**
   - **建议断点**：[runner.py L1307-L1365](../../src/core/runner.py#L1307-L1365)
   - **核查要点**：确认当 `decision=="approve"` 时，先检查 `existing_wal.state in ("SUCCEEDED", "FAILED", "BLOCKED")` 直接回放；若 `existing_wal.state == "UNCERTAIN"`，则正常向下走 `record_tool_pending`（SQLite `ON CONFLICT DO UPDATE` 将 `UNCERTAIN` 覆盖回 `PENDING`）再真正重跑一次，不存在误回放 `UNCERTAIN` 警告文案的 bug。

4. **检查点 4：`has_uncertain` 作用域与同轮 `defer_after_uncertain` 保护边界**
   - **建议断点**：[recovery.py L288-L299](../../src/governance/recovery.py#L288-L299) 与 [recovery.py L390-L409](../../src/governance/recovery.py#L390-L409)
   - **核查要点**：确认预扫描只针对“未配对的普通非幂等工具”，且 `defer_after_uncertain` 仅阻拦崩溃前**尚未启动（无 WAL）**的非幂等工具，绝不影响已完成的 `replay_wal` 或幂等 `read_only` 工具的 `rerun`。

5. **检查点 5：SQLite `update_tool_state` 的 `COALESCE` 保值语义 vs `record_tool_pending` 全量覆盖**
   - **建议断点**：[wal_store.py L565-L630](../../src/governance/wal_store.py#L565-L630)
   - **核查要点**：确认 `update_tool_state(..., result_text=None)` 靠 `COALESCE` 保留既有结果（适合 `SUCCEEDED -> UNCERTAIN` 仅改状态场景），而 `record_tool_pending` 的 `ON CONFLICT DO UPDATE` 会将 `result_text` 和 `offload_ref_id` 显式重置为新记录值（适合人工 `approve` 或幂等重跑时清掉旧状态）。同时验证 `cursor.rowcount == 0` 必抛 `SessionStoreError`。

6. **检查点 6：`SqliteSessionStore` 并发锁与 Windows 句柄释放卫生**
   - **建议断点**：[wal_store.py L451-L509](../../src/governance/wal_store.py#L451-L509)
   - **核查要点**：核查 `__aenter__` 异常路径是否先调用 `aclose()`；核查 `aclose()` 在锁内先置 `_closed = True`、`_conn = None` 再在线程池关连接，防止关闭后悬空协程继续拿到旧连接句柄，并确保在 Windows 下退出 `async with` 后 `.db`/`-wal`/`-shm` 可立刻删除。

7. **检查点 7：`Branch C` 挂起收口时同轮 `handoff_actions` 的 `tool_call_id` 配对不变量**
   - **建议断点**：[runner.py L2104-L2127](../../src/core/runner.py#L2104-L2127)
   - **核查要点**：当同轮既有非幂等工具进入 `uncertain_pause` 又附带一个 `Handoff` 调用时，确认 `handoff_actions` 被推迟并回填 `role="tool"` 延后消息，避免下次模型调用因 OpenAI/Gemini 协议缺少配对 `tool_call_id` 返回 400 Bad Request。

8. **检查点 8：`RecordingModelProvider` 流关闭与 `compute_prefix_match_metrics` 反作弊校验**
   - **建议断点**：[evals/runner.py L106-L131](../../src/evals/runner.py#L106-L131) 与 [evals/runner.py L177-L211](../../src/evals/runner.py#L177-L211)
   - **核查要点**：确认 `compute_prefix_match_metrics` 全程零引用 `prompt_cache_hit_tokens`；确认当 `agent_names` 长度与 `requests` 匹配时跨 Agent 切换被跳过不误伤均值；确认 `RecordingModelProvider.stream` 在被 `parallel` 输入护栏中断取消时，`finally` 分支能正确关闭 `inner_stream` 不泄露底层连接。
