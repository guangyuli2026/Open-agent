# Open-Agent 3,100 行核心代码精读指南（工程细节导向）

> **定位**：从全仓 `src/` 16,422 行中，精选出**信息密度最高的 3,107 行（约 19%）**做逐行精读——每一段代码都对应一个真实生产级 Agent 的工程细节；其余约 **13,300 行**全收进文末黑盒速查表，只用知道函数干什么，不需要细读。
> **合理节奏**：按人工逐行精读 + 跑示例打断点（~150–250 行/小时），总计约 **14–20 小时**，拆成 6 个专题推进。

---

## 一、核心 3,107 行逐函数精读清单

### 专题 1：契约建模与端到端用法（397 行）
先立住“无状态配置 vs 可序列化运行态”的架构骨架：

| # | 脚本与精确范围 | 行数 | 细读要学到的工程细节 |
| :-: | :--- | :---: | :--- |
| 1 | `src/core/types.py` (`L1-L304`) | 304 | 无状态 `Agent` 与可落盘 `RunSnapshot` 分离；如何给 `ToolCall`/`Message` 预留思考链（`reasoning_content` / Gemini `extra_content`）；`PendingApproval` 与 `ToolExecutionRecord` 的状态机字段设计 |
| 2 | `examples/01_runner_stream_and_handoff.py` (`L1-L93`) | 93 | 端到端串联 `@function_tool`、`handoff`、流式事件消费与 `JsonlTracer` |

---

### 专题 2：工具反射、Handoff 与流式韧性（368 行）
看清 Agent 怎么与函数、其他 Agent 以及底层 LLM HTTP 流打交道：

| # | 脚本与精确范围 | 行数 | 细读要学到的工程细节 |
| :-: | :--- | :---: | :--- |
| 3 | `src/core/tool.py` → `build_function_schema` (`L185-L262`) | 78 | 用 `inspect` + Pydantic 动态构造参数校验模型；自动识别并隐藏 `TurnContext` 注入参数，不暴露给 LLM |
| 4 | `src/core/tool.py` → `function_tool` (`L305-L361`) | 57 | 装饰器同时支持无参/带参写法；工具元数据（`risk` 风险等级、`idempotency` 幂等性）绑定到 `ToolSpec` |
| 5 | `src/core/handoffs.py` → `handoff` (`L117-L197`) | 81 | 多 Agent 交接怎样复写成标准 tool call；通过 `input_filter` 裁剪交给下个 Agent 的历史消息 |
| 6 | `src/providers/openai_compat.py` → `stream` (`L157-L209`) & `_decode_event` (`L212-L245`) | 87 | 零 SDK 依赖纯 `httpx` SSE 流式消费、`tool_call_delta` 分片解码与厂商扩展字段透传 |
| 7 | `src/providers/retrying.py` → `RetryingModelProvider.stream` (`L195-L259`) | 65 | **流式重试铁律**：为什么只能在首 chunk 吐出前对 429/5xx 指数退避重试，一旦已产出 chunk 严禁重试 |

---

### 专题 3：Agent 心脏 — `src/core/runner.py` 精选 6 个函数（1,214 行）
> `runner.py` 全长 3,681 行，**只精读下面 6 个核心函数**，跳过 `L1068-L2387`（1,320 行恢复执行胶水）。

| # | 函数与精确范围 | 行数 | 细读要学到的工程细节 |
| :-: | :--- | :---: | :--- |
| 8 | `Runner.run_streamed` (`L878-L944`) | 67 | 用 `asyncio.Queue` + 后台 `_driver` Task + 哨兵对象，让流式与非流式共用同一套 `_execute_loop` |
| 9 | `Runner._execute_loop` (`L2389-L2884`) | 496 | 完整生产主循环：Pre-tool / Post-turn / Terminal 三检查点落盘、结构化输出失败自愈重试、受控异常转终态、`finally` 零泄漏清理（按内部 4 段读：`L2429-L2530` 顶部守卫 / `L2531-L2630` 单轮链路 / `L2631-L2788` 状态转移 / `L2789-L2884` 异常收口） |
| 10 | `Runner._call_model_with_parallel_guardrails` (`L2886-L2966`) | 81 | **并发护栏竞速**：输入护栏与模型流并行跑，护栏一旦 tripwire 如何用独立内部取消信号立刻掐断模型 HTTP 流 |
| 11 | `Runner._call_model_turn` (`L2968-L3131`) | 164 | 原生 `response_format` vs system prompt 注入的双轨兼容路由；`asyncio.wait(FIRST_COMPLETED)` 实现流中协作式秒级取消 |
| 12 | `Runner._execute_turn_actions` (`L3275-L3421`) | 147 | 未知工具回填 `role="tool"` 错误维护 `tool_call_id` 严格配对不变量；单轮返回多个 Handoff 时的冲突处理 |
| 13 | `Runner._execute_function_tools` (`L3423-L3681`) | 259 | **按 `risk` 分级调度**：`read_only` 工具 `asyncio.gather` 并发、写操作严格串行；单工具超时隔离；执行前后写 WAL 及脱敏/Offload 后二次同步 WAL |

> 离线调试：`pytest tests/test_runner.py -v`（断点打在 `runner.py:2429` 和 `runner.py:3291`）。

---

### 专题 4：洋葱中间件与风险分级护栏（340 行）
离线演示：`python examples/02_guardrails_and_middleware.py --offline`

| # | 脚本与精确范围 | 行数 | 细读要学到的工程细节 |
| :-: | :--- | :---: | :--- |
| 14 | `src/core/hooks.py` → `MiddlewareChain` (`L98-L208`) | 111 | 洋葱模型：正序 `before_*`、逆序 `after_*`、以及按 `run_id` 统一回收中间件运行态 |
| 15 | `src/core/hooks.py` → `DoomLoopMiddleware` (`L309-L411`) | 103 | 用参数规范化 JSON 检测 Agent 连续调用同一工具的死循环；高并发下按 `run_id` 隔离状态防串扰 |
| 16 | `src/core/guardrails.py` → `RiskTieredToolGuardrail.check` (`L860-L985`) | 126 | `allow / block / pause` 三态裁决：按工具风险等级 + 只读目录保护触发阻断或 HITL 人工审批挂起 |

---

### 专题 5：Cache-Aware 上下文治理（407 行）
离线演示：`python examples/05_context_governance.py --offline`

| # | 脚本与精确范围 | 行数 | 细读要学到的工程细节 |
| :-: | :--- | :---: | :--- |
| 17 | `src/providers/token_counter.py` → `ApiCalibratedCounter` (`L126-L175`) | 50 | 本地 tokenizer 估算如何结合 API 返回的真实 `prompt_tokens` 动态校准比例误差 |
| 18 | `src/governance/offload.py` → `OffloadMiddleware` (`L645-L777`) | 133 | 工具输出超阈值自动落盘，只把头尾预览 + `off_xxx` 引用放回上下文，防止单次工具调用撑爆窗口 |
| 19 | `src/governance/compaction.py` → `group_messages_atomically` (`L196-L259`) | 64 | **消息原子分组**：压缩历史时绝不拆散 `assistant(tool_calls)` 和对应的 `role="tool"` 序列，避免接口报 400 |
| 20 | `src/governance/compaction.py` → `CompactionMiddleware.before_model` (`L595-L754`) | 160 | 高水位触发 + 冷却轮次防抖 + 保留 `system` 前缀与工作记忆锚点，在省 Token 的同时尽量不破坏 LLM KV Cache |

---

### 专题 6：防重放崩溃恢复、沙箱安全边界与反循环论证 Eval（381 行）
离线演示：`python examples/06_wal_resume_and_eval.py --offline` / `python examples/04_async_docker_sandbox.py --offline`

| # | 脚本与精确范围 | 行数 | 细读要学到的工程细节 |
| :-: | :--- | :---: | :--- |
| 21 | `src/governance/recovery.py` → `find_unpaired_assistant_turn` (`L172-L205`) & `plan_crashed_turn_recovery` (`L261-L415`) | 189 | **核心纯函数规划器**：联合 WAL 状态（`PENDING/SUCCEEDED/FAILED/BLOCKED/UNCERTAIN`）与工具幂等性，解决“进程在写操作中途崩溃后如何不重复扣款/发消息”（已成回放、幂等补跑、非幂等 `pause`/`inspect` 双策略、后续写操作推迟保护） |
| 22 | `src/sandbox/path_guard.py` → `resolve_sandbox_path` (`L237-L338`) | 102 | Agent 文件工具安全底线：路径规范化、防 `..` 目录穿越、拦截符号链接/Windows Junction 逃逸与 Windows 保留设备名 |
| 23 | `src/evals/runner.py` → `compute_prefix_match_metrics` (`L88-L131`) & `RecordingModelProvider.stream` (`L167-L212`) | 90 | **反循环论证评测**：透明代理拦截真实序列化后的请求体，逐字符算最长公共前缀（LCP）衡量真实的 KV Cache 友好度 |

> **总计**：397 + 368 + 1,214 + 340 + 407 + 381 = **3,107 行**。

---

## 二、非核心代码黑盒速查表（剩余 ~13,300 行，知道干嘛即可，不用细读）

| 模块 / 文件 | 关键函数 / 类 | 一句话知道它是干嘛的 |
| :--- | :--- | :--- |
| `src/core/protocols.py` (204 行) | `ModelProvider`, `Middleware`, `SessionStore`, `Sandbox` | 定义 10 个 Protocol 接口契约，解耦 `Runner` 与外围实现 |
| `src/core/exceptions.py` (53 行) | `GuardrailTripwireTriggered`, `DoomLoopDetected` 等 | 全仓受控异常类层次定义 |
| `src/core/strict_schema.py` (157 行) | `ensure_strict_json_schema()` | 递归清理 `$ref` / 补全 `additionalProperties: false` 以满足 OpenAI Strict Schema |
| `src/core/output_schema.py` (280 行) | `build_output_schema()`, `extract_json_payload()`, `validate_text()` | 编译 `Agent.output_type`，从 markdown 代码块/杂文本里容错提取 JSON 并校验 |
| `src/core/trace.py` (95 行) | `JsonlTracer.emit()`, `summarize()` | 追加写 JSONL 事件日志并统计轮次/耗时/Token |
| `src/core/runner.py` 其余 2,467 行 | `run()` / `as_tool()` / `resume()` / `_execute_resume()` / `_execute_crashed_turn_recovery()` | 同步入口、子 Agent 包装成 tool、以及按 `recovery.py` 规划结果执行续聊/审批/崩溃恢复的落地胶水 |
| `src/core/guardrails.py` 其余 859 行 | `@input_guardrail` 等 4 装饰器、`_find_shell_readonly_write()` | 护栏装饰器模板与 shell 命令字符串静态提取写入目标路径的解析器 |
| `src/core/hooks.py` 其余 197 行 | `BaseMiddleware`, `TokenBudgetMiddleware` | 中间件基类与按总 Token 上限熔断的内置中间件 |
| `src/governance/offload.py` 其余 740 行 | `FileOffloadStore.put()` / `read_slice()`, `create_offload_tools()` | 落盘文件读写、头尾截断、以及给 Agent 用的 `read_offloaded_slice` 工具 |
| `src/governance/compaction.py` 其余 530 行 | `deterministic_rule_summarizer()`, `build_anchored_summary_message()` | 无模型规则摘要生成与工作记忆锚点文本拼接 |
| `src/governance/wal_store.py` (737 行) | `SqliteSessionStore`, `serialize_snapshot()` | 纯标准库 `sqlite3` 建表、快照 JSON 序列化与串行事务写入 |
| `src/mcp/*` (2,022 行) | `MCPToolkit.connect()`, `mcp_tools_to_specs()`, `StdioTransport`, `StreamableHttpTransport` | MCP JSON-RPC 传输与协议握手，最终把远端工具转成普通 `ToolSpec` 塞进 `Agent.tools` |
| `src/sandbox/*` 其余 2,229 行 | `create_sandbox_tools()`, `DockerSandbox`, `execd.py` | 异步管理 Docker 容器生命周期、容器内 `execd` 进程树超时强杀，最终封装成 3 个普通 `ToolSpec` |
| `src/evals/*` 其余 1,364 行 | `EvalRunner.run_suite()`, `build_default_eval_suite()` | 串行跑 6 个离线/在线回归场景并导出 JSON / Markdown 报告 |
