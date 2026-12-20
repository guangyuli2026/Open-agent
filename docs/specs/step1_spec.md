# Step 1 规格书：核心引擎补强（结构化输出、状态同步与高信噪比中文注释）

- **状态**：待开发实现（基于已生效的 [ADR-001](../adr/ADR-001-contract-extensions.md)）
- **日期**：2026-12-19
- **适用范围**：`src/core/output_schema.py`（新增）、`src/core/runner.py`、`src/core/__init__.py`，以及 6 个 Step 1 核心文件的中文注释规范化。

---

## 1. 核心目标与非目标

### 1.1 核心目标
1. **`Agent.output_type` 结构化输出闭环**：支持任意 `pydantic.BaseModel` 子类作为结构化输出契约，兼顾 OpenAI 原生 `response_format` 与中转站/带工具场景的动态 Prompt 降级注入，具备 Markdown 代码块提取、JSON 兼容落盘与自动自愈重试能力，并在 Handoff 后无缝切换至当前 `active_agent.output_type`。
2. **运行时状态与观测链路修复**：
   - 修复 `RunSnapshot.last_compact_turn` 与 `TurnContext.last_compact_turn` 的跨轮双向同步，消除每轮重建 `TurnContext` 冲掉压缩冷却状态的隐蔽缺陷。
   - 打通 `Runner.run` / `Runner.run_streamed` / `Runner.as_tool` 到 `JsonlTracer.emit` 的 `parent_run_id` 全链路透传（并发安全）。
3. **高信噪比中文注释**：仅针对 Step 1 涉及的 6 个核心模块补全精炼、准确的中文文档与关键不变量注释，提升可维护性而不注水。

### 1.2 非目标（严控复杂度）
- **不修改 ADR-001 已冻结契约文件**：`src/core/types.py`、`src/core/protocols.py`、`src/core/exceptions.py`、`src/core/trace.py` 已在 ADR-001 中补齐所需字段与签名，Step 1 不得再次改动上述 4 个文件。
- **不引入非 `BaseModel` 泛型输出**：本步仅要求支持 `pydantic.BaseModel` 子类（不支持裸 `list[int]` / `dict` / `TypedDict` 作为顶层 `output_type`，避免跨模型厂商 JSON Schema 根类型兼容性问题）。
- **不实现 Step 2+ 特性**：不提前引入护栏管线、Middleware 钩子、`RetryingModelProvider`、Token 预算拦截、DoomLoop 检测或 SQLite WAL 落盘。
- **不改变既有 `as_tool()` 返回值语义**：子 Agent 仍通过 `_extract_final_output(sub_snapshot)` 向父 Agent 返回文本内容。

---

## 2. 模块清单与改动边界

| 文件路径 | 变更类型 | 变更内容 |
| :--- | :--- | :--- |
| `src/core/output_schema.py` | **新增** | `OutputSchema` 数据结构、`build_output_schema`、`extract_json_payload`、原生 `response_format` 构造、Prompt 指令与自愈纠偏文案构造、校验与 `model_dump(mode="json")` |
| `src/core/runner.py` | **修改** | 接入 `output_type` 兼容路由与自愈重试；`last_compact_turn` 双向同步；`parent_run_id` 全链路透传；`StreamedRunResult.final_output_parsed` 只读属性；核心中文注释 |
| `src/core/__init__.py` | **修改** | 导出 `OutputSchema`、`build_output_schema`、`extract_json_payload` |
| `src/core/tool.py` | **注释完善** | 按第 6 节规范补充高信噪比中文注释（不改变行为与测试语义） |
| `src/core/handoffs.py` | **注释完善** | 按第 6 节规范补充高信噪比中文注释（不改变行为与测试语义） |
| `src/core/strict_schema.py` | **注释完善** | 按第 6 节规范补充高信噪比中文注释（不改变行为与测试语义） |
| `src/providers/openai_compat.py` | **注释完善** | 按第 6 节规范补充高信噪比中文注释（`response_format` 透传已在 ADR-001 落位，保持原实现） |
| `tests/test_output_schema.py`（或并入 `test_runner.py`） | **新增测试** | 覆盖 AC1–AC6 的离线单元测试 |

---

## 3. 精确模块设计与类型契约

### 3.1 新增模块：`src/core/output_schema.py`

全部代码需遵循 `from __future__ import annotations` 并满足 `mypy --strict`。

#### 3.1.1 核心数据结构

```python
@dataclass(frozen=True)
class OutputSchema:
    """封装 Agent.output_type 的 Schema 生成、原生格式构建、JSON 提取与 Pydantic 校验能力。"""

    model_cls: type[BaseModel]
    name: str  # 规整后的 Schema 名称（仅含 [a-zA-Z0-9_-]，最长 64 字符，空时兜底 "structured_output"）
    raw_json_schema: dict[str, Any]  # 原始 Pydantic JSON Schema（已移除顶层 title）
    strict_json_schema: dict[str, Any] | None  # 经 ensure_strict_json_schema 规整的严格 Schema；无法严格化时为 None

    def to_openai_response_format(self) -> dict[str, Any] | None:
        """构建 OpenAI Chat Completions `response_format` 参数；若无法严格化则返回 None。"""

    def build_prompt_instruction(self) -> str:
        """生成追加到动态 system prompt 尾部的确定性 JSON Schema 输出约束说明。"""

    def build_retry_feedback(self, error_detail: str) -> str:
        """构造结构化输出校验失败后的 user 角色自愈纠偏消息。"""

    def validate_text(self, raw_text: str) -> Any:
        """从模型文本提取 JSON、按 output_type 校验并返回 JSON 兼容结构（model_dump(mode='json')）。

        校验失败时抛出 OutputValidationError，消息中包含精简且可指导模型修复的错误摘要。
        """
```

#### 3.1.2 核心公开函数

```python
def build_output_schema(output_type: type[Any]) -> OutputSchema:
    """将 pydantic.BaseModel 子类编译为 OutputSchema；非 BaseModel 子类直接抛出 UserError。"""


def extract_json_payload(raw_text: str) -> str:
    """从模型原始文本中容错提取 JSON 字符串（兼容纯 JSON、Markdown 代码块及前后解释文本）。"""
```

#### 3.1.3 关键实现细节约定

1. **类型合法性校验（Fail-Fast）**：
   - `build_output_schema(output_type)` 必须校验 `isinstance(output_type, type) and issubclass(output_type, BaseModel)`；不满足时立即抛出 `UserError`，严禁等到调用模型后才报错。
2. **Schema 规整与平滑降级**：
   - `raw_schema = output_type.model_json_schema()`，移除顶层 `"title"`（与 `tool.py` / `handoffs.py` 保持一致）。
   - 尝试 `strict_schema = ensure_strict_json_schema(raw_schema)`；若因模型含开放字典字段（如 `dict[str, Any]` 产生 `additionalProperties: True`）导致 `ensure_strict_json_schema` 抛出 `UserError`，捕获后置 `strict_json_schema = None`，使 `to_openai_response_format()` 返回 `None`，从而由 `Runner` 自动降级为 Prompt 注入模式（使用 `raw_json_schema`）而非阻断合法 `BaseModel`。
   - `to_openai_response_format()` 返回结构：
     ```python
     {
         "type": "json_schema",
         "json_schema": {
             "name": self.name,
             "strict": True,
             "schema": copy.deepcopy(self.strict_json_schema),
         },
     }
     ```
3. **Prompt Cache 友好的确定性指令**：
   - `build_prompt_instruction()` 使用 `json.dumps(self.strict_json_schema or self.raw_json_schema, ensure_ascii=False, sort_keys=True, separators=(",", ":"))` 序列化，确保同一 Agent 多轮请求的 `system` 前缀字节级一致。
   - 文案需明确告知模型：**当输出最终回复（非调用工具）时**，仅输出单个严格符合以下 JSON Schema 的合法 JSON 对象，不要附加额外解释或 Markdown 围栏；避免带工具 Agent 因措辞冲突而放弃调用工具。
4. **JSON 提取优先级（`extract_json_payload`）**：
   按以下确定顺序尝试提取，保证无外部依赖、时间复杂度可控且不误伤 JSON 字符串内部花括号：
   - **Step 1**：`text = raw_text.strip()`；空字符串直接返回 `""`。
   - **Step 2（纯 JSON 快速路径）**：尝试 `json.loads(text)`；若成功则直接返回 `text`。
   - **Step 3（Markdown 代码块提取）**：使用正则匹配 ```` ```(?:json|JSON)?\s*\n?(.*?)\n?\s*``` ````（`re.DOTALL`）；若有多个代码块，优先返回首个能通过 `json.loads` 的块内容（`json` 标记块优先）；若所有块均有 JSON 语法错误，则返回首个块去空白后的正文，以便后续校验给出精确语法错误位置。
   - **Step 4（文本包裹的裸 JSON 对象兜底）**：遍历 `text` 中 `"{"` 出现位置，使用 `json.JSONDecoder().raw_decode(text, idx)` 提取首个完整合法的 JSON 对象切片 `text[idx:end]`。
   - **Step 5**：上述均未命中时，原样返回 `text` 交由校验器报出明确解析错误。
5. **校验与 JSON 兼容落盘（`validate_text`）**：
   - 若提取结果为空字符串，抛出 `OutputValidationError(f"Empty model output; expected valid JSON matching '{self.name}'.")`。
   - 使用 `self.model_cls.model_validate_json(candidate)`（与 `TypeAdapter(self.model_cls).validate_json` 等价）进行校验。
   - 校验通过后执行 `validated.model_dump(mode="json")`，确保 `datetime`、`UUID`、`Decimal`、`Enum`、嵌套 `BaseModel` 等均转换为纯 JSON 兼容结构，可直接写入 `RunSnapshot.final_output_parsed` 并被下游 SQLite 序列化。
   - 捕获 `pydantic.ValidationError`：使用 `exc.errors(include_url=False)` 提炼精简错误摘要（最多保留前 8 条，单条格式如 `- <loc>: <msg> (<type>)`，总长不超过 1000 字符），包装为 `OutputValidationError` 抛出。

---

### 3.2 修改模块：`src/core/runner.py`

#### 3.2.1 公开接口与内部方法签名变更

1. **`StreamedRunResult`** 新增只读属性：
   ```python
   @property
   def final_output_parsed(self) -> Any:
       """返回 output_type 校验通过后的 JSON 兼容结构化结果；未配置或未完成时为 None。"""
       return self._snapshot.final_output_parsed
   ```
2. **`Runner.run` 与 `Runner.run_streamed`** 新增可选关键字参数 `parent_run_id: str | None = None`（默认值 `None`，保持 100% 向后兼容 `AgentRunner` Protocol）：
   ```python
   async def run(
       self,
       agent: Agent,
       user_input: str | None = None,
       *,
       run_id: str | None = None,
       parent_run_id: str | None = None,
       config: RunConfig | None = None,
       cancel_event: asyncio.Event | None = None,
       messages: list[Message] | None = None,
       user_context: Any = None,
       subagent_depth: int = 0,
   ) -> RunSnapshot: ...

   def run_streamed(
       self,
       agent: Agent,
       user_input: str | None = None,
       *,
       run_id: str | None = None,
       parent_run_id: str | None = None,
       config: RunConfig | None = None,
       cancel_event: asyncio.Event | None = None,
       messages: list[Message] | None = None,
       user_context: Any = None,
       subagent_depth: int = 0,
   ) -> StreamedRunResult: ...
   ```
3. **`Runner.as_tool`** 内部 `_invoke_subagent` 调用 `self.run(...)` 时显式透传：
   ```python
   parent_run_id=ctx.snapshot.run_id,
   ```
4. **`Runner._emit_trace`** 新增可选参数 `parent_run_id: str | None = None`，原样透传给 `self._tracer.emit(..., parent_run_id=parent_run_id)`。
5. **内部方法并发安全透传**：`_execute_loop`、`_call_model_turn`、`_execute_turn_actions`、`_execute_function_tools` 均以显式参数接收 `parent_run_id: str | None = None`；**严禁**将 `parent_run_id` 存为 `Runner` 实例属性（防止并发 `run()` 或并行 `as_tool()` 互相污染）。

---

## 4. 核心状态流转与集成契约

### 4.1 结构化输出兼容路由矩阵（`_call_model_turn`）

每轮调用模型前，先解析 `resolved_handoffs = resolve_handoffs(agent)` 并构建 `tool_schemas`（含普通工具与 Handoff 工具），再结合 `output_schema` 与 `ctx.config.use_native_response_format` 决定下发方式：

| `active_agent.output_type` | `bool(tool_schemas)`（含 tools 与 handoffs） | `config.use_native_response_format` | `output_schema.strict_json_schema` | 透传 `response_format` | 动态 `system_prompt` 追加 Schema 说明 |
| :--- | :--- | :--- | :--- | :--- | :--- |
| `None` | 任意 | 任意 | — | `None` | 否 |
| 非 `None` | `False`（本轮无工具） | `True` | 非 `None` | OpenAI `json_schema`（`strict: True`） | **否** |
| 非 `None` | `True`（携带工具或 Handoff） | 任意 | 任意 | **`None`** | **是** |
| 非 `None` | 任意 | `False` | 任意 | **`None`** | **是** |
| 非 `None` | `False` | `True` | `None`（含开放字典等） | **`None`** | **是**（使用 `raw_json_schema`） |

**关键集成不变量**：
- **动态注入不污染历史**：Schema 说明仅拼接在本轮临时 `request_messages[0]`（`role="system"`）尾部（若原始 `instructions` 为空，则以 Schema 说明本身作为 `system` 消息；若非空则以 `"\n\n"` 拼接），**绝不写入 `snapshot.messages`**。
- **Token 预估前置**：`counter.count_messages(request_messages, tools=tool_schemas or None)` 必须在完成 `system_prompt` 拼接后执行，使本地估算准确覆盖注入的 Schema Token。
- **透传调用**：`self._provider.stream(request_messages, tool_schemas, agent.model, temperature=agent.temperature, response_format=response_format)`。

### 4.2 单轮执行与自愈重试状态机（`_execute_loop`）

```
循环开始（维护 validation_retries = 0）：
  1. 检查 cancel_event / snapshot.turn_count >= config.max_turns
  2. 编译 active_agent.output_type -> output_schema（若非法则直接抛出 UserError）
  3. snapshot.turn_count += 1；构造 TurnContext(..., last_compact_turn=snapshot.last_compact_turn)
  4. try:
       4.1 发送 turn_start (trace + stream)
       4.2 response = await _call_model_turn(ctx, output_schema, cancel_event, event_sink, parent_run_id)
           若 response is None -> status="cancelled", termination_reason="cancelled_midstream", break
       4.3 累加 Token，向 snapshot.messages 追加 assistant 消息（保留原始文本/tool_calls/reasoning_content）
       4.4 next_step = await _execute_turn_actions(ctx, response, cancel_event, event_sink, parent_run_id)
       4.5 发送 turn_end (stream)
       4.6 分支处理 next_step：
           - _NextStepFinalOutput:
               * 若 output_schema is None:
                   status="completed", termination_reason="final_output", break
               * 若 output_schema is not None:
                   尝试 parsed = output_schema.validate_text(next_step.output)
                   - 成功：
                       snapshot.final_output_parsed = parsed
                       status="completed", termination_reason="final_output", break
                   - 捕获 OutputValidationError as exc：
                       * 若 validation_retries < config.max_output_validation_retries:
                           validation_retries += 1
                           snapshot.messages.append(Message(role="user", content=output_schema.build_retry_feedback(str(exc))))
                           _emit_trace("output_validation_retry", ...)
                           continue  # 进入下一轮自愈重试
                       * 否则（重试耗尽）：
                           snapshot.status = "failed"
                           snapshot.termination_reason = "output_validation_failed"
                           _emit_trace("output_validation_failed", ...)
                           若 self._raise_on_limit:
                               raise OutputValidationError(...) from exc
                           break
           - _NextStepHandoff:
               active_agent = next_step.new_agent
               snapshot.active_agent = active_agent.name
               validation_retries = 0  # 切换 Agent 后重置重试计数
               continue
           - _NextStepHandoffLimitReached:
               原有失败/抛错逻辑不变
           - _NextStepRunAgain:
               continue（不重置 validation_retries，防“错输出↔调工具”无限振荡）
     finally:
       snapshot.last_compact_turn = ctx.last_compact_turn  # 任意退出路径均可靠写回
```

### 4.3 `JsonlTracer` 观测事件契约

- Step 1 新增两类 Trace 事件（均通过 `self._emit_trace(..., parent_run_id=parent_run_id)` 写入）：
  - `output_validation_retry`：`data = {"retry": int, "max_retries": int, "output_type": str, "error": str}`（`error` 截断至 500 字符内）。
  - `output_validation_failed`：`data = {"retries": int, "max_retries": int, "output_type": str, "error": str}`。
- `Runner` 内全部既有与新增 `_emit_trace` 调用点（`run_start`、`turn_start`、`model_response`、`tool_call`、`tool_error`、`handoff`、`output_validation_retry`、`output_validation_failed`、`run_end` 含 `CancelledError` 路径）**必须 100% 携带 `parent_run_id`**。

---

## 5. 边界条件、错误兜底与并发/取消要求

1. **`max_output_validation_retries = 0`**：首次校验失败即视为耗尽，零重试直接进入 `failed / output_validation_failed`（或按 `raise_on_limit=True` 抛出 `OutputValidationError`），不追加纠偏消息。
2. **`max_turns` 硬上限优先**：自愈重试消耗正常轮次计数 `snapshot.turn_count`；若在重试耗尽前触达 `config.max_turns`，下一轮顶部检查按既有逻辑终止为 `max_turns_exceeded:{config.max_turns}`（`raise_on_limit=True` 时抛 `MaxTurnsExceeded`）。
3. **空文本输出兜底**：模型返回空内容且无工具调用时，在配置 `output_type` 场景下进入标准校验失败与自愈流程，不抛出未捕获异常。
4. **校验失败时 `final_output_parsed` 保持干净**：仅在校验通过时写入 `snapshot.final_output_parsed`；失败路径必须保持其为 `None`。
5. **原生 `response_format` 场景仍执行本地校验**：即便已透传 `response_format`，仍须经 `validate_text()` 校验并填充 `final_output_parsed`，兜底部分中转站忽略或弱执行 `response_format` 的情况。
6. **异步取消与并发隔离**：
   - 自愈重试循环内严禁吞掉 `asyncio.CancelledError`，每轮开始与流消费期间均响应 `cancel_event`。
   - 同一 `Runner` 实例可并发执行多个 `run()` / `run_streamed()` 及并行 `as_tool()` 子 Agent，`parent_run_id` 与 `validation_retries` 均为协程栈局部变量，禁止写入 `self`。
   - `snapshot.last_compact_turn = ctx.last_compact_turn` 置于单轮 `finally` 块中，确保工具执行、交接、取消或异常退出后状态不丢失。
7. **`run_streamed()` 异常传播**：当 `raise_on_limit=True` 且抛出 `OutputValidationError` 时，`run_streamed()` 后台 `_driver()` 沿用既有机制将异常推入事件队列，消费端在迭代 `stream_events()` 时直接捕获该异常，不产生悬空任务。

---

## 6. 高信噪比中文注释规范

仅对以下 **6 个核心文件** 执行注释规范化：
- `src/core/output_schema.py`（新文件直接按规范编写）
- `src/core/runner.py`
- `src/core/tool.py`
- `src/core/handoffs.py`
- `src/core/strict_schema.py`
- `src/providers/openai_compat.py`

### 6.1 必须注释的位置（高信息密度）
1. **模块头 Docstring**：概括模块核心职责、关键设计取舍与运行不变量（如单循环统一驱动、Prompt Cache 前缀稳定、`tool_call_id` 配对、流关闭与取消传播等）。
2. **核心类与核心函数 Docstring**：说明职责、关键入参/返回值契约及异常/降级策略；专有名词保留英文原文（如 `TurnContext`、`ModelProvider`、`JSON Schema`、`SSE`、`Prompt Cache`、`asyncio.CancelledError`）。
3. **关键状态与并发/边界变量行内注释**：例如 `tc_slots`（流式工具分片聚合槽）、`validation_retries`（按当前 `active_agent` 计数的自愈重试轮次）、`last_compact_turn` 双向同步、`cancel_task / consume_task` 竞态清理、`extra_content / reasoning_content` 厂商元数据透传、`strict_schema` 的 `$ref` 内联与 `oneOf` 规整等。

### 6.2 严禁注水（反模式红线）
- 严禁为简单临时变量、常规循环或自解释语句写冗余注释（如 `# 初始化列表`、`# 累加计数`、`# 返回结果`）。
- 严禁更改既有错误消息文本语义（保持与已有单元测试断言兼容）或破坏 `tool.py` 对 Google/Sphinx docstring 的解析正则。
- 全部代码须继续通过 `mypy src`（strict）与 `ruff check src tests`。

---

## 7. 可测验收清单（AC1–AC6）

供核心开发自测与 QA 逐项核验（全部离线可测，使用 `ScriptedProvider` / `httpx.MockTransport`）：

- **AC1（原生 `response_format` 与结构化落盘）**：
  - 无工具且无 Handoff 的 `Agent(output_type=ReportModel)` 在 `use_native_response_format=True` 时，Provider 收到的 `response_format` 为 `{"type": "json_schema", "json_schema": {"name": ..., "strict": True, "schema": ...}}`，`schema` 满足 `additionalProperties is False` 且 `required` 覆盖全部属性；本轮 `system` 消息未追加 Schema 提示。
  - 模型返回含嵌套模型/`datetime`/`UUID`/`Enum` 的合法 JSON 后：`snapshot.status == "completed"`、`snapshot.termination_reason == "final_output"`、`snapshot.final_output_parsed` 等于 `model_dump(mode="json")` 且 `json.dumps(snapshot.final_output_parsed)` 成功；`snapshot.messages` 保留原始 `assistant` 文本；`StreamedRunResult.final_output_parsed` 返回一致结果。
- **AC2（工具共存/关闭原生开关/开放字典降级 + Markdown 容错 + 非法配置拦截）**：
  - Agent 携带 `tools`（或 `handoffs`）、或 `use_native_response_format=False`、或 `output_type` 含 `dict[str, Any]` 时，Provider 收到的 `response_format is None`，且本轮动态 `system` 消息尾部追加了确定性 JSON Schema 指令；`snapshot.messages` 不包含该 `system` 消息；同一 Agent 多轮请求的 `system` 内容字节级一致。
  - 模型输出被 ```` ```json ... ``` ````、无标记 ```` ``` ... ``` ```` 或前后说明文字包裹时均能正确提取并校验通过，保留原始 `assistant` 文本。
  - 当 `Agent.output_type` 不是 `pydantic.BaseModel` 子类时，在调用 Provider 前立即抛出 `UserError`。
- **AC3（自愈重试与耗尽终态）**：
  - 首轮返回非法 JSON、空串或缺字段 JSON 时，若 `validation_retries < max_output_validation_retries`，Runner 保留失败 `assistant` 消息、追加含具体校验错误的 `role="user"` 纠偏消息、记录 `output_validation_retry` Trace 事件并触发下一轮；下一轮修正后成功 `completed` 并写入 `final_output_parsed`。
  - 重试耗尽（含 `max_output_validation_retries=0`）时，不再追加纠偏消息，记录 `output_validation_failed` Trace 事件，`snapshot.status == "failed"`、`snapshot.termination_reason == "output_validation_failed"`、`snapshot.final_output_parsed is None`；`raise_on_limit=True` 时抛出 `OutputValidationError`（`run` 与 `run_streamed` 均一致）。
  - 自愈过程受 `max_turns` 硬上限与 `cancel_event` 取消控制。
- **AC4（Handoff 切换遵循 `active_agent.output_type`）**：
  - `Triage(output_type=None)` 交接至 `Specialist(output_type=ReportModel, tools=[])` 后，Triage 轮次无 `response_format` 与 Schema 注入，Specialist 轮次自动启用 `ReportModel` 的原生 `response_format` 并完成校验，`validation_retries` 在交接后重置。
  - 反向交接（`AgentA(output_type=ModelA, handoffs=[PlainAgent])` -> `PlainAgent(output_type=None)`）后，`PlainAgent` 轮次不携带 `ModelA` 约束，纯文本即可 `completed` 且 `final_output_parsed is None`。
- **AC5（`last_compact_turn` 双向同步 & `parent_run_id` 透传）**：
  - Turn 1 内修改 `ctx.last_compact_turn = 1` 后，轮末 `snapshot.last_compact_turn == 1`，且 Turn 2 构造的 `TurnContext.last_compact_turn == 1`；取消或异常路径下写回同样生效。
  - `Runner.run(..., parent_run_id=...)` 与 `Runner.run_streamed(..., parent_run_id=...)` 均将 `parent_run_id` 写入所有 `TraceEvent`；通过 `as_tool()`（含并发多个子 Agent 与 2 层嵌套子 Agent）自动以父级 `ctx.snapshot.run_id` 作为 `parent_run_id`，并发调用间零串扰。
- **AC6（中文注释质量与工程门禁）**：
  - 6 个指定核心文件（`output_schema.py`、`runner.py`、`tool.py`、`handoffs.py`、`strict_schema.py`、`openai_compat.py`）具备清晰克制的中文模块/类/核心函数及关键状态注释，无临时变量注水。
  - 在仓库虚拟环境执行 `mypy src`、`ruff check src tests`、`pytest` 全部零错误通过。
